package transport

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/musix/backhaul/internal/utils"
	"github.com/musix/backhaul/internal/utils/handlers"
	"github.com/musix/backhaul/internal/utils/network"
	"github.com/musix/backhaul/internal/utils/proclimits"
)

func formatRawFlowID(id uint64) string {
	return fmt.Sprintf("%016x", id)
}

func parseRawFlowID(s string) (uint64, bool) {
	if len(s) == 0 {
		return 0, false
	}
	id, err := strconv.ParseUint(s, 16, 64)
	if err != nil || id == 0 {
		return 0, false
	}
	return id, true
}

type rawResumableFlow struct {
	id         uint64
	sw         *handlers.PumpSwapper
	g          *wsGeneration
	userConn   net.Conn
	entry      *flowSocketEntry
	remoteAddr string
	replay     bool

	mu      sync.Mutex
	born    time.Time
	epoch   uint64
	curDead <-chan struct{}
}

func (f *rawResumableFlow) setTunnel(born time.Time, dead <-chan struct{}) {
	f.mu.Lock()
	f.born = born
	f.epoch++
	f.curDead = dead
	f.mu.Unlock()
}

func (f *rawResumableFlow) currentTunnel() (time.Time, uint64, <-chan struct{}) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.born, f.epoch, f.curDead
}

func (f *rawResumableFlow) currentEpoch() uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.epoch
}

const localProxyMaxRTT = 10 * time.Millisecond

func isLocalProxyHop(c net.Conn) bool {
	p, ok := network.TCPPathInfo(c)
	return ok && p.RTT > 0 && p.RTT <= localProxyMaxRTT
}

func localProxyReplayGrower(grant *handlers.ReplayGrant, maxWindow int) func(int) int {
	return func(cur int) int {
		if cur*2 > maxWindow {
			return cur
		}
		return grant.Grow(cur)
	}
}

func (s *WsTransport) runRawResumableFlow(
	g *wsGeneration,
	ctx context.Context,
	tunnelConn *network.WebSocketConn,
	userConn net.Conn,
	bornAt time.Time,
	flowID uint64,
	remoteAddr string,
	grant *handlers.ReplayGrant,
	allowOffload bool,
	entry *flowSocketEntry,
) {
	var bulkCounted atomic.Bool
	defer func() {
		if bulkCounted.Load() {
			s.bulkFlows.Add(-1)
		}
	}()
	defer grant.Release()

	left, raw := tunnelConn.Detach()
	leg := handlers.NewDetachedRawConn(raw, left, func() { g.release(tunnelConn) })
	sw := handlers.NewPromotablePump(ctx, s.config.ProxyProtocol, userConn, handlers.NewHalfCloseConn(leg), s.logger, s.usageMonitor, userConn.LocalAddr().(*net.TCPAddr).Port, s.config.Sniffer)
	if sw == nil {
		leg.Close()
		return
	}
	if grant != nil {
		localProxy := isLocalProxyHop(raw)
		if localProxy {
			maxWindow := max(2*handlers.ReplayFlowStart, proclimits.SocketBufferCap()/2)
			sw.SetReplayGrower(localProxyReplayGrower(grant, maxWindow))
		} else {
			sw.SetReplayGrower(grant.Grow)
		}
		sw.SetReplayShrinker(grant.Shrink)
		sw.OnReplayEnd(grant.Release)
		if err := sw.EnableReplay(grant.Limit()); err != nil {
			s.logger.Errorf("raw resumable flow %016x: %v", flowID, err)
			sw.Abort()
			return
		}
		sw.SetResumeWindow(s.config.ResumeWindow)
		if allowOffload {
			// On a low-RTT local proxy hop (e.g. Nginx Ingress in front of a
			// container), keep hcAck end-to-end upload pacing active instead of
			// self-initiating hcRawSwitch so Ingress cannot buffer tens of MB
			// ahead of the WAN tunnel leg. Download still accepts hcRawSwitch
			// initiated by the peer.
			if !localProxy {
				sw.EnableRawSpliceOffload()
			}
			sw.OnRawOffload(func() {
				if bulkCounted.CompareAndSwap(false, true) {
					s.bulkFlows.Add(1)
					s.clampActiveFlowSockets(raw, userConn)
				}
			})
		}
	}

	f := &rawResumableFlow{
		id:         flowID,
		sw:         sw,
		g:          g,
		userConn:   userConn,
		entry:      entry,
		remoteAddr: remoteAddr,
		replay:     grant != nil,
		born:       bornAt,
		curDead:    leg.DeadCh(),
	}
	idHex := formatRawFlowID(flowID)
	s.flows.Store(idHex, f)
	defer s.flows.Delete(idHex)

	sw.Start()
	if grant != nil {
		g.start(func() { s.driveRawResume(ctx, f) })
	}
	if s.config.MaxConnAge > 0 {
		g.start(func() { s.rawRotateLoop(ctx, f) })
	}
	<-sw.DoneWait()
}

func (s *WsTransport) rawRotateLoop(ctx context.Context, f *rawResumableFlow) {
	for {
		born, epoch, _ := f.currentTunnel()
		due := born.Add(rotateAge(s.config.MaxConnAge))
		wait := time.Until(due)
		if wait < 0 {
			wait = 0
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-f.sw.DoneWait():
			timer.Stop()
			return
		case <-timer.C:
		}

		if f.currentEpoch() != epoch {
			continue
		}
		if f.sw.RawOffloaded() {
			return
		}

		var err error
		for attempt := 0; attempt < 3; attempt++ {
			if f.currentEpoch() != epoch {
				err = nil
				break
			}
			err = s.migrateRawFlow(ctx, f)
			if err == nil {
				s.moves.Add(1)
				break
			}
			if errors.Is(err, errFlowGone) {
				return
			}
			s.logger.Debugf("raw flow %016x planned move attempt %d failed: %v", f.id, attempt+1, err)
			if attempt < 2 {
				select {
				case <-ctx.Done():
					return
				case <-f.sw.DoneWait():
					return
				case <-time.After(time.Second):
				}
			}
		}

		if err != nil {
			if f.replay && !errors.Is(err, errNoTunnel) && time.Since(born) >= s.config.MaxConnAge {
				f.sw.Suspend()
			}
			select {
			case <-ctx.Done():
				return
			case <-f.sw.DoneWait():
				return
			case <-time.After(moveRetry):
			}
		}
	}
}

func (s *WsTransport) migrateRawFlow(ctx context.Context, f *rawResumableFlow) error {
	if !f.sw.Swappable() {
		return f.sw.Unswappable()
	}
	g := f.g
	tc, err := s.claimRawTunnelWithGen(ctx, g, 3*time.Second)
	if err != nil {
		return err
	}
	msg := fmt.Sprintf("%s%s|%d|%d", handlers.RawFlowReplayAttachPrefix, formatRawFlowID(f.id), utils.AttachDrained, 0)
	if err := tc.conn.WriteMessage(network.TextMessage, []byte(msg)); err != nil {
		tc.conn.Close()
		g.release(tc.conn)
		return err
	}
	left, raw := tc.conn.Detach()
	leg := handlers.NewDetachedRawConn(raw, left, func() { g.release(tc.conn) })
	_ = leg.SetDeadline(time.Now().Add(handlers.PromoteHandshakeTimeout / 2))
	accept, reason, err := utils.ReadAttachVerdict(leg)
	if err != nil {
		leg.Close()
		return err
	}
	if !accept {
		leg.Close()
		if reason == utils.AttachRejectUnknownFlow {
			return errFlowGone
		}
		return fmt.Errorf("%w (reason %d)", errAttachRefused, reason)
	}
	_ = leg.SetDeadline(time.Time{})

	return f.sw.Promote(ctx, []net.Conn{leg}, func() (net.Conn, error) {
		f.setTunnel(tc.born, leg.DeadCh())
		if f.entry != nil {
			f.entry.setTunnel(raw)
		}
		s.clampActiveFlowSockets(raw, f.userConn)
		return handlers.NewHalfCloseConn(leg), nil
	})
}

func (s *WsTransport) driveRawResume(ctx context.Context, f *rawResumableFlow) {
	for {
		_, _, deadCh := f.currentTunnel()
		select {
		case <-f.sw.SuspendedCh():
		case <-deadCh:
			_, _, curDead := f.currentTunnel()
			if curDead != deadCh {
				continue
			}
			if !f.sw.Suspend() {
				return
			}
		case <-f.sw.DoneWait():
			return
		case <-ctx.Done():
			return
		}

		backoff := 50 * time.Millisecond
		started := time.Now()
		needReq := true
		for attempt := 1; ; attempt++ {
			err := s.resumeRawOnce(ctx, f, needReq)
			if err == nil {
				s.moves.Add(1)
				s.logger.Debugf("raw flow %016x resumed after %v (%d attempt(s))", f.id, time.Since(started).Round(time.Millisecond), attempt)
				break
			}
			if errors.Is(err, errFlowGone) {
				f.sw.Abort()
				return
			}
			s.logger.Debugf("raw flow %016x: resume attempt %d: %v", f.id, attempt, err)
			maxBackoff := time.Second
			if errors.Is(err, errNoTunnel) {
				needReq = false
				maxBackoff = 4 * time.Second
			} else {
				needReq = true
			}
			select {
			case <-f.sw.DoneWait():
				return
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			if backoff < maxBackoff {
				backoff *= 2
				if backoff > maxBackoff {
					backoff = maxBackoff
				}
			}
		}
	}
}

func (s *WsTransport) resumeRawOnce(ctx context.Context, f *rawResumableFlow, requestNew bool) error {
	g := f.g
	tc, err := s.claimRawTunnelWithGenOpts(ctx, g, 2*time.Second, requestNew)
	if err != nil {
		return fmt.Errorf("%w: %v", errNoTunnel, err)
	}
	var flags byte
	if !f.sw.HeardFromPeer() {
		flags = utils.AttachFlagReopen
	}
	msg := fmt.Sprintf("%s%s|%d|%d", handlers.RawFlowReplayAttachPrefix, formatRawFlowID(f.id), utils.AttachResume, flags)
	if err := tc.conn.WriteMessage(network.TextMessage, []byte(msg)); err != nil {
		tc.conn.Close()
		g.release(tc.conn)
		return err
	}
	left, raw := tc.conn.Detach()
	leg := handlers.NewDetachedRawConn(raw, left, func() { g.release(tc.conn) })
	_ = leg.SetDeadline(time.Now().Add(resumeTryTimeout))
	accept, reason, err := utils.ReadAttachVerdict(leg)
	if err != nil {
		leg.Close()
		return err
	}
	if !accept {
		leg.Close()
		if reason == utils.AttachRejectNeverSeen && flags != 0 {
			return s.reopenRawFlow(ctx, f)
		}
		if reason == utils.AttachRejectUnknownFlow {
			return errFlowGone
		}
		return fmt.Errorf("%w (reason %d)", errAttachRefused, reason)
	}
	_ = leg.SetDeadline(time.Time{})

	rctx, cancel := context.WithTimeout(ctx, resumeTryTimeout)
	defer cancel()
	return f.sw.Resume(rctx, leg, func() (net.Conn, error) {
		f.setTunnel(tc.born, leg.DeadCh())
		if f.entry != nil {
			f.entry.setTunnel(raw)
		}
		s.clampActiveFlowSockets(raw, f.userConn)
		return handlers.NewHalfCloseConn(leg), nil
	})
}

func (s *WsTransport) reopenRawFlow(ctx context.Context, f *rawResumableFlow) error {
	g := f.g
	tc, err := s.claimRawTunnelWithGen(ctx, g, 2*time.Second)
	if err != nil {
		return err
	}
	msg := fmt.Sprintf("%s%s|%s", handlers.RawFlowReplayPrefix, formatRawFlowID(f.id), f.remoteAddr)
	if err := tc.conn.WriteMessage(network.TextMessage, []byte(msg)); err != nil {
		tc.conn.Close()
		g.release(tc.conn)
		return err
	}
	left, raw := tc.conn.Detach()
	leg := handlers.NewDetachedRawConn(raw, left, func() { g.release(tc.conn) })
	rctx, cancel := context.WithTimeout(ctx, resumeTryTimeout)
	defer cancel()
	err = f.sw.Reopen(rctx, func() (net.Conn, error) {
		f.setTunnel(tc.born, leg.DeadCh())
		if f.entry != nil {
			f.entry.setTunnel(raw)
		}
		s.clampActiveFlowSockets(raw, f.userConn)
		return handlers.NewHalfCloseConn(leg), nil
	})
	if err != nil {
		leg.Close()
		return err
	}
	s.logger.Debugf("raw flow %016x opened again on another connection: the client had not seen it", f.id)
	return nil
}
