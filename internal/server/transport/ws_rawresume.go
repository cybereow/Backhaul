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

	"github.com/musix/backhaul/config"
	"github.com/musix/backhaul/internal/utils"
	"github.com/musix/backhaul/internal/utils/handlers"
	"github.com/musix/backhaul/internal/utils/network"
)

func formatRawFlowID(id uint64) string {
	return fmt.Sprintf("%016x", id)
}

// negotiateRaw3 decides whether a raw flow should use RAW3, whether in-place
// hcRawSwitch splice offload is permitted, and whether the client advertised
// only the legacy pre-RAW3O offload bit (1<<2).
//
// Pre-RAW3O clients do not recognize "RAW3O|" and unconditionally enable
// hcRawSwitch offload on "RAW3|". Falling back to "RAW3N|" avoids both the
// unknown-prefix error and an aborted bulk flow on unsolicited hcRawSwitch.
func negotiateRaw3(useRaw, wantResume bool, mode config.TransportType, rawReplay string, resumeWindow time.Duration, caps uint32) (useRaw3, allowOffload, legacyOffloadClient bool) {
	useRaw3 = useRaw && wantResume && rawReplay != "off" && resumeWindow >= 0 && caps&handlers.CapRawReplay != 0
	if !useRaw3 {
		return false, false, false
	}
	hasNegotiatedOffload := caps&handlers.CapRawSpliceOffload != 0
	legacyOffloadClient = caps&handlers.CapRawSpliceOffloadLegacy != 0 && !hasNegotiatedOffload
	allowOffload = mode == config.WS && rawReplay != "always" && hasNegotiatedOffload
	return true, allowOffload, legacyOffloadClient
}

func raw3OpenMessage(flowID uint64, remoteAddr string, withReplay, allowOffload bool) string {
	prefix := handlers.RawFlowNoReplayPrefix
	if withReplay {
		prefix = handlers.RawFlowReplayPrefix
		if allowOffload {
			prefix = handlers.RawFlowReplayOffloadPrefix
		}
	}
	return prefix + formatRawFlowID(flowID) + "|" + remoteAddr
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
	id           uint64
	sw           *handlers.PumpSwapper
	g            *wsGeneration
	userConn     net.Conn
	entry        *flowSocketEntry
	remoteAddr   string
	replay       bool
	allowOffload bool

	mu      sync.Mutex
	born    time.Time
	epoch   uint64
	curDead <-chan struct{}

	bulkTried         atomic.Bool
	stripeLegsClaimed atomic.Int32
	pendingExtraSlots atomic.Int32
}

func (f *rawResumableFlow) consumePendingExtraSlot() bool {
	for {
		cur := f.pendingExtraSlots.Load()
		if cur <= 0 {
			return false
		}
		if f.pendingExtraSlots.CompareAndSwap(cur, cur-1) {
			return true
		}
	}
}

func (f *rawResumableFlow) ownStripeLegSlot(total *atomic.Int32, preReserved bool) func() {
	if !preReserved {
		total.Add(1)
	}
	f.stripeLegsClaimed.Add(1)
	var once sync.Once
	return func() {
		once.Do(func() {
			f.releaseOneStripeLeg(total)
		})
	}
}

func (f *rawResumableFlow) releaseOneStripeLeg(total *atomic.Int32) {
	for {
		cur := f.stripeLegsClaimed.Load()
		if cur <= 0 {
			return
		}
		if f.stripeLegsClaimed.CompareAndSwap(cur, cur-1) {
			total.Add(-1)
			return
		}
	}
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
		sw.SetReplayGrower(grant.Grow)
		sw.SetReplayShrinker(grant.Shrink)
		sw.OnReplayEnd(grant.Release)
		if err := sw.EnableReplay(grant.Limit()); err != nil {
			s.logger.Errorf("raw resumable flow %016x: %v", flowID, err)
			sw.Abort()
			return
		}
		sw.SetResumeWindow(s.config.ResumeWindow)
		if allowOffload {
			sw.EnableRawSpliceOffload()
			sw.OnRawOffload(func() {
				if bulkCounted.CompareAndSwap(false, true) {
					s.bulkFlows.Add(1)
					s.clampActiveFlowSockets(raw, userConn)
				}
			})
		}
	}

	f := &rawResumableFlow{
		id:           flowID,
		sw:           sw,
		g:            g,
		userConn:     userConn,
		entry:        entry,
		remoteAddr:   remoteAddr,
		replay:       grant != nil,
		allowOffload: allowOffload,
		born:         bornAt,
		curDead:      leg.DeadCh(),
	}
	if allowOffload && (s.config.RawStripe >= 2 || s.config.RawSplitDir) {
		sw.OnBulkTrigger(func() bool {
			if f.bulkTried.CompareAndSwap(false, true) {
				g.start(func() { s.promoteRawBulk(ctx, f) })
			}
			return true
		})
	}
	defer func() {
		if n := f.pendingExtraSlots.Swap(0); n > 0 {
			s.activeStripeLegs.Add(-n)
		}
		if n := f.stripeLegsClaimed.Swap(0); n > 0 {
			s.activeStripeLegs.Add(-n)
		}
	}()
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

// rawRotateRetryDelay computes exponential backoff for consecutive failed
// planned-move cycles, bounded dynamically by maxAge/2 so a stuck flow does
// not hammer the shared tunnel pool every moveRetry forever.
func rawRotateRetryDelay(base, maxAge time.Duration, failures int) time.Duration {
	if base <= 0 {
		base = moveRetry
	}
	capDelay := base
	if maxAge > 0 && maxAge/2 > capDelay {
		capDelay = maxAge / 2
	}
	if failures <= 1 {
		return base
	}
	d := base
	for i := 1; i < failures && d < capDelay; i++ {
		if d > capDelay/2 {
			d = capDelay
			break
		}
		d *= 2
	}
	if d > capDelay {
		return capDelay
	}
	return d
}

func (s *WsTransport) rawRotateLoop(ctx context.Context, f *rawResumableFlow) {
	consecutiveFailures := 0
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
			consecutiveFailures = 0
			continue
		}
		if f.sw.RawOffloaded() {
			return
		}

		var err error
		for attempt := 0; attempt < 3; attempt++ {
			if f.currentEpoch() != epoch {
				err = nil
				consecutiveFailures = 0
				break
			}
			err = s.migrateRawFlow(ctx, f)
			if err == nil {
				consecutiveFailures = 0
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
			consecutiveFailures++
			if f.replay && !errors.Is(err, errNoTunnel) && time.Since(born) >= s.config.MaxConnAge {
				f.sw.Suspend()
			}
			retryWait := rawRotateRetryDelay(moveRetry, s.config.MaxConnAge, consecutiveFailures)
			select {
			case <-ctx.Done():
				return
			case <-f.sw.DoneWait():
				return
			case <-time.After(retryWait):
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
		lastReq := time.Time{}
		for attempt := 1; ; attempt++ {
			// Request a fresh tunnel on the first attempt and periodically on
			// subsequent attempts if the pool still cannot yield a raw tunnel
			// (e.g. a nonblocking request was dropped or the idle pool holds
			// framed-only connections).
			needReq := lastReq.IsZero() || time.Since(lastReq) >= max(backoff, time.Second)
			if needReq {
				lastReq = time.Now()
			}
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
				maxBackoff = 4 * time.Second
			} else {
				lastReq = time.Time{}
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
	msg := raw3OpenMessage(f.id, f.remoteAddr, f.replay, f.allowOffload)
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

func (s *WsTransport) reserveStripeLegs(rawStripe int) int {
	if rawStripe < 2 {
		return 0
	}
	maxTotalLegs := int32(rawStripe * 2)
	for {
		used := s.activeStripeLegs.Load()
		if used >= maxTotalLegs {
			return 0
		}
		nTarget := rawStripe
		if used >= int32(rawStripe) {
			nTarget = max(2, rawStripe/2)
		}
		if rem := int(maxTotalLegs - used); nTarget > rem {
			nTarget = rem
		}
		if nTarget < 2 {
			return 0
		}
		if nTarget > 15 {
			nTarget = 15
		}
		if s.activeStripeLegs.CompareAndSwap(used, used+int32(nTarget)) {
			return nTarget
		}
	}
}

func (s *WsTransport) tryReserveExtraStripeLeg(rawStripe int) bool {
	if rawStripe < 2 || len(s.tunnelChannel) <= 2 {
		return false
	}
	maxTotalLegs := int32(rawStripe * 2)
	if maxTotalLegs > 15 {
		maxTotalLegs = 15
	}
	for {
		used := s.activeStripeLegs.Load()
		if used >= maxTotalLegs {
			return false
		}
		if s.activeStripeLegs.CompareAndSwap(used, used+1) {
			return true
		}
	}
}

func (s *WsTransport) tryReserveReplacementStripeLeg(rawStripe int) bool {
	if rawStripe < 2 {
		return false
	}
	// Allow bounded make-before-break overlap up to one full extra cohort while
	// retiring legs drain cleanly before close.
	maxTotalLegs := int32(rawStripe * 3)
	if maxTotalLegs > 30 {
		maxTotalLegs = 30
	}
	for {
		used := s.activeStripeLegs.Load()
		if used >= maxTotalLegs {
			return false
		}
		if s.activeStripeLegs.CompareAndSwap(used, used+1) {
			return true
		}
	}
}

func (s *WsTransport) promoteRawBulk(ctx context.Context, f *rawResumableFlow) {
	if !f.sw.Swappable() {
		return
	}
	g := f.g
	remotePort := 0
	if ta, ok := f.userConn.LocalAddr().(*net.TCPAddr); ok {
		remotePort = ta.Port
	}

	if s.config.RawStripe >= 2 {
		if len(s.tunnelChannel) < 2 {
			select {
			case s.reqNewConnChan <- struct{}{}:
			default:
			}
			f.sw.ClearBulkTrigger()
			return
		}
		nTarget := s.reserveStripeLegs(s.config.RawStripe)
		if nTarget < 2 {
			f.sw.RequestRawOffload()
			return
		}
		reserved := int32(nTarget)
		defer func() {
			if reserved > 0 {
				s.activeStripeLegs.Add(-reserved)
			}
		}()
		type claimedLeg struct {
			tc  *TunnelChannel
			leg *handlers.DetachedRawConn
			raw net.Conn
		}
		initTarget := nTarget
		if initTarget > 4 {
			initTarget = 4
		}
		claimed := make([]claimedLeg, 0, initTarget)
		for i := 0; i < initTarget; i++ {
			if len(claimed) >= 2 && len(s.tunnelChannel) <= 1 {
				break
			}
			tc, err := s.claimRawTunnelWithGen(ctx, g, 1500*time.Millisecond)
			if err != nil {
				break
			}
			claimed = append(claimed, claimedLeg{tc: tc})
		}
		if len(claimed) < 2 {
			for _, c := range claimed {
				c.tc.conn.Close()
				g.release(c.tc.conn)
			}
			f.sw.ClearBulkTrigger()
			return
		}

		actualCount := byte(len(claimed))
		verdictOK := make([]bool, len(claimed))
		var vwg sync.WaitGroup
		for i := range claimed {
			flags := actualCount
			if i == 0 {
				flags |= utils.AttachFlagPrimary
			}
			if s.config.RawSplitDir {
				flags |= utils.AttachFlagSplitDir
			}
			msg := fmt.Sprintf("%s%s|%d|%d", handlers.RawFlowReplayAttachPrefix, formatRawFlowID(f.id), utils.AttachSpliceStripe, flags)
			if err := claimed[i].tc.conn.WriteMessage(network.TextMessage, []byte(msg)); err != nil {
				claimed[i].tc.conn.Close()
				g.release(claimed[i].tc.conn)
				continue
			}
			left, raw := claimed[i].tc.conn.Detach()
			reserved--
			releaseSlot := f.ownStripeLegSlot(&s.activeStripeLegs, true)
			connRef := claimed[i].tc.conn
			if f.entry != nil {
				f.entry.addExtra(raw)
			}
			leg := handlers.NewDetachedRawConn(raw, left, func() {
				if f.entry != nil {
					f.entry.removeExtra(raw)
				}
				releaseSlot()
				g.release(connRef)
			})
			claimed[i].leg = leg
			claimed[i].raw = raw
			vwg.Add(1)
			go func(idx int, l *handlers.DetachedRawConn) {
				defer vwg.Done()
				_ = l.SetDeadline(time.Now().Add(handlers.PromoteHandshakeTimeout / 2))
				accept, _, err := utils.ReadAttachVerdict(l)
				if err == nil && accept {
					_ = l.SetDeadline(time.Time{})
					verdictOK[idx] = true
				}
			}(i, leg)
		}
		vwg.Wait()

		allOK := true
		for _, ok := range verdictOK {
			if !ok {
				allOK = false
				break
			}
		}
		if !allOK {
			for _, c := range claimed {
				if c.leg != nil {
					c.leg.Close()
				}
			}
			f.sw.ClearBulkTrigger()
			return
		}

		legs := make([]net.Conn, len(claimed))
		specs := make([]handlers.SpliceStripeLegSpec, len(claimed))
		for i, c := range claimed {
			legs[i] = c.leg
			specs[i] = handlers.SpliceStripeLegSpec{Conn: c.leg, Born: c.tc.born, Dir: network.DirAny}
			s.clampStripeFlowSockets(c.raw)
		}
		s.clampActiveFlowSockets(f.userConn)

		upBaseline, _ := f.sw.BaselineRates()
		claimExtraLeg := func(rctx context.Context, preReserved bool) (net.Conn, time.Time, bool, error) {
			reservedHere := false
			if !preReserved {
				if !s.tryReserveReplacementStripeLeg(s.config.RawStripe) {
					return nil, time.Time{}, false, errNoTunnel
				}
				reservedHere = true
			}
			tc, err := s.claimRawTunnelWithGen(rctx, g, 2*time.Second)
			if err != nil {
				if reservedHere {
					s.activeStripeLegs.Add(-1)
				}
				return nil, time.Time{}, false, err
			}
			msg := fmt.Sprintf("%s%s|%d|%d", handlers.RawFlowReplayAttachPrefix, formatRawFlowID(f.id), utils.AttachSpliceAddLeg, 0)
			if err := tc.conn.WriteMessage(network.TextMessage, []byte(msg)); err != nil {
				tc.conn.Close()
				g.release(tc.conn)
				if reservedHere {
					s.activeStripeLegs.Add(-1)
				}
				return nil, time.Time{}, false, err
			}
			left, raw := tc.conn.Detach()
			releaseSlot := f.ownStripeLegSlot(&s.activeStripeLegs, preReserved || reservedHere)
			if f.entry != nil {
				f.entry.addExtra(raw)
			}
			leg := handlers.NewDetachedRawConn(raw, left, func() {
				if f.entry != nil {
					f.entry.removeExtra(raw)
				}
				releaseSlot()
				g.release(tc.conn)
			})
			_ = leg.SetDeadline(time.Now().Add(handlers.PromoteHandshakeTimeout / 2))
			accept, _, err := utils.ReadAttachVerdict(leg)
			if err != nil || !accept {
				leg.Close()
				if err != nil {
					return nil, time.Time{}, true, err
				}
				return nil, time.Time{}, true, errAttachRefused
			}
			_ = leg.SetDeadline(time.Time{})
			s.clampStripeFlowSockets(raw)
			s.clampActiveFlowSockets(f.userConn)
			return leg, tc.born, true, nil
		}
		requestAddLeg := func(rctx context.Context, dir network.DialDirection) (net.Conn, time.Time, error) {
			preReserved := f.consumePendingExtraSlot()
			leg, born, slotConsumed, err := claimExtraLeg(rctx, preReserved)
			if err != nil && preReserved && !slotConsumed {
				f.pendingExtraSlots.Add(1)
			}
			return leg, born, err
		}
		var createdPump *handlers.SpliceStripePump
		maxLegs := s.config.RawStripe * 2
		if maxLegs > 15 {
			maxLegs = 15
		}
		err := f.sw.Promote(ctx, legs, func() (net.Conn, error) {
			pump := handlers.NewSpliceStripePump(handlers.SpliceStripeConfig{
				MaxConnAge:      s.config.MaxConnAge,
				BaselineSendBps: upBaseline,
				MaxLegs:         maxLegs,
				Usage:           s.usageMonitor,
				RemotePort:      remotePort,
				Sniffer:         s.config.Sniffer,
				Logger:          s.logger,
				RequestLeg:      requestAddLeg,
				TryReserveExtraLeg: func() bool {
					if !s.tryReserveExtraStripeLeg(s.config.RawStripe) {
						return false
					}
					f.pendingExtraSlots.Add(1)
					return true
				},
				ReleaseExtraLeg: func() {
					if f.consumePendingExtraSlot() {
						s.activeStripeLegs.Add(-1)
					}
				},
			}, specs)
			createdPump = pump
			return handlers.AsDirectPumpConn(pump), nil
		})
		if err != nil {
			for _, c := range claimed {
				c.leg.Close()
			}
			f.sw.ClearBulkTrigger()
		} else {
			extra := reserved
			reserved = 0
			if f.entry != nil {
				f.entry.setTunnel(nil)
			}
			s.moves.Add(1)
			s.logger.Infof("raw flow %016x promoted to %d-leg zero-copy splice stripe", f.id, len(claimed))
			if extra > 0 && createdPump != nil {
				g.start(func() {
					remaining := extra
					added := 0
					defer func() {
						if remaining > 0 {
							s.activeStripeLegs.Add(-remaining)
						}
						if added > 0 {
							s.logger.Infof("raw flow %016x scaled up to %d-leg zero-copy splice stripe", f.id, f.stripeLegsClaimed.Load())
						}
					}()
					scaleCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
					defer cancel()
					retries := int(extra)
					for remaining > 0 {
						select {
						case s.reqNewConnChan <- struct{}{}:
						default:
						}
						ready := false
						for !ready {
							if len(s.tunnelChannel) > 1 {
								ready = true
								break
							}
							t := time.NewTimer(50 * time.Millisecond)
							select {
							case <-t.C:
							case <-scaleCtx.Done():
								t.Stop()
								return
							case <-f.sw.DoneWait():
								t.Stop()
								return
							}
						}
						leg, born, slotConsumed, err := claimExtraLeg(scaleCtx, true)
						if slotConsumed {
							remaining--
						}
						if err != nil {
							if scaleCtx.Err() == nil && retries > 0 {
								retries--
								continue
							}
							return
						}
						if err := createdPump.AddLeg(leg, born, network.DirAny); err != nil {
							leg.Close()
							return
						}
						added++
					}
				})
			} else if extra > 0 {
				s.activeStripeLegs.Add(-extra)
			}
		}
		return
	}

	if s.config.RawSplitDir {
		tcUp, err1 := s.claimRawTunnelWithGen(ctx, g, 1500*time.Millisecond)
		if err1 != nil {
			f.sw.ClearBulkTrigger()
			return
		}
		tcDown, err2 := s.claimRawTunnelWithGen(ctx, g, 1500*time.Millisecond)
		if err2 != nil {
			tcUp.conn.Close()
			g.release(tcUp.conn)
			f.sw.ClearBulkTrigger()
			return
		}

		msgUp := fmt.Sprintf("%s%s|%d|0", handlers.RawFlowReplayAttachPrefix, formatRawFlowID(f.id), utils.AttachSplitDir)
		msgDown := fmt.Sprintf("%s%s|%d|1", handlers.RawFlowReplayAttachPrefix, formatRawFlowID(f.id), utils.AttachSplitDir)
		if err := tcUp.conn.WriteMessage(network.TextMessage, []byte(msgUp)); err != nil {
			tcUp.conn.Close()
			g.release(tcUp.conn)
			tcDown.conn.Close()
			g.release(tcDown.conn)
			f.sw.ClearBulkTrigger()
			return
		}
		if err := tcDown.conn.WriteMessage(network.TextMessage, []byte(msgDown)); err != nil {
			tcUp.conn.Close()
			g.release(tcUp.conn)
			tcDown.conn.Close()
			g.release(tcDown.conn)
			f.sw.ClearBulkTrigger()
			return
		}
		leftUp, rawUp := tcUp.conn.Detach()
		if f.entry != nil {
			f.entry.addExtra(rawUp)
		}
		upLeg := handlers.NewDetachedRawConn(rawUp, leftUp, func() {
			if f.entry != nil {
				f.entry.removeExtra(rawUp)
			}
			g.release(tcUp.conn)
		})
		leftDown, rawDown := tcDown.conn.Detach()
		if f.entry != nil {
			f.entry.addExtra(rawDown)
		}
		downLeg := handlers.NewDetachedRawConn(rawDown, leftDown, func() {
			if f.entry != nil {
				f.entry.removeExtra(rawDown)
			}
			g.release(tcDown.conn)
		})

		var okUp, okDown bool
		var vwg sync.WaitGroup
		vwg.Add(2)
		go func() {
			defer vwg.Done()
			_ = upLeg.SetDeadline(time.Now().Add(handlers.PromoteHandshakeTimeout / 2))
			accept, _, err := utils.ReadAttachVerdict(upLeg)
			if err == nil && accept {
				_ = upLeg.SetDeadline(time.Time{})
				okUp = true
			}
		}()
		go func() {
			defer vwg.Done()
			_ = downLeg.SetDeadline(time.Now().Add(handlers.PromoteHandshakeTimeout / 2))
			accept, _, err := utils.ReadAttachVerdict(downLeg)
			if err == nil && accept {
				_ = downLeg.SetDeadline(time.Time{})
				okDown = true
			}
		}()
		vwg.Wait()
		if !okUp || !okDown {
			upLeg.Close()
			downLeg.Close()
			f.sw.ClearBulkTrigger()
			return
		}
		s.clampActiveFlowSockets(rawUp, f.userConn)
		s.clampActiveFlowSockets(rawDown, f.userConn)
		err := f.sw.Promote(ctx, []net.Conn{upLeg, downLeg}, func() (net.Conn, error) {
			return handlers.AsDirectPumpConn(handlers.NewSplitDirPump(upLeg, downLeg, s.usageMonitor, remotePort, s.config.Sniffer)), nil
		})
		if err != nil {
			upLeg.Close()
			downLeg.Close()
			f.sw.ClearBulkTrigger()
		} else {
			if f.entry != nil {
				f.entry.setTunnel(nil)
			}
			s.moves.Add(1)
			s.logger.Infof("raw flow %016x promoted to split-direction zero-copy legs", f.id)
		}
	}
}
