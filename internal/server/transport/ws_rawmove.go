package transport

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"time"

	"github.com/musix/backhaul/internal/utils/handlers"
	"github.com/musix/backhaul/internal/utils/network"
)

// newRawFlowID returns a random identifier for a flow that can be moved.
func newRawFlowID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// errNoTunnel: no idle connection able to carry the flow turned up in time.
var errNoTunnel = errors.New("no idle raw connection to move the flow to")

// moveRetry is how long a flow waits before trying again after a move that did
// not happen (no idle connection, or the other end gave up).
const moveRetry = 2 * time.Second

// resumeLoop moves one raw flow to a fresh connection each time the one it is on
// gets near the age at which a CDN would cut it (the rotation age, see
// RotationPlan), so a flow outlives that limit. It runs for the life of the flow.
func (s *WsTransport) resumeLoop(ctx context.Context, g *wsGeneration, f *handlers.RawFlow, entry *flowSocketEntry) {
	for {
		due := f.CurrentBorn().Add(rotateAge(s.config.MaxConnAge))
		for {
			wait := time.Until(due)
			if wait < 0 {
				wait = 0
			}
			select {
			case <-ctx.Done():
				return
			case <-f.Done():
				return
			case <-time.After(wait):
			}
			err := s.moveFlow(ctx, g, f, entry)
			if err == nil {
				s.moves.Add(1)
				break // scheduled again from the new connection's age
			}
			if errors.Is(err, handlers.ErrFlowCut) {
				s.logger.Debugf("raw flow %s was cut while moving: %v", f.ID(), err)
				return
			}
			s.logger.Tracef("raw flow %s not moved: %v", f.ID(), err)
			due = time.Now().Add(moveRetry)
		}
	}
}

// moveFlow takes an idle connection from the pool, tells the client that it now
// carries flow f, and runs the move on it.
func (s *WsTransport) moveFlow(ctx context.Context, g *wsGeneration, f *handlers.RawFlow, entry *flowSocketEntry) error {
	tc, err := s.claimRawTunnelWithGen(ctx, g, 3*time.Second)
	if err != nil {
		return err
	}
	if err := tc.conn.WriteMessage(network.TextMessage, []byte(handlers.RawFlowResumePrefix+f.ID())); err != nil {
		tc.conn.Close()
		g.release(tc.conn)
		return err
	}
	left, raw := tc.conn.Detach()
	err = f.Swap(&handlers.RawTunnel{Conn: raw, Left: left, Born: tc.born})
	if err != nil {
		g.release(tc.conn)
		return err
	}
	if entry != nil {
		entry.setTunnel(raw)
		s.clampActiveFlowSockets(entry.conns())
	} else {
		s.clampActiveFlowSockets(raw)
	}
	go func() {
		<-f.Done()
		g.release(tc.conn)
	}()
	return nil
}

func (s *WsTransport) requeueOrClose(g *wsGeneration, tc TunnelChannel) {
	select {
	case s.tunnelChannel <- tc:
	default:
		tc.conn.Close()
		g.release(tc.conn)
	}
}

func (s *WsTransport) tryLockTunnel(ctx context.Context, g *wsGeneration, tc *TunnelChannel, deadline time.Time) bool {
	if tc.isRetired() {
		return false
	}
	close(tc.ping)
	_ = tc.conn.NetConn().SetDeadline(deadline)
	if !tc.acquire(ctx, deadline) {
		if tc.isRetired() {
			return false
		}
		_ = tc.conn.NetConn().SetDeadline(time.Time{})
		tc.conn.Close()
		g.release(tc.conn)
		return false
	}
	_ = tc.conn.NetConn().SetDeadline(time.Time{})
	return true
}

// claimRawTunnel takes an idle pool connection that can carry raw flows,
// preferring the freshest available connection and retiring aged ones so a
// move/resume never lands on a connection about to be rotated or cut by a CDN.
func (s *WsTransport) claimRawTunnel(ctx context.Context, wait time.Duration) (*TunnelChannel, error) {
	return s.claimRawTunnelWithGen(ctx, s.gen, wait)
}

func (s *WsTransport) claimRawTunnelWithGen(ctx context.Context, g *wsGeneration, wait time.Duration) (*TunnelChannel, error) {
	return s.claimRawTunnelWithGenOpts(ctx, g, wait, true)
}

func (s *WsTransport) claimRawTunnelWithGenOpts(ctx context.Context, g *wsGeneration, wait time.Duration, requestNew bool) (*TunnelChannel, error) {
	deadline := time.Now().Add(wait)
	timer := time.NewTimer(wait)
	defer timer.Stop()

	if requestNew {
		// Ask the client for a replacement up front: the pool may be empty or aged.
		select {
		case s.reqNewConnChan <- struct{}{}:
		default:
		}
	}

	maxAge := s.config.MaxConnAge
	retireCutoff := maxAge * 4 / 5
	freshCutoff := maxAge / 2

	var bestFresh *TunnelChannel
	var fallback *TunnelChannel

	// Drain a snapshot of currently queued connections to pick the youngest
	// fresh raw-capable connection and retire any already-aged ones.
	n := len(s.tunnelChannel)
	for i := 0; i < n; i++ {
		var tc TunnelChannel
		select {
		case tc = <-s.tunnelChannel:
		default:
			i = n
			continue
		}
		if tc.isRetired() {
			continue
		}
		if maxAge > 0 && time.Since(tc.born) >= retireCutoff {
			if s.closeIdleTunnel(&tc) {
				g.release(tc.conn)
			}
			continue
		}
		if !tc.rawOK {
			s.requeueOrClose(g, tc)
			continue
		}
		if maxAge <= 0 || time.Since(tc.born) < freshCutoff {
			if bestFresh == nil || tc.born.After(bestFresh.born) {
				if bestFresh != nil {
					s.requeueOrClose(g, *bestFresh)
				}
				copyTC := tc
				bestFresh = &copyTC
			} else {
				s.requeueOrClose(g, tc)
			}
		} else {
			if fallback == nil || tc.born.After(fallback.born) {
				if fallback != nil {
					s.requeueOrClose(g, *fallback)
				}
				copyTC := tc
				fallback = &copyTC
			} else {
				s.requeueOrClose(g, tc)
			}
		}
	}

	if bestFresh != nil {
		if s.tryLockTunnel(ctx, g, bestFresh, deadline) {
			if fallback != nil {
				s.requeueOrClose(g, *fallback)
			}
			return bestFresh, nil
		}
	}

	for {
		select {
		case <-ctx.Done():
			if fallback != nil {
				s.requeueOrClose(g, *fallback)
			}
			return nil, ctx.Err()
		case <-timer.C:
			if fallback != nil && !fallback.isRetired() {
				if s.tryLockTunnel(ctx, g, fallback, time.Now().Add(500*time.Millisecond)) {
					return fallback, nil
				}
			}
			return nil, errNoTunnel
		case tc := <-s.tunnelChannel:
			if tc.isRetired() {
				continue
			}
			if maxAge > 0 && time.Since(tc.born) >= retireCutoff {
				if s.closeIdleTunnel(&tc) {
					g.release(tc.conn)
				}
				continue
			}
			if !tc.rawOK {
				s.requeueOrClose(g, tc)
				time.Sleep(5 * time.Millisecond)
				continue
			}
			if maxAge <= 0 || time.Since(tc.born) < freshCutoff {
				if s.tryLockTunnel(ctx, g, &tc, deadline) {
					if fallback != nil {
						s.requeueOrClose(g, *fallback)
					}
					return &tc, nil
				}
				continue
			}
			if fallback == nil || tc.born.After(fallback.born) {
				if fallback != nil {
					s.requeueOrClose(g, *fallback)
				}
				copyTC := tc
				fallback = &copyTC
			} else {
				s.requeueOrClose(g, tc)
			}
		}
	}
}
