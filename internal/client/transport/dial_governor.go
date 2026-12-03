package transport

import (
	"context"
	"errors"
	"math/rand"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/musix/backhaul/internal/utils/network"
)

type dialKind int

const (
	dialKindControl dialKind = iota
	dialKindTunnel
	dialKindProbe
)

const (
	minDialLaunchGap = 10 * time.Millisecond
	minRTTWindow     = 5 * time.Minute
)

// dialGovernor coordinates all outbound ws/wss dials (control, tunnel, probe)
// using TCP-style self-tuning congestion control driven by live network signals:
//   - Capacity ceiling (maxCwnd) is derived from idleCeiling(poolSize, 0).
//   - Launch pacing is derived from srtt / cwnd (no fixed dials/sec cap).
//   - Early RTT inflation (dialDur > 2.5*minDialRTT + 150ms) triggers
//     pre-emptive ssthresh/cwnd reduction before 429/timeout occurs.
//   - Explicit HTTP Retry-After headers are honored directly on 429/503.
//   - When control is down, all tunnel and probe dials are suppressed.
type dialGovernor struct {
	enabled     atomic.Bool
	controlDown atomic.Bool

	mu           sync.Mutex
	initCwnd     float64
	maxCwnd      float64
	cwnd         float64
	ssthresh     float64
	srtt         time.Duration
	minDialRTT   time.Duration
	minRTTAt     time.Time
	inFlight     int
	nextAt       time.Time
	backoffUntil time.Time
	failures     int
	lastFailAt   time.Time
	probing      bool
	wake         chan struct{}
}

func newDialGovernor(enabled bool, poolSize, numEndpoints int) *dialGovernor {
	initCwnd := float64(max(2, numEndpoints))
	maxCwnd := float64(max(2, idleCeiling(poolSize, 0)))
	if initCwnd > maxCwnd {
		initCwnd = maxCwnd
	}
	g := &dialGovernor{
		initCwnd: initCwnd,
		maxCwnd:  maxCwnd,
		cwnd:     initCwnd,
		wake:     make(chan struct{}),
	}
	g.enabled.Store(enabled)
	return g
}

func (g *dialGovernor) isEnabled() bool {
	return g != nil && g.enabled.Load()
}

func (g *dialGovernor) setEnabled(v bool) {
	if g == nil {
		return
	}
	g.enabled.Store(v)
	g.mu.Lock()
	g.notifyLocked()
	g.mu.Unlock()
}

func (g *dialGovernor) configure(enabled bool, poolSize, numEndpoints int) {
	if g == nil {
		return
	}
	initCwnd := float64(max(2, numEndpoints))
	maxCwnd := float64(max(2, idleCeiling(poolSize, 0)))
	if initCwnd > maxCwnd {
		initCwnd = maxCwnd
	}
	g.controlDown.Store(false)
	g.enabled.Store(enabled)
	g.mu.Lock()
	g.initCwnd = initCwnd
	g.maxCwnd = maxCwnd
	g.cwnd = initCwnd
	g.ssthresh = 0
	g.srtt = 0
	g.minDialRTT = 0
	g.minRTTAt = time.Time{}
	g.nextAt = time.Time{}
	g.backoffUntil = time.Time{}
	g.failures = 0
	g.lastFailAt = time.Time{}
	g.probing = false
	g.notifyLocked()
	g.mu.Unlock()
}

func (g *dialGovernor) notifyLocked() {
	close(g.wake)
	g.wake = make(chan struct{})
}

func (g *dialGovernor) setControlDown(down bool) {
	if g == nil {
		return
	}
	g.controlDown.Store(down)
	if !down {
		g.mu.Lock()
		g.notifyLocked()
		g.mu.Unlock()
	}
}

func (g *dialGovernor) reset() {
	if g == nil {
		return
	}
	g.controlDown.Store(false)
	g.mu.Lock()
	g.cwnd = g.initCwnd
	g.ssthresh = 0
	g.srtt = 0
	g.minDialRTT = 0
	g.minRTTAt = time.Time{}
	g.nextAt = time.Time{}
	g.backoffUntil = time.Time{}
	g.failures = 0
	g.lastFailAt = time.Time{}
	g.probing = false
	g.notifyLocked()
	g.mu.Unlock()
}

func (g *dialGovernor) failing() bool {
	if !g.isEnabled() {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.failures > 0
}

func (g *dialGovernor) canStartTunnel(now time.Time) bool {
	if g == nil {
		return true
	}
	if g.controlDown.Load() {
		return false
	}
	if !g.isEnabled() {
		return true
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if now.Before(g.backoffUntil) {
		return false
	}
	if g.failures > 0 && g.probing {
		return false
	}
	return true
}

func (g *dialGovernor) releaseSlot(isProbe bool, cancelProbe bool) {
	g.mu.Lock()
	if g.inFlight > 0 {
		g.inFlight--
	}
	if cancelProbe && isProbe {
		g.probing = false
	}
	g.notifyLocked()
	g.mu.Unlock()
}

func (g *dialGovernor) cancelProbe(isProbe bool) {
	if g == nil || !isProbe {
		return
	}
	g.mu.Lock()
	g.probing = false
	g.notifyLocked()
	g.mu.Unlock()
}

func (g *dialGovernor) onSuccess(now time.Time, dialDur time.Duration) {
	if !g.isEnabled() {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()

	g.probing = false
	if dialDur > 0 {
		if g.minDialRTT == 0 || dialDur < g.minDialRTT || now.Sub(g.minRTTAt) > minRTTWindow {
			g.minDialRTT = dialDur
			g.minRTTAt = now
		}
		if g.srtt == 0 {
			g.srtt = dialDur
		} else {
			g.srtt = (g.srtt*4 + dialDur) / 5
		}
	}

	if g.failures > 0 {
		g.failures /= 2
		if g.failures > 0 {
			probeWait := g.srtt
			if probeWait < 500*time.Millisecond {
				probeWait = 500 * time.Millisecond
			}
			g.backoffUntil = now.Add(probeWait)
		} else {
			g.backoffUntil = time.Time{}
		}
		g.notifyLocked()
		return
	}

	g.backoffUntil = time.Time{}

	// Early congestion signal: handshake RTT spiked well above baseline
	// (edge queueing handshakes before explicit 429/timeout).
	if dialDur > 0 && g.minDialRTT > 0 && dialDur > g.minDialRTT*5/2 && dialDur-g.minDialRTT > 150*time.Millisecond && g.cwnd > 1.0 {
		next := g.cwnd * 0.75
		if next < 1.0 {
			next = 1.0
		}
		g.ssthresh = next
		g.cwnd = next
		g.notifyLocked()
		return
	}

	// TCP-style Slow-Start below ssthresh, Congestion Avoidance above ssthresh.
	if g.ssthresh == 0 || g.cwnd < g.ssthresh {
		g.cwnd = min(g.maxCwnd, g.cwnd+1.0)
	} else {
		g.cwnd = min(g.maxCwnd, g.cwnd+1.0/g.cwnd)
	}
	g.notifyLocked()
}

func isRateOrTimeoutErr(err error) bool {
	if err == nil {
		return false
	}
	var httpErr *network.DialHTTPError
	if errors.As(err, &httpErr) && httpErr.StatusCode == 429 {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "429") ||
		strings.Contains(msg, "i/o timeout") ||
		strings.Contains(msg, "deadline exceeded") ||
		strings.Contains(msg, "timed out")
}

func (g *dialGovernor) onFailure(now time.Time, err error) time.Duration {
	if !g.isEnabled() {
		return 0
	}
	g.mu.Lock()
	defer g.mu.Unlock()

	g.probing = false
	if g.cwnd > 1.0 {
		thresh := g.cwnd * 0.5
		if thresh < 1.0 {
			thresh = 1.0
		}
		g.ssthresh = thresh
	}
	g.cwnd = 1.0

	if g.lastFailAt.IsZero() || now.Sub(g.lastFailAt) >= time.Second {
		g.failures++
		g.lastFailAt = now
	}

	var retryAfter time.Duration
	var httpErr *network.DialHTTPError
	if errors.As(err, &httpErr) && httpErr.RetryAfter > 0 {
		retryAfter = httpErr.RetryAfter
	}

	base := max(g.srtt, time.Second)
	maxWait := 30 * time.Second
	if isRateOrTimeoutErr(err) {
		base = max(g.srtt*2, 2*time.Second)
		maxWait = 60 * time.Second
	}
	shift := g.failures - 1
	if shift < 0 {
		shift = 0
	}
	if shift > 5 {
		shift = 5
	}
	wait := base << shift
	if wait > maxWait {
		wait = maxWait
	}
	jittered := time.Duration(float64(wait) * (0.75 + 0.5*rand.Float64()))
	if retryAfter > jittered {
		jittered = retryAfter
	}
	until := now.Add(jittered)
	if until.After(g.backoffUntil) {
		g.backoffUntil = until
	}
	g.notifyLocked()
	return g.backoffUntil.Sub(now)
}

func (g *dialGovernor) retryWait(base time.Duration, now time.Time) time.Duration {
	if !g.isEnabled() {
		return base
	}
	g.mu.Lock()
	rem := g.backoffUntil.Sub(now)
	g.mu.Unlock()
	if rem > base {
		return rem
	}
	return base
}

func (g *dialGovernor) acquire(ctx context.Context, kind dialKind, maxWait time.Duration) (release func(), isProbe bool, ok bool) {
	if kind != dialKindControl && g != nil && g.controlDown.Load() {
		return nil, false, false
	}
	if !g.isEnabled() {
		return func() {}, false, true
	}

	deadline := time.Now().Add(maxWait)
	for {
		if ctx.Err() != nil {
			return nil, false, false
		}
		if kind != dialKindControl && g.controlDown.Load() {
			return nil, false, false
		}

		g.mu.Lock()
		now := time.Now()
		if now.After(deadline) {
			g.mu.Unlock()
			return nil, false, false
		}

		if now.Before(g.backoffUntil) {
			if kind != dialKindControl || g.backoffUntil.After(deadline) {
				g.mu.Unlock()
				return nil, false, false
			}
			wait := g.backoffUntil.Sub(now)
			wake := g.wake
			g.mu.Unlock()
			t := time.NewTimer(wait)
			select {
			case <-t.C:
			case <-wake:
				t.Stop()
			case <-ctx.Done():
				t.Stop()
				return nil, false, false
			}
			continue
		}

		if g.failures > 0 && g.probing {
			if kind != dialKindControl {
				g.mu.Unlock()
				return nil, false, false
			}
			rem := deadline.Sub(now)
			wake := g.wake
			g.mu.Unlock()
			t := time.NewTimer(rem)
			select {
			case <-t.C:
				return nil, false, false
			case <-wake:
				t.Stop()
			case <-ctx.Done():
				t.Stop()
				return nil, false, false
			}
			continue
		}

		maxInFlight := max(1, int(g.cwnd))
		if g.inFlight >= maxInFlight {
			rem := deadline.Sub(now)
			wake := g.wake
			g.mu.Unlock()
			t := time.NewTimer(rem)
			select {
			case <-t.C:
				return nil, false, false
			case <-wake:
				t.Stop()
			case <-ctx.Done():
				t.Stop()
				return nil, false, false
			}
			continue
		}

		// Pacing interval derived dynamically from srtt / cwnd (no fixed dials/sec).
		var interval time.Duration
		if g.srtt > 0 {
			interval = g.srtt / time.Duration(maxInFlight)
			if interval < minDialLaunchGap {
				interval = minDialLaunchGap
			}
		}
		var wait time.Duration
		if interval > 0 {
			earliest := now.Add(-time.Duration(maxInFlight-1) * interval)
			if g.nextAt.IsZero() || g.nextAt.Before(earliest) {
				g.nextAt = earliest
			}
			launch := g.nextAt
			if launch.Before(now) {
				launch = now
			}
			wait = launch.Sub(now)
			if now.Add(wait).After(deadline) {
				g.mu.Unlock()
				return nil, false, false
			}
			g.nextAt = g.nextAt.Add(interval)
		}

		g.inFlight++
		isProbe = g.failures > 0
		if isProbe {
			g.probing = true
		}
		g.mu.Unlock()

		if wait > 0 {
			t := time.NewTimer(wait)
			select {
			case <-t.C:
			case <-ctx.Done():
				t.Stop()
				g.releaseSlot(isProbe, true)
				return nil, false, false
			}
		}

		return sync.OnceFunc(func() { g.releaseSlot(isProbe, false) }), isProbe, true
	}
}
