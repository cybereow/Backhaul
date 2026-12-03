package transport

import (
	"context"
	"math/rand"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type dialKind int

const (
	dialKindControl dialKind = iota
	dialKindTunnel
	dialKindProbe
)

const (
	govInitCwnd = 4.0
	govMinCwnd  = 1.0
	govMaxCwnd  = 6.0

	govInitRate = 6.0 // dials/sec
	govMinRate  = 0.5
	govMaxRate  = 10.0

	govCwndStep = 0.25
	govRateStep = 0.25
)

// dialGovernor coordinates all outbound ws/wss dials (control, tunnel, probe)
// under a single adaptive AIMD controller. When the control channel is down,
// tunnel and probe dials are suppressed; when any dial fails (e.g. 502, 429, or
// timeout), simultaneous failures within 1s are deduplicated into one backoff
// epoch, concurrency drops to 1, rate halves, and only a single probe is
// allowed through until recovery succeeds.
type dialGovernor struct {
	enabled     atomic.Bool
	controlDown atomic.Bool

	mu           sync.Mutex
	cwnd         float64
	rate         float64
	inFlight     int
	nextAt       time.Time
	backoffUntil time.Time
	failures     int
	lastFailAt   time.Time
	probing      bool
	wake         chan struct{}
}

func newDialGovernor(enabled bool) *dialGovernor {
	g := &dialGovernor{
		cwnd: govInitCwnd,
		rate: govInitRate,
		wake: make(chan struct{}),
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
	g.cwnd = govInitCwnd
	g.rate = govInitRate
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

func (g *dialGovernor) onSuccess(now time.Time) {
	if !g.isEnabled() {
		return
	}
	g.mu.Lock()
	g.probing = false
	if g.failures > 0 {
		g.failures /= 2
		if g.failures > 0 {
			g.backoffUntil = now.Add(time.Second)
		} else {
			g.backoffUntil = time.Time{}
		}
	} else {
		g.backoffUntil = time.Time{}
		if g.cwnd < govMaxCwnd {
			g.cwnd = min(govMaxCwnd, g.cwnd+govCwndStep)
		}
		if g.rate < govMaxRate {
			g.rate = min(govMaxRate, g.rate+govRateStep)
		}
	}
	g.notifyLocked()
	g.mu.Unlock()
}

func isRateOrTimeoutErr(err error) bool {
	if err == nil {
		return false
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
	g.cwnd = govMinCwnd
	if next := g.rate * 0.5; next >= govMinRate {
		g.rate = next
	} else {
		g.rate = govMinRate
	}

	if g.lastFailAt.IsZero() || now.Sub(g.lastFailAt) >= time.Second {
		g.failures++
		g.lastFailAt = now
	}

	base := time.Second
	maxWait := 30 * time.Second
	if isRateOrTimeoutErr(err) {
		base = 2 * time.Second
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
	// Jitter [0.75, 1.25]
	jittered := time.Duration(float64(wait) * (0.75 + 0.5*rand.Float64()))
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
			if kind != dialKindControl {
				g.mu.Unlock()
				return nil, false, false
			}
			if g.backoffUntil.After(deadline) {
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

		maxInFlight := int(g.cwnd)
		if maxInFlight < 1 {
			maxInFlight = 1
		}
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

		interval := time.Duration(float64(time.Second) / g.rate)
		earliest := now.Add(-time.Duration(maxInFlight-1) * interval)
		if g.nextAt.IsZero() || g.nextAt.Before(earliest) {
			g.nextAt = earliest
		}
		launch := g.nextAt
		if launch.Before(now) {
			launch = now
		}
		wait := launch.Sub(now)
		if now.Add(wait).After(deadline) {
			g.mu.Unlock()
			return nil, false, false
		}

		g.inFlight++
		g.nextAt = g.nextAt.Add(interval)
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
