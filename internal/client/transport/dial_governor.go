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

const minRTTWindow = 5 * time.Minute

// dialGovernor coordinates all outbound ws/wss dials (control, tunnel, probe)
// using adaptive AIMD congestion control with cliff-safe bounds:
//   - When maxDialRate <= 0, maxCwnd and maxRate are derived from endpoint count
//     so a single edge IP never receives a DDoS-shaped handshake burst.
//   - When maxDialRate > 0, the operator's explicit rate ceiling is enforced.
//   - Launch pacing is max(srtt/cwnd, 1/currentRate).
//   - Early RTT inflation or any failure lowers ssthresh and caps maxRate for
//     the session so the client never walks back off the same CDN cliff.
//   - Explicit HTTP Retry-After headers are honored directly.
//   - When control is down, all tunnel and probe dials are suppressed.
type dialGovernor struct {
	enabled     atomic.Bool
	controlDown atomic.Bool

	mu           sync.Mutex
	initCwnd     float64
	maxCwnd      float64
	cwnd         float64
	ssthresh     float64
	initRate     float64
	currentRate  float64
	maxRate      float64
	ceilRate     float64
	srtt         time.Duration
	minDialRTT   time.Duration
	minRTTAt     time.Time
	inFlight        int
	nextAt          time.Time
	backoffUntil    time.Time
	failures        int
	failEpoch       uint64
	upgradeTimeouts int
	lastFailAt      time.Time
	lastSuccessAt   time.Time
	probing         bool
	wake            chan struct{}
}

func computeGovernorBounds(poolSize, numEndpoints int, maxDialRate float64) (initCwnd, maxCwnd, initRate, maxRate float64) {
	ep := max(1, numEndpoints)
	ceiling := float64(max(2, idleCeiling(poolSize, 0)))
	if maxDialRate > 0 {
		maxRate = maxDialRate
		maxCwnd = min(ceiling, float64(max(1, int(maxDialRate))))
	} else {
		maxRate = min(8.0, 4.0+float64(ep)*2.0)
		maxCwnd = float64(min(6, max(4, ep*2)))
	}
	initCwnd = min(maxCwnd, float64(max(2, ep)))
	initRate = min(maxRate, max(4.0, maxRate*0.65))
	return initCwnd, maxCwnd, initRate, maxRate
}

func newDialGovernor(enabled bool, poolSize, numEndpoints int, maxDialRate float64) *dialGovernor {
	initCwnd, maxCwnd, initRate, maxRate := computeGovernorBounds(poolSize, numEndpoints, maxDialRate)
	g := &dialGovernor{
		initCwnd:    initCwnd,
		maxCwnd:     maxCwnd,
		cwnd:        initCwnd,
		initRate:    initRate,
		currentRate: initRate,
		maxRate:     maxRate,
		ceilRate:    maxRate,
		wake:        make(chan struct{}),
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

func (g *dialGovernor) configure(enabled bool, poolSize, numEndpoints int, maxDialRate float64) {
	if g == nil {
		return
	}
	initCwnd, maxCwnd, initRate, maxRate := computeGovernorBounds(poolSize, numEndpoints, maxDialRate)
	g.controlDown.Store(false)
	g.enabled.Store(enabled)
	g.mu.Lock()
	g.initCwnd = initCwnd
	g.maxCwnd = maxCwnd
	g.cwnd = initCwnd
	g.ssthresh = 0
	g.initRate = initRate
	g.currentRate = initRate
	g.maxRate = maxRate
	g.ceilRate = maxRate
	g.srtt = 0
	g.minDialRTT = 0
	g.minRTTAt = time.Time{}
	g.nextAt = time.Time{}
	g.backoffUntil = time.Time{}
	g.failures = 0
	g.upgradeTimeouts = 0
	g.lastFailAt = time.Time{}
	g.lastSuccessAt = time.Time{}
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
	g.currentRate = min(g.ceilRate, max(2.0, g.ceilRate*0.5))
	g.maxRate = g.ceilRate
	g.srtt = 0
	g.minDialRTT = 0
	g.minRTTAt = time.Time{}
	g.nextAt = time.Time{}
	g.backoffUntil = time.Time{}
	g.failures = 0
	g.upgradeTimeouts = 0
	g.lastFailAt = time.Time{}
	g.lastSuccessAt = time.Time{}
	g.probing = false
	g.notifyLocked()
	g.mu.Unlock()
}

// dialTimeout computes an adaptive per-dial timeout from live handshake RTT
// signals, bounded below by configured/4 and above by configured. During
// failure streaks it doubles back toward configured so slow but valid edges
// still have room to answer.
func (g *dialGovernor) dialTimeout(configured time.Duration) time.Duration {
	if !g.isEnabled() || configured <= 0 {
		return configured
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.srtt <= 0 {
		return configured
	}
	base := max(g.srtt*8, g.minDialRTT*10)
	floor := configured / 4
	if base < floor {
		base = floor
	}
	streak := g.failures + g.upgradeTimeouts
	if streak > 0 {
		base <<= min(streak, 2)
	}
	if base > configured {
		base = configured
	}
	return base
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
	g.onDialSuccess(time.Time{}, now, dialDur)
}

func (g *dialGovernor) onDialSuccess(dialStart, now time.Time, dialDur time.Duration) {
	if !g.isEnabled() {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()

	g.probing = false
	g.lastSuccessAt = now
	// Do not let an in-flight dial that began BEFORE the latest failure clear
	// the newly established failure count or mandatory backoff.
	staleSuccess := !dialStart.IsZero() && !g.lastFailAt.IsZero() && dialStart.Before(g.lastFailAt)
	if !staleSuccess {
		g.upgradeTimeouts = 0
	}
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

	if staleSuccess {
		g.notifyLocked()
		return
	}

	if g.failures > 0 {
		g.failures--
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

	// Early congestion signal: handshake RTT spiked well above baseline.
	// Only react to severe spikes (> 4x baseline and > +500ms) and never crush
	// currentRate below half of initRate on a *successful* dial, so loaded
	// latency on CPU-throttled pods does not starve subsequent flows.
	if dialDur > 0 && g.minDialRTT > 0 && dialDur > g.minDialRTT*4 && dialDur-g.minDialRTT > 500*time.Millisecond && g.cwnd > 1.0 {
		next := max(min(g.initCwnd, 2.0), g.cwnd*0.75)
		g.ssthresh = next
		g.cwnd = next
		g.currentRate = max(g.initRate*0.5, g.currentRate*0.85)
		g.notifyLocked()
		return
	}

	// TCP-style Slow-Start below ssthresh, Congestion Avoidance above ssthresh.
	if g.ssthresh == 0 || g.cwnd < g.ssthresh {
		g.cwnd = min(g.maxCwnd, g.cwnd+1.0)
	} else {
		g.cwnd = min(g.maxCwnd, g.cwnd+1.0/g.cwnd)
	}
	g.currentRate = min(g.maxRate, g.currentRate+0.25)
	if g.failures == 0 && g.maxRate < g.ceilRate {
		g.maxRate = min(g.ceilRate, g.maxRate+0.1)
	}
	g.notifyLocked()
}

func isSevereBanOrTimeoutErr(err error) bool {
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

func isRateOrTimeoutErr(err error) bool {
	if isSevereBanOrTimeoutErr(err) {
		return true
	}
	var httpErr *network.DialHTTPError
	if errors.As(err, &httpErr) && (httpErr.StatusCode == 502 || httpErr.StatusCode == 503 || httpErr.StatusCode == 504) {
		return true
	}
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "502") || strings.Contains(msg, "503") || strings.Contains(msg, "504")
}

func isUpgradeTimeoutErr(err error) bool {
	var ue *network.DialUpgradeTimeoutError
	return errors.As(err, &ue)
}

func (g *dialGovernor) onFailure(now time.Time, err error) time.Duration {
	return g.onDialFailure(time.Time{}, now, err)
}

func (g *dialGovernor) onDialFailure(dialStart, now time.Time, err error) time.Duration {
	if !g.isEnabled() {
		return 0
	}
	g.mu.Lock()
	defer g.mu.Unlock()

	g.probing = false

	var retryAfter time.Duration
	var httpErr *network.DialHTTPError
	if errors.As(err, &httpErr) && httpErr.RetryAfter > 0 {
		retryAfter = httpErr.RetryAfter
	}

	alreadyReacted := !g.lastFailAt.IsZero() && (now.Sub(g.lastFailAt) < time.Second || (!dialStart.IsZero() && dialStart.Before(g.lastFailAt)))
	if alreadyReacted {
		if retryAfter > 0 {
			if until := now.Add(retryAfter); until.After(g.backoffUntil) {
				g.backoffUntil = until
			}
		}
		g.notifyLocked()
		return max(0, g.backoffUntil.Sub(now))
	}

	if isUpgradeTimeoutErr(err) && g.failures == 0 && !g.lastSuccessAt.IsZero() && now.Sub(g.lastSuccessAt) < minRTTWindow {
		g.upgradeTimeouts++
		if g.upgradeTimeouts == 1 {
			g.cwnd = max(min(g.initCwnd, 2.0), g.cwnd*0.5)
			g.ssthresh = g.cwnd
			g.currentRate = max(g.initRate*0.5, g.currentRate*0.75)
			g.lastFailAt = now
			pause := g.srtt
			if pause < 250*time.Millisecond {
				pause = 250 * time.Millisecond
			}
			until := now.Add(pause)
			if until.After(g.backoffUntil) {
				g.backoffUntil = until
			}
			g.notifyLocked()
			return max(0, g.backoffUntil.Sub(now))
		}
	}

	if g.cwnd > 1.0 {
		g.ssthresh = max(1.0, g.cwnd*0.5)
	}
	g.cwnd = 1.0
	rateFloor := min(0.5, g.ceilRate)
	maxRateFloor := min(1.0, g.ceilRate)
	g.currentRate = min(g.ceilRate, max(rateFloor, g.currentRate*0.5))
	g.maxRate = min(g.ceilRate, max(maxRateFloor, min(g.maxRate, g.currentRate*2.0)))
	g.failures++
	g.failEpoch++
	if g.failures > 6 {
		g.failures = 6
	}
	g.lastFailAt = now

	base := max(g.srtt, time.Second)
	maxWait := 30 * time.Second
	if isRateOrTimeoutErr(err) {
		base = max(g.srtt*2, 2*time.Second)
		if isSevereBanOrTimeoutErr(err) {
			maxWait = 60 * time.Second
		}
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
	return max(0, g.backoffUntil.Sub(now))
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

		effRate := min(g.ceilRate, max(min(0.5, g.ceilRate), g.currentRate))
		if effRate <= 0 {
			effRate = 0.5
		}
		rateInterval := time.Duration(float64(time.Second) / effRate)
		interval := rateInterval
		if g.srtt > 0 {
			if rttInterval := g.srtt / time.Duration(maxInFlight); rttInterval > interval {
				interval = rttInterval
			}
		}

		earliest := now.Add(-interval)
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
		g.nextAt = g.nextAt.Add(interval)

		g.inFlight++
		isProbe = g.failures > 0
		if isProbe {
			g.probing = true
		}
		epoch := g.failEpoch
		wake := g.wake
		g.mu.Unlock()

		if wait > 0 {
			invalidated := false
			for {
				rem := time.Until(launch)
				if rem <= 0 {
					break
				}
				t := time.NewTimer(rem)
				select {
				case <-t.C:
				case <-wake:
					t.Stop()
					g.mu.Lock()
					invalidated = (kind != dialKindControl && g.controlDown.Load()) ||
						g.failEpoch != epoch ||
						time.Now().Before(g.backoffUntil)
					wake = g.wake
					g.mu.Unlock()
					if invalidated {
						break
					}
					continue
				case <-ctx.Done():
					t.Stop()
					g.releaseSlot(isProbe, true)
					return nil, false, false
				}
				break
			}
			// Revalidate after sleeping so a newly established backoff,
			// failure epoch, or controlDown never lets a stale reservation fire.
			if !invalidated {
				g.mu.Lock()
				invalidated = (kind != dialKindControl && g.controlDown.Load()) ||
					g.failEpoch != epoch ||
					time.Now().Before(g.backoffUntil)
				g.mu.Unlock()
			}
			if invalidated {
				g.releaseSlot(isProbe, true)
				continue
			}
		}

		return sync.OnceFunc(func() { g.releaseSlot(isProbe, false) }), isProbe, true
	}
}
