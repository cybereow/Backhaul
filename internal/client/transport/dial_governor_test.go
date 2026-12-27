package transport

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/musix/backhaul/internal/utils/network"
)

func TestDialGovernorControlDownBlocksTunnelsAndProbes(t *testing.T) {
	g := newDialGovernor(true, 8, 2, 0)
	g.setControlDown(true)

	if g.canStartTunnel(time.Now()) {
		t.Fatal("expected canStartTunnel=false while control is down")
	}
	if _, _, ok := g.acquire(context.Background(), dialKindTunnel, 200*time.Millisecond); ok {
		t.Fatal("expected tunnel acquire to be rejected while control is down")
	}
	if _, _, ok := g.acquire(context.Background(), dialKindProbe, 200*time.Millisecond); ok {
		t.Fatal("expected probe acquire to be rejected while control is down")
	}

	rel, _, ok := g.acquire(context.Background(), dialKindControl, 200*time.Millisecond)
	if !ok {
		t.Fatal("expected control dial to still acquire while controlDown is set")
	}
	rel()

	g.setControlDown(false)
	if !g.canStartTunnel(time.Now()) {
		t.Fatal("expected canStartTunnel=true after control is back up")
	}
}

func TestDialGovernorAutoCliffSafeBoundsAndExplicitMaxDialRate(t *testing.T) {
	// Auto mode: 1 endpoint -> browser-safe maxCwnd <= 4, maxRate <= 6.0 dials/sec
	g1 := newDialGovernor(true, 16, 1, 0)
	if g1.maxCwnd > 4 || g1.maxRate > 6.0 {
		t.Fatalf("1-endpoint auto bounds too high: maxCwnd=%v maxRate=%v", g1.maxCwnd, g1.maxRate)
	}
	for i := 0; i < 20; i++ {
		g1.onSuccess(time.Now(), 50*time.Millisecond)
	}
	if g1.cwnd > g1.maxCwnd || g1.currentRate > g1.maxRate {
		t.Fatalf("cwnd/rate exceeded auto bounds: cwnd=%v rate=%v", g1.cwnd, g1.currentRate)
	}

	// Explicit max_dial_rate overrides auto ceiling
	g2 := newDialGovernor(true, 16, 1, 12.0)
	if g2.maxRate != 12.0 || g2.maxCwnd != 12.0 {
		t.Fatalf("explicit max_dial_rate=12 bounds: maxCwnd=%v maxRate=%v", g2.maxCwnd, g2.maxRate)
	}
}

func TestDialGovernorEarlyRTTCongestionAndCliffLowering(t *testing.T) {
	g := newDialGovernor(true, 8, 2, 0)
	now := time.Now()

	for i := 0; i < 6; i++ {
		g.onSuccess(now, 80*time.Millisecond)
	}
	g.mu.Lock()
	if g.cwnd != 4.0 {
		t.Fatalf("cwnd = %v, want 4.0 (2-endpoint auto ceiling)", g.cwnd)
	}
	g.mu.Unlock()

	// Moderate loaded-latency RTT (e.g. 350ms vs 80ms) must NOT trigger cwnd/rate reduction.
	g.onSuccess(now.Add(500*time.Millisecond), 350*time.Millisecond)
	g.mu.Lock()
	if g.cwnd != 4.0 {
		t.Fatalf("moderate loaded RTT should not cut cwnd: got %v, want 4.0", g.cwnd)
	}
	g.mu.Unlock()

	// Severe RTT inflation (> 4*80ms and > +500ms -> 700ms) gently cuts cwnd & sets ssthresh,
	// and never crushes currentRate below half of initRate even across repeated spikes.
	for i := 0; i < 10; i++ {
		g.onSuccess(now.Add(time.Duration(i+1)*time.Second), 700*time.Millisecond)
	}
	g.mu.Lock()
	if g.cwnd > 3.0 || g.cwnd < 2.0 || g.ssthresh != g.cwnd {
		t.Fatalf("after severe RTT spike: cwnd=%v ssthresh=%v, want in [2.0, 3.0] and equal", g.cwnd, g.ssthresh)
	}
	if g.currentRate < g.initRate*0.5 {
		t.Fatalf("currentRate=%v dropped below initRate*0.5 (%v) on successful dials", g.currentRate, g.initRate*0.5)
	}
	g.mu.Unlock()

	// Failure lowers maxRate ceiling so it does not walk back off the same cliff.
	prevMaxRate := g.maxRate
	err502 := &network.DialHTTPError{StatusCode: 502, Err: errors.New("unexpected HTTP response status: 502")}
	g.onFailure(now.Add(2*time.Second), err502)
	g.mu.Lock()
	if g.maxRate >= prevMaxRate {
		t.Fatalf("expected maxRate to lower after failure: got %v, prev %v", g.maxRate, prevMaxRate)
	}
	g.mu.Unlock()
}

func TestDialGovernorDeduplicatesFailuresHonorsRetryAfterAndSingleProbes(t *testing.T) {
	g := newDialGovernor(true, 8, 2, 0)
	now := time.Now()
	for i := 0; i < 4; i++ {
		g.onSuccess(now, 50*time.Millisecond)
	}

	err502 := &network.DialHTTPError{StatusCode: 502, Err: errors.New("unexpected HTTP response status: 502")}
	g.onFailure(now, err502)
	g.onFailure(now.Add(100*time.Millisecond), err502)
	g.onFailure(now.Add(200*time.Millisecond), err502)

	g.mu.Lock()
	if g.failures != 1 {
		t.Fatalf("failures = %d, want 1 (deduplicated)", g.failures)
	}
	if g.cwnd != 1.0 {
		t.Fatalf("cwnd=%v, want 1.0", g.cwnd)
	}
	g.backoffUntil = time.Now().Add(-time.Millisecond)
	g.mu.Unlock()

	rel1, isProbe1, ok1 := g.acquire(context.Background(), dialKindTunnel, time.Second)
	if !ok1 || !isProbe1 {
		t.Fatalf("expected first probe acquire to succeed (ok=%v, isProbe=%v)", ok1, isProbe1)
	}
	if _, _, ok2 := g.acquire(context.Background(), dialKindTunnel, 50*time.Millisecond); ok2 {
		t.Fatal("expected second concurrent dial to be blocked during single probe")
	}
	rel1()
	g.onSuccess(time.Now(), 50*time.Millisecond)
	if g.failing() {
		t.Fatal("expected failing()=false after probe success")
	}

	err429 := &network.DialHTTPError{StatusCode: 429, RetryAfter: 12 * time.Second, Err: errors.New("unexpected HTTP response status: 429")}
	wait := g.onFailure(time.Now().Add(2*time.Second), err429)
	if wait < 11900*time.Millisecond {
		t.Fatalf("wait with Retry-After=12s = %v, want >= 11.9s", wait)
	}

	err503 := &network.DialHTTPError{StatusCode: 503, Err: errors.New("unexpected HTTP response status: 503")}
	if !isRateOrTimeoutErr(err503) {
		t.Fatal("expected HTTP 503 to be recognized as a rate/congestion signal")
	}
}

func TestDialGovernorConcurrentFailuresDebounceRateReduction(t *testing.T) {
	g := newDialGovernor(true, 16, 1, 0)
	err503 := &network.DialHTTPError{StatusCode: 503, Err: errors.New("unexpected HTTP response status: 503")}
	now := time.Now()

	initRate := g.currentRate
	initMaxRate := g.maxRate

	g.onFailure(now, err503)
	rateAfterOne := g.currentRate
	maxRateAfterOne := g.maxRate

	g.onFailure(now.Add(10*time.Millisecond), err503)
	g.onFailure(now.Add(20*time.Millisecond), err503)

	if g.failures != 1 {
		t.Fatalf("failures = %d, want 1", g.failures)
	}
	if g.currentRate != rateAfterOne || g.maxRate != maxRateAfterOne {
		t.Fatalf("concurrent failures within 1s reduced rate again: got (%v, %v), want (%v, %v) (init was %v, %v)",
			g.currentRate, g.maxRate, rateAfterOne, maxRateAfterOne, initRate, initMaxRate)
	}
}

func TestDialGovernorNoZeroMsBurst(t *testing.T) {
	g := newDialGovernor(true, 16, 1, 0)
	rel1, _, ok1 := g.acquire(context.Background(), dialKindTunnel, time.Second)
	if !ok1 {
		t.Fatal("first acquire failed")
	}
	rel1()

	rel2, _, ok2 := g.acquire(context.Background(), dialKindTunnel, time.Second)
	if !ok2 {
		t.Fatal("second acquire failed")
	}
	rel2()

	start := time.Now()
	rel3, _, ok3 := g.acquire(context.Background(), dialKindTunnel, 2*time.Second)
	elapsed := time.Since(start)
	if !ok3 {
		t.Fatal("third acquire failed")
	}
	defer rel3()

	// At initRate=4.0/s (interval=250ms) with 1 burst credit, the 3rd dial must be paced.
	if elapsed < 100*time.Millisecond {
		t.Fatalf("third acquire was not paced (elapsed=%v, expected >= 100ms)", elapsed)
	}
}

func TestDialGovernorStepwiseFailureRecovery(t *testing.T) {
	g := newDialGovernor(true, 16, 1, 0)
	errTimeout := errors.New("i/o timeout")
	now := time.Now()

	for i := 0; i < 4; i++ {
		g.onFailure(now.Add(time.Duration(i)*2*time.Second), errTimeout)
	}
	if g.failures != 4 {
		t.Fatalf("failures = %d, want 4", g.failures)
	}

	for want := 3; want >= 1; want-- {
		g.onSuccess(now.Add(10*time.Second), 50*time.Millisecond)
		if g.failures != want || !g.failing() {
			t.Fatalf("after recovery step, failures=%d failing=%v, want %d and true", g.failures, g.failing(), want)
		}
	}
	g.onSuccess(now.Add(11*time.Second), 50*time.Millisecond)
	if g.failures != 0 || g.failing() {
		t.Fatalf("after 4th success, failures=%d failing=%v, want 0 and false", g.failures, g.failing())
	}
}

func TestDialGovernor502TriggersSharedBackoff(t *testing.T) {
	g := newDialGovernor(true, 16, 1, 0)
	wait := g.onFailure(time.Now(), errors.New("websocket dial failed: unexpected HTTP response status: 502"))
	if wait <= 0 {
		t.Fatalf("502 wait = %v, want > 0", wait)
	}
}

func TestDialGovernorPreBackoffInFlightFailuresDoNotEscalate(t *testing.T) {
	g := newDialGovernor(true, 16, 1, 0)
	t0 := time.Now()
	g.onSuccess(t0, 450*time.Millisecond)

	errTimeout := errors.New("websocket dial failed: context deadline exceeded")
	// 3 concurrent dials all started before t0+4s (when the first failure happens).
	w1 := g.onDialFailure(t0.Add(100*time.Millisecond), t0.Add(4*time.Second), errTimeout)
	if w1 <= 0 {
		t.Fatalf("expected positive backoff on first failure, got %v", w1)
	}
	g.mu.Lock()
	rate1, maxRate1, backoff1 := g.currentRate, g.maxRate, g.backoffUntil
	g.mu.Unlock()

	// Stale pre-backoff in-flight failures arrive >1s later at t0+5.5s and t0+7s.
	g.onDialFailure(t0.Add(500*time.Millisecond), t0.Add(5500*time.Millisecond), errTimeout)
	g.onDialFailure(t0.Add(1500*time.Millisecond), t0.Add(7*time.Second), errTimeout)

	g.mu.Lock()
	defer g.mu.Unlock()
	if g.failures != 1 {
		t.Fatalf("failures = %d, want 1 (pre-backoff in-flight failures must not escalate)", g.failures)
	}
	if g.currentRate != rate1 || g.maxRate != maxRate1 || !g.backoffUntil.Equal(backoff1) {
		t.Fatalf("stale pre-backoff failures degraded governor: got (rate=%v, max=%v, backoff=%v), want (%v, %v, %v)",
			g.currentRate, g.maxRate, g.backoffUntil, rate1, maxRate1, backoff1)
	}
}

func TestDialGovernorIsolatedUpgradeTimeoutStaysHealthyAndEscalatesOnStreak(t *testing.T) {
	g := newDialGovernor(true, 16, 1, 0)
	now := time.Now()
	for i := 0; i < 4; i++ {
		g.onSuccess(now.Add(time.Duration(i)*100*time.Millisecond), 450*time.Millisecond)
	}
	g.mu.Lock()
	prevMaxRate := g.maxRate
	g.mu.Unlock()

	upgradeErr := &network.DialUpgradeTimeoutError{
		RemoteIP: "185.143.234.65",
		Err:      context.DeadlineExceeded,
	}

	// First isolated post-TLS upgrade timeout: stays out of single-probe blackout.
	w1 := g.onDialFailure(now.Add(500*time.Millisecond), now.Add(2*time.Second), upgradeErr)
	if w1 > 600*time.Millisecond || w1 < 250*time.Millisecond {
		t.Fatalf("isolated upgrade timeout wait = %v, want ~450ms", w1)
	}
	if g.failing() {
		t.Fatal("isolated upgrade timeout should not enter failing() single-probe blackout")
	}
	g.mu.Lock()
	if g.failures != 0 || g.cwnd < 2.0 || g.maxRate != prevMaxRate {
		t.Fatalf("isolated upgrade timeout overly punished: failures=%d cwnd=%v maxRate=%v (prev=%v)",
			g.failures, g.cwnd, g.maxRate, prevMaxRate)
	}
	g.mu.Unlock()

	// A success resets upgradeTimeouts so another isolated timeout later is also gentle.
	g.onSuccess(now.Add(3*time.Second), 450*time.Millisecond)
	g.onDialFailure(now.Add(3500*time.Millisecond), now.Add(5*time.Second), upgradeErr)
	if g.failing() {
		t.Fatal("upgrade timeout after success should again be treated as isolated")
	}

	// A second consecutive post-backoff upgrade timeout without intervening success escalates!
	w2 := g.onDialFailure(now.Add(5500*time.Millisecond), now.Add(7*time.Second), upgradeErr)
	if w2 < 1500*time.Millisecond {
		t.Fatalf("consecutive upgrade timeouts wait = %v, want systemic backoff >= 1.5s", w2)
	}
	if !g.failing() {
		t.Fatal("consecutive upgrade timeouts must escalate to failing()=true")
	}
	g.mu.Lock()
	if g.failures != 1 || g.cwnd != 1.0 {
		t.Fatalf("after streak escalation: failures=%d cwnd=%v, want 1 and 1.0", g.failures, g.cwnd)
	}
	g.mu.Unlock()
}

func TestDialGovernorAdaptiveDialTimeout(t *testing.T) {
	g := newDialGovernor(true, 16, 1, 0)
	configured := 15 * time.Second

	// Cold start (srtt == 0): full configured timeout.
	if got := g.dialTimeout(configured); got != configured {
		t.Fatalf("cold start dialTimeout = %v, want %v", got, configured)
	}

	now := time.Now()
	// minDialRTT=450ms, srtt=450ms -> max(3.6s, 4.5s) = 4.5s (> floor 3.75s)
	g.onSuccess(now, 450*time.Millisecond)
	if got := g.dialTimeout(configured); got != 4500*time.Millisecond {
		t.Fatalf("healthy 450ms dialTimeout = %v, want 4.5s", got)
	}

	// Streak=1 doubles toward configured: 4.5s << 1 = 9s
	upgradeErr := &network.DialUpgradeTimeoutError{RemoteIP: "185.143.234.65", Err: context.DeadlineExceeded}
	g.onDialFailure(now.Add(100*time.Millisecond), now.Add(2*time.Second), upgradeErr)
	if got := g.dialTimeout(configured); got != 9*time.Second {
		t.Fatalf("streak=1 dialTimeout = %v, want 9s", got)
	}

	// Streak>=2 caps at configured 15s
	g.onDialFailure(now.Add(2500*time.Millisecond), now.Add(4*time.Second), upgradeErr)
	if got := g.dialTimeout(configured); got != configured {
		t.Fatalf("streak>=2 dialTimeout = %v, want %v", got, configured)
	}
}

func TestDialGovernorFractionalMaxDialRateCeiling(t *testing.T) {
	g := newDialGovernor(true, 8, 1, 0.1)
	now := time.Now()
	g.onDialFailure(now, now.Add(100*time.Millisecond), errors.New("429 too many requests"))

	g.mu.Lock()
	cur := g.currentRate
	maxR := g.maxRate
	g.mu.Unlock()
	if cur > 0.1+1e-9 {
		t.Fatalf("currentRate = %v exceeded operator ceiling 0.1", cur)
	}
	if maxR > 0.1+1e-9 {
		t.Fatalf("maxRate = %v exceeded operator ceiling 0.1", maxR)
	}
}

func TestDialGovernorStaleSuccessDoesNotClearNewFailure(t *testing.T) {
	g := newDialGovernor(true, 8, 1, 0)
	now := time.Now()
	// Failure occurs at t=1s.
	g.onDialFailure(now.Add(900*time.Millisecond), now.Add(time.Second), errors.New("429 too many requests"))
	g.mu.Lock()
	failBefore := g.failures
	backoffBefore := g.backoffUntil
	g.mu.Unlock()

	// A dial that started at t=0.5s (before failure at t=1s) finishes at t=1.2s (dur=700ms).
	g.onDialSuccess(now.Add(500*time.Millisecond), now.Add(1200*time.Millisecond), 700*time.Millisecond)
	g.mu.Lock()
	failAfter := g.failures
	backoffAfter := g.backoffUntil
	g.mu.Unlock()
	if failAfter != failBefore || !backoffAfter.Equal(backoffBefore) {
		t.Fatalf("stale success cleared failure state: failures %d->%d backoff %v->%v", failBefore, failAfter, backoffBefore, backoffAfter)
	}
}
