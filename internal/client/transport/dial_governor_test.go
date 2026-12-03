package transport

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/musix/backhaul/internal/utils/network"
)

func TestDialGovernorControlDownBlocksTunnelsAndProbes(t *testing.T) {
	g := newDialGovernor(true, 8, 2)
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

func TestDialGovernorSlowStartSsthreshAndEarlyRTTCongestion(t *testing.T) {
	g := newDialGovernor(true, 8, 2)
	now := time.Now()

	// Slow-Start grows cwnd by +1 per healthy dial up to maxCwnd (idleCeiling(8,0)=32).
	for i := 0; i < 6; i++ {
		g.onSuccess(now, 80*time.Millisecond)
	}
	g.mu.Lock()
	if g.cwnd != 8.0 {
		t.Fatalf("cwnd after 6 slow-start successes = %v, want 8.0", g.cwnd)
	}
	g.mu.Unlock()

	// Early RTT inflation (> 2.5*80ms and > +150ms -> 350ms) should cut cwnd & set ssthresh before any error.
	g.onSuccess(now.Add(time.Second), 350*time.Millisecond)
	g.mu.Lock()
	if g.cwnd != 6.0 || g.ssthresh != 6.0 {
		t.Fatalf("after early RTT spike: cwnd=%v ssthresh=%v, want 6.0/6.0", g.cwnd, g.ssthresh)
	}
	g.mu.Unlock()

	// Above ssthresh, growth switches to Congestion Avoidance (+1/cwnd per success, much slower than +1).
	g.onSuccess(now.Add(2*time.Second), 80*time.Millisecond)
	g.mu.Lock()
	if g.cwnd <= 6.0 || g.cwnd >= 6.5 {
		t.Fatalf("expected congestion avoidance fractional growth above ssthresh, got cwnd=%v", g.cwnd)
	}
	g.mu.Unlock()
}

func TestDialGovernorDeduplicatesFailuresHonorsRetryAfterAndSingleProbes(t *testing.T) {
	g := newDialGovernor(true, 8, 2)
	now := time.Now()
	for i := 0; i < 4; i++ {
		g.onSuccess(now, 50*time.Millisecond)
	}

	// Simultaneous 502 failures within <1s count as 1 failure epoch and remember ssthresh.
	err502 := &network.DialHTTPError{StatusCode: 502, Err: errors.New("unexpected HTTP response status: 502")}
	g.onFailure(now, err502)
	g.onFailure(now.Add(100*time.Millisecond), err502)
	g.onFailure(now.Add(200*time.Millisecond), err502)

	g.mu.Lock()
	if g.failures != 1 {
		t.Fatalf("failures = %d, want 1 (deduplicated)", g.failures)
	}
	if g.cwnd != 1.0 || g.ssthresh != 3.0 {
		t.Fatalf("cwnd=%v ssthresh=%v, want 1.0/3.0", g.cwnd, g.ssthresh)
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

	// Explicit Retry-After header must be honored directly.
	err429 := &network.DialHTTPError{StatusCode: 429, RetryAfter: 12 * time.Second, Err: errors.New("unexpected HTTP response status: 429")}
	wait := g.onFailure(time.Now().Add(2*time.Second), err429)
	if wait < 11900*time.Millisecond {
		t.Fatalf("wait with Retry-After=12s = %v, want >= 11.9s", wait)
	}
}
