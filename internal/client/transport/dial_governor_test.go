package transport

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestDialGovernorControlDownBlocksTunnelsAndProbes(t *testing.T) {
	g := newDialGovernor(true)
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

func TestDialGovernorAIMDDeduplicatesFailuresAndSingleProbes(t *testing.T) {
	g := newDialGovernor(true)
	now := time.Now()

	// Ramp up cwnd & rate on successes.
	for i := 0; i < 8; i++ {
		g.onSuccess(now)
	}
	g.mu.Lock()
	if g.cwnd != govMaxCwnd {
		t.Fatalf("cwnd = %v, want %v", g.cwnd, govMaxCwnd)
	}
	if g.rate <= govInitRate {
		t.Fatalf("rate = %v, want > %v", g.rate, govInitRate)
	}
	g.mu.Unlock()

	// Simultaneous 502 failures within <1s should count as 1 failure epoch.
	err502 := errors.New("unexpected HTTP response status: 502")
	g.onFailure(now, err502)
	g.onFailure(now.Add(100*time.Millisecond), err502)
	g.onFailure(now.Add(200*time.Millisecond), err502)

	g.mu.Lock()
	if g.failures != 1 {
		t.Fatalf("failures = %d, want 1 (deduplicated)", g.failures)
	}
	if g.cwnd != govMinCwnd {
		t.Fatalf("cwnd = %v, want %v after failure", g.cwnd, govMinCwnd)
	}
	// Shorten backoffUntil to test single-probe gate immediately.
	g.backoffUntil = time.Now().Add(-time.Millisecond)
	g.mu.Unlock()

	// First tunnel acquires probe slot.
	rel1, isProbe1, ok1 := g.acquire(context.Background(), dialKindTunnel, time.Second)
	if !ok1 || !isProbe1 {
		t.Fatalf("expected first probe acquire to succeed (ok=%v, isProbe=%v)", ok1, isProbe1)
	}
	// Second concurrent tunnel/probe must be rejected while probe is in flight.
	if _, _, ok2 := g.acquire(context.Background(), dialKindTunnel, 50*time.Millisecond); ok2 {
		t.Fatal("expected second concurrent dial to be blocked during single probe")
	}
	rel1()
	g.onSuccess(time.Now())
	if g.failing() {
		t.Fatal("expected failing()=false after probe success")
	}

	// 429/timeout should produce longer backoff than 502.
	wait429 := g.onFailure(time.Now().Add(2*time.Second), errors.New("unexpected HTTP response status: 429"))
	if wait429 < 1400*time.Millisecond {
		t.Fatalf("429 wait = %v, expected >= 1.4s", wait429)
	}
}
