package transport

import (
	"testing"
	"time"
)

func TestDialBackoffProgressionAndReset(t *testing.T) {
	var b dialBackoff
	now := time.Unix(1_700_000_000, 0)

	if !b.ready(now) || b.failing() {
		t.Fatal("fresh dialBackoff must be ready and not failing")
	}

	var prev time.Duration
	for i := 0; i < 8; i++ {
		d := b.onFailure(now)
		if !b.failing() {
			t.Fatalf("step %d: expected failing=true", i)
		}
		if d < time.Second || d > maxDialBackoff+maxDialBackoff/4 {
			t.Fatalf("step %d: backoff %v out of expected bounds", i, d)
		}
		if b.ready(now.Add(d - time.Millisecond)) {
			t.Fatalf("step %d: ready too early before %v", i, d)
		}
		if !b.ready(now.Add(d)) {
			t.Fatalf("step %d: not ready at %v", i, d)
		}
		if i > 0 && i < 6 && d < prev/2 {
			t.Fatalf("step %d: unexpected regression %v after %v", i, d, prev)
		}
		prev = d
		now = now.Add(d)
	}

	b.reset()
	if b.failing() || !b.ready(now) {
		t.Fatal("reset must clear failures and cooldown immediately")
	}
}

func TestDialBackoffSingleProbeAndAIMDDecay(t *testing.T) {
	var b dialBackoff
	now := time.Unix(1_700_000_000, 0)

	// Build 8 consecutive failures.
	var lastD time.Duration
	for i := 0; i < 8; i++ {
		lastD = b.onFailure(now)
		now = now.Add(lastD)
	}
	// A sibling dial succeeding BEFORE nextAt must NOT wipe out the active cooldown.
	beforeExpiry := now.Add(-time.Second)
	b.onSuccessAt(beforeExpiry)
	if !b.failing() || b.failures.Load() != 8 {
		t.Fatalf("expected failures=8 preserved before cooldown expiry, got %d", b.failures.Load())
	}
	if _, ok := b.tryAcquire(beforeExpiry); ok {
		t.Fatal("tryAcquire must fail before cooldown expires")
	}

	// Once cooldown expires, only ONE probe dial is allowed in flight.
	isProbe, ok := b.tryAcquire(now)
	if !ok || !isProbe {
		t.Fatalf("expected first tryAcquire after cooldown to succeed as probe (ok=%v, isProbe=%v)", ok, isProbe)
	}
	if b.ready(now) {
		t.Fatal("ready must be false while probe is in flight")
	}
	if _, ok2 := b.tryAcquire(now); ok2 {
		t.Fatal("second concurrent tryAcquire must be rejected while probe is in flight")
	}

	// Probe succeeds: AIMD halves failures (8 -> 4 -> 2 -> 1 -> 0) with 1s spacing.
	b.onSuccessAt(now)
	if b.failures.Load() != 4 {
		t.Fatalf("expected failures=4 after first probe success, got %d", b.failures.Load())
	}
	if b.ready(now.Add(500 * time.Millisecond)) {
		t.Fatal("expected 1s step-down spacing after AIMD decay")
	}

	now = now.Add(time.Second)
	isProbe, ok = b.tryAcquire(now)
	if !ok || !isProbe {
		t.Fatal("expected second probe to acquire after 1s spacing")
	}
	b.onSuccessAt(now)
	if b.failures.Load() != 2 {
		t.Fatalf("expected failures=2, got %d", b.failures.Load())
	}

	now = now.Add(time.Second)
	isProbe, ok = b.tryAcquire(now)
	if !ok || !isProbe {
		t.Fatal("expected third probe to acquire after 1s spacing")
	}
	b.onSuccessAt(now)
	if b.failures.Load() != 1 {
		t.Fatalf("expected failures=1, got %d", b.failures.Load())
	}

	now = now.Add(time.Second)
	isProbe, ok = b.tryAcquire(now)
	if !ok || !isProbe {
		t.Fatal("expected fourth probe to acquire after 1s spacing")
	}
	b.onSuccessAt(now)
	if b.failing() || !b.ready(now) {
		t.Fatal("expected failures=0 and ready=true after full AIMD recovery")
	}
}
