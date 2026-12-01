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

	b.onSuccess()
	if b.failing() || !b.ready(now) {
		t.Fatal("onSuccess must clear failures and cooldown immediately")
	}
}
