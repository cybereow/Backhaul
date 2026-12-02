package transport

import (
	"math/rand"
	"sync/atomic"
	"time"
)

// dialBackoff paces pool reconnect dials after consecutive dial failures so a
// rate-limited edge/CDN can cool down instead of being hammered every second.
type dialBackoff struct {
	failures atomic.Int32
	nextAt   atomic.Int64 // UnixNano
	probing  atomic.Bool
}

const maxDialBackoff = 60 * time.Second

func (b *dialBackoff) onSuccess() {
	b.onSuccessAt(time.Now())
}

func (b *dialBackoff) onSuccessAt(now time.Time) {
	b.probing.Store(false)
	// A sibling pre-failure dial finishing while cooldown is still active
	// (e.g. hitting a second DNS IP) must NOT wipe the active cooldown.
	if now.UnixNano() < b.nextAt.Load() {
		return
	}
	cur := b.failures.Load()
	if cur <= 1 {
		b.failures.Store(0)
		b.nextAt.Store(0)
		return
	}
	// Gradual AIMD decay (halving failures with 1s step-down spacing) so
	// recovery probes 1 connection/sec instead of unleashing a flood.
	b.failures.Store(cur / 2)
	stepTarget := now.Add(time.Second).UnixNano()
	for {
		curNext := b.nextAt.Load()
		if curNext >= stepTarget || b.nextAt.CompareAndSwap(curNext, stepTarget) {
			break
		}
	}
}

func (b *dialBackoff) reset() {
	b.probing.Store(false)
	b.failures.Store(0)
	b.nextAt.Store(0)
}

func (b *dialBackoff) onFailure(now time.Time) time.Duration {
	b.probing.Store(false)
	f := b.failures.Add(1)
	shift := min(int(f-1), 6)
	base := min(time.Duration(1<<shift)*time.Second, maxDialBackoff)
	// Add 0-25% jitter so concurrent callers / clients do not retry in lockstep.
	jitter := time.Duration(rand.Int63n(int64(base/4) + 1))
	d := base + jitter

	target := now.Add(d).UnixNano()
	for {
		cur := b.nextAt.Load()
		if cur >= target || b.nextAt.CompareAndSwap(cur, target) {
			break
		}
	}
	return d
}

func (b *dialBackoff) ready(now time.Time) bool {
	return now.UnixNano() >= b.nextAt.Load() && !b.probing.Load()
}

func (b *dialBackoff) failing() bool {
	return b.failures.Load() > 0
}

// tryAcquire gates dials when backoff is active: if failures > 0, at most one
// probe dial is allowed in flight once nextAt has elapsed.
func (b *dialBackoff) tryAcquire(now time.Time) (isProbe bool, ok bool) {
	if now.UnixNano() < b.nextAt.Load() {
		return false, false
	}
	if b.failures.Load() == 0 {
		return false, true
	}
	if !b.probing.CompareAndSwap(false, true) {
		return false, false
	}
	if now.UnixNano() < b.nextAt.Load() {
		b.probing.Store(false)
		return false, false
	}
	return true, true
}

func (b *dialBackoff) cancelProbe(isProbe bool) {
	if isProbe {
		b.probing.Store(false)
	}
}

func ctrlRetryWait(baseRetry time.Duration, b *dialBackoff, now time.Time) time.Duration {
	d := b.onFailure(now)
	if baseRetry > 0 && baseRetry < time.Second {
		return max(baseRetry, min(d, 8*baseRetry))
	}
	return max(baseRetry, d)
}
