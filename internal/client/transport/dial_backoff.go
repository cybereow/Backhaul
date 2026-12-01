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
}

const maxDialBackoff = 60 * time.Second

func (b *dialBackoff) onSuccess() {
	b.failures.Store(0)
	b.nextAt.Store(0)
}

func (b *dialBackoff) reset() {
	b.onSuccess()
}

func (b *dialBackoff) onFailure(now time.Time) time.Duration {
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
	return now.UnixNano() >= b.nextAt.Load()
}

func (b *dialBackoff) failing() bool {
	return b.failures.Load() > 0
}
