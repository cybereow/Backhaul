package transport

import (
	"sync"
	"sync/atomic"
	"testing"
)

func TestReserveStripeLegsAtomicCapAndHeadroom(t *testing.T) {
	s := &WsTransport{}
	const rawStripe = 4
	const maxTotal = int32(rawStripe * 2)

	var wg sync.WaitGroup
	var granted atomic.Int32
	var zeroCount atomic.Int32
	var maxObserved atomic.Int32

	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			n := s.reserveStripeLegs(rawStripe)
			cur := s.activeStripeLegs.Load()
			for {
				prev := maxObserved.Load()
				if cur <= prev || maxObserved.CompareAndSwap(prev, cur) {
					break
				}
			}
			if n == 0 {
				zeroCount.Add(1)
				return
			}
			granted.Add(int32(n))
		}()
	}
	wg.Wait()

	if maxObserved.Load() > maxTotal {
		t.Fatalf("activeStripeLegs exceeded 2*rawStripe: got %d want <= %d", maxObserved.Load(), maxTotal)
	}
	if s.activeStripeLegs.Load() != maxTotal {
		t.Fatalf("final activeStripeLegs = %d, want %d", s.activeStripeLegs.Load(), maxTotal)
	}
	if granted.Load() != maxTotal {
		t.Fatalf("sum of granted legs = %d, want %d", granted.Load(), maxTotal)
	}
	if zeroCount.Load() == 0 {
		t.Fatal("expected excess concurrent callers to be capped at 0")
	}

	// Releasing a flow frees headroom so another caller can reserve again.
	s.activeStripeLegs.Add(-2)
	if got := s.reserveStripeLegs(rawStripe); got != 2 {
		t.Fatalf("reserveStripeLegs after release = %d, want 2", got)
	}
}
