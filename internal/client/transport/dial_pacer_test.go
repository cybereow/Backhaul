package transport

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestDialPacerConcurrencyAndSpacing(t *testing.T) {
	p := newDialPacer(true, 2, 40*time.Millisecond)
	ctx := context.Background()

	var inFlight atomic.Int32
	var maxSeen atomic.Int32
	var timesMu sync.Mutex
	var starts []time.Time

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rel, _, ok := p.acquire(ctx, nil, 2*time.Second)
			if !ok {
				t.Errorf("expected acquire to succeed")
				return
			}
			cur := inFlight.Add(1)
			for {
				m := maxSeen.Load()
				if cur <= m || maxSeen.CompareAndSwap(m, cur) {
					break
				}
			}
			timesMu.Lock()
			starts = append(starts, time.Now())
			timesMu.Unlock()
			time.Sleep(60 * time.Millisecond)
			inFlight.Add(-1)
			rel()
		}()
	}
	wg.Wait()

	if maxSeen.Load() > 2 {
		t.Fatalf("max concurrent dials = %d, want <= 2", maxSeen.Load())
	}
	if len(starts) != 4 {
		t.Fatalf("starts = %d, want 4", len(starts))
	}
	// Total span across 4 spaced dials (at least 3*40ms = 120ms)
	if span := starts[len(starts)-1].Sub(starts[0]); span < 90*time.Millisecond {
		t.Fatalf("expected spaced launches across 4 dials, got span %v", span)
	}
}

func TestDialPacerDropsWhenQueueExceedsMaxWaitAndAbortsOnBackoff(t *testing.T) {
	p := newDialPacer(true, 1, 120*time.Millisecond)
	ctx := context.Background()

	// First acquires slot immediately.
	rel1, _, ok := p.acquire(ctx, nil, time.Second)
	if !ok {
		t.Fatal("first acquire failed")
	}

	// Second caller waits in queue while slot is held, then backoff trips.
	var b dialBackoff
	done := make(chan bool, 1)
	go func() {
		rel2, _, ok2 := p.acquire(ctx, &b, time.Second)
		if ok2 {
			rel2()
		}
		done <- ok2
	}()

	time.Sleep(30 * time.Millisecond)
	b.onFailure(time.Now())
	rel1()

	if ok2 := <-done; ok2 {
		t.Fatal("expected queued waiter to abort when backoff tripped")
	}

	// Queue exceeding maxWait is dropped immediately.
	p2 := newDialPacer(true, 1, 200*time.Millisecond)
	relA, _, okA := p2.acquire(ctx, nil, time.Second)
	if !okA {
		t.Fatal("acquire A failed")
	}
	defer relA()
	if _, _, okB := p2.acquire(ctx, nil, 50*time.Millisecond); okB {
		t.Fatal("expected acquire B to drop when maxWait exceeded")
	}
}

func TestDialPacerBurstRefillsWithinSetupBudget(t *testing.T) {
	p := newBurstDialPacer(true, 6, 6, 20*time.Millisecond)
	ctx := context.Background()

	var inFlight atomic.Int32
	var maxSeen atomic.Int32
	var succeeded atomic.Int32

	start := time.Now()
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rel, _, ok := p.acquire(ctx, nil, 2*time.Second)
			if !ok {
				t.Errorf("expected burst acquire to succeed")
				return
			}
			succeeded.Add(1)
			cur := inFlight.Add(1)
			for {
				m := maxSeen.Load()
				if cur <= m || maxSeen.CompareAndSwap(m, cur) {
					break
				}
			}
			time.Sleep(15 * time.Millisecond)
			inFlight.Add(-1)
			rel()
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)

	if succeeded.Load() != 16 {
		t.Fatalf("succeeded = %d, want 16", succeeded.Load())
	}
	if maxSeen.Load() > 6 {
		t.Fatalf("max concurrent dials = %d, want <= 6", maxSeen.Load())
	}
	if elapsed >= time.Second {
		t.Fatalf("burst took %v, expected < 1s", elapsed)
	}
}

func TestAllEndpointsLoopback(t *testing.T) {
	if !allEndpointsLoopback([]wsEndpoint{{addr: "127.0.0.1:8080"}, {addr: "localhost:9090"}}) {
		t.Fatal("expected loopback endpoints to return true")
	}
	if allEndpointsLoopback([]wsEndpoint{{addr: "127.0.0.1:8080"}, {addr: "example.com:443"}}) {
		t.Fatal("expected non-loopback endpoint to return false")
	}
	if allEndpointsLoopback(nil) {
		t.Fatal("expected empty endpoints to return false")
	}
}
