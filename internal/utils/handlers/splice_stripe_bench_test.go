package handlers

import (
	"context"
	"io"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/musix/backhaul/internal/utils/network"
)

func BenchmarkSpliceStripe1Core(b *testing.B) {
	prevProcs := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(prevProcs)

	const chunkBytes = 16 << 20
	payload := make([]byte, chunkBytes)

	b.ReportAllocs()
	b.SetBytes(chunkBytes)

	for i := 0; i < b.N; i++ {
		b.StopTimer()
		appASide, pumpAApp := stripeTCPPair(b)
		appBSide, pumpBApp := stripeTCPPair(b)

		const numLegs = 3
		legsA := make([]SpliceStripeLegSpec, numLegs)
		legsB := make([]SpliceStripeLegSpec, numLegs)
		now := time.Now()
		for j := 0; j < numLegs; j++ {
			a, c := stripeTCPPair(b)
			legsA[j] = SpliceStripeLegSpec{Conn: a, Born: now, Dir: network.DirAny}
			legsB[j] = SpliceStripeLegSpec{Conn: c, Born: now, Dir: network.DirAny}
		}

		ctx, cancel := context.WithCancel(context.Background())
		pA := NewSpliceStripePump(SpliceStripeConfig{ChunkCap: 512 << 10}, legsA)
		pB := NewSpliceStripePump(SpliceStripeConfig{ChunkCap: 512 << 10}, legsB)

		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); pA.RunDirect(ctx, pumpAApp) }()
		go func() { defer wg.Done(); pB.RunDirect(ctx, pumpBApp) }()

		b.StartTimer()
		go func() {
			_, _ = appASide.Write(payload)
			_ = appASide.CloseWrite()
			_ = appBSide.CloseWrite()
		}()
		_, err := io.Copy(io.Discard, appBSide)
		b.StopTimer()
		if err != nil {
			b.Fatalf("copy err: %v", err)
		}
		cancel()
		wg.Wait()
	}
}
