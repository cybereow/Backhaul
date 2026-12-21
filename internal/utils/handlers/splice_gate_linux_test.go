//go:build linux

package handlers

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func countSelfPipeFDs(tb testing.TB) int {
	tb.Helper()
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		tb.Fatalf("readdir /proc/self/fd: %v", err)
	}
	count := 0
	for _, e := range entries {
		target, err := os.Readlink(filepath.Join("/proc/self/fd", e.Name()))
		if err == nil && strings.HasPrefix(target, "pipe:[") {
			count++
		}
	}
	return count
}

func tcpLoopbackPair(tb testing.TB) (net.Conn, net.Conn) {
	tb.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	type res struct {
		c   net.Conn
		err error
	}
	ch := make(chan res, 1)
	go func() {
		c, err := ln.Accept()
		ch <- res{c, err}
	}()

	cli, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		tb.Fatalf("dial: %v", err)
	}
	srvRes := <-ch
	if srvRes.err != nil {
		cli.Close()
		tb.Fatalf("accept: %v", srvRes.err)
	}
	tb.Cleanup(func() {
		cli.Close()
		srvRes.c.Close()
	})
	return cli, srvRes.c
}

func TestNativeSpliceGateIdleConnectionsHoldZeroPipes(t *testing.T) {
	runtime.GC()
	runtime.GC()
	basePipes := countSelfPipeFDs(t)

	const idleFlows = 120
	var wg sync.WaitGroup
	closers := make([]net.Conn, 0, idleFlows*4)

	for i := 0; i < idleFlows; i++ {
		inApp, inPeer := tcpLoopbackPair(t)
		outPeer, outApp := tcpLoopbackPair(t)
		closers = append(closers, inApp, inPeer, outPeer, outApp)

		wg.Add(2)
		go func(a, b net.Conn) {
			defer wg.Done()
			_, _ = copyRaw(b, a)
		}(inPeer, outPeer)
		go func(a, b net.Conn) {
			defer wg.Done()
			_, _ = copyRaw(a, b)
		}(inPeer, outPeer)
	}

	time.Sleep(100 * time.Millisecond)

	// Zero pipes should be created for idle flows even without GC.
	if delta := countSelfPipeFDs(t) - basePipes; delta != 0 {
		t.Fatalf("idle connections created pipes: base=%d now=%d delta=%d (want 0)", basePipes, countSelfPipeFDs(t), delta)
	}

	// Active 4 MiB bulk flow alongside the 240 idle goroutines must transfer byte-exact.
	const payloadSize = 4 << 20
	srcApp, srcTun := tcpLoopbackPair(t)
	dstTun, dstApp := tcpLoopbackPair(t)

	want := bytes.Repeat([]byte("0123456789abcdef"), payloadSize/16)
	wantHash := sha256.Sum256(want)

	doneCopy := make(chan error, 1)
	go func() {
		_, err := copyRaw(dstTun, srcTun)
		dstTun.Close()
		doneCopy <- err
	}()
	go func() {
		_, _ = srcApp.Write(want)
		srcApp.(*net.TCPConn).CloseWrite()
	}()

	h := sha256.New()
	gotN, err := io.Copy(h, dstApp)
	if err != nil {
		t.Fatalf("read transferred payload: %v", err)
	}
	if gotN != payloadSize {
		t.Fatalf("transferred %d bytes, want %d", gotN, payloadSize)
	}
	if cerr := <-doneCopy; cerr != nil {
		t.Fatalf("copyRaw error: %v", cerr)
	}
	if !bytes.Equal(h.Sum(nil), wantHash[:]) {
		t.Fatalf("payload sha256 mismatch")
	}

	for _, c := range closers {
		c.Close()
	}
	wg.Wait()
}

func TestNativeSpliceGateIdleReclaim(t *testing.T) {
	old := spliceIdleTimeoutNanos.Swap(int64(150 * time.Millisecond))
	defer spliceIdleTimeoutNanos.Store(old)

	srcApp, srcTun := tcpLoopbackPair(t)
	dstTun, dstApp := tcpLoopbackPair(t)

	const partSize = 512 << 10
	part1 := bytes.Repeat([]byte("R"), partSize)
	part2 := bytes.Repeat([]byte("S"), partSize)

	done := make(chan error, 1)
	go func() {
		_, err := copyRaw(dstTun, srcTun)
		dstTun.(*net.TCPConn).CloseWrite()
		done <- err
	}()

	if _, err := srcApp.Write(part1); err != nil {
		t.Fatalf("write part1: %v", err)
	}
	got1 := make([]byte, partSize)
	if _, err := io.ReadFull(dstApp, got1); err != nil {
		t.Fatalf("read part1: %v", err)
	}
	if !bytes.Equal(got1, part1) {
		t.Fatalf("part1 mismatch")
	}

	// Wait past spliceIdleTimeout (150ms) so native splice slot is reclaimed.
	deadline := time.Now().Add(2 * time.Second)
	for activeSpliceSlots.Load() != 0 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if got := activeSpliceSlots.Load(); got != 0 {
		t.Fatalf("expected activeSpliceSlots=0 after idle reclaim, got %d", got)
	}

	if _, err := srcApp.Write(part2); err != nil {
		t.Fatalf("write part2: %v", err)
	}
	srcApp.(*net.TCPConn).CloseWrite()

	got2, err := io.ReadAll(dstApp)
	if err != nil || !bytes.Equal(got2, part2) {
		t.Fatalf("part2 mismatch: len=%d err=%v", len(got2), err)
	}
	if err := <-done; err != nil {
		t.Fatalf("copyRaw error: %v", err)
	}
}

func TestNativeSpliceGateSlotCapFallback(t *testing.T) {
	testSpliceSlotCap.Store(1)
	defer testSpliceSlotCap.Store(0)

	const (
		streams     = 4
		payloadSize = 2 << 20
	)
	var wg sync.WaitGroup
	errCh := make(chan error, streams)

	for i := 0; i < streams; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			srcApp, srcTun := tcpLoopbackPair(t)
			dstTun, dstApp := tcpLoopbackPair(t)

			seed := byte(i + 1)
			payload := bytes.Repeat([]byte{seed, seed ^ 0x55, seed ^ 0xAA, 0x3C}, payloadSize/4)
			wantHash := sha256.Sum256(payload)

			copyDone := make(chan error, 1)
			go func() {
				n, err := copyRaw(dstTun, srcTun)
				dstTun.(*net.TCPConn).CloseWrite()
				if err != nil {
					copyDone <- err
					return
				}
				if n != payloadSize {
					copyDone <- io.ErrShortWrite
					return
				}
				copyDone <- nil
			}()
			go func() {
				_, _ = srcApp.Write(payload)
				srcApp.(*net.TCPConn).CloseWrite()
			}()

			h := sha256.New()
			gotN, err := io.Copy(h, dstApp)
			if err != nil {
				errCh <- err
				return
			}
			if gotN != payloadSize || !bytes.Equal(h.Sum(nil), wantHash[:]) {
				errCh <- io.ErrUnexpectedEOF
				return
			}
			if cerr := <-copyDone; cerr != nil {
				errCh <- cerr
			}
		}()
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("concurrent fallback transfer failed: %v", err)
		}
	}
	if got := activeSpliceSlots.Load(); got != 0 {
		t.Fatalf("expected activeSpliceSlots=0, got %d", got)
	}
}

func TestNativeSpliceGatePauseDuringWarmupAndBulk(t *testing.T) {
	runPauseCase := func(t *testing.T, firstSize int) {
		t.Helper()
		srcApp, srcTun := tcpLoopbackPair(t)
		dstTun, dstApp := tcpLoopbackPair(t)

		first := bytes.Repeat([]byte("P"), firstSize)
		second := bytes.Repeat([]byte("Q"), 128<<10)

		if _, err := srcApp.Write(first); err != nil {
			t.Fatalf("write first: %v", err)
		}

		var pauseReq atomic.Bool
		type res struct {
			n   int64
			err error
		}
		resCh := make(chan res, 1)
		go func() {
			n, err := copyRawPausable(dstTun, srcTun, &pauseReq)
			resCh <- res{n, err}
		}()

		gotFirst := make([]byte, len(first))
		if _, err := io.ReadFull(dstApp, gotFirst); err != nil {
			t.Fatalf("read first: %v", err)
		}
		if !bytes.Equal(gotFirst, first) {
			t.Fatalf("first chunk mismatch")
		}

		pauseReq.Store(true)
		if err := srcTun.SetReadDeadline(time.Now()); err != nil {
			t.Fatalf("SetReadDeadline: %v", err)
		}
		r1 := <-resCh
		if !isTimeout(r1.err) {
			t.Fatalf("expected timeout on pause, got n=%d err=%v", r1.n, r1.err)
		}

		pauseReq.Store(false)
		if err := srcTun.SetReadDeadline(time.Time{}); err != nil {
			t.Fatalf("clear SetReadDeadline: %v", err)
		}
		go func() {
			n, err := copyRawPausable(dstTun, srcTun, &pauseReq)
			dstTun.(*net.TCPConn).CloseWrite()
			resCh <- res{n, err}
		}()

		if _, err := srcApp.Write(second); err != nil {
			t.Fatalf("write second: %v", err)
		}
		srcApp.(*net.TCPConn).CloseWrite()

		gotSecond, err := io.ReadAll(dstApp)
		if err != nil || !bytes.Equal(gotSecond, second) {
			t.Fatalf("second chunk mismatch: len=%d err=%v", len(gotSecond), err)
		}
		r2 := <-resCh
		if r2.err != nil || r2.n != int64(len(second)) {
			t.Fatalf("resume failed: n=%d err=%v", r2.n, r2.err)
		}
	}

	t.Run("warmup_phase_below_64KiB", func(t *testing.T) {
		runPauseCase(t, 16<<10)
	})
	t.Run("bulk_phase_above_64KiB", func(t *testing.T) {
		runPauseCase(t, 256<<10)
	})
}

func TestCopyRawNExactAndEarlyEOF(t *testing.T) {
	for _, size := range []int{16 << 10, 256 << 10} {
		srcApp, srcTun := tcpLoopbackPair(t)
		dstTun, dstApp := tcpLoopbackPair(t)

		part1 := bytes.Repeat([]byte("A"), size)
		part2 := []byte("TRAILING-DATA")

		go func() {
			_, _ = srcApp.Write(part1)
			_, _ = srcApp.Write(part2)
			srcApp.(*net.TCPConn).CloseWrite()
		}()

		gotN, err := copyRawN(dstTun, srcTun, int64(len(part1)))
		if err != nil {
			t.Fatalf("size=%d copyRawN exact failed: %v", size, err)
		}
		if gotN != int64(len(part1)) {
			t.Fatalf("size=%d copyRawN copied %d, want %d", size, gotN, len(part1))
		}
		dstTun.(*net.TCPConn).CloseWrite()

		received, err := io.ReadAll(dstApp)
		if err != nil || !bytes.Equal(received, part1) {
			t.Fatalf("size=%d part1 mismatch: len=%d err=%v", size, len(received), err)
		}
		trailing, err := io.ReadAll(srcTun)
		if err != nil || !bytes.Equal(trailing, part2) {
			t.Fatalf("size=%d trailing mismatch: got=%q err=%v", size, trailing, err)
		}
	}

	// Early EOF before N must return io.EOF.
	srcApp2, srcTun2 := tcpLoopbackPair(t)
	dstTun2, _ := tcpLoopbackPair(t)
	go func() {
		_, _ = srcApp2.Write([]byte("short"))
		srcApp2.(*net.TCPConn).CloseWrite()
	}()
	got2, err2 := copyRawN(dstTun2, srcTun2, 4096)
	if !errors.Is(err2, io.EOF) || got2 != 5 {
		t.Fatalf("expected (5, io.EOF), got (%d, %v)", got2, err2)
	}
}

func cpuTimeSec() float64 {
	var ru unix.Rusage
	if err := unix.Getrusage(unix.RUSAGE_SELF, &ru); err != nil {
		return 0
	}
	u := float64(ru.Utime.Sec) + float64(ru.Utime.Usec)/1e6
	s := float64(ru.Stime.Sec) + float64(ru.Stime.Usec)/1e6
	return u + s
}

func runGateBenchTransfer(b *testing.B, idleConns int, useStdlib bool) {
	b.Helper()
	const totalBytes = 64 << 20

	var idleWg sync.WaitGroup
	var idleClosers []net.Conn
	for i := 0; i < idleConns; i++ {
		a, x := tcpLoopbackPair(b)
		y, z := tcpLoopbackPair(b)
		idleClosers = append(idleClosers, a, x, y, z)
		idleWg.Add(2)
		go func(dst, src net.Conn) {
			defer idleWg.Done()
			if useStdlib {
				_, _ = io.Copy(dst, src)
			} else {
				_, _ = copyRaw(dst, src)
			}
		}(y, x)
		go func(dst, src net.Conn) {
			defer idleWg.Done()
			if useStdlib {
				_, _ = io.Copy(dst, src)
			} else {
				_, _ = copyRaw(dst, src)
			}
		}(x, y)
	}
	if idleConns > 0 {
		time.Sleep(100 * time.Millisecond)
	}
	pipesDuringIdle := countSelfPipeFDs(b)

	chunk := make([]byte, 256<<10)
	b.ResetTimer()
	cpuStart := cpuTimeSec()
	wallStart := time.Now()

	for i := 0; i < b.N; i++ {
		srcApp, srcTun := tcpLoopbackPair(b)
		dstTun, dstApp := tcpLoopbackPair(b)

		done := make(chan error, 1)
		go func() {
			var err error
			if useStdlib {
				_, err = io.Copy(dstTun, srcTun)
			} else {
				_, err = copyRaw(dstTun, srcTun)
			}
			dstTun.(*net.TCPConn).CloseWrite()
			done <- err
		}()
		go func() {
			rem := totalBytes
			for rem > 0 {
				n := min(rem, len(chunk))
				if _, err := srcApp.Write(chunk[:n]); err != nil {
					return
				}
				rem -= n
			}
			srcApp.(*net.TCPConn).CloseWrite()
		}()

		if _, err := io.Copy(io.Discard, dstApp); err != nil {
			b.Fatalf("read discard: %v", err)
		}
		if err := <-done; err != nil {
			b.Fatalf("transfer: %v", err)
		}
	}

	wallSec := time.Since(wallStart).Seconds()
	cpuSec := cpuTimeSec() - cpuStart
	mb := float64(totalBytes*b.N) / 1e6
	b.StopTimer()

	b.ReportMetric(cpuSec*1000.0/mb, "ms_cpu/MB")
	b.ReportMetric(mb*8.0/wallSec, "Mbps")
	b.ReportMetric(float64(pipesDuringIdle), "pipe_fds")

	for _, c := range idleClosers {
		c.Close()
	}
	idleWg.Wait()
}

func runGateSmallChunkBench(b *testing.B, useStdlib bool) {
	b.Helper()
	const (
		chunks    = 2000
		chunkSize = 4 << 10
		total     = chunks * chunkSize
	)
	payload := bytes.Repeat([]byte{0x5A}, chunkSize)
	b.ResetTimer()
	cpuStart := cpuTimeSec()
	wallStart := time.Now()

	for i := 0; i < b.N; i++ {
		srcApp, srcTun := tcpLoopbackPair(b)
		dstTun, dstApp := tcpLoopbackPair(b)
		if tc, ok := srcApp.(*net.TCPConn); ok {
			_ = tc.SetNoDelay(true)
		}
		done := make(chan error, 1)
		go func() {
			var err error
			if useStdlib {
				_, err = io.Copy(dstTun, srcTun)
			} else {
				_, err = copyRaw(dstTun, srcTun)
			}
			dstTun.(*net.TCPConn).CloseWrite()
			done <- err
		}()
		go func() {
			for c := 0; c < chunks; c++ {
				if _, err := srcApp.Write(payload); err != nil {
					return
				}
				if c%4 == 0 {
					runtime.Gosched()
				}
			}
			srcApp.(*net.TCPConn).CloseWrite()
		}()
		if _, err := io.Copy(io.Discard, dstApp); err != nil {
			b.Fatalf("read discard: %v", err)
		}
		if err := <-done; err != nil {
			b.Fatalf("transfer: %v", err)
		}
	}

	wallSec := time.Since(wallStart).Seconds()
	cpuSec := cpuTimeSec() - cpuStart
	mb := float64(total*b.N) / 1e6
	b.StopTimer()
	b.ReportMetric(cpuSec*1000.0/mb, "ms_cpu/MB")
	b.ReportMetric(mb*8.0/wallSec, "Mbps")
}

func BenchmarkNativeSpliceGateVsStdlib(b *testing.B) {
	b.Run("Gate_0Idle", func(b *testing.B) {
		runGateBenchTransfer(b, 0, false)
	})
	b.Run("Stdlib_0Idle", func(b *testing.B) {
		runGateBenchTransfer(b, 0, true)
	})
	b.Run("Gate_100Idle", func(b *testing.B) {
		runGateBenchTransfer(b, 100, false)
	})
	b.Run("Stdlib_100Idle", func(b *testing.B) {
		runGateBenchTransfer(b, 100, true)
	})
	b.Run("Gate_4KiB", func(b *testing.B) {
		runGateSmallChunkBench(b, false)
	})
	b.Run("Stdlib_4KiB", func(b *testing.B) {
		runGateSmallChunkBench(b, true)
	})
}

func TestSplicePipeDisabledFallsBackToReadWrite(t *testing.T) {
	usable, actual := probeSplicePipe()
	if actual <= 0 {
		t.Fatalf("probeSplicePipe returned non-positive actual size: %d", actual)
	}
	if usable != (actual >= minSplicePipeSize()) {
		t.Fatalf("probeSplicePipe mismatch: usable=%v actual=%d min=%d", usable, actual, minSplicePipeSize())
	}

	prev := testSplicePipeUsable.Swap(-1)
	defer testSplicePipeUsable.Store(prev)

	if p, err := newSplicePipe(64 << 10); err == nil || p != nil {
		if p != nil {
			p.Close()
		}
		t.Fatalf("expected newSplicePipe to fail when splice pipe is unusable, got err=%v", err)
	}

	// Verify both unbounded (limit < 0) and bounded (limit > 0) TCP-to-TCP copies
	// succeed with exact payload integrity and zero native splice slots checked out.
	for _, bounded := range []bool{false, true} {
		srcApp, srcTun := tcpLoopbackPair(t)
		dstTun, dstApp := tcpLoopbackPair(t)
		payload := bytes.Repeat([]byte{0x3C}, 2<<20) // 2 MiB (> promoteThreshold)

		errCh := make(chan error, 1)
		go func() {
			var err error
			if bounded {
				_, err = copyRawN(dstTun, srcTun, int64(len(payload)))
			} else {
				_, err = copyRaw(dstTun, srcTun)
			}
			_ = dstTun.(*net.TCPConn).CloseWrite()
			errCh <- err
		}()
		go func() {
			_, _ = srcApp.Write(payload)
			_ = srcApp.(*net.TCPConn).CloseWrite()
		}()

		got, err := io.ReadAll(dstApp)
		if err != nil {
			t.Fatalf("bounded=%v read err: %v", bounded, err)
		}
		if err := <-errCh; err != nil {
			t.Fatalf("bounded=%v copy err: %v", bounded, err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("bounded=%v payload mismatch: got %d bytes want %d", bounded, len(got), len(payload))
		}
		if slots := ActiveNativeSpliceSlots(); slots != 0 {
			t.Fatalf("bounded=%v expected 0 native splice slots when disabled, got %d", bounded, slots)
		}
	}
}
