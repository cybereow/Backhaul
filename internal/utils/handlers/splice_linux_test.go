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

func TestSpliceIdleConnectionsHoldZeroPipes(t *testing.T) {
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

	// Let all 240 copyRaw goroutines enter SyscallConn.Read and park on EAGAIN.
	time.Sleep(150 * time.Millisecond)

	idlePipes := countSelfPipeFDs(t)
	if delta := idlePipes - basePipes; delta > 64 {
		t.Fatalf("idle connections created too many pooled pipes: base=%d idle=%d delta=%d (want <= 64)", basePipes, idlePipes, delta)
	}
	if budget := splicePipeBudgetBytes(); budget > 0 && splicePipeBytes.Load() > budget {
		t.Fatalf("splicePipeBytes=%d exceeded budget=%d", splicePipeBytes.Load(), budget)
	}

	// Trigger two GC cycles to flush sync.Pool's victim cache, then yield briefly
	// so runtime.AddCleanup goroutines finish closing any collected pool pipes.
	runtime.GC()
	runtime.GC()
	runtime.Gosched()
	time.Sleep(100 * time.Millisecond)
	afterGCPipes := countSelfPipeFDs(t)
	if delta := afterGCPipes - basePipes; delta > 4 {
		t.Fatalf("idle goroutines retained pipes across GC: base=%d afterGC=%d delta=%d (want <= 4)", basePipes, afterGCPipes, delta)
	}

	// Verify an active 4 MiB transfer still works at full pipe size while 240 idle pumps are parked.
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

	if gotBytes := splicePipeBytes.Load(); gotBytes < int64(kernelPipeMaxSize()) {
		t.Fatalf("expected full-size pipe allocation >= %d bytes, got %d", kernelPipeMaxSize(), gotBytes)
	}

	for _, c := range closers {
		c.Close()
	}
	wg.Wait()
}

func TestSpliceBudgetFallbackAndRecovery(t *testing.T) {
	runtime.GC()
	time.Sleep(20 * time.Millisecond)
	runtime.GC()

	budget := int64(kernelPipeMaxSize())
	testPipeBudgetBytes.Store(budget)
	defer testPipeBudgetBytes.Store(0)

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
	if used := splicePipeBytes.Load(); used > budget {
		t.Fatalf("splicePipeBytes=%d exceeded budget=%d", used, budget)
	}
}

func TestCopyRawNExactAndEarlyEOF(t *testing.T) {
	// Exact N with trailing bytes left intact on src.
	srcApp, srcTun := tcpLoopbackPair(t)
	dstTun, dstApp := tcpLoopbackPair(t)

	part1 := bytes.Repeat([]byte("A"), 128<<10)
	part2 := []byte("TRAILING-DATA")

	go func() {
		_, _ = srcApp.Write(part1)
		_, _ = srcApp.Write(part2)
		srcApp.(*net.TCPConn).CloseWrite()
	}()

	gotN, err := copyRawN(dstTun, srcTun, int64(len(part1)))
	if err != nil {
		t.Fatalf("copyRawN exact failed: %v", err)
	}
	if gotN != int64(len(part1)) {
		t.Fatalf("copyRawN copied %d, want %d", gotN, len(part1))
	}
	dstTun.(*net.TCPConn).CloseWrite()

	received, err := io.ReadAll(dstApp)
	if err != nil || !bytes.Equal(received, part1) {
		t.Fatalf("part1 mismatch: len=%d err=%v", len(received), err)
	}
	trailing, err := io.ReadAll(srcTun)
	if err != nil || !bytes.Equal(trailing, part2) {
		t.Fatalf("trailing mismatch: got=%q err=%v", trailing, err)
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

func TestCopyRawDeadlinePauseAndResume(t *testing.T) {
	srcApp, srcTun := tcpLoopbackPair(t)
	dstTun, dstApp := tcpLoopbackPair(t)

	first := bytes.Repeat([]byte("B"), 64<<10)
	second := bytes.Repeat([]byte("C"), 64<<10)

	if _, err := srcApp.Write(first); err != nil {
		t.Fatalf("write first: %v", err)
	}

	type copyRes struct {
		n   int64
		err error
	}
	resCh := make(chan copyRes, 1)
	go func() {
		n, err := copyRaw(dstTun, srcTun)
		resCh <- copyRes{n, err}
	}()

	buf := make([]byte, len(first))
	if _, err := io.ReadFull(dstApp, buf); err != nil {
		t.Fatalf("read first: %v", err)
	}
	if !bytes.Equal(buf, first) {
		t.Fatalf("first chunk mismatch")
	}

	// Pause via read deadline while copyRaw is parked.
	if err := srcTun.SetReadDeadline(time.Now()); err != nil {
		t.Fatalf("SetReadDeadline: %v", err)
	}
	res := <-resCh
	if !isTimeout(res.err) {
		t.Fatalf("expected timeout error on pause, got n=%d err=%v", res.n, res.err)
	}

	// Clear deadline and resume cleanly.
	if err := srcTun.SetReadDeadline(time.Time{}); err != nil {
		t.Fatalf("clear SetReadDeadline: %v", err)
	}
	go func() {
		n, err := copyRaw(dstTun, srcTun)
		dstTun.(*net.TCPConn).CloseWrite()
		resCh <- copyRes{n, err}
	}()
	if _, err := srcApp.Write(second); err != nil {
		t.Fatalf("write second: %v", err)
	}
	srcApp.(*net.TCPConn).CloseWrite()

	gotSecond, err := io.ReadAll(dstApp)
	if err != nil {
		t.Fatalf("read second: %v", err)
	}
	if !bytes.Equal(gotSecond, second) {
		t.Fatalf("second chunk mismatch: len=%d", len(gotSecond))
	}
	res2 := <-resCh
	if res2.err != nil || res2.n != int64(len(second)) {
		t.Fatalf("resume copyRaw failed: n=%d err=%v", res2.n, res2.err)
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

func runBenchTransfer(b *testing.B, idleConns int, useStdlib bool) {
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
				_, _ = spliceCopy(dst, src, -1)
			}
		}(y, x)
		go func(dst, src net.Conn) {
			defer idleWg.Done()
			if useStdlib {
				_, _ = io.Copy(dst, src)
			} else {
				_, _ = spliceCopy(dst, src, -1)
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
				_, err = spliceCopy(dstTun, srcTun, -1)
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

func BenchmarkSpliceVsStdlib(b *testing.B) {
	b.Run("SpliceCopy_0Idle", func(b *testing.B) {
		runBenchTransfer(b, 0, false)
	})
	b.Run("StdlibIOCopy_0Idle", func(b *testing.B) {
		runBenchTransfer(b, 0, true)
	})
	b.Run("SpliceCopy_100Idle", func(b *testing.B) {
		runBenchTransfer(b, 100, false)
	})
	b.Run("StdlibIOCopy_100Idle", func(b *testing.B) {
		runBenchTransfer(b, 100, true)
	})
}

func runSmallChunkBench(b *testing.B, useStdlib bool) {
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
				_, err = spliceCopy(dstTun, srcTun, -1)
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

func BenchmarkSpliceSmallChunks(b *testing.B) {
	b.Run("SpliceCopy_4KiB", func(b *testing.B) {
		runSmallChunkBench(b, false)
	})
	b.Run("StdlibIOCopy_4KiB", func(b *testing.B) {
		runSmallChunkBench(b, true)
	})
}
