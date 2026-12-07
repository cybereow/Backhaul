//go:build linux

package handlers

import (
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"testing"
	"time"
)

func tcpLoopbackPair(t *testing.T) (*net.TCPConn, *net.TCPConn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	type res struct {
		c   net.Conn
		err error
	}
	ch := make(chan res, 1)
	go func() {
		c, e := ln.Accept()
		ch <- res{c, e}
	}()
	c1, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	r := <-ch
	if r.err != nil {
		c1.Close()
		t.Fatalf("accept: %v", r.err)
	}
	t.Cleanup(func() {
		c1.Close()
		r.c.Close()
	})
	return c1.(*net.TCPConn), r.c.(*net.TCPConn)
}

func TestSplicePipeSizeScalesWithKernel(t *testing.T) {
	p, err := newSplicePipe()
	if err != nil {
		t.Fatalf("newSplicePipe: %v", err)
	}
	defer p.close()
	if p.cap.Load() <= 0 || p.defCap <= 0 {
		t.Fatalf("pipe cap = %d defCap = %d, want > 0", p.cap.Load(), p.defCap)
	}
	if int(p.cap.Load()) != p.defCap {
		t.Fatalf("fresh pipe cap = %d, want kernel default %d (demand-grown, not eager max)", p.cap.Load(), p.defCap)
	}
}

func TestSplicePipeDemandGrowthAndSoftLimitSafety(t *testing.T) {
	base := splicePipeBytes.Load()
	pageFloor := int64(os.Getpagesize() * 2)

	// 100 concurrent pipes under an unprivileged UID must stay above the
	// 1-2 page kernel soft-limit clamp and return splicePipeBytes to baseline.
	pipes := make([]*splicePipe, 0, 100)
	for i := 0; i < 100; i++ {
		p, err := newSplicePipe()
		if err != nil {
			for _, op := range pipes {
				op.close()
			}
			t.Fatalf("newSplicePipe #%d: %v", i, err)
		}
		if p.cap.Load() <= pageFloor {
			capVal := p.cap.Load()
			p.close()
			for _, op := range pipes {
				op.close()
			}
			t.Fatalf("pipe #%d clamped to %d <= %d bytes (pipe-user-pages-soft exhausted)", i, capVal, pageFloor)
		}
		pipes = append(pipes, p)
	}
	if got := splicePipeBytes.Load(); got <= base {
		t.Fatalf("expected splicePipeBytes > %d while 100 pipes open, got %d", base, got)
	}
	for _, p := range pipes {
		p.close()
	}
	if got := splicePipeBytes.Load(); got != base {
		t.Fatalf("splicePipeBytes = %d after closing all pipes, want %d", got, base)
	}

	// Verify demand growth and shrink-on-release.
	p, err := newSplicePipe()
	if err != nil {
		t.Fatalf("newSplicePipe: %v", err)
	}
	defer p.close()
	if maxSz := kernelPipeMaxSize(); maxSz > p.defCap {
		p.tryGrow(maxSz)
		if int(p.cap.Load()) <= p.defCap {
			t.Logf("tryGrow did not increase above defCap=%d (budget=%d, pipeMax=%d)", p.defCap, splicePipeBudgetBytes(), maxSz)
		}
		p.shrinkToDefault()
		if int(p.cap.Load()) != p.defCap {
			t.Fatalf("after shrinkToDefault cap = %d, want %d", p.cap.Load(), p.defCap)
		}
	}
}

func TestSpliceCopyIntegrity16MiB(t *testing.T) {
	const total = 16 << 20
	data := make([]byte, total)
	if _, err := rand.Read(data); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	wantHash := sha256.Sum256(data)

	inCli, inSrv := tcpLoopbackPair(t)
	outCli, outSrv := tcpLoopbackPair(t)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, _ = inCli.Write(data)
		_ = inCli.CloseWrite()
	}()

	gotHashCh := make(chan [32]byte, 1)
	go func() {
		h := sha256.New()
		_, _ = io.Copy(h, outSrv)
		var sum [32]byte
		copy(sum[:], h.Sum(nil))
		gotHashCh <- sum
	}()

	n, err := spliceCopy(outCli, inSrv)
	_ = outCli.CloseWrite()
	wg.Wait()
	if err != nil {
		t.Fatalf("spliceCopy: %v", err)
	}
	if n != total {
		t.Fatalf("spliceCopy wrote %d bytes, want %d", n, total)
	}
	gotHash := <-gotHashCh
	if gotHash != wantHash {
		t.Fatalf("sha256 mismatch")
	}
}

func TestSpliceCopyReadDeadlineAndResume(t *testing.T) {
	inCli, inSrv := tcpLoopbackPair(t)
	outCli, outSrv := tcpLoopbackPair(t)

	payload := []byte("hello-before-and-after-deadline")
	if _, err := inCli.Write(payload[:12]); err != nil {
		t.Fatalf("write part 1: %v", err)
	}
	// Let part 1 arrive, then set a short read deadline so spliceCopy stops cleanly.
	time.Sleep(20 * time.Millisecond)
	_ = inSrv.SetReadDeadline(time.Now().Add(30 * time.Millisecond))

	n1, err := spliceCopy(outCli, inSrv)
	var ne net.Error
	if !errors.As(err, &ne) || !ne.Timeout() {
		t.Fatalf("spliceCopy err = %v, want net.Error timeout", err)
	}
	if n1 != 12 {
		t.Fatalf("first spliceCopy n = %d, want 12", n1)
	}

	_ = inSrv.SetReadDeadline(time.Time{})
	go func() {
		_, _ = inCli.Write(payload[12:])
		_ = inCli.CloseWrite()
	}()

	n2, err := spliceCopy(outCli, inSrv)
	_ = outCli.CloseWrite()
	if err != nil {
		t.Fatalf("second spliceCopy: %v", err)
	}
	if n1+n2 != int64(len(payload)) {
		t.Fatalf("total = %d, want %d", n1+n2, len(payload))
	}
	got, err := io.ReadAll(outSrv)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if string(got) != string(payload) {
		t.Fatalf("got %q, want %q", got, payload)
	}
}

func TestSpliceCopyDirtyPipeDisposedOnDstClose(t *testing.T) {
	inCli, inSrv := tcpLoopbackPair(t)
	outCli, outSrv := tcpLoopbackPair(t)

	// Fill outSrv unread so outCli backs up and leaves bytes in the pipe when closed.
	_ = outSrv.Close()
	go func() {
		buf := make([]byte, 256<<10)
		for i := 0; i < 8; i++ {
			if _, err := inCli.Write(buf); err != nil {
				return
			}
		}
		_ = inCli.CloseWrite()
	}()

	go func() {
		time.Sleep(30 * time.Millisecond)
		_ = outCli.Close()
	}()

	_, err := spliceCopy(outCli, inSrv)
	if err == nil {
		t.Fatal("expected error when dst closed mid-transfer")
	}

	// Subsequent spliceCopy must still work cleanly (dirty pipe was closed, not pooled).
	inCli2, inSrv2 := tcpLoopbackPair(t)
	outCli2, outSrv2 := tcpLoopbackPair(t)
	want := []byte("clean-after-dirty-pipe")
	go func() {
		_, _ = inCli2.Write(want)
		_ = inCli2.CloseWrite()
	}()
	n, err := spliceCopy(outCli2, inSrv2)
	_ = outCli2.CloseWrite()
	if err != nil {
		t.Fatalf("subsequent spliceCopy: %v", err)
	}
	if n != int64(len(want)) {
		t.Fatalf("n = %d, want %d", n, len(want))
	}
	got, _ := io.ReadAll(outSrv2)
	if string(got) != string(want) {
		t.Fatalf("got %q, want %q", got, want)
	}
}
