package handlers

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"runtime"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
)

func TestPumpSwapperRequestRawOffloadDownloadOnlyMirrorsClient(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Simulated tunnel between server and client.
	srvTun, cliTun := net.Pipe()
	defer srvTun.Close()
	defer cliTun.Close()

	// Simulated app sockets on server and client.
	srvUser, srvApp := net.Pipe()
	defer srvUser.Close()
	defer srvApp.Close()

	cliApp, cliTarget := net.Pipe()
	defer cliApp.Close()
	defer cliTarget.Close()

	logger := logrus.New()
	logger.SetLevel(logrus.DebugLevel)

	// Server has rawOffload enabled; client only allows peer-initiated hcRawSwitch (matching RawStripe >= 2).
	srvSw := NewPromotablePump(ctx, false, srvApp, NewHalfCloseConn(srvTun), logger, nil, 0, false)
	cliSw := NewPromotablePump(ctx, false, cliApp, NewHalfCloseConn(cliTun), logger, nil, 0, false)
	srvSw.EnableRawSpliceOffload()
	cliSw.AllowRawSpliceOffload()
	if err := srvSw.EnableReplay(1 << 20); err != nil {
		t.Fatalf("srv EnableReplay: %v", err)
	}
	if err := cliSw.EnableReplay(1 << 20); err != nil {
		t.Fatalf("cli EnableReplay: %v", err)
	}

	srvSw.Start()
	cliSw.Start()

	const total = 4 << 20 // 4 MiB pure download (client -> server -> user)
	payload := bytes.Repeat([]byte("D"), total)

	readErrCh := make(chan error, 1)
	readBuf := make([]byte, total)
	go func() {
		_, err := io.ReadFull(srvUser, readBuf)
		readErrCh <- err
	}()

	writeErrCh := make(chan error, 1)
	go func() {
		// Send initial chunk, trigger server-side RequestRawOffload while server's
		// upload (srvApp -> srvTun) is completely idle, then send the remainder.
		const firstChunk = 128 << 10
		if _, err := cliTarget.Write(payload[:firstChunk]); err != nil {
			writeErrCh <- err
			return
		}
		srvSw.RequestRawOffload()
		if _, err := cliTarget.Write(payload[firstChunk:]); err != nil {
			writeErrCh <- err
			return
		}
		writeErrCh <- nil
	}()

	select {
	case err := <-writeErrCh:
		if err != nil {
			t.Fatalf("client write failed: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("client write timed out")
	}

	select {
	case err := <-readErrCh:
		if err != nil {
			t.Fatalf("server user read failed: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("server user read timed out")
	}

	if !bytes.Equal(readBuf, payload) {
		t.Fatal("downloaded payload mismatch")
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if srvSw.RawOffloaded() && cliSw.RawOffloaded() {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !srvSw.RawOffloaded() {
		t.Fatal("expected server swapper RawOffloaded() == true")
	}
	if !cliSw.RawOffloaded() {
		t.Fatal("expected client swapper RawOffloaded() == true after mirroring hcRawSwitch")
	}

	cancel()
}

type blockingRecordWriter struct {
	net.Conn
	entered chan []byte
	finish  chan struct{}
}

func (w *blockingRecordWriter) WriteRecord(hdr, payload []byte) (int, error) {
	select {
	case w.entered <- payload:
	default:
	}
	<-w.finish
	return len(hdr) + len(payload), nil
}

func TestPumpSwapperReplayOwnedBufferPinnedDuringReverseRawSwitch(t *testing.T) {
	oldProcs := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(oldProcs)

	a, b := net.Pipe()
	defer b.Close()
	u, v := net.Pipe()
	defer v.Close()

	writer := &blockingRecordWriter{
		Conn:    u,
		entered: make(chan []byte, 1),
		finish:  make(chan struct{}),
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	p := NewPromotablePump(ctx, false, a, NewHalfCloseConn(writer), logrus.New(), nil, 0, false)
	p.AllowRawSpliceOffload()
	if err := p.EnableReplay(1 << 20); err != nil {
		t.Fatalf("EnableReplay: %v", err)
	}
	offloaded := make(chan struct{}, 1)
	p.OnRawOffload(func() {
		select {
		case offloaded <- struct{}{}:
		default:
		}
	})
	p.Start()

	go func() {
		_, _ = b.Write(bytes.Repeat([]byte{0x7B}, HalfCloseReadSize))
	}()
	inFlight := <-writer.entered

	// Trigger reverse hcRawSwitch while WriteRecord is blocked reading inFlight.
	if _, err := v.Write([]byte{hcRawSwitch, 0, 0}); err != nil {
		t.Fatalf("write hcRawSwitch: %v", err)
	}
	select {
	case <-offloaded:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for raw offload")
	}

	// Grab several buffers from copyBufferPool and scribble into them: none may
	// alias inFlight while WriteRecord is still reading it.
	var grabbed []*[]byte
	for i := 0; i < 8; i++ {
		bp := copyBufferPool.Get().(*[]byte)
		grabbed = append(grabbed, bp)
		if len(inFlight) > 0 && &(*bp)[0] == &inFlight[0] {
			close(writer.finish)
			t.Fatal("copyBufferPool returned an owned replay buffer while upload WriteRecord was still reading it")
		}
		(*bp)[0] = 0x42
	}
	if inFlight[0] != 0x7B {
		close(writer.finish)
		t.Fatalf("in-flight upload buffer mutated to 0x%02x", inFlight[0])
	}
	for _, bp := range grabbed {
		copyBufferPool.Put(bp)
	}

	close(writer.finish)
	cancel()
	<-p.DoneWait()
}

func TestPumpSwapperRejectsUnauthorizedRawSwitch(t *testing.T) {
	a, b := net.Pipe()
	defer b.Close()
	u, v := net.Pipe()
	defer v.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Offload is NOT enabled/allowed (simulating raw_replay="always" or WSS).
	p := NewPromotablePump(ctx, false, a, NewHalfCloseConn(u), logrus.New(), nil, 0, false)
	if err := p.EnableReplay(1 << 20); err != nil {
		t.Fatalf("EnableReplay: %v", err)
	}
	p.Start()

	if _, err := v.Write([]byte{hcRawSwitch, 0, 0}); err != nil {
		t.Fatalf("write hcRawSwitch: %v", err)
	}
	// Peer's unauthorized hcRawSwitch must NOT put this pump into raw offload.
	select {
	case <-p.SuspendedCh():
	case <-p.DoneWait():
	case <-time.After(2 * time.Second):
		t.Fatal("expected unauthorized hcRawSwitch to fail/suspend the tunnel")
	}
	if p.RawOffloaded() {
		t.Fatal("pump must not enter RawOffloaded when offload was not authorized")
	}
	cancel()
	<-p.DoneWait()
}

func TestUnwrapRawWriteConnNeverPeelsTLS(t *testing.T) {
	a, b := stripeTCPPair(t)
	defer b.Close()
	tc := tls.Client(a, &tls.Config{ServerName: "example.com"})
	got := unwrapRawWriteConn(NewHalfCloseConn(tc))
	if got != tc {
		t.Fatalf("unwrapRawWriteConn peeled TLS conn: got %T, want *tls.Conn", got)
	}
}

func TestPumpSwapperFreezeUpRejectsAfterRawOffload(t *testing.T) {
	a, b := net.Pipe()
	defer b.Close()
	u, v := net.Pipe()
	defer v.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	p := NewPromotablePump(ctx, false, a, NewHalfCloseConn(u), logrus.New(), nil, 0, false)
	p.EnableRawSpliceOffload()
	if err := p.EnableReplay(1 << 20); err != nil {
		t.Fatalf("EnableReplay: %v", err)
	}
	offloaded := make(chan struct{}, 1)
	p.OnRawOffload(func() {
		select {
		case offloaded <- struct{}{}:
		default:
		}
	})
	p.Start()

	if _, err := v.Write([]byte{hcRawSwitch, 0, 0}); err != nil {
		t.Fatalf("write hcRawSwitch: %v", err)
	}
	select {
	case <-offloaded:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for raw offload")
	}

	_, err := p.FreezeUp(ctx)
	if !errors.Is(err, ErrPromoteUnavailable) {
		t.Fatalf("FreezeUp after raw offload = %v, want ErrPromoteUnavailable", err)
	}
	cancel()
	<-p.DoneWait()
}

func TestPumpSwapperInstallDirectPumpPreservesHalfClose(t *testing.T) {
	a, b := stripeTCPPair(t)
	u, v := stripeTCPPair(t)
	l, r := stripeTCPPair(t)

	p := NewPromotablePump(context.Background(), false, a, b, logrus.New(), nil, 0, false)
	p.upEnded = true
	if _, err := p.FreezeUp(context.Background()); err != nil {
		t.Fatalf("FreezeUp: %v", err)
	}
	dp := NewSplitDirPump(u, l, nil, 0, false)
	defer dp.Close()
	if err := p.Install(AsDirectPumpConn(dp), 0); err != nil {
		t.Fatalf("Install: %v", err)
	}
	// Download leg must remain open after Install with upEnded=true.
	if _, err := r.Write([]byte("reply")); err != nil {
		t.Fatalf("write to reverse leg failed after Install: %v", err)
	}
	got := make([]byte, 5)
	_ = l.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := io.ReadFull(l, got); err != nil || string(got) != "reply" {
		t.Fatalf("reverse leg damaged by Install: got %q err=%v", got, err)
	}
	_ = v
}

func TestPendingPrefixConnCloseWritePreservesRead(t *testing.T) {
	a, b := stripeTCPPair(t)
	p := &pendingPrefixConn{Conn: a, prefix: []byte("x")}
	closeWrite(p)
	if _, err := b.Write([]byte("next")); err != nil {
		t.Fatalf("peer write failed after CloseWrite: %v", err)
	}
	got := make([]byte, 5)
	_ = p.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := io.ReadFull(p, got); err != nil || string(got) != "xnext" {
		t.Fatalf("read after CloseWrite = %q, err=%v; want %q", got, err, "xnext")
	}
}

func TestFreezeUpCancellationRaceNeverLeavesPumpFrozen(t *testing.T) {
	for i := 0; i < 100; i++ {
		appUser, appPump := net.Pipe()
		tunPeer, tunPump := net.Pipe()
		ctx, cancel := context.WithCancel(context.Background())
		p := NewPromotablePump(ctx, false, appPump, NewHalfCloseConn(tunPump), logrus.New(), nil, 0, false)
		p.Start()

		fctx, fcancel := context.WithTimeout(ctx, 100*time.Microsecond)
		_, err := p.FreezeUp(fctx)
		fcancel()

		p.mu.Lock()
		frozen, freezeReq := p.frozen, p.freezeReq
		p.mu.Unlock()
		if err != nil && (frozen || freezeReq) {
			cancel()
			appUser.Close()
			tunPeer.Close()
			t.Fatalf("iter %d: FreezeUp returned err=%v while leaving frozen=%v freezeReq=%v", i, err, frozen, freezeReq)
		}
		if err == nil && !frozen {
			cancel()
			appUser.Close()
			tunPeer.Close()
			t.Fatalf("iter %d: FreezeUp succeeded but frozen=false", i)
		}
		if err == nil {
			if !p.Thaw() {
				cancel()
				appUser.Close()
				tunPeer.Close()
				t.Fatalf("iter %d: Thaw failed after successful FreezeUp", i)
			}
		}
		cancel()
		appUser.Close()
		tunPeer.Close()
		<-p.DoneWait()
	}
}
