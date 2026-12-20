package handlers

import (
	"bytes"
	"context"
	"io"
	"net"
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

	// Server has rawOffload enabled; client does NOT (matching RawStripe >= 2).
	srvSw := NewPromotablePump(ctx, false, srvApp, NewHalfCloseConn(srvTun), logger, nil, 0, false)
	cliSw := NewPromotablePump(ctx, false, cliApp, NewHalfCloseConn(cliTun), logger, nil, 0, false)
	srvSw.EnableRawSpliceOffload()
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
