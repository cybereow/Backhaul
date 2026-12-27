package handlers

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"io"
	"sync"
	"testing"
	"time"
)

func TestSplitDirPumpBidirectionalAndHalfClose(t *testing.T) {
	appASide, pumpAApp := stripeTCPPair(t)
	appBSide, pumpBApp := stripeTCPPair(t)

	// Dedicated half-duplex legs: A->B uses upA->upB, B->A uses downB->downA.
	upA, upB := stripeTCPPair(t)
	downB, downA := stripeTCPPair(t)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	pA := NewSplitDirPump(upA, downA, nil, 0, false)
	pB := NewSplitDirPump(downB, upB, nil, 0, false)

	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); pA.RunDirect(ctx, pumpAApp) }()
	go func() { defer wg.Done(); pB.RunDirect(ctx, pumpBApp) }()

	upPayload := make([]byte, 2<<20)
	downPayload := make([]byte, 2<<20)
	_, _ = rand.Read(upPayload)
	_, _ = rand.Read(downPayload)
	upSum := sha256.Sum256(upPayload)
	downSum := sha256.Sum256(downPayload)

	errCh := make(chan error, 4)
	go func() {
		_, err := appASide.Write(upPayload)
		_ = appASide.CloseWrite()
		errCh <- err
	}()
	go func() {
		_, err := appBSide.Write(downPayload)
		_ = appBSide.CloseWrite()
		errCh <- err
	}()

	var gotUp, gotDown []byte
	go func() {
		var err error
		gotUp, err = io.ReadAll(appBSide)
		errCh <- err
	}()
	go func() {
		var err error
		gotDown, err = io.ReadAll(appASide)
		errCh <- err
	}()

	for i := 0; i < 4; i++ {
		if err := <-errCh; err != nil {
			t.Fatalf("split dir err: %v", err)
		}
	}
	if !bytes.Equal(gotUp, upPayload) || sha256.Sum256(gotUp) != upSum {
		t.Fatalf("upload mismatch: got %d want %d", len(gotUp), len(upPayload))
	}
	if !bytes.Equal(gotDown, downPayload) || sha256.Sum256(gotDown) != downSum {
		t.Fatalf("download mismatch: got %d want %d", len(gotDown), len(downPayload))
	}
	wg.Wait()
}
