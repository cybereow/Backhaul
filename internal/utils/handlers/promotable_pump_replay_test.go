package handlers

import (
	"bytes"
	"context"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// newReplayFlowEnd is newFlowEnd with replay enabled on an enveloped tunnel.
func newReplayFlowEnd(t *testing.T, ctx context.Context, tunnel net.Conn, limit int) *flowEnd {
	t.Helper()
	u, appc := tcpConnPair(t)
	p := NewPromotablePump(ctx, false, appc, tunnel, testLogger(), testUsage(t), 0, false)
	if p == nil {
		t.Fatal("NewPromotablePump returned nil")
	}
	if err := p.EnableReplay(limit); err != nil {
		t.Fatal(err)
	}
	p.Start()
	return &flowEnd{user: u, pump: p}
}

func waitReplayEmpty(t *testing.T, p *PumpSwapper, what string) {
	t.Helper()
	deadline := time.Now().Add(hcTestTimeout)
	for p.ReplayLen() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("%s: %d bytes still unacknowledged", what, p.ReplayLen())
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// Delivered bytes are acknowledged, so the sender's replay ring drains instead of
// growing with the flow.
func TestReplayAcksTrimTheRing(t *testing.T) {
	ctx, _ := testCtx(t)
	a0, b0 := tunnelPair(t, true)
	A, B := newReplayFlowEnd(t, ctx, a0, 256<<10), newReplayFlowEnd(t, ctx, b0, 256<<10)

	up := genPayload(900000)
	go A.user.Write(up)
	if got := readExact(t, B.user, len(up)); !bytes.Equal(got, up) {
		t.Fatal("payload differs")
	}
	waitReplayEmpty(t, A.pump, "A after B delivered everything")
}

// A sender whose bytes are not acknowledged stops at the replay limit instead of
// queueing without bound; each ACK lets it send that much more.
func TestReplayBackpressure(t *testing.T) {
	const limit = 256 << 10
	ctx, _ := testCtx(t)
	a0, b0 := tunnelPair(t, true)
	// B has no replay, so it never acknowledges on its own: the test acknowledges
	// by hand and so controls exactly how much A may have in flight.
	A := newReplayFlowEnd(t, ctx, a0, limit)
	B := newFlowEnd(t, ctx, b0)

	up := genPayload(5 * limit)
	go A.user.Write(up)

	waitUp := func(want uint64) {
		t.Helper()
		deadline := time.Now().Add(hcTestTimeout)
		for A.pump.UpBytes() < want {
			if time.Now().After(deadline) {
				t.Fatalf("sender stalled at %d bytes, want %d", A.pump.UpBytes(), want)
			}
			time.Sleep(2 * time.Millisecond)
		}
	}
	// The sender waits for room for a whole read (up to 64 KiB), so it stops
	// somewhere in the last read-size below the limit.
	const slack = 64 << 10
	waitUp(limit - slack)
	time.Sleep(200 * time.Millisecond) // "must not move" assertion: waiting is the check
	if got := A.pump.UpBytes(); got > limit {
		t.Fatalf("sender passed the replay limit: %d bytes sent unacknowledged, limit %d", got, limit)
	}
	if A.pump.ReplayLen() > limit {
		t.Fatalf("ring holds %d bytes, limit %d", A.pump.ReplayLen(), limit)
	}

	for i := 1; i <= 4; i++ {
		// Acknowledge everything sent so far (an ACK beyond what was sent is
		// ignored), which frees the whole ring again.
		sent := A.pump.UpBytes()
		if err := b0.(ackConn).SendAck(sent); err != nil {
			t.Fatal(err)
		}
		waitUp(sent + limit - slack)
	}
	// From here acknowledge continuously, and everything must arrive intact at B.
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		for {
			select {
			case <-stop:
				return
			case <-time.After(10 * time.Millisecond):
				_ = b0.(ackConn).SendAck(A.pump.UpBytes())
			}
		}
	}()
	if got := readExact(t, B.user, len(up)); !bytes.Equal(got, up) {
		t.Fatal("payload differs after backpressure")
	}
}

// A flow whose upload ended must still deliver acks for the download, and its
// peer must still read them: otherwise the replying side fills its ring and
// deadlocks on a flow that is perfectly healthy (a command's output after the
// request's EOF).
func TestReplayHalfClosedFlowDoesNotDeadlock(t *testing.T) {
	const limit = 256 << 10
	ctx, _ := testCtx(t)
	a0, b0 := tunnelPair(t, true)
	A, B := newReplayFlowEnd(t, ctx, a0, limit), newReplayFlowEnd(t, ctx, b0, limit)

	A.user.Write([]byte("request"))
	A.user.CloseWrite() // the request is over
	readExact(t, B.user, len("request"))

	reply := genPayload(12 * limit) // far more than the ring holds
	go func() {
		B.user.Write(reply)
		B.user.CloseWrite()
	}()
	got, err := readAllDeadline(A.user)
	if err != nil || !bytes.Equal(got, reply) {
		t.Fatalf("reply: %d bytes err=%v, want %d", len(got), err, len(reply))
	}
	waitDone(t, A.pump, "A")
	waitDone(t, B.pump, "B")
}

// ACKs keep flowing across swaps, on a live flow: after each swap the new tunnel
// carries the acknowledgements for everything delivered, so the rings drain again.
// Run both with traffic in both directions and with a half-closed flow, where one
// side has no reader on the new tunnel and must serve its ACKs separately.
func TestReplayAcksSurviveSwaps(t *testing.T) {
	for _, halfClosed := range []bool{false, true} {
		halfClosed := halfClosed
		name := "both directions"
		if halfClosed {
			name = "upload ended"
		}
		t.Run(name, func(t *testing.T) {
			ctx, _ := testCtx(t)
			a0, b0 := tunnelPair(t, true)
			A, B := newReplayFlowEnd(t, ctx, a0, 256<<10), newReplayFlowEnd(t, ctx, b0, 256<<10)

			if halfClosed {
				A.user.Write([]byte("request"))
				A.user.CloseWrite()
				readExact(t, B.user, len("request"))
			}

			for i := 1; i <= 3; i++ {
				dn := genPayload(150000 + i)
				B.user.Write(dn)
				readExact(t, A.user, len(dn))
				if !halfClosed {
					up := genPayload(90000 + i)
					A.user.Write(up)
					readExact(t, B.user, len(up))
				}
				waitReplayEmpty(t, B.pump, "B before the swap")
				waitReplayEmpty(t, A.pump, "A before the swap")

				if err := swapTunnelWith(t, ctx, A.pump, B.pump, true); err != nil {
					t.Fatalf("swap %d: %v", i, err)
				}
				waitSwaps(t, A.pump, uint64(i))
				waitSwaps(t, B.pump, uint64(i))

				// New traffic after the swap is acknowledged on the NEW tunnel.
				dn2 := genPayload(60000 + i)
				B.user.Write(dn2)
				readExact(t, A.user, len(dn2))
				waitReplayEmpty(t, B.pump, "B after the swap")
			}
		})
	}
}

// A PROXY header written before replay is enabled counts in the flow's offsets
// (the peer acknowledges it), so the ring must start at that offset or every ACK
// would look like it acknowledges bytes never sent and the ring would never drain.
func TestReplayAcksCountProxyHeader(t *testing.T) {
	const limit = 256 << 10
	ctx, _ := testCtx(t)
	// The PROXY header needs real TCP addresses.
	ta, tb := tcpConnPair(t)
	a0, b0 := NewHalfCloseConn(ta), NewHalfCloseConn(tb)
	u, appc := tcpConnPair(t)
	p := NewPromotablePump(ctx, true, appc, a0, testLogger(), testUsage(t), 0, false)
	if p == nil {
		t.Fatal("NewPromotablePump returned nil")
	}
	if err := p.EnableReplay(limit); err != nil {
		t.Fatal(err)
	}
	p.Start()
	B := newReplayFlowEnd(t, ctx, b0, limit)

	header, err := ProxyProtocolHeader(appc.RemoteAddr(), a0.RemoteAddr())
	if err != nil {
		t.Fatal(err)
	}
	up := genPayload(3 * limit)
	go u.Write(up)
	readExact(t, B.user, len(header))
	if got := readExact(t, B.user, len(up)); !bytes.Equal(got, up) {
		t.Fatal("payload differs")
	}
	waitReplayEmpty(t, p, "sender after the peer delivered everything")
}

// A ring that must hold a little more than its limit (a read admitted so a swap
// can reach its boundary) keeps what is needed and one chunk more at most, not
// the next power of two.
func TestReplayRingOverflowDoesNotDouble(t *testing.T) {
	const limit = 1 << 20
	r := newReplayRing(limit)
	r.append(make([]byte, limit))
	r.append(make([]byte, 1))
	if got, max := len(r.chunks), limit/copyBufferSize+1; got != max {
		t.Fatalf("%d chunks after one byte past the limit, want %d", got, max)
	}
}

// A sender that finds its ring full asks for a bigger one, up to what the budget
// allows, and not beyond.
func TestReplayRingGrowsWhenFull(t *testing.T) {
	ctx, _ := testCtx(t)
	b := NewReplayBudget(1 << 20)
	grant := b.Open(false)
	a0, b0 := tunnelPair(t, true)
	u, appc := tcpConnPair(t)
	p := NewPromotablePump(ctx, false, appc, a0, testLogger(), testUsage(t), 0, false)
	p.SetReplayGrower(grant.Grow)
	if err := p.EnableReplay(grant.Limit()); err != nil {
		t.Fatal(err)
	}
	p.Start()
	_ = newFlowEnd(t, ctx, b0) // never acknowledges, so the ring only fills

	go u.Write(genPayload(4 << 20))
	deadline := time.Now().Add(hcTestTimeout)
	for p.ReplayLen() < (1<<20)-(70<<10) {
		if time.Now().After(deadline) {
			t.Fatalf("the ring stopped at %d bytes, want it near the budget (1 MiB)", p.ReplayLen())
		}
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(100 * time.Millisecond)
	if n := p.ReplayLen(); n > 1<<20 {
		t.Fatalf("the ring holds %d bytes, over the budget", n)
	}
}

// A flow that grew its ring for a transfer and then goes quiet gives the budget
// what the growth was charged, so other flows can grow in turn.
func TestIdleFlowGivesItsGrowthBack(t *testing.T) {
	const limit = ReplayFlowStart
	ctx, _ := testCtx(t)
	b := NewReplayBudget(8 << 20)
	grant := b.Open(false)
	ta, tb := tcpConnPair(t)
	a0, b0 := NewHalfCloseConn(ta), NewHalfCloseConn(tb)
	u, appc := tcpConnPair(t)
	p := NewPromotablePump(ctx, false, appc, a0, testLogger(), testUsage(t), 0, false)
	p.SetReplayGrower(grant.Grow)
	p.SetReplayShrinker(grant.Shrink)
	if err := p.EnableReplay(grant.Limit()); err != nil {
		t.Fatal(err)
	}
	p.Start()
	B := newReplayFlowEnd(t, ctx, b0, limit)

	// A transfer that needed a bigger ring (here: it is made bigger by hand, a
	// loopback acknowledges too fast for the sender ever to wait), then delivered
	// and acknowledged.
	for i := 0; i < 4; i++ {
		if !p.growReplay() {
			t.Fatal("the ring would not grow")
		}
	}
	if b.Used() <= replayStartCharge {
		t.Fatal("growing the ring was not charged")
	}
	payload := genPayload(300 << 10)
	go u.Write(payload)
	readExact(t, B.user, len(payload))
	waitReplayEmpty(t, p, "sender after the transfer")

	deadline := time.Now().Add(replayShrinkAfter + 3*time.Second)
	for b.Used() != replayStartCharge {
		if time.Now().After(deadline) {
			t.Fatalf("an idle flow still holds %d bytes of the budget, want %d", b.Used(), replayStartCharge)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if got := p.replay.ring.getLimit(); got != ReplayFlowStart {
		t.Fatalf("the ring limit is %d, want the starting %d", got, ReplayFlowStart)
	}

	// And it can grow again for the next transfer.
	again := genPayload(6 << 20)
	go u.Write(again)
	readExact(t, B.user, len(again))
	waitReplayEmpty(t, p, "sender after the second transfer")
}

func TestRawOffloadPropagatesToReverseDirectionAndFiresCallbackOnce(t *testing.T) {
	ctx, _ := testCtx(t)
	a0, b0 := tunnelPair(t, true)
	ua, appA := tcpConnPair(t)
	ub, appB := tcpConnPair(t)

	pA := NewPromotablePump(ctx, false, appA, a0, testLogger(), testUsage(t), 0, false)
	pB := NewPromotablePump(ctx, false, appB, b0, testLogger(), testUsage(t), 0, false)
	if err := pA.EnableReplay(256 << 10); err != nil {
		t.Fatal(err)
	}
	if err := pB.EnableReplay(256 << 10); err != nil {
		t.Fatal(err)
	}
	pA.rawOffloadMinWin = 1
	pA.EnableRawSpliceOffload()
	pB.EnableRawSpliceOffload()

	var callsA, callsB atomic.Int32
	pA.OnRawOffload(func() { callsA.Add(1) })
	pB.OnRawOffload(func() { callsB.Add(1) })
	pA.Start()
	pB.Start()

	bulk := genPayload(2 << 20)
	go ua.Write(bulk)
	if got := readExact(t, ub, len(bulk)); !bytes.Equal(got, bulk) {
		t.Fatal("forward bulk payload differs")
	}

	// Reverse direction should now offload on its next write without firing callback twice.
	rev := []byte("reverse-after-offload")
	if _, err := ub.Write(rev); err != nil {
		t.Fatalf("reverse write: %v", err)
	}
	if got := readExact(t, ua, len(rev)); !bytes.Equal(got, rev) {
		t.Fatalf("reverse payload = %q, want %q", got, rev)
	}

	if !pA.RawOffloaded() || !pB.RawOffloaded() {
		t.Fatalf("expected both sides rawOffloaded, got A=%v B=%v", pA.RawOffloaded(), pB.RawOffloaded())
	}
	if callsA.Load() != 1 || callsB.Load() != 1 {
		t.Fatalf("OnRawOffload calls = (%d, %d), want (1, 1)", callsA.Load(), callsB.Load())
	}
}

func TestRawOffloadOnReplaySaturationRequiresPeerAck(t *testing.T) {
	const limit = 256 << 10

	t.Run("stalled without peer ACK does not offload", func(t *testing.T) {
		ctx, _ := testCtx(t)
		a0, b0 := tunnelPair(t, true)
		ua, appA := tcpConnPair(t)
		pA := NewPromotablePump(ctx, false, appA, a0, testLogger(), testUsage(t), 0, false)
		if err := pA.EnableReplay(limit); err != nil {
			t.Fatal(err)
		}
		pA.SetReplayGrower(func(cur int) int { return cur })
		pA.EnableRawSpliceOffload()
		pA.Start()

		// Drain b0 without sending ACKs so firstOffset stays 0.
		go func() {
			buf := make([]byte, 32<<10)
			for {
				if _, err := b0.Read(buf); err != nil {
					return
				}
			}
		}()

		go ua.Write(genPayload(300 << 10))
		time.Sleep(50 * time.Millisecond)
		if pA.RawOffloaded() {
			t.Fatal("stalled unacked flow offloaded unexpectedly")
		}
	})

	t.Run("live peer ACK then ring saturation offloads below 1 MiB", func(t *testing.T) {
		ctx, _ := testCtx(t)
		a0, b0 := tunnelPair(t, true)
		ua, appA := tcpConnPair(t)
		pA := NewPromotablePump(ctx, false, appA, a0, testLogger(), testUsage(t), 0, false)
		if err := pA.EnableReplay(limit); err != nil {
			t.Fatal(err)
		}
		growFired := make(chan struct{})
		var growOnce sync.Once
		pA.SetReplayGrower(func(cur int) int {
			growOnce.Do(func() { close(growFired) })
			return cur
		})
		pA.EnableRawSpliceOffload()
		pA.Start()

		go func() {
			buf := make([]byte, 32<<10)
			for {
				if _, err := b0.Read(buf); err != nil {
					return
				}
			}
		}()

		// Send initial 64 KiB and ACK it so firstOffset > 0.
		go ua.Write(genPayload(64 << 10))
		sendDeadline := time.Now().Add(2 * time.Second)
		for pA.replay.ring.end() < 64<<10 {
			if time.Now().After(sendDeadline) {
				t.Fatal("timed out waiting for initial 64 KiB to enter replay ring")
			}
			time.Sleep(time.Millisecond)
		}
		_ = b0.(ackConn).SendAck(64 << 10)
		ackDeadline := time.Now().Add(2 * time.Second)
		for pA.replay.ring.firstOffset() < 64<<10 {
			if time.Now().After(ackDeadline) {
				t.Fatal("timed out waiting for initial 64 KiB ACK to be processed")
			}
			time.Sleep(time.Millisecond)
		}

		// Now saturate the 256 KiB ring (< 1 MiB total), wait until replayGrowAfter fires, then ACK.
		go ua.Write(genPayload(350 << 10))
		select {
		case <-growFired:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for replay ring saturation grow signal")
		}
		_ = b0.(ackConn).SendAck(pA.replay.ring.end())

		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if pA.RawOffloaded() {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatal("expected flow to offload after replay ring saturation on live ACKed path")
	})
}

func TestReplayRingGrowthDoesNotPrematurelyOffload(t *testing.T) {
	const limit = 256 << 10
	ctx, _ := testCtx(t)
	a0, b0 := tunnelPair(t, true)
	ua, appA := tcpConnPair(t)
	pA := NewPromotablePump(ctx, false, appA, a0, testLogger(), testUsage(t), 0, false)
	if err := pA.EnableReplay(limit); err != nil {
		t.Fatal(err)
	}
	growFired := make(chan struct{})
	var growOnce sync.Once
	pA.SetReplayGrower(func(cur int) int {
		if cur < 1<<20 {
			growOnce.Do(func() { close(growFired) })
			return cur * 2
		}
		return cur
	})
	pA.EnableRawSpliceOffload()
	pA.Start()

	go func() {
		buf := make([]byte, 32<<10)
		for {
			if _, err := b0.Read(buf); err != nil {
				return
			}
		}
	}()

	// Send initial 64 KiB and ACK it so firstOffset > 0.
	go ua.Write(genPayload(64 << 10))
	sendDeadline := time.Now().Add(2 * time.Second)
	for pA.replay.ring.end() < 64<<10 {
		if time.Now().After(sendDeadline) {
			t.Fatal("timed out waiting for initial 64 KiB to enter replay ring")
		}
		time.Sleep(time.Millisecond)
	}
	_ = b0.(ackConn).SendAck(64 << 10)
	ackDeadline := time.Now().Add(2 * time.Second)
	for pA.replay.ring.firstOffset() < 64<<10 {
		if time.Now().After(ackDeadline) {
			t.Fatal("timed out waiting for initial 64 KiB ACK to be processed")
		}
		time.Sleep(time.Millisecond)
	}

	// Send 300 KiB (< 1 MiB offload threshold, > 256 KiB initial ring) so the ring grows instead of offloading.
	go ua.Write(genPayload(300 << 10))
	select {
	case <-growFired:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for replay ring grow signal")
	}
	_ = b0.(ackConn).SendAck(pA.replay.ring.end())

	time.Sleep(50 * time.Millisecond)
	if got := pA.replay.ring.getLimit(); got <= limit {
		t.Fatalf("expected replay ring limit to grow above %d, got %d", limit, got)
	}
	if pA.RawOffloaded() {
		t.Fatal("flow offloaded prematurely while replay ring was still able to grow")
	}
}

func TestTransientBurstDoesNotPrematurelyOffload(t *testing.T) {
	ctx, _ := testCtx(t)
	a0, b0 := tunnelPair(t, true)
	ua, appA := tcpConnPair(t)
	ub, appB := tcpConnPair(t)

	pA := NewPromotablePump(ctx, false, appA, a0, testLogger(), testUsage(t), 0, false)
	pB := NewPromotablePump(ctx, false, appB, b0, testLogger(), testUsage(t), 0, false)
	if err := pA.EnableReplay(4 << 20); err != nil {
		t.Fatal(err)
	}
	if err := pB.EnableReplay(4 << 20); err != nil {
		t.Fatal(err)
	}
	pA.EnableRawSpliceOffload()
	pB.EnableRawSpliceOffload()
	pA.Start()
	pB.Start()

	// Single 2 MiB burst within one 500ms window must NOT disable replay/rotation.
	burst := genPayload(2 << 20)
	go ua.Write(burst)
	if got := readExact(t, ub, len(burst)); !bytes.Equal(got, burst) {
		t.Fatal("burst payload differs")
	}
	if pA.RawOffloaded() || pB.RawOffloaded() {
		t.Fatalf("transient 2 MiB burst offloaded prematurely: A=%v B=%v", pA.RawOffloaded(), pB.RawOffloaded())
	}
}

func TestDownloadSustainedBulkTriggersPromotion(t *testing.T) {
	ctx, _ := testCtx(t)
	a0, b0 := tunnelPair(t, true)
	ua, appA := tcpConnPair(t)
	ub, appB := tcpConnPair(t)

	pA := NewPromotablePump(ctx, false, appA, a0, testLogger(), testUsage(t), 0, false)
	pB := NewPromotablePump(ctx, false, appB, b0, testLogger(), testUsage(t), 0, false)
	if err := pA.EnableReplay(4 << 20); err != nil {
		t.Fatal(err)
	}
	if err := pB.EnableReplay(4 << 20); err != nil {
		t.Fatal(err)
	}
	pA.EnableRawSpliceOffload()
	triggered := make(chan struct{}, 1)
	pA.OnBulkTrigger(func() bool {
		select {
		case triggered <- struct{}{}:
		default:
		}
		return true
	})
	pA.Start()
	pB.Start()

	// Send ONLY in the download direction (ub -> pB -> tunnel -> pA -> ua);
	// ua sends zero bytes. pA must still detect sustained bulk download.
	const winBytes = 1280 << 10
	chunk := genPayload(winBytes)
	go func() {
		for w := 0; w < 4; w++ {
			if _, err := ub.Write(chunk); err != nil {
				return
			}
			time.Sleep(520 * time.Millisecond)
		}
	}()
	go func() {
		_, _ = io.Copy(io.Discard, ua)
	}()

	select {
	case <-triggered:
	case <-time.After(4 * time.Second):
		t.Fatal("expected download-only sustained bulk flow to fire OnBulkTrigger on receiver")
	}
}

func TestDPIThrottledBulkFlowTriggersPromotion(t *testing.T) {
	t.Run("steady 384 KiB per 500ms triggers promotion", func(t *testing.T) {
		ctx, _ := testCtx(t)
		a0, b0 := tunnelPair(t, true)
		ua, appA := tcpConnPair(t)
		ub, appB := tcpConnPair(t)
		defer ua.Close()
		defer ub.Close()

		pA := NewPromotablePump(ctx, false, appA, a0, testLogger(), testUsage(t), 0, false)
		pB := NewPromotablePump(ctx, false, appB, b0, testLogger(), testUsage(t), 0, false)
		if err := pA.EnableReplay(4 << 20); err != nil {
			t.Fatal(err)
		}
		if err := pB.EnableReplay(4 << 20); err != nil {
			t.Fatal(err)
		}
		pA.EnableRawSpliceOffload()
		triggered := make(chan struct{}, 1)
		pA.OnBulkTrigger(func() bool {
			select {
			case triggered <- struct{}{}:
			default:
			}
			return true
		})
		pA.Start()
		pB.Start()

		chunk := genPayload(384 << 10)
		go func() {
			for w := 0; w < 5; w++ {
				if _, err := ua.Write(chunk); err != nil {
					return
				}
				time.Sleep(520 * time.Millisecond)
			}
		}()
		go func() {
			_, _ = io.Copy(io.Discard, ub)
		}()

		select {
		case <-triggered:
		case <-time.After(4 * time.Second):
			t.Fatal("expected DPI-throttled steady 384 KiB/500ms flow to fire OnBulkTrigger")
		}
	})

	t.Run("single 384 KiB burst does not trigger promotion", func(t *testing.T) {
		ctx, _ := testCtx(t)
		a0, b0 := tunnelPair(t, true)
		ua, appA := tcpConnPair(t)
		ub, appB := tcpConnPair(t)
		defer ua.Close()
		defer ub.Close()

		pA := NewPromotablePump(ctx, false, appA, a0, testLogger(), testUsage(t), 0, false)
		pB := NewPromotablePump(ctx, false, appB, b0, testLogger(), testUsage(t), 0, false)
		if err := pA.EnableReplay(4 << 20); err != nil {
			t.Fatal(err)
		}
		if err := pB.EnableReplay(4 << 20); err != nil {
			t.Fatal(err)
		}
		pA.EnableRawSpliceOffload()
		var triggered atomic.Bool
		pA.OnBulkTrigger(func() bool {
			triggered.Store(true)
			return true
		})
		pA.Start()
		pB.Start()

		chunk := genPayload(384 << 10)
		go func() {
			_, _ = io.Copy(io.Discard, ub)
		}()
		if _, err := ua.Write(chunk); err != nil {
			t.Fatal(err)
		}
		time.Sleep(1200 * time.Millisecond)
		if triggered.Load() {
			t.Fatal("single 384 KiB burst should not fire OnBulkTrigger")
		}
	})
}
