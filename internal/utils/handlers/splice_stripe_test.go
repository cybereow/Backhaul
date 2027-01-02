package handlers

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"io"
	"math/big"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/musix/backhaul/internal/utils/network"
)

func stripeTCPPair(tb testing.TB) (*net.TCPConn, *net.TCPConn) {
	tb.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	type res struct {
		c   *net.TCPConn
		err error
	}
	ch := make(chan res, 1)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			ch <- res{err: err}
			return
		}
		ch <- res{c: c.(*net.TCPConn)}
	}()

	dc, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		tb.Fatalf("dial: %v", err)
	}
	ac := <-ch
	if ac.err != nil {
		dc.Close()
		tb.Fatalf("accept: %v", ac.err)
	}
	tb.Cleanup(func() {
		dc.Close()
		ac.c.Close()
	})
	return dc.(*net.TCPConn), ac.c
}

func TestSpliceStripeBasicAndLargeTransfer(t *testing.T) {
	for _, size := range []int{1, 64 << 10, 8 << 20} {
		appASide, pumpAApp := stripeTCPPair(t)
		appBSide, pumpBApp := stripeTCPPair(t)

		const numLegs = 3
		legsA := make([]SpliceStripeLegSpec, numLegs)
		legsB := make([]SpliceStripeLegSpec, numLegs)
		now := time.Now()
		for i := 0; i < numLegs; i++ {
			a, b := stripeTCPPair(t)
			legsA[i] = SpliceStripeLegSpec{Conn: a, Born: now, Dir: network.DirAny}
			legsB[i] = SpliceStripeLegSpec{Conn: b, Born: now, Dir: network.DirAny}
		}

		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()

		pA := NewSpliceStripePump(SpliceStripeConfig{ChunkCap: 256 << 10}, legsA)
		pB := NewSpliceStripePump(SpliceStripeConfig{ChunkCap: 256 << 10}, legsB)

		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); pA.RunDirect(ctx, pumpAApp) }()
		go func() { defer wg.Done(); pB.RunDirect(ctx, pumpBApp) }()

		payloadUp := make([]byte, size)
		payloadDown := make([]byte, size)
		_, _ = rand.Read(payloadUp)
		_, _ = rand.Read(payloadDown)
		sumUp := sha256.Sum256(payloadUp)
		sumDown := sha256.Sum256(payloadDown)

		errCh := make(chan error, 4)
		go func() {
			_, err := appASide.Write(payloadUp)
			_ = appASide.CloseWrite()
			errCh <- err
		}()
		go func() {
			_, err := appBSide.Write(payloadDown)
			_ = appBSide.CloseWrite()
			errCh <- err
		}()

		recvUp := make([]byte, size)
		recvDown := make([]byte, size)
		go func() {
			_, err := io.ReadFull(appBSide, recvUp)
			if err == nil {
				var extra [1]byte
				if n, rerr := appBSide.Read(extra[:]); n != 0 || rerr != io.EOF {
					err = io.ErrUnexpectedEOF
				}
			}
			errCh <- err
		}()
		go func() {
			_, err := io.ReadFull(appASide, recvDown)
			if err == nil {
				var extra [1]byte
				if n, rerr := appASide.Read(extra[:]); n != 0 || rerr != io.EOF {
					err = io.ErrUnexpectedEOF
				}
			}
			errCh <- err
		}()

		for i := 0; i < 4; i++ {
			if err := <-errCh; err != nil {
				t.Fatalf("size=%d transfer err: %v", size, err)
			}
		}
		if sha256.Sum256(recvUp) != sumUp {
			t.Fatalf("size=%d upload sha256 mismatch", size)
		}
		if sha256.Sum256(recvDown) != sumDown {
			t.Fatalf("size=%d download sha256 mismatch", size)
		}
		wg.Wait()
	}
}

type pacedConn struct {
	net.Conn
	delay time.Duration
	bytes atomic.Int64
}

func (p *pacedConn) Write(b []byte) (int, error) {
	if p.delay > 0 {
		time.Sleep(p.delay)
	}
	n, err := p.Conn.Write(b)
	p.bytes.Add(int64(n))
	return n, err
}

func TestSpliceStripeWorkStealingUnderThrottledLeg(t *testing.T) {
	appASide, pumpAApp := stripeTCPPair(t)
	appBSide, pumpBApp := stripeTCPPair(t)

	fastA, fastB := stripeTCPPair(t)
	slowARaw, slowB := stripeTCPPair(t)
	slowA := &pacedConn{Conn: slowARaw, delay: 40 * time.Millisecond}

	now := time.Now()
	pA := NewSpliceStripePump(SpliceStripeConfig{ChunkCap: 128 << 10}, []SpliceStripeLegSpec{
		{Conn: fastA, Born: now, Dir: network.DirAny},
		{Conn: slowA, Born: now, Dir: network.DirAny},
	})
	pB := NewSpliceStripePump(SpliceStripeConfig{ChunkCap: 128 << 10}, []SpliceStripeLegSpec{
		{Conn: fastB, Born: now, Dir: network.DirAny},
		{Conn: slowB, Born: now, Dir: network.DirAny},
	})

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); pA.RunDirect(ctx, pumpAApp) }()
	go func() { defer wg.Done(); pB.RunDirect(ctx, pumpBApp) }()

	const total = 4 << 20
	payload := bytes.Repeat([]byte("backhaul-worksteal!"), total/19+1)[:total]
	go func() {
		_, _ = appASide.Write(payload)
		_ = appASide.CloseWrite()
		_ = appBSide.CloseWrite()
	}()

	got, err := io.ReadAll(appBSide)
	if err != nil {
		t.Fatalf("readall: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("payload mismatch: got %d bytes, want %d", len(got), len(payload))
	}
	wg.Wait()

	// Fast leg should carry the overwhelming majority of bytes.
	if slowBytes := slowA.bytes.Load(); slowBytes > total/2 {
		t.Fatalf("expected work-stealing to shift load off slow leg, slowBytes=%d total=%d", slowBytes, total)
	}
}

func TestSpliceStripeHotAddAndRetireMidStream(t *testing.T) {
	appASide, pumpAApp := stripeTCPPair(t)
	appBSide, pumpBApp := stripeTCPPair(t)

	a1, b1 := stripeTCPPair(t)
	a2, b2 := stripeTCPPair(t)
	a3, b3 := stripeTCPPair(t)

	now := time.Now()
	pA := NewSpliceStripePump(SpliceStripeConfig{ChunkCap: 64 << 10}, []SpliceStripeLegSpec{
		{Conn: a1, Born: now, Dir: network.DirAny},
		{Conn: a2, Born: now, Dir: network.DirAny},
	})
	pB := NewSpliceStripePump(SpliceStripeConfig{ChunkCap: 64 << 10}, []SpliceStripeLegSpec{
		{Conn: b1, Born: now, Dir: network.DirAny},
		{Conn: b2, Born: now, Dir: network.DirAny},
	})

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); pA.RunDirect(ctx, pumpAApp) }()
	go func() { defer wg.Done(); pB.RunDirect(ctx, pumpBApp) }()

	const total = 6 << 20
	payload := make([]byte, total)
	_, _ = rand.Read(payload)
	wantSum := sha256.Sum256(payload)

	go func() {
		// Write first half, hot-add leg 3 and retire leg 1, then write second half.
		_, _ = appASide.Write(payload[:total/2])
		if err := pB.AddLeg(b3, time.Now(), network.DirAny); err != nil {
			t.Errorf("pB.AddLeg: %v", err)
		}
		if err := pA.AddLeg(a3, time.Now(), network.DirAny); err != nil {
			t.Errorf("pA.AddLeg: %v", err)
		}
		pA.RetireLeg(1)
		_, _ = appASide.Write(payload[total/2:])
		_ = appASide.CloseWrite()
		_ = appBSide.CloseWrite()
	}()

	got, err := io.ReadAll(appBSide)
	if err != nil {
		t.Fatalf("readall: %v", err)
	}
	if sha256.Sum256(got) != wantSum {
		t.Fatalf("payload sha256 mismatch after mid-stream hot-add + retire (got %d bytes)", len(got))
	}
	wg.Wait()
}

func TestSpliceStripeAutoDegradationRotation(t *testing.T) {
	appASide, pumpAApp := stripeTCPPair(t)
	appBSide, pumpBApp := stripeTCPPair(t)

	a1, b1 := stripeTCPPair(t)
	a2, b2 := stripeTCPPair(t)
	a3, b3 := stripeTCPPair(t)

	var requested atomic.Int32
	oldBorn := time.Now().Add(-10 * time.Second)
	freshBorn := time.Now()

	pB := NewSpliceStripePump(SpliceStripeConfig{ChunkCap: 64 << 10}, []SpliceStripeLegSpec{
		{Conn: b1, Born: freshBorn, Dir: network.DirAny},
		{Conn: b2, Born: freshBorn, Dir: network.DirAny},
	})

	pA := NewSpliceStripePump(SpliceStripeConfig{
		ChunkCap:   64 << 10,
		MaxConnAge: 5 * time.Second, // triggers age-based proactive rotation of leg 1
		RequestLeg: func(ctx context.Context, dir network.DialDirection) (net.Conn, time.Time, error) {
			if requested.Add(1) == 1 {
				if err := pB.AddLeg(b3, time.Now(), dir); err != nil {
					return nil, time.Time{}, err
				}
				return a3, time.Now(), nil
			}
			return nil, time.Time{}, context.Canceled
		},
	}, []SpliceStripeLegSpec{
		{Conn: a1, Born: oldBorn, Dir: network.DirAny},
		{Conn: a2, Born: freshBorn, Dir: network.DirAny},
	})

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); pA.RunDirect(ctx, pumpAApp) }()
	go func() { defer wg.Done(); pB.RunDirect(ctx, pumpBApp) }()

	// Stream steadily for > 1.2s so the monitor ticks (min interval = 1s) and rotates leg 1.
	const chunk = 64 << 10
	const chunks = 40
	want := make([]byte, 0, chunk*chunks)
	doneWrite := make(chan struct{})
	go func() {
		defer close(doneWrite)
		for i := 0; i < chunks; i++ {
			b := make([]byte, chunk)
			_, _ = rand.Read(b)
			want = append(want, b...)
			if _, err := appASide.Write(b); err != nil {
				return
			}
			time.Sleep(35 * time.Millisecond)
		}
		_ = appASide.CloseWrite()
		_ = appBSide.CloseWrite()
	}()

	got, err := io.ReadAll(appBSide)
	<-doneWrite
	if err != nil {
		t.Fatalf("readall: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("payload mismatch after auto-rotation: got %d want %d", len(got), len(want))
	}
	wg.Wait()

	if requested.Load() < 1 {
		t.Fatalf("expected monitor to request a replacement leg for aged leg 1")
	}
}

func testSelfSignedTLSConfig(t *testing.T) *tls.Config {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("ecdsa key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		DNSNames:     []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create cert: %v", err)
	}
	return &tls.Config{
		Certificates: []tls.Certificate{{
			Certificate: [][]byte{der},
			PrivateKey:  key,
		}},
		InsecureSkipVerify: true,
		ServerName:         "localhost",
	}
}

func stripeTLSPair(t *testing.T, tlsCfg *tls.Config) (net.Conn, net.Conn) {
	t.Helper()
	a, b := stripeTCPPair(t)
	srv := tls.Server(a, tlsCfg)
	cli := tls.Client(b, tlsCfg)
	errCh := make(chan error, 2)
	go func() { errCh <- srv.Handshake() }()
	go func() { errCh <- cli.Handshake() }()
	for i := 0; i < 2; i++ {
		if err := <-errCh; err != nil {
			t.Fatalf("tls handshake: %v", err)
		}
	}
	t.Cleanup(func() {
		srv.Close()
		cli.Close()
	})
	return srv, cli
}

func TestUnwrapTCPConnDoesNotBypassTLS(t *testing.T) {
	tlsCfg := testSelfSignedTLSConfig(t)
	srvTLS, cliTLS := stripeTLSPair(t, tlsCfg)

	if got := unwrapTCPConn(srvTLS); got != nil {
		t.Fatalf("unwrapTCPConn unwrapped through *tls.Conn: %v", got)
	}
	if got := unwrapWriteTCPConn(srvTLS); got != nil {
		t.Fatalf("unwrapWriteTCPConn unwrapped through *tls.Conn: %v", got)
	}

	dr := NewDetachedRawConn(cliTLS, nil, nil)
	if got := unwrapTCPConn(dr); got != nil {
		t.Fatalf("unwrapTCPConn unwrapped DetachedRawConn->*tls.Conn: %v", got)
	}
	if got := unwrapWriteTCPConn(dr); got != nil {
		t.Fatalf("unwrapWriteTCPConn unwrapped DetachedRawConn->*tls.Conn: %v", got)
	}
}

func TestSpliceStripeOverTLS(t *testing.T) {
	tlsCfg := testSelfSignedTLSConfig(t)
	appASide, pumpAApp := stripeTCPPair(t)
	appBSide, pumpBApp := stripeTCPPair(t)

	const numLegs = 3
	legsA := make([]SpliceStripeLegSpec, numLegs)
	legsB := make([]SpliceStripeLegSpec, numLegs)
	now := time.Now()
	for i := 0; i < numLegs; i++ {
		a, b := stripeTLSPair(t, tlsCfg)
		legsA[i] = SpliceStripeLegSpec{Conn: NewDetachedRawConn(a, nil, nil), Born: now, Dir: network.DirAny}
		legsB[i] = SpliceStripeLegSpec{Conn: NewDetachedRawConn(b, nil, nil), Born: now, Dir: network.DirAny}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	pA := NewSpliceStripePump(SpliceStripeConfig{ChunkCap: 256 << 10}, legsA)
	pB := NewSpliceStripePump(SpliceStripeConfig{ChunkCap: 256 << 10}, legsB)

	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); pA.RunDirect(ctx, pumpAApp) }()
	go func() { defer wg.Done(); pB.RunDirect(ctx, pumpBApp) }()

	const size = 4 << 20
	payloadUp := make([]byte, size)
	payloadDown := make([]byte, size)
	_, _ = rand.Read(payloadUp)
	_, _ = rand.Read(payloadDown)
	sumUp := sha256.Sum256(payloadUp)
	sumDown := sha256.Sum256(payloadDown)

	errCh := make(chan error, 4)
	go func() {
		_, err := appASide.Write(payloadUp)
		_ = appASide.CloseWrite()
		errCh <- err
	}()
	go func() {
		_, err := appBSide.Write(payloadDown)
		_ = appBSide.CloseWrite()
		errCh <- err
	}()

	recvUp := make([]byte, size)
	recvDown := make([]byte, size)
	go func() {
		_, err := io.ReadFull(appBSide, recvUp)
		errCh <- err
	}()
	go func() {
		_, err := io.ReadFull(appASide, recvDown)
		errCh <- err
	}()

	for i := 0; i < 4; i++ {
		if err := <-errCh; err != nil {
			t.Fatalf("tls stripe transfer err: %v", err)
		}
	}
	if sha256.Sum256(recvUp) != sumUp {
		t.Fatalf("tls stripe upload sha256 mismatch")
	}
	if sha256.Sum256(recvDown) != sumDown {
		t.Fatalf("tls stripe download sha256 mismatch")
	}
	wg.Wait()
}

func TestSpliceStripePeerRequestLegReplacesSlowLeg(t *testing.T) {
	appASide, pumpAApp := stripeTCPPair(t)
	appBSide, pumpBApp := stripeTCPPair(t)

	a1, b1 := stripeTCPPair(t)
	a2, b2 := stripeTCPPair(t)
	a3, b3 := stripeTCPPair(t)
	a4, b4 := stripeTCPPair(t)

	now := time.Now()
	var reqCount atomic.Int32
	var pB *SpliceStripePump
	pA := NewSpliceStripePump(SpliceStripeConfig{
		ChunkCap: 128 << 10,
		RequestLeg: func(ctx context.Context, dir network.DialDirection) (net.Conn, time.Time, error) {
			n := reqCount.Add(1)
			if n == 1 {
				if err := pB.AddLeg(b3, time.Now(), dir); err != nil {
					return nil, time.Time{}, err
				}
				return a3, time.Now(), nil
			}
			if n == 2 {
				if err := pB.AddLeg(b4, time.Now(), dir); err != nil {
					return nil, time.Time{}, err
				}
				return a4, time.Now(), nil
			}
			return nil, time.Time{}, io.EOF
		},
	}, []SpliceStripeLegSpec{
		{Conn: a1, Born: now, Dir: network.DirAny},
		{Conn: a2, Born: now, Dir: network.DirAny},
	})
	pB = NewSpliceStripePump(SpliceStripeConfig{ChunkCap: 128 << 10}, []SpliceStripeLegSpec{
		{Conn: b1, Born: now, Dir: network.DirAny},
		{Conn: b2, Born: now, Dir: network.DirAny},
	})

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); pA.RunDirect(ctx, pumpAApp) }()
	go func() { defer wg.Done(); pB.RunDirect(ctx, pumpBApp) }()

	const total = 6 << 20
	payloadUp := make([]byte, total)
	payloadDown := make([]byte, total)
	_, _ = rand.Read(payloadUp)
	_, _ = rand.Read(payloadDown)
	sumUp := sha256.Sum256(payloadUp)
	sumDown := sha256.Sum256(payloadDown)

	// Trigger client-initiated replacement (seq=1) for leg 1 while streaming,
	// wait past server peer-replace cooldown, then trigger receiver-initiated
	// replacement (seq=0) retiring server's send leg 2.
	go func() {
		_, _ = appASide.Write(payloadUp[:total/3])
		pB.legsMu.Lock()
		leg1 := pB.legs[0]
		leg2 := pB.legs[1]
		pB.legsMu.Unlock()
		leg1.pendingReplace.Store(true)
		leg2.ctrlCh <- 1
		deadline := time.Now().Add(5 * time.Second)
		for reqCount.Load() < 1 && time.Now().Before(deadline) {
			time.Sleep(20 * time.Millisecond)
		}
		time.Sleep(3200 * time.Millisecond)
		_, _ = appASide.Write(payloadUp[total/3 : 2*total/3])
		leg2.ctrlCh <- 0
		deadline = time.Now().Add(5 * time.Second)
		for reqCount.Load() < 2 && time.Now().Before(deadline) {
			time.Sleep(20 * time.Millisecond)
		}
		_, _ = appASide.Write(payloadUp[2*total/3:])
		_ = appASide.CloseWrite()
	}()
	go func() {
		_, _ = appBSide.Write(payloadDown)
		deadline := time.Now().Add(10 * time.Second)
		for reqCount.Load() < 2 && time.Now().Before(deadline) {
			time.Sleep(20 * time.Millisecond)
		}
		_ = appBSide.CloseWrite()
	}()

	recvUp := make([]byte, total)
	recvDown := make([]byte, total)
	errCh := make(chan error, 2)
	go func() {
		_, err := io.ReadFull(appBSide, recvUp)
		errCh <- err
	}()
	go func() {
		_, err := io.ReadFull(appASide, recvDown)
		errCh <- err
	}()
	for i := 0; i < 2; i++ {
		if err := <-errCh; err != nil {
			t.Fatalf("transfer err: %v", err)
		}
	}
	if sha256.Sum256(recvUp) != sumUp {
		t.Fatalf("upload sha256 mismatch after peer leg replacements")
	}
	if sha256.Sum256(recvDown) != sumDown {
		t.Fatalf("download sha256 mismatch after peer leg replacements")
	}
	if got := reqCount.Load(); got != 2 {
		t.Fatalf("expected 2 peer-requested legs, got %d", got)
	}
	wg.Wait()
}

func TestSpliceStripeMinECTDynamicChunkIntegrity(t *testing.T) {
	appASide, pumpAApp := stripeTCPPair(t)
	appBSide, pumpBApp := stripeTCPPair(t)

	legsA := make([]SpliceStripeLegSpec, 4)
	legsB := make([]SpliceStripeLegSpec, 4)
	now := time.Now()
	for i := 0; i < 4; i++ {
		a, b := stripeTCPPair(t)
		legsA[i] = SpliceStripeLegSpec{Conn: a, Born: now, Dir: network.DirAny}
		legsB[i] = SpliceStripeLegSpec{Conn: b, Born: now, Dir: network.DirAny}
	}

	pA := NewSpliceStripePump(SpliceStripeConfig{ChunkCap: 512 << 10}, legsA)
	pB := NewSpliceStripePump(SpliceStripeConfig{ChunkCap: 512 << 10}, legsB)

	// Mark leg 0 pendingReplace to verify Min-ECT routes around it without corruption.
	pA.legs[0].pendingReplace.Store(true)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); pA.RunDirect(ctx, pumpAApp) }()
	go func() { defer wg.Done(); pB.RunDirect(ctx, pumpBApp) }()

	const size = 8 << 20
	payload := make([]byte, size)
	_, _ = rand.Read(payload)
	wantSum := sha256.Sum256(payload)

	go func() {
		_, _ = appASide.Write(payload)
		_ = appASide.CloseWrite()
		_ = appBSide.CloseWrite()
	}()

	got, err := io.ReadAll(appBSide)
	if err != nil {
		t.Fatalf("readall: %v", err)
	}
	if sha256.Sum256(got) != wantSum {
		t.Fatalf("payload sha256 mismatch (got %d bytes)", len(got))
	}
	wg.Wait()
}

func TestSpliceStripeOOODrainPreventsStall(t *testing.T) {
	appASide, pumpAApp := stripeTCPPair(t)
	appBSide, pumpBApp := stripeTCPPair(t)

	// Two raw legs: we drive pumpB directly from test senders so we can pause
	// seq=0 while seq=1..4 arrive out of order and prove leg 1 drains without
	// blocking on rxCond.Wait().
	a0, b0 := stripeTCPPair(t)
	a1, b1 := stripeTCPPair(t)

	now := time.Now()
	pB := NewSpliceStripePump(SpliceStripeConfig{ChunkCap: 64 << 10}, []SpliceStripeLegSpec{
		{Conn: b0, Born: now, Dir: network.DirAny},
		{Conn: b1, Born: now, Dir: network.DirAny},
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); pB.RunDirect(ctx, pumpBApp) }()

	// Build 5 chunks (seq 0..4), 64 KiB each.
	const chunkSz = 64 << 10
	chunks := make([][]byte, 5)
	var expected []byte
	for i := range chunks {
		chunks[i] = make([]byte, chunkSz)
		_, _ = rand.Read(chunks[i])
		expected = append(expected, chunks[i]...)
	}
	wantSum := sha256.Sum256(expected)

	writeFrame := func(c net.Conn, flags byte, seq uint64, payload []byte) error {
		var hdr [stripeHdrLen]byte
		hdr[0] = flags
		hdr[1] = byte(seq >> 56)
		hdr[2] = byte(seq >> 48)
		hdr[3] = byte(seq >> 40)
		hdr[4] = byte(seq >> 32)
		hdr[5] = byte(seq >> 24)
		hdr[6] = byte(seq >> 16)
		hdr[7] = byte(seq >> 8)
		hdr[8] = byte(seq)
		l := uint32(len(payload))
		hdr[9] = byte(l >> 24)
		hdr[10] = byte(l >> 16)
		hdr[11] = byte(l >> 8)
		hdr[12] = byte(l)
		if err := writeFullRaw(c, hdr[:]); err != nil {
			return err
		}
		return writeFullRaw(c, payload)
	}

	// Send seq 1..4 on leg 1 BEFORE seq 0 is sent on leg 0.
	for seq := uint64(1); seq <= 4; seq++ {
		if err := writeFrame(a1, stripeFlagData, seq, chunks[seq]); err != nil {
			t.Fatalf("writeFrame seq=%d: %v", seq, err)
		}
	}
	if err := writeFrame(a1, stripeFlagEOF, 5, nil); err != nil {
		t.Fatalf("writeFrame EOF: %v", err)
	}

	// Wait briefly and verify pumpB drained all 4 out-of-order chunks into its
	// bounded OOO buffer without stalling waiting for seq 0.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		pB.rxMu.Lock()
		oooLen := len(pB.ooo)
		pB.rxMu.Unlock()
		if oooLen == 5 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	pB.rxMu.Lock()
	oooLen := len(pB.ooo)
	pB.rxMu.Unlock()
	if oooLen != 5 {
		t.Fatalf("expected 5 out-of-order frames drained (seq 1..4 + EOF), got %d", oooLen)
	}

	// Now deliver seq 0 on leg 0 and verify full in-order delivery & SHA-256.
	if err := writeFrame(a0, stripeFlagData, 0, chunks[0]); err != nil {
		t.Fatalf("writeFrame seq=0: %v", err)
	}
	_ = appBSide.CloseWrite()
	_ = appASide.Close()

	got, err := io.ReadAll(appBSide)
	if err != nil {
		t.Fatalf("readall: %v", err)
	}
	if sha256.Sum256(got) != wantSum {
		t.Fatalf("ooo flush sha256 mismatch (got %d bytes, want %d)", len(got), len(expected))
	}
	_ = pumpAApp.Close()
	_ = a0.Close()
	_ = a1.Close()
	wg.Wait()
}

func TestSpliceStripeAdaptiveSendLimit(t *testing.T) {
	appASide, pumpAApp := stripeTCPPair(t)
	appBSide, pumpBApp := stripeTCPPair(t)

	legsA := make([]SpliceStripeLegSpec, 4)
	legsB := make([]SpliceStripeLegSpec, 4)
	now := time.Now()
	for i := 0; i < 4; i++ {
		a, b := stripeTCPPair(t)
		legsA[i] = SpliceStripeLegSpec{Conn: a, Born: now, Dir: network.DirAny}
		legsB[i] = SpliceStripeLegSpec{Conn: b, Born: now, Dir: network.DirAny}
	}

	pA := NewSpliceStripePump(SpliceStripeConfig{ChunkCap: 128 << 10}, legsA)
	pB := NewSpliceStripePump(SpliceStripeConfig{ChunkCap: 128 << 10}, legsB)
	pA.activeSendLimit.Store(1)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); pA.RunDirect(ctx, pumpAApp) }()
	go func() { defer wg.Done(); pB.RunDirect(ctx, pumpBApp) }()

	const size = 6 << 20
	payload := make([]byte, size)
	_, _ = rand.Read(payload)
	wantSum := sha256.Sum256(payload)

	go func() {
		_, _ = appASide.Write(payload)
		_ = appASide.CloseWrite()
		_ = appBSide.CloseWrite()
	}()

	got, err := io.ReadAll(appBSide)
	if err != nil {
		t.Fatalf("readall: %v", err)
	}
	if sha256.Sum256(got) != wantSum {
		t.Fatalf("adaptive send limit sha256 mismatch (got %d bytes)", len(got))
	}
	wg.Wait()
}

func TestSpliceStripeAdaptiveSendLimitWithRetire(t *testing.T) {
	appASide, pumpAApp := stripeTCPPair(t)
	appBSide, pumpBApp := stripeTCPPair(t)

	legsA := make([]SpliceStripeLegSpec, 3)
	legsB := make([]SpliceStripeLegSpec, 3)
	now := time.Now()
	for i := 0; i < 3; i++ {
		a, b := stripeTCPPair(t)
		legsA[i] = SpliceStripeLegSpec{Conn: a, Born: now, Dir: network.DirAny}
		legsB[i] = SpliceStripeLegSpec{Conn: b, Born: now, Dir: network.DirAny}
	}

	pA := NewSpliceStripePump(SpliceStripeConfig{ChunkCap: 128 << 10}, legsA)
	pB := NewSpliceStripePump(SpliceStripeConfig{ChunkCap: 128 << 10}, legsB)
	pA.activeSendLimit.Store(1)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); pA.RunDirect(ctx, pumpAApp) }()
	go func() { defer wg.Done(); pB.RunDirect(ctx, pumpBApp) }()

	const size = 6 << 20
	payload := make([]byte, size)
	_, _ = rand.Read(payload)
	wantSum := sha256.Sum256(payload)

	go func() {
		_, _ = appASide.Write(payload[:size/3])
		pA.RetireLeg(1)
		_, _ = appASide.Write(payload[size/3 : 2*size/3])
		pA.RetireLeg(2)
		_, _ = appASide.Write(payload[2*size/3:])
		_ = appASide.CloseWrite()
		_ = appBSide.CloseWrite()
	}()

	got, err := io.ReadAll(appBSide)
	if err != nil {
		t.Fatalf("readall: %v", err)
	}
	if sha256.Sum256(got) != wantSum {
		t.Fatalf("adaptive send limit with retire sha256 mismatch (got %d bytes)", len(got))
	}
	wg.Wait()
}

func TestSpliceStripeHalfCloseUploadResponseNoDrop(t *testing.T) {
	payload := make([]byte, 512<<10)
	_, _ = rand.Read(payload)
	wantUpSum := sha256.Sum256(payload)
	wantResp := []byte("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")

	for iter := 0; iter < 40; iter++ {
		appASide, pumpAApp := stripeTCPPair(t)
		appBSide, pumpBApp := stripeTCPPair(t)

		legsA := make([]SpliceStripeLegSpec, 4)
		legsB := make([]SpliceStripeLegSpec, 4)
		now := time.Now()
		for i := 0; i < 4; i++ {
			a, b := stripeTCPPair(t)
			legsA[i] = SpliceStripeLegSpec{Conn: a, Born: now, Dir: network.DirAny}
			legsB[i] = SpliceStripeLegSpec{Conn: b, Born: now, Dir: network.DirAny}
		}

		pA := NewSpliceStripePump(SpliceStripeConfig{ChunkCap: 64 << 10}, legsA)
		pB := NewSpliceStripePump(SpliceStripeConfig{ChunkCap: 64 << 10}, legsB)

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		var wg sync.WaitGroup
		wg.Add(3)
		go func() { defer wg.Done(); pA.RunDirect(ctx, pumpAApp) }()
		go func() { defer wg.Done(); pB.RunDirect(ctx, pumpBApp) }()

		var serverErr error
		go func() {
			defer wg.Done()
			gotUp, err := io.ReadAll(appBSide)
			if err != nil {
				serverErr = err
				_ = appBSide.Close()
				return
			}
			if sha256.Sum256(gotUp) != wantUpSum {
				serverErr = io.ErrUnexpectedEOF
				_ = appBSide.Close()
				return
			}
			if _, err := appBSide.Write(wantResp); err != nil {
				serverErr = err
			}
			_ = appBSide.CloseWrite()
		}()

		if _, err := appASide.Write(payload); err != nil {
			cancel()
			t.Fatalf("iter %d write upload: %v", iter, err)
		}
		if err := appASide.CloseWrite(); err != nil {
			cancel()
			t.Fatalf("iter %d closewrite upload: %v", iter, err)
		}

		gotResp, err := io.ReadAll(appASide)
		cancel()
		wg.Wait()
		if err != nil {
			t.Fatalf("iter %d read response: %v", iter, err)
		}
		if serverErr != nil {
			t.Fatalf("iter %d server err: %v", iter, serverErr)
		}
		if string(gotResp) != string(wantResp) {
			t.Fatalf("iter %d response mismatch: got %q want %q", iter, string(gotResp), string(wantResp))
		}
	}
}

func TestSpliceStripeIdleLegShedding(t *testing.T) {
	appASide, pumpAApp := stripeTCPPair(t)
	appBSide, pumpBApp := stripeTCPPair(t)

	legsA := make([]SpliceStripeLegSpec, 4)
	legsB := make([]SpliceStripeLegSpec, 4)
	now := time.Now()
	for i := 0; i < 4; i++ {
		a, b := stripeTCPPair(t)
		legsA[i] = SpliceStripeLegSpec{Conn: a, Born: now, Dir: network.DirAny}
		legsB[i] = SpliceStripeLegSpec{Conn: b, Born: now, Dir: network.DirAny}
	}

	var retired atomic.Int32
	noopReq := func(context.Context, network.DialDirection) (net.Conn, time.Time, error) {
		return nil, time.Time{}, io.EOF
	}
	pA := NewSpliceStripePump(SpliceStripeConfig{
		ChunkCap:        64 << 10,
		MonitorInterval: 40 * time.Millisecond,
		RequestLeg:      noopReq,
		OnLegRetired:    func() { retired.Add(1) },
	}, legsA)
	pB := NewSpliceStripePump(SpliceStripeConfig{ChunkCap: 64 << 10}, legsB)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); pA.RunDirect(ctx, pumpAApp) }()
	go func() { defer wg.Done(); pB.RunDirect(ctx, pumpBApp) }()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && retired.Load() < 3 {
		time.Sleep(20 * time.Millisecond)
	}
	if got := retired.Load(); got != 3 {
		t.Fatalf("expected 3 idle legs retired, got %d", got)
	}

	// Remaining 1 leg must still deliver data cleanly.
	msg := []byte("after-idle-shedding-ok")
	go func() {
		_, _ = appASide.Write(msg)
		_ = appASide.CloseWrite()
		_ = appBSide.CloseWrite()
	}()
	got, err := io.ReadAll(appBSide)
	if err != nil {
		t.Fatalf("read after shed: %v", err)
	}
	if string(got) != string(msg) {
		t.Fatalf("data mismatch after shed: got %q want %q", string(got), string(msg))
	}
	wg.Wait()
}

func TestSpliceStripeAddLegBeforeRunDirect(t *testing.T) {
	appASide, pumpAApp := stripeTCPPair(t)
	appBSide, pumpBApp := stripeTCPPair(t)

	legsA := make([]SpliceStripeLegSpec, 2)
	legsB := make([]SpliceStripeLegSpec, 2)
	now := time.Now()
	for i := 0; i < 2; i++ {
		a, b := stripeTCPPair(t)
		legsA[i] = SpliceStripeLegSpec{Conn: a, Born: now, Dir: network.DirAny}
		legsB[i] = SpliceStripeLegSpec{Conn: b, Born: now, Dir: network.DirAny}
	}

	pA := NewSpliceStripePump(SpliceStripeConfig{ChunkCap: 64 << 10}, legsA)
	pB := NewSpliceStripePump(SpliceStripeConfig{ChunkCap: 64 << 10}, legsB)

	// Hot-add extra legs BEFORE RunDirect starts — must not nil-deref p.ctx.
	for i := 0; i < 2; i++ {
		a, b := stripeTCPPair(t)
		if err := pA.AddLeg(a, now, network.DirAny); err != nil {
			t.Fatalf("pA.AddLeg before RunDirect: %v", err)
		}
		if err := pB.AddLeg(b, now, network.DirAny); err != nil {
			t.Fatalf("pB.AddLeg before RunDirect: %v", err)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); pA.RunDirect(ctx, pumpAApp) }()
	go func() { defer wg.Done(); pB.RunDirect(ctx, pumpBApp) }()

	payload := make([]byte, 256<<10)
	_, _ = rand.Read(payload)
	want := sha256.Sum256(payload)
	go func() {
		_, _ = appASide.Write(payload)
		_ = appASide.CloseWrite()
		_ = appBSide.CloseWrite()
	}()
	got, err := io.ReadAll(appBSide)
	if err != nil {
		t.Fatalf("readall: %v", err)
	}
	if sha256.Sum256(got) != want {
		t.Fatalf("sha256 mismatch (got %d bytes)", len(got))
	}
	wg.Wait()
}

func TestSpliceStripeSingleLegEOFDoesNotDeadlock(t *testing.T) {
	appASide, pumpAApp := stripeTCPPair(t)
	appBSide, pumpBApp := stripeTCPPair(t)

	legA, legB := stripeTCPPair(t)
	now := time.Now()
	pA := NewSpliceStripePump(SpliceStripeConfig{ChunkCap: 64 << 10}, []SpliceStripeLegSpec{{Conn: legA, Born: now, Dir: network.DirAny}})
	pB := NewSpliceStripePump(SpliceStripeConfig{ChunkCap: 64 << 10}, []SpliceStripeLegSpec{{Conn: legB, Born: now, Dir: network.DirAny}})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	done := make(chan struct{})
	go func() {
		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); pA.RunDirect(ctx, pumpAApp) }()
		go func() { defer wg.Done(); pB.RunDirect(ctx, pumpBApp) }()
		wg.Wait()
		close(done)
	}()

	payload := []byte("hello-single-leg-eof")
	go func() {
		_, _ = appASide.Write(payload)
		_ = appASide.CloseWrite()
	}()
	got, err := io.ReadAll(appBSide)
	if err != nil {
		t.Fatalf("appB read: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("got %q, want %q", got, payload)
	}
	_ = appBSide.CloseWrite()
	_, _ = io.ReadAll(appASide)

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("single-leg SpliceStripePump deadlocked on EOF")
	}
}

func TestSpliceStripeCloseBeforeRunDirectExitsImmediately(t *testing.T) {
	appA, _ := stripeTCPPair(t)
	legA, _ := stripeTCPPair(t)
	p := NewSpliceStripePump(SpliceStripeConfig{}, []SpliceStripeLegSpec{{Conn: legA}})
	_ = p.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		p.RunDirect(ctx, appA)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		cancel()
		<-done
		t.Fatal("RunDirect kept running after Close was called before start")
	}
}

func TestSpliceStripeOOOSmallChunksDoNotPinFullSlabs(t *testing.T) {
	a, b := stripeTCPPair(t)
	p := NewSpliceStripePump(SpliceStripeConfig{}, nil)
	l := &stripeLeg{conn: a}
	p.oooBytes = 64
	go func() {
		_, _ = b.Write(make([]byte, 64))
	}()
	for i := 1; i <= 64; i++ {
		if !p.drainOOOChunk(l, stripeFlagData, uint64(i), 1) {
			t.Fatalf("drainOOOChunk %d failed", i)
		}
	}
	var totalCap int
	for _, e := range p.ooo {
		totalCap += cap(e.data)
	}
	if totalCap > 4096 {
		t.Fatalf("small OOO chunks pinned %d backing bytes (charged=%d), want <= 4096", totalCap, p.oooBytes)
	}
	if p.oooBytes != 64 {
		t.Fatalf("oooBytes = %d, want 64", p.oooBytes)
	}
}

func TestSplitDirPumpCloseUnblocksRunDirectAfterPeerHalfClose(t *testing.T) {
	app, _ := stripeTCPPair(t)
	up, _ := stripeTCPPair(t)
	down, peer := stripeTCPPair(t)
	p := NewSplitDirPump(up, down, nil, 0, false)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		p.RunDirect(ctx, app)
		close(done)
	}()

	_ = peer.CloseWrite()
	time.Sleep(50 * time.Millisecond)
	_ = p.Close()
	cancel()

	select {
	case <-done:
	case <-time.After(time.Second):
		_ = app.Close()
		<-done
		t.Fatal("SplitDirPump.RunDirect remained blocked after Close and cancel")
	}
}

func TestSpliceStripeCoordinatedBidirectionalRetire(t *testing.T) {
	appA, userA := stripeTCPPair(t)
	appB, userB := stripeTCPPair(t)
	defer userA.Close()
	defer userB.Close()

	const nLegs = 4
	legsA := make([]SpliceStripeLegSpec, nLegs)
	legsB := make([]SpliceStripeLegSpec, nLegs)
	for i := 0; i < nLegs; i++ {
		a, b := stripeTCPPair(t)
		legsA[i] = SpliceStripeLegSpec{Conn: a, Born: time.Now(), Dir: network.DirAny}
		legsB[i] = SpliceStripeLegSpec{Conn: b, Born: time.Now(), Dir: network.DirAny}
	}
	replA, replB := stripeTCPPair(t)

	pA := NewSpliceStripePump(SpliceStripeConfig{}, legsA)
	pB := NewSpliceStripePump(SpliceStripeConfig{}, legsB)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go pA.RunDirect(ctx, appA)
	go pB.RunDirect(ctx, appB)

	if err := pA.AddLeg(replA, time.Now(), network.DirAny); err != nil {
		t.Fatalf("pA.AddLeg: %v", err)
	}
	if err := pB.AddLeg(replB, time.Now(), network.DirAny); err != nil {
		t.Fatalf("pB.AddLeg: %v", err)
	}

	oldLegA := pA.legs[0]
	oldLegB := pB.legs[0]
	if !pA.RetireLeg(oldLegA.id) {
		t.Fatal("RetireLeg returned false")
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if oldLegA.sendRetired.Load() && oldLegA.recvRetired.Load() &&
			oldLegB.sendRetired.Load() && oldLegB.recvRetired.Load() {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !oldLegA.sendRetired.Load() || !oldLegA.recvRetired.Load() ||
		!oldLegB.sendRetired.Load() || !oldLegB.recvRetired.Load() {
		t.Fatalf("asymmetric retire: A=(send=%v,recv=%v) B=(send=%v,recv=%v)",
			oldLegA.sendRetired.Load(), oldLegA.recvRetired.Load(),
			oldLegB.sendRetired.Load(), oldLegB.recvRetired.Load())
	}
	if pA.aborted.Load() || pB.aborted.Load() {
		t.Fatalf("pump aborted during coordinated retire: A=%v B=%v", pA.aborted.Load(), pB.aborted.Load())
	}
	if got := pB.sendCount.Load(); got != nLegs {
		t.Fatalf("pB.sendCount = %d, want %d after retiring old leg", got, nLegs)
	}

	// Verify both directions still carry bytes cleanly after the retired socket closed.
	payloadAB := bytes.Repeat([]byte("A"), 64<<10)
	payloadBA := bytes.Repeat([]byte("B"), 64<<10)
	errCh := make(chan error, 2)
	go func() {
		_, err := userA.Write(payloadAB)
		errCh <- err
	}()
	go func() {
		_, err := userB.Write(payloadBA)
		errCh <- err
	}()
	gotB := make([]byte, len(payloadAB))
	gotA := make([]byte, len(payloadBA))
	_ = userB.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := io.ReadFull(userB, gotB); err != nil || !bytes.Equal(gotB, payloadAB) {
		t.Fatalf("A->B transfer after retire failed: err=%v match=%v", err, bytes.Equal(gotB, payloadAB))
	}
	_ = userA.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := io.ReadFull(userA, gotA); err != nil || !bytes.Equal(gotA, payloadBA) {
		t.Fatalf("B->A transfer after retire failed: err=%v match=%v", err, bytes.Equal(gotA, payloadBA))
	}
	for i := 0; i < 2; i++ {
		if err := <-errCh; err != nil {
			t.Fatalf("writer error: %v", err)
		}
	}
	cancel()
	<-pA.done
	<-pB.done
}

func TestSpliceStripeCohortAgeRotation(t *testing.T) {
	appA, userA := stripeTCPPair(t)
	appB, userB := stripeTCPPair(t)
	defer userA.Close()
	defer userB.Close()

	const nLegs = 4
	oldBorn := time.Now().Add(-10 * time.Second)
	legsA := make([]SpliceStripeLegSpec, nLegs)
	legsB := make([]SpliceStripeLegSpec, nLegs)
	for i := 0; i < nLegs; i++ {
		a, b := stripeTCPPair(t)
		legsA[i] = SpliceStripeLegSpec{Conn: a, Born: oldBorn, Dir: network.DirAny}
		legsB[i] = SpliceStripeLegSpec{Conn: b, Born: oldBorn, Dir: network.DirAny}
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var pB *SpliceStripePump
	var reqCount atomic.Int32
	pA := NewSpliceStripePump(SpliceStripeConfig{
		MaxConnAge:      10 * time.Second,
		MonitorInterval: 100 * time.Millisecond,
		RequestLeg: func(rctx context.Context, dir network.DialDirection) (net.Conn, time.Time, error) {
			reqCount.Add(1)
			a, b := stripeTCPPair(t)
			if err := pB.AddLeg(b, time.Now(), dir); err != nil {
				a.Close()
				return nil, time.Time{}, err
			}
			return a, time.Now(), nil
		},
	}, legsA)
	pB = NewSpliceStripePump(SpliceStripeConfig{}, legsB)

	go pA.RunDirect(ctx, appA)
	go pB.RunDirect(ctx, appB)

	// Record the initial 4 legs and ensure ALL 4 retire promptly together
	// (no 15s serialized cooldown) during active traffic.
	pA.legsMu.Lock()
	initial := append([]*stripeLeg(nil), pA.legs...)
	pA.legsMu.Unlock()

	go func() {
		_, _ = io.Copy(io.Discard, userB)
	}()
	go func() {
		tick := time.NewTicker(50 * time.Millisecond)
		defer tick.Stop()
		buf := bytes.Repeat([]byte("c"), 1024)
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				_, _ = userA.Write(buf)
			}
		}
	}()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		allRetired := true
		for _, l := range initial {
			if !l.sendRetired.Load() || !l.recvRetired.Load() {
				allRetired = false
				break
			}
		}
		if allRetired {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	for i, l := range initial {
		if !l.sendRetired.Load() || !l.recvRetired.Load() {
			t.Fatalf("leg %d did not retire promptly with cohort (send=%v recv=%v, reqs=%d)",
				i, l.sendRetired.Load(), l.recvRetired.Load(), reqCount.Load())
		}
	}
	if pA.aborted.Load() || pB.aborted.Load() {
		t.Fatalf("pump aborted during cohort rotation: A=%v B=%v", pA.aborted.Load(), pB.aborted.Load())
	}
	cancel()
	<-pA.done
	<-pB.done
}

type closeWriteSpyConn struct {
	net.Conn
	closeWriteCalls atomic.Int32
}

func (c *closeWriteSpyConn) CloseWrite() error {
	c.closeWriteCalls.Add(1)
	return nil
}

func TestSpliceStripeNonTCPLegSkipsCloseWriteOnEOFAndRetire(t *testing.T) {
	appASide, pumpAApp := stripeTCPPair(t)
	appBSide, pumpBApp := stripeTCPPair(t)

	rawA1, rawB1 := net.Pipe()
	rawA2, rawB2 := net.Pipe()
	spyA1 := &closeWriteSpyConn{Conn: rawA1}
	spyA2 := &closeWriteSpyConn{Conn: rawA2}
	now := time.Now()

	pA := NewSpliceStripePump(SpliceStripeConfig{ChunkCap: 64 << 10}, []SpliceStripeLegSpec{
		{Conn: spyA1, Born: now, Dir: network.DirAny},
		{Conn: spyA2, Born: now, Dir: network.DirAny},
	})
	pB := NewSpliceStripePump(SpliceStripeConfig{ChunkCap: 64 << 10}, []SpliceStripeLegSpec{
		{Conn: rawB1, Born: now, Dir: network.DirAny},
		{Conn: rawB2, Born: now, Dir: network.DirAny},
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go pA.RunDirect(ctx, pumpAApp)
	go pB.RunDirect(ctx, pumpBApp)

	if _, err := appASide.Write([]byte("hello")); err != nil {
		t.Fatalf("write: %v", err)
	}
	got := make([]byte, 5)
	if _, err := io.ReadFull(appBSide, got); err != nil || string(got) != "hello" {
		t.Fatalf("read = %q err=%v", got, err)
	}
	// Retire leg 1 while leg 2 stays open, then EOF leg 2.
	pA.RetireLeg(pA.LegIDs()[0])
	time.Sleep(100 * time.Millisecond)
	_ = appASide.CloseWrite()
	_ = appBSide.CloseWrite()
	<-pA.done
	<-pB.done

	if c1, c2 := spyA1.closeWriteCalls.Load(), spyA2.closeWriteCalls.Load(); c1 != 0 || c2 != 0 {
		t.Fatalf("expected non-TCP legs to skip CloseWrite (avoid TLS close_notify), got leg1=%d leg2=%d", c1, c2)
	}
}

func TestSpliceStripeInFlightSendNotDoubleDecrementedOnKick(t *testing.T) {
	appASide, pumpAApp := net.Pipe()
	defer appASide.Close()
	legA1, legB1 := net.Pipe()
	legA2, legB2 := net.Pipe()
	defer legB1.Close()
	defer legB2.Close()

	now := time.Now()
	pA := NewSpliceStripePump(SpliceStripeConfig{ChunkCap: 64 << 10}, []SpliceStripeLegSpec{
		{Conn: legA1, Born: now, Dir: network.DirAny},
		{Conn: legA2, Born: now, Dir: network.DirAny},
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go pA.RunDirect(ctx, pumpAApp)

	// Wait until runAppReader is blocked on app.Read holding one leg.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if pA.inFlightSend.Load() == 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if got := pA.inFlightSend.Load(); got != 1 {
		t.Fatalf("expected inFlightSend=1 while blocked in Read, got %d", got)
	}

	// Retire the held leg to trigger readerKicked timeout, wait for reader to re-enter Read.
	pA.legsMu.Lock()
	var heldID uint64
	for _, l := range pA.legs {
		if l.heldByReader.Load() {
			heldID = l.id
			break
		}
	}
	pA.legsMu.Unlock()
	if heldID == 0 {
		t.Fatal("expected one leg held by reader")
	}
	pA.RetireLeg(heldID)
	time.Sleep(100 * time.Millisecond)
	if got := pA.inFlightSend.Load(); got < 0 || got > 1 {
		t.Fatalf("inFlightSend drifted after readerKicked timeout: got %d, want 0 or 1", got)
	}
	cancel()
	<-pA.done
}
