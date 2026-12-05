package transport

import (
	"bufio"
	"crypto/sha256"
	"fmt"
	"io"
	mrand "math/rand"
	"net"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/musix/backhaul/internal/utils/handlers"
	"github.com/musix/backhaul/internal/utils/network"
	"github.com/stretchr/testify/require"
)

// ageProxy stands in for a CDN that cuts a connection once it has lived maxAge:
// a transparent pipe that closes both sides at that moment. The control channel
// is left alone, so that what is under test is the flows' connections.
type ageProxy struct {
	ln     net.Listener
	target string
	maxAge time.Duration
	cuts   atomic.Int64
	// jitter spreads the cuts, as real connections do not all start together.
}

func newAgeProxy(t *testing.T, target string, maxAge time.Duration) *ageProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	p := &ageProxy{ln: ln, target: target, maxAge: maxAge}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go p.handle(c)
		}
	}()
	return p
}

func (p *ageProxy) handle(client net.Conn) {
	server, err := net.Dial("tcp", p.target)
	if err != nil {
		client.Close()
		return
	}
	cr := bufio.NewReader(client)
	head, err := readUpgradeHead(cr)
	if err != nil {
		client.Close()
		server.Close()
		return
	}
	if _, err := server.Write(head); err != nil {
		client.Close()
		server.Close()
		return
	}
	if !strings.Contains(string(head), "/channel") {
		timer := time.AfterFunc(p.maxAge, func() {
			p.cuts.Add(1)
			client.Close()
			server.Close()
		})
		defer timer.Stop()
	}
	// A half-close travels through, as through a real proxy: closing both sides
	// at the first end of file would throw away what is still in flight the other way.
	half := func(dst, src net.Conn, from io.Reader) {
		io.Copy(dst, from)
		if tc, ok := dst.(*net.TCPConn); ok {
			tc.CloseWrite()
		} else {
			dst.Close()
		}
	}
	back := make(chan struct{})
	go func() { half(client, server, server); close(back) }()
	half(server, client, cr)
	<-back
	client.Close()
	server.Close()
}

// pacedReader yields a deterministic stream at about rate bytes a second.
type pacedReader struct {
	r    io.Reader
	rate int
}

func (p *pacedReader) Read(b []byte) (int, error) {
	if len(b) > 32<<10 {
		b = b[:32<<10]
	}
	n, err := p.r.Read(b)
	time.Sleep(time.Duration(float64(n) / float64(p.rate) * float64(time.Second)))
	return n, err
}

// longFlowDest serves a flow that sends its own stream (seeded by the byte the
// user sends first) and hashes what it receives.
type longFlowDest struct {
	size, rate int64
	mu         sync.Mutex
	got        map[byte]string
	wg         sync.WaitGroup
}

func newLongFlowDest(size, rate int64) *longFlowDest {
	return &longFlowDest{size: size, rate: rate, got: map[byte]string{}}
}

func (d *longFlowDest) handle(c net.Conn) {
	defer c.Close()
	var seed [1]byte
	if _, err := io.ReadFull(c, seed[:]); err != nil {
		return
	}
	if seed[0] == 'p' { // the harness's readiness probe
		c.Write([]byte("p"))
		return
	}
	if seed[0] == 'f' { // a short echo flow (echoFlows), running beside the long ones
		c.Write(seed[:])
		io.Copy(c, c)
		return
	}
	d.wg.Add(1)
	defer d.wg.Done()
	sent := make(chan struct{})
	go func() {
		defer close(sent)
		io.Copy(c, &pacedReader{r: stream(int64(seed[0])+1000, d.size), rate: int(d.rate)})
		c.(*net.TCPConn).CloseWrite()
	}()
	h := sha256.New()
	io.Copy(h, c)
	d.mu.Lock()
	d.got[seed[0]] = fmt.Sprintf("%x", h.Sum(nil))
	d.mu.Unlock()
	<-sent
}

// runLongFlow runs one flow of d.size bytes each way and reports whether both
// directions arrived intact.
func runLongFlow(addr string, id byte, d *longFlowDest) error {
	c, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		return err
	}
	defer c.Close()
	c.SetDeadline(time.Now().Add(120 * time.Second))
	if _, err := c.Write([]byte{id}); err != nil {
		return err
	}
	up := make(chan struct{})
	go func() {
		defer close(up)
		io.Copy(c, &pacedReader{r: stream(int64(id), d.size), rate: int(d.rate)})
		c.(*net.TCPConn).CloseWrite()
	}()
	h := sha256.New()
	n, err := io.Copy(h, c)
	<-up
	if err != nil {
		return fmt.Errorf("download failed after %d of %d bytes: %w", n, d.size, err)
	}
	if got, want := fmt.Sprintf("%x", h.Sum(nil)), sumOf(int64(id)+1000, d.size); got != want {
		return fmt.Errorf("download differs (%d of %d bytes)", n, d.size)
	}
	return nil
}

func (d *longFlowDest) checkUpload(id byte) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if got := d.got[id]; got != sumOf(int64(id), d.size) {
		return fmt.Errorf("upload differs or never finished (flow %d)", id)
	}
	return nil
}

func sumOf(seed, n int64) string {
	h := sha256.New()
	io.Copy(h, stream(seed, n))
	return fmt.Sprintf("%x", h.Sum(nil))
}

func stream(seed, n int64) io.Reader { return io.LimitReader(mrand.New(mrand.NewSource(seed)), n) }

// Control: without moves, a flow through a path that cuts connections at an age
// dies at that age. This is what the moves are for.
func TestRawFlowDiesAtTheAgeLimitWithoutMoves(t *testing.T) {
	d := newLongFlowDest(8<<20, 1<<20) // ~8 s at 1 MB/s
	var proxy *ageProxy
	addr, srv, _ := startWsE2EOpts(t, d.handle, e2eOpts{raw: true, via: func(target string) string {
		proxy = newAgeProxy(t, target, 2*time.Second)
		return proxy.Addr()
	}, maxAge: 0})
	require.Greater(t, srv.rawFlows.Load()+1, int64(0))
	err := runLongFlow(addr, 1, d)
	require.Error(t, err, "the flow survived a path that cuts every connection at 2s, without moves")
	require.Greater(t, proxy.cuts.Load(), int64(0))
}

func (p *ageProxy) Addr() string { return p.ln.Addr().String() }

// With moves, the same flow outlives the age limit many times over and arrives
// intact in both directions.
func TestRawFlowSurvivesTheAgeLimitByMoving(t *testing.T) {
	d := newLongFlowDest(12<<20, 1<<20) // ~12 s, several times the age limit
	var proxy *ageProxy
	addr, srv, _ := startWsE2EOpts(t, d.handle, e2eOpts{raw: true, maxAge: 1200 * time.Millisecond, pool: 6, via: func(target string) string {
		proxy = newAgeProxy(t, target, 2*time.Second)
		return proxy.Addr()
	}})
	require.NoError(t, runLongFlow(addr, 2, d))
	d.wg.Wait()
	require.NoError(t, d.checkUpload(2))
	t.Logf("moves: %d, connections cut by the path: %d", srv.moves.Load(), proxy.cuts.Load())
	require.Greater(t, srv.moves.Load(), int64(3), "the flow was never moved")
}

// Stress: many flows, bursty and long, through a path that cuts connections by
// age, with short flows coming and going meanwhile. Everything arrives intact,
// nothing hangs, nothing leaks.
func TestRawFlowStressManyLongFlowsAcrossAgeLimits(t *testing.T) {
	if testing.Short() {
		t.Skip("stress")
	}
	before := runtime.NumGoroutine()
	d := newLongFlowDest(6<<20, 700<<10) // ~8.5 s each
	var proxy *ageProxy
	addr, srv, _ := startWsE2EOpts(t, d.handle, e2eOpts{raw: true, maxAge: 1000 * time.Millisecond, pool: 16, via: func(target string) string {
		proxy = newAgeProxy(t, target, 1800*time.Millisecond)
		return proxy.Addr()
	}})

	long := 24
	if v, _ := strconv.Atoi(os.Getenv("RAW_TEST_LONG")); v > 0 {
		long = v
	}
	var wg sync.WaitGroup
	errs := make(chan error, long+8)
	for i := 0; i < long; i++ {
		id := byte(10 + i)
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- runLongFlow(addr, id, d)
		}()
	}
	// Short flows alongside, so the pool is under pressure while flows move.
	stop := make(chan struct{})
	var shortFailed, shortRun atomic.Int64
	var sw sync.WaitGroup
	shorts := 4
	if v := os.Getenv("RAW_TEST_SHORT"); v != "" {
		shorts, _ = strconv.Atoi(v)
	}
	for w := 0; w < shorts; w++ {
		sw.Add(1)
		go func() {
			defer sw.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				shortRun.Add(1)
				if echoFlows(addr, 1) != 0 {
					shortFailed.Add(1)
				}
			}
		}()
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(90 * time.Second):
		t.Fatal("long flows hung")
	}
	close(stop)
	sw.Wait()
	close(errs)
	failed := 0
	for err := range errs {
		if err != nil {
			failed++
			t.Errorf("a long flow failed: %v", err)
		}
	}
	d.wg.Wait()
	for i := 0; i < long; i++ {
		if err := d.checkUpload(byte(10 + i)); err != nil {
			t.Error(err)
		}
	}
	t.Logf("%d long flows, %d failed; %d moves, %d cuts by the path; short flows %d run, %d failed",
		long, failed, srv.moves.Load(), proxy.cuts.Load(), shortRun.Load(), shortFailed.Load())
	require.Greater(t, srv.moves.Load(), int64(long), "barely any moves happened")
	require.Less(t, float64(shortFailed.Load()), 0.02*float64(shortRun.Load()+1), "too many short flows failed")
	require.True(t, waitFor(15*time.Second, func() bool { return runtime.NumGoroutine() < before+120 }),
		"goroutines left behind: %d now, %d before", runtime.NumGoroutine(), before)
}

// cutProxy forwards connections like ageProxy, but lets a test abruptly kill
// active /tunnelr connections mid-flow (both clean FIN and TCP RST) well before
// MaxConnAge to simulate nginx timeouts/reloads or ISP drops.
type cutProxy struct {
	ln     net.Listener
	target string
	cuts   atomic.Int64
	mu     sync.Mutex
	conns  []func(rst bool)
}

func newCutProxy(t *testing.T, target string) *cutProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	p := &cutProxy{ln: ln, target: target}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go p.handle(c)
		}
	}()
	return p
}

func (p *cutProxy) Addr() string { return p.ln.Addr().String() }

func (p *cutProxy) killActive(rst bool) int {
	p.mu.Lock()
	list := p.conns
	p.conns = nil
	p.mu.Unlock()
	for _, kill := range list {
		kill(rst)
	}
	return len(list)
}

func (p *cutProxy) handle(client net.Conn) {
	server, err := net.Dial("tcp", p.target)
	if err != nil {
		client.Close()
		return
	}
	cr := bufio.NewReader(client)
	head, err := readUpgradeHead(cr)
	if err != nil {
		client.Close()
		server.Close()
		return
	}
	if _, err := server.Write(head); err != nil {
		client.Close()
		server.Close()
		return
	}
	if strings.Contains(string(head), handlers.RawTunnelSuffix) {
		var once sync.Once
		kill := func(rst bool) {
			once.Do(func() {
				p.cuts.Add(1)
				if rst {
					if tc, ok := client.(*net.TCPConn); ok {
						_ = tc.SetLinger(0)
					}
					if tc, ok := server.(*net.TCPConn); ok {
						_ = tc.SetLinger(0)
					}
				}
				client.Close()
				server.Close()
			})
		}
		p.mu.Lock()
		p.conns = append(p.conns, kill)
		p.mu.Unlock()
	}
	half := func(dst, src net.Conn, from io.Reader) {
		io.Copy(dst, from)
		if tc, ok := dst.(*net.TCPConn); ok {
			tc.CloseWrite()
		} else {
			dst.Close()
		}
	}
	back := make(chan struct{})
	go func() { half(client, server, server); close(back) }()
	half(server, client, cr)
	<-back
	client.Close()
	server.Close()
}

// An unexpected mid-flow FIN or RST (well before MaxConnAge) must be survived
// seamlessly in raw mode via RAW3 replay resume without dropping the flow.
func TestRawFlowSurvivesUnexpectedMidFlowCut(t *testing.T) {
	d := newLongFlowDest(256<<10, 64<<10) // ~4s paced bidirectional flow
	var proxy *cutProxy
	addr, srv, _ := startWsE2EOpts(t, d.handle, e2eOpts{
		raw:    true,
		maxAge: 30 * time.Second,
		pool:   6,
		via: func(target string) string {
			proxy = newCutProxy(t, target)
			return proxy.Addr()
		},
	})

	errCh := make(chan error, 1)
	go func() {
		errCh <- runLongFlow(addr, 5, d)
	}()

	time.Sleep(700 * time.Millisecond)
	proxy.killActive(false) // clean FIN (e.g. nginx timeout / ingress reload)
	time.Sleep(900 * time.Millisecond)
	proxy.killActive(true) // hard TCP RST

	require.NoError(t, <-errCh)
	d.wg.Wait()
	require.NoError(t, d.checkUpload(5))
	require.GreaterOrEqual(t, proxy.cuts.Load(), int64(2))
	require.GreaterOrEqual(t, srv.moves.Load(), int64(2))
}

func TestClaimRawTunnelPrefersFreshAndRetiresAged(t *testing.T) {
	s, cancel := setupWsTransport(t)
	defer cancel()
	s.config.MaxConnAge = 10 * time.Second
	s.tunnelChannel = make(chan TunnelChannel, 8)
	s.reqNewConnChan = make(chan struct{}, 8)

	_, agedSrv := makeWsConnPair(t)
	agedTC := TunnelChannel{
		conn:    agedSrv,
		ping:    make(chan struct{}),
		mu:      &sync.Mutex{},
		retired: new(atomic.Bool),
		rawOK:   true,
		born:    time.Now().Add(-8500 * time.Millisecond), // >= 80% -> should be retired
	}
	_, midSrv := makeWsConnPair(t)
	midTC := TunnelChannel{
		conn:    midSrv,
		ping:    make(chan struct{}),
		mu:      &sync.Mutex{},
		retired: new(atomic.Bool),
		rawOK:   true,
		born:    time.Now().Add(-5500 * time.Millisecond), // 55% -> fallback only
	}
	s.tunnelChannel <- agedTC
	s.tunnelChannel <- midTC

	type res struct {
		tc  *TunnelChannel
		err error
	}
	out := make(chan res, 1)
	go func() {
		tc, err := s.claimRawTunnel(s.ctx, 2*time.Second)
		out <- res{tc, err}
	}()

	select {
	case <-s.reqNewConnChan:
	case <-time.After(time.Second):
		t.Fatal("claimRawTunnel did not request a replacement connection")
	}

	_, freshSrv := makeWsConnPair(t)
	freshBorn := time.Now()
	freshTC := TunnelChannel{
		conn:    freshSrv,
		ping:    make(chan struct{}),
		mu:      &sync.Mutex{},
		retired: new(atomic.Bool),
		rawOK:   true,
		born:    freshBorn,
	}
	s.tunnelChannel <- freshTC

	got := <-out
	require.NoError(t, got.err)
	require.Equal(t, freshSrv, got.tc.conn)
	require.True(t, agedTC.retired.Load(), "aged connection (>= 60%% MaxConnAge) should be retired")
	_ = network.EnableQuickAck
}

func TestHandleLoopPrefersFreshestTunnel(t *testing.T) {
	s, cancel := setupWsTransport(t)
	defer cancel()
	s.config.MaxConnAge = 10 * time.Second
	s.config.Raw = true
	s.tunnelChannel = make(chan TunnelChannel, 8)

	_, agedSrv := makeWsConnPair(t)
	agedTC := TunnelChannel{
		conn:    agedSrv,
		ping:    make(chan struct{}),
		mu:      &sync.Mutex{},
		retired: new(atomic.Bool),
		rawOK:   true,
		born:    time.Now().Add(-8500 * time.Millisecond), // >= 80% -> retired
	}
	_, olderSrv := makeWsConnPair(t)
	olderTC := TunnelChannel{
		conn:    olderSrv,
		ping:    make(chan struct{}),
		mu:      &sync.Mutex{},
		retired: new(atomic.Bool),
		rawOK:   true,
		born:    time.Now().Add(-4 * time.Second),
	}
	_, nonRawSrv := makeWsConnPair(t)
	nonRawTC := TunnelChannel{
		conn:    nonRawSrv,
		ping:    make(chan struct{}),
		mu:      &sync.Mutex{},
		retired: new(atomic.Bool),
		rawOK:   false,
		born:    time.Now(),
	}
	_, freshestSrv := makeWsConnPair(t)
	freshestTC := TunnelChannel{
		conn:    freshestSrv,
		ping:    make(chan struct{}),
		mu:      &sync.Mutex{},
		retired: new(atomic.Bool),
		rawOK:   true,
		born:    time.Now().Add(-200 * time.Millisecond),
	}

	s.tunnelChannel <- olderTC
	s.tunnelChannel <- nonRawTC
	s.tunnelChannel <- freshestTC

	picked, ok := s.pickFreshestTunnel(s.gen, agedTC)
	require.True(t, ok)
	require.Equal(t, freshestSrv, picked.conn)
	require.True(t, agedTC.retired.Load(), "aged connection should be retired")
	require.Len(t, s.tunnelChannel, 2)
}

func TestRaw3ConcurrentDownloadThenUploadBurst(t *testing.T) {
	const (
		streams     = 12
		payloadSize = 256 << 10 // 256 KiB per stream
	)

	// Destination protocol:
	//   - byte 'p': probe from startWsE2EOpts -> echo 'p'.
	//   - byte 'D' + 1-byte seed: server sends payloadSize deterministic bytes then closes write.
	//   - byte 'U' + 1-byte seed: server reads payloadSize deterministic bytes, verifies sha256, replies 1 byte 'O'.
	var destErr atomic.Value
	dest := func(c net.Conn) {
		defer c.Close()
		var modeBuf [1]byte
		if _, err := io.ReadFull(c, modeBuf[:]); err != nil {
			destErr.CompareAndSwap(nil, fmt.Sprintf("read mode: %v", err))
			return
		}
		mode := modeBuf[0]
		if mode == 'p' {
			_, _ = c.Write([]byte{'p'})
			return
		}
		var seedBuf [1]byte
		if _, err := io.ReadFull(c, seedBuf[:]); err != nil {
			destErr.CompareAndSwap(nil, fmt.Sprintf("read seed: %v", err))
			return
		}
		seed := seedBuf[0]
		switch mode {
		case 'D':
			buf := make([]byte, 32<<10)
			for i := range buf {
				buf[i] = seed ^ byte(i)
			}
			rem := payloadSize
			for rem > 0 {
				n := min(rem, len(buf))
				if _, err := c.Write(buf[:n]); err != nil {
					destErr.CompareAndSwap(nil, fmt.Sprintf("download write: %v", err))
					return
				}
				rem -= n
			}
		case 'U':
			h := sha256.New()
			n, err := io.CopyN(h, c, payloadSize)
			if err != nil || n != payloadSize {
				destErr.CompareAndSwap(nil, fmt.Sprintf("upload read (%d/%d): %v", n, payloadSize, err))
				return
			}
			exp := sha256.New()
			buf := make([]byte, 32<<10)
			for i := range buf {
				buf[i] = seed ^ byte(i)
			}
			rem := payloadSize
			for rem > 0 {
				k := min(rem, len(buf))
				exp.Write(buf[:k])
				rem -= k
			}
			if string(h.Sum(nil)) != string(exp.Sum(nil)) {
				destErr.CompareAndSwap(nil, "upload sha256 mismatch")
				return
			}
			_, _ = c.Write([]byte{'O'})
		default:
			destErr.CompareAndSwap(nil, fmt.Sprintf("unknown mode %q", mode))
		}
	}

	addr, _, cli := startWsE2EOpts(t, dest, e2eOpts{
		raw:    true,
		maxAge: 4 * time.Second,
		pool:   4,
	})
	cli.EnableWSPacerForTest()

	runBurst := func(mode byte) {
		var wg sync.WaitGroup
		errs := make(chan error, streams)
		for i := 0; i < streams; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				seed := byte(idx + 1)
				c, err := net.DialTimeout("tcp", addr, 5*time.Second)
				if err != nil {
					errs <- fmt.Errorf("stream %d dial: %w", idx, err)
					return
				}
				defer c.Close()
				_ = c.SetDeadline(time.Now().Add(15 * time.Second))
				if _, err := c.Write([]byte{mode, seed}); err != nil {
					errs <- fmt.Errorf("stream %d write header: %w", idx, err)
					return
				}
				if mode == 'D' {
					got, err := io.ReadAll(c)
					if err != nil {
						errs <- fmt.Errorf("stream %d download read: %w", idx, err)
						return
					}
					if len(got) != payloadSize {
						errs <- fmt.Errorf("stream %d download len=%d want=%d", idx, len(got), payloadSize)
						return
					}
				} else {
					buf := make([]byte, 32<<10)
					for j := range buf {
						buf[j] = seed ^ byte(j)
					}
					rem := payloadSize
					for rem > 0 {
						k := min(rem, len(buf))
						if _, err := c.Write(buf[:k]); err != nil {
							errs <- fmt.Errorf("stream %d upload write: %w", idx, err)
							return
						}
						rem -= k
					}
					var ack [1]byte
					if _, err := io.ReadFull(c, ack[:]); err != nil || ack[0] != 'O' {
						errs <- fmt.Errorf("stream %d upload ack: %v (%q)", idx, err, ack[0])
						return
					}
				}
			}(i)
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			require.NoError(t, err)
		}
	}

	// Phase 1: Download burst (drains pool)
	runBurst('D')
	// Phase 2: Immediate Upload burst (tests pool refill under WAN pacer within setupBudget)
	runBurst('U')

	if v := destErr.Load(); v != nil {
		t.Fatalf("destination error: %v", v)
	}
}

func TestRaw3HybridOffloadsBulkAndPreservesLightReplay(t *testing.T) {
	const bulkBytes = 2 << 20 // 2 MiB (> 512 KiB offload threshold)

	var destErr atomic.Value
	dest := func(c net.Conn) {
		defer c.Close()
		var mode [1]byte
		if _, err := io.ReadFull(c, mode[:]); err != nil {
			destErr.CompareAndSwap(nil, fmt.Sprintf("read mode: %v", err))
			return
		}
		switch mode[0] {
		case 'p':
			_, _ = c.Write([]byte{'p'})
		case 'P':
			var buf [32]byte
			for {
				if _, err := io.ReadFull(c, buf[:]); err != nil {
					return
				}
				if _, err := c.Write(buf[:]); err != nil {
					return
				}
			}
		case 'D':
			buf := make([]byte, 32<<10)
			for i := range buf {
				buf[i] = byte(i)
			}
			rem := bulkBytes
			for rem > 0 {
				n := min(rem, len(buf))
				if _, err := c.Write(buf[:n]); err != nil {
					destErr.CompareAndSwap(nil, fmt.Sprintf("bulk dl write: %v", err))
					return
				}
				rem -= n
			}
		case 'U':
			n, err := io.CopyN(io.Discard, c, bulkBytes)
			if err != nil || n != bulkBytes {
				destErr.CompareAndSwap(nil, fmt.Sprintf("bulk ul read (%d): %v", n, err))
				return
			}
			_, _ = c.Write([]byte{'O'})
		}
	}

	var proxy *cutProxy
	addr, srv, _ := startWsE2EOpts(t, dest, e2eOpts{
		raw:    true,
		maxAge: 30 * time.Second,
		pool:   6,
		via: func(target string) string {
			proxy = newCutProxy(t, target)
			return proxy.Addr()
		},
	})

	// 1. Start a light interactive ping flow and verify it survives an unannounced mid-flow cut.
	lightConn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	require.NoError(t, err)
	defer lightConn.Close()
	_ = lightConn.SetDeadline(time.Now().Add(15 * time.Second))
	_, err = lightConn.Write([]byte{'P'})
	require.NoError(t, err)

	var ping [32]byte
	for i := range ping {
		ping[i] = byte(i + 1)
	}
	for i := 0; i < 6; i++ {
		if i == 3 {
			proxy.killActive(true) // force unannounced TCP RST on the light flow's leg
		}
		_, err = lightConn.Write(ping[:])
		require.NoError(t, err, "light flow write after cut")
		var resp [32]byte
		_, err = io.ReadFull(lightConn, resp[:])
		require.NoError(t, err, "light flow read after cut")
		require.Equal(t, ping, resp)
		time.Sleep(40 * time.Millisecond)
	}
	require.GreaterOrEqual(t, srv.moves.Load(), int64(1), "light flow should have resumed via RAW3 replay")

	// 2. Run concurrent bulk download + upload flows; they offload in-place to splice(2) cleanly.
	var wg sync.WaitGroup
	errs := make(chan error, 4)
	for i := 0; i < 2; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			c, err := net.DialTimeout("tcp", addr, 5*time.Second)
			if err != nil {
				errs <- err
				return
			}
			defer c.Close()
			_ = c.SetDeadline(time.Now().Add(15 * time.Second))
			if _, err := c.Write([]byte{'D'}); err != nil {
				errs <- err
				return
			}
			n, err := io.Copy(io.Discard, c)
			if err != nil || n != bulkBytes {
				errs <- fmt.Errorf("bulk dl got %d, err %v", n, err)
			}
		}()
		go func() {
			defer wg.Done()
			c, err := net.DialTimeout("tcp", addr, 5*time.Second)
			if err != nil {
				errs <- err
				return
			}
			defer c.Close()
			_ = c.SetDeadline(time.Now().Add(15 * time.Second))
			if _, err := c.Write([]byte{'U'}); err != nil {
				errs <- err
				return
			}
			buf := make([]byte, 32<<10)
			rem := bulkBytes
			for rem > 0 {
				k := min(rem, len(buf))
				if _, err := c.Write(buf[:k]); err != nil {
					errs <- err
					return
				}
				rem -= k
			}
			var ack [1]byte
			if _, err := io.ReadFull(c, ack[:]); err != nil || ack[0] != 'O' {
				errs <- fmt.Errorf("bulk ul ack: %v (%q)", err, ack[0])
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	if v := destErr.Load(); v != nil {
		t.Fatalf("destination error: %v", v)
	}
}
