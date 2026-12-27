package network

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gobwas/ws"
	"github.com/musix/backhaul/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestWebSocketDialer_Success(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "Bearer test-token", r.Header.Get("Authorization"))
		assert.Equal(t, "test-agent", r.Header.Get("User-Agent"))
		assert.Empty(t, r.Header.Get("X-User-Id"), "no custom id header: no browser sends one")
		assert.True(t, strings.HasPrefix(r.URL.Path, "/testpath/"))
		// Browser-shaped upgrade headers.
		assert.Equal(t, "http://"+r.Host, r.Header.Get("Origin"))
		assert.NotEmpty(t, r.Header.Get("Accept-Language"))
		assert.NotEmpty(t, r.Header.Get("Accept-Encoding"))
		assert.Equal(t, "no-cache", r.Header.Get("Cache-Control"))
		assert.Equal(t, "no-cache", r.Header.Get("Pragma"))

		_, _, _, err := ws.UpgradeHTTP(r, w)
		require.NoError(t, err)
	}))
	defer server.Close()

	addr := strings.TrimPrefix(server.URL, "http://")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	conn, err := WebSocketDialer(
		ctx,
		addr,
		"",
		"/testpath",
		5*time.Second,
		0,
		true,
		"test-token",
		"test-agent",
		config.WS,
		3,
		0, 0, 0, false,
	)

	require.NoError(t, err)
	require.NotNil(t, conn)
	conn.Close()
}

func TestWebSocketDialer_RetryThenSuccess(t *testing.T) {
	var attempts int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts++
		if attempts == 1 {
			// Fail the first attempt
			http.Error(w, "internal error", http.StatusInternalServerError)
			return
		}

		_, _, _, err := ws.UpgradeHTTP(r, w)
		require.NoError(t, err)
	}))
	defer server.Close()

	addr := strings.TrimPrefix(server.URL, "http://")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	start := time.Now()
	conn, err := WebSocketDialer(
		ctx,
		addr,
		"",
		"/testpath",
		5*time.Second,
		0,
		true,
		"test-token",
		"test-agent",
		config.WS,
		3,
		0, 0, 0, false,
	)

	require.NoError(t, err)
	require.NotNil(t, conn)

	duration := time.Since(start)
	// Should take at least 1 second due to the backoff for the first retry
	assert.GreaterOrEqual(t, duration, 1*time.Second)
	assert.Equal(t, 2, attempts)

	conn.Close()
}

func TestWebSocketDialer_Failure(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "internal error", http.StatusInternalServerError)
	}))
	defer server.Close()

	addr := strings.TrimPrefix(server.URL, "http://")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	conn, err := WebSocketDialer(
		ctx,
		addr,
		"",
		"/testpath",
		5*time.Second,
		0,
		true,
		"test-token",
		"test-agent",
		config.WS,
		1, // Only 1 retry attempt (no wait)
		0, 0, 0, false,
	)

	require.Error(t, err)
	require.Nil(t, conn)
	require.Contains(t, err.Error(), "websocket dial failed")
}

func TestWebSocketDialer_ContextCancellation(t *testing.T) {
	// A server that hangs, but we cancel the context immediately
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(2 * time.Second)
	}))
	defer server.Close()

	addr := strings.TrimPrefix(server.URL, "http://")

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // Cancel before even dialing

	conn, err := WebSocketDialer(
		ctx,
		addr,
		"",
		"/testpath",
		5*time.Second,
		0,
		true,
		"test-token",
		"test-agent",
		config.WS,
		3,
		0, 0, 0, false,
	)

	require.Error(t, err)
	require.Nil(t, conn)
	// Underlying context cancellation will cause a dial error and retry,
	// but context is checked in the loop select block or the dialer.
	// We just ensure it fails fast without waiting 3+ seconds.
}

// muxDial dials addr as a wsmux control/tunnel leg would, with the framing
// option when asked, and 3 attempts so a wrongly retried failure would show.
func muxDial(ctx context.Context, addr string, opts ...DialOption) (*WebSocketConn, error) {
	return WebSocketDialer(ctx, addr, "", "/testpath", 5*time.Second, 0, true, "test-token", "test-agent", config.WSMUX, 3, 0, 0, 0, false, opts...)
}

// TestWebSocketDialerMuxFraming covers the client side of the negotiation: the
// token is offered only on request, and a server that does not echo it is a hard,
// non-retried error that also closes the socket.
func TestWebSocketDialerMuxFraming(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	t.Run("plain dial offers no subprotocol", func(t *testing.T) {
		offered := make(chan []string, 1)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			offered <- r.Header.Values("Sec-WebSocket-Protocol")
			ws.UpgradeHTTP(r, w)
		}))
		defer server.Close()

		conn, err := muxDial(ctx, strings.TrimPrefix(server.URL, "http://"))
		require.NoError(t, err)
		defer conn.Close()
		assert.Empty(t, <-offered, "the legacy handshake must not carry Sec-WebSocket-Protocol")
	})

	t.Run("negotiated", func(t *testing.T) {
		offered := make(chan []string, 1)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			offered <- r.Header.Values("Sec-WebSocket-Protocol")
			nc, brw, hs, err := ws.HTTPUpgrader{Protocol: func(p string) bool { return p == MuxSubprotocol }}.Upgrade(r, w)
			if err != nil || hs.Protocol != MuxSubprotocol {
				return
			}
			defer nc.Close()
			s := NewWebSocketConn(nc, ws.StateServerSide, brw.Reader).Stream()
			io.Copy(s, s) // echo
		}))
		defer server.Close()

		conn, err := muxDial(ctx, strings.TrimPrefix(server.URL, "http://"), WithMuxFraming())
		require.NoError(t, err)
		defer conn.Close()
		assert.Equal(t, []string{MuxSubprotocol}, <-offered)

		s := conn.Stream()
		_ = s.SetDeadline(time.Now().Add(5 * time.Second))
		_, err = s.Write([]byte("through the framed leg"))
		require.NoError(t, err)
		got := make([]byte, len("through the framed leg"))
		_, err = io.ReadFull(s, got)
		require.NoError(t, err)
		assert.Equal(t, "through the framed leg", string(got))
	})

	for _, tc := range []struct {
		name    string
		upgrade func(w http.ResponseWriter, r *http.Request) (net.Conn, error)
	}{
		{"server does not echo the token", func(w http.ResponseWriter, r *http.Request) (net.Conn, error) {
			nc, _, _, err := ws.UpgradeHTTP(r, w)
			return nc, err
		}},
		{"server selects another subprotocol", func(w http.ResponseWriter, r *http.Request) (net.Conn, error) {
			nc, _, _, err := ws.HTTPUpgrader{Header: http.Header{"Sec-WebSocket-Protocol": {"backhaul-mux-v2"}}}.Upgrade(r, w)
			return nc, err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var attempts atomic.Int32
			closed := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				attempts.Add(1)
				nc, err := tc.upgrade(w, r)
				if err != nil {
					return
				}
				// The client must close the socket rather than talk raw smux on it.
				io.Copy(io.Discard, nc)
				nc.Close()
				close(closed)
			}))
			defer server.Close()

			conn, err := muxDial(ctx, strings.TrimPrefix(server.URL, "http://"), WithMuxFraming())
			require.Error(t, err)
			require.Nil(t, conn)
			assert.ErrorIs(t, err, ErrMuxFramingNotNegotiated)
			assert.Contains(t, err.Error(), "mux_ws_framing=false")
			assert.EqualValues(t, 1, attempts.Load(), "a framing mismatch must not be retried")
			select {
			case <-closed:
			case <-time.After(5 * time.Second):
				t.Fatal("the client left the socket open")
			}
		})
	}
}

func TestWebSocketDialerIPv6Edge(t *testing.T) {
	// Subtest 1: deterministic address construction — always runs, no network needed.
	t.Run("address_construction", func(t *testing.T) {
		// net.JoinHostPort must bracket bare IPv6 literals.
		assert.Equal(t, "[::1]:8080", net.JoinHostPort("::1", "8080"))
		assert.Equal(t, "[2001:db8::1]:443", net.JoinHostPort("2001:db8::1", "443"))
		// IPv6 with zone identifier must also be bracketed.
		assert.Equal(t, "[fe80::1%eth0]:9000", net.JoinHostPort("fe80::1%eth0", "9000"))
		// IPv4 and empty override are unaffected.
		assert.Equal(t, "127.0.0.1:8080", net.JoinHostPort("127.0.0.1", "8080"))
		assert.Equal(t, ":8080", net.JoinHostPort("", "8080"))

		// Confirm SplitHostPort round-trips for valid addresses.
		for _, tc := range []struct{ addr, wantHost, wantPort string }{
			{"[::1]:8080", "::1", "8080"},
			{"127.0.0.1:443", "127.0.0.1", "443"},
			{"hostname:9000", "hostname", "9000"},
		} {
			h, p, err := net.SplitHostPort(tc.addr)
			require.NoError(t, err, "addr=%s", tc.addr)
			assert.Equal(t, tc.wantHost, h)
			assert.Equal(t, tc.wantPort, p)
		}

		// Invalid original address must be rejected (no panic).
		_, _, err := net.SplitHostPort("not-an-addr")
		assert.Error(t, err, "bare hostname without port must be an error")
	})

	// Subtest 2: integration with an IPv6 loopback listener.
	t.Run("ipv6_loopback_integration", func(t *testing.T) {
		// Bind an IPv6-only listener to verify the skip condition.
		ln, err := net.Listen("tcp6", "[::1]:0")
		if err != nil {
			t.Skipf("IPv6 loopback not available on this host: %v", err)
		}
		ln.Close()

		// Build a WS server on IPv6 loopback that records the Host header.
		var capturedHost string
		mux := http.NewServeMux()
		mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
			capturedHost = r.Host
			_, _, _, wsErr := ws.UpgradeHTTP(r, w)
			if wsErr != nil {
				http.Error(w, wsErr.Error(), http.StatusBadRequest)
			}
		})

		srv := &http.Server{Handler: mux}
		ipv6ln, err := net.Listen("tcp6", "[::1]:0")
		require.NoError(t, err)
		defer ipv6ln.Close()

		go srv.Serve(ipv6ln) //nolint:errcheck
		defer srv.Close()

		// The socket address comes from the IPv6 listener; the "logical" addr
		// uses a numeric IPv4 form so it parses but routes via edgeIP override.
		_, portStr, err := net.SplitHostPort(ipv6ln.Addr().String())
		require.NoError(t, err)
		logicalAddr := net.JoinHostPort("127.0.0.1", portStr) // Host header / SNI
		edgeAddr := "::1"                                     // bare IPv6 — the bug target

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		conn, err := WebSocketDialer(
			ctx,
			logicalAddr,
			edgeAddr,
			"/testpath",
			5*time.Second,
			0,
			true,
			"test-token",
			"test-agent",
			config.WS,
			1,
			0, 0, 0, false,
		)
		require.NoError(t, err, "dial via bare IPv6 edge address must succeed")
		require.NotNil(t, conn)
		conn.Close()

		// HTTP Host header must reflect the logical hostname, not the edge IP.
		assert.Equal(t, logicalAddr, capturedHost)
	})
}

func TestDialUpgradeTimeoutError_PostTCPStall(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()

	accepted := make(chan net.Conn, 1)
	go func() {
		c, aErr := ln.Accept()
		if aErr == nil {
			// Read the HTTP upgrade request but never reply, simulating an Edge->Origin stall.
			buf := make([]byte, 2048)
			_, _ = c.Read(buf)
			accepted <- c
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, dialErr := WebSocketDialer(
		ctx,
		ln.Addr().String(),
		"",
		"/testpath",
		150*time.Millisecond,
		0,
		true,
		"test-token",
		"test-agent",
		config.WS,
		1,
		0, 0, 0, false,
	)
	require.Error(t, dialErr)
	var upgradeErr *DialUpgradeTimeoutError
	assert.ErrorAs(t, dialErr, &upgradeErr)
	assert.Equal(t, "127.0.0.1", upgradeErr.RemoteIP)

	select {
	case c := <-accepted:
		c.Close()
	case <-time.After(time.Second):
	}
}

func TestDialUpgradeTimeoutError_NotWrappedOnConnectRefused(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := ln.Addr().String()
	ln.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	_, dialErr := WebSocketDialer(
		ctx,
		addr,
		"",
		"/testpath",
		300*time.Millisecond,
		0,
		true,
		"test-token",
		"test-agent",
		config.WS,
		1,
		0, 0, 0, false,
	)
	require.Error(t, dialErr)
	var upgradeErr *DialUpgradeTimeoutError
	assert.False(t, errors.As(dialErr, &upgradeErr), "connection refused before TCP connect must not wrap in DialUpgradeTimeoutError")
}

func TestWebSocketDialer_CapturesRetryAfterOn429(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "45")
		http.Error(w, "slow down", http.StatusTooManyRequests)
	}))
	defer srv.Close()

	addr := strings.TrimPrefix(srv.URL, "http://")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := WebSocketDialer(
		ctx, addr, "", "/testpath", 2*time.Second, 0, true,
		"test-token", "test-agent", config.WS, 1, 0, 0, 0, false,
	)
	require.Error(t, err)
	var httpErr *DialHTTPError
	require.ErrorAs(t, err, &httpErr)
	assert.Equal(t, http.StatusTooManyRequests, httpErr.StatusCode)
	assert.Equal(t, 45*time.Second, httpErr.RetryAfter)
}

func TestTcpDialer_EmptyHostDestination(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()

	_, port, err := net.SplitHostPort(ln.Addr().String())
	require.NoError(t, err)

	accepted := make(chan net.Conn, 1)
	go func() {
		c, err := ln.Accept()
		if err == nil {
			accepted <- c
		}
	}()

	conn, err := TcpDialer(context.Background(), ":"+port, "", 2*time.Second, 0, true, 1, 0, 0, 0)
	require.NoError(t, err)
	conn.Close()

	select {
	case c := <-accepted:
		c.Close()
	case <-time.After(time.Second):
		t.Fatal("listener never accepted empty-host dial")
	}
}
