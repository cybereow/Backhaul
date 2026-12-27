package network

import (
	"bufio"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/textproto"
	"strconv"
	"strings"
	"time"

	"github.com/gobwas/ws"
	"github.com/musix/backhaul/config"
)

// DialHTTPError wraps a non-101 HTTP upgrade rejection with its status code
// and any Retry-After duration returned by the server/CDN.
type DialHTTPError struct {
	StatusCode int
	RetryAfter time.Duration
	Err        error
}

func (e *DialHTTPError) Error() string { return e.Err.Error() }
func (e *DialHTTPError) Unwrap() error { return e.Err }

// DialUpgradeTimeoutError marks a timeout that occurred after TCP (and TLS
// for wss/wssmux) already connected, while waiting for the HTTP 101 upgrade
// response. It preserves the underlying error message and unwraps to it.
type DialUpgradeTimeoutError struct {
	RemoteIP string
	Err      error
}

func (e *DialUpgradeTimeoutError) Error() string { return e.Err.Error() }
func (e *DialUpgradeTimeoutError) Unwrap() error { return e.Err }

func isDialTimeoutErr(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

func isTrackableEdgeIP(ip string) bool {
	parsed := net.ParseIP(ip)
	return parsed != nil && !parsed.IsLoopback()
}

func parseRetryAfter(val string) time.Duration {
	val = strings.TrimSpace(val)
	if val == "" {
		return 0
	}
	if secs, err := strconv.Atoi(val); err == nil && secs > 0 {
		return time.Duration(secs) * time.Second
	}
	if t, err := http.ParseTime(val); err == nil {
		if d := time.Until(t); d > 0 {
			return d
		}
	}
	return 0
}

// ErrMuxFramingNotNegotiated is returned by a dial that asked for standards
// framed mux (WithMuxFraming) when the server did not confirm the
// MuxSubprotocol. There is no fallback to raw mode: the caller must surface it.
var ErrMuxFramingNotNegotiated = errors.New("server did not confirm the " + MuxSubprotocol + " websocket subprotocol: upgrade the server, or set mux_ws_framing=false on both ends")

// CapHeader carries a comma-separated list of capability tokens a wsmux/wssmux
// client offers on every upgrade request; CapHalfCloseV1 announces support for
// the FlowPlainHC half-close envelope (plan 024). It is separate from the
// Sec-WebSocket-Protocol token above and touches no frame or smux version.
const (
	CapHeader      = "X-Backhaul-Cap"
	CapHalfCloseV1 = "halfclose-v1"
)

// OffersCapability reports whether an upgrade request lists the exact capability
// token. Unknown tokens are ignored; a near miss counts as absent.
func OffersCapability(h http.Header, token string) bool {
	for _, v := range h.Values(CapHeader) {
		for _, tok := range strings.Split(v, ",") {
			if strings.TrimSpace(tok) == token {
				return true
			}
		}
	}
	return false
}

// DialOption tunes one WebSocketDialer call. The default (no options) is the
// plain ws/wss handshake, byte for byte.
type DialOption func(*dialOptions)

type dialOptions struct{ muxFraming, offerHalfClose, stealth, tlsFragment bool }

// WithMuxFraming offers MuxSubprotocol in the upgrade request and requires the
// server to echo it; otherwise the dial fails with ErrMuxFramingNotNegotiated.
// Only the wsmux/wssmux endpoints use it.
func WithMuxFraming() DialOption { return func(o *dialOptions) { o.muxFraming = true } }

// WithStealthHandshake replaces the project-named handshake strings (the
// backhaul-mux-v1 subprotocol and the X-Backhaul-Cap header) with values derived
// from the auth token; see stealth.go. The server accepts both forms.
func WithStealthHandshake() DialOption { return func(o *dialOptions) { o.stealth = true } }

// WithHalfCloseOffer adds the CapHeader: CapHalfCloseV1 capability offer to the
// upgrade request. It is independent of WithMuxFraming (the subprotocol): each
// is checked, and can be rejected, on its own. Only wsmux/wssmux clients use it.
func WithHalfCloseOffer() DialOption { return func(o *dialOptions) { o.offerHalfClose = true } }

// WithTLSFragment fragments the initial TLS ClientHello record across small TCP
// segments for paths with SNI-inspecting DPI.
func WithTLSFragment() DialOption { return func(o *dialOptions) { o.tlsFragment = true } }

func WebSocketDialer(ctx context.Context, addr string, edgeIP string, path string, timeout time.Duration, keepalive time.Duration, nodelay bool, token string, userAgent string, mode config.TransportType, retry int, SO_RCVBUF int, SO_SNDBUF int, mss int, tlsVerify bool, opts ...DialOption) (*WebSocketConn, error) {
	var tunnelWSConn *WebSocketConn
	var err error

	var o dialOptions
	for _, opt := range opts {
		opt(&o)
	}

	retries := retry           // Number of retries
	backoff := 1 * time.Second // Initial backoff duration

	for i := 0; i < retries; i++ {
		// Attempt to dial the WebSocket
		tunnelWSConn, err = attemptDialWebSocket(ctx, addr, edgeIP, path, timeout, keepalive, nodelay, token, userAgent, mode, SO_RCVBUF, SO_SNDBUF, mss, tlsVerify, o.muxFraming, o.offerHalfClose, o.stealth, o.tlsFragment)
		if err == nil {
			// If successful, return the connection
			return tunnelWSConn, nil
		}

		// A server that will not speak the framing is a configuration mismatch,
		// not a transient failure: retrying with backoff would only hide it.
		if errors.Is(err, ErrMuxFramingNotNegotiated) {
			return nil, err
		}

		// If this is the last retry, return the error
		if i == retries-1 {
			break
		}

		// Wait before retrying, but abandon the wait if the transport is
		// already shutting down. An unconditional Sleep here held a restart for
		// up to 1+2=3 seconds per in-flight dial (longer with a higher retry
		// count), and every pool connection dialing at once meant a restart
		// waited on all of them.
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(backoff):
		}
		backoff *= 2 // Exponential backoff (double the wait time after each failure)
	}

	return nil, err
}

func attemptDialWebSocket(ctx context.Context, addr string, edgeIP string, path string, timeout time.Duration, keepalive time.Duration, nodelay bool, token string, userAgent string, mode config.TransportType, SO_RCVBUF int, SO_SNDBUF int, mss int, tlsVerify bool, muxFraming bool, offerHalfClose bool, stealth bool, tlsFragment bool) (*WebSocketConn, error) {
	// Generate a random X-user-id
	n, err := rand.Int(rand.Reader, big.NewInt(1<<31))
	if err != nil {
		return nil, fmt.Errorf("failed to generate random user ID: %w", err)
	}
	randomUserID := int32(n.Int64())

	// Authorization plus the headers a browser's WebSocket upgrade carries. No
	// custom X-User-Id: no browser sends one, and the random id already rides in
	// the tunnel path below.
	headers := http.Header{}
	headers.Add("Authorization", fmt.Sprintf("Bearer %v", token))
	headers.Add("User-Agent", userAgent)
	headers.Add("Origin", originFor(mode, addr))
	headers.Add("Accept-Language", "en-US,en;q=0.9")
	headers.Add("Accept-Encoding", "gzip, deflate, br, zstd")
	headers.Add("Cache-Control", "no-cache")
	headers.Add("Pragma", "no-cache")
	if offerHalfClose {
		if stealth {
			v, err := stealthCapValue(token)
			if err != nil {
				return nil, fmt.Errorf("failed to generate capability value: %w", err)
			}
			headers.Add(stealthCapHeader, v)
		} else {
			headers.Add(CapHeader, CapHalfCloseV1)
		}
	}

	var wsURL string
	dialer := ws.Dialer{Header: ws.HandshakeHeaderHTTP(http.Header{})}

	// Handle edgeIP assignment
	if edgeIP != "" {
		_, port, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, fmt.Errorf("invalid address format, failed to parse: %w", err)
		}

		// ponytail: JoinHostPort brackets IPv6 bare literals; Sprintf("%s:%s") would not.
		edgeIP = net.JoinHostPort(edgeIP, port)
	} else {
		edgeIP = addr
	}

	// path generation; only the tunnel endpoint gets a random suffix, the
	// control channel path is used as-is (with or without a custom base path)
	if !strings.HasSuffix(path, "/channel") {
		path = fmt.Sprintf("%s/%s", path, strconv.Itoa(int(randomUserID)))
	}

	upgradeTimeout := timeout
	if upgradeTimeout <= 0 {
		upgradeTimeout = 15 * time.Second
	}

	var dialedIP string
	var netConnected bool

	switch mode {
	case config.WS, config.WSMUX:
		wsURL = fmt.Sprintf("ws://%s%s", addr, path)

		dialer = ws.Dialer{
			Header:  ws.HandshakeHeaderHTTP(headers),
			Timeout: upgradeTimeout,
			NetDial: func(ctx context.Context, _, addr string) (net.Conn, error) {
				conn, err := TcpDialer(ctx, edgeIP, "", timeout, keepalive, nodelay, 1, SO_RCVBUF, SO_SNDBUF, mss)
				if err != nil {
					return nil, err
				}
				netConnected = true
				if ra := conn.RemoteAddr(); ra != nil {
					if h, _, splitErr := net.SplitHostPort(ra.String()); splitErr == nil {
						dialedIP = h
					}
				}
				return &orderedUpgradeConn{Conn: conn}, nil
			},
		}
	case config.WSS, config.WSSMUX:
		wsURL = fmt.Sprintf("ws://%s%s", addr, path) // gobwas will double-wrap if wss:// is used

		sniHost, _, err := net.SplitHostPort(addr)
		if err != nil {
			sniHost = addr
		}

		dialer = ws.Dialer{
			Header:  ws.HandshakeHeaderHTTP(headers),
			Timeout: upgradeTimeout,
			NetDial: func(ctx context.Context, _, _ string) (net.Conn, error) {
				// insecureSkipVerify is the inverse of tls_verify. Verification
				// is ON by default: the server must present a valid certificate
				// and matching hostname. tls_verify=false disables this, allowing
				// self-signed certs at the cost of exposing the token to an
				// on-path MITM. This is standard certificate-chain/hostname
				// verification, not certificate pinning.
				conn, err := UtlsDialTLSOpts(ctx, edgeIP, sniHost, !tlsVerify, []string{"http/1.1"}, timeout, keepalive, nodelay, SO_RCVBUF, SO_SNDBUF, mss, tlsFragment)
				if err != nil {
					return nil, err
				}
				netConnected = true
				if ra := conn.RemoteAddr(); ra != nil {
					if h, _, splitErr := net.SplitHostPort(ra.String()); splitErr == nil {
						dialedIP = h
					}
				}
				return &orderedUpgradeConn{Conn: conn}, nil
			},
		}
	}

	muxProto := MuxSubprotocol
	if stealth {
		muxProto = StealthMuxSubprotocol(token)
	}
	if muxFraming {
		dialer.Protocols = []string{muxProto}
	}

	var retryAfter time.Duration
	dialer.OnHeader = func(key, value []byte) error {
		if strings.EqualFold(string(key), "Retry-After") {
			if d := parseRetryAfter(string(value)); d > 0 {
				retryAfter = d
			}
		}
		return nil
	}
	// gobwas/ws invokes OnStatusError (not OnHeader) on non-101 responses such
	// as 429/503, so parse bounded MIME headers here to capture Retry-After.
	dialer.OnStatusError = func(_ int, _ []byte, resp io.Reader) {
		if resp == nil {
			return
		}
		tp := textproto.NewReader(bufio.NewReader(io.LimitReader(resp, 16<<10)))
		if _, err := tp.ReadLine(); err != nil {
			return
		}
		hdr, err := tp.ReadMIMEHeader()
		if err != nil && len(hdr) == 0 {
			return
		}
		if v := hdr.Get("Retry-After"); v != "" {
			if d := parseRetryAfter(v); d > 0 {
				retryAfter = d
			}
		}
	}

	// Dial to the WebSocket server
	conn, br, hs, err := dialer.Dial(ctx, wsURL)
	if err != nil {
		if muxFraming && errors.Is(err, ws.ErrHandshakeBadSubProtocol) {
			// The server selected some other subprotocol than the one offered.
			err = ErrMuxFramingNotNegotiated
		} else {
			var se ws.StatusError
			if errors.As(err, &se) {
				err = &DialHTTPError{StatusCode: int(se), RetryAfter: retryAfter, Err: err}
			}
		}
		if ctx.Err() == nil && isTrackableEdgeIP(dialedIP) {
			var httpErr *DialHTTPError
			if errors.As(err, &httpErr) && (httpErr.StatusCode == http.StatusTooManyRequests ||
				httpErr.StatusCode == http.StatusBadGateway ||
				httpErr.StatusCode == http.StatusServiceUnavailable ||
				httpErr.StatusCode == http.StatusGatewayTimeout) {
				cd := max(httpErr.RetryAfter, upgradeTimeout*2)
				if httpErr.StatusCode == http.StatusTooManyRequests {
					cd = max(cd, upgradeTimeout*4)
				}
				defaultIPHealth.recordFailure(dialedIP, cd, time.Now())
			} else if netConnected && isDialTimeoutErr(err) {
				defaultIPHealth.recordFailure(dialedIP, upgradeTimeout*2, time.Now())
			}
		}
		if netConnected && ctx.Err() == nil && isDialTimeoutErr(err) {
			err = &DialUpgradeTimeoutError{RemoteIP: dialedIP, Err: err}
		}
		return nil, fmt.Errorf("websocket dial failed: %w", err)
	}
	if muxFraming && hs.Protocol != muxProto {
		// The upgrade succeeded but the server (an old build, or one running
		// legacy raw mode) did not echo the token. Its post-upgrade bytes would
		// be raw smux, so proceeding would corrupt the stream: fail loudly.
		conn.Close()
		return nil, fmt.Errorf("websocket dial failed: %w", ErrMuxFramingNotNegotiated)
	}
	if isTrackableEdgeIP(dialedIP) {
		defaultIPHealth.recordSuccess(dialedIP)
	}
	return NewWebSocketConn(conn, ws.StateClientSide, br), nil
}

// originFor is the Origin a browser page served from addr would send: the page
// scheme (http for ws, https for wss) and the host, with the port only when it
// is not the scheme's default.
func originFor(mode config.TransportType, addr string) string {
	scheme, defPort := "http", "80"
	if mode == config.WSS || mode == config.WSSMUX {
		scheme, defPort = "https", "443"
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return scheme + "://" + addr
	}
	if strings.Contains(host, ":") {
		host = "[" + host + "]"
	}
	if port == defPort {
		return scheme + "://" + host
	}
	return scheme + "://" + host + ":" + port
}
