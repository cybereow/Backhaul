package network

import (
	"context"
	"fmt"
	"net"
	"sync"
	"time"

	utls "github.com/refraction-networking/utls"
)

type healthTrackingConn struct {
	net.Conn
	closeOnce sync.Once
}

func (c *healthTrackingConn) UnderlyingConn() net.Conn { return c.Conn }
func (c *healthTrackingConn) NetConn() net.Conn        { return c.Conn }

func (c *healthTrackingConn) Close() error {
	c.closeOnce.Do(func() { RecordConnTCPHealth(c.Conn) })
	return c.Conn.Close()
}

// sessionCache is shared across every uTLS dial in the process so that
// reconnects and pool connections can resume a prior TLS session instead of
// always doing a full handshake. Real Chrome does the same for repeat
// connections to a host - a full handshake on every single reconnect is both
// slower and one more thing a DPI system watching handshake shape can key
// on. 128 entries comfortably covers one or a handful of remote hosts plus
// edge IP rotation.
var sessionCache = utls.NewLRUClientSessionCache(128)

// UtlsDialTLS dials a TCP connection (with the same tuning knobs as TcpDialer)
// and performs the TLS handshake using uTLS with a Chrome ClientHello, so the
// outbound TLS fingerprint (JA3/JA4) blends in with real browser traffic
// instead of standing out as Go's crypto/tls default, which is a known DPI
// signal distinct from the CDN's usual traffic.
func UtlsDialTLS(ctx context.Context, dialAddr string, serverName string, insecureSkipVerify bool, nextProtos []string, timeout time.Duration, keepAlive time.Duration, nodelay bool, SO_RCVBUF int, SO_SNDBUF int, mss int) (net.Conn, error) {
	rawConn, err := TcpDialer(ctx, dialAddr, "", timeout, keepAlive, nodelay, 1, SO_RCVBUF, SO_SNDBUF, mss)
	if err != nil {
		return nil, err
	}

	uConfig := &utls.Config{
		ServerName:         serverName,
		InsecureSkipVerify: insecureSkipVerify,
		NextProtos:         nextProtos,
		ClientSessionCache: sessionCache,
		// HelloChrome_Auto's canned spec doesn't carry a PSK/session-ticket
		// extension, so uTLS has nowhere to place resumption data even
		// though ClientSessionCache is set. Without this, uTLS panics
		// instead of just falling back to a full handshake - resumption
		// still kicks in on specs that do carry the extension.
		PreferSkipResumptionOnNilExtension: true,
	}

	// The Chrome preset's canned spec carries its own hardcoded ALPN
	// extension (real Chrome always offers ["h2", "http/1.1"]), which
	// overrides Config.NextProtos when the preset is applied as-is. wss/
	// wssmux ride gobwas/ws, which only understands HTTP/1.1 - if
	// the server picks "h2" off that hardcoded list, gobwas's plain
	// HTTP/1.1 Upgrade request lands on an HTTP/2 connection and fails.
	// Building the spec explicitly and overwriting its ALPN extension
	// keeps every other part of the Chrome fingerprint intact while
	// constraining negotiation to what the caller actually asked for. (This is
	// also what real Chrome does for a WebSocket: its ClientHello on a WebSocket
	// connection offers only http/1.1 - checked against Chromium 141 - so the
	// override is not a deviation from the browser for this use.)
	spec, err := utls.UTLSIdToSpec(utls.HelloChrome_Auto)
	if err != nil {
		rawConn.Close()
		return nil, fmt.Errorf("utls spec generation failed: %w", err)
	}
	for _, ext := range spec.Extensions {
		if alpn, ok := ext.(*utls.ALPNExtension); ok {
			alpn.AlpnProtocols = nextProtos
		}
	}

	uConn := utls.UClient(rawConn, uConfig, utls.HelloCustom)
	if err := uConn.ApplyPreset(&spec); err != nil {
		rawConn.Close()
		return nil, fmt.Errorf("utls preset application failed: %w", err)
	}
	hctx := ctx
	var hcancel context.CancelFunc
	if timeout > 0 {
		hctx, hcancel = context.WithTimeout(ctx, timeout)
		defer hcancel()
	}
	if err := uConn.HandshakeContext(hctx); err != nil {
		if ctx.Err() == nil && rawConn.RemoteAddr() != nil {
			cooldownBase := max(timeout*4, 60*time.Second)
			RecordIPFailure(rawConn.RemoteAddr().String(), cooldownBase)
		}
		rawConn.Close()
		return nil, fmt.Errorf("utls handshake failed: %w", err)
	}

	return &healthTrackingConn{Conn: uConn}, nil
}
