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
	_, port, dialer, candidates, err := prepareDialCandidates(ctx, dialAddr, "", timeout, keepAlive, SO_RCVBUF, SO_SNDBUF, mss)
	if err != nil {
		return nil, err
	}

	// Build the Chrome preset spec once and constrain ALPN to nextProtos.
	spec, err := utls.UTLSIdToSpec(utls.HelloChrome_Auto)
	if err != nil {
		return nil, fmt.Errorf("utls spec generation failed: %w", err)
	}
	for _, ext := range spec.Extensions {
		if alpn, ok := ext.(*utls.ALPNExtension); ok {
			alpn.AlpnProtocols = nextProtos
		}
	}

	var lastErr error
	for _, cand := range candidates {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		tryCtx := ctx
		var cancel context.CancelFunc
		if len(candidates) > 1 && timeout > 0 {
			perTry := min(timeout/time.Duration(len(candidates)), 3*time.Second)
			if perTry < 2*time.Second {
				perTry = min(timeout, 2*time.Second)
			}
			tryCtx, cancel = context.WithTimeout(ctx, perTry)
		}

		rawConn, dialErr := dialer.DialContext(tryCtx, "tcp", net.JoinHostPort(cand.String(), port))
		if dialErr != nil {
			if cancel != nil {
				cancel()
			}
			if ctx.Err() == nil && len(candidates) > 1 {
				defaultIPHealth.recordFailure(cand.String(), max(timeout, 15*time.Second), time.Now())
			}
			lastErr = dialErr
			continue
		}
		tcpConn, finishErr := finishTCPConn(rawConn, nodelay)
		if finishErr != nil {
			if cancel != nil {
				cancel()
			}
			lastErr = finishErr
			continue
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

		uConn := utls.UClient(tcpConn, uConfig, utls.HelloCustom)
		if err := uConn.ApplyPreset(&spec); err != nil {
			if cancel != nil {
				cancel()
			}
			tcpConn.Close()
			return nil, fmt.Errorf("utls preset application failed: %w", err)
		}
		hsErr := uConn.HandshakeContext(tryCtx)
		if cancel != nil {
			cancel()
		}
		if hsErr == nil {
			defaultIPHealth.recordSuccess(cand.String())
			return &healthTrackingConn{Conn: uConn}, nil
		}
		if ctx.Err() == nil {
			defaultIPHealth.recordFailure(cand.String(), max(timeout, 15*time.Second), time.Now())
		}
		tcpConn.Close()
		lastErr = fmt.Errorf("utls handshake failed: %w", hsErr)
	}
	return nil, lastErr
}
