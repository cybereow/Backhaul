package network

import (
	"context"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	utls "github.com/refraction-networking/utls"
)

type healthTrackingConn struct {
	net.Conn
	closeOnce sync.Once
}

func (c *healthTrackingConn) UnderlyingConn() net.Conn { return c.Conn }
func (c *healthTrackingConn) NetConn() net.Conn        { return c.Conn }

func (c *healthTrackingConn) CloseWrite() error {
	if cw, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return cw.CloseWrite()
	}
	return c.Close()
}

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

type clientHelloFragmentConn struct {
	net.Conn
	done atomic.Bool
}

func (c *clientHelloFragmentConn) UnderlyingConn() net.Conn { return c.Conn }
func (c *clientHelloFragmentConn) NetConn() net.Conn        { return c.Conn }

func (c *clientHelloFragmentConn) Write(p []byte) (int, error) {
	// Fragment only the initial TLS Handshake record (0x16 0x03 ...) to split the
	// ClientHello SNI across small TCP segments for DPI resistance.
	if c.done.CompareAndSwap(false, true) && len(p) > 5 && p[0] == 0x16 && p[1] == 0x03 {
		total := 0
		chunk := min(len(p), 5)
		n, err := c.Conn.Write(p[:chunk])
		total += n
		if err != nil {
			return total, err
		}
		for off := chunk; off < len(p); {
			step := min(len(p)-off, 40)
			n, err := c.Conn.Write(p[off : off+step])
			total += n
			if err != nil {
				return total, err
			}
			off += step
		}
		return total, nil
	}
	return c.Conn.Write(p)
}

// UtlsDialTLS dials a TCP connection (with the same tuning knobs as TcpDialer)
// and performs the TLS handshake using uTLS with a Chrome ClientHello, so the
// outbound TLS fingerprint (JA3/JA4) blends in with real browser traffic
// instead of standing out as Go's crypto/tls default, which is a known DPI
// signal distinct from the CDN's usual traffic.
func UtlsDialTLS(ctx context.Context, dialAddr string, serverName string, insecureSkipVerify bool, nextProtos []string, timeout time.Duration, keepAlive time.Duration, nodelay bool, SO_RCVBUF int, SO_SNDBUF int, mss int) (net.Conn, error) {
	return UtlsDialTLSOpts(ctx, dialAddr, serverName, insecureSkipVerify, nextProtos, timeout, keepAlive, nodelay, SO_RCVBUF, SO_SNDBUF, mss, false)
}

// UtlsDialTLSOpts is UtlsDialTLS with optional ClientHello fragmentation for
// paths with SNI-inspecting DPI.
func UtlsDialTLSOpts(ctx context.Context, dialAddr string, serverName string, insecureSkipVerify bool, nextProtos []string, timeout time.Duration, keepAlive time.Duration, nodelay bool, SO_RCVBUF int, SO_SNDBUF int, mss int, fragmentHello bool) (net.Conn, error) {
	host, port, dialer, candidates, err := prepareDialCandidates(ctx, dialAddr, "", timeout, keepAlive, SO_RCVBUF, SO_SNDBUF, mss)
	if err != nil {
		return nil, err
	}
	isHostname := host != "" && net.ParseIP(host) == nil

	var overallDeadline time.Time
	if timeout > 0 {
		overallDeadline = time.Now().Add(timeout)
	}
	if d, ok := ctx.Deadline(); ok && (overallDeadline.IsZero() || d.Before(overallDeadline)) {
		overallDeadline = d
	}

	var lastErr error
	for i, cand := range candidates {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		tryCtx := ctx
		var cancel context.CancelFunc
		if !overallDeadline.IsZero() {
			rem := time.Until(overallDeadline)
			if rem <= 0 {
				if lastErr != nil {
					return nil, lastErr
				}
				return nil, context.DeadlineExceeded
			}
			left := len(candidates) - i
			perTry := rem / time.Duration(left)
			if left > 1 && perTry > 3*time.Second {
				perTry = 3 * time.Second
			}
			if perTry <= 0 {
				perTry = rem
			}
			tryCtx, cancel = context.WithTimeout(ctx, perTry)
		}

		rawConn, dialErr := dialer.DialContext(tryCtx, "tcp", net.JoinHostPort(cand.String(), port))
		if dialErr != nil {
			if cancel != nil {
				cancel()
			}
			if ctx.Err() == nil && (len(candidates) > 1 || isHostname) {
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

		// Build a fresh Chrome spec per attempt so per-handshake extension state
		// (including UtlsPreSharedKeyExtension) is never shared across dials.
		spec, specErr := utls.UTLSIdToSpec(utls.HelloChrome_Auto)
		if specErr != nil {
			if cancel != nil {
				cancel()
			}
			tcpConn.Close()
			return nil, fmt.Errorf("utls spec generation failed: %w", specErr)
		}
		hasPSK := false
		for _, ext := range spec.Extensions {
			if alpn, ok := ext.(*utls.ALPNExtension); ok {
				alpn.AlpnProtocols = nextProtos
			}
			if _, ok := ext.(utls.PreSharedKeyExtension); ok {
				hasPSK = true
			}
		}
		if !hasPSK {
			spec.Extensions = append(spec.Extensions, &utls.UtlsPreSharedKeyExtension{OmitEmptyPsk: true})
		}

		uConfig := &utls.Config{
			ServerName:                         serverName,
			InsecureSkipVerify:                 insecureSkipVerify,
			NextProtos:                         nextProtos,
			ClientSessionCache:                 sessionCache,
			OmitEmptyPsk:                       true,
			PreferSkipResumptionOnNilExtension: true,
		}

		var transportConn net.Conn = tcpConn
		if fragmentHello {
			transportConn = &clientHelloFragmentConn{Conn: tcpConn}
		}
		uConn := utls.UClient(transportConn, uConfig, utls.HelloCustom)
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
