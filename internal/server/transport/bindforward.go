package transport

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/musix/backhaul/internal/utils/handlers"
)

// bindForwardPort returns the port of the server's bind_addr when it can serve as
// the implicit forwarding port: `ports` is empty and no decoy `fallback` was
// configured. ok is false when the operator listed ports (or a fallback) or
// bind_addr has no usable port, so behaviour is then unchanged.
//
// With this on, every request that reaches the tunnel's own port but is not
// tunnel traffic is carried through the tunnel to the same port on the client.
// A single port such as 443 can then be both the tunnel endpoint and a public
// service that lives behind the client.
func bindForwardPort(bindAddr string, ports []string, fallback string) (port int, ok bool) {
	if len(ports) > 0 || fallback != "" {
		return 0, false
	}
	_, p, err := net.SplitHostPort(bindAddr)
	if err != nil {
		return 0, false
	}
	n, err := strconv.Atoi(p)
	if err != nil || n < 1 || n > 65535 {
		return 0, false
	}
	return n, true
}

// pipeLocalConn is one end of an in-memory pipe that stands in for an accepted
// user socket, so it can ride the normal local-connection pipeline. That
// pipeline reads LocalAddr().(*net.TCPAddr) to label the flow, hence the
// explicit addresses.
type pipeLocalConn struct {
	net.Conn
	local, remote *net.TCPAddr
}

func (c *pipeLocalConn) LocalAddr() net.Addr  { return c.local }
func (c *pipeLocalConn) RemoteAddr() net.Addr { return c.remote }

// newBindForwardProxy builds the handler for non-tunnel requests on the bind
// port. The first request of a connection is replayed into an in-memory pipe
// whose far end is handed to enqueue as a local connection destined for the same
// port on the client; from then on the user's socket is spliced to that pipe as
// raw bytes. So the connection costs one tunnel stream, exactly like a mapped
// port, and keep-alive, pipelining and WebSocket upgrades all just flow through
// without a per-request HTTP hop. Every existing tunnel feature (pool, striping,
// resume) is reused as is. enqueue returns false when the connection could not be
// queued.
//
// The tunnel carries plain HTTP: with wss/wssmux the server has already
// terminated TLS, so the service behind the client sees decrypted traffic.
func newBindForwardProxy(port int, enqueue func(conn net.Conn, remoteAddr string) bool) http.Handler {
	remoteAddr := strconv.Itoa(port)

	dial := func() (net.Conn, error) {
		near, far := net.Pipe()
		lc := &pipeLocalConn{
			Conn:   far,
			local:  &net.TCPAddr{IP: net.IPv4zero, Port: port},
			remote: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0},
		}
		if !enqueue(lc, remoteAddr) {
			near.Close()
			far.Close()
			return nil, errors.New("tunnel is busy or not connected")
		}
		return near, nil
	}

	// Used only when the connection cannot be hijacked (HTTP/2): one request per
	// upstream pipe.
	target := &url.URL{Scheme: "http", Host: net.JoinHostPort("127.0.0.1", remoteAddr)}
	proxy := httputil.NewSingleHostReverseProxy(target)
	proxy.Transport = &http.Transport{
		DialContext:         func(context.Context, string, string) (net.Conn, error) { return dial() },
		MaxIdleConnsPerHost: 4,
		IdleConnTimeout:     30 * time.Second,
	}
	proxy.ErrorHandler = func(w http.ResponseWriter, _ *http.Request, _ error) {
		http.Error(w, "bad gateway", http.StatusBadGateway)
	}

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hj, ok := w.(http.Hijacker)
		if !ok {
			proxy.ServeHTTP(w, r)
			return
		}
		conn, brw, err := hj.Hijack()
		if err != nil {
			return
		}
		// Re-create the request head exactly as parsed, without touching the body:
		// the body (and anything pipelined behind it) is still raw bytes in the
		// server's read buffer and on the socket, so it streams through as is.
		// Reading it here (Request.Write) would buffer a whole upload in memory
		// before the first byte reached the tunnel.
		var pre bytes.Buffer
		fmt.Fprintf(&pre, "%s %s %s\r\nHost: %s\r\n", r.Method, r.RequestURI, r.Proto, r.Host)
		expectContinue := strings.EqualFold(r.Header.Get("Expect"), "100-continue")
		isUpgrade := r.Header.Get("Upgrade") != "" || headerHasToken(r.Header.Values("Connection"), "upgrade")
		hdr := r.Header
		if expectContinue || !isUpgrade {
			hdr = r.Header.Clone()
			if expectContinue {
				hdr.Del("Expect")
			}
			if !isUpgrade {
				// Prevent upstream reverse proxies (nginx/Traefik/Caddy) from
				// returning a hijacked socket to their keep-alive pool after
				// a non-upgrade request completes.
				hdr.Set("Connection", "close")
			}
		}
		_ = hdr.Write(&pre)
		for _, te := range r.TransferEncoding {
			fmt.Fprintf(&pre, "Transfer-Encoding: %s\r\n", te)
		}
		pre.WriteString("\r\n")
		if n := brw.Reader.Buffered(); n > 0 {
			rest, _ := brw.Reader.Peek(n)
			pre.Write(rest)
		}
		// The user's own socket goes into the tunnel, like one accepted on a
		// mapped port; only the replayed prefix is served ahead of it.
		if !enqueue(&prefixConn{Conn: conn, pre: &pre, closeNon101: isUpgrade}, remoteAddr) {
			_, _ = io.WriteString(conn, "HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
			conn.Close()
			return
		}
		// Answer "Expect: 100-continue" only after enqueue succeeded so a
		// rejected connection receives 502 instead of 100 followed by 502.
		if expectContinue {
			_, _ = io.WriteString(conn, "HTTP/1.1 100 Continue\r\n\r\n")
		}
	})
}

func headerHasToken(values []string, want string) bool {
	for _, v := range values {
		for _, tok := range strings.Split(v, ",") {
			if strings.EqualFold(strings.TrimSpace(tok), want) {
				return true
			}
		}
	}
	return false
}

// prefixConn serves pre first, then the connection itself. LocalAddr and
// RemoteAddr are the real socket's, so the flow is labelled with the bind port.
type prefixConn struct {
	net.Conn
	pre         *bytes.Buffer
	closeNon101 bool
	respMu      sync.Mutex
	respChecked bool
	respBuf     []byte
}

const maxPrefixRespHeaderBytes = 64 << 10

// rewriteNon101Headers enforces "Connection: close" on a single complete HTTP
// response header block (excluding the trailing "\r\n\r\n"), replacing any
// existing Connection header values (such as "keep-alive").
func rewriteNon101Headers(hdr []byte) []byte {
	lines := bytes.Split(hdr, []byte("\r\n"))
	if len(lines) == 0 {
		return hdr
	}
	var out bytes.Buffer
	out.Grow(len(hdr) + len("\r\nConnection: close"))
	out.Write(lines[0])
	for _, line := range lines[1:] {
		if colon := bytes.IndexByte(line, ':'); colon > 0 {
			name := bytes.TrimSpace(line[:colon])
			if bytes.EqualFold(name, []byte("connection")) {
				continue
			}
		}
		out.WriteString("\r\n")
		out.Write(line)
	}
	out.WriteString("\r\nConnection: close")
	return out.Bytes()
}

func parseHTTPStatusCode(statusLine []byte) (int, bool) {
	if !bytes.HasPrefix(statusLine, []byte("HTTP/")) {
		return 0, false
	}
	sp := bytes.IndexByte(statusLine, ' ')
	if sp < 0 {
		return 0, false
	}
	rest := bytes.TrimLeft(statusLine[sp+1:], " ")
	if len(rest) < 3 {
		return 0, false
	}
	code, err := strconv.Atoi(string(rest[:3]))
	if err != nil {
		return 0, false
	}
	return code, true
}

func writeAllConn(c net.Conn, b []byte) error {
	for len(b) > 0 {
		n, err := c.Write(b)
		if n > 0 {
			b = b[n:]
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// Write injects "Connection: close" on the final HTTP response of a rejected
// Upgrade (non-101) so an upstream reverse proxy cannot reuse the hijacked
// socket for subsequent requests (e.g. /pull/socket/tunnel). Handles headers
// split across writes, replaces existing "Connection: keep-alive", and skips
// 1xx interim responses (e.g. 103 Early Hints) to inspect the final response.
func (c *prefixConn) isRespChecked() bool {
	c.respMu.Lock()
	done := c.respChecked
	c.respMu.Unlock()
	return done
}

func (c *prefixConn) Write(p []byte) (int, error) {
	if !c.closeNon101 || c.isRespChecked() {
		return c.Conn.Write(p)
	}
	if len(p) == 0 {
		return 0, nil
	}
	c.respMu.Lock()
	if c.respChecked {
		c.respMu.Unlock()
		return c.Conn.Write(p)
	}
	c.respBuf = append(c.respBuf, p...)

	for !c.respChecked && len(c.respBuf) > 0 {
		// Wait until we can decide whether this is an HTTP response.
		if len(c.respBuf) < 5 {
			if bytes.HasPrefix([]byte("HTTP/"), c.respBuf) {
				c.respMu.Unlock()
				return len(p), nil
			}
			// Not an HTTP response: flush raw and stop inspecting.
			raw := c.respBuf
			c.respBuf = nil
			c.respChecked = true
			c.respMu.Unlock()
			if err := writeAllConn(c.Conn, raw); err != nil {
				return 0, err
			}
			return len(p), nil
		}
		if !bytes.HasPrefix(c.respBuf, []byte("HTTP/")) {
			raw := c.respBuf
			c.respBuf = nil
			c.respChecked = true
			c.respMu.Unlock()
			if err := writeAllConn(c.Conn, raw); err != nil {
				return 0, err
			}
			return len(p), nil
		}

		hdrEnd := bytes.Index(c.respBuf, []byte("\r\n\r\n"))
		if hdrEnd < 0 {
			if len(c.respBuf) > maxPrefixRespHeaderBytes {
				raw := c.respBuf
				c.respBuf = nil
				c.respChecked = true
				c.respMu.Unlock()
				if err := writeAllConn(c.Conn, raw); err != nil {
					return 0, err
				}
				return len(p), nil
			}
			c.respMu.Unlock()
			return len(p), nil
		}

		lineEnd := bytes.Index(c.respBuf[:hdrEnd], []byte("\r\n"))
		statusLine := c.respBuf[:hdrEnd]
		if lineEnd >= 0 {
			statusLine = c.respBuf[:lineEnd]
		}
		code, ok := parseHTTPStatusCode(statusLine)
		if !ok || code == http.StatusSwitchingProtocols {
			raw := c.respBuf
			c.respBuf = nil
			c.respChecked = true
			c.respMu.Unlock()
			if err := writeAllConn(c.Conn, raw); err != nil {
				return 0, err
			}
			return len(p), nil
		}

		// Interim 1xx (e.g. 100 Continue, 103 Early Hints): forward untouched
		// and continue inspecting the next response header block.
		if code >= 100 && code < 200 {
			blockEnd := hdrEnd + 4
			interim := c.respBuf[:blockEnd]
			rest := append([]byte(nil), c.respBuf[blockEnd:]...)
			c.respBuf = rest
			c.respMu.Unlock()
			if err := writeAllConn(c.Conn, interim); err != nil {
				return 0, err
			}
			c.respMu.Lock()
			continue
		}

		// Final non-101 response: enforce Connection: close and flush remainder.
		rewritten := rewriteNon101Headers(c.respBuf[:hdrEnd])
		tail := c.respBuf[hdrEnd:]
		out := make([]byte, 0, len(rewritten)+len(tail))
		out = append(out, rewritten...)
		out = append(out, tail...)
		c.respBuf = nil
		c.respChecked = true
		c.respMu.Unlock()
		if err := writeAllConn(c.Conn, out); err != nil {
			return 0, err
		}
		return len(p), nil
	}
	c.respMu.Unlock()
	return len(p), nil
}

// ReadFrom prevents Go's io.Copy from promoting *net.TCPConn.ReadFrom and
// bypassing Write before the first HTTP response of an Upgrade has been checked.
func (c *prefixConn) ReadFrom(r io.Reader) (int64, error) {
	if !c.closeNon101 || c.isRespChecked() {
		if handlers.SplicePipeUsable() {
			if rf, ok := c.Conn.(io.ReaderFrom); ok {
				return rf.ReadFrom(r)
			}
		}
		return handlers.PooledCopyNoSplice(c.Conn, r)
	}
	var total int64
	buf := make([]byte, 32<<10)
	for !c.isRespChecked() {
		n, rerr := r.Read(buf)
		if n > 0 {
			w, werr := c.Write(buf[:n])
			total += int64(w)
			if werr != nil {
				return total, werr
			}
		}
		if rerr != nil {
			if rerr == io.EOF {
				return total, nil
			}
			return total, rerr
		}
	}
	if handlers.SplicePipeUsable() {
		if rf, ok := c.Conn.(io.ReaderFrom); ok {
			n, err := rf.ReadFrom(r)
			return total + n, err
		}
	}
	n, err := handlers.PooledCopyNoSplice(c.Conn, r)
	return total + n, err
}

// CloseWrite and CloseRead keep the half-close a mapped port's socket has: the
// pumps send a clean FIN with CloseWrite so the peer can finish what it is still
// sending; without it they fall back to closing the whole connection, which cuts
// a proxied exchange short.
func (c *prefixConn) flushRespBuf() {
	c.respMu.Lock()
	var raw []byte
	if len(c.respBuf) > 0 {
		raw = c.respBuf
		c.respBuf = nil
		c.respChecked = true
	}
	c.respMu.Unlock()
	if len(raw) > 0 {
		_ = writeAllConn(c.Conn, raw)
	}
}

func (c *prefixConn) Close() error {
	c.flushRespBuf()
	return c.Conn.Close()
}

func (c *prefixConn) CloseWrite() error {
	c.flushRespBuf()
	if cw, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return cw.CloseWrite()
	}
	return c.Conn.Close()
}

func (c *prefixConn) CloseRead() error {
	if cr, ok := c.Conn.(interface{ CloseRead() error }); ok {
		return cr.CloseRead()
	}
	return nil
}

// TakePrefix hands out what is left of the prefix and the socket itself, for a
// raw flow that moves bytes with splice(2) (handlers.PrefixedConn). c is not to
// be read again afterwards.
func (c *prefixConn) TakePrefix() ([]byte, net.Conn) {
	var pre []byte
	if c.pre != nil && c.pre.Len() > 0 {
		pre = append(pre, c.pre.Bytes()...)
	}
	c.pre = nil
	return pre, c.Conn
}

// NetConn exposes the socket underneath, so socket tuning can reach it.
func (c *prefixConn) NetConn() net.Conn { return c.Conn }

func (c *prefixConn) Read(p []byte) (int, error) {
	if c.pre != nil && c.pre.Len() > 0 {
		return c.pre.Read(p)
	}
	c.pre = nil
	return c.Conn.Read(p)
}
