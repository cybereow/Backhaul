package transport

import (
	"crypto/rand"
	"crypto/sha256"
	"io"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func runSustainedBulkEchoE2E(t *testing.T, o e2eOpts) *WsTransport {
	t.Helper()
	echo := func(c net.Conn) {
		defer c.Close()
		_, _ = io.Copy(c, c)
	}
	addr, srv, _ := startWsE2EOpts(t, echo, o)

	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	require.NoError(t, err)
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(30 * time.Second))

	// Stream >= 1.2 MiB per 500ms window across 4 windows (> 1.5s) so sustained
	// bulk detection triggers reliably even on fast loopback.
	const winBytes = 1280 << 10
	const windows = 4
	total := winBytes * windows
	payload := make([]byte, total)
	_, _ = rand.Read(payload)
	wantSum := sha256.Sum256(payload)

	writeErr := make(chan error, 1)
	go func() {
		for w := 0; w < windows; w++ {
			off := w * winBytes
			if _, err := conn.Write(payload[off : off+winBytes]); err != nil {
				writeErr <- err
				return
			}
			time.Sleep(520 * time.Millisecond)
		}
		if tc, ok := conn.(*net.TCPConn); ok {
			_ = tc.CloseWrite()
		}
		writeErr <- nil
	}()

	got := make([]byte, total)
	_, err = io.ReadFull(conn, got)
	require.NoError(t, err)
	require.NoError(t, <-writeErr)
	require.Equal(t, wantSum, sha256.Sum256(got))
	return srv
}

func TestWSRawSpliceStripeE2E(t *testing.T) {
	srv := runSustainedBulkEchoE2E(t, e2eOpts{
		raw:             true,
		pool:            8,
		poolMax:         32,
		maxAge:          20 * time.Second,
		serverRawStripe: 3,
		clientRawStripe: 3,
	})
	require.GreaterOrEqual(t, srv.moves.Load(), int64(1), "expected sustained bulk flow to promote to splice stripe")
}

func TestWSRawSplitDirE2E(t *testing.T) {
	srv := runSustainedBulkEchoE2E(t, e2eOpts{
		raw:               true,
		pool:              8,
		poolMax:           32,
		maxAge:            20 * time.Second,
		serverRawSplitDir: true,
		clientRawSplitDir: true,
	})
	require.GreaterOrEqual(t, srv.moves.Load(), int64(1), "expected sustained bulk flow to promote to split-direction legs")
}

func TestWSRawSpliceStripeFallbackOnUnsupported(t *testing.T) {
	_ = runSustainedBulkEchoE2E(t, e2eOpts{
		raw:             true,
		pool:            8,
		poolMax:         32,
		maxAge:          20 * time.Second,
		serverRawStripe: 3,
		clientRawStripe: 0, // client refuses AttachSpliceStripe; server falls back cleanly
	})
}

func TestWSRawSpliceStripeDownloadOnlyE2E(t *testing.T) {
	const winBytes = 1280 << 10
	const windows = 4
	total := winBytes * windows
	payload := make([]byte, total)
	_, _ = rand.Read(payload)
	wantSum := sha256.Sum256(payload)

	// Destination only sends download data once triggered by a tiny 1-byte request
	// (mimicking an HTTP download / speedtest where server->user carries bulk).
	downloadSrc := func(c net.Conn) {
		defer c.Close()
		var req [1]byte
		if _, err := io.ReadFull(c, req[:]); err != nil {
			return
		}
		for w := 0; w < windows; w++ {
			off := w * winBytes
			if _, err := c.Write(payload[off : off+winBytes]); err != nil {
				return
			}
			time.Sleep(520 * time.Millisecond)
		}
		if tc, ok := c.(*net.TCPConn); ok {
			_ = tc.CloseWrite()
		}
	}

	addr, srv, _ := startWsE2EOpts(t, downloadSrc, e2eOpts{
		raw:             true,
		pool:            8,
		poolMax:         32,
		maxAge:          20 * time.Second,
		serverRawStripe: 3,
		clientRawStripe: 3,
	})

	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	require.NoError(t, err)
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(30 * time.Second))

	_, err = conn.Write([]byte("G"))
	require.NoError(t, err)

	got := make([]byte, total)
	_, err = io.ReadFull(conn, got)
	require.NoError(t, err)
	require.Equal(t, wantSum, sha256.Sum256(got))
	require.GreaterOrEqual(t, srv.moves.Load(), int64(1), "expected download-only sustained bulk flow to promote to splice stripe")
}

func TestWSRawHalfClosePreservesFullReply(t *testing.T) {
	for _, stripe := range []int{3, 0} {
		name := "split"
		if stripe >= 2 {
			name = "stripe"
		}
		t.Run(name, func(t *testing.T) {
			chunk := make([]byte, 1280<<10)
			_, _ = rand.Read(chunk)
			var wantHash = sha256.New()
			for i := 0; i < 4; i++ {
				wantHash.Write(chunk)
			}
			wantSum := wantHash.Sum(nil)

			addr, srv, _ := startWsE2EOpts(t, func(c net.Conn) {
				defer c.Close()
				req, _ := io.ReadAll(c)
				if string(req) == "p" {
					_, _ = c.Write(req)
					return
				}
				for i := 0; i < 4; i++ {
					if _, err := c.Write(chunk); err != nil {
						return
					}
					time.Sleep(520 * time.Millisecond)
				}
			}, e2eOpts{
				raw:               true,
				pool:              8,
				poolMax:           32,
				maxAge:            20 * time.Second,
				serverRawStripe:   stripe,
				clientRawStripe:   stripe,
				serverRawSplitDir: stripe == 0,
				clientRawSplitDir: stripe == 0,
			})

			conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
			require.NoError(t, err)
			defer conn.Close()
			_ = conn.SetDeadline(time.Now().Add(20 * time.Second))

			_, err = conn.Write([]byte("request"))
			require.NoError(t, err)
			require.NoError(t, conn.(*net.TCPConn).CloseWrite())

			gotHash := sha256.New()
			n, err := io.Copy(gotHash, conn)
			require.NoError(t, err)
			require.Equal(t, int64(4*len(chunk)), n)
			require.Equal(t, wantSum, gotHash.Sum(nil))
			require.GreaterOrEqual(t, srv.moves.Load(), int64(1), "expected half-closed flow to promote cleanly")
		})
	}
}
