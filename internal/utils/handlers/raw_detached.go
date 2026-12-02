package handlers

import (
	"io"
	"net"
	"sync"
	"time"

	"github.com/musix/backhaul/internal/utils/network"
)

const (
	rawReadAheadSize = 4 * 1024
	rawNotSentLowat  = 128 * 1024
)

// DetachedRawConn wraps a detached raw tunnel net.Conn (with any read-ahead
// bytes from WebSocket upgrade/message framing), coalesces small header/control
// reads via a 4 KiB read-ahead buffer, arms Linux TCP_QUICKACK on small reads,
// caps unsent kernel buffering via TCP_NOTSENT_LOWAT, tracks unexpected
// connection death via DeadCh, and supports GracefulRelease on planned swaps.
type DetachedRawConn struct {
	net.Conn
	left      []byte
	rbuf      []byte
	rstart    int
	rend      int
	rerr      error
	onClose   func()
	deadCh    chan struct{}
	deadOnce  sync.Once
	closeOnce sync.Once
	quickAck  func()
}

// NewDetachedRawConn wraps a detached raw socket. If len(left) > 0, it copies
// the slice so the caller's WebSocket reader buffer is not pinned.
func NewDetachedRawConn(conn net.Conn, left []byte, onClose func()) *DetachedRawConn {
	var copied []byte
	if len(left) > 0 {
		copied = make([]byte, len(left))
		copy(copied, left)
	}
	network.EnableQuickAck(conn)
	network.SetNotSentLowat(conn, rawNotSentLowat)
	return &DetachedRawConn{
		Conn:     conn,
		left:     copied,
		onClose:  onClose,
		deadCh:   make(chan struct{}),
		quickAck: network.QuickAckRawConn(conn),
	}
}

func (c *DetachedRawConn) markDead() {
	c.deadOnce.Do(func() {
		close(c.deadCh)
	})
}

// DeadCh is closed when the underlying connection fails or is closed.
func (c *DetachedRawConn) DeadCh() <-chan struct{} {
	return c.deadCh
}

// NetConn returns the underlying net.Conn.
func (c *DetachedRawConn) NetConn() net.Conn {
	return c.Conn
}

func (c *DetachedRawConn) Read(p []byte) (int, error) {
	if len(c.left) > 0 {
		n := copy(p, c.left)
		c.left = c.left[n:]
		return n, nil
	}
	if c.rstart < c.rend {
		n := copy(p, c.rbuf[c.rstart:c.rend])
		c.rstart += n
		return n, nil
	}
	if c.rerr != nil {
		err := c.rerr
		c.rerr = nil
		return 0, err
	}
	if len(p) >= rawReadAheadSize {
		n, err := c.Conn.Read(p)
		if n > 0 && n <= 2048 && c.quickAck != nil {
			c.quickAck()
		}
		if err != nil && !isTimeout(err) {
			c.markDead()
		}
		return n, err
	}
	if c.rbuf == nil {
		c.rbuf = make([]byte, rawReadAheadSize)
	}
	n, err := c.Conn.Read(c.rbuf)
	if n > 0 && n <= 2048 && c.quickAck != nil {
		c.quickAck()
	}
	if err != nil && !isTimeout(err) {
		c.markDead()
	}
	if n == 0 {
		return 0, err
	}
	copied := copy(p, c.rbuf[:n])
	if copied < n {
		c.rstart = copied
		c.rend = n
		if err != nil && !isTimeout(err) {
			c.rerr = err
		}
		return copied, nil
	}
	return copied, err
}

func (c *DetachedRawConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	if err != nil && !isTimeout(err) {
		c.markDead()
	}
	return n, err
}

// CloseWrite half-closes the write side if the underlying connection supports it.
func (c *DetachedRawConn) CloseWrite() error {
	if cw, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return cw.CloseWrite()
	}
	return nil
}

// Close marks the connection dead, closes the underlying socket once, and runs
// onClose once.
func (c *DetachedRawConn) Close() error {
	c.markDead()
	var err error
	c.closeOnce.Do(func() {
		err = c.Conn.Close()
		if c.onClose != nil {
			c.onClose()
		}
	})
	return err
}

// GracefulRelease cleanly half-closes and drains a swapped-off raw connection
// so Linux does not send a TCP RST when unread bytes remain in SO_RCVBUF.
func (c *DetachedRawConn) GracefulRelease(abortCh <-chan struct{}) {
	_ = c.Conn.SetDeadline(time.Now().Add(5 * time.Second))
	_ = c.CloseWrite()
	stop := make(chan struct{})
	go func() {
		select {
		case <-abortCh:
			_ = c.Close()
		case <-stop:
		}
	}()
	_, _ = io.Copy(io.Discard, c.Conn)
	close(stop)
	_ = c.Close()
}
