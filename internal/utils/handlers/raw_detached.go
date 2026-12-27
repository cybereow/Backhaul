package handlers

import (
	"io"
	"net"
	"sync"
	"time"

	"github.com/musix/backhaul/internal/utils/network"
)

// DetachedRawConn wraps a detached raw tunnel net.Conn (with any read-ahead
// bytes from WebSocket upgrade/message framing), arms Linux TCP_QUICKACK on
// small reads, tracks unexpected connection death via DeadCh, and supports
// GracefulRelease on planned swaps so Linux does not emit a TCP RST while
// unread ACK records sit in SO_RCVBUF.
type DetachedRawConn struct {
	net.Conn
	tcp       *net.TCPConn
	left      []byte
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
	tcp, _ := conn.(*net.TCPConn)
	return &DetachedRawConn{
		Conn:     conn,
		tcp:      tcp,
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

// TakeLeft drains any unconsumed read-ahead bytes and returns them along with
// the underlying net.Conn so a caller can transition to in-kernel splice(2).
func (c *DetachedRawConn) TakeLeft() ([]byte, net.Conn) {
	left := c.left
	c.left = nil
	return left, c.Conn
}

// HasPendingLeft reports whether unread read-ahead bytes remain buffered.
func (c *DetachedRawConn) HasPendingLeft() bool {
	return len(c.left) > 0
}

// WriteRecord writes hdr followed by payload in a single writev(2) syscall
// when the underlying connection is a *net.TCPConn, avoiding a userspace copy.
func (c *DetachedRawConn) WriteRecord(hdr, payload []byte) (int, error) {
	if c.tcp != nil {
		bufs := net.Buffers{hdr, payload}
		n64, err := bufs.WriteTo(c.tcp)
		if err != nil && !isTimeout(err) {
			c.markDead()
		}
		return int(n64), err
	}
	total := len(hdr) + len(payload)
	if total <= hcHeaderLen+hcMaxData {
		bp := hcBufPool.Get().(*[]byte)
		buf := *bp
		copy(buf, hdr)
		copy(buf[len(hdr):], payload)
		n, err := c.Write(buf[:total])
		if err == nil {
			hcBufPool.Put(bp)
		}
		return n, err
	}
	buf := make([]byte, total)
	copy(buf, hdr)
	copy(buf[len(hdr):], payload)
	return c.Write(buf)
}

func (c *DetachedRawConn) Read(p []byte) (int, error) {
	if len(c.left) > 0 {
		n := copy(p, c.left)
		c.left = c.left[n:]
		return n, nil
	}
	n, err := c.Conn.Read(p)
	if len(p) > 64 && n > 0 && n <= 2048 && c.quickAck != nil {
		c.quickAck()
	}
	if err != nil && !isTimeout(err) {
		c.markDead()
	}
	return n, err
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
