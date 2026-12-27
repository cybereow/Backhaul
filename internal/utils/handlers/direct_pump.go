package handlers

import (
	"context"
	"errors"
	"net"
	"time"
)

// DirectPump is an optional interface implemented by a promoted tunnel
// (such as SpliceStripePump or SplitDirPump) that owns the raw app socket
// directly for zero-copy forwarding once both directions have switched to it.
type DirectPump interface {
	RunDirect(ctx context.Context, app net.Conn)
	Close() error
}

type directPumpConn struct {
	DirectPump
}

// AsDirectPumpConn wraps a DirectPump as a net.Conn so it can be returned from
// PumpSwapper.Promote's build callback.
func AsDirectPumpConn(dp DirectPump) net.Conn {
	return &directPumpConn{DirectPump: dp}
}

func (d *directPumpConn) Read([]byte) (int, error)         { return 0, errors.New("direct pump: read not supported") }
func (d *directPumpConn) Write([]byte) (int, error)        { return 0, errors.New("direct pump: write not supported") }
func (d *directPumpConn) LocalAddr() net.Addr              { return nil }
func (d *directPumpConn) RemoteAddr() net.Addr             { return nil }
func (d *directPumpConn) SetDeadline(time.Time) error      { return nil }
func (d *directPumpConn) SetReadDeadline(time.Time) error  { return nil }
func (d *directPumpConn) SetWriteDeadline(time.Time) error { return nil }

type pendingPrefixConn struct {
	net.Conn
	prefix []byte
}

func (c *pendingPrefixConn) Read(p []byte) (int, error) {
	if len(c.prefix) > 0 {
		n := copy(p, c.prefix)
		c.prefix = c.prefix[n:]
		return n, nil
	}
	return c.Conn.Read(p)
}

func (c *pendingPrefixConn) CloseWrite() error {
	if cw, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return cw.CloseWrite()
	}
	return c.Conn.Close()
}

func (c *pendingPrefixConn) CloseRead() error {
	if cr, ok := c.Conn.(interface{ CloseRead() error }); ok {
		return cr.CloseRead()
	}
	return nil
}

func (c *pendingPrefixConn) NetConn() net.Conn    { return c.Conn }
func (c *pendingPrefixConn) HasPendingLeft() bool { return len(c.prefix) > 0 }
