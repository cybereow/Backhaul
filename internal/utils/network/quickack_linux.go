//go:build linux

package network

import (
	"net"
	"syscall"

	"golang.org/x/sys/unix"
)

func quickAckControl(fd uintptr) {
	_ = syscall.SetsockoptInt(int(fd), syscall.IPPROTO_TCP, syscall.TCP_QUICKACK, 1)
}

func unwrapTCPConn(conn net.Conn) (*net.TCPConn, bool) {
	for {
		w, ok := conn.(interface{ NetConn() net.Conn })
		if !ok {
			break
		}
		conn = w.NetConn()
	}
	tcp, ok := conn.(*net.TCPConn)
	return tcp, ok
}

// EnableQuickAck arms Linux TCP_QUICKACK on conn if it is TCP underneath.
func EnableQuickAck(conn net.Conn) {
	tcp, ok := unwrapTCPConn(conn)
	if !ok {
		return
	}
	raw, err := tcp.SyscallConn()
	if err != nil {
		return
	}
	_ = raw.Control(quickAckControl)
}

// QuickAckRawConn returns a zero-allocation callback that re-arms Linux
// TCP_QUICKACK on conn, or nil if conn is not TCP underneath.
func QuickAckRawConn(conn net.Conn) func() {
	tcp, ok := unwrapTCPConn(conn)
	if !ok {
		return nil
	}
	raw, err := tcp.SyscallConn()
	if err != nil {
		return nil
	}
	return func() {
		_ = raw.Control(quickAckControl)
	}
}

// SetNotSentLowat sets Linux TCP_NOTSENT_LOWAT on conn if it is TCP underneath.
func SetNotSentLowat(conn net.Conn, bytes int) {
	if bytes <= 0 {
		return
	}
	tcp, ok := unwrapTCPConn(conn)
	if !ok {
		return
	}
	raw, err := tcp.SyscallConn()
	if err != nil {
		return
	}
	_ = raw.Control(func(fd uintptr) {
		_ = unix.SetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_NOTSENT_LOWAT, bytes)
	})
}
