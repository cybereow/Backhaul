package network

import (
	"net"
	"time"
)

// TuneUserConn gives an already-accepted user socket the same options a socket
// accepted on a mapped `ports` listener gets: the configured SO_RCVBUF/SO_SNDBUF
// (0 keeps autotuning), TCP_NODELAY and keep-alive. It is for sockets that arrive
// on a listener not built with ListenWithBuffers. A TLS conn is tuned through
// the socket under it; anything that is not TCP underneath is left untouched.
func TuneUserConn(conn net.Conn, rcvBuf, sndBuf int, nodelay bool, keepAlive time.Duration) {
	tuneConn(conn, rcvBuf, sndBuf, nodelay, keepAlive, false)
}

// TuneConnForce sets TCP_NODELAY and keep-alive like TuneUserConn, and applies
// rcvBuf/sndBuf only via SO_RCVBUFFORCE/SO_SNDBUFFORCE. When privileged
// CAP_NET_ADMIN is unavailable (e.g. unprivileged containers), Linux TCP
// autotuning is left intact instead of pinning to a clamped rmem_max/wmem_max.
func TuneConnForce(conn net.Conn, rcvBuf, sndBuf int, nodelay bool, keepAlive time.Duration) {
	tuneConn(conn, rcvBuf, sndBuf, nodelay, keepAlive, true)
}

func unwrapTuneTCPConn(conn net.Conn) (*net.TCPConn, bool) {
	for {
		switch w := conn.(type) {
		case interface{ NetConn() net.Conn }:
			conn = w.NetConn()
		case interface{ UnderlyingConn() net.Conn }:
			conn = w.UnderlyingConn()
		default:
			tcp, ok := conn.(*net.TCPConn)
			return tcp, ok
		}
	}
}

// ClampContainerSocket bounds both receive (TCP_WINDOW_CLAMP) and unsent send
// (TCP_NOTSENT_LOWAT) kernel buffers without disabling Linux TCP autotuning or
// requiring CAP_NET_ADMIN.
func ClampContainerSocket(conn net.Conn, rcvWindow, notSentLowat int) {
	if rcvWindow <= 0 && notSentLowat <= 0 {
		return
	}
	tcp, ok := unwrapTuneTCPConn(conn)
	if !ok {
		return
	}
	raw, err := tcp.SyscallConn()
	if err != nil {
		return
	}
	_ = raw.Control(func(fd uintptr) {
		if rcvWindow > 0 {
			_ = setWindowClamp(int(fd), rcvWindow)
		}
		if notSentLowat > 0 {
			_ = setNotSentLowat(int(fd), notSentLowat)
		}
	})
}

func tuneConn(conn net.Conn, rcvBuf, sndBuf int, nodelay bool, keepAlive time.Duration, forceOnly bool) {
	tcp, ok := unwrapTuneTCPConn(conn)
	if !ok {
		return
	}
	_ = tcp.SetNoDelay(nodelay)
	_ = tcp.SetKeepAlive(true)
	if keepAlive > 0 {
		_ = tcp.SetKeepAlivePeriod(keepAlive)
	}
	if rcvBuf <= 0 && sndBuf <= 0 {
		return
	}
	raw, err := tcp.SyscallConn()
	if err != nil {
		return
	}
	_ = raw.Control(func(fd uintptr) {
		if rcvBuf > 0 {
			if forceOnly {
				_ = setRecvBufForce(int(fd), rcvBuf)
			} else {
				_ = setRecvBuf(int(fd), rcvBuf)
			}
		}
		if sndBuf > 0 {
			if forceOnly {
				_ = setSendBufForce(int(fd), sndBuf)
			} else {
				_ = setSendBuf(int(fd), sndBuf)
			}
		}
	})
}
