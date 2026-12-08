//go:build linux
// +build linux

package network

import "golang.org/x/sys/unix"

// setRecvBuf sets the socket receive buffer to size bytes.
//
// It prefers SO_RCVBUFFORCE, which sets the buffer WITHOUT clamping it to the
// net.core.rmem_max sysctl ceiling - but requires CAP_NET_ADMIN (i.e. running
// as root, as a tunnel typically does). A plain SO_RCVBUF is silently capped at
// rmem_max by the kernel, so on a default host a requested 32MB buffer collapses
// to a few MB, throttling a high-BDP (long-RTT, high-bandwidth) leg no matter
// how large the smux window above it is. When the process lacks the capability,
// SO_RCVBUFFORCE returns EPERM and we fall back to the clamped SO_RCVBUF so the
// buffer is still set as large as the host policy allows.
func setRecvBuf(fd int, size int) error {
	if err := unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_RCVBUFFORCE, size); err == nil {
		return nil
	}
	return unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_RCVBUF, size)
}

// setSendBuf is the send-side counterpart of setRecvBuf: SO_SNDBUFFORCE bypasses
// the net.core.wmem_max clamp when privileged, with a plain SO_SNDBUF fallback.
func setSendBuf(fd int, size int) error {
	if err := unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_SNDBUFFORCE, size); err == nil {
		return nil
	}
	return unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_SNDBUF, size)
}

// setRecvBufForce sets the receive buffer ONLY via SO_RCVBUFFORCE so an
// unprivileged container keeps Linux TCP receive-buffer autotuning instead of
// pinning to a clamped rmem_max value.
func setRecvBufForce(fd int, size int) error {
	return unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_RCVBUFFORCE, size)
}

// setSendBufForce sets the send buffer ONLY via SO_SNDBUFFORCE and does NOT fall
// back to a plain SO_SNDBUF when that fails. This is for a *derived default*
// (not an operator-requested size), where the plain fallback would do more harm
// than good: setting SO_SNDBUF at all pins the socket out of TCP send-buffer
// autotuning, and without CAP_NET_ADMIN it is additionally clamped to
// net.core.wmem_max - which, in the very unprivileged/containerized deployment
// this default targets, may be a low kernel default. Pinning a small buffer
// there would drop throughput below what autotuning (bounded by tcp_wmem[2])
// already delivers. So when the FORCE path is unavailable we leave the socket on
// autotuning untouched, and the returned error is treated as "left as-is", not a
// failure. An operator's explicit so_sndbuf still goes through setSendBuf, which
// keeps the clamped fallback because they asked for a fixed size.
func setSendBufForce(fd int, size int) error {
	return unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_SNDBUFFORCE, size)
}

// setWindowClamp caps the TCP advertised receive window via TCP_WINDOW_CLAMP.
// Unlike SO_RCVBUF, it works without CAP_NET_ADMIN (not clamped to rmem_max)
// and keeps Linux TCP autotuning active up to size bytes.
func setWindowClamp(fd int, size int) error {
	return unix.SetsockoptInt(fd, unix.IPPROTO_TCP, unix.TCP_WINDOW_CLAMP, size)
}

// setNotSentLowat bounds unsent bytes queued in the kernel send buffer via
// TCP_NOTSENT_LOWAT. Unlike SO_SNDBUF, it works without CAP_NET_ADMIN and
// keeps Linux TCP send-buffer autotuning active while preventing multi-MB
// unsent sk_buff buildup and bufferbloat.
func setNotSentLowat(fd int, size int) error {
	return unix.SetsockoptInt(fd, unix.IPPROTO_TCP, unix.TCP_NOTSENT_LOWAT, size)
}

func setRecvBufPlain(fd int, size int) error {
	return unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_RCVBUF, size)
}

func setSendBufPlain(fd int, size int) error {
	return unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_SNDBUF, size)
}
