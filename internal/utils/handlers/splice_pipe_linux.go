//go:build linux

package handlers

import (
	"errors"
	"io"
	"net"
	"os"
	"sync"

	"github.com/musix/backhaul/internal/utils/proclimits"
	"golang.org/x/sys/unix"
)

var errSpliceUnsupported = errors.New("splice pipe: unsupported on this socket")

// splicePipe owns a non-blocking Linux kernel pipe used to stage zero-copy
// chunks between two *net.TCPConn sockets without copying payload bytes into
// Go user-space.
type splicePipe struct {
	rfd       int
	wfd       int
	capBytes  int
	closeOnce sync.Once
}

// dynamicPipeCapacity derives a safe pipe size from the host kernel's
// pipe-max-size and any container cgroup memory limit so each stripe leg stays
// well within kernel pipe-user-pages-soft and container RAM.
func dynamicPipeCapacity(requested int) int {
	capBytes := kernelPipeMaxSize()
	if capBytes <= 0 {
		capBytes = os.Getpagesize() * 16
	}
	if requested > 0 && requested < capBytes {
		capBytes = requested
	}
	if mem := proclimits.Read().Memory; mem > 0 {
		// Keep a single stripe pipe <= 1% of container memory, floored at 64 KiB.
		memCap := int(mem / 100)
		floor := os.Getpagesize() * 16
		if memCap < floor {
			memCap = floor
		}
		if memCap < capBytes {
			capBytes = memCap
		}
	}
	const maxChunkCap = 512 << 10
	if capBytes > maxChunkCap {
		capBytes = maxChunkCap
	}
	page := os.Getpagesize()
	if page > 0 && capBytes > page {
		capBytes = (capBytes / page) * page
	}
	return capBytes
}

// DynamicStripeChunkCap returns the dynamically derived default chunk/pipe
// capacity for splice stripe legs on this host.
func DynamicStripeChunkCap() int {
	return dynamicPipeCapacity(0)
}

func newSplicePipe(requestedCap int) (*splicePipe, error) {
	if !splicePipeUsable() {
		return nil, errSpliceUnsupported
	}
	var fds [2]int
	if err := unix.Pipe2(fds[:], unix.O_NONBLOCK|unix.O_CLOEXEC); err != nil {
		return nil, err
	}
	targetCap := dynamicPipeCapacity(requestedCap)
	actualCap := targetCap
	if v, err := unix.FcntlInt(uintptr(fds[0]), unix.F_SETPIPE_SZ, targetCap); err == nil && v > 0 {
		actualCap = v
	} else if v, err := unix.FcntlInt(uintptr(fds[0]), unix.F_GETPIPE_SZ, 0); err == nil && v > 0 {
		actualCap = v
	}
	if actualCap < minSplicePipeSize() {
		_ = unix.Close(fds[0])
		_ = unix.Close(fds[1])
		return nil, errSpliceUnsupported
	}
	return &splicePipe{
		rfd:      fds[0],
		wfd:      fds[1],
		capBytes: actualCap,
	}, nil
}

// Capacity returns the usable kernel pipe capacity in bytes.
func (p *splicePipe) Capacity() int {
	if p == nil {
		return 0
	}
	return p.capBytes
}

// SpliceFromTCP moves up to maxBytes available on src into the kernel pipe
// without copying into user-space. It returns immediately as soon as n > 0
// bytes are moved so small interactive writes never stall waiting for maxBytes.
func (p *splicePipe) SpliceFromTCP(src *net.TCPConn, maxBytes int) (int, error) {
	if p == nil || src == nil {
		return 0, errSpliceUnsupported
	}
	if maxBytes <= 0 || maxBytes > p.capBytes {
		maxBytes = p.capBytes
	}
	raw, err := src.SyscallConn()
	if err != nil {
		return 0, err
	}
	var spliced int
	var spliceErr error
	var eof bool
	rerr := raw.Read(func(fd uintptr) bool {
		n, err := unix.Splice(int(fd), nil, p.wfd, nil, maxBytes, unix.SPLICE_F_MOVE|unix.SPLICE_F_NONBLOCK)
		if n > 0 {
			spliced = int(n)
			return true
		}
		if err == unix.EAGAIN || err == unix.EWOULDBLOCK {
			return false
		}
		if n == 0 && err == nil {
			eof = true
			return true
		}
		spliceErr = err
		return true
	})
	if rerr != nil {
		return 0, rerr
	}
	if spliceErr != nil {
		return 0, spliceErr
	}
	if eof {
		return 0, io.EOF
	}
	return spliced, nil
}

// SpliceToTCP drains exactly n bytes from the kernel pipe directly into dst.
func (p *splicePipe) SpliceToTCP(dst *net.TCPConn, n int) (int, error) {
	if p == nil || dst == nil {
		return 0, errSpliceUnsupported
	}
	if n <= 0 {
		return 0, nil
	}
	raw, err := dst.SyscallConn()
	if err != nil {
		return 0, err
	}
	rem := n
	total := 0
	var spliceErr error
	werr := raw.Write(func(fd uintptr) bool {
		for rem > 0 {
			w, err := unix.Splice(p.rfd, nil, int(fd), nil, rem, unix.SPLICE_F_MOVE|unix.SPLICE_F_NONBLOCK)
			if w > 0 {
				total += int(w)
				rem -= int(w)
				continue
			}
			if err == unix.EAGAIN || err == unix.EWOULDBLOCK {
				return false
			}
			if err != nil {
				spliceErr = err
				return true
			}
			spliceErr = io.ErrUnexpectedEOF
			return true
		}
		return true
	})
	if werr != nil {
		return total, werr
	}
	if spliceErr != nil {
		return total, spliceErr
	}
	return total, nil
}

func (p *splicePipe) Close() {
	if p == nil {
		return
	}
	p.closeOnce.Do(func() {
		if p.rfd >= 0 {
			_ = unix.Close(p.rfd)
		}
		if p.wfd >= 0 {
			_ = unix.Close(p.wfd)
		}
	})
}

func setTCPCork(tc *net.TCPConn, on bool) {
	if tc == nil {
		return
	}
	raw, err := tc.SyscallConn()
	if err != nil {
		return
	}
	val := 0
	if on {
		val = 1
	}
	_ = raw.Control(func(fd uintptr) {
		_ = unix.SetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_CORK, val)
	})
}

func unwrapTCPConn(c net.Conn) *net.TCPConn {
	for i := 0; i < 8 && c != nil; i++ {
		if tc, ok := c.(*net.TCPConn); ok {
			return tc
		}
		if dr, ok := c.(*DetachedRawConn); ok {
			if dr.HasPendingLeft() {
				return nil
			}
			c = dr.Conn
			continue
		}
		if pp, ok := c.(*pendingPrefixConn); ok {
			if pp.HasPendingLeft() {
				return nil
			}
			c = pp.Conn
			continue
		}
		return nil
	}
	return nil
}
