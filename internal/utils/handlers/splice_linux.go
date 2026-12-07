//go:build linux

package handlers

import (
	"errors"
	"io"
	"net"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"

	"golang.org/x/sys/unix"
)

var (
	pipeMaxOnce sync.Once
	pipeMaxSize int
)

// kernelPipeMaxSize reads /proc/sys/fs/pipe-max-size once so splice pipes
// scale to the host kernel's configured ceiling without hardcoded limits.
func kernelPipeMaxSize() int {
	pipeMaxOnce.Do(func() {
		b, err := os.ReadFile("/proc/sys/fs/pipe-max-size")
		if err != nil {
			return
		}
		n, err := strconv.Atoi(strings.TrimSpace(string(b)))
		if err == nil && n > 0 {
			pipeMaxSize = n
		}
	})
	return pipeMaxSize
}

type splicePipe struct {
	rfd int
	wfd int
	cap int
}

func (p *splicePipe) close() {
	if p == nil {
		return
	}
	runtime.SetFinalizer(p, nil)
	if p.rfd >= 0 {
		_ = unix.Close(p.rfd)
		p.rfd = -1
	}
	if p.wfd >= 0 {
		_ = unix.Close(p.wfd)
		p.wfd = -1
	}
}

func newSplicePipe() (*splicePipe, error) {
	var fds [2]int
	if err := unix.Pipe2(fds[:], unix.O_CLOEXEC|unix.O_NONBLOCK); err != nil {
		return nil, err
	}
	p := &splicePipe{rfd: fds[0], wfd: fds[1]}
	if target := kernelPipeMaxSize(); target > 0 {
		_, _ = unix.FcntlInt(uintptr(p.wfd), unix.F_SETPIPE_SZ, target)
	}
	sz, err := unix.FcntlInt(uintptr(p.wfd), unix.F_GETPIPE_SZ, 0)
	if err != nil || sz <= 0 {
		sz = os.Getpagesize() * 16
	}
	p.cap = sz
	runtime.SetFinalizer(p, (*splicePipe).close)
	return p, nil
}

var splicePipePool = sync.Pool{
	New: func() any {
		p, err := newSplicePipe()
		if err != nil {
			return (*splicePipe)(nil)
		}
		return p
	},
}

// spliceCopy copies from src to dst using a kernel pipe sized up to the host's
// /proc/sys/fs/pipe-max-size ceiling, reducing splice(2) syscalls under tight
// CPU quotas. Falls back to io.Copy for non-TCP sockets or unsupported kernels.
func spliceCopy(dst, src net.Conn) (int64, error) {
	dstTCP, dstOK := dst.(*net.TCPConn)
	srcTCP, srcOK := src.(*net.TCPConn)
	if !dstOK || !srcOK {
		return pooledCopy(dst, src)
	}
	srcRaw, err := srcTCP.SyscallConn()
	if err != nil {
		return pooledCopy(dst, src)
	}
	dstRaw, err := dstTCP.SyscallConn()
	if err != nil {
		return pooledCopy(dst, src)
	}

	p, _ := splicePipePool.Get().(*splicePipe)
	if p == nil {
		var perr error
		p, perr = newSplicePipe()
		if perr != nil {
			return pooledCopy(dst, src)
		}
	}

	var written int64
	inPipe := 0
	fallback := false
	var copyErr error

	for {
		var rerr error
		var eof bool
		rawErr := srcRaw.Read(func(sfd uintptr) bool {
			for {
				n, err := unix.Splice(int(sfd), nil, p.wfd, nil, p.cap, unix.SPLICE_F_NONBLOCK)
				if err == unix.EINTR {
					continue
				}
				if err == unix.EAGAIN {
					return false
				}
				if err != nil {
					rerr = err
					return true
				}
				if n == 0 {
					eof = true
					return true
				}
				inPipe = int(n)
				return true
			}
		})

		if written == 0 && (errors.Is(rerr, unix.EINVAL) || errors.Is(rerr, unix.ENOSYS) || errors.Is(rerr, unix.EOPNOTSUPP)) {
			fallback = true
			break
		}
		if rawErr != nil {
			copyErr = rawErr
			break
		}
		if rerr != nil {
			copyErr = &net.OpError{Op: "splice", Net: "tcp", Err: rerr}
			break
		}
		if eof {
			break
		}

		var werr error
		rawWerr := dstRaw.Write(func(dfd uintptr) bool {
			for inPipe > 0 {
				n, err := unix.Splice(p.rfd, nil, int(dfd), nil, inPipe, unix.SPLICE_F_NONBLOCK)
				if err == unix.EINTR {
					continue
				}
				if err == unix.EAGAIN {
					return false
				}
				if err != nil {
					werr = err
					return true
				}
				if n == 0 {
					werr = io.ErrUnexpectedEOF
					return true
				}
				inPipe -= int(n)
				written += n
			}
			return true
		})

		if rawWerr != nil {
			copyErr = rawWerr
			break
		}
		if werr != nil {
			copyErr = &net.OpError{Op: "splice", Net: "tcp", Err: werr}
			break
		}
	}

	if inPipe == 0 {
		splicePipePool.Put(p)
	} else {
		p.close()
	}

	if fallback {
		return pooledCopy(dst, src)
	}
	return written, copyErr
}
