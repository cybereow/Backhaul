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
	"sync/atomic"

	"github.com/musix/backhaul/internal/utils/proclimits"
	"golang.org/x/sys/unix"
)

var (
	pipeMaxOnce     sync.Once
	pipeMaxSize     int
	pipeSoftOnce    sync.Once
	pipeSoftLimit   int64
	splicePipeBytes atomic.Int64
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

// kernelPipeSoftLimitBytes reads /proc/sys/fs/pipe-user-pages-soft once and
// converts it to bytes using the host page size. Above this per-UID threshold,
// unprivileged Linux containers silently clamp new pipes down to 1-2 pages.
func kernelPipeSoftLimitBytes() int64 {
	pipeSoftOnce.Do(func() {
		b, err := os.ReadFile("/proc/sys/fs/pipe-user-pages-soft")
		if err != nil {
			return
		}
		pages, err := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
		if err == nil && pages > 0 {
			pipeSoftLimit = pages * int64(os.Getpagesize())
		}
	})
	return pipeSoftLimit
}

// splicePipeBudgetBytes derives a safe process-wide pipe memory budget from
// both the kernel's per-UID soft page limit (50% headroom) and the container's
// cgroup memory limit (12.5%), whichever is tighter.
func splicePipeBudgetBytes() int64 {
	var budget int64
	if soft := kernelPipeSoftLimitBytes(); soft > 0 {
		budget = soft / 2
	}
	if mem := proclimits.Read().Memory; mem > 0 {
		memBudget := mem / 8
		if budget == 0 || memBudget < budget {
			budget = memBudget
		}
	}
	return budget
}

type splicePipe struct {
	rfd    int
	wfd    int
	defCap int
	cap    atomic.Int64
}

func (p *splicePipe) close() {
	if p == nil {
		return
	}
	runtime.SetFinalizer(p, nil)
	if old := p.cap.Swap(0); old > 0 {
		splicePipeBytes.Add(-old)
	}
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
	sz, err := unix.FcntlInt(uintptr(fds[1]), unix.F_GETPIPE_SZ, 0)
	if err != nil || sz <= 0 {
		sz = os.Getpagesize() * 16
	}
	p := &splicePipe{rfd: fds[0], wfd: fds[1], defCap: sz}
	p.cap.Store(int64(sz))
	splicePipeBytes.Add(int64(sz))
	runtime.SetFinalizer(p, (*splicePipe).close)
	return p, nil
}

// tryGrow doubles an empty pipe's capacity up to maxCap if the global pipe
// budget permits, so bulk flows scale up on demand without exhausting
// pipe-user-pages-soft across many concurrent small flows.
func (p *splicePipe) tryGrow(maxCap int) {
	cur := int(p.cap.Load())
	if cur <= 0 || maxCap <= cur {
		return
	}
	next := cur * 2
	if next > maxCap {
		next = maxCap
	}
	delta := int64(next - cur)
	if budget := splicePipeBudgetBytes(); budget > 0 && splicePipeBytes.Load()+delta > budget {
		return
	}
	if _, err := unix.FcntlInt(uintptr(p.wfd), unix.F_SETPIPE_SZ, next); err != nil {
		return
	}
	actual, err := unix.FcntlInt(uintptr(p.wfd), unix.F_GETPIPE_SZ, 0)
	if err != nil || actual <= 0 {
		actual = next
	}
	if actual > cur {
		p.cap.Store(int64(actual))
		splicePipeBytes.Add(int64(actual - cur))
	}
}

// shrinkToDefault restores an empty pipe back to its kernel default size so
// idle pooled pipes do not pin pipe-user-pages-soft headroom.
func (p *splicePipe) shrinkToDefault() {
	cur := int(p.cap.Load())
	if cur <= p.defCap || p.defCap <= 0 {
		return
	}
	if _, err := unix.FcntlInt(uintptr(p.wfd), unix.F_SETPIPE_SZ, p.defCap); err != nil {
		return
	}
	actual, err := unix.FcntlInt(uintptr(p.wfd), unix.F_GETPIPE_SZ, 0)
	if err != nil || actual <= 0 {
		actual = p.defCap
	}
	p.cap.Store(int64(actual))
	splicePipeBytes.Add(int64(actual - cur))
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

// spliceCopy copies from src to dst using a kernel pipe that starts at the
// kernel default size and grows on demand up to /proc/sys/fs/pipe-max-size
// within the host's pipe-user-pages-soft and cgroup memory budgets.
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
		curCap := int(p.cap.Load())
		if curCap <= 0 {
			copyErr = errors.New("splice pipe closed")
			break
		}

		var rerr error
		var eof bool
		rawErr := srcRaw.Read(func(sfd uintptr) bool {
			for {
				n, err := unix.Splice(int(sfd), nil, p.wfd, nil, curCap, unix.SPLICE_F_NONBLOCK)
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

		saturated := inPipe >= curCap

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
		if saturated && inPipe == 0 {
			p.tryGrow(kernelPipeMaxSize())
		}
	}

	degraded := p.cap.Load() <= int64(os.Getpagesize()*2)
	if inPipe != 0 || degraded {
		p.close()
	} else {
		p.shrinkToDefault()
		if budget := splicePipeBudgetBytes(); budget > 0 && splicePipeBytes.Load() > budget {
			p.close()
		} else {
			splicePipePool.Put(p)
		}
	}

	if fallback {
		return pooledCopy(dst, src)
	}
	return written, copyErr
}
