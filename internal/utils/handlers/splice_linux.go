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
	pipeMaxOnce        sync.Once
	pipeMaxSize        int
	pipeSoftOnce       sync.Once
	pipeSoftLimit      int64
	pipeBudgetOnce     sync.Once
	pipeBudgetBytes    int64
	splicePipeBytes    atomic.Int64
	minUsefulPipeBytes = int64(os.Getpagesize() * 2)

	// Test-only overrides (0 in production).
	testPipeBudgetBytes atomic.Int64
	testPipeMaxSize     atomic.Int64
)

// kernelPipeMaxSize reads /proc/sys/fs/pipe-max-size once so splice pipes
// scale to the host kernel's configured ceiling without hardcoded limits.
func kernelPipeMaxSize() int {
	if v := testPipeMaxSize.Load(); v > 0 {
		return int(v)
	}
	pipeMaxOnce.Do(func() {
		fallback := os.Getpagesize() * 16
		b, err := os.ReadFile("/proc/sys/fs/pipe-max-size")
		if err != nil {
			pipeMaxSize = fallback
			return
		}
		n, err := strconv.Atoi(strings.TrimSpace(string(b)))
		if err == nil && n > 0 {
			pipeMaxSize = n
		} else {
			pipeMaxSize = fallback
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
// cgroup memory limit (25%), whichever is tighter, cached once after startup.
func splicePipeBudgetBytes() int64 {
	if v := testPipeBudgetBytes.Load(); v > 0 {
		return v
	}
	pipeBudgetOnce.Do(func() {
		var budget int64
		if soft := kernelPipeSoftLimitBytes(); soft > 0 {
			budget = soft / 2
		}
		if mem := proclimits.Read().Memory; mem > 0 {
			memBudget := mem / 4
			if budget == 0 || memBudget < budget {
				budget = memBudget
			}
		}
		pipeBudgetBytes = budget
	})
	return pipeBudgetBytes
}

type splicePipeFields struct {
	rfd int
	wfd int
	cap int64
}

type splicePipe struct {
	splicePipeFields
	cleanup runtime.Cleanup
	closed  atomic.Bool
}

func destroySplicePipeFields(f splicePipeFields) {
	if f.rfd >= 0 {
		_ = unix.Close(f.rfd)
	}
	if f.wfd >= 0 {
		_ = unix.Close(f.wfd)
	}
	if f.cap > 0 {
		splicePipeBytes.Add(-f.cap)
	}
}

func closePipe(p *splicePipe) {
	if p == nil || !p.closed.CompareAndSwap(false, true) {
		return
	}
	p.cleanup.Stop()
	destroySplicePipeFields(p.splicePipeFields)
}

var splicePipePool = sync.Pool{}

func reservePipeBytes(want int64) bool {
	budget := splicePipeBudgetBytes()
	if budget <= 0 {
		splicePipeBytes.Add(want)
		return true
	}
	for {
		cur := splicePipeBytes.Load()
		if cur+want > budget {
			return false
		}
		if splicePipeBytes.CompareAndSwap(cur, cur+want) {
			return true
		}
	}
}

func acquireSplicePipe() *splicePipe {
	for {
		v := splicePipePool.Get()
		if v == nil {
			break
		}
		p := v.(*splicePipe)
		if !p.closed.Load() && p.cap > minUsefulPipeBytes {
			return p
		}
		closePipe(p)
	}

	targetCap := kernelPipeMaxSize()
	if budget := splicePipeBudgetBytes(); budget > 0 && int64(targetCap) > budget {
		targetCap = int(budget)
	}
	if int64(targetCap) <= minUsefulPipeBytes || !reservePipeBytes(int64(targetCap)) {
		return nil
	}

	var fds [2]int
	if err := unix.Pipe2(fds[:], unix.O_CLOEXEC|unix.O_NONBLOCK); err != nil {
		splicePipeBytes.Add(-int64(targetCap))
		return nil
	}

	actual, err := unix.FcntlInt(uintptr(fds[0]), unix.F_SETPIPE_SZ, targetCap)
	if err != nil || actual <= 0 {
		actual, err = unix.FcntlInt(uintptr(fds[0]), unix.F_GETPIPE_SZ, 0)
		if err != nil || actual <= 0 {
			actual = os.Getpagesize() * 16
		}
	}
	if diff := int64(actual) - int64(targetCap); diff != 0 {
		splicePipeBytes.Add(diff)
	}

	if int64(actual) <= minUsefulPipeBytes {
		_ = unix.Close(fds[0])
		_ = unix.Close(fds[1])
		splicePipeBytes.Add(-int64(actual))
		return nil
	}

	p := &splicePipe{
		splicePipeFields: splicePipeFields{
			rfd: fds[0],
			wfd: fds[1],
			cap: int64(actual),
		},
	}
	p.cleanup = runtime.AddCleanup(p, destroySplicePipeFields, p.splicePipeFields)
	return p
}

func releaseSplicePipe(p *splicePipe, dirty bool) {
	if p == nil {
		return
	}
	if dirty || p.cap <= minUsefulPipeBytes {
		closePipe(p)
		return
	}
	if budget := splicePipeBudgetBytes(); budget > 0 && splicePipeBytes.Load() > budget {
		closePipe(p)
		return
	}
	splicePipePool.Put(p)
}

func copyOnePooledChunk(dst, src net.Conn, remain int64) (written int64, eof bool, err error) {
	bufPtr := copyBufferPool.Get().(*[]byte)
	defer copyBufferPool.Put(bufPtr)
	buf := *bufPtr
	if remain >= 0 && int64(len(buf)) > remain {
		buf = buf[:remain]
	}
	nr, rerr := src.Read(buf)
	if nr > 0 {
		nw, werr := writeFull(dst, buf[:nr])
		written = int64(nw)
		if werr != nil {
			return written, false, werr
		}
	}
	if rerr == io.EOF {
		return written, true, nil
	}
	return written, false, rerr
}

// spliceCopy transfers bytes from src to dst using kernel splice(2) for
// TCP-to-TCP connections with a kernel-budgeted pool of full-size pipes that
// are released whenever a read parks on EAGAIN so idle connections hold zero pipes.
// If limit >= 0, at most limit bytes are transferred.
func spliceCopy(dst, src net.Conn, limit int64) (int64, error) {
	if limit == 0 {
		return 0, nil
	}
	dstTCP, dstOK := dst.(*net.TCPConn)
	srcTCP, srcOK := src.(*net.TCPConn)
	if !dstOK || !srcOK {
		if limit < 0 {
			return pooledCopy(dst, src)
		}
		return pooledCopyN(dst, src, limit)
	}
	srcRaw, err := srcTCP.SyscallConn()
	if err != nil {
		if limit < 0 {
			return pooledCopy(dst, src)
		}
		return pooledCopyN(dst, src, limit)
	}
	dstRaw, err := dstTCP.SyscallConn()
	if err != nil {
		if limit < 0 {
			return pooledCopy(dst, src)
		}
		return pooledCopyN(dst, src, limit)
	}

	var (
		written  int64
		remain   = limit
		heldPipe *splicePipe
		inPipe   int
	)
	defer func() {
		if heldPipe != nil {
			releaseSplicePipe(heldPipe, inPipe != 0)
		}
	}()

	for limit < 0 || remain > 0 {
		var (
			rerr       error
			eof        bool
			budgetFull bool
		)

		rawErr := srcRaw.Read(func(sfd uintptr) bool {
			if heldPipe == nil {
				heldPipe = acquireSplicePipe()
				if heldPipe == nil {
					budgetFull = true
					return true
				}
			}
			maxRead := int(heldPipe.cap)
			if remain >= 0 && int64(maxRead) > remain {
				maxRead = int(remain)
			}
			for {
				n, err := unix.Splice(int(sfd), nil, heldPipe.wfd, nil, maxRead, unix.SPLICE_F_NONBLOCK)
				if err == unix.EINTR {
					continue
				}
				if err == unix.EAGAIN {
					// Release before parking in epoll_wait so idle connections hold zero pipes.
					releaseSplicePipe(heldPipe, false)
					heldPipe = nil
					return false
				}
				if err != nil {
					releaseSplicePipe(heldPipe, false)
					heldPipe = nil
					rerr = err
					return true
				}
				if n == 0 {
					releaseSplicePipe(heldPipe, false)
					heldPipe = nil
					eof = true
					return true
				}
				inPipe = int(n)
				return true
			}
		})

		if budgetFull {
			nw, chunkEOF, cerr := copyOnePooledChunk(dst, src, remain)
			written += nw
			if remain >= 0 {
				remain -= nw
			}
			if cerr != nil {
				return written, cerr
			}
			if chunkEOF {
				return written, nil
			}
			continue
		}

		if written == 0 && (errors.Is(rerr, unix.EINVAL) || errors.Is(rerr, unix.ENOSYS) || errors.Is(rerr, unix.EOPNOTSUPP)) {
			if limit < 0 {
				return pooledCopy(dst, src)
			}
			return pooledCopyN(dst, src, remain)
		}
		if rawErr != nil {
			return written, rawErr
		}
		if rerr != nil {
			return written, &net.OpError{Op: "splice", Net: "tcp", Err: rerr}
		}
		if eof {
			return written, nil
		}

		var werr error
		rawWerr := dstRaw.Write(func(dfd uintptr) bool {
			for inPipe > 0 {
				n, err := unix.Splice(heldPipe.rfd, nil, int(dfd), nil, inPipe, unix.SPLICE_F_NONBLOCK)
				if err == unix.EINTR {
					continue
				}
				if n > 0 {
					inPipe -= int(n)
					written += n
					if remain >= 0 {
						remain -= n
					}
					continue
				}
				if err == unix.EAGAIN {
					return false
				}
				if err != nil {
					werr = err
					return true
				}
				werr = io.ErrUnexpectedEOF
				return true
			}
			return true
		})

		if rawWerr != nil {
			releaseSplicePipe(heldPipe, inPipe != 0)
			heldPipe = nil
			return written, rawWerr
		}
		if werr != nil {
			releaseSplicePipe(heldPipe, inPipe != 0)
			heldPipe = nil
			return written, &net.OpError{Op: "splice", Net: "tcp", Err: werr}
		}
	}

	return written, nil
}
