//go:build linux

package handlers

import (
	"errors"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/musix/backhaul/internal/utils/proclimits"
	"golang.org/x/sys/unix"
)

var (
	pipeMaxOnce       sync.Once
	pipeMaxSize       int
	pipeSoftOnce      sync.Once
	pipeSoftLimit     int64
	spliceSlotOnce    sync.Once
	spliceSlotLimit   int64
	spliceUsableOnce  sync.Once
	spliceUsableVal   bool
	spliceProbedBytes int

	activeSpliceSlots    atomic.Int64
	testSpliceSlotCap    atomic.Int64 // 0 in production
	testSplicePipeUsable atomic.Int32 // 0 = auto, 1 = force true, -1 = force false

	idleReadBufSize  = os.Getpagesize()
	promoteThreshold = int64(os.Getpagesize() * 16)

	spliceIdleTimeoutNanos atomic.Int64
)

func init() {
	spliceIdleTimeoutNanos.Store(int64(10 * time.Second))
}

var idleBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, idleReadBufSize)
		return &b
	},
}

// kernelPipeMaxSize reads /proc/sys/fs/pipe-max-size once so native splice
// chunking and slot accounting track the host kernel's pipe ring size.
func kernelPipeMaxSize() int {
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
// converts it to bytes using the host page size.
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

// KernelPipeMaxSize reports the host kernel's pipe-max-size in bytes.
func KernelPipeMaxSize() int {
	return kernelPipeMaxSize()
}

// minSplicePipeSize is the page-derived floor (8 pages = 32 KiB on 4 KiB-page
// Linux) below which TCP-to-TCP splice(2) loses to pooled 64 KiB read/write
// due to per-chunk pipe locking and syscall overhead.
func minSplicePipeSize() int {
	return os.Getpagesize() * 8
}

// probeSplicePipe tests once whether an unprivileged pipe can be sized to at
// least minSplicePipeSize(). On restricted containers where F_SETPIPE_SZ fails
// with EPERM and the default pipe is tiny (e.g. 8 KiB), splice(2) is disabled
// globally in favor of pooled 64 KiB read/write.
func probeSplicePipe() (usable bool, actual int) {
	spliceUsableOnce.Do(func() {
		minBytes := minSplicePipeSize()
		var fds [2]int
		if err := unix.Pipe2(fds[:], unix.O_NONBLOCK|unix.O_CLOEXEC); err != nil {
			return
		}
		defer unix.Close(fds[0])
		defer unix.Close(fds[1])
		if v, err := unix.FcntlInt(uintptr(fds[0]), unix.F_SETPIPE_SZ, minBytes); err == nil && v > 0 {
			spliceProbedBytes = v
		} else if v, err := unix.FcntlInt(uintptr(fds[0]), unix.F_GETPIPE_SZ, 0); err == nil && v > 0 {
			spliceProbedBytes = v
		}
		spliceUsableVal = spliceProbedBytes >= minBytes
	})
	return spliceUsableVal, spliceProbedBytes
}

func splicePipeUsable() bool {
	switch testSplicePipeUsable.Load() {
	case 1:
		return true
	case -1:
		return false
	}
	usable, _ := probeSplicePipe()
	return usable
}

// maxNativeSpliceSlots derives the maximum number of concurrent native
// internal/poll.Splice operations allowed so Go's splicePipePool stays well
// below fs.pipe-user-pages-soft (50% headroom) and container memory (25%).
func maxNativeSpliceSlots() int64 {
	if v := testSpliceSlotCap.Load(); v > 0 {
		return v
	}
	spliceSlotOnce.Do(func() {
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
		pipeMax := int64(kernelPipeMaxSize())
		if budget > 0 && pipeMax > 0 {
			spliceSlotLimit = max(1, budget/pipeMax)
		}
	})
	return spliceSlotLimit
}

func tryAcquireSpliceSlot() bool {
	capSlots := maxNativeSpliceSlots()
	if capSlots <= 0 {
		activeSpliceSlots.Add(1)
		return true
	}
	for {
		cur := activeSpliceSlots.Load()
		if cur+1 > capSlots {
			return false
		}
		if activeSpliceSlots.CompareAndSwap(cur, cur+1) {
			return true
		}
	}
}

func releaseSpliceSlot() {
	activeSpliceSlots.Add(-1)
}

// ActiveNativeSpliceSlots reports how many native splice slots are currently
// checked out.
func ActiveNativeSpliceSlots() int64 {
	return activeSpliceSlots.Load()
}

func pooledCopyNoSplice(dst, src net.Conn) (int64, error) {
	bufPtr := copyBufferPool.Get().(*[]byte)
	defer copyBufferPool.Put(bufPtr)
	return io.CopyBuffer(onlyWriter{dst}, onlyReader{src}, *bufPtr)
}

func pooledCopyNChunk(dst, src net.Conn, n int64) (written int64, eof bool, err error) {
	if n <= 0 {
		return 0, false, nil
	}
	bufPtr := copyBufferPool.Get().(*[]byte)
	defer copyBufferPool.Put(bufPtr)
	written, err = io.CopyBuffer(onlyWriter{dst}, io.LimitReader(src, n), *bufPtr)
	if written < n && err == nil {
		return written, true, nil
	}
	return written, false, err
}

// copyTCPNativeSplice keeps idle and small TCP-to-TCP flows on a zero-pipe
// 1-page read/write loop, promotes active bulk flows (>= 16 pages) to 100%
// native Go stdlib io.CopyN (internal/poll.Splice) under a kernel-derived
// slot cap, and reclaims idle slots back to zero pipes after spliceIdleTimeout.
// When the host container restricts pipes below minSplicePipeSize(), it stays
// strictly on pooled 64 KiB read/write without triggering splice(2).
func copyTCPNativeSplice(dst, src *net.TCPConn, limit int64, pauseReq *atomic.Bool) (int64, error) {
	if limit == 0 {
		return 0, nil
	}
	if !splicePipeUsable() {
		if limit < 0 {
			return pooledCopyNoSplice(dst, src)
		}
		nw, _, err := pooledCopyNChunk(dst, src, limit)
		return nw, err
	}
	var (
		total     int64
		remain    = limit
		sinceIdle int64
	)
	pipeMax := int64(kernelPipeMaxSize())
	bulkChunk := pipeMax * 16

	for limit < 0 || remain > 0 {
		// Phase 1: zero-pipe warmup/idle loop until promoteThreshold is crossed.
		for (limit < 0 || remain > 0) && sinceIdle < promoteThreshold {
			bufPtr := idleBufPool.Get().(*[]byte)
			b := *bufPtr
			if remain >= 0 && int64(len(b)) > remain {
				b = b[:remain]
			}
			nr, rerr := src.Read(b)
			if nr > 0 {
				nw, werr := writeFull(dst, b[:nr])
				idleBufPool.Put(bufPtr)
				total += int64(nw)
				sinceIdle += int64(nw)
				if remain >= 0 {
					remain -= int64(nw)
				}
				if werr != nil {
					return total, werr
				}
			} else {
				idleBufPool.Put(bufPtr)
			}
			if rerr == io.EOF {
				return total, nil
			}
			if rerr != nil {
				return total, rerr
			}
		}
		if limit >= 0 && remain == 0 {
			return total, nil
		}

		// Phase 2: 100% native Go stdlib io.CopyN (internal/poll.Splice) under slot cap.
		if !tryAcquireSpliceSlot() {
			n := pipeMax
			if remain >= 0 && remain < n {
				n = remain
			}
			nw, chunkEOF, cerr := pooledCopyNChunk(dst, src, n)
			total += nw
			if remain >= 0 {
				remain -= nw
			}
			if cerr != nil {
				return total, cerr
			}
			if chunkEOF {
				return total, nil
			}
			continue
		}

		for limit < 0 || remain > 0 {
			n := bulkChunk
			if remain >= 0 && remain < n {
				n = remain
			}
			idleDur := time.Duration(spliceIdleTimeoutNanos.Load())
			if idleDur > 0 {
				_ = src.SetReadDeadline(time.Now().Add(idleDur))
				if pauseReq != nil && pauseReq.Load() {
					releaseSpliceSlot()
					return total, os.ErrDeadlineExceeded
				}
			}

			m, err := io.CopyN(dst, src, n)
			total += m
			if remain >= 0 {
				remain -= m
			}

			if err == nil {
				continue
			}
			if errors.Is(err, io.EOF) {
				if idleDur > 0 && (pauseReq == nil || !pauseReq.Load()) {
					_ = src.SetReadDeadline(time.Time{})
				}
				releaseSpliceSlot()
				return total, nil
			}
			if isTimeout(err) {
				if pauseReq != nil && pauseReq.Load() {
					releaseSpliceSlot()
					return total, err
				}
				// Idle reclaim: clear deadline, re-check pauseReq so a concurrent
				// Swap pause is never swallowed, then drop back to Phase 1.
				if idleDur > 0 {
					_ = src.SetReadDeadline(time.Time{})
					if pauseReq != nil && pauseReq.Load() {
						releaseSpliceSlot()
						return total, err
					}
				}
				releaseSpliceSlot()
				sinceIdle = 0
				break
			}
			if idleDur > 0 && (pauseReq == nil || !pauseReq.Load()) {
				_ = src.SetReadDeadline(time.Time{})
			}
			releaseSpliceSlot()
			return total, err
		}

		if limit >= 0 && remain == 0 {
			if time.Duration(spliceIdleTimeoutNanos.Load()) > 0 && (pauseReq == nil || !pauseReq.Load()) {
				_ = src.SetReadDeadline(time.Time{})
			}
			releaseSpliceSlot()
			return total, nil
		}
	}

	return total, nil
}
