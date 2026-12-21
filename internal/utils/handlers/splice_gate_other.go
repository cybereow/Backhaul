//go:build !linux

package handlers

import (
	"net"
	"sync/atomic"
)

func copyTCPNativeSplice(dst, src *net.TCPConn, limit int64, _ *atomic.Bool) (int64, error) {
	if limit < 0 {
		return pooledCopy(dst, src)
	}
	return pooledCopyN(dst, src, limit)
}

// ActiveNativeSpliceSlots reports how many native splice slots are currently
// checked out.
func ActiveNativeSpliceSlots() int64 {
	return 0
}

// KernelPipeMaxSize reports the host kernel's pipe-max-size in bytes (0 on non-Linux).
func KernelPipeMaxSize() int {
	return 0
}

func splicePipeUsable() bool {
	return false
}
