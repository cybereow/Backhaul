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
