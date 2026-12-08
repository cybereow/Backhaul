//go:build !linux

package handlers

import "net"

func spliceCopy(dst, src net.Conn, limit int64) (int64, error) {
	if limit < 0 {
		return pooledCopy(dst, src)
	}
	return pooledCopyN(dst, src, limit)
}
