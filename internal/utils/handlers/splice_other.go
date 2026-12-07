//go:build !linux

package handlers

import "net"

func spliceCopy(dst, src net.Conn) (int64, error) {
	return pooledCopy(dst, src)
}
