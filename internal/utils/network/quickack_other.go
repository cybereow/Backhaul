//go:build !linux

package network

import "net"

// EnableQuickAck is a no-op on non-Linux platforms.
func EnableQuickAck(conn net.Conn) {}

// QuickAckRawConn returns nil on non-Linux platforms.
func QuickAckRawConn(conn net.Conn) func() { return nil }

// SetNotSentLowat is a no-op on non-Linux platforms.
func SetNotSentLowat(conn net.Conn, bytes int) {}
