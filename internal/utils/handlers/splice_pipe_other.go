//go:build !linux

package handlers

import (
	"errors"
	"net"
)

var errSpliceUnsupported = errors.New("splice pipe: only supported on linux")

type splicePipe struct{}

func newSplicePipe(int) (*splicePipe, error) {
	return nil, errSpliceUnsupported
}

func (p *splicePipe) Capacity() int { return 0 }

// DynamicStripeChunkCap returns the default chunk capacity on non-Linux hosts.
func DynamicStripeChunkCap() int {
	return dynamicPipeCapacity(0)
}

func dynamicPipeCapacity(requested int) int {
	if requested > 0 {
		return requested
	}
	return 64 << 10
}

func (p *splicePipe) SpliceFromTCP(*net.TCPConn, int) (int, error) {
	return 0, errSpliceUnsupported
}

func (p *splicePipe) SpliceToTCP(*net.TCPConn, int) (int, error) {
	return 0, errSpliceUnsupported
}

func (p *splicePipe) Close() {}

func setTCPCork(*net.TCPConn, bool) {}

func unwrapTCPConn(net.Conn) *net.TCPConn { return nil }
