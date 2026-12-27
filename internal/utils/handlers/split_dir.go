package handlers

import (
	"context"
	"net"
	"sync"

	"github.com/musix/backhaul/internal/web"
)

// SplitDirPump carries one bidirectional flow over two dedicated half-duplex
// raw legs: upLeg for app -> tunnel and downLeg for tunnel -> app. Both
// directions run pure unframed copyRaw (kernel splice(2) on Linux TCP pairs),
// isolating asymmetric upload/download paths and defeating bidirectional DPI
// correlation with zero framing overhead.
type SplitDirPump struct {
	upLeg      net.Conn
	downLeg    net.Conn
	usage      *web.Usage
	remotePort int
	sniffer    bool

	mu     sync.Mutex
	app    net.Conn
	closed bool
}

// NewSplitDirPump constructs a DirectPump that forwards app -> upLeg and
// downLeg -> app.
func NewSplitDirPump(upLeg, downLeg net.Conn, usage *web.Usage, remotePort int, sniffer bool) *SplitDirPump {
	return &SplitDirPump{
		upLeg:      upLeg,
		downLeg:    downLeg,
		usage:      usage,
		remotePort: remotePort,
		sniffer:    sniffer,
	}
}

// Close closes both half-duplex legs and the attached app socket if started.
func (p *SplitDirPump) Close() error {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	already := p.closed
	p.closed = true
	app := p.app
	p.app = nil
	p.mu.Unlock()

	if app != nil {
		app.Close()
	}
	if !already {
		if p.upLeg != nil {
			p.upLeg.Close()
		}
		if p.downLeg != nil {
			p.downLeg.Close()
		}
	}
	return nil
}

// RunDirect owns app, upLeg, and downLeg until both directions finish or ctx is
// cancelled. It implements DirectPump for seamless PumpSwapper handoff.
func (p *SplitDirPump) RunDirect(ctx context.Context, app net.Conn) {
	if p == nil || app == nil || p.upLeg == nil || p.downLeg == nil {
		if app != nil {
			app.Close()
		}
		p.Close()
		return
	}

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		app.Close()
		return
	}
	p.app = app
	p.mu.Unlock()

	closeAll := func() {
		_ = p.Close()
	}

	done := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			closeAll()
		case <-done:
		}
	}()

	var wg sync.WaitGroup
	wg.Add(2)

	// Upload direction: app -> upLeg
	go func() {
		defer wg.Done()
		dst := net.Conn(p.upLeg)
		if tc := unwrapWriteTCPConn(p.upLeg); tc != nil {
			dst = tc
		}
		src := app
		if tc := unwrapTCPConn(app); tc != nil {
			src = tc
		}
		n, err := copyRaw(dst, src)
		if p.sniffer && n > 0 && p.usage != nil {
			p.usage.AddOrUpdatePort(p.remotePort, uint64(n))
		}
		if err != nil {
			closeAll()
			return
		}
		closeWrite(p.upLeg)
	}()

	// Download direction: downLeg -> app
	go func() {
		defer wg.Done()
		dst := app
		if tc := unwrapWriteTCPConn(app); tc != nil {
			dst = tc
		}
		src := net.Conn(p.downLeg)
		if tc := unwrapTCPConn(p.downLeg); tc != nil {
			src = tc
		}
		n, err := copyRaw(dst, src)
		if p.sniffer && n > 0 && p.usage != nil {
			p.usage.AddOrUpdatePort(p.remotePort, uint64(n))
		}
		if err != nil {
			closeAll()
			return
		}
		closeWrite(app)
	}()

	wg.Wait()
	close(done)
	closeAll()
}
