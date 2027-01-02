package transport

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gobwas/ws"
	"github.com/musix/backhaul/config"
	"github.com/musix/backhaul/internal/utils/handlers"
	"github.com/musix/backhaul/internal/utils/network"
	"github.com/sirupsen/logrus"
)

func TestReserveStripeLegsAtomicCapAndHeadroom(t *testing.T) {
	s := &WsTransport{}
	const rawStripe = 4
	const maxTotal = int32(rawStripe * 2)

	var wg sync.WaitGroup
	var granted atomic.Int32
	var zeroCount atomic.Int32
	var maxObserved atomic.Int32

	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			n := s.reserveStripeLegs(rawStripe)
			cur := s.activeStripeLegs.Load()
			for {
				prev := maxObserved.Load()
				if cur <= prev || maxObserved.CompareAndSwap(prev, cur) {
					break
				}
			}
			if n == 0 {
				zeroCount.Add(1)
				return
			}
			granted.Add(int32(n))
		}()
	}
	wg.Wait()

	if maxObserved.Load() > maxTotal {
		t.Fatalf("activeStripeLegs exceeded 2*rawStripe: got %d want <= %d", maxObserved.Load(), maxTotal)
	}
	if s.activeStripeLegs.Load() != maxTotal {
		t.Fatalf("final activeStripeLegs = %d, want %d", s.activeStripeLegs.Load(), maxTotal)
	}
	if granted.Load() != maxTotal {
		t.Fatalf("sum of granted legs = %d, want %d", granted.Load(), maxTotal)
	}
	if zeroCount.Load() == 0 {
		t.Fatal("expected excess concurrent callers to be capped at 0")
	}

	// Releasing a flow frees headroom so another caller can reserve again.
	s.activeStripeLegs.Add(-2)
	if got := s.reserveStripeLegs(rawStripe); got != 2 {
		t.Fatalf("reserveStripeLegs after release = %d, want 2", got)
	}
}

func TestReserveStripeLegsRawStripe8(t *testing.T) {
	s := &WsTransport{}
	const rawStripe = 8
	const maxTotal = int32(rawStripe * 2)

	first := s.reserveStripeLegs(rawStripe)
	if first != 8 {
		t.Fatalf("first reserveStripeLegs(8) = %d, want 8", first)
	}
	second := s.reserveStripeLegs(rawStripe)
	if second != 4 {
		t.Fatalf("second reserveStripeLegs(8) = %d, want 4", second)
	}
	third := s.reserveStripeLegs(rawStripe)
	if third != 4 {
		t.Fatalf("third reserveStripeLegs(8) = %d, want 4", third)
	}
	if fourth := s.reserveStripeLegs(rawStripe); fourth != 0 {
		t.Fatalf("fourth reserveStripeLegs(8) = %d, want 0", fourth)
	}
	if got := s.activeStripeLegs.Load(); got != maxTotal {
		t.Fatalf("activeStripeLegs = %d, want %d", got, maxTotal)
	}

	s.activeStripeLegs.Add(-4)
	if got := s.reserveStripeLegs(rawStripe); got != 4 {
		t.Fatalf("reserveStripeLegs(8) after release = %d, want 4", got)
	}
}

func TestNegotiateRaw3CapabilityMatrix(t *testing.T) {
	tests := []struct {
		name             string
		useRaw           bool
		wantResume       bool
		mode             config.TransportType
		rawReplay        string
		resumeWindow     time.Duration
		caps             uint32
		wantRaw3         bool
		wantAllowOffload bool
		wantLegacy       bool
		wantPrefix       string
	}{
		{
			name:             "new client auto ws negotiates RAW3O",
			useRaw:           true,
			wantResume:       true,
			mode:             config.WS,
			rawReplay:        "auto",
			caps:             handlers.CapRawResume | handlers.CapRawReplay | handlers.CapRawSpliceOffload,
			wantRaw3:         true,
			wantAllowOffload: true,
			wantPrefix:       handlers.RawFlowReplayOffloadPrefix,
		},
		{
			name:             "new client always replay sends RAW3",
			useRaw:           true,
			wantResume:       true,
			mode:             config.WS,
			rawReplay:        "always",
			caps:             handlers.CapRawResume | handlers.CapRawReplay | handlers.CapRawSpliceOffload,
			wantRaw3:         true,
			wantAllowOffload: false,
			wantPrefix:       handlers.RawFlowReplayPrefix,
		},
		{
			name:             "new client wss disables offload and sends RAW3",
			useRaw:           true,
			wantResume:       true,
			mode:             config.WSS,
			rawReplay:        "auto",
			caps:             handlers.CapRawResume | handlers.CapRawReplay | handlers.CapRawSpliceOffload,
			wantRaw3:         true,
			wantAllowOffload: false,
			wantPrefix:       handlers.RawFlowReplayPrefix,
		},
		{
			name:             "legacy 1<<2 client never receives RAW3O and falls back to RAW3N",
			useRaw:           true,
			wantResume:       true,
			mode:             config.WS,
			rawReplay:        "auto",
			caps:             handlers.CapRawResume | handlers.CapRawReplay | handlers.CapRawSpliceOffloadLegacy,
			wantRaw3:         true,
			wantAllowOffload: false,
			wantLegacy:       true,
			wantPrefix:       handlers.RawFlowNoReplayPrefix,
		},
		{
			name:             "legacy 1<<2 client on wss also falls back to RAW3N",
			useRaw:           true,
			wantResume:       true,
			mode:             config.WSS,
			rawReplay:        "always",
			caps:             handlers.CapRawResume | handlers.CapRawReplay | handlers.CapRawSpliceOffloadLegacy,
			wantRaw3:         true,
			wantAllowOffload: false,
			wantLegacy:       true,
			wantPrefix:       handlers.RawFlowNoReplayPrefix,
		},
		{
			name:             "pre-offload RAW3 client keeps RAW3 replay without offload",
			useRaw:           true,
			wantResume:       true,
			mode:             config.WS,
			rawReplay:        "auto",
			caps:             handlers.CapRawResume | handlers.CapRawReplay,
			wantRaw3:         true,
			wantAllowOffload: false,
			wantLegacy:       false,
			wantPrefix:       handlers.RawFlowReplayPrefix,
		},
		{
			name:             "dual-bit client prefers negotiated RAW3O",
			useRaw:           true,
			wantResume:       true,
			mode:             config.WS,
			rawReplay:        "auto",
			caps:             handlers.CapRawResume | handlers.CapRawReplay | handlers.CapRawSpliceOffloadLegacy | handlers.CapRawSpliceOffload,
			wantRaw3:         true,
			wantAllowOffload: true,
			wantLegacy:       false,
			wantPrefix:       handlers.RawFlowReplayOffloadPrefix,
		},
		{
			name:       "raw_replay off disables RAW3",
			useRaw:     true,
			wantResume: true,
			mode:       config.WS,
			rawReplay:  "off",
			caps:       handlers.CapRawResume | handlers.CapRawReplay | handlers.CapRawSpliceOffload,
			wantRaw3:   false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gotRaw3, gotOffload, gotLegacy := negotiateRaw3(tc.useRaw, tc.wantResume, tc.mode, tc.rawReplay, tc.resumeWindow, tc.caps)
			if gotRaw3 != tc.wantRaw3 || gotOffload != tc.wantAllowOffload || gotLegacy != tc.wantLegacy {
				t.Fatalf("negotiateRaw3() = (%v, %v, %v), want (%v, %v, %v)",
					gotRaw3, gotOffload, gotLegacy, tc.wantRaw3, tc.wantAllowOffload, tc.wantLegacy)
			}
			if tc.wantRaw3 {
				msg := raw3OpenMessage(0x25b1d17f61b143cd, "80", !gotLegacy, gotOffload)
				want := tc.wantPrefix + "25b1d17f61b143cd|80"
				if msg != want {
					t.Fatalf("raw3OpenMessage() = %q, want %q", msg, want)
				}
			}
		})
	}
}

func TestEvictNonRawIdleTunnelsRequeuesBusy(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	conn := network.NewWebSocketConn(a, ws.StateServerSide, nil)
	s := &WsTransport{
		tunnelChannel: make(chan TunnelChannel, 4),
		logger:        logrus.New(),
	}
	tc := TunnelChannel{
		conn:    conn,
		ping:    make(chan struct{}),
		mu:      &sync.Mutex{},
		retired: new(atomic.Bool),
		rawOK:   false,
		born:    time.Now(),
	}
	tc.mu.Lock()
	s.tunnelChannel <- tc

	if evicted := s.evictNonRawIdleTunnels(nil); evicted != 0 {
		t.Fatalf("evicted = %d, want 0 for busy locked tunnel", evicted)
	}
	if got := len(s.tunnelChannel); got != 1 {
		t.Fatalf("len(tunnelChannel) = %d, want 1 (busy tunnel must be requeued)", got)
	}
	tc.mu.Unlock()
}

func TestSpeedtestPartialClaimReleasesLockedTunnel(t *testing.T) {
	a, b := net.Pipe()
	defer b.Close()
	conn := network.NewWebSocketConn(a, ws.StateServerSide, nil)
	s := &WsTransport{
		ctx:            context.Background(),
		tunnelChannel:  make(chan TunnelChannel, 4),
		reqNewConnChan: make(chan struct{}, 4),
		logger:         logrus.New(),
	}
	tc := TunnelChannel{
		conn:    conn,
		ping:    make(chan struct{}),
		mu:      &sync.Mutex{},
		retired: new(atomic.Bool),
		rawOK:   true,
		born:    time.Now(),
	}
	s.tunnelChannel <- tc

	_, _, _, err := s.runWsSpeedtestPhase("down", 1, 2, time.Second)
	if err == nil {
		t.Fatal("expected error when only 1 idle tunnel is available for 2 streams")
	}
	if !tc.retired.Load() {
		t.Fatal("claimed tunnel was not marked retired on partial acquisition failure")
	}
	if !tc.mu.TryLock() {
		t.Fatal("claimed tunnel mutex remained locked after partial acquisition failure")
	}
	tc.mu.Unlock()
}

func TestRawRotateRetryDelay(t *testing.T) {
	const maxAge = 60 * time.Second
	want := []time.Duration{
		2 * time.Second,
		4 * time.Second,
		8 * time.Second,
		16 * time.Second,
		30 * time.Second,
		30 * time.Second,
	}
	for i, w := range want {
		if got := rawRotateRetryDelay(2*time.Second, maxAge, i+1); got != w {
			t.Fatalf("failures=%d: got %v, want %v", i+1, got, w)
		}
	}
}
