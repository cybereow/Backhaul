package transport

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gobwas/ws"
	"github.com/musix/backhaul/config"
	"github.com/musix/backhaul/internal/utils/handlers"
	"github.com/musix/backhaul/internal/utils/network"
	"github.com/sirupsen/logrus"
)

func TestIsRawProbeUnsupportedHTTP(t *testing.T) {
	transient := []int{
		http.StatusTooManyRequests,
		http.StatusInternalServerError,
		http.StatusBadGateway,
		http.StatusServiceUnavailable,
		http.StatusGatewayTimeout,
	}
	for _, code := range transient {
		err := &network.DialHTTPError{StatusCode: code, Err: errors.New("unexpected HTTP response status")}
		if isRawProbeUnsupportedHTTP(err) {
			t.Fatalf("status %d treated as unsupported, want transient", code)
		}
	}

	unsupported := []int{
		http.StatusBadRequest,
		http.StatusUnauthorized,
		http.StatusForbidden,
		http.StatusNotFound,
		http.StatusMethodNotAllowed,
		http.StatusNotImplemented,
	}
	for _, code := range unsupported {
		err := &network.DialHTTPError{StatusCode: code, Err: errors.New("unexpected HTTP response status")}
		if !isRawProbeUnsupportedHTTP(err) {
			t.Fatalf("status %d treated as transient, want unsupported", code)
		}
	}
}

func TestRawProbeRecoversQuicklyAfter503(t *testing.T) {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, handlers.RawProbeSuffix) {
			// Accept tunnel dials triggered after late raw verification cleanly.
			if strings.HasPrefix(r.URL.Path, "/tunnel") {
				c, _, _, err := ws.UpgradeHTTP(r, w)
				if err == nil {
					c.Close()
				}
				return
			}
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		if attempts.Add(1) == 1 {
			http.Error(w, "service unavailable", http.StatusServiceUnavailable)
			return
		}
		netConn, brw, _, err := ws.UpgradeHTTP(r, w)
		if err != nil {
			return
		}
		wsConn := network.NewWebSocketConn(netConn, ws.StateServerSide, brw.Reader)
		defer wsConn.Close()
		_ = wsConn.WriteMessage(network.TextMessage, []byte(handlers.RawProbeMsg))
		left, raw := wsConn.Detach()
		payload := []byte{0xF1, 0x01, 0x02, 0x03}
		for len(payload) < handlers.RawProbeLen {
			payload = append(payload, byte(len(payload)))
		}
		_, _ = raw.Write(payload)
		echo := make([]byte, handlers.RawProbeLen+1)
		_, _ = io.ReadFull(io.MultiReader(bytes.NewReader(left), raw), echo)
	}))
	defer srv.Close()

	addr := strings.TrimPrefix(srv.URL, "http://")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	logger := logrus.New()
	logger.SetOutput(io.Discard)
	c := NewWSClient(ctx, &WsConfig{
		RemoteAddr:       addr,
		Mode:             config.WS,
		DialTimeOut:      2 * time.Second,
		KeepAlive:        5 * time.Second,
		RetryInterval:    50 * time.Millisecond,
		RawProbeInterval: 5 * time.Minute,
		ConnPoolSize:     1,
	}, logger)

	c.gen.start(c.rawProbeLoop)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if c.rawVerified(0) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("raw probe did not recover within 2s after initial 503 (attempts=%d)", attempts.Load())
}

func TestRawProbeTransient503PreservesVerified(t *testing.T) {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, handlers.RawProbeSuffix) {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		if attempts.Add(1) >= 2 {
			http.Error(w, "service unavailable", http.StatusServiceUnavailable)
			return
		}
		netConn, brw, _, err := ws.UpgradeHTTP(r, w)
		if err != nil {
			return
		}
		wsConn := network.NewWebSocketConn(netConn, ws.StateServerSide, brw.Reader)
		defer wsConn.Close()
		_ = wsConn.WriteMessage(network.TextMessage, []byte(handlers.RawProbeMsg))
		left, raw := wsConn.Detach()
		payload := []byte{0xF1, 0x01, 0x02, 0x03}
		for len(payload) < handlers.RawProbeLen {
			payload = append(payload, byte(len(payload)))
		}
		_, _ = raw.Write(payload)
		echo := make([]byte, handlers.RawProbeLen+1)
		_, _ = io.ReadFull(io.MultiReader(bytes.NewReader(left), raw), echo)
	}))
	defer srv.Close()

	addr := strings.TrimPrefix(srv.URL, "http://")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	logger := logrus.New()
	logger.SetOutput(io.Discard)
	c := NewWSClient(ctx, &WsConfig{
		RemoteAddr:       addr,
		Mode:             config.WS,
		DialTimeOut:      2 * time.Second,
		KeepAlive:        5 * time.Second,
		RetryInterval:    50 * time.Millisecond,
		RawProbeInterval: 100 * time.Millisecond,
		ConnPoolSize:     1,
	}, logger)

	c.gen.start(c.rawProbeLoop)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if attempts.Load() >= 2 && c.rawVerified(0) {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("transient 503 cleared rawVerified(0) (attempts=%d, verified=%v)", attempts.Load(), c.rawVerified(0))
}

func TestRawProbeWakesImmediatelyOnControlReestablish(t *testing.T) {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, handlers.RawProbeSuffix) {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		attempts.Add(1)
		netConn, brw, _, err := ws.UpgradeHTTP(r, w)
		if err != nil {
			return
		}
		wsConn := network.NewWebSocketConn(netConn, ws.StateServerSide, brw.Reader)
		defer wsConn.Close()
		_ = wsConn.WriteMessage(network.TextMessage, []byte(handlers.RawProbeMsg))
		left, raw := wsConn.Detach()
		payload := []byte{0xF1, 0x01, 0x02, 0x03}
		for len(payload) < handlers.RawProbeLen {
			payload = append(payload, byte(len(payload)))
		}
		_, _ = raw.Write(payload)
		echo := make([]byte, handlers.RawProbeLen+1)
		_, _ = io.ReadFull(io.MultiReader(bytes.NewReader(left), raw), echo)
	}))
	defer srv.Close()

	addr := strings.TrimPrefix(srv.URL, "http://")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	logger := logrus.New()
	logger.SetOutput(io.Discard)
	c := NewWSClient(ctx, &WsConfig{
		RemoteAddr:       addr,
		Mode:             config.WS,
		DialTimeOut:      2 * time.Second,
		KeepAlive:        5 * time.Second,
		RetryInterval:    50 * time.Millisecond,
		RawProbeInterval: 10 * time.Minute,
		ConnPoolSize:     1,
	}, logger)

	c.gen.start(c.rawProbeLoop)
	select {
	case <-c.rawFirst:
	case <-time.After(2 * time.Second):
		t.Fatal("initial raw probe did not finish")
	}
	if attempts.Load() != 1 {
		t.Fatalf("expected 1 initial probe, got %d", attempts.Load())
	}

	c.triggerRawProbe()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if attempts.Load() >= 2 {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("triggerRawProbe did not run second probe promptly (attempts=%d)", attempts.Load())
}

func TestRawCapsOnlyAdvertisesOffloadOnWS(t *testing.T) {
	wsClient := &WsTransport{config: &WsConfig{Mode: config.WS}}
	if got := wsClient.rawCaps(); got&handlers.CapRawSpliceOffload == 0 {
		t.Fatalf("WS client rawCaps() = 0x%02x, want CapRawSpliceOffload set", got)
	}
	wssClient := &WsTransport{config: &WsConfig{Mode: config.WSS}}
	got := wssClient.rawCaps()
	if got&handlers.CapRawSpliceOffload != 0 {
		t.Fatalf("WSS client rawCaps() = 0x%02x, must not advertise CapRawSpliceOffload", got)
	}
	if got&(handlers.CapRawResume|handlers.CapRawReplay) != (handlers.CapRawResume | handlers.CapRawReplay) {
		t.Fatalf("WSS client rawCaps() = 0x%02x, must keep CapRawResume|CapRawReplay", got)
	}
}
