//go:build linux
// +build linux

package network

import (
	"net"
	"testing"

	"github.com/gobwas/ws"
	"golang.org/x/sys/unix"
)

func TestClampContainerSocketUnwrapsWebSocketConn(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	srvCh := make(chan net.Conn, 1)
	go func() {
		c, err := ln.Accept()
		if err == nil {
			srvCh <- c
		}
	}()

	cli, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()

	srv := <-srvCh
	defer srv.Close()

	wsConn := NewWebSocketConn(srv, ws.StateServerSide, nil)
	const wantClamp = 256 << 10
	ClampContainerSocket(wsConn, wantClamp, 0)

	tcp, ok := unwrapTuneTCPConn(wsConn)
	if !ok {
		t.Fatal("unwrapTCPConn failed on *WebSocketConn")
	}
	raw, err := tcp.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var got int
	var sockErr error
	if err := raw.Control(func(fd uintptr) {
		got, sockErr = unix.GetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_WINDOW_CLAMP)
	}); err != nil {
		t.Fatal(err)
	}
	if sockErr != nil {
		t.Fatalf("GetsockoptInt(TCP_WINDOW_CLAMP): %v", sockErr)
	}
	if got <= 0 {
		t.Fatalf("TCP_WINDOW_CLAMP = %d, want > 0", got)
	}
}
