//go:build linux
// +build linux

package network

import (
	"net"
	"testing"
	"time"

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

func TestClampLowRTTContainerSocket(t *testing.T) {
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

	if _, applied := ClampLowRTTContainerSocket(srv, 128<<10, 0); applied {
		t.Fatal("expected applied=false when maxRTT==0")
	}

	rtt, applied := ClampLowRTTContainerSocket(srv, 128<<10, 10*time.Millisecond)
	if !applied {
		t.Fatalf("expected applied=true on loopback (rtt=%v)", rtt)
	}

	tcp, ok := unwrapTuneTCPConn(srv)
	if !ok {
		t.Fatal("unwrapTuneTCPConn failed")
	}
	raw, err := tcp.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var rcvGot, sndGot int
	var rcvErr, sndErr error
	if err := raw.Control(func(fd uintptr) {
		rcvGot, rcvErr = unix.GetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_RCVBUF)
		sndGot, sndErr = unix.GetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_SNDBUF)
	}); err != nil {
		t.Fatal(err)
	}
	if rcvErr != nil || sndErr != nil {
		t.Fatalf("GetsockoptInt errors: rcv=%v snd=%v", rcvErr, sndErr)
	}
	if rcvGot <= 0 || sndGot <= 0 {
		t.Fatalf("expected positive SO_RCVBUF/SO_SNDBUF, got (%d, %d)", rcvGot, sndGot)
	}
}
