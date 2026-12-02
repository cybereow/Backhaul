package handlers

import (
	"bytes"
	"io"
	"net"
	"testing"
	"time"
)

type mockReadChunk struct {
	data []byte
	err  error
}

type mockChunkConn struct {
	chunks []mockReadChunk
	reads  int
}

func (m *mockChunkConn) Read(p []byte) (int, error) {
	m.reads++
	if len(m.chunks) == 0 {
		return 0, io.EOF
	}
	c := m.chunks[0]
	m.chunks = m.chunks[1:]
	n := copy(p, c.data)
	return n, c.err
}

func (m *mockChunkConn) Write(p []byte) (int, error)        { return len(p), nil }
func (m *mockChunkConn) Close() error                       { return nil }
func (m *mockChunkConn) LocalAddr() net.Addr                { return &net.TCPAddr{} }
func (m *mockChunkConn) RemoteAddr() net.Addr               { return &net.TCPAddr{} }
func (m *mockChunkConn) SetDeadline(t time.Time) error      { return nil }
func (m *mockChunkConn) SetReadDeadline(t time.Time) error  { return nil }
func (m *mockChunkConn) SetWriteDeadline(t time.Time) error { return nil }

func TestDetachedRawConnCoalescesSmallReadsAndTriggersQuickAck(t *testing.T) {
	payload := make([]byte, 43)
	for i := range payload {
		payload[i] = byte(i + 1)
	}
	mc := &mockChunkConn{
		chunks: []mockReadChunk{{data: payload}},
	}
	var quickAcks int
	dc := NewDetachedRawConn(mc, nil, nil)
	dc.quickAck = func() { quickAcks++ }

	hdr := make([]byte, 3)
	n1, err := dc.Read(hdr)
	if err != nil || n1 != 3 {
		t.Fatalf("first Read = (%d, %v), want (3, nil)", n1, err)
	}
	body := make([]byte, 40)
	n2, err := dc.Read(body)
	if err != nil || n2 != 40 {
		t.Fatalf("second Read = (%d, %v), want (40, nil)", n2, err)
	}
	if !bytes.Equal(hdr, payload[:3]) || !bytes.Equal(body, payload[3:]) {
		t.Fatalf("payload mismatch")
	}
	if mc.reads != 1 {
		t.Fatalf("underlying Read calls = %d, want 1", mc.reads)
	}
	if quickAcks != 1 {
		t.Fatalf("quickAck calls = %d, want 1", quickAcks)
	}
}

func TestDetachedRawConnBulkBypassAndNoQuickAck(t *testing.T) {
	bulk := make([]byte, 4096)
	for i := range bulk {
		bulk[i] = byte(i)
	}
	mc := &mockChunkConn{
		chunks: []mockReadChunk{{data: bulk}},
	}
	var quickAcks int
	dc := NewDetachedRawConn(mc, nil, nil)
	dc.quickAck = func() { quickAcks++ }

	out := make([]byte, 4096)
	n, err := dc.Read(out)
	if err != nil || n != 4096 {
		t.Fatalf("bulk Read = (%d, %v), want (4096, nil)", n, err)
	}
	if !bytes.Equal(out, bulk) {
		t.Fatalf("bulk data mismatch")
	}
	if mc.reads != 1 {
		t.Fatalf("underlying Read calls = %d, want 1", mc.reads)
	}
	if quickAcks != 0 {
		t.Fatalf("quickAck calls = %d, want 0", quickAcks)
	}
}

func TestDetachedRawConnDeliversTrailingEOF(t *testing.T) {
	mc := &mockChunkConn{
		chunks: []mockReadChunk{{data: []byte("hello"), err: io.EOF}},
	}
	dc := NewDetachedRawConn(mc, nil, nil)

	buf := make([]byte, 2)
	n, err := dc.Read(buf)
	if err != nil || n != 2 || string(buf) != "he" {
		t.Fatalf("first Read = (%d, %q, %v), want (2, 'he', nil)", n, buf, err)
	}
	rest := make([]byte, 10)
	n, err = dc.Read(rest)
	if err != nil || n != 3 || string(rest[:n]) != "llo" {
		t.Fatalf("second Read = (%d, %q, %v), want (3, 'llo', nil)", n, rest[:n], err)
	}
	n, err = dc.Read(rest)
	if n != 0 || err != io.EOF {
		t.Fatalf("third Read = (%d, %v), want (0, io.EOF)", n, err)
	}
	select {
	case <-dc.DeadCh():
	default:
		t.Fatal("expected DeadCh to be closed after EOF")
	}
}
