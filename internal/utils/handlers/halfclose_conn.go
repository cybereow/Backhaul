package handlers

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"
)

// Half-close envelope: per-stream framing layered above one smux stream, so a
// plain smux flow can signal a directional EOF (END) without closing the
// reverse direction. smux.Stream has no CloseWrite, so without this the
// closeWrite hook in tcp_handler.go falls back to a full Close, which truncates
// any reply still in flight (see plan 024).
//
//	record := type (1 byte) | length (2 bytes, big-endian) | payload (length bytes)
//	  0x01 DATA   length 1..32768  application bytes
//	  0x02 END    length 0         sender sends no more DATA (directional EOF)
//	  0x03 ABORT  length 0         sender abandons the stream; receiver fails loudly
//	  0x04 ACK    length 8         cumulative payload offset (big-endian) the sender
//	                               of this record has delivered to its application;
//	                               only used by resumable flows (see SetAckHandler)
//
// Every receiver-side violation is a protocol error: the stream is closed and
// Read reports an error wrapping io.ErrUnexpectedEOF, never a clean io.EOF.
const (
	hcData      byte = 0x01
	hcEnd       byte = 0x02
	hcAbort     byte = 0x03
	hcAck       byte = 0x04
	hcRawSwitch byte = 0x05

	hcHeaderLen = 3
	// hcMaxData is chosen so that a full record is exactly 32768 bytes on the wire
	// (header included): one smux frame at the stock frame size, and a power of two.
	// That matters twice. A record that is a little more than the frame size spills
	// a tiny second frame (doubling frames and writes: about 8% of bulk throughput).
	// And smux's flow control only runs at its best when the sizes of the writes
	// divide the stream window evenly; any other size settles into a pattern where
	// the sender waits a whole round trip for every half window, halving the rate of
	// a single flow over a long path (measured: 100 MB/s against 195 MB/s at
	// 80 ms RTT with a 16 MiB window). Plain flows get the good pattern by accident
	// (64 KiB reads), so resumable ones must too: see HalfCloseReadSize.
	hcMaxData = 32768 - hcHeaderLen

	// hcMaxDataRecv is the largest DATA payload accepted: the 32768 earlier builds
	// wrote, though this one writes at most hcMaxData.
	hcMaxDataRecv = 32768

	// HalfCloseRecordSize is the largest record the envelope writes (header plus a
	// full DATA payload), the smux frame size it fits in.
	HalfCloseRecordSize = hcHeaderLen + hcMaxData

	// HalfCloseReadSize is how much a pump reads from the app before writing it to an
	// enveloped tunnel: exactly two full records, 64 KiB on the wire, the same write
	// size a plain flow produces (see hcMaxData).
	HalfCloseReadSize = 2 * hcMaxData

	// hcAbortTimeout bounds the best-effort ABORT written by Close, so a peer
	// that stopped reading cannot wedge teardown.
	hcAbortTimeout = 500 * time.Millisecond
)

// errHalfCloseAborted is what Read returns once the peer sent ABORT.
var errHalfCloseAborted = errors.New("halfclose: peer aborted the stream")

// ErrHalfCloseRawSwitch is returned by Read once the peer sends hcRawSwitch,
// handing the underlying socket over to raw unframed streaming (e.g. splice(2)).
var ErrHalfCloseRawSwitch = errors.New("halfclose: peer switched to raw stream")

// hcBufPool holds header+payload scratch buffers: each record must reach the
// smux stream in ONE Write call, which costs one copy of the payload.
var hcBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, hcHeaderLen+hcMaxData)
		return &b
	},
}

// halfCloseConn implements the envelope over a net.Conn (a smux stream).
//
// One reader and one writer may run concurrently; CloseWrite, Close and
// AbortWrite are safe from any goroutine. It deliberately does not implement
// io.WriterTo/io.ReaderFrom, so pickCopyMode keeps using the pooled copy path
// and the envelope cannot be bypassed.
type halfCloseConn struct {
	net.Conn

	// Read side, guarded by rmu. hdr/hdrN and remaining survive a read
	// timeout, so a retry resumes exactly where it stopped.
	rmu       sync.Mutex
	hdr       [hcHeaderLen]byte
	hdrN      int
	remaining int   // unread payload bytes of the current DATA record
	rerr      error // sticky terminal read result (io.EOF after END)
	inAck     bool  // the current record is an ACK whose payload is being read
	ackBuf    [8]byte
	ackN      int

	// wmu serializes Write, CloseWrite and the ABORT sent by Close.
	wmu sync.Mutex

	// mu guards the state below. sendEnded is only set after END has been
	// written, so the "both ended" close can never overtake an unsent END.
	mu             sync.Mutex
	allowRawSwitch bool
	sendEnded      bool
	sendAborted    bool
	sendRaw        bool
	recvEnded      bool
	recvRaw        bool
	closed         bool  // Close called or stream failed; further I/O fails
	wpoison        error // a record was cut short mid-write: framing is lost

	ackFn     func(uint64) // receiver of the peer's ACK records; nil = ACKs are a protocol error
	serveOnce sync.Once
	closeOnce sync.Once
	closeErr  error
}

// NewHalfCloseConn wraps stream (one smux stream) in the half-close envelope.
// Both peers must wrap their end of the stream.
func NewHalfCloseConn(stream net.Conn) net.Conn {
	return newHalfCloseConn(stream)
}

func newHalfCloseConn(stream net.Conn) *halfCloseConn {
	return &halfCloseConn{Conn: stream}
}

// PeerClosed is closed once the peer has closed the stream under the envelope,
// or the stream is gone; nil when the stream cannot tell (not a smux stream).
// This is the stream's own end, not the envelope's END, which only ends the
// peer's data and may have come long before.
func (c *halfCloseConn) PeerClosed() <-chan struct{} {
	st, ok := c.Conn.(interface {
		FinCh() <-chan struct{}
		GetDieCh() <-chan struct{}
	})
	if !ok {
		return nil
	}
	gone := make(chan struct{})
	go func() {
		select {
		case <-st.FinCh():
		case <-st.GetDieCh():
		}
		close(gone)
	}()
	return gone
}

func isTimeout(err error) bool {
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

func (c *halfCloseConn) isClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

// closeStream closes the underlying smux stream exactly once.
func (c *halfCloseConn) closeStream() error {
	c.closeOnce.Do(func() { c.closeErr = c.Conn.Close() })
	return c.closeErr
}

// fail records a terminal read error and closes the stream (reader only).
func (c *halfCloseConn) fail(err error) {
	c.rerr = err
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	c.closeStream()
}

// readFailed turns an underlying read error into the terminal Read error.
func (c *halfCloseConn) readFailed(err error, what string) {
	switch {
	case c.isClosed():
		err = net.ErrClosed
	case errors.Is(err, io.EOF):
		err = fmt.Errorf("halfclose: %s before END: %w", what, io.ErrUnexpectedEOF)
	}
	c.fail(err)
}

// readHeader accumulates one record header and acts on it. On success either
// remaining>0 (DATA) or rerr is set (END/ABORT/violation); a timeout leaves the
// partial header in place.
func (c *halfCloseConn) readHeader() error {
	for c.hdrN < hcHeaderLen {
		n, err := c.Conn.Read(c.hdr[c.hdrN:])
		c.hdrN += n
		if err != nil && c.hdrN < hcHeaderLen {
			if isTimeout(err) {
				return err
			}
			what := "stream ended"
			if c.hdrN > 0 {
				what = "stream ended inside a record header"
			}
			c.readFailed(err, what)
			return nil
		}
	}
	typ, length := c.hdr[0], int(binary.BigEndian.Uint16(c.hdr[1:]))
	c.hdrN = 0
	switch {
	case typ == hcData && length >= 1 && length <= hcMaxDataRecv:
		c.remaining = length
	case typ == hcAck && length == 8 && c.hasAckFn():
		c.inAck, c.ackN = true, 0
	case typ == hcEnd && length == 0:
		c.rerr = io.EOF
		c.mu.Lock()
		c.recvEnded = true
		both := c.sendEnded
		c.mu.Unlock()
		if c.hasAckFn() {
			// The peer will not send data any more, but it still acks ours (and
			// the ACK for this very END is on its way): keep the stream parsed for
			// those records. A stream with ACKs is closed by its owner once
			// everything is acknowledged, not when both ENDs are through.
			c.startServe()
		} else if both {
			c.closeStream()
		}
	case typ == hcAbort && length == 0:
		c.fail(errHalfCloseAborted)
	case typ == hcRawSwitch && length == 0 && c.rawSwitchAllowed():
		c.rerr = ErrHalfCloseRawSwitch
		c.mu.Lock()
		c.recvRaw = true
		c.mu.Unlock()
	default:
		c.fail(fmt.Errorf("halfclose: protocol error (type 0x%02x, length %d): %w", typ, length, io.ErrUnexpectedEOF))
	}
	return nil
}

func (c *halfCloseConn) rawSwitchAllowed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.allowRawSwitch
}

// AllowRawSwitch authorizes this half-close envelope to accept incoming
// hcRawSwitch records (for RAW3 flows where splice offload is permitted).
func (c *halfCloseConn) AllowRawSwitch() {
	c.mu.Lock()
	c.allowRawSwitch = true
	c.mu.Unlock()
}

// SendPoisoned reports whether a previous partial write left the framed stream
// desynchronized (so replay cannot safely assume zero bytes hit the wire).
func (c *halfCloseConn) SendPoisoned() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.wpoison != nil
}

func (c *halfCloseConn) hasAckFn() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ackFn != nil
}

// SetAckHandler registers the receiver of the peer's ACK records (offset =
// payload bytes the peer has delivered to its application). It is called from
// whichever goroutine parses the stream, so it must not block. Without a handler
// an ACK is a protocol error, as before. Set it before the first Read.
func (c *halfCloseConn) SetAckHandler(fn func(uint64)) {
	c.mu.Lock()
	c.ackFn = fn
	ended := c.recvEnded
	c.mu.Unlock()
	if ended {
		c.startServe()
	}
}

// ServeAcks parses the stream for ACK and END records when no reader owns its
// receive side (the flow's download direction already ended), until the stream
// ends. Idempotent, and a no-op without an ACK handler.
func (c *halfCloseConn) ServeAcks() {
	if c.hasAckFn() {
		c.startServe()
	}
}

func (c *halfCloseConn) startServe() {
	c.serveOnce.Do(func() { go c.serve() })
}

// serve is the parser for a stream nobody Reads: the peer's data direction is over
// (or was never read), so only ACK, END and ABORT are valid.
func (c *halfCloseConn) serve() {
	var hdr [hcHeaderLen]byte
	var payload [8]byte
	for {
		if _, err := io.ReadFull(c.Conn, hdr[:]); err != nil {
			return // closed, reset or ended: the flow's own pumps classify that
		}
		typ, length := hdr[0], int(binary.BigEndian.Uint16(hdr[1:]))
		switch {
		case typ == hcAck && length == 8:
			if _, err := io.ReadFull(c.Conn, payload[:]); err != nil {
				return
			}
			if fn := c.ackHandler(); fn != nil {
				fn(binary.BigEndian.Uint64(payload[:]))
			}
		case typ == hcEnd && length == 0:
			c.mu.Lock()
			c.recvEnded = true
			c.mu.Unlock()
		default: // DATA after END, ABORT, or garbage: nothing more is worth reading
			c.mu.Lock()
			c.closed = true
			c.mu.Unlock()
			c.closeStream()
			return
		}
	}
}

func (c *halfCloseConn) ackHandler() func(uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ackFn
}

// readAck accumulates the 8-byte payload of the current ACK record and hands it
// to the handler; a timeout leaves the partial payload in place.
func (c *halfCloseConn) readAck() error {
	for c.ackN < len(c.ackBuf) {
		n, err := c.Conn.Read(c.ackBuf[c.ackN:])
		c.ackN += n
		if err != nil && c.ackN < len(c.ackBuf) {
			if isTimeout(err) {
				return err
			}
			c.readFailed(err, "stream ended inside an ACK record")
			return nil
		}
	}
	c.inAck = false
	if fn := c.ackHandler(); fn != nil {
		fn(binary.BigEndian.Uint64(c.ackBuf[:]))
	}
	return nil
}

// SendAck tells the peer how many payload bytes this end has delivered to its
// application. Unlike data it is still allowed after this end's END: the other
// direction keeps flowing and needs its acks.
func (c *halfCloseConn) SendAck(off uint64) error {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	c.mu.Lock()
	switch {
	case c.closed || c.sendAborted || c.sendRaw:
		c.mu.Unlock()
		return net.ErrClosed
	case c.wpoison != nil:
		err := c.wpoison
		c.mu.Unlock()
		return err
	}
	c.mu.Unlock()
	var rec [hcHeaderLen + 8]byte
	rec[0] = hcAck
	binary.BigEndian.PutUint16(rec[1:], 8)
	binary.BigEndian.PutUint64(rec[hcHeaderLen:], off)
	w, err := c.Conn.Write(rec[:])
	if err != nil {
		err = c.writeErr(err)
		if w > 0 {
			c.mu.Lock()
			c.wpoison = err
			c.mu.Unlock()
		}
		return err
	}
	return nil
}

// Read returns application bytes from DATA records, io.EOF after END, and an
// error (never io.EOF) for ABORT, a violation, or a stream that ended without END.
func (c *halfCloseConn) Read(p []byte) (int, error) {
	c.rmu.Lock()
	defer c.rmu.Unlock()
	for {
		if c.rerr != nil {
			return 0, c.rerr
		}
		if c.isClosed() {
			return 0, net.ErrClosed
		}
		if len(p) == 0 {
			return 0, nil
		}
		if c.inAck {
			if err := c.readAck(); err != nil {
				return 0, err
			}
			continue
		}
		if c.remaining == 0 {
			if err := c.readHeader(); err != nil {
				return 0, err
			}
			continue
		}
		n, err := c.Conn.Read(p[:min(len(p), c.remaining)])
		c.remaining -= n
		if err != nil && !isTimeout(err) {
			c.readFailed(err, "stream ended inside a record")
			if n > 0 {
				return n, nil // the error is delivered by the next Read
			}
			return 0, c.rerr
		}
		if n > 0 {
			return n, nil
		}
		if err != nil {
			return 0, err
		}
	}
}

// writeErr maps an underlying write error. smux reports a peer-closed stream
// as io.EOF, which a Write must not return.
func (c *halfCloseConn) writeErr(err error) error {
	switch {
	case c.isClosed():
		return net.ErrClosed
	case errors.Is(err, io.EOF):
		return fmt.Errorf("halfclose: peer closed the stream: %w", io.ErrClosedPipe)
	}
	return err
}

// sendErr reports why nothing more may be written, or nil.
func (c *halfCloseConn) sendErr() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch {
	case c.closed || c.sendEnded || c.sendAborted || c.sendRaw:
		return net.ErrClosed
	case c.wpoison != nil:
		return c.wpoison
	}
	return nil
}

type recordWriter interface {
	WriteRecord(hdr, payload []byte) (int, error)
}

// Write sends p as ceil(len(p)/32765) DATA records, each one stream Write.
func (c *halfCloseConn) Write(p []byte) (int, error) {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	if err := c.sendErr(); err != nil {
		return 0, err
	}
	if len(p) == 0 {
		return 0, nil
	}
	if rw, ok := c.Conn.(recordWriter); ok {
		var hdr [hcHeaderLen]byte
		hdr[0] = hcData
		done := 0
		for done < len(p) {
			n := min(len(p)-done, hcMaxData)
			binary.BigEndian.PutUint16(hdr[1:], uint16(n))
			w, err := rw.WriteRecord(hdr[:], p[done:done+n])
			if err != nil {
				err = c.writeErr(err)
				if w > 0 {
					c.mu.Lock()
					c.wpoison = err
					c.mu.Unlock()
				}
				return done, err
			}
			done += n
		}
		return done, nil
	}
	bp := hcBufPool.Get().(*[]byte)
	// A failed Write may leave the buffer queued inside the stream's session (smux
	// returns early when the session dies, while its send loop can still be copying
	// from the buffer), so only a buffer whose every write completed goes back to
	// the pool.
	clean := true
	defer func() {
		if clean {
			hcBufPool.Put(bp)
		}
	}()
	buf := *bp
	done := 0
	for done < len(p) {
		n := min(len(p)-done, hcMaxData)
		buf[0] = hcData
		binary.BigEndian.PutUint16(buf[1:], uint16(n))
		copy(buf[hcHeaderLen:], p[done:done+n])
		w, err := c.Conn.Write(buf[:hcHeaderLen+n])
		if err != nil {
			clean = false
			err = c.writeErr(err)
			if w > 0 {
				// A partial record is on the wire: any further record would be
				// parsed as its payload and silently corrupt the stream.
				c.mu.Lock()
				c.wpoison = err
				c.mu.Unlock()
			}
			return done, err
		}
		done += n
	}
	return done, nil
}

// RawConn returns the underlying net.Conn for direct raw/splice handoff.
func (c *halfCloseConn) RawConn() net.Conn {
	return c.Conn
}

// SwitchSendToRaw writes hcRawSwitch on the send side and transitions the send
// direction to unframed raw bytes, returning the underlying net.Conn.
func (c *halfCloseConn) SwitchSendToRaw() (net.Conn, error) {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	c.mu.Lock()
	switch {
	case c.closed || c.sendEnded || c.sendAborted || c.sendRaw:
		c.mu.Unlock()
		return nil, net.ErrClosed
	case c.wpoison != nil:
		err := c.wpoison
		c.mu.Unlock()
		return nil, err
	}
	c.mu.Unlock()

	w, err := c.Conn.Write([]byte{hcRawSwitch, 0, 0})
	if err != nil {
		err = c.writeErr(err)
		if w > 0 {
			c.mu.Lock()
			c.wpoison = err
			c.mu.Unlock()
		}
		return nil, err
	}
	c.mu.Lock()
	c.sendRaw = true
	c.mu.Unlock()
	return c.Conn, nil
}

// CloseWrite sends END once (idempotent) and leaves the reverse direction
// open. The stream is only closed when the receive side has already ended.
func (c *halfCloseConn) CloseWrite() error {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	c.mu.Lock()
	switch {
	case c.sendEnded:
		c.mu.Unlock()
		return nil
	case c.sendRaw:
		c.sendEnded = true
		c.mu.Unlock()
		closeWrite(c.Conn)
		return nil
	case c.closed || c.sendAborted:
		c.mu.Unlock()
		return net.ErrClosed
	case c.wpoison != nil:
		err := c.wpoison
		c.mu.Unlock()
		return err
	}
	c.mu.Unlock()

	if _, err := c.Conn.Write([]byte{hcEnd, 0, 0}); err != nil {
		return c.writeErr(err)
	}
	c.mu.Lock()
	c.sendEnded = true
	both := c.recvEnded
	c.mu.Unlock()
	if both && !c.hasAckFn() { // with ACKs the owner closes it once all is acknowledged
		c.closeStream()
	}
	return nil
}

// sendAbort writes a best-effort ABORT unless the send side already ended,
// aborted or lost framing. The caller holds wmu.
func (c *halfCloseConn) sendAbort() {
	c.mu.Lock()
	skip := c.sendEnded || c.sendAborted || c.sendRaw || c.wpoison != nil
	c.sendAborted = true
	c.mu.Unlock()
	if skip {
		return
	}
	_ = c.Conn.SetWriteDeadline(time.Now().Add(hcAbortTimeout))
	_, _ = c.Conn.Write([]byte{hcAbort, 0, 0})
}

// Close is a full close and is idempotent. While the send side is still open it
// first sends ABORT, so the peer's Read fails instead of reporting a clean end;
// the ABORT is skipped when a Write is in flight (it would block), and the
// stream close then unblocks that Write and any blocked Read.
func (c *halfCloseConn) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	c.mu.Unlock()
	if c.wmu.TryLock() {
		c.sendAbort()
		c.wmu.Unlock()
	}
	return c.closeStream()
}

// Drop closes the stream without sending ABORT: the flow carried on it is not
// over, only this tunnel is, and the peer must not take it for the flow's death.
func (c *halfCloseConn) Drop() {
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	_ = c.closeStream()
}

// GracefulRelease closes a cleanly swapped-off tunnel without sending ABORT.
// When the underlying connection supports GracefulRelease (DetachedRawConn), it
// half-closes and drains it so the kernel does not emit a TCP RST.
func (c *halfCloseConn) GracefulRelease(abortCh <-chan struct{}) {
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	if gr, ok := c.Conn.(interface{ GracefulRelease(<-chan struct{}) }); ok {
		c.closeOnce.Do(func() { gr.GracefulRelease(abortCh) })
		return
	}
	_ = c.closeStream()
}

// AbortWrite is the loud teardown transferData uses after a mid-copy error.
func (c *halfCloseConn) AbortWrite() {
	_ = c.Close()
}
