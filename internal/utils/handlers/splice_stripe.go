package handlers

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/musix/backhaul/internal/utils/network"
	"github.com/musix/backhaul/internal/web"
	"github.com/sirupsen/logrus"
)

var stripeBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, stripeHdrLen+dynamicPipeCapacity(0))
		return &b
	},
}

const (
	stripeFlagData   byte = 0x01
	stripeFlagEOF    byte = 0x02
	stripeFlagRetire byte = 0x04
	stripeFlagAbort  byte = 0x08

	stripeHdrLen      = 13 // flags(1) + seq(8) + length(4)
	stripeMaxChunkLen = 16 << 20
)

// SpliceStripeConfig configures a SpliceStripePump.
type SpliceStripeConfig struct {
	ChunkCap   int
	MaxConnAge time.Duration
	RequestLeg func(ctx context.Context, dir network.DialDirection) (net.Conn, time.Time, error)
	Usage      *web.Usage
	RemotePort int
	Sniffer    bool
	Logger     *logrus.Logger
}

// SpliceStripeLegSpec describes one initial leg handed to NewSpliceStripePump.
type SpliceStripeLegSpec struct {
	Conn net.Conn
	Born time.Time
	Dir  network.DialDirection // DirAny = bidirectional, DirUpload = send-only, DirDownload = recv-only
}

type stripeJob struct {
	seq     uint64
	n       int
	spliced bool
	bufPtr  *[]byte
	eof     bool
	retire  bool
}

type stripeLeg struct {
	id         uint64
	conn       net.Conn
	writeTCP   *net.TCPConn
	dir        network.DialDirection
	born       time.Time
	pipe       *splicePipe
	jobCh      chan stripeJob
	retireReq   atomic.Bool
	sendRetired atomic.Bool
	recvRetired atomic.Bool
	samples     atomic.Int64
	backoffRun  atomic.Int32
	slowRun     atomic.Int32
}

// SpliceStripePump multiplexes one logical byte stream across multiple raw
// connections using work-stealing chunk scheduling, Linux kernel splice(2)
// pipes (zero payload copy into Go user-space on TCP pairs), kernel-buffered
// in-order reassembly, and dynamic anti-shaping leg rotation.
type SpliceStripePump struct {
	cfg      SpliceStripeConfig
	chunkCap int

	readyMu   sync.Mutex
	readyCond *sync.Cond
	ready     []*stripeLeg

	legsMu    sync.Mutex
	legs      []*stripeLeg
	nextLegID uint64
	sendCount atomic.Int32
	recvCount atomic.Int32

	rxMu           sync.Mutex
	rxCond         *sync.Cond
	nextDeliverSeq uint64
	rxEOF          bool
	rxAborted      bool

	app        net.Conn
	appReadTCP *net.TCPConn
	appWrtTCP  *net.TCPConn

	ctx       context.Context
	cancel    context.CancelFunc
	sendDone  chan struct{}
	done      chan struct{}
	abortOnce sync.Once
	aborted   atomic.Bool
	wg        sync.WaitGroup
	monitorWg sync.WaitGroup
}

// NewSpliceStripePump creates a SpliceStripePump over initialLegs.
func NewSpliceStripePump(cfg SpliceStripeConfig, initialLegs []SpliceStripeLegSpec) *SpliceStripePump {
	chunkCap := dynamicPipeCapacity(cfg.ChunkCap)
	p := &SpliceStripePump{
		cfg:      cfg,
		chunkCap: chunkCap,
		sendDone: make(chan struct{}),
		done:     make(chan struct{}),
	}
	p.readyCond = sync.NewCond(&p.readyMu)
	p.rxCond = sync.NewCond(&p.rxMu)
	for _, spec := range initialLegs {
		if spec.Conn != nil {
			p.registerLeg(spec.Conn, spec.Born, spec.Dir, false)
		}
	}
	return p
}

func (p *SpliceStripePump) registerLeg(conn net.Conn, born time.Time, dir network.DialDirection, startLoops bool) *stripeLeg {
	if born.IsZero() {
		born = time.Now()
	}
	p.legsMu.Lock()
	p.nextLegID++
	id := p.nextLegID
	l := &stripeLeg{
		id:       id,
		conn:     conn,
		writeTCP: unwrapWriteTCPConn(conn),
		dir:      dir,
		born:     born,
		jobCh:    make(chan stripeJob, 1),
	}
	p.legs = append(p.legs, l)
	p.legsMu.Unlock()

	if dir != network.DirDownload {
		p.sendCount.Add(1)
	}
	if dir != network.DirUpload {
		p.recvCount.Add(1)
	}
	if startLoops {
		p.startLegWorkers(l)
	}
	return l
}

// AddLeg hot-adds a new leg to a running SpliceStripePump.
func (p *SpliceStripePump) AddLeg(conn net.Conn, born time.Time, dir network.DialDirection) error {
	if conn == nil {
		return errors.New("splice stripe: nil leg")
	}
	if p.aborted.Load() {
		conn.Close()
		return errors.New("splice stripe: pump aborted")
	}
	select {
	case <-p.done:
		conn.Close()
		return errors.New("splice stripe: pump finished")
	default:
	}
	p.registerLeg(conn, born, dir, true)
	return nil
}

// RetireLeg requests a graceful retirement of leg id (used by tests and monitor).
func (p *SpliceStripePump) RetireLeg(id uint64) bool {
	p.legsMu.Lock()
	defer p.legsMu.Unlock()
	for _, l := range p.legs {
		if l.id == id && !l.sendRetired.Load() {
			l.retireReq.Store(true)
			return true
		}
	}
	return false
}

// LegIDs returns currently registered leg IDs.
func (p *SpliceStripePump) LegIDs() []uint64 {
	p.legsMu.Lock()
	defer p.legsMu.Unlock()
	out := make([]uint64, 0, len(p.legs))
	for _, l := range p.legs {
		if !l.sendRetired.Load() {
			out = append(out, l.id)
		}
	}
	return out
}

// Close aborts the pump and closes all legs and pipes.
func (p *SpliceStripePump) Close() error {
	if p != nil {
		p.abort()
	}
	return nil
}

func (p *SpliceStripePump) abort() {
	p.abortOnce.Do(func() {
		p.aborted.Store(true)
		if p.cancel != nil {
			p.cancel()
		}
		p.rxMu.Lock()
		p.rxAborted = true
		p.rxCond.Broadcast()
		p.rxMu.Unlock()

		p.readyMu.Lock()
		p.readyCond.Broadcast()
		p.readyMu.Unlock()

		if p.app != nil {
			p.app.Close()
		}
		p.legsMu.Lock()
		legs := append([]*stripeLeg(nil), p.legs...)
		p.legsMu.Unlock()
		for _, l := range legs {
			if l.conn != nil {
				l.conn.Close()
			}
		}
	})
}

func (p *SpliceStripePump) startLegWorkers(l *stripeLeg) {
	if l.dir != network.DirDownload {
		if p.appReadTCP != nil && l.writeTCP != nil {
			if pipe, err := newSplicePipe(p.chunkCap); err == nil {
				l.pipe = pipe
			}
		}
		p.wg.Add(1)
		go p.runSendLeg(l)
	}
	if l.dir != network.DirUpload {
		p.wg.Add(1)
		go p.runRecvLeg(l)
	}
}

// RunDirect runs the striped pump directly over app until both directions
// complete or ctx is cancelled. It implements DirectPump for PumpSwapper.
func (p *SpliceStripePump) RunDirect(ctx context.Context, app net.Conn) {
	if app == nil {
		close(p.done)
		p.abort()
		return
	}
	p.ctx, p.cancel = context.WithCancel(ctx)
	p.app = app
	p.appReadTCP = unwrapTCPConn(app)
	p.appWrtTCP = unwrapWriteTCPConn(app)

	go func() {
		select {
		case <-p.ctx.Done():
			p.abort()
		case <-p.done:
		}
	}()

	p.legsMu.Lock()
	initial := append([]*stripeLeg(nil), p.legs...)
	p.legsMu.Unlock()
	if len(initial) == 0 {
		close(p.done)
		p.abort()
		return
	}
	for _, l := range initial {
		p.startLegWorkers(l)
	}

	p.wg.Add(1)
	go p.runAppReader()

	if p.cfg.RequestLeg != nil {
		p.monitorWg.Add(1)
		go p.runMonitor()
	}

	p.wg.Wait()
	if p.cfg.Logger != nil {
		p.cfg.Logger.Debugf("splice stripe RunDirect finished (aborted=%v, rxEOF=%v)", p.aborted.Load(), p.rxEOF)
	}
	close(p.done)
	p.monitorWg.Wait()
	p.abort()
}

func (p *SpliceStripePump) pushReady(l *stripeLeg) {
	p.readyMu.Lock()
	p.ready = append(p.ready, l)
	p.readyCond.Signal()
	p.readyMu.Unlock()
}

func (p *SpliceStripePump) runAppReader() {
	defer p.wg.Done()
	var nextSeq uint64

	popReady := func(forEOF bool) (*stripeLeg, bool) {
		p.readyMu.Lock()
		for {
			for len(p.ready) == 0 && !p.aborted.Load() && p.ctx.Err() == nil {
				p.readyCond.Wait()
			}
			if p.aborted.Load() || p.ctx.Err() != nil {
				p.readyMu.Unlock()
				return nil, false
			}

			// Retire any marked leg while at least one sibling send leg remains.
			kept := p.ready[:0]
			for _, l := range p.ready {
				if l == nil {
					continue
				}
				if l.retireReq.Load() && p.sendCount.Load() > 1 {
					select {
					case l.jobCh <- stripeJob{retire: true}:
					case <-p.ctx.Done():
						p.readyMu.Unlock()
						return nil, false
					}
					continue
				}
				kept = append(kept, l)
			}
			p.ready = kept
			if len(p.ready) == 0 {
				continue
			}

			// Pick the ready leg with the lowest kernel backlog/cwnd ratio.
			bestIdx := 0
			var bestScore float64
			var bestTP network.TCPPath
			var bestCwnd uint64
			bestOK := false
			for i, l := range p.ready {
				tp, ok := network.TCPPathInfo(l.conn)
				var score float64
				var cwndBytes uint64
				if ok {
					cwndBytes = uint64(tp.Cwnd) * uint64(tp.MSS)
					if cwndBytes < uint64(p.chunkCap) {
						cwndBytes = uint64(p.chunkCap)
					}
					backlog := uint64(tp.NotSent) + uint64(tp.Unacked)*uint64(tp.MSS)
					score = float64(backlog) / float64(cwndBytes)
				}
				if i == 0 || score < bestScore || (score == bestScore && ok && bestOK && tp.RTT < bestTP.RTT) {
					bestIdx = i
					bestScore = score
					bestTP = tp
					bestCwnd = cwndBytes
					bestOK = ok
				}
			}

			// On WAN hops (RTT >= 5ms), if even the lightest ready leg already has
			// a full cwnd of unsent bytes queued in the kernel, wait a fraction of
			// its live RTT before enqueueing another chunk so we saturate BDP
			// without building multi-megabyte send-queue bufferbloat.
			if !forEOF && bestOK && bestTP.RTT >= 5*time.Millisecond && uint64(bestTP.NotSent) >= bestCwnd {
				waitStep := bestTP.RTT / 4
				if waitStep < time.Millisecond {
					waitStep = time.Millisecond
				} else if waitStep > 15*time.Millisecond {
					waitStep = 15 * time.Millisecond
				}
				p.readyMu.Unlock()
				timer := time.NewTimer(waitStep)
				select {
				case <-timer.C:
				case <-p.ctx.Done():
					timer.Stop()
					return nil, false
				}
				p.readyMu.Lock()
				continue
			}

			chosen := p.ready[bestIdx]
			copy(p.ready[bestIdx:], p.ready[bestIdx+1:])
			p.ready[len(p.ready)-1] = nil
			p.ready = p.ready[:len(p.ready)-1]
			p.readyMu.Unlock()
			return chosen, true
		}
	}

	for {
		l, ok := popReady(false)
		if !ok {
			return
		}

		var n int
		var err error
		var spliced bool
		var bufPtr *[]byte

		if l.pipe != nil && p.appReadTCP != nil {
			n, err = l.pipe.SpliceFromTCP(p.appReadTCP, p.chunkCap)
			if err == nil && n > 0 {
				spliced = true
			}
		} else {
			bufPtr = stripeBufPool.Get().(*[]byte)
			buf := *bufPtr
			maxRead := len(buf) - stripeHdrLen
			if p.chunkCap > 0 && p.chunkCap < maxRead {
				maxRead = p.chunkCap
			}
			n, err = p.app.Read(buf[stripeHdrLen : stripeHdrLen+maxRead])
			if n == 0 && err != nil {
				stripeBufPool.Put(bufPtr)
				bufPtr = nil
			}
		}

		if n > 0 {
			seq := nextSeq
			nextSeq++
			select {
			case l.jobCh <- stripeJob{seq: seq, n: n, spliced: spliced, bufPtr: bufPtr}:
			case <-p.ctx.Done():
				if bufPtr != nil {
					stripeBufPool.Put(bufPtr)
				}
				return
			}
		} else if bufPtr != nil {
			stripeBufPool.Put(bufPtr)
		}

		if err != nil {
			if errors.Is(err, io.EOF) {
				eofLeg, ok := popReady(true)
				if !ok {
					return
				}
				select {
				case eofLeg.jobCh <- stripeJob{seq: nextSeq, eof: true}:
				case <-p.ctx.Done():
				}
				close(p.sendDone)
				return
			}
			if p.cfg.Logger != nil {
				p.cfg.Logger.Debugf("splice stripe appReader err: %v", err)
			}
			p.abort()
			return
		}
	}
}

func (p *SpliceStripePump) sendRetireFrame(l *stripeLeg) {
	if l.sendRetired.CompareAndSwap(false, true) {
		p.sendCount.Add(-1)
		var hdr [stripeHdrLen]byte
		hdr[0] = stripeFlagRetire
		_ = writeFullRaw(l.conn, hdr[:])
		closeWrite(l.conn)
		if l.dir == network.DirUpload || l.recvRetired.Load() {
			l.conn.Close()
		}
	}
}

func (p *SpliceStripePump) runSendLeg(l *stripeLeg) {
	defer p.wg.Done()
	defer func() {
		if l.pipe != nil {
			l.pipe.Close()
		}
	}()

	for {
		if l.retireReq.Load() && p.sendCount.Load() > 1 {
			p.sendRetireFrame(l)
			return
		}

		select {
		case <-p.sendDone:
			p.sendRetireFrame(l)
			return
		case <-p.ctx.Done():
			return
		default:
		}
		p.pushReady(l)

		var job stripeJob
		select {
		case job = <-l.jobCh:
		case <-p.sendDone:
			p.sendRetireFrame(l)
			return
		case <-p.ctx.Done():
			return
		}

		if job.retire {
			p.sendRetireFrame(l)
			return
		}

		var hdr [stripeHdrLen]byte
		if job.eof {
			hdr[0] = stripeFlagEOF
			binary.BigEndian.PutUint64(hdr[1:9], job.seq)
			if err := writeFullRaw(l.conn, hdr[:]); err != nil {
				p.abort()
				return
			}
			closeWrite(l.conn)
			return
		}

		var werr error
		if job.spliced && l.pipe != nil && l.writeTCP != nil {
			hdr[0] = stripeFlagData
			binary.BigEndian.PutUint64(hdr[1:9], job.seq)
			binary.BigEndian.PutUint32(hdr[9:13], uint32(job.n))
			setTCPCork(l.writeTCP, true)
			werr = writeFullRaw(l.conn, hdr[:])
			if werr == nil {
				_, werr = l.pipe.SpliceToTCP(l.writeTCP, job.n)
			}
			setTCPCork(l.writeTCP, false)
		} else if job.bufPtr != nil {
			buf := *job.bufPtr
			buf[0] = stripeFlagData
			binary.BigEndian.PutUint64(buf[1:9], job.seq)
			binary.BigEndian.PutUint32(buf[9:13], uint32(job.n))
			werr = writeFullRaw(l.conn, buf[:stripeHdrLen+job.n])
			stripeBufPool.Put(job.bufPtr)
		}

		if werr != nil {
			if p.cfg.Logger != nil {
				p.cfg.Logger.Debugf("splice stripe sendLeg %d write err: %v", l.id, werr)
			}
			p.abort()
			return
		}

		l.samples.Add(1)
		if p.cfg.Sniffer && p.cfg.Usage != nil {
			p.cfg.Usage.AddOrUpdatePort(p.cfg.RemotePort, uint64(job.n))
		}
	}
}

func (p *SpliceStripePump) runRecvLeg(l *stripeLeg) {
	defer p.wg.Done()
	var hdr [stripeHdrLen]byte

	for {
		if _, err := io.ReadFull(l.conn, hdr[:]); err != nil {
			p.rxMu.Lock()
			done := p.rxEOF || p.rxAborted
			p.rxMu.Unlock()
			if done || l.recvRetired.Load() {
				return
			}
			if p.cfg.Logger != nil {
				p.cfg.Logger.Debugf("splice stripe recvLeg %d hdr read err: %v", l.id, err)
			}
			p.abort()
			return
		}

		flags := hdr[0]
		seq := binary.BigEndian.Uint64(hdr[1:9])
		length := binary.BigEndian.Uint32(hdr[9:13])

		if flags == stripeFlagRetire {
			l.recvRetired.Store(true)
			if l.dir == network.DirDownload || l.sendRetired.Load() {
				l.conn.Close()
			}
			return
		}
		if flags == stripeFlagAbort || length > stripeMaxChunkLen {
			if p.cfg.Logger != nil {
				p.cfg.Logger.Debugf("splice stripe recvLeg %d abort/invalid frame flags=%d len=%d", l.id, flags, length)
			}
			p.abort()
			return
		}

		p.rxMu.Lock()
		for !p.rxAborted && !p.rxEOF && p.nextDeliverSeq != seq {
			p.rxCond.Wait()
		}
		if p.rxAborted || p.rxEOF {
			p.rxMu.Unlock()
			return
		}
		p.rxMu.Unlock()

		if flags == stripeFlagEOF {
			closeWrite(p.app)
			p.rxMu.Lock()
			p.rxEOF = true
			p.nextDeliverSeq++
			p.rxCond.Broadcast()
			p.rxMu.Unlock()
			return
		}

		if flags != stripeFlagData {
			p.abort()
			return
		}

		if length > 0 {
			var n int64
			var err error
			if p.appWrtTCP != nil {
				if srcTCP := unwrapTCPConn(l.conn); srcTCP != nil {
					n, err = io.CopyN(p.appWrtTCP, srcTCP, int64(length))
				} else {
					n, err = copyRawN(p.appWrtTCP, l.conn, int64(length))
				}
			} else {
				n, err = copyRawN(p.app, l.conn, int64(length))
			}
			if p.cfg.Sniffer && n > 0 && p.cfg.Usage != nil {
				p.cfg.Usage.AddOrUpdatePort(p.cfg.RemotePort, uint64(n))
			}
			if err != nil {
				if p.cfg.Logger != nil {
					p.cfg.Logger.Debugf("splice stripe recvLeg %d payload copy err (len=%d): %v", l.id, length, err)
				}
				p.abort()
				return
			}
		}

		p.rxMu.Lock()
		p.nextDeliverSeq++
		p.rxCond.Broadcast()
		p.rxMu.Unlock()
	}
}

func (p *SpliceStripePump) runMonitor() {
	defer p.monitorWg.Done()
	interval := 3 * time.Second
	if p.cfg.MaxConnAge > 0 {
		interval = p.cfg.MaxConnAge / 10
		if interval < time.Second {
			interval = time.Second
		} else if interval > 5*time.Second {
			interval = 5 * time.Second
		}
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	cooldown := 10 * time.Second
	if p.cfg.MaxConnAge > 0 {
		if p.cfg.MaxConnAge < 10*time.Second {
			cooldown = p.cfg.MaxConnAge / 4
		} else if c := p.cfg.MaxConnAge / 4; c > cooldown {
			cooldown = c
			if cooldown > 20*time.Second {
				cooldown = 20 * time.Second
			}
		}
	}

	var lastRotate time.Time
	for {
		select {
		case <-p.ctx.Done():
			return
		case <-p.done:
			return
		case <-ticker.C:
		}

		if !lastRotate.IsZero() && time.Since(lastRotate) < cooldown {
			continue
		}

		p.legsMu.Lock()
		var active []*stripeLeg
		for _, l := range p.legs {
			if l.sendRetired.Load() || l.retireReq.Load() || l.dir == network.DirDownload {
				continue
			}
			active = append(active, l)
		}
		p.legsMu.Unlock()

		var deliveryRates []uint64
		var zeroBackoffSibling bool
		paths := make(map[uint64]network.TCPPath, len(active))
		for _, l := range active {
			if tp, ok := network.TCPPathInfo(l.conn); ok {
				paths[l.id] = tp
				if tp.RTT >= 5*time.Millisecond && tp.BytesAcked >= 1<<20 && tp.DeliveryRate > 0 {
					deliveryRates = append(deliveryRates, tp.DeliveryRate)
				}
			}
			if d, ok := network.TCPDeliveryInfo(l.conn); ok && d.Backoff == 0 {
				zeroBackoffSibling = true
			}
		}

		var medianDelivery uint64
		if len(deliveryRates) >= 2 {
			sort.Slice(deliveryRates, func(i, j int) bool { return deliveryRates[i] < deliveryRates[j] })
			medianDelivery = deliveryRates[len(deliveryRates)/2]
		}

		var candidate *stripeLeg
		now := time.Now()
		for _, l := range active {
			if p.cfg.MaxConnAge > 0 && now.Sub(l.born) >= p.cfg.MaxConnAge*4/5 {
				candidate = l
				break
			}
			if len(active) >= 2 && medianDelivery > 0 {
				if tp, ok := paths[l.id]; ok && tp.RTT >= 5*time.Millisecond && tp.BytesAcked >= 1<<20 && tp.DeliveryRate > 0 && tp.DeliveryRate < medianDelivery/4 {
					if l.slowRun.Add(1) >= 2 {
						candidate = l
						break
					}
				} else {
					l.slowRun.Store(0)
				}
			}
			if len(active) >= 2 && zeroBackoffSibling {
				if d, ok := network.TCPDeliveryInfo(l.conn); ok && d.Backoff >= 2 {
					if l.backoffRun.Add(1) >= 2 {
						candidate = l
						break
					}
				} else {
					l.backoffRun.Store(0)
				}
			}
		}

		if candidate == nil {
			continue
		}

		reqCtx, cancel := context.WithTimeout(p.ctx, 5*time.Second)
		newConn, born, err := p.cfg.RequestLeg(reqCtx, candidate.dir)
		cancel()
		if err != nil {
			continue
		}
		if err := p.AddLeg(newConn, born, candidate.dir); err != nil {
			continue
		}
		candidate.retireReq.Store(true)
		lastRotate = time.Now()
	}
}

func writeFullRaw(c net.Conn, b []byte) error {
	for len(b) > 0 {
		n, err := c.Write(b)
		if n > 0 {
			b = b[n:]
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// unwrapWriteTCPConn returns the underlying *net.TCPConn for writes (safe even
// when a DetachedRawConn or pendingPrefixConn still has unread read-ahead
// bytes in its read buffer). It deliberately never unwraps TLS connections.
func unwrapWriteTCPConn(c net.Conn) *net.TCPConn {
	for i := 0; i < 8 && c != nil; i++ {
		if tc, ok := c.(*net.TCPConn); ok {
			return tc
		}
		if dr, ok := c.(*DetachedRawConn); ok {
			c = dr.Conn
			continue
		}
		if pp, ok := c.(*pendingPrefixConn); ok {
			c = pp.Conn
			continue
		}
		return nil
	}
	return nil
}
