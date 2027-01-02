package handlers

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/musix/backhaul/internal/utils/network"
	"github.com/musix/backhaul/internal/utils/proclimits"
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
	stripeFlagData       byte = 0x01
	stripeFlagEOF        byte = 0x02
	stripeFlagRetire     byte = 0x04
	stripeFlagAbort      byte = 0x08
	stripeFlagRequestLeg byte = 0x10

	stripeHdrLen      = 13 // flags(1) + seq(8) + length(4)
	stripeMaxChunkLen = 16 << 20
)

// SpliceStripeConfig configures a SpliceStripePump.
type SpliceStripeConfig struct {
	ChunkCap           int
	MaxConnAge         time.Duration
	MonitorInterval    time.Duration
	BaselineSendBps    uint64
	MaxLegs            int
	RequestLeg         func(ctx context.Context, dir network.DialDirection) (net.Conn, time.Time, error)
	TryReserveExtraLeg func() bool
	ReleaseExtraLeg    func()
	OnLegRetired       func()
	Usage              *web.Usage
	RemotePort         int
	Sniffer            bool
	Logger             *logrus.Logger
}

type oooEntry struct {
	data    []byte
	bufPtr  *[]byte
	charged int64
	eof     bool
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
	id             uint64
	conn           net.Conn
	writeTCP       *net.TCPConn
	dir            network.DialDirection
	born           time.Time
	pipe           *splicePipe
	jobCh          chan stripeJob
	ctrlCh         chan uint64
	retireCh       chan struct{}
	retireOnce     sync.Once
	retireReq      atomic.Bool
	heldByReader   atomic.Bool
	sendRetired    atomic.Bool
	sendClosed     atomic.Bool
	recvRetired    atomic.Bool
	pendingReplace atomic.Bool
	recvBytes      atomic.Uint64
	samples        atomic.Int64
	backoffRun     atomic.Int32
	slowRun        atomic.Int32
	recvSlowRun    atomic.Int32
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
	delivering     bool
	ooo            map[uint64]oooEntry
	oooBytes       int64
	reorderBudget  int64
	rxEOF          bool
	rxAborted      bool

	sendBytes       atomic.Uint64
	inFlightSend    atomic.Int32
	activeSendLimit atomic.Int32

	app          net.Conn
	appReadTCP   *net.TCPConn
	appWrtTCP    *net.TCPConn
	readerMu     sync.Mutex
	readerKicked atomic.Bool

	ctx       context.Context
	cancel    context.CancelFunc
	sendDone  chan struct{}
	done      chan struct{}
	abortOnce       sync.Once
	aborted         atomic.Bool
	wg              sync.WaitGroup
	monitorWg       sync.WaitGroup
	started         bool
	peerReplaceMu   sync.Mutex
	lastPeerReplace time.Time
	peerReplacing   atomic.Bool
}

func dynamicReorderBudget(chunkCap int) int64 {
	if mem := proclimits.Read().Memory; mem > 0 {
		budget := mem / 32
		capHi := max(int64(chunkCap)*8, int64(4<<20))
		if budget > capHi {
			budget = capHi
		}
		floor := max(int64(chunkCap)*2, int64(1<<20))
		if budget < floor {
			budget = floor
		}
		return budget
	}
	return max(int64(chunkCap)*16, int64(8<<20))
}

// NewSpliceStripePump creates a SpliceStripePump over initialLegs.
func NewSpliceStripePump(cfg SpliceStripeConfig, initialLegs []SpliceStripeLegSpec) *SpliceStripePump {
	chunkCap := dynamicPipeCapacity(cfg.ChunkCap)
	p := &SpliceStripePump{
		cfg:           cfg,
		chunkCap:      chunkCap,
		ooo:           make(map[uint64]oooEntry),
		reorderBudget: dynamicReorderBudget(chunkCap),
		sendDone:      make(chan struct{}),
		done:          make(chan struct{}),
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
		ctrlCh:   make(chan uint64, 2),
		retireCh: make(chan struct{}),
	}
	p.legs = append(p.legs, l)
	shouldStart := startLoops && p.started
	p.legsMu.Unlock()

	if dir != network.DirDownload {
		p.sendCount.Add(1)
	}
	if dir != network.DirUpload {
		p.recvCount.Add(1)
	}
	if shouldStart {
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
	newLeg := p.registerLeg(conn, born, dir, true)
	// If this side requested a replacement for a degraded send leg, retire the
	// oldest pending leg now that the fresh leg is registered and starting.
	// Also wake any other legs waiting for a sibling so they can finish a
	// coordinated bidirectional retirement.
	var toWake []*stripeLeg
	p.legsMu.Lock()
	for _, existing := range p.legs {
		if existing == newLeg || existing.sendRetired.Load() {
			continue
		}
		if existing.pendingReplace.CompareAndSwap(true, false) {
			toWake = append(toWake, existing)
			break
		}
	}
	for _, existing := range p.legs {
		if existing != newLeg && !existing.sendRetired.Load() && existing.retireReq.Load() {
			toWake = append(toWake, existing)
		}
	}
	p.legsMu.Unlock()
	for _, existing := range toWake {
		p.requestRetire(existing)
	}
	if len(toWake) > 0 {
		p.readyMu.Lock()
		p.readyCond.Signal()
		p.readyMu.Unlock()
	}
	return nil
}

// requestRetire marks l for coordinated retirement, wakes its send worker even
// when idle, and removes it from the ready pool so no new chunks are assigned.
func (p *SpliceStripePump) requestRetire(l *stripeLeg) {
	if l == nil {
		return
	}
	l.retireReq.Store(true)
	l.retireOnce.Do(func() {
		if l.retireCh != nil {
			close(l.retireCh)
		}
	})
	p.readyMu.Lock()
	kept := p.ready[:0]
	for _, r := range p.ready {
		if r == nil || r == l || r.sendRetired.Load() || r.retireReq.Load() {
			continue
		}
		kept = append(kept, r)
	}
	p.ready = kept
	p.readyCond.Broadcast()
	p.readyMu.Unlock()

	// Wake runAppReader if it is blocked reading an idle app socket while
	// holding this retiring leg, so one-way bulk flows still complete
	// bidirectional retirement before a CDN/proxy age cutoff.
	if l.heldByReader.Load() {
		p.readerMu.Lock()
		if p.app != nil {
			p.readerKicked.Store(true)
			_ = p.app.SetReadDeadline(time.Now())
		}
		p.readerMu.Unlock()
	}
}

// RetireLeg requests a graceful retirement of leg id (used by tests and monitor).
func (p *SpliceStripePump) RetireLeg(id uint64) bool {
	p.legsMu.Lock()
	defer p.legsMu.Unlock()
	for _, l := range p.legs {
		if l.id == id && !l.sendRetired.Load() {
			p.requestRetire(l)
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
		p.rxMu.Lock()
		p.rxAborted = true
		p.rxCond.Broadcast()
		p.rxMu.Unlock()

		p.readyMu.Lock()
		p.readyCond.Broadcast()
		p.readyMu.Unlock()

		p.legsMu.Lock()
		cancel := p.cancel
		app := p.app
		legs := append([]*stripeLeg(nil), p.legs...)
		p.legsMu.Unlock()

		if cancel != nil {
			cancel()
		}
		if app != nil {
			app.Close()
		}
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
	p.legsMu.Lock()
	if p.aborted.Load() {
		p.legsMu.Unlock()
		app.Close()
		close(p.done)
		return
	}
	p.ctx, p.cancel = context.WithCancel(ctx)
	p.app = app
	p.appReadTCP = unwrapTCPConn(app)
	p.appWrtTCP = unwrapWriteTCPConn(app)
	p.started = true
	initial := append([]*stripeLeg(nil), p.legs...)
	p.legsMu.Unlock()

	go func() {
		select {
		case <-p.ctx.Done():
			p.abort()
		case <-p.done:
		}
	}()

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

	p.monitorWg.Add(1)
	go p.runMonitor()

	p.wg.Wait()
	p.rxMu.Lock()
	for seq, e := range p.ooo {
		if e.bufPtr != nil {
			stripeBufPool.Put(e.bufPtr)
		}
		delete(p.ooo, seq)
	}
	p.oooBytes = 0
	p.rxMu.Unlock()
	if p.cfg.Logger != nil {
		p.cfg.Logger.Debugf("splice stripe RunDirect finished (aborted=%v, rxEOF=%v)", p.aborted.Load(), p.rxEOF)
	}
	close(p.done)
	p.monitorWg.Wait()
	p.abort()
}

func (p *SpliceStripePump) pushReady(l *stripeLeg) {
	p.readyMu.Lock()
	if !l.retireReq.Load() && !l.sendRetired.Load() {
		p.ready = append(p.ready, l)
		p.readyCond.Signal()
	}
	p.readyMu.Unlock()
}

// Keep the slow-path penalty ahead of pacing eligibility and ECT.
func preferStripeLeg(bestFull, full bool, bestECT, ect float64, faster bool, penalty float64) bool {
	if (bestECT >= penalty) != (ect >= penalty) {
		return ect < penalty
	}
	if bestFull != full {
		return !full
	}
	return faster
}

func (p *SpliceStripePump) runAppReader() {
	defer p.wg.Done()
	var nextSeq uint64

	popReady := func(forEOF bool) (*stripeLeg, int, bool) {
		p.readyMu.Lock()
		for {
			for (len(p.ready) == 0 || (!forEOF && p.activeSendLimit.Load() > 0 && p.inFlightSend.Load() >= p.activeSendLimit.Load())) && !p.aborted.Load() && p.ctx.Err() == nil {
				p.readyCond.Wait()
			}
			if p.aborted.Load() || p.ctx.Err() != nil {
				p.readyMu.Unlock()
				return nil, 0, false
			}

			// Skip legs already retired or marked for retirement while at least one sibling remains.
			kept := p.ready[:0]
			for _, l := range p.ready {
				if l == nil || l.sendRetired.Load() {
					continue
				}
				if l.retireReq.Load() && p.sendCount.Load() > 1 {
					continue
				}
				kept = append(kept, l)
			}
			p.ready = kept
			if len(p.ready) == 0 {
				continue
			}

			// Compute live kernel path info and max delivery rate across ready WAN legs.
			type legMeta struct {
				tp  network.TCPPath
				ok  bool
				wan bool
			}
			metas := make([]legMeta, len(p.ready))
			var maxRate uint64
			for i, l := range p.ready {
				tp, ok := network.TCPPathInfo(l.conn)
				wan := ok && tp.RTT >= 5*time.Millisecond
				metas[i] = legMeta{tp: tp, ok: ok, wan: wan}
				if wan && tp.BytesAcked >= 256<<10 && tp.DeliveryRate > maxRate {
					maxRate = tp.DeliveryRate
				}
			}

			page := os.Getpagesize()
			if page <= 0 {
				page = 4096
			}
			minChunk := 4 * page
			if minChunk < 16<<10 {
				minChunk = 16 << 10
			}
			if minChunk > p.chunkCap {
				minChunk = p.chunkCap
			}
			const slowPenaltyNs = float64(10 * time.Second)

			// Pick the ready leg with the lowest Estimated Completion Time (Min-ECT)
			// and dynamically size its chunk from its live DeliveryRate * RTT/2 so a
			// throttled leg never grabs a full 512 KiB chunk and HoL-blocks fast legs.
			bestIdx := 0
			var bestECT float64
			var bestTP network.TCPPath
			var bestNotSentCap uint64
			bestChunk := p.chunkCap
			bestOK := false
			bestFull := false
			preferSingleHot := p.activeSendLimit.Load() == 1
			for i, l := range p.ready {
				m := metas[i]
				legChunk := p.chunkCap
				if m.wan {
					if m.tp.BytesAcked >= 256<<10 && m.tp.DeliveryRate > 0 {
						target := int((m.tp.DeliveryRate * uint64(m.tp.RTT/2)) / uint64(time.Second))
						if target < minChunk {
							target = minChunk
						}
						if target > p.chunkCap {
							target = p.chunkCap
						}
						if target > page {
							target = (target / page) * page
						}
						legChunk = target
					} else {
						// Unproven WAN leg: start with a bounded warmup chunk.
						if legChunk > 64<<10 {
							legChunk = 64 << 10
						}
					}
				}

				var ectNs float64
				if m.wan && m.tp.BytesAcked >= 256<<10 && m.tp.DeliveryRate > 0 {
					backlog := uint64(m.tp.NotSent) + uint64(m.tp.Unacked)*uint64(m.tp.MSS)
					ectNs = float64(m.tp.RTT) + (float64(backlog+uint64(legChunk))/float64(m.tp.DeliveryRate))*float64(time.Second)
					if l.pendingReplace.Load() || (maxRate > 0 && m.tp.DeliveryRate < maxRate/4) {
						ectNs += slowPenaltyNs
					}
				} else if m.wan {
					ectNs = float64(m.tp.RTT)
					if l.pendingReplace.Load() {
						ectNs += slowPenaltyNs
					}
				} else if l.pendingReplace.Load() {
					ectNs = slowPenaltyNs
				}

				cwndBytes := uint64(legChunk)
				if m.ok {
					if c := uint64(m.tp.Cwnd) * uint64(m.tp.MSS); c > cwndBytes {
						cwndBytes = c
					}
				}
				notSentCap := cwndBytes
				if m.wan && m.tp.BytesAcked >= 256<<10 && m.tp.DeliveryRate > 0 && m.tp.RTT > 0 {
					bdp := (m.tp.DeliveryRate * uint64(m.tp.RTT/2)) / uint64(time.Second)
					if floor := uint64(2 * legChunk); bdp < floor {
						bdp = floor
					}
					if bdp < notSentCap {
						notSentCap = bdp
					}
				}
				tieBreakHot := preferSingleHot && ectNs == bestECT && !m.wan && l.id < p.ready[bestIdx].id
				// Do not sleep on a paced leg if another healthy leg can send now.
				full := !forEOF && m.wan && uint64(m.tp.NotSent) >= notSentCap
				faster := ectNs < bestECT || tieBreakHot || (ectNs == bestECT && m.wan && bestOK && bestTP.RTT >= 5*time.Millisecond && m.tp.RTT < bestTP.RTT)
				if i == 0 || preferStripeLeg(bestFull, full, bestECT, ectNs, faster, slowPenaltyNs) {
					bestFull = full
					bestIdx = i
					bestECT = ectNs
					bestTP = m.tp
					bestNotSentCap = notSentCap
					bestChunk = legChunk
					bestOK = m.ok
				}
			}

			// On WAN hops (RTT >= 5ms), bound unsent kernel queue bytes to the
			// live BDP (never exceeding cwnd) so we keep the pipe saturated without
			// building multi-megabyte BBR send-queue bloat.
			if !forEOF && bestOK && bestTP.RTT >= 5*time.Millisecond && uint64(bestTP.NotSent) >= bestNotSentCap {
				waitStep := bestTP.RTT / 8
				if waitStep < time.Millisecond {
					waitStep = time.Millisecond
				} else if waitStep > 5*time.Millisecond {
					waitStep = 5 * time.Millisecond
				}
				p.readyMu.Unlock()
				timer := time.NewTimer(waitStep)
				select {
				case <-timer.C:
				case <-p.ctx.Done():
					timer.Stop()
					return nil, 0, false
				}
				p.readyMu.Lock()
				continue
			}

			chosen := p.ready[bestIdx]
			copy(p.ready[bestIdx:], p.ready[bestIdx+1:])
			p.ready[len(p.ready)-1] = nil
			p.ready = p.ready[:len(p.ready)-1]
			chosen.heldByReader.Store(true)
			if !forEOF {
				p.inFlightSend.Add(1)
			}
			p.readyMu.Unlock()
			return chosen, bestChunk, true
		}
	}

	for {
		l, legChunk, ok := popReady(false)
		if !ok {
			return
		}

		var n int
		var err error
		var spliced bool
		var bufPtr *[]byte

		if l.pipe != nil && p.appReadTCP != nil {
			n, err = l.pipe.SpliceFromTCP(p.appReadTCP, legChunk)
			if err == nil && n > 0 {
				spliced = true
			}
		} else {
			bufPtr = stripeBufPool.Get().(*[]byte)
			buf := *bufPtr
			maxRead := len(buf) - stripeHdrLen
			if legChunk > 0 && legChunk < maxRead {
				maxRead = legChunk
			}
			n, err = p.app.Read(buf[stripeHdrLen : stripeHdrLen+maxRead])
			if n == 0 && err != nil {
				stripeBufPool.Put(bufPtr)
				bufPtr = nil
			}
		}

		if n > 0 {
			if p.readerKicked.Load() {
				p.readerMu.Lock()
				_ = p.app.SetReadDeadline(time.Time{})
				p.readerKicked.Store(false)
				p.readerMu.Unlock()
			}
			seq := nextSeq
			nextSeq++
			select {
			case l.jobCh <- stripeJob{seq: seq, n: n, spliced: spliced, bufPtr: bufPtr}:
				// runSendLeg clears heldByReader upon receiving the job.
			case <-p.ctx.Done():
				l.heldByReader.Store(false)
				p.inFlightSend.Add(-1)
				p.readyMu.Lock()
				p.readyCond.Signal()
				p.readyMu.Unlock()
				if bufPtr != nil {
					stripeBufPool.Put(bufPtr)
				}
				return
			}
		} else {
			p.inFlightSend.Add(-1)
			p.readyMu.Lock()
			p.readyCond.Signal()
			p.readyMu.Unlock()
			if bufPtr != nil {
				stripeBufPool.Put(bufPtr)
			}
			if errors.Is(err, io.EOF) {
				// Reuse the leg we already popped from p.ready so a single-leg
				// pump never deadlocks waiting for a second ready leg.
				select {
				case l.jobCh <- stripeJob{seq: nextSeq, eof: true}:
					l.heldByReader.Store(false)
				case <-p.ctx.Done():
					l.heldByReader.Store(false)
				}
				close(p.sendDone)
				return
			}
			l.heldByReader.Store(false)
			if isTimeout(err) && p.readerKicked.Load() {
				p.readerMu.Lock()
				_ = p.app.SetReadDeadline(time.Time{})
				p.readerKicked.Store(false)
				p.readerMu.Unlock()
				if l.retireReq.Load() {
					select {
					case l.jobCh <- stripeJob{retire: true}:
					default:
					}
				} else {
					p.pushReady(l)
				}
				continue
			}
			if err == nil {
				p.pushReady(l)
				continue
			}
		}

		if err != nil {
			if errors.Is(err, io.EOF) {
				eofLeg, _, ok := popReady(true)
				if !ok {
					return
				}
				select {
				case eofLeg.jobCh <- stripeJob{seq: nextSeq, eof: true}:
					eofLeg.heldByReader.Store(false)
				case <-p.ctx.Done():
					eofLeg.heldByReader.Store(false)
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

// tryCommitSendRetire atomically checks (under p.readyMu) that l is neither
// held by runAppReader nor has an undrained job, removes it from p.ready, and
// transitions it to sendRetired while keeping sendCount >= 1 when requireSibling
// is true. Because popReady also sets heldByReader and checks sendRetired under
// p.readyMu, runAppReader can never enqueue a chunk onto a retired leg.
func (p *SpliceStripePump) tryCommitSendRetire(l *stripeLeg, requireSibling bool) bool {
	p.readyMu.Lock()
	if l.sendRetired.Load() {
		p.readyMu.Unlock()
		return true
	}
	if requireSibling && (l.heldByReader.Load() || len(l.jobCh) > 0) {
		p.readyMu.Unlock()
		return false
	}
	if requireSibling {
		for {
			cur := p.sendCount.Load()
			if cur <= 1 {
				p.readyMu.Unlock()
				return false
			}
			if p.sendCount.CompareAndSwap(cur, cur-1) {
				if !l.sendRetired.CompareAndSwap(false, true) {
					p.sendCount.Add(1)
					p.readyMu.Unlock()
					return true
				}
				break
			}
		}
	} else {
		if !l.sendRetired.CompareAndSwap(false, true) {
			p.readyMu.Unlock()
			return true
		}
		p.sendCount.Add(-1)
	}
	kept := p.ready[:0]
	for _, r := range p.ready {
		if r == nil || r == l || r.sendRetired.Load() {
			continue
		}
		kept = append(kept, r)
	}
	p.ready = kept
	p.readyCond.Broadcast()
	p.readyMu.Unlock()
	return true
}

func (p *SpliceStripePump) sendRetireFrame(l *stripeLeg, requireSibling bool) bool {
	if !p.tryCommitSendRetire(l, requireSibling) {
		return false
	}
	if p.cfg.OnLegRetired != nil {
		p.cfg.OnLegRetired()
	}
	var hdr [stripeHdrLen]byte
	hdr[0] = stripeFlagRetire
	_ = writeFullRaw(l.conn, hdr[:])
	// Only half-close raw TCP legs; on TLS-backed legs CloseWrite emits
	// close_notify, which CDNs may treat as tearing down the reverse stream.
	// The in-band stripeFlagRetire frame already signals logical send end.
	if l.writeTCP != nil {
		closeWrite(l.conn)
	}
	l.sendClosed.Store(true)
	if l.dir == network.DirUpload || l.recvRetired.Load() {
		l.conn.Close()
	}
	return true
}

func (p *SpliceStripePump) sendControlFrame(l *stripeLeg, ctrlSeq uint64) error {
	var hdr [stripeHdrLen]byte
	hdr[0] = stripeFlagRequestLeg
	binary.BigEndian.PutUint64(hdr[1:9], ctrlSeq)
	return writeFullRaw(l.conn, hdr[:])
}

func (p *SpliceStripePump) runSendLeg(l *stripeLeg) {
	var hdr [stripeHdrLen]byte
	defer p.wg.Done()
	defer func() {
		if l.pipe != nil {
			l.pipe.Close()
		}
	}()

	for {
		// Always drain any already-assigned job (data or EOF) BEFORE honoring
		// retireReq so an assigned sequence number is never silently dropped.
		var job stripeJob
		hasJob := false
		select {
		case job = <-l.jobCh:
			l.heldByReader.Store(false)
			hasJob = true
		case <-p.ctx.Done():
			return
		default:
		}
		if !hasJob && l.retireReq.Load() && !l.heldByReader.Load() {
			if p.sendRetireFrame(l, true) {
				return
			}
		}

		// Drain any queued control frames before re-advertising readiness.
		if !hasJob {
			for {
				select {
				case ctrlSeq := <-l.ctrlCh:
					if err := p.sendControlFrame(l, ctrlSeq); err != nil {
						p.abort()
						return
					}
				default:
					goto drained
				}
			}
		}
	drained:
		if !hasJob {
			select {
			case job = <-l.jobCh:
				l.heldByReader.Store(false)
				hasJob = true
			case <-p.sendDone:
				select {
				case job = <-l.jobCh:
					l.heldByReader.Store(false)
					hasJob = true
				default:
					p.sendRetireFrame(l, false)
					return
				}
			case <-p.ctx.Done():
				return
			default:
			}
		}
		if !hasJob {
			if l.retireReq.Load() && !l.heldByReader.Load() && p.sendRetireFrame(l, true) {
				return
			}
			// Keep the leg selectable if it is the last surviving send leg;
			// otherwise stay off p.ready so retirement finishes promptly.
			if !l.retireReq.Load() || p.sendCount.Load() <= 1 {
				p.readyMu.Lock()
				if !l.sendRetired.Load() && (!l.retireReq.Load() || p.sendCount.Load() <= 1) {
					p.ready = append(p.ready, l)
					p.readyCond.Signal()
				}
				p.readyMu.Unlock()
			}
			retireWait := l.retireCh
			if l.heldByReader.Load() || (l.retireReq.Load() && p.sendCount.Load() <= 1) {
				// Either runAppReader owns this leg for an in-flight chunk, or
				// we are the last send leg waiting for a sibling.
				retireWait = nil
			}

			for {
				select {
				case ctrlSeq := <-l.ctrlCh:
					if err := p.sendControlFrame(l, ctrlSeq); err != nil {
						p.abort()
						return
					}
					// Do NOT re-push l into p.ready: it is still waiting for a job.
					continue
				case job = <-l.jobCh:
					l.heldByReader.Store(false)
					hasJob = true
				case <-retireWait:
					if l.heldByReader.Load() {
						retireWait = nil
						continue
					}
					if p.sendRetireFrame(l, true) {
						return
					}
					retireWait = nil
					continue
				case <-p.sendDone:
					select {
					case job = <-l.jobCh:
						l.heldByReader.Store(false)
						hasJob = true
					default:
						p.sendRetireFrame(l, false)
						return
					}
				case <-p.ctx.Done():
					return
				}
				break
			}
		}

		if job.retire {
			if !l.heldByReader.Load() && p.sendRetireFrame(l, true) {
				return
			}
			continue
		}

		if job.eof {
			clear(hdr[:])
			hdr[0] = stripeFlagEOF
			binary.BigEndian.PutUint64(hdr[1:9], job.seq)
			if err := writeFullRaw(l.conn, hdr[:]); err != nil {
				p.abort()
				return
			}
			if l.writeTCP != nil {
				closeWrite(l.conn)
			}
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
			p.inFlightSend.Add(-1)
			p.readyMu.Lock()
			p.readyCond.Signal()
			p.readyMu.Unlock()
			if p.cfg.Logger != nil {
				p.cfg.Logger.Debugf("splice stripe sendLeg %d write err: %v", l.id, werr)
			}
			p.abort()
			return
		}

		p.sendBytes.Add(uint64(job.n))
		p.inFlightSend.Add(-1)
		if p.activeSendLimit.Load() > 0 {
			p.readyMu.Lock()
			p.readyCond.Signal()
			p.readyMu.Unlock()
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
			_ = l.conn.SetReadDeadline(time.Now().Add(time.Second))
			_, _ = io.Copy(io.Discard, l.conn)
			l.recvRetired.Store(true)
			if l.dir == network.DirDownload {
				l.conn.Close()
				return
			}
			// Coordinated bidirectional retirement: once the peer retires its
			// send half of this socket, stop scheduling our send half on it and
			// reply with stripeFlagRetire so the socket closes cleanly before any
			// CDN/proxy age cut.
			p.requestRetire(l)
			if l.sendClosed.Load() {
				l.conn.Close()
			} else if p.sendCount.Load() <= 1 && p.cfg.RequestLeg != nil && !p.aborted.Load() {
				p.monitorWg.Add(1)
				go p.handlePeerLegRequest(l, true)
			}
			return
		}
		if flags == stripeFlagRequestLeg && length == 0 {
			if p.cfg.RequestLeg != nil {
				p.monitorWg.Add(1)
				go p.handlePeerLegRequest(l, seq == 0)
			}
			continue
		}
		if flags == stripeFlagAbort || length > stripeMaxChunkLen {
			if p.cfg.Logger != nil {
				p.cfg.Logger.Debugf("splice stripe recvLeg %d abort/invalid frame flags=%d len=%d", l.id, flags, length)
			}
			p.abort()
			return
		}

		if flags != stripeFlagData && flags != stripeFlagEOF {
			p.abort()
			return
		}

		p.rxMu.Lock()
		for !p.rxAborted && !p.rxEOF {
			if p.nextDeliverSeq == seq && !p.delivering {
				// Fast in-order path: zero-copy straight to p.app.
				p.delivering = true
				p.rxMu.Unlock()
				if flags == stripeFlagEOF {
					closeWrite(p.app)
					p.rxMu.Lock()
					p.rxEOF = true
					p.nextDeliverSeq++
					p.delivering = false
					p.rxCond.Broadcast()
					p.rxMu.Unlock()
					return
				}
				if length > 0 {
					var n int64
					var err error
					if p.appWrtTCP != nil && splicePipeUsable() {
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
					if n > 0 {
						l.recvBytes.Add(uint64(n))
					}
					if err != nil {
						if p.cfg.Logger != nil {
							p.cfg.Logger.Debugf("splice stripe recvLeg %d payload copy err (len=%d): %v", l.id, length, err)
						}
						p.abort()
						p.rxMu.Lock()
						p.delivering = false
						p.rxCond.Broadcast()
						p.rxMu.Unlock()
						return
					}
				}
				p.rxMu.Lock()
				p.nextDeliverSeq++
				p.flushOOOLocked()
				p.delivering = false
				p.rxCond.Broadcast()
				p.rxMu.Unlock()
				goto nextFrame
			}

			// Out-of-order bounded non-blocking drain: keep reading fast legs so
			// upstream reverse proxies do not hit TCP Zero Window waiting on a slower sibling.
			if seq > p.nextDeliverSeq && (flags == stripeFlagEOF || p.oooBytes+int64(length) <= p.reorderBudget) {
				p.oooBytes += int64(length)
				p.rxMu.Unlock()
				if !p.drainOOOChunk(l, flags, seq, length) {
					return
				}
				if flags == stripeFlagEOF {
					return
				}
				goto nextFrame
			}

			p.rxCond.Wait()
		}
		p.rxMu.Unlock()
		return
	nextFrame:
	}
}

func (p *SpliceStripePump) drainOOOChunk(l *stripeLeg, flags byte, seq uint64, length uint32) bool {
	var data []byte
	var bufPtr *[]byte
	charged := int64(length)
	if flags == stripeFlagData && length > 0 {
		bp := stripeBufPool.Get().(*[]byte)
		// Only retain a full pooled slab in p.ooo when the chunk uses at least
		// half of it; small out-of-order chunks get an exact-sized slice so a
		// peer cannot pin tens of MiB of backing slabs for a few bytes charged.
		if int(length) <= len(*bp) && int(length) >= len(*bp)/2 {
			bufPtr = bp
			data = (*bp)[:length]
			charged = int64(cap(data))
		} else {
			stripeBufPool.Put(bp)
			data = make([]byte, length)
			charged = int64(len(data))
		}
		if _, err := io.ReadFull(l.conn, data); err != nil {
			if bufPtr != nil {
				stripeBufPool.Put(bufPtr)
			}
			p.rxMu.Lock()
			p.oooBytes -= int64(length)
			p.rxCond.Broadcast()
			p.rxMu.Unlock()
			if p.cfg.Logger != nil {
				p.cfg.Logger.Debugf("splice stripe recvLeg %d ooo read err (len=%d): %v", l.id, length, err)
			}
			p.abort()
			return false
		}
		if p.cfg.Sniffer && p.cfg.Usage != nil {
			p.cfg.Usage.AddOrUpdatePort(p.cfg.RemotePort, uint64(length))
		}
		l.recvBytes.Add(uint64(length))
	}

	p.rxMu.Lock()
	if p.rxAborted || p.rxEOF {
		if bufPtr != nil {
			stripeBufPool.Put(bufPtr)
		}
		p.oooBytes -= int64(length)
		p.rxCond.Broadcast()
		p.rxMu.Unlock()
		return false
	}
	if _, dup := p.ooo[seq]; dup {
		if bufPtr != nil {
			stripeBufPool.Put(bufPtr)
		}
		p.oooBytes -= int64(length)
		p.rxCond.Broadcast()
		p.rxMu.Unlock()
		p.abort()
		return false
	}
	p.oooBytes += charged - int64(length)
	p.ooo[seq] = oooEntry{
		data:    data,
		bufPtr:  bufPtr,
		charged: charged,
		eof:     flags == stripeFlagEOF,
	}
	if !p.delivering {
		if _, ready := p.ooo[p.nextDeliverSeq]; ready {
			p.delivering = true
			p.flushOOOLocked()
			p.delivering = false
		}
	}
	p.rxCond.Broadcast()
	p.rxMu.Unlock()
	return true
}

// flushOOOLocked delivers consecutive buffered out-of-order entries starting at
// p.nextDeliverSeq. Caller must hold p.rxMu and own p.delivering == true.
func (p *SpliceStripePump) flushOOOLocked() {
	for !p.rxAborted && !p.rxEOF {
		entry, ok := p.ooo[p.nextDeliverSeq]
		if !ok {
			return
		}
		delete(p.ooo, p.nextDeliverSeq)
		p.oooBytes -= entry.charged
		p.rxMu.Unlock()
		if entry.eof {
			closeWrite(p.app)
			p.rxMu.Lock()
			p.rxEOF = true
			p.nextDeliverSeq++
			return
		}
		var werr error
		if len(entry.data) > 0 {
			werr = writeFullRaw(p.app, entry.data)
		}
		if entry.bufPtr != nil {
			stripeBufPool.Put(entry.bufPtr)
		}
		if werr != nil {
			p.abort()
			p.rxMu.Lock()
			return
		}
		p.rxMu.Lock()
		p.nextDeliverSeq++
	}
}

func (p *SpliceStripePump) handlePeerLegRequest(l *stripeLeg, retireSender bool) {
	defer p.monitorWg.Done()
	if !p.peerReplacing.CompareAndSwap(false, true) {
		return
	}
	defer p.peerReplacing.Store(false)

	if p.aborted.Load() || p.ctx.Err() != nil {
		return
	}
	p.peerReplaceMu.Lock()
	if !p.lastPeerReplace.IsZero() && time.Since(p.lastPeerReplace) < 3*time.Second {
		p.peerReplaceMu.Unlock()
		return
	}
	p.peerReplaceMu.Unlock()

	reqCtx, cancel := context.WithTimeout(p.ctx, 5*time.Second)
	newConn, born, err := p.cfg.RequestLeg(reqCtx, l.dir)
	cancel()
	if err != nil {
		return
	}
	if err := p.AddLeg(newConn, born, l.dir); err != nil {
		return
	}
	p.peerReplaceMu.Lock()
	p.lastPeerReplace = time.Now()
	p.peerReplaceMu.Unlock()
	if retireSender && !l.sendRetired.Load() {
		p.requestRetire(l)
	}
	if p.cfg.Logger != nil {
		p.cfg.Logger.Infof("splice stripe hot-added leg for peer request (retire_sender=%v, leg=%d)", retireSender, l.id)
	}
}

func (p *SpliceStripePump) runMonitor() {
	defer p.monitorWg.Done()
	interval := p.cfg.MonitorInterval
	if interval <= 0 {
		interval = 2 * time.Second
		if p.cfg.MaxConnAge > 0 {
			interval = p.cfg.MaxConnAge / 10
			if interval < time.Second {
				interval = time.Second
			} else if interval > 3*time.Second {
				interval = 3 * time.Second
			}
		}
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	const degradedCooldown = 5 * time.Second

	var lastDegradedRotate time.Time
	var prevSendBytes uint64
	var prevTotalRecv uint64
	var idleTicks int
	externallyPinned := p.activeSendLimit.Load() > 0
	sendCtrl := newSendConcurrencyController(p.cfg.BaselineSendBps)
	recvScaleCtrl := newSendConcurrencyController(0)
	prevRecv := make(map[uint64]uint64)
	for {
		select {
		case <-p.ctx.Done():
			return
		case <-p.done:
			return
		case <-ticker.C:
		}

		p.legsMu.Lock()
		var activeSend []*stripeLeg
		var activeRecv []*stripeLeg
		var totalRecv uint64
		for _, l := range p.legs {
			totalRecv += l.recvBytes.Load()
			if !l.sendRetired.Load() && !l.retireReq.Load() && l.dir != network.DirDownload {
				activeSend = append(activeSend, l)
			}
			if !l.recvRetired.Load() && l.dir != network.DirUpload {
				activeRecv = append(activeRecv, l)
			}
		}
		p.legsMu.Unlock()

		curSend := p.sendBytes.Load()
		deltaSend := uint64(0)
		if curSend >= prevSendBytes {
			deltaSend = curSend - prevSendBytes
		}
		prevSendBytes = curSend
		deltaRecvAll := uint64(0)
		if totalRecv >= prevTotalRecv {
			deltaRecvAll = totalRecv - prevTotalRecv
		}
		prevTotalRecv = totalRecv
		deltaTotal := deltaSend + deltaRecvAll

		// Idle leg shedding: free extra stripe legs back to the global pool
		// once a persistent flow goes quiet so other bulk flows aren't starved.
		if p.cfg.RequestLeg != nil && len(activeSend) > 1 {
			if deltaTotal < 64<<10 {
				idleTicks++
				if idleTicks >= 3 {
					var keep *stripeLeg
					for _, l := range activeSend {
						if l.heldByReader.Load() {
							keep = l
							break
						}
					}
					if keep == nil && len(activeSend) > 0 {
						keep = activeSend[0]
					}
					var toShed []*stripeLeg
					for _, l := range activeSend {
						if l == keep || l.heldByReader.Load() {
							continue
						}
						toShed = append(toShed, l)
					}
					for _, l := range toShed {
						p.requestRetire(l)
					}
					shedCount := len(toShed)
					idleTicks = 0
					if shedCount > 0 && p.cfg.Logger != nil {
						p.cfg.Logger.Debugf("splice stripe shed %d idle leg(s)", shedCount)
					}
					continue
				}
			} else {
				idleTicks = 0
			}
		} else {
			idleTicks = 0
		}

		// Per-direction signal-driven concurrency control: each side tracks
		// its own send and receive rate curves independently so asymmetric paths
		// converge to their optimal concurrency without hardcoded provider caps.
		sendBps := deltaSend * uint64(time.Second) / uint64(interval)
		recvBps := deltaRecvAll * uint64(time.Second) / uint64(interval)
		sendAllowScale := false
		recvAllowScale := false
		if !externallyPinned && deltaSend >= 1<<20 && len(activeSend) >= 2 {
			newLim, allow, changed := sendCtrl.observe(sendBps, len(activeSend))
			sendAllowScale = allow
			if changed {
				p.activeSendLimit.Store(int32(newLim))
				p.readyMu.Lock()
				p.readyCond.Broadcast()
				p.readyMu.Unlock()
				if p.cfg.Logger != nil {
					p.cfg.Logger.Infof("splice stripe adapting send concurrency to %d leg(s) (cur=%d MB/s, best=%d MB/s @ %d legs)", newLim, sendBps>>20, sendCtrl.bestBps>>20, sendCtrl.bestK)
				}
			}
		}
		if deltaRecvAll >= 1<<20 && len(activeRecv) >= 2 {
			_, recvAllowScale, _ = recvScaleCtrl.observe(recvBps, len(activeRecv))
		}

		// Signal-driven single-flow scale-up: only hot-add extra legs when the
		// dominant direction's controller allows scaling up, all current send
		// legs have been utilized, and pool headroom allows.
		dominantSend := deltaSend >= deltaRecvAll
		scalePermitted := (dominantSend && sendAllowScale) || (!dominantSend && recvAllowScale)
		if p.cfg.RequestLeg != nil && p.cfg.TryReserveExtraLeg != nil && !externallyPinned && scalePermitted && deltaTotal >= 4<<20 && p.cfg.MaxLegs > 0 && len(activeSend) < p.cfg.MaxLegs {
			allUsed := true
			for _, l := range activeSend {
				if l.samples.Load() == 0 && l.recvBytes.Load() == 0 {
					allUsed = false
					break
				}
			}
			if allUsed {
				toAdd := p.cfg.MaxLegs - len(activeSend)
				if toAdd > 2 {
					toAdd = 2
				}
				added := 0
				for i := 0; i < toAdd; i++ {
					if !p.cfg.TryReserveExtraLeg() {
						break
					}
					reqCtx, cancel := context.WithTimeout(p.ctx, 3*time.Second)
					newConn, born, err := p.cfg.RequestLeg(reqCtx, network.DirAny)
					cancel()
					if err != nil {
						if p.cfg.ReleaseExtraLeg != nil {
							p.cfg.ReleaseExtraLeg()
						}
						break
					}
					if err := p.AddLeg(newConn, born, network.DirAny); err != nil {
						newConn.Close()
						if p.cfg.ReleaseExtraLeg != nil {
							p.cfg.ReleaseExtraLeg()
						}
						break
					}
					added++
				}
				if added > 0 {
					if dominantSend {
						sendCtrl.noteScaledUp(len(activeSend), sendBps)
					} else {
						recvScaleCtrl.noteScaledUp(len(activeRecv), recvBps)
					}
					if p.cfg.Logger != nil {
						p.cfg.Logger.Infof("splice stripe scaled up by +%d leg(s) (active=%d)", added, len(activeSend)+added)
					}
				}
			}
		}

		var maxDelivery uint64
		var zeroBackoffSibling bool
		paths := make(map[uint64]network.TCPPath, len(activeSend)+len(activeRecv))
		for _, l := range activeSend {
			if tp, ok := network.TCPPathInfo(l.conn); ok {
				paths[l.id] = tp
				if tp.RTT >= 5*time.Millisecond && tp.BytesAcked >= 512<<10 && tp.DeliveryRate > maxDelivery {
					maxDelivery = tp.DeliveryRate
				}
			}
			if d, ok := network.TCPDeliveryInfo(l.conn); ok && d.Backoff == 0 {
				zeroBackoffSibling = true
			}
		}

		canDegraded := lastDegradedRotate.IsZero() || time.Since(lastDegradedRotate) >= degradedCooldown

		// Deadline-driven age replacement: collect every leg past its rotation
		// threshold so a cohort of equally aged legs rotates in time instead of
		// starving behind a fixed per-leg cooldown.
		var ageCandidates []*stripeLeg
		var degradedCandidate *stripeLeg
		now := time.Now()
		for _, l := range activeSend {
			if p.cfg.RequestLeg != nil && p.cfg.MaxConnAge > 0 && now.Sub(l.born) >= p.cfg.MaxConnAge*4/5 {
				ageCandidates = append(ageCandidates, l)
				continue
			}
			if degradedCandidate != nil || !canDegraded || len(activeSend) < 2 || l.pendingReplace.Load() {
				continue
			}
			if maxDelivery > 0 {
				if tp, ok := paths[l.id]; ok && tp.RTT >= 5*time.Millisecond && tp.BytesAcked >= 512<<10 && tp.DeliveryRate > 0 && tp.DeliveryRate < maxDelivery/4 {
					if l.slowRun.Add(1) >= 2 {
						degradedCandidate = l
						continue
					}
				} else {
					l.slowRun.Store(0)
				}
			}
			if zeroBackoffSibling {
				if d, ok := network.TCPDeliveryInfo(l.conn); ok && d.Backoff >= 2 {
					if l.backoffRun.Add(1) >= 2 {
						degradedCandidate = l
						continue
					}
				} else {
					l.backoffRun.Store(0)
				}
			}
		}

		if len(ageCandidates) > 0 {
			for _, l := range ageCandidates {
				if p.aborted.Load() || p.ctx.Err() != nil {
					return
				}
				reqCtx, cancel := context.WithTimeout(p.ctx, 5*time.Second)
				newConn, born, err := p.cfg.RequestLeg(reqCtx, l.dir)
				cancel()
				if err != nil {
					continue
				}
				if err := p.AddLeg(newConn, born, l.dir); err == nil {
					p.requestRetire(l)
				}
			}
			continue
		}

		if degradedCandidate != nil {
			if p.cfg.RequestLeg != nil {
				reqCtx, cancel := context.WithTimeout(p.ctx, 5*time.Second)
				newConn, born, err := p.cfg.RequestLeg(reqCtx, degradedCandidate.dir)
				cancel()
				if err == nil {
					if err := p.AddLeg(newConn, born, degradedCandidate.dir); err == nil {
						p.requestRetire(degradedCandidate)
						lastDegradedRotate = time.Now()
						continue
					}
				}
			} else {
				// Client-side: ask server to hot-add a replacement (seq=1) and
				// mark this leg pendingReplace so AddLeg retires it seamlessly.
				var notify *stripeLeg
				for _, l := range activeSend {
					if l != degradedCandidate && !l.pendingReplace.Load() {
						notify = l
						break
					}
				}
				if notify != nil {
					degradedCandidate.pendingReplace.Store(true)
					select {
					case notify.ctrlCh <- 1:
						lastDegradedRotate = time.Now()
					default:
						degradedCandidate.pendingReplace.Store(false)
					}
					continue
				}
			}
		}

		// Receiver-side degradation detection (catches Upload stalls on the WAN
		// client when the server sits behind a 0.25ms local Ingress proxy).
		if canDegraded && p.cfg.RequestLeg == nil && len(activeRecv) >= 2 {
			var maxDelta uint64
			deltas := make(map[uint64]uint64, len(activeRecv))
			for _, l := range activeRecv {
				cur := l.recvBytes.Load()
				prev := prevRecv[l.id]
				prevRecv[l.id] = cur
				if cur < prev {
					continue
				}
				delta := cur - prev
				tp, ok := paths[l.id]
				if !ok {
					tp, ok = network.TCPPathInfo(l.conn)
					if ok {
						paths[l.id] = tp
					}
				}
				if ok && tp.RTT >= 5*time.Millisecond {
					deltas[l.id] = delta
					if delta > maxDelta {
						maxDelta = delta
					}
				}
			}
			if maxDelta >= 512<<10 {
				for _, l := range activeRecv {
					delta, has := deltas[l.id]
					if !has || l.pendingReplace.Load() || l.sendRetired.Load() || l.dir == network.DirDownload {
						continue
					}
					if delta < maxDelta/4 {
						if l.recvSlowRun.Add(1) >= 2 {
							l.recvSlowRun.Store(0)
							select {
							case l.ctrlCh <- 0:
								lastDegradedRotate = time.Now()
							default:
							}
							break
						}
					} else {
						l.recvSlowRun.Store(0)
					}
				}
			}
		} else {
			for _, l := range activeRecv {
				prevRecv[l.id] = l.recvBytes.Load()
			}
		}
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
