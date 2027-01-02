package network

import (
	"context"
	"math"
	"net"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// DialDirection biases multi-IP selection toward IPs that perform best for
// the intended traffic direction (upload vs download) on asymmetric edges.
type DialDirection uint8

const (
	DirAny DialDirection = iota
	DirUpload
	DirDownload
)

type dialDirectionKey struct{}

// WithDialDirection attaches a DialDirection hint to ctx for TcpDialer.
func WithDialDirection(ctx context.Context, dir DialDirection) context.Context {
	if ctx == nil || dir == DirAny {
		return ctx
	}
	return context.WithValue(ctx, dialDirectionKey{}, dir)
}

// DialDirectionFromContext extracts any DialDirection hint from ctx.
func DialDirectionFromContext(ctx context.Context) DialDirection {
	if ctx == nil {
		return DirAny
	}
	if d, ok := ctx.Value(dialDirectionKey{}).(DialDirection); ok {
		return d
	}
	return DirAny
}

type ipHealthEntry struct {
	failures      int
	cooldownUntil time.Time
	dialFailEWMA  float64
	dialSamples   int
	lossEWMA      float64
	rttEWMA       float64
	jitterEWMA    float64
	samples       int
	upLossEWMA    float64
	downLossEWMA  float64
	upRateEWMA    float64
	downRateEWMA  float64
	upSamples     int
	downSamples   int
	lastSample    time.Time
}

// ipHealthTracker tracks per-IP dial failures and applies exponential cooldown
// so a blackholed/rate-limited edge IP receives zero SYNs while healthy sibling
// IPs exist, allowing rolling L3/L4 rate-limit timers to expire.
type ipHealthTracker struct {
	mu      sync.Mutex
	entries map[string]*ipHealthEntry
	rr      atomic.Uint64
}

func newIPHealthTracker() *ipHealthTracker {
	return &ipHealthTracker{entries: make(map[string]*ipHealthEntry)}
}

var defaultIPHealth = newIPHealthTracker()

// orderIPs deduplicates ips and returns healthy IPs rotated in round-robin order.
// Cooled-down IPs are excluded whenever at least one healthy IP exists; if all
// IPs are in cooldown, only the single IP whose cooldown expires soonest is returned.
func (t *ipHealthTracker) orderIPs(ips []net.IPAddr, now time.Time) []net.IPAddr {
	return t.orderIPsForDir(ips, DirAny, now)
}

func (t *ipHealthTracker) orderIPsForDir(ips []net.IPAddr, dir DialDirection, now time.Time) []net.IPAddr {
	seen := make(map[string]struct{}, len(ips))
	dedup := make([]net.IPAddr, 0, len(ips))
	for _, ip := range ips {
		k := ip.String()
		if _, ok := seen[k]; ok {
			continue
		}
		seen[k] = struct{}{}
		dedup = append(dedup, ip)
	}
	if len(dedup) <= 1 {
		return dedup
	}

	t.mu.Lock()
	var healthy []net.IPAddr
	type cooledItem struct {
		ip    net.IPAddr
		until time.Time
	}
	var cooled []cooledItem
	for _, ip := range dedup {
		e := t.entries[ip.String()]
		if e == nil || e.cooldownUntil.IsZero() || !now.Before(e.cooldownUntil) {
			healthy = append(healthy, ip)
		} else {
			cooled = append(cooled, cooledItem{ip: ip, until: e.cooldownUntil})
		}
	}
	t.mu.Unlock()

	if len(healthy) > 0 {
		if len(healthy) == 1 {
			return healthy
		}
		seq := t.rr.Add(1)
		if t.preferHealthyOrderForDir(healthy, dir, now, seq) {
			return healthy
		}
		off := int(seq % uint64(len(healthy)))
		rotated := make([]net.IPAddr, 0, len(healthy))
		rotated = append(rotated, healthy[off:]...)
		rotated = append(rotated, healthy[:off]...)
		return rotated
	}

	sort.Slice(cooled, func(i, j int) bool {
		return cooled[i].until.Before(cooled[j].until)
	})
	return []net.IPAddr{cooled[0].ip}
}

const (
	ipHealthMaxEntries = 1024
	// Evict inactive entries once EWMA decay (0.5^15 < 3e-5) has effectively
	// zeroed out historical signal and any cooldown has elapsed.
	ipHealthStaleTTL = time.Duration(tcpHealthLossHalfLife*15) * time.Second
)

func (t *ipHealthTracker) pruneLocked(now time.Time) {
	if len(t.entries) < ipHealthMaxEntries/2 {
		return
	}
	for k, e := range t.entries {
		if !e.cooldownUntil.IsZero() && now.Before(e.cooldownUntil) {
			continue
		}
		if !e.lastSample.IsZero() && now.Sub(e.lastSample) > ipHealthStaleTTL {
			delete(t.entries, k)
		}
	}
	for len(t.entries) > ipHealthMaxEntries {
		var oldestKey string
		var oldestTime time.Time
		for k, e := range t.entries {
			if oldestKey == "" || e.lastSample.Before(oldestTime) {
				oldestKey = k
				oldestTime = e.lastSample
			}
		}
		if oldestKey == "" {
			break
		}
		delete(t.entries, oldestKey)
	}
}

func (t *ipHealthTracker) recordFailure(ip string, baseCooldown time.Duration, now time.Time) {
	base := baseCooldown
	if base < time.Second {
		base = time.Second
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.pruneLocked(now)
	e := t.entries[ip]
	if e == nil {
		e = &ipHealthEntry{}
		t.entries[ip] = e
	}
	e.failures++
	if e.dialSamples == 0 {
		e.dialFailEWMA = 1.0
	} else {
		e.dialFailEWMA = tcpHealthAlpha*1.0 + (1-tcpHealthAlpha)*e.dialFailEWMA
	}
	e.dialSamples++
	e.lastSample = now
	shift := e.failures - 1
	if shift > 4 {
		shift = 4
	}
	e.cooldownUntil = now.Add(base << shift)
}

func (t *ipHealthTracker) recordSuccess(ip string) {
	t.mu.Lock()
	if e := t.entries[ip]; e != nil {
		e.failures = 0
		e.cooldownUntil = time.Time{}
		if e.dialSamples > 0 {
			e.dialFailEWMA = (1 - tcpHealthAlpha) * e.dialFailEWMA
			e.dialSamples++
		}
		if e.samples == 0 && e.dialFailEWMA < 0.01 {
			delete(t.entries, ip)
		}
	}
	t.mu.Unlock()
}

const (
	tcpHealthAlpha          = 0.3
	tcpHealthMinSegs        = 32
	tcpHealthLossHalfLife   = 120.0 // seconds
	tcpHealthLossSpreadMin  = 0.02  // 2% combined loss+dial-fail difference triggers preference
	tcpHealthLatRatioMin    = 1.5   // 50% effective latency difference triggers preference
	tcpHealthRateRatioMin   = 1.5   // 50% directional throughput difference triggers preference
	tcpHealthExploreModulus = 4
)

func (t *ipHealthTracker) recordTCPPath(ip string, p TCPPath, now time.Time) {
	t.recordTCPPathDir(ip, p, DirAny, now)
}

func (t *ipHealthTracker) recordTCPPathDir(ip string, p TCPPath, dir DialDirection, now time.Time) {
	if p.DataSegsOut < tcpHealthMinSegs {
		return
	}
	loss := float64(p.Retrans) / float64(p.DataSegsOut)
	if loss > 1.0 {
		loss = 1.0
	}
	rtt := p.RTT.Seconds()
	jitter := p.RTTVar.Seconds()

	if dir == DirAny {
		if p.BytesAcked >= 2*p.BytesRecv && p.BytesAcked >= 32<<10 {
			dir = DirUpload
		} else if p.BytesRecv >= 2*p.BytesAcked && p.BytesRecv >= 32<<10 {
			dir = DirDownload
		}
	}
	var rate float64
	if dir == DirDownload {
		if p.Busy > 0 && p.BytesRecv > 0 {
			rate = float64(p.BytesRecv) / p.Busy.Seconds()
		}
	} else {
		rate = float64(p.DeliveryRate)
		if rate <= 0 && p.Busy > 0 && p.BytesAcked > 0 {
			rate = float64(p.BytesAcked) / p.Busy.Seconds()
		}
	}

	t.mu.Lock()
	defer t.mu.Unlock()
	t.pruneLocked(now)
	e := t.entries[ip]
	if e == nil {
		e = &ipHealthEntry{}
		t.entries[ip] = e
	}
	if e.samples == 0 {
		e.lossEWMA = loss
		e.rttEWMA = rtt
		e.jitterEWMA = jitter
	} else {
		e.lossEWMA = tcpHealthAlpha*loss + (1-tcpHealthAlpha)*e.lossEWMA
		e.rttEWMA = tcpHealthAlpha*rtt + (1-tcpHealthAlpha)*e.rttEWMA
		e.jitterEWMA = tcpHealthAlpha*jitter + (1-tcpHealthAlpha)*e.jitterEWMA
	}
	e.samples++
	switch dir {
	case DirUpload:
		if e.upSamples == 0 {
			e.upLossEWMA = loss
			e.upRateEWMA = rate
		} else {
			e.upLossEWMA = tcpHealthAlpha*loss + (1-tcpHealthAlpha)*e.upLossEWMA
			if rate > 0 {
				if e.upRateEWMA <= 0 {
					e.upRateEWMA = rate
				} else {
					e.upRateEWMA = tcpHealthAlpha*rate + (1-tcpHealthAlpha)*e.upRateEWMA
				}
			}
		}
		e.upSamples++
	case DirDownload:
		if e.downSamples == 0 {
			e.downLossEWMA = loss
			e.downRateEWMA = rate
		} else {
			e.downLossEWMA = tcpHealthAlpha*loss + (1-tcpHealthAlpha)*e.downLossEWMA
			if rate > 0 {
				if e.downRateEWMA <= 0 {
					e.downRateEWMA = rate
				} else {
					e.downRateEWMA = tcpHealthAlpha*rate + (1-tcpHealthAlpha)*e.downRateEWMA
				}
			}
		}
		e.downSamples++
	}
	e.lastSample = now
}

func (e *ipHealthEntry) effectiveMetricsForDir(dir DialDirection, now time.Time) (score, lat, rate float64, sampled, rateSampled bool) {
	if e == nil || (e.samples == 0 && e.dialSamples == 0) {
		return 0, 0, 0, false, false
	}
	elapsed := now.Sub(e.lastSample).Seconds()
	if elapsed < 0 {
		elapsed = 0
	}
	decay := math.Pow(0.5, elapsed/tcpHealthLossHalfLife)
	baseLoss := e.lossEWMA
	sampled = e.samples > 0
	switch dir {
	case DirUpload:
		if e.upSamples > 0 {
			baseLoss = e.upLossEWMA
			rate = e.upRateEWMA
			rateSampled = rate > 0
		}
	case DirDownload:
		if e.downSamples > 0 {
			baseLoss = e.downLossEWMA
			rate = e.downRateEWMA
			rateSampled = rate > 0
		}
	}
	score = (baseLoss + e.dialFailEWMA) * decay
	lat = e.rttEWMA + 2*e.jitterEWMA
	return score, lat, rate, sampled, rateSampled
}

func (t *ipHealthTracker) preferHealthyOrder(healthy []net.IPAddr, now time.Time, seq uint64) bool {
	return t.preferHealthyOrderForDir(healthy, DirAny, now, seq)
}

func (t *ipHealthTracker) preferHealthyOrderForDir(healthy []net.IPAddr, dir DialDirection, now time.Time, seq uint64) bool {
	type scoredIP struct {
		ip          net.IPAddr
		loss        float64
		lat         float64
		rate        float64
		sampled     bool
		rateSampled bool
	}
	scored := make([]scoredIP, len(healthy))
	minLoss, maxLoss := math.Inf(1), 0.0
	minLat, maxLat := math.Inf(1), 0.0
	minRate, maxRate := math.Inf(1), 0.0
	sampledCount := 0
	rateSampledCount := 0

	t.mu.Lock()
	for i, ip := range healthy {
		e := t.entries[ip.String()]
		loss, lat, rate, hasSample, hasRate := e.effectiveMetricsForDir(dir, now)
		scored[i] = scoredIP{ip: ip, loss: loss, lat: lat, rate: rate, sampled: hasSample, rateSampled: hasRate}
		if loss < minLoss {
			minLoss = loss
		}
		if loss > maxLoss {
			maxLoss = loss
		}
		if hasSample && lat > 0 {
			sampledCount++
			if lat < minLat {
				minLat = lat
			}
			if lat > maxLat {
				maxLat = lat
			}
		}
		if hasRate && rate > 0 {
			rateSampledCount++
			if rate < minRate {
				minRate = rate
			}
			if rate > maxRate {
				maxRate = rate
			}
		}
	}
	t.mu.Unlock()

	lossGap := maxLoss - minLoss >= tcpHealthLossSpreadMin
	latGap := sampledCount == len(healthy) && minLat > 0 && maxLat > minLat*tcpHealthLatRatioMin
	rateGap := dir != DirAny && rateSampledCount == len(healthy) && minRate > 0 && maxRate >= minRate*tcpHealthRateRatioMin
	if !lossGap && !latGap && !rateGap {
		return false
	}

	sortScored := func() {
		sort.SliceStable(scored, func(i, j int) bool {
			if math.Abs(scored[i].loss-scored[j].loss) >= 1e-6 {
				return scored[i].loss < scored[j].loss
			}
			if dir != DirAny && scored[i].rateSampled && scored[j].rateSampled {
				hi, lo := scored[i].rate, scored[j].rate
				if hi < lo {
					hi, lo = lo, hi
				}
				if lo > 0 && hi >= lo*1.2 {
					return scored[i].rate > scored[j].rate
				}
			}
			if scored[i].sampled != scored[j].sampled {
				return !scored[i].sampled // unsampled IPs stay eligible ahead of worse sampled ones
			}
			return scored[i].lat < scored[j].lat
		})
	}

	// Periodically probe secondary IPs so recovered paths can regain traffic.
	if seq%tcpHealthExploreModulus == 0 {
		sortScored()
		probeIdx := 1 + int((seq/tcpHealthExploreModulus-1)%uint64(len(scored)-1))
		healthy[0] = scored[probeIdx].ip
		outIdx := 1
		for i := range scored {
			if i == probeIdx {
				continue
			}
			healthy[outIdx] = scored[i].ip
			outIdx++
		}
		return true
	}

	sortScored()
	for i := range scored {
		healthy[i] = scored[i].ip
	}
	return true
}

// RecordConnTCPHealth samples kernel TCP_INFO from c before it closes and
// updates defaultIPHealth for its remote IP.
func RecordConnTCPHealth(c net.Conn) {
	RecordConnTCPHealthDir(c, DirAny)
}

// RecordConnTCPHealthDir samples kernel TCP_INFO from c with an explicit
// traffic direction hint and updates defaultIPHealth for its remote IP.
func RecordConnTCPHealthDir(c net.Conn, dir DialDirection) {
	if c == nil {
		return
	}
	ra := c.RemoteAddr()
	if ra == nil {
		return
	}
	host := ra.String()
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	ip := net.ParseIP(host)
	if ip == nil || ip.IsLoopback() || ip.IsUnspecified() {
		return
	}
	p, ok := TCPPathInfo(c)
	if !ok {
		return
	}
	defaultIPHealth.recordTCPPathDir(ip.String(), p, dir, time.Now())
}

// RecordIPFailure records a dial or TLS handshake failure for addr (either a
// bare IP or host:port) so sibling IPs are preferred while addr cools down.
func RecordIPFailure(addr string, baseCooldown time.Duration) {
	host := addr
	if h, _, err := net.SplitHostPort(addr); err == nil {
		host = h
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return
	}
	defaultIPHealth.recordFailure(ip.String(), baseCooldown, time.Now())
}
