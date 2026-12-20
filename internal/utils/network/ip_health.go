package network

import (
	"math"
	"net"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

type ipHealthEntry struct {
	failures      int
	cooldownUntil time.Time
	dialFailEWMA  float64
	dialSamples   int
	lossEWMA      float64
	rttEWMA       float64
	jitterEWMA    float64
	samples       int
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
		if t.preferHealthyOrder(healthy, now, seq) {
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

func (t *ipHealthTracker) recordFailure(ip string, baseCooldown time.Duration, now time.Time) {
	base := baseCooldown
	if base < time.Second {
		base = time.Second
	}
	t.mu.Lock()
	defer t.mu.Unlock()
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
	tcpHealthExploreModulus = 4
)

func (t *ipHealthTracker) recordTCPPath(ip string, p TCPPath, now time.Time) {
	if p.DataSegsOut < tcpHealthMinSegs {
		return
	}
	loss := float64(p.Retrans) / float64(p.DataSegsOut)
	if loss > 1.0 {
		loss = 1.0
	}
	rtt := p.RTT.Seconds()
	jitter := p.RTTVar.Seconds()

	t.mu.Lock()
	defer t.mu.Unlock()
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
	e.lastSample = now
}

func (e *ipHealthEntry) effectiveMetrics(now time.Time) (score, lat float64) {
	if e == nil || (e.samples == 0 && e.dialSamples == 0) {
		return 0, 0
	}
	elapsed := now.Sub(e.lastSample).Seconds()
	if elapsed < 0 {
		elapsed = 0
	}
	decay := math.Pow(0.5, elapsed/tcpHealthLossHalfLife)
	score = (e.lossEWMA + e.dialFailEWMA) * decay
	lat = e.rttEWMA + 2*e.jitterEWMA
	return score, lat
}

func (t *ipHealthTracker) preferHealthyOrder(healthy []net.IPAddr, now time.Time, seq uint64) bool {
	type scoredIP struct {
		ip      net.IPAddr
		loss    float64
		lat     float64
		sampled bool
	}
	scored := make([]scoredIP, len(healthy))
	minLoss, maxLoss := math.Inf(1), 0.0
	minLat, maxLat := math.Inf(1), 0.0
	sampledCount := 0

	t.mu.Lock()
	for i, ip := range healthy {
		e := t.entries[ip.String()]
		loss, lat := e.effectiveMetrics(now)
		hasSample := e != nil && e.samples > 0
		scored[i] = scoredIP{ip: ip, loss: loss, lat: lat, sampled: hasSample}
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
	}
	t.mu.Unlock()

	lossGap := maxLoss - minLoss >= tcpHealthLossSpreadMin
	latGap := sampledCount == len(healthy) && minLat > 0 && maxLat > minLat*tcpHealthLatRatioMin
	if !lossGap && !latGap {
		return false
	}

	// Periodically probe secondary IPs so recovered paths can regain traffic.
	if seq%tcpHealthExploreModulus == 0 {
		// Pick a non-best candidate deterministically across exploration turns.
		sort.SliceStable(scored, func(i, j int) bool {
			return scored[i].loss < scored[j].loss
		})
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

	sort.SliceStable(scored, func(i, j int) bool {
		if math.Abs(scored[i].loss-scored[j].loss) >= 1e-6 {
			return scored[i].loss < scored[j].loss
		}
		if scored[i].sampled != scored[j].sampled {
			return !scored[i].sampled // unsampled IPs stay eligible ahead of worse sampled ones
		}
		return scored[i].lat < scored[j].lat
	})
	for i := range scored {
		healthy[i] = scored[i].ip
	}
	return true
}

// RecordConnTCPHealth samples kernel TCP_INFO from c before it closes and
// updates defaultIPHealth for its remote IP.
func RecordConnTCPHealth(c net.Conn) {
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
	defaultIPHealth.recordTCPPath(ip.String(), p, time.Now())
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
