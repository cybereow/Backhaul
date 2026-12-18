package network

import (
	"net"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

type ipHealthEntry struct {
	failures      int
	cooldownUntil time.Time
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
		off := int(t.rr.Add(1) % uint64(len(healthy)))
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
	shift := e.failures - 1
	if shift > 4 {
		shift = 4
	}
	e.cooldownUntil = now.Add(base << shift)
}

func (t *ipHealthTracker) recordSuccess(ip string) {
	t.mu.Lock()
	delete(t.entries, ip)
	t.mu.Unlock()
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
