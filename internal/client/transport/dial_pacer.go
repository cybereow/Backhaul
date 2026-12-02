package transport

import (
	"context"
	"net"
	"sync"
	"time"
)

const (
	defaultMaxInFlightDials = 2
	defaultMinDialInterval  = 350 * time.Millisecond

	defaultWSMaxInFlightDials = 6
	defaultWSDialBurst        = 6
	defaultWSDialInterval     = 100 * time.Millisecond
)

func allEndpointsLoopback(endpoints []wsEndpoint) bool {
	if len(endpoints) == 0 {
		return false
	}
	for _, ep := range endpoints {
		host := ep.edgeIP
		if host == "" {
			if h, _, err := net.SplitHostPort(ep.addr); err == nil {
				host = h
			} else {
				host = ep.addr
			}
		}
		if host != "127.0.0.1" && host != "localhost" && host != "::1" {
			return false
		}
	}
	return true
}

// dialPacer bounds both concurrent in-flight outbound handshakes and the launch
// interval between them so a pool refill/growth burst never triggers edge/CDN
// per-IP rate limiting. When burst > 1, a GCRA token bucket lets healthy
// bursts refill quickly without exceeding the sustained rate.
type dialPacer struct {
	enabled     bool
	sem         chan struct{}
	burst       int
	minInterval time.Duration
	mu          sync.Mutex
	nextAt      time.Time
}

func newDialPacer(enabled bool, maxInFlight int, minInterval time.Duration) *dialPacer {
	return newBurstDialPacer(enabled, maxInFlight, 1, minInterval)
}

func newBurstDialPacer(enabled bool, maxInFlight, burst int, minInterval time.Duration) *dialPacer {
	if maxInFlight <= 0 {
		maxInFlight = 1
	}
	if burst < 1 {
		burst = 1
	}
	return &dialPacer{
		enabled:     enabled,
		sem:         make(chan struct{}, maxInFlight),
		burst:       burst,
		minInterval: minInterval,
	}
}

func (p *dialPacer) acquire(ctx context.Context, backoff *dialBackoff, maxWait time.Duration) (release func(), isProbe bool, ok bool) {
	if backoff != nil {
		isProbe, ok = backoff.tryAcquire(time.Now())
		if !ok {
			return nil, false, false
		}
	}
	if p == nil || !p.enabled {
		return func() {}, isProbe, true
	}

	deadline := time.Now().Add(maxWait)
	semTimer := time.NewTimer(maxWait)
	select {
	case p.sem <- struct{}{}:
		semTimer.Stop()
	case <-ctx.Done():
		semTimer.Stop()
		if backoff != nil {
			backoff.cancelProbe(isProbe)
		}
		return nil, false, false
	case <-semTimer.C:
		if backoff != nil {
			backoff.cancelProbe(isProbe)
		}
		return nil, false, false
	}

	if backoff != nil && !isProbe && !backoff.ready(time.Now()) {
		<-p.sem
		return nil, false, false
	}

	remaining := time.Until(deadline)
	if remaining < 0 {
		remaining = 0
	}

	p.mu.Lock()
	now := time.Now()
	earliest := now.Add(-time.Duration(p.burst-1) * p.minInterval)
	if p.nextAt.IsZero() || p.nextAt.Before(earliest) {
		p.nextAt = earliest
	}
	launch := p.nextAt
	if launch.Before(now) {
		launch = now
	}
	wait := launch.Sub(now)
	if wait > remaining {
		p.mu.Unlock()
		<-p.sem
		if backoff != nil {
			backoff.cancelProbe(isProbe)
		}
		return nil, false, false
	}
	p.nextAt = p.nextAt.Add(p.minInterval)
	p.mu.Unlock()

	if wait > 0 {
		waitTimer := time.NewTimer(wait)
		select {
		case <-waitTimer.C:
		case <-ctx.Done():
			waitTimer.Stop()
			<-p.sem
			if backoff != nil {
				backoff.cancelProbe(isProbe)
			}
			return nil, false, false
		}
		if backoff != nil && !isProbe && !backoff.ready(time.Now()) {
			<-p.sem
			return nil, false, false
		}
	}

	return sync.OnceFunc(func() { <-p.sem }), isProbe, true
}
