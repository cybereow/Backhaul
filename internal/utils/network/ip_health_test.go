package network

import (
	"net"
	"testing"
	"time"
)

func TestIPHealthOrderSpreadsAndSkipsCooledIP(t *testing.T) {
	tr := newIPHealthTracker()
	now := time.Now()
	ips := []net.IPAddr{
		{IP: net.ParseIP("185.143.233.64")},
		{IP: net.ParseIP("185.143.233.65")},
	}

	// Both healthy: round-robin rotates the first choice.
	first0 := tr.orderIPs(ips, now)
	first1 := tr.orderIPs(ips, now)
	if len(first0) != 2 || len(first1) != 2 {
		t.Fatalf("expected 2 healthy IPs, got %d and %d", len(first0), len(first1))
	}
	if first0[0].String() == first1[0].String() {
		t.Fatalf("expected round-robin to alternate primary IP, both picked %s", first0[0].String())
	}

	// Cool down .65: only .64 is returned.
	tr.recordFailure("185.143.233.65", 10*time.Second, now)
	got := tr.orderIPs(ips, now.Add(time.Second))
	if len(got) != 1 || got[0].String() != "185.143.233.64" {
		t.Fatalf("expected only healthy .64 while .65 is cooled, got %v", got)
	}

	// Cool down .64 for longer: only .65 (soonest to expire) is returned.
	tr.recordFailure("185.143.233.64", 30*time.Second, now)
	got = tr.orderIPs(ips, now.Add(2*time.Second))
	if len(got) != 1 || got[0].String() != "185.143.233.65" {
		t.Fatalf("expected soonest-expiring .65 when all cooled, got %v", got)
	}

	// Success clears cooldown.
	tr.recordSuccess("185.143.233.65")
	got = tr.orderIPs(ips, now.Add(3*time.Second))
	if len(got) != 1 || got[0].String() != "185.143.233.65" {
		t.Fatalf("expected .65 healthy after recordSuccess, got %v", got)
	}
}

func TestIPHealthExponentialCooldown(t *testing.T) {
	tr := newIPHealthTracker()
	now := time.Now()
	base := 10 * time.Second

	tr.recordFailure("185.143.233.65", base, now)
	e := tr.entries["185.143.233.65"]
	if got := e.cooldownUntil.Sub(now); got != 10*time.Second {
		t.Fatalf("1st failure cooldown = %v, want 10s", got)
	}

	tr.recordFailure("185.143.233.65", base, now)
	if got := e.cooldownUntil.Sub(now); got != 20*time.Second {
		t.Fatalf("2nd failure cooldown = %v, want 20s", got)
	}

	tr.recordFailure("185.143.233.65", base, now)
	if got := e.cooldownUntil.Sub(now); got != 40*time.Second {
		t.Fatalf("3rd failure cooldown = %v, want 40s", got)
	}
}

func TestRecordIPFailureParsesHostPortAndCoolsDown(t *testing.T) {
	defaultIPHealth.recordSuccess("185.173.129.53")
	defaultIPHealth.recordSuccess("45.135.241.131")
	t.Cleanup(func() {
		defaultIPHealth.recordSuccess("185.173.129.53")
		defaultIPHealth.recordSuccess("45.135.241.131")
	})

	RecordIPFailure("185.173.129.53:443", 30*time.Second)
	ips := []net.IPAddr{
		{IP: net.ParseIP("185.173.129.53")},
		{IP: net.ParseIP("45.135.241.131")},
	}
	got := defaultIPHealth.orderIPs(ips, time.Now())
	if len(got) != 1 || got[0].String() != "45.135.241.131" {
		t.Fatalf("expected healthy sibling 45.135.241.131 after RecordIPFailure, got %v", got)
	}
}
