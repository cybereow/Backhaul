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

func TestIPHealthPrefersLowerLossIPAndStillExplores(t *testing.T) {
	tr := newIPHealthTracker()
	now := time.Now()
	ips := []net.IPAddr{
		{IP: net.ParseIP("185.173.129.53")},
		{IP: net.ParseIP("45.135.241.131")},
	}

	// Simulate Chabokan observations: .131 has 0.06% retrans, .53 has 25% retrans + higher jitter.
	tr.recordTCPPath("45.135.241.131", TCPPath{
		RTT:         78 * time.Millisecond,
		RTTVar:      1 * time.Millisecond,
		Retrans:     15,
		DataSegsOut: 22926,
	}, now)
	tr.recordTCPPath("185.173.129.53", TCPPath{
		RTT:         85 * time.Millisecond,
		RTTVar:      7 * time.Millisecond,
		Retrans:     2721,
		DataSegsOut: 10571,
	}, now)

	// A successful TCP dial on the lossy IP must not erase its measured packet loss.
	tr.recordSuccess("185.173.129.53")

	preferredFirst := 0
	exploredOther := 0
	for i := 0; i < 16; i++ {
		got := tr.orderIPs(ips, now.Add(time.Duration(i)*time.Second))
		if len(got) != 2 {
			t.Fatalf("expected both healthy IPs returned, got %v", got)
		}
		if got[0].String() == "45.135.241.131" {
			preferredFirst++
		} else {
			exploredOther++
		}
	}
	if preferredFirst < 11 {
		t.Fatalf("expected low-loss IP 45.135.241.131 to be preferred most of the time, got %d/16", preferredFirst)
	}
	if exploredOther == 0 {
		t.Fatalf("expected periodic exploration of secondary IP, got 0/16")
	}
}

func TestIPHealthLossDecaysOverTime(t *testing.T) {
	tr := newIPHealthTracker()
	now := time.Now()
	ips := []net.IPAddr{
		{IP: net.ParseIP("185.173.129.53")},
		{IP: net.ParseIP("45.135.241.131")},
	}

	tr.recordTCPPath("45.135.241.131", TCPPath{
		RTT:         78 * time.Millisecond,
		RTTVar:      1 * time.Millisecond,
		Retrans:     1,
		DataSegsOut: 1000,
	}, now)
	tr.recordTCPPath("185.173.129.53", TCPPath{
		RTT:         78 * time.Millisecond,
		RTTVar:      1 * time.Millisecond,
		Retrans:     250,
		DataSegsOut: 1000,
	}, now)

	// After 20 minutes (10 half-lives), 25% loss decays below the 2% spread threshold,
	// so pure round-robin resumes.
	later := now.Add(20 * time.Minute)
	first0 := tr.orderIPs(ips, later)
	first1 := tr.orderIPs(ips, later)
	if first0[0].String() == first1[0].String() {
		t.Fatalf("expected round-robin to resume after loss decay, both picked %s", first0[0].String())
	}
}

func TestIPHealthPenalizesDialFailRate(t *testing.T) {
	tr := newIPHealthTracker()
	now := time.Now()
	ips := []net.IPAddr{
		{IP: net.ParseIP("45.135.241.131")},
		{IP: net.ParseIP("185.173.129.53")},
	}

	// Simulate .131 dropping 2 TLS handshakes then recovering, while .53 succeeds cleanly.
	tr.recordFailure("45.135.241.131", 5*time.Second, now)
	tr.recordFailure("45.135.241.131", 5*time.Second, now)
	tr.recordSuccess("45.135.241.131")
	tr.recordSuccess("185.173.129.53")

	preferredClean := 0
	for i := 0; i < 8; i++ {
		got := tr.orderIPs(ips, now.Add(time.Minute))
		if got[0].String() == "185.173.129.53" {
			preferredClean++
		}
	}
	if preferredClean < 5 {
		t.Fatalf("expected clean-handshake IP 185.173.129.53 to be preferred after .131 dial failures, got %d/8", preferredClean)
	}
}

func TestIPHealthDirectionalPreferenceAndExploration(t *testing.T) {
	tr := newIPHealthTracker()
	now := time.Now()
	ips := []net.IPAddr{
		{IP: net.ParseIP("45.135.241.131")},
		{IP: net.ParseIP("185.173.129.53")},
	}

	// .131 is great for download (100 Mbps, 0.1% loss) but shaped on upload (6 Mbps).
	tr.recordTCPPathDir("45.135.241.131", TCPPath{
		RTT:          78 * time.Millisecond,
		Retrans:      1,
		DataSegsOut:  1000,
		DeliveryRate: 12_500_000,
	}, DirDownload, now)
	tr.recordTCPPathDir("45.135.241.131", TCPPath{
		RTT:          78 * time.Millisecond,
		Retrans:      5,
		DataSegsOut:  1000,
		DeliveryRate: 750_000,
	}, DirUpload, now)

	// .53 is great for upload (40 Mbps, 0.5% loss) but lossy on download (25% loss).
	tr.recordTCPPathDir("185.173.129.53", TCPPath{
		RTT:          85 * time.Millisecond,
		Retrans:      250,
		DataSegsOut:  1000,
		DeliveryRate: 2_000_000,
	}, DirDownload, now)
	tr.recordTCPPathDir("185.173.129.53", TCPPath{
		RTT:          85 * time.Millisecond,
		Retrans:      5,
		DataSegsOut:  1000,
		DeliveryRate: 5_000_000,
	}, DirUpload, now)

	dlBest, dlExplore := 0, 0
	for i := 0; i < 8; i++ {
		dl := tr.orderIPsForDir(ips, DirDownload, now.Add(time.Duration(i)*time.Second))
		if dl[0].String() == "45.135.241.131" {
			dlBest++
		} else {
			dlExplore++
		}
	}
	ulBest, ulExplore := 0, 0
	for i := 0; i < 8; i++ {
		ul := tr.orderIPsForDir(ips, DirUpload, now.Add(time.Duration(i)*time.Second))
		if ul[0].String() == "185.173.129.53" {
			ulBest++
		} else {
			ulExplore++
		}
	}
	if dlBest != 6 || dlExplore != 2 {
		t.Fatalf("download preference/explore = %d/%d, want 6/2", dlBest, dlExplore)
	}
	if ulBest != 6 || ulExplore != 2 {
		t.Fatalf("upload preference/explore = %d/%d, want 6/2", ulBest, ulExplore)
	}
}

func TestIPHealthDownloadIgnoresSenderDeliveryRate(t *testing.T) {
	tr := newIPHealthTracker()
	now := time.Now()
	// Receive-dominant connection where local sender DeliveryRate is tiny (just ACKs),
	// while actual BytesRecv/Busy reflects fast download.
	tr.recordTCPPathDir("185.143.233.120", TCPPath{
		RTT:          80 * time.Millisecond,
		Retrans:      0,
		DataSegsOut:  100,
		BytesAcked:   10 << 10,
		BytesRecv:    5 << 20,
		Busy:         time.Second,
		DeliveryRate: 1_000, // tiny sender ACK rate must not poison download score
	}, DirDownload, now)
	e := tr.entries["185.143.233.120"]
	if e == nil || e.downRateEWMA < 4_000_000 {
		t.Fatalf("expected downRateEWMA derived from BytesRecv/Busy (>=4MB/s), got %+v", e)
	}
}
