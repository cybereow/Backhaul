package handlers

import "testing"

const mbps = uint64(1_000_000 / 8) // bytes/s per Mbps

func TestSendConcurrencyControllerHillClimbAndRevertOnDrop(t *testing.T) {
	c := newSendConcurrencyController(200 * mbps)

	// Steady at 4 legs achieving 389 Mbps: allowed to scale up.
	lim, allow, changed := c.observe(389*mbps, 4)
	if !allow || changed || lim != 0 {
		t.Fatalf("at 4 legs: got lim=%d allow=%v changed=%v, want 0/true/false", lim, allow, changed)
	}
	c.noteScaledUp(4, 389*mbps)

	// Scaled up to 6 legs, throughput collapses to 254 Mbps -> must revert to 4 and block scaling.
	lim, allow, changed = c.observe(254*mbps, 6)
	if !changed || allow || lim != 4 {
		t.Fatalf("after drop at 6 legs: got lim=%d allow=%v changed=%v, want 4/false/true", lim, allow, changed)
	}
	if !c.scaleBlocked {
		t.Fatalf("expected scaleBlocked=true after reverting")
	}

	// Next tick at lim=4 remains blocked from scaling.
	lim, allow, changed = c.observe(380*mbps, 6)
	if allow || changed || lim != 4 {
		t.Fatalf("blocked tick: got lim=%d allow=%v changed=%v, want 4/false/false", lim, allow, changed)
	}
}

func TestSendConcurrencyControllerScalesUpOnGain(t *testing.T) {
	c := newSendConcurrencyController(200 * mbps)

	_, allow, _ := c.observe(500*mbps, 4)
	if !allow {
		t.Fatalf("expected allowScaleUp at 4 legs")
	}
	c.noteScaledUp(4, 500*mbps)

	lim, allow, changed := c.observe(700*mbps, 6)
	if !allow || changed || lim != 0 {
		t.Fatalf("at 6 legs with gain: got lim=%d allow=%v changed=%v, want 0/true/false", lim, allow, changed)
	}
	c.noteScaledUp(6, 700*mbps)

	lim, allow, changed = c.observe(900*mbps, 8)
	if !allow || changed || lim != 0 {
		t.Fatalf("at 8 legs with gain: got lim=%d allow=%v changed=%v, want 0/true/false", lim, allow, changed)
	}
	if c.bestK != 8 || c.bestBps != 900*mbps {
		t.Fatalf("unexpected best: K=%d Bps=%d", c.bestK, c.bestBps)
	}
}

func TestSendConcurrencyControllerStepDownOnDegradation(t *testing.T) {
	c := newSendConcurrencyController(300 * mbps)

	// Record peak at 6 legs.
	c.observe(400*mbps, 6)

	// First degraded tick (< 75% of 400 Mbps): does not step down yet.
	lim, allow, changed := c.observe(200*mbps, 6)
	if changed || allow || lim != 0 {
		t.Fatalf("first degraded tick: got lim=%d allow=%v changed=%v, want 0/false/false", lim, allow, changed)
	}

	// Second consecutive degraded tick: steps down to k/2 = 3.
	lim, allow, changed = c.observe(200*mbps, 6)
	if !changed || allow || lim != 3 {
		t.Fatalf("second degraded tick: got lim=%d allow=%v changed=%v, want 3/false/true", lim, allow, changed)
	}
}

func TestSendConcurrencyControllerReprobesAfterStableWindow(t *testing.T) {
	c := newSendConcurrencyController(200 * mbps)
	c.observe(380*mbps, 4)
	c.noteScaledUp(4, 380*mbps)
	lim, _, _ := c.observe(250*mbps, 6)
	if lim != 4 || !c.scaleBlocked {
		t.Fatalf("expected revert to 4 and scaleBlocked=true, got lim=%d blocked=%v", lim, c.scaleBlocked)
	}

	for i := 0; i < defaultReprobeTicks; i++ {
		lim, allow, changed := c.observe(380*mbps, 6)
		if allow || changed || lim != 4 {
			t.Fatalf("stable tick %d: got lim=%d allow=%v changed=%v, want 4/false/false", i, lim, allow, changed)
		}
	}

	// After stable window expires, controller should probe up 4 -> 5.
	lim, _, changed := c.observe(380*mbps, 6)
	if !changed || lim != 5 {
		t.Fatalf("reprobe tick: got lim=%d changed=%v, want 5/true", lim, changed)
	}
}

func TestSendConcurrencyControllerAsymmetricDirections(t *testing.T) {
	dl := newSendConcurrencyController(200 * mbps)
	ul := newSendConcurrencyController(200 * mbps)

	// Both start at 4 legs and scale to 6.
	dl.observe(389*mbps, 4)
	dl.noteScaledUp(4, 389*mbps)
	ul.observe(936*mbps, 4)
	ul.noteScaledUp(4, 936*mbps)

	// DL collapses 389 -> 254 Mbps at 6 legs; UL keeps growing 936 -> 1150 Mbps.
	dlLim, dlAllow, dlChanged := dl.observe(254*mbps, 6)
	ulLim, ulAllow, ulChanged := ul.observe(1150*mbps, 6)

	if !dlChanged || dlAllow || dlLim != 4 {
		t.Fatalf("DL direction: got lim=%d allow=%v changed=%v, want 4/false/true", dlLim, dlAllow, dlChanged)
	}
	if ulChanged || !ulAllow || ulLim != 0 {
		t.Fatalf("UL direction: got lim=%d allow=%v changed=%v, want 0/true/false", ulLim, ulAllow, ulChanged)
	}
}

func TestSendConcurrencyControllerRecoveryBelowOldPeak(t *testing.T) {
	c := newSendConcurrencyController(9 << 20)
	for _, speed := range []uint64{9, 1, 1, 2} {
		c.observe(speed<<20, 2)
	}
	if c.curLimit != 1 {
		t.Fatal("expected reduced parallelism after successful down-probe")
	}
	// One leg remains faster than the dip but below the historical peak.
	for i := 0; i <= defaultReprobeTicks; i++ {
		lim, _, changed := c.observe(2<<20, 2)
		if changed && lim == 2 {
			if lim, _, changed = c.observe(5<<20, 2); changed || lim != 2 {
				t.Fatal("failed to keep recovered leg")
			}
			return
		}
	}
	t.Fatal("stuck on one leg below prior baseline")
}

func TestSendConcurrencyControllerFlatProbe(t *testing.T) {
	c := newSendConcurrencyController(0)
	for _, speed := range []uint64{9, 1, 1, 1} {
		c.observe(speed<<20, 2)
	}
	if c.curLimit != 2 {
		t.Fatalf("flat rate should restore both legs, got %d", c.curLimit)
	}
}

func TestPreferStripeLegPacing(t *testing.T) {
	if !preferStripeLeg(true, false, 10, 20, false, 100) {
		t.Fatal("slept despite a ready sibling")
	}
	if preferStripeLeg(false, true, 20, 10, true, 100) {
		t.Fatal("picked full queue")
	}
	if preferStripeLeg(true, false, 10, 120, false, 100) {
		t.Fatal("ignored slow-leg penalty")
	}
	if !preferStripeLeg(false, false, 20, 10, true, 100) {
		t.Fatal("ignored ECT")
	}
}
