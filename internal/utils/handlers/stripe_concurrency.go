package handlers

const defaultReprobeTicks = 6

// sendConcurrencyController is a pure, signal-driven hill-climbing controller
// that tracks the effective send/scale-up concurrency limit K for one
// direction independently. It is completely provider-agnostic and adapts to
// asymmetric paths by reverting when adding legs plateaus or degrades rate.
type sendConcurrencyController struct {
	baselineBps   uint64
	curLimit      int // 0 = uncapped (use all availLegs), >= 1 = cap in-flight send legs
	bestK         int
	bestBps       uint64
	probePending  bool
	prevK         int
	prevBps       uint64
	degradedTicks int
	stableTicks   int
	scaleBlocked  bool
	reprobeTicks  int
}

func newSendConcurrencyController(baselineBps uint64) *sendConcurrencyController {
	return &sendConcurrencyController{
		baselineBps:  baselineBps,
		bestK:        1,
		bestBps:      baselineBps,
		reprobeTicks: defaultReprobeTicks,
	}
}

func (c *sendConcurrencyController) noteScaledUp(prevK int, prevBps uint64) {
	c.prevK = prevK
	c.prevBps = prevBps
	c.probePending = true
	c.stableTicks = 0
}

func (c *sendConcurrencyController) observe(curBps uint64, availLegs int) (newLimit int, allowScaleUp bool, changed bool) {
	if availLegs < 2 {
		return c.curLimit, false, false
	}
	k := availLegs
	if c.curLimit > 0 && c.curLimit < availLegs {
		k = c.curLimit
	}

	if c.probePending {
		c.probePending = false
		gain := curBps*20 >= c.prevBps*21 // >= +5% marginal gain
		if k > c.prevK {
			if gain {
				c.bestK = k
				c.bestBps = curBps
				c.scaleBlocked = false
				c.stableTicks = 0
				c.degradedTicks = 0
				if k == availLegs {
					allowScaleUp = true
				}
			} else {
				c.curLimit = c.prevK
				c.bestK = c.prevK
				if c.prevBps > c.bestBps {
					c.bestBps = c.prevBps
				}
				c.scaleBlocked = true
				c.stableTicks = 0
				changed = true
			}
		} else if k < c.prevK {
			// Do not lock in a smaller window just because demand stayed flat.
			c.stableTicks = 0
			c.degradedTicks = 0
			c.scaleBlocked = true
			if gain {
				c.curLimit = k
				c.bestK = k
				c.bestBps = curBps
			} else {
				c.curLimit = c.prevK
				changed = true
			}
		}
		return c.curLimit, allowScaleUp, changed
	}

	if curBps > c.bestBps {
		c.bestBps = curBps
		c.bestK = k
		c.degradedTicks = 0
	}

	// A historical peak can be unreachable with one leg. Always re-test
	// after a bounded number of active samples, even below that peak.
	// Also leave a cooldown after an unsuccessful reduction.
	if c.scaleBlocked {
		if c.stableTicks < c.reprobeTicks {
			c.stableTicks++
			if c.stableTicks == c.reprobeTicks {
				c.scaleBlocked = false
				c.stableTicks = 0
			}
			return c.curLimit, false, false
		}
		c.scaleBlocked = false
		c.stableTicks = 0
	}
	if c.curLimit > 0 && k < availLegs && k == 1 {
		c.prevK, c.prevBps = k, curBps
		c.curLimit = k + 1
		c.probePending = true
		return c.curLimit, false, true
	}

	ref := c.bestBps
	if c.baselineBps >= 5<<20 && c.baselineBps > ref {
		ref = c.baselineBps
	}
	if ref >= 5<<20 && curBps < ref*3/4 {
		c.degradedTicks++
		if c.degradedTicks >= 2 && k > 1 {
			target := k / 2
			if c.bestK > 0 && c.bestK < k && c.bestK > target {
				target = c.bestK
			}
			if target < 1 {
				target = 1
			}
			c.prevK = k
			c.prevBps = curBps
			c.curLimit = target
			c.probePending = true
			c.scaleBlocked = true
			c.degradedTicks = 0
			c.stableTicks = 0
			return c.curLimit, false, true
		}
		return c.curLimit, false, false
	}

	c.degradedTicks = 0
	if c.curLimit > 0 && k < availLegs {
		c.prevK = k
		c.prevBps = curBps
		c.curLimit = k + 1
		c.probePending = true
		return c.curLimit, false, true
	}
	if k == availLegs {
		return c.curLimit, true, false
	}
	return c.curLimit, false, false
}
