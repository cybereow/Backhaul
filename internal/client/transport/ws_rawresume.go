package transport

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/musix/backhaul/internal/utils"
	"github.com/musix/backhaul/internal/utils/handlers"
	"github.com/musix/backhaul/internal/utils/network"
)

func parseRawFlowID(s string) (uint64, bool) {
	if len(s) == 0 {
		return 0, false
	}
	id, err := strconv.ParseUint(s, 16, 64)
	if err != nil || id == 0 {
		return 0, false
	}
	return id, true
}

func parseRawAttach(s string) (flowID uint64, mode, flags byte, ok bool) {
	idStr, rest, found := strings.Cut(s, "|")
	if !found {
		return 0, 0, 0, false
	}
	id, idOK := parseRawFlowID(idStr)
	if !idOK {
		return 0, 0, 0, false
	}
	modeStr, flagStr, found := strings.Cut(rest, "|")
	if !found {
		return 0, 0, 0, false
	}
	m, err1 := strconv.ParseUint(modeStr, 10, 8)
	f, err2 := strconv.ParseUint(flagStr, 10, 8)
	if err1 != nil || err2 != nil {
		return 0, 0, 0, false
	}
	return id, byte(m), byte(f), true
}

func (c *WsTransport) localDialerRawResumable(g *wsGeneration, tunnelCon *network.WebSocketConn, remoteAddr string, port int, flowID uint64, replay bool) {
	ctx := c.ctx
	recvBuf, sendBuf := localBufSizes(remoteAddr, true)

	if replay {
		c.rawSwapMu.Lock()
		if c.rawSwappers == nil {
			c.rawSwappers = make(map[uint64]*handlers.PumpSwapper)
		}
		_, running := c.rawSwappers[flowID]
		admit := !running && c.rawGone.admit(flowID, time.Now())
		if admit {
			c.rawSwappers[flowID] = nil
		}
		c.rawSwapMu.Unlock()
		if !admit {
			c.logger.Debugf("a second opening of raw flow %016x was dropped", flowID)
			tunnelCon.Close()
			return
		}
	}

	forget := func() {
		c.rawSwapMu.Lock()
		delete(c.rawSwappers, flowID)
		delete(c.rawActiveStripes, flowID)
		if grp, ok := c.rawStripeGroups[flowID]; ok {
			delete(c.rawStripeGroups, flowID)
			if grp.timer != nil {
				grp.timer.Stop()
			}
			for _, item := range grp.legs {
				item.leg.Close()
			}
		}
		if replay {
			c.rawGone.finished(flowID, time.Now())
		}
		c.rawSwapMu.Unlock()
	}

	localConnection, err := network.TcpDialer(ctx, remoteAddr, "", c.config.DialTimeOut, c.config.KeepAlive, true, 1, recvBuf, sendBuf, 0)
	if err != nil {
		c.logger.Errorf("local dialer: %v", err)
		forget()
		tunnelCon.Close()
		return
	}

	left, raw := tunnelCon.Detach()
	if !g.own(raw) {
		localConnection.Close()
		forget()
		return
	}
	leg := handlers.NewDetachedRawConn(raw, left, func() { g.release(raw) })
	swapper := handlers.NewPromotablePump(ctx, false, localConnection, handlers.NewHalfCloseConn(leg), c.logger, c.usageMonitor, port, c.config.Sniffer)
	if swapper == nil {
		forget()
		return
	}
	if replay {
		grant := handlers.DefaultReplayBudget.Open(true)
		if grant == nil {
			c.logger.Warnf("raw resumable flow %016x refused: replay memory budget exhausted", flowID)
			forget()
			swapper.Abort()
			return
		}
		defer grant.Release()
		swapper.SetReplayGrower(grant.Grow)
		swapper.SetReplayShrinker(grant.Shrink)
		swapper.OnReplayEnd(grant.Release)
		if err := swapper.EnableReplay(grant.Limit()); err != nil {
			c.logger.Errorf("raw resumable flow %016x: %v", flowID, err)
			forget()
			swapper.Abort()
			return
		}
		if w := c.config.ResumeWindow; w != 0 {
			swapper.SetResumeWindow(w)
		}
		if c.config.RawStripe < 2 && !c.config.RawSplitDir {
			swapper.EnableRawSpliceOffload()
		}
	}

	c.rawSwapMu.Lock()
	if c.rawSwappers == nil {
		c.rawSwappers = make(map[uint64]*handlers.PumpSwapper)
	}
	c.rawSwappers[flowID] = swapper
	c.rawSwapMu.Unlock()

	swapper.Start()
	<-swapper.DoneWait()
	forget()
}

func (c *WsTransport) handleRawAttach(g *wsGeneration, tunnelConn *network.WebSocketConn, flowID uint64, mode, flags byte) {
	ctx := c.ctx
	left, raw := tunnelConn.Detach()
	if !g.own(raw) {
		return
	}
	leg := handlers.NewDetachedRawConn(raw, left, func() { g.release(raw) })

	c.rawSwapMu.Lock()
	swapper, known := c.rawSwappers[flowID]
	c.rawSwapMu.Unlock()
	pending := known && swapper == nil

	reject := func(reason byte, why string) {
		c.logger.Debugf("raw attach of flow %016x refused: %s", flowID, why)
		_ = leg.SetWriteDeadline(time.Now().Add(3 * time.Second))
		_ = utils.WriteAttachVerdict(leg, false, reason)
		leg.Close()
	}

	if mode == utils.AttachResume && flags&^utils.AttachFlagReopen == 0 {
		if !known && flags&utils.AttachFlagReopen != 0 {
			c.rawSwapMu.Lock()
			never := c.rawGone.neverSeen(flowID, time.Now())
			c.rawSwapMu.Unlock()
			if never {
				reject(utils.AttachRejectNeverSeen, "never seen: to be opened again")
				return
			}
		}
		c.handleRawResumeAttach(ctx, leg, flowID, swapper, pending, reject)
		return
	}

	if mode == utils.AttachSpliceStripe {
		c.handleRawSpliceStripeAttach(ctx, leg, flowID, flags, swapper, pending, reject)
		return
	}
	if mode == utils.AttachSpliceAddLeg {
		c.handleRawSpliceAddLegAttach(leg, flowID, reject)
		return
	}
	if mode == utils.AttachSplitDir {
		c.handleRawSplitDirAttach(ctx, leg, flowID, flags, swapper, pending, reject)
		return
	}

	if mode == utils.AttachSpliceStripe {
		c.handleRawSpliceStripeAttach(ctx, leg, flowID, flags, swapper, pending, reject)
		return
	}
	if mode == utils.AttachSpliceAddLeg {
		c.handleRawSpliceAddLegAttach(leg, flowID, reject)
		return
	}
	if mode == utils.AttachSplitDir {
		c.handleRawSplitDirAttach(ctx, leg, flowID, flags, swapper, pending, reject)
		return
	}

	switch {
	case mode != utils.AttachDrained || flags != 0:
		reject(utils.AttachRejectUnsupported, fmt.Sprintf("mode %d flags %d", mode, flags))
		return
	case pending:
		reject(utils.AttachRejectBusy, "flow still being set up; try again")
		return
	case swapper == nil:
		reject(utils.AttachRejectUnknownFlow, "unknown or finished flow")
		return
	case !swapper.Swappable():
		reject(utils.AttachRejectBusy, "flow busy or finished")
		return
	}

	fctx, cancel := context.WithTimeout(ctx, handlers.PromoteHandshakeTimeout/2)
	own, err := swapper.FreezeUp(fctx)
	cancel()
	if err != nil {
		reject(utils.AttachRejectBusy, fmt.Sprintf("flow cannot freeze: %v", err))
		return
	}

	_ = leg.SetWriteDeadline(time.Now().Add(3 * time.Second))
	if err := utils.WriteAttachVerdict(leg, true, 0); err != nil {
		leg.Close()
		if !swapper.Thaw() {
			swapper.Abort()
		}
		return
	}
	_ = leg.SetWriteDeadline(time.Time{})

	err = swapper.PromoteFrozen(ctx, own, []net.Conn{leg}, func() (net.Conn, error) {
		return handlers.NewHalfCloseConn(leg), nil
	})
	if err != nil {
		select {
		case <-swapper.DoneWait():
			c.logger.Debugf("raw attach of flow %016x: flow already finished (%v)", flowID, err)
		default:
			c.logger.Warnf("moving raw flow %016x failed: %v", flowID, err)
		}
		return
	}
	c.logger.Debugf("raw flow %016x moved to a new connection", flowID)
}

func (c *WsTransport) handleRawResumeAttach(ctx context.Context, leg *handlers.DetachedRawConn, flowID uint64, swapper *handlers.PumpSwapper, pending bool, reject func(byte, string)) {
	switch {
	case pending:
		reject(utils.AttachRejectBusy, "flow still being set up; try again")
		return
	case swapper == nil:
		reject(utils.AttachRejectUnknownFlow, "unknown or finished flow")
		return
	case !swapper.Suspend():
		reject(utils.AttachRejectUnknownFlow, "flow cannot be resumed (finished or without replay)")
		return
	}

	_ = leg.SetWriteDeadline(time.Now().Add(3 * time.Second))
	if err := utils.WriteAttachVerdict(leg, true, 0); err != nil {
		leg.Close()
		return
	}
	_ = leg.SetWriteDeadline(time.Time{})

	err := swapper.Resume(ctx, leg, func() (net.Conn, error) {
		return handlers.NewHalfCloseConn(leg), nil
	})
	if err != nil {
		select {
		case <-swapper.DoneWait():
			c.logger.Debugf("raw resume of flow %016x: flow already finished (%v)", flowID, err)
		default:
			c.logger.Debugf("raw resume of flow %016x failed, waiting for another attempt: %v", flowID, err)
		}
		return
	}
	c.logger.Debugf("raw flow %016x resumed on a new connection", flowID)
}

type rawStripeLegItem struct {
	leg     *handlers.DetachedRawConn
	primary bool
	flag    byte
}

type rawStripeGroup struct {
	mode   byte
	expect int
	legs   []rawStripeLegItem
	timer  *time.Timer
}

func (c *WsTransport) handleRawSpliceStripeAttach(ctx context.Context, leg *handlers.DetachedRawConn, flowID uint64, flags byte, swapper *handlers.PumpSwapper, pending bool, reject func(byte, string)) {
	nLegs := int(flags & 0x0F)
	switch {
	case c.config.RawStripe < 2 || nLegs < 2:
		reject(utils.AttachRejectUnsupported, "raw splice stripe disabled")
		return
	case pending:
		reject(utils.AttachRejectBusy, "flow still being set up; try again")
		return
	case swapper == nil:
		reject(utils.AttachRejectUnknownFlow, "unknown or finished flow")
		return
	case !swapper.Swappable():
		reject(utils.AttachRejectBusy, "flow busy or finished")
		return
	}

	isPrimary := flags&utils.AttachFlagPrimary != 0

	c.rawSwapMu.Lock()
	if c.rawStripeGroups == nil {
		c.rawStripeGroups = make(map[uint64]*rawStripeGroup)
	}
	grp := c.rawStripeGroups[flowID]
	if grp == nil {
		grp = &rawStripeGroup{mode: utils.AttachSpliceStripe, expect: nLegs}
		grp.timer = time.AfterFunc(handlers.LegAssemblyTimeout, func() {
			c.rawSwapMu.Lock()
			cur := c.rawStripeGroups[flowID]
			if cur == grp {
				delete(c.rawStripeGroups, flowID)
			} else {
				cur = nil
			}
			c.rawSwapMu.Unlock()
			if cur != nil {
				for _, item := range cur.legs {
					_ = item.leg.SetWriteDeadline(time.Now().Add(time.Second))
					_ = utils.WriteAttachVerdict(item.leg, false, utils.AttachRejectBusy)
					item.leg.Close()
				}
			}
		})
		c.rawStripeGroups[flowID] = grp
	} else if grp.mode != utils.AttachSpliceStripe || grp.expect != nLegs {
		c.rawSwapMu.Unlock()
		reject(utils.AttachRejectBusy, "conflicting stripe group")
		return
	}
	grp.legs = append(grp.legs, rawStripeLegItem{leg: leg, primary: isPrimary, flag: flags})
	ready := len(grp.legs) == grp.expect
	var items []rawStripeLegItem
	if ready {
		delete(c.rawStripeGroups, flowID)
		if grp.timer != nil {
			grp.timer.Stop()
		}
		items = grp.legs
	}
	c.rawSwapMu.Unlock()

	if !ready {
		return
	}

	// Place the primary leg (used for Promote count exchange) at index 0.
	ordered := make([]net.Conn, 0, len(items))
	for _, it := range items {
		if it.primary {
			ordered = append([]net.Conn{it.leg}, ordered...)
		} else {
			ordered = append(ordered, it.leg)
		}
	}

	rejectAll := func(reason byte) {
		for _, l := range ordered {
			_ = l.SetWriteDeadline(time.Now().Add(2 * time.Second))
			_ = utils.WriteAttachVerdict(l, false, reason)
			l.Close()
		}
	}

	fctx, cancel := context.WithTimeout(ctx, handlers.PromoteHandshakeTimeout/2)
	own, err := swapper.FreezeUp(fctx)
	cancel()
	if err != nil {
		rejectAll(utils.AttachRejectBusy)
		return
	}

	for _, l := range ordered {
		_ = l.SetWriteDeadline(time.Now().Add(3 * time.Second))
		if err := utils.WriteAttachVerdict(l, true, 0); err != nil {
			rejectAll(utils.AttachRejectBusy)
			if !swapper.Thaw() {
				swapper.Abort()
			}
			return
		}
		_ = l.SetWriteDeadline(time.Time{})
	}

	now := time.Now()
	specs := make([]handlers.SpliceStripeLegSpec, len(ordered))
	for i, l := range ordered {
		specs[i] = handlers.SpliceStripeLegSpec{Conn: l, Born: now, Dir: network.DirAny}
	}

	var pump *handlers.SpliceStripePump
	err = swapper.PromoteFrozen(ctx, own, ordered, func() (net.Conn, error) {
		pump = handlers.NewSpliceStripePump(handlers.SpliceStripeConfig{
			Usage:   c.usageMonitor,
			Sniffer: c.config.Sniffer,
			Logger:  c.logger,
		}, specs)
		return handlers.AsDirectPumpConn(pump), nil
	})
	if err != nil {
		c.logger.Warnf("promoting raw flow %016x to splice stripe failed: %v", flowID, err)
		return
	}

	c.rawSwapMu.Lock()
	if c.rawActiveStripes == nil {
		c.rawActiveStripes = make(map[uint64]*handlers.SpliceStripePump)
	}
	c.rawActiveStripes[flowID] = pump
	c.rawSwapMu.Unlock()
	c.logger.Debugf("raw flow %016x promoted to %d-leg zero-copy splice stripe", flowID, len(ordered))
}

func (c *WsTransport) handleRawSpliceAddLegAttach(leg *handlers.DetachedRawConn, flowID uint64, reject func(byte, string)) {
	c.rawSwapMu.Lock()
	pump := c.rawActiveStripes[flowID]
	c.rawSwapMu.Unlock()
	if pump == nil {
		reject(utils.AttachRejectUnknownFlow, "no active splice stripe for flow")
		return
	}
	_ = leg.SetWriteDeadline(time.Now().Add(3 * time.Second))
	if err := utils.WriteAttachVerdict(leg, true, 0); err != nil {
		leg.Close()
		return
	}
	_ = leg.SetWriteDeadline(time.Time{})
	if err := pump.AddLeg(leg, time.Now(), network.DirAny); err != nil {
		leg.Close()
		return
	}
	c.logger.Debugf("hot-added leg to raw splice stripe flow %016x", flowID)
}

func (c *WsTransport) handleRawSplitDirAttach(ctx context.Context, leg *handlers.DetachedRawConn, flowID uint64, flags byte, swapper *handlers.PumpSwapper, pending bool, reject func(byte, string)) {
	switch {
	case !c.config.RawSplitDir || (flags != 0 && flags != 1):
		reject(utils.AttachRejectUnsupported, "raw split dir disabled or invalid flag")
		return
	case pending:
		reject(utils.AttachRejectBusy, "flow still being set up; try again")
		return
	case swapper == nil:
		reject(utils.AttachRejectUnknownFlow, "unknown or finished flow")
		return
	case !swapper.Swappable():
		reject(utils.AttachRejectBusy, "flow busy or finished")
		return
	}

	c.rawSwapMu.Lock()
	if c.rawStripeGroups == nil {
		c.rawStripeGroups = make(map[uint64]*rawStripeGroup)
	}
	grp := c.rawStripeGroups[flowID]
	if grp == nil {
		grp = &rawStripeGroup{mode: utils.AttachSplitDir, expect: 2}
		grp.timer = time.AfterFunc(handlers.LegAssemblyTimeout, func() {
			c.rawSwapMu.Lock()
			cur := c.rawStripeGroups[flowID]
			if cur == grp {
				delete(c.rawStripeGroups, flowID)
			} else {
				cur = nil
			}
			c.rawSwapMu.Unlock()
			if cur != nil {
				for _, item := range cur.legs {
					_ = item.leg.SetWriteDeadline(time.Now().Add(time.Second))
					_ = utils.WriteAttachVerdict(item.leg, false, utils.AttachRejectBusy)
					item.leg.Close()
				}
			}
		})
		c.rawStripeGroups[flowID] = grp
	} else if grp.mode != utils.AttachSplitDir {
		c.rawSwapMu.Unlock()
		reject(utils.AttachRejectBusy, "conflicting split-dir group")
		return
	}
	grp.legs = append(grp.legs, rawStripeLegItem{leg: leg, flag: flags})
	ready := len(grp.legs) == 2
	var items []rawStripeLegItem
	if ready {
		delete(c.rawStripeGroups, flowID)
		if grp.timer != nil {
			grp.timer.Stop()
		}
		items = grp.legs
	}
	c.rawSwapMu.Unlock()

	if !ready {
		return
	}

	// Server flag 0 (server's upLeg) is client's downLeg and sits at index 0
	// for PromoteFrozen count exchange. Server flag 1 is client's upLeg.
	var clientDownLeg, clientUpLeg net.Conn
	for _, it := range items {
		if it.flag == 0 {
			clientDownLeg = it.leg
		} else {
			clientUpLeg = it.leg
		}
	}
	if clientDownLeg == nil || clientUpLeg == nil {
		for _, it := range items {
			_ = it.leg.SetWriteDeadline(time.Now().Add(2 * time.Second))
			_ = utils.WriteAttachVerdict(it.leg, false, utils.AttachRejectBusy)
			it.leg.Close()
		}
		return
	}
	ordered := []net.Conn{clientDownLeg, clientUpLeg}

	fctx, cancel := context.WithTimeout(ctx, handlers.PromoteHandshakeTimeout/2)
	own, err := swapper.FreezeUp(fctx)
	cancel()
	if err != nil {
		for _, l := range ordered {
			_ = l.SetWriteDeadline(time.Now().Add(2 * time.Second))
			_ = utils.WriteAttachVerdict(l, false, utils.AttachRejectBusy)
			l.Close()
		}
		return
	}

	for _, l := range ordered {
		_ = l.SetWriteDeadline(time.Now().Add(3 * time.Second))
		if err := utils.WriteAttachVerdict(l, true, 0); err != nil {
			for _, ll := range ordered {
				ll.Close()
			}
			if !swapper.Thaw() {
				swapper.Abort()
			}
			return
		}
		_ = l.SetWriteDeadline(time.Time{})
	}

	err = swapper.PromoteFrozen(ctx, own, ordered, func() (net.Conn, error) {
		return handlers.AsDirectPumpConn(handlers.NewSplitDirPump(clientUpLeg, clientDownLeg, c.usageMonitor, 0, c.config.Sniffer)), nil
	})
	if err != nil {
		c.logger.Warnf("promoting raw flow %016x to split-direction failed: %v", flowID, err)
		return
	}
	c.logger.Debugf("raw flow %016x promoted to split-direction zero-copy legs", flowID)
}
