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
		swapper.EnableRawSpliceOffload()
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
