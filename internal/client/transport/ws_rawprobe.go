package transport

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/musix/backhaul/config"
	"github.com/musix/backhaul/internal/utils/handlers"
	"github.com/musix/backhaul/internal/utils/network"
)

// rawProbeLoop shows the server, over and over, that raw flows get through the
// path to it. The server sends a raw flow only after a probe has come back
// intact, so a path that reads the bytes after the upgrade as WebSocket frames
// (a CDN or a WAF) costs speed, not flows. It probes quickly while the answer is
// not yet good, then once an interval to keep the verdict fresh and to notice a
// path that stopped carrying raw bytes.
const defaultRawProbeInterval = 5 * time.Minute

func (c *WsTransport) triggerRawProbe() {
	if c.rawProbeWake == nil {
		return
	}
	select {
	case c.rawProbeWake <- struct{}{}:
	default:
	}
}

func (c *WsTransport) rawProbeLoop() {
	ctx := c.ctx
	interval := c.config.RawProbeInterval
	if interval < 0 {
		c.rawFirstDone()
		return
	}
	if interval == 0 {
		interval = defaultRawProbeInterval
	}
	baseRetry := interval / 6
	if c.config.RetryInterval > 0 && c.config.RetryInterval < baseRetry {
		baseRetry = c.config.RetryInterval
	}
	if baseRetry < 50*time.Millisecond {
		baseRetry = 50 * time.Millisecond
	}
	maxRetry := max(2*interval, baseRetry)
	unsupported := interval * 10 // a server that does not know the path: ask rarely

	var wait time.Duration // the first round runs at once: the pool waits for it
	fails := 0
	firstRound := true
	for {
		wokenByControl := false
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-c.rawProbeWake:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			wokenByControl = true
		case <-timer.C:
		}
		if !firstRound && (!c.gov.canStartTunnel(time.Now()) || (!wokenByControl && c.gov.failing())) {
			if wokenByControl {
				wait = time.Second
			} else {
				wait = min(interval, 15*time.Second)
			}
			continue
		}
		wasFirst := firstRound
		firstRound = false
		// Every entry point is probed: the verdict is per entry point, since two
		// of them can lead through different CDNs.
		allOK, anyUnsupported := true, false
		for idx := range c.endpoints {
			err := c.rawProbeOnce(ctx, idx)
			switch {
			case err == nil:
				wasOK := c.rawVerified(idx)
				c.setRawOK(idx, time.Now())
				if !wasFirst && !wasOK && c.gov.canStartTunnel(time.Now()) &&
					int(atomic.LoadInt32(&c.poolConnections))+int(atomic.LoadInt32(&c.pendingDials)) < c.config.ConnPoolSize {
					c.gen.start(c.tunnelDialer)
				}
			case errors.Is(err, errRawProbeUnsupported):
				c.setRawOK(idx, time.Time{})
				c.logger.Debugf("the server does not answer raw probes: %v", err)
				allOK, anyUnsupported = false, true
			case errors.Is(err, errRawProbeTransient):
				if ctx.Err() != nil {
					return
				}
				c.logger.Debugf("transient raw probe failure via %s (preserving prior raw verification): %v", c.endpoints[idx].addr, err)
				allOK = false
			default:
				if ctx.Err() != nil {
					return
				}
				if c.rawVerified(idx) {
					c.logger.Warnf("raw probe failed post-upgrade via %s (disabling raw flows for this endpoint): %v", c.endpoints[idx].addr, err)
				} else {
					c.logger.Debugf("raw probe via %s failed: %v", c.endpoints[idx].addr, err)
				}
				c.setRawOK(idx, time.Time{})
				allOK = false
			}
		}
		c.rawFirstDone()
		switch {
		case allOK:
			fails = 0
			wait = interval + time.Duration(rand.Int63n(int64(interval/5)+1))
		case anyUnsupported:
			fails = 0
			wait = unsupported
		default:
			fails++
			shift := min(fails-1, 4)
			wait = min(baseRetry<<shift, maxRetry)
			wait = min(maxRetry, max(wait, c.gov.retryWait(0, time.Now())))
		}
	}
}

// rawFirstDone marks the end of the first round of probes, whatever came of it.
func (c *WsTransport) rawFirstDone() {
	c.rawFirstOnce.Do(func() {
		if c.rawFirst != nil {
			close(c.rawFirst)
		}
	})
}

// awaitFirstRawProbe holds back the first pool fill until the first probe has
// an answer (or a few seconds have passed): a connection dialled before it is
// not marked as able to carry raw flows, and would carry framed ones for as long
// as it sits in the pool, at the front of the queue.
func (c *WsTransport) awaitFirstRawProbe(ctx context.Context) {
	if c.rawFirst == nil || c.config.RawProbeInterval < 0 {
		return
	}
	t := time.NewTimer(firstProbeWait)
	defer t.Stop()
	select {
	case <-c.rawFirst:
	case <-t.C:
	case <-ctx.Done():
	}
}

// firstProbeWait bounds how long the first pool fill waits for the first probe.
const firstProbeWait = 4 * time.Second

func (c *WsTransport) setRawOK(idx int, at time.Time) {
	if idx < 0 || idx >= len(c.rawOKAt) {
		return
	}
	if at.IsZero() {
		c.rawOKAt[idx].Store(0)
		return
	}
	c.rawOKAt[idx].Store(at.UnixNano())
}

// rawVerified reports whether entry point idx passed a probe recently enough to
// be trusted with raw flows. The window is three probe intervals, so a missed
// round does not cost it, but a path that stopped answering does.
func (c *WsTransport) rawVerified(idx int) bool {
	if idx < 0 || idx >= len(c.rawOKAt) {
		return false
	}
	ok := c.rawOKAt[idx].Load()
	if ok == 0 {
		return false
	}
	interval := c.config.RawProbeInterval
	if interval <= 0 {
		interval = defaultRawProbeInterval
	}
	return time.Since(time.Unix(0, ok)) < 3*interval
}

// errRawProbeUnsupported: the server does not know the probe path or message.
var errRawProbeUnsupported = errors.New("raw probe not supported by the server")

// errRawProbeTransient: a dial, pacing, or transient 429/5xx HTTP failure
// before the probe even reached the raw-echo check.
var errRawProbeTransient = errors.New("transient raw probe error")

// isRawProbeUnsupportedHTTP reports whether err is a permanent HTTP rejection
// indicating the server does not support the raw probe endpoint (as opposed to
// transient 429/500/502/503/504 edge/origin errors).
func isRawProbeUnsupportedHTTP(err error) bool {
	if err == nil {
		return false
	}
	var httpErr *network.DialHTTPError
	if errors.As(err, &httpErr) {
		switch httpErr.StatusCode {
		case http.StatusBadRequest,
			http.StatusUnauthorized,
			http.StatusForbidden,
			http.StatusNotFound,
			http.StatusMethodNotAllowed,
			http.StatusNotImplemented:
			return true
		default:
			return false
		}
	}
	msg := err.Error()
	if !strings.Contains(msg, "unexpected HTTP response status") {
		return false
	}
	for _, transient := range []string{"429", "500", "502", "503", "504"} {
		if strings.Contains(msg, transient) {
			return false
		}
	}
	return true
}

// rawProbeOnce runs one probe: upgrade, wait for the message that turns the
// connection raw, and echo the server's payload back, with this client's
// capabilities after it.
func (c *WsTransport) rawProbeOnce(ctx context.Context, idx int) error {
	ep := c.endpoints[idx]
	releaseGov := func() {}
	isProbe := false
	if c.gov.isEnabled() {
		var ok bool
		releaseGov, isProbe, ok = c.gov.acquire(ctx, dialKindProbe, handlers.RawProbeTimeout)
		if !ok {
			return fmt.Errorf("%w: skipped during dial backoff/pacing", errRawProbeTransient)
		}
	}
	dialTimeout := c.gov.dialTimeout(c.config.DialTimeOut)
	dialStart := time.Now()
	conn, err := network.WebSocketDialer(ctx, ep.addr, ep.edgeIP, network.NormalizeBasePath(c.config.Path)+handlers.RawProbeSuffix, dialTimeout, c.config.KeepAlive, c.config.Nodelay, c.config.Token, c.userAgent, c.config.Mode, 1, c.config.SO_RCVBUF, c.config.SO_SNDBUF, c.config.MSS, c.config.TLSVerify, c.dialOptions()...)
	releaseGov()
	if err != nil {
		if isRawProbeUnsupportedHTTP(err) {
			c.gov.cancelProbe(isProbe)
			return fmt.Errorf("%w: %v", errRawProbeUnsupported, err)
		}
		if ctx.Err() == nil && c.gov.isEnabled() {
			c.gov.onDialFailure(dialStart, time.Now(), err)
		} else {
			c.gov.cancelProbe(isProbe)
		}
		return fmt.Errorf("%w: %v", errRawProbeTransient, err)
	}
	if c.gov.isEnabled() {
		c.gov.onDialSuccess(dialStart, time.Now(), time.Since(dialStart))
	} else {
		c.gov.cancelProbe(isProbe)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(handlers.RawProbeTimeout))
	_, msg, err := conn.ReadMessage()
	if err != nil {
		return err
	}
	if string(msg) != handlers.RawProbeMsg {
		return fmt.Errorf("%w: unexpected message %q", errRawProbeUnsupported, msg)
	}
	left, raw := conn.Detach()
	echo := make([]byte, handlers.RawProbeLen+1)
	if _, err := io.ReadFull(io.MultiReader(bytes.NewReader(left), raw), echo[:handlers.RawProbeLen]); err != nil {
		return err
	}
	echo[handlers.RawProbeLen] = c.rawCaps()
	_, err = raw.Write(echo)
	return err
}

// rawCaps is what this client reports to the server with its probe.
// Only plain WS clients support in-place hcRawSwitch offload; WSS clients
// (including those connecting through a TLS-terminating CDN to a WS origin)
// must not advertise CapRawSpliceOffload or the origin will send RAW3O| /
// hcRawSwitch frames that the WSS client rejects as a protocol error.
func (c *WsTransport) rawCaps() byte {
	caps := byte(handlers.CapRawResume | handlers.CapRawReplay)
	if c.config.Mode == config.WS {
		caps |= handlers.CapRawSpliceOffload
	}
	return caps
}

// resumeRawFlow runs the client's side of a move: the server has handed this
// connection to the flow it names.
func (c *WsTransport) resumeRawFlow(g *wsGeneration, conn *network.WebSocketConn, id string) {
	v, ok := c.rawFlows.Load(id)
	if !ok {
		c.logger.Debugf("a move was asked for flow %s, which is not running here", id)
		conn.Close()
		return
	}
	flow := v.(*handlers.RawFlow)
	left, raw := conn.Detach()
	if !g.own(raw) {
		return
	}
	if err := flow.Swap(&handlers.RawTunnel{Conn: raw, Left: left, Born: time.Now()}); err != nil {
		g.release(raw)
		c.logger.Debugf("move of flow %s: %v", id, err)
		return
	}
	go func() {
		<-flow.Done()
		g.release(raw)
	}()
}
