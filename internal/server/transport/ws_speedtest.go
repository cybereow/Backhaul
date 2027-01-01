package transport

import (
	"fmt"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/musix/backhaul/internal/utils"
	"github.com/musix/backhaul/internal/utils/handlers"
	"github.com/musix/backhaul/internal/utils/network"
)

type wsSpeedtestResult struct {
	Direction         string    `json:"direction"`
	Seconds           int       `json:"seconds"`
	Streams           int       `json:"streams"`
	Raw               bool      `json:"raw"`
	DownMbps          float64   `json:"down_mbps,omitempty"`
	UpMbps            float64   `json:"up_mbps,omitempty"`
	DownBytes         int64     `json:"down_bytes,omitempty"`
	UpBytes           int64     `json:"up_bytes,omitempty"`
	PerStreamDownMbps []float64 `json:"per_stream_down_mbps,omitempty"`
	PerStreamUpMbps   []float64 `json:"per_stream_up_mbps,omitempty"`
	Error             string    `json:"error,omitempty"`
}

// handleSpeedtestRequest runs a live throughput test over idle raw-verified
// ws/wss pool connections and returns the result as JSON. Query params:
//   - dir=down|up|both (default both)
//   - seconds=1..30 (default 10)
//   - streams=1..16 (default 1)
func (s *WsTransport) handleSpeedtestRequest(w http.ResponseWriter, r *http.Request) {
	dir := r.URL.Query().Get("dir")
	switch dir {
	case "down", "up", "both":
	case "":
		dir = "both"
	default:
		writeJSON(w, http.StatusBadRequest, wsSpeedtestResult{Error: "dir must be down, up or both"})
		return
	}

	seconds := 10
	if v := r.URL.Query().Get("seconds"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > 30 {
			writeJSON(w, http.StatusBadRequest, wsSpeedtestResult{Error: "seconds must be an integer between 1 and 30"})
			return
		}
		seconds = n
	}

	streams := 1
	if v := r.URL.Query().Get("streams"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > 16 {
			writeJSON(w, http.StatusBadRequest, wsSpeedtestResult{Error: "streams must be an integer between 1 and 16"})
			return
		}
		streams = n
	}

	res := s.runWsSpeedtest(dir, seconds, streams)
	status := http.StatusOK
	if res.Error != "" {
		status = http.StatusServiceUnavailable
	}
	writeJSON(w, status, res)
}

func (s *WsTransport) runWsSpeedtest(dir string, seconds, streams int) wsSpeedtestResult {
	res := wsSpeedtestResult{Direction: dir, Seconds: seconds, Streams: streams}
	raw, _ := s.rawMode()
	if !raw {
		res.Error = "raw flows not verified on this path"
		return res
	}
	res.Raw = true

	dur := time.Duration(seconds) * time.Second
	if dir == "down" || dir == "both" {
		totalBytes, wall, perStream, err := s.runWsSpeedtestPhase("down", seconds, streams, dur)
		if err != nil {
			res.Error = "download: " + err.Error()
			return res
		}
		res.DownBytes = totalBytes
		res.DownMbps = utils.SpeedtestMbps(totalBytes, wall)
		res.PerStreamDownMbps = perStream
	}
	if dir == "up" || dir == "both" {
		totalBytes, wall, perStream, err := s.runWsSpeedtestPhase("up", seconds, streams, dur)
		if err != nil {
			res.Error = "upload: " + err.Error()
			return res
		}
		res.UpBytes = totalBytes
		res.UpMbps = utils.SpeedtestMbps(totalBytes, wall)
		res.PerStreamUpMbps = perStream
	}
	return res
}

func (s *WsTransport) takeRawSpeedtestTunnel(timeout time.Duration) (TunnelChannel, error) {
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	for {
		select {
		case <-s.ctx.Done():
			return TunnelChannel{}, s.ctx.Err()
		case <-deadline.C:
			return TunnelChannel{}, fmt.Errorf("timed out waiting for an idle raw tunnel connection")
		case tc := <-s.tunnelChannel:
			if tc.isRetired() {
				if s.gen != nil {
					s.gen.release(tc.conn)
				}
				continue
			}
			if !tc.rawOK {
				// Leave pre-probe framed sockets out of raw speedtest; close and refill.
				if s.closeIdleTunnel(&tc) && s.gen != nil {
					s.gen.release(tc.conn)
				}
				select {
				case s.reqNewConnChan <- struct{}{}:
				default:
				}
				continue
			}
			return tc, nil
		}
	}
}

func (s *WsTransport) runWsSpeedtestPhase(dirStr string, seconds, streams int, dur time.Duration) (int64, time.Duration, []float64, error) {
	tunnels := make([]TunnelChannel, 0, streams)
	for i := 0; i < streams; i++ {
		tc, err := s.takeRawSpeedtestTunnel(5 * time.Second)
		if err != nil {
			for _, held := range tunnels {
				if held.retired != nil {
					held.retired.Store(true)
				}
				held.conn.Close()
				if s.gen != nil {
					s.gen.release(held.conn)
				}
				held.mu.Unlock()
			}
			return 0, 0, nil, err
		}
		close(tc.ping)
		tc.mu.Lock()
		select {
		case s.reqNewConnChan <- struct{}{}:
		default:
		}
		tunnels = append(tunnels, tc)
	}

	perStream := make([]float64, streams)
	bytesPerStream := make([]int64, streams)
	errs := make([]error, streams)

	var wg sync.WaitGroup
	start := time.Now()
	for i := 0; i < streams; i++ {
		wg.Add(1)
		go func(idx int, tc TunnelChannel) {
			defer wg.Done()
			defer func() {
				tc.mu.Unlock()
				tc.conn.Close()
				if s.gen != nil {
					s.gen.release(tc.conn)
				}
			}()

			s.clampActiveFlowSockets(tc.conn.NetConn())
			msg := handlers.RawSpeedtestPrefix + dirStr + "|" + strconv.Itoa(seconds)
			if err := tc.conn.WriteMessage(network.TextMessage, []byte(msg)); err != nil {
				errs[idx] = err
				return
			}
			left, raw := tc.conn.Detach()
			rc := handlers.NewDetachedRawConn(raw, left, nil)
			defer rc.Close()
			_ = rc.SetDeadline(time.Now().Add(dur + 15*time.Second))

			var b int64
			var el time.Duration
			var err error
			if dirStr == "down" {
				if err = utils.SpeedtestSource(rc, dur); err == nil {
					b, el, err = utils.ReadSpeedtestReport(rc)
				}
			} else {
				if b, el, err = utils.SpeedtestSink(rc); err == nil {
					err = utils.WriteSpeedtestReport(rc, b, el)
				}
			}
			if err != nil {
				errs[idx] = err
				return
			}
			bytesPerStream[idx] = b
			perStream[idx] = utils.SpeedtestMbps(b, el)
		}(i, tunnels[i])
	}
	wg.Wait()
	wall := time.Since(start)

	var totalBytes int64
	for i := 0; i < streams; i++ {
		if errs[i] != nil {
			return 0, 0, nil, errs[i]
		}
		totalBytes += bytesPerStream[i]
	}
	return totalBytes, wall, perStream, nil
}
