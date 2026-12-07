package transport

import (
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/musix/backhaul/internal/utils/network"
	"github.com/stretchr/testify/require"
)

func TestWsRawSpeedtest(t *testing.T) {
	_, srv, _ := startWsE2EOpts(t, echoDest, e2eOpts{raw: true, pool: 8, speedtest: true})

	stURL := fmt.Sprintf("http://%s%s/speedtest?dir=both&seconds=1&streams=2", srv.config.BindAddr, network.NormalizeBasePath(srv.config.Path))
	req, err := http.NewRequest(http.MethodGet, stURL, nil)
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer "+srv.config.Token)

	hc := &http.Client{Timeout: 15 * time.Second}
	resp, err := hc.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()

	require.Equal(t, http.StatusOK, resp.StatusCode)
	var res wsSpeedtestResult
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&res))
	require.Empty(t, res.Error)
	require.True(t, res.Raw)
	require.Equal(t, 2, res.Streams)
	require.Greater(t, res.DownMbps, 0.0)
	require.Greater(t, res.UpMbps, 0.0)
	require.Len(t, res.PerStreamDownMbps, 2)
	require.Len(t, res.PerStreamUpMbps, 2)
}
