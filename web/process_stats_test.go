package web

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCPUSamplerComputesDeltaAndDebouncesRapidPolls(t *testing.T) {
	var sampler cpuSampler
	boot := time.Unix(1_700_000_000, 0)

	// First sample computes average since boot when dt >= 250ms.
	p0 := sampler.sample(boot.Add(10*time.Second), 500*time.Millisecond, true, boot)
	require.NotNil(t, p0)
	assert.InDelta(t, 5.0, *p0, 0.01)

	// Rapid poll within 250ms returns cached value instead of spiking.
	pRapid := sampler.sample(boot.Add(10*time.Second+50*time.Millisecond), 550*time.Millisecond, true, boot)
	require.NotNil(t, pRapid)
	assert.InDelta(t, 5.0, *pRapid, 0.01)

	// Subsequent 2s window with 250ms CPU time -> 12.5%.
	pNext := sampler.sample(boot.Add(12*time.Second), 750*time.Millisecond, true, boot)
	require.NotNil(t, pNext)
	assert.InDelta(t, 12.5, *pNext, 0.01)

	// Unavailable CPU reading returns nil cleanly.
	assert.Nil(t, sampler.sample(boot.Add(14*time.Second), 0, false, boot))
}

func TestCPUSamplerRecoversAfterStartupSpike(t *testing.T) {
	var sampler cpuSampler
	boot := time.Unix(1_700_000_000, 0)

	// Cold-boot burst: 7.6s of CPU time across 5s wall -> ~152% (clamped to NumCPU*100 on small runners).
	pBoot := sampler.sample(boot.Add(5*time.Second), 7600*time.Millisecond, true, boot)
	require.NotNil(t, pBoot)
	assert.GreaterOrEqual(t, *pBoot, 90.0)

	// Daemon cools down to ~2% CPU (20ms/s) over subsequent 1s ticks.
	p1 := sampler.sample(boot.Add(6*time.Second), 7620*time.Millisecond, true, boot)
	require.NotNil(t, p1)
	assert.InDelta(t, 2.0, *p1, 0.1)

	p2 := sampler.sample(boot.Add(7*time.Second), 7640*time.Millisecond, true, boot)
	require.NotNil(t, p2)
	assert.InDelta(t, 2.0, *p2, 0.1)
}

func TestSampleProcessStatsReportsPositiveMemoryAndGoroutines(t *testing.T) {
	stats := sampleProcessStats()
	assert.Greater(t, stats.MemoryBytes, uint64(0))
	assert.Greater(t, stats.Goroutines, 0)
	require.NotNil(t, stats.CPUPercent)
	assert.GreaterOrEqual(t, *stats.CPUPercent, 0.0)
}

func TestHandleHealthGatesProcessStatsBehindReadAuthority(t *testing.T) {
	h, _ := newTestHandler(t)
	h.Version = "12.0.1"

	// Encrypted node with no authenticated operator session: omit process stats.
	h.Encrypted.Store(true)
	reqUnauth := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8080/v1/dashboard/health", nil)
	reqUnauth.RemoteAddr = "127.0.0.1:54321"
	reqUnauth.Header.Set("Sec-Fetch-Site", "same-origin")
	recUnauth := httptest.NewRecorder()
	h.handleHealth(recUnauth, reqUnauth)
	require.Equal(t, http.StatusOK, recUnauth.Code)
	assert.Equal(t, "no-store", recUnauth.Header().Get("Cache-Control"))
	var bodyUnauth map[string]any
	require.NoError(t, json.Unmarshal(recUnauth.Body.Bytes(), &bodyUnauth))
	_, hasProcessUnauth := bodyUnauth["process"]
	assert.False(t, hasProcessUnauth, "unauthenticated health should not expose process telemetry")

	// Authorized local CEREBRUM read: include process stats.
	h.Encrypted.Store(false)
	reqAuth := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8080/v1/dashboard/health", nil)
	reqAuth.RemoteAddr = "127.0.0.1:54321"
	reqAuth.Header.Set("Sec-Fetch-Site", "same-origin")
	recAuth := httptest.NewRecorder()
	h.handleHealth(recAuth, reqAuth)
	require.Equal(t, http.StatusOK, recAuth.Code)
	assert.Equal(t, "no-store", recAuth.Header().Get("Cache-Control"))
	var bodyAuth map[string]any
	require.NoError(t, json.Unmarshal(recAuth.Body.Bytes(), &bodyAuth))
	proc, ok := bodyAuth["process"].(map[string]any)
	require.True(t, ok, "authorized health should include process telemetry")
	assert.Greater(t, proc["memory_bytes"], float64(0))
	assert.Greater(t, proc["goroutines"], float64(0))
}
