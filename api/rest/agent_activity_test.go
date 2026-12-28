package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/require"

	"github.com/l33tdawg/sage/internal/store"
	"github.com/l33tdawg/sage/web"
)

func TestDashboardAgentActivityAfterMemorySearch(t *testing.T) {
	_, db, registry := newSyncServer(t)
	srv, _, _ := newTestServer(t, "")
	srv.agentStore = db
	search, id := signedRequest(t, http.MethodPost, "/v1/memory/search", []byte(`{"query":"project notes","top_k":1}`))
	require.NoError(t, registry.RegisterAgent(id, "Tern", "member", "", "test", "", 1))
	require.NoError(t, db.CreateAgent(context.Background(), &store.AgentEntry{AgentID: id, Name: "Tern", Status: "active"}))
	dashboard := web.NewDashboardHandler(db, "test")
	dashboard.BadgerStore = registry
	router := chi.NewRouter()
	dashboard.RegisterRoutes(router)
	sample := func() map[string]any {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, "http://localhost:8080/v1/dashboard/network/activity?agent="+id, nil)
		req.RemoteAddr = "127.0.0.1:44444"
		req.Header.Set("Sec-Fetch-Site", "same-origin")
		out := httptest.NewRecorder()
		router.ServeHTTP(out, req)
		require.Equal(t, 200, out.Code, out.Body.String())
		require.Equal(t, "no-store", out.Header().Get("Cache-Control"))
		var data map[string]any
		require.NoError(t, json.Unmarshal(out.Body.Bytes(), &data))
		require.Len(t, data, 3)
		require.Equal(t, id, data["agent_id"])
		require.Contains(t, data, "last_seen_ms")
		return data
	}
	before := sample()
	require.Nil(t, before["last_seen_ms"])
	require.Nil(t, sample()["last_seen_ms"], "checking must not itself record activity")
	// SQLite stores millisecond timestamps. Run the search in a later tick.
	require.Eventually(t, func() bool { return float64(time.Now().UnixMilli()) > before["observed_at_ms"].(float64) }, time.Second, time.Millisecond)
	out := httptest.NewRecorder()
	srv.Router().ServeHTTP(out, search)
	require.Equal(t, http.StatusOK, out.Code, out.Body.String())
	after := sample()
	require.Greater(t, after["last_seen_ms"].(float64), before["observed_at_ms"].(float64))
	require.LessOrEqual(t, after["last_seen_ms"].(float64), after["observed_at_ms"].(float64))
	require.Equal(t, after["last_seen_ms"], sample()["last_seen_ms"])
}
