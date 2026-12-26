package web

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/l33tdawg/sage/internal/store"
	"github.com/stretchr/testify/require"
)

func TestAgentActivityRequiresCurrentVisibleIdentity(t *testing.T) {
	h, db := newSynapseTestHandler(t)
	ctx := context.Background()
	for _, id := range []string{"visible", "removed", "future", "unregistered"} {
		if id != "unregistered" {
			require.NoError(t, h.BadgerStore.RegisterAgent(id, "Same name", "member", "", "test", "", 1))
		}
		require.NoError(t, db.CreateAgent(ctx, &store.AgentEntry{AgentID: id, Name: "Same name", Status: "active"}))
	}
	require.NoError(t, db.UpdateAgentStatus(ctx, "removed", "removed"))
	require.NoError(t, db.UpdateAgentLastSeen(ctx, "future", time.Now().Add(time.Hour)))
	router := testRouter(h)
	for _, query := range []string{"", "agent=visible&agent=removed", "agent=Same+name", "agent=removed", "agent=future", "agent=unregistered"} {
		req := httptest.NewRequest(http.MethodGet, "/v1/dashboard/network/activity?"+query, nil)
		out := httptest.NewRecorder()
		router.ServeHTTP(out, req)
		require.GreaterOrEqual(t, out.Code, 400, query)
		require.NotContains(t, out.Body.String(), "last_seen")
	}
	req := httptest.NewRequest(http.MethodGet, "/v1/dashboard/network/activity?agent=visible", nil)
	req = req.WithContext(context.WithValue(req.Context(), verifiedDashboardAgentKey{}, "restricted"))
	out := httptest.NewRecorder()
	h.handleAgentActivity(out, req)
	require.Equal(t, http.StatusNotFound, out.Code)
}
