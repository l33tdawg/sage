package web

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/l33tdawg/sage/internal/store"
	"github.com/stretchr/testify/require"
)

func TestPipelineHistoryRechecksAuthorityOnContinuation(t *testing.T) {
	f := newAppV23DashboardRouteFixture(t)
	router := testRouter(f.handler)
	ctx := context.Background()
	stamp := time.Now().UTC()
	add := func(id, from, to string) {
		require.NoError(t, f.sql.InsertPipeline(ctx, &store.PipelineMessage{PipeID: id, FromAgent: f.ids[from], ToAgent: f.ids[to], Payload: "message " + id, Status: "pending", CreatedAt: stamp, ExpiresAt: stamp.Add(time.Hour)}))
	}
	add("d", "historical-root", "member")
	add("c", "manager", "member")
	add("b", "member", "current-root")
	add("a", "member", "manager")
	read := func(actor, cursor string, status int) string {
		req := httptest.NewRequest("GET", "/v1/dashboard/pipeline?history=1&limit=1&cursor="+cursor, nil)
		signAgentGET(t, req, f.keys[actor])
		w := httptest.NewRecorder()
		router.ServeHTTP(w, req)
		require.Equal(t, status, w.Code, w.Body.String())
		if status != 200 {
			require.NotContains(t, w.Body.String(), "message ")
			return ""
		}
		require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
		var body struct {
			Items []store.PipelineMessage
			Next  string `json:"next_cursor"`
			More  bool   `json:"has_more"`
		}
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
		require.Len(t, body.Items, 1)
		require.Equal(t, body.More, body.Next != "")
		if cursor == "" {
			require.Equal(t, "c", body.Items[0].PipeID)
		} else {
			require.Equal(t, "a", body.Items[0].PipeID)
		}
		return body.Next
	}
	next := read("current-root", "", 200)
	require.NotEmpty(t, next)
	add("e", "member", "manager")
	read("member", next, 403)
	read("current-root", "invalid", 400)
	require.Empty(t, read("current-root", next, 200))
	for _, id := range []string{"a", "c"} {
		m, err := f.sql.GetPipeline(ctx, id)
		require.NoError(t, err)
		require.Equal(t, "pending", m.Status)
		require.Nil(t, m.ClaimedAt)
	}
}
