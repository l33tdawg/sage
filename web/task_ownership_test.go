package web

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/l33tdawg/sage/internal/memory"
	"github.com/l33tdawg/sage/internal/store"
	"github.com/l33tdawg/sage/internal/taint"
	"github.com/stretchr/testify/require"
)

func TestReviewedDropRequiresCurrentHandoff(t *testing.T) {
	h, s := newTestHandler(t)
	ctx := context.Background()
	insertTestTask(t, s, "review", "work", "codex")
	router := testRouter(h)
	read := func() string {
		w := httptest.NewRecorder()
		router.ServeHTTP(w, httptest.NewRequest("GET", "/v1/dashboard/tasks/review/ownership?card=true", nil))
		require.Equal(t, 200, w.Code, w.Body.String())
		var data struct {
			Review string `json:"drop_review"`
		}
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &data))
		return data.Review
	}
	drop := func(token string, code int) string {
		req := httptest.NewRequest("PUT", "/v1/dashboard/tasks/review/drop", strings.NewReader(`{"drop_review":"`+token+`"}`))
		w := httptest.NewRecorder()
		router.ServeHTTP(w, req)
		require.Equal(t, code, w.Code, w.Body.String())
		return w.Body.String()
	}
	planned := read()
	for _, id := range []string{"A", "B"} {
		require.NoError(t, s.CreateAgent(ctx, &store.AgentEntry{AgentID: id, Name: id, Status: "active"}))
	}
	assign := func(id string) { _, err := s.AssignTaskAndNotify(ctx, "review", id); require.NoError(t, err) }
	assign("A")
	first := read()
	assign("B")
	assign("A")
	drop(planned, 409)
	drop(first, 409)
	current := read()
	require.NotEqual(t, first, current)
	receipt := drop(current, 200)
	drop(current, 409)
	require.Empty(t, read())
	task, err := s.GetMemory(ctx, "review")
	require.NoError(t, err)
	snapshot, err := s.ReadTaskOwnership(ctx, task)
	require.NoError(t, err)
	require.Len(t, snapshot.Changes, 4)
	require.Equal(t, "A", snapshot.Assignee)
	require.Equal(t, "dropped", snapshot.Status)
	require.Equal(t, "board_status", snapshot.Changes[0].Operation)
	require.Empty(t, snapshot.Changes[0].Actor)
	require.Contains(t, receipt, `"sequence":"`+strconv.FormatInt(snapshot.Changes[0].Sequence, 10)+`"`)
}

func TestTaskOwnershipNoticeHistory(t *testing.T) {
	h, s := newTestHandler(t)
	ctx := context.Background()
	insertTestTask(t, s, "history", "work", "codex")
	for _, id := range []string{"first", "second"} {
		require.NoError(t, s.CreateAgent(ctx, &store.AgentEntry{AgentID: id, Name: id, Status: "active"}))
	}
	router := testRouter(h)
	get := func() store.TaskOwnership {
		w := httptest.NewRecorder()
		router.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/dashboard/tasks/history/ownership", nil))
		require.Equal(t, 200, w.Code, w.Body.String())
		require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
		require.NotContains(t, w.Body.String(), "[TASK]")
		var result store.TaskOwnership
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &result))
		return result
	}
	require.Empty(t, get().Notices)
	assign := func(agent string) {
		_, err := s.AssignTaskAndNotify(ctx, "history", agent)
		require.NoError(t, err)
	}
	assign("first")
	assign("first")
	snapshot := get()
	require.Len(t, snapshot.Notices, 1)
	require.NotNil(t, snapshot.Notices[0].CreatedAt)
	require.Nil(t, snapshot.Notices[0].AcknowledgedAt)
	notices, err := s.PeekAgentNotifications(ctx, "first", 10)
	require.NoError(t, err)
	require.Len(t, notices, 1)
	_, err = s.AcknowledgeAgentNotifications(ctx, "first", []string{notices[0].NotificationID})
	require.NoError(t, err)
	require.Empty(t, get().PickedUpBy)
	assign("")
	assign("second")
	ok, err := s.ClaimTask(ctx, "history", "second")
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, s.UpdateTaskStatus(ctx, "history", memory.TaskStatusDone))
	snapshot = get()
	require.Len(t, snapshot.Changes, 5)
	require.Empty(t, snapshot.Changes[0].Actor)
	require.Equal(t, "board_status", snapshot.Changes[0].Operation)
	require.Equal(t, "second", snapshot.Changes[1].Actor)
	require.Equal(t, "pickup", snapshot.Changes[1].Operation)
	require.Equal(t, "second", snapshot.PickedUpBy)
	require.NotNil(t, snapshot.PickedUpAt)
	require.Equal(t, "second", snapshot.Assignee)
	require.Equal(t, "done", snapshot.Status)
	require.Len(t, snapshot.Notices, 2)
	require.Equal(t, int64(3), snapshot.Notices[0].Version)
	require.Equal(t, "first", snapshot.Notices[1].Agent)
	require.NotNil(t, snapshot.Notices[1].AcknowledgedAt)
	require.NoError(t, s.UpdateTaskStatus(ctx, "history", memory.TaskStatusPlanned))
	reopened := get()
	require.Empty(t, reopened.Assignee)
	require.Equal(t, snapshot.Notices, reopened.Notices)
}
func TestReviewedDropRechecksAuthorityAndVisibility(t *testing.T) {
	f := newAppV23DashboardRouteFixture(t)
	task := seedAppV30NoticeTask(t, f, "withdrawn", uint8(store.ClearancePublic))
	snap, err := f.sql.ReadTaskOwnership(context.Background(), task)
	require.NoError(t, err)
	body := `{"drop_review":"` + snap.DropReview(task) + `"}`
	path := "/v1/dashboard/tasks/withdrawn/drop"
	req := httptest.NewRequest("PUT", path, strings.NewReader(body))
	signAgentRequest(t, req, f.keys["member"], []byte(body))
	w := httptest.NewRecorder()
	testRouter(f.handler).ServeHTTP(w, req)
	require.Equal(t, 403, w.Code, w.Body.String())
	_, err = f.badger.ApplyTaintDecision("sage", strings.Repeat("a", taint.DecisionIDBytes), appV30NoticeParent(task), sha256.Sum256([]byte("withdrawn")))
	require.NoError(t, err)
	w = appV23CanonicalMutationRequest(t, f, "PUT", path, []byte(body))
	require.Equal(t, 404, w.Code, w.Body.String())
	after, err := f.sql.ReadTaskOwnership(context.Background(), task)
	require.NoError(t, err)
	require.Equal(t, snap, after)
}

func TestTaskOwnershipCanonicalVisibility(t *testing.T) {
	f := newAppV23DashboardRouteFixture(t)
	task := seedAppV30NoticeTask(t, f, "ownership", uint8(store.ClearancePublic))
	r := testRouter(f.handler)
	get := func(actor string, status int) {
		for _, suffix := range []string{"", "?card=true"} {
			req := httptest.NewRequest(http.MethodGet, "/v1/dashboard/tasks/ownership/ownership"+suffix, nil)
			signAgentGET(t, req, f.keys[actor])
			w := httptest.NewRecorder()
			r.ServeHTTP(w, req)
			require.Equal(t, status, w.Code, w.Body.String())
			if status != 200 {
				require.NotContains(t, w.Body.String(), task.Content)
				require.NotContains(t, w.Body.String(), f.ids["member"])
				require.NotContains(t, w.Body.String(), "notices")
			} else if suffix != "" {
				require.Contains(t, w.Body.String(), task.Content)
			} else {
				require.NotContains(t, w.Body.String(), `"content":`)
			}
		}
	}
	get("member", 403)
	get("current-root", 200)
	_, err := f.badger.ApplyTaintDecision("sage", strings.Repeat("a", taint.DecisionIDBytes), appV30NoticeParent(task), sha256.Sum256([]byte("ownership withheld")))
	require.NoError(t, err)
	get("current-root", 404)
}

func TestTaskOwnershipStoreWithoutNoticeHistory(t *testing.T) {
	h, s := newTestHandler(t)
	h.store = struct{ store.MemoryStore }{s}
	w := httptest.NewRecorder()
	testRouter(h).ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/dashboard/tasks/unknown/ownership", nil))
	require.Equal(t, http.StatusNotImplemented, w.Code)
	require.NotContains(t, w.Body.String(), "notices")
}
