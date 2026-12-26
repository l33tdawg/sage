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

func TestReviewedReplacement(t *testing.T) {
	h, s := newTestHandler(t)
	ctx := context.Background()
	for _, id := range []string{"first", "second", "third", "reopened"} {
		insertTestTask(t, s, id, "work", "codex")
	}
	router := testRouter(h)
	type card struct {
		store.TaskOwnership
		Review string `json:"drop_review"`
	}
	read := func(id string) card {
		w := httptest.NewRecorder()
		router.ServeHTTP(w, httptest.NewRequest("GET", "/v1/dashboard/tasks/"+id+"/ownership?card=true", nil))
		require.Equal(t, 200, w.Code, w.Body.String())
		var result card
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &result))
		return result
	}
	replace := func(a, b card, code int) {
		body, _ := json.Marshal(map[string]string{"drop_review": a.Review, "replacement_id": b.MemoryID, "replacement_review": b.Review})
		req := httptest.NewRequest("PUT", "/v1/dashboard/tasks/"+a.MemoryID+"/replace", strings.NewReader(string(body)))
		w := httptest.NewRecorder()
		router.ServeHTTP(w, req)
		require.Equal(t, code, w.Code, w.Body.String())
	}
	a, b, c := read("first"), read("second"), read("third")
	replace(a, a, 400)
	reopened := read("reopened")
	require.NoError(t, s.UpdateTaskStatus(ctx, "reopened", memory.TaskStatusDone))
	replace(a, reopened, 409)
	require.NoError(t, s.UpdateTaskStatus(ctx, "reopened", memory.TaskStatusPlanned))
	replace(a, reopened, 409)
	replace(a, read("reopened"), 409)
	require.Equal(t, a, read("first"))
	replace(a, b, 200)
	first, second := read("first"), read("second")
	require.Equal(t, "dropped", first.Status)
	require.Equal(t, "planned", second.Status)
	require.Len(t, first.Replacements, 1)
	require.Equal(t, first.Replacements, second.Replacements)
	link := first.Replacements[0]
	require.Equal(t, "first", link.Original)
	require.Equal(t, "second", link.Replacement)
	require.Equal(t, first.Changes[0].Sequence, link.Sequence)
	replace(a, b, 409)
	// A competing edit targeting the same replacement must roll back its
	// drop and local history entry if linking fails.
	replace(c, b, 409)
	require.Equal(t, c, read("third"))
}

func TestReplacementHistoryHidesWithdrawnPeer(t *testing.T) {
	f := newAppV23DashboardRouteFixture(t)
	ctx := context.Background()
	seed := func(id string) *memory.MemoryRecord {
		insertTestTask(t, f.sql, id, "member.home", "codex")
		publishAppV23DashboardRecord(t, f.sql, f.badger, id, uint8(store.ClearancePublic), true)
		m, err := f.sql.GetMemory(ctx, id)
		require.NoError(t, err)
		return m
	}
	old, next := seed("before-edit"), seed("after-edit")
	a, err := f.sql.ReadTaskOwnership(ctx, old)
	require.NoError(t, err)
	b, err := f.sql.ReadTaskOwnership(ctx, next)
	require.NoError(t, err)
	_, err = store.ReplaceReviewedTask(ctx, f.sql, old, next, a.OpenTaskReview(old), b.OpenTaskReview(next))
	require.NoError(t, err)
	get := func() string {
		req := httptest.NewRequest("GET", "/v1/dashboard/tasks/before-edit/ownership", nil)
		signAgentGET(t, req, f.keys["current-root"])
		w := httptest.NewRecorder()
		testRouter(f.handler).ServeHTTP(w, req)
		require.Equal(t, 200, w.Code, w.Body.String())
		return w.Body.String()
	}
	require.Contains(t, get(), "after-edit")
	_, err = f.badger.ApplyTaintDecision("sage", strings.Repeat("b", taint.DecisionIDBytes), appV30NoticeParent(next), sha256.Sum256([]byte("withdrawn")))
	require.NoError(t, err)
	require.NotContains(t, get(), "after-edit")
}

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

func TestTaskOwnershipNamesOnlyCurrentParticipants(t *testing.T) {
	h, s := newTestHandler(t)
	ctx := t.Context()
	insertTestTask(t, s, "named", "work", "codex")
	for _, id := range []string{"first", "second", "unrelated"} {
		require.NoError(t, s.CreateAgent(ctx, &store.AgentEntry{AgentID: id, Name: "Display " + id, Status: "active"}))
	}
	for _, id := range []string{"first", "second"} {
		_, err := s.AssignTaskAndNotify(ctx, "named", id)
		require.NoError(t, err)
	}
	for _, query := range []string{"", "?card=true"} {
		w := httptest.NewRecorder()
		testRouter(h).ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/dashboard/tasks/named/ownership"+query, nil))
		require.Equal(t, 200, w.Code)
		var result struct {
			*store.TaskOwnership
			Names map[string]string `json:"participant_names"`
		}
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &result))
		require.Equal(t, map[string]string{"first": "Display first", "second": "Display second"}, result.Names)
		require.Equal(t, "first", result.Changes[0].PriorAssignee)
		require.Equal(t, "second", result.Changes[0].NextAssignee)
		require.Empty(t, result.Changes[0].Actor)
	}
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
	getPage := func(query string, code int) store.TaskOwnership {
		w := httptest.NewRecorder()
		router.ServeHTTP(w, httptest.NewRequest("GET", "/v1/dashboard/tasks/history/ownership?"+query, nil))
		require.Equal(t, code, w.Code, w.Body.String())
		var result store.TaskOwnership
		if code == 200 {
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &result))
		}
		return result
	}
	older := getPage("before_change="+strconv.FormatInt(snapshot.Changes[2].Sequence, 10)+"&before_notice=3", 200)
	require.Equal(t, snapshot.Changes[3:], older.Changes)
	require.Equal(t, snapshot.Notices[1:], older.Notices)
	require.Equal(t, "done", older.Status)
	for _, query := range []string{"before_change=0", "before_change=-1", "before_notice=", "before_notice=2&before_notice=3", "before_change=9223372036854775808"} {
		getPage(query, 400)
	}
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
	body := `{"drop_review":"` + snap.OpenTaskReview(task) + `"}`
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
		for _, suffix := range []string{"", "?card=true", "?card=true&before_change=123&before_notice=5"} {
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
				if strings.Contains(suffix, "before_change") {
					require.NotContains(t, w.Body.String(), "status_review")
					require.NotContains(t, w.Body.String(), "assignment_review")
				}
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

func TestReviewedHandoff(t *testing.T) {
	h, s := newTestHandler(t)
	ctx := context.Background()
	insertTestTask(t, s, "history", "work", "codex")
	for _, id := range []string{"a", "b", "restricted"} {
		agent := &store.AgentEntry{AgentID: id, Name: id, Status: "active"}
		if id == "restricted" {
			agent.DomainAccess = `[{"domain":"other","read":true}]`
		}
		require.NoError(t, s.CreateAgent(ctx, agent))
	}
	router := testRouter(h)
	const path = "/v1/dashboard/tasks/history/"
	type card struct {
		store.TaskOwnership
		Review string `json:"assignment_review"`
	}
	read := func() card {
		w := httptest.NewRecorder()
		router.ServeHTTP(w, httptest.NewRequest("GET", path+"ownership?card=true", nil))
		require.Equal(t, 200, w.Code, w.Body.String())
		var c card
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &c))
		return c
	}
	put := func(c card, id, name string, code int) {
		body := map[string]any{"assignment_review": c.Review}
		if id != "missing" {
			body["assignee"] = id
		}
		if name != "" {
			body["reviewed_recipient"] = noteRecipient{ID: id, Name: name}
		}
		b, _ := json.Marshal(body)
		w := httptest.NewRecorder()
		router.ServeHTTP(w, httptest.NewRequest("PUT", path+"handoff", strings.NewReader(string(b))))
		require.Equal(t, code, w.Code, w.Body.String())
		if code == 200 {
			current := read()
			require.Equal(t, id, current.Assignee)
			require.Empty(t, current.PickedUpBy)
			require.Equal(t, "in_progress", current.Status)
			require.Equal(t, "assignment", current.Changes[0].Operation)
			require.Contains(t, w.Body.String(), `"sequence":"`+strconv.FormatInt(current.Changes[0].Sequence, 10)+`"`)
		}
	}
	preview := func(c card, id string, code int, access string) {
		b, _ := json.Marshal(map[string]any{"assignment_review": c.Review, "assignee": id, "reviewed_recipient": noteRecipient{ID: id, Name: id}})
		w := httptest.NewRecorder()
		router.ServeHTTP(w, httptest.NewRequest("POST", path+"handoff-preview", strings.NewReader(string(b))))
		require.Equal(t, code, w.Code, w.Body.String())
		require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
		if code == 200 {
			require.JSONEq(t, `{"access":"`+access+`"}`, w.Body.String())
		}
	}
	initial := read()
	preview(initial, "restricted", 200, "no_read")
	preview(initial, "a", 200, "legacy")
	require.Equal(t, initial, read())

	put(initial, "restricted", "restricted", 403)
	put(initial, "a", "old", 409)
	put(initial, "a", "a", 200)
	first := read()
	put(first, "missing", "", 400)
	put(first, "a", "a", 409)
	claimed, err := s.ClaimTask(ctx, "history", "a")
	require.NoError(t, err)
	require.True(t, claimed)
	preview(first, "b", 409, "")
	put(first, "b", "b", 409)
	picked := read()
	require.Equal(t, "a", picked.PickedUpBy)
	put(picked, "b", "b", 200)
	put(read(), "a", "a", 200)
	put(first, "", "", 409)
	put(read(), "", "", 200)
	final := read()
	require.Len(t, final.Notices, 3)
	require.Len(t, final.Changes, 5)
	require.Equal(t, int64(4), final.Changes[0].Version)
}

func TestReviewedTransition(t *testing.T) {
	h, s := newTestHandler(t)
	ctx := context.Background()
	insertTestTask(t, s, "state", "work", "codex")
	require.NoError(t, s.CreateAgent(ctx, &store.AgentEntry{AgentID: "agent", Name: "agent", Status: "active"}))
	r := testRouter(h)
	const path = "/v1/dashboard/tasks/state/"
	type card struct {
		store.TaskOwnership
		Review string `json:"status_review"`
		Drop   string `json:"drop_review"`
	}
	read := func() card {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest("GET", path+"ownership?card=true", nil))
		require.Equal(t, 200, w.Code, w.Body.String())
		var c card
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &c))
		require.Len(t, c.Review, 64)
		return c
	}
	put := func(before card, target string, code int) {
		b, _ := json.Marshal(map[string]string{"status_review": before.Review, "task_status": target})
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest("PUT", path+"transition", strings.NewReader(string(b))))
		require.Equal(t, code, w.Code, w.Body.String())
		if code != 200 {
			return
		}
		after := read()
		require.Equal(t, target, after.Status)
		require.NotEmpty(t, after.Changes)
		c := after.Changes[0]
		require.Equal(t, "board_status", c.Operation)
		require.Empty(t, c.Actor)
		require.Equal(t, before.Status, c.PriorStatus)
		require.Equal(t, before.Assignee, c.PriorAssignee)
		require.Equal(t, before.PickedUpBy, c.PriorPickup)
		require.JSONEq(t, `{"memory_id":"state","task_status":"`+target+`","sequence":"`+strconv.FormatInt(c.Sequence, 10)+`"}`, w.Body.String())
	}
	initial := read()
	put(initial, "planned", 409)
	put(initial, "in_progress", 409)
	put(initial, "bad", 400)
	_, err := s.AssignTaskAndNotify(ctx, "state", "agent")
	require.NoError(t, err)
	assigned := read()
	claimed, err := s.ClaimTask(ctx, "state", "agent")
	require.NoError(t, err)
	require.True(t, claimed)
	put(assigned, "done", 409)
	put(read(), "done", 200)
	done := read()
	require.Empty(t, done.Drop)
	require.Equal(t, "agent", done.Assignee)
	require.Equal(t, "agent", done.PickedUpBy)
	put(done, "in_progress", 409)
	put(done, "planned", 200)
	reopened := read()
	require.Empty(t, reopened.Assignee)
	claimed, err = s.ClaimTask(ctx, "state", "agent")
	require.NoError(t, err)
	require.False(t, claimed)
	put(reopened, "done", 200)
	put(done, "planned", 409)
	put(read(), "dropped", 200)
}
