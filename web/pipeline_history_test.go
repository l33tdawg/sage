package web

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/l33tdawg/sage/internal/memory"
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
	totals := func(actor string, status int) string {
		req := httptest.NewRequest("GET", "/v1/dashboard/pipeline/stats", nil)
		signAgentGET(t, req, f.keys[actor])
		w := httptest.NewRecorder()
		router.ServeHTTP(w, req)
		require.Equal(t, status, w.Code, w.Body.String())
		if status == 200 {
			require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
		}
		return w.Body.String()
	}
	require.JSONEq(t, `{"scope":"visible_history","total":3,"stats":{"pending":3}}`, totals("current-root", 200))
	require.NotContains(t, totals("member", 403), "pending")
	require.NoError(t, f.sql.ClaimPipeline(ctx, "e", f.ids["manager"]))
	require.NoError(t, f.sql.ClaimPipeline(ctx, "d", f.ids["member"]))
	require.JSONEq(t, `{"scope":"visible_history","total":3,"stats":{"pending":2,"claimed":1}}`, totals("current-root", 200))
	for _, id := range []string{"a", "c"} {
		m, err := f.sql.GetPipeline(ctx, id)
		require.NoError(t, err)
		require.Equal(t, "pending", m.Status)
		require.Nil(t, m.ClaimedAt)
	}
}

func TestPipelineCompletionJournalVisibility(t *testing.T) {
	h, db := newTestHandler(t)
	router := testRouter(h)
	ctx := context.Background()
	for id, change := range map[string]func(*memory.MemoryRecord){
		"valid":   func(*memory.MemoryRecord) {},
		"author":  func(j *memory.MemoryRecord) { j.SubmittingAgent = "other" },
		"domain":  func(j *memory.MemoryRecord) { j.DomainTag = "other" },
		"type":    func(j *memory.MemoryRecord) { j.MemoryType = memory.TypeFact },
		"status":  func(j *memory.MemoryRecord) { j.Status = memory.StatusProposed },
		"content": func(j *memory.MemoryRecord) { j.ContentHash = make([]byte, 32) },
	} {
		t.Run(id, func(t *testing.T) {
			const content = "Journal metadata"
			hash := sha256.Sum256([]byte(content))
			j := &memory.MemoryRecord{
				MemoryID: "journal-" + id, SubmittingAgent: "sage-system", DomainTag: "agent-pipeline",
				MemoryType: memory.TypeObservation, Content: content, ContentHash: hash[:],
				ConfidenceScore: 0.9, Status: memory.StatusCommitted, CreatedAt: time.Now().UTC(),
			}
			change(j)
			require.NoError(t, db.InsertMemory(ctx, j))
			insertSynapseMessage(t, db, id, "Aster", "Birch", time.Now().UTC())
			require.NoError(t, db.ClaimPipeline(ctx, id, "Birch"))
			require.NoError(t, db.CompletePipeline(ctx, id, "Birch", "Reviewed", j.MemoryID))
			req := httptest.NewRequest("GET", "/v1/dashboard/pipeline/"+id+"/completion", nil)
			w := httptest.NewRecorder()
			router.ServeHTTP(w, req)
			require.Equal(t, 200, w.Code, w.Body.String())
			if id == "valid" {
				require.Contains(t, w.Body.String(), content)
			} else {
				require.NotContains(t, w.Body.String(), content)
				require.NotContains(t, w.Body.String(), j.MemoryID)
			}
		})
	}
}

func TestPipelineCompletionOperatorScope(t *testing.T) {
	f := newAppV23DashboardRouteFixture(t)
	router := testRouter(f.handler)
	ctx := context.Background()
	for _, from := range []string{"member", "historical-root", "current-root"} {
		insertSynapseMessage(t, f.sql, from, f.ids[from], f.ids["manager"], time.Now().UTC())
		require.NoError(t, f.sql.ClaimPipeline(ctx, from, f.ids["manager"]))
		require.NoError(t, f.sql.CompletePipeline(ctx, from, f.ids["manager"], "private reply", "unavailable-journal"))
	}
	insertSynapseMessage(t, f.sql, "pending", f.ids["member"], f.ids["manager"], time.Now().UTC())
	read := func(actor, id string, status int) {
		req := httptest.NewRequest("GET", "/v1/dashboard/pipeline/"+id+"/completion", nil)
		signAgentGET(t, req, f.keys[actor])
		w := httptest.NewRecorder()
		router.ServeHTTP(w, req)
		require.Equal(t, status, w.Code, w.Body.String())
		require.NotContains(t, w.Body.String(), "private reply")
		require.NotContains(t, w.Body.String(), "unavailable-journal")
		if status == 200 {
			require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
			require.Contains(t, w.Body.String(), f.ids["manager"])
			require.Contains(t, w.Body.String(), "completed_at")
		} else {
			require.NotContains(t, w.Body.String(), f.ids["manager"])
		}
	}
	read("current-root", "member", 200)
	read("member", "member", 403)
	for _, id := range []string{"historical-root", "current-root", "pending", "missing"} {
		read("current-root", id, 404)
	}
}

func TestPipelineNoteRecipientsUseCurrentEnrollment(t *testing.T) {
	f := newAppV23DashboardRouteFixture(t)
	router := testRouter(f.handler)
	req := httptest.NewRequest("GET", "/v1/dashboard/pipeline/recipients", nil)
	signAgentGET(t, req, f.keys["current-root"])
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)
	require.Equal(t, 200, w.Code, w.Body.String())
	require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
	var body struct{ Agents []noteRecipient }
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
	ids := make([]string, 0, len(body.Agents))
	for _, a := range body.Agents {
		ids = append(ids, a.ID)
	}
	require.ElementsMatch(t, []string{f.ids["member"], f.ids["manager"], f.ids["current-admin"]}, ids)
}

func TestPipelineNoteRecipientReview(t *testing.T) {
	h, db := newTestHandler(t)
	router := testRouter(h)
	ctx := context.Background()
	for _, id := range []string{"a", "b"} {
		require.NoError(t, db.CreateAgent(ctx, &store.AgentEntry{AgentID: id, Name: "Mira", Status: "active"}))
	}
	send := func(id, name string, want int) {
		body, err := json.Marshal(map[string]any{"to_agent": "b", "payload": "Check revision", "reviewed_recipient": noteRecipient{ID: id, Name: name}})
		require.NoError(t, err)
		req := httptest.NewRequest("POST", "/v1/dashboard/pipeline/send", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		markLocalCEREBRUM(h, req)
		w := httptest.NewRecorder()
		router.ServeHTTP(w, req)
		require.Equal(t, want, w.Code, w.Body.String())
	}
	events := h.SSE.Subscribe()
	defer h.SSE.Unsubscribe(events)
	send("a", "Mira", 409)
	send("b", "Previous name", 409)
	require.Empty(t, events)
	send("b", "Mira", 201)
	require.Len(t, events, 1)
	require.Equal(t, "event: pipeline_send\ndata: {\"type\":\"pipeline_send\",\"memory_id\":\"\"}\n\n", string(<-events))
	items, err := db.GetInbox(ctx, "b", "test", 10)
	require.NoError(t, err)
	require.Len(t, items, 1)
	require.Equal(t, "operator", items[0].FromAgent)
	require.Equal(t, "Check revision", items[0].Payload)
	require.Equal(t, "pending", items[0].Status)
}

func TestPipelineParticipantHistory(t *testing.T) {
	f := newAppV23DashboardRouteFixture(t)
	router := testRouter(f.handler)
	agent, peer := f.ids["member"], f.ids["manager"]
	now := time.Now().UTC()
	for _, row := range []store.PipelineMessage{
		{PipeID: "a", FromAgent: "operator", ToAgent: agent},
		{PipeID: "b", FromAgent: agent, ToAgent: peer},
		{PipeID: "c", FromAgent: peer, ToAgent: agent, SourceChainID: "foreign", SourcePipeID: "original"},
		{PipeID: "d", FromAgent: agent, ToAgent: peer, DestinationChainID: "foreign"},
		{PipeID: "e", FromAgent: peer, ToAgent: agent, DestinationChainID: "elsewhere"},
		{PipeID: "f", FromAgent: agent, ToAgent: peer, SourceChainID: "elsewhere", SourcePipeID: "other"},
		{PipeID: "g", FromAgent: agent + "2", ToAgent: peer},
		{PipeID: "h", FromAgent: peer, ToProvider: agent},
		{PipeID: "i", FromAgent: f.ids["historical-root"], ToAgent: agent},
	} {
		row.Status = "pending"
		row.Payload = "retained " + row.PipeID
		row.CreatedAt = now
		row.ExpiresAt = now.Add(time.Hour)
		require.NoError(t, f.sql.InsertPipeline(context.Background(), &row))
	}
	readPage := func(actor, query string, want, count int) (pipelineItemView, string) {
		req := httptest.NewRequest("GET", "/v1/dashboard/pipeline?history=1&limit=1&"+query, nil)
		signAgentGET(t, req, f.keys[actor])
		w := httptest.NewRecorder()
		router.ServeHTTP(w, req)
		require.Equal(t, want, w.Code, w.Body.String())
		if want != 200 {
			require.NotContains(t, w.Body.String(), "retained")
			return pipelineItemView{}, ""
		}
		var body struct {
			Participant store.PipelineParticipant
			Status      string
			Items       []pipelineItemView
			Next        string `json:"next_cursor"`
		}
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
		require.Equal(t, req.URL.Query().Get("status"), body.Status)
		require.Equal(t, agent, body.Participant.AgentID)
		require.Equal(t, req.URL.Query().Get("direction"), body.Participant.Direction)
		require.Equal(t, req.URL.Query().Get("peer_id"), body.Participant.PeerID)
		require.Equal(t, req.URL.Query().Get("remote_chain_id"), body.Participant.RemoteChainID)
		require.Equal(t, req.URL.Query().Get("sent_from"), body.Participant.SentFrom)
		require.Equal(t, req.URL.Query().Get("sent_before"), body.Participant.SentBefore)
		require.Equal(t, req.URL.Query().Get("activity_id"), body.Participant.ActivityID)
		require.Equal(t, req.URL.Query().Get("activity_flow"), body.Participant.ActivityFlow)
		require.Equal(t, req.URL.Query().Get("activity_kind"), body.Participant.ActivityKind)
		require.Len(t, body.Items, count)
		if count == 0 {
			require.Empty(t, body.Next)
			return pipelineItemView{}, ""
		}
		return body.Items[0], body.Next
	}
	read := func(actor, query string, want int) (pipelineItemView, string) {
		return readPage(actor, query, want, 1)
	}
	for _, direction := range []string{"sent", "received"} {
		q := "agent_id=" + agent + "&direction=" + direction
		first, cursor := read("current-root", q, 200)
		require.NotEmpty(t, cursor)
		read("member", q+"&cursor="+cursor, 403)
		read("current-root", "agent_id="+f.ids["inactive"]+"&direction="+direction+"&cursor="+cursor, 404)
		last, end := read("current-root", q+"&cursor="+cursor, 200)
		require.Empty(t, end)
		if direction == "sent" {
			require.Equal(t, "d", first.PipeID)
			require.Empty(t, first.ToName)
			require.Equal(t, "b", last.PipeID)
			require.NotEmpty(t, last.ToName)
		} else {
			require.Equal(t, "c", first.PipeID)
			require.Empty(t, first.FromName)
			require.Equal(t, "a", last.PipeID)
		}
	}
	// Only the local direct exchange qualifies, including the reverse direction.
	require.NoError(t, f.sql.InsertPipeline(context.Background(), &store.PipelineMessage{
		PipeID: "0", FromAgent: peer, ToAgent: agent, Status: "pending", Payload: "retained reply", CreatedAt: now, ExpiresAt: now.Add(time.Hour),
	}))
	base := "agent_id=" + agent
	network := base + "&direction=network&peer_id=" + peer
	scoped := network + "&remote_chain_id=foreign"
	link := "&activity_id=c&activity_flow=inbound&activity_kind=send"
	exact, after := read("current-root", scoped+link, 200)
	require.Equal(t, "c", exact.PipeID)
	require.Empty(t, after)
	// Wrong direction, incomplete reply, unrelated network and missing outbox
	// event must never fall back to the newest message in the conversation.
	for _, miss := range []string{
		"&activity_id=d&activity_flow=inbound&activity_kind=send",
		"&activity_id=reply:d&activity_flow=inbound&activity_kind=result",
		"&activity_id=f&activity_flow=inbound&activity_kind=send",
		"&activity_id=d&activity_flow=outbound&activity_kind=send",
	} {
		readPage("current-root", scoped+miss, 200, 0)
	}
	read("member", scoped+link, 403)
	read("current-root", scoped+"&activity_id=c", 400)
	read("current-root", scoped+link+"&activity_flow=outbound", 400)
	read("current-root", base+"&direction=received"+link, 400)
	outbound, cursor := read("current-root", scoped, 200)
	require.Equal(t, "d", outbound.PipeID)
	require.NotEmpty(t, cursor)
	read("member", scoped+"&cursor="+cursor, 403)
	inbound, done := read("current-root", scoped+"&cursor="+cursor, 200)
	require.Equal(t, "c", inbound.PipeID)
	require.Empty(t, done)
	for _, bad := range []string{network, network + "&remote_chain_id=", scoped + "&remote_chain_id=other", base + "&direction=network&remote_chain_id=foreign", base + "&direction=sent&remote_chain_id=foreign", "remote_chain_id=foreign"} {
		read("current-root", bad, 400)
	}
	pair := base + "&direction=conversation&peer_id=" + peer
	first, next := read("current-root", pair, 200)
	require.Equal(t, "b", first.PipeID)
	require.NotEmpty(t, next)
	read("member", pair+"&cursor="+next, 403)
	read("current-root", base+"&direction=conversation&peer_id="+f.ids["inactive"]+"&cursor="+next, 404)
	last, end := read("current-root", pair+"&cursor="+next, 200)
	require.Equal(t, "0", last.PipeID)
	require.Empty(t, end)
	for _, invalid := range []string{base + "&direction=conversation", pair + "&peer_id=" + peer, base + "&direction=conversation&peer_id=" + agent, base + "&direction=local&peer_id=" + peer, "peer_id=" + peer} {
		read("current-root", invalid, 400)
	}
	// Claim two local messages. Newer pending messages and
	// federated ID collisions must not consume the requested slot.
	require.NoError(t, f.sql.ClaimPipeline(context.Background(), "a", agent))
	require.NoError(t, f.sql.ClaimPipeline(context.Background(), "b", peer))
	local, localNext := read("current-root", base+"&direction=local&status=claimed", 200)
	require.Equal(t, "b", local.PipeID)
	require.NotEmpty(t, localNext)
	local, end = read("current-root", base+"&direction=local&status=claimed&cursor="+localNext, 200)
	require.Equal(t, "a", local.PipeID)
	require.Empty(t, end)
	claimed, end := read("current-root", pair+"&status=claimed", 200)
	require.Equal(t, "b", claimed.PipeID)
	require.Empty(t, end)
	for direction, id := range map[string]string{"received": "a", "sent": "b"} {
		q := "agent_id=" + agent + "&direction=" + direction + "&status=claimed"
		got, next := read("current-root", q, 200)
		require.Equal(t, id, got.PipeID)
		require.Equal(t, "claimed", got.Status)
		require.Empty(t, next)
		read("member", q, 403)
		read("current-root", q+"&status=pending", 400)
	}
	for _, invalid := range []string{"", "unknown", "PENDING"} {
		read("current-root", "status="+invalid, 400)
	}
	read("current-root", "agent_id="+agent, 400)
	read("current-root", "direction=received", 400)
	read("current-root", "agent_id="+agent+"&direction=sent&direction=received", 400)

	// Bracket the two messages at now with rows exactly one nanosecond
	// either side. Neither outside row may consume a slot or a continuation.
	for id, at := range map[string]time.Time{"before": now.Add(-1), "after": now.Add(1)} {
		require.NoError(t, f.sql.InsertPipeline(context.Background(), &store.PipelineMessage{
			PipeID: id, FromAgent: peer, ToAgent: agent, Status: "pending", Payload: "retained " + id,
			CreatedAt: at, ExpiresAt: now.Add(time.Hour),
		}))
	}
	from, before := now.Format(time.RFC3339Nano), now.Add(1).Format(time.RFC3339Nano)
	period := "&sent_from=" + from + "&sent_before=" + before
	first, next = read("current-root", pair+period, 200)
	require.Equal(t, "b", first.PipeID)
	require.NotEmpty(t, next)
	last, end = read("current-root", pair+period+"&cursor="+next, 200)
	require.Equal(t, "0", last.PipeID)
	require.Empty(t, end)
	local, end = read("current-root", base+"&direction=local&status=pending"+period, 200)
	require.Equal(t, "0", local.PipeID)
	require.Empty(t, end)
	for _, invalid := range []string{pair + "&sent_from=" + from, pair + period + period, pair + "&sent_from=&sent_before=", pair + "&sent_from=" + before + "&sent_before=" + from, pair + "&sent_from=bad&sent_before=" + before, base + "&direction=sent" + period, period} {
		read("current-root", invalid, 400)
	}
}
