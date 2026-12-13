package web

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/l33tdawg/sage/internal/store"
	"github.com/l33tdawg/sage/internal/taint"
	"github.com/l33tdawg/sage/internal/tx"
)

func TestDashboardMemoryLineage(t *testing.T) {
	f := newAppV23DashboardRouteFixture(t)
	f.handler.LineageChainID = "sage"
	f.handler.AppV30ActiveFn = func() bool { return true }
	ctx := context.Background()
	seed := func(id string) tx.ParentRef {
		insertTestTask(t, f.sql, id, "work", "codex")
		publishAppV23DashboardRecord(t, f.sql, f.badger, id, uint8(store.ClearancePublic), true)
		m, err := f.sql.GetMemory(ctx, id)
		require.NoError(t, err)
		return appV30NoticeParent(m)
	}
	source := seed("source")
	decision := seed("decision")
	mismatch := seed("wrong-hash")
	mismatch.ContentHash[0] ^= 1
	foreign := seed("other-chain")
	foreign.SourceChainID = "different"
	hidden := seed("withheld")
	refs := []tx.ParentRef{source, mismatch, foreign, hidden}
	tx.SortParentRefs(refs)
	require.NoError(t, f.badger.SetMemoryLineage(decision.MemoryID, refs))
	require.NoError(t, f.badger.SetAppV30Provenance(decision.MemoryID, []store.AppV30ProvenanceSigner{
		{CredentialID: f.ids["member"], PrincipalID: f.ids["member"], Exact: true},
		{CredentialID: f.ids["current-root"], PrincipalID: f.ids["current-root"], RootGeneration: 2, Exact: true},
	}))
	m, err := f.sql.GetMemory(ctx, "decision")
	require.NoError(t, err)
	msg := &store.PipelineMessage{PipeID: "local-source", FromAgent: f.ids["member"], ToAgent: m.SubmittingAgent, Payload: "retained text", Status: "pending", CreatedAt: time.Now(), ExpiresAt: time.Now().Add(time.Hour)}
	require.NoError(t, f.sql.InsertPipeline(ctx, msg))
	token, err := f.sql.StageMessageCitation(ctx, m.SubmittingAgent, msg.PipeID, "request", f.handler.pipelineVisibility())
	require.NoError(t, err)
	require.NoError(t, f.sql.ClaimMessageCitation(ctx, token, m.SubmittingAgent, m.MemoryID, m.ContentHash, f.handler.pipelineVisibility()))
	router := testRouter(f.handler)
	get := func(id, actor string, code int, query ...string) lineageView {
		req := httptest.NewRequest(http.MethodGet, "/v1/dashboard/memory/"+id+"/lineage"+strings.Join(query, ""), nil)
		signAgentGET(t, req, f.keys[actor])
		w := httptest.NewRecorder()
		router.ServeHTTP(w, req)
		require.Equal(t, code, w.Code, w.Body.String())
		if f.handler.AppV30ActiveFn != nil && !f.handler.AppV30ActiveFn() {
			require.Equal(t, "inactive", w.Header().Get("Sage-Lineage"))
		} else {
			require.Empty(t, w.Header().Get("Sage-Lineage"))
		}
		require.NotContains(t, w.Body.String(), f.ids["current-root"])
		require.NotContains(t, w.Body.String(), "private-chain")
		require.NotContains(t, w.Body.String(), "private-record")
		var result lineageView
		if code == 200 {
			require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &result))
		} else {
			require.NotContains(t, w.Body.String(), "[TASK]")
		}
		return result
	}
	reverse := func(actor string, status int) string {
		req := httptest.NewRequest(http.MethodGet, "/v1/dashboard/pipeline/local-source/citations", nil)
		signAgentGET(t, req, f.keys[actor])
		w := httptest.NewRecorder()
		router.ServeHTTP(w, req)
		require.Equal(t, status, w.Code, w.Body.String())
		if status == 200 {
			require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
		}
		return w.Body.String()
	}
	require.NotContains(t, reverse("member", 403), "retained text")
	// A second real claim for this message must not leak an ID or
	// excerpt once its ledger disclosure no longer matches.
	other := seed("private-filing")
	hiddenToken, err := f.sql.StageMessageCitation(ctx, m.SubmittingAgent, msg.PipeID, "request", f.handler.pipelineVisibility())
	require.NoError(t, err)
	require.NoError(t, f.sql.ClaimMessageCitation(ctx, hiddenToken, m.SubmittingAgent, other.MemoryID, other.ContentHash[:], f.handler.pipelineVisibility()))
	require.NoError(t, f.badger.SetMemoryDomain(other.MemoryID, "withheld"))
	list := reverse("current-root", 200)
	require.NotContains(t, list, "private-filing")
	require.Contains(t, list, `"part":"request"`)
	require.Contains(t, list, `"id":"decision"`)
	get("decision", "member", 403)
	get("decision", "member", 403, "?message=1")
	v := get("decision", "current-root", 200)
	require.NotNil(t, v.MessageCitation)
	require.Empty(t, v.MessageCitation.Text)
	full := get("decision", "current-root", 200, "?message=1")
	require.NotNil(t, full.MessageCitation)
	require.Equal(t, msg.Payload, full.MessageCitation.Text)
	require.Len(t, v.Sources, 2)
	require.ElementsMatch(t, []string{"source", "withheld"}, []string{v.Sources[0].ID, v.Sources[1].ID})
	require.ElementsMatch(t, []string{f.ids["member"], "CEREBRUM Root"}, v.Signers)
	back := get("source", "current-root", 200)
	require.Nil(t, back.CopyOrigin)
	require.True(t, back.LocalTask)
	// Even matching content cannot bind a foreign ID to an arbitrary local record.
	require.NoError(t, f.sql.RecordSyncOrigin(ctx, store.SyncOrigin{LocalMemoryID: "source", OriginChainID: "private-chain", OriginMemoryID: "private-record", Outcome: store.SyncOutcomeAdmitted, DomainTag: back.Record.Domain, ContentHash: back.Record.Hash}))
	copyView := get("source", "current-root", 200)
	require.Equal(t, &lineageOrigin{Unavailable: true}, copyView.CopyOrigin)
	require.False(t, copyView.LocalTask)
	get("source", "member", 403)
	require.Len(t, back.Derivatives, 1)
	require.Equal(t, "decision", back.Derivatives[0].ID)
	require.Empty(t, get("wrong-hash", "current-root", 200).Derivatives)
	require.Empty(t, get("other-chain", "current-root", 200).Derivatives)
	require.NoError(t, f.badger.SetMemoryDomain("withheld", "no-longer-matches"))
	get("withheld", "current-root", 404)
	after := get("decision", "current-root", 200)
	require.Len(t, after.Sources, 1)
	require.Equal(t, source.MemoryID, after.Sources[0].ID)
	_, err = f.badger.ApplyTaintDecision("sage", strings.Repeat("b", taint.DecisionIDBytes), decision, sha256.Sum256([]byte("lineage test")))
	require.NoError(t, err)
	require.Empty(t, get("source", "current-root", 200).Derivatives)
	get("decision", "current-root", 404)
	removed := reverse("current-root", 200)
	require.NotContains(t, removed, "decision")
	require.Contains(t, removed, `"items":[]`)
	// Once retention removes the cited request, even an explicit reveal
	// should look exactly like a filing with no visible citation.
	fact := insertLineageMemory(t, f.sql, "retained-fact", m.SubmittingAgent, "A retained finding", "work", "")
	publishAppV23DashboardRecord(t, f.sql, f.badger, fact.MemoryID, uint8(store.ClearancePublic), true)
	without := get(fact.MemoryID, "current-root", 200, "?message=1")
	require.Nil(t, without.MessageCitation)
	token, err = f.sql.StageMessageCitation(ctx, fact.SubmittingAgent, msg.PipeID, "request", f.handler.pipelineVisibility())
	require.NoError(t, err)
	require.NoError(t, f.sql.ClaimMessageCitation(ctx, token, fact.SubmittingAgent, fact.MemoryID, fact.ContentHash, f.handler.pipelineVisibility()))
	cited := get(fact.MemoryID, "current-root", 200, "?message=1")
	require.NotNil(t, cited.MessageCitation)
	require.Equal(t, msg.Payload, cited.MessageCitation.Text)
	require.NoError(t, f.sql.ClaimPipeline(ctx, msg.PipeID, msg.ToAgent))
	require.NoError(t, f.sql.CompletePipeline(ctx, msg.PipeID, msg.ToAgent, "Reviewed", ""))
	purged, err := f.sql.PurgePipelines(ctx, time.Now().Add(time.Hour))
	require.NoError(t, err)
	require.EqualValues(t, 1, purged)
	require.Equal(t, without, get(fact.MemoryID, "current-root", 200, "?message=1"))
	require.Equal(t, without, get(fact.MemoryID, "current-root", 200))

	f.handler.AppV30ActiveFn = nil
	get("source", "current-root", 503)
	f.handler.AppV30ActiveFn = func() bool { return false }
	get("source", "current-root", 503)
}

func TestMemoryReadPreview(t *testing.T) {
	f := newAppV23DashboardRouteFixture(t)
	f.handler.LineageChainID = "fixture"
	f.handler.AppV30ActiveFn = func() bool { return true }
	router := testRouter(f.handler)
	record := insertLineageMemory(t, f.sql, "report", f.ids["manager"], "private report text", "member.home", "")
	publishAppV23DashboardRecord(t, f.sql, f.badger, record.MemoryID, 1, true)
	hash := hex.EncodeToString(record.ContentHash)
	write, modify := "allowed", "allowed"
	check := func(actor, agent, digest string, status int, allowed bool) {
		t.Helper()
		body, err := json.Marshal(map[string]string{"agent_id": f.ids[agent], "chain_id": "fixture", "content_hash": digest})
		require.NoError(t, err)
		req := httptest.NewRequest("POST", "/v1/dashboard/memory/report/read-preview", strings.NewReader(string(body)))
		signAgentRequest(t, req, f.keys[actor], body)
		w := httptest.NewRecorder()
		router.ServeHTTP(w, req)
		require.Equal(t, status, w.Code, w.Body.String())
		require.NotContains(t, w.Body.String(), record.Content)
		if status != 200 {
			require.NotContains(t, w.Body.String(), `"topic_access"`)
			require.NotContains(t, w.Body.String(), `"allowed"`)
			require.NotContains(t, w.Body.String(), `"classification"`)
			require.NotContains(t, w.Body.String(), `"clearance"`)
			return
		}
		require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
		var result map[string]any
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &result))
		require.Equal(t, allowed, result["allowed"])
		require.Equal(t, map[string]any{"topic": "member.home", "write": write, "modify": modify}, result["topic_access"])
		require.Equal(t, float64(store.ClearanceInternal), result["classification"])
		require.Equal(t, float64(store.ClearanceConfidential), result["clearance"])
		require.Equal(t, f.ids[agent], result["agent_id"])
		require.Equal(t, record.MemoryID, result["memory_id"])
		require.Equal(t, hash, result["content_hash"])
		require.NotEmpty(t, result["checked_at"])
	}
	check("member", "manager", hash, 403, false)
	check("current-root", "member", hash, 200, true)
	// Authorship alone is not a grant.
	write, modify = "manager_scope_denied", "manager_scope_denied"
	check("current-root", "manager", hash, 200, false)
	for level := uint8(1); level <= 3; level++ {
		require.NoError(t, f.badger.SetAccessGrant("member.home", f.ids["manager"], level, 0, f.ids["member"]))
		if level == 2 {
			write = "allowed"
		}
		if level == 3 {
			modify = "allowed"
		}
		check("current-root", "manager", hash, 200, true)
	}
	check("current-root", "member", strings.Repeat("b", 64), 404, false)
	for _, agent := range []string{"current-root", "historical-root", "pending", "inactive", "stale-admin"} {
		check("current-root", agent, hash, 503, false)
	}
	require.NoError(t, f.badger.SetMemoryDomain(record.MemoryID, "moved"))
	check("current-root", "member", hash, 404, false)
}
