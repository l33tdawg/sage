package web

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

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
	router := testRouter(f.handler)
	get := func(id, actor string, code int) lineageView {
		req := httptest.NewRequest(http.MethodGet, "/v1/dashboard/memory/"+id+"/lineage", nil)
		signAgentGET(t, req, f.keys[actor])
		w := httptest.NewRecorder()
		router.ServeHTTP(w, req)
		require.Equal(t, code, w.Code, w.Body.String())
		require.NotContains(t, w.Body.String(), f.ids["current-root"])
		var result lineageView
		if code == 200 {
			require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &result))
		} else {
			require.NotContains(t, w.Body.String(), "[TASK]")
		}
		return result
	}
	get("decision", "member", 403)
	v := get("decision", "current-root", 200)
	require.Len(t, v.Sources, 2)
	require.ElementsMatch(t, []string{"source", "withheld"}, []string{v.Sources[0].ID, v.Sources[1].ID})
	require.ElementsMatch(t, []string{f.ids["member"], "CEREBRUM Root"}, v.Signers)
	back := get("source", "current-root", 200)
	require.Len(t, back.Derivatives, 1)
	require.Equal(t, "decision", back.Derivatives[0].ID)
	require.Empty(t, get("wrong-hash", "current-root", 200).Derivatives)
	require.Empty(t, get("other-chain", "current-root", 200).Derivatives)
	require.NoError(t, f.badger.SetMemoryDomain("withheld", "no-longer-matches"))
	get("withheld", "current-root", 404)
	after := get("decision", "current-root", 200)
	require.Len(t, after.Sources, 1)
	require.Equal(t, source.MemoryID, after.Sources[0].ID)
	_, err := f.badger.ApplyTaintDecision("sage", strings.Repeat("b", taint.DecisionIDBytes), decision, sha256.Sum256([]byte("lineage test")))
	require.NoError(t, err)
	require.Empty(t, get("source", "current-root", 200).Derivatives)
	get("decision", "current-root", 404)
	f.handler.AppV30ActiveFn = func() bool { return false }
	get("source", "current-root", 503)
}
