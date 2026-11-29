package web

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	sageabci "github.com/l33tdawg/sage/internal/abci"
	"github.com/stretchr/testify/require"
)

func upgradeStatusServer(t *testing.T, status sageabci.UpgradeGovernanceStatus) *httptest.Server {
	t.Helper()
	payload, err := json.Marshal(status)
	require.NoError(t, err)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/abci_query" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if got := r.URL.Query().Get("path"); got != `"/upgrade/governance-status"` {
			t.Errorf("abci_query path = %q, want the upgrade status route", got)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"result": map[string]any{"response": map[string]any{
			"code": 0, "value": base64.StdEncoding.EncodeToString(payload),
		}}})
	}))
	t.Cleanup(server.Close)
	return server
}

// The dashboard reads the same authoritative status the CLI does, and reports
// the two ceilings. Compiled app-v31 remains above the app-v29 auto-vote
// ceiling, so a v29 ballot uses the auto-voter and v30/v31 require explicit votes.
func TestDashboardUpgradeStatusReportsCeilingsAndExplicitVoteRequirement(t *testing.T) {
	target := uint64(29)
	server := upgradeStatusServer(t, sageabci.UpgradeGovernanceStatus{
		Schema:            upgradeGovernanceStatusSchema,
		CurrentAppVersion: 28,
		ActiveProposal: &sageabci.UpgradeGovernanceActiveProposal{
			ProposalID: "proposal-29", Operation: "upgrade", TargetID: "app-v29",
			Status: "voting", TargetAppVersion: &target,
		},
	})
	handler := &DashboardHandler{CometBFTRPC: server.URL}

	recorder := httptest.NewRecorder()
	handler.handleUpgradeStatus(recorder, httptest.NewRequest(http.MethodGet, "/v1/dashboard/governance/upgrade-status", nil))
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())

	var body map[string]any
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &body))
	require.Equal(t, float64(29), body["next_target_app_version"], "next rung is current+1")
	require.Equal(t, float64(29), body["auto_vote_ceiling"])
	require.Equal(t, float64(31), body["compiled_app_version"])
	require.Equal(t, false, body["explicit_vote_required_now"],
		"app-v29 is within the auto-vote ceiling")
	require.Equal(t, true, body["dormant_below_ceiling_gap"])
	require.Contains(t, body["dormant_note"], "app-v31 is compiled but dormant")
	require.Contains(t, body["dormant_note"], "readiness ceiling (app-v29)")

	for _, aboveCeiling := range []uint64{30, 31} {
		server = upgradeStatusServer(t, sageabci.UpgradeGovernanceStatus{
			Schema:            upgradeGovernanceStatusSchema,
			CurrentAppVersion: aboveCeiling - 1,
			ActiveProposal: &sageabci.UpgradeGovernanceActiveProposal{
				ProposalID: "explicit-proposal", Operation: "upgrade", TargetID: fmt.Sprintf("app-v%d", aboveCeiling),
				Status: "voting", TargetAppVersion: &aboveCeiling,
			},
		})
		handler = &DashboardHandler{CometBFTRPC: server.URL}
		recorder = httptest.NewRecorder()
		handler.handleUpgradeStatus(recorder, httptest.NewRequest(http.MethodGet, "/v1/dashboard/governance/upgrade-status", nil))
		require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
		require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &body))
		require.Equal(t, true, body["explicit_vote_required_now"],
			"a ballot above the auto-vote ceiling can only move on explicit votes")
		require.Equal(t, true, body["dormant_below_ceiling_gap"],
			"the compiled target is above the app-v29 auto-vote ceiling")
	}
}

// A chain with no ballot still reports the rung it is on and what comes next,
// so CEREBRUM can offer the propose action.
func TestDashboardUpgradeStatusOffersNextRung(t *testing.T) {
	server := upgradeStatusServer(t, sageabci.UpgradeGovernanceStatus{
		Schema:            upgradeGovernanceStatusSchema,
		CurrentAppVersion: 26,
	})
	handler := &DashboardHandler{CometBFTRPC: server.URL}

	recorder := httptest.NewRecorder()
	handler.handleUpgradeStatus(recorder, httptest.NewRequest(http.MethodGet, "/v1/dashboard/governance/upgrade-status", nil))
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())

	var body map[string]any
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &body))
	require.Equal(t, float64(27), body["next_target_app_version"])
	require.Equal(t, true, body["proposable"])
	require.Equal(t, false, body["explicit_vote_required_now"])
}

// The status route is read-only: an unreachable node is a clean 503, not a
// panic and not an empty success.
func TestDashboardUpgradeStatusSurfacesUnreachableNode(t *testing.T) {
	handler := &DashboardHandler{CometBFTRPC: "http://127.0.0.1:1"}
	recorder := httptest.NewRecorder()
	handler.handleUpgradeStatus(recorder, httptest.NewRequest(http.MethodGet, "/v1/dashboard/governance/upgrade-status", nil))
	require.Equal(t, http.StatusServiceUnavailable, recorder.Code)
}
