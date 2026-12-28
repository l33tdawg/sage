package web

import (
	"net/http"
	"strings"

	"github.com/l33tdawg/sage/internal/store"
)

// Resolve a domain directly: an author can be retired or have transferred
// ownership. Only expose identities needed to review this handover.
func (h *DashboardHandler) handleDomainTransferReview(registry store.AgentStore) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if !h.requireDashboardGovernanceOperator(w, r) {
			return
		}
		domain := r.URL.Query().Get("domain")
		if domain == "" || domain != strings.TrimSpace(domain) || isCerebrumInternalMemoryDomain(domain) {
			writeError(w, http.StatusBadRequest, "invalid domain")
			return
		}
		if !h.appV26IsActive() || h.BadgerStore == nil {
			writeError(w, http.StatusConflict, "Reviewed transfers require app-v26 ownership checks.")
			return
		}
		if h.ValidatorCountFn != nil && h.ValidatorCountFn() > 1 {
			writeError(w, http.StatusConflict, "This transfer requires a vote from multiple validators.")
			return
		}
		owner, err := h.BadgerStore.GetDomainOwner(domain)
		if err != nil || owner == "" {
			writeError(w, http.StatusNotFound, "Cannot verify the current domain owner.")
			return
		}
		agents, err := registry.ListAgents(r.Context())
		if err != nil {
			writeError(w, http.StatusServiceUnavailable, "Cannot verify local agents.")
			return
		}
		type identity struct {
			ID   string `json:"id"`
			Name string `json:"name"`
		}
		current := identity{ID: owner}
		targets := []identity{}
		for _, a := range agents {
			if a == nil {
				continue
			}
			if a.AgentID == owner {
				current.Name = a.Name
				continue
			}
			if a.Status == "removed" || h.appV23IsRootIdentity(a.AgentID) {
				continue
			}
			eligible, err := h.appV26LegacyRecoveryTargetEligible(a.AgentID)
			if err != nil {
				writeError(w, http.StatusServiceUnavailable, "Cannot verify transfer eligibility.")
				return
			}
			if eligible {
				targets = append(targets, identity{a.AgentID, a.Name})
			}
		}
		if h.appV23IsRootIdentity(owner) {
			current.Name = "CEREBRUM Root"
		}
		writeJSONResp(w, http.StatusOK, map[string]any{"domain": domain, "owner": current, "targets": targets})
	}
}
