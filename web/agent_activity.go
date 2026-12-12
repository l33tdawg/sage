package web

import (
	"context"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/l33tdawg/sage/internal/store"
)

type activityReader interface {
	AgentLastSeen(context.Context, string) (*time.Time, error)
}

// handleAgentActivity samples the node's clock, not the browser's. A later
// observation is evidence about this ID only, never a session or tool.
func (h *DashboardHandler) handleAgentActivity(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	ids := r.URL.Query()["agent"]
	if len(ids) != 1 || ids[0] == "" || strings.TrimSpace(ids[0]) != ids[0] {
		writeError(w, http.StatusBadRequest, "one exact agent ID is required")
		return
	}
	id := ids[0]
	reader, ok := h.store.(activityReader)
	if !ok || h.BadgerStore == nil {
		writeError(w, http.StatusServiceUnavailable, "activity unavailable")
		return
	}
	allowed, all := h.resolveAgentRBAC(r)
	if !all && !slices.Contains(allowed, id) {
		writeError(w, http.StatusNotFound, "activity unavailable")
		return
	}
	agent, err := h.BadgerStore.GetRegisteredAgent(id)
	if err != nil || agent == nil || agent.AgentID != id {
		writeError(w, http.StatusNotFound, "activity unavailable")
		return
	}
	visible, err := currentConnectomeAgents(h.BadgerStore, []store.OnChainAgent{*agent})
	if err != nil || len(visible) != 1 {
		writeError(w, http.StatusNotFound, "activity unavailable")
		return
	}
	seen, err := reader.AgentLastSeen(r.Context(), id)
	now := time.Now().UTC()
	if err != nil || (seen != nil && (seen.IsZero() || seen.After(now))) {
		writeError(w, http.StatusServiceUnavailable, "activity unavailable")
		return
	}
	var last *int64
	if seen != nil {
		ms := seen.UnixMilli()
		last = &ms
	}
	writeJSONResp(w, http.StatusOK, map[string]any{"agent_id": id, "observed_at_ms": now.UnixMilli(), "last_seen_ms": last})
}
