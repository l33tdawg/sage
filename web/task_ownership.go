package web

import (
	"errors"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/l33tdawg/sage/internal/memory"
	"github.com/l33tdawg/sage/internal/store"
)

// Preserve the generated ID for reconciliation, without reporting success or
// telling older clients to repeat an operation that may have committed.
func writeUnconfirmedTask(w http.ResponseWriter, status int, code string, rec *memory.MemoryRecord) {
	writeJSONResp(w, status, map[string]any{
		"ok": false, "code": code, "memory_id": rec.MemoryID,
		"domain": rec.DomainTag, "submitting_agent": rec.SubmittingAgent,
		"error": "Task confirmation pending. Check task " + rec.MemoryID + " before submitting again.",
	})
}

// The caller must independently qualify for the human dashboard. Neither a
// graph node nor a former assignment grants permission to inspect a task.
func (h *DashboardHandler) handleTaskOwnership(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	reader, ok := h.store.(store.TaskOwnershipReader)
	if !ok {
		writeError(w, http.StatusNotImplemented, "Task ownership unavailable")
		return
	}
	ctx := withAppV30TaskReadScope(r.Context())
	id := chi.URLParam(r, "id")
	task, err := h.store.GetMemory(ctx, id)
	if err != nil && !errors.Is(err, store.ErrMemoryNotFound) {
		writeError(w, http.StatusServiceUnavailable, "Cannot load task")
		return
	}
	if err != nil || task == nil || task.MemoryID != id || task.MemoryType != memory.TypeTask || task.Status != memory.StatusCommitted || isCerebrumInternalMemoryDomain(task.DomainTag) || h.validateAppV23DashboardRecord(task) != nil {
		writeError(w, http.StatusNotFound, "Task unavailable")
		return
	}
	snapshot, err := reader.ReadTaskOwnership(ctx, task)
	if errors.Is(err, store.ErrMemoryNotFound) {
		writeError(w, http.StatusNotFound, "Task unavailable")
		return
	}
	if err != nil || snapshot == nil {
		writeError(w, http.StatusServiceUnavailable, "Cannot load task")
		return
	}
	// The exact card can be older than the bounded board. ReadTaskOwnership
	// ties its mutable workflow fields to this verified record's identity.
	if r.URL.Query().Get("card") == "true" {
		rootAuthor := false
		if h.appV23IsActive() && h.BadgerStore != nil {
			root, rootErr := h.BadgerStore.GetAppV23Root()
			wasRoot, markerErr := h.BadgerStore.IsAppV23RootCredential(task.SubmittingAgent)
			rootAuthor = rootErr == nil && root != nil && markerErr == nil &&
				(wasRoot || task.SubmittingAgent == root.CredentialID || task.SubmittingAgent == root.PrincipalID)
		}
		writeJSONResp(w, http.StatusOK, struct {
			*store.TaskOwnership
			Content     string    `json:"content"`
			Provider    string    `json:"provider"`
			CreatedAt   time.Time `json:"created_at"`
			AgentIsRoot bool      `json:"agent_is_root,omitempty"`
		}{snapshot, task.Content, task.Provider, task.CreatedAt, rootAuthor})
		return
	}
	writeJSONResp(w, http.StatusOK, snapshot)
}
