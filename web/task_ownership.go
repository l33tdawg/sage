package web

import (
	"errors"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/l33tdawg/sage/internal/memory"
	"github.com/l33tdawg/sage/internal/store"
)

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
	writeJSONResp(w, http.StatusOK, snapshot)
}
