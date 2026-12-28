package web

import (
	"net/http"

	"github.com/l33tdawg/sage/internal/memory"
	"github.com/l33tdawg/sage/internal/store"
)

// Recheck the same bounded human board as GET /tasks?all=true. Never
// promote an omitted card or disclose which requested ID was unavailable.
func (h *DashboardHandler) reorderVisibleSlots(w http.ResponseWriter, r *http.Request, status memory.TaskStatus, expected, ordered []string) bool {
	writer, ok := h.store.(store.TaskSlotStore)
	if !ok {
		writeError(w, http.StatusNotImplemented, "conditional task order unavailable")
		return false
	}
	ctx := withAppV30TaskReadScope(r.Context())
	rows, err := h.store.GetAllTasks(ctx, "", 500)
	if err == nil && h.appV23IsActive() {
		rows, err = h.filterAppV23BroadDashboardRecords(rows)
	}
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "cannot verify board")
		return false
	}
	visible := make(map[string]bool)
	for _, m := range rows {
		if m.Status == memory.StatusCommitted && m.TaskStatus == status && !isCerebrumInternalMemoryDomain(m.DomainTag) {
			visible[m.MemoryID] = true
		}
	}
	for _, id := range expected {
		if !visible[id] {
			writeError(w, http.StatusConflict, "board changed; refresh before moving")
			return false
		}
		delete(visible, id)
	}
	if err := writer.ReorderTaskSlots(ctx, status, expected, ordered); err != nil {
		writeError(w, http.StatusConflict, "order not confirmed; refresh before moving")
		return false
	}
	return true
}
