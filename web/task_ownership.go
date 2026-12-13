package web

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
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

func (h *DashboardHandler) visibleBoardCard(task *memory.MemoryRecord, id string) bool {
	return task != nil && task.MemoryID == id && task.MemoryType == memory.TypeTask &&
		task.Status == memory.StatusCommitted && !isCerebrumInternalMemoryDomain(task.DomainTag) &&
		h.validateAppV23DashboardRecord(task) == nil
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
	if err != nil || !h.visibleBoardCard(task, id) {
		writeError(w, http.StatusNotFound, "Task unavailable")
		return
	}
	var page store.TaskHistoryPage
	query := r.URL.Query()
	for name, target := range map[string]*int64{"before_change": &page.BeforeChange, "before_notice": &page.BeforeNotice} {
		if raw, ok := query[name]; ok {
			n, e := strconv.ParseInt(raw[0], 10, 64)
			if len(raw) != 1 || e != nil || n <= 0 || strconv.FormatInt(n, 10) != raw[0] {
				writeError(w, http.StatusBadRequest, "Invalid history boundary")
				return
			}
			*target = n
		}
	}
	snapshot, err := reader.ReadTaskOwnershipPage(ctx, task, page)
	if errors.Is(err, store.ErrMemoryNotFound) {
		writeError(w, http.StatusNotFound, "Task unavailable")
		return
	}
	if err != nil || snapshot == nil {
		writeError(w, http.StatusServiceUnavailable, "Cannot load task")
		return
	}
	links, err := store.TaskReplacements(ctx, h.store, task)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "Cannot load task edits")
		return
	}
	for _, link := range links {
		peerID := link.Original
		if peerID == id {
			peerID = link.Replacement
		}
		peer, err := h.store.GetMemory(ctx, peerID)
		if err == nil && h.visibleBoardCard(peer, peerID) && peer.DomainTag == task.DomainTag {
			snapshot.Replacements = append(snapshot.Replacements, link)
		}
	}
	// Names are current directory hints, never part of a change or its
	// review token. Only include active local participants in this snapshot.
	names := map[string]string{}
	if agents, lookupErr := h.noteRecipients(ctx); lookupErr == nil {
		ids := map[string]bool{snapshot.Author: true}
		ids[snapshot.Assignee] = true
		ids[snapshot.PickedUpBy] = true
		for _, c := range snapshot.Changes {
			for _, id := range []string{c.Actor, c.PriorAssignee, c.NextAssignee, c.PriorPickup, c.NextPickup} {
				ids[id] = true
			}
		}
		for _, notice := range snapshot.Notices {
			ids[notice.Agent] = true
		}
		directory, _ := h.store.(store.AgentStore)
		for _, a := range agents {
			if a.ID == "" || !ids[a.ID] {
				continue
			}
			name := a.Name
			// A genesis companion may only have its display name in the
			// local directory, as in the Access Controls roster.
			if name == "" && directory != nil {
				if local, e := directory.GetAgent(ctx, a.ID); e == nil && local != nil && local.Status == "active" && local.RemovedAt == nil && local.AgentID == a.ID {
					name = local.Name
				}
			}
			if name != "" && name != a.ID {
				names[a.ID] = name
			}
		}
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
		// Historical pages support evidence searches, never mutation reviews.
		var review, statusReview string
		if page == (store.TaskHistoryPage{}) {
			review = snapshot.OpenTaskReview(task)
			statusReview = snapshot.StatusReview(task)
		}
		writeJSONResp(w, http.StatusOK, struct {
			*store.TaskOwnership
			Names            map[string]string `json:"participant_names,omitempty"`
			Content          string            `json:"content"`
			Provider         string            `json:"provider"`
			CreatedAt        time.Time         `json:"created_at"`
			AgentIsRoot      bool              `json:"agent_is_root,omitempty"`
			AssignmentReview string            `json:"assignment_review,omitempty"`
			StatusReview     string            `json:"status_review,omitempty"`
			DropReview       string            `json:"drop_review,omitempty"`
		}{snapshot, names, task.Content, task.Provider, task.CreatedAt, rootAuthor, review, statusReview, review})
		return
	}
	writeJSONResp(w, http.StatusOK, struct {
		*store.TaskOwnership
		Names map[string]string `json:"participant_names,omitempty"`
	}{snapshot, names})
}

func (h *DashboardHandler) handleReviewedDrop(w http.ResponseWriter, r *http.Request) {
	h.applyTaskReview(w, r, "drop")
}

func (h *DashboardHandler) handleReviewedReplacement(w http.ResponseWriter, r *http.Request) {
	h.applyTaskReview(w, r, "replace")
}

func (h *DashboardHandler) handleReviewedTransition(w http.ResponseWriter, r *http.Request) {
	h.applyTaskReview(w, r, "transition")
}

func (h *DashboardHandler) applyTaskReview(w http.ResponseWriter, r *http.Request, action string) {
	if !h.isCEREBRUMOperatorRequest(r) {
		writeCEREBRUMOperatorForbidden(w, "Updating reviewed work requires operator authority.")
		return
	}
	db, ok := h.store.(store.OffchainStore)
	if !ok {
		writeError(w, http.StatusNotImplemented, "Reviewed updates unavailable")
		return
	}
	var body struct {
		Review            string            `json:"drop_review"`
		StatusReview      string            `json:"status_review"`
		Target            memory.TaskStatus `json:"task_status"`
		ReplacementID     string            `json:"replacement_id"`
		ReplacementReview string            `json:"replacement_review"`
	}
	if json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&body) != nil {
		writeError(w, 400, "Invalid task review")
		return
	}
	target := memory.TaskStatusDropped
	if action == "transition" {
		if len(body.StatusReview) != 64 || !memory.IsValidTaskStatus(body.Target) || body.Review != "" || body.ReplacementID != "" || body.ReplacementReview != "" {
			writeError(w, http.StatusBadRequest, "Review a task and choose its next status")
			return
		}
		target = body.Target
	} else if len(body.Review) != 64 || body.StatusReview != "" || body.Target != "" {
		writeError(w, http.StatusBadRequest, "Task review required")
		return
	}
	id := chi.URLParam(r, "id")
	ctx := withAppV30TaskReadScope(r.Context())
	task, err := db.GetMemory(ctx, id)
	if err != nil && !errors.Is(err, store.ErrMemoryNotFound) {
		writeError(w, http.StatusServiceUnavailable, "Cannot verify task")
		return
	}
	if err != nil || !h.visibleBoardCard(task, id) {
		writeError(w, http.StatusNotFound, "Task unavailable")
		return
	}
	var seq int64
	if action == "replace" {
		if body.ReplacementID == "" || body.ReplacementID == id || len(body.ReplacementReview) != 64 {
			writeError(w, http.StatusBadRequest, "Review both tasks")
			return
		}
		next, readErr := db.GetMemory(ctx, body.ReplacementID)
		if readErr != nil || !h.visibleBoardCard(next, body.ReplacementID) || next.DomainTag != task.DomainTag {
			writeError(w, http.StatusNotFound, "Replacement unavailable")
			return
		}
		seq, err = store.ReplaceReviewedTask(ctx, db, task, next, body.Review, body.ReplacementReview)
	} else if action == "transition" {
		seq, err = store.SetReviewedTaskStatus(ctx, db, task, body.StatusReview, target)
	} else {
		if body.ReplacementID != "" || body.ReplacementReview != "" {
			writeError(w, http.StatusBadRequest, "Use the replacement action")
			return
		}
		seq, err = store.DropReviewedTask(ctx, db, task, body.Review)
	}
	if errors.Is(err, store.ErrTaskReviewChanged) || errors.Is(err, store.ErrMemoryNotFound) {
		writeError(w, http.StatusConflict, "Task changed; review again")
		return
	}
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "Task update not confirmed")
		return
	}
	if h.SSE != nil {
		h.SSE.Broadcast(SSEEvent{Type: EventTask, MemoryID: id})
	}
	result := map[string]string{"memory_id": id, "task_status": string(target), "sequence": strconv.FormatInt(seq, 10)}
	if action == "replace" {
		result["replacement_id"] = body.ReplacementID
	}
	writeJSONResp(w, http.StatusOK, result)
}
