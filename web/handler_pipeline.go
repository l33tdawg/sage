package web

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/l33tdawg/sage/internal/memory"
	"github.com/l33tdawg/sage/internal/store"
)

type noteRecipient struct {
	ID       string `json:"agent_id"`
	Name     string `json:"name"`
	Provider string `json:"provider"`
}

// Return only display and addressing fields. The network management projection
// includes setup metadata that a note composer has no reason to load.
func (h *DashboardHandler) noteRecipients(ctx context.Context) ([]noteRecipient, error) {
	out := []noteRecipient{}
	if h.appV23IsActive() {
		if h.BadgerStore == nil {
			return nil, errors.New("missing registration store")
		}
		root, err := h.BadgerStore.GetAppV23Root()
		if err != nil || root == nil {
			return nil, errors.New("registration unavailable")
		}
		agents, err := listCurrentConnectomeAgents(h.BadgerStore)
		if err != nil {
			return nil, err
		}
		for _, a := range agents {
			out = append(out, noteRecipient{a.AgentID, a.Name, a.Provider})
		}
		return out, nil
	}
	directory, ok := h.store.(store.AgentStore)
	if !ok {
		return nil, errors.New("directory unavailable")
	}
	agents, err := directory.ListAgents(ctx)
	if err != nil {
		return nil, err
	}
	for _, a := range agents {
		if a != nil && a.Status == "active" && a.RemovedAt == nil {
			out = append(out, noteRecipient{a.AgentID, a.Name, a.Provider})
		}
	}
	return out, nil
}

func (h *DashboardHandler) handleNoteRecipients(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	agents, err := h.noteRecipients(r.Context())
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "Local agents unavailable")
		return
	}
	writeJSONResp(w, http.StatusOK, map[string]any{"agents": agents})
}

// handlePipelineSend lets a HUMAN operator send a note/instruction to a specific
// agent through the pipe bus. The agent-side POST /v1/pipe/send stamps the sender
// from a bearer token, so there was no human path at all. Session-authed; the note
// is stamped from a friendly "operator" origin so it renders cleanly in the
// agent's inbox (sage_inbox / sage_turn); legacy short origins are formatted
// through the same bounded agent-ID path as ordinary pipeline senders.
func (h *DashboardHandler) handlePipelineSend(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ToAgent  string         `json:"to_agent"`
		Intent   string         `json:"intent"`
		Payload  string         `json:"payload"`
		TTLMin   int            `json:"ttl_minutes"`
		Reviewed *noteRecipient `json:"reviewed_recipient"`
	}
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	req.ToAgent = strings.TrimSpace(req.ToAgent)
	if req.ToAgent == "" {
		writeError(w, http.StatusBadRequest, "to_agent is required")
		return
	}
	if h.appV23IsRootIdentity(req.ToAgent) {
		writeAppV23AccessError(w, http.StatusForbidden, "root_agent_surface_forbidden",
			"CEREBRUM Root is not an agent and cannot receive pipeline messages.")
		return
	}
	if req.Payload == "" {
		writeError(w, http.StatusBadRequest, "payload (the note) is required")
		return
	}
	if req.Reviewed != nil {
		agents, err := h.noteRecipients(r.Context())
		if err != nil {
			writeError(w, http.StatusServiceUnavailable, "Local agents unavailable")
			return
		}
		if req.Reviewed.ID != req.ToAgent || !slices.Contains(agents, *req.Reviewed) {
			writeError(w, http.StatusConflict, "Recipient changed. Review the current local agents.")
			return
		}
	}
	// Size cap (E8c) — fast-fail before the store; the store re-checks.
	if len(req.Payload) > store.MaxPipeContentBytes {
		writeError(w, http.StatusRequestEntityTooLarge, "payload exceeds the maximum size")
		return
	}
	if req.Intent == "" {
		req.Intent = "note"
	}
	ttl := req.TTLMin
	if ttl <= 0 {
		ttl = 1440 // 24h default
	}
	if ttl > 1440 {
		ttl = 1440 // match the agent send path; bound pipe lifetime so a huge TTL can't outlive GC
	}
	pipeStore, ok := h.store.(store.PipelineStore)
	if !ok {
		writeError(w, http.StatusInternalServerError, "pipeline not available on this store")
		return
	}
	now := time.Now().UTC()
	msg := &store.PipelineMessage{
		PipeID:       "pipe-" + uuid.New().String(),
		FromAgent:    "operator",
		FromProvider: "operator",
		ToAgent:      req.ToAgent,
		Intent:       req.Intent,
		Payload:      req.Payload,
		Status:       "pending",
		CreatedAt:    now,
		ExpiresAt:    now.Add(time.Duration(ttl) * time.Minute),
	}
	if err := pipeStore.InsertPipeline(r.Context(), msg); err != nil {
		switch {
		case errors.Is(err, store.ErrPipePayloadTooLarge), errors.Is(err, store.ErrPipeIntentTooLarge):
			writeError(w, http.StatusRequestEntityTooLarge, err.Error())
		case errors.Is(err, store.ErrPipeQuotaPerAgent), errors.Is(err, store.ErrMessageQuotaPerAgent), errors.Is(err, store.ErrPipeQuotaGlobal):
			writeError(w, http.StatusTooManyRequests, err.Error())
		default:
			writeError(w, http.StatusInternalServerError, err.Error())
		}
		return
	}
	if h.SSE != nil {
		h.SSE.Broadcast(SSEEvent{Type: EventPipelineSend})
	}
	writeJSONResp(w, http.StatusCreated, map[string]any{"pipe_id": msg.PipeID, "to_agent": req.ToAgent, "status": "pending"})
}

// pipelineItemView is the enriched view of a pipeline message for the dashboard.
type pipelineItemView struct {
	store.PipelineMessage
	FromName string `json:"from_name,omitempty"`
	ToName   string `json:"to_name,omitempty"`
}

// The retained message, never a caller-supplied memory ID or a text mention,
// selects the journal. Governed nodes normally have only the completion.
func (h *DashboardHandler) handlePipelineCompletion(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	reader, ok := h.store.(store.PipelineStore)
	if !ok {
		writeError(w, http.StatusNotImplemented, "Message history unavailable")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	id := chi.URLParam(r, "id")
	m, err := reader.GetPipeline(ctx, id)
	if err != nil || m == nil || m.PipeID != id || m.Status != "completed" || m.CompletedAt == nil ||
		m.SourceChainID != "" || m.SourcePipeID != "" || m.DestinationChainID != "" ||
		h.appV23IsRootIdentity(m.FromAgent) || h.appV23IsRootIdentity(m.ToAgent) || h.appV23IsRootIdentity(m.ClaimedBy) {
		writeError(w, http.StatusNotFound, "Local completion unavailable")
		return
	}
	view := map[string]any{
		"pipe_id": id, "from_agent": m.FromAgent, "to_agent": m.ToAgent, "to_provider": m.ToProvider,
		"created_at": m.CreatedAt, "claimed_at": m.ClaimedAt, "claimed_by": m.ClaimedBy,
		"completed_at": m.CompletedAt, "completion_kind": m.CompletionKind,
	}
	if m.JournalID != "" && m.CompletionKind != "closed_without_reply" {
		j, err := h.store.GetMemory(ctx, m.JournalID)
		if err == nil && j != nil && j.MemoryID == m.JournalID && j.SubmittingAgent == "sage-system" &&
			j.MemoryType == memory.TypeObservation && j.DomainTag == "agent-pipeline" &&
			j.Status == memory.StatusCommitted && !isCerebrumInternalMemoryDomain(j.DomainTag) &&
			h.validateAppV23DashboardRecord(j) == nil {
			hash := sha256.Sum256([]byte(j.Content))
			if bytes.Equal(hash[:], j.ContentHash) {
				view["journal"] = makeLineageRecord(j, j.SubmittingAgent, true)
			}
		}
	}
	writeJSONDash(w, http.StatusOK, view)
}

// Restrict counts and pages alike. Cache identity checks for this read only.
func (h *DashboardHandler) pipelineVisibility() func(string, string) bool {
	checked := make(map[string]bool)
	visible := func(id string) bool {
		if ok, seen := checked[id]; seen {
			return ok
		}
		checked[id] = !h.appV23IsRootIdentity(id)
		return checked[id]
	}
	return func(from, to string) bool { return visible(from) && visible(to) }
}

// handlePipelineList returns recent pipeline messages for the dashboard.
func (h *DashboardHandler) handlePipelineList(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	q := r.URL.Query()
	timed := q.Has("sent_from") || q.Has("sent_before")
	activity := q.Has("activity_id") || q.Has("activity_flow") || q.Has("activity_kind")
	scoped := activity || timed || q.Has("agent_id") || q.Has("direction") || q.Has("peer_id") || q.Has("remote_chain_id")
	if q.Has("history") || q.Has("cursor") || scoped {
		status := q.Get("status")
		if q.Get("history") != "1" || (q.Has("status") && (len(q["status"]) != 1 ||
			!slices.Contains([]string{"pending", "claimed", "completed", "expired", "failed"}, status))) {
			writeError(w, http.StatusBadRequest, "Invalid history request")
			return
		}
		pager, ok := h.store.(store.PipelineHistoryReader)
		if !ok {
			writeError(w, http.StatusNotImplemented, "Message history unavailable")
			return
		}
		limit, err := strconv.Atoi(q.Get("limit"))
		if err != nil || limit < 1 || limit > 100 {
			writeError(w, http.StatusBadRequest, "History limit must be between 1 and 100")
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
		defer cancel()
		response := map[string]any{}
		var participant *store.PipelineParticipant
		if status != "" {
			response["status"] = status
		}
		if scoped {
			p := store.PipelineParticipant{AgentID: q.Get("agent_id"), Direction: q.Get("direction"), PeerID: q.Get("peer_id"), RemoteChainID: q.Get("remote_chain_id")}
			if activity {
				if len(q["activity_id"]) != 1 || len(q["activity_flow"]) != 1 || len(q["activity_kind"]) != 1 || q.Get("activity_id") == "" {
					writeError(w, http.StatusBadRequest, "Invalid activity link")
					return
				}
				p.ActivityID, p.ActivityFlow, p.ActivityKind = q.Get("activity_id"), q.Get("activity_flow"), q.Get("activity_kind")
			}
			if timed {
				p.SentFrom, p.SentBefore = q.Get("sent_from"), q.Get("sent_before")
				if len(q["sent_from"]) != 1 || len(q["sent_before"]) != 1 || p.SentFrom == "" || p.SentBefore == "" {
					writeError(w, http.StatusBadRequest, "Invalid message history period")
					return
				}
			}
			if len(q["agent_id"]) != 1 || len(q["direction"]) != 1 || !p.Valid() ||
				(q.Has("peer_id") && (len(q["peer_id"]) != 1 || (p.Direction != "conversation" && p.Direction != "network"))) ||
				(q.Has("remote_chain_id") && (len(q["remote_chain_id"]) != 1 || p.Direction != "network")) {
				writeError(w, http.StatusBadRequest, "Invalid agent history request")
				return
			}
			if h.BadgerStore == nil {
				writeError(w, http.StatusServiceUnavailable, "Agent registry unavailable")
				return
			}
			agents, readErr := listCurrentConnectomeAgents(h.BadgerStore)
			if readErr != nil {
				writeError(w, http.StatusServiceUnavailable, "Agent registry unavailable")
				return
			}
			allowed, all := h.resolveAgentRBAC(r)
			available := func(id string) bool {
				return (all || slices.Contains(allowed, id)) &&
					slices.ContainsFunc(agents, func(a store.OnChainAgent) bool { return a.AgentID == id })
			}
			if !available(p.AgentID) || (p.Direction == "conversation" && !available(p.PeerID)) {
				writeError(w, http.StatusNotFound, "Agent unavailable")
				return
			}
			participant = &p
			response["participant"] = p
		}
		items, next, err := pager.ReadPipelineHistory(ctx, limit, q.Get("cursor"), h.pipelineVisibility(), participant, status)
		if errors.Is(err, store.ErrPipelineHistoryCursor) {
			writeError(w, http.StatusBadRequest, "Invalid history cursor")
			return
		}
		if err != nil {
			writeError(w, http.StatusServiceUnavailable, "Message history unavailable")
			return
		}
		response["has_more"], response["next_cursor"] = next != "", next
		h.writePipelineList(w, r, items, response)
		return
	}
	pipeStore, ok := h.store.(store.PipelineStore)
	if !ok {
		writeJSONDash(w, http.StatusOK, map[string]any{
			"items": []any{},
			"count": 0,
		})
		return
	}

	status := r.URL.Query().Get("status")
	limit := 50
	if l := r.URL.Query().Get("limit"); l != "" {
		if n, err := strconv.Atoi(l); err == nil && n > 0 && n <= 200 {
			limit = n
		}
	}

	items, err := pipeStore.ListPipelines(r.Context(), status, limit)
	if err != nil {
		writeJSONDash(w, http.StatusInternalServerError, map[string]any{
			"error": err.Error(),
		})
		return
	}
	if items == nil {
		items = []*store.PipelineMessage{}
	}
	if h.appV23IsActive() {
		filtered := make([]*store.PipelineMessage, 0, len(items))
		for _, item := range items {
			if item == nil ||
				h.appV23IsRootIdentity(item.FromAgent) ||
				h.appV23IsRootIdentity(item.ToAgent) {
				continue
			}
			filtered = append(filtered, item)
		}
		items = filtered
	}

	h.writePipelineList(w, r, items, map[string]any{})
}

func (h *DashboardHandler) writePipelineList(w http.ResponseWriter, r *http.Request, items []*store.PipelineMessage, response map[string]any) {
	// Enrich with agent names
	agentNames := h.buildAgentNameMap(r.Context(), items)
	views := make([]pipelineItemView, len(items))
	for i, item := range items {
		views[i] = pipelineItemView{PipelineMessage: *item}
		if name, ok := agentNames[item.FromAgent]; ok && item.SourceChainID == "" && item.SourcePipeID == "" {
			views[i].FromName = name
		}
		if name, ok := agentNames[item.ToAgent]; ok && item.DestinationChainID == "" {
			views[i].ToName = name
		}
	}

	response["items"] = views
	response["count"] = len(views)
	writeJSONDash(w, http.StatusOK, response)
}

// buildAgentNameMap collects unique agent IDs from pipeline items and resolves them to names.
func (h *DashboardHandler) buildAgentNameMap(ctx context.Context, items []*store.PipelineMessage) map[string]string {
	names := make(map[string]string)
	agentStore, ok := h.store.(store.AgentStore)
	if !ok {
		return names
	}

	// Collect unique agent IDs
	seen := make(map[string]bool)
	for _, item := range items {
		if item.SourceChainID == "" && item.SourcePipeID == "" && item.FromAgent != "" && !h.appV23IsRootIdentity(item.FromAgent) && !seen[item.FromAgent] {
			seen[item.FromAgent] = true
		}
		if item.DestinationChainID == "" && item.ToAgent != "" && !h.appV23IsRootIdentity(item.ToAgent) && !seen[item.ToAgent] {
			seen[item.ToAgent] = true
		}
	}

	// Resolve each
	for id := range seen {
		if agent, err := agentStore.GetAgent(ctx, id); err == nil && agent.Name != "" {
			names[id] = agent.Name
		}
	}
	return names
}

// handlePipelineStats returns pipeline status counts for the dashboard.
func (h *DashboardHandler) handlePipelineStats(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	reader, ok := h.store.(store.PipelineHistoryReader)
	if !ok {
		writeError(w, http.StatusNotImplemented, "Message totals unavailable")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	stats, err := reader.VisiblePipelineStats(ctx, h.pipelineVisibility())
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "Message totals unavailable")
		return
	}

	total := 0
	for _, v := range stats {
		total += v
	}

	writeJSONDash(w, http.StatusOK, map[string]any{
		"scope": "visible_history",
		"stats": stats,
		"total": total,
	})
}

// writeJSONDash writes a JSON response (dashboard-specific to avoid name collision).
func writeJSONDash(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
