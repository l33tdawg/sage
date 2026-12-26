package web

import (
	"context"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/l33tdawg/sage/internal/memory"
	"github.com/l33tdawg/sage/internal/store"
)

const citationWindow = 64

type citationIndex interface {
	messageCitationReader
	GetPipeline(context.Context, string) (*store.PipelineMessage, error)
	MessageCitationCandidates(context.Context, string, int) ([]string, error)
}

type citingMemory struct {
	Part   string        `json:"part"`
	Record lineageRecord `json:"record"`
}

// Neither a local claim nor a message participant grants access to a
// memory. Require the same operator gate and exact projection as lineage.
func (h *DashboardHandler) handlePipelineCitations(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	failed := func() { writeError(w, http.StatusServiceUnavailable, "Cannot check citations") }
	reader, ok := h.store.(citationIndex)
	if !ok || h.LineageChainID == "" || h.BadgerStore == nil || !h.appV23IsActive() || h.AppV30ActiveFn == nil || !h.AppV30ActiveFn() {
		failed()
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	id := chi.URLParam(r, "id")
	visible := h.pipelineVisibility()
	m, err := reader.GetPipeline(ctx, id)
	if err != nil || m == nil || m.PipeID != id || m.FromAgent == "" || m.ToAgent == "" || m.FromAgent == m.ToAgent || m.SourceChainID != "" || m.SourcePipeID != "" || m.DestinationChainID != "" || !visible(m.FromAgent, m.ToAgent) {
		writeError(w, http.StatusNotFound, "Message unavailable")
		return
	}
	ids, err := reader.MessageCitationCandidates(ctx, id, citationWindow)
	if err != nil {
		failed()
		return
	}
	var records []*memory.MemoryRecord
	parts := make(map[string]string)
	for _, key := range ids {
		rec, readErr := h.lineageMemory(ctx, key)
		if readErr != nil {
			failed()
			return
		}
		if rec == nil {
			continue
		}
		link, citationErr := reader.ReadMessageCitation(ctx, key, rec.SubmittingAgent, rec.ContentHash, visible)
		if citationErr != nil || link == nil || link.MessageID != id {
			continue
		}
		// Compare the particular part to the same snapshot the operator sees.
		if link.Part == "request" {
			if link.From != m.FromAgent || link.To != m.ToAgent || !link.SentAt.Equal(m.CreatedAt) || link.Text != m.Payload {
				continue
			}
		} else if link.Part != "reply" || link.From != m.ToAgent || link.To != m.FromAgent || m.CompletedAt == nil || !link.SentAt.Equal(*m.CompletedAt) || link.Text != m.Result {
			continue
		}
		records = append(records, rec)
		parts[key] = link.Part
	}
	// Use one ledger snapshot for the entire visible set, including taint.
	checks, err := h.BadgerStore.ClassifyMemoryProjections(records)
	if err != nil || len(checks) != len(records) {
		failed()
		return
	}
	items := []citingMemory{}
	for i, check := range checks {
		if check.Err != nil || check.Disposition != store.MemoryProjectionExact {
			continue
		}
		rec := records[i]
		items = append(items, citingMemory{parts[rec.MemoryID], makeLineageRecord(rec, rec.SubmittingAgent, false)})
	}
	if ctx.Err() != nil {
		failed()
		return
	}
	// Return only the fields needed to pin the already visible message.
	// No count or pagination signal derived from withheld candidates.
	writeJSONResp(w, http.StatusOK, map[string]any{
		"chain_id": h.LineageChainID, "items": items, "window": citationWindow,
		"pipe_id": id, "from_agent": m.FromAgent, "to_agent": m.ToAgent, "created_at": m.CreatedAt,
		"completed_at": m.CompletedAt, "payload": m.Payload, "result": m.Result, "status": m.Status,
	})
}
