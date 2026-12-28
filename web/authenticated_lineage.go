package web

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/l33tdawg/sage/internal/abci"
	"github.com/l33tdawg/sage/internal/authzdenial"
	"github.com/l33tdawg/sage/internal/federation"
	"github.com/l33tdawg/sage/internal/memory"
	"github.com/l33tdawg/sage/internal/store"
	"github.com/l33tdawg/sage/internal/tx"
)

// Reverse fan-out is unbounded. Never expose a raw cursor or count: either
// would reveal the existence of records withheld from this view.
const lineageChildWindow = 32

// Repeat the anchor checks at submission. A stale graph or earlier lineage
// response is not enough to authorize a challenge against the current record.
func (h *DashboardHandler) matchesForgetReview(r *http.Request, id string) bool {
	var reviewed struct {
		Chain    string             `json:"chain_id"`
		Hash     string             `json:"content_hash"`
		Terminal *memory.TaskStatus `json:"terminal_status"`
	}
	if h.LineageChainID == "" || h.BadgerStore == nil || h.AppV30ActiveFn == nil || !h.AppV30ActiveFn() ||
		json.NewDecoder(http.MaxBytesReader(nil, r.Body, 4096)).Decode(&reviewed) != nil ||
		reviewed.Chain != h.LineageChainID {
		return false
	}
	m, err := h.store.GetMemory(r.Context(), id)
	if err != nil || m == nil || m.MemoryID != id || m.Status != memory.StatusCommitted ||
		isCerebrumInternalMemoryDomain(m.DomainTag) || len(m.ContentHash) != 32 || reviewed.Hash != hex.EncodeToString(m.ContentHash) {
		return false
	}
	if status := reviewed.Terminal; status != nil && (m.MemoryType != memory.TypeTask ||
		(*status != memory.TaskStatusDone && *status != memory.TaskStatusDropped) || m.TaskStatus != *status) {
		return false
	}
	disposition, err := h.classifyAppV23DashboardRecord(m)
	return err == nil && disposition == store.MemoryProjectionExact
}

type lineageRecord struct {
	ID        string    `json:"id"`
	Hash      string    `json:"content_hash"`
	Domain    string    `json:"domain"`
	Author    string    `json:"author"`
	Status    string    `json:"status"`
	Content   string    `json:"content"`
	CreatedAt time.Time `json:"created_at"`
}
type messageCitationReader interface {
	ReadMessageCitation(context.Context, string, string, []byte, func(string, string) bool) (*store.MessageCitation, error)
}

type lineageOriginReader interface {
	GetSyncOriginByLocalMemoryID(context.Context, string) (*store.SyncOrigin, error)
	IsSyncedCopy(context.Context, string) (bool, error)
}

type lineageOrigin struct {
	TaskCopy    bool   `json:"task_copy,omitempty"`
	Chain       string `json:"chain_id,omitempty"`
	ID          string `json:"memory_id,omitempty"`
	Unavailable bool   `json:"unavailable,omitempty"`
}

// A pending admission or an unreadable ledger cannot establish native origin.
// Never forward the remote signer, transport metadata or an unbound identifier.
func copyOrigin(ctx context.Context, reader lineageOriginReader, chain string, anchor lineageRecord, localType memory.MemoryType) *lineageOrigin {
	origin, err := reader.GetSyncOriginByLocalMemoryID(ctx, anchor.ID)
	if errors.Is(err, sql.ErrNoRows) {
		if copied, checkErr := reader.IsSyncedCopy(ctx, anchor.ID); checkErr == nil && !copied {
			return nil
		}
	}
	if err != nil || !federation.MatchesSyncOrigin(origin, anchor.ID, anchor.Domain, anchor.Hash) || origin.OriginChainID == chain {
		return &lineageOrigin{Unavailable: true}
	}
	// The admission records the wire type, not the current remote board state.
	return &lineageOrigin{Chain: origin.OriginChainID, ID: origin.OriginMemoryID,
		TaskCopy: localType == memory.TypeFact && origin.MemoryType == string(memory.TypeTask),
	}
}

type lineageView struct {
	LocalTask       bool                   `json:"local_task,omitempty"`
	CopyOrigin      *lineageOrigin         `json:"copy_origin,omitempty"`
	MessageCitation *store.MessageCitation `json:"message_citation,omitempty"`
	ChainID         string                 `json:"chain_id"`
	Record          lineageRecord          `json:"record"`
	Sources         []lineageRecord        `json:"sources"`
	Derivatives     []lineageRecord        `json:"derivatives"`
	Signers         []string               `json:"signers"`
	ChildWindow     int                    `json:"child_window"`
}

func makeLineageRecord(m *memory.MemoryRecord, author string, full bool) lineageRecord {
	content := m.Content
	if !full && len(content) > 240 {
		runes := []rune(content)
		if len(runes) > 240 {
			content = string(runes[:240]) + "…"
		}
	}
	return lineageRecord{ID: m.MemoryID, Hash: hex.EncodeToString(m.ContentHash), Domain: m.DomainTag, Author: author, Status: string(m.Status), Content: content, CreatedAt: m.CreatedAt}
}

func (h *DashboardHandler) handleMemoryLineage(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	chain, b := h.LineageChainID, h.BadgerStore
	if chain == "" || b == nil || !h.appV23IsActive() || h.AppV30ActiveFn == nil {
		writeError(w, http.StatusServiceUnavailable, "Source trail unavailable")
		return
	}
	if !h.AppV30ActiveFn() {
		// Distinguish pre-activation from a failed verification. Only the
		// former supports the explorer's original visible-text search.
		w.Header().Set("Sage-Lineage", "inactive")
		writeError(w, http.StatusServiceUnavailable, "Source trail unavailable")
		return
	}
	unavailable := func() { writeError(w, http.StatusNotFound, "Record unavailable") }
	failed := func() { writeError(w, http.StatusServiceUnavailable, "Cannot verify source trail") }
	ctx := r.Context()
	id := chi.URLParam(r, "id")
	anchor, err := h.lineageMemory(ctx, id)
	if err != nil {
		failed()
		return
	}
	if anchor == nil || h.validateAppV23DashboardRecord(anchor) != nil {
		unavailable()
		return
	}
	self := tx.ParentRef{SourceChainID: chain, MemoryID: id}
	copy(self.ContentHash[:], anchor.ContentHash)
	key, err := tx.ParentRefIDHex(self)
	if err != nil {
		failed()
		return
	}
	parents, err := b.GetMemoryLineage(id)
	if err != nil || len(parents) > tx.MaxDerivedFromParents {
		failed()
		return
	}
	children, err := b.ListLineageChildren(key, "", lineageChildWindow)
	if err != nil {
		failed()
		return
	}
	records := []*memory.MemoryRecord{anchor}
	for _, ref := range parents {
		if ref.SourceChainID != chain || ref.MemoryID == id {
			continue
		}
		m, parentErr := h.lineageMemory(ctx, ref.MemoryID)
		if parentErr != nil {
			failed()
			return
		}
		if m != nil && bytes.Equal(m.ContentHash, ref.ContentHash[:]) {
			records = append(records, m)
		}
	}
	firstChild := len(records)
	for _, child := range children {
		if child == id {
			continue
		}
		// Reverse rows are lookup hints. Confirm the complete immutable tuple in
		// the child's forward assertion before showing a relationship.
		refs, refsErr := b.GetMemoryLineage(child)
		if refsErr != nil {
			failed()
			return
		}
		for _, ref := range refs {
			if ref != self {
				continue
			}
			m, childErr := h.lineageMemory(ctx, child)
			if childErr != nil {
				failed()
				return
			}
			if m != nil {
				records = append(records, m)
			}
			break
		}
	}

	signers, _, err := b.GetAppV30Provenance(id)
	if err != nil {
		failed()
		return
	}
	// Recheck the anchor and every candidate together, including the actual
	// content bytes, author, domain, lifecycle and current taint disposition.
	checks, err := b.ClassifyMemoryProjections(records)
	if err != nil {
		failed()
		return
	}
	// A failed identity lookup must never attribute a submission to Root.
	root, err := b.GetAppV23Root()
	if err != nil || root == nil {
		failed()
		return
	}
	identity := func(id string) (string, error) {
		wasRoot, err := b.IsAppV23RootCredential(id)
		if wasRoot || id == root.CredentialID || id == root.PrincipalID {
			return "CEREBRUM Root", err
		}
		return id, err
	}
	view := lineageView{ChainID: chain, Sources: []lineageRecord{}, Derivatives: []lineageRecord{}, Signers: []string{}, ChildWindow: lineageChildWindow}
	for i, c := range checks {
		if c.Err != nil || c.Disposition != store.MemoryProjectionExact {
			if i == 0 {
				unavailable()
				return
			}
			continue
		}
		author, err := identity(records[i].SubmittingAgent)
		if err != nil {
			failed()
			return
		}
		item := makeLineageRecord(records[i], author, i == 0)
		switch {
		case i == 0:
			view.Record = item
		case i < firstChild:
			view.Sources = append(view.Sources, item)
		default:
			view.Derivatives = append(view.Derivatives, item)
		}
	}
	for _, s := range signers {
		if !s.Exact {
			continue
		}
		label, err := identity(s.PrincipalID)
		if err != nil {
			failed()
			return
		}
		if s.RootGeneration != 0 {
			label = "CEREBRUM Root"
		}
		view.Signers = append(view.Signers, label)
	}
	if reader, ok := h.store.(lineageOriginReader); ok {
		view.CopyOrigin = copyOrigin(ctx, reader, chain, view.Record, anchor.MemoryType)
		// Offer ownership only for a verified native task. The ownership
		// endpoint independently checks access and the current card.
		view.LocalTask = view.CopyOrigin == nil && anchor.MemoryType == memory.TypeTask && anchor.Status == memory.StatusCommitted
	}
	// Both this route and message history require the operator gate. Never
	// use a reference to bypass the current history visibility rules.
	if reader, ok := h.store.(messageCitationReader); ok {
		if c, err := reader.ReadMessageCitation(r.Context(), id, anchor.SubmittingAgent, anchor.ContentHash, h.pipelineVisibility()); err == nil && c != nil {
			if r.URL.Query().Get("message") != "1" {
				c.Text = ""
			}
			view.MessageCitation = c
		}
	}
	writeJSONResp(w, http.StatusOK, view)
}

func (h *DashboardHandler) lineageMemory(ctx context.Context, id string) (*memory.MemoryRecord, error) {
	m, err := h.store.GetMemory(ctx, id)
	if errors.Is(err, store.ErrMemoryNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if m == nil || m.MemoryID != id || isCerebrumInternalMemoryDomain(m.DomainTag) || (m.Status != memory.StatusCommitted && m.Status != memory.StatusChallenged) {
		return nil, nil
	}
	return m, nil
}

func topicChangePreview(reader *store.BadgerStore, agent, topic string, verb store.AppV23DomainVerb, at time.Time) string {
	allowed, code, err := abci.PreviewTopicChange(reader, agent, topic, verb, at)
	if err != nil {
		return "unavailable"
	}
	if allowed {
		return "allowed"
	}
	if _, ok := authzdenial.Definition(code); !ok {
		return "unavailable"
	}
	return string(code)
}

// Only the operator can ask about another agent. Return no body, directory
// fields or grants, and never treat an unavailable policy as a denial.
func (h *DashboardHandler) handleMemoryReadPreview(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	var req struct {
		Agent string `json:"agent_id"`
		Chain string `json:"chain_id"`
		Hash  string `json:"content_hash"`
	}
	if decodeAppV23AccessJSON(w, r, &req) != nil || req.Agent == "" || len(req.Agent) > 256 || req.Chain == "" || len(req.Hash) != 64 {
		writeError(w, http.StatusBadRequest, "Invalid read preview")
		return
	}
	if h.LineageChainID == "" || h.BadgerStore == nil || !h.appV23IsActive() || h.AppV30ActiveFn == nil || !h.AppV30ActiveFn() {
		writeError(w, http.StatusServiceUnavailable, "Read preview unavailable")
		return
	}
	id := chi.URLParam(r, "id")
	record, err := h.lineageMemory(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "Read preview unavailable")
		return
	}
	if req.Chain != h.LineageChainID || record == nil || record.Status != memory.StatusCommitted ||
		req.Hash != hex.EncodeToString(record.ContentHash) || h.validateAppV23DashboardRecord(record) != nil {
		writeError(w, http.StatusNotFound, "Record unavailable")
		return
	}
	at := time.Now().UTC()
	// Read both labels inside the decision snapshot, including on denial.
	// The agent directory and the dashboard record can lag current policy.
	var classification, clearance uint8
	var topic, write, modify string
	_, disposition, allowed, err := h.BadgerStore.ClassifyMemoryProjectionForRead(record, nil,
		func(reader *store.BadgerStore, canonical *store.MemoryDisclosureState) (bool, error) {
			if !currentLocalAgent(reader, req.Agent) {
				return false, errors.New("agent unavailable")
			}
			enrollment, enrollErr := reader.GetAppV23Enrollment(req.Agent)
			if enrollErr != nil || enrollment == nil || canonical.Classification > uint8(store.ClearanceTopSecret) {
				return false, errors.New("access levels unavailable")
			}
			classification, clearance = canonical.Classification, enrollment.Clearance
			read, policyErr := localRecordReadPolicy(reader, canonical, record, req.Agent, at)
			if policyErr != nil {
				return false, policyErr
			}
			topic = record.DomainTag
			if canonical.DomainRecorded {
				topic = canonical.Domain
			}
			write = topicChangePreview(reader, req.Agent, topic, store.AppV23VerbWrite, at)
			modify = topicChangePreview(reader, req.Agent, topic, store.AppV23VerbModify, at)
			return read, nil
		})
	if err != nil || disposition != store.MemoryProjectionExact {
		writeError(w, http.StatusServiceUnavailable, "Read preview unavailable")
		return
	}
	writeJSONResp(w, http.StatusOK, map[string]any{
		"chain_id": req.Chain, "memory_id": id, "content_hash": req.Hash, "agent_id": req.Agent,
		"allowed": allowed, "checked_at": at,
		"classification": classification, "clearance": clearance,
		"topic_access": map[string]string{"topic": topic, "write": write, "modify": modify},
	})
}
