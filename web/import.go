package web

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/l33tdawg/sage/internal/memory"
	"github.com/l33tdawg/sage/internal/store"
	"github.com/l33tdawg/sage/internal/tx"
)

const (
	importPreviewTTL = 10 * time.Minute
	maxImportSize    = 100 << 20 // 100 MB
	maxMemoryContent = 2000
	importAgent      = "import-agent"
)

// importResult is the JSON response for an import operation.
type importResult struct {
	TaskRestores []taskRestore  `json:"task_restores,omitempty"`
	Outcomes     importOutcomes `json:"outcomes"`
	ProgressID   string         `json:"progress_id,omitempty"`
	Imported     int            `json:"imported"`
	Skipped      int            `json:"skipped"`
	Errors       []string       `json:"errors"`
	Source       string         `json:"source"`
}

// Import counts are snapshots at submission time. A committed transaction
// can still leave a proposed memory awaiting a vote. Rejected and Unknown
// are subsets of Skipped for compatibility with classic Import.
type importOutcomes struct {
	Local     int `json:"local"`
	Proposed  int `json:"proposed"`
	Committed int `json:"committed"`
	Other     int `json:"other"`
	Rejected  int `json:"rejected"`
	Unknown   int `json:"unknown"`
}

// Backup IDs are file labels, never an authority for looking up a local task.
// Only include the mapping in the confirming operator's response, never SSE.
type taskRestore struct {
	FileID        string `json:"file_id,omitempty"`
	ObservationID string `json:"observation_id"`
	ContentHash   string `json:"content_hash"`
}

var portableTaskID = regexp.MustCompile(`^[a-zA-Z0-9_.:-]{1,128}$`)

type restoreSummary struct {
	Facts               int `json:"facts"`
	Inferences          int `json:"inferences"`
	Observations        int `json:"observations"`
	TasksAsObservations int `json:"tasks_as_observations"`
}

// Use the same conversion for the full-file review and the actual submission.
func portableKind(kind memory.MemoryType) tx.MemoryType {
	switch kind {
	case memory.TypeFact:
		return tx.MemoryTypeFact
	case memory.TypeInference:
		return tx.MemoryTypeInference
	default:
		return tx.MemoryTypeObservation
	}
}

func summarizeRestore(records []*memory.MemoryRecord) restoreSummary {
	var summary restoreSummary
	for _, rec := range records {
		switch portableKind(rec.MemoryType) {
		case tx.MemoryTypeFact:
			summary.Facts++
		case tx.MemoryTypeInference:
			summary.Inferences++
		default:
			summary.Observations++
			if rec.MemoryType == memory.TypeTask {
				summary.TasksAsObservations++
			}
		}
	}
	return summary
}

type importPreview struct {
	Domain  string `json:"domain"`
	Content string `json:"content"`
}

// pendingImport holds parsed records awaiting user confirmation.
type pendingImport struct {
	taskIDs     map[int]string // parsed record index, independent of duplicate content and IDs
	progressID  string
	records     []*memory.MemoryRecord
	source      string
	parseErrors []string
	createdAt   time.Time
}

// parseImportFile reads and parses a multipart file upload, returning records and source.
func parseImportFile(w http.ResponseWriter, r *http.Request, taskIDs map[int]string) ([]*memory.MemoryRecord, string, []string, error) {
	r.Body = http.MaxBytesReader(w, r.Body, maxImportSize)

	// gosec G120 flags ParseMultipartForm with a non-literal limit as
	// "unbounded form parsing". It isn't: the http.MaxBytesReader on
	// the line above caps r.Body at maxImportSize bytes, so the parser
	// can never read past that ceiling regardless of the argument
	// passed here. The argument is the in-memory threshold; the body
	// cap is the absolute ceiling.
	if err := r.ParseMultipartForm(maxImportSize); err != nil { //nolint:gosec // G120 — body capped by MaxBytesReader above
		return nil, "", nil, fmt.Errorf("failed to parse upload: %w", err)
	}
	defer func() {
		if r.MultipartForm != nil {
			_ = r.MultipartForm.RemoveAll()
		}
	}()

	file, header, err := r.FormFile("file")
	if err != nil {
		return nil, "", nil, fmt.Errorf("missing file field: %w", err)
	}
	defer file.Close()

	data, err := io.ReadAll(file)
	if err != nil {
		return nil, "", nil, fmt.Errorf("failed to read file: %w", err)
	}

	var records []*memory.MemoryRecord
	var source string
	var parseErrors []string

	filename := strings.ToLower(header.Filename)

	if strings.HasSuffix(filename, ".zip") {
		records, parseErrors, err = parseChatGPTZip(data)
		source = "chatgpt"
	} else if strings.HasSuffix(filename, ".jsonl") {
		records, source, parseErrors, err = parseJSONLWithTasks(data, taskIDs)
	} else if strings.HasSuffix(filename, ".md") || strings.HasSuffix(filename, ".txt") {
		records, parseErrors = parseMarkdownImport(string(data))
		if strings.HasSuffix(filename, ".md") {
			source = "markdown"
		} else {
			source = "plaintext"
		}
	} else {
		records, source, parseErrors, err = detectAndParseJSON(data)
	}

	return records, source, parseErrors, err
}

// handleImportPreview parses the uploaded file and returns a preview of detected memories
// without inserting anything. Returns an import_id that can be used to confirm.
func (h *DashboardHandler) handleImportPreview(w http.ResponseWriter, r *http.Request) {
	taskIDs := make(map[int]string)
	records, source, parseErrors, err := parseImportFile(w, r, taskIDs)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if source == "sage-backup" && len(records) == 0 {
		writeJSONResp(w, http.StatusUnprocessableEntity, map[string]any{
			"error":   "no_restorable_memories",
			"message": "This SAGE backup has no active memories to restore. Memories you chose to forget will stay forgotten. Synchronized copies stay in the file. To recover them, sync again with the original network or restore the full node.",
			"details": parseErrors,
		})
		return
	}

	// Check for unstructured data
	if (source == "markdown" || source == "plaintext") && isUnstructuredDocument(records) {
		writeJSONResp(w, http.StatusUnprocessableEntity, map[string]any{
			"error":      "unstructured_document",
			"message":    "This looks like a raw document rather than structured memories.",
			"suggestion": "Ask your AI agent to read this document and use sage_remember or sage_reflect to store the key takeaways as memories. Raw documents don't make good memories — your agent can extract what matters.",
		})
		return
	}

	// Compare only within the upload. A global hash lookup here would
	// reveal information about memories outside the operator's scope.
	seen := make(map[[sha256.Size]byte]struct{}, len(records))
	for _, rec := range records {
		seen[sha256.Sum256([]byte(rec.Content))] = struct{}{}
	}
	if repeats := len(records) - len(seen); repeats > 0 {
		parseErrors = append(parseErrors, fmt.Sprintf("Repeated content in this file: %d additional record(s). Domains and source details may differ. Each record will be submitted separately.", repeats))
	}

	// Enforce a bounded pending-preview cache (evicting expired entries first)
	// so abandoned uploads cannot grow memory unboundedly.
	const maxPendingImports = 32
	now := time.Now()
	livePending := 0
	h.pendingImports.Range(func(k, v any) bool {
		if p, ok := v.(*pendingImport); ok && now.Sub(p.createdAt) >= importPreviewTTL {
			h.pendingImports.Delete(k)
			return true
		}
		livePending++
		return true
	})
	if livePending >= maxPendingImports {
		writeError(w, http.StatusTooManyRequests, "too many pending import previews; confirm or wait for earlier previews to expire")
		return
	}

	// Generate import ID and cache the parsed records
	importID := uuid.New().String()
	// Progress is broadcast. Never use the one-time confirmation ID there.
	progressID := uuid.New().String()
	h.pendingImports.Store(importID, &pendingImport{
		taskIDs:     taskIDs,
		progressID:  progressID,
		records:     records,
		source:      source,
		parseErrors: parseErrors,
		createdAt:   now,
	})

	// Drop abandoned uploads even if the operator never confirms.
	time.AfterFunc(importPreviewTTL, func() { h.pendingImports.Delete(importID) })

	// Build preview samples (first 10)
	previews := make([]importPreview, 0, min(10, len(records)))
	for i, rec := range records {
		if i >= 10 {
			break
		}
		content := rec.Content
		if len(content) > 120 {
			if sample := []rune(content); len(sample) > 120 {
				content = string(sample[:120]) + "..."
			}
		}
		previews = append(previews, importPreview{
			Domain:  rec.DomainTag,
			Content: content,
		})
	}

	response := map[string]any{
		"import_id":   importID,
		"progress_id": progressID,
		"total":       len(records),
		"source":      source,
		"previews":    previews,
		"errors":      parseErrors,
	}
	if source == "sage-backup" {
		response["restore"] = summarizeRestore(records)
	}
	writeJSONResp(w, http.StatusOK, response)
}

// handleImportConfirm processes a previously previewed import by its import_id.
func (h *DashboardHandler) handleImportConfirm(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ImportID string `json:"import_id"`
	}
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.ImportID == "" {
		writeError(w, http.StatusBadRequest, "import_id is required")
		return
	}

	val, ok := h.pendingImports.LoadAndDelete(req.ImportID)
	if !ok {
		writeError(w, http.StatusNotFound, "import not found or expired — please re-upload")
		return
	}
	pending, _ := val.(*pendingImport)

	// Check expiry (10 min)
	if time.Since(pending.createdAt) > importPreviewTTL {
		writeError(w, http.StatusGone, "import preview expired — please re-upload")
		return
	}

	// Process the cached records through the chain
	h.runImport(w, r, pending)
}

// handleImportUpload accepts a multipart file upload, auto-detects format,
// parses conversations, and inserts them as memories (legacy one-shot endpoint).
func (h *DashboardHandler) handleImportUpload(w http.ResponseWriter, r *http.Request) {
	records, source, parseErrors, err := parseImportFile(w, r, nil)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if source == "sage-backup" && len(records) == 0 {
		writeJSONResp(w, http.StatusUnprocessableEntity, map[string]any{
			"error":   "no_restorable_memories",
			"message": "This SAGE backup has no active memories to restore. Memories you chose to forget will stay forgotten. Synchronized copies stay in the file. To recover them, sync again with the original network or restore the full node.",
			"details": parseErrors,
		})
		return
	}

	if (source == "markdown" || source == "plaintext") && isUnstructuredDocument(records) {
		writeJSONResp(w, http.StatusUnprocessableEntity, map[string]any{
			"error":      "unstructured_document",
			"message":    "This looks like a raw document rather than structured memories.",
			"suggestion": "Ask your AI agent to read this document and use sage_remember or sage_reflect to store the key takeaways as memories. Raw documents don't make good memories — your agent can extract what matters.",
		})
		return
	}

	h.processImportRecords(w, r, records, source, parseErrors)
}

// processImportRecords generates embeddings, broadcasts on-chain, and inserts memories.
// Used by both the legacy one-shot import and the preview/confirm flow.
func (h *DashboardHandler) processImportRecords(w http.ResponseWriter, r *http.Request, records []*memory.MemoryRecord, source string, parseErrors []string) {
	h.runImport(w, r, &pendingImport{records: records, source: source, parseErrors: parseErrors})
}

func (h *DashboardHandler) runImport(w http.ResponseWriter, r *http.Request, pending *pendingImport) {
	records, source, parseErrors := pending.records, pending.source, pending.parseErrors
	var controlActor *appV23ControlActor
	if h.appV23IsActive() {
		var ok bool
		controlActor, ok = h.requireAppV23ControlActor(w, r, true)
		if !ok {
			return
		}
	}
	// Resolve the admin agent to attribute imported memories to.
	targetAgent := importAgent
	if controlActor != nil {
		// Imported memories preserve the exact request credential as authorship
		// provenance. Root's immutable principal remains authorization-only.
		targetAgent = controlActor.ID
	} else if agentStore, ok := h.store.(AgentStoreProvider); ok {
		if agents, listErr := agentStore.ListAgents(r.Context()); listErr == nil {
			for _, a := range agents {
				if a.Role == "admin" && a.Status != "removed" {
					targetAgent = a.AgentID
					break
				}
			}
		}
	}

	total := len(records)
	imported := 0
	var outcomes importOutcomes
	var restored []taskRestore
	skipped := 0
	// Authorization must precede embedding. A remote embedding provider is an
	// external data boundary, so content for a domain the current actor cannot
	// write must never be sent there merely because it appeared in an import.
	importAuthErrors := make([]string, total)
	if controlActor != nil {
		for i, rec := range records {
			if rec.Content == "" {
				continue
			}
			shared, sharedErr := h.BadgerStore.IsAppV23SharedDomain(rec.DomainTag)
			if sharedErr != nil {
				importAuthErrors[i] = fmt.Sprintf("memory %s: target domain policy is unavailable", rec.MemoryID)
				continue
			}
			decision, authErr := h.BadgerStore.AuthorizeAppV23LocalDomain(
				controlActor.ID, rec.DomainTag, store.AppV23VerbWrite, shared,
			)
			if authErr != nil || decision.ExplicitDeny || !decision.Allowed {
				importAuthErrors[i] = fmt.Sprintf("memory %s: current actor cannot write the target domain", rec.MemoryID)
			}
		}
	}
	progress := func(phase string) {
		if h.SSE == nil {
			return
		}
		h.SSE.Broadcast(SSEEvent{Type: EventImport, Data: map[string]any{
			"progress_id": pending.progressID, "phase": phase, "total": total,
			"current": imported + skipped, "imported": imported, "skipped": skipped,
		}})
	}
	progress("processing")

	var importVectors [][]float32
	batchStart := -1
	for i, rec := range records {
		// A disconnected operator may have lost an in-flight response. Finish
		// accounting for that submission, but do not start the next one.
		if r.Context().Err() == nil && h.embedder != nil && (batchStart < 0 || i >= batchStart+len(importVectors)) {
			batchStart = i
			importVectors = embedImportRecordBatch(
				r.Context(), h.embedder, records, importAuthErrors, batchStart,
			)
		}
		if r.Context().Err() != nil {
			skipped += total - i
			parseErrors = append(parseErrors, "Import interrupted. Check the library before retrying.")
			break
		}
		rec.SubmittingAgent = targetAgent
		if rec.Content == "" {
			skipped++
			progress("processing")
			continue
		}
		if importAuthErrors[i] != "" {
			parseErrors = append(parseErrors, importAuthErrors[i])
			skipped++
			progress("processing")
			continue
		}
		// Generate embedding if provider is available
		var embeddingHash []byte
		if h.embedder != nil {
			if emb := importVectors[i-batchStart]; len(emb) > 0 {
				rec.Embedding = emb
				rec.EmbeddingProvider = embeddingProviderStamp(h.embedder, emb)
				eh := sha256.New()
				for _, v := range emb {
					fmt.Fprintf(eh, "%f", v)
				}
				embeddingHash = eh.Sum(nil)
			}
		}

		// Only portable knowledge types belong on the memory import path.
		// A backup cannot create a task with a fresh execution identity.
		kind := portableKind(rec.MemoryType)
		// Broadcast on-chain MemorySubmit through CometBFT consensus.
		// App-v23 imports execute as the exact current Root/Admin request actor,
		// wait for commit, and trust only the consensus-materialized projection.
		if controlActor != nil {
			submitTx := &tx.ParsedTx{
				Type:      tx.TxTypeMemorySubmit,
				Timestamp: time.Now(),
				MemorySubmit: &tx.MemorySubmit{
					MemoryID:        rec.MemoryID,
					ContentHash:     rec.ContentHash,
					EmbeddingHash:   embeddingHash,
					MemoryType:      kind,
					DomainTag:       rec.DomainTag,
					ConfidenceScore: rec.ConfidenceScore,
					Content:         rec.Content,
					Classification:  tx.ClearanceLevel(1), // INTERNAL
				},
			}
			if _, _, _, commitErr := h.signAndBroadcastAppV23Control(submitTx, controlActor); commitErr != nil {
				if signerHeldNotSent(commitErr) {
					// Nothing was signed or sent for this record, and every
					// later record would hit the same held key — each waiting
					// out the full signing budget. Stop the batch honestly
					// instead of reporting per-record "rejections" that never
					// happened; the operator re-runs the import once the
					// earlier submission's fate is proven.
					remaining := len(records) - i
					skipped += remaining
					parseErrors = append(parseErrors, fmt.Sprintf(
						"import stopped at memory %s: not sent — the signing key is waiting for "+
							"confirmation of an earlier submission whose outcome was lost; the remaining "+
							"%d record(s) were not attempted. Check earlier records before retrying.",
						rec.MemoryID, remaining))
					break
				}
				if isIndeterminateCommitError(commitErr) {
					outcomes.Unknown++
					skipped += total - i
					parseErrors = append(parseErrors, fmt.Sprintf("memory %s: submission outcome unknown. Check the library before retrying. Later records not attempted: %d.", rec.MemoryID, total-i-1))
					break
				}
				var refusal *commitRefusal
				if errors.As(commitErr, &refusal) {
					outcomes.Rejected++
					parseErrors = append(parseErrors, fmt.Sprintf("memory %s: consensus rejected the import", rec.MemoryID))
				} else {
					parseErrors = append(parseErrors, fmt.Sprintf("memory %s: submission failed before confirmation", rec.MemoryID))
				}
				skipped++
				progress("processing")
				continue
			}
			committed, readErr := h.store.GetMemory(r.Context(), rec.MemoryID)
			if readErr != nil || committed == nil ||
				committed.SubmittingAgent != controlActor.ID {
				outcomes.Unknown++
				parseErrors = append(parseErrors,
					fmt.Sprintf("memory %s: committed projection could not be confirmed", rec.MemoryID))
				skipped++
				progress("processing")
				continue
			}
			switch committed.Status {
			case memory.StatusProposed:
				outcomes.Proposed++
			case memory.StatusCommitted:
				outcomes.Committed++
			default:
				outcomes.Other++
			}
		} else {
			// Legacy compatibility lane (pre-app-v23 chains only; app-v23 never
			// reaches this fire-and-forget path). Broadcast failures stay
			// fire-and-forget EXCEPT a held signing key, which stops the batch —
			// see below.
			if h.CometBFTRPC != "" && h.SigningKey != nil {
				submitTx := &tx.ParsedTx{
					Type:      tx.TxTypeMemorySubmit,
					Timestamp: rec.CreatedAt,
					MemorySubmit: &tx.MemorySubmit{
						MemoryID: rec.MemoryID, ContentHash: rec.ContentHash,
						EmbeddingHash: embeddingHash, MemoryType: kind,
						DomainTag: rec.DomainTag, ConfidenceScore: rec.ConfidenceScore,
						Content: rec.Content, Classification: tx.ClearanceLevel(1),
					},
				}
				// Leased. An import is the worst case for an unleased nonce: it
				// broadcasts one transaction per record in a tight loop on a
				// single key, which is exactly the descending-arrival burst
				// app-v9 rejects Code 4. The lease makes the emitted order match
				// the allocated order so the whole batch is admitted.
				//
				// The timestamp is the RECORD's creation time and is set here on
				// purpose: the lease only fills a zero timestamp, so historical
				// import timestamps survive.
				signCtx, cancelSign := context.WithTimeout(r.Context(), backgroundSigningBudget())
				syncErr := h.signAndBroadcastSyncContext(signCtx, submitTx, h.SigningKey)
				cancelSign()
				if signerHeldNotSent(syncErr) {
					// Same loud stop as the app-v23 lane above, for the same
					// reason. NOTHING was signed or sent for this record — the
					// key is fenced (or quiesced) — and every later record signs
					// with the same key, so each one would park behind the hold
					// for the FULL signing budget: a 50-record import would
					// crawl for ~100 minutes, count every record "imported"
					// locally with nothing on-chain, and never say why.
					// Discarding this error (which an earlier revision did with
					// `_ =`) is precisely the silent-loss shape the fence's
					// loud-failure contract exists to prevent.
					remaining := len(records) - i
					skipped += remaining
					parseErrors = append(parseErrors, fmt.Sprintf(
						"import stopped at memory %s: not sent — the signing key is waiting for "+
							"confirmation of an earlier submission whose outcome was lost; the remaining "+
							"%d record(s) were not attempted. Check earlier records before retrying.",
						rec.MemoryID, remaining))
					break
				}
				if syncErr != nil {
					parseErrors = append(parseErrors, fmt.Sprintf("memory %s: network submission not confirmed. Check its status before retrying.", rec.MemoryID))
				}
			}
			// The compatibility store must reflect the same knowledge type as the
			// submission. A restored task cannot become a live, assigned board item.
			if source == "sage-backup" {
				if kind == tx.MemoryTypeObservation {
					rec.MemoryType = memory.TypeObservation
				}
				rec.TaskStatus, rec.Assignee, rec.TaskPickedUpBy = "", "", ""
				rec.TaskPickedUpAt, rec.TaskStatusUpdatedAt = nil, nil
			}
			if insertErr := h.store.InsertMemory(r.Context(), rec); insertErr != nil {
				parseErrors = append(parseErrors, fmt.Sprintf("insert %s: %s", rec.MemoryID, insertErr.Error()))
				skipped++
				progress("processing")
				continue
			}
			outcomes.Local++
		}
		if id, ok := pending.taskIDs[i]; ok {
			restored = append(restored, taskRestore{
				FileID: id, ObservationID: rec.MemoryID, ContentHash: fmt.Sprintf("%x", rec.ContentHash),
			})
		}
		imported++

		progress("processing")
	}
	progress("complete")
	writeJSONResp(w, http.StatusOK, importResult{
		Outcomes:     outcomes,
		TaskRestores: restored,
		ProgressID:   pending.progressID,
		Imported:     imported,
		Skipped:      skipped,
		Errors:       parseErrors,
		Source:       source,
	})
}

// ---- ChatGPT parser ----

type chatGPTConversation struct {
	Title       string                 `json:"title"`
	CreateTime  float64                `json:"create_time"`
	Mapping     map[string]chatGPTNode `json:"mapping"`
	CurrentNode string                 `json:"current_node"`
}

type chatGPTNode struct {
	ID       string      `json:"id"`
	Message  *chatGPTMsg `json:"message"`
	Parent   *string     `json:"parent"`
	Children []string    `json:"children"`
}

type chatGPTMsg struct {
	Author     chatGPTAuthor  `json:"author"`
	Content    chatGPTContent `json:"content"`
	CreateTime float64        `json:"create_time"`
}

type chatGPTAuthor struct {
	Role string `json:"role"`
}

type chatGPTContent struct {
	ContentType string        `json:"content_type"`
	Parts       []interface{} `json:"parts"`
}

var chatGPTPart = regexp.MustCompile("(?i)^conversations(?:[-_]?[0-9]+)?[.]json$")

func parseChatGPTZip(data []byte) ([]*memory.MemoryRecord, []string, error) {
	return parseChatGPTZipLimited(data, maxImportSize)
}

func parseChatGPTZipLimited(data []byte, remaining int64) ([]*memory.MemoryRecord, []string, error) {
	zr, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return nil, nil, fmt.Errorf("invalid zip: %w", err)
	}

	// Split exports can include unrelated profile and settings JSON. Only
	// try arbitrary JSON filenames for older archives without a named part.
	named := slices.ContainsFunc(zr.File, func(f *zip.File) bool {
		return !f.FileInfo().IsDir() && chatGPTPart.MatchString(path.Base(f.Name))
	})
	var records []*memory.MemoryRecord
	var notes []string
	tooLarge := fmt.Errorf("uncompressed conversation files exceed the %d MB import limit", maxImportSize>>20)
	for _, f := range zr.File {
		if f.FileInfo().IsDir() || !strings.EqualFold(path.Ext(f.Name), ".json") ||
			(named && !chatGPTPart.MatchString(path.Base(f.Name))) {
			continue
		}
		// Limit actual decompression as well as the advertised size. A broken
		// or oversized part must never yield a confirmable partial import.
		if f.UncompressedSize64 > uint64(remaining) {
			return nil, nil, tooLarge
		}
		rc, err := f.Open()
		if err != nil {
			return nil, nil, fmt.Errorf("open conversation file: %w", err)
		}
		jsonData, err := io.ReadAll(io.LimitReader(rc, remaining+1))
		_ = rc.Close()
		if err != nil {
			return nil, nil, fmt.Errorf("read conversation file: %w", err)
		}
		remaining -= int64(len(jsonData))
		if remaining < 0 {
			return nil, nil, tooLarge
		}
		part, warnings, err := parseChatGPTJSON(jsonData)
		if !named && (err != nil || len(part) == 0) {
			continue
		}
		if err != nil {
			return nil, nil, err
		}
		records = append(records, part...)
		notes = append(notes, warnings...)
	}
	if !named && len(records) == 0 {
		return nil, nil, fmt.Errorf("no conversations.json found in zip")
	}
	return records, notes, nil
}

func parseChatGPTJSON(data []byte) ([]*memory.MemoryRecord, []string, error) {
	var convos []chatGPTConversation
	if err := json.Unmarshal(data, &convos); err != nil {
		return nil, nil, fmt.Errorf("invalid ChatGPT JSON: %w", err)
	}

	if convos == nil {
		return nil, nil, fmt.Errorf("invalid ChatGPT JSON: expected an array of conversations")
	}
	records := make([]*memory.MemoryRecord, 0, len(convos))
	var errors []string

	for i, conv := range convos {
		if conv.Title == "" {
			conv.Title = fmt.Sprintf("Conversation %d", i+1)
		}

		// Walk tree to get linear conversation
		messages := walkChatGPTTree(conv)
		if len(messages) == 0 {
			errors = append(errors, fmt.Sprintf("conversation %q: no messages", conv.Title))
			continue
		}

		content := formatConversation(conv.Title, messages, &errors)
		createdAt := time.Unix(int64(conv.CreateTime), 0)
		if conv.CreateTime == 0 {
			createdAt = time.Now()
		}

		records = append(records, makeRecord(content, "chatgpt-history", 0.85, createdAt))
	}

	return records, errors, nil
}

type conversationTurn struct {
	Role    string
	Content string
}

func walkChatGPTTree(conv chatGPTConversation) []conversationTurn {
	if len(conv.Mapping) == 0 {
		return nil
	}

	// An export with edits or regenerated responses describes the selected
	// conversation by its current node, not by the order of siblings.
	current := conv.CurrentNode
	active := current != ""
	if !active {
		// Preserve legacy exports without a selection or with a missing root.
		var orphan string
		for id, node := range conv.Mapping {
			if node.Parent == nil {
				if current == "" || id < current {
					current = id
				}
			} else if _, ok := conv.Mapping[*node.Parent]; !ok && (orphan == "" || id < orphan) {
				orphan = id
			}
		}
		if current == "" {
			current = orphan
		}
	}
	var turns []conversationTurn
	visited := make(map[string]bool)
	for current != "" {
		node, ok := conv.Mapping[current]
		if !ok || visited[current] {
			// Never switch to a discarded branch for a damaged selection.
			return nil
		}
		visited[current] = true
		if node.Message != nil {
			role := node.Message.Author.Role
			if role == "user" || role == "assistant" {
				text := extractParts(node.Message.Content.Parts)
				if text != "" {
					turns = append(turns, conversationTurn{Role: role, Content: text})
				}
			}
		}

		if active {
			if node.Parent == nil {
				break
			}
			current = *node.Parent
		} else if len(node.Children) > 0 {
			current = node.Children[0]
		} else {
			break
		}
	}
	if active {
		slices.Reverse(turns)
	}
	return turns
}

func extractParts(parts []interface{}) string {
	var texts []string
	for _, p := range parts {
		switch v := p.(type) {
		case string:
			if v != "" {
				texts = append(texts, v)
			}
		case map[string]interface{}:
			// Some parts are objects (e.g., image references) — skip
		}
	}
	return strings.Join(texts, "\n")
}

// A partial UTF-8 sequence is rewritten during JSON transport. Cut only at
// rune boundaries so the displayed bytes still match the record's content hash.
func importPrefix(text string, limit int) string {
	if len(text) <= limit {
		return text
	}
	for limit > 0 && !utf8.RuneStart(text[limit]) {
		limit--
	}
	return text[:limit]
}

func importChatTitle(first string) string {
	if len(first) > 60 {
		return importPrefix(first, 57) + "..."
	}
	return first
}

// Preview samples show at most 120 characters from the first ten records.
// Report loss even if the shortening itself lies outside those samples.
func limitImportContent(content string, omittedTurns bool, notes *[]string) string {
	if omittedTurns || len(content) > maxMemoryContent {
		const note = "Some entries were shortened to fit the 2,000-byte memory limit. Only the shortened text will be imported."
		if len(*notes) == 0 || (*notes)[0] != note {
			*notes = append([]string{note}, (*notes)...)
		}
	}
	return importPrefix(content, maxMemoryContent)
}

func formatConversation(title string, turns []conversationTurn, notes *[]string) string {
	var sb strings.Builder
	sb.WriteString("[" + title + "]\n")

	totalLen := len(title) + 3
	firstFewEnd := 0
	lastFewStart := len(turns)

	// If within limit, include all
	for i, t := range turns {
		line := t.Role + ": " + t.Content + "\n"
		if totalLen+len(line) > maxMemoryContent && i > 2 {
			// Switch to truncation mode: keep first few + last few
			firstFewEnd = i
			// Find how many from end we can fit
			remaining := maxMemoryContent - totalLen - 30 // room for "[...truncated...]"
			lastFewStart = len(turns)
			for j := len(turns) - 1; j > firstFewEnd && remaining > 0; j-- {
				lastLine := turns[j].Role + ": " + turns[j].Content + "\n"
				if remaining-len(lastLine) < 0 {
					break
				}
				remaining -= len(lastLine)
				lastFewStart = j
			}
			break
		}
		totalLen += len(line)
	}

	if firstFewEnd == 0 {
		// All turns fit
		for _, t := range turns {
			sb.WriteString(t.Role + ": " + t.Content + "\n")
		}
	} else {
		for _, t := range turns[:firstFewEnd] {
			sb.WriteString(t.Role + ": " + t.Content + "\n")
		}
		sb.WriteString("[...truncated...]\n")
		for _, t := range turns[lastFewStart:] {
			sb.WriteString(t.Role + ": " + t.Content + "\n")
		}
	}

	return limitImportContent(sb.String(), firstFewEnd != 0, notes)
}

// ---- Gemini parser ----

type geminiEntry struct {
	Header       string           `json:"header"`
	Title        string           `json:"title"`
	Time         string           `json:"time"`
	Products     []string         `json:"products"`
	Subtitles    []geminiSubtitle `json:"subtitles"`
	SafeHtmlItem []geminiSafeHTML `json:"safeHtmlItem"`
}

type geminiSubtitle struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

type geminiSafeHTML struct {
	HTML string `json:"html"`
}

// stripHTMLTags removes HTML tags from a string, preserving text content.
var htmlTagRe = regexp.MustCompile(`<[^>]*>`)

func stripHTMLTags(s string) string {
	clean := htmlTagRe.ReplaceAllString(s, " ")
	// Collapse whitespace
	spaceRe := regexp.MustCompile(`\s+`)
	clean = spaceRe.ReplaceAllString(clean, " ")
	return strings.TrimSpace(clean)
}

func parseGeminiJSON(data []byte) ([]*memory.MemoryRecord, []string, error) {
	var entries []geminiEntry
	if err := json.Unmarshal(data, &entries); err != nil {
		return nil, nil, fmt.Errorf("invalid Gemini JSON: %w", err)
	}

	records := make([]*memory.MemoryRecord, 0, len(entries))
	var errors []string

	for _, e := range entries {
		// Extract user prompt from subtitles
		var userPrompt string
		for _, sub := range e.Subtitles {
			if sub.Value != "" {
				userPrompt = sub.Value
				break
			}
		}

		// Extract response from safeHtmlItem (strip HTML tags)
		var response string
		for _, item := range e.SafeHtmlItem {
			if item.HTML != "" {
				response = stripHTMLTags(item.HTML)
				break
			}
		}

		// Build content: prefer prompt+response pair, fall back to title
		var content string
		if userPrompt != "" && response != "" {
			content = "user: " + userPrompt + "\nassistant: " + response
		} else if userPrompt != "" {
			content = "user: " + userPrompt
		} else if response != "" {
			content = response
		} else if e.Title != "" && e.Title != "Used Gemini Apps" {
			content = e.Title
		} else {
			continue
		}

		createdAt, err := time.Parse(time.RFC3339, e.Time)
		if err != nil {
			createdAt = time.Now()
		}

		content = limitImportContent(content, false, &errors)

		records = append(records, makeRecord(content, "gemini-history", 0.80, createdAt))
	}

	if len(records) == 0 {
		errors = append(errors, "no valid entries found")
	}

	return records, errors, nil
}

// ---- Claude.ai parser ----

type claudeConversation struct {
	UUID         string              `json:"uuid"`
	Name         string              `json:"name"`
	CreatedAt    string              `json:"created_at"`
	UpdatedAt    string              `json:"updated_at"`
	ChatMessages []claudeChatMessage `json:"chat_messages"`
}

type claudeChatMessage struct {
	Sender    string          `json:"sender"`
	Text      string          `json:"text"`
	Content   json.RawMessage `json:"content"`
	CreatedAt string          `json:"created_at"`
}

// extractClaudeMessageText gets the text from a Claude chat message.
// Newer exports (with extended thinking) have empty "text" and use "content" blocks instead.
func extractClaudeMessageText(msg claudeChatMessage) string {
	if msg.Text != "" {
		return msg.Text
	}
	// Try content blocks (Claude thinking/extended format)
	if len(msg.Content) > 0 {
		var blocks []map[string]any
		if json.Unmarshal(msg.Content, &blocks) == nil {
			var parts []string
			for _, block := range blocks {
				blockType, _ := block["type"].(string)
				if blockType == "text" {
					if text, ok := block["text"].(string); ok && text != "" {
						parts = append(parts, text)
					}
				}
				// Skip thinking blocks — internal reasoning, not user-facing
			}
			return strings.Join(parts, "\n")
		}
	}
	return ""
}

func parseClaudeJSON(data []byte) ([]*memory.MemoryRecord, []string, error) {
	var convos []claudeConversation
	if err := json.Unmarshal(data, &convos); err != nil {
		return nil, nil, fmt.Errorf("invalid Claude JSON: %w", err)
	}

	records := make([]*memory.MemoryRecord, 0, len(convos))
	var errors []string

	for i, conv := range convos {
		title := conv.Name
		if title == "" {
			title = fmt.Sprintf("Conversation %d", i+1)
		}

		var turns []conversationTurn
		for _, msg := range conv.ChatMessages {
			text := extractClaudeMessageText(msg)
			if text != "" {
				turns = append(turns, conversationTurn{Role: msg.Sender, Content: text})
			}
		}

		if len(turns) == 0 {
			errors = append(errors, fmt.Sprintf("conversation %q: no messages", title))
			continue
		}

		content := formatConversation(title, turns, &errors)

		createdAt, err := time.Parse(time.RFC3339, conv.CreatedAt)
		if err != nil {
			createdAt = time.Now()
		}

		records = append(records, makeRecord(content, "claude-history", 0.85, createdAt))
	}

	return records, errors, nil
}

// ---- OpenAI messages format parser ----
// Handles the universal role/content message array format used by:
// OpenAI API, Claude API, Mistral API, Grok API, DeepSeek, browser extensions, etc.
// Accepts: [{"role":"user","content":"..."}] or {"messages":[...]} or {"conversations":[{"messages":[...]}]}

func parseOpenAIMessagesJSON(data []byte) ([]*memory.MemoryRecord, []string, error) {
	// Try multiple wrapper shapes to extract message arrays
	conversations := extractMessageConversations(data)
	if len(conversations) == 0 {
		return nil, nil, fmt.Errorf("no role/content messages found")
	}

	records := make([]*memory.MemoryRecord, 0, len(conversations))
	var errors []string

	for i, msgs := range conversations {
		var turns []conversationTurn
		for _, msg := range msgs {
			turns = appendChatTurn(turns, msg)
		}
		if len(turns) == 0 {
			errors = append(errors, fmt.Sprintf("conversation %d: no user/assistant messages", i+1))
			continue
		}

		title := importChatTitle(turns[0].Content)
		content := formatConversation(title, turns, &errors)

		// Try to extract timestamp
		createdAt := time.Now()
		for _, msg := range msgs {
			for _, key := range []string{"timestamp", "created_at", "time"} {
				if v, ok := msg[key].(string); ok && v != "" {
					if t, err := time.Parse(time.RFC3339, v); err == nil {
						createdAt = t
						break
					}
				}
			}
			if !createdAt.Equal(time.Now()) {
				break
			}
		}

		records = append(records, makeRecord(content, "chat-import", 0.85, createdAt))
	}

	return records, errors, nil
}

// extractMessageConversations tries multiple JSON shapes to find message arrays.
func extractMessageConversations(data []byte) [][]map[string]any {
	// Shape 1: top-level array of messages [{"role":"user","content":"..."}]
	var msgs []map[string]any
	if json.Unmarshal(data, &msgs) == nil && len(msgs) > 0 {
		if _, hasRole := msgs[0]["role"]; hasRole {
			return [][]map[string]any{msgs}
		}
	}

	// Shape 2: {"messages": [...]} (single conversation wrapper)
	var wrapper map[string]json.RawMessage
	if json.Unmarshal(data, &wrapper) == nil {
		if msgRaw, ok := wrapper["messages"]; ok {
			var innerMsgs []map[string]any
			if json.Unmarshal(msgRaw, &innerMsgs) == nil && len(innerMsgs) > 0 {
				return [][]map[string]any{innerMsgs}
			}
		}
	}

	// Shape 3: array of conversation objects with "messages" key
	// e.g. [{"title":"...","messages":[...]}, ...] or {"conversations":[{"messages":[...]}]}
	var convArray []map[string]json.RawMessage
	if json.Unmarshal(data, &convArray) == nil && len(convArray) > 0 {
		var result [][]map[string]any
		for _, conv := range convArray {
			if msgRaw, ok := conv["messages"]; ok {
				var innerMsgs []map[string]any
				if json.Unmarshal(msgRaw, &innerMsgs) == nil && len(innerMsgs) > 0 {
					result = append(result, innerMsgs)
				}
			}
		}
		if len(result) > 0 {
			return result
		}
	}

	// Shape 4: wrapper object with array value containing conversation objects
	// e.g. {"conversations": [{"messages": [...]}]} or {"chats": [{"messages": [...]}]}
	if wrapper != nil {
		for _, key := range []string{"conversations", "chats", "data", "history"} {
			if raw, ok := wrapper[key]; ok {
				var innerConvs []map[string]json.RawMessage
				if json.Unmarshal(raw, &innerConvs) == nil {
					var result [][]map[string]any
					for _, conv := range innerConvs {
						if msgRaw, ok := conv["messages"]; ok {
							var innerMsgs []map[string]any
							if json.Unmarshal(msgRaw, &innerMsgs) == nil && len(innerMsgs) > 0 {
								result = append(result, innerMsgs)
							}
						}
					}
					if len(result) > 0 {
						return result
					}
				}
			}
		}
	}

	return nil
}

// extractMessageContent handles both string content and array content blocks.
// Supports: "content": "text" and "content": [{"type":"text","text":"..."}]
func extractMessageContent(msg map[string]any) string {
	c, ok := msg["content"]
	if !ok {
		return ""
	}
	// Simple string content
	if s, ok := c.(string); ok {
		return s
	}
	// Array of content blocks (Claude API style)
	if arr, ok := c.([]any); ok {
		var parts []string
		for _, block := range arr {
			if m, ok := block.(map[string]any); ok {
				// A Claude Code turn can carry both a tool result and a
				// user follow-up. Exclude the tool block, not the whole turn.
				switch m["type"] {
				case "tool_result", "tool_use", "thinking", "redacted_thinking":
					continue
				}
				if t, ok := m["text"].(string); ok && t != "" {
					parts = append(parts, t)
				}
			}
		}
		return strings.Join(parts, "\n")
	}
	return ""
}

// ---- Claude Code JSONL parser ----
// Parses .jsonl files from Claude Code sessions (~/.claude/projects/<path>/<session>.jsonl).
// Groups lines by sessionId and extracts user prompts + assistant responses.

func parseJSONL(data []byte) ([]*memory.MemoryRecord, string, []string, error) {
	return parseJSONLWithTasks(data, nil)
}

func parseJSONLWithTasks(data []byte, taskIDs map[int]string) ([]*memory.MemoryRecord, string, []string, error) {
	// Peek at first non-empty line to detect SAGE backup format.
	if records, notes, recognized, err := tryParseSAGEBackup(data, taskIDs); recognized {
		return records, "sage-backup", notes, err
	}

	// Walk the already bounded upload directly. A large tool-result line
	// must not stop processing of all later sessions or conversations.
	var records []*memory.MemoryRecord
	var notes []string
	var plain []conversationTurn
	var wrapped bool
	type sessionEntry struct {
		Role      string
		Content   string
		Timestamp string
	}

	sessions := make(map[string][]sessionEntry)
	var sessionOrder []string
	lineNum := 0
	for raw := range bytes.Lines(data) {
		lineNum++
		line := bytes.TrimSpace(raw)
		if len(line) == 0 {
			continue
		}
		var obj map[string]any
		if json.Unmarshal(line, &obj) != nil || obj == nil {
			return nil, "", nil, fmt.Errorf("cannot read JSONL record on line %d", lineNum)
		}

		_, hasID := obj["memory_id"]
		_, hasDomain := obj["domain_tag"]
		if (hasID && hasDomain) || obj["record_type"] == "sage_backup_manifest" {
			return nil, "", nil, fmt.Errorf("mixed JSONL formats; keep SAGE backups in a separate file")
		}
		// A messages wrapper is one conversation per line. Plain role/content
		// lines are successive turns in a single conversation.
		if value, ok := obj["messages"]; ok {
			msgs, ok := value.([]any)
			if !ok {
				return nil, "", nil, fmt.Errorf("expected a messages array on JSONL line %d", lineNum)
			}
			wrapped = true
			var turns []conversationTurn
			for _, item := range msgs {
				msg, ok := item.(map[string]any)
				if !ok {
					return nil, "", nil, fmt.Errorf("invalid message on JSONL line %d", lineNum)
				}
				turns = appendChatTurn(turns, msg)
			}
			if len(turns) > 0 {
				records = append(records, jsonlRecord(turns, "chat-import", time.Now(), &notes))
			}
			continue
		}
		if _, hasRole := obj["role"]; hasRole {
			if _, hasContent := obj["content"]; hasContent {
				plain = appendChatTurn(plain, obj)
				continue
			}
		}
		sessionID, _ := obj["sessionId"].(string)
		if sessionID == "" {
			sessionID = "default"
		}

		msgType, _ := obj["type"].(string)
		ts, _ := obj["timestamp"].(string)

		// Extract message content
		msgObj, _ := obj["message"].(map[string]any)
		if msgObj == nil {
			continue
		}

		role, _ := msgObj["role"].(string)
		content := extractMessageContent(msgObj)

		if content == "" || msgType == "" {
			continue
		}
		if role == "user" || role == "assistant" {
			if _, seen := sessions[sessionID]; !seen {
				sessionOrder = append(sessionOrder, sessionID)
			}
			sessions[sessionID] = append(sessions[sessionID], sessionEntry{
				Role:      role,
				Content:   content,
				Timestamp: ts,
			})
		}
	}

	if wrapped || len(plain) > 0 {
		if len(sessions) > 0 || (wrapped && len(plain) > 0) {
			return nil, "", nil, fmt.Errorf("mixed JSONL formats; choose a separate file for each format")
		}
		if len(plain) > 0 {
			records = append(records, jsonlRecord(plain, "chat-import", time.Now(), &notes))
		}
		return records, "jsonl", notes, nil
	}

	for _, sid := range sessionOrder {
		entries := sessions[sid]
		if len(entries) == 0 {
			continue
		}

		var turns []conversationTurn
		for _, e := range entries {
			turns = append(turns, conversationTurn{Role: e.Role, Content: e.Content})
		}

		createdAt := time.Now()
		if entries[0].Timestamp != "" {
			if t, err := time.Parse(time.RFC3339, entries[0].Timestamp); err == nil {
				createdAt = t
			}
			// Also try millisecond timestamp format
			if t, err := time.Parse("2006-01-02T15:04:05.000Z", entries[0].Timestamp); err == nil {
				createdAt = t
			}
		}

		records = append(records, jsonlRecord(turns, "claude-code-history", createdAt, &notes))
	}

	if len(records) == 0 {
		notes = append(notes, "no Claude Code sessions found in JSONL")
	}

	return records, "claude-code", notes, nil
}

// ---- SAGE backup JSONL parser ----
// Parses JSONL exported by /v1/dashboard/export (SAGE native backup format).
// Each line is a full MemoryRecord with memory_id, domain_tag, content, etc.

func tryParseSAGEBackup(data []byte, taskIDs map[int]string) ([]*memory.MemoryRecord, []string, bool, error) {
	// The multipart upload is already bounded. Walk its bytes directly so a
	// long JSONL record cannot silently stop a Scanner and hide later rows.
	recognized := false
	for raw := range bytes.Lines(data) {
		line := bytes.TrimSpace(raw)
		if len(line) == 0 {
			continue
		}
		var obj map[string]any
		if json.Unmarshal(line, &obj) != nil {
			return nil, nil, false, nil
		}
		if obj["record_type"] == "sage_backup_manifest" {
			recognized = true
			break
		}
		// SAGE backup lines have memory_id and domain_tag
		if _, hasMemoryID := obj["memory_id"]; !hasMemoryID {
			return nil, nil, false, nil
		}
		if _, hasDomain := obj["domain_tag"]; !hasDomain {
			return nil, nil, false, nil
		}
		recognized = true
		break
	}
	if !recognized {
		return nil, nil, false, nil
	}

	// Parse all lines as MemoryRecords.
	var records []*memory.MemoryRecord
	var errors []string
	lineNum := 0
	deprecatedSkipped, syncedSkipped, blankSkipped := 0, 0, 0

	for raw := range bytes.Lines(data) {
		line := bytes.TrimSpace(raw)
		if len(line) == 0 {
			continue
		}
		lineNum++

		var row struct {
			memory.MemoryRecord
			// Distinguish an explicitly empty legacy field from a missing one.
			Text    *string         `json:"content"`
			Type    string          `json:"record_type"`
			Version int             `json:"sage_backup_version"`
			Origin  json.RawMessage `json:"copy_origin"`
			Copy    json.RawMessage `json:"synced_copy"`
		}
		if err := json.Unmarshal(line, &row); err != nil {
			return nil, nil, true, fmt.Errorf("cannot read SAGE backup record %d. Check the original file before restoring", lineNum)
		}
		// A portable file cannot establish another network's authority. Never
		// resubmit a marked copy, even if the line also has top-level content.
		if row.Origin != nil || row.Copy != nil {
			syncedSkipped++
			continue
		}
		if row.Type == "sage_backup_manifest" {
			if lineNum != 1 || row.Version != 1 || row.Text != nil {
				return nil, nil, true, fmt.Errorf("unsupported or misplaced SAGE backup manifest at record %d", lineNum)
			}
			continue
		}
		rec := row.MemoryRecord
		// Forgetting a memory makes it audit-only. Older SAGE backups included
		// those rows, so skip them here instead of silently making forgotten
		// content recallable again under a new ID.
		if rec.Status == memory.StatusDeprecated {
			deprecatedSkipped++
			continue
		}

		if row.Text == nil || strings.TrimSpace(rec.MemoryID) == "" || strings.TrimSpace(rec.DomainTag) == "" {
			return nil, nil, true, fmt.Errorf("incomplete SAGE backup record %d. Check the original file before restoring", lineNum)
		}
		rec.Content = *row.Text
		if strings.TrimSpace(rec.Content) == "" {
			blankSkipped++
			continue
		}

		if taskIDs != nil && rec.MemoryType == memory.TypeTask {
			id := rec.MemoryID
			if !portableTaskID.MatchString(id) {
				id = ""
			}
			taskIDs[len(records)] = id
		}
		// Generate new ID for import to avoid collisions with existing memories.
		rec.MemoryID = generateMemoryID()
		// The portable export intentionally does not trust or require the source
		// node's stored hash. Bind the restored record to the content that was
		// actually parsed before it re-enters consensus on this SAGE.
		contentHash := sha256.Sum256([]byte(rec.Content))
		rec.ContentHash = contentHash[:]
		// Reset status — imported memories go through consensus again.
		rec.Status = memory.StatusProposed
		rec.CommittedAt = nil
		rec.DeprecatedAt = nil

		records = append(records, &rec)
	}

	if blankSkipped > 0 {
		errors = append(errors, fmt.Sprintf("Skipped %d blank backup record(s).", blankSkipped))
	}
	if syncedSkipped > 0 {
		errors = append(errors, fmt.Sprintf("Synchronized copies kept in the file: %d. These belong to another network. To recover them, sync again with that network or restore the full node.", syncedSkipped))
	}
	if deprecatedSkipped > 0 {
		label := "memories"
		if deprecatedSkipped == 1 {
			label = "memory"
		}
		errors = append(errors, fmt.Sprintf("skipped %d forgotten %s; forgotten memories stay forgotten", deprecatedSkipped, label))
	}

	return records, errors, true, nil
}

func generateMemoryID() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("%d", time.Now().UnixNano())
	}
	return fmt.Sprintf("%x", b)
}

func appendChatTurn(turns []conversationTurn, msg map[string]any) []conversationTurn {
	role, _ := msg["role"].(string)
	if role == "" || role == "system" || role == "tool" {
		return turns
	}
	if content := extractMessageContent(msg); content != "" {
		turns = append(turns, conversationTurn{Role: role, Content: content})
	}
	return turns
}

func jsonlRecord(turns []conversationTurn, domain string, createdAt time.Time, notes *[]string) *memory.MemoryRecord {
	title := importChatTitle(turns[0].Content)
	return makeRecord(formatConversation(title, turns, notes), domain, 0.85, createdAt)
}

// ---- Grok parser ----
// Parses xAI Grok exports (prod-grok-backend.json).
// Real format: {"conversations": [{"conversation": {"title":"..."}, "responses": [{"response": {"message":"...", "sender":"human"}}]}]}
// Also handles simplified format: {"conversations": [{"title":"...", "messages": [...]}]}

type grokExport struct {
	Conversations []grokConvEntry `json:"conversations"`
}

type grokConvEntry struct {
	// Real Grok format
	Conversation *grokConvMeta   `json:"conversation"`
	Responses    []grokRespEntry `json:"responses"`
	// Simplified format (tools/extensions)
	Title    string           `json:"title"`
	Messages []map[string]any `json:"messages"`
	Time     string           `json:"time"`
	Created  string           `json:"created_at"`
}

type grokConvMeta struct {
	Title      string `json:"title"`
	CreateTime string `json:"create_time"`
}

type grokRespEntry struct {
	Response grokResponse `json:"response"`
}

type grokResponse struct {
	Message    string `json:"message"`
	Sender     string `json:"sender"`
	CreateTime string `json:"create_time"`
}

func parseGrokJSON(data []byte) ([]*memory.MemoryRecord, []string, error) {
	var export grokExport
	if err := json.Unmarshal(data, &export); err != nil {
		return nil, nil, fmt.Errorf("invalid Grok JSON: %w", err)
	}

	if len(export.Conversations) == 0 {
		return nil, nil, fmt.Errorf("no conversations found in Grok export")
	}

	records := make([]*memory.MemoryRecord, 0, len(export.Conversations))
	var errors []string

	for i, entry := range export.Conversations {
		// Determine title and messages based on format
		var title string
		var turns []conversationTurn
		var createdAt time.Time

		if entry.Conversation != nil && len(entry.Responses) > 0 {
			// Real Grok export format: conversation meta + responses array
			title = entry.Conversation.Title
			if title == "" {
				title = fmt.Sprintf("Grok Conversation %d", i+1)
			}

			for _, resp := range entry.Responses {
				if resp.Response.Message == "" || resp.Response.Sender == "system" || resp.Response.Sender == "tool" {
					continue
				}
				role := resp.Response.Sender
				if role == "human" {
					role = "user"
				}
				turns = append(turns, conversationTurn{Role: role, Content: resp.Response.Message})
			}

			createdAt = time.Now()
			if entry.Conversation.CreateTime != "" {
				if t, err := time.Parse(time.RFC3339, entry.Conversation.CreateTime); err == nil {
					createdAt = t
				}
			}
		} else if len(entry.Messages) > 0 {
			// Simplified format (tools/extensions)
			title = entry.Title
			if title == "" {
				title = fmt.Sprintf("Grok Conversation %d", i+1)
			}

			for _, msg := range entry.Messages {
				turns = appendChatTurn(turns, msg)
			}

			createdAt = time.Now()
			if entry.Created != "" {
				if t, err := time.Parse(time.RFC3339, entry.Created); err == nil {
					createdAt = t
				}
			} else if entry.Time != "" {
				if t, err := time.Parse(time.RFC3339, entry.Time); err == nil {
					createdAt = t
				}
			}
		} else {
			continue
		}

		if len(turns) == 0 {
			errors = append(errors, fmt.Sprintf("conversation %q: no messages", title))
			continue
		}

		content := formatConversation(title, turns, &errors)
		records = append(records, makeRecord(content, "grok-history", 0.85, createdAt))
	}

	if len(records) == 0 {
		return nil, nil, fmt.Errorf("no conversations found in Grok export")
	}

	return records, errors, nil
}

// ---- Gemini extension parser ----
// Handles JSON from Gemini browser extensions (role/content messages with optional export_info).
// Formats: {"chats":[{"messages":[{"role":"user","content":"..."}]}]} or single chat object.

func parseGeminiExtensionJSON(data []byte) ([]*memory.MemoryRecord, []string, error) {
	// Try as wrapper with "chats" array
	var wrapper struct {
		Chats []struct {
			Title    string           `json:"title"`
			Messages []map[string]any `json:"messages"`
		} `json:"chats"`
	}
	if json.Unmarshal(data, &wrapper) == nil && len(wrapper.Chats) > 0 {
		var records []*memory.MemoryRecord
		var errors []string

		for i, chat := range wrapper.Chats {
			title := chat.Title
			if title == "" {
				title = fmt.Sprintf("Gemini Chat %d", i+1)
			}

			var turns []conversationTurn
			for _, msg := range chat.Messages {
				turns = appendChatTurn(turns, msg)
			}

			if len(turns) == 0 {
				errors = append(errors, fmt.Sprintf("chat %q: no messages", title))
				continue
			}

			content := formatConversation(title, turns, &errors)
			records = append(records, makeRecord(content, "gemini-history", 0.85, time.Now()))
		}

		return records, errors, nil
	}

	// Try as single chat object with "messages" and optional "title"
	var single struct {
		Title    string           `json:"title"`
		Messages []map[string]any `json:"messages"`
	}
	if json.Unmarshal(data, &single) == nil && len(single.Messages) > 0 {
		title := single.Title
		if title == "" {
			title = "Gemini Chat"
		}

		var turns []conversationTurn
		for _, msg := range single.Messages {
			turns = appendChatTurn(turns, msg)
		}

		if len(turns) > 0 {
			var notes []string
			content := formatConversation(title, turns, &notes)
			return []*memory.MemoryRecord{makeRecord(content, "gemini-history", 0.85, time.Now())}, notes, nil
		}
	}

	return nil, nil, fmt.Errorf("no Gemini extension messages found")
}

// ---- Generic parser ----

func parseGenericJSON(data []byte) ([]*memory.MemoryRecord, []string, error) {
	var entries []map[string]any
	if err := json.Unmarshal(data, &entries); err != nil {
		return nil, nil, fmt.Errorf("invalid JSON array: %w", err)
	}

	records := make([]*memory.MemoryRecord, 0, len(entries))
	var errors []string

	for _, e := range entries {
		// Try multiple common field names for content
		text := ""
		for _, key := range []string{"content", "text", "memory", "title", "message", "body", "description", "summary", "note"} {
			if v, ok := e[key].(string); ok && v != "" {
				text = v
				break
			}
		}
		if text == "" {
			continue
		}
		text = limitImportContent(text, false, &errors)

		createdAt := time.Now()
		for _, key := range []string{"time", "created_at", "timestamp", "date", "updated_at"} {
			if v, ok := e[key].(string); ok && v != "" {
				if t, err := time.Parse(time.RFC3339, v); err == nil {
					createdAt = t
					break
				}
			}
		}

		records = append(records, makeRecord(text, "generic-import", 0.75, createdAt))
	}

	if len(records) == 0 {
		errors = append(errors, "no entries with content found")
	}

	return records, errors, nil
}

// ---- Format detection ----

func detectAndParseJSON(data []byte) ([]*memory.MemoryRecord, string, []string, error) {
	// First: try to parse as a wrapper object (not an array).
	// This handles Grok, Gemini extensions, OpenAI wrappers, etc.
	isObject := false
	var wrapperObj map[string]json.RawMessage
	if json.Unmarshal(data, &wrapperObj) == nil && len(wrapperObj) > 0 {
		isObject = true
		// Grok: has "conversations" key with nested messages
		if _, ok := wrapperObj["conversations"]; ok {
			if recs, errs, err := parseGrokJSON(data); err == nil && len(recs) > 0 {
				return recs, "grok", errs, nil
			}
		}
		// Gemini extension: has "chats" key with messages arrays
		if _, ok := wrapperObj["chats"]; ok {
			if recs, errs, err := parseGeminiExtensionJSON(data); err == nil && len(recs) > 0 {
				return recs, "gemini-extension", errs, nil
			}
		}
		// Messages wrapper: {"messages":[{"role":"...","content":"..."}]}
		if _, ok := wrapperObj["messages"]; ok {
			if recs, errs, err := parseOpenAIMessagesJSON(data); err == nil && len(recs) > 0 {
				return recs, "openai-messages", errs, nil
			}
		}
	}

	// Try to parse as JSON array
	var raw []json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		// Not an array — try extracting an array from the object values
		if isObject {
			for _, v := range wrapperObj {
				if json.Unmarshal(v, &raw) == nil && len(raw) > 0 {
					break
				}
			}
		}
		if len(raw) == 0 {
			// Last resort: try OpenAI messages parser which handles many wrapper shapes
			if recs, errs, parseErr := parseOpenAIMessagesJSON(data); parseErr == nil && len(recs) > 0 {
				return recs, "openai-messages", errs, nil
			}
			return nil, "", nil, fmt.Errorf("file is not a recognized JSON format: %w", err)
		}
	}

	if len(raw) == 0 {
		return nil, "", nil, fmt.Errorf("empty JSON array")
	}

	// Peek at the first element to detect format
	var peek map[string]json.RawMessage
	if err := json.Unmarshal(raw[0], &peek); err != nil {
		return nil, "", nil, fmt.Errorf("first element is not a JSON object: %w", err)
	}

	// Check for ChatGPT: has "mapping" key
	if _, ok := peek["mapping"]; ok {
		recs, errs, err := parseChatGPTJSON(data)
		return recs, "chatgpt", errs, err
	}

	// Check for Gemini Takeout: has "header" == "Gemini Apps"
	if headerRaw, ok := peek["header"]; ok {
		var header string
		if json.Unmarshal(headerRaw, &header) == nil && header == "Gemini Apps" {
			recs, errs, err := parseGeminiJSON(data)
			return recs, "gemini", errs, err
		}
	}

	// Check for Claude.ai: has "chat_messages"
	if _, ok := peek["chat_messages"]; ok {
		recs, errs, err := parseClaudeJSON(data)
		return recs, "claude", errs, err
	}

	// A recognized chat containing only system/tool turns is empty.
	// Do not retry it as generic content and reintroduce those turns.
	_, hasRole := peek["role"]
	_, hasMessages := peek["messages"]
	if hasRole || hasMessages {
		recs, errs, err := parseOpenAIMessagesJSON(data)
		return recs, "openai-messages", errs, err
	}
	if recs, errs, err := parseOpenAIMessagesJSON(data); err == nil {
		return recs, "openai-messages", errs, nil
	}

	// Final fallback: generic (handles memory.json and other formats)
	recs, errs, err := parseGenericJSON(data)
	return recs, "generic", errs, err
}

// ---- Markdown / plain-text parser ----

const (
	minChunkLen    = 20   // Skip chunks shorter than this
	targetChunkLen = 500  // Target chunk size for merging small paragraphs
	maxChunkLen    = 1500 // Split chunks larger than this
)

// parseMarkdownImport parses a markdown file into memory records.
// Each section (# or ## heading + body) becomes one memory.
// Small sections are merged; large sections are split into chunks.
func parseMarkdownImport(text string) ([]*memory.MemoryRecord, []string) {
	var records []*memory.MemoryRecord
	var errors []string

	var current strings.Builder
	var currentHeading string
	var tooShort int

	flush := func() {
		content := strings.TrimSpace(current.String())
		if len(content) < minChunkLen {
			if content != "" {
				tooShort++
			}
			current.Reset()
			return
		}
		if currentHeading != "" {
			content = currentHeading + ": " + content
		}
		// Split large sections into multiple chunks
		chunks := chunkContent(content)
		for _, chunk := range chunks {
			records = append(records, makeRecord(chunk, "claude-memory", 0.85, time.Now()))
		}
		current.Reset()
	}

	for raw := range strings.Lines(text) {
		line := strings.TrimSuffix(strings.TrimSuffix(raw, "\n"), "\r")
		if strings.HasPrefix(line, "## ") {
			flush()
			currentHeading = strings.TrimPrefix(line, "## ")
		} else if strings.HasPrefix(line, "# ") {
			flush()
			currentHeading = strings.TrimPrefix(line, "# ")
		} else {
			current.WriteString(line)
			current.WriteString("\n")
		}
	}
	flush()

	// Merge tiny adjacent records to reduce noise
	records = mergeSmallRecords(records)

	if len(records) == 0 {
		errors = append(errors, "no sections with enough content found (minimum 20 bytes per section)")
	} else if tooShort > 0 {
		errors = append(errors, fmt.Sprintf("Sections skipped because they contained less than %d bytes of text: %d.", minChunkLen, tooShort))
	}

	return records, errors
}

// chunkContent splits content that exceeds maxChunkLen into smaller pieces,
// breaking at paragraph boundaries where possible.
func chunkContent(content string) []string {
	if len(content) <= maxChunkLen {
		return []string{content}
	}

	var chunks []string
	paragraphs := strings.Split(content, "\n\n")
	var current strings.Builder

	for _, p := range paragraphs {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		// If adding this paragraph would exceed the limit, flush
		if current.Len() > 0 && current.Len()+len(p)+2 > maxChunkLen {
			chunks = append(chunks, strings.TrimSpace(current.String()))
			current.Reset()
		}
		// If a single paragraph exceeds the limit, hard-split at sentence boundaries
		if len(p) > maxChunkLen {
			if current.Len() > 0 {
				chunks = append(chunks, strings.TrimSpace(current.String()))
				current.Reset()
			}
			chunks = append(chunks, splitAtSentences(p, maxChunkLen)...)
			continue
		}
		if current.Len() > 0 {
			current.WriteString("\n\n")
		}
		current.WriteString(p)
	}
	if current.Len() > 0 {
		chunks = append(chunks, strings.TrimSpace(current.String()))
	}
	return chunks
}

// splitAtSentences splits text at sentence boundaries (. ! ?) to stay under maxLen.
func splitAtSentences(text string, maxLen int) []string {
	maxLen = max(maxLen, utf8.UTFMax) // Always leave room for at least one rune.
	var chunks []string
	for len(text) > maxLen {
		// Find the last sentence boundary before maxLen
		cutPoint := maxLen
		for i := maxLen - 1; i > maxLen/2; i-- {
			if text[i] == '.' || text[i] == '!' || text[i] == '?' {
				cutPoint = i + 1
				break
			}
		}
		cutPoint = len(importPrefix(text, cutPoint))
		chunks = append(chunks, strings.TrimSpace(text[:cutPoint]))
		text = strings.TrimSpace(text[cutPoint:])
	}
	// The section already met the minimum. A short final fragment still
	// belongs to it, particularly when a rune straddled the byte limit.
	if text != "" {
		chunks = append(chunks, text)
	}
	return chunks
}

// mergeSmallRecords combines adjacent records that are both under targetChunkLen
// to reduce memory noise from tiny fragments.
func mergeSmallRecords(records []*memory.MemoryRecord) []*memory.MemoryRecord {
	if len(records) <= 1 {
		return records
	}
	var merged []*memory.MemoryRecord
	i := 0
	for i < len(records) {
		rec := records[i]
		// If this record is small, try to merge with the next one
		for i+1 < len(records) && len(rec.Content)+len(records[i+1].Content)+2 < targetChunkLen {
			i++
			rec = makeRecord(rec.Content+"\n\n"+records[i].Content, rec.DomainTag, rec.ConfidenceScore, rec.CreatedAt)
		}
		merged = append(merged, rec)
		i++
	}
	return merged
}

// isUnstructuredDocument detects if parsed records look like a raw document dump
// rather than structured memories. Heuristics:
// - Very few sections relative to total content size
// - Most chunks are at or near the max size (wall of text)
// - No heading structure detected (single chunk from huge file)
func isUnstructuredDocument(records []*memory.MemoryRecord) bool {
	if len(records) == 0 {
		return false
	}
	// Single massive chunk from a large file = definitely unstructured
	if len(records) == 1 && len(records[0].Content) > maxChunkLen-100 {
		return true
	}
	// If most records are near max size, it's a wall-of-text split mechanically
	nearMaxCount := 0
	totalLen := 0
	for _, r := range records {
		totalLen += len(r.Content)
		if len(r.Content) > maxChunkLen-200 {
			nearMaxCount++
		}
	}
	// More than 60% of chunks at max size + total content > 5KB = raw doc
	if len(records) > 3 && float64(nearMaxCount)/float64(len(records)) > 0.6 && totalLen > 5000 {
		return true
	}
	return false
}

// ---- Helpers ----

func makeRecord(content, domain string, confidence float64, createdAt time.Time) *memory.MemoryRecord {
	hash := sha256.Sum256([]byte(content))
	return &memory.MemoryRecord{
		MemoryID:        uuid.New().String(),
		Content:         content,
		MemoryType:      memory.TypeObservation,
		DomainTag:       domain,
		ConfidenceScore: confidence,
		Status:          memory.StatusProposed,
		SubmittingAgent: importAgent,
		CreatedAt:       createdAt,
		ContentHash:     hash[:],
		Embedding:       make([]float32, 0),
	}
}
