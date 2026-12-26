package web

// Embeddings setup (Phase: embeddings-setup + re-embed). SAGE ships with a
// bundled local embedder (Ollama + nomic-embed-text) but falls back to a "hash"
// pseudo-embedder when Ollama isn't the configured provider — which gives only
// keyword matching, no semantic recall. This surface lets the operator turn the
// real embedder on from CEREBRUM: detect/guide Ollama, re-embed all existing
// memories through it (SSE progress), then switch the node to the Ollama
// provider (a restart, so every consumer picks it up).
//
// The embedder is LOCKED to Ollama + nomic-embed-text — this is not a
// "choose your embedder" screen; it just turns the bundled one on.

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/l33tdawg/sage/internal/embedding"
	"github.com/l33tdawg/sage/internal/memory"
	"github.com/l33tdawg/sage/internal/tx"
	"github.com/l33tdawg/sage/internal/vault"
)

const (
	ollamaBaseURL   = "http://localhost:11434"
	embedModel      = "nomic-embed-text"
	embedDimension  = 768
	reembedPageSize = 100
)

type OllamadManager interface {
	BinaryPath() (string, bool)
	EngineInstalled() bool
	InstallSupported() bool
	EngineSizeBytes() int64
	Installing() bool
	Pulling() bool
	Progress() (done, total int64)
	PullStatus() string
	InstallEngine(ctx context.Context, progress func(done, total int64)) error
	Start(ctx context.Context) (string, error)
	Probe(ctx context.Context) bool
	ModelReady(ctx context.Context) bool
	PullModel(ctx context.Context, status func(string), progress func(done, total int64)) error
	URL() string
}

// RegisterEmbeddingsRoutes wires the embeddings-setup routes (authed group).
func (h *DashboardHandler) RegisterEmbeddingsRoutes(r chi.Router) {
	r.Get("/v1/dashboard/embeddings/status", h.handleEmbeddingsStatus)
	r.Post("/v1/dashboard/embeddings/check-ollama", h.handleEmbeddingsCheckOllama)
	r.Group(func(r chi.Router) {
		r.Use(h.wizardSecurityGate)
		r.Post("/v1/dashboard/embeddings/install-ollama", h.handleEmbeddingsInstallOllama)
		r.Post("/v1/dashboard/embeddings/start-ollama", h.handleEmbeddingsStartOllama)
		r.Post("/v1/dashboard/embeddings/pull-model", h.handleEmbeddingsPullModel)
	})
	r.Post("/v1/dashboard/embeddings/reembed", h.handleEmbeddingsReembed)
	r.Get("/v1/dashboard/embeddings/reembed/progress", h.handleEmbeddingsReembedProgress)
	r.Post("/v1/dashboard/embeddings/deprecate-unreadable", h.handleEmbeddingsDeprecateUnreadable)
	r.Post("/v1/dashboard/embeddings/recover-preview", h.handleEmbeddingsRecoverPreview)
	r.Post("/v1/dashboard/embeddings/recover", h.handleEmbeddingsRecover)
	r.Post("/v1/dashboard/embeddings/enable", h.handleEmbeddingsEnable)
	r.Post("/v1/dashboard/embeddings/provider", h.handleEmbeddingsProvider)
}

// handleEmbeddingsStatus reports the current embedder + how much re-embedding is
// pending, so the frontend can drive the setup flow and surface a "turn on
// semantic search" call to action from the hash-provider status.
func (h *DashboardHandler) handleEmbeddingsStatus(w http.ResponseWriter, r *http.Request) {
	counts, err := h.store.CountMemoriesByProvider(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, "count memories: "+err.Error())
		return
	}
	current := currentEmbedProvider(h.embedder)
	activeSemantic := false
	targetSpace := embedProviderOllama
	model := embedModel
	dimension := embedDimension
	if provider, ok := h.embedder.(embedding.Provider); ok && provider.Semantic() {
		activeSemantic = true
		targetSpace = currentVectorSpace(h.embedder)
		dimension = provider.Dimension()
		if modeled, ok := h.embedder.(embedding.Modeler); ok && strings.TrimSpace(modeled.Model()) != "" {
			model = modeled.Model()
		}
	}
	total, onHash, needOllama := 0, 0, 0
	for provider, n := range counts {
		total += n
		// SpaceID stamps the default as "hash" and other dimensions as
		// "hash:<width>". Aggregate only for display; migration and recall
		// still require an exact vector-space match.
		if provider == "hash" {
			onHash += n
		} else if width, ok := strings.CutPrefix(provider, "hash:"); ok {
			if d, err := strconv.Atoi(width); err == nil && d > 0 && strconv.Itoa(d) == width {
				onHash += n
			}
		}
		if provider != targetSpace && provider != "skipped" && provider != "error" {
			needOllama += n
		}
	}
	ollamaUp := false
	modelReady := false
	if activeSemantic {
		modelReady = h.activeEmbedderReady(r.Context())
		ollamaUp = modelReady
	} else {
		// Hash mode reports readiness of the managed default that setup would
		// switch to, rather than readiness of the active hash provider.
		ollamaUp = h.embeddingOllamaRunning(r.Context())
		modelReady = ollamaUp && h.embeddingOllamaHasModel(r.Context())
	}
	binPath, binFound := "", false
	engineInstalled, installSupported, installing, pulling := false, false, false, false
	var engineBytes, modelDone, modelTotal int64
	pullStatus := ""
	if h.Ollamad != nil {
		binPath, binFound = h.Ollamad.BinaryPath()
		engineInstalled = h.Ollamad.EngineInstalled()
		installSupported = h.Ollamad.InstallSupported()
		engineBytes = h.Ollamad.EngineSizeBytes()
		installing = h.Ollamad.Installing()
		pulling = h.Ollamad.Pulling()
		modelDone, modelTotal = h.Ollamad.Progress()
		pullStatus = h.Ollamad.PullStatus()
	}

	writeJSONResp(w, http.StatusOK, map[string]any{
		"provider":                 current, // active embedder: "hash" | "ollama" | ...
		"is_semantic":              activeSemantic,
		"model":                    model,
		"dimension":                dimension,
		"vector_space":             targetSpace,
		"ollama_running":           ollamaUp,
		"model_available":          modelReady,
		"ollama_binary_found":      binFound,
		"ollama_binary_path":       binPath,
		"ollama_engine_installed":  engineInstalled,
		"ollama_install_supported": installSupported,
		"ollama_engine_bytes":      engineBytes,
		"ollama_installing":        installing,
		"ollama_pulling":           pulling,
		"ollama_model_done":        modelDone,
		"ollama_model_total":       modelTotal,
		"ollama_pull_status":       pullStatus,
		"ollama_url": func() string {
			if h.Ollamad != nil {
				return h.Ollamad.URL()
			}
			return ollamaBaseURL
		}(),
		"total_memories": total,
		"need_reembed":   needOllama, // rows outside the Ollama vector space (blank/hash/other)
		"on_ollama":      counts[targetSpace],
		"on_hash":        onHash,
		"unreadable":     counts["skipped"], // undecryptable/empty — deprecation candidates
		"errored":        counts["error"],   // readable but embed failed — retryable
		"vault_locked":   h.VaultLocked.Load(),
	})
}

const embedProviderOllama = "ollama"

// currentEmbedProvider mirrors the health handler's provider dispatch.
func currentEmbedProvider(e Embedder) string {
	if e == nil {
		return "unknown"
	}
	if named, ok := e.(embedding.Named); ok {
		return named.Name()
	}
	if ep, ok := e.(embedderProvider); ok && ep.Semantic() {
		return embedProviderOllama
	}
	return "hash"
}

// embeddingProviderStamp records provenance for vectors created by dashboard
// ingestion paths (tasks and imports). Those paths bypass api/rest's
// SupplementaryData cache, so without this stamp every newly-created semantic
// vector is incorrectly counted as "needs re-embedding" in Settings.
func embeddingProviderStamp(e Embedder, emb []float32) string {
	if len(emb) == 0 || e == nil {
		return ""
	}
	if provider, ok := e.(embedding.Provider); ok {
		return embedding.SpaceID(provider)
	}
	return currentEmbedProvider(e)
}

func currentVectorSpace(e Embedder) string {
	if provider, ok := e.(embedding.Provider); ok {
		return embedding.SpaceID(provider)
	}
	return currentEmbedProvider(e)
}

// handleEmbeddingsCheckOllama reports whether Ollama is reachable and whether the
// bundled model is pulled.
func (h *DashboardHandler) handleEmbeddingsCheckOllama(w http.ResponseWriter, r *http.Request) {
	up := h.embeddingOllamaRunning(r.Context())
	writeJSONResp(w, http.StatusOK, map[string]any{
		"ollama_running":  up,
		"model":           embedModel,
		"model_available": up && h.embeddingOllamaHasModel(r.Context()),
	})
}

func (h *DashboardHandler) handleEmbeddingsInstallOllama(w http.ResponseWriter, r *http.Request) {
	if h.Ollamad == nil {
		writeError(w, http.StatusNotImplemented, "managed Ollama setup not available on this node")
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "streaming unsupported")
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	_ = http.NewResponseController(w).SetWriteDeadline(time.Time{}) //nolint:errcheck
	w.WriteHeader(http.StatusOK)
	line := func(k, v string) { fmt.Fprintf(w, "%s: %s\n", k, v); flusher.Flush() }
	if h.Ollamad.Installing() {
		h.streamOllamaProgress(r.Context(), h.Ollamad.Installing, h.Ollamad.EngineInstalled, line)
		return
	}
	instCtx, cancel := context.WithTimeout(context.Background(), 60*time.Minute)
	defer cancel()
	lastEmit := time.Time{}
	err := h.Ollamad.InstallEngine(instCtx, func(done, total int64) {
		if time.Since(lastEmit) < 250*time.Millisecond && done != total {
			return
		}
		lastEmit = time.Now()
		line("progress", fmt.Sprintf("%d %d", done, total))
	})
	if err != nil {
		if h.Ollamad.EngineInstalled() {
			line("done", "0")
			return
		}
		if h.Ollamad.Installing() {
			h.streamOllamaProgress(r.Context(), h.Ollamad.Installing, h.Ollamad.EngineInstalled, line)
			return
		}
		line("error", err.Error())
		line("done", "1")
		return
	}
	line("done", "0")
}

func (h *DashboardHandler) handleEmbeddingsStartOllama(w http.ResponseWriter, r *http.Request) {
	if h.Ollamad == nil {
		writeError(w, http.StatusNotImplemented, "managed Ollama setup not available on this node")
		return
	}
	_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(80 * time.Second)) //nolint:errcheck
	ctx, cancel := context.WithTimeout(r.Context(), 75*time.Second)
	defer cancel()
	url, err := h.Ollamad.Start(ctx)
	if err != nil {
		writeError(w, http.StatusBadGateway, err.Error())
		return
	}
	if h.prefStore != nil {
		_ = h.prefStore.SetPreference(r.Context(), "ollama_managed", "1")
		_ = h.prefStore.SetPreference(r.Context(), "ollama_url", url)
	}
	writeJSONResp(w, http.StatusOK, map[string]any{"ok": true, "url": url})
}

// handleEmbeddingsPullModel streams `ollama pull nomic-embed-text` progress as
// text/plain lines ("status: msg", final "done: 0|1").
func (h *DashboardHandler) handleEmbeddingsPullModel(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "streaming unsupported")
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	// Clear the http.Server's 15s WriteTimeout (an absolute per-request write
	// deadline) so the server doesn't guillotine this minutes-long model pull
	// mid-stream (same fix as web/sse.go).
	_ = http.NewResponseController(w).SetWriteDeadline(time.Time{}) //nolint:errcheck // best-effort; unsupported writers keep prior behaviour
	w.WriteHeader(http.StatusOK)
	line := func(k, v string) { fmt.Fprintf(w, "%s: %s\n", k, v); flusher.Flush() }

	if h.Ollamad != nil {
		if h.Ollamad.Pulling() {
			h.streamOllamaProgress(r.Context(), h.Ollamad.Pulling, func() bool { return h.Ollamad.ModelReady(r.Context()) }, line)
			return
		}
		pullCtx, cancel := context.WithTimeout(context.Background(), 60*time.Minute)
		defer cancel()
		err := h.Ollamad.PullModel(pullCtx,
			func(status string) { line("status", status) },
			func(done, total int64) { line("progress", fmt.Sprintf("%d %d", done, total)) },
		)
		if err != nil {
			if h.Ollamad.ModelReady(r.Context()) {
				line("done", "0")
				return
			}
			if h.Ollamad.Pulling() {
				h.streamOllamaProgress(r.Context(), h.Ollamad.Pulling, func() bool { return h.Ollamad.ModelReady(r.Context()) }, line)
				return
			}
			line("error", err.Error())
			line("done", "1")
			return
		}
		line("done", "0")
		return
	}

	body, _ := json.Marshal(map[string]any{"name": embedModel, "stream": true})
	req, _ := http.NewRequestWithContext(r.Context(), http.MethodPost, ollamaBaseURL+"/api/pull", strings.NewReader(string(body)))
	req.Header.Set("Content-Type", "application/json")
	resp, err := (&http.Client{Timeout: 10 * time.Minute}).Do(req)
	if err != nil {
		line("error", "cannot reach Ollama: "+err.Error())
		line("done", "1")
		return
	}
	defer resp.Body.Close()
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 1<<20), 1<<20)
	for scanner.Scan() {
		var msg struct {
			Status string `json:"status"`
			Error  string `json:"error"`
		}
		if json.Unmarshal(scanner.Bytes(), &msg) == nil {
			if msg.Error != "" {
				line("error", msg.Error)
				line("done", "1")
				return
			}
			if msg.Status != "" {
				line("status", msg.Status)
			}
		}
	}
	line("done", "0")
}

func (h *DashboardHandler) streamOllamaProgress(ctx context.Context, active func() bool, complete func() bool, line func(k, v string)) {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		if h.Ollamad != nil {
			if status := h.Ollamad.PullStatus(); h.Ollamad.Pulling() && status != "" {
				line("status", status)
			}
			if done, total := h.Ollamad.Progress(); total > 0 {
				line("progress", fmt.Sprintf("%d %d", done, total))
			}
		}
		if !active() {
			if complete() {
				line("done", "0")
			} else {
				line("error", "operation did not complete")
				line("done", "1")
			}
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// reembedJob is the live state of the SERVER-SIDE background re-embed job. It is
// intentionally decoupled from any HTTP request: a re-embed of thousands of
// memories takes minutes, and tying it to a streaming response made it die on any
// client hiccup (backgrounded tab, throttling, network blip) — which then
// cancelled the server loop via the request context. The job now runs on a
// background context and the frontend polls handleEmbeddingsReembedProgress.
type reembedJob struct {
	countsMu  sync.Mutex // order store reads and publication, independently of progress
	mu        sync.Mutex
	running   bool
	done      int // successfully embedded this run
	skipped   int // couldn't embed (undecryptable / empty / embed error) — tagged so they leave the set
	total     int // memories needing embedding at the start of the run
	errMsg    string
	startedAt time.Time
	provider  Embedder // target provider captured when the job starts
	target    string   // provider stamp written by this migration
}

func (j *reembedJob) snapshot() map[string]any {
	j.mu.Lock()
	defer j.mu.Unlock()
	m := map[string]any{
		"running": j.running,
		"done":    j.done,
		"skipped": j.skipped,
		"total":   j.total,
		"error":   j.errMsg,
		"target":  j.target,
	}
	// ETA from the observed rate (processed / elapsed). Only meaningful while
	// running with some progress; the client shows it as "~N min left".
	processed := j.done + j.skipped
	if j.running && processed > 0 && !j.startedAt.IsZero() {
		elapsed := time.Since(j.startedAt).Seconds()
		if elapsed > 0 {
			rate := float64(processed) / elapsed // items/sec
			remaining := j.total - processed
			if rate > 0 && remaining > 0 {
				m["eta_seconds"] = int(float64(remaining) / rate)
			}
			m["elapsed_seconds"] = int(elapsed)
		}
	}
	return m
}

// handleEmbeddingsReembed STARTS (or re-attaches to) the background re-embed job
// and returns its current snapshot immediately. Idempotent: if a job is already
// running, it returns that job's status instead of starting a second one.
// Requires the vault unlocked (it decrypts content + re-encrypts embeddings).
// Resumable: already-Ollama memories are skipped, so a re-run finishes an
// interrupted pass.
func (h *DashboardHandler) handleEmbeddingsReembed(w http.ResponseWriter, r *http.Request) {
	if h.VaultLocked.Load() {
		writeError(w, http.StatusForbidden, "unlock the vault before re-embedding")
		return
	}
	provider, ok := h.embedder.(embedding.Provider)
	if !ok || currentEmbedProvider(h.embedder) != embedProviderOllama {
		writeError(w, http.StatusPreconditionFailed, "switch Smart Memory to Ollama before re-embedding")
		return
	}
	if pinger, ok := provider.(embedding.Pinger); ok {
		if err := pinger.Ping(r.Context()); err != nil {
			writeError(w, http.StatusPreconditionFailed, "the active Ollama embedder is not available")
			return
		}
	} else if !provider.Ready() {
		writeError(w, http.StatusPreconditionFailed, "the active Ollama embedder is not ready")
		return
	}
	target := currentVectorSpace(h.embedder)
	if target == "" {
		writeError(w, http.StatusPreconditionFailed, "the active Ollama vector space is unknown")
		return
	}

	// The provider cutover happens first. Exact-space filtering may temporarily
	// reduce recall coverage during repair, but it can never mix vector spaces.
	if _, err := h.beginEmbeddingRepair(r.Context(), h.embedder, target); err != nil {
		writeError(w, http.StatusInternalServerError, "start embedding migration: "+err.Error())
		return
	}

	writeJSONResp(w, http.StatusOK, h.reembed.snapshot())
}

// A late watchdog result must not overwrite a newer post-repair snapshot.
// Failed reads leave the last known health intact; a subsequent idle check
// refreshes it even when there is nothing left to migrate.
func (h *DashboardHandler) embeddingRepairCounts(ctx context.Context) (map[string]int, error) {
	h.reembed.countsMu.Lock()
	defer h.reembed.countsMu.Unlock()
	counts, err := h.store.CountMemoriesByProvider(ctx)
	if err == nil && h.OnEmbeddingSpaceCounts != nil {
		h.OnEmbeddingSpaceCounts(counts)
	}
	return counts, err
}

// StartEmbeddingRepairIfNeeded quietly heals vectorless memories on an already
// semantic node. MCP intentionally preserves observations during a transient
// embedder outage by committing them without a vector; requiring a human to
// revisit setup afterward leaves a permanent "Finish setup" banner. Startup,
// startup and vault unlock call this idempotent helper so those rows converge
// automatically as soon as the selected provider and plaintext are available.
func (h *DashboardHandler) StartEmbeddingRepairIfNeeded(ctx context.Context) (bool, error) {
	if h.VaultLocked.Load() {
		return false, nil
	}
	target := currentVectorSpace(h.embedder)
	if target == "" {
		return false, nil
	}
	if !h.activeEmbedderReady(ctx) {
		return false, nil
	}
	counts, err := h.embeddingRepairCounts(ctx)
	if err != nil {
		return false, err
	}
	pending := 0
	for provider, count := range counts {
		if provider != target && provider != "skipped" {
			pending += count
		}
	}
	if pending == 0 {
		return false, nil
	}
	return h.beginEmbeddingRepair(ctx, h.embedder, target)
}

// beginEmbeddingRepair starts the shared re-embed worker exactly once.
func (h *DashboardHandler) beginEmbeddingRepair(ctx context.Context, provider Embedder, target string) (bool, error) {
	h.reembed.mu.Lock()
	if h.reembed.running {
		runningTarget := h.reembed.target
		h.reembed.mu.Unlock()
		if runningTarget != target {
			return false, fmt.Errorf("embedding migration to %s is already running", runningTarget)
		}
		return false, nil
	}
	// Retry previously-errored embeds by clearing the 'error' tag back to '' so
	// they re-enter the work set this run (transient failures aren't stuck forever).
	if _, err := h.store.ResetErroredEmbeddings(ctx); err != nil {
		h.reembed.mu.Unlock()
		return false, fmt.Errorf("reset errored embeddings: %w", err)
	}
	counts, err := h.embeddingRepairCounts(ctx)
	if err != nil {
		h.reembed.mu.Unlock()
		return false, fmt.Errorf("count embedding providers: %w", err)
	}
	total := 0
	for current, count := range counts {
		if current != target && current != "skipped" {
			total += count
		}
	}
	if total == 0 {
		h.reembed.mu.Unlock()
		return false, nil
	}
	h.reembed.running = true
	h.reembed.done, h.reembed.skipped, h.reembed.total, h.reembed.errMsg = 0, 0, total, ""
	h.reembed.startedAt = time.Now()
	h.reembed.provider, h.reembed.target = provider, target
	h.reembed.mu.Unlock()

	h.runBackground(h.runReembed)
	return true, nil
}

// handleEmbeddingsReembedProgress returns the background job's current snapshot.
func (h *DashboardHandler) handleEmbeddingsReembedProgress(w http.ResponseWriter, r *http.Request) {
	writeJSONResp(w, http.StatusOK, h.reembed.snapshot())
}

type unreadableMemoryIDLister interface {
	ListUnreadableMemoryIDs(context.Context, string, int) ([]string, int, error)
}

const governedUnreadableDeprecationBatchSize = 8

// handleEmbeddingsDeprecateUnreadable retires only memories marked unreadable.
// From app-v23 onward every lifecycle transition is consensus-backed: editing
// SQLite alone would make the serving projection disagree with the chain and
// could quarantine an otherwise healthy CEREBRUM after the next audit.
func (h *DashboardHandler) handleEmbeddingsDeprecateUnreadable(w http.ResponseWriter, r *http.Request) {
	if !h.isCEREBRUMOperatorRequest(r) {
		writeCEREBRUMOperatorForbidden(w, "Deprecating unreadable memories requires operator authority.")
		return
	}
	if h.appV23IsActive() {
		actor, ok := h.requireAppV23ControlActor(w, r, true)
		if !ok {
			return
		}
		lister, ok := h.store.(unreadableMemoryIDLister)
		if !ok {
			writeError(w, http.StatusNotImplemented,
				"this storage backend cannot enumerate unreadable memories safely")
			return
		}
		cursor := strings.TrimSpace(r.URL.Query().Get("cursor"))
		ids, total, err := lister.ListUnreadableMemoryIDs(
			r.Context(), cursor, governedUnreadableDeprecationBatchSize,
		)
		if err != nil {
			writeError(w, http.StatusInternalServerError,
				"list unreadable memories: "+err.Error())
			return
		}
		submitted := 0
		deprecated := 0
		nextCursor := ""
		for _, id := range ids {
			forgetTx := &tx.ParsedTx{
				Type:      tx.TxTypeMemoryChallenge,
				Timestamp: time.Now(),
				MemoryChallenge: &tx.MemoryChallenge{
					MemoryID: id,
					Reason:   "governed deprecation of unreadable encrypted memory",
				},
			}
			if _, _, _, err := h.signAndBroadcastCommit(forgetTx, actor.Key); err != nil {
				// FIRST: fenced/quiesced means this batch step was never signed
				// or sent — 503 "not sent, retry with the same cursor", never a
				// consensus verdict. The counts stay in the body so the operator
				// keeps the progress the batch really made.
				if signerHeldNotSent(err) {
					w.Header().Set("Retry-After", strconv.Itoa(fencedSignerRetryAfterSeconds))
					writeJSONResp(w, http.StatusServiceUnavailable, map[string]any{
						"ok": false,
						"error": "not sent: the signing key is waiting for confirmation of an earlier " +
							"submission whose outcome was lost; nothing was signed or broadcast for this " +
							"step, and nothing needs undoing. Try again shortly.",
						"submitted":            submitted,
						"deprecated":           deprecated,
						"remaining_unreadable": max(0, total-deprecated),
						"next_cursor":          nextCursor,
					})
					return
				}
				writeJSONResp(w, http.StatusBadGateway, map[string]any{
					"ok":                   false,
					"error":                "consensus stopped the unreadable-memory retirement: " + err.Error(),
					"submitted":            submitted,
					"deprecated":           deprecated,
					"remaining_unreadable": max(0, total-deprecated),
					"next_cursor":          nextCursor,
				})
				return
			}
			submitted++
			nextCursor = id
			record, getErr := h.store.GetMemory(r.Context(), id)
			if getErr == nil && record.Status == memory.StatusDeprecated {
				deprecated++
			}
			if h.SSE != nil {
				h.SSE.Broadcast(SSEEvent{Type: EventForget, MemoryID: id})
			}
		}
		continuationRequired :=
			len(ids) == governedUnreadableDeprecationBatchSize &&
				total-deprecated > 0
		if !continuationRequired {
			nextCursor = ""
		}
		writeJSONResp(w, http.StatusOK, map[string]any{
			"submitted":             submitted,
			"deprecated":            deprecated,
			"remaining_unreadable":  max(0, total-deprecated),
			"continuation_required": continuationRequired,
			"next_cursor":           nextCursor,
		})
		return
	}
	n, err := h.store.DeprecateUnreadableMemories(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, "deprecate unreadable: "+err.Error())
		return
	}
	if n > 0 {
		h.SSE.Broadcast(SSEEvent{Type: EventForget})
	}
	writeJSONResp(w, http.StatusOK, map[string]any{"deprecated": n})
}

// runReembed is the background worker. It uses context.Background() so it is NOT
// tied to the triggering request — the operator can close the modal, background
// the tab, or lose the connection and the job keeps going.
func (h *DashboardHandler) runReembed(ctx context.Context) {
	defer func() {
		// Partial repairs may leave foreign rows. Recount before exposing
		// completion; never infer readiness from the worker's counters.
		if h.OnEmbeddingSpaceCounts != nil && ctx.Err() == nil {
			_, _ = h.embeddingRepairCounts(ctx)
		}
		h.reembed.mu.Lock()
		h.reembed.running = false
		h.reembed.mu.Unlock()
	}()

	h.reembed.mu.Lock()
	provider, target := h.reembed.provider, h.reembed.target
	h.reembed.mu.Unlock()
	if provider == nil || target == "" {
		h.reembed.mu.Lock()
		h.reembed.errMsg = "embedding migration target is unavailable"
		h.reembed.mu.Unlock()
		return
	}
	fail := func(msg string) {
		h.reembed.mu.Lock()
		h.reembed.errMsg = msg
		h.reembed.mu.Unlock()
	}
	// markUnreadable: content can't be read (undecryptable / empty) — a deprecation
	// candidate. markErrored: content IS readable but the embed failed (retryable),
	// kept distinct so it's never deprecated. Both tag the row so it leaves the ''
	// work set and the loop converges. A FAILED tag write is returned so the caller
	// stops rather than re-fetching the same untagged row forever.
	markUnreadable := func(id string) error {
		if err := h.store.MarkMemoryEmbeddingSkipped(ctx, id); err != nil {
			return err
		}
		h.reembed.mu.Lock()
		h.reembed.skipped++
		h.reembed.mu.Unlock()
		return nil
	}
	markErrored := func(id string) error {
		if err := h.store.MarkMemoryEmbeddingError(ctx, id); err != nil {
			return err
		}
		h.reembed.mu.Lock()
		h.reembed.skipped++
		h.reembed.mu.Unlock()
		return nil
	}
	for {
		// Each call returns the NEXT batch of still-untagged memories; every one is
		// tagged below (ollama / skipped / error), so the set converges to empty.
		// ListMemoriesForReembed returns an error if the vault key is unavailable
		// (locked mid-run), so we never mis-tag readable memories as unreadable.
		mems, err := h.store.ListMemoriesForReembed(ctx, target, reembedPageSize)
		if err != nil {
			fail("list memories: " + err.Error())
			return
		}
		if len(mems) == 0 {
			return // no more work — converged
		}
		readableIndexes := make([]int, 0, len(mems))
		texts := make([]string, 0, len(mems))
		for i, m := range mems {
			var tagErr error
			// Unreadable: undecryptable (vault-key mismatch) or empty content.
			if !m.Decryptable || strings.TrimSpace(m.Content) == "" {
				tagErr = markUnreadable(m.MemoryID)
			} else {
				readableIndexes = append(readableIndexes, i)
				texts = append(texts, m.Content)
			}
			if tagErr != nil {
				// A tag write failed — the row stays untagged and would be re-fetched
				// forever. Stop with a visible error instead of spinning.
				fail("tag write failed: " + tagErr.Error())
				return
			}
		}
		vectors, embedErrs := embedBestEffort(ctx, provider, texts)
		var outageErr error
		for i, memoryIndex := range readableIndexes {
			m := mems[memoryIndex]
			var tagErr error
			if embedErrs[i] != nil {
				// embedBestEffort stops at local saturation. Keep this row and
				// the unattempted suffix eligible for the next repair pass.
				if errors.Is(embedErrs[i], embedding.ErrProviderBusy) {
					fail("embedding provider busy; repair deferred")
					return
				}
				if embedding.IsProviderUnavailable(embedErrs[i]) && outageErr == nil {
					outageErr = embedErrs[i]
				}
				tagErr = markErrored(m.MemoryID)
			} else if upErr := h.store.UpdateMemoryEmbedding(ctx, m.MemoryID, vectors[i], target); upErr != nil {
				tagErr = markErrored(m.MemoryID)
			} else {
				h.reembed.mu.Lock()
				h.reembed.done++
				h.reembed.mu.Unlock()
			}
			if tagErr != nil {
				fail("tag write failed: " + tagErr.Error())
				return
			}
		}
		if outageErr != nil {
			fail("embedding provider unavailable; repair deferred: " + outageErr.Error())
			return
		}
	}
}

// handleEmbeddingsRecoverPreview reports how many unreadable memories a given OLD
// recovery key can decrypt — WITHOUT mutating anything — so the operator can
// confirm the key is right before committing.
func (h *DashboardHandler) handleEmbeddingsRecoverPreview(w http.ResponseWriter, r *http.Request) {
	h.recoverOrphans(w, r, true)
}

// handleEmbeddingsRecover re-keys every unreadable memory the supplied old recovery
// key can decrypt: decrypts with the old key, re-encrypts under the LIVE vault in
// place, and clears embedding_provider so it re-embeds. Single key per call — run
// again with another old key for whatever remains.
func (h *DashboardHandler) handleEmbeddingsRecover(w http.ResponseWriter, r *http.Request) {
	h.recoverOrphans(w, r, false)
}

func (h *DashboardHandler) recoverOrphans(w http.ResponseWriter, r *http.Request, dryRun bool) {
	if h.VaultLocked.Load() {
		writeError(w, http.StatusForbidden, "unlock the vault before recovering memories")
		return
	}
	var body struct {
		RecoveryKey string `json:"recovery_key"`
	}
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	if body.RecoveryKey == "" {
		writeError(w, http.StatusBadRequest, "recovery_key is required")
		return
	}
	oldVault, err := vault.FromDataKey(body.RecoveryKey)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid recovery key format") // don't echo key bytes
		return
	}
	n, err := h.store.RekeyUnreadableMemories(r.Context(), oldVault, dryRun)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "recover: "+err.Error())
		return
	}
	counts, _ := h.store.CountMemoriesByProvider(r.Context())
	resp := map[string]any{
		"remaining_unreadable": counts["skipped"], // still-unreadable (try another key)
	}
	if dryRun {
		resp["decryptable"] = n // how many THIS key can recover
	} else {
		resp["recovered"] = n
		if n > 0 {
			h.SSE.Broadcast(SSEEvent{Type: EventForget}) // recovered content appears in views
			// The recovered rows re-entered the re-embed work set (their
			// embedding_provider was cleared). On a semantic node, actually
			// start the background job so the "queued for re-embedding" copy
			// is true - otherwise they sit unembedded until someone finds the
			// Settings CTA. Same guarded start as handleEmbeddingsReembed.
			if started, _ := h.StartEmbeddingRepairIfNeeded(r.Context()); started {
				resp["reembed_started"] = true
			}
		}
	}
	writeJSONResp(w, http.StatusOK, resp)
}

func (h *DashboardHandler) embeddingOllamaRunning(ctx context.Context) bool {
	if h.Ollamad != nil {
		return h.Ollamad.Probe(ctx)
	}
	return ollamaRunning(ctx)
}

func (h *DashboardHandler) embeddingOllamaHasModel(ctx context.Context) bool {
	if h.Ollamad != nil {
		return h.Ollamad.ModelReady(ctx)
	}
	return ollamaHasModel(ctx, embedModel)
}

// activeEmbedderReady checks the provider actually selected by the node. The
// managed Ollama probes above intentionally describe the future default during
// hash-mode setup; using them for an active custom model would probe the wrong
// URL/model and strand automatic repair forever.
func (h *DashboardHandler) activeEmbedderReady(ctx context.Context) bool {
	provider, ok := h.embedder.(embedding.Provider)
	if !ok {
		return false
	}
	if pinger, ok := provider.(embedding.Pinger); ok {
		return pinger.Ping(ctx) == nil
	}
	return provider.Ready()
}

// handleEmbeddingsEnable switches the node's embedding provider to Ollama in
// config and restarts so every consumer (the /v1/embed endpoint, import, search)
// picks it up. After restart the active Ollama provider repairs rows into its
// exact vector space; reads remain provider-filtered throughout.
func (h *DashboardHandler) handleEmbeddingsEnable(w http.ResponseWriter, r *http.Request) {
	h.persistEmbeddingProvider(w, r, embedProviderOllama)
}

func (h *DashboardHandler) handleEmbeddingsProvider(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Provider string `json:"provider"`
	}
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	if body.Provider != "hash" && body.Provider != embedProviderOllama {
		writeError(w, http.StatusBadRequest, "provider must be ollama or hash")
		return
	}
	if body.Provider == embedProviderOllama &&
		(!h.embeddingOllamaRunning(r.Context()) || !h.embeddingOllamaHasModel(r.Context())) {
		writeError(w, http.StatusPreconditionFailed, "set up the Ollama memory model before selecting it")
		return
	}
	h.persistEmbeddingProvider(w, r, body.Provider)
}

func (h *DashboardHandler) persistEmbeddingProvider(w http.ResponseWriter, r *http.Request, provider string) {
	if h.SetEmbeddingProvider == nil {
		writeError(w, http.StatusServiceUnavailable, "embedding switch not available on this node")
		return
	}
	if err := h.SetEmbeddingProvider(provider); err != nil {
		writeError(w, http.StatusInternalServerError, "save embedding provider: "+err.Error())
		return
	}
	semantic := provider == embedProviderOllama
	modeName := "Basic memory"
	if semantic {
		modeName = "Smart memory"
	}
	// The provider switch is persisted above; a restart just makes every
	// consumer pick it up. Where an in-process restart isn't supported (Windows
	// has no exec(2)), tell the operator to relaunch manually instead of
	// pretending to restart and silently doing nothing. Every manual
	// instruction below goes through manualRestartAdvice: a fenced signing key
	// makes "quit and relaunch" the action that loses a transaction, and this
	// handler once told the operator to take it AFTER the restart veto had
	// fired (see the error branch).
	if !restartInProcessSupported() {
		writeJSONResp(w, http.StatusOK, map[string]any{
			"ok":               true,
			"restart_required": true,
			"message":          modeName + " is selected. " + manualRestartAdvice("Quit SAGE and relaunch it to finish switching."),
		})
		return
	}
	if h.RequestRestart == nil {
		writeJSONResp(w, http.StatusOK, map[string]any{
			"ok": true, "restart_required": true,
			"message": modeName + " is selected. " + manualRestartAdvice("Fully quit SAGE and open it again to finish switching."),
		})
		return
	}
	if err := h.RequestRestart(); err != nil {
		// The setting IS persisted; only the automatic restart was refused. A
		// 503 here makes the frontend throw a bare "HTTP 503" and discard the
		// guidance, so answer 200 like the sibling restart_required branches —
		// but the MESSAGE must not paper over WHY it was refused. This error is
		// routinely the signer-fence restart veto, and the previous text
		// swallowed it and told the operator to quit and relaunch by hand: the
		// exact action the veto exists to refuse, recommended at the exact
		// moment it was known to be unsafe. manualRestartAdvice re-reads the
		// veto and swaps the instruction for the hold notice while it stands.
		writeJSONResp(w, http.StatusOK, map[string]any{
			"ok": true, "restart_required": true,
			"message": modeName + " is saved. " + manualRestartAdvice(
				"SAGE could not restart cleanly — fully quit and reopen it."),
		})
		return
	}
	writeJSONResp(w, http.StatusAccepted, map[string]any{"ok": true, "status": "draining", "provider": provider, "message": "Switching the memory engine and restarting cleanly…"})
}

// ollamaRunning reports whether the local Ollama daemon answers /api/tags.
func ollamaRunning(ctx context.Context) bool {
	cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(cctx, http.MethodGet, ollamaBaseURL+"/api/tags", nil)
	resp, err := (&http.Client{}).Do(req)
	if err != nil {
		return false
	}
	_ = resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

// ollamaHasModel reports whether the given model is pulled locally.
func ollamaHasModel(ctx context.Context, model string) bool {
	cctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(cctx, http.MethodGet, ollamaBaseURL+"/api/tags", nil)
	resp, err := (&http.Client{}).Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	var tags struct {
		Models []struct {
			Name string `json:"name"`
		} `json:"models"`
	}
	if json.NewDecoder(resp.Body).Decode(&tags) != nil {
		return false
	}
	for _, m := range tags.Models {
		// Ollama tags look like "nomic-embed-text:latest"; match the base name.
		if m.Name == model || strings.HasPrefix(m.Name, model+":") {
			return true
		}
	}
	return false
}
