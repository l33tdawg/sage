package web

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/l33tdawg/sage/internal/embedding"
)

// rerankerSetter is implemented by SQLiteStore: hot-swap the optional
// cross-encoder reranker on the live recall path WITHOUT a restart. The
// reranker is off-consensus (it only reorders recall candidates), so swapping
// it never touches chain state.
type rerankerSetter interface {
	SetReranker(r embedding.Reranker, oversample int)
}

// rerankerSettingsView is the GET/POST shape for the Settings > Engine reranker
// control. Kind selects the endpoint dialect: "tei" (default) or "llamacpp"
// (the managed sidecar). The Settings form omits it, so keep the managed
// dialect for its own server and default to TEI for other endpoints.
type rerankerSettingsView struct {
	Enabled bool   `json:"enabled"`
	URL     string `json:"url"`
	Model   string `json:"model"`
	Kind    string `json:"kind,omitempty"`
}

// handleGetReranker returns the current reranker configuration. It reports the
// live store state (RerankerInfo), then lets persisted preferences override it
// so an operator's on/off choice made in the dashboard is what shows up.
func (h *DashboardHandler) handleGetReranker(w http.ResponseWriter, r *http.Request) {
	view := rerankerSettingsView{Model: "BAAI/bge-reranker-v2-m3"}
	if rp, ok := h.store.(rerankerInfoProvider); ok {
		en, m, u := rp.RerankerInfo()
		view.Enabled = en
		if m != "" {
			view.Model = m
		}
		view.URL = u
	}
	if h.prefStore != nil {
		if prefs, err := h.prefStore.GetAllPreferences(r.Context()); err == nil {
			if v, ok := prefs["reranker_enabled"]; ok {
				view.Enabled = v == "1" || v == "true"
			}
			if v, ok := prefs["reranker_url"]; ok && v != "" {
				view.URL = v
			}
			if v, ok := prefs["reranker_model"]; ok && v != "" {
				view.Model = v
			}
			if v, ok := prefs["reranker_kind"]; ok && v != "" {
				view.Kind = v
			}
		}
	}
	writeJSONResp(w, http.StatusOK, view)
}

// handleSaveReranker enables/disables + configures the reranker. The change is
// applied LIVE via SetReranker (no restart) and persisted to preferences so it
// survives a restart independent of the SAGE_RERANK_* env vars.
func (h *DashboardHandler) handleSaveReranker(w http.ResponseWriter, r *http.Request) {
	var req rerankerSettingsView
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	req.URL = strings.TrimSpace(req.URL)
	req.Model = strings.TrimSpace(req.Model)
	if req.Enabled && req.URL == "" {
		writeError(w, http.StatusBadRequest, "a reranker URL is required to enable the reranker")
		return
	}
	setter, ok := h.store.(rerankerSetter)
	if !ok {
		writeError(w, http.StatusNotImplemented, "reranker not supported on this store")
		return
	}
	if !h.beginRerankerChange(w) {
		return
	}
	defer h.rerankerMu.Unlock()

	cfg := embedding.ResolveRerankerConfig() // inherit default timeout + oversample
	cfg.Enabled = req.Enabled
	cfg.URL = req.URL
	cfg.Kind = strings.TrimSpace(strings.ToLower(req.Kind))
	if req.Model != "" {
		cfg.Model = req.Model
	}

	// Saving the existing managed server is not a transfer of ownership.
	// Keep its dialect and boot flag so a later disable still stops it.
	managed, keepManaged := false, false
	if h.prefStore != nil {
		owner, err := h.prefStore.GetPreference(r.Context(), "reranker_managed")
		if err != nil {
			writeError(w, http.StatusServiceUnavailable, "could not read managed reranker settings")
			return
		}
		managed = owner == "1"
		if managed && req.Enabled && h.Rerankd != nil {
			server := h.Rerankd.URL()
			base := strings.TrimRight(req.URL, "/")
			localhost := strings.Replace(server, "://127.0.0.1:", "://localhost:", 1)
			if strings.EqualFold(base, server) || strings.EqualFold(base, localhost) {
				keepManaged = true
				cfg.URL = server
				cfg.Kind = embedding.RerankKindLlamaCpp
			}
		}
	}

	// Verify before enabling: a URL that doesn't answer a trivial rerank call
	// would otherwise sit silently "On" while every recall falls back to RRF
	// ordering (the store degrades gracefully, so nothing else would surface
	// the misconfiguration). Turning OFF never probes.
	if keepManaged {
		// A retiring process can still answer raw HTTP requests. Only the
		// manager knows if the listener is eligible for reuse.
		if !h.Rerankd.Probe(r.Context()) {
			writeError(w, http.StatusServiceUnavailable, "managed reranker is not ready; try again when it finishes")
			return
		}
	} else if req.Enabled {
		probe := embedding.NewHTTPRerankerKind(cfg.URL, cfg.Model, cfg.Kind, 5*time.Second)
		probeCtx, cancel := context.WithTimeout(r.Context(), 6*time.Second)
		_, err := probe.Rerank(probeCtx, "sage reranker connection test", []string{"alpha", "beta"})
		cancel()
		if err != nil {
			writeError(w, http.StatusBadRequest, "reranker not reachable at that URL: "+err.Error())
			return
		}
	}

	// Probe the replacement first. Only after the old process has stopped
	// may we detach it, even if an off request kept the previous URL.
	if managed && !keepManaged && !h.stopManagedReranker(w) {
		return
	}

	// Hot-swap. BuildReranker returns nil when disabled or URL-less, which
	// SetReranker treats as "reranker off".
	setter.SetReranker(embedding.BuildReranker(cfg), cfg.Oversample)

	if h.prefStore != nil {
		enabledVal := "0"
		if req.Enabled {
			enabledVal = "1"
		}
		_ = h.prefStore.SetPreference(r.Context(), "reranker_enabled", enabledVal)
		_ = h.prefStore.SetPreference(r.Context(), "reranker_url", cfg.URL)
		_ = h.prefStore.SetPreference(r.Context(), "reranker_model", cfg.Model)
		_ = h.prefStore.SetPreference(r.Context(), "reranker_kind", cfg.Kind)
		if !keepManaged {
			_ = h.prefStore.SetPreference(r.Context(), "reranker_managed", "0")
		}
	}

	writeJSONResp(w, http.StatusOK, rerankerSettingsView{Enabled: req.Enabled, URL: cfg.URL, Model: cfg.Model, Kind: cfg.Kind})
}

// handleDetectReranker probes the conventional local reranker address so the
// dashboard can pre-fill the URL field instead of presenting a blank one. The
// candidate list is FIXED loopback addresses - no caller-supplied URL is
// accepted, so this is a convenience probe, not an SSRF surface. 127.0.0.1 is
// tried as well as localhost in case localhost resolves to ::1 while the
// reranker binds IPv4 only.
func (h *DashboardHandler) handleDetectReranker(w http.ResponseWriter, r *http.Request) {
	for _, u := range []string{"http://localhost:8081", "http://127.0.0.1:8081"} {
		rr := embedding.NewHTTPReranker(u, "BAAI/bge-reranker-v2-m3", 2*time.Second)
		ctx, cancel := context.WithTimeout(r.Context(), 2500*time.Millisecond)
		_, err := rr.Rerank(ctx, "sage reranker detect", []string{"alpha"})
		cancel()
		if err == nil {
			writeJSONResp(w, http.StatusOK, map[string]any{"found": true, "url": u})
			return
		}
	}
	writeJSONResp(w, http.StatusOK, map[string]any{"found": false})
}

// handleTestReranker probes a candidate reranker endpoint with a trivial rerank
// call so the operator can validate a URL before enabling it. It does NOT touch
// the live reranker.
func (h *DashboardHandler) handleTestReranker(w http.ResponseWriter, r *http.Request) {
	var req rerankerSettingsView
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	req.URL = strings.TrimSpace(req.URL)
	if req.URL == "" {
		writeError(w, http.StatusBadRequest, "a reranker URL is required to test")
		return
	}
	model := strings.TrimSpace(req.Model)
	if model == "" {
		model = "BAAI/bge-reranker-v2-m3"
	}
	rr := embedding.NewHTTPReranker(req.URL, model, 5*time.Second)
	ctx, cancel := context.WithTimeout(r.Context(), 6*time.Second)
	defer cancel()
	if _, err := rr.Rerank(ctx, "sage reranker connection test", []string{"alpha", "beta"}); err != nil {
		writeJSONResp(w, http.StatusOK, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	writeJSONResp(w, http.StatusOK, map[string]any{"ok": true})
}
