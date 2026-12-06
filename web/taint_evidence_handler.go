package web

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/l33tdawg/sage/internal/store"
)

const taintEvidenceJSONBodyLimit = 2 << 20

type taintEvidenceConfigRequest struct {
	Domain        string `json:"domain"`
	Enabled       *bool  `json:"enabled"`
	MaxBytes      int64  `json:"max_bytes"`
	MaxItems      int64  `json:"max_items"`
	MaxAgeSeconds int64  `json:"max_age_seconds"`
}

type taintEvidenceConfigResponse struct {
	Domain        string `json:"domain"`
	Enabled       bool   `json:"enabled"`
	MaxBytes      int64  `json:"max_bytes,omitempty"`
	MaxItems      int64  `json:"max_items,omitempty"`
	MaxAgeSeconds int64  `json:"max_age_seconds,omitempty"`
	Items         int64  `json:"items"`
	Bytes         int64  `json:"bytes"`
	References    int64  `json:"references"`
	Pinned        int64  `json:"pinned"`
}

type taintEvidenceUploadRequest struct {
	Domain     string `json:"domain"`
	DecisionID string `json:"decision_id"`
	Evidence   string `json:"evidence_base64"`
}

type taintEvidenceMutationResponse struct {
	Domain  string                   `json:"domain"`
	Digest  string                   `json:"digest,omitempty"`
	Deleted bool                     `json:"deleted,omitempty"`
	Usage   store.TaintEvidenceUsage `json:"usage"`
}

func (h *DashboardHandler) RegisterAmidTaintEvidenceRoutes(r chi.Router) {
	if h.TaintEvidenceStore == nil {
		return
	}
	r.With(h.authMiddleware, h.cerebrumOperatorGate).
		Get("/v1/dashboard/memory/taint/evidence/config", h.handleGetTaintEvidenceConfig)
	r.With(h.authMiddleware, h.cerebrumOperatorGate).
		Put("/v1/dashboard/memory/taint/evidence/config", h.handlePutTaintEvidenceConfig)
	r.With(h.authMiddleware, h.cerebrumOperatorGate).
		Post("/v1/dashboard/memory/taint/evidence", h.handleUploadTaintEvidence)
	r.With(h.authMiddleware, h.cerebrumOperatorGate).
		Get("/v1/dashboard/memory/taint/evidence", h.handleGetTaintEvidence)
	r.With(h.authMiddleware, h.cerebrumOperatorGate).
		Delete("/v1/dashboard/memory/taint/evidence", h.handleDeleteTaintEvidence)
}

func (h *DashboardHandler) taintEvidenceStoreForOperator(
	w http.ResponseWriter,
) (store.TaintEvidenceStore, bool) {
	if !h.appV23IsActive() {
		writeError(w, http.StatusConflict, "taint evidence requires app-v23 access control")
		return nil, false
	}
	if h.TaintEvidenceStore != nil {
		return h.TaintEvidenceStore, true
	}
	evidenceStore, ok := h.store.(store.TaintEvidenceStore)
	if !ok {
		writeError(w, http.StatusNotImplemented, "this store does not support node-local taint evidence retention")
		return nil, false
	}
	return evidenceStore, true
}

func (h *DashboardHandler) authorizeTaintEvidenceDomain(
	w http.ResponseWriter,
	r *http.Request,
	domain string,
) bool {
	if err := store.ValidateAppV23DomainName(domain); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return false
	}
	actor, reasonCode, message := h.appV23ResolveControlActor(r)
	if actor == nil {
		writeJSONResp(w, http.StatusForbidden, map[string]any{
			"ok": false, "code": reasonCode, "error": message,
		})
		return false
	}
	if actor.IsRoot {
		return true
	}
	owner, err := h.BadgerStore.GetDomainOwner(domain)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "domain ownership is unavailable")
		return false
	}
	if owner != actor.ID {
		writeError(w, http.StatusForbidden, "taint evidence requires the exact domain owner or current Root")
		return false
	}
	return true
}

func decodeTaintEvidenceJSON(w http.ResponseWriter, r *http.Request, dst any) error {
	r.Body = http.MaxBytesReader(w, r.Body, taintEvidenceJSONBodyLimit)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dst); err != nil {
		return fmt.Errorf("invalid request body: %w", err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return errors.New("request body must contain exactly one JSON object")
	}
	return nil
}

func writeTaintEvidenceStoreError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, store.ErrTaintEvidenceInvalid):
		writeError(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, store.ErrTaintEvidenceDisabled):
		writeError(w, http.StatusConflict, err.Error())
	case errors.Is(err, store.ErrTaintEvidenceNotFound):
		writeError(w, http.StatusNotFound, err.Error())
	case errors.Is(err, store.ErrTaintEvidenceQuota):
		writeError(w, http.StatusTooManyRequests, err.Error())
	case errors.Is(err, store.ErrTaintEvidenceConflict):
		writeError(w, http.StatusConflict, err.Error())
	case errors.Is(err, store.ErrTaintEvidenceVaultRequired),
		errors.Is(err, store.ErrTaintEvidenceCorrupt):
		writeError(w, http.StatusServiceUnavailable, err.Error())
	default:
		writeError(w, http.StatusInternalServerError, err.Error())
	}
}

func (h *DashboardHandler) writeTaintEvidenceConfig(
	w http.ResponseWriter,
	r *http.Request,
	domain string,
	evidenceStore store.TaintEvidenceStore,
) {
	retention, enabled, err := evidenceStore.GetTaintEvidenceRetention(r.Context(), domain)
	if err != nil {
		writeTaintEvidenceStoreError(w, err)
		return
	}
	usage, err := evidenceStore.TaintEvidenceUsage(r.Context(), domain)
	if err != nil {
		writeTaintEvidenceStoreError(w, err)
		return
	}
	response := taintEvidenceConfigResponse{
		Domain: domain, Enabled: enabled,
		Items: usage.Items, Bytes: usage.Bytes,
		References: usage.References, Pinned: usage.Pinned,
	}
	if enabled {
		response.MaxBytes = retention.MaxBytes
		response.MaxItems = retention.MaxItems
		response.MaxAgeSeconds = int64(retention.MaxAge / time.Second)
	}
	writeJSONResp(w, http.StatusOK, response)
}

func (h *DashboardHandler) handleGetTaintEvidenceConfig(w http.ResponseWriter, r *http.Request) {
	domain := strings.TrimSpace(r.URL.Query().Get("domain"))
	if !h.authorizeTaintEvidenceDomain(w, r, domain) {
		return
	}
	evidenceStore, ok := h.taintEvidenceStoreForOperator(w)
	if !ok {
		return
	}
	h.writeTaintEvidenceConfig(w, r, domain, evidenceStore)
}

func (h *DashboardHandler) handlePutTaintEvidenceConfig(w http.ResponseWriter, r *http.Request) {
	var request taintEvidenceConfigRequest
	if err := decodeTaintEvidenceJSON(w, r, &request); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	request.Domain = strings.TrimSpace(request.Domain)
	if !h.authorizeTaintEvidenceDomain(w, r, request.Domain) {
		return
	}
	if request.Enabled == nil {
		writeError(w, http.StatusBadRequest, "enabled is required")
		return
	}
	evidenceStore, ok := h.taintEvidenceStoreForOperator(w)
	if !ok {
		return
	}
	now := time.Now().UTC()
	if !*request.Enabled {
		if err := evidenceStore.DisableTaintEvidenceDomain(r.Context(), request.Domain, now); err != nil {
			writeTaintEvidenceStoreError(w, err)
			return
		}
		h.writeTaintEvidenceConfig(w, r, request.Domain, evidenceStore)
		return
	}
	if request.MaxAgeSeconds <= 0 ||
		request.MaxAgeSeconds > int64(store.MaxTaintEvidenceAge/time.Second) {
		writeTaintEvidenceStoreError(w, store.ErrTaintEvidenceInvalid)
		return
	}
	retention := store.TaintEvidenceRetention{
		MaxBytes: request.MaxBytes,
		MaxItems: request.MaxItems,
		MaxAge:   time.Duration(request.MaxAgeSeconds) * time.Second,
	}
	if err := evidenceStore.ConfigureTaintEvidenceDomain(
		r.Context(), request.Domain, retention, now,
	); err != nil {
		writeTaintEvidenceStoreError(w, err)
		return
	}
	h.writeTaintEvidenceConfig(w, r, request.Domain, evidenceStore)
}

func (h *DashboardHandler) handleUploadTaintEvidence(w http.ResponseWriter, r *http.Request) {
	var request taintEvidenceUploadRequest
	if err := decodeTaintEvidenceJSON(w, r, &request); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	request.Domain = strings.TrimSpace(request.Domain)
	request.DecisionID = strings.TrimSpace(request.DecisionID)
	if !h.authorizeTaintEvidenceDomain(w, r, request.Domain) {
		return
	}
	evidence, err := base64.StdEncoding.DecodeString(request.Evidence)
	if err != nil {
		writeError(w, http.StatusBadRequest, "evidence_base64 is not canonical standard base64")
		return
	}
	evidenceStore, ok := h.taintEvidenceStoreForOperator(w)
	if !ok {
		return
	}
	digest, err := evidenceStore.PutTaintEvidence(
		r.Context(), request.Domain, request.DecisionID, evidence, time.Now().UTC(),
	)
	if err != nil {
		writeTaintEvidenceStoreError(w, err)
		return
	}
	usage, err := evidenceStore.TaintEvidenceUsage(r.Context(), request.Domain)
	if err != nil {
		writeTaintEvidenceStoreError(w, err)
		return
	}
	writeJSONResp(w, http.StatusCreated, taintEvidenceMutationResponse{
		Domain: request.Domain, Digest: digest, Usage: usage,
	})
}

func (h *DashboardHandler) handleGetTaintEvidence(w http.ResponseWriter, r *http.Request) {
	domain := strings.TrimSpace(r.URL.Query().Get("domain"))
	digest := strings.TrimSpace(r.URL.Query().Get("digest"))
	if !h.authorizeTaintEvidenceDomain(w, r, domain) {
		return
	}
	evidenceStore, ok := h.taintEvidenceStoreForOperator(w)
	if !ok {
		return
	}
	evidence, err := evidenceStore.GetTaintEvidence(
		r.Context(), domain, digest, time.Now().UTC(),
	)
	if err != nil {
		writeTaintEvidenceStoreError(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Disposition", "attachment; filename=taint-evidence-"+digest)
	w.Header().Set("X-SAGE-Evidence-Digest", digest)
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	//nolint:gosec // G705: exact operator-requested encrypted evidence bytes, not HTML.
	_, _ = w.Write(evidence)
}

func (h *DashboardHandler) handleDeleteTaintEvidence(w http.ResponseWriter, r *http.Request) {
	domain := strings.TrimSpace(r.URL.Query().Get("domain"))
	digest := strings.TrimSpace(r.URL.Query().Get("digest"))
	if !h.authorizeTaintEvidenceDomain(w, r, domain) {
		return
	}
	evidenceStore, ok := h.taintEvidenceStoreForOperator(w)
	if !ok {
		return
	}
	deleted, err := evidenceStore.DeleteTaintEvidence(r.Context(), domain, digest)
	if err != nil {
		writeTaintEvidenceStoreError(w, err)
		return
	}
	if !deleted {
		writeError(w, http.StatusNotFound, store.ErrTaintEvidenceNotFound.Error())
		return
	}
	usage, err := evidenceStore.TaintEvidenceUsage(r.Context(), domain)
	if err != nil {
		writeTaintEvidenceStoreError(w, err)
		return
	}
	writeJSONResp(w, http.StatusOK, taintEvidenceMutationResponse{
		Domain: domain, Digest: digest, Deleted: true, Usage: usage,
	})
}
