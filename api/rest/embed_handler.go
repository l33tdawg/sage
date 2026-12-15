package rest

import (
	"net/http"

	"github.com/l33tdawg/sage/internal/embedding"
)

// EmbedRequest is the request body for POST /v1/embed.
type EmbedRequest struct {
	Text string `json:"text"`
}

// EmbedResponse is the response body for POST /v1/embed.
type EmbedResponse struct {
	Embedding         []float32 `json:"embedding"`
	Model             string    `json:"model"`
	EmbeddingProvider string    `json:"embedding_provider"`
	Dimension         int       `json:"dimension"`
}

// EmbedInfoResponse describes the active embedding provider.
type EmbedInfoResponse struct {
	Semantic                     bool   `json:"semantic"`
	Provider                     string `json:"provider"`
	Dimension                    int    `json:"dimension"`
	Ready                        bool   `json:"ready"`
	SubmitEmbeddingAuthoritative bool   `json:"submit_embedding_authoritative"`
}

// vaultStatusReporter is satisfied by stores that can report whether content
// is encrypted at rest. SQLiteStore implements this; PostgresStore does not
// (it has its own data-at-rest story). We type-assert at request time so the
// REST package doesn't need to import the concrete sqlite type.
type vaultStatusReporter interface {
	VaultActive() bool
}

// handleEmbedInfo returns metadata about the active embedding provider.
// Clients use this to decide between vector similarity and FTS5 text search.
//
// v6.6.10: when the store reports vault-active (content encrypted at rest),
// FTS5 cannot text-index the data, so we MUST report semantic=true regardless
// of the embedder's actual capability. Otherwise MCP clients route to the
// /v1/memory/search FTS5 path and hit a hard "text search unavailable" error
// they cannot recover from. This pairs with the belt-and-braces retry in
// internal/mcp/tools.go that re-runs the semantic path if the FTS5 path
// returns the encryption marker (covers older nodes lying about semantic).
func (s *Server) handleEmbedInfo(w http.ResponseWriter, r *http.Request) {
	semantic := s.embedder.Semantic()
	provider := "hash"
	if semantic {
		// Default semantic name is "ollama" for backward compat with clients
		// that pre-date the multi-provider patch. Providers may override by
		// implementing the optional Named interface (e.g. openai-compatible).
		provider = "ollama"
		if named, ok := s.embedder.(embedding.Named); ok {
			if n := named.Name(); n != "" {
				provider = n
			}
		}
	}

	// Vault-active forces semantic-only mode. Even if no embedder is
	// configured (semantic=false from the embedder), we still report
	// semantic=true so callers don't take the FTS5 branch — the embed
	// call itself will fail with a clearer "embedder not configured"
	// error downstream rather than the cryptic vault-encrypted error
	// from SearchByText.
	if vsr, ok := s.store.(vaultStatusReporter); ok && vsr.VaultActive() {
		semantic = true
		if provider == "hash" {
			provider = "vault-encrypted"
		}
	}

	writeJSON(w, http.StatusOK, EmbedInfoResponse{
		Semantic:                     semantic,
		Provider:                     provider,
		Dimension:                    s.embedder.Dimension(),
		Ready:                        s.embedder.Ready(),
		SubmitEmbeddingAuthoritative: true,
	})
}

// handleEmbed generates a vector embedding via local Ollama.
// This allows agents to get embeddings from the SAGE network without
// running Ollama locally — fully sovereign, no cloud API calls.
func (s *Server) handleEmbed(w http.ResponseWriter, r *http.Request) {
	var req EmbedRequest
	if err := decodeJSON(r, &req); err != nil {
		writeProblem(w, http.StatusBadRequest, "Invalid request body", err.Error())
		return
	}

	if req.Text == "" {
		writeProblem(w, http.StatusBadRequest, "Missing text", "text field is required.")
		return
	}

	emb, err := s.embedder.Embed(r.Context(), embedding.BoundInput(req.Text))
	if err != nil {
		s.logger.Error().Err(err).Msg("failed to generate embedding")
		writeProblem(w, http.StatusServiceUnavailable, "Embedding unavailable",
			"Failed to generate embedding. Ollama may not be ready.")
		return
	}

	// Report the model the embedding was actually produced with. Providers
	// expose it via the optional embedding.Modeler interface (openai-compatible
	// returns its configured model, Ollama returns its bound model). Mirrors
	// handleEmbedInfo's feature-detect of the Named interface for `provider`.
	// Falls back to the legacy default for providers that don't implement
	// Modeler (e.g. the hash provider), preserving prior behavior there.
	model := "nomic-embed-text"
	if m, ok := s.embedder.(embedding.Modeler); ok {
		if name := m.Model(); name != "" {
			model = name
		}
	}

	writeJSON(w, http.StatusOK, EmbedResponse{
		Embedding:         emb,
		Model:             model,
		EmbeddingProvider: s.activeEmbeddingProvider(),
		Dimension:         len(emb),
	})
}

// embedderStampFor returns the active vector-space stamp for a submission.
// Empty means no vector. Hash vectors are explicitly stamped "hash" so a
// provider migration can distinguish them from missing vectors and can never
// mix them with Ollama vectors.
func (s *Server) embedderStampFor(emb []float32) string {
	if len(emb) == 0 || s.embedder == nil {
		return ""
	}
	return embedding.SpaceID(s.embedder)
}

// activeEmbeddingProvider names the vector space used by live query embeddings.
// Unlike embedderStampFor it does not require a materialized vector.
func (s *Server) activeEmbeddingProvider() string {
	if s.embedder == nil {
		return ""
	}
	return embedding.SpaceID(s.embedder)
}
