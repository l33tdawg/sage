package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/l33tdawg/sage/internal/embedding"
	"github.com/l33tdawg/sage/internal/memory"
	"github.com/l33tdawg/sage/internal/metrics"
	"github.com/l33tdawg/sage/internal/store"
	"github.com/l33tdawg/sage/web"
)

type fakeProviderCounter struct {
	counts map[string]int
	err    error
}

func (f fakeProviderCounter) CountMemoriesByProvider(_ context.Context) (map[string]int, error) {
	return f.counts, f.err
}

// readyBody drives the readiness handler on an otherwise-healthy node so the
// only thing that can move status is the embedding-space check under test.
func readyBody(t *testing.T, h *metrics.HealthChecker, target string) (int, map[string]any) {
	t.Helper()
	h.SetPostgresHealth(true)
	h.SetCometBFTHealth(true)
	req := httptest.NewRequest(http.MethodGet, target, nil)
	rec := httptest.NewRecorder()
	h.ReadinessHandler(rec, req)
	var body map[string]any
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	return rec.Code, body
}

// A store written in a vector space the active embedder does not produce must be
// surfaced — loudly and queryably — but must NOT fail the boot: recall silently
// partitions by space, a quality loss rather than an outage, and refusing to
// start would brick a deliberate re-embed migration.
func TestCheckEmbeddingSpaceConsistency_ForeignSpaceIsDegradedNotFatal(t *testing.T) {
	h := metrics.NewHealthChecker()
	// Active embedder is hash@768; the store is full of semantic vectors, with a
	// handful of empty-provider rows (queued for re-embed — a different condition).
	counter := fakeProviderCounter{counts: map[string]int{
		"hash": 3,
		"openai-compatible:gte-Qwen2-1.5B-instruct:1536": 1659,
		"": 35,
	}}
	checkEmbeddingSpaceConsistency(context.Background(), counter, embedding.NewHashProvider(768), h, zerolog.Nop())

	code, body := readyBody(t, h, "/ready")
	assert.Equal(t, http.StatusOK, code, "a space mismatch is degraded, not an outage — the node still serves")
	assert.Equal(t, "degraded", body["status"])

	es, ok := body["embedding_space"].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, true, es["checked"])
	assert.Equal(t, false, es["ok"])
	assert.Equal(t, "hash", es["active_space"])
	assert.EqualValues(t, 1659, es["foreign_rows"], "empty-provider rows are excluded; only the foreign non-empty space counts")
	foreign, ok := es["foreign_spaces"].(map[string]any)
	require.True(t, ok)
	assert.EqualValues(t, 1659, foreign["openai-compatible:gte-Qwen2-1.5B-instruct:1536"])
	_, hashCarried := foreign["hash"]
	assert.False(t, hashCarried, "the active space is not foreign to itself")

	// The disclosure is queryable, and strict readiness gates can act on it.
	strictCode, _ := readyBody(t, h, "/ready?strict=1")
	assert.Equal(t, http.StatusServiceUnavailable, strictCode)
}

// A store whose committed vectors all share the active space is healthy: no
// warning, no degraded status.
func TestCheckEmbeddingSpaceConsistency_MatchingSpaceIsOK(t *testing.T) {
	h := metrics.NewHealthChecker()
	counter := fakeProviderCounter{counts: map[string]int{"hash": 10, "": 2}}
	checkEmbeddingSpaceConsistency(context.Background(), counter, embedding.NewHashProvider(768), h, zerolog.Nop())

	code, body := readyBody(t, h, "/ready")
	assert.Equal(t, http.StatusOK, code)
	assert.Equal(t, "ready", body["status"])
	es := body["embedding_space"].(map[string]any)
	assert.Equal(t, true, es["ok"])
	assert.Nil(t, es["foreign_spaces"])
}

// If the count query itself fails the check must not fabricate a verdict: it
// records nothing (status stays unchecked) rather than reporting a false OK or a
// false mismatch, and it never blocks the boot.
func TestCheckEmbeddingSpaceConsistency_CountErrorLeavesUnchecked(t *testing.T) {
	h := metrics.NewHealthChecker()
	counter := fakeProviderCounter{err: assert.AnError}
	checkEmbeddingSpaceConsistency(context.Background(), counter, embedding.NewHashProvider(768), h, zerolog.Nop())

	_, body := readyBody(t, h, "/ready")
	es := body["embedding_space"].(map[string]any)
	assert.Equal(t, false, es["checked"], "a failed count leaves the check unrun, not a fabricated OK")
}

// fakeSemanticProvider is a minimal embedding.Provider (plus Named/Modeler) whose
// SpaceID is a three-part name:model:dim id, so the alias classifier has a model
// component to reason about — NewHashProvider only ever yields "hash"/"hash:N".
type fakeSemanticProvider struct {
	name, model string
	dim         int
}

func (f fakeSemanticProvider) Embed(ctx context.Context, text string) ([]float32, error) {
	return embedding.NewHashProvider(f.dim).Embed(ctx, text)
}

func (f fakeSemanticProvider) Dimension() int { return f.dim }
func (f fakeSemanticProvider) Ready() bool    { return true }
func (f fakeSemanticProvider) Semantic() bool { return true }
func (f fakeSemanticProvider) Name() string   { return f.name }
func (f fakeSemanticProvider) Model() string  { return f.model }

// A foreign space that is the ACTIVE model under a different name (the active
// model carries an "Alibaba-NLP/" org prefix the stored rows lack) must be
// reported as an alias, not lumped in with a genuinely different space — the
// operator needs "re-embed, same model" rather than "wrong model."
func TestCheckEmbeddingSpaceConsistency_ClassifiesLikelyAlias(t *testing.T) {
	h := metrics.NewHealthChecker()
	active := fakeSemanticProvider{name: "openai-compatible", model: "Alibaba-NLP/gte-Qwen2-1.5B-instruct", dim: 1536}
	require.Equal(t, "openai-compatible:Alibaba-NLP/gte-Qwen2-1.5B-instruct:1536", embedding.SpaceID(active))

	counter := fakeProviderCounter{counts: map[string]int{
		"openai-compatible:Alibaba-NLP/gte-Qwen2-1.5B-instruct:1536": 1659, // active — reachable
		"openai-compatible:gte-Qwen2-1.5B-instruct:1536":             12,   // same model, no org prefix — alias
		"hash": 3,  // genuinely different space — not an alias
		"":     35, // repair queue — excluded
	}}
	checkEmbeddingSpaceConsistency(context.Background(), counter, active, h, zerolog.Nop())

	code, body := readyBody(t, h, "/ready")
	assert.Equal(t, http.StatusOK, code)
	assert.Equal(t, "degraded", body["status"])
	es := body["embedding_space"].(map[string]any)
	assert.EqualValues(t, 15, es["foreign_rows"], "12 alias + 3 hash; empty-provider excluded")
	assert.EqualValues(t, 12, es["alias_rows"], "only the same-model-different-name rows")
	aliases := es["alias_spaces"].(map[string]any)
	assert.EqualValues(t, 12, aliases["openai-compatible:gte-Qwen2-1.5B-instruct:1536"])
	_, hashAliased := aliases["hash"]
	assert.False(t, hashAliased, "a genuinely different space is not an alias")
}

// Fail only after the actual SQLite repair has changed the provider stamp.
// This is independent of how many times the job counted rows before starting.
type embeddingRecountStore struct {
	*store.SQLiteStore
	failOnceFor string
	countsRead  int
}

func (s *embeddingRecountStore) CountMemoriesByProvider(ctx context.Context) (map[string]int, error) {
	s.countsRead++
	counts, err := s.SQLiteStore.CountMemoriesByProvider(ctx)
	if err == nil && s.failOnceFor != "" && counts[s.failOnceFor] > 0 {
		s.failOnceFor = ""
		return nil, assert.AnError
	}
	return counts, err
}

func TestEmbeddingSpaceReadinessAfterAutomaticRepair(t *testing.T) {
	for _, tc := range []struct {
		name      string
		failCount bool
		outage    bool
	}{
		{name: "repair clears the boot mismatch"},
		{name: "failed recount waits for a no-work retry", failCount: true},
		{name: "repair cannot clear a semantic outage", outage: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			db, err := store.NewSQLiteStore(ctx, filepath.Join(t.TempDir(), "memories.db"))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, db.Close()) })
			const content = "An observation written before the provider changed"
			digest := sha256.Sum256([]byte(content))
			old := embedding.NewHashProvider(768)
			vector, err := old.Embed(ctx, content)
			require.NoError(t, err)
			require.NoError(t, db.InsertMemory(ctx, &memory.MemoryRecord{
				MemoryID: "old-space", SubmittingAgent: "agent", DomainTag: "test",
				MemoryType: memory.TypeObservation, Status: memory.StatusCommitted, CreatedAt: time.Now().UTC(),
				Content: content, ContentHash: digest[:], Embedding: vector, EmbeddingProvider: embedding.SpaceID(old),
			}))

			active := fakeSemanticProvider{name: "ollama", model: "bge-m3", dim: 3}
			target := embedding.SpaceID(active)
			s := &embeddingRecountStore{SQLiteStore: db}
			if tc.failCount {
				s.failOnceFor = target
			}
			health := metrics.NewHealthChecker()
			checkEmbeddingSpaceConsistency(ctx, s, active, health, zerolog.Nop())
			dashboard := web.NewDashboardHandler(s, "test")
			dashboard.SetEmbedder(active)
			dashboard.RunBackground = func(fn func(context.Context)) { fn(ctx) }
			bindEmbeddingSpaceHealth(dashboard, active, health)

			const strict = "/ready?strict=1"
			code, before := readyBody(t, health, strict)
			require.Equal(t, http.StatusServiceUnavailable, code)
			require.Equal(t, map[string]any{"hash": float64(1)}, before["embedding_space"].(map[string]any)["foreign_spaces"])

			if tc.outage {
				health.SetEmbedderHealth(metrics.EmbedderStatus{Semantic: true, OK: false, Provider: active.Name()})
			}
			started, err := dashboard.StartEmbeddingRepairIfNeeded(ctx)
			require.NoError(t, err)
			require.True(t, started)
			counts, err := db.CountMemoriesByProvider(ctx)
			require.NoError(t, err)
			require.Equal(t, map[string]int{target: 1}, counts)
			if tc.failCount {
				require.Empty(t, s.failOnceFor, "expected a recount after the repair")
				staleCode, stale := readyBody(t, health, strict)
				require.Equal(t, http.StatusServiceUnavailable, staleCode)
				require.Equal(t, before["embedding_space"], stale["embedding_space"])
				started, err = dashboard.StartEmbeddingRepairIfNeeded(ctx)
				require.NoError(t, err)
				require.False(t, started, "the repaired row needs no second embedding")
			}

			reads := s.countsRead
			code, after := readyBody(t, health, strict)
			require.Equal(t, reads, s.countsRead, "readiness must not recount SQLite rows")
			require.Equal(t, map[string]any{"checked": true, "ok": true, "active_space": target}, after["embedding_space"])
			if tc.outage {
				require.Equal(t, http.StatusServiceUnavailable, code)
				require.Equal(t, "degraded", after["status"])
				require.Equal(t, false, after["embedder"].(map[string]any)["ok"])
			} else {
				require.Equal(t, http.StatusOK, code)
				require.Equal(t, "ready", after["status"])
			}
		})
	}
}
