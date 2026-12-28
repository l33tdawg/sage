package web

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/l33tdawg/sage/internal/embedding"
)

func TestEmbeddingProviderEndpointPersistsHashAndRequestsRestart(t *testing.T) {
	h, _ := newTestHandler(t)
	var selected string
	restarted := false
	h.SetEmbeddingProvider = func(provider string) error { selected = provider; return nil }
	h.RequestRestart = func() error { restarted = true; return nil }

	req := httptest.NewRequest(http.MethodPost, "/v1/dashboard/embeddings/provider",
		bytes.NewBufferString(`{"provider":"hash"}`))
	req.Header.Set("Content-Type", "application/json")
	markLocalCEREBRUM(h, req)
	rr := httptest.NewRecorder()
	testRouter(h).ServeHTTP(rr, req)

	require.Equal(t, http.StatusAccepted, rr.Code, rr.Body.String())
	require.Equal(t, "hash", selected)
	require.True(t, restarted)
}

func TestStartEmbeddingRepairMigratesToActiveHashSpace(t *testing.T) {
	h, s := newTestHandler(t)
	insertTestMemory(t, s, "one", "test")
	insertTestMemory(t, s, "two", "test")
	h.SetEmbedder(hashOnlyEmbedder{})
	// Keep the lifecycle hook deterministic for the test.
	h.RunBackground = func(fn func(context.Context)) { fn(context.Background()) }

	started, err := h.StartEmbeddingRepairIfNeeded(context.Background())
	require.NoError(t, err)
	require.True(t, started)
	counts, err := s.CountMemoriesByProvider(context.Background())
	require.NoError(t, err)
	require.Equal(t, 2, counts["hash"])
	require.Zero(t, counts[""])

	// A later idle check must still refresh health even without a worker.
	var reported map[string]int
	h.OnEmbeddingSpaceCounts = func(counts map[string]int) { reported = maps.Clone(counts) }
	started, err = h.StartEmbeddingRepairIfNeeded(context.Background())
	require.NoError(t, err)
	require.False(t, started)
	require.Equal(t, counts, reported)
}

func TestAutomaticEmbeddingRepairStopsAfterProviderOutage(t *testing.T) {
	h, s := newTestHandler(t)
	const pending = embeddingBatchSize + 4
	for i := 0; i < pending; i++ {
		insertTestMemory(t, s, fmt.Sprintf("outage-%02d", i), "test")
	}
	provider := &outageBatchEmbedder{}
	h.SetEmbedder(provider)
	h.RunBackground = func(fn func(context.Context)) { fn(context.Background()) }

	started, err := h.StartEmbeddingRepairIfNeeded(context.Background())
	require.NoError(t, err)
	require.True(t, started)

	require.Equal(t, 1, provider.batchCalls,
		"one outage should stop after the first batch instead of walking every row")
	require.Zero(t, provider.scalarCalls)
	counts, err := s.CountMemoriesByProvider(context.Background())
	require.NoError(t, err)
	require.Equal(t, pending, counts["error"])
	require.Zero(t, counts[""])
	require.Contains(t, h.reembed.snapshot()["error"], "embedding provider unavailable")
}

type busySecondBatchEmbedder struct{ outageBatchEmbedder }

func (e *busySecondBatchEmbedder) EmbedBatch(_ context.Context, texts []string) ([][]float32, error) {
	e.batchCalls++
	if e.batchCalls == 2 {
		return nil, fmt.Errorf("busy: %w", embedding.ErrProviderBusy)
	}
	vectors := make([][]float32, len(texts))
	for i := range vectors {
		vectors[i] = []float32{0.1, 0.2, 0.3}
	}
	return vectors, nil
}

func TestAutomaticEmbeddingRepairDefersBusyRowsWithoutLosingProgress(t *testing.T) {
	ctx := context.Background()
	h, s := newTestHandler(t)
	const pending = 2*embeddingBatchSize + 1
	for i := 0; i < pending; i++ {
		insertTestMemory(t, s, fmt.Sprintf("busy-%02d", i), "test")
	}
	provider := &busySecondBatchEmbedder{}
	h.SetEmbedder(provider)
	h.RunBackground = func(fn func(context.Context)) { fn(ctx) }
	var reported map[string]int
	h.OnEmbeddingSpaceCounts = func(counts map[string]int) { reported = maps.Clone(counts) }

	started, err := h.StartEmbeddingRepairIfNeeded(ctx)
	require.NoError(t, err)
	require.True(t, started)
	require.Equal(t, 2, provider.batchCalls)
	require.Zero(t, provider.scalarCalls)
	progress := h.reembed.snapshot()
	require.Contains(t, progress["error"], "busy")
	require.Equal(t, embeddingBatchSize, progress["done"])
	require.Zero(t, progress["skipped"])
	counts, err := s.CountMemoriesByProvider(ctx)
	require.NoError(t, err)
	require.Equal(t, embeddingBatchSize, counts[embedding.SpaceID(provider)])
	require.Equal(t, pending-embeddingBatchSize, counts[""])
	require.Equal(t, counts, reported, "a busy provider must publish both the migrated and remaining rows")

	started, err = h.StartEmbeddingRepairIfNeeded(ctx)
	require.NoError(t, err)
	require.True(t, started)
	require.Equal(t, pending-embeddingBatchSize, h.reembed.snapshot()["done"])
	counts, err = s.CountMemoriesByProvider(ctx)
	require.NoError(t, err)
	require.Equal(t, pending, counts[embedding.SpaceID(provider)])
	require.Equal(t, counts, reported, "retry must clear the remaining work from health")
}

func TestEmbeddingStatusUsesActiveCustomSemanticSpace(t *testing.T) {
	h, s := newTestHandler(t)
	insertTestMemory(t, s, "custom", "test")
	embedder := &fakeEmbedder{
		name: "ollama", model: "bge-m3", dimension: 3,
		ready: true, semantic: true,
	}
	h.SetEmbedder(embedder)
	require.NoError(t, s.UpdateMemoryEmbedding(context.Background(), "custom", []float32{0.1, 0.2, 0.3}, "ollama:bge-m3:3"))

	rr := httptest.NewRecorder()
	testRouter(h).ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/v1/dashboard/embeddings/status", nil))
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
	var body map[string]any
	require.NoError(t, json.Unmarshal(rr.Body.Bytes(), &body))
	require.Equal(t, true, body["is_semantic"])
	require.Equal(t, "bge-m3", body["model"])
	require.Equal(t, float64(3), body["dimension"])
	require.Equal(t, "ollama:bge-m3:3", body["vector_space"])
	require.Equal(t, float64(0), body["need_reembed"])
	require.Equal(t, float64(1), body["on_ollama"])
}

func TestEmbeddingReembedUsesActiveCustomSpace(t *testing.T) {
	h, s := newTestHandler(t)
	insertTestMemory(t, s, "custom-pending", "test")
	insertTestMemory(t, s, "foreign-space", "test")
	require.NoError(t, s.UpdateMemoryEmbedding(context.Background(), "foreign-space", []float32{0.1, 0.2, 0.3}, "openai-compatible:gte-small:3"))
	h.SetEmbedder(&fakeEmbedder{
		name: "ollama", model: "bge-m3", dimension: 3,
		ready: true, semantic: true,
	})
	h.RunBackground = func(fn func(context.Context)) { fn(context.Background()) }
	var reported map[string]int
	h.OnEmbeddingSpaceCounts = func(counts map[string]int) { reported = maps.Clone(counts) }

	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/dashboard/embeddings/reembed", nil)
	markLocalCEREBRUM(h, req)
	testRouter(h).ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
	counts, err := s.CountMemoriesByProvider(context.Background())
	require.NoError(t, err)
	require.Equal(t, 2, counts["ollama:bge-m3:3"])
	require.Zero(t, counts[""])
	require.Equal(t, counts, reported, "manual repair must replace the foreign space in health")
}

func TestAutomaticRepairUsesActiveCustomSemanticProvider(t *testing.T) {
	h, s := newTestHandler(t)
	insertTestMemory(t, s, "openai-pending", "test")
	h.SetEmbedder(&fakeEmbedder{
		name: "openai-compatible", model: "gte-small", dimension: 3,
		ready: true, semantic: true,
	})
	h.RunBackground = func(fn func(context.Context)) { fn(context.Background()) }

	started, err := h.StartEmbeddingRepairIfNeeded(context.Background())
	require.NoError(t, err)
	require.True(t, started)
	counts, err := s.CountMemoriesByProvider(context.Background())
	require.NoError(t, err)
	require.Equal(t, 1, counts["openai-compatible:gte-small:3"])
}

func TestEmbeddingStatusIncludesHashVectorsAtCustomDimensions(t *testing.T) {
	h, s := newTestHandler(t)
	h.SetEmbedder(&fakeEmbedder{name: "ollama", model: "nomic-embed-text", dimension: 768, ready: true, semantic: true})
	ctx := context.Background()
	for _, dimension := range []int{64, 768} {
		p := embedding.NewHashProvider(dimension)
		id := fmt.Sprintf("task-%d", dimension)
		insertTestMemory(t, s, id, "test")
		vector, err := p.Embed(ctx, "Offline persistence check")
		require.NoError(t, err)
		require.NoError(t, s.UpdateMemoryEmbedding(ctx, id, vector, embedding.SpaceID(p)))
	}
	insertTestMemory(t, s, "untagged", "test")
	insertTestMemory(t, s, "unknown", "test")
	require.NoError(t, s.UpdateMemoryEmbedding(ctx, "unknown", []float32{1}, "hash:unknown"))
	insertTestMemory(t, s, "semantic", "test")
	require.NoError(t, s.UpdateMemoryEmbedding(ctx, "semantic", make([]float32, 768), "ollama"))

	rr := httptest.NewRecorder()
	testRouter(h).ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/v1/dashboard/embeddings/status", nil))
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
	var body map[string]any
	require.NoError(t, json.Unmarshal(rr.Body.Bytes(), &body))
	require.Equal(t, float64(2), body["on_hash"])
	require.Equal(t, float64(1), body["on_ollama"])
	require.Equal(t, float64(4), body["need_reembed"])
}

func TestEmbeddingStatusRecognizesOpenAICompatibleAsSemantic(t *testing.T) {
	h, s := newTestHandler(t)
	insertTestMemory(t, s, "openai", "test")
	h.SetEmbedder(&fakeEmbedder{
		name: "openai-compatible", model: "gte-small", dimension: 3,
		ready: true, semantic: true,
	})
	require.NoError(t, s.UpdateMemoryEmbedding(context.Background(), "openai", []float32{0.1, 0.2, 0.3}, "openai-compatible:gte-small:3"))

	rr := httptest.NewRecorder()
	testRouter(h).ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/v1/dashboard/embeddings/status", nil))
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
	var body map[string]any
	require.NoError(t, json.Unmarshal(rr.Body.Bytes(), &body))
	require.Equal(t, true, body["is_semantic"])
	require.Equal(t, "openai-compatible:gte-small:3", body["vector_space"])
	require.Equal(t, float64(0), body["need_reembed"])
}

func TestEmbeddingReembedRejectsPreCutoverHashProvider(t *testing.T) {
	h, _ := newTestHandler(t)
	h.SetEmbedder(hashOnlyEmbedder{})
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/dashboard/embeddings/reembed", nil)
	markLocalCEREBRUM(h, req)
	testRouter(h).ServeHTTP(rr, req)
	require.Equal(t, http.StatusPreconditionFailed, rr.Code, rr.Body.String())
}
