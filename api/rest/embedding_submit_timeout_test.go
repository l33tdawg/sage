package rest

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/l33tdawg/sage/internal/embedding"
	"github.com/l33tdawg/sage/internal/memory"
	"github.com/l33tdawg/sage/internal/tx"
)

type retainedSuppCache struct {
	capturingSuppCache
	lifetime time.Duration
}

func (c *retainedSuppCache) PutFor(id string, data *memory.SupplementaryData, lifetime time.Duration) {
	c.Put(id, data)
	c.lifetime = lifetime
}

func TestSubmitMemory_StagesVectorOnlyForSignedBroadcast(t *testing.T) {
	t.Setenv("SAGE_TX_COMMIT_TIMEOUT_MS", "120000")
	comet := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeCometCommitFixture(t, w, r, 0, "", 0, "", 1)
	}))
	defer comet.Close()
	srv, _, _ := newTestServer(t, comet.URL)
	srv.embedder = authoritativeTestEmbedder{name: "ollama", vector: []float32{1, 0, 0}}
	cache := &retainedSuppCache{}
	srv.SetSuppCache(cache)
	submit := func() int {
		body := []byte(`{"content":"metadata lifetime","memory_type":"fact","domain_tag":"test","confidence_score":0.9}`)
		req, _ := signedRequest(t, http.MethodPost, "/v1/memory/submit", body)
		rr := httptest.NewRecorder()
		srv.Router().ServeHTTP(rr, req)
		return rr.Code
	}

	key := srv.signingKey
	srv.signingKey = nil
	require.Equal(t, http.StatusInternalServerError, submit())
	require.Nil(t, cache.data, "an unsigned request must not stage a vector")

	srv.signingKey = key
	require.Equal(t, http.StatusCreated, submit())
	require.NotNil(t, cache.data)
	require.Equal(t, "ollama:3", cache.data.EmbeddingProvider)
	require.Greater(t, cache.lifetime, 2*time.Minute, "metadata must outlive the configured commit wait")
}

// The cached provider's shared request can outlive the submit waiter. Hold its
// response until the handler returns so a provider timeout cannot pass this test.
func TestSubmitMemory_SlowCachedEmbeddingStillRequiresConsensus(t *testing.T) {
	t.Setenv("SAGE_EMBEDDING_SUBMIT_TIMEOUT", "100ms")
	t.Setenv("SAGE_EMBEDDING_TIMEOUT", "15s")
	for _, tc := range []struct {
		name      string
		checkCode uint32
		wantHTTP  int
	}{
		{"committed", 0, http.StatusCreated},
		{"rejected", 4, http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			release := make(chan struct{})
			var embeds atomic.Int32
			ollama := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/api/embed" {
					http.NotFound(w, r)
					return
				}
				embeds.Add(1)
				select {
				case <-release:
				case <-time.After(4 * time.Second):
					t.Error("submit waited for the provider instead of deferring the embedding")
				}
				_, _ = io.WriteString(w, `{"embeddings":[[1,0,0]]}`)
			}))
			defer ollama.Close()
			defer close(release)

			broadcasts := make(chan string, 1)
			comet := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/broadcast_tx_commit" {
					http.NotFound(w, r)
					return
				}
				select {
				case broadcasts <- r.URL.Query().Get("tx"):
				default:
					t.Error("embedding fallback broadcast more than once")
				}
				writeCometCommitFixture(t, w, r, tc.checkCode, "", 0, "", 7)
			}))
			defer comet.Close()

			srv, _, _ := newTestServer(t, comet.URL)
			srv.embedder = embedding.NewDefaultCachedProvider(embedding.NewClientWithDimension(ollama.URL, "fixture", 3))
			cache := &capturingSuppCache{}
			srv.SetSuppCache(cache)
			body := []byte(`{"content":"slow provider","memory_type":"fact","domain_tag":"test","confidence_score":0.9,"embedding":[9,9,9]}`)
			req, _ := signedRequest(t, http.MethodPost, "/v1/memory/submit", body)
			rr := httptest.NewRecorder()
			srv.Router().ServeHTTP(rr, req)

			require.Equal(t, tc.wantHTTP, rr.Code, rr.Body.String())
			require.EqualValues(t, 1, embeds.Load())
			require.Len(t, broadcasts, 1)
			parsed, err := tx.DecodeTx(decodeHexTxParam(t, <-broadcasts))
			require.NoError(t, err)
			require.NotNil(t, parsed.MemorySubmit)
			require.Equal(t, "slow provider", parsed.MemorySubmit.Content)
			require.Empty(t, parsed.MemorySubmit.EmbeddingHash)
			require.NotNil(t, cache.data)
			require.Empty(t, cache.data.Embedding)
			require.Empty(t, cache.data.EmbeddingHash)
			require.Empty(t, cache.data.EmbeddingProvider)

			if tc.checkCode != 0 {
				var problem map[string]any
				require.NoError(t, json.Unmarshal(rr.Body.Bytes(), &problem))
				require.Equal(t, "Broadcast error", problem["title"])
				require.NotContains(t, problem, "committed")
				require.NotContains(t, problem, "embedding_queued")
				return
			}
			var result SubmitMemoryResponse
			require.NoError(t, json.Unmarshal(rr.Body.Bytes(), &result))
			require.True(t, result.Committed)
			require.Equal(t, parsed.MemorySubmit.MemoryID, result.MemoryID)
			require.True(t, result.EmbeddingQueued)
			require.Empty(t, result.EmbeddingProvider)
		})
	}
}
