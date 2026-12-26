package rest

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"

	"github.com/l33tdawg/sage/internal/embedding"
	"github.com/l33tdawg/sage/internal/memory"
	"github.com/l33tdawg/sage/internal/metrics"
	"github.com/l33tdawg/sage/internal/store"
)

func insertRepairMemory(t *testing.T, s store.MemoryStore, id, content string, created time.Time) {
	t.Helper()
	hash := sha256.Sum256([]byte(content))
	require.NoError(t, s.InsertMemory(context.Background(), &memory.MemoryRecord{
		MemoryID:        id,
		SubmittingAgent: "agent-1",
		Content:         content,
		ContentHash:     hash[:],
		MemoryType:      memory.TypeObservation,
		DomainTag:       "test",
		ConfidenceScore: 0.9,
		Status:          memory.StatusCommitted,
		CreatedAt:       created,
	}))
}

func TestRepairEmbeddingsOnceHealsVectorlessRowsIntoActiveSpace(t *testing.T) {
	ctx := context.Background()
	s, err := store.NewSQLiteStore(ctx, filepath.Join(t.TempDir(), "repair.db"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })
	hash := sha256.Sum256([]byte("memory committed while Ollama was down"))
	require.NoError(t, s.InsertMemory(ctx, &memory.MemoryRecord{
		MemoryID:        "mem-1",
		SubmittingAgent: "agent-1",
		Content:         "memory committed while Ollama was down",
		ContentHash:     hash[:],
		MemoryType:      memory.TypeObservation,
		DomainTag:       "test",
		ConfidenceScore: 0.9,
		Status:          memory.StatusCommitted,
		CreatedAt:       time.Now(),
	}))

	embedder := authoritativeTestEmbedder{vector: []float32{0.1, 0.2, 0.3}, name: "ollama"}
	srv := NewServer("", s, s, nil, metrics.NewHealthChecker(), zerolog.Nop(), embedder)
	repaired, err := srv.RepairEmbeddingsOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, repaired)
	counts, err := s.CountMemoriesByProvider(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, counts["ollama:3"])
	require.Zero(t, counts[""])
}

type outagePingerEmbedder struct {
	embedCalls int
}

func (e *outagePingerEmbedder) Embed(context.Context, string) ([]float32, error) {
	e.embedCalls++
	return nil, fmt.Errorf("%w: ollama runner stopped", embedding.ErrProviderUnavailable)
}

func (*outagePingerEmbedder) Dimension() int             { return 3 }
func (*outagePingerEmbedder) Ready() bool                { return true }
func (*outagePingerEmbedder) Semantic() bool             { return true }
func (*outagePingerEmbedder) Ping(context.Context) error { return nil }

func TestRepairEmbeddingsOnceStopsOnProviderOutage(t *testing.T) {
	ctx := context.Background()
	s, err := store.NewSQLiteStore(ctx, filepath.Join(t.TempDir(), "outage.db"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })

	for i := 0; i < 3; i++ {
		content := fmt.Sprintf("memory queued while Ollama was down %d", i)
		hash := sha256.Sum256([]byte(content))
		require.NoError(t, s.InsertMemory(ctx, &memory.MemoryRecord{
			MemoryID:        fmt.Sprintf("mem-outage-%d", i),
			SubmittingAgent: "agent-1",
			Content:         content,
			ContentHash:     hash[:],
			MemoryType:      memory.TypeObservation,
			DomainTag:       "test",
			ConfidenceScore: 0.9,
			Status:          memory.StatusCommitted,
			CreatedAt:       time.Now().Add(time.Duration(i) * time.Second),
		}))
	}

	embedder := &outagePingerEmbedder{}
	srv := NewServer("", s, s, nil, metrics.NewHealthChecker(), zerolog.Nop(), embedder)
	repaired, err := srv.RepairEmbeddingsOnce(ctx)

	require.ErrorIs(t, err, embedding.ErrProviderUnavailable)
	require.Zero(t, repaired)
	require.Equal(t, 1, embedder.embedCalls,
		"a provider outage must end the repair pass instead of walking every pending row")
	counts, countErr := s.CountMemoriesByProvider(ctx)
	require.NoError(t, countErr)
	require.Equal(t, 1, counts["error"])
	require.Equal(t, 2, counts[""])
}

type batchRecordingRepairEmbedder struct {
	batchInputs [][]string
	scalarCalls int
	vector      []float32
	err         error
}

func (e *batchRecordingRepairEmbedder) Embed(_ context.Context, _ string) ([]float32, error) {
	e.scalarCalls++
	return e.vector, e.err
}

func (e *batchRecordingRepairEmbedder) EmbedBatch(_ context.Context, texts []string) ([][]float32, error) {
	input := append([]string(nil), texts...)
	e.batchInputs = append(e.batchInputs, input)
	if e.err != nil {
		return nil, e.err
	}
	vectors := make([][]float32, len(texts))
	for i := range vectors {
		vectors[i] = e.vector
	}
	return vectors, nil
}

func (*batchRecordingRepairEmbedder) Dimension() int             { return 3 }
func (*batchRecordingRepairEmbedder) Ready() bool                { return true }
func (*batchRecordingRepairEmbedder) Semantic() bool             { return true }
func (*batchRecordingRepairEmbedder) Name() string               { return "ollama" }
func (*batchRecordingRepairEmbedder) Ping(context.Context) error { return nil }

func TestRepairEmbeddingsOnceRetriesBusyRowsOnNextPass(t *testing.T) {
	for _, rows := range []int{1, embeddingRepairBatchSize + 1} {
		t.Run(fmt.Sprintf("rows_%d", rows), func(t *testing.T) {
			ctx := context.Background()
			s, err := store.NewSQLiteStore(ctx, filepath.Join(t.TempDir(), "busy.db"))
			require.NoError(t, err)
			t.Cleanup(func() { _ = s.Close() })
			for i := 0; i < rows; i++ {
				insertRepairMemory(t, s, fmt.Sprintf("busy-%d", i), fmt.Sprintf("row %d", i), time.Now())
			}
			provider := &batchRecordingRepairEmbedder{err: fmt.Errorf("busy: %w", embedding.ErrProviderBusy)}
			srv := NewServer("", s, s, nil, metrics.NewHealthChecker(), zerolog.Nop(), provider)
			repaired, err := srv.RepairEmbeddingsOnce(ctx)
			require.ErrorIs(t, err, embedding.ErrProviderBusy)
			require.Zero(t, repaired)
			require.Equal(t, 1, len(provider.batchInputs)+provider.scalarCalls, "no fallback or later batch")
			counts, err := s.CountMemoriesByProvider(ctx)
			require.NoError(t, err)
			require.Equal(t, rows, counts[""])

			// No error reset or delay should be needed after a capacity rejection.
			provider.err = nil
			provider.vector = []float32{0.1, 0.2, 0.3}
			repaired, err = srv.RepairEmbeddingsOnce(ctx)
			require.NoError(t, err)
			require.Equal(t, rows, repaired)
		})
	}
}

func TestRepairEmbeddingsOnceBatchesAndBoundsLargeInputs(t *testing.T) {
	ctx := context.Background()
	s, err := store.NewSQLiteStore(ctx, filepath.Join(t.TempDir(), "bounded.db"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })

	start := time.Now()
	for i := 0; i < 10; i++ {
		content := fmt.Sprintf("memory %d", i)
		if i == 0 {
			content = strings.Repeat("x", embedding.MaxInputRunes+512)
		}
		insertRepairMemory(t, s, fmt.Sprintf("mem-bounded-%d", i), content, start.Add(time.Duration(i)*time.Second))
	}

	embedder := &batchRecordingRepairEmbedder{vector: []float32{0.1, 0.2, 0.3}}
	srv := NewServer("", s, s, nil, metrics.NewHealthChecker(), zerolog.Nop(), embedder)
	repaired, err := srv.RepairEmbeddingsOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, 10, repaired)
	require.Len(t, embedder.batchInputs, 2, "ten rows should use one 8-row batch and one 2-row batch")
	require.Len(t, embedder.batchInputs[0], embeddingRepairBatchSize)
	require.Len(t, embedder.batchInputs[1], 2)
	require.Zero(t, embedder.scalarCalls)
	require.Equal(t, embedding.MaxInputRunes, utf8.RuneCountInString(embedder.batchInputs[0][0]))
	for _, batch := range embedder.batchInputs {
		for _, input := range batch {
			require.LessOrEqual(t, utf8.RuneCountInString(input), embedding.MaxInputRunes)
		}
	}
}

func TestRepairEmbeddingsOnceThrottlesErrorRetries(t *testing.T) {
	ctx := context.Background()
	s, err := store.NewSQLiteStore(ctx, filepath.Join(t.TempDir(), "retry-throttle.db"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })
	for i := 0; i < 3; i++ {
		insertRepairMemory(t, s, fmt.Sprintf("mem-retry-%d", i),
			fmt.Sprintf("retry row %d", i), time.Now().Add(time.Duration(i)*time.Second))
	}
	embedder := &outagePingerEmbedder{}
	srv := NewServer("", s, s, nil, metrics.NewHealthChecker(), zerolog.Nop(), embedder)

	_, err = srv.RepairEmbeddingsOnce(ctx)
	require.ErrorIs(t, err, embedding.ErrProviderUnavailable)
	counts, err := s.CountMemoriesByProvider(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, counts["error"])
	require.Equal(t, 2, counts[""])

	// A second immediate pass must proceed to the next row instead of resetting
	// the first row back into the work set and timing it out forever.
	_, err = srv.RepairEmbeddingsOnce(ctx)
	require.ErrorIs(t, err, embedding.ErrProviderUnavailable)
	counts, err = s.CountMemoriesByProvider(ctx)
	require.NoError(t, err)
	require.Equal(t, 2, counts["error"])
	require.Equal(t, 1, counts[""])
	require.Equal(t, 2, embedder.embedCalls)

	_, err = srv.RepairEmbeddingsOnce(ctx)
	require.ErrorIs(t, err, embedding.ErrProviderUnavailable)
	counts, err = s.CountMemoriesByProvider(ctx)
	require.NoError(t, err)
	require.Equal(t, 3, counts["error"])
	require.Zero(t, counts[""])
	require.Equal(t, 3, embedder.embedCalls)

	// With no blank rows left and no successful repair, the pass is quiet and
	// does not immediately reset the errored rows.
	repaired, err := srv.RepairEmbeddingsOnce(ctx)
	require.NoError(t, err)
	require.Zero(t, repaired)
	require.Equal(t, 3, embedder.embedCalls)

	// Once the retry interval passes, one reset re-enters the oldest error.
	srv.embeddingRepairMu.Lock()
	srv.lastEmbeddingErrorReset = time.Now().Add(-embeddingErrorRetryInterval - time.Second)
	srv.embeddingRepairMu.Unlock()
	_, err = srv.RepairEmbeddingsOnce(ctx)
	require.ErrorIs(t, err, embedding.ErrProviderUnavailable)
	require.Equal(t, 4, embedder.embedCalls)
}

type leaseMemoryStore struct {
	store.MemoryStore
	acquired     bool
	releaseCalls int
	leaseKey     int64
}

func (s *leaseMemoryStore) TryAcquireEmbeddingRepairLease(_ context.Context, key int64) (func(), bool, error) {
	s.leaseKey = key
	if !s.acquired {
		return func() {}, false, nil
	}
	return func() { s.releaseCalls++ }, true, nil
}

func TestRepairEmbeddingsOnceHonorsSharedRepairLease(t *testing.T) {
	ctx := context.Background()
	s, err := store.NewSQLiteStore(ctx, filepath.Join(t.TempDir(), "lease.db"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })
	insertRepairMemory(t, s, "mem-lease", "leased repair row", time.Now())

	wrapped := &leaseMemoryStore{MemoryStore: s}
	embedder := &batchRecordingRepairEmbedder{vector: []float32{0.1, 0.2, 0.3}}
	srv := NewServer("", wrapped, s, nil, metrics.NewHealthChecker(), zerolog.Nop(), embedder)
	repaired, err := srv.RepairEmbeddingsOnce(ctx)
	require.NoError(t, err)
	require.Zero(t, repaired)
	require.Empty(t, embedder.batchInputs)
	require.Equal(t, embeddingRepairLeaseKey, wrapped.leaseKey)
	require.Zero(t, wrapped.releaseCalls)

	wrapped.acquired = true
	repaired, err = srv.RepairEmbeddingsOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, repaired)
	require.Equal(t, 1, wrapped.releaseCalls)
}

type inputCapturingEmbedder struct {
	texts  []string
	vector []float32
}

func (e *inputCapturingEmbedder) Embed(_ context.Context, text string) ([]float32, error) {
	e.texts = append(e.texts, text)
	return e.vector, nil
}

func (*inputCapturingEmbedder) Dimension() int { return 3 }
func (*inputCapturingEmbedder) Ready() bool    { return true }
func (*inputCapturingEmbedder) Semantic() bool { return true }
func (*inputCapturingEmbedder) Name() string   { return "ollama" }

func TestSubmitMemoryBoundsContentSentToEmbedder(t *testing.T) {
	cometMock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeCometCommitFixture(t, w, r, 0, "", 0, "", 1)
	}))
	defer cometMock.Close()

	srv, _, _ := newTestServer(t, cometMock.URL)
	embedder := &inputCapturingEmbedder{vector: []float32{0.1, 0.2, 0.3}}
	srv.embedder = embedder
	content := strings.Repeat("é", embedding.MaxInputRunes+256)
	body := []byte(fmt.Sprintf(
		`{"content":%q,"memory_type":"observation","domain_tag":"audit","confidence_score":0.9}`,
		content,
	))
	req, _ := signedRequest(t, http.MethodPost, "/v1/memory/submit", body)
	rr := httptest.NewRecorder()
	srv.Router().ServeHTTP(rr, req)
	require.Equal(t, http.StatusCreated, rr.Code, rr.Body.String())
	require.Len(t, embedder.texts, 1)
	require.Equal(t, embedding.MaxInputRunes, utf8.RuneCountInString(embedder.texts[0]))
}
