package rest

import (
	"context"
	"crypto/sha256"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"

	"github.com/l33tdawg/sage/internal/embedding"
	"github.com/l33tdawg/sage/internal/memory"
	"github.com/l33tdawg/sage/internal/metrics"
	"github.com/l33tdawg/sage/internal/store"
)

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
