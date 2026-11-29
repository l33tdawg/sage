package store

import (
	"context"
	"fmt"
	"math/rand"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/l33tdawg/sage/internal/memory"
)

// The bounded walk must return exactly what filtering everything and trimming
// returns, for any admission pattern and limit.
func TestApplyCandidateFiltersUpTo_MatchesFilterThenTrim(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	for trial := 0; trial < 500; trial++ {
		n := rng.Intn(60)
		admit := make(map[string]bool, n)
		mk := func() []*memory.MemoryRecord {
			recs := make([]*memory.MemoryRecord, n)
			for i := range recs {
				recs[i] = &memory.MemoryRecord{MemoryID: fmt.Sprintf("r%d", i)}
			}
			return recs
		}
		for i := 0; i < n; i++ {
			admit[fmt.Sprintf("r%d", i)] = rng.Intn(3) > 0
		}
		filter := func(r *memory.MemoryRecord) (bool, error) { return admit[r.MemoryID], nil }
		limit := 1 + rng.Intn(20)

		want, err := applyCandidateFilters(mk(), nil, filter)
		require.NoError(t, err)
		if len(want) > limit {
			want = want[:limit]
		}
		got, err := applyCandidateFiltersUpTo(mk(), nil, filter, limit)
		require.NoError(t, err)
		assert.Equal(t, recordIDs(want), recordIDs(got), "trial %d", trial)
	}
}

func TestApplyCandidateFiltersUpTo_StopsAtLimitAndPropagatesErrors(t *testing.T) {
	recs := make([]*memory.MemoryRecord, 50)
	for i := range recs {
		recs[i] = &memory.MemoryRecord{MemoryID: fmt.Sprintf("r%d", i)}
	}
	calls := 0
	got, err := applyCandidateFiltersUpTo(recs, nil, func(*memory.MemoryRecord) (bool, error) {
		calls++
		return true, nil
	}, 5)
	require.NoError(t, err)
	assert.Len(t, got, 5)
	assert.Equal(t, 5, calls, "no admission checks past a full page")

	boom := fmt.Errorf("authorization unavailable")
	_, err = applyCandidateFiltersUpTo(recs, nil, func(r *memory.MemoryRecord) (bool, error) {
		if r.MemoryID == "r2" {
			return false, boom
		}
		return true, nil
	}, 10)
	assert.ErrorIs(t, err, boom)

	// No hook: unchanged (the caller still trims).
	got, err = applyCandidateFiltersUpTo(recs, nil, nil, 5)
	require.NoError(t, err)
	assert.Len(t, got, 50)
}

// QuerySimilar under a per-record admission hook returns the same ranked page
// as before, while checking only the head of the ranking.
func TestQuerySimilar_CandidateFilterChecksOnlyTheHead(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	for i := 0; i < 80; i++ {
		rec := testMemory(fmt.Sprintf("q%02d", i), "agent1", fmt.Sprintf("row %d", i), "general")
		// Distinct similarities to the query so the ranking is total.
		rec.Embedding = []float32{1, float32(i) / 80, 0}
		require.NoError(t, s.InsertMemory(ctx, rec))
	}
	query := []float32{1, 0, 0}
	denied := map[string]bool{"q00": true, "q02": true, "q03": true, "q07": true}

	// Reference: rank everything, filter everything, trim.
	all, err := s.QuerySimilar(ctx, query, QueryOptions{TopK: 100})
	require.NoError(t, err)
	var want []string
	for _, r := range all {
		if !denied[r.MemoryID] && len(want) < 10 {
			want = append(want, r.MemoryID)
		}
	}

	calls := 0
	got, err := s.QuerySimilar(ctx, query, QueryOptions{
		TopK: 10,
		CandidateFilter: func(r *memory.MemoryRecord) (bool, error) {
			calls++
			return !denied[r.MemoryID], nil
		},
	})
	require.NoError(t, err)
	assert.Equal(t, want, recordIDs(got))
	assert.Equal(t, 14, calls, "10 admitted + 4 denied ahead of them, not all 80")
}
