//go:build integration

package store

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestPostgresEmbeddingRepairLeaseIsExclusiveAndReleases(t *testing.T) {
	first := setupTestStore(t)
	second := setupTestStore(t)
	ctx := context.Background()
	key := time.Now().UnixNano()

	releaseFirst, acquired, err := first.TryAcquireEmbeddingRepairLease(ctx, key)
	require.NoError(t, err)
	require.True(t, acquired)

	releaseSecond, acquired, err := second.TryAcquireEmbeddingRepairLease(ctx, key)
	require.NoError(t, err)
	require.False(t, acquired, "a second replica must not enter repair while the lease is held")
	releaseSecond()

	releaseFirst()
	releaseFirst()

	releaseRetry, acquired, err := second.TryAcquireEmbeddingRepairLease(ctx, key)
	require.NoError(t, err)
	require.True(t, acquired, "releasing the owner must make the lease available")
	releaseRetry()
}
