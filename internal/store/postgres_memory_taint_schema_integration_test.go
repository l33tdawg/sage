//go:build integration

package store

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

// Exercise independent database connections, as used by the four ABCI processes.
// All test tables live in a new schema; no existing application's tables change.
func TestPostgresMemoryTaintSchemaConcurrentBoot(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	admin, err := pgxpool.New(ctx, agentTestDSN())
	require.NoError(t, err)
	defer admin.Close()
	schema := pgx.Identifier{fmt.Sprintf("sage_taint_boot_%d", time.Now().UnixNano())}.Sanitize()
	_, err = admin.Exec(ctx, "CREATE SCHEMA "+schema)
	require.NoError(t, err)
	defer func() {
		_, err := admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
		require.NoError(t, err)
	}()

	const nodes = 4
	stores := make([]*PostgresStore, nodes)
	for i := range stores {
		config, err := pgxpool.ParseConfig(agentTestDSN())
		require.NoError(t, err)
		config.ConnConfig.RuntimeParams["search_path"] = schema
		pool, err := pgxpool.NewWithConfig(ctx, config)
		require.NoError(t, err)
		require.NoError(t, pool.Ping(ctx))
		defer pool.Close()
		stores[i] = &PostgresStore{db: pool, pool: pool}
	}

	for round := 0; round < 8; round++ {
		_, err := stores[0].db.Exec(ctx, "DROP TABLE IF EXISTS memory_taint_mirror, memory_taint_mirror_revision")
		require.NoError(t, err)
		start := make(chan struct{})
		errs := make([]error, nodes)
		var wg sync.WaitGroup
		for i := range stores {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				<-start
				errs[i] = ensurePostgresMemoryTaintMirrorSchema(ctx, stores[i])
			}(i)
		}
		close(start)
		wg.Wait()
		for i, err := range errs {
			require.NoError(t, err, "round %d node %d must boot against the shared schema", round, i)
		}
		// An idempotent later boot must preserve the mirror's existing revision.
		require.NoError(t, stores[0].ReplaceMemoryTaintMirror(ctx, 7, []string{"retained-memory"}))
		for _, store := range stores {
			require.NoError(t, ensurePostgresMemoryTaintMirrorSchema(ctx, store))
			revision, err := store.MemoryTaintMirrorRevision(ctx)
			require.NoError(t, err)
			require.Equal(t, uint64(7), revision)
		}
	}
}
