package store

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/l33tdawg/sage/internal/memory"
	"github.com/l33tdawg/sage/internal/vault"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newTestStore(t *testing.T) *SQLiteStore {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "test.db")
	s, err := NewSQLiteStore(context.Background(), dbPath)
	require.NoError(t, err)
	t.Cleanup(func() { s.Close() })
	return s
}

func testMemory(id, agent, content, domain string) *memory.MemoryRecord {
	h := sha256.Sum256([]byte(content))
	return &memory.MemoryRecord{
		MemoryID:        id,
		SubmittingAgent: agent,
		Content:         content,
		ContentHash:     h[:],
		MemoryType:      memory.TypeObservation,
		DomainTag:       domain,
		ConfidenceScore: 0.85,
		Status:          memory.StatusProposed,
		CreatedAt:       time.Now().UTC(),
	}
}

func TestNewSQLiteStore(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test.db")
	s, err := NewSQLiteStore(context.Background(), dbPath)
	require.NoError(t, err)
	defer s.Close()

	// Verify we can ping
	require.NoError(t, s.Ping(context.Background()))

	// Verify tables exist by inserting a memory
	rec := testMemory("m1", "agent1", "hello", "general")
	require.NoError(t, s.InsertMemory(context.Background(), rec))
}

func TestSQLiteListMemoriesCanSkipTotal(t *testing.T) {
	s := newTestStore(t)
	require.NoError(t, s.InsertMemory(
		context.Background(), testMemory("skip-total", "agent", "content", "domain"),
	))

	records, total, err := s.ListMemories(context.Background(), ListOptions{
		Limit: 10, SkipTotal: true,
	})
	require.NoError(t, err)
	require.Len(t, records, 1)
	require.Zero(t, total)
}

func TestRequirePristineStateSyncProjectionAcceptsOnlyCanonicalSchemaSeeds(t *testing.T) {
	ctx := context.Background()
	t.Run("fresh", func(t *testing.T) {
		s := newTestStore(t)
		require.NoError(t, s.RequirePristineStateSyncProjection(ctx))
	})
	t.Run("application row", func(t *testing.T) {
		s := newTestStore(t)
		require.NoError(t, s.InsertMemory(ctx, testMemory("stale", "agent", "stale", "crypto")))
		require.ErrorContains(t, s.RequirePristineStateSyncProjection(ctx), `table "memories" is populated`)
	})
	t.Run("projection receipt", func(t *testing.T) {
		s := newTestStore(t)
		appHash := sha256.Sum256([]byte("stale-projection"))
		require.NoError(t, s.RunInTx(ctx, func(tx OffchainStore) error {
			claimed, err := tx.ClaimProjectionBatch(ctx, 1, appHash[:])
			require.NoError(t, err)
			require.True(t, claimed)
			return nil
		}))
		require.ErrorContains(t, s.RequirePristineStateSyncProjection(ctx), `table "abci_projection_batches" is populated`)
	})
	t.Run("modified default domain", func(t *testing.T) {
		s := newTestStore(t)
		_, err := s.conn.ExecContext(ctx, `UPDATE domains SET decay_rate = 0.5 WHERE domain_tag = 'crypto'`)
		require.NoError(t, err)
		require.ErrorContains(t, s.RequirePristineStateSyncProjection(ctx), "exact canonical default domains")
	})
	t.Run("extra domain", func(t *testing.T) {
		s := newTestStore(t)
		_, err := s.conn.ExecContext(ctx, `INSERT INTO domains(domain_tag, decay_rate) VALUES ('local-only', 0.1)`)
		require.NoError(t, err)
		require.ErrorContains(t, s.RequirePristineStateSyncProjection(ctx), "exact canonical default domains")
	})
	t.Run("invalid inbox activity incarnation", func(t *testing.T) {
		s := newTestStore(t)
		_, err := s.conn.ExecContext(ctx, `UPDATE inbox_activity_meta SET epoch = ? WHERE singleton = 1`, strings.Repeat("z", 32))
		require.NoError(t, err)
		require.ErrorContains(t, s.RequirePristineStateSyncProjection(ctx), "pristine inbox activity database incarnation")
	})
}

func TestRequirePristineStateSyncProjectionRejectsAdvancedMemorySpaceRevision(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	require.NoError(t, s.RequirePristineStateSyncProjection(ctx))
	_, err := s.conn.ExecContext(ctx,
		`UPDATE memory_space_revision SET revision = 1 WHERE singleton = 1`)
	require.NoError(t, err)
	require.ErrorContains(t, s.RequirePristineStateSyncProjection(ctx),
		"pristine memory space revision")
}

func TestInsertAndGetMemory(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	rec := testMemory("m1", "agent1", "test content", "security")
	rec.Embedding = []float32{0.1, 0.2, 0.3}
	rec.ParentHash = "parent123"
	require.NoError(t, s.InsertMemory(ctx, rec))

	got, err := s.GetMemory(ctx, "m1")
	require.NoError(t, err)
	assert.Equal(t, "m1", got.MemoryID)
	assert.Equal(t, "agent1", got.SubmittingAgent)
	assert.Equal(t, "test content", got.Content)
	assert.Equal(t, memory.TypeObservation, got.MemoryType)
	assert.Equal(t, "security", got.DomainTag)
	assert.InDelta(t, 0.85, got.ConfidenceScore, 0.001)
	assert.Equal(t, memory.StatusProposed, got.Status)
	assert.Equal(t, "parent123", got.ParentHash)
	assert.InDeltaSlice(t, []float32{0.1, 0.2, 0.3}, got.Embedding, 0.001)

	// Not found
	_, err = s.GetMemory(ctx, "nonexistent")
	assert.Error(t, err)
}

func TestUpdateStatus(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	rec := testMemory("m1", "agent1", "content", "general")
	require.NoError(t, s.InsertMemory(ctx, rec))

	now := time.Now().UTC()

	// proposed -> committed
	require.NoError(t, s.UpdateStatus(ctx, "m1", memory.StatusCommitted, now))
	got, err := s.GetMemory(ctx, "m1")
	require.NoError(t, err)
	assert.Equal(t, memory.StatusCommitted, got.Status)
	assert.NotNil(t, got.CommittedAt)

	// committed -> deprecated
	require.NoError(t, s.UpdateStatus(ctx, "m1", memory.StatusDeprecated, now))
	got, err = s.GetMemory(ctx, "m1")
	require.NoError(t, err)
	assert.Equal(t, memory.StatusDeprecated, got.Status)
	assert.NotNil(t, got.DeprecatedAt)
}

func TestQuerySimilar(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	// Insert memories with different embeddings
	for i := 0; i < 5; i++ {
		rec := testMemory(fmt.Sprintf("m%d", i), "agent1", fmt.Sprintf("content %d", i), "general")
		emb := make([]float32, 3)
		emb[0] = float32(i) * 0.2
		emb[1] = 1.0 - float32(i)*0.2
		emb[2] = 0.5
		rec.Embedding = emb
		require.NoError(t, s.InsertMemory(ctx, rec))
	}

	// Query with embedding close to m4
	query := []float32{0.8, 0.2, 0.5}
	results, err := s.QuerySimilar(ctx, query, QueryOptions{TopK: 3})
	require.NoError(t, err)
	assert.Len(t, results, 3)

	// Domain filter
	rec := testMemory("msec", "agent1", "secure content", "security")
	rec.Embedding = []float32{0.9, 0.1, 0.5}
	require.NoError(t, s.InsertMemory(ctx, rec))

	results, err = s.QuerySimilar(ctx, query, QueryOptions{TopK: 10, DomainTag: "security"})
	require.NoError(t, err)
	assert.Len(t, results, 1)
	assert.Equal(t, "msec", results[0].MemoryID)
}

func TestQuerySimilar_TagFilter(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	// Three memories, different tag sets.
	for i, tags := range [][]string{{"alpha"}, {"beta"}, {"alpha", "gamma"}} {
		id := fmt.Sprintf("m%d", i)
		rec := testMemory(id, "agent1", fmt.Sprintf("content %d", i), "general")
		rec.Embedding = []float32{0.5, 0.5, 0.5}
		require.NoError(t, s.InsertMemory(ctx, rec))
		require.NoError(t, s.SetTags(ctx, id, tags))
	}
	// A fourth memory with no tags — must never match a tag filter.
	rec := testMemory("m3", "agent1", "untagged", "general")
	rec.Embedding = []float32{0.5, 0.5, 0.5}
	require.NoError(t, s.InsertMemory(ctx, rec))

	query := []float32{0.5, 0.5, 0.5}

	// Single-tag filter — expect the two memories with "alpha".
	results, err := s.QuerySimilar(ctx, query, QueryOptions{TopK: 10, Tags: []string{"alpha"}})
	require.NoError(t, err)
	ids := map[string]bool{}
	for _, r := range results {
		ids[r.MemoryID] = true
	}
	assert.True(t, ids["m0"])
	assert.True(t, ids["m2"])
	assert.False(t, ids["m1"])
	assert.False(t, ids["m3"], "untagged memory must not match")

	// Multi-tag filter is OR — expect all three tagged memories.
	results, err = s.QuerySimilar(ctx, query, QueryOptions{TopK: 10, Tags: []string{"alpha", "beta"}})
	require.NoError(t, err)
	assert.Len(t, results, 3)

	// Non-matching tag — expect empty.
	results, err = s.QuerySimilar(ctx, query, QueryOptions{TopK: 10, Tags: []string{"nonexistent"}})
	require.NoError(t, err)
	assert.Empty(t, results)

	// Empty Tags slice must not filter at all.
	results, err = s.QuerySimilar(ctx, query, QueryOptions{TopK: 10, Tags: nil})
	require.NoError(t, err)
	assert.Len(t, results, 4)
}

func TestInsertTriples(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	rec := testMemory("m1", "agent1", "Go is a language", "general")
	require.NoError(t, s.InsertMemory(ctx, rec))

	triples := []memory.KnowledgeTriple{
		{Subject: "Go", Predicate: "is_a", Object: "language"},
		{Subject: "Go", Predicate: "created_by", Object: "Google"},
	}
	require.NoError(t, s.InsertTriples(ctx, "m1", triples))
}

func TestInsertVoteAndGetVotes(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	rec := testMemory("m1", "agent1", "content", "general")
	require.NoError(t, s.InsertMemory(ctx, rec))

	createdAt := time.Now().UTC()
	vote := &ValidationVote{
		MemoryID:     "m1",
		ValidatorID:  "val1",
		Decision:     "accept",
		Rationale:    "looks good",
		WeightAtVote: 0.5,
		BlockHeight:  100,
		CreatedAt:    createdAt,
	}
	require.NoError(t, s.InsertVote(ctx, vote))

	vote2 := &ValidationVote{
		MemoryID:     "m1",
		ValidatorID:  "val2",
		Decision:     "reject",
		Rationale:    "not sure",
		WeightAtVote: 0.3,
		BlockHeight:  100,
		CreatedAt:    createdAt,
	}
	require.NoError(t, s.InsertVote(ctx, vote2))

	votes, err := s.GetVotes(ctx, "m1")
	require.NoError(t, err)
	assert.Len(t, votes, 2)
	assert.Equal(t, "val1", votes[0].ValidatorID)
	assert.Equal(t, "accept", votes[0].Decision)
}

func TestInsertCorroborationAndGetCorroborations(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	rec := testMemory("m1", "agent1", "content", "general")
	require.NoError(t, s.InsertMemory(ctx, rec))

	corr := &Corroboration{
		MemoryID:  "m1",
		AgentID:   "agent2",
		Evidence:  "I confirm this",
		CreatedAt: time.Now().UTC(),
	}
	require.NoError(t, s.InsertCorroboration(ctx, corr))

	corrs, err := s.GetCorroborations(ctx, "m1")
	require.NoError(t, err)
	assert.Len(t, corrs, 1)
	assert.Equal(t, "agent2", corrs[0].AgentID)
	assert.Equal(t, "I confirm this", corrs[0].Evidence)
}

func TestGetEvidenceCountsAndLinksAmong(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	for _, id := range []string{"m1", "m2", "m3", "m4"} {
		require.NoError(t, s.InsertMemory(ctx, testMemory(id, "agent1", "content "+id, "general")))
	}
	now := time.Now().UTC()
	// m1 has three audit rows from two distinct corroborators; m2 has one.
	require.NoError(t, s.InsertCorroboration(ctx, &Corroboration{MemoryID: "m1", AgentID: "a2", Evidence: "x", CreatedAt: now}))
	require.NoError(t, s.InsertCorroboration(ctx, &Corroboration{MemoryID: "m1", AgentID: "a2", Evidence: "updated x", CreatedAt: now.Add(time.Second)}))
	require.NoError(t, s.InsertCorroboration(ctx, &Corroboration{MemoryID: "m1", AgentID: "a3", Evidence: "y", CreatedAt: now}))
	require.NoError(t, s.InsertCorroboration(ctx, &Corroboration{MemoryID: "m2", AgentID: "a2", Evidence: "z", CreatedAt: now}))

	// m1 has three challenge audit rows from two distinct challengers; m2 has one.
	require.NoError(t, s.InsertChallenge(ctx, &ChallengeEntry{MemoryID: "m1", ChallengerID: "c2", Reason: "first", CreatedAt: now}))
	require.NoError(t, s.InsertChallenge(ctx, &ChallengeEntry{MemoryID: "m1", ChallengerID: "c2", Reason: "follow-up", CreatedAt: now.Add(time.Second)}))
	require.NoError(t, s.InsertChallenge(ctx, &ChallengeEntry{MemoryID: "m1", ChallengerID: "c3", Reason: "confirm", CreatedAt: now}))
	require.NoError(t, s.InsertChallenge(ctx, &ChallengeEntry{MemoryID: "m2", ChallengerID: "c2", Reason: "single", CreatedAt: now}))

	counts, err := s.GetCorroborationCounts(ctx, []string{"m1", "m2", "m3"})
	require.NoError(t, err)
	assert.Equal(t, 2, counts["m1"], "repeat rows from one agent must count once")
	assert.Equal(t, 1, counts["m2"])
	_, hasM3 := counts["m3"]
	assert.False(t, hasM3, "zero-count memories should be absent from the map")

	challengeCounts, err := s.GetChallengeCounts(ctx, []string{"m1", "m2", "m3"})
	require.NoError(t, err)
	assert.Equal(t, 2, challengeCounts["m1"], "repeat rows from one challenger must count once")
	assert.Equal(t, 1, challengeCounts["m2"])
	_, hasM3Challenge := challengeCounts["m3"]
	assert.False(t, hasM3Challenge, "zero-count memories should be absent from the map")

	// Canonical recovery fills only missing identities. Existing rich audit rows
	// are preserved, and rerunning recovery is idempotent.
	repaired, err := s.EnsureCanonicalEvidenceProjection(ctx, "m1", []string{"a2", "a4"}, []string{"c2", "c4"}, now)
	require.NoError(t, err)
	assert.True(t, repaired)
	repaired, err = s.EnsureCanonicalEvidenceProjection(ctx, "m1", []string{"a2", "a4"}, []string{"c2", "c4"}, now)
	require.NoError(t, err)
	assert.False(t, repaired, "rerunning an exact projection is a no-op")
	counts, err = s.GetCorroborationCounts(ctx, []string{"m1"})
	require.NoError(t, err)
	assert.Equal(t, 3, counts["m1"])
	challengeCounts, err = s.GetChallengeCounts(ctx, []string{"m1"})
	require.NoError(t, err)
	assert.Equal(t, 3, challengeCounts["m1"])
	var existingCorroborationRows, existingChallengeRows int
	require.NoError(t, s.conn.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM corroborations WHERE memory_id = ? AND agent_id = ?`, "m1", "a2").Scan(&existingCorroborationRows))
	require.NoError(t, s.conn.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM challenges WHERE memory_id = ? AND challenger_id = ?`, "m1", "c2").Scan(&existingChallengeRows))
	assert.Equal(t, 2, existingCorroborationRows)
	assert.Equal(t, 2, existingChallengeRows)

	// Links: m1->m2 and m2->m3 are among the queried set; m1->m4 must be excluded
	// because m4 is not in the queried (RBAC-visible) set.
	require.NoError(t, s.LinkMemories(ctx, "m1", "m2", "supports"))
	require.NoError(t, s.LinkMemories(ctx, "m2", "m3", "refines"))
	require.NoError(t, s.LinkMemories(ctx, "m1", "m4", "related"))

	links, err := s.GetLinksAmong(ctx, []string{"m1", "m2", "m3"})
	require.NoError(t, err)
	assert.Len(t, links, 2, "m1->m4 must be excluded (m4 outside the queried set)")
	got := map[string]string{}
	for _, l := range links {
		got[l.SourceID+"->"+l.TargetID] = l.LinkType
	}
	assert.Equal(t, "supports", got["m1->m2"])
	assert.Equal(t, "refines", got["m2->m3"])

	// Empty input is a no-op, not an error.
	ec, err := s.GetCorroborationCounts(ctx, nil)
	require.NoError(t, err)
	assert.Empty(t, ec)
	ch, err := s.GetChallengeCounts(ctx, nil)
	require.NoError(t, err)
	assert.Empty(t, ch)
	el, err := s.GetLinksAmong(ctx, nil)
	require.NoError(t, err)
	assert.Empty(t, el)
}

func TestLinkMemoriesRetypeUpdatesInPlace(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	for _, id := range []string{"m1", "m2"} {
		require.NoError(t, s.InsertMemory(ctx, testMemory(id, "agent1", "content "+id, "general")))
	}

	// First link: m1 -> m2 as 'related' (e.g. auto-created alongside a capture).
	require.NoError(t, s.LinkMemories(ctx, "m1", "m2", "related"))
	// Re-link the SAME pair with a stronger type. This must UPDATE the type in place,
	// not be silently discarded — the previous `ON CONFLICT DO NOTHING` dropped it, so
	// a related->supersedes upgrade vanished with no error.
	require.NoError(t, s.LinkMemories(ctx, "m1", "m2", "supersedes"))

	links, err := s.GetLinksAmong(ctx, []string{"m1", "m2"})
	require.NoError(t, err)
	require.Len(t, links, 1, "a pair still holds exactly one link (PK is source+target)")
	assert.Equal(t, "supersedes", links[0].LinkType, "re-linking a pair updates its type; last write wins")

	// Re-asserting the same type is an idempotent no-op: still one row, same type.
	require.NoError(t, s.LinkMemories(ctx, "m1", "m2", "supersedes"))
	links, err = s.GetLinksAmong(ctx, []string{"m1", "m2"})
	require.NoError(t, err)
	require.Len(t, links, 1)
	assert.Equal(t, "supersedes", links[0].LinkType)

	// The reverse direction is a distinct pair and is unaffected by the upsert.
	require.NoError(t, s.LinkMemories(ctx, "m2", "m1", "refines"))
	links, err = s.GetLinksAmong(ctx, []string{"m1", "m2"})
	require.NoError(t, err)
	assert.Len(t, links, 2, "m1->m2 and m2->m1 are independent links")
}

func TestEvidenceProjectionCompletenessIsOneWayAndDefaultsComplete(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	require.NoError(t, s.InsertMemory(ctx, testMemory("m1", "agent1", "content m1", "general")))
	require.NoError(t, s.InsertMemory(ctx, testMemory("m2", "agent1", "content m2", "general")))

	exists, err := s.HasMemoryProjection(ctx, "m1")
	require.NoError(t, err)
	assert.True(t, exists)
	exists, err = s.HasMemoryProjection(ctx, "missing")
	require.NoError(t, err)
	assert.False(t, exists)

	complete, err := s.GetEvidenceProjectionCompleteness(ctx, []string{"m1", "m2"})
	require.NoError(t, err)
	assert.True(t, complete["m1"])
	assert.True(t, complete["m2"], "an absent marker is backward-compatible complete")

	require.NoError(t, s.MarkEvidenceProjectionIncomplete(ctx, "m1"))
	require.NoError(t, s.MarkEvidenceProjectionIncomplete(ctx, "m1"), "marking is idempotent")
	now := time.Now().UTC()
	require.NoError(t, s.InsertCorroboration(ctx, &Corroboration{
		MemoryID: "m1", AgentID: "later-supporter", Evidence: "new native evidence", CreatedAt: now,
	}))
	require.NoError(t, s.InsertChallenge(ctx, &ChallengeEntry{
		MemoryID: "m1", ChallengerID: "later-challenger", Reason: "new native evidence", CreatedAt: now,
	}))
	complete, err = s.GetEvidenceProjectionCompleteness(ctx, []string{"m1", "m2"})
	require.NoError(t, err)
	assert.False(t, complete["m1"], "later ordinary writes cannot restore lost lifetime history")
	assert.True(t, complete["m2"])

	complete, err = EvidenceProjectionCompleteness(ctx, struct{}{}, []string{"legacy"})
	require.NoError(t, err)
	assert.True(t, complete["legacy"], "stores without provenance support retain compatibility")
	complete, err = s.GetEvidenceProjectionCompleteness(ctx, nil)
	require.NoError(t, err)
	assert.Empty(t, complete)
}

func TestGetPendingByDomain(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	// Insert proposed memories in different domains
	for i := 0; i < 3; i++ {
		rec := testMemory(fmt.Sprintf("sec%d", i), "agent1", fmt.Sprintf("sec content %d", i), "security")
		require.NoError(t, s.InsertMemory(ctx, rec))
	}
	rec := testMemory("gen1", "agent1", "general content", "general")
	require.NoError(t, s.InsertMemory(ctx, rec))

	// Exact match
	results, err := s.GetPendingByDomain(ctx, "security", 10)
	require.NoError(t, err)
	assert.Len(t, results, 3)

	// Wildcard
	results, err = s.GetPendingByDomain(ctx, "%", 10)
	require.NoError(t, err)
	assert.Len(t, results, 4)
}

func TestOldestProposedCreatedAtAndPendingCount(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	// Empty store: no proposed rows -> ok=false, count 0.
	_, ok, err := s.OldestProposedCreatedAt(ctx)
	require.NoError(t, err)
	assert.False(t, ok, "empty store must report no proposed watermark")
	n, err := s.ProposedPendingCount(ctx)
	require.NoError(t, err)
	assert.Equal(t, 0, n)

	// Two proposed memories, one much older — MIN must pick the old one.
	oldRec := testMemory("m-old", "agent1", "the oldest proposed memory body", "general")
	oldRec.CreatedAt = time.Now().UTC().Add(-90 * time.Minute)
	require.NoError(t, s.InsertMemory(ctx, oldRec))
	newRec := testMemory("m-new", "agent1", "a newer proposed memory body", "general")
	require.NoError(t, s.InsertMemory(ctx, newRec))

	got, ok, err := s.OldestProposedCreatedAt(ctx)
	require.NoError(t, err)
	require.True(t, ok)
	assert.WithinDuration(t, oldRec.CreatedAt, got, time.Second)
	n, err = s.ProposedPendingCount(ctx)
	require.NoError(t, err)
	assert.Equal(t, 2, n)

	// Committing the old row moves the watermark to the newer one and shrinks
	// the count — only status='proposed' rows feed the stuck-memory alarm.
	require.NoError(t, s.UpdateStatus(ctx, "m-old", memory.StatusCommitted, time.Now().UTC()))
	got, ok, err = s.OldestProposedCreatedAt(ctx)
	require.NoError(t, err)
	require.True(t, ok)
	assert.WithinDuration(t, newRec.CreatedAt, got, time.Second)
	n, err = s.ProposedPendingCount(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, n)
}

func TestListMemories(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	for i := 0; i < 10; i++ {
		domain := "general"
		if i%2 == 0 {
			domain = "security"
		}
		rec := testMemory(fmt.Sprintf("m%d", i), "agent1", fmt.Sprintf("content %d", i), domain)
		rec.CreatedAt = time.Now().UTC().Add(time.Duration(i) * time.Second)
		require.NoError(t, s.InsertMemory(ctx, rec))
	}

	// Pagination
	records, total, err := s.ListMemories(ctx, ListOptions{Limit: 3, Offset: 0})
	require.NoError(t, err)
	assert.Equal(t, 10, total)
	assert.Len(t, records, 3)

	// Domain filter
	records, total, err = s.ListMemories(ctx, ListOptions{DomainTag: "security", Limit: 50})
	require.NoError(t, err)
	assert.Equal(t, 5, total)
	assert.Len(t, records, 5)

	// Sort by oldest
	records, _, err = s.ListMemories(ctx, ListOptions{Limit: 2, Sort: "oldest"})
	require.NoError(t, err)
	assert.Equal(t, "m0", records[0].MemoryID)
}

func TestGetStats(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	rec := testMemory("m1", "agent1", "content1", "security")
	require.NoError(t, s.InsertMemory(ctx, rec))
	rec2 := testMemory("m2", "agent1", "content2", "general")
	require.NoError(t, s.InsertMemory(ctx, rec2))

	stats, err := s.GetStats(ctx)
	require.NoError(t, err)
	assert.Equal(t, 2, stats.TotalMemories)
	assert.Equal(t, 1, stats.ByDomain["security"])
	assert.Equal(t, 1, stats.ByDomain["general"])
	assert.Equal(t, 2, stats.ByStatus["proposed"])
	assert.NotNil(t, stats.LastActivity)
}

func TestGetTimeline(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	now := time.Now().UTC()
	for i := 0; i < 3; i++ {
		rec := testMemory(fmt.Sprintf("m%d", i), "agent1", fmt.Sprintf("content %d", i), "general")
		rec.CreatedAt = now.Add(-time.Duration(i) * time.Hour)
		require.NoError(t, s.InsertMemory(ctx, rec))
	}

	buckets, err := s.GetTimeline(ctx, now.Add(-24*time.Hour), now.Add(time.Hour), "", "hour")
	require.NoError(t, err)
	assert.NotEmpty(t, buckets)

	total := 0
	for _, b := range buckets {
		total += b.Count
	}
	assert.Equal(t, 3, total)
}

func TestPresentationDomainExclusions(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	now := time.Now().UTC()

	visible := testMemory("visible", "agent1", "shared searchable content", "general")
	visible.CreatedAt = now
	require.NoError(t, s.InsertMemory(ctx, visible))
	internal := testMemory("internal", "agent1", "shared searchable content", "SAGE-SYNCAUDIT-GRP-ABC")
	internal.CreatedAt = now
	require.NoError(t, s.InsertMemory(ctx, internal))

	prefixes := []string{"sage-syncaudit-"}

	records, total, err := s.ListMemories(ctx, ListOptions{
		Limit:                 10,
		ExcludeDomainPrefixes: prefixes,
	})
	require.NoError(t, err)
	require.Equal(t, 1, total)
	require.Len(t, records, 1)
	assert.Equal(t, "visible", records[0].MemoryID)

	results, err := s.SearchByText(ctx, "searchable", QueryOptions{
		TopK:                  10,
		ExcludeDomainPrefixes: prefixes,
	})
	require.NoError(t, err)
	require.Len(t, results, 1)
	assert.Equal(t, "visible", results[0].MemoryID)

	stats, err := s.GetStatsExcludingDomainPrefixes(ctx, prefixes)
	require.NoError(t, err)
	assert.Equal(t, 1, stats.TotalMemories)
	assert.Equal(t, map[string]int{"general": 1}, stats.ByDomain)
	assert.Equal(t, 1, stats.ByStatus[string(memory.StatusProposed)])
	assert.Equal(t, 1, stats.ByAgent["agent1"])

	buckets, err := s.GetTimelineExcludingDomainPrefixes(
		ctx, now.Add(-time.Hour), now.Add(time.Hour), "", "hour", prefixes,
	)
	require.NoError(t, err)
	timelineTotal := 0
	for _, bucket := range buckets {
		timelineTotal += bucket.Count
	}
	assert.Equal(t, 1, timelineTotal)
}

func TestDeleteMemory(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	rec := testMemory("m1", "agent1", "content", "general")
	require.NoError(t, s.InsertMemory(ctx, rec))

	require.NoError(t, s.DeleteMemory(ctx, "m1"))

	got, err := s.GetMemory(ctx, "m1")
	require.NoError(t, err)
	assert.Equal(t, memory.StatusDeprecated, got.Status)
	assert.NotNil(t, got.DeprecatedAt)
}

func TestUpdateDomainTag(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	rec := testMemory("m1", "agent1", "content", "general")
	require.NoError(t, s.InsertMemory(ctx, rec))

	require.NoError(t, s.UpdateDomainTag(ctx, "m1", "security"))

	got, err := s.GetMemory(ctx, "m1")
	require.NoError(t, err)
	assert.Equal(t, "security", got.DomainTag)
}

func TestValidatorScores(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	now := time.Now().UTC()
	score := &ValidatorScore{
		ValidatorID:   "val1",
		WeightedSum:   10.5,
		WeightDenom:   5.0,
		VoteCount:     20,
		ExpertiseVec:  []float64{0.1, 0.2, 0.3},
		LastActiveTS:  &now,
		CurrentWeight: 0.75,
		UpdatedAt:     now,
	}
	require.NoError(t, s.UpdateScore(ctx, score))

	got, err := s.GetScore(ctx, "val1")
	require.NoError(t, err)
	assert.Equal(t, "val1", got.ValidatorID)
	assert.InDelta(t, 10.5, got.WeightedSum, 0.001)
	assert.Equal(t, int64(20), got.VoteCount)
	assert.InDeltaSlice(t, []float64{0.1, 0.2, 0.3}, got.ExpertiseVec, 0.001)

	// Not found
	_, err = s.GetScore(ctx, "nonexistent")
	assert.Error(t, err)

	// GetAllScores
	score2 := &ValidatorScore{
		ValidatorID:   "val2",
		WeightedSum:   5.0,
		WeightDenom:   2.0,
		VoteCount:     10,
		ExpertiseVec:  []float64{0.4, 0.5},
		CurrentWeight: 0.5,
		UpdatedAt:     now,
	}
	require.NoError(t, s.UpdateScore(ctx, score2))

	all, err := s.GetAllScores(ctx)
	require.NoError(t, err)
	assert.Len(t, all, 2)

	// InsertEpochScore
	epoch := &EpochScore{
		EpochNum:         1,
		BlockHeight:      100,
		ValidatorID:      "val1",
		Accuracy:         0.9,
		DomainScore:      0.8,
		RecencyScore:     0.7,
		CorrScore:        0.6,
		RawWeight:        0.5,
		CappedWeight:     0.45,
		NormalizedWeight: 0.4,
	}
	require.NoError(t, s.InsertEpochScore(ctx, epoch))
}

func TestAccessStore(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	now := time.Now().UTC()

	// InsertAccessGrant
	grant := &AccessGrantEntry{
		Domain:        "security",
		GranteeID:     "agent1",
		GranterID:     "admin",
		Level:         2,
		CreatedHeight: 100,
		CreatedAt:     now,
	}
	require.NoError(t, s.InsertAccessGrant(ctx, grant))

	// GetActiveGrants
	grants, err := s.GetActiveGrants(ctx, "agent1")
	require.NoError(t, err)
	assert.Len(t, grants, 1)
	assert.Equal(t, "security", grants[0].Domain)
	assert.Equal(t, uint8(2), grants[0].Level)

	// The bounded candidate reader filters expiry before LIMIT. Otherwise old
	// expired rows can permanently crowd a later live grant out of status.
	expiredAt := now.Add(-time.Minute)
	for i := 0; i < 3; i++ {
		require.NoError(t, s.InsertAccessGrant(ctx, &AccessGrantEntry{
			Domain: fmt.Sprintf("expired-%d", i), GranteeID: "bounded-agent",
			GranterID: "admin", Level: 1, ExpiresAt: &expiredAt,
			CreatedHeight: int64(i + 1), CreatedAt: now.Add(time.Duration(i-10) * time.Hour),
		}))
	}
	require.NoError(t, s.InsertAccessGrant(ctx, &AccessGrantEntry{
		Domain: "live-bounded", GranteeID: "bounded-agent", GranterID: "admin", Level: 1,
		CreatedHeight: 10, CreatedAt: now,
	}))
	bounded, err := s.GetActiveGrantsBounded(ctx, "bounded-agent", 1)
	require.NoError(t, err)
	require.Len(t, bounded, 1)
	require.Equal(t, "live-bounded", bounded[0].Domain)

	// RevokeGrant
	require.NoError(t, s.RevokeGrant(ctx, "security", "agent1", 200))
	grants, err = s.GetActiveGrants(ctx, "agent1")
	require.NoError(t, err)
	assert.Len(t, grants, 0)

	// InsertAccessRequest + UpdateAccessRequestStatus
	req := &AccessRequestEntry{
		RequestID:     "req1",
		RequesterID:   "agent2",
		TargetDomain:  "security",
		Justification: "need access",
		Status:        "pending",
		CreatedHeight: 100,
		CreatedAt:     now,
	}
	require.NoError(t, s.InsertAccessRequest(ctx, req))
	require.NoError(t, s.UpdateAccessRequestStatus(ctx, "req1", "approved", 200))

	// InsertAccessLog
	log := &AccessLogEntry{
		AgentID:     "agent1",
		Domain:      "security",
		Action:      "read",
		MemoryIDs:   []string{"m1", "m2"},
		BlockHeight: 100,
		CreatedAt:   now,
	}
	require.NoError(t, s.InsertAccessLog(ctx, log))

	// InsertDomain + GetDomain
	domain := &DomainEntry{
		DomainName:    "test-domain",
		OwnerAgentID:  "admin",
		Description:   "a test domain",
		CreatedHeight: 100,
		CreatedAt:     now,
	}
	require.NoError(t, s.InsertDomain(ctx, domain))

	got, err := s.GetDomain(ctx, "test-domain")
	require.NoError(t, err)
	assert.Equal(t, "test-domain", got.DomainName)
	assert.Equal(t, "admin", got.OwnerAgentID)
	assert.Equal(t, "a test domain", got.Description)
}

func TestOrgStore(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	now := time.Now().UTC()

	// InsertOrg + GetOrg
	org := &OrgEntry{
		OrgID:         "org1",
		Name:          "Test Org",
		Description:   "test org desc",
		AdminAgentID:  "admin1",
		CreatedHeight: 100,
		CreatedAt:     now,
	}
	require.NoError(t, s.InsertOrg(ctx, org))

	gotOrg, err := s.GetOrg(ctx, "org1")
	require.NoError(t, err)
	assert.Equal(t, "Test Org", gotOrg.Name)
	assert.Equal(t, "admin1", gotOrg.AdminAgentID)

	// InsertOrgMember + GetOrgMembers
	member := &OrgMemberEntry{
		OrgID:         "org1",
		AgentID:       "agent1",
		Clearance:     ClearanceConfidential,
		Role:          "member",
		CreatedHeight: 100,
		CreatedAt:     now,
	}
	require.NoError(t, s.InsertOrgMember(ctx, member))

	members, err := s.GetOrgMembers(ctx, "org1")
	require.NoError(t, err)
	assert.Len(t, members, 1)
	assert.Equal(t, ClearanceConfidential, members[0].Clearance)

	// UpdateMemberClearance
	require.NoError(t, s.UpdateMemberClearance(ctx, "org1", "agent1", ClearanceSecret))
	members, err = s.GetOrgMembers(ctx, "org1")
	require.NoError(t, err)
	assert.Equal(t, ClearanceSecret, members[0].Clearance)

	// RemoveOrgMember
	require.NoError(t, s.RemoveOrgMember(ctx, "org1", "agent1", 200))
	members, err = s.GetOrgMembers(ctx, "org1")
	require.NoError(t, err)
	assert.Len(t, members, 0)

	// Federation
	fed := &FederationEntry{
		FederationID:     "fed1",
		ProposerOrgID:    "org1",
		TargetOrgID:      "org2",
		AllowedDomains:   []string{"security", "general"},
		MaxClearance:     ClearanceConfidential,
		RequiresApproval: true,
		Status:           "proposed",
		CreatedHeight:    100,
		CreatedAt:        now,
	}
	require.NoError(t, s.InsertFederation(ctx, fed))

	gotFed, err := s.GetFederation(ctx, "fed1")
	require.NoError(t, err)
	assert.Equal(t, "org1", gotFed.ProposerOrgID)
	assert.True(t, gotFed.RequiresApproval)
	assert.Equal(t, []string{"security", "general"}, gotFed.AllowedDomains)

	// ApproveFederation
	require.NoError(t, s.ApproveFederation(ctx, "fed1", 200))
	gotFed, err = s.GetFederation(ctx, "fed1")
	require.NoError(t, err)
	assert.Equal(t, "active", gotFed.Status)

	// GetActiveFederations
	feds, err := s.GetActiveFederations(ctx, "org1")
	require.NoError(t, err)
	assert.Len(t, feds, 1)

	// RevokeFederation
	require.NoError(t, s.RevokeFederation(ctx, "fed1", 300))
	gotFed, err = s.GetFederation(ctx, "fed1")
	require.NoError(t, err)
	assert.Equal(t, "revoked", gotFed.Status)

	// Departments
	dept := &DeptEntry{
		OrgID:         "org1",
		DeptID:        "dept1",
		DeptName:      "Engineering",
		Description:   "eng dept",
		CreatedHeight: 100,
	}
	require.NoError(t, s.InsertDept(ctx, dept))

	gotDept, err := s.GetDept(ctx, "org1", "dept1")
	require.NoError(t, err)
	assert.Equal(t, "Engineering", gotDept.DeptName)

	depts, err := s.GetOrgDepts(ctx, "org1")
	require.NoError(t, err)
	assert.Len(t, depts, 1)

	// Department members
	deptMember := &DeptMemberEntry{
		OrgID:         "org1",
		DeptID:        "dept1",
		AgentID:       "agent2",
		Clearance:     ClearanceInternal,
		Role:          "member",
		CreatedHeight: 100,
		CreatedAt:     now,
	}
	require.NoError(t, s.InsertDeptMember(ctx, deptMember))

	deptMembers, err := s.GetDeptMembers(ctx, "org1", "dept1")
	require.NoError(t, err)
	assert.Len(t, deptMembers, 1)

	require.NoError(t, s.UpdateDeptMemberClearance(ctx, "org1", "dept1", "agent2", ClearanceSecret))
	deptMembers, err = s.GetDeptMembers(ctx, "org1", "dept1")
	require.NoError(t, err)
	assert.Equal(t, ClearanceSecret, deptMembers[0].Clearance)

	require.NoError(t, s.RemoveDeptMember(ctx, "org1", "dept1", "agent2", 200))
	deptMembers, err = s.GetDeptMembers(ctx, "org1", "dept1")
	require.NoError(t, err)
	assert.Len(t, deptMembers, 0)
}

func TestPing(t *testing.T) {
	s := newTestStore(t)
	require.NoError(t, s.Ping(context.Background()))
}

// --- Agent store tests ---

func testAgent(id, name, role string) *AgentEntry {
	return &AgentEntry{
		AgentID:   id,
		Name:      name,
		Role:      role,
		Status:    "pending",
		Clearance: 1,
		CreatedAt: time.Now().UTC(),
	}
}

func TestCreateAndGetAgent(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	agent := testAgent("agent-1", "Agent One", "validator")
	agent.Avatar = "avatar.png"
	agent.BootBio = "I am agent one"
	agent.ValidatorPubkey = "pubkey123"
	agent.NodeID = "node-1"
	agent.P2PAddress = "tcp://127.0.0.1:26656"
	agent.OrgID = "org-1"
	agent.DeptID = "dept-1"
	agent.DomainAccess = "security,general"
	agent.BundlePath = "/bundles/agent-1.tar.gz"

	require.NoError(t, s.CreateAgent(ctx, agent))

	got, err := s.GetAgent(ctx, "agent-1")
	require.NoError(t, err)
	assert.Equal(t, "agent-1", got.AgentID)
	assert.Equal(t, "Agent One", got.Name)
	assert.Equal(t, "validator", got.Role)
	assert.Equal(t, "avatar.png", got.Avatar)
	assert.Equal(t, "I am agent one", got.BootBio)
	assert.Equal(t, "pubkey123", got.ValidatorPubkey)
	assert.Equal(t, "node-1", got.NodeID)
	assert.Equal(t, "tcp://127.0.0.1:26656", got.P2PAddress)
	assert.Equal(t, "pending", got.Status)
	assert.Equal(t, 1, got.Clearance)
	assert.Equal(t, "org-1", got.OrgID)
	assert.Equal(t, "dept-1", got.DeptID)
	assert.Equal(t, "security,general", got.DomainAccess)
	assert.Equal(t, "/bundles/agent-1.tar.gz", got.BundlePath)

	// Not found
	_, err = s.GetAgent(ctx, "nonexistent")
	assert.Error(t, err)
}

func TestListAgents(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	for i := 0; i < 3; i++ {
		a := testAgent(fmt.Sprintf("agent-%d", i), fmt.Sprintf("Agent %d", i), "validator")
		require.NoError(t, s.CreateAgent(ctx, a))
	}

	agents, err := s.ListAgents(ctx)
	require.NoError(t, err)
	assert.Len(t, agents, 3)

	// Remove one agent — ListAgents excludes removed agents
	require.NoError(t, s.RemoveAgent(ctx, "agent-1"))

	agents, err = s.ListAgents(ctx)
	require.NoError(t, err)
	assert.Len(t, agents, 2, "removed agent should be excluded from list")

	// But GetAgent still returns the removed agent with status "removed"
	removed, err := s.GetAgent(ctx, "agent-1")
	require.NoError(t, err)
	assert.Equal(t, "removed", removed.Status)
	assert.NotNil(t, removed.RemovedAt)
}

func TestAgentReadsExposeLatestCommittedMemoryActivity(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	agent := testAgent("agent-activity", "Activity Agent", "member")
	require.NoError(t, s.CreateAgent(ctx, agent))

	older := "2026-08-03T10:00:00Z"
	latest := "2026-08-05T11:30:00Z"
	for _, row := range []struct {
		id, status, createdAt, committedAt string
	}{
		{id: "committed-old", status: "committed", createdAt: older, committedAt: older},
		{id: "committed-latest", status: "committed", createdAt: older, committedAt: latest},
		{id: "proposed-newer", status: "proposed", createdAt: "2026-08-05T12:00:00Z"},
	} {
		_, err := s.conn.ExecContext(ctx, `
			INSERT INTO memories (memory_id, submitting_agent, content, content_hash, memory_type, domain_tag,
				confidence_score, status, created_at, committed_at)
			VALUES (?, ?, ?, ?, 'fact', 'agent-activity', 1, ?, ?, NULLIF(?, ''))`,
			row.id, agent.AgentID, row.id, []byte(row.id), row.status, row.createdAt, row.committedAt)
		require.NoError(t, err)
	}

	got, err := s.GetAgent(ctx, agent.AgentID)
	require.NoError(t, err)
	require.NotNil(t, got.LastCommittedMemoryAt)
	assert.Equal(t, latest, got.LastCommittedMemoryAt.UTC().Format(time.RFC3339))

	agents, err := s.ListAgents(ctx)
	require.NoError(t, err)
	require.Len(t, agents, 1)
	require.NotNil(t, agents[0].LastCommittedMemoryAt)
	assert.Equal(t, latest, agents[0].LastCommittedMemoryAt.UTC().Format(time.RFC3339))
}

func TestSQLiteAgentCapabilitiesRoundTripCreateGetListAndUpdate(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	agent := testAgent("capability-agent", "Capability Agent", "member")
	agent.Capabilities = AgentCapabilityReadAllDomains | AgentCapabilityDenyForeignDomainWrite
	require.NoError(t, s.CreateAgent(ctx, agent))

	got, err := s.GetAgent(ctx, agent.AgentID)
	require.NoError(t, err)
	assert.Equal(t, agent.Capabilities, got.Capabilities)

	agents, err := s.ListAgents(ctx)
	require.NoError(t, err)
	require.Len(t, agents, 1)
	assert.Equal(t, agent.Capabilities, agents[0].Capabilities)

	got.Capabilities = AgentCapabilityDenyFederatedPipe
	require.NoError(t, s.UpdateAgent(ctx, got))
	updated, err := s.GetAgent(ctx, agent.AgentID)
	require.NoError(t, err)
	assert.Equal(t, AgentCapabilityDenyFederatedPipe, updated.Capabilities)
}

func TestFindPipeContactLookupCandidatesSupportsBoundedCaseInsensitiveSubstring(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	exact := testAgent("agent-exact", "Innovium", "member")
	exact.Status = "active"
	exact.RegisteredName = "innovium-agent"
	exact.Provider = "claude-code"
	partial := testAgent("agent-partial", "Innovium Research", "member")
	partial.Status = "active"
	partial.RegisteredName = "research-worker"
	partial.Provider = "other"
	require.NoError(t, s.CreateAgent(ctx, exact))
	require.NoError(t, s.CreateAgent(ctx, partial))

	byName, err := s.FindPipeContactLookupCandidates(ctx, "iNnOvIuM", 64)
	require.NoError(t, err)
	require.Len(t, byName, 2)
	assert.Equal(t, exact.AgentID, byName[0].AgentID)
	assert.Equal(t, partial.AgentID, byName[1].AgentID)

	byRegistered, err := s.FindPipeContactLookupCandidates(ctx, "INNOVIUM-AGENT", 64)
	require.NoError(t, err)
	require.Len(t, byRegistered, 1)
	assert.Equal(t, exact.AgentID, byRegistered[0].AgentID)

	partialOnly, err := s.FindPipeContactLookupCandidates(ctx, "nov", 64)
	require.NoError(t, err)
	require.Len(t, partialOnly, 2)
	assert.Equal(t, exact.AgentID, partialOnly[0].AgentID)
	assert.Equal(t, partial.AgentID, partialOnly[1].AgentID)

	literalWildcard, err := s.FindPipeContactLookupCandidates(ctx, "%", 64)
	require.NoError(t, err)
	assert.Empty(t, literalWildcard, "LIKE metacharacters must not widen federated discovery")

	limited, err := s.FindPipeContactLookupCandidates(ctx, "nov", 1)
	require.NoError(t, err)
	require.Len(t, limited, 1)
	assert.Equal(t, exact.AgentID, limited[0].AgentID)
}

func TestFindAgentsByNameSupportsBoundedLocalSubstringLookup(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	voice := testAgent("agent-voice", "MYNAH (SAGE Voice Bridge Agent)", "member")
	voice.Status = "active"
	voice.RegisteredName = "SAGE Voice Bridge"
	voice.Provider = "mynah-appliance"
	mac := testAgent("agent-mac", "MYNAH (Mac App)", "member")
	mac.Status = "active"
	mac.RegisteredName = "MYNAH Mac"
	mac.Provider = "mynah-app"
	inactive := testAgent("agent-inactive", "MYNAH (retired preview)", "member")
	inactive.Status = "inactive"
	removed := testAgent("agent-removed", "MYNAH (removed)", "member")
	removed.Status = "active"
	unicode := testAgent("agent-unicode", "MÜNAH (Unicode Agent)", "member")
	unicode.Status = "active"
	require.NoError(t, s.CreateAgent(ctx, voice))
	require.NoError(t, s.CreateAgent(ctx, mac))
	require.NoError(t, s.CreateAgent(ctx, inactive))
	require.NoError(t, s.CreateAgent(ctx, removed))
	require.NoError(t, s.CreateAgent(ctx, unicode))
	require.NoError(t, s.RemoveAgent(ctx, removed.AgentID))

	brand, err := s.FindAgentsByName(ctx, "mynah", 20)
	require.NoError(t, err)
	require.Len(t, brand, 2)
	assert.Equal(t, []string{mac.AgentID, voice.AgentID}, []string{brand[0].AgentID, brand[1].AgentID})

	bridge, err := s.FindAgentsByName(ctx, "voice bridge", 20)
	require.NoError(t, err)
	require.Len(t, bridge, 1)
	assert.Equal(t, voice.AgentID, bridge[0].AgentID)

	provider, err := s.FindAgentsByName(ctx, "appliance", 20)
	require.NoError(t, err)
	require.Len(t, provider, 1)
	assert.Equal(t, voice.AgentID, provider[0].AgentID)

	byID, err := s.FindAgentsByName(ctx, voice.AgentID, 20)
	require.NoError(t, err)
	require.Len(t, byID, 1)
	assert.Equal(t, voice.AgentID, byID[0].AgentID)

	literalWildcard, err := s.FindAgentsByName(ctx, "%", 20)
	require.NoError(t, err)
	assert.Empty(t, literalWildcard, "LIKE metacharacters in a human query must not widen the roster scan")

	limited, err := s.FindAgentsByName(ctx, "mynah", 1)
	require.NoError(t, err)
	assert.Len(t, limited, 1)

	unicodeExactCase, err := s.FindAgentsByName(ctx, "mÜnah", 20)
	require.NoError(t, err)
	require.Len(t, unicodeExactCase, 1)
	assert.Equal(t, unicode.AgentID, unicodeExactCase[0].AgentID)

	unicodeDifferentCase, err := s.FindAgentsByName(ctx, "münah", 20)
	require.NoError(t, err)
	assert.Empty(t, unicodeDifferentCase, "non-ASCII code points require registered casing")
}

func TestFindAgentsByNamePageUsesStableBoundedOffset(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	for i := 0; i < 25; i++ {
		agent := testAgent(
			fmt.Sprintf("agent-page-%02d", i),
			fmt.Sprintf("claude %02d pending", i),
			"member",
		)
		agent.Status = "active"
		agent.Provider = "claude-code"
		require.NoError(t, s.CreateAgent(ctx, agent))
	}

	first, err := s.FindAgentsByNamePage(ctx, "claude", 200, 0)
	require.NoError(t, err)
	require.Len(t, first, maxAgentNameLookupResults)
	assert.Equal(t, "agent-page-00", first[0].AgentID)
	assert.Equal(t, "agent-page-19", first[19].AgentID)

	second, err := s.FindAgentsByNamePage(ctx, "claude", 200, maxAgentNameLookupResults)
	require.NoError(t, err)
	require.Len(t, second, 5)
	assert.Equal(t, "agent-page-20", second[0].AgentID)
	assert.Equal(t, "agent-page-24", second[4].AgentID)

	candidates, err := s.FindAgentLookupCandidates(ctx, "claude", maxAgentNameLookupCandidates)
	require.NoError(t, err)
	require.Len(t, candidates, 25,
		"the REST lookup candidate batch must be one query, not repeated public pages")
}

func TestUpdateAgent(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	agent := testAgent("agent-1", "Original Name", "observer")
	require.NoError(t, s.CreateAgent(ctx, agent))

	agent.Name = "Updated Name"
	agent.Role = "validator"
	agent.Clearance = 3
	require.NoError(t, s.UpdateAgent(ctx, agent))

	got, err := s.GetAgent(ctx, "agent-1")
	require.NoError(t, err)
	assert.Equal(t, "Updated Name", got.Name)
	assert.Equal(t, "validator", got.Role)
	assert.Equal(t, 3, got.Clearance)
}

func TestRemoveAgent(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	agent := testAgent("agent-1", "Agent One", "validator")
	require.NoError(t, s.CreateAgent(ctx, agent))

	require.NoError(t, s.RemoveAgent(ctx, "agent-1"))

	got, err := s.GetAgent(ctx, "agent-1")
	require.NoError(t, err)
	assert.Equal(t, "removed", got.Status)
	assert.NotNil(t, got.RemovedAt)
}

func TestUpdateAgentStatus(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	agent := testAgent("agent-1", "Agent One", "validator")
	require.NoError(t, s.CreateAgent(ctx, agent))

	require.NoError(t, s.UpdateAgentStatus(ctx, "agent-1", "active"))

	got, err := s.GetAgent(ctx, "agent-1")
	require.NoError(t, err)
	assert.Equal(t, "active", got.Status)
}

func TestUpdateAgentLastSeen(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	agent := testAgent("agent-1", "Agent One", "validator")
	require.NoError(t, s.CreateAgent(ctx, agent))

	now := time.Now().UTC().Truncate(time.Millisecond)
	require.NoError(t, s.UpdateAgentLastSeen(ctx, "agent-1", now))

	got, err := s.GetAgent(ctx, "agent-1")
	require.NoError(t, err)
	require.NotNil(t, got.LastSeen)
	assert.WithinDuration(t, now, *got.LastSeen, time.Second)
	assert.Equal(t, "active", got.Status, "UpdateAgentLastSeen should also set status to active")
}

func TestAgentActivityDuringPeerDelivery(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	require.NoError(t, s.CreateAgent(ctx, &AgentEntry{AgentID: "contact-agent", Name: "owner", Status: "active"}))
	now := time.Now().UTC().Truncate(time.Millisecond)
	touch := func() <-chan error {
		done := make(chan error, 1)
		go func() { done <- s.UpdateAgentLastSeen(ctx, "contact-agent", now) }()
		return done
	}

	unlock := s.LockAgentContactRead()
	done := touch()
	select {
	case err := <-done:
		unlock()
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		unlock()
		require.NoError(t, <-done)
		t.Fatal("local activity waited for a peer to reply")
	}
	entry, err := s.GetAgent(ctx, "contact-agent")
	require.NoError(t, err)
	require.NotNil(t, entry.LastSeen)
	require.True(t, entry.LastSeen.Equal(now))
	require.Equal(t, "active", entry.Status)
	require.ErrorContains(t, s.RunInTx(ctx, func(tx OffchainStore) error {
		return tx.UpdateAgentLastSeen(ctx, "contact-agent", now)
	}), "requires RunInAgentContactTx")

	// Reactivation actually changes who is available for contact.
	require.NoError(t, s.UpdateAgentStatus(ctx, "contact-agent", "inactive"))
	unlock = s.LockAgentContactRead()
	done = touch()
	select {
	case err := <-done:
		unlock()
		t.Fatalf("reactivation bypassed the active delivery: %v", err)
	case <-time.After(100 * time.Millisecond):
		unlock()
	}
	require.NoError(t, <-done)
	entry, err = s.GetAgent(ctx, "contact-agent")
	require.NoError(t, err)
	require.Equal(t, "active", entry.Status)
}

func TestRunInAgentContactTxWaitsForReadersWithoutBlockingOrdinaryTransactions(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	require.NoError(t, s.CreateAgent(ctx, &AgentEntry{AgentID: "contact-agent", Name: "owner", Status: "active"}))

	unlock := s.LockAgentContactRead()
	ordinary := make(chan error, 1)
	go func() {
		ordinary <- s.RunInTx(ctx, func(tx OffchainStore) error {
			return tx.(*SQLiteStore).SetPreference(ctx, "contact-neutral", "ok")
		})
	}()
	require.NoError(t, <-ordinary, "an unrelated transaction must not wait behind a contact snapshot reader")
	require.ErrorContains(t, s.RunInTx(ctx, func(tx OffchainStore) error {
		return tx.UpdateAgentStatus(ctx, "contact-agent", "inactive")
	}), "linked authorization invalidation is not permitted")

	updated := make(chan error, 1)
	go func() {
		updated <- s.RunInAgentContactTx(ctx, func(tx OffchainStore) error {
			return tx.UpdateAgent(ctx, &AgentEntry{
				AgentID: "contact-agent", Name: "updated-owner",
				Status: "active",
			})
		})
	}()
	select {
	case err := <-updated:
		t.Fatalf("agent-aware projection mutation bypassed an active contact reader: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	unlock()
	require.NoError(t, <-updated)
	agent, err := s.GetAgent(ctx, "contact-agent")
	require.NoError(t, err)
	require.Equal(t, "updated-owner", agent.Name)
}

func TestAcquireRedeployLock(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	// Acquire lock
	require.NoError(t, s.AcquireRedeployLock(ctx, "agent-1", "add_agent", 10*time.Minute))

	// Try to acquire again — should fail because lock is held
	err := s.AcquireRedeployLock(ctx, "agent-2", "add_agent", 10*time.Minute)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "agent-1")

	// Verify lock info
	lock, err := s.GetRedeployLock(ctx)
	require.NoError(t, err)
	assert.Equal(t, "agent-1", lock.LockedBy)
	assert.Equal(t, "add_agent", lock.Operation)

	// Release and re-acquire
	require.NoError(t, s.ReleaseRedeployLock(ctx))
	require.NoError(t, s.AcquireRedeployLock(ctx, "agent-2", "remove_agent", 10*time.Minute))

	lock, err = s.GetRedeployLock(ctx)
	require.NoError(t, err)
	assert.Equal(t, "agent-2", lock.LockedBy)
}

func TestRedeployLockExpiry(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	// Acquire lock with 2s TTL (RFC3339 has second precision)
	require.NoError(t, s.AcquireRedeployLock(ctx, "agent-1", "add_agent", 2*time.Second))

	// Sleep to let it expire
	time.Sleep(3 * time.Second)

	// Should succeed because the lock has expired
	require.NoError(t, s.AcquireRedeployLock(ctx, "agent-2", "add_agent", 10*time.Minute))

	lock, err := s.GetRedeployLock(ctx)
	require.NoError(t, err)
	assert.Equal(t, "agent-2", lock.LockedBy)
}

func TestRedeployLog(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	entry := &RedeploymentLogEntry{
		Operation: "add_agent",
		AgentID:   "agent-1",
		Phase:     "LOCK_ACQUIRED",
		Status:    "in_progress",
		Details:   "acquiring lock",
	}
	require.NoError(t, s.InsertRedeployLog(ctx, entry))
	assert.NotZero(t, entry.ID, "InsertRedeployLog should populate ID")

	// Get log entries
	logs, err := s.GetRedeployLog(ctx, "add_agent")
	require.NoError(t, err)
	require.Len(t, logs, 1)
	assert.Equal(t, "LOCK_ACQUIRED", logs[0].Phase)
	assert.Equal(t, "in_progress", logs[0].Status)
	assert.Equal(t, "acquiring lock", logs[0].Details)
	assert.NotNil(t, logs[0].StartedAt)

	// Update log entry
	require.NoError(t, s.UpdateRedeployLog(ctx, entry.ID, "completed", ""))

	logs, err = s.GetRedeployLog(ctx, "add_agent")
	require.NoError(t, err)
	require.Len(t, logs, 1)
	assert.Equal(t, "completed", logs[0].Status)
	assert.NotNil(t, logs[0].CompletedAt)

	// Update with error
	entry2 := &RedeploymentLogEntry{
		Operation: "add_agent",
		AgentID:   "agent-1",
		Phase:     "CHAIN_STOPPED",
		Status:    "in_progress",
	}
	require.NoError(t, s.InsertRedeployLog(ctx, entry2))
	require.NoError(t, s.UpdateRedeployLog(ctx, entry2.ID, "failed", "chain stop timeout"))

	logs, err = s.GetRedeployLog(ctx, "add_agent")
	require.NoError(t, err)
	assert.Len(t, logs, 2)
	assert.Equal(t, "failed", logs[1].Status)
	assert.Equal(t, "chain stop timeout", logs[1].Error)
}

func TestListMemoriesWithAgentFilter(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	// Insert memories from different agents
	rec1 := testMemory("m1", "agent-alpha", "content from alpha", "general")
	require.NoError(t, s.InsertMemory(ctx, rec1))

	rec2 := testMemory("m2", "agent-alpha", "more content from alpha", "general")
	require.NoError(t, s.InsertMemory(ctx, rec2))

	rec3 := testMemory("m3", "agent-beta", "content from beta", "general")
	require.NoError(t, s.InsertMemory(ctx, rec3))

	// Filter by agent-alpha
	records, total, err := s.ListMemories(ctx, ListOptions{
		SubmittingAgent: "agent-alpha",
		Limit:           50,
	})
	require.NoError(t, err)
	assert.Equal(t, 2, total)
	assert.Len(t, records, 2)
	for _, r := range records {
		assert.Equal(t, "agent-alpha", r.SubmittingAgent)
	}

	// Filter by agent-beta
	records, total, err = s.ListMemories(ctx, ListOptions{
		SubmittingAgent: "agent-beta",
		Limit:           50,
	})
	require.NoError(t, err)
	assert.Equal(t, 1, total)
	assert.Len(t, records, 1)
	assert.Equal(t, "agent-beta", records[0].SubmittingAgent)

	// No filter — returns all
	records, total, err = s.ListMemories(ctx, ListOptions{Limit: 50})
	require.NoError(t, err)
	assert.Equal(t, 3, total)
	assert.Len(t, records, 3)
}

// --- Key rotation tests ---

func TestRotateAgentKey(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	// Create an agent with known Ed25519 key
	agent := testAgent("old-agent-id", "Rotation Test Agent", "validator")
	agent.ValidatorPubkey = "oldpubkey"
	require.NoError(t, s.CreateAgent(ctx, agent))

	// Insert memories attributed to this agent
	rec1 := testMemory("m1", "old-agent-id", "memory one", "general")
	require.NoError(t, s.InsertMemory(ctx, rec1))
	rec2 := testMemory("m2", "old-agent-id", "memory two", "security")
	require.NoError(t, s.InsertMemory(ctx, rec2))
	rec3 := testMemory("m3", "other-agent", "memory three", "general")
	require.NoError(t, s.InsertMemory(ctx, rec3))

	// Rotate the key
	newAgentID, seed, err := s.RotateAgentKey(ctx, "old-agent-id")
	require.NoError(t, err)
	assert.NotEmpty(t, newAgentID)
	assert.NotEqual(t, "old-agent-id", newAgentID)
	assert.Len(t, seed, ed25519.SeedSize, "seed should be 32 bytes")

	// Verify newAgentID is hex-encoded Ed25519 public key
	pubBytes, err := hex.DecodeString(newAgentID)
	require.NoError(t, err)
	assert.Len(t, pubBytes, ed25519.PublicKeySize, "decoded agent_id should be 32 bytes (Ed25519 pubkey)")

	// Verify the seed reconstructs the same public key
	privKey := ed25519.NewKeyFromSeed(seed)
	pubKey := privKey.Public().(ed25519.PublicKey)
	assert.Equal(t, newAgentID, hex.EncodeToString(pubKey))

	// Verify the new agent exists with correct properties
	newAgent, err := s.GetAgent(ctx, newAgentID)
	require.NoError(t, err)
	assert.Equal(t, "Rotation Test Agent", newAgent.Name)
	assert.Equal(t, "validator", newAgent.Role)
	assert.NotEmpty(t, newAgent.ValidatorPubkey)
	assert.NotEqual(t, "oldpubkey", newAgent.ValidatorPubkey)

	// Verify old agent is marked as removed
	oldAgent, err := s.GetAgent(ctx, "old-agent-id")
	require.NoError(t, err)
	assert.Equal(t, "removed", oldAgent.Status)
	assert.NotNil(t, oldAgent.RemovedAt)

	// Verify memories were re-attributed to the new agent
	mem1, err := s.GetMemory(ctx, "m1")
	require.NoError(t, err)
	assert.Equal(t, newAgentID, mem1.SubmittingAgent)

	mem2, err := s.GetMemory(ctx, "m2")
	require.NoError(t, err)
	assert.Equal(t, newAgentID, mem2.SubmittingAgent)

	// Verify other agent's memory was NOT re-attributed
	mem3, err := s.GetMemory(ctx, "m3")
	require.NoError(t, err)
	assert.Equal(t, "other-agent", mem3.SubmittingAgent)
}

func TestRotateAgentKey_RemovedAgent(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	agent := testAgent("removed-agent", "Removed Agent", "validator")
	require.NoError(t, s.CreateAgent(ctx, agent))
	require.NoError(t, s.RemoveAgent(ctx, "removed-agent"))

	_, _, err := s.RotateAgentKey(ctx, "removed-agent")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "removed")
}

func TestRotateAgentKey_NonexistentAgent(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	_, _, err := s.RotateAgentKey(ctx, "does-not-exist")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not found")
}

func TestRotateAgentKey_MemoryCountTransfers(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	agent := testAgent("rotate-mem-agent", "Memory Count Agent", "member")
	require.NoError(t, s.CreateAgent(ctx, agent))

	// Insert 3 memories
	for i := 0; i < 3; i++ {
		rec := testMemory(fmt.Sprintf("rm%d", i), "rotate-mem-agent", fmt.Sprintf("content %d", i), "general")
		require.NoError(t, s.InsertMemory(ctx, rec))
	}

	newAgentID, _, err := s.RotateAgentKey(ctx, "rotate-mem-agent")
	require.NoError(t, err)

	// New agent should now have 3 memories attributed
	newAgent, err := s.GetAgent(ctx, newAgentID)
	require.NoError(t, err)
	assert.Equal(t, 3, newAgent.MemoryCount)

	// Old agent should have 0 memories (they were re-attributed)
	oldAgent, err := s.GetAgent(ctx, "rotate-mem-agent")
	require.NoError(t, err)
	assert.Equal(t, 0, oldAgent.MemoryCount)
}

// TestSQLitePragmasApplied guards against silent DSN-parsing regressions.
// modernc.org/sqlite uses `_pragma=name(value)` syntax; earlier versions of
// NewSQLiteStore used the mattn form (`_journal_mode=WAL`), which was
// silently ignored — the DB ran in rollback-journal mode with busy_timeout=0,
// and every concurrent writer raced straight into SQLITE_BUSY.
func TestSQLitePragmasApplied(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	var journalMode string
	require.NoError(t, s.db.QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&journalMode))
	assert.Equal(t, "wal", journalMode, "journal_mode must be WAL for concurrent reads")

	var busyTimeout int
	require.NoError(t, s.db.QueryRowContext(ctx, "PRAGMA busy_timeout").Scan(&busyTimeout))
	assert.GreaterOrEqual(t, busyTimeout, 15000, "busy_timeout must be at least 15s so contention waits rather than SQLITE_BUSYs")

	var foreignKeys int
	require.NoError(t, s.db.QueryRowContext(ctx, "PRAGMA foreign_keys").Scan(&foreignKeys))
	assert.Equal(t, 1, foreignKeys, "foreign_keys must be ON")
}

// TestSetTags_ConcurrentWithInserts is the raptor-sage-setup idempotency
// regression: when many memories are proposed concurrently (asyncio.gather
// with a Semaphore), each REST handler inserts the memory via the ABCI
// commit path and then calls SetTags. Before the fix, SetTags started its
// own transaction via raw `s.db.BeginTx` — bypassing writeMu — and the
// orphan transactions collided with the in-flight ABCI writes, producing
// `clear tags: database is locked (5) (SQLITE_BUSY)`. Tags silently failed
// to persist, and the next run's existence check mis-reported every
// already-seeded memory as missing.
func TestSetTags_ConcurrentWithInserts(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	const n = 32
	errs := make(chan error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			id := fmt.Sprintf("concurrent-m%d", i)
			rec := testMemory(id, "agent1", fmt.Sprintf("content %d", i), "concurrency-test")
			if err := s.InsertMemory(ctx, rec); err != nil {
				errs <- fmt.Errorf("insert %s: %w", id, err)
				return
			}
			if err := s.SetTags(ctx, id, []string{fmt.Sprintf("label:%d", i)}); err != nil {
				errs <- fmt.Errorf("set tags %s: %w", id, err)
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}

	// Every memory should be reachable via its tag — the symptom that
	// broke idempotency was SetTags silently erroring out while the
	// memory row persisted, so the memory was present but untagged.
	for i := 0; i < n; i++ {
		tag := fmt.Sprintf("label:%d", i)
		records, total, err := s.ListMemories(ctx, ListOptions{
			DomainTag: "concurrency-test",
			Tag:       tag,
			Limit:     2,
		})
		require.NoError(t, err, "list by tag %q", tag)
		assert.Equal(t, 1, total, "tag %q should match exactly one memory", tag)
		if assert.Len(t, records, 1) {
			assert.Equal(t, fmt.Sprintf("concurrent-m%d", i), records[0].MemoryID)
		}
	}
}

func TestSetTagsParticipatesInOuterTransaction(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	record := testMemory("atomic-tags", "agent1", "atomic content", "research")
	require.NoError(t, s.InsertMemory(ctx, record))

	err := s.RunInTx(ctx, func(tx OffchainStore) error {
		require.NoError(t, tx.SetTags(ctx, record.MemoryID, []string{"alpha", "zeta"}))
		return fmt.Errorf("force rollback")
	})
	require.ErrorContains(t, err, "force rollback")
	got, err := s.GetTags(ctx, record.MemoryID)
	require.NoError(t, err)
	assert.Empty(t, got)

	require.NoError(t, s.RunInTx(ctx, func(tx OffchainStore) error {
		return tx.SetTags(ctx, record.MemoryID, []string{"alpha", "zeta"})
	}))
	got, err = s.GetTags(ctx, record.MemoryID)
	require.NoError(t, err)
	assert.Equal(t, []string{"alpha", "zeta"}, got)
}

// TestSearchByText_VaultActiveErrors confirms the v6.6.10 fix: when the store
// has an attached vault (content encrypted at rest), SearchByText must return
// the canonical "text search unavailable: content is vault-encrypted" error
// instead of attempting to FTS5-match encrypted ciphertext. The MCP retry
// path in internal/mcp/tools.go relies on this exact substring marker.
func TestSearchByText_VaultActiveErrors(t *testing.T) {
	s := newTestStore(t)

	// Spin up a vault and attach it to the store.
	dir := t.TempDir()
	keyFile := filepath.Join(dir, "vault.key")
	require.NoError(t, vault.Init(keyFile, "test-passphrase"))
	v, err := vault.Open(keyFile, "test-passphrase")
	require.NoError(t, err)
	s.SetVault(v)

	require.True(t, s.VaultActive(), "VaultActive() should be true after SetVault")

	_, err = s.SearchByText(context.Background(), "anything", QueryOptions{TopK: 5})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "text search unavailable: content is vault-encrypted",
		"error must contain the marker substring the MCP retry path watches for")
	assert.True(t, strings.Contains(err.Error(), ErrTextSearchVaultEncryptedMsg),
		"error must equal/contain the canonical ErrTextSearchVaultEncryptedMsg")
}

// TestSearchByText_VaultInactiveAllowed sanity-checks that when no vault is
// attached, SearchByText runs through to the FTS5 path (no encryption error).
// The query may legitimately return no rows on an empty store — the assertion
// is that it does NOT return the vault-encrypted error.
func TestSearchByText_VaultInactiveAllowed(t *testing.T) {
	s := newTestStore(t)
	require.False(t, s.VaultActive(), "VaultActive() should be false on a fresh store")

	_, err := s.SearchByText(context.Background(), "hello", QueryOptions{TopK: 5})
	if err != nil {
		assert.NotContains(t, err.Error(), "vault-encrypted",
			"vault-encrypted error must not appear when no vault is attached")
	}
}

// TestBackfillFTS_IndexesGapIdempotentAndSkipsDeprecated covers the v9.2.1 hotfix:
// BackfillFTS must (1) populate the FTS5 index for active memories missing from it,
// (2) exclude deprecated memories, and (3) be idempotent — a second run (which now
// hits the cheap count gate) inserts nothing and stays a no-op. The gate is what
// stops the pathological full anti-join from re-running on every boot and wedging
// startup on large chains.
func TestBackfillFTS_IndexesGapIdempotentAndSkipsDeprecated(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	// Three active memories + one deprecated. InsertMemory auto-indexes FTS, so wipe
	// the index afterward to simulate pre-existing rows that predate incremental
	// indexing (exactly the state BackfillFTS exists to repair).
	for i := 0; i < 3; i++ {
		m := testMemory(fmt.Sprintf("mem-%d", i), "agent-x", fmt.Sprintf("alpha bravo charlie %d", i), "general")
		require.NoError(t, s.InsertMemory(ctx, m))
	}
	dep := testMemory("mem-dep", "agent-x", "alpha bravo deprecated", "general")
	dep.Status = memory.StatusDeprecated
	require.NoError(t, s.InsertMemory(ctx, dep))
	_, err := s.writeExecContext(ctx, `DELETE FROM memories_fts`)
	require.NoError(t, err)

	ftsCount := func() int64 {
		var n int64
		require.NoError(t, s.conn.QueryRowContext(ctx, `SELECT count(*) FROM memories_fts`).Scan(&n))
		return n
	}
	require.Equal(t, int64(0), ftsCount(), "precondition: FTS index wiped")

	// Backfill indexes the 3 active rows, skips the deprecated one.
	require.NoError(t, s.BackfillFTS(ctx))
	require.Equal(t, int64(3), ftsCount(), "backfill should index active memories and exclude deprecated")

	// Idempotent: the count gate (ftsCount >= activeCount) makes a second run a
	// no-op — no duplicates, no error.
	require.NoError(t, s.BackfillFTS(ctx))
	require.Equal(t, int64(3), ftsCount(), "second backfill must be a no-op (count gate)")

	// The backfilled content is searchable.
	res, err := s.SearchByText(ctx, "bravo", QueryOptions{TopK: 10})
	require.NoError(t, err)
	require.NotEmpty(t, res, "backfilled rows must be findable via FTS")
}

// TestBackfillFTS_SkipsWhenVaultExpectedLocked verifies that an encrypted node
// booting without a TTY passphrase (vaultExpected=true, vault=nil) never runs
// FTS5 backfill against ciphertext or serves stale pre-encryption FTS rows.
func TestBackfillFTS_SkipsWhenVaultExpectedLocked(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	require.NoError(t, s.InsertMemory(ctx, testMemory("mem-enc-1", "agent-x", "alpha bravo locked", "general")))
	_, err := s.writeExecContext(ctx, `DELETE FROM memories_fts`)
	require.NoError(t, err)

	// Simulate GUI/native-shell boot on an encrypted node before CEREBRUM unlock.
	s.SetVaultExpected(true)
	require.True(t, s.VaultLocked())

	require.NoError(t, s.BackfillFTS(ctx))

	var ftsCount int64
	require.NoError(t, s.conn.QueryRowContext(ctx, `SELECT count(*) FROM memories_fts`).Scan(&ftsCount))
	require.Equal(t, int64(0), ftsCount, "locked encrypted vault must never backfill FTS5")

	_, searchErr := s.SearchByText(ctx, "bravo", QueryOptions{TopK: 10})
	require.Error(t, searchErr)
	require.Contains(t, searchErr.Error(), ErrTextSearchVaultEncryptedMsg)
}

// TestBackfillFTS_UsesNonQuadraticQueryPlan guards against regressing back to
// LEFT JOIN against the FTS5 virtual table, which executes O(N^2) virtual-table
// scans under writeMu on large stores.
func TestBackfillFTS_UsesNonQuadraticQueryPlan(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	rows, err := s.conn.QueryContext(ctx, `EXPLAIN QUERY PLAN
		SELECT m.memory_id, m.content, m.domain_tag
		FROM memories m
		WHERE m.status != 'deprecated'
		  AND m.memory_id NOT IN (SELECT memory_id FROM memories_fts)`)
	require.NoError(t, err)
	defer func() { _ = rows.Close() }()

	var plans []string
	for rows.Next() {
		var id, parent, notused int
		var detail string
		require.NoError(t, rows.Scan(&id, &parent, &notused, &detail))
		plans = append(plans, detail)
	}
	require.NoError(t, rows.Err())
	joined := strings.Join(plans, "\n")
	require.Contains(t, joined, "LIST SUBQUERY", "expected single-pass LIST SUBQUERY plan, got:\n%s", joined)
	require.NotContains(t, joined, "LEFT-JOIN", "must not perform O(N^2) LEFT-JOIN against FTS5 virtual table:\n%s", joined)
}

// TestUpdateMemoryEmbedding_PreservesAgentProvider is the regression guard for
// the embeddings re-embed feature: re-embedding must write the embedding_provider
// column and NEVER touch `provider` (the submitting agent's LLM identity used for
// recall scoping). Conflating the two would irreversibly corrupt attribution.
func TestUpdateMemoryEmbedding_PreservesAgentProvider(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	rec := testMemory("m1", "agent1", "pricing decision notes", "general")
	rec.Provider = "claude-code" // agent LLM provider — must survive re-embedding
	require.NoError(t, s.InsertMemory(ctx, rec))

	// Before embedding it's in the work set (embedding_provider = ''), decryptable.
	items, err := s.ListMemoriesForReembed(ctx, "ollama", 100)
	require.NoError(t, err)
	require.Len(t, items, 1)
	require.True(t, items[0].Decryptable)
	require.Equal(t, "pricing decision notes", items[0].Content, "content decrypts for embedding")

	// Re-embed: new vector, embedding provider "ollama".
	emb := make([]float32, 768)
	for i := range emb {
		emb[i] = float32(i) / 768.0
	}
	require.NoError(t, s.UpdateMemoryEmbedding(ctx, "m1", emb, "ollama"))

	// The agent provider column is untouched.
	got, err := s.GetMemory(ctx, "m1")
	require.NoError(t, err)
	require.Equal(t, "claude-code", got.Provider, "agent provider must NOT be clobbered by re-embedding")

	// Embedding-provider accounting reflects the re-embed.
	counts, err := s.CountMemoriesByProvider(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, counts["ollama"], "memory should count under embedding provider ollama")
	require.Equal(t, 0, counts["claude-code"], "counts must be keyed on embedding_provider, not agent provider")

	// After embedding it has left the work set.
	items, err = s.ListMemoriesForReembed(ctx, "ollama", 100)
	require.NoError(t, err)
	require.Len(t, items, 0, "an ollama-tagged memory is no longer in the re-embed set")

	// Provider migration is target-specific: the same row must enter the hash
	// work set, then leave it only after its vector and stamp are replaced.
	items, err = s.ListMemoriesForReembed(ctx, "hash", 100)
	require.NoError(t, err)
	require.Len(t, items, 1, "an ollama vector must be migrated before hash becomes authoritative")
	require.NoError(t, s.UpdateMemoryEmbedding(ctx, "m1", emb, "hash"))
	items, err = s.ListMemoriesForReembed(ctx, "hash", 100)
	require.NoError(t, err)
	require.Empty(t, items)
	items, err = s.ListMemoriesForReembed(ctx, "ollama", 100)
	require.NoError(t, err)
	require.Len(t, items, 1, "switching back must re-enter the Ollama migration set")
	require.NoError(t, s.UpdateMemoryEmbedding(ctx, "m1", emb, "ollama"))

	// A memory tagged skipped (e.g. undecryptable) also leaves the work set.
	rec2 := testMemory("m2", "agent1", "unreadable", "general")
	require.NoError(t, s.InsertMemory(ctx, rec2))
	require.NoError(t, s.MarkMemoryEmbeddingSkipped(ctx, "m2"))
	items, err = s.ListMemoriesForReembed(ctx, "ollama", 100)
	require.NoError(t, err)
	require.Len(t, items, 0, "a skipped memory is not retried")
	counts, _ = s.CountMemoriesByProvider(ctx)
	require.Equal(t, 1, counts["skipped"])

	// Missing memory errors rather than silently no-op'ing.
	require.Error(t, s.UpdateMemoryEmbedding(ctx, "nope", emb, "ollama"))
}

// TestDeprecateUnreadableMemories verifies deprecation targets ONLY unreadable
// ('skipped') memories — never readable-but-errored ('error') ones, and never
// successfully embedded ones.
func TestDeprecateUnreadableMemories(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	require.NoError(t, s.InsertMemory(ctx, testMemory("ok", "a", "readable embedded", "g")))
	require.NoError(t, s.UpdateMemoryEmbedding(ctx, "ok", make([]float32, 768), "ollama"))
	require.NoError(t, s.InsertMemory(ctx, testMemory("bad", "a", "unreadable", "g")))
	require.NoError(t, s.MarkMemoryEmbeddingSkipped(ctx, "bad"))
	require.NoError(t, s.InsertMemory(ctx, testMemory("err", "a", "readable but embed failed", "g")))
	require.NoError(t, s.MarkMemoryEmbeddingError(ctx, "err"))

	unreadable, total, err := s.ListUnreadableMemoryIDs(ctx, "", 8)
	require.NoError(t, err)
	require.Equal(t, []string{"bad"}, unreadable)
	require.Equal(t, 1, total)

	n, err := s.DeprecateUnreadableMemories(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, n, "only the unreadable memory is deprecated")

	ok, _ := s.GetMemory(ctx, "ok")
	require.NotEqual(t, "deprecated", string(ok.Status))
	bad, _ := s.GetMemory(ctx, "bad")
	require.Equal(t, "deprecated", string(bad.Status))
	errm, _ := s.GetMemory(ctx, "err")
	require.NotEqual(t, "deprecated", string(errm.Status), "readable-but-errored memory must NOT be deprecated")

	n2, err := s.DeprecateUnreadableMemories(ctx)
	require.NoError(t, err)
	require.Equal(t, 0, n2, "idempotent — nothing left to deprecate")
	unreadable, total, err = s.ListUnreadableMemoryIDs(ctx, "", 8)
	require.NoError(t, err)
	require.Empty(t, unreadable)
	require.Zero(t, total)
}

func TestListUnreadableMemoryIDsUsesBoundedStableContinuation(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	for _, id := range []string{"unreadable-a", "unreadable-b", "unreadable-c"} {
		require.NoError(t, s.InsertMemory(ctx, testMemory(id, "a", id, "g")))
		require.NoError(t, s.MarkMemoryEmbeddingSkipped(ctx, id))
	}

	first, total, err := s.ListUnreadableMemoryIDs(ctx, "", 2)
	require.NoError(t, err)
	require.Equal(t, 3, total)
	require.Equal(t, []string{"unreadable-a", "unreadable-b"}, first)

	second, total, err := s.ListUnreadableMemoryIDs(ctx, first[len(first)-1], 2)
	require.NoError(t, err)
	require.Equal(t, 3, total)
	require.Equal(t, []string{"unreadable-c"}, second)
}

// TestRekeyUnreadableMemories verifies orphaned-memory recovery: a memory
// encrypted under an OLD vault key, unreadable after a re-init to a NEW key, is
// decrypted with the old key and re-encrypted under the live key in place —
// preserving content, content_hash, and agent attribution.
func TestRekeyUnreadableMemories(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	dir := t.TempDir()

	// Vault A (original). Insert a memory encrypted under it.
	keyA := filepath.Join(dir, "a.key")
	require.NoError(t, vault.Init(keyA, "passphrase-a"))
	vA, err := vault.Open(keyA, "passphrase-a")
	require.NoError(t, err)
	recoveryA, err := vA.RecoveryKey()
	require.NoError(t, err)
	s.SetVault(vA)

	rec := testMemory("orphan", "claude-code", "secret notes from the old vault", "general")
	origHash := rec.ContentHash
	require.NoError(t, s.InsertMemory(ctx, rec))

	// Re-init to a DIFFERENT key B — the memory is now undecryptable.
	keyB := filepath.Join(dir, "b.key")
	require.NoError(t, vault.Init(keyB, "passphrase-b"))
	vB, err := vault.Open(keyB, "passphrase-b")
	require.NoError(t, err)
	s.SetVault(vB)

	items, err := s.ListMemoriesForReembed(ctx, "ollama", 100)
	require.NoError(t, err)
	require.Len(t, items, 1)
	require.False(t, items[0].Decryptable, "content must be undecryptable under the new key")
	require.NoError(t, s.MarkMemoryEmbeddingSkipped(ctx, "orphan"))

	oldV, err := vault.FromDataKey(recoveryA)
	require.NoError(t, err)

	// Dry run counts without mutating.
	n, err := s.RekeyUnreadableMemories(ctx, oldV, true)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	counts, _ := s.CountMemoriesByProvider(ctx)
	require.Equal(t, 1, counts["skipped"], "dry run must not mutate")

	// A wrong key recovers nothing.
	keyC := filepath.Join(dir, "c.key")
	require.NoError(t, vault.Init(keyC, "passphrase-c"))
	vC, _ := vault.Open(keyC, "passphrase-c")
	rcC, _ := vC.RecoveryKey()
	wrongV, _ := vault.FromDataKey(rcC)
	nWrong, err := s.RekeyUnreadableMemories(ctx, wrongV, false)
	require.NoError(t, err)
	require.Equal(t, 0, nWrong, "a non-matching key recovers nothing and mutates nothing")

	// Actual recovery with the right old key.
	n, err = s.RekeyUnreadableMemories(ctx, oldV, false)
	require.NoError(t, err)
	require.Equal(t, 1, n)

	got, err := s.GetMemory(ctx, "orphan")
	require.NoError(t, err)
	require.Equal(t, "secret notes from the old vault", got.Content, "readable under the live vault after re-key")
	require.Equal(t, "claude-code", got.SubmittingAgent, "submitting agent preserved")
	require.Equal(t, origHash, got.ContentHash, "content_hash (and on-chain hash) unchanged")
	counts, _ = s.CountMemoriesByProvider(ctx)
	require.Equal(t, 0, counts["skipped"], "recovered memory left the unreadable set")
	require.Equal(t, 1, counts[""], "and re-entered the re-embed work set")
}

// TestReembedExcludesDeprecated verifies deprecated memories (audit-only, hidden
// from CEREBRUM) are excluded from the re-embed work set AND the embeddings
// accounting — they must never be embedded or counted as "needs re-embedding".
func TestReembedExcludesDeprecated(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	require.NoError(t, s.InsertMemory(ctx, testMemory("visible", "a", "visible content", "g")))
	require.NoError(t, s.InsertMemory(ctx, testMemory("dep", "a", "deprecated content", "g")))
	require.NoError(t, s.UpdateStatus(ctx, "dep", memory.StatusDeprecated, time.Now().UTC()))

	items, err := s.ListMemoriesForReembed(ctx, "ollama", 100)
	require.NoError(t, err)
	require.Len(t, items, 1, "deprecated memory must not be in the re-embed set")
	require.Equal(t, "visible", items[0].MemoryID)

	counts, err := s.CountMemoriesByProvider(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, counts[""], "only the visible untagged memory counts")

	// A deprecated unreadable ('skipped') memory is also excluded from the actionable set.
	require.NoError(t, s.InsertMemory(ctx, testMemory("depskip", "a", "gone", "g")))
	require.NoError(t, s.MarkMemoryEmbeddingSkipped(ctx, "depskip"))
	require.NoError(t, s.UpdateStatus(ctx, "depskip", memory.StatusDeprecated, time.Now().UTC()))
	counts, _ = s.CountMemoriesByProvider(ctx)
	require.Equal(t, 0, counts["skipped"], "deprecated unreadable memory is not actionable")
}

// TestListMemoriesActiveHidesDeprecated verifies the "active" status filter hides
// deprecated (audit-only) memories, while empty status (export/internal) still
// returns everything and explicit "deprecated" surfaces them for audit.
func TestListMemoriesActiveHidesDeprecated(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	now := time.Now().UTC()

	require.NoError(t, s.InsertMemory(ctx, testMemory("c", "a", "committed one", "g")))
	require.NoError(t, s.UpdateStatus(ctx, "c", memory.StatusCommitted, now))
	require.NoError(t, s.InsertMemory(ctx, testMemory("p", "a", "proposed one", "g")))
	require.NoError(t, s.InsertMemory(ctx, testMemory("d", "a", "deprecated one", "g")))
	require.NoError(t, s.UpdateStatus(ctx, "d", memory.StatusDeprecated, now))

	active, _, err := s.ListMemories(ctx, ListOptions{Status: "active", Limit: 100})
	require.NoError(t, err)
	ids := map[string]bool{}
	for _, m := range active {
		ids[m.MemoryID] = true
	}
	require.True(t, ids["c"] && ids["p"], "active shows committed + proposed")
	require.False(t, ids["d"], "active must NOT show deprecated")

	// Empty status (export/internal) still returns everything, including deprecated.
	all, _, err := s.ListMemories(ctx, ListOptions{Limit: 100})
	require.NoError(t, err)
	require.Len(t, all, 3, "empty status returns all statuses (backup/export safe)")

	// Explicit deprecated for the audit view.
	dep, _, err := s.ListMemories(ctx, ListOptions{Status: "deprecated", Limit: 100})
	require.NoError(t, err)
	require.Len(t, dep, 1)
	require.Equal(t, "d", dep[0].MemoryID)
}

// TestInsertMemory_StampsEmbeddingProvider guards the v11 fix where every new
// memory landed with embedding_provider=” and the dashboard forever counted
// it as "needs re-embed" even though the vector was semantic. The stamp must
// survive the insert AND the upsert path must never clobber an existing stamp
// with an empty one.
func TestInsertMemory_StampsEmbeddingProvider(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	rec := testMemory("emb-stamp-1", "agent-a", "stamped semantic memory", "test-domain")
	rec.Embedding = []float32{0.1, 0.2, 0.3}
	rec.EmbeddingProvider = "ollama"
	require.NoError(t, s.InsertMemory(ctx, rec))

	counts, err := s.CountMemoriesByProvider(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, counts["ollama"], "insert must stamp embedding_provider")
	assert.Zero(t, counts[""], "no untagged rows expected")

	// Re-upsert the same memory WITHOUT a stamp (e.g. a replayed write that
	// lacks supp data): the existing tag must survive.
	rec2 := testMemory("emb-stamp-1", "agent-a", "stamped semantic memory", "test-domain")
	require.NoError(t, s.InsertMemory(ctx, rec2))
	counts, err = s.CountMemoriesByProvider(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, counts["ollama"], "upsert without a stamp must not clobber the existing tag")

	// An unstamped brand-new memory still lands as '' = needs re-embed.
	rec3 := testMemory("emb-stamp-2", "agent-a", "hash-era memory", "test-domain")
	require.NoError(t, s.InsertMemory(ctx, rec3))
	counts, err = s.CountMemoriesByProvider(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, counts[""], "unstamped memory stays re-embeddable")
}

func TestQuerySimilar_FiltersExactVectorSpace(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	for _, tc := range []struct {
		id, provider string
	}{
		{"ollama", "ollama"},
		{"hash", "hash"},
		{"errored", "error"},
		{"missing", ""},
	} {
		rec := testMemory(tc.id, "agent", "same-shaped vector "+tc.id, "migration")
		rec.Embedding = []float32{1, 0, 0}
		rec.EmbeddingProvider = tc.provider
		require.NoError(t, s.InsertMemory(ctx, rec))
	}

	results, err := s.QuerySimilar(ctx, []float32{1, 0, 0}, QueryOptions{
		VectorProvider: "ollama",
		TopK:           10,
	})
	require.NoError(t, err)
	require.Len(t, results, 1)
	require.Equal(t, "ollama", results[0].MemoryID,
		"hash, blank, and error-tagged vectors must never enter an Ollama query")

	results, err = s.QuerySimilar(ctx, []float32{1, 0, 0}, QueryOptions{
		VectorProvider: "hash",
		TopK:           10,
	})
	require.NoError(t, err)
	require.Len(t, results, 1)
	require.Equal(t, "hash", results[0].MemoryID)
}

func TestGetDomainLastActivity(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	old := testMemory("dla-1", "a", "old memory", "quiet-domain")
	old.CreatedAt = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	require.NoError(t, s.InsertMemory(ctx, old))
	fresh := testMemory("dla-2", "a", "fresh memory", "busy-domain")
	fresh.CreatedAt = time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC)
	require.NoError(t, s.InsertMemory(ctx, fresh))
	fresher := testMemory("dla-3", "a", "fresher in same domain", "busy-domain")
	fresher.CreatedAt = time.Date(2026, 7, 2, 0, 0, 0, 0, time.UTC)
	require.NoError(t, s.InsertMemory(ctx, fresher))

	dl, err := s.GetDomainLastActivity(ctx)
	require.NoError(t, err)
	require.Len(t, dl, 2)
	assert.True(t, dl["busy-domain"] > dl["quiet-domain"], "busy domain must sort newer: %v", dl)
	assert.Contains(t, dl["busy-domain"], "2026-07-02", "MAX(created_at) per domain")
}

// TestGetPendingByDomainTotallyOrdered pins the deterministic order of the pending-by-domain
// read: created_at alone is not a total order (proposed memories minted in the same block/second
// tie), so without the memory_id tiebreak the order is arbitrary and diverges across runs and
// backends. This matches the order its paginated sibling GetPendingByDomainPage already uses.
// Removing the tiebreak fails this.
func TestGetPendingByDomainTotallyOrdered(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	at := time.Unix(1_700_000_000, 0).UTC()
	// 10 proposed memories in one domain sharing ONE timestamp, inserted in REVERSE id order,
	// so only the memory_id tiebreak yields a stable order.
	for i := 9; i >= 0; i-- {
		rec := testMemory(fmt.Sprintf("m%02d", i), "agent1", fmt.Sprintf("content %d", i), "general")
		rec.CreatedAt = at
		require.NoError(t, s.InsertMemory(ctx, rec))
	}

	got, err := s.GetPendingByDomain(ctx, "general", 100)
	require.NoError(t, err)
	require.Len(t, got, 10)
	for i, r := range got {
		require.Equal(t, fmt.Sprintf("m%02d", i), r.MemoryID,
			"same-timestamp proposed memories must be ordered by the memory_id tiebreak, not arbitrary order")
	}

	names := func(rs []*memory.MemoryRecord) []string {
		out := make([]string, len(rs))
		for i, r := range rs {
			out[i] = r.MemoryID
		}
		return out
	}
	again, err := s.GetPendingByDomain(ctx, "general", 100)
	require.NoError(t, err)
	require.Equal(t, names(got), names(again), "the pending-by-domain read must be a stable total order")
}
