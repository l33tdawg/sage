package abci

import (
	"context"
	"encoding/hex"
	"testing"
	"time"

	"github.com/l33tdawg/sage/internal/memory"
	"github.com/l33tdawg/sage/internal/store"
	"github.com/l33tdawg/sage/internal/tx"
	"github.com/l33tdawg/sage/internal/voter"
	"github.com/stretchr/testify/require"
)

// A repeat import generates fresh IDs. Successful submission proves neither
// uniqueness nor the eventual memory verdict. Exercise both state transitions
// with the node's real voter, serving projection and one-validator quorum.
func TestRepeatedImportSubmissionAndVoteAreDifferentReceipts(t *testing.T) {
	f := setupAppV24ReanchorGovernanceFixture(t, 1)
	app := f.app
	app.appV25AppliedHeight = 10
	ctx := context.Background()
	flush := func() {
		t.Helper()
		require.NoError(t, app.offchainStore.RunInAgentContactTx(ctx, func(s store.OffchainStore) error { return app.flushPendingWrites(ctx, s, app.pendingWrites) }))
		app.pendingWrites = nil
	}
	for i, id := range []string{"first-import", "repeat-import"} {
		height := int64(11 + i*2)
		submit := makeMemorySubmitTx(t, f.root, "general", "A second restore should preserve the original observation.")
		submit.MemorySubmit.MemoryID = id
		receipt := app.processMemorySubmit(submit, height, time.Unix(height, 0).UTC())
		require.Zero(t, receipt.Code, receipt.Log)
		flush()
		m, err := app.offchainStore.GetMemory(ctx, id)
		require.NoError(t, err)
		require.Equal(t, memory.StatusProposed, m.Status)
		decision := voter.Decide(ctx, app.offchainStore, voter.MemoryInput{MemoryID: id, Content: m.Content, ContentHash: hex.EncodeToString(m.ContentHash), Domain: m.DomainTag, Confidence: m.ConfidenceScore, MemType: string(m.MemoryType)})
		verdict, want := tx.VoteDecisionAccept, memory.StatusCommitted
		if i == 0 {
			require.True(t, decision.Accept, decision.Reason)
		} else {
			require.False(t, decision.Accept)
			require.Contains(t, decision.Reason, "duplicate content")
			verdict, want = tx.VoteDecisionReject, memory.StatusDeprecated
		}
		vote := app.processMemoryVote(&tx.ParsedTx{PublicKey: f.validator.pub, MemoryVote: &tx.MemoryVote{MemoryID: id, Decision: verdict, Rationale: decision.Reason}}, height+1, time.Unix(height+1, 0).UTC())
		require.Zero(t, vote.Code, vote.Log)
		flush()
		_, canonical, err := app.badgerStore.GetMemoryHash(id)
		require.NoError(t, err)
		require.Equal(t, string(want), canonical)
		stored, err := app.offchainStore.GetMemory(ctx, id)
		require.NoError(t, err)
		require.Equal(t, want, stored.Status)
	}
	original, err := app.offchainStore.GetMemory(ctx, "first-import")
	require.NoError(t, err)
	require.Equal(t, memory.StatusCommitted, original.Status)
}
