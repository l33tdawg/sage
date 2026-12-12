//go:build explorerchromium

package federation

import (
	"context"
	"crypto/ed25519"
	"database/sql"
	"encoding/hex"
	"fmt"
	"testing"
	"time"

	"github.com/l33tdawg/sage/internal/memory"
	"github.com/l33tdawg/sage/internal/store"
	"github.com/l33tdawg/sage/internal/tx"
	"github.com/stretchr/testify/require"
)

// ExplorerRecords exercises real peer RPCs and the normal scan/drain worker.
// Only the two local commit projections and the voter decision are simulated.
type ExplorerRecords struct {
	host, guest *Manager
	reader      ed25519.PrivateKey
}

func NewExplorerRecords(t *testing.T, host, guest *Manager) *ExplorerRecords {
	t.Helper()
	for _, m := range []*Manager{host, guest} {
		ensurePipeContactAppV23(t, m, m.badger)
		m.SetRootKeyResolver(func(id string) (ed25519.PrivateKey, bool) { return m.agentKey, id == m.TransportAgentPub() })
		m.federatedGuestStore = m.syncStore()
		m.queryChallengeStore = m.syncStore()
		m.localGroupResolver = v23GroupResolverFake{}
	}
	pub, key, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	enrollV23SourceReadAllAdmin(t, &testChain{badger: guest.badger}, "researcher", pub, 30)
	for _, domain := range []string{"research", "reports"} {
		seedPublishedCommitted(t, host.syncStore(), host.badger, domain+"-first", domain, "Orchid findings for "+domain)
	}
	guest.syncBroadcastCommitFn = func(ctx context.Context, _ string, _ ed25519.PrivateKey, encoded []byte) (*tx.CometCommitResult, error) {
		parsed, err := tx.DecodeTx(encoded)
		if err != nil {
			return nil, err
		}
		valid, err := tx.VerifyTx(parsed)
		item := parsed.MemorySubmit
		if err != nil || !valid || item == nil || item.MemoryType != tx.MemoryTypeFact || hex.EncodeToString(parsed.AgentPubKey) != guest.TransportAgentPub() {
			return nil, fmt.Errorf("unexpected local copy submission")
		}
		row := &memory.MemoryRecord{MemoryID: item.MemoryID, SubmittingAgent: hex.EncodeToString(parsed.AgentPubKey), ContentHash: item.ContentHash, Content: item.Content, MemoryType: memory.TypeFact, DomainTag: item.DomainTag, ConfidenceScore: item.ConfidenceScore, Status: memory.StatusProposed, CreatedAt: parsed.Timestamp}
		if err := guest.syncStore().InsertMemory(ctx, row); err != nil {
			return nil, err
		}
		if err := guest.syncStore().UpdateMemoryClassification(ctx, row.MemoryID, store.ClearanceLevel(item.Classification)); err != nil {
			return nil, err
		}
		return &tx.CometCommitResult{Height: 42, Hash: "fixture-submit"}, nil
	}
	return &ExplorerRecords{host, guest, key}
}

func (f *ExplorerRecords) checkRead(t *testing.T, ctx context.Context, domain string, want bool) {
	t.Helper()
	id := hex.EncodeToString(f.reader.Public().(ed25519.PublicKey))
	chain := f.host.localChainID
	plan, err := f.guest.PlanRecall(ctx, []string{chain}, id, domain)
	require.NoError(t, err)
	if !want && len(plan.Destinations) == 0 {
		require.Contains(t, plan.Errors[chain], "403")
		return
	}
	require.Equal(t, []string{chain}, plan.Destinations, "%v", plan.Errors)
	req := signV23QueryAs(t, f.reader, plan, &QueryRequest{Mode: ModeText, Query: "Orchid", DomainTag: domain, TopK: 5})
	reply, err := f.guest.QueryPeer(ctx, chain, req)
	require.NoError(t, err)
	if !want {
		require.Empty(t, reply.Results)
		return
	}
	require.Len(t, reply.Results, 1)
	require.Equal(t, domain+"-first", reply.Results[0].MemoryID)
	require.Equal(t, "Orchid findings for "+domain, reply.Results[0].Content)
}

func (f *ExplorerRecords) Check(t *testing.T, ctx context.Context, stage string) {
	t.Helper()
	t.Log("Record checks:", stage)
	source, dest := f.host.syncStore(), f.guest.syncStore()
	chain := f.host.localChainID
	if stage == "withdrawn" {
		seedPublishedCommitted(t, source, f.host.badger, "reports-later", "reports", "Later report after withdrawal")
	}
	if stage != "revoked" {
		f.checkRead(t, ctx, "research", stage != "paired" && stage != "paused")
		f.checkRead(t, ctx, "reports", stage == "offered" || stage == "subscribed")
	}
	f.guest.syncTick(ctx, dest)
	f.host.syncTick(ctx, source)
	for _, id := range []string{"research-first", "reports-first", "reports-later"} {
		local := syncMemoryID(chain, id)
		row, err := dest.GetMemory(ctx, local)
		if id != "reports-first" || (stage != "subscribed" && stage != "withdrawn" && stage != "revoked") {
			require.ErrorIs(t, err, store.ErrMemoryNotFound, id)
			_, err = dest.GetSyncOrigin(ctx, chain, id)
			require.ErrorIs(t, err, sql.ErrNoRows, id)
			continue
		}
		require.NoError(t, err)
		require.Equal(t, "Orchid findings for reports", row.Content)
		require.Equal(t, f.guest.TransportAgentPub(), row.SubmittingAgent)
		origin, err := dest.GetSyncOriginByLocalMemoryID(ctx, local)
		require.NoError(t, err)
		require.Equal(t, id, origin.OriginMemoryID)
		require.Equal(t, chain, origin.OriginChainID)
		require.Equal(t, f.host.TransportAgentPub(), origin.OriginAgentPubkey)
		require.Equal(t, hex.EncodeToString(row.ContentHash), origin.ContentHash)
		require.Equal(t, row.DomainTag, origin.DomainTag)
		if stage == "subscribed" {
			require.Equal(t, memory.StatusProposed, row.Status)
			require.NoError(t, dest.UpdateStatus(ctx, local, memory.StatusCommitted, time.Now()))
			row.Status = memory.StatusCommitted
			publishFederationTestRecord(t, f.guest.badger, row, uint8(origin.Classification))
		} else {
			require.Equal(t, memory.StatusCommitted, row.Status)
		}
	}
}
