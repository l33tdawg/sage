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
	host, guest     *Manager
	reader          ed25519.PrivateKey
	owner, reviewer string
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
	require.NoError(t, guest.syncStore().CreateAgent(t.Context(), &store.AgentEntry{
		AgentID: hex.EncodeToString(pub), Name: "Research desk", RegisteredName: "researcher", Status: "active", Role: "member",
	}))
	ownerPub, _, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	owner := hex.EncodeToString(ownerPub)
	seedPipeContactOrdinaryAgent(t, host, host.syncStore(), host.badger, owner, "Orchid desk", "active", 0, 32)
	reviewerPub, _, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	reviewer := hex.EncodeToString(reviewerPub)
	seedPipeContactOrdinaryAgent(t, host, host.syncStore(), host.badger, reviewer, "Maple desk", "active", 0, 35)
	for _, domain := range []string{"research", "reports"} {
		require.NoError(t, host.badger.RegisterDomain(domain, owner, "", 34))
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
	return &ExplorerRecords{host: host, guest: guest, reader: key, owner: owner, reviewer: reviewer}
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
	if stage == "visibility-conflict" || stage == "visibility-merged" || stage == "visibility-hidden" {
		policy, err := f.host.GetFederatedAgentExposure(ctx, f.guest.localChainID)
		require.NoError(t, err)
		var expected []string
		if stage == "visibility-hidden" {
			require.Equal(t, store.FederatedAgentExposureModeNone, policy.Mode)
		} else {
			require.Equal(t, store.FederatedAgentExposureModeSelected, policy.Mode)
			expected = append(expected, f.reviewer)
			if stage == "visibility-merged" {
				expected = append(expected, f.owner)
			}
		}
		require.ElementsMatch(t, expected, policy.AgentIDs)
		peer, err := f.guest.PeerStatus(ctx, chain)
		require.NoError(t, err)
		require.NotNil(t, peer.PipeContacts)
		require.False(t, peer.PipeContacts.Paused)
		var seen []string
		for _, contact := range peer.PipeContacts.Contacts {
			seen = append(seen, contact.AgentID)
		}
		require.ElementsMatch(t, expected, seen)
		f.checkRead(t, ctx, "research", false)
		f.checkRead(t, ctx, "reports", false)
		return
	}
	if stage == "owner-shared" || stage == "owner-stopped" {
		peer := f.guest.localChainID
		_, err := f.host.ActiveAgreement(peer)
		require.NoError(t, err)
		policy, err := f.host.GetPeerRBACPolicy(ctx, peer)
		require.NoError(t, err)
		require.NotNil(t, policy)
		require.False(t, policy.Paused)
		require.Equal(t, []store.PeerRBACDomainPermission{{Domain: "research", Read: true}}, policy.Domains)
		rule, err := source.GetFederatedAgentExport(ctx, peer, f.owner)
		require.NoError(t, err)
		require.NotNil(t, rule)
		require.Equal(t, uint8(store.ClearanceConfidential), rule.MaxClassification)
		if stage == "owner-shared" {
			require.Equal(t, store.FederatedAgentExportStateActive, rule.State)
		} else {
			require.Equal(t, store.FederatedAgentExportStatePaused, rule.State)
		}
	}
	if stage == "reader-blocked" {
		reader := hex.EncodeToString(f.reader.Public().(ed25519.PublicKey))
		plan, err := f.guest.PlanRecall(ctx, []string{chain}, reader, "research")
		require.NoError(t, err)
		require.Empty(t, plan.Destinations)
		require.Equal(t, "local federation access controls deny this peer domain", plan.Errors[chain])
		return
	}
	if stage == "paired" || stage == "repaired" {
		for _, pair := range [][2]*Manager{{f.host, f.guest}, {f.guest, f.host}} {
			policy, err := pair[0].GetFederatedAgentExposure(ctx, pair[1].localChainID)
			require.NoError(t, err)
			require.Equal(t, store.FederatedAgentExposureModeNone, policy.Mode)
		}
	}
	if stage == "resubscribed" || stage == "repaired" {
		published, err := source.GetDirectionalSyncDomains(ctx, f.guest.localChainID, store.SyncDirectionLocalPublish)
		require.NoError(t, err)
		subscribed, err := dest.GetDirectionalSyncDomains(ctx, chain, store.SyncDirectionLocalSubscribe)
		require.NoError(t, err)
		if stage == "resubscribed" {
			require.Equal(t, []string{"reports"}, published)
			require.Equal(t, []string{"reports"}, subscribed)
			// Leave reports-later eligible but undelivered when the operator revokes.
			return
		}
		require.Empty(t, published)
		require.Empty(t, subscribed)
	}
	if stage == "suspended" {
		seedPublishedCommitted(t, source, f.host.badger, "reports-held", "reports", "Report filed during pause")
	}
	if stage == "withdrawn" {
		seedPublishedCommitted(t, source, f.host.badger, "reports-later", "reports", "Later report after withdrawal")
	}
	if stage != "revoked" {
		f.checkRead(t, ctx, "research", stage != "paired" && stage != "repaired" && stage != "paused" && stage != "suspended")
		f.checkRead(t, ctx, "reports", stage == "owner-shared" || stage == "offered" || stage == "subscribed" || stage == "resumed")
	}
	f.guest.syncTick(ctx, dest)
	f.host.syncTick(ctx, source)
	expected := map[string]string{}
	switch stage {
	case "resumed", "withdrawn", "revoked", "repaired":
		expected["reports-held"] = "Report filed during pause"
		fallthrough
	case "subscribed", "suspended":
		expected["reports-first"] = "Orchid findings for reports"
	}
	for _, id := range []string{"research-first", "reports-first", "reports-held", "reports-later"} {
		local := syncMemoryID(chain, id)
		row, err := dest.GetMemory(ctx, local)
		content, want := expected[id]
		if !want {
			require.ErrorIs(t, err, store.ErrMemoryNotFound, id)
			_, err = dest.GetSyncOrigin(ctx, chain, id)
			require.ErrorIs(t, err, sql.ErrNoRows, id)
			continue
		}
		require.NoError(t, err)
		require.Equal(t, content, row.Content)
		require.Equal(t, f.guest.TransportAgentPub(), row.SubmittingAgent)
		origin, err := dest.GetSyncOriginByLocalMemoryID(ctx, local)
		require.NoError(t, err)
		require.Equal(t, id, origin.OriginMemoryID)
		require.Equal(t, chain, origin.OriginChainID)
		require.Equal(t, f.host.TransportAgentPub(), origin.OriginAgentPubkey)
		require.Equal(t, hex.EncodeToString(row.ContentHash), origin.ContentHash)
		require.Equal(t, row.DomainTag, origin.DomainTag)
		if (stage == "subscribed" && id == "reports-first") || (stage == "resumed" && id == "reports-held") {
			require.Equal(t, memory.StatusProposed, row.Status)
			require.NoError(t, dest.UpdateStatus(ctx, local, memory.StatusCommitted, time.Now()))
			row.Status = memory.StatusCommitted
			publishFederationTestRecord(t, f.guest.badger, row, uint8(origin.Classification))
		} else {
			require.Equal(t, memory.StatusCommitted, row.Status)
		}
	}
}
