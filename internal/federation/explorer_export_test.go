//go:build explorerchromium

package federation

import (
	"crypto/ed25519"
	"testing"
	"time"

	"github.com/l33tdawg/sage/internal/store"
	"github.com/stretchr/testify/require"
)

// Expose the test stores to the external browser test without importing web
// into federation. Both operators and both peers exist only in t.TempDir.
type ExplorerPeer struct {
	Manager                         *Manager
	DB                              *store.SQLiteStore
	Registry                        *store.BadgerStore
	Operator                        ed25519.PrivateKey
	Agent, RemoteAgent, RemoteChain string
	Withdraw                        func()
}

func ExplorerRestartPair(t *testing.T) []ExplorerPeer {
	t.Helper()
	source, destination := runDirectPipeRestart(t)
	ctx := t.Context()
	waitPipePeerStatus(t, source, destination)
	waitPipePeerStatus(t, destination, source)
	messages, err := pipeSQLite(t, source).ListPipelines(ctx, "", 10)
	require.NoError(t, err)
	require.Len(t, messages, 1)
	m := messages[0]
	peer := func(local, remote *testChain, agent, other string) ExplorerPeer {
		db := pipeSQLite(t, local)
		// A real local counterpart with an identical ID must not lend its name
		// to the remote row or pull it into an exact local conversation.
		seedPipeContactOrdinaryAgent(t, local.mgr, db, local.badger, other, "local namesake", "active", 0, 45)
		now := time.Now().UTC()
		require.NoError(t, db.InsertPipeline(ctx, &store.PipelineMessage{
			PipeID: "local-only", FromAgent: m.FromAgent, ToAgent: m.ToAgent,
			Payload: "local discussion", Status: "pending", CreatedAt: now, ExpiresAt: now.Add(time.Hour),
		}))
		return ExplorerPeer{Manager: local.mgr, DB: db, Registry: local.badger, Operator: local.agentKey,
			Agent: agent, RemoteAgent: other, RemoteChain: remote.chainID, Withdraw: func() {
				_, err := local.mgr.ActiveAgreement(remote.chainID)
				require.NoError(t, err)
				require.NoError(t, local.badger.UpdateCrossFedStatus(remote.chainID, "revoked"))
				_, err = local.mgr.ActiveAgreement(remote.chainID)
				require.Error(t, err)
				_, err = local.mgr.PeerStatus(ctx, remote.chainID)
				require.Error(t, err)
			}}
	}
	return []ExplorerPeer{peer(source, destination, m.FromAgent, m.ToAgent), peer(destination, source, m.ToAgent, m.FromAgent)}
}

// ExplorerJoinNode uses real loopback TLS and the ceremony fixture's
// in-process transaction commit callback in place of CometBFT.
func ExplorerJoinNode(t *testing.T, id string) (*Manager, *store.SQLiteStore, *store.BadgerStore, string, ed25519.PrivateKey) {
	t.Helper()
	node := newCeremonyNode(t, id)
	listener := startCeremonyTLSServer(t, node)
	return node.mgr, node.mgr.syncStore(), node.mgr.badger, listener.URL, node.mgr.agentKey
}
