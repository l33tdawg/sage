package main

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	abci "github.com/cometbft/cometbft/abci/types"
	rpctypes "github.com/cometbft/cometbft/rpc/jsonrpc/types"
	cmttypes "github.com/cometbft/cometbft/types"
	sageabci "github.com/l33tdawg/sage/internal/abci"
	"github.com/l33tdawg/sage/internal/tx"
	"github.com/l33tdawg/sage/web"
	"github.com/stretchr/testify/require"
)

func TestDashboardBlocks(t *testing.T) {
	bus := cmttypes.NewEventBus()
	require.NoError(t, bus.Start())
	defer bus.Stop()
	events := web.NewSSEBroadcaster()
	client := events.Subscribe()
	defer events.Unsubscribe(client)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		streamDashboardBlocks(ctx, bus, events)
	}()
	require.Eventually(t, func() bool { return bus.NumClients() == 1 }, 2*time.Second, 5*time.Millisecond)
	require.NoError(t, bus.PublishEventNewBlock(cmttypes.EventDataNewBlock{
		BlockID: cmttypes.BlockID{Hash: bytes.Repeat([]byte{0xab}, 32)},
		Block: &cmttypes.Block{
			Header: cmttypes.Header{Height: 9007199254740993, Time: time.Unix(1735689600, 123).UTC(),
				LastBlockID: cmttypes.BlockID{Hash: bytes.Repeat([]byte{0xcd}, 32)}},
			Data: cmttypes.Data{Txs: cmttypes.Txs{[]byte("private-body")}},
		},
		ResultFinalizeBlock: abci.ResponseFinalizeBlock{ValidatorUpdates: []abci.ValidatorUpdate{{Power: 12345}}, Events: []abci.Event{{Type: "private-attribute", Attributes: []abci.EventAttribute{{Key: "content", Value: "private-body"}}}}},
	}))
	select {
	case event := <-client:
		require.JSONEq(t, fmt.Sprintf(`{"type":"block","memory_id":"","data":{"height":"9007199254740993","transactions":1,"validator_update":true,"block_hash":"%s","previous_hash":"%s","block_time":"2025-01-01T00:00:00.000000123Z"}}`, strings.Repeat("AB", 32), strings.Repeat("CD", 32)), strings.TrimPrefix(string(event), "event: block\ndata: "))
	case <-time.After(2 * time.Second):
		t.Fatal("no block notification")
	}
	cancel()
	select {
	case <-done:
		require.Zero(t, bus.NumClients())
	case <-time.After(2 * time.Second):
		t.Fatal("subscription did not stop")
	}
}

// Keep the ABCI app, controller, dashboard and subscriber alive. Only Comet
// and its event bus are replaced, just as in the controller restart path.
func TestDashboardBlocksAcrossChainRestart(t *testing.T) {
	home := t.TempDir()
	t.Setenv("SAGE_HOME", home)
	cfg := DefaultConfig(home)
	bootstrap := &VendoredAgentBootstrapConfig{AgentKeyFile: filepath.Join(home, "companion.key"), HomeDomain: "private-home", Clearance: 1}
	cometHome := filepath.Join(cfg.DataDir, "cometbft")
	require.NoError(t, initCometBFTConfigWithGenesisVersion(cometHome, cfg.AgentKey, bootstrap, sageabci.MaxSupportedAppVersion()))
	genesis, err := cmttypes.GenesisDocFromFile(filepath.Join(cometHome, "config", "genesis.json"))
	require.NoError(t, err)
	app, bs, projection := openVendoredTestApp(t, filepath.Join(home, "badger"), filepath.Join(home, "projection.db"))
	defer bs.CloseBadger()
	defer projection.Close()
	require.NoError(t, app.SetExpectedGovernanceDelegationDomain(genesis.ChainID))
	controller := startVendoredCometTestNode(t, cometHome, home, app)
	defer controller.StopChain()
	key, ok := parseKeyFile(bootstrap.AgentKeyFile)
	require.True(t, ok)
	events := web.NewSSEBroadcaster()
	client := events.Subscribe()
	defer events.Unsubscribe(client)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		controller.watchDashboardBlocks(ctx, events)
	}()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("block watcher did not stop")
		}
	}()
	check := func(nonce uint64) int64 {
		t.Helper()
		node := controller.GetCometNode()
		// Submit immediately; waiting for re-subscription would hide a gap.
		rpc, err := node.ConfigureRPC()
		require.NoError(t, err)
		raw := vendoredMemoryRaw(t, key, bootstrap.HomeDomain, fmt.Sprintf("activity test %d", nonce), nonce)
		result, err := rpc.BroadcastTxCommit(&rpctypes.Context{}, cmttypes.Tx(raw))
		require.NoError(t, err)
		require.Zero(t, result.CheckTx.Code, result.CheckTx.Log)
		require.Zero(t, result.TxResult.Code, result.TxResult.Log)
		select {
		case event := <-client:
			stored, err := rpc.Block(&rpctypes.Context{}, &result.Height)
			require.NoError(t, err)
			require.Contains(t, string(event), fmt.Sprintf(`"height":"%d"`, result.Height))
			require.Contains(t, string(event), `"transactions":1`)
			require.Contains(t, string(event), `"block_hash":"`+stored.BlockID.Hash.String()+`"`)
			require.Contains(t, string(event), stored.Block.Time.UTC().Format(time.RFC3339Nano))
		case <-time.After(3 * time.Second):
			t.Fatal("missing committed block")
		}
		return result.Height
	}
	first := check(1)
	original, started := controller.dashboardBlockSource()
	require.NoError(t, controller.StopChain())
	stopped, waiting := controller.dashboardBlockSource()
	require.Nil(t, stopped)
	require.Equal(t, started, waiting)
	require.NoError(t, controller.StartChain())
	select {
	case <-started:
	default:
		t.Fatal("missing chain restart signal")
	}
	require.NotSame(t, original, controller.GetCometNode().EventBus())
	require.Greater(t, check(2), first)
}

func TestDashboardBlocksProposalLinks(t *testing.T) {
	id := strings.Repeat("a", 32)
	cancel := func(key string) []byte {
		raw, err := tx.EncodeTx(&tx.ParsedTx{Type: tx.TxTypeGovCancel, GovCancel: &tx.GovCancel{ProposalID: key}})
		require.NoError(t, err)
		return raw
	}
	event := cmttypes.EventDataNewBlock{Block: &cmttypes.Block{}}
	event.Block.Txs = cmttypes.Txs{cancel(id), cancel("private"), cancel(id), cancel(id), {byte(tx.TxTypeGovVote)}}
	event.ResultFinalizeBlock.TxResults = []*abci.ExecTxResult{{Code: 78}, {}, nil, {Log: "private"}}
	changes, more := dashboardProposalChanges(event)
	require.Empty(t, changes, "cannot align incomplete results")
	require.False(t, more)
	event.ResultFinalizeBlock.TxResults = append(event.ResultFinalizeBlock.TxResults, &abci.ExecTxResult{})
	changes, more = dashboardProposalChanges(event)
	require.Equal(t, []dashboardProposalChange{{"cancel", id}}, changes)
	require.False(t, more)
	for i := 0; i < 8; i++ {
		event.Block.Txs = append(event.Block.Txs, cancel(fmt.Sprintf("%032x", i)))
		event.ResultFinalizeBlock.TxResults = append(event.ResultFinalizeBlock.TxResults, &abci.ExecTxResult{})
	}
	changes, more = dashboardProposalChanges(event)
	require.Len(t, changes, 8)
	require.True(t, more)
}
