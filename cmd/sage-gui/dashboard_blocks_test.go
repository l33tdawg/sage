package main

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	abci "github.com/cometbft/cometbft/abci/types"
	rpctypes "github.com/cometbft/cometbft/rpc/jsonrpc/types"
	cmttypes "github.com/cometbft/cometbft/types"
	sageabci "github.com/l33tdawg/sage/internal/abci"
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
	require.NoError(t, bus.PublishEventNewBlockEvents(cmttypes.EventDataNewBlockEvents{
		Height: 9007199254740993, NumTxs: 3,
		Events: []abci.Event{{Type: "private-attribute", Attributes: []abci.EventAttribute{{Key: "content", Value: "private-body"}}}},
	}))
	select {
	case event := <-client:
		require.Equal(t, "event: block\ndata: {\"type\":\"block\",\"memory_id\":\"\",\"data\":{\"height\":\"9007199254740993\",\"transactions\":3}}\n\n", string(event))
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
			require.Contains(t, string(event), fmt.Sprintf(`"height":"%d","transactions":1`, result.Height))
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
