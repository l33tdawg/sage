package main

import (
	"context"
	"testing"
	"time"

	abci "github.com/cometbft/cometbft/abci/types"
	cmttypes "github.com/cometbft/cometbft/types"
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
