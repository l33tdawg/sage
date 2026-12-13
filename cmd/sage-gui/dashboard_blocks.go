package main

import (
	"context"
	"strconv"
	"time"

	cmttypes "github.com/cometbft/cometbft/types"
	"github.com/l33tdawg/sage/web"
)

// Buffered, best-effort notifications only. Never forward transaction
// attributes or use missed heights to synthesize events after a restart.
func streamDashboardBlocks(ctx context.Context, bus *cmttypes.EventBus, events *web.SSEBroadcaster) {
	if bus == nil || events == nil || !bus.IsRunning() {
		return
	}
	const subscriber = "sage-dashboard-blocks"
	query := cmttypes.EventQueryNewBlockEvents
	setup, cancel := context.WithTimeout(ctx, time.Second)
	sub, err := bus.Subscribe(setup, subscriber, query, 32)
	cancel()
	if err != nil {
		return
	}
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), time.Second)
		defer stop()
		_ = bus.Unsubscribe(cleanup, subscriber, query)
	}()
	for {
		select {
		case <-ctx.Done():
			return
		case <-bus.Quit():
			return
		case <-sub.Canceled():
			return
		case msg, ok := <-sub.Out():
			if !ok {
				return
			}
			block, ok := msg.Data().(cmttypes.EventDataNewBlockEvents)
			if !ok || block.Height < 1 || block.NumTxs < 0 {
				continue
			}
			events.Broadcast(web.SSEEvent{
				Type: web.EventBlock,
				Data: map[string]any{"height": strconv.FormatInt(block.Height, 10), "transactions": block.NumTxs},
			})
		}
	}
}
