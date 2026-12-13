package main

import (
	"context"
	"strconv"
	"time"

	cmttypes "github.com/cometbft/cometbft/types"
	"github.com/l33tdawg/sage/web"
)

// Read the active bus and the next start signal under the same lock. A
// replacement can start while the old subscription is still unwinding.
// Do not wait out a retry interval before listening to the new chain.
func (c *SageNodeController) dashboardBlockSource() (*cmttypes.EventBus, <-chan struct{}) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.chainStarted == nil {
		c.chainStarted = make(chan struct{})
	}
	if !c.running || c.cometNode == nil {
		return nil, c.chainStarted
	}
	return c.cometNode.EventBus(), c.chainStarted
}

func (c *SageNodeController) watchDashboardBlocks(ctx context.Context, events *web.SSEBroadcaster) {
	for ctx.Err() == nil {
		bus, started := c.dashboardBlockSource()
		var retry <-chan time.Time
		if bus != nil {
			streamDashboardBlocks(ctx, bus, events)
			// Retry only for a dropped subscription on a still-running bus.
			if bus.IsRunning() {
				retry = time.After(time.Second)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-started:
		case <-retry:
		}
	}
}

// Buffered, best-effort notifications only. Never forward transaction
// attributes or use missed heights to synthesize events after a restart.
func streamDashboardBlocks(ctx context.Context, bus *cmttypes.EventBus, events *web.SSEBroadcaster) {
	if bus == nil || events == nil || !bus.IsRunning() {
		return
	}
	const subscriber = "sage-dashboard-blocks"
	query := cmttypes.EventQueryNewBlock
	setup, cancel := context.WithTimeout(ctx, time.Second)
	// The native event references a full block. Keep the queue short.
	sub, err := bus.Subscribe(setup, subscriber, query, 4)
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
			event, ok := msg.Data().(cmttypes.EventDataNewBlock)
			if !ok || event.Block == nil || event.Block.Height < 1 {
				continue
			}
			block := event.Block
			// Expose a change flag, never the validator keys, powers or raw results.
			data := map[string]any{
				"height":       strconv.FormatInt(block.Height, 10),
				"transactions": len(block.Txs),
			}
			if len(event.BlockID.Hash) == 32 && !block.Time.IsZero() {
				if len(event.ResultFinalizeBlock.ValidatorUpdates) > 0 {
					data["validator_update"] = true
				}
				data["block_hash"] = event.BlockID.Hash.String()
				data["block_time"] = block.Time.UTC().Format(time.RFC3339Nano)
				if len(block.LastBlockID.Hash) == 32 {
					data["previous_hash"] = block.LastBlockID.Hash.String()
				}
			}
			events.Broadcast(web.SSEEvent{Type: web.EventBlock, Data: data})
		}
	}
}
