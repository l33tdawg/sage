package main

import (
	"context"
	"regexp"
	"strconv"
	"time"

	cmttypes "github.com/cometbft/cometbft/types"
	"github.com/l33tdawg/sage/internal/auth"
	"github.com/l33tdawg/sage/internal/governance"
	"github.com/l33tdawg/sage/internal/tx"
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
				if changes, more := dashboardProposalChanges(event); len(changes) > 0 {
					data["proposal_changes"] = changes
					if more {
						data["more_proposal_changes"] = true
					}
				}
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

type dashboardProposalChange struct {
	Action     string `json:"action"`
	ProposalID string `json:"proposal_id"`
}

var dashboardProposalID = regexp.MustCompile("^[a-f0-9]{32}$")

// A validator can observe proposals originally submitted to another node.
// Only link successful transactions with aligned results. Bound the number
// of links per block and never copy reasons, votes, signers or result logs.
func dashboardProposalChanges(event cmttypes.EventDataNewBlock) ([]dashboardProposalChange, bool) {
	block, results := event.Block, event.ResultFinalizeBlock.TxResults
	if len(block.Txs) != len(results) {
		return nil, false
	}
	var changes []dashboardProposalChange
	for i, raw := range block.Txs {
		if len(raw) == 0 || results[i] == nil || results[i].Code != 0 {
			continue
		}
		// The first byte is the SAGE transaction type. Don't decode memory
		// or message payloads on the dashboard subscription.
		switch tx.TxType(raw[0]) {
		case tx.TxTypeGovPropose, tx.TxTypeGovVote, tx.TxTypeGovCancel:
		default:
			continue
		}
		parsed, err := tx.DecodeTx(raw)
		if err != nil {
			continue
		}
		var change dashboardProposalChange
		switch parsed.Type {
		case tx.TxTypeGovPropose:
			gp := parsed.GovPropose
			change.Action = "propose"
			change.ProposalID = governance.ComputeProposalID(auth.PublicKeyToAgentID(parsed.PublicKey),
				block.Height, governance.ProposalOp(gp.Operation), gp.TargetID)
		case tx.TxTypeGovVote:
			change.Action, change.ProposalID = "vote", parsed.GovVote.ProposalID
		case tx.TxTypeGovCancel:
			change.Action, change.ProposalID = "cancel", parsed.GovCancel.ProposalID
		}
		if !dashboardProposalID.MatchString(change.ProposalID) {
			continue
		}
		if len(changes) == 8 {
			return changes, true
		}
		changes = append(changes, change)
	}
	return changes, false
}
