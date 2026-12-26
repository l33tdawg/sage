package federation

import (
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/l33tdawg/sage/internal/store"
)

func newBacklogFixture(t *testing.T, lifetime time.Duration) (*Manager, *store.SQLiteStore, func(string, byte) string, string) {
	t.Helper()
	ctx := context.Background()
	m, ss, _ := newDrainTestManager(t)
	sourceAgent := newPeerOperatorID(t)
	targetAgent := newPeerOperatorID(t)
	require.NoError(t, ss.CreateAgent(ctx, &store.AgentEntry{AgentID: sourceAgent, Name: "sender", Status: "active"}))
	now := time.Now().UTC().Truncate(time.Second)

	insert := func(pipeID string, nonceSuffix byte) string {
		t.Helper()
		proof := store.PipelineAgentProof{
			AgentID: sourceAgent, Signature: make([]byte, ed25519.SignatureSize), Timestamp: now.Unix(),
			Nonce: []byte(fmt.Sprintf("1234567%c", nonceSuffix)), CanonicalRequest: []byte("POST /v1/pipe/send\n{}"),
		}
		// The drain re-derives the event id from the proof and refuses a row whose
		// id does not match, so the id has to come from the same derivation.
		eventID := PipelineProofEventID("chain-local", "send", proof)
		msg := &store.PipelineMessage{
			PipeID: pipeID, FromAgent: sourceAgent, ToAgent: targetAgent, DestinationChainID: "chain-peer",
			FederationPolicyEpoch: "epoch-1", FederationAgreementID: strings.Repeat("a", 64),
			FederationContactID: strings.Repeat("b", 64), FederationContactRevision: strings.Repeat("c", 64),
			Payload: "durable work", Status: "pending", CreatedAt: now, ExpiresAt: now.Add(lifetime),
		}
		outbox := &store.PipelineTransportOutbox{
			EventID: eventID, PipeID: pipeID, RemoteChainID: msg.DestinationChainID,
			EventKind: "send", PolicyEpoch: msg.FederationPolicyEpoch,
			AgreementID: msg.FederationAgreementID, ContactID: msg.FederationContactID,
			ContactRevision: msg.FederationContactRevision, SourceAgentID: sourceAgent,
			TargetAgentID: targetAgent, Proof: proof, CreatedAt: now, ExpiresAt: msg.ExpiresAt,
		}
		require.NoError(t, ss.InsertPipelineWithTransport(ctx, msg, outbox))
		return eventID
	}
	return m, ss, insert, targetAgent
}

// A peer that flaps hands out short windows of reachability, and the drain only
// attempts rows whose backoff has expired. The observed failure was a message
// created at 21:15 delivered while messages created at 21:10 and 21:11 stayed
// queued: the window was spent on the one row that happened to be due — a fresh
// event, whose first attempt is due immediately — while the backlog slept
// through it. A successful delivery proves the peer is reachable now, so the
// rest of that peer's backlog must be made due rather than left asleep.
func TestPipelineDrainWakesPeerBacklogOnceDeliveryProvesReachability(t *testing.T) {
	ctx := context.Background()
	m, ss, insert, targetAgent := newBacklogFixture(t, 24*time.Hour)
	dueEvent := insert("pipe-due", 'a')
	sleepingEvent := insert("pipe-sleeping", 'b')

	// The sleeping row is where a few failed attempts leave it: pending, but not
	// due for another two minutes.
	require.NoError(t, ss.RecordPipelineTransportFailure(ctx, sleepingEvent,
		"simulated transport failure", time.Now().UTC().Add(2*time.Minute), false))

	m.pipeTargetResolveFn = func(context.Context, string) (*RemotePipeTarget, error) {
		return &RemotePipeTarget{
			ChainID: "chain-peer", AgentID: targetAgent, PolicyEpoch: "epoch-1",
			AgreementID: strings.Repeat("a", 64), ContactID: strings.Repeat("b", 64),
			ContactRevision: strings.Repeat("c", 64),
		}, nil
	}
	var pushes atomic.Int32
	m.pipeEventPushFn = func(context.Context, string, *PipeEvent) (*PipeEventResponse, error) {
		pushes.Add(1)
		return &PipeEventResponse{}, nil
	}

	m.pipelineDrain(ctx, ss)

	delivered, err := ss.GetPipelineTransport(ctx, dueEvent)
	require.NoError(t, err)
	require.Equal(t, "delivered", delivered.State,
		"the due row goes out while the window is open (state=%s last_error=%q)",
		delivered.State, delivered.LastError)

	sleeping, err := ss.GetPipelineTransport(ctx, sleepingEvent)
	require.NoError(t, err)
	require.Equal(t, "pending", sleeping.State)
	assert.False(t, sleeping.NextAttemptAt.After(time.Now().UTC()),
		"a peer that just answered must wake its own backlog instead of leaving it asleep "+
			"through the window (due at %v)", sleeping.NextAttemptAt)

	// And the next pass uses the window: the woken row now goes out too, which is
	// the whole point of waking it.
	m.pipelineDrain(ctx, ss)
	delivered, err = ss.GetPipelineTransport(ctx, sleepingEvent)
	require.NoError(t, err)
	assert.Equal(t, "delivered", delivered.State,
		"the woken backlog row must drain on the following pass while the peer is still answering "+
			"(state=%s last_error=%q)", delivered.State, delivered.LastError)
	assert.Equal(t, int32(2), pushes.Load())
}

func TestPipelineDrainProbesOneOfflineRowPerPeer(t *testing.T) {
	ctx := context.Background()
	m, ss, insert, targetAgent := newBacklogFixture(t, store.CanonicalMessageLifetime)
	m.syncNudge = make(chan struct{}, 1)
	want := map[string]string{}
	for i := 0; i < 8; i++ {
		id := insert(fmt.Sprintf("pipe-offline-%d", i), byte('a'+i))
		want[id] = "chain-peer"
		for j := 0; j < 25; j++ {
			require.NoError(t, ss.RecordPipelineTransportFailure(ctx, id, "offline", time.Now().Add(-time.Second), false))
		}
	}

	// The status request can lose the timeout sentinel under wrappers; the
	// diagnostic, not the error string, records the zero-status timeout.
	m.pipeTargetResolveFn = func(context.Context, string) (*RemotePipeTarget, error) {
		return nil, errors.Join(ErrRemotePipeResolutionIncomplete, newPeerRequestFailure(ctx,
			"https://test.invalid", "GET", "/fed/v1/status", RouteRecoveryTimeout, 0, errors.New("dial failed")))
	}
	start := time.Now().UTC()
	m.pipelineDrain(ctx, ss)
	soon, err := ss.ListPendingPipelineTransport(ctx, time.Now().Add(20*time.Second), 16)
	require.NoError(t, err)
	require.Len(t, soon, 1)
	require.GreaterOrEqual(t, soon[0].NextAttemptAt.Sub(start), 14*time.Second)
	require.Empty(t, m.syncNudge, "a failed probe must not spin the worker")
	for id := range want {
		row, err := ss.GetPipelineTransport(ctx, id)
		require.NoError(t, err)
		require.Equal(t, 26, row.Attempts)
		require.Equal(t, "pending", row.State)
		require.Contains(t, row.LastError, "transport_verdict=timeout")
		if id != soon[0].EventID {
			require.GreaterOrEqual(t, row.NextAttemptAt.Sub(start), 119*time.Second)
		}
	}

	// Simulate only the probe coming due; all remaining rows are asleep.
	require.NoError(t, ss.RecordPipelineTransportFailure(ctx, soon[0].EventID, "offline", time.Now().Add(-time.Second), false))
	m.pipeTargetResolveFn = func(context.Context, string) (*RemotePipeTarget, error) {
		return &RemotePipeTarget{
			ChainID: "chain-peer", AgentID: targetAgent, PolicyEpoch: "epoch-1",
			AgreementID: strings.Repeat("a", 64), ContactID: strings.Repeat("b", 64),
			ContactRevision: strings.Repeat("c", 64),
		}, nil
	}
	var pushes atomic.Int32
	m.pipeEventPushFn = func(context.Context, string, *PipeEvent) (*PipeEventResponse, error) {
		pushes.Add(1)
		return &PipeEventResponse{}, nil
	}
	m.pipelineDrain(ctx, ss)
	require.Equal(t, int32(1), pushes.Load())
	require.Len(t, m.syncNudge, 1)
	<-m.syncNudge
	m.pipelineDrain(ctx, ss)
	require.Equal(t, int32(len(want)), pushes.Load())
	require.Empty(t, m.syncNudge)
	for id := range want {
		row, err := ss.GetPipelineTransport(ctx, id)
		require.NoError(t, err)
		require.Equal(t, "delivered", row.State)
	}
}

func TestPipelineProbeOnlyForOfflineTransport(t *testing.T) {
	ctx := context.Background()
	diagnostic := func(verdict string, code int) error {
		return errors.Join(ErrRemotePipeResolutionIncomplete, newPeerRequestFailure(ctx,
			"https://test.invalid", "GET", "/fed/v1/status", verdict, code, ErrPeerOffline))
	}
	require.True(t, pipelinePeerUnavailable(errors.Join(ErrRemotePipeResolutionIncomplete, ErrPeerOffline)))
	require.True(t, pipelinePeerUnavailable(diagnostic("unreachable", 0)))
	require.False(t, pipelinePeerUnavailable(diagnostic(RouteRecoverySecurityBlocked, 0)))
	require.False(t, pipelinePeerUnavailable(diagnostic(RouteRecoveryTimeout, 503)))
	require.False(t, pipelinePeerUnavailable(errors.Join(ErrPeerOffline, context.Canceled)))
	require.False(t, pipelinePeerUnavailable(ErrRemotePipeResolutionIncomplete))
}

func TestPipelineProbeRespectsExplicitDeadline(t *testing.T) {
	ctx := context.Background()
	m, ss, insert, _ := newBacklogFixture(t, 105*time.Second)
	id := insert("pipe-finite", 'a')
	for i := 0; i < 4; i++ {
		require.NoError(t, ss.RecordPipelineTransportFailure(ctx, id, "offline", time.Now().Add(-time.Second), false))
	}
	row, err := ss.GetPipelineTransport(ctx, id)
	require.NoError(t, err)
	// There is still room for the 80-second retry. Moving it to the next
	// tick consumes an attempt and the 120-second step would then fail early.
	now := time.Now().UTC()
	m.recordPipelineDeliveryError(ss, row, ErrPeerOffline, false, 0)
	retry, err := ss.ListPendingPipelineTransport(ctx, now.Add(syncDrainInterval), 16)
	require.NoError(t, err)
	require.Empty(t, retry, "an explicit deadline must keep its original attempt budget")
	retry, err = ss.ListPendingPipelineTransport(ctx, now.Add(90*time.Second), 16)
	require.NoError(t, err)
	require.Len(t, retry, 1)
	require.Equal(t, id, retry[0].EventID)
}

func TestPipelineProbeIgnoresLocalDenialAndPreservesRetryFloor(t *testing.T) {
	ctx := context.Background()
	m, ss, insert, _ := newBacklogFixture(t, store.CanonicalMessageLifetime)
	get := func(id string) *store.PipelineTransportOutbox {
		t.Helper()
		row, err := ss.GetPipelineTransport(ctx, id)
		require.NoError(t, err)
		return row
	}
	denied, held, probe := insert("local-denial", 'a'), insert("peer-limit", 'b'), insert("permitted", 'c')
	m.recordPipelineDeliveryError(ss, get(denied), errFederatedPipeSourceDenied, false, 0)
	m.recordPipelineDeliveryError(ss, get(held), errors.New("413"), false, time.Hour)
	for i := 0; i < 6; i++ {
		require.NoError(t, ss.RecordPipelineTransportFailure(ctx, probe, "offline", time.Now().Add(-time.Second), false))
	}
	m.recordPipelineDeliveryError(ss, get(probe), ErrPeerOffline, false, 0)
	assert.Less(t, time.Until(get(probe).NextAttemptAt), syncDrainInterval, "local policy denial never tries the network")
	require.NoError(t, ss.MarkPipelineTransportDelivered(ctx, probe))
	m.wakePeerBacklog(ss, "chain-peer")
	assert.Greater(t, time.Until(get(held).NextAttemptAt), 59*time.Minute, "another delivery must not cancel the 413 retry floor")
}
