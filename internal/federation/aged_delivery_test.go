package federation

import (
	"context"
	"crypto/ed25519"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/l33tdawg/sage/internal/store"
	"github.com/stretchr/testify/require"
)

// An aged, nonce-bound signature represents a send admitted while the peer
// was offline. Use in-process peer identities and delivery seams, never sockets.
func TestDurableOfflineDeliveryBeyondOneHour(t *testing.T) {
	ctx := context.Background()
	a, b := newTestChain(t, "chain-a"), newTestChain(t, "chain-b")
	federate(t, a, b, "https://b.invalid:8444", nil, 4, 0)
	federate(t, b, a, "https://a.invalid:8444", nil, 4, 0)
	activatePipePeer(t, a, b, "host")
	activatePipePeer(t, b, a, "guest")
	enableReceiptV2Runtime(a)
	enableReceiptV2Runtime(b)
	origin, inbox := pipeSQLite(t, a), pipeSQLite(t, b)
	enroll := func(node *testChain, name string) (string, ed25519.PrivateKey) {
		pub, key, err := ed25519.GenerateKey(nil)
		require.NoError(t, err)
		id := hex.EncodeToString(pub)
		seedPipeContactOrdinaryAgent(t, node.mgr, pipeSQLite(t, node), node.badger, id, name, "active", 0, 10)
		return id, key
	}
	sender, senderKey := enroll(a, "sender")
	recipient, recipientKey := enroll(b, "recipient")
	control, err := inbox.GetSyncControl(ctx, a.chainID)
	require.NoError(t, err)
	grant, err := b.mgr.LocalNodeContacts(ctx, a.chainID, "")
	require.NoError(t, err)
	require.Len(t, grant.Contacts, 1)
	contact := grant.Contacts[0]
	require.Equal(t, recipient, contact.AgentID)
	target := &RemotePipeTarget{ChainID: b.chainID, AgentID: recipient, ContactID: contact.ContactID,
		ContactRevision: pipeContactAuthorizationRevision(grant, &contact), PolicyEpoch: control.PolicyEpoch, AgreementID: grant.AgreementID,
		AuthorizationMode: NodeMessageAuthorizationMode, ReceiptProtocolVersion: PipeReceiptVersion}
	a.mgr.pipeTargetResolveFn = func(context.Context, string) (*RemotePipeTarget, error) { return target, nil }
	created := time.Now().UTC().Truncate(time.Second).Add(-90 * time.Minute)
	const token = "durable-cross-network"
	send, err := json.Marshal(map[string]any{"to_agent": recipient, "source_chain_id": a.chainID, "destination_chain_id": b.chainID,
		"intent": "probe", "payload": "offline request", "idempotency_key": token})
	require.NoError(t, err)
	proof := signedPipeProof(t, senderKey, sender, http.MethodPost, "/v1/pipe/send", send, created.Unix())
	msg := &store.PipelineMessage{
		PipeID: "msg-offline-90m", FromAgent: sender, ToAgent: recipient, DestinationChainID: b.chainID, Intent: "probe", Payload: "offline request",
		FederationPolicyEpoch: target.PolicyEpoch, FederationAgreementID: target.AgreementID,
		FederationContactID: target.ContactID, FederationContactRevision: target.ContactRevision, FederationAuthorizationMode: target.AuthorizationMode,
		Status: "pending", CreatedAt: created, ExpiresAt: created.Add(store.CanonicalMessageLifetime),
	}
	queued := &store.PipelineTransportOutbox{
		EventID: PipelineProofEventID(a.chainID, "send", proof), PipeID: msg.PipeID, RemoteChainID: b.chainID, EventKind: "send",
		PolicyEpoch: target.PolicyEpoch, AgreementID: target.AgreementID, ContactID: target.ContactID, ContactRevision: target.ContactRevision,
		AuthorizationMode: target.AuthorizationMode, SourceAgentID: sender, TargetAgentID: recipient, ReceiptProtocolVersion: PipeReceiptVersion,
		Proof: proof, CreatedAt: created, ExpiresAt: msg.ExpiresAt,
	}
	_, replay, err := origin.SendFederatedMessage(ctx, token, msg, queued)
	require.NoError(t, err)
	require.False(t, replay)
	// Reproduce the long outage: the 28th transport failure used to leave
	// this single message asleep for two more minutes, with no other send
	// that could wake it when the peer returned.
	for i := 1; i < 28; i++ {
		require.NoError(t, origin.RecordPipelineTransportFailure(ctx, queued.EventID, "recipient offline",
			created.Add(time.Duration(i)*time.Minute), false))
	}
	checkSweeps := func(db *store.SQLiteStore) {
		t.Helper()
		n, err := db.PurgeExpiredPipelineTransport(ctx, time.Now().UTC())
		require.NoError(t, err)
		require.Zero(t, n)
		n, err = db.ExpirePipelines(ctx)
		require.NoError(t, err)
		require.Zero(t, n)
		n, err = db.ExpireStalePipelines(ctx, time.Now().Add(-time.Hour))
		require.NoError(t, err)
		require.Zero(t, n)
	}
	checkSweeps(origin)
	retry, err := origin.ListPendingPipelineTransport(ctx, time.Now().UTC(), 10)
	require.NoError(t, err)
	require.Len(t, retry, 1)
	require.Greater(t, time.Since(retry[0].CreatedAt), time.Hour)
	require.Equal(t, 27, retry[0].Attempts)
	a.mgr.pipeEventPushFn = func(context.Context, string, *PipeEvent) (*PipeEventResponse, error) {
		return nil, newPeerRequestFailure(ctx, "https://b.invalid:8444", http.MethodPost, "/fed/v1/pipe/event",
			RouteRecoveryTimeout, 0, context.DeadlineExceeded)
	}
	a.mgr.deliverPipelineEvent(ctx, origin, retry[0])
	// Use the store's time parameter instead of sleeping or forcing a row due.
	afterTimeout := time.Now().UTC()
	dueNow, err := origin.ListPendingPipelineTransport(ctx, afterTimeout, 10)
	require.NoError(t, err)
	require.Empty(t, dueNow, "a timeout must not spin on a live queue")
	retry, err = origin.ListPendingPipelineTransport(ctx, afterTimeout.Add(syncDrainInterval), 10)
	require.NoError(t, err)
	require.Len(t, retry, 1, "a returning peer must not miss an entire extra scan interval")
	require.Equal(t, 28, retry[0].Attempts)
	require.Equal(t, queued.EventID, retry[0].EventID)
	peer := func(from, to *testChain) *peerIdentity {
		t.Helper()
		agreement, err := to.mgr.ActiveAgreement(from.chainID)
		require.NoError(t, err)
		return &peerIdentity{ChainID: from.chainID, AgentID: hex.EncodeToString(from.agentPub), Agreement: agreement}
	}
	bridge := func(from, to *testChain) {
		from.mgr.pipeEventPushFn = func(_ context.Context, chain string, event *PipeEvent) (*PipeEventResponse, error) {
			require.Equal(t, to.chainID, chain)
			identity := peer(from, to)
			var response PipeEventResponse
			for _, want := range []string{"accepted", "duplicate"} {
				rr := callPipeEvent(t, to.mgr, identity.Agreement, identity.AgentID, event)
				require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
				require.NoError(t, json.Unmarshal(rr.Body.Bytes(), &response))
				require.Equal(t, want, response.Status)
			}
			return &response, nil
		}
	}
	bridge(a, b)
	a.mgr.deliverPipelineEvent(ctx, origin, retry[0])
	checkSweeps(inbox)
	rows, err := inbox.GetInbox(ctx, recipient, "", 10)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	imported := rows[0]
	require.Equal(t, queued.EventID, imported.SourcePipeID)
	require.Equal(t, msg.Payload, imported.Payload)
	require.True(t, imported.CreatedAt.Equal(created))
	t.Log("90-minute aged signed request survived sweeps; two deliveries yielded one pending inbox row")

	const session = "offline-recipient"
	for _, kind := range []string{"claimed", "read"} {
		challenge, err := b.mgr.ImportedPipeReceiptChallenge(ctx, imported.PipeID, recipient, kind)
		require.NoError(t, err)
		auth := signedPipeProof(t, recipientKey, recipient, http.MethodPut, "/v1/pipe/"+imported.PipeID+"/receipt/"+kind, challenge, time.Now().Unix())
		replay, err := b.mgr.RecordImportedPipeReceipt(ctx, imported.PipeID, recipient, kind, auth, session)
		require.NoError(t, err)
		require.False(t, replay)
		due, err := inbox.ListPendingFederatedReceiptOutbox(ctx, time.Now().Add(time.Second), 10)
		require.NoError(t, err)
		require.Len(t, due, 1)
		rr := callReceiptV2Handler(t, a.mgr, peer(b, a), receiptWireEvent(due[0]))
		require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
		require.NoError(t, inbox.MarkFederatedReceiptOutboxDelivered(ctx, due[0].EventID))
	}
	const result = "completed after delay"
	now := time.Now().UTC().Truncate(time.Second)
	body, err := json.Marshal(signedPipeResultRequest{ClaimantSessionID: session, Result: result, SourcePipeID: imported.SourcePipeID, SourceChainID: b.chainID})
	require.NoError(t, err)
	signed := signedPipeProof(t, recipientKey, recipient, http.MethodPut, "/v1/pipe/"+imported.PipeID+"/result", body, now.Unix())
	answer := &store.PipelineTransportOutbox{
		EventID: PipelineProofEventID(b.chainID, "result", signed), PipeID: imported.PipeID, RemoteChainID: a.chainID, EventKind: "result",
		PolicyEpoch: imported.FederationPolicyEpoch, AgreementID: imported.FederationAgreementID,
		ContactID: imported.FederationContactID, ContactRevision: imported.FederationContactRevision,
		AuthorizationMode: imported.FederationAuthorizationMode, SourceAgentID: recipient, TargetAgentID: sender,
		Proof: signed, CreatedAt: now, ExpiresAt: now.Add(PipeEventResultLifetime),
	}
	_, replay, err = inbox.CompleteFederatedMessageReplyWithTransport(ctx, imported.PipeID, recipient, session, result, answer)
	require.NoError(t, err)
	require.False(t, replay)
	bridge(b, a)
	b.mgr.pipeResultPreflightFn = func(_ context.Context, m *store.PipelineMessage, event *store.PipelineTransportOutbox) error {
		require.Equal(t, queued.EventID, m.SourcePipeID)
		require.Equal(t, a.chainID, event.RemoteChainID)
		_, err := b.mgr.ActiveAgreement(a.chainID)
		return err
	}
	b.mgr.deliverPipelineEvent(ctx, inbox, answer)
	status, err := origin.GetMessageStatusForSender(ctx, sender, msg.PipeID)
	require.NoError(t, err)
	require.Equal(t, "delivered", status.TransportStatus)
	require.Equal(t, "confirmed", status.ReadStatus)
	require.Equal(t, "completed", status.WorkflowStatus)
	done, err := origin.GetPipeline(ctx, msg.PipeID)
	require.NoError(t, err)
	require.Equal(t, result, done.Result)
	t.Logf("sender: %s, read=%s (%s), workflow=%s, exact reply matched", status.TransportStatus, status.ReadStatus, status.ReadEvidence, status.WorkflowStatus)
}
