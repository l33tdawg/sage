package federation

import (
	"context"
	"crypto/ed25519"
	"encoding/hex"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/l33tdawg/sage/internal/store"
	"github.com/l33tdawg/sage/internal/vault"
)

// Use encrypted, independently signed sends and real close/open cycles. A
// v11 default can be older than 24 hours; no case sleeps or changes the clock.
func TestSignedSendLifetimeSurvivesReopen(t *testing.T) {
	ctx := context.Background()
	keyPath := filepath.Join(t.TempDir(), "vault.key")
	require.NoError(t, vault.Init(keyPath, "synthetic-test-passphrase"))
	v, err := vault.Open(keyPath, "synthetic-test-passphrase")
	require.NoError(t, err)
	for _, tc := range []struct {
		name                     string
		ttl                      int
		workflow, transport, age time.Duration
	}{
		{"bounded", 30, 30 * time.Minute, 30 * time.Minute, 0},
		{"already extended", 30, 30 * time.Minute, store.CanonicalMessageLifetime, 0},
		{"explicit 1440", 1440, 24 * time.Hour, 24 * time.Hour, 0},
		{"already extended 1440", 1440, store.CanonicalMessageLifetime, store.CanonicalMessageLifetime, 0},
		{"expired explicit 1440", 1440, 24 * time.Hour, 24 * time.Hour, 25 * time.Hour},
		{"v11.17.8 default", 0, 24 * time.Hour, 24 * time.Hour, 25 * time.Hour},
		{"durable", 0, store.CanonicalMessageLifetime, store.CanonicalMessageLifetime, 25 * time.Hour},
		{"expired while offline", 30, 30 * time.Minute, store.CanonicalMessageLifetime, 2 * time.Hour},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, _, _ := newDrainTestManager(t)
			db := filepath.Join(t.TempDir(), "reopen.sqlite")
			ss, err := store.NewSQLiteStore(ctx, db)
			require.NoError(t, err)
			ss.SetVault(v)
			pub, key, err := ed25519.GenerateKey(nil)
			require.NoError(t, err)
			source, target := hex.EncodeToString(pub), newPeerOperatorID(t)
			require.NoError(t, ss.CreateAgent(ctx, &store.AgentEntry{AgentID: source, Name: "synthetic", Status: "active"}))
			created := time.Now().UTC().Truncate(time.Second).Add(-tc.age)
			lifetime := store.CanonicalMessageLifetime
			req := map[string]any{
				"to_agent": target, "source_chain_id": m.localChainID, "destination_chain_id": "chain-peer",
				"payload": "synthetic", "idempotency_key": "test",
			}
			if tc.ttl > 0 {
				req["ttl_minutes"] = tc.ttl
				lifetime = time.Duration(tc.ttl) * time.Minute
			}
			data, err := json.Marshal(req)
			require.NoError(t, err)
			proof := signedPipeProof(t, key, source, "POST", "/v1/pipe/send", data, created.Unix())
			id := PipelineProofEventID(m.localChainID, "send", proof)
			msg := &store.PipelineMessage{
				PipeID: "msg-synthetic", FromAgent: source, ToAgent: target, DestinationChainID: "chain-peer",
				FederationPolicyEpoch: "epoch-1", FederationAgreementID: strings.Repeat("a", 64),
				FederationContactID: strings.Repeat("b", 64), FederationContactRevision: strings.Repeat("c", 64),
				Payload: "synthetic", Status: "pending", CreatedAt: created, ExpiresAt: created.Add(tc.workflow),
			}
			row := &store.PipelineTransportOutbox{
				EventID: id, PipeID: msg.PipeID, RemoteChainID: msg.DestinationChainID, EventKind: "send",
				PolicyEpoch: msg.FederationPolicyEpoch, AgreementID: msg.FederationAgreementID,
				ContactID: msg.FederationContactID, ContactRevision: msg.FederationContactRevision,
				SourceAgentID: source, TargetAgentID: target, Proof: proof, CreatedAt: created, ExpiresAt: created.Add(tc.transport),
				ReceiptProtocolVersion: PipeReceiptVersion,
			}
			_, _, err = ss.SendFederatedMessage(ctx, "test", msg, row)
			require.NoError(t, err)
			require.NoError(t, ss.Close())
			ss, err = store.NewSQLiteStore(ctx, db)
			require.NoError(t, err)
			defer func() {
				if ss != nil {
					_ = ss.Close()
				}
			}()
			purged, err := ss.ExpireStalePipelines(ctx, time.Now().UTC())
			require.NoError(t, err)
			require.Zero(t, purged)
			purged, err = ss.PurgePipelines(ctx, time.Now().UTC())
			require.NoError(t, err)
			require.Zero(t, purged)
			purged, err = ss.PurgeExpiredPipelineTransport(ctx, time.Now().UTC())
			require.NoError(t, err)
			require.Zero(t, purged, "a locked vault must not lose a possible legacy default")
			_, err = ss.GetPipelineTransport(ctx, id)
			require.ErrorIs(t, err, store.ErrPipeContentUnavailable)
			ss.SetVault(v)
			pending, err := ss.ListPendingPipelineTransport(ctx, time.Now().UTC(), 10)
			require.NoError(t, err)
			require.Len(t, pending, 1)
			if tc.transport < 24*time.Hour {
				require.Equal(t, created.Add(lifetime), pending[0].ExpiresAt)
			}
			resolved := false
			m.pipeTargetResolveFn = func(context.Context, string) (*RemotePipeTarget, error) {
				resolved = true
				return &RemotePipeTarget{
					ChainID: row.RemoteChainID, AgentID: row.TargetAgentID, PolicyEpoch: row.PolicyEpoch,
					AgreementID: row.AgreementID, ContactID: row.ContactID, ContactRevision: row.ContactRevision,
					ReceiptProtocolVersion: PipeReceiptVersion,
				}, nil
			}
			event, terminal, err := m.buildPipelineEvent(ctx, ss, pending[0])
			if tc.age >= lifetime {
				require.Error(t, err)
				require.True(t, terminal)
				require.False(t, resolved)
				require.Nil(t, event)
				require.Equal(t, created.Add(lifetime), pending[0].ExpiresAt)
				return
			}
			require.NoError(t, err)
			require.NoError(t, prevalidatePipeEventAgentProof(event))
			require.Equal(t, created.Add(lifetime), event.ExpiresAt)
			require.Equal(t, proof, event.Proof)
			require.NoError(t, ss.MarkPipelineTransportDelivered(ctx, id))
			require.NoError(t, ss.Close())
			ss, err = store.NewSQLiteStore(ctx, db)
			require.NoError(t, err)
			ss.SetVault(v)
			after, err := ss.GetPipeline(ctx, msg.PipeID)
			require.NoError(t, err)
			transport, err := ss.GetPipelineTransport(ctx, id)
			require.NoError(t, err)
			require.Equal(t, event.ExpiresAt, transport.ExpiresAt)
			require.Equal(t, event.ExpiresAt, after.ExpiresAt)
			require.Equal(t, event.ReceiptContentDigest, pipeReceiptContentDigest(id, m.localChainID, row.RemoteChainID, after))
		})
	}
}
