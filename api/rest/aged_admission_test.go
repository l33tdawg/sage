package rest

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/l33tdawg/sage/api/rest/middleware"
	"github.com/l33tdawg/sage/internal/auth"
	"github.com/l33tdawg/sage/internal/federation"
	"github.com/l33tdawg/sage/internal/store"
	"github.com/stretchr/testify/require"
)

// The sender authenticates at admission time. Advance only the SQLite retry
// and transport expiration clocks; no private wall clock or sockets needed.
func TestDurableOfflineAdmissionBeyondOneHour(t *testing.T) {
	ctx := context.Background()
	s, db := newPipeServer(t)
	pub, key, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	sender := hex.EncodeToString(pub)
	target := &federation.RemotePipeTarget{
		ChainID: "chain-peer", AgentID: strings.Repeat("ab", 32),
		ContactID: strings.Repeat("cd", 32), ContactRevision: strings.Repeat("de", 32),
		PolicyEpoch: "epoch-7", AgreementID: strings.Repeat("ef", 32),
		Address: strings.Repeat("ab", 32) + "@chain-peer",
		Domains: []federation.PipeContactDomain{{Domain: "research"}},
	}
	resolver := &offlineAdmissionResolver{
		remotePipeResolver: &remotePipeResolver{fakeFederation: &fakeFederation{}}, known: target,
	}
	s.SetFederation(resolver)
	s.nodeOperatorID = sender
	start := time.Now().UTC().Truncate(time.Second)
	send := func(token string, ttl int, want int) string {
		t.Helper()
		fields := map[string]any{"to_agent": target.AgentID, "source_chain_id": "chain-local", "destination_chain_id": target.ChainID, "payload": "offline work", "idempotency_key": token}
		if ttl > 0 {
			fields["ttl_minutes"] = ttl
		}
		body, err := json.Marshal(fields)
		require.NoError(t, err)
		nonce := []byte(token)
		path := "/v1/pipe/send"
		req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
		req = req.WithContext(middleware.WithAgentAuth(req.Context(), &middleware.AgentAuthProof{
			Signature: auth.SignRequestWithNonce(key, http.MethodPost, path, body, start.Unix(), nonce),
			Timestamp: start.Unix(), Nonce: nonce, CanonicalRequest: append([]byte("POST "+path+"\n"), body...),
		}))
		rr := httptest.NewRecorder()
		pipeRouterAs(s, sender).ServeHTTP(rr, req)
		require.Equal(t, want, rr.Code, rr.Body.String())
		var result map[string]any
		require.NoError(t, json.Unmarshal(rr.Body.Bytes(), &result))
		require.Equal(t, "pending", result["status"])
		require.Equal(t, "queued", result["transport_status"])
		require.Equal(t, "unconfirmed", result["peer_status"])
		return result["pipe_id"].(string)
	}
	first := send("offline-no-expiry", 0, http.StatusCreated)
	limit := send("offline-hour-test", 60, http.StatusCreated)
	require.NotEqual(t, first, limit)
	pending, err := db.ListPendingPipelineTransport(ctx, start.Add(time.Minute), 10)
	require.NoError(t, err)
	require.Len(t, pending, 2)
	for _, event := range pending {
		require.NoError(t, db.RecordPipelineTransportFailure(ctx, event.EventID, "recipient offline", start.Add(10*time.Minute), false))
	}
	resume := start.Add(90 * time.Minute)
	n, err := db.PurgeExpiredPipelineTransport(ctx, resume)
	require.NoError(t, err)
	require.Equal(t, 1, n, "the explicit 60-minute control alone must expire")
	pending, err = db.ListPendingPipelineTransport(ctx, resume, 10)
	require.NoError(t, err)
	require.Len(t, pending, 1)
	require.Equal(t, first, pending[0].PipeID)
	require.Equal(t, 1, pending[0].Attempts)
	require.True(t, pending[0].ExpiresAt.Equal(start.Add(store.CanonicalMessageLifetime)))
	require.NotContains(t, string(pending[0].Proof.CanonicalRequest), "ttl_minutes")
	durable, err := db.GetMessageStatusForSender(ctx, sender, first)
	require.NoError(t, err)
	require.Equal(t, "pending", durable.WorkflowStatus)
	require.Equal(t, "queued", durable.TransportStatus)
	expired, err := db.GetMessageStatusForSender(ctx, sender, limit)
	require.NoError(t, err)
	require.Equal(t, "failed", expired.WorkflowStatus)
	require.Equal(t, "failed", expired.TransportStatus)
	require.Zero(t, resolver.livePipeCalls)
	t.Logf("SQLite retry at +90m: omitted TTL=%s/%s, explicit TTL 60m=%s/%s", durable.WorkflowStatus, durable.TransportStatus, expired.WorkflowStatus, expired.TransportStatus)
}
