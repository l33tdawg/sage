package rest

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"github.com/l33tdawg/sage/internal/auth"
	"github.com/l33tdawg/sage/internal/store"
	"github.com/stretchr/testify/require"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestMessageCitationSignedSubmission(t *testing.T) {
	ctx := t.Context()
	db, err := store.NewSQLiteStore(ctx, filepath.Join(t.TempDir(), "sage.db"))
	require.NoError(t, err)
	defer db.Close()
	pub, priv, err := auth.GenerateKeypair()
	require.NoError(t, err)
	agent := auth.PublicKeyToAgentID(pub)
	m := &store.PipelineMessage{PipeID: "pipe-private", FromAgent: agent, ToAgent: "recipient", Payload: "private original", Status: "pending", CreatedAt: time.Now().Add(-time.Minute), ExpiresAt: time.Now().Add(time.Hour)}
	require.NoError(t, db.InsertPipeline(ctx, m))
	require.NoError(t, db.ClaimPipeline(ctx, m.PipeID, m.ToAgent))
	require.NoError(t, db.CompletePipeline(ctx, m.PipeID, m.ToAgent, "private result", ""))
	sent := make(chan []byte, 3)
	comet := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := hex.DecodeString(strings.TrimPrefix(r.URL.Query().Get("tx"), "0x"))
		if len(raw) > 0 {
			sent <- raw
		}
		writeCometCommitFixture(t, w, r, 0, "", 0, "memory submitted", 1)
	}))
	defer comet.Close()
	srv, _ := evidenceTestServer(t, comet.URL, true)
	srv.store = db
	const endpoint = "/v1/memory/message-citation"
	const source = `{"message_id":"pipe-private","part":"reply"}`
	_, other, err := auth.GenerateKeypair()
	require.NoError(t, err)
	require.Equal(t, 400, agentCall(t, srv, other, endpoint, source).Code)
	rr := agentCall(t, srv, priv, endpoint, source)
	require.Equal(t, 201, rr.Code, rr.Body.String())
	var staged map[string]any
	require.NoError(t, json.Unmarshal(rr.Body.Bytes(), &staged))
	token := staged["citation_id"].(string)
	const submit = "/v1/memory/submit"
	body := `{"content":"Reviewed.","memory_type":"fact","domain_tag":"site","confidence_score":0.9,"message_citation_id":"` + token + `"}`
	require.Equal(t, 400, agentCall(t, srv, other, submit, body).Code)
	require.Equal(t, 400, agentCall(t, srv, priv, submit, body[:len(body)-1]+`,"evidence_id":"missing"}`).Code)
	rr = agentCall(t, srv, priv, submit, body)
	require.Equal(t, 201, rr.Code, rr.Body.String())
	var filed SubmitMemoryResponse
	require.NoError(t, json.Unmarshal(rr.Body.Bytes(), &filed))
	hash := sha256.Sum256([]byte("Reviewed."))
	c, err := db.ReadMessageCitation(ctx, filed.MemoryID, agent, hash[:], srv.citationVisible)
	require.NoError(t, err)
	require.Equal(t, "private result", c.Text)
	require.Equal(t, 400, agentCall(t, srv, priv, submit, body+" ").Code)
	require.Len(t, sent, 1)
	raw := <-sent
	require.NotEmpty(t, raw)
	for _, v := range []string{m.PipeID, m.Payload, c.Text} {
		require.False(t, bytes.Contains(raw, []byte(v)))
	}
}
