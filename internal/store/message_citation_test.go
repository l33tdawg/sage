package store

import (
	"crypto/sha256"
	"github.com/stretchr/testify/require"
	"path/filepath"
	"testing"
	"time"
)

func TestMessageCitationRetention(t *testing.T) {
	ctx := t.Context()
	s, err := NewSQLiteStore(ctx, filepath.Join(t.TempDir(), "sage.db"))
	require.NoError(t, err)
	defer s.Close()
	visible := func(from, to string) bool { return true }
	deny := func(from, to string) bool { return false }
	m := PipelineMessage{PipeID: "direct", FromAgent: "alice", ToAgent: "bob", Payload: "original", Status: "pending", CreatedAt: time.Now().Add(-time.Minute), ExpiresAt: time.Now().Add(time.Hour)}
	require.NoError(t, s.InsertPipeline(ctx, &m))
	for _, kind := range []string{"expired", "broadcast", "foreign", "self"} {
		bad := m
		bad.PipeID = kind
		switch kind {
		case "expired":
			bad.ExpiresAt = time.Now().Add(-time.Second)
		case "broadcast":
			bad.ToAgent = ""
		case "foreign":
			bad.SourceChainID = "foreign"
		case "self":
			bad.ToAgent = "alice"
		}
		require.NoError(t, s.InsertPipeline(ctx, &bad))
		_, err = s.StageMessageCitation(ctx, "alice", kind, "request", visible)
		require.ErrorIs(t, err, ErrCitationUnavailable, kind)
	}
	_, err = s.StageMessageCitation(ctx, "alice", "direct", "reply", visible)
	require.ErrorIs(t, err, ErrCitationUnavailable)
	token, err := s.StageMessageCitation(ctx, "bob", "direct", "request", visible)
	require.NoError(t, err)
	hash := sha256.Sum256([]byte("fact"))
	claim := func() error { return s.ClaimMessageCitation(ctx, token, "bob", "record", hash[:], visible) }
	require.ErrorIs(t, s.ClaimMessageCitation(ctx, token, "bob", "record", hash[:], deny), ErrCitationUnavailable)
	require.NoError(t, s.ClaimPipeline(ctx, "direct", "bob"))
	require.NoError(t, s.CompletePipeline(ctx, "direct", "bob", "answer", ""))
	_, err = s.StageMessageCitation(ctx, "bob", "direct", "reply", visible)
	require.ErrorIs(t, err, ErrCitationUnavailable)
	require.NoError(t, claim())
	require.ErrorIs(t, claim(), ErrCitationUnavailable)
	read := func() (*MessageCitation, error) { return s.ReadMessageCitation(ctx, "record", "bob", hash[:], visible) }
	c, err := read()
	require.NoError(t, err)
	require.Equal(t, "original", c.Text)
	_, err = s.ReadMessageCitation(ctx, "record", "bob", hash[:], deny)
	require.ErrorIs(t, err, ErrCitationUnavailable)
	_, err = s.ReadMessageCitation(ctx, "record", "bob", []byte("changed"), visible)
	require.ErrorIs(t, err, ErrCitationUnavailable)
	token, err = s.StageMessageCitation(ctx, "bob", "direct", "request", visible)
	require.NoError(t, err)
	_, err = s.writeExecContext(ctx, "UPDATE memory_message_citations SET created_at=0 WHERE citation_id=?", token)
	require.NoError(t, err)
	require.ErrorIs(t, s.ClaimMessageCitation(ctx, token, "bob", "another", hash[:], visible), ErrCitationUnavailable)
	_, err = s.writeExecContext(ctx, "UPDATE pipeline_messages SET payload='changed'")
	require.NoError(t, err)
	_, err = read()
	require.ErrorIs(t, err, ErrCitationUnavailable)
	_, err = s.writeExecContext(ctx, "DELETE FROM pipeline_messages")
	require.NoError(t, err)
	require.NoError(t, s.InsertPipeline(ctx, &m))
	_, err = read()
	require.ErrorIs(t, err, ErrCitationUnavailable)
}
