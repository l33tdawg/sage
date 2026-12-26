package store

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"
)

// Keep only a pointer and digest. Deleting history permanently severs the
// link, even if a later import reuses the same message ID.
const sqliteMessageCitations = `
CREATE TABLE IF NOT EXISTS memory_message_citations (
 citation_id TEXT PRIMARY KEY, agent_id TEXT NOT NULL, pipe_id TEXT NOT NULL,
 part TEXT NOT NULL, fingerprint BLOB NOT NULL, created_at INTEGER NOT NULL,
 memory_id TEXT UNIQUE, memory_hash BLOB, claimed_at INTEGER
);
CREATE INDEX IF NOT EXISTS citations_pipe ON memory_message_citations(pipe_id);
CREATE INDEX IF NOT EXISTS citations_pending ON memory_message_citations(agent_id,created_at) WHERE memory_id IS NULL;
CREATE TRIGGER IF NOT EXISTS forget_message_citations AFTER DELETE ON pipeline_messages
BEGIN DELETE FROM memory_message_citations WHERE pipe_id=OLD.pipe_id; END;`

var ErrCitationUnavailable = errors.New("message citation unavailable")

type MessageCitation struct {
	MessageID string    `json:"message_id"`
	Part      string    `json:"part"`
	From      string    `json:"from"`
	To        string    `json:"to"`
	SentAt    time.Time `json:"sent_at"`
	Text      string    `json:"text,omitempty"`
}

// A provider match, delegation or administrative access does not make the
// filer a participant. Only the original sender can retrieve a reply.
func (s *SQLiteStore) citationSource(ctx context.Context, agent, id, part string, visible func(string, string) bool) (*MessageCitation, []byte, error) {
	m, err := s.GetPipeline(ctx, id)
	if err != nil || m.FromAgent == "" || m.ToAgent == "" || m.FromAgent == m.ToAgent ||
		(agent != m.FromAgent && agent != m.ToAgent) || (m.ClaimedBy != "" && m.ClaimedBy != m.ToAgent) ||
		m.SourceChainID != "" || m.SourcePipeID != "" || m.DestinationChainID != "" ||
		m.CreatedAt.IsZero() || m.ExpiresAt.IsZero() || visible == nil || !visible(m.FromAgent, m.ToAgent) {
		return nil, nil, ErrCitationUnavailable
	}
	switch m.Status {
	case "pending", "claimed":
		if !m.ExpiresAt.After(time.Now()) {
			return nil, nil, ErrCitationUnavailable
		}
	case "completed":
		if m.CompletedAt == nil || m.CompletedAt.Before(m.CreatedAt) {
			return nil, nil, ErrCitationUnavailable
		}
	default:
		return nil, nil, ErrCitationUnavailable
	}
	c := &MessageCitation{MessageID: id, Part: part, From: m.FromAgent, To: m.ToAgent, SentAt: m.CreatedAt.UTC(), Text: m.Payload}
	switch part {
	case "request":
	case "reply":
		if agent != m.FromAgent || m.Status != "completed" || m.ClaimedBy != m.ToAgent || m.CloseReason != "" || m.CompletionKind == "closed_without_reply" {
			return nil, nil, ErrCitationUnavailable
		}
		c.From, c.To, c.SentAt, c.Text = m.ToAgent, m.FromAgent, m.CompletedAt.UTC(), m.Result
	default:
		return nil, nil, ErrCitationUnavailable
	}
	if c.Text == "" {
		return nil, nil, ErrCitationUnavailable
	}
	raw, err := json.Marshal([]any{c, m.CreatedAt.UTC()})
	if err != nil {
		return nil, nil, err
	}
	sum := sha256.Sum256(raw)
	return c, sum[:], nil
}

func (s *SQLiteStore) StageMessageCitation(ctx context.Context, agent, id, part string, visible func(string, string) bool) (string, error) {
	_, digest, err := s.citationSource(ctx, agent, id, part, visible)
	if err != nil {
		return "", err
	}
	var b [16]byte
	rand.Read(b[:])
	token := "mc-" + hex.EncodeToString(b[:])
	now := time.Now()
	cutoff := now.Add(-UnclaimedEvidenceTTL).Unix()
	if _, err = s.writeExecContext(ctx, `DELETE FROM memory_message_citations WHERE
 (memory_id IS NULL AND created_at<=?) OR (claimed_at<=? AND NOT EXISTS
 (SELECT 1 FROM memories m WHERE m.memory_id=memory_message_citations.memory_id))`, cutoff, now.Add(-OrphanedEvidenceGrace).Unix()); err != nil {
		return "", err
	}
	res, err := s.writeExecContext(ctx, `INSERT INTO memory_message_citations(citation_id,agent_id,pipe_id,part,fingerprint,created_at)
 SELECT ?,?,?,?,?,? WHERE EXISTS(SELECT 1 FROM pipeline_messages WHERE pipe_id=?) AND
 (SELECT count(*) FROM memory_message_citations WHERE agent_id=? AND memory_id IS NULL)<?`,
		token, agent, id, part, digest, now.Unix(), id, agent, MaxUnclaimedEvidence)
	if err != nil {
		return "", err
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return "", ErrCitationUnavailable
	}
	return token, nil
}

func (s *SQLiteStore) resolveCitation(ctx context.Context, row interface{ Scan(...any) error }, agent string, visible func(string, string) bool) (*MessageCitation, error) {
	var id, part string
	var digest []byte
	if err := row.Scan(&id, &part, &digest); err != nil {
		return nil, ErrCitationUnavailable
	}
	c, actual, err := s.citationSource(ctx, agent, id, part, visible)
	if err != nil || !bytes.Equal(actual, digest) {
		return nil, ErrCitationUnavailable
	}
	return c, nil
}

func (s *SQLiteStore) ClaimMessageCitation(ctx context.Context, token, agent, memoryID string, hash []byte, visible func(string, string) bool) error {
	row := s.conn.QueryRowContext(ctx, `SELECT pipe_id,part,fingerprint FROM memory_message_citations WHERE citation_id=? AND agent_id=? AND memory_id IS NULL`, token, agent)
	if _, err := s.resolveCitation(ctx, row, agent, visible); err != nil {
		return err
	}
	now := time.Now()
	res, err := s.writeExecContext(ctx, `UPDATE memory_message_citations SET memory_id=?,memory_hash=?,claimed_at=?
 WHERE citation_id=? AND agent_id=? AND memory_id IS NULL AND created_at>?`, memoryID, hash, now.Unix(), token, agent, now.Add(-UnclaimedEvidenceTTL).Unix())
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return ErrCitationUnavailable
	}
	return nil
}

func (s *SQLiteStore) ReleaseMessageCitation(ctx context.Context, token, memoryID string) error {
	_, err := s.writeExecContext(ctx, `UPDATE memory_message_citations SET memory_id=NULL,memory_hash=NULL,claimed_at=NULL WHERE citation_id=? AND memory_id=?`, token, memoryID)
	return err
}

func (s *SQLiteStore) ReadMessageCitation(ctx context.Context, memoryID, agent string, hash []byte, visible func(string, string) bool) (*MessageCitation, error) {
	row := s.conn.QueryRowContext(ctx, `SELECT pipe_id,part,fingerprint FROM memory_message_citations WHERE memory_id=? AND agent_id=? AND memory_hash=?`, memoryID, agent, hash)
	return s.resolveCitation(ctx, row, agent, visible)
}

// MessageCitationCandidates returns untrusted local IDs only. The operator
// projection must recheck each memory and its binding before displaying it.
func (s *SQLiteStore) MessageCitationCandidates(ctx context.Context, id string, limit int) ([]string, error) {
	rows, err := s.conn.QueryContext(ctx, `SELECT memory_id FROM memory_message_citations
 WHERE pipe_id=? AND memory_id IS NOT NULL ORDER BY claimed_at DESC, citation_id LIMIT ?`, id, limit)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var ids []string
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			return nil, err
		}
		ids = append(ids, key)
	}
	return ids, rows.Err()
}
