package store

import (
	"context"
	"time"
)

// AgentLastSeen avoids loading the agent directory, setup material or
// aggregate memory counts when all the operator needs is a timestamp.
// A present row with no observations is distinct from an unavailable row.
func (s *SQLiteStore) AgentLastSeen(ctx context.Context, id string) (*time.Time, error) {
	var raw *string
	err := s.conn.QueryRowContext(ctx, `SELECT last_seen FROM network_agents WHERE agent_id=? AND status!='removed' AND removed_at IS NULL`, id).Scan(&raw)
	if err != nil {
		return nil, err
	}
	return parseTimePtr(raw), nil
}

func (s *PostgresStore) AgentLastSeen(ctx context.Context, id string) (*time.Time, error) {
	var seen *time.Time
	err := s.db.QueryRow(ctx, `SELECT last_seen FROM agents WHERE agent_id=$1 AND status!='removed' AND removed_at IS NULL`, id).Scan(&seen)
	return seen, err
}
