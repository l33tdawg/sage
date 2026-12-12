package store

import (
	"context"
	"time"

	"github.com/l33tdawg/sage/internal/memory"
)

// TaskOwnershipReader reads one previously authorized record. This is distinct
// from an agent inbox: it includes prior generations and never acknowledges them.
type TaskOwnershipReader interface {
	ReadTaskOwnership(context.Context, *memory.MemoryRecord) (*TaskOwnership, error)
}

type TaskOwnership struct {
	MemoryID   string             `json:"memory_id"`
	Domain     string             `json:"domain_tag"`
	Author     string             `json:"submitting_agent"`
	Status     string             `json:"task_status"`
	Assignee   string             `json:"assignee"`
	PickedUpBy string             `json:"task_picked_up_by"`
	PickedUpAt *time.Time         `json:"task_picked_up_at,omitempty"`
	UpdatedAt  *time.Time         `json:"task_status_updated_at,omitempty"`
	Notices    []AssignmentNotice `json:"notices"`
	Truncated  bool               `json:"truncated"`
}

type AssignmentNotice struct {
	Version        int64      `json:"version"`
	Agent          string     `json:"agent"`
	CreatedAt      *time.Time `json:"created_at,omitempty"`
	AcknowledgedAt *time.Time `json:"acknowledged_at,omitempty"`
}

// Bind the read to the validated projection and read board fields and notices
// in one statement. A missing generation can represent unassignment, reopening
// or missing history. Never synthesize transitions from the sequence.
const taskOwnershipSQL = `
 SELECT COALESCE(m.task_status,''), COALESCE(m.assignee,''), COALESCE(m.task_picked_up_by,''),
        m.task_picked_up_at, m.task_status_updated_at,
        COALESCE(n.assignment_version,0), COALESCE(n.agent_id,''), n.created_at, n.read_at
 FROM memories m LEFT JOIN agent_notifications n
   ON n.task_id=m.memory_id AND n.kind='task_assignment' AND n.domain=m.domain_tag
   AND n.assignment_version BETWEEN 1 AND m.task_assignment_version
 WHERE m.memory_id=$1 AND m.domain_tag=$2 AND m.submitting_agent=$3 AND m.content_hash=$4
   AND m.memory_type='task' AND m.status='committed'
 ORDER BY n.assignment_version DESC, n.agent_id LIMIT 101`

func (s *SQLiteStore) ReadTaskOwnership(ctx context.Context, task *memory.MemoryRecord) (*TaskOwnership, error) {
	rows, err := s.conn.QueryContext(ctx, taskOwnershipSQL, task.MemoryID, task.DomainTag, task.SubmittingAgent, task.ContentHash)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	return scanOwnership(rows, task)
}
func (s *PostgresStore) ReadTaskOwnership(ctx context.Context, task *memory.MemoryRecord) (*TaskOwnership, error) {
	rows, err := s.db.Query(ctx, taskOwnershipSQL, task.MemoryID, task.DomainTag, task.SubmittingAgent, task.ContentHash)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanOwnership(rows, task)
}

// SQLite stores RFC3339 text; pgx decodes timestamptz to time.Time.
func ownershipTime(raw any) *time.Time {
	var t time.Time
	switch v := raw.(type) {
	case time.Time:
		t = v
	case string:
		t = parseTime(v)
	}
	if t.IsZero() {
		return nil
	}
	return &t
}

func scanOwnership(rows interface {
	Next() bool
	Scan(...any) error
	Err() error
}, task *memory.MemoryRecord) (*TaskOwnership, error) {
	var result *TaskOwnership
	for rows.Next() {
		if result == nil {
			result = &TaskOwnership{MemoryID: task.MemoryID, Domain: task.DomainTag, Author: task.SubmittingAgent, Notices: []AssignmentNotice{}}
		}
		if len(result.Notices) == 100 {
			result.Truncated = true
			break
		}
		var n AssignmentNotice
		var pickup, updated, created, ack any
		if err := rows.Scan(&result.Status, &result.Assignee, &result.PickedUpBy, &pickup, &updated, &n.Version, &n.Agent, &created, &ack); err != nil {
			return nil, err
		}
		result.PickedUpAt = ownershipTime(pickup)
		result.UpdatedAt = ownershipTime(updated)
		if n.Version > 0 {
			n.CreatedAt = ownershipTime(created)
			n.AcknowledgedAt = ownershipTime(ack)
			result.Notices = append(result.Notices, n)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if result == nil {
		return nil, ErrMemoryNotFound
	}
	return result, nil
}
