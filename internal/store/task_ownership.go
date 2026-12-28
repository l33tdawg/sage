package store

import (
	"context"
	"math"
	"time"

	"github.com/l33tdawg/sage/internal/memory"
)

// TaskOwnershipReader reads one previously authorized record. This is distinct
// from an agent inbox: it includes prior generations and never acknowledges them.
type TaskOwnershipReader interface {
	ReadTaskOwnership(context.Context, *memory.MemoryRecord) (*TaskOwnership, error)
	ReadTaskOwnershipPage(context.Context, *memory.MemoryRecord, TaskHistoryPage) (*TaskOwnership, error)
}

// TaskHistoryPage uses independent exclusive boundaries. Changes and notices
// need not correspond: reopening may change assignment without a notice.
type TaskHistoryPage struct {
	BeforeChange int64
	BeforeNotice int64
}

func historyCeiling(before int64) int64 {
	if before == 0 {
		return math.MaxInt64
	}
	return before - 1
}

type TaskOwnership struct {
	Replacements     []TaskReplacement  `json:"replacements,omitempty"`
	Changes          []TaskChange       `json:"changes"`
	ChangesTruncated bool               `json:"changes_truncated"`
	MemoryID         string             `json:"memory_id"`
	Domain           string             `json:"domain_tag"`
	Author           string             `json:"submitting_agent"`
	Status           string             `json:"task_status"`
	Assignee         string             `json:"assignee"`
	PickedUpBy       string             `json:"task_picked_up_by"`
	PickedUpAt       *time.Time         `json:"task_picked_up_at,omitempty"`
	UpdatedAt        *time.Time         `json:"task_status_updated_at,omitempty"`
	Notices          []AssignmentNotice `json:"notices"`
	Truncated        bool               `json:"truncated"`
}

type TaskChange struct {
	Sequence      int64  `json:"sequence,string"`
	RecordedAt    string `json:"recorded_at"`
	Operation     string `json:"operation"`
	Actor         string `json:"actor,omitempty"`
	PriorStatus   string `json:"prior_status"`
	NextStatus    string `json:"next_status"`
	PriorAssignee string `json:"prior_assignee"`
	NextAssignee  string `json:"next_assignee"`
	PriorPickup   string `json:"prior_pickup"`
	NextPickup    string `json:"next_pickup"`
	Version       int64  `json:"version"`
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
 WITH task AS (
 SELECT memory_id, domain_tag, task_assignment_version, task_status,
        assignee, task_picked_up_by, task_picked_up_at, task_status_updated_at
 FROM memories
 WHERE memory_id=$1 AND domain_tag=$2 AND submitting_agent=$3 AND content_hash=$4
   AND memory_type='task' AND status='committed'
 ), notices AS (
 SELECT n.assignment_version, n.agent_id, n.created_at, n.read_at
 FROM agent_notifications n JOIN task m
   ON n.task_id=m.memory_id AND n.kind='task_assignment' AND n.domain=m.domain_tag
   AND n.assignment_version BETWEEN 1 AND m.task_assignment_version AND n.assignment_version <= $5
 ORDER BY n.assignment_version DESC, n.agent_id LIMIT 101
 ), changes AS (
 SELECT * FROM task_changes
 WHERE task_id=$1 AND domain=$2 AND author=$3 AND content_hash=$4 AND seq <= $6
 ORDER BY seq DESC LIMIT 101
 ), history AS (
 SELECT assignment_version, agent_id, created_at, read_at, 0 AS seq,
   '' AS recorded_at, '' AS operation, '' AS actor, '' AS prior_status, '' AS next_status,
   '' AS prior_assignee, '' AS next_assignee, '' AS prior_pickup, '' AS next_pickup FROM notices
 UNION ALL
 SELECT assignment_version, '', NULL, NULL, seq, recorded_at, operation, actor,
   prior_status, next_status, prior_assignee, next_assignee, prior_pickup, next_pickup FROM changes
 )
 SELECT COALESCE(m.task_status,''), COALESCE(m.assignee,''), COALESCE(m.task_picked_up_by,''),
        m.task_picked_up_at, m.task_status_updated_at,
        COALESCE(h.assignment_version,0), COALESCE(h.agent_id,''), h.created_at, h.read_at,
        COALESCE(h.seq,0), COALESCE(h.recorded_at,''), COALESCE(h.operation,''), COALESCE(h.actor,''),
        COALESCE(h.prior_status,''), COALESCE(h.next_status,''), COALESCE(h.prior_assignee,''),
        COALESCE(h.next_assignee,''), COALESCE(h.prior_pickup,''), COALESCE(h.next_pickup,'')
 FROM task m LEFT JOIN history h ON TRUE
 ORDER BY h.seq DESC, h.assignment_version DESC, h.agent_id`

func (s *SQLiteStore) ReadTaskOwnership(ctx context.Context, task *memory.MemoryRecord) (*TaskOwnership, error) {
	return s.ReadTaskOwnershipPage(ctx, task, TaskHistoryPage{})
}

func (s *SQLiteStore) ReadTaskOwnershipPage(ctx context.Context, task *memory.MemoryRecord, page TaskHistoryPage) (*TaskOwnership, error) {
	rows, err := s.conn.QueryContext(ctx, taskOwnershipSQL, task.MemoryID, task.DomainTag, task.SubmittingAgent, task.ContentHash, historyCeiling(page.BeforeNotice), historyCeiling(page.BeforeChange))
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	return scanOwnership(rows, task)
}
func (s *PostgresStore) ReadTaskOwnership(ctx context.Context, task *memory.MemoryRecord) (*TaskOwnership, error) {
	return s.ReadTaskOwnershipPage(ctx, task, TaskHistoryPage{})
}

func (s *PostgresStore) ReadTaskOwnershipPage(ctx context.Context, task *memory.MemoryRecord, page TaskHistoryPage) (*TaskOwnership, error) {
	rows, err := s.db.Query(ctx, taskOwnershipSQL, task.MemoryID, task.DomainTag, task.SubmittingAgent, task.ContentHash, historyCeiling(page.BeforeNotice), historyCeiling(page.BeforeChange))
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
			result = &TaskOwnership{MemoryID: task.MemoryID, Domain: task.DomainTag, Author: task.SubmittingAgent, Notices: []AssignmentNotice{}, Changes: []TaskChange{}}
		}
		var c TaskChange
		var n AssignmentNotice
		var pickup, updated, created, ack any
		if err := rows.Scan(&result.Status, &result.Assignee, &result.PickedUpBy, &pickup, &updated, &n.Version, &n.Agent, &created, &ack,
			&c.Sequence, &c.RecordedAt, &c.Operation, &c.Actor, &c.PriorStatus, &c.NextStatus,
			&c.PriorAssignee, &c.NextAssignee, &c.PriorPickup, &c.NextPickup); err != nil {
			return nil, err
		}
		result.PickedUpAt = ownershipTime(pickup)
		result.UpdatedAt = ownershipTime(updated)
		if c.Sequence > 0 {
			if len(result.Changes) == 100 {
				result.ChangesTruncated = true
				continue
			}
			c.Version = n.Version
			result.Changes = append(result.Changes, c)
		} else if n.Version > 0 {
			if len(result.Notices) == 100 {
				result.Truncated = true
				continue
			}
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
