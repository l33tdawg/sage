package store

import (
	"bytes"
	"context"
	"errors"
	"sort"

	"github.com/l33tdawg/sage/internal/memory"
)

// Edits are local board decisions. They are not agent-authored graph edges or
// consensus lineage. The original identity and time are on the drop event.
const sqliteTaskReplacements = `CREATE TABLE IF NOT EXISTS task_replacements (
 seq INTEGER PRIMARY KEY REFERENCES task_changes(seq) ON DELETE CASCADE,
 replacement TEXT UNIQUE NOT NULL REFERENCES memories(memory_id) ON DELETE CASCADE,
 replacement_author TEXT NOT NULL, replacement_hash BLOB NOT NULL)`
const postgresTaskReplacements = `CREATE TABLE IF NOT EXISTS task_replacements (
 seq BIGINT PRIMARY KEY REFERENCES task_changes(seq) ON DELETE CASCADE,
 replacement UUID UNIQUE NOT NULL REFERENCES memories(memory_id) ON DELETE CASCADE,
 replacement_author TEXT NOT NULL, replacement_hash BYTEA NOT NULL)`

type TaskReplacement struct {
	Sequence    int64  `json:"sequence,string"`
	RecordedAt  string `json:"recorded_at"`
	Original    string `json:"original_id"`
	Replacement string `json:"replacement_id"`
}

// Start from the two indexed lookup paths. An OR across the joined tables
// would scan unrelated task changes on every ownership/card read.
const replacementHistorySQL = `SELECT c.seq,c.recorded_at,c.task_id,r.replacement
FROM task_replacements r JOIN task_changes c ON c.seq=r.seq
JOIN memories o ON o.memory_id=c.task_id AND o.status='committed' AND o.domain_tag=c.domain AND o.submitting_agent=c.author AND o.content_hash=c.content_hash
JOIN memories n ON n.memory_id=r.replacement AND n.status='committed' AND n.domain_tag=c.domain AND n.submitting_agent=r.replacement_author AND n.content_hash=r.replacement_hash
WHERE c.seq IN (
 SELECT seq FROM task_changes WHERE task_id=$1 AND domain=$2
 UNION ALL SELECT seq FROM task_replacements WHERE replacement=$1
) AND c.domain=$2
ORDER BY c.seq DESC LIMIT 100`

func TaskReplacements(ctx context.Context, s MemoryStore, task *memory.MemoryRecord) ([]TaskReplacement, error) {
	var rows interface {
		Next() bool
		Scan(...any) error
		Err() error
	}
	switch db := s.(type) {
	case *SQLiteStore:
		r, err := db.conn.QueryContext(ctx, replacementHistorySQL, task.MemoryID, task.DomainTag)
		if err != nil {
			return nil, err
		}
		defer func() { _ = r.Close() }()
		rows = r
	case *PostgresStore:
		r, err := db.db.Query(ctx, replacementHistorySQL, task.MemoryID, task.DomainTag)
		if err != nil {
			return nil, err
		}
		defer r.Close()
		rows = r
	default:
		return nil, nil
	}
	var result []TaskReplacement
	for rows.Next() {
		var link TaskReplacement
		if err := rows.Scan(&link.Sequence, &link.RecordedAt, &link.Original, &link.Replacement); err != nil {
			return nil, err
		}
		result = append(result, link)
	}
	return result, rows.Err()
}

const insertReplacement = `INSERT INTO task_replacements(seq,replacement,replacement_author,replacement_hash) VALUES ($1,$2,$3,$4) ON CONFLICT(replacement) DO NOTHING`

// Both reviewed cards must still match when the old task is retired. Lock
// in ID order even if two operators submit opposite edits concurrently.
func ReplaceReviewedTask(ctx context.Context, s OffchainStore, old, next *memory.MemoryRecord, review, replacementReview string) (int64, error) {
	if old.MemoryID == next.MemoryID || old.DomainTag != next.DomainTag || bytes.Equal(old.ContentHash, next.ContentHash) || review == "" || replacementReview == "" {
		return 0, ErrTaskReviewChanged
	}
	var seq int64
	err := s.RunInTx(ctx, func(tx OffchainStore) error {
		if db, ok := tx.(*PostgresStore); ok {
			ids := []string{old.MemoryID, next.MemoryID}
			sort.Strings(ids)
			for _, id := range ids {
				if _, err := db.db.Exec(ctx, "SELECT memory_id FROM memories WHERE memory_id=$1 FOR UPDATE", id); err != nil {
					return err
				}
			}
		}
		reader, ok := tx.(TaskOwnershipReader)
		if !ok {
			return errors.New("task ownership unavailable")
		}
		a, err := reader.ReadTaskOwnership(ctx, old)
		if err != nil {
			return err
		}
		b, err := reader.ReadTaskOwnership(ctx, next)
		if err != nil {
			return err
		}
		if a.Status != "planned" || a.OpenTaskReview(old) != review || b.Status != "planned" || b.Assignee != "" || b.PickedUpBy != "" || len(b.Changes) > 0 || b.OpenTaskReview(next) != replacementReview {
			return ErrTaskReviewChanged
		}
		seq, err = DropReviewedTask(ctx, tx, old, review)
		if err != nil {
			return err
		}
		args := []any{seq, next.MemoryID, next.SubmittingAgent, next.ContentHash}
		var count int64
		switch db := tx.(type) {
		case *SQLiteStore:
			result, err := db.conn.ExecContext(ctx, insertReplacement, args...)
			if err != nil {
				return err
			}
			count, err = result.RowsAffected()
			if err != nil {
				return err
			}
		case *PostgresStore:
			result, err := db.db.Exec(ctx, insertReplacement, args...)
			if err != nil {
				return err
			}
			count = result.RowsAffected()
		}
		if count != 1 {
			return ErrTaskReviewChanged
		}
		return nil
	})
	return seq, err
}
