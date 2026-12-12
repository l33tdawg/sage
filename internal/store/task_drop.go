package store

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"

	"github.com/l33tdawg/sage/internal/memory"
)

var ErrTaskReviewChanged = errors.New("task changed after review")

// OpenTaskReview binds the local workflow to a particular committed projection.
// The sequence catches a handoff or reopen that restores the original values.
// This is a concurrency check, never evidence of operator authority.
func (t *TaskOwnership) OpenTaskReview(task *memory.MemoryRecord) string {
	if t.Status != "planned" && t.Status != "in_progress" {
		return ""
	}
	var seq int64
	if len(t.Changes) > 0 {
		seq = t.Changes[0].Sequence
	}
	fields := []string{t.MemoryID, t.Author, t.Domain, t.Status, t.Assignee, t.PickedUpBy}
	return fmt.Sprintf("%x", sha256.Sum256([]byte(fmt.Sprintf("%q:%x:%d", fields, task.ContentHash, seq))))
}

// Reuse the ordinary board transition and its audit entry. Read the receipt
// before releasing the task row so a concurrent reopen cannot be misattributed.
func DropReviewedTask(ctx context.Context, s OffchainStore, task *memory.MemoryRecord, review string) (int64, error) {
	var sequence int64
	err := s.RunInTx(ctx, func(tx OffchainStore) error {
		reader, ok := tx.(TaskOwnershipReader)
		if !ok {
			return errors.New("task ownership unavailable")
		}
		err := changeTask(ctx, tx, task.MemoryID, "board_status", "", func(locked OffchainStore) error {
			before, err := reader.ReadTaskOwnership(ctx, task)
			if err != nil {
				return err
			}
			if review == "" || before.OpenTaskReview(task) != review {
				return ErrTaskReviewChanged
			}
			switch db := locked.(type) {
			case *SQLiteStore:
				return db.updateTaskStatus(ctx, task.MemoryID, memory.TaskStatusDropped)
			case *PostgresStore:
				return db.updateTaskStatus(ctx, task.MemoryID, memory.TaskStatusDropped)
			default:
				return errors.New("unsupported task store")
			}
		})
		if err != nil {
			return err
		}
		after, err := reader.ReadTaskOwnership(ctx, task)
		if err != nil {
			return err
		}
		if after.Status != "dropped" || len(after.Changes) == 0 || after.Changes[0].Operation != "board_status" || after.Changes[0].NextStatus != "dropped" {
			return errors.New("missing drop receipt")
		}
		sequence = after.Changes[0].Sequence
		return nil
	})
	return sequence, err
}
