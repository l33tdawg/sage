package store

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"

	"github.com/l33tdawg/sage/internal/memory"
)

var ErrTaskReviewChanged = errors.New("task changed after review")

func (t *TaskOwnership) OpenTaskReview(task *memory.MemoryRecord) string {
	if t.Status != "planned" && t.Status != "in_progress" {
		return ""
	}
	return t.StatusReview(task)
}

// StatusReview binds the local workflow to a particular committed projection.
// The sequence catches a handoff or reopen that restores the original values.
// This is a concurrency check, never evidence of operator authority.
func (t *TaskOwnership) StatusReview(task *memory.MemoryRecord) string {
	var seq int64
	if len(t.Changes) > 0 {
		seq = t.Changes[0].Sequence
	}
	fields := []string{t.MemoryID, t.Author, t.Domain, t.Status, t.Assignee, t.PickedUpBy}
	return fmt.Sprintf("%x", sha256.Sum256([]byte(fmt.Sprintf("%q:%x:%d", fields, task.ContentHash, seq))))
}

func DropReviewedTask(ctx context.Context, s OffchainStore, task *memory.MemoryRecord, review string) (int64, error) {
	return transitionReviewedTask(ctx, s, task, review, memory.TaskStatusDropped, true)
}

// SetReviewedTaskStatus also accepts terminal and legacy unclassified cards.
// The bulk drop endpoint remains restricted to open work.
func SetReviewedTaskStatus(ctx context.Context, s OffchainStore, task *memory.MemoryRecord, review string, target memory.TaskStatus) (int64, error) {
	return transitionReviewedTask(ctx, s, task, review, target, false)
}

// Read the receipt before releasing the task row so a concurrent reopen
// cannot be misattributed to this update.
func transitionReviewedTask(ctx context.Context, s OffchainStore, task *memory.MemoryRecord, review string, target memory.TaskStatus, openOnly bool) (int64, error) {
	if !memory.IsValidTaskStatus(target) {
		return 0, ErrTaskReviewChanged
	}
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
			expected := before.StatusReview(task)
			if openOnly {
				expected = before.OpenTaskReview(task)
			}
			if review == "" || expected != review || before.Status == string(target) ||
				(target == memory.TaskStatusInProgress && (before.Assignee == "" || before.Status == "done" || before.Status == "dropped")) {
				return ErrTaskReviewChanged
			}
			switch db := locked.(type) {
			case *SQLiteStore:
				return db.updateTaskStatus(ctx, task.MemoryID, target)
			case *PostgresStore:
				return db.updateTaskStatus(ctx, task.MemoryID, target)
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
		if after.Status != string(target) || len(after.Changes) == 0 || after.Changes[0].Operation != "board_status" || after.Changes[0].NextStatus != string(target) {
			return errors.New("missing task status receipt")
		}
		sequence = after.Changes[0].Sequence
		return nil
	})
	return sequence, err
}
