package store

import (
	"context"
	"errors"

	"github.com/l33tdawg/sage/internal/memory"
)

// AssignReviewedTask checks the exact board state under the same lock used to
// journal the transition. Return only a generation with its expected evidence.
func AssignReviewedTask(ctx context.Context, s OffchainStore, task *memory.MemoryRecord, review, assignee string) (*TaskAssignmentResult, int64, error) {
	var result *TaskAssignmentResult
	var sequence int64
	err := s.RunInTx(ctx, func(tx OffchainStore) error {
		reader, ok := tx.(TaskOwnershipReader)
		if !ok {
			return errors.New("task ownership unavailable")
		}
		var expected string
		err := changeTask(ctx, tx, task.MemoryID, "assignment", "", func(locked OffchainStore) error {
			before, err := reader.ReadTaskOwnership(ctx, task)
			if err != nil {
				return err
			}
			if review == "" || before.OpenTaskReview(task) != review || before.Assignee == assignee {
				return ErrTaskReviewChanged
			}
			expected = before.Status
			if assignee != "" {
				expected = "in_progress"
			}
			switch db := locked.(type) {
			case *SQLiteStore:
				result, err = db.assignTaskAndNotify(ctx, task.MemoryID, assignee)
			case *PostgresStore:
				result, err = db.assignTaskAndNotify(ctx, task.MemoryID, assignee)
			default:
				return errors.New("unsupported task store")
			}
			return err
		})
		if err != nil {
			return err
		}
		after, err := reader.ReadTaskOwnership(ctx, task)
		if err != nil {
			return err
		}
		if result == nil || !result.Changed || result.NotificationCreated != (assignee != "") || result.TaskStatus != expected || after.Status != expected || after.Assignee != assignee || after.PickedUpBy != "" || len(after.Changes) == 0 {
			return errors.New("missing assignment receipt")
		}
		c := after.Changes[0]
		if c.Operation != "assignment" || c.Version != result.AssignmentVersion || c.NextAssignee != assignee || c.NextStatus != expected || c.NextPickup != "" {
			return errors.New("incorrect assignment receipt")
		}
		if assignee != "" && (len(after.Notices) == 0 || after.Notices[0].Agent != assignee || after.Notices[0].Version != c.Version) {
			return errors.New("missing assignment notice")
		}
		sequence = c.Sequence
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	return result, sequence, nil
}
