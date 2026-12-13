package store

import (
	"context"
	"regexp"
	"testing"
	"time"

	"github.com/l33tdawg/sage/internal/memory"
	"github.com/pashagolub/pgxmock/v6"
	"github.com/stretchr/testify/require"
)

func TestTaskOwnershipBindsProjectionAndLimitsNotices(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t)
	insertOpenTask(t, s, "bounded", "codex")
	insertActiveTestAgent(t, s, "agent-a", "codex")
	insertActiveTestAgent(t, s, "agent-b", "codex")
	task, err := s.GetMemory(ctx, "bounded")
	require.NoError(t, err)
	for i := 0; i < 101; i++ {
		_, err = s.AssignTaskAndNotify(ctx, task.MemoryID, []string{"agent-a", "agent-b"}[i%2])
		require.NoError(t, err)
	}
	snapshot, err := s.ReadTaskOwnership(ctx, task)
	require.NoError(t, err)
	require.True(t, snapshot.Truncated)
	require.True(t, snapshot.ChangesTruncated)
	require.Len(t, snapshot.Changes, 100)
	require.EqualValues(t, 101, snapshot.Changes[0].Version)
	require.Equal(t, "agent-b", snapshot.Changes[0].PriorAssignee)
	require.Equal(t, "agent-a", snapshot.Changes[0].NextAssignee)
	require.Len(t, snapshot.Notices, 100)
	require.Equal(t, int64(101), snapshot.Notices[0].Version)
	require.Equal(t, int64(2), snapshot.Notices[99].Version)
	page := TaskHistoryPage{BeforeChange: snapshot.Changes[99].Sequence, BeforeNotice: snapshot.Notices[99].Version}
	// An assignment arriving during inspection must not move the old boundary.
	_, err = s.AssignTaskAndNotify(ctx, task.MemoryID, "agent-b")
	require.NoError(t, err)
	older, err := s.ReadTaskOwnershipPage(ctx, task, page)
	require.NoError(t, err)
	require.Equal(t, "agent-b", older.Assignee)
	require.Len(t, older.Changes, 1)
	require.EqualValues(t, 1, older.Changes[0].Version)
	require.Len(t, older.Notices, 1)
	require.EqualValues(t, 1, older.Notices[0].Version)
	require.False(t, older.ChangesTruncated || older.Truncated)
	stale := *task
	stale.ContentHash = []byte("different")
	_, err = s.ReadTaskOwnership(ctx, &stale)
	require.ErrorIs(t, err, ErrMemoryNotFound)
	require.NoError(t, s.UpdateStatus(ctx, task.MemoryID, memory.StatusDeprecated, time.Now()))
	_, err = s.ReadTaskOwnership(ctx, task)
	require.ErrorIs(t, err, ErrMemoryNotFound)
}

func TestPostgresTaskOwnershipTimestampDecoding(t *testing.T) {
	mock, err := pgxmock.NewPool()
	require.NoError(t, err)
	t.Cleanup(mock.Close)
	s := &PostgresStore{db: mock}
	task := &memory.MemoryRecord{MemoryID: "task-id", DomainTag: "work", SubmittingAgent: "author", ContentHash: []byte("hash")}
	created := time.Date(2026, 12, 1, 2, 3, 4, 0, time.UTC)
	ack := created.Add(time.Hour)
	rows := pgxmock.NewRows([]string{"task_status", "assignee", "picked_by", "picked_at", "updated", "version", "agent", "created", "read", "seq", "recorded", "operation", "actor", "before", "after", "prior_owner", "next_owner", "prior_pickup", "next_pickup"}).
		AddRow("in_progress", "agent", "", nil, created, int64(1), "agent", created, ack, int64(0), "", "", "", "", "", "", "", "", "")
	mock.ExpectQuery(regexp.QuoteMeta(taskOwnershipSQL)).WithArgs(task.MemoryID, task.DomainTag, task.SubmittingAgent, task.ContentHash, historyCeiling(0), historyCeiling(0)).WillReturnRows(rows).RowsWillBeClosed()
	result, err := s.ReadTaskOwnership(context.Background(), task)
	require.NoError(t, err)
	require.Nil(t, result.PickedUpAt)
	require.Equal(t, &created, result.UpdatedAt)
	require.Len(t, result.Notices, 1)
	require.Equal(t, &ack, result.Notices[0].AcknowledgedAt)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestTaskChangesPreserveCloserAcrossHandoff(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t)
	insertOpenTask(t, s, "audit", "codex")
	for _, id := range []string{"A", "B"} {
		insertActiveTestAgent(t, s, id, "codex")
	}
	task, err := s.GetMemory(ctx, "audit")
	require.NoError(t, err)
	assign := func(agent string) { _, err := s.AssignTaskAndNotify(ctx, "audit", agent); require.NoError(t, err) }
	assign("A")
	assign("A")
	for i := 0; i < 2; i++ {
		ok, err := s.ClaimTask(ctx, "audit", "A")
		require.NoError(t, err)
		require.True(t, ok)
	}
	ok, err := s.CompleteTaskAsAgent(ctx, "audit", "B", memory.TaskStatusDone)
	require.NoError(t, err)
	require.False(t, ok)
	ok, err = s.CompleteTaskAsAgent(ctx, "audit", "A", memory.TaskStatusDone)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, s.UpdateTaskStatus(ctx, "audit", memory.TaskStatusPlanned))
	assign("B")
	snapshot, err := s.ReadTaskOwnership(ctx, task)
	require.NoError(t, err)
	require.Equal(t, "B", snapshot.Assignee)
	changes := snapshot.Changes
	require.Len(t, changes, 5)
	require.Equal(t, "B", changes[0].NextAssignee)
	require.Equal(t, "board_status", changes[1].Operation)
	require.Empty(t, changes[1].Actor)
	require.Equal(t, "done", changes[1].PriorStatus)
	require.Equal(t, "planned", changes[1].NextStatus)
	require.Equal(t, "A", changes[1].PriorAssignee)
	require.Empty(t, changes[1].NextAssignee)
	require.Equal(t, "agent_status", changes[2].Operation)
	require.Equal(t, "done", changes[2].NextStatus)
	require.Equal(t, "A", changes[2].Actor)
	require.Equal(t, "pickup", changes[3].Operation)
	require.Equal(t, "A", changes[3].NextPickup)
	require.Equal(t, "assignment", changes[4].Operation)
	for i, c := range changes {
		_, err := time.Parse(time.RFC3339Nano, c.RecordedAt)
		require.NoError(t, err)
		if i > 0 {
			require.Greater(t, changes[i-1].Sequence, c.Sequence)
		}
	}
}

func TestTaskChangeFailureRollsBackAssignment(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t)
	insertOpenTask(t, s, "atomic", "codex")
	insertActiveTestAgent(t, s, "A", "codex")
	_, err := s.writeExecContext(ctx, `CREATE TRIGGER reject_task_change BEFORE INSERT ON task_changes BEGIN SELECT RAISE(ABORT, 'injected failure'); END`)
	require.NoError(t, err)
	_, err = s.AssignTaskAndNotify(ctx, "atomic", "A")
	require.ErrorContains(t, err, "record task change")
	task, err := s.GetMemory(ctx, "atomic")
	require.NoError(t, err)
	snapshot, err := s.ReadTaskOwnership(ctx, task)
	require.NoError(t, err)
	require.Empty(t, snapshot.Assignee)
	require.Empty(t, snapshot.Notices)
	require.Empty(t, snapshot.Changes)
	require.Equal(t, "planned", snapshot.Status)
}
