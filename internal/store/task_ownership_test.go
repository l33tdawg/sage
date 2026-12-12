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
	require.Len(t, snapshot.Notices, 100)
	require.Equal(t, int64(101), snapshot.Notices[0].Version)
	require.Equal(t, int64(2), snapshot.Notices[99].Version)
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
	rows := pgxmock.NewRows([]string{"task_status", "assignee", "picked_by", "picked_at", "updated", "version", "agent", "created", "read"}).
		AddRow("in_progress", "agent", "", nil, created, int64(1), "agent", created, ack)
	mock.ExpectQuery(regexp.QuoteMeta(taskOwnershipSQL)).WithArgs(task.MemoryID, task.DomainTag, task.SubmittingAgent, task.ContentHash).WillReturnRows(rows).RowsWillBeClosed()
	result, err := s.ReadTaskOwnership(context.Background(), task)
	require.NoError(t, err)
	require.Nil(t, result.PickedUpAt)
	require.Equal(t, &created, result.UpdatedAt)
	require.Len(t, result.Notices, 1)
	require.Equal(t, &ack, result.Notices[0].AcknowledgedAt)
	require.NoError(t, mock.ExpectationsWereMet())
}
