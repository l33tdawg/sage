package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// Local board receipts, not consensus transactions. Never backfill an actor
// from assignee or notification metadata. No task text is copied here.
const changeColumns = `
 domain TEXT NOT NULL, author TEXT NOT NULL, content_hash BYTEA NOT NULL,
 recorded_at TEXT NOT NULL, operation TEXT NOT NULL, actor TEXT NOT NULL,
 prior_status TEXT NOT NULL, next_status TEXT NOT NULL,
 prior_assignee TEXT NOT NULL, next_assignee TEXT NOT NULL,
 prior_pickup TEXT NOT NULL, next_pickup TEXT NOT NULL,
 assignment_version BIGINT NOT NULL)`

const sqliteTaskChanges = `CREATE TABLE IF NOT EXISTS task_changes (
 seq INTEGER PRIMARY KEY AUTOINCREMENT, task_id TEXT NOT NULL REFERENCES memories(memory_id) ON DELETE CASCADE,` + changeColumns
const postgresTaskChanges = `CREATE TABLE IF NOT EXISTS task_changes (
 seq BIGSERIAL PRIMARY KEY, task_id UUID NOT NULL REFERENCES memories(memory_id) ON DELETE CASCADE,` + changeColumns
const taskChangesIndex = `CREATE INDEX IF NOT EXISTS task_changes_lookup
 ON task_changes(task_id, domain, author, content_hash, seq DESC)`

const priorTaskSQL = `SELECT COALESCE(task_status,''), COALESCE(assignee,''), COALESCE(task_picked_up_by,'')
 FROM memories WHERE memory_id=$1 AND memory_type='task'`

// Include the post-update generation for correlation with assignment notices.
// A retry or notice backfill alone does not constitute a new handoff.
const insertChangeSQL = `INSERT INTO task_changes
 (task_id,domain,author,content_hash,recorded_at,operation,actor,
 prior_status,next_status,prior_assignee,next_assignee,prior_pickup,next_pickup,assignment_version)
 SELECT memory_id,domain_tag,submitting_agent,content_hash,$1,$2,$3,
 $4,COALESCE(task_status,''),$5,COALESCE(assignee,''),$6,COALESCE(task_picked_up_by,''),task_assignment_version
 FROM memories WHERE memory_id=$7 AND memory_type='task' AND
 (COALESCE(task_status,'')<>$4 OR COALESCE(assignee,'')<>$5 OR COALESCE(task_picked_up_by,'')<>$6)`

// Serialize the before image with the existing conditional update. SQLite
// serializes writers in RunInTx; PostgreSQL locks only the target task.
func changeTask(ctx context.Context, s OffchainStore, id, operation, actor string, mutate func(OffchainStore) error) error {
	return s.RunInTx(ctx, func(tx OffchainStore) error {
		var status, owner, pickup string
		var err error
		switch db := tx.(type) {
		case *SQLiteStore:
			err = db.conn.QueryRowContext(ctx, priorTaskSQL, id).Scan(&status, &owner, &pickup)
		case *PostgresStore:
			err = db.db.QueryRow(ctx, priorTaskSQL+" FOR UPDATE", id).Scan(&status, &owner, &pickup)
		default:
			return errors.New("unsupported task store")
		}
		if errors.Is(err, sql.ErrNoRows) || errors.Is(err, pgx.ErrNoRows) {
			return ErrMemoryNotFound
		}
		if err != nil {
			return fmt.Errorf("read prior task state: %w", err)
		}
		if err = mutate(tx); err != nil {
			return err
		}
		args := []any{time.Now().UTC().Format(time.RFC3339Nano), operation, actor, status, owner, pickup, id}
		switch db := tx.(type) {
		case *SQLiteStore:
			_, err = db.conn.ExecContext(ctx, insertChangeSQL, args...)
		case *PostgresStore:
			_, err = db.db.Exec(ctx, insertChangeSQL, args...)
		}
		if err != nil {
			return fmt.Errorf("record task change: %w", err)
		}
		return nil
	})
}
