package store

import (
	"context"
	"errors"
)

// InsertMemoryTags adds missing labels on the caller's transaction. Never
// replace the set: another operator may have added unrelated labels.
func InsertMemoryTags(ctx context.Context, tx OffchainStore, id string, tags []string) (bool, error) {
	changed := false
	for _, tag := range tags {
		switch db := tx.(type) {
		case *SQLiteStore:
			if db.db != nil {
				return false, errors.New("adding tags requires a transaction")
			}
			result, err := db.conn.ExecContext(ctx, "INSERT INTO memory_tags (memory_id, tag) VALUES (?, ?) ON CONFLICT(memory_id, tag) DO NOTHING", id, tag)
			if err != nil {
				return false, err
			}
			n, err := result.RowsAffected()
			if err != nil {
				return false, err
			}
			changed = changed || n > 0
		case *PostgresStore:
			if db.pool != nil {
				return false, errors.New("adding tags requires a transaction")
			}
			result, err := db.db.Exec(ctx, "INSERT INTO memory_tags (memory_id, tag) VALUES ($1, $2) ON CONFLICT(memory_id, tag) DO NOTHING", id, tag)
			if err != nil {
				return false, err
			}
			changed = changed || result.RowsAffected() > 0
		default:
			return false, errors.New("store cannot add tags")
		}
	}
	return changed, nil
}
