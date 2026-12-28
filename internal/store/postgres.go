package store

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgvector/pgvector-go"

	"github.com/l33tdawg/sage/internal/memory"
	"github.com/l33tdawg/sage/internal/vault"
)

// pgxDB is satisfied by both *pgxpool.Pool and pgx.Tx, allowing
// PostgresStore methods to work inside or outside a transaction.
type pgxDB interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	SendBatch(ctx context.Context, b *pgx.Batch) pgx.BatchResults
}

// PostgresStore implements MemoryStore and ValidatorScoreStore using PostgreSQL.
type PostgresStore struct {
	db   pgxDB         // either pool or tx
	pool *pgxpool.Pool // nil for tx-scoped stores
}

// NewPostgresStore creates a new PostgreSQL store.
func NewPostgresStore(ctx context.Context, connString string) (*PostgresStore, error) {
	config, err := pgxpool.ParseConfig(connString)
	if err != nil {
		return nil, fmt.Errorf("parse postgres config: %w", err)
	}

	config.MaxConns = 20
	config.MinConns = 2

	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("create postgres pool: %w", err)
	}

	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}

	s := &PostgresStore{db: pool, pool: pool}

	// Self-heal the agents schema. init.sql only runs on first DB init
	// (docker-entrypoint-initdb.d), so pre-v8 deployments carry the legacy
	// 5-column skeleton that lacks the access-control columns the offchain
	// flush writes. Mirror SQLite's ALTER-on-boot migration (sqlite.go) so an
	// agent_register tx can't panic Commit with a missing-column error.
	if err := s.ensureAgentSchema(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ensure agent schema: %w", err)
	}

	// Same rationale as the agents mirror: the governance_proposals /
	// governance_votes tables are written by the abci flush, so a deployment
	// whose init.sql predates them must self-heal on boot.
	if err := s.ensureGovSchema(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ensure governance schema: %w", err)
	}

	// Same rationale: the memories.task_status column postdates the earliest
	// Postgres-quorum deployments, and v11.2 recall (GetMemory / QuerySimilar)
	// now SELECTs COALESCE(task_status, '') — which is a plan-time undefined_column
	// error, not a maskable NULL, on a legacy schema. Self-heal so those
	// deployments don't 500 every read after upgrade (also heals the pre-existing
	// UpdateTaskStatus / GetOpenTasks breakage on the same DBs).
	if err := s.ensureMemoriesSchema(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ensure memories schema: %w", err)
	}

	// The off-chain projection commits before Badger's consensus transaction.
	// Persist an exactly-once block receipt in that same SQL transaction so a
	// crash in between cannot duplicate append-only mirror rows on replay.
	if err := s.ensureProjectionSchema(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ensure projection schema: %w", err)
	}
	if err := ensurePostgresMemoryTaintMirrorSchema(ctx, s); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ensure memory taint mirror schema: %w", err)
	}

	return s, nil
}

// agentSchemaLockKey is an arbitrary stable 64-bit key for the advisory lock
// that serializes concurrent agents-table migrations across quorum nodes.
const agentSchemaLockKey int64 = 0x5341_4745_4147_4E54 // "SAGEAGNT"

// ensureAgentSchema brings the agents table up to the v8 access-control shape.
// Idempotent: a no-op against a schema already created by the current init.sql,
// and an in-place migration for the legacy (agent_id, display_name,
// organization, domains, registered_at) skeleton. Must stay in sync with the
// agents table in deploy/init.sql and the columns CreateAgent/UpdateAgent write.
//
// The whole migration runs inside one transaction holding a transaction-scoped
// advisory lock, so that when N quorum nodes cold-boot against a shared,
// not-yet-migrated database, only one performs the DDL and the rest block then
// observe no-ops — avoiding a lost CREATE/ALTER race that would fail a node's
// boot. The lock releases automatically on commit. On an already-current schema
// every statement is a no-op and the lock is uncontended. RunInTx runs inline
// when the store is already tx-scoped (pool == nil).
func (s *PostgresStore) ensureAgentSchema(ctx context.Context) error {
	return s.RunInTx(ctx, func(tx OffchainStore) error {
		ps := tx.(*PostgresStore)

		if _, err := ps.db.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, agentSchemaLockKey); err != nil {
			return fmt.Errorf("acquire agents schema lock: %w", err)
		}

		if _, err := ps.db.Exec(ctx, `
			CREATE TABLE IF NOT EXISTS agents (
				agent_id         TEXT        PRIMARY KEY,
				name             TEXT        NOT NULL DEFAULT '',
				registered_name  TEXT        NOT NULL DEFAULT '',
				role             TEXT        NOT NULL DEFAULT 'member',
				avatar           TEXT        NOT NULL DEFAULT '',
				boot_bio         TEXT        NOT NULL DEFAULT '',
				validator_pubkey TEXT        NOT NULL DEFAULT '',
				node_id          TEXT        NOT NULL DEFAULT '',
				p2p_address      TEXT        NOT NULL DEFAULT '',
				status           TEXT        NOT NULL DEFAULT 'pending',
				clearance        INTEGER     NOT NULL DEFAULT 1,
				org_id           TEXT        NOT NULL DEFAULT '',
				dept_id          TEXT        NOT NULL DEFAULT '',
				domain_access    TEXT        NOT NULL DEFAULT '',
				bundle_path      TEXT        NOT NULL DEFAULT '',
				on_chain_height  BIGINT      NOT NULL DEFAULT 0,
				visible_agents   TEXT        NOT NULL DEFAULT '',
				capabilities     BIGINT      NOT NULL DEFAULT 0,
				provider         TEXT        NOT NULL DEFAULT '',
				claim_token      TEXT        NOT NULL DEFAULT '',
				claim_expires_at TIMESTAMPTZ,
				first_seen       TIMESTAMPTZ,
				last_seen        TIMESTAMPTZ,
				created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
				removed_at       TIMESTAMPTZ
			)`); err != nil {
			return fmt.Errorf("create agents table: %w", err)
		}

		// ADD COLUMN IF NOT EXISTS upgrades the legacy skeleton in place; each is
		// a no-op on a fresh table. The trailing CREATE INDEX statements mirror
		// deploy/init.sql so a migrated legacy DB gets the same indexes a fresh
		// install does. Listed in struct order for auditability.
		stmts := []string{
			`ALTER TABLE agents ADD COLUMN IF NOT EXISTS name             TEXT        NOT NULL DEFAULT ''`,
			`ALTER TABLE agents ADD COLUMN IF NOT EXISTS registered_name  TEXT        NOT NULL DEFAULT ''`,
			`ALTER TABLE agents ADD COLUMN IF NOT EXISTS role             TEXT        NOT NULL DEFAULT 'member'`,
			`ALTER TABLE agents ADD COLUMN IF NOT EXISTS avatar           TEXT        NOT NULL DEFAULT ''`,
			`ALTER TABLE agents ADD COLUMN IF NOT EXISTS boot_bio         TEXT        NOT NULL DEFAULT ''`,
			`ALTER TABLE agents ADD COLUMN IF NOT EXISTS validator_pubkey TEXT        NOT NULL DEFAULT ''`,
			`ALTER TABLE agents ADD COLUMN IF NOT EXISTS node_id          TEXT        NOT NULL DEFAULT ''`,
			`ALTER TABLE agents ADD COLUMN IF NOT EXISTS p2p_address      TEXT        NOT NULL DEFAULT ''`,
			`ALTER TABLE agents ADD COLUMN IF NOT EXISTS status           TEXT        NOT NULL DEFAULT 'pending'`,
			`ALTER TABLE agents ADD COLUMN IF NOT EXISTS clearance        INTEGER     NOT NULL DEFAULT 1`,
			`ALTER TABLE agents ADD COLUMN IF NOT EXISTS org_id           TEXT        NOT NULL DEFAULT ''`,
			`ALTER TABLE agents ADD COLUMN IF NOT EXISTS dept_id          TEXT        NOT NULL DEFAULT ''`,
			`ALTER TABLE agents ADD COLUMN IF NOT EXISTS domain_access    TEXT        NOT NULL DEFAULT ''`,
			`ALTER TABLE agents ADD COLUMN IF NOT EXISTS bundle_path      TEXT        NOT NULL DEFAULT ''`,
			`ALTER TABLE agents ADD COLUMN IF NOT EXISTS on_chain_height  BIGINT      NOT NULL DEFAULT 0`,
			`ALTER TABLE agents ADD COLUMN IF NOT EXISTS visible_agents   TEXT        NOT NULL DEFAULT ''`,
			`ALTER TABLE agents ADD COLUMN IF NOT EXISTS capabilities     BIGINT      NOT NULL DEFAULT 0`,
			`ALTER TABLE agents ADD COLUMN IF NOT EXISTS provider         TEXT        NOT NULL DEFAULT ''`,
			`ALTER TABLE agents ADD COLUMN IF NOT EXISTS claim_token      TEXT        NOT NULL DEFAULT ''`,
			`ALTER TABLE agents ADD COLUMN IF NOT EXISTS claim_expires_at TIMESTAMPTZ`,
			`ALTER TABLE agents ADD COLUMN IF NOT EXISTS first_seen       TIMESTAMPTZ`,
			`ALTER TABLE agents ADD COLUMN IF NOT EXISTS last_seen        TIMESTAMPTZ`,
			`ALTER TABLE agents ADD COLUMN IF NOT EXISTS created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()`,
			`ALTER TABLE agents ADD COLUMN IF NOT EXISTS removed_at       TIMESTAMPTZ`,
			`CREATE INDEX IF NOT EXISTS idx_agents_name ON agents (name) WHERE status != 'removed'`,
			`CREATE INDEX IF NOT EXISTS idx_agents_org ON agents (org_id) WHERE org_id != ''`,
			`CREATE INDEX IF NOT EXISTS idx_agents_claim_token ON agents (claim_token) WHERE claim_token != ''`,
		}
		for _, stmt := range stmts {
			if _, err := ps.db.Exec(ctx, stmt); err != nil {
				return fmt.Errorf("migrate agents schema: %w", err)
			}
		}
		return nil
	})
}

// govSchemaLockKey serializes concurrent governance-table migrations across
// quorum nodes (distinct from agentSchemaLockKey).
const govSchemaLockKey int64 = 0x5341_4745_474F_56FF // "SAGEGOV"

// ensureGovSchema creates the governance mirror tables if absent. Idempotent and
// serialized via a transaction-scoped advisory lock, mirroring ensureAgentSchema.
// Must stay in sync with the governance tables in deploy/init.sql.
func (s *PostgresStore) ensureGovSchema(ctx context.Context) error {
	return s.RunInTx(ctx, func(tx OffchainStore) error {
		ps := tx.(*PostgresStore)
		if _, err := ps.db.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, govSchemaLockKey); err != nil {
			return fmt.Errorf("acquire governance schema lock: %w", err)
		}
		stmts := []string{
			`CREATE TABLE IF NOT EXISTS governance_proposals (
				proposal_id     TEXT        PRIMARY KEY,
				operation       TEXT        NOT NULL,
				target_agent_id TEXT        NOT NULL,
				target_pubkey   TEXT        NOT NULL DEFAULT '',
				target_power    BIGINT      NOT NULL DEFAULT 0,
				proposer_id     TEXT        NOT NULL,
				status          TEXT        NOT NULL DEFAULT 'voting',
				created_height  BIGINT      NOT NULL,
				expiry_height   BIGINT      NOT NULL,
				executed_height BIGINT,
				reason          TEXT        NOT NULL DEFAULT '',
				created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
			)`,
			`CREATE INDEX IF NOT EXISTS idx_gov_proposals_status ON governance_proposals (status, created_height DESC)`,
			`CREATE TABLE IF NOT EXISTS governance_votes (
				proposal_id  TEXT   NOT NULL,
				validator_id TEXT   NOT NULL,
				decision     TEXT   NOT NULL,
				height       BIGINT NOT NULL,
				PRIMARY KEY (proposal_id, validator_id)
			)`,
		}
		for _, stmt := range stmts {
			if _, err := ps.db.Exec(ctx, stmt); err != nil {
				return fmt.Errorf("create governance schema: %w", err)
			}
		}
		return nil
	})
}

// projectionSchemaLockKey serializes the projection-receipt migration across
// quorum nodes sharing one PostgreSQL deployment.
const projectionSchemaLockKey int64 = 0x5341_4745_5052_4A54 // "SAGEPRJT"

// postgresProjectionSchema is deliberately ordered. Each update trigger is
// dropped and recreated inside the advisory-locked migration transaction so a
// development or older release that installed a broad AFTER UPDATE trigger is
// narrowed atomically before this process starts serving requests.
var postgresProjectionSchema = []string{
	`CREATE TABLE IF NOT EXISTS abci_projection_batches (
		block_height BIGINT PRIMARY KEY,
		app_hash     BYTEA NOT NULL CHECK (octet_length(app_hash) = 32),
		created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
	)`,
	`CREATE TABLE IF NOT EXISTS memory_evidence_projection_incomplete (
		memory_id UUID PRIMARY KEY REFERENCES memories(memory_id) ON DELETE CASCADE
	)`,
	`CREATE TABLE IF NOT EXISTS memory_projection_revision (
		singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
		revision  BIGINT NOT NULL DEFAULT 0 CHECK (revision >= 0)
	)`,
	`INSERT INTO memory_projection_revision(singleton, revision)
	 VALUES (TRUE, 0) ON CONFLICT (singleton) DO NOTHING`,
	`CREATE OR REPLACE FUNCTION sage_bump_memory_projection_revision()
	 RETURNS TRIGGER
	 LANGUAGE plpgsql
	 AS $$
	 BEGIN
	   UPDATE memory_projection_revision
	   SET revision = revision + 1
	   WHERE singleton = TRUE;
	   RETURN NULL;
	 END
	 $$`,
	`DROP TRIGGER IF EXISTS memories_projection_revision_insert_v1 ON memories`,
	`CREATE TRIGGER memories_projection_revision_insert_v1
	 AFTER INSERT ON memories FOR EACH STATEMENT
	 EXECUTE FUNCTION sage_bump_memory_projection_revision()`,
	`DROP TRIGGER IF EXISTS memories_projection_revision_update_v1 ON memories`,
	`CREATE TRIGGER memories_projection_revision_update_v1
	 AFTER UPDATE OF memory_id, submitting_agent, content, content_hash,
	   domain_tag, status, created_at ON memories
	 FOR EACH STATEMENT
	 EXECUTE FUNCTION sage_bump_memory_projection_revision()`,
	`DROP TRIGGER IF EXISTS memories_projection_revision_delete_v1 ON memories`,
	`CREATE TRIGGER memories_projection_revision_delete_v1
	 AFTER DELETE ON memories FOR EACH STATEMENT
	 EXECUTE FUNCTION sage_bump_memory_projection_revision()`,
	`CREATE TABLE IF NOT EXISTS memory_space_revision (
		singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
		revision  BIGINT NOT NULL DEFAULT 0 CHECK (revision >= 0)
	)`,
	`INSERT INTO memory_space_revision(singleton, revision)
	 VALUES (TRUE, 0) ON CONFLICT (singleton) DO NOTHING`,
	`CREATE OR REPLACE FUNCTION sage_bump_memory_space_revision()
	 RETURNS TRIGGER
	 LANGUAGE plpgsql
	 AS $$
	 BEGIN
	   UPDATE memory_space_revision SET revision = revision + 1 WHERE singleton = TRUE;
	   RETURN NULL;
	 END
	 $$`,
	`DROP TRIGGER IF EXISTS memories_space_revision_update_v1 ON memories`,
	`CREATE TRIGGER memories_space_revision_update_v1
	 AFTER UPDATE OF embedding, embedding_provider ON memories
	 FOR EACH STATEMENT EXECUTE FUNCTION sage_bump_memory_space_revision()`,
	`CREATE TABLE IF NOT EXISTS graph_projection_revision (
		singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
		revision  BIGINT NOT NULL DEFAULT 0 CHECK (revision >= 0)
	)`,
	`INSERT INTO graph_projection_revision(singleton, revision)
	 VALUES (TRUE, 0) ON CONFLICT (singleton) DO NOTHING`,
	`CREATE OR REPLACE FUNCTION sage_bump_graph_projection_revision()
	 RETURNS TRIGGER
	 LANGUAGE plpgsql
	 AS $$
	 BEGIN
	   UPDATE graph_projection_revision
	   SET revision = revision + 1
	   WHERE singleton = TRUE;
	   RETURN NULL;
	 END
	 $$`,
	`DROP TRIGGER IF EXISTS memories_graph_revision_update_v1 ON memories`,
	`CREATE TRIGGER memories_graph_revision_update_v1
	 AFTER UPDATE OF memory_type, confidence_score, parent_hash ON memories
	 FOR EACH STATEMENT
	 EXECUTE FUNCTION sage_bump_graph_projection_revision()`,
	`DROP TRIGGER IF EXISTS memory_tags_graph_revision_insert_v1 ON memory_tags`,
	`CREATE TRIGGER memory_tags_graph_revision_insert_v1
	 AFTER INSERT ON memory_tags FOR EACH STATEMENT
	 EXECUTE FUNCTION sage_bump_graph_projection_revision()`,
	`DROP TRIGGER IF EXISTS memory_tags_graph_revision_update_v1 ON memory_tags`,
	`CREATE TRIGGER memory_tags_graph_revision_update_v1
	 AFTER UPDATE ON memory_tags FOR EACH STATEMENT
	 EXECUTE FUNCTION sage_bump_graph_projection_revision()`,
	`DROP TRIGGER IF EXISTS memory_tags_graph_revision_delete_v1 ON memory_tags`,
	`CREATE TRIGGER memory_tags_graph_revision_delete_v1
	 AFTER DELETE ON memory_tags FOR EACH STATEMENT
	 EXECUTE FUNCTION sage_bump_graph_projection_revision()`,
	`DROP TRIGGER IF EXISTS corroborations_graph_revision_insert_v1 ON corroborations`,
	`CREATE TRIGGER corroborations_graph_revision_insert_v1
	 AFTER INSERT ON corroborations FOR EACH STATEMENT
	 EXECUTE FUNCTION sage_bump_graph_projection_revision()`,
	`DROP TRIGGER IF EXISTS corroborations_graph_revision_update_v1 ON corroborations`,
	`CREATE TRIGGER corroborations_graph_revision_update_v1
	 AFTER UPDATE ON corroborations FOR EACH STATEMENT
	 EXECUTE FUNCTION sage_bump_graph_projection_revision()`,
	`DROP TRIGGER IF EXISTS corroborations_graph_revision_delete_v1 ON corroborations`,
	`CREATE TRIGGER corroborations_graph_revision_delete_v1
	 AFTER DELETE ON corroborations FOR EACH STATEMENT
	 EXECUTE FUNCTION sage_bump_graph_projection_revision()`,
	`DROP TRIGGER IF EXISTS memory_links_graph_revision_insert_v1 ON memory_links`,
	`CREATE TRIGGER memory_links_graph_revision_insert_v1
	 AFTER INSERT ON memory_links FOR EACH STATEMENT
	 EXECUTE FUNCTION sage_bump_graph_projection_revision()`,
	`DROP TRIGGER IF EXISTS memory_links_graph_revision_update_v1 ON memory_links`,
	`CREATE TRIGGER memory_links_graph_revision_update_v1
	 AFTER UPDATE ON memory_links FOR EACH STATEMENT
	 EXECUTE FUNCTION sage_bump_graph_projection_revision()`,
	`DROP TRIGGER IF EXISTS memory_links_graph_revision_delete_v1 ON memory_links`,
	`CREATE TRIGGER memory_links_graph_revision_delete_v1
	 AFTER DELETE ON memory_links FOR EACH STATEMENT
	 EXECUTE FUNCTION sage_bump_graph_projection_revision()`,
}

func (s *PostgresStore) ensureProjectionSchema(ctx context.Context) error {
	return s.RunInTx(ctx, func(tx OffchainStore) error {
		ps := tx.(*PostgresStore)
		if _, err := ps.db.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, projectionSchemaLockKey); err != nil {
			return fmt.Errorf("acquire projection schema lock: %w", err)
		}
		for _, statement := range postgresProjectionSchema {
			if _, err := ps.db.Exec(ctx, statement); err != nil {
				return fmt.Errorf("install projection metadata schema: %w", err)
			}
		}
		return nil
	})
}

// MemoryProjectionRevision returns the transactionally maintained generation
// for the PostgreSQL memory projection. Statement-level triggers make bulk
// updates one invalidation rather than one revision increment per row.
func (s *PostgresStore) MemoryProjectionRevision(ctx context.Context) (uint64, error) {
	var revision int64
	if err := s.db.QueryRow(ctx,
		`SELECT revision FROM memory_projection_revision WHERE singleton = TRUE`,
	).Scan(&revision); err != nil {
		return 0, fmt.Errorf("read memory projection revision: %w", err)
	}
	if revision < 0 {
		return 0, errors.New("memory projection revision is negative")
	}
	return uint64(revision), nil
}

// MemorySpaceRevision tracks vector/provider mutations separately from the
// canonical serving projection revision.
func (s *PostgresStore) MemorySpaceRevision(ctx context.Context) (uint64, error) {
	var revision int64
	if err := s.db.QueryRow(ctx,
		`SELECT revision FROM memory_space_revision WHERE singleton = TRUE`,
	).Scan(&revision); err != nil {
		return 0, fmt.Errorf("read memory space revision: %w", err)
	}
	if revision < 0 {
		return 0, errors.New("memory space revision is negative")
	}
	return uint64(revision), nil
}

// GraphProjectionRevision returns the transactionally maintained generation of
// SQL metadata rendered into graph nodes and edges.
func (s *PostgresStore) GraphProjectionRevision(ctx context.Context) (uint64, error) {
	var revision int64
	if err := s.db.QueryRow(ctx,
		`SELECT revision FROM graph_projection_revision WHERE singleton = TRUE`,
	).Scan(&revision); err != nil {
		return 0, fmt.Errorf("read graph projection revision: %w", err)
	}
	if revision < 0 {
		return 0, errors.New("graph projection revision is negative")
	}
	return uint64(revision), nil
}

// VaultGeneration satisfies the audited-projection source contract. PostgreSQL
// deployments do not use SQLite's process-local content vault, so their vault
// generation is permanently zero.
func (s *PostgresStore) VaultGeneration() uint64 {
	return 0
}

// memoriesSchemaLockKey serializes concurrent memories-table migrations across
// quorum nodes (distinct from the agent/gov keys).
const memoriesSchemaLockKey int64 = 0x5341_4745_4D45_4D53 // "SAGEMEMS"

var postgresTaskAssignmentSchema = []string{
	postgresTaskChanges, taskChangesIndex, postgresTaskReplacements,
	`ALTER TABLE memories ADD COLUMN IF NOT EXISTS assignee TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE memories ADD COLUMN IF NOT EXISTS task_picked_up_at TIMESTAMPTZ`,
	`ALTER TABLE memories ADD COLUMN IF NOT EXISTS task_picked_up_by TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE memories ADD COLUMN IF NOT EXISTS task_assignment_version BIGINT NOT NULL DEFAULT 0`,
	`ALTER TABLE memories ADD COLUMN IF NOT EXISTS task_requires_handoff BOOLEAN NOT NULL DEFAULT FALSE`,
	`ALTER TABLE memories ADD COLUMN IF NOT EXISTS task_status_updated_at TIMESTAMPTZ`,
	`ALTER TABLE memories ADD COLUMN IF NOT EXISTS task_board_position BIGINT NOT NULL DEFAULT 0`,
	`CREATE INDEX IF NOT EXISTS idx_memories_assignee ON memories (assignee) WHERE assignee != ''`,
	`CREATE INDEX IF NOT EXISTS idx_memories_task_picked_up_by ON memories (task_picked_up_by) WHERE task_picked_up_by != ''`,
	// CEREBRUM agent-as-lobe: each agent's top memories by confidence
	// (WHERE submitting_agent = ? ORDER BY confidence_score DESC), index-satisfiable.
	`CREATE INDEX IF NOT EXISTS idx_memories_submitting_agent ON memories (submitting_agent, confidence_score)`,
	// Bounded live-row walk for DomainSpaceCompleteness. Rows outside the exact
	// committed/challenged predicate are absent from this access path.
	`CREATE INDEX IF NOT EXISTS idx_memories_domain_live_status ON memories (domain_tag, status, memory_id) WHERE status IN ('committed','challenged')`,
	// CEREBRUM distributed engrams: bounded deterministic per-memory prefix.
	// The memory_id prefix continues to serve the distinct-count aggregation.
	`CREATE INDEX IF NOT EXISTS idx_corroborations_memory_order ON corroborations (memory_id, created_at, agent_id, id)`,
	`CREATE INDEX IF NOT EXISTS idx_memories_created_at ON memories (created_at)`,
	`CREATE INDEX IF NOT EXISTS idx_memories_projection_page ON memories (created_at, memory_id)`,
	// FindByContentHash became a live query in v11.11 (it previously returned a
	// constant false), and voter.Run evaluates it per pending memory on a 2s
	// poll. Without this index that is a sequential scan of a table carrying
	// content TEXT plus a 768-dimension vector. The dedup predicate is no
	// longer committed-only, so the legacy partial index must go: DROP IF
	// EXISTS is a catalog no-op once migrated and nothing recreates that name;
	// the replacement covers content_hash unconditionally.
	`DROP INDEX IF EXISTS idx_memories_content_hash`,
	`CREATE INDEX IF NOT EXISTS idx_memories_content_hash_dedup ON memories (content_hash)`,
	`CREATE TABLE IF NOT EXISTS agent_notifications (
		notification_id TEXT PRIMARY KEY,
		agent_id TEXT NOT NULL,
		kind TEXT NOT NULL CHECK (kind IN ('task_assignment')),
		task_id UUID NOT NULL REFERENCES memories(memory_id) ON DELETE CASCADE,
		assignment_version BIGINT NOT NULL,
		domain TEXT NOT NULL DEFAULT '',
		title TEXT NOT NULL DEFAULT '',
		state TEXT NOT NULL DEFAULT 'unread' CHECK (state IN ('unread','read','superseded')),
		created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
		read_at TIMESTAMPTZ,
		UNIQUE(kind, task_id, assignment_version, agent_id)
	)`,
	`CREATE INDEX IF NOT EXISTS idx_agent_notifications_inbox ON agent_notifications(agent_id, state, created_at)`,
	`CREATE INDEX IF NOT EXISTS idx_agent_notifications_task ON agent_notifications(task_id, assignment_version, state)`,
	`CREATE TABLE IF NOT EXISTS agent_inbox_activity (
		agent_id TEXT PRIMARY KEY,
		seq BIGINT NOT NULL CHECK(seq >= 0)
	)`,
	`CREATE TABLE IF NOT EXISTS inbox_activity_meta (
		singleton SMALLINT PRIMARY KEY CHECK(singleton=1),
		epoch TEXT NOT NULL CHECK(length(epoch)=32)
	)`,
	`INSERT INTO inbox_activity_meta(singleton,epoch)
		VALUES(1,md5(random()::text || clock_timestamp()::text)) ON CONFLICT(singleton) DO NOTHING`,
}

// ensureMemoriesSchema backfills memory columns on legacy Postgres deployments
// whose one-shot init.sql predates task status, assignment, or RBAC classification. Missing
// columns fail at query planning (42703), so COALESCE/fail-closed authorization
// cannot compensate. The migration is idempotent and serialized under the same
// transaction-scoped advisory lock. Keep it in sync with deploy/init.sql.
func (s *PostgresStore) ensureMemoriesSchema(ctx context.Context) error {
	return s.RunInTx(ctx, func(tx OffchainStore) error {
		ps := tx.(*PostgresStore)
		if _, err := ps.db.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, memoriesSchemaLockKey); err != nil {
			return fmt.Errorf("acquire memories schema lock: %w", err)
		}
		// Match deploy/init.sql:24 and the SQLite migration exactly: DEFAULT '' + the
		// same CHECK, no NOT NULL (recall COALESCEs NULL→''). Existing rows take the
		// '' default, which satisfies the CHECK; IF NOT EXISTS is idempotent so a
		// current/fresh DB (already has the column + CHECK from init.sql) is untouched.
		if _, err := ps.db.Exec(ctx,
			`ALTER TABLE memories ADD COLUMN IF NOT EXISTS task_status TEXT DEFAULT '' CHECK (task_status IN ('', 'planned', 'in_progress', 'done', 'dropped'))`); err != nil {
			return fmt.Errorf("migrate memories.task_status: %w", err)
		}
		// deploy/init.sql adds this after CREATE TABLE, so it must also be replayed
		// here for existing volumes. Default Internal (1), matching SQLite and the
		// canonical Postgres schema; authorization still fails closed on read errors.
		if _, err := ps.db.Exec(ctx,
			`ALTER TABLE memories ADD COLUMN IF NOT EXISTS classification SMALLINT NOT NULL DEFAULT 1`); err != nil {
			return fmt.Errorf("migrate memories.classification: %w", err)
		}
		if _, err := ps.db.Exec(ctx,
			`ALTER TABLE memories ADD COLUMN IF NOT EXISTS embedding_provider TEXT NOT NULL DEFAULT ''`); err != nil {
			return fmt.Errorf("migrate memories.embedding_provider: %w", err)
		}
		// Historical vectors remain unstamped on purpose. Older REST clients could
		// supply their own vector, so labeling every legacy row "ollama" would risk
		// mixing an unknown space into live recall. Amid's lifecycle repair rewrites
		// these rows through the active, authoritative provider after upgrade.
		if _, err := ps.db.Exec(ctx,
			`CREATE INDEX IF NOT EXISTS idx_memories_embedding_provider ON memories (embedding_provider)`); err != nil {
			return fmt.Errorf("index memories.embedding_provider: %w", err)
		}
		if _, err := ps.db.Exec(ctx, `CREATE TABLE IF NOT EXISTS memory_tags (
			memory_id UUID NOT NULL REFERENCES memories(memory_id) ON DELETE CASCADE,
			tag TEXT NOT NULL,
			PRIMARY KEY (memory_id, tag)
		)`); err != nil {
			return fmt.Errorf("migrate memory_tags: %w", err)
		}
		if _, err := ps.db.Exec(ctx, `CREATE INDEX IF NOT EXISTS idx_memory_tags_tag ON memory_tags(tag)`); err != nil {
			return fmt.Errorf("index memory_tags.tag: %w", err)
		}
		for _, stmt := range postgresTaskAssignmentSchema {
			if _, err := ps.db.Exec(ctx, stmt); err != nil {
				return fmt.Errorf("migrate task assignment schema: %w", err)
			}
		}
		// Repair pre-notification assignments without disturbing authenticated
		// pickup evidence. ON CONFLICT keeps restart/parallel boot idempotent.
		if _, err := ps.db.Exec(ctx, `UPDATE memories SET task_assignment_version = 1
			WHERE memory_type = 'task' AND COALESCE(assignee, '') != '' AND task_assignment_version = 0`); err != nil {
			return fmt.Errorf("backfill assignment generations: %w", err)
		}
		if _, err := ps.db.Exec(ctx, `UPDATE memories SET task_requires_handoff = TRUE
			WHERE memory_type = 'task' AND task_status IN ('done','dropped')`); err != nil {
			return fmt.Errorf("backfill terminal task handoff gates: %w", err)
		}
		if _, err := ps.db.Exec(ctx, `UPDATE memories SET assignee = CASE
			  WHEN COALESCE(task_picked_up_by, '') != '' THEN task_picked_up_by
			  WHEN EXISTS (SELECT 1 FROM agents a WHERE a.agent_id = memories.submitting_agent) THEN submitting_agent
			  ELSE '' END
			WHERE memory_type = 'task' AND task_status IN ('done','dropped')
			  AND COALESCE(assignee, '') = ''
			  AND (COALESCE(task_picked_up_by, '') != ''
			       OR EXISTS (SELECT 1 FROM agents a WHERE a.agent_id = memories.submitting_agent))`); err != nil {
			return fmt.Errorf("backfill terminal task attribution: %w", err)
		}
		if _, err := ps.db.Exec(ctx, `UPDATE memories SET task_status_updated_at = NOW()
			WHERE memory_type = 'task' AND task_status IN ('done','dropped')
			  AND task_status_updated_at IS NULL`); err != nil {
			return fmt.Errorf("backfill terminal task status timestamps: %w", err)
		}
		if _, err := ps.db.Exec(ctx, `UPDATE memories SET task_status = 'planned'
			WHERE memory_type = 'task' AND task_status = 'in_progress'
			  AND COALESCE(assignee, '') = ''`); err != nil {
			return fmt.Errorf("repair ownerless in-progress tasks: %w", err)
		}
		if _, err := ps.db.Exec(ctx, `INSERT INTO agent_notifications
			(notification_id, agent_id, kind, task_id, assignment_version, domain, title, state)
			SELECT 'task-assignment:' || m.memory_id || ':' || m.task_assignment_version,
			       m.assignee, 'task_assignment', m.memory_id, m.task_assignment_version,
			       m.domain_tag, 'A task was assigned to you', 'unread'
			FROM memories m JOIN agents a ON a.agent_id = m.assignee
			WHERE m.memory_type = 'task' AND m.status != 'deprecated'
			  AND m.task_status IN ('planned','in_progress')
			  AND a.status = 'active' AND a.removed_at IS NULL
			ON CONFLICT DO NOTHING`); err != nil {
			return fmt.Errorf("backfill assignment notifications: %w", err)
		}
		return nil
	})
}

const postgresInsertMemorySQL = `INSERT INTO memories (memory_id, submitting_agent, content, content_hash, embedding, embedding_hash,
	memory_type, domain_tag, provider, embedding_provider, confidence_score, status, parent_hash, task_status, assignee, created_at)
	VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)
	ON CONFLICT (memory_id) DO UPDATE SET
		submitting_agent = EXCLUDED.submitting_agent,
		status = EXCLUDED.status,
		created_at = EXCLUDED.created_at,
		-- content/hash/domain/type/confidence are overwritten so a co-commit
		-- squat-reclaim (which rewrites Badger's content hash to the co-commit's)
		-- also replaces the squatter's off-chain content, keeping the Postgres
		-- mirror consistent with the committed on-chain hash. This must stay in
		-- lockstep with the identical SQLite clause: without it FindByContentHash
		-- reads a stale hash, SQLite and Postgres validators disagree about what
		-- is a duplicate, and MergeProjectionSupplementary's
		-- "memory_id = $1 AND content_hash = $8" predicate matches zero rows and
		-- panics the node with "consensus cannot advance". Safe for the other
		-- conflict callers too: content-hash IDs collide only on identical
		-- content; UUID IDs (task/journal/import) never collide; and the on-chain
		-- submit path rewrites the Badger hash in lockstep - so overwriting the
		-- mirror keeps it consistent rather than losing data.
		content = EXCLUDED.content,
		content_hash = EXCLUDED.content_hash,
		domain_tag = EXCLUDED.domain_tag,
		memory_type = EXCLUDED.memory_type,
		confidence_score = EXCLUDED.confidence_score,
		embedding = COALESCE(EXCLUDED.embedding, memories.embedding),
		embedding_hash = COALESCE(EXCLUDED.embedding_hash, memories.embedding_hash),
		provider = COALESCE(NULLIF(EXCLUDED.provider, ''), memories.provider),
		embedding_provider = COALESCE(NULLIF(EXCLUDED.embedding_provider, ''), memories.embedding_provider),
		assignee = COALESCE(NULLIF(EXCLUDED.assignee, ''), memories.assignee),
		parent_hash = COALESCE(NULLIF(EXCLUDED.parent_hash, ''), memories.parent_hash)`

func (s *PostgresStore) InsertMemory(ctx context.Context, record *memory.MemoryRecord) error {
	var emb *pgvector.Vector
	if len(record.Embedding) > 0 {
		v := pgvector.NewVector(record.Embedding)
		emb = &v
	}

	_, err := s.db.Exec(ctx, postgresInsertMemorySQL,
		record.MemoryID, record.SubmittingAgent, record.Content, record.ContentHash,
		emb, record.EmbeddingHash,
		string(record.MemoryType), record.DomainTag, record.Provider, record.EmbeddingProvider, record.ConfidenceScore,
		string(record.Status), record.ParentHash, string(record.TaskStatus), record.Assignee, record.CreatedAt,
	)
	if err != nil {
		return fmt.Errorf("insert memory: %w", err)
	}
	return nil
}

// MergeProjectionSupplementary fills only off-consensus fields that can differ
// across validators because SupplementaryCache is process-local. It is used
// after another validator has already claimed the block's projection receipt.
// Existing non-empty values win, making the first accepted enrichment stable.
// Embedding/vector hash/embedder are one group: a complete incoming group fills
// an empty vector slot only when the pre-staged hash is empty or matches, and it
// may fill missing embedder metadata only when that same hash already binds the
// existing vector. This prevents composing node A's vector with node B's hash.
// Consensus-derived lifecycle/status/history columns are structurally absent
// from this UPDATE. The content-hash predicate also prevents an enrichment from
// being attached to a corrupt or unrelated projection row.
func (s *PostgresStore) MergeProjectionSupplementary(ctx context.Context, record *memory.MemoryRecord) error {
	if s.pool != nil {
		return errors.New("merge projection supplementary must run inside RunInTx")
	}
	if record == nil || record.MemoryID == "" || len(record.ContentHash) == 0 {
		return errors.New("merge projection supplementary requires memory ID and content hash")
	}

	var emb *pgvector.Vector
	if len(record.Embedding) > 0 {
		v := pgvector.NewVector(record.Embedding)
		emb = &v
	}
	// Repair may have marked an empty projection skipped before the receiving
	// validator supplied the text. Only that transition reopens a skipped row.
	// The same UPDATE must accept a complete, hash-bound vector if supplied,
	// or leave the new text eligible for repair.
	const reopenSkip = `(embedding_provider = 'skipped' AND content = '' AND $9::boolean)`
	const missingProvider = `(COALESCE(embedding_provider, '') = '' OR ` + reopenSkip + `)`
	tag, err := s.db.Exec(ctx, `UPDATE memories SET
		content = COALESCE(NULLIF(content, ''), NULLIF($2, ''), ''),
		embedding = CASE
			WHEN $3::vector IS NOT NULL AND octet_length($4::bytea) > 0 AND NULLIF($6::text, '') IS NOT NULL
			 AND embedding IS NULL AND `+missingProvider+`
			 AND (embedding_hash IS NULL OR octet_length(embedding_hash) = 0 OR embedding_hash = $4)
			THEN $3 ELSE embedding
		END,
		embedding_hash = CASE
			WHEN $3::vector IS NOT NULL AND octet_length($4::bytea) > 0 AND NULLIF($6::text, '') IS NOT NULL
			 AND embedding IS NULL AND `+missingProvider+`
			 AND (embedding_hash IS NULL OR octet_length(embedding_hash) = 0 OR embedding_hash = $4)
			THEN $4 ELSE embedding_hash
		END,
		provider = COALESCE(NULLIF(provider, ''), NULLIF($5, ''), ''),
		embedding_provider = CASE
			WHEN $3::vector IS NOT NULL AND octet_length($4::bytea) > 0 AND NULLIF($6::text, '') IS NOT NULL
			 AND `+missingProvider+`
			 AND ((embedding IS NULL AND (embedding_hash IS NULL OR octet_length(embedding_hash) = 0 OR embedding_hash = $4))
			   OR (embedding IS NOT NULL AND embedding_hash = $4))
			THEN $6
			WHEN `+reopenSkip+` THEN ''
			ELSE embedding_provider
		END,
		assignee = CASE
			WHEN assignee = '' AND task_assignment_version = 0
			 AND COALESCE(task_status, '') IN ('', 'planned') AND NOT task_requires_handoff
			THEN COALESCE(NULLIF($7, ''), assignee)
			ELSE assignee
		END
		WHERE memory_id = $1 AND content_hash = $8`,
		record.MemoryID, record.Content, emb, record.EmbeddingHash,
		record.Provider, record.EmbeddingProvider, record.Assignee, record.ContentHash,
		strings.TrimSpace(record.Content) != "")
	if err != nil {
		return fmt.Errorf("merge projection supplementary for memory %s: %w", record.MemoryID, err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("merge projection supplementary for memory %s: row missing or content hash mismatch", record.MemoryID)
	}
	return nil
}

func (s *PostgresStore) UpdateMemoryEmbedding(ctx context.Context, memoryID string, emb []float32, embeddingProvider string) error {
	tag, err := s.db.Exec(ctx, `UPDATE memories SET embedding = $2, embedding_provider = $3 WHERE memory_id = $1`,
		memoryID, pgvector.NewVector(emb), embeddingProvider)
	if err != nil {
		return fmt.Errorf("update embedding: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("memory %s not found", memoryID)
	}
	return nil
}

func (s *PostgresStore) CountMemoriesByProvider(ctx context.Context) (map[string]int, error) {
	rows, err := s.db.Query(ctx, `SELECT COALESCE(embedding_provider, ''), COUNT(*) FROM memories WHERE status != 'deprecated' GROUP BY embedding_provider`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]int)
	for rows.Next() {
		var provider string
		var n int
		if err := rows.Scan(&provider, &n); err != nil {
			return nil, err
		}
		out[provider] = n
	}
	return out, rows.Err()
}

// DomainSpaceCompleteness — see Store. No per-record authorization: caller-safe
// only when the handler has proven full domain visibility. Reads at most cap+1
// committed/challenged rows in the domain (live-row composite-index bounded, no decrypt) and
// classifies each by embedding space alone. The first out-of-space row settles
// hasOutside; proving absence (complete) needs every row, so a bounded prefix that
// fills without one returns established=false (→ "unavailable").
func (s *PostgresStore) DomainSpaceCompleteness(
	ctx context.Context, domain, activeSpace string, cap int,
) (hasOutside, established bool, err error) {
	rows, qerr := s.db.Query(ctx,
		`SELECT CASE WHEN embedding IS NULL THEN 1 ELSE 0 END,
		        COALESCE(embedding_provider, '')
		 FROM memories
		 WHERE domain_tag = $1 AND status IN ('committed','challenged')
		 ORDER BY status, memory_id
		 LIMIT $2`,
		domain, cap+1)
	if qerr != nil {
		return false, false, fmt.Errorf("domain space-completeness scan: %w", qerr)
	}
	defer rows.Close()

	scanned := 0
	for rows.Next() {
		scanned++
		var embNull int
		var provider string
		if scanErr := rows.Scan(&embNull, &provider); scanErr != nil {
			return false, false, fmt.Errorf("scan row: %w", scanErr)
		}
		if embNull != 0 || provider != activeSpace {
			return true, true, nil // a concrete space-unreachable row → incomplete
		}
	}
	if rerr := rows.Err(); rerr != nil {
		return false, false, rerr
	}
	if scanned > cap {
		return false, false, nil // bounded prefix full, none out-of-space → unavailable
	}
	return false, true, nil // every committed/challenged row is in the active space → complete
}

func (s *PostgresStore) ListMemoriesForReembed(ctx context.Context, targetProvider string, limit int) ([]ReembedItem, error) {
	rows, err := s.db.Query(ctx, `SELECT memory_id, content FROM memories
		WHERE COALESCE(embedding_provider, '') NOT IN ($1, 'skipped', 'error') AND status != 'deprecated'
		ORDER BY created_at ASC, memory_id ASC LIMIT $2`, targetProvider, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ReembedItem
	for rows.Next() {
		var it ReembedItem
		if err := rows.Scan(&it.MemoryID, &it.Content); err != nil {
			return nil, err
		}
		it.Decryptable = true
		out = append(out, it)
	}
	return out, rows.Err()
}

func (s *PostgresStore) MarkMemoryEmbeddingSkipped(ctx context.Context, memoryID string) error {
	// PostgreSQL returns plaintext, so only blank content is unreadable here.
	// Match the worker's Unicode whitespace test, then compare the exact text
	// on write in case a replay filled it since either read.
	var content string
	err := s.db.QueryRow(ctx, `SELECT content FROM memories WHERE memory_id = $1`, memoryID).Scan(&content)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil || strings.TrimSpace(content) != "" {
		return err
	}
	_, err = s.db.Exec(ctx, `UPDATE memories SET embedding_provider = 'skipped'
		WHERE memory_id = $1 AND content = $2`, memoryID, content)
	return err
}

func (s *PostgresStore) MarkMemoryEmbeddingError(ctx context.Context, memoryID string) error {
	_, err := s.db.Exec(ctx, `UPDATE memories SET embedding_provider = 'error' WHERE memory_id = $1`, memoryID)
	return err
}

func (s *PostgresStore) DeprecateUnreadableMemories(_ context.Context) (int, error) {
	return 0, fmt.Errorf("DeprecateUnreadableMemories not implemented for PostgresStore")
}

func (s *PostgresStore) ListUnreadableMemoryIDs(
	ctx context.Context,
	afterMemoryID string,
	limit int,
) ([]string, int, error) {
	if limit <= 0 {
		return nil, 0, fmt.Errorf("unreadable memory page limit must be positive")
	}
	var total int
	if err := s.db.QueryRow(ctx, `SELECT COUNT(*) FROM memories
		WHERE embedding_provider = 'skipped' AND status != 'deprecated'`,
	).Scan(&total); err != nil {
		return nil, 0, err
	}
	rows, err := s.db.Query(ctx, `SELECT memory_id FROM memories
		WHERE embedding_provider = 'skipped' AND status != 'deprecated'
		  AND memory_id > $1
		ORDER BY memory_id ASC
		LIMIT $2`, afterMemoryID, limit)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, 0, err
		}
		ids = append(ids, id)
	}
	return ids, total, rows.Err()
}

func (s *PostgresStore) ResetErroredEmbeddings(ctx context.Context) (int, error) {
	tag, err := s.db.Exec(ctx, `UPDATE memories SET embedding_provider = '' WHERE embedding_provider = 'error'`)
	if err != nil {
		return 0, err
	}
	return int(tag.RowsAffected()), nil
}

// TryAcquireEmbeddingRepairLease uses a PostgreSQL session advisory lock on a
// pinned connection so only one amid replica runs an embedding-repair pass at
// a time. A crash or lost connection releases the lock automatically.
func (s *PostgresStore) TryAcquireEmbeddingRepairLease(
	ctx context.Context,
	key int64,
) (func(), bool, error) {
	if s.pool == nil {
		return func() {}, false, nil
	}
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return nil, false, fmt.Errorf("acquire postgres connection for embedding repair lease: %w", err)
	}
	var acquired bool
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1)`, key).Scan(&acquired); err != nil {
		conn.Release()
		return nil, false, fmt.Errorf("try embedding repair advisory lock: %w", err)
	}
	if !acquired {
		conn.Release()
		return func() {}, false, nil
	}
	var once sync.Once
	release := func() {
		once.Do(func() {
			unlockCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if _, unlockErr := conn.Exec(
				unlockCtx,
				`SELECT pg_advisory_unlock($1)`,
				key,
			); unlockErr != nil {
				// Never return a session that may still hold the advisory lock
				// to the pool.
				if raw := conn.Hijack(); raw != nil {
					_ = raw.Close(unlockCtx)
				}
				return
			}
			conn.Release()
		})
	}
	return release, true, nil
}

func (s *PostgresStore) RekeyUnreadableMemories(_ context.Context, _ *vault.Vault, _ bool) (int, error) {
	return 0, fmt.Errorf("RekeyUnreadableMemories not implemented for PostgresStore")
}

func (s *PostgresStore) GetMemory(ctx context.Context, memoryID string) (*memory.MemoryRecord, error) {
	row := s.db.QueryRow(ctx,
		`SELECT memory_id, submitting_agent, content, content_hash, embedding, embedding_hash,
			memory_type, domain_tag, provider, confidence_score, status, parent_hash, created_at, committed_at, deprecated_at,
			COALESCE(task_status, ''), COALESCE(assignee, '')
		FROM memories WHERE memory_id = $1`, memoryID)

	var r memory.MemoryRecord
	var mt, st, taskStatus string
	var emb *pgvector.Vector
	var parentHash *string

	err := row.Scan(&r.MemoryID, &r.SubmittingAgent, &r.Content, &r.ContentHash,
		&emb, &r.EmbeddingHash, &mt, &r.DomainTag, &r.Provider, &r.ConfidenceScore,
		&st, &parentHash, &r.CreatedAt, &r.CommittedAt, &r.DeprecatedAt, &taskStatus, &r.Assignee)
	if err != nil {
		if err == pgx.ErrNoRows {
			return nil, fmt.Errorf("%w: %s", ErrMemoryNotFound, memoryID)
		}
		return nil, fmt.Errorf("get memory: %w", err)
	}

	r.MemoryType = memory.MemoryType(mt)
	r.Status = memory.MemoryStatus(st)
	r.TaskStatus = memory.TaskStatus(taskStatus)
	if emb != nil {
		r.Embedding = emb.Slice()
	}
	if parentHash != nil {
		r.ParentHash = *parentHash
	}

	return &r, nil
}

func (s *PostgresStore) UpdateStatus(ctx context.Context, memoryID string, status memory.MemoryStatus, now time.Time) error {
	var query string
	switch status {
	case memory.StatusCommitted:
		query = `UPDATE memories SET status = $2, committed_at = $3 WHERE memory_id = $1`
	case memory.StatusDeprecated:
		query = `UPDATE memories SET status = $2, deprecated_at = $3 WHERE memory_id = $1`
	default:
		query = `UPDATE memories SET status = $2 WHERE memory_id = $1`
	}

	var err error
	if status == memory.StatusCommitted || status == memory.StatusDeprecated {
		_, err = s.db.Exec(ctx, query, memoryID, string(status), now)
	} else {
		_, err = s.db.Exec(ctx, `UPDATE memories SET status = $2 WHERE memory_id = $1`, memoryID, string(status))
	}
	if err != nil {
		return fmt.Errorf("update status: %w", err)
	}
	return nil
}

func (s *PostgresStore) QuerySimilar(ctx context.Context, embedding []float32, opts QueryOptions) ([]*memory.MemoryRecord, error) {
	if opts.TopK <= 0 {
		opts.TopK = 10
	}
	if opts.TopK > 100 {
		opts.TopK = 100
	}

	query := `SELECT memory_id, submitting_agent, content, content_hash, embedding,
		memory_type, domain_tag, provider, confidence_score, status, parent_hash, created_at,
		committed_at, deprecated_at, COALESCE(task_status, ''), embedding <=> $1 AS distance
	FROM memories WHERE embedding IS NOT NULL`
	args := []any{pgvector.NewVector(embedding)}
	argIdx := 2
	if opts.VectorProvider != "" {
		query += fmt.Sprintf(" AND embedding_provider = $%d", argIdx)
		args = append(args, opts.VectorProvider)
		argIdx++
	}

	if opts.DomainTag != "" {
		query += fmt.Sprintf(" AND domain_tag = $%d", argIdx)
		args = append(args, opts.DomainTag)
		argIdx++
	}
	if opts.Provider != "" {
		query += fmt.Sprintf(" AND (provider = $%d OR provider = '' OR memory_type = 'fact')", argIdx)
		args = append(args, opts.Provider)
		argIdx++
	}
	if opts.MinConfidence > 0 {
		query += fmt.Sprintf(" AND confidence_score >= $%d", argIdx)
		args = append(args, opts.MinConfidence)
		argIdx++
	}
	if opts.StatusFilter == "committed" && opts.IncludeDisputed {
		// app-v17 parity with SQLite: a challenged memory is still live and
		// recallable while its two-phase dispute is open. REST marks it disputed
		// and applies the presentation haircut after this store admission step.
		query += " AND status IN ('committed', 'challenged')"
	} else if opts.StatusFilter != "" {
		query += fmt.Sprintf(" AND status = $%d", argIdx)
		args = append(args, opts.StatusFilter)
		argIdx++
	}
	if len(opts.SubmittingAgents) > 0 {
		placeholders := make([]string, len(opts.SubmittingAgents))
		for i, a := range opts.SubmittingAgents {
			placeholders[i] = fmt.Sprintf("$%d", argIdx)
			args = append(args, a)
			argIdx++
		}
		query += " AND submitting_agent IN (" + strings.Join(placeholders, ",") + ")"
	}
	if len(opts.Tags) > 0 {
		placeholders := make([]string, len(opts.Tags))
		for i, tag := range opts.Tags {
			placeholders[i] = fmt.Sprintf("$%d", argIdx)
			args = append(args, tag)
			argIdx++
		}
		query += " AND EXISTS (SELECT 1 FROM memory_tags mt WHERE mt.memory_id = memories.memory_id AND mt.tag IN (" + strings.Join(placeholders, ",") + "))"
	}
	if len(opts.NotTags) > 0 {
		placeholders := make([]string, len(opts.NotTags))
		for i, tag := range opts.NotTags {
			placeholders[i] = fmt.Sprintf("$%d", argIdx)
			args = append(args, tag)
			argIdx++
		}
		query += " AND NOT EXISTS (SELECT 1 FROM memory_tags mt WHERE mt.memory_id = memories.memory_id AND mt.tag IN (" + strings.Join(placeholders, ",") + "))"
	}
	if opts.ExcludeTainted {
		query += " AND NOT EXISTS (SELECT 1 FROM memory_taint_mirror tm WHERE tm.memory_id = memories.memory_id)"
	}

	scanRows := func(rows pgx.Rows, _ int) ([]*memory.MemoryRecord, error) {
		defer rows.Close()
		// SQL LIMIT bounds the result set. Avoid carrying a caller-derived value
		// into make even as a capacity hint; grow only for rows actually returned.
		results := make([]*memory.MemoryRecord, 0)
		for rows.Next() {
			var r memory.MemoryRecord
			var mt, st, taskStatus string
			var emb *pgvector.Vector
			var parentHash *string
			var distance float64

			scanErr := rows.Scan(&r.MemoryID, &r.SubmittingAgent, &r.Content, &r.ContentHash,
				&emb, &mt, &r.DomainTag, &r.Provider, &r.ConfidenceScore,
				&st, &parentHash, &r.CreatedAt, &r.CommittedAt, &r.DeprecatedAt, &taskStatus, &distance)
			if scanErr != nil {
				return nil, fmt.Errorf("scan row: %w", scanErr)
			}

			r.MemoryType = memory.MemoryType(mt)
			r.Status = memory.MemoryStatus(st)
			r.TaskStatus = memory.TaskStatus(taskStatus)
			if emb != nil {
				r.Embedding = emb.Slice()
			}
			if parentHash != nil {
				r.ParentHash = *parentHash
			}
			results = append(results, &r)
		}
		return results, rows.Err()
	}
	filterPage := func(page []*memory.MemoryRecord) ([]*memory.MemoryRecord, error) {
		if opts.DecayFloor > 0 {
			counts, cErr := s.GetCorroborationCounts(ctx, recordIDs(page))
			if cErr != nil {
				return nil, fmt.Errorf("query similar decay floor: %w", cErr)
			}
			var dropped int
			page, dropped = applyDecayFloor(page, opts.DecayFloor, opts.DecayNow, counts, opts.IncludeDisputed)
			if opts.DecayFloorDropped != nil {
				*opts.DecayFloorDropped += dropped
			}
		}
		return applyCandidateFilters(
			page, opts.CandidateBatchFilter, opts.CandidateFilter,
		)
	}

	hasCandidateFilter := opts.CandidateFilter != nil ||
		opts.CandidateBatchFilter != nil
	if !hasCandidateFilter {
		scanLimit := opts.TopK
		if opts.DecayFloor > 0 {
			// Preserve the historical bounded decay-only over-fetch.
			scanLimit = decayFilterScanCap
		}
		onePageQuery := query + fmt.Sprintf(" ORDER BY embedding <=> $1 LIMIT $%d", argIdx)
		onePageArgs := append(args, scanLimit)
		rows, queryErr := s.db.Query(ctx, onePageQuery, onePageArgs...)
		if queryErr != nil {
			return nil, fmt.Errorf("query similar: %w", queryErr)
		}
		results, queryErr := scanRows(rows, scanLimit)
		if queryErr != nil {
			return nil, queryErr
		}
		results, queryErr = filterPage(results)
		if queryErr != nil {
			return nil, queryErr
		}
		if len(results) > opts.TopK {
			results = results[:opts.TopK]
		}
		return results, nil
	}

	// Authorization-aware app-v23 path. Page the distance-ordered stream with a
	// deterministic tie-breaker until TopK visible rows are filled, but cap the
	// total candidate walk so a sparse authorized tail cannot amplify one
	// authenticated request into unbounded DB + live-policy work.
	const candidatePageSize = 128
	results := make([]*memory.MemoryRecord, 0)
	for offset := 0; len(results) < opts.TopK; offset += candidatePageSize {
		if offset >= CandidateFilterScanBudget {
			return nil, ErrCandidateFilterScanBudgetExceeded
		}
		pageQuery := query + fmt.Sprintf(
			" ORDER BY embedding <=> $1, memory_id ASC LIMIT $%d OFFSET $%d",
			argIdx, argIdx+1,
		)
		pageArgs := make([]any, len(args), len(args)+2)
		copy(pageArgs, args)
		pageArgs = append(pageArgs, candidatePageSize, offset)
		rows, queryErr := s.db.Query(ctx, pageQuery, pageArgs...)
		if queryErr != nil {
			return nil, fmt.Errorf("query similar: %w", queryErr)
		}
		page, queryErr := scanRows(rows, candidatePageSize)
		if queryErr != nil {
			return nil, queryErr
		}
		rawCount := len(page)
		page, queryErr = filterPage(page)
		if queryErr != nil {
			return nil, queryErr
		}
		remaining := opts.TopK - len(results)
		if len(page) > remaining {
			page = page[:remaining]
		}
		results = append(results, page...)
		if rawCount < candidatePageSize {
			break
		}
	}
	return results, nil
}

// SearchByText is not implemented for PostgresStore — Postgres deployments use Ollama for semantic search.
func (s *PostgresStore) SearchByText(_ context.Context, _ string, _ QueryOptions) ([]*memory.MemoryRecord, error) {
	return nil, fmt.Errorf("text search not available on PostgresStore — use semantic search with Ollama")
}

// SearchHybrid on Postgres degrades to vector-only since there's no FTS index
// in this backend. Kept for interface parity so callers don't branch on store
// type — the merge layer just sees a one-stream input.
func (s *PostgresStore) SearchHybrid(ctx context.Context, _ string, embedding []float32, opts QueryOptions) ([]*memory.MemoryRecord, error) {
	if len(embedding) == 0 {
		return nil, fmt.Errorf("hybrid search on Postgres requires an embedding")
	}
	return s.QuerySimilar(ctx, embedding, opts)
}

func (s *PostgresStore) InsertTriples(ctx context.Context, memoryID string, triples []memory.KnowledgeTriple) error {
	batch := &pgx.Batch{}
	for _, t := range triples {
		batch.Queue(`INSERT INTO knowledge_triples (memory_id, subject, predicate, object)
			SELECT $1, $2, $3, $4
			WHERE NOT EXISTS (
				SELECT 1 FROM knowledge_triples
				WHERE memory_id = $1 AND subject = $2 AND predicate = $3 AND object = $4
			)`,
			memoryID, t.Subject, t.Predicate, t.Object)
	}

	br := s.db.SendBatch(ctx, batch)
	defer func() { _ = br.Close() }()

	for range triples {
		if _, err := br.Exec(); err != nil {
			return fmt.Errorf("insert triple: %w", err)
		}
	}
	return nil
}

func (s *PostgresStore) InsertVote(ctx context.Context, vote *ValidationVote) error {
	_, err := s.db.Exec(ctx,
		`INSERT INTO validation_votes (memory_id, validator_id, decision, rationale, weight_at_vote, block_height, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (memory_id, validator_id) DO UPDATE SET decision = $3, rationale = $4, weight_at_vote = $5`,
		vote.MemoryID, vote.ValidatorID, vote.Decision, vote.Rationale, vote.WeightAtVote, vote.BlockHeight, vote.CreatedAt)
	if err != nil {
		return fmt.Errorf("insert vote: %w", err)
	}
	return nil
}

func (s *PostgresStore) GetVotes(ctx context.Context, memoryID string) ([]*ValidationVote, error) {
	rows, err := s.db.Query(ctx,
		`SELECT id, memory_id, validator_id, decision, rationale, weight_at_vote, block_height, created_at
		FROM validation_votes WHERE memory_id = $1 ORDER BY created_at, id`, memoryID)
	if err != nil {
		return nil, fmt.Errorf("get votes: %w", err)
	}
	defer rows.Close()

	var votes []*ValidationVote
	for rows.Next() {
		v := &ValidationVote{}
		if scanErr := rows.Scan(&v.ID, &v.MemoryID, &v.ValidatorID, &v.Decision, &v.Rationale,
			&v.WeightAtVote, &v.BlockHeight, &v.CreatedAt); scanErr != nil {
			return nil, fmt.Errorf("scan vote: %w", scanErr)
		}
		votes = append(votes, v)
	}
	return votes, nil
}

func (s *PostgresStore) InsertChallenge(ctx context.Context, challenge *ChallengeEntry) error {
	_, err := s.db.Exec(ctx,
		`INSERT INTO challenges (memory_id, challenger_id, reason, evidence, block_height, created_at)
		 SELECT $1, $2, $3, $4, $5, $6
		 WHERE NOT EXISTS (
			SELECT 1 FROM challenges
			WHERE memory_id = $1 AND challenger_id = $2 AND reason = $3
			  AND COALESCE(evidence, '') = $4 AND COALESCE(block_height, 0) = $5
			  AND created_at = $6
		 )`,
		challenge.MemoryID, challenge.ChallengerID, challenge.Reason, challenge.Evidence, challenge.BlockHeight, challenge.CreatedAt)
	if err != nil {
		return fmt.Errorf("insert challenge: %w", err)
	}
	return nil
}

// EnsureCanonicalEvidenceProjection restores count-bearing audit rows from
// AppHash-covered evidence markers without duplicating richer rows already
// projected during ordinary block execution. It is used by scoped recovery
// after state sync or projection loss and is safe to rerun.
func (s *PostgresStore) EnsureCanonicalEvidenceProjection(
	ctx context.Context,
	memoryID string,
	corroboratorIDs, challengerIDs []string,
	at time.Time,
) (bool, error) {
	repaired := false
	for _, agentID := range corroboratorIDs {
		tag, err := s.db.Exec(ctx,
			`INSERT INTO corroborations (memory_id, agent_id, evidence, created_at)
			 SELECT $1, $2, $3, $4
			 WHERE NOT EXISTS (
				SELECT 1 FROM corroborations WHERE memory_id = $1 AND agent_id = $2
			 )`,
			memoryID, agentID, "recovered from canonical corroboration marker", at)
		if err != nil {
			return repaired, fmt.Errorf("restore canonical corroboration projection: %w", err)
		}
		if tag.RowsAffected() > 0 {
			repaired = true
		}
	}
	for _, agentID := range challengerIDs {
		tag, err := s.db.Exec(ctx,
			`INSERT INTO challenges (memory_id, challenger_id, reason, evidence, block_height, created_at)
			 SELECT $1, $2, $3, $4, $5, $6
			 WHERE NOT EXISTS (
				SELECT 1 FROM challenges WHERE memory_id = $1 AND challenger_id = $2
			 )`,
			memoryID, agentID, "recovered from canonical app-v21 challenge marker", "", 0, at)
		if err != nil {
			return repaired, fmt.Errorf("restore canonical challenge projection: %w", err)
		}
		if tag.RowsAffected() > 0 {
			repaired = true
		}
	}
	return repaired, nil
}

// MarkEvidenceProjectionIncomplete records that recovered evidence rows are a
// canonical lower bound rather than a complete lifetime SQL audit. The marker
// is intentionally one-way and survives later ordinary evidence writes.
func (s *PostgresStore) HasMemoryProjection(ctx context.Context, memoryID string) (bool, error) {
	var exists bool
	if err := s.db.QueryRow(ctx,
		`SELECT EXISTS(SELECT 1 FROM memories WHERE memory_id = $1)`,
		memoryID).Scan(&exists); err != nil {
		return false, fmt.Errorf("check memory projection: %w", err)
	}
	return exists, nil
}

func (s *PostgresStore) MarkEvidenceProjectionIncomplete(ctx context.Context, memoryID string) error {
	if _, err := s.db.Exec(ctx,
		`INSERT INTO memory_evidence_projection_incomplete (memory_id)
		 VALUES ($1) ON CONFLICT (memory_id) DO NOTHING`,
		memoryID); err != nil {
		return fmt.Errorf("mark evidence projection incomplete: %w", err)
	}
	return nil
}

// GetEvidenceProjectionCompleteness treats an absent marker as complete for
// backward compatibility with native/existing projections.
func (s *PostgresStore) GetEvidenceProjectionCompleteness(ctx context.Context, memoryIDs []string) (map[string]bool, error) {
	complete := make(map[string]bool, len(memoryIDs))
	for _, memoryID := range memoryIDs {
		complete[memoryID] = true
	}
	if len(memoryIDs) == 0 {
		return complete, nil
	}
	rows, err := s.db.Query(ctx,
		`SELECT memory_id::text FROM memory_evidence_projection_incomplete WHERE memory_id = ANY($1)`,
		memoryIDs)
	if err != nil {
		return nil, fmt.Errorf("get evidence projection completeness: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var memoryID string
		if scanErr := rows.Scan(&memoryID); scanErr != nil {
			return nil, fmt.Errorf("scan evidence projection completeness: %w", scanErr)
		}
		complete[memoryID] = false
	}
	return complete, rows.Err()
}

// GetChallengeCounts returns the number of distinct challengers recorded for
// each memory ID. The challenges table is an append-only off-chain audit
// projection, so this is a lifetime evidence count rather than an open-vote
// count.
func (s *PostgresStore) GetChallengeCounts(ctx context.Context, memoryIDs []string) (map[string]int, error) {
	counts := make(map[string]int, len(memoryIDs))
	if len(memoryIDs) == 0 {
		return counts, nil
	}
	rows, err := s.db.Query(ctx,
		`SELECT memory_id, COUNT(DISTINCT challenger_id) FROM challenges WHERE memory_id = ANY($1) GROUP BY memory_id`, memoryIDs)
	if err != nil {
		return nil, fmt.Errorf("get challenge counts: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var n int
		if err := rows.Scan(&id, &n); err != nil {
			return nil, fmt.Errorf("scan challenge count: %w", err)
		}
		counts[id] = n
	}
	return counts, rows.Err()
}

func (s *PostgresStore) InsertCorroboration(ctx context.Context, corr *Corroboration) error {
	_, err := s.db.Exec(ctx,
		`INSERT INTO corroborations (memory_id, agent_id, evidence, created_at)
		 SELECT $1, $2, $3, $4
		 WHERE NOT EXISTS (
			SELECT 1 FROM corroborations
			WHERE memory_id = $1 AND agent_id = $2
			  AND COALESCE(evidence, '') = $3 AND created_at = $4
		 )`,
		corr.MemoryID, corr.AgentID, corr.Evidence, corr.CreatedAt)
	if err != nil {
		return fmt.Errorf("insert corroboration: %w", err)
	}
	return nil
}

func (s *PostgresStore) GetCorroborations(ctx context.Context, memoryID string) ([]*Corroboration, error) {
	rows, err := s.db.Query(ctx,
		`SELECT id, memory_id, agent_id, evidence, created_at
		FROM corroborations WHERE memory_id = $1 ORDER BY created_at, agent_id, id`, memoryID)
	if err != nil {
		return nil, fmt.Errorf("get corroborations: %w", err)
	}
	defer rows.Close()

	var corrs []*Corroboration
	for rows.Next() {
		c := &Corroboration{}
		if scanErr := rows.Scan(&c.ID, &c.MemoryID, &c.AgentID, &c.Evidence, &c.CreatedAt); scanErr != nil {
			return nil, fmt.Errorf("scan corroboration: %w", scanErr)
		}
		corrs = append(corrs, c)
	}
	return corrs, nil
}

// GetCorroborationsBounded returns a stable raw projection prefix for UI reads.
// LIMIT applies in PostgreSQL before the caller performs visibility filtering.
func (s *PostgresStore) GetCorroborationsBounded(ctx context.Context, memoryID string, limit int) ([]*Corroboration, error) {
	if limit <= 0 {
		return nil, errors.New("corroboration limit must be positive")
	}
	rows, err := s.db.Query(ctx,
		`SELECT id, memory_id, agent_id, evidence, created_at
		 FROM corroborations WHERE memory_id = $1
		 ORDER BY created_at, agent_id, id LIMIT $2`, memoryID, limit)
	if err != nil {
		return nil, fmt.Errorf("get bounded corroborations: %w", err)
	}
	defer rows.Close()

	corrs := make([]*Corroboration, 0, limit)
	for rows.Next() {
		c := &Corroboration{}
		if scanErr := rows.Scan(&c.ID, &c.MemoryID, &c.AgentID, &c.Evidence, &c.CreatedAt); scanErr != nil {
			return nil, fmt.Errorf("scan bounded corroboration: %w", scanErr)
		}
		corrs = append(corrs, c)
	}
	return corrs, rows.Err()
}

// GetCorroborationsBoundedBatch — batched form (parity with SQLiteStore): up to perLimit
// corroborations per memory_id in the total order (created_at, agent_id, id), in one windowed
// query capped per partition so no memory can materialize its whole set. The planner uses
// idx_corroborations_memory_order for the seek + per-partition order.
func (s *PostgresStore) GetCorroborationsBoundedBatch(ctx context.Context, memoryIDs []string, perLimit int) (map[string][]*Corroboration, error) {
	if perLimit <= 0 {
		return nil, errors.New("corroboration limit must be positive")
	}
	out := make(map[string][]*Corroboration, len(memoryIDs))
	if len(memoryIDs) == 0 {
		return out, nil
	}
	rows, err := s.db.Query(ctx,
		`SELECT memory_id, id, agent_id, evidence, created_at FROM (
			SELECT id, memory_id, agent_id, evidence, created_at,
				ROW_NUMBER() OVER (PARTITION BY memory_id ORDER BY created_at, agent_id, id) AS rn
			FROM corroborations WHERE memory_id = ANY($1)
		) ranked WHERE rn <= $2 ORDER BY memory_id, created_at, agent_id, id`, memoryIDs, perLimit)
	if err != nil {
		return nil, fmt.Errorf("get bounded corroborations batch: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		c := &Corroboration{}
		if scanErr := rows.Scan(&c.MemoryID, &c.ID, &c.AgentID, &c.Evidence, &c.CreatedAt); scanErr != nil {
			return nil, fmt.Errorf("scan bounded corroboration batch: %w", scanErr)
		}
		out[c.MemoryID] = append(out[c.MemoryID], c)
	}
	return out, rows.Err()
}

func (s *PostgresStore) GetPendingByDomain(ctx context.Context, domainTag string, limit int) ([]*memory.MemoryRecord, error) {
	if limit <= 0 {
		limit = 20
	}
	rows, err := s.db.Query(ctx,
		`SELECT memory_id, submitting_agent, content, content_hash,
			memory_type, domain_tag, confidence_score, status, created_at
		FROM memories WHERE status = 'proposed' AND domain_tag LIKE $1
		ORDER BY created_at ASC, memory_id ASC LIMIT $2`, domainTag, limit)
	if err != nil {
		return nil, fmt.Errorf("get pending: %w", err)
	}
	defer rows.Close()

	results := make([]*memory.MemoryRecord, 0)
	for rows.Next() {
		var r memory.MemoryRecord
		var mt, st string
		if scanErr := rows.Scan(&r.MemoryID, &r.SubmittingAgent, &r.Content, &r.ContentHash,
			&mt, &r.DomainTag, &r.ConfidenceScore, &st, &r.CreatedAt); scanErr != nil {
			return nil, fmt.Errorf("scan pending: %w", scanErr)
		}
		r.MemoryType = memory.MemoryType(mt)
		r.Status = memory.MemoryStatus(st)
		results = append(results, &r)
	}
	return results, nil
}

// GetPendingByDomainPage is the stable, additive paging form used by app-v23
// disclosure-aware REST reads. GetPendingByDomain remains byte-compatible for
// historical callers.
func (s *PostgresStore) GetPendingByDomainPage(
	ctx context.Context,
	domainTag string,
	limit, offset int,
) ([]*memory.MemoryRecord, error) {
	if limit <= 0 {
		limit = 20
	}
	if offset < 0 {
		offset = 0
	}
	rows, err := s.db.Query(ctx,
		`SELECT memory_id, submitting_agent, content, content_hash,
			memory_type, domain_tag, confidence_score, status, created_at
		FROM memories WHERE status = 'proposed' AND domain_tag LIKE $1
		ORDER BY created_at ASC, memory_id ASC LIMIT $2 OFFSET $3`,
		domainTag, limit, offset,
	)
	if err != nil {
		return nil, fmt.Errorf("get pending page: %w", err)
	}
	defer rows.Close()

	results := make([]*memory.MemoryRecord, 0, limit)
	for rows.Next() {
		var r memory.MemoryRecord
		var mt, st string
		if scanErr := rows.Scan(&r.MemoryID, &r.SubmittingAgent, &r.Content, &r.ContentHash,
			&mt, &r.DomainTag, &r.ConfidenceScore, &st, &r.CreatedAt); scanErr != nil {
			return nil, fmt.Errorf("scan pending page: %w", scanErr)
		}
		r.MemoryType = memory.MemoryType(mt)
		r.Status = memory.MemoryStatus(st)
		results = append(results, &r)
	}
	if rowsErr := rows.Err(); rowsErr != nil {
		return nil, fmt.Errorf("get pending page rows: %w", rowsErr)
	}
	return results, nil
}

// OldestProposedCreatedAt returns MIN(created_at) over status='proposed'
// memories — the voter-observability probe behind
// sage_proposed_oldest_age_seconds. ok=false (zero time) when nothing is
// pending. Keep in lockstep with the SQLiteStore implementation.
func (s *PostgresStore) OldestProposedCreatedAt(ctx context.Context) (time.Time, bool, error) {
	var createdAt *time.Time // MIN over zero rows is NULL
	err := s.db.QueryRow(ctx,
		`SELECT MIN(created_at) FROM memories WHERE status = 'proposed'`).Scan(&createdAt)
	if err != nil {
		return time.Time{}, false, fmt.Errorf("oldest proposed: %w", err)
	}
	if createdAt == nil {
		return time.Time{}, false, nil
	}
	return *createdAt, true, nil
}

// ProposedPendingCount returns how many memories are still in status='proposed'
// (sage_proposed_pending_count). Keep in lockstep with the SQLiteStore
// implementation.
func (s *PostgresStore) ProposedPendingCount(ctx context.Context) (int, error) {
	var n int
	err := s.db.QueryRow(ctx,
		`SELECT COUNT(*) FROM memories WHERE status = 'proposed'`).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("proposed pending count: %w", err)
	}
	return n, nil
}

// GetScore retrieves a validator's score.
func (s *PostgresStore) GetScore(ctx context.Context, validatorID string) (*ValidatorScore, error) {
	row := s.db.QueryRow(ctx,
		`SELECT validator_id, weighted_sum, weight_denom, vote_count, expertise_vec,
			last_active_ts, current_weight, updated_at
		FROM validator_scores WHERE validator_id = $1`, validatorID)

	vs := &ValidatorScore{}
	err := row.Scan(&vs.ValidatorID, &vs.WeightedSum, &vs.WeightDenom, &vs.VoteCount,
		&vs.ExpertiseVec, &vs.LastActiveTS, &vs.CurrentWeight, &vs.UpdatedAt)
	if err != nil {
		if err == pgx.ErrNoRows {
			return nil, fmt.Errorf("validator score not found: %s", validatorID)
		}
		return nil, fmt.Errorf("get validator score: %w", err)
	}
	return vs, nil
}

// UpdateScore upserts a validator's score.
func (s *PostgresStore) UpdateScore(ctx context.Context, score *ValidatorScore) error {
	_, err := s.db.Exec(ctx,
		`INSERT INTO validator_scores (validator_id, weighted_sum, weight_denom, vote_count, expertise_vec,
			last_active_ts, current_weight, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		ON CONFLICT (validator_id) DO UPDATE SET
			weighted_sum = $2, weight_denom = $3, vote_count = $4, expertise_vec = $5,
			last_active_ts = $6, current_weight = $7, updated_at = $8`,
		score.ValidatorID, score.WeightedSum, score.WeightDenom, score.VoteCount,
		score.ExpertiseVec, score.LastActiveTS, score.CurrentWeight, score.UpdatedAt)
	if err != nil {
		return fmt.Errorf("update validator score: %w", err)
	}
	return nil
}

// GetAllScores retrieves all validator scores.
func (s *PostgresStore) GetAllScores(ctx context.Context) ([]*ValidatorScore, error) {
	rows, err := s.db.Query(ctx,
		`SELECT validator_id, weighted_sum, weight_denom, vote_count, expertise_vec,
			last_active_ts, current_weight, updated_at
		FROM validator_scores ORDER BY validator_id`)
	if err != nil {
		return nil, fmt.Errorf("get all scores: %w", err)
	}
	defer rows.Close()

	var scores []*ValidatorScore
	for rows.Next() {
		vs := &ValidatorScore{}
		if scanErr := rows.Scan(&vs.ValidatorID, &vs.WeightedSum, &vs.WeightDenom, &vs.VoteCount,
			&vs.ExpertiseVec, &vs.LastActiveTS, &vs.CurrentWeight, &vs.UpdatedAt); scanErr != nil {
			return nil, fmt.Errorf("scan validator score: %w", scanErr)
		}
		scores = append(scores, vs)
	}
	return scores, nil
}

// InsertEpochScore records an epoch score snapshot.
func (s *PostgresStore) InsertEpochScore(ctx context.Context, epoch *EpochScore) error {
	_, err := s.db.Exec(ctx,
		`INSERT INTO epoch_scores (epoch_num, block_height, validator_id, accuracy, domain_score,
			recency_score, corr_score, raw_weight, capped_weight, normalized_weight)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
		ON CONFLICT (epoch_num, validator_id) DO NOTHING`,
		epoch.EpochNum, epoch.BlockHeight, epoch.ValidatorID, epoch.Accuracy, epoch.DomainScore,
		epoch.RecencyScore, epoch.CorrScore, epoch.RawWeight, epoch.CappedWeight, epoch.NormalizedWeight)
	if err != nil {
		return fmt.Errorf("insert epoch score: %w", err)
	}
	return nil
}

// --- Federation Access Control ---

// InsertAccessGrant inserts an access grant into PostgreSQL.
func (s *PostgresStore) InsertAccessGrant(ctx context.Context, grant *AccessGrantEntry) error {
	_, err := s.db.Exec(ctx,
		`INSERT INTO access_grants (domain, grantee_id, granter_id, access_level, expires_at, created_height, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (domain, grantee_id, created_height) DO NOTHING`,
		grant.Domain, grant.GranteeID, grant.GranterID, grant.Level, grant.ExpiresAt, grant.CreatedHeight, grant.CreatedAt)
	if err != nil {
		return fmt.Errorf("insert access grant: %w", err)
	}
	return nil
}

// GetActiveGrants retrieves all non-revoked grants for an agent.
func (s *PostgresStore) GetActiveGrants(ctx context.Context, agentID string) ([]*AccessGrantEntry, error) {
	return s.getActiveGrants(ctx, agentID, 0, false)
}

func (s *PostgresStore) GetActiveGrantsBounded(ctx context.Context, agentID string, limit int) ([]*AccessGrantEntry, error) {
	return s.getActiveGrants(ctx, agentID, limit, true)
}

func (s *PostgresStore) getActiveGrants(ctx context.Context, agentID string, limit int, filterExpired bool) ([]*AccessGrantEntry, error) {
	query := `SELECT domain, grantee_id, granter_id, access_level, expires_at, created_height, created_at
		FROM access_grants
		WHERE grantee_id = $1 AND revoked_at IS NULL`
	args := []any{agentID}
	if filterExpired {
		query += ` AND (expires_at IS NULL OR expires_at > $2)`
		args = append(args, time.Now().UTC())
	}
	query += `
		ORDER BY created_at`
	if limit > 0 {
		query += fmt.Sprintf(" LIMIT $%d", len(args)+1)
		args = append(args, limit)
	}
	rows, err := s.db.Query(ctx,
		query, args...)
	if err != nil {
		return nil, fmt.Errorf("get active grants: %w", err)
	}
	defer rows.Close()

	var grants []*AccessGrantEntry
	for rows.Next() {
		g := &AccessGrantEntry{}
		if scanErr := rows.Scan(&g.Domain, &g.GranteeID, &g.GranterID, &g.Level, &g.ExpiresAt, &g.CreatedHeight, &g.CreatedAt); scanErr != nil {
			return nil, fmt.Errorf("scan grant: %w", scanErr)
		}
		grants = append(grants, g)
	}
	return grants, nil
}

// RevokeGrant marks a grant as revoked.
func (s *PostgresStore) RevokeGrant(ctx context.Context, domain, granteeID string, height int64) error {
	_, err := s.db.Exec(ctx,
		`UPDATE access_grants SET revoked_at = NOW()
		WHERE domain = $1 AND grantee_id = $2 AND revoked_at IS NULL`,
		domain, granteeID)
	if err != nil {
		return fmt.Errorf("revoke grant: %w", err)
	}
	return nil
}

// InsertAccessRequest inserts an access request into PostgreSQL.
func (s *PostgresStore) InsertAccessRequest(ctx context.Context, req *AccessRequestEntry) error {
	_, err := s.db.Exec(ctx,
		`INSERT INTO access_requests (request_id, requester_id, target_domain, justification, status, created_height, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (request_id) DO NOTHING`,
		req.RequestID, req.RequesterID, req.TargetDomain, req.Justification, req.Status, req.CreatedHeight, req.CreatedAt)
	if err != nil {
		return fmt.Errorf("insert access request: %w", err)
	}
	return nil
}

// UpdateAccessRequestStatus updates the status of an access request.
func (s *PostgresStore) UpdateAccessRequestStatus(ctx context.Context, requestID, status string, height int64) error {
	_, err := s.db.Exec(ctx,
		`UPDATE access_requests SET status = $2, resolved_height = $3 WHERE request_id = $1`,
		requestID, status, height)
	if err != nil {
		return fmt.Errorf("update access request status: %w", err)
	}
	return nil
}

// InsertAccessLog inserts an audit log entry into PostgreSQL.
func (s *PostgresStore) InsertAccessLog(ctx context.Context, log *AccessLogEntry) error {
	_, err := s.db.Exec(ctx,
		`INSERT INTO access_logs (agent_id, domain, action, memory_ids, block_height, created_at)
		VALUES ($1, $2, $3, $4, $5, $6)`,
		log.AgentID, log.Domain, log.Action, log.MemoryIDs, log.BlockHeight, log.CreatedAt)
	if err != nil {
		return fmt.Errorf("insert access log: %w", err)
	}
	return nil
}

// InsertDomain inserts a domain registry entry into PostgreSQL.
func (s *PostgresStore) InsertDomain(ctx context.Context, domain *DomainEntry) error {
	_, err := s.db.Exec(ctx,
		`INSERT INTO domain_registry (domain_name, owner_agent_id, parent_domain, description, created_height, created_at)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (domain_name) DO NOTHING`,
		domain.DomainName, domain.OwnerAgentID, domain.ParentDomain, domain.Description, domain.CreatedHeight, domain.CreatedAt)
	if err != nil {
		return fmt.Errorf("insert domain: %w", err)
	}
	return nil
}

// GetDomain retrieves a domain registry entry from PostgreSQL.
func (s *PostgresStore) GetDomain(ctx context.Context, name string) (*DomainEntry, error) {
	row := s.db.QueryRow(ctx,
		`SELECT domain_name, owner_agent_id, parent_domain, description, created_height, created_at
		FROM domain_registry WHERE domain_name = $1`, name)

	d := &DomainEntry{}
	var parentDomain, description *string
	err := row.Scan(&d.DomainName, &d.OwnerAgentID, &parentDomain, &description, &d.CreatedHeight, &d.CreatedAt)
	if err != nil {
		if err == pgx.ErrNoRows {
			return nil, fmt.Errorf("domain not found: %s", name)
		}
		return nil, fmt.Errorf("get domain: %w", err)
	}
	if parentDomain != nil {
		d.ParentDomain = *parentDomain
	}
	if description != nil {
		d.Description = *description
	}
	return d, nil
}

// --- Organization / Federation / Classification ---

// InsertOrg inserts an organization into PostgreSQL.
func (s *PostgresStore) InsertOrg(ctx context.Context, org *OrgEntry) error {
	_, err := s.db.Exec(ctx,
		`INSERT INTO organizations (org_id, name, description, admin_agent_id, created_height, created_at)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (org_id) DO NOTHING`,
		org.OrgID, org.Name, org.Description, org.AdminAgentID, org.CreatedHeight, org.CreatedAt)
	if err != nil {
		return fmt.Errorf("insert org: %w", err)
	}
	return nil
}

// GetOrg retrieves an organization from PostgreSQL.
func (s *PostgresStore) GetOrg(ctx context.Context, orgID string) (*OrgEntry, error) {
	row := s.db.QueryRow(ctx,
		`SELECT org_id, name, description, admin_agent_id, created_height, created_at
		FROM organizations WHERE org_id = $1`, orgID)

	o := &OrgEntry{}
	var description *string
	err := row.Scan(&o.OrgID, &o.Name, &description, &o.AdminAgentID, &o.CreatedHeight, &o.CreatedAt)
	if err != nil {
		if err == pgx.ErrNoRows {
			return nil, fmt.Errorf("org not found: %s", orgID)
		}
		return nil, fmt.Errorf("get org: %w", err)
	}
	if description != nil {
		o.Description = *description
	}
	return o, nil
}

// InsertOrgMember inserts an org member into PostgreSQL.
func (s *PostgresStore) InsertOrgMember(ctx context.Context, member *OrgMemberEntry) error {
	_, err := s.db.Exec(ctx,
		`INSERT INTO org_members (org_id, agent_id, clearance, role, created_height, created_at)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (org_id, agent_id) DO NOTHING`,
		member.OrgID, member.AgentID, int16(member.Clearance), member.Role, member.CreatedHeight, member.CreatedAt)
	if err != nil {
		return fmt.Errorf("insert org member: %w", err)
	}
	return nil
}

// RemoveOrgMember marks a member as removed.
func (s *PostgresStore) RemoveOrgMember(ctx context.Context, orgID, agentID string, height int64) error {
	_, err := s.db.Exec(ctx,
		`UPDATE org_members SET removed_at = NOW()
		WHERE org_id = $1 AND agent_id = $2 AND removed_at IS NULL`,
		orgID, agentID)
	if err != nil {
		return fmt.Errorf("remove org member: %w", err)
	}
	return nil
}

// UpdateMemberClearance updates a member's clearance level.
func (s *PostgresStore) UpdateMemberClearance(ctx context.Context, orgID, agentID string, clearance ClearanceLevel) error {
	_, err := s.db.Exec(ctx,
		`UPDATE org_members SET clearance = $3
		WHERE org_id = $1 AND agent_id = $2 AND removed_at IS NULL`,
		orgID, agentID, int16(clearance))
	if err != nil {
		return fmt.Errorf("update member clearance: %w", err)
	}
	return nil
}

// GetOrgMembers retrieves all active members of an organization.
func (s *PostgresStore) GetOrgMembers(ctx context.Context, orgID string) ([]*OrgMemberEntry, error) {
	rows, err := s.db.Query(ctx,
		`SELECT org_id, agent_id, clearance, role, created_height, created_at
		FROM org_members WHERE org_id = $1 AND removed_at IS NULL
		ORDER BY created_at`, orgID)
	if err != nil {
		return nil, fmt.Errorf("get org members: %w", err)
	}
	defer rows.Close()

	var members []*OrgMemberEntry
	for rows.Next() {
		m := &OrgMemberEntry{}
		var clearance int16
		if scanErr := rows.Scan(&m.OrgID, &m.AgentID, &clearance, &m.Role, &m.CreatedHeight, &m.CreatedAt); scanErr != nil {
			return nil, fmt.Errorf("scan org member: %w", scanErr)
		}
		m.Clearance = ClearanceLevel(clearance) // #nosec G115 -- clearance is 0-4
		members = append(members, m)
	}
	return members, nil
}

// InsertFederation inserts a federation agreement into PostgreSQL.
func (s *PostgresStore) InsertFederation(ctx context.Context, fed *FederationEntry) error {
	_, err := s.db.Exec(ctx,
		`INSERT INTO federations (federation_id, proposer_org_id, target_org_id, allowed_domains, allowed_depts,
			max_clearance, expires_at, requires_approval, status, created_height, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
		ON CONFLICT (federation_id) DO NOTHING`,
		fed.FederationID, fed.ProposerOrgID, fed.TargetOrgID, fed.AllowedDomains, fed.AllowedDepts,
		int16(fed.MaxClearance), fed.ExpiresAt, fed.RequiresApproval, fed.Status,
		fed.CreatedHeight, fed.CreatedAt)
	if err != nil {
		return fmt.Errorf("insert federation: %w", err)
	}
	return nil
}

// GetFederation retrieves a federation agreement from PostgreSQL.
func (s *PostgresStore) GetFederation(ctx context.Context, federationID string) (*FederationEntry, error) {
	row := s.db.QueryRow(ctx,
		`SELECT federation_id, proposer_org_id, target_org_id, allowed_domains, allowed_depts,
			max_clearance, expires_at, requires_approval, status, created_height,
			approved_height, created_at, revoked_at
		FROM federations WHERE federation_id = $1`, federationID)

	f := &FederationEntry{}
	var maxClearance int16
	err := row.Scan(&f.FederationID, &f.ProposerOrgID, &f.TargetOrgID, &f.AllowedDomains, &f.AllowedDepts,
		&maxClearance, &f.ExpiresAt, &f.RequiresApproval, &f.Status, &f.CreatedHeight,
		&f.ApprovedHeight, &f.CreatedAt, &f.RevokedAt)
	if err != nil {
		if err == pgx.ErrNoRows {
			return nil, fmt.Errorf("federation not found: %s", federationID)
		}
		return nil, fmt.Errorf("get federation: %w", err)
	}
	f.MaxClearance = ClearanceLevel(maxClearance) // #nosec G115 -- clearance is 0-4
	return f, nil
}

// ApproveFederation marks a federation as active with an approved height.
func (s *PostgresStore) ApproveFederation(ctx context.Context, federationID string, height int64) error {
	_, err := s.db.Exec(ctx,
		`UPDATE federations SET status = 'active', approved_height = $2
		WHERE federation_id = $1 AND status = 'proposed'`,
		federationID, height)
	if err != nil {
		return fmt.Errorf("approve federation: %w", err)
	}
	return nil
}

// RevokeFederation marks a federation as revoked.
func (s *PostgresStore) RevokeFederation(ctx context.Context, federationID string, height int64) error {
	_, err := s.db.Exec(ctx,
		`UPDATE federations SET status = 'revoked', revoked_at = NOW()
		WHERE federation_id = $1 AND status = 'active'`,
		federationID)
	if err != nil {
		return fmt.Errorf("revoke federation: %w", err)
	}
	return nil
}

// GetActiveFederations retrieves all active federations for an org (as proposer or target).
func (s *PostgresStore) GetActiveFederations(ctx context.Context, orgID string) ([]*FederationEntry, error) {
	rows, err := s.db.Query(ctx,
		`SELECT federation_id, proposer_org_id, target_org_id, allowed_domains, allowed_depts,
			max_clearance, expires_at, requires_approval, status, created_height,
			approved_height, created_at, revoked_at
		FROM federations
		WHERE (proposer_org_id = $1 OR target_org_id = $1) AND status IN ('active', 'proposed')
		ORDER BY created_at`, orgID)
	if err != nil {
		return nil, fmt.Errorf("get active federations: %w", err)
	}
	defer rows.Close()

	var feds []*FederationEntry
	for rows.Next() {
		f := &FederationEntry{}
		var maxClearance int16
		if scanErr := rows.Scan(&f.FederationID, &f.ProposerOrgID, &f.TargetOrgID, &f.AllowedDomains, &f.AllowedDepts,
			&maxClearance, &f.ExpiresAt, &f.RequiresApproval, &f.Status, &f.CreatedHeight,
			&f.ApprovedHeight, &f.CreatedAt, &f.RevokedAt); scanErr != nil {
			return nil, fmt.Errorf("scan federation: %w", scanErr)
		}
		f.MaxClearance = ClearanceLevel(maxClearance) // #nosec G115 -- clearance is 0-4
		feds = append(feds, f)
	}
	return feds, nil
}

// --- Department methods ---

// InsertDept inserts a department into PostgreSQL.
func (s *PostgresStore) InsertDept(ctx context.Context, dept *DeptEntry) error {
	_, err := s.db.Exec(ctx,
		`INSERT INTO departments (dept_id, org_id, dept_name, description, parent_dept, created_height)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT DO NOTHING`,
		dept.DeptID, dept.OrgID, dept.DeptName, dept.Description, dept.ParentDept, dept.CreatedHeight)
	if err != nil {
		return fmt.Errorf("insert dept: %w", err)
	}
	return nil
}

// GetDept retrieves a department by org and dept ID.
func (s *PostgresStore) GetDept(ctx context.Context, orgID, deptID string) (*DeptEntry, error) {
	row := s.db.QueryRow(ctx,
		`SELECT dept_id, org_id, dept_name, description, parent_dept, created_height, created_at
		FROM departments WHERE org_id = $1 AND dept_id = $2`, orgID, deptID)

	d := &DeptEntry{}
	var description, parentDept *string
	err := row.Scan(&d.DeptID, &d.OrgID, &d.DeptName, &description, &parentDept, &d.CreatedHeight, &d.CreatedAt)
	if err != nil {
		if err == pgx.ErrNoRows {
			return nil, fmt.Errorf("dept not found: %s/%s", orgID, deptID)
		}
		return nil, fmt.Errorf("get dept: %w", err)
	}
	if description != nil {
		d.Description = *description
	}
	if parentDept != nil {
		d.ParentDept = *parentDept
	}
	return d, nil
}

// GetOrgDepts retrieves all departments for an organization.
func (s *PostgresStore) GetOrgDepts(ctx context.Context, orgID string) ([]*DeptEntry, error) {
	rows, err := s.db.Query(ctx,
		`SELECT dept_id, org_id, dept_name, description, parent_dept, created_height, created_at
		FROM departments WHERE org_id = $1 ORDER BY dept_name`, orgID)
	if err != nil {
		return nil, fmt.Errorf("get org depts: %w", err)
	}
	defer rows.Close()

	var depts []*DeptEntry
	for rows.Next() {
		d := &DeptEntry{}
		var description, parentDept *string
		if scanErr := rows.Scan(&d.DeptID, &d.OrgID, &d.DeptName, &description, &parentDept, &d.CreatedHeight, &d.CreatedAt); scanErr != nil {
			return nil, fmt.Errorf("scan dept: %w", scanErr)
		}
		if description != nil {
			d.Description = *description
		}
		if parentDept != nil {
			d.ParentDept = *parentDept
		}
		depts = append(depts, d)
	}
	return depts, nil
}

// InsertDeptMember inserts a department member into PostgreSQL.
func (s *PostgresStore) InsertDeptMember(ctx context.Context, member *DeptMemberEntry) error {
	_, err := s.db.Exec(ctx,
		`INSERT INTO dept_members (org_id, dept_id, agent_id, clearance, role, created_height, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT DO NOTHING`,
		member.OrgID, member.DeptID, member.AgentID, int16(member.Clearance), member.Role, member.CreatedHeight, member.CreatedAt)
	if err != nil {
		return fmt.Errorf("insert dept member: %w", err)
	}
	return nil
}

// RemoveDeptMember soft-deletes a department member.
func (s *PostgresStore) RemoveDeptMember(ctx context.Context, orgID, deptID, agentID string, height int64) error {
	_, err := s.db.Exec(ctx,
		`UPDATE dept_members SET removed_at = NOW()
		WHERE org_id = $1 AND dept_id = $2 AND agent_id = $3 AND removed_at IS NULL`,
		orgID, deptID, agentID)
	if err != nil {
		return fmt.Errorf("remove dept member: %w", err)
	}
	return nil
}

// GetDeptMembers retrieves all active members of a department.
func (s *PostgresStore) GetDeptMembers(ctx context.Context, orgID, deptID string) ([]*DeptMemberEntry, error) {
	rows, err := s.db.Query(ctx,
		`SELECT org_id, dept_id, agent_id, clearance, role, created_height, created_at
		FROM dept_members WHERE org_id = $1 AND dept_id = $2 AND removed_at IS NULL
		ORDER BY created_at`, orgID, deptID)
	if err != nil {
		return nil, fmt.Errorf("get dept members: %w", err)
	}
	defer rows.Close()

	var members []*DeptMemberEntry
	for rows.Next() {
		m := &DeptMemberEntry{}
		var clearance int16
		if scanErr := rows.Scan(&m.OrgID, &m.DeptID, &m.AgentID, &clearance, &m.Role, &m.CreatedHeight, &m.CreatedAt); scanErr != nil {
			return nil, fmt.Errorf("scan dept member: %w", scanErr)
		}
		m.Clearance = ClearanceLevel(clearance) // #nosec G115 -- clearance is 0-4
		members = append(members, m)
	}
	return members, nil
}

// UpdateDeptMemberClearance updates a department member's clearance level.
func (s *PostgresStore) UpdateDeptMemberClearance(ctx context.Context, orgID, deptID, agentID string, clearance ClearanceLevel) error {
	_, err := s.db.Exec(ctx,
		`UPDATE dept_members SET clearance = $4
		WHERE org_id = $1 AND dept_id = $2 AND agent_id = $3 AND removed_at IS NULL`,
		orgID, deptID, agentID, int16(clearance))
	if err != nil {
		return fmt.Errorf("update dept member clearance: %w", err)
	}
	return nil
}

// UpdateMemoryClassification updates a memory's classification level.
func (s *PostgresStore) UpdateMemoryClassification(ctx context.Context, memoryID string, classification ClearanceLevel) error {
	_, err := s.db.Exec(ctx,
		`UPDATE memories SET classification = $2 WHERE memory_id = $1`,
		memoryID, int16(classification))
	if err != nil {
		return fmt.Errorf("update memory classification: %w", err)
	}
	return nil
}

// GetMemoryClassificationLocal reads the off-chain mirror used by task and
// memory authorization checks. It intentionally does not fall back to a
// default: a missing row or unavailable mirror must fail closed.
func (s *PostgresStore) GetMemoryClassificationLocal(ctx context.Context, memoryID string) (int, error) {
	var classification int
	if err := s.db.QueryRow(ctx,
		`SELECT classification FROM memories WHERE memory_id = $1`, memoryID,
	).Scan(&classification); err != nil {
		return 0, fmt.Errorf("get memory classification: %w", err)
	}
	return classification, nil
}

// ListMemories returns memories matching the given filters with pagination.
func (s *PostgresStore) ListMemories(ctx context.Context, opts ListOptions) ([]*memory.MemoryRecord, int, error) {
	if opts.Limit <= 0 {
		opts.Limit = 50
	}

	countQuery := `SELECT COUNT(*) FROM memories WHERE 1=1`
	query := `SELECT memory_id, submitting_agent, content, content_hash,
		memory_type, domain_tag, provider, confidence_score, status, parent_hash, created_at,
		committed_at, deprecated_at FROM memories WHERE 1=1`
	var args []any
	argIdx := 1

	if opts.DomainTag != "" {
		filter := fmt.Sprintf(" AND domain_tag = $%d", argIdx)
		query += filter
		countQuery += filter
		args = append(args, opts.DomainTag)
		argIdx++
	}
	for _, prefix := range opts.ExcludeDomainPrefixes {
		if prefix == "" {
			continue
		}
		filter := fmt.Sprintf(" AND LOWER(domain_tag) NOT LIKE $%d", argIdx)
		query += filter
		countQuery += filter
		args = append(args, strings.ToLower(prefix)+"%")
		argIdx++
	}
	if opts.Provider != "" {
		filter := fmt.Sprintf(" AND (provider = $%d OR provider = '' OR memory_type = 'fact')", argIdx)
		query += filter
		countQuery += filter
		args = append(args, opts.Provider)
		argIdx++
	}
	switch {
	case opts.Status == "active":
		// Match SQLite's shared ListMemories contract: "active" means every
		// lifecycle state except deprecated/audit-only.
		query += " AND status != 'deprecated'"
		countQuery += " AND status != 'deprecated'"
	case opts.Status != "":
		filter := fmt.Sprintf(" AND status = $%d", argIdx)
		query += filter
		countQuery += filter
		args = append(args, opts.Status)
		argIdx++
	}
	if opts.SubmittingAgent != "" {
		filter := fmt.Sprintf(" AND submitting_agent = $%d", argIdx)
		query += filter
		countQuery += filter
		args = append(args, opts.SubmittingAgent)
		argIdx++
	}
	if len(opts.SubmittingAgents) > 0 {
		placeholders := make([]string, len(opts.SubmittingAgents))
		for i, a := range opts.SubmittingAgents {
			placeholders[i] = fmt.Sprintf("$%d", argIdx)
			args = append(args, a)
			argIdx++
		}
		filter := " AND submitting_agent IN (" + strings.Join(placeholders, ",") + ")"
		query += filter
		countQuery += filter
	}
	if opts.Tag != "" {
		filter := fmt.Sprintf(" AND EXISTS (SELECT 1 FROM memory_tags mt WHERE mt.memory_id = memories.memory_id AND mt.tag = $%d)", argIdx)
		query += filter
		countQuery += filter
		args = append(args, opts.Tag)
		argIdx++
	}
	if opts.CreatedFrom != "" {
		filter := fmt.Sprintf(" AND created_at >= $%d", argIdx)
		query += filter
		countQuery += filter
		args = append(args, opts.CreatedFrom)
		argIdx++
	}
	if opts.CreatedTo != "" {
		filter := fmt.Sprintf(" AND created_at <= $%d", argIdx)
		query += filter
		countQuery += filter
		args = append(args, opts.CreatedTo)
		argIdx++
	}
	if opts.ExcludeTainted {
		filter := " AND NOT EXISTS (SELECT 1 FROM memory_taint_mirror tm WHERE tm.memory_id = memories.memory_id)"
		query += filter
		countQuery += filter
	}

	switch opts.Sort {
	case "oldest":
		query += " ORDER BY created_at ASC"
	case "confidence":
		query += " ORDER BY confidence_score DESC"
	default:
		query += " ORDER BY created_at DESC"
	}
	if opts.StablePaging {
		query += ", memory_id ASC"
	}

	query += fmt.Sprintf(" LIMIT $%d OFFSET $%d", argIdx, argIdx+1)
	queryArgs := append(args, opts.Limit, opts.Offset)

	var total int
	if !opts.SkipTotal {
		if err := s.db.QueryRow(ctx, countQuery, args...).Scan(&total); err != nil {
			return nil, 0, fmt.Errorf("count memories: %w", err)
		}
	}

	rows, err := s.db.Query(ctx, query, queryArgs...)
	if err != nil {
		return nil, 0, fmt.Errorf("list memories: %w", err)
	}
	defer rows.Close()

	results := make([]*memory.MemoryRecord, 0)
	for rows.Next() {
		var r memory.MemoryRecord
		var mt, st string
		var parentHash *string
		if scanErr := rows.Scan(&r.MemoryID, &r.SubmittingAgent, &r.Content, &r.ContentHash,
			&mt, &r.DomainTag, &r.Provider, &r.ConfidenceScore, &st, &parentHash,
			&r.CreatedAt, &r.CommittedAt, &r.DeprecatedAt); scanErr != nil {
			return nil, 0, fmt.Errorf("scan memory: %w", scanErr)
		}
		r.MemoryType = memory.MemoryType(mt)
		r.Status = memory.MemoryStatus(st)
		if parentHash != nil {
			r.ParentHash = *parentHash
		}
		results = append(results, &r)
	}
	return results, total, nil
}

// GetStats returns aggregate statistics about stored memories.
func (s *PostgresStore) GetStats(ctx context.Context) (*StoreStats, error) {
	return s.getStats(ctx, nil)
}

// GetStatsExcludingDomainPrefixes is the presentation-safe aggregate variant.
// The complete GetStats contract remains unchanged for audit/internal callers.
func (s *PostgresStore) GetStatsExcludingDomainPrefixes(ctx context.Context, prefixes []string) (*StoreStats, error) {
	return s.getStats(ctx, prefixes)
}

func (s *PostgresStore) getStats(ctx context.Context, excludedPrefixes []string) (*StoreStats, error) {
	stats := &StoreStats{
		ByDomain: make(map[string]int),
		ByStatus: make(map[string]int),
	}
	excludedSQL := ""
	excludedArgs := make([]any, 0, len(excludedPrefixes))
	for _, prefix := range excludedPrefixes {
		if prefix == "" {
			continue
		}
		excludedArgs = append(excludedArgs, strings.ToLower(prefix)+"%")
		excludedSQL += fmt.Sprintf(" AND LOWER(domain_tag) NOT LIKE $%d", len(excludedArgs))
	}

	// Totals exclude deprecated memories; status counts and last activity below
	// retain the full audit history, matching SQLite's aggregate contract.
	if err := s.db.QueryRow(ctx,
		`SELECT COUNT(*) FROM memories WHERE status != 'deprecated'`+excludedSQL,
		excludedArgs...,
	).Scan(&stats.TotalMemories); err != nil {
		return nil, fmt.Errorf("count total: %w", err)
	}

	rows, err := s.db.Query(ctx,
		`SELECT domain_tag, COUNT(*) FROM memories WHERE status != 'deprecated'`+excludedSQL+` GROUP BY domain_tag`,
		excludedArgs...,
	)
	if err != nil {
		return nil, fmt.Errorf("count by domain: %w", err)
	}
	for rows.Next() {
		var domain string
		var count int
		if scanErr := rows.Scan(&domain, &count); scanErr != nil {
			rows.Close()
			return nil, fmt.Errorf("scan domain count: %w", scanErr)
		}
		stats.ByDomain[domain] = count
	}
	rows.Close()

	rows, err = s.db.Query(ctx,
		`SELECT status, COUNT(*) FROM memories WHERE 1=1`+excludedSQL+` GROUP BY status`,
		excludedArgs...,
	)
	if err != nil {
		return nil, fmt.Errorf("count by status: %w", err)
	}
	for rows.Next() {
		var status string
		var count int
		if scanErr := rows.Scan(&status, &count); scanErr != nil {
			rows.Close()
			return nil, fmt.Errorf("scan status count: %w", scanErr)
		}
		stats.ByStatus[status] = count
	}
	rows.Close()

	row := s.db.QueryRow(ctx,
		`SELECT MAX(created_at) FROM memories WHERE 1=1`+excludedSQL,
		excludedArgs...,
	)
	var lastActivity *time.Time
	if scanErr := row.Scan(&lastActivity); scanErr == nil {
		stats.LastActivity = lastActivity
	}

	return stats, nil
}

// GetTimeline returns memory counts aggregated by time periods.
func (s *PostgresStore) GetTimeline(ctx context.Context, from, to time.Time, domain string, bucket string) ([]TimelineBucket, error) {
	return s.getTimeline(ctx, from, to, domain, bucket, nil)
}

func (s *PostgresStore) FormatTimelinePeriod(at time.Time, bucket string) string {
	at = at.UTC()
	switch bucket {
	case "hour":
		return at.Truncate(time.Hour).Format(time.RFC3339)
	case "week":
		weekday := (int(at.Weekday()) + 6) % 7
		return time.Date(at.Year(), at.Month(), at.Day(), 0, 0, 0, 0, time.UTC).
			AddDate(0, 0, -weekday).Format(time.RFC3339)
	case "month":
		return time.Date(at.Year(), at.Month(), 1, 0, 0, 0, 0, time.UTC).
			Format(time.RFC3339)
	default:
		return time.Date(at.Year(), at.Month(), at.Day(), 0, 0, 0, 0, time.UTC).
			Format(time.RFC3339)
	}
}

func (s *PostgresStore) GetTimelineExcludingDomainPrefixes(
	ctx context.Context,
	from, to time.Time,
	domain, bucket string,
	prefixes []string,
) ([]TimelineBucket, error) {
	return s.getTimeline(ctx, from, to, domain, bucket, prefixes)
}

func (s *PostgresStore) getTimeline(
	ctx context.Context,
	from, to time.Time,
	domain, bucket string,
	excludedPrefixes []string,
) ([]TimelineBucket, error) {
	trunc := "day"
	switch bucket {
	case "hour":
		trunc = "hour"
	case "week":
		trunc = "week"
	case "month":
		trunc = "month"
	}

	query := fmt.Sprintf(`SELECT date_trunc('%s', created_at) AS period, COUNT(*)
		FROM memories WHERE created_at >= $1 AND created_at <= $2`, trunc)
	args := []any{from, to}
	argIdx := 3

	if domain != "" {
		query += fmt.Sprintf(" AND domain_tag = $%d", argIdx)
		args = append(args, domain)
		argIdx++
	}
	for _, prefix := range excludedPrefixes {
		if prefix == "" {
			continue
		}
		query += fmt.Sprintf(" AND LOWER(domain_tag) NOT LIKE $%d", argIdx)
		args = append(args, strings.ToLower(prefix)+"%")
		argIdx++
	}

	query += ` GROUP BY period ORDER BY period`

	rows, err := s.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("get timeline: %w", err)
	}
	defer rows.Close()

	buckets := make([]TimelineBucket, 0)
	for rows.Next() {
		var period time.Time
		var count int
		if scanErr := rows.Scan(&period, &count); scanErr != nil {
			return nil, fmt.Errorf("scan timeline: %w", scanErr)
		}
		buckets = append(buckets, TimelineBucket{
			Period: period.Format(time.RFC3339),
			Count:  count,
			Domain: domain,
		})
	}
	return buckets, nil
}

// DeleteMemory soft-deletes a memory by setting status to deprecated.
func (s *PostgresStore) DeleteMemory(ctx context.Context, memoryID string) error {
	_, err := s.db.Exec(ctx,
		`UPDATE memories SET status = 'deprecated', deprecated_at = NOW() WHERE memory_id = $1`,
		memoryID)
	if err != nil {
		return fmt.Errorf("delete memory: %w", err)
	}
	return nil
}

// UpdateDomainTag updates the domain tag of a memory.
func (s *PostgresStore) UpdateDomainTag(ctx context.Context, memoryID string, domain string) error {
	_, err := s.db.Exec(ctx,
		`UPDATE memories SET domain_tag = $2 WHERE memory_id = $1`,
		memoryID, domain)
	if err != nil {
		return fmt.Errorf("update domain tag: %w", err)
	}
	return nil
}

// SetTaskAssignee updates only the basic assignment fields. Dashboard callers
// use AssignTaskAndNotify so the transition and its durable notice are atomic.
func (s *PostgresStore) SetTaskAssignee(ctx context.Context, memoryID, assignee string) error {
	return changeTask(ctx, s, memoryID, "set_assignee", "", func(tx OffchainStore) error { return tx.(*PostgresStore).setTaskAssignee(ctx, memoryID, assignee) })
}

func (s *PostgresStore) setTaskAssignee(ctx context.Context, memoryID, assignee string) error {
	result, err := s.db.Exec(ctx, `UPDATE memories
		SET assignee = $2, task_picked_up_by = '', task_picked_up_at = NULL
		WHERE memory_id = $1 AND memory_type = 'task'`, memoryID, assignee)
	if err != nil {
		return fmt.Errorf("set task assignee: %w", err)
	}
	if result.RowsAffected() == 0 {
		return fmt.Errorf("task not found: %s", memoryID)
	}
	return nil
}

func (s *PostgresStore) ClaimTask(ctx context.Context, memoryID, agentID string) (bool, error) {
	var out bool
	err := changeTask(ctx, s, memoryID, "pickup", agentID, func(tx OffchainStore) error {
		var e error
		out, e = tx.(*PostgresStore).claimTask(ctx, memoryID, agentID)
		return e
	})
	if err == ErrMemoryNotFound {
		return false, nil
	}
	return out && err == nil, err
}

func (s *PostgresStore) claimTask(ctx context.Context, memoryID, agentID string) (bool, error) {
	result, err := s.db.Exec(ctx, `UPDATE memories m
		SET assignee = $2, task_status = 'in_progress',
		    task_board_position = CASE WHEN m.task_status != 'in_progress' THEN 0 ELSE m.task_board_position END,
		    task_status_updated_at = CASE WHEN m.task_status != 'in_progress' THEN NOW() ELSE m.task_status_updated_at END,
		    task_picked_up_by = CASE
		      WHEN COALESCE(m.assignee, '') = '' THEN $2
		      WHEN COALESCE(m.task_picked_up_by, '') = '' THEN $2
		      ELSE m.task_picked_up_by END,
		    task_picked_up_at = CASE
		      WHEN COALESCE(m.assignee, '') = '' OR m.task_picked_up_at IS NULL THEN NOW()
		      ELSE m.task_picked_up_at END
		FROM agents a
		WHERE m.memory_id = $1 AND m.memory_type = 'task'
		  AND m.status != 'deprecated'
		  AND m.task_status IN ('planned','in_progress')
		  AND m.task_requires_handoff = FALSE
		  AND m.assignee = $2
		  AND a.agent_id = $2 AND a.status = 'active' AND a.removed_at IS NULL`, memoryID, agentID)
	if err != nil {
		return false, fmt.Errorf("claim task: %w", err)
	}
	return result.RowsAffected() > 0, nil
}

func (s *PostgresStore) UpdateTaskStatus(ctx context.Context, memoryID string, taskStatus memory.TaskStatus) error {
	return changeTask(ctx, s, memoryID, "board_status", "", func(tx OffchainStore) error { return tx.(*PostgresStore).updateTaskStatus(ctx, memoryID, taskStatus) })
}

func (s *PostgresStore) updateTaskStatus(ctx context.Context, memoryID string, taskStatus memory.TaskStatus) error {
	terminal := taskStatus == memory.TaskStatusDone || taskStatus == memory.TaskStatusDropped
	query := `UPDATE memories SET
		task_requires_handoff = CASE WHEN task_status IN ('done','dropped') THEN TRUE ELSE task_requires_handoff END,
		assignee = CASE WHEN task_status IN ('done','dropped') AND $2 IN ('planned','in_progress') THEN '' ELSE assignee END,
		task_board_position = CASE WHEN task_status != $2 THEN 0 ELSE task_board_position END,
		task_status_updated_at = CASE WHEN task_status != $2 THEN NOW() ELSE task_status_updated_at END,
		task_status = $2 WHERE memory_id = $1 AND memory_type = 'task' AND status != 'deprecated'
		AND ($2 != 'in_progress' OR (task_status NOT IN ('done','dropped') AND COALESCE(assignee, '') != ''))`
	if terminal {
		query = `UPDATE memories SET task_status = $2,
			task_board_position = CASE WHEN task_status != $2 THEN 0 ELSE task_board_position END,
			task_status_updated_at = CASE WHEN task_status != $2 THEN NOW() ELSE task_status_updated_at END,
			task_assignment_version = task_assignment_version + CASE WHEN COALESCE(assignee, '') != '' THEN 1 ELSE 0 END,
			assignee = CASE WHEN COALESCE(assignee, '') != '' THEN assignee
			  WHEN COALESCE(task_picked_up_by, '') != '' THEN task_picked_up_by
			  WHEN EXISTS (SELECT 1 FROM agents a WHERE a.agent_id = memories.submitting_agent) THEN submitting_agent
			  ELSE '' END,
			task_requires_handoff = TRUE
			WHERE memory_id = $1 AND memory_type = 'task' AND status != 'deprecated'`
	}
	result, err := s.db.Exec(ctx, query, memoryID, string(taskStatus))
	if err != nil {
		return fmt.Errorf("update task status: %w", err)
	}
	if result.RowsAffected() == 0 {
		return fmt.Errorf("task not found, deprecated, or in_progress requires an assignee: %s", memoryID)
	}
	if terminal {
		if _, err := s.db.Exec(ctx, `UPDATE agent_notifications SET state = 'superseded'
			WHERE task_id = $1 AND state = 'unread'`, memoryID); err != nil {
			return fmt.Errorf("supersede terminal task notifications: %w", err)
		}
	}
	return nil
}

// AssignTaskAndNotify atomically updates assignment state and creates the
// generation-bound one-way inbox notice. Row locking makes A→B→A transitions
// monotonic under concurrent dashboard requests.
func (s *PostgresStore) AssignTaskAndNotify(ctx context.Context, memoryID, assignee string) (*TaskAssignmentResult, error) {
	var out *TaskAssignmentResult
	err := changeTask(ctx, s, memoryID, "assignment", "", func(tx OffchainStore) error {
		var e error
		out, e = tx.(*PostgresStore).assignTaskAndNotify(ctx, memoryID, assignee)
		return e
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (s *PostgresStore) assignTaskAndNotify(ctx context.Context, memoryID, assignee string) (*TaskAssignmentResult, error) {
	if assignee != "" {
		var active int
		if err := s.db.QueryRow(ctx, `SELECT COUNT(*) FROM agents
			WHERE agent_id = $1 AND status = 'active' AND removed_at IS NULL`, assignee).Scan(&active); err != nil {
			return nil, fmt.Errorf("validate task assignee: %w", err)
		}
		if active != 1 {
			return nil, fmt.Errorf("choose an active registered agent")
		}
	}
	var current, domain, taskStatus, memoryStatus string
	var version int64
	err := s.db.QueryRow(ctx, `SELECT COALESCE(assignee, ''), task_assignment_version,
		domain_tag, COALESCE(task_status, ''), status
		FROM memories WHERE memory_id = $1 AND memory_type = 'task' FOR UPDATE`, memoryID).
		Scan(&current, &version, &domain, &taskStatus, &memoryStatus)
	if err == pgx.ErrNoRows {
		return nil, fmt.Errorf("task not found: %s", memoryID)
	}
	if err != nil {
		return nil, fmt.Errorf("read task assignment: %w", err)
	}
	if memoryStatus == string(memory.StatusDeprecated) || taskStatus == string(memory.TaskStatusDone) || taskStatus == string(memory.TaskStatusDropped) {
		return nil, fmt.Errorf("task is no longer open: %s", memoryID)
	}

	changed := current != assignee
	if changed {
		version++
		newStatus := taskStatus
		if assignee != "" {
			newStatus = string(memory.TaskStatusInProgress)
		}
		if _, err := s.db.Exec(ctx, `UPDATE memories SET assignee = $2,
			task_assignment_version = $3,
			task_board_position = CASE WHEN task_status != $4 THEN 0 ELSE task_board_position END,
			task_status_updated_at = CASE WHEN task_status != $4 THEN NOW() ELSE task_status_updated_at END,
			task_status = $4,
			task_picked_up_by = '', task_picked_up_at = NULL,
			task_requires_handoff = CASE WHEN $2 != '' THEN FALSE ELSE task_requires_handoff END
			WHERE memory_id = $1 AND memory_type = 'task'`, memoryID, assignee, version, newStatus); err != nil {
			return nil, fmt.Errorf("update task assignment: %w", err)
		}
		taskStatus = newStatus
		if _, err := s.db.Exec(ctx, `UPDATE agent_notifications SET state = 'superseded'
			WHERE task_id = $1 AND state = 'unread'`, memoryID); err != nil {
			return nil, fmt.Errorf("supersede task notifications: %w", err)
		}
	} else if assignee != "" && version == 0 {
		version = 1
		if _, err := s.db.Exec(ctx, `UPDATE memories SET task_assignment_version = $2 WHERE memory_id = $1`, memoryID, version); err != nil {
			return nil, fmt.Errorf("backfill task assignment generation: %w", err)
		}
	}

	notificationCreated := false
	if assignee != "" {
		notificationID := fmt.Sprintf("task-assignment:%s:%d", memoryID, version)
		result, err := s.db.Exec(ctx, `INSERT INTO agent_notifications
			(notification_id, agent_id, kind, task_id, assignment_version, domain, title, state)
			VALUES ($1, $2, 'task_assignment', $3, $4, $5, 'A task was assigned to you', 'unread')
			ON CONFLICT DO NOTHING`, notificationID, assignee, memoryID, version, domain)
		if err != nil {
			return nil, fmt.Errorf("create task notification: %w", err)
		}
		notificationCreated = result.RowsAffected() == 1
	}
	if notificationCreated {
		if _, err := s.AdvanceInboxActivity(ctx, assignee); err != nil {
			return nil, fmt.Errorf("advance task inbox activity: %w", err)
		}
	}
	return &TaskAssignmentResult{
		Changed: changed, Assignee: assignee, AssignmentVersion: version,
		TaskStatus: taskStatus, NotificationCreated: notificationCreated,
	}, nil
}

func (s *PostgresStore) CompleteTaskAsAgent(ctx context.Context, memoryID, agentID string, status memory.TaskStatus) (bool, error) {
	var out bool
	err := changeTask(ctx, s, memoryID, "agent_status", agentID, func(tx OffchainStore) error {
		var e error
		out, e = tx.(*PostgresStore).completeTaskAsAgent(ctx, memoryID, agentID, status)
		return e
	})
	if err == ErrMemoryNotFound {
		return false, nil
	}
	return out && err == nil, err
}

func (s *PostgresStore) completeTaskAsAgent(ctx context.Context, memoryID, agentID string, status memory.TaskStatus) (bool, error) {
	if status != memory.TaskStatusDone && status != memory.TaskStatusDropped {
		return false, fmt.Errorf("agent terminal status must be done or dropped")
	}
	result, err := s.db.Exec(ctx, `UPDATE memories m SET task_status = $3,
		task_board_position = 0,
		task_status_updated_at = NOW(),
		task_assignment_version = task_assignment_version + 1,
		task_requires_handoff = TRUE
		FROM agents a
		WHERE m.memory_id = $1 AND m.memory_type = 'task'
		  AND m.status != 'deprecated'
		  AND m.task_status IN ('planned','in_progress') AND m.assignee = $2
		  AND a.agent_id = $2 AND a.status = 'active' AND a.removed_at IS NULL`,
		memoryID, agentID, string(status))
	if err != nil {
		return false, fmt.Errorf("complete task as agent: %w", err)
	}
	if result.RowsAffected() == 0 {
		return false, nil
	}
	if _, err := s.db.Exec(ctx, `UPDATE agent_notifications SET state = 'superseded'
		WHERE task_id = $1 AND state = 'unread'`, memoryID); err != nil {
		return false, fmt.Errorf("supersede completed task notifications: %w", err)
	}
	return true, nil
}

func (s *PostgresStore) PeekAgentNotifications(ctx context.Context, agentID string, limit int) ([]*AgentNotification, error) {
	if limit <= 0 || limit > 20 {
		limit = 5
	}
	rows, err := s.db.Query(ctx, `SELECT n.notification_id, n.agent_id, n.kind, n.task_id,
		n.assignment_version, n.domain, n.title, n.state, n.created_at
		FROM agent_notifications n JOIN memories m ON m.memory_id = n.task_id
		WHERE n.agent_id = $1 AND n.state = 'unread'
		  AND m.memory_type = 'task' AND m.status != 'deprecated'
		  AND m.task_status IN ('planned','in_progress')
		  AND m.assignee = n.agent_id AND m.task_assignment_version = n.assignment_version
		ORDER BY n.created_at ASC LIMIT $2`, agentID, limit)
	if err != nil {
		return nil, fmt.Errorf("get agent notifications: %w", err)
	}
	defer rows.Close()
	items := make([]*AgentNotification, 0)
	for rows.Next() {
		var n AgentNotification
		if err := rows.Scan(&n.NotificationID, &n.AgentID, &n.Kind, &n.TaskID,
			&n.AssignmentVersion, &n.Domain, &n.Title, &n.State, &n.CreatedAt); err != nil {
			return nil, fmt.Errorf("scan agent notification: %w", err)
		}
		items = append(items, &n)
	}
	return items, rows.Err()
}

func (s *PostgresStore) AcknowledgeAgentNotifications(ctx context.Context, agentID string, notificationIDs []string) ([]string, error) {
	if len(notificationIDs) == 0 {
		return []string{}, nil
	}
	if s.pool != nil {
		var acknowledged []string
		err := s.RunInTx(ctx, func(tx OffchainStore) error {
			var innerErr error
			acknowledged, innerErr = tx.(*PostgresStore).AcknowledgeAgentNotifications(ctx, agentID, notificationIDs)
			return innerErr
		})
		return acknowledged, err
	}
	acknowledged := make([]string, 0, len(notificationIDs))
	for _, notificationID := range notificationIDs {
		// Lock the task before touching its notice, matching assignment/completion's
		// memory→notification lock order. This makes the assignment generation at
		// acknowledgement a write-boundary fact, not a stale MVCC snapshot.
		var currentID string
		err := s.db.QueryRow(ctx, `SELECT n.notification_id
			FROM agent_notifications n
			JOIN memories m ON m.memory_id = n.task_id
			JOIN agents a ON a.agent_id = n.agent_id
			WHERE n.notification_id = $1 AND n.agent_id = $2 AND n.state = 'unread'
			  AND m.memory_type = 'task' AND m.status != 'deprecated'
			  AND m.task_status IN ('planned','in_progress')
			  AND m.assignee = n.agent_id AND m.task_assignment_version = n.assignment_version
			  AND a.status = 'active' AND a.removed_at IS NULL
			FOR UPDATE OF m`, notificationID, agentID).Scan(&currentID)
		if err == pgx.ErrNoRows {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("revalidate agent notification: %w", err)
		}
		result, err := s.db.Exec(ctx, `UPDATE agent_notifications SET state = 'read', read_at = NOW()
			WHERE notification_id = $1 AND agent_id = $2 AND state = 'unread'`, currentID, agentID)
		if err != nil {
			return nil, fmt.Errorf("acknowledge agent notification: %w", err)
		}
		if result.RowsAffected() == 1 {
			acknowledged = append(acknowledged, notificationID)
		}
	}
	return acknowledged, nil
}

func (s *PostgresStore) SupersedeAgentNotifications(ctx context.Context, agentID string, notificationIDs []string) error {
	for _, notificationID := range notificationIDs {
		if _, err := s.db.Exec(ctx, `UPDATE agent_notifications SET state = 'superseded'
			WHERE notification_id = $1 AND agent_id = $2 AND state = 'unread'`, notificationID, agentID); err != nil {
			return fmt.Errorf("supersede agent notification: %w", err)
		}
	}
	return nil
}

func (s *PostgresStore) TakeAgentNotifications(ctx context.Context, agentID string, limit int) ([]*AgentNotification, error) {
	items, err := s.PeekAgentNotifications(ctx, agentID, limit)
	if err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(items))
	for _, item := range items {
		ids = append(ids, item.NotificationID)
	}
	acknowledged, err := s.AcknowledgeAgentNotifications(ctx, agentID, ids)
	if err != nil {
		return nil, err
	}
	winners := make(map[string]bool, len(acknowledged))
	for _, id := range acknowledged {
		winners[id] = true
	}
	returned := items[:0]
	for _, item := range items {
		if winners[item.NotificationID] {
			item.State = "read"
			returned = append(returned, item)
		}
	}
	return returned, nil
}

var _ TaskAssignmentStore = (*PostgresStore)(nil)

// LinkMemories creates a link between two memories.
func (s *PostgresStore) LinkMemories(ctx context.Context, sourceID, targetID, linkType string) error {
	// Re-linking an existing pair UPDATES its type rather than silently dropping the
	// new type (see SQLiteStore.LinkMemories). Idempotent, last-write-wins upsert.
	_, err := s.db.Exec(ctx,
		`INSERT INTO memory_links (source_id, target_id, link_type) VALUES ($1, $2, $3)
		 ON CONFLICT (source_id, target_id) DO UPDATE SET link_type = excluded.link_type`,
		sourceID, targetID, linkType)
	if err != nil {
		return fmt.Errorf("link memories: %w", err)
	}
	return nil
}

// GetLinkedMemories returns all memories linked to the given memory ID.
func (s *PostgresStore) GetLinkedMemories(ctx context.Context, memoryID string) ([]memory.MemoryLink, error) {
	rows, err := s.db.Query(ctx,
		`SELECT source_id, target_id, link_type, created_at FROM memory_links WHERE source_id = $1 OR target_id = $1`,
		memoryID)
	if err != nil {
		return nil, fmt.Errorf("get linked memories: %w", err)
	}
	defer rows.Close()

	links := make([]memory.MemoryLink, 0)
	for rows.Next() {
		var l memory.MemoryLink
		var createdAt time.Time
		if err := rows.Scan(&l.SourceID, &l.TargetID, &l.LinkType, &createdAt); err != nil {
			return nil, fmt.Errorf("scan link: %w", err)
		}
		l.CreatedAt = createdAt.Format(time.RFC3339)
		links = append(links, l)
	}
	return links, rows.Err()
}

// GetCorroborationCounts returns the distinct corroborator count for each memory
// ID in a single batched query (avoids the N+1 of GetCorroborations per memory).
func (s *PostgresStore) GetCorroborationCounts(ctx context.Context, memoryIDs []string) (map[string]int, error) {
	counts := make(map[string]int, len(memoryIDs))
	if len(memoryIDs) == 0 {
		return counts, nil
	}
	rows, err := s.db.Query(ctx,
		`SELECT memory_id, COUNT(DISTINCT agent_id) FROM corroborations WHERE memory_id = ANY($1) GROUP BY memory_id`, memoryIDs)
	if err != nil {
		return nil, fmt.Errorf("get corroboration counts: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var n int
		if err := rows.Scan(&id, &n); err != nil {
			return nil, fmt.Errorf("scan corroboration count: %w", err)
		}
		counts[id] = n
	}
	return counts, rows.Err()
}

// GetLinksAmong returns typed links where BOTH endpoints are in memoryIDs, in one
// query (vs. one GetLinkedMemories per memory).
func (s *PostgresStore) GetLinksAmong(ctx context.Context, memoryIDs []string) ([]memory.MemoryLink, error) {
	links := make([]memory.MemoryLink, 0)
	if len(memoryIDs) == 0 {
		return links, nil
	}
	rows, err := s.db.Query(ctx,
		`SELECT source_id, target_id, link_type, created_at FROM memory_links WHERE source_id = ANY($1) AND target_id = ANY($1)`,
		memoryIDs)
	if err != nil {
		return nil, fmt.Errorf("get links among: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var l memory.MemoryLink
		var createdAt time.Time
		if err := rows.Scan(&l.SourceID, &l.TargetID, &l.LinkType, &createdAt); err != nil {
			return nil, fmt.Errorf("scan link: %w", err)
		}
		l.CreatedAt = createdAt.Format(time.RFC3339)
		links = append(links, l)
	}
	return links, rows.Err()
}

// GetOpenTasks returns all task memories that are planned or in_progress.
func (s *PostgresStore) GetOpenTasks(ctx context.Context, domain string, provider string, assignee string) ([]*memory.MemoryRecord, error) {
	query := `SELECT memory_id, submitting_agent, content, content_hash,
		memory_type, domain_tag, COALESCE(provider, ''), confidence_score, status, parent_hash, COALESCE(task_status, ''),
		COALESCE(assignee, ''), COALESCE(task_picked_up_by, ''), task_picked_up_at, task_status_updated_at,
		created_at, committed_at, deprecated_at
		FROM memories
		WHERE memory_type = 'task'
		AND task_status IN ('planned', 'in_progress')
		AND status != 'deprecated'`
	args := []any{}
	argN := 1

	if domain != "" {
		query += fmt.Sprintf(" AND domain_tag = $%d", argN)
		args = append(args, domain)
		argN++
	}
	if assignee != "" {
		query += fmt.Sprintf(" AND assignee = $%d", argN)
		args = append(args, assignee)
		argN++
	} else if provider != "" {
		query += fmt.Sprintf(" AND (provider = $%d OR provider = '')", argN)
		args = append(args, provider)
		argN++
	}
	_ = argN
	// Same tiebreaker as SQLite: created_at alone is not a stable order for a
	// second-resolution timestamp, so paging over it could skip or repeat rows.
	query += " ORDER BY created_at DESC, memory_id ASC LIMIT 500"

	rows, err := s.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("get open tasks: %w", err)
	}
	defer rows.Close()

	records := make([]*memory.MemoryRecord, 0)
	for rows.Next() {
		var r memory.MemoryRecord
		var mt, st, ts string
		var parentHash *string
		var pickedUpAt, statusUpdatedAt *time.Time
		if err := rows.Scan(&r.MemoryID, &r.SubmittingAgent, &r.Content, &r.ContentHash,
			&mt, &r.DomainTag, &r.Provider, &r.ConfidenceScore, &st, &parentHash, &ts,
			&r.Assignee, &r.TaskPickedUpBy, &pickedUpAt, &statusUpdatedAt,
			&r.CreatedAt, &r.CommittedAt, &r.DeprecatedAt); err != nil {
			return nil, fmt.Errorf("scan task: %w", err)
		}
		r.MemoryType = memory.MemoryType(mt)
		r.Status = memory.MemoryStatus(st)
		r.TaskStatus = memory.TaskStatus(ts)
		r.TaskPickedUpAt = pickedUpAt
		r.TaskStatusUpdatedAt = statusUpdatedAt
		if parentHash != nil {
			r.ParentHash = *parentHash
		}
		records = append(records, &r)
	}
	return records, rows.Err()
}

// GetOpenTasksPage is the stable, additive paging form used by app-v23 REST.
// The historical GetOpenTasks query remains unchanged for pre-v23 callers.
func (s *PostgresStore) GetOpenTasksPage(
	ctx context.Context,
	domain, provider, assignee string,
	limit, offset int,
) ([]*memory.MemoryRecord, error) {
	if limit <= 0 {
		limit = 100
	}
	if offset < 0 {
		offset = 0
	}
	query := `SELECT memory_id, submitting_agent, content, content_hash,
		memory_type, domain_tag, COALESCE(provider, ''), confidence_score, status, parent_hash, COALESCE(task_status, ''),
		COALESCE(assignee, ''), COALESCE(task_picked_up_by, ''), task_picked_up_at, task_status_updated_at,
		created_at, committed_at, deprecated_at
		FROM memories
		WHERE memory_type = 'task'
		AND task_status IN ('planned', 'in_progress')
		AND status != 'deprecated'`
	args := []any{}
	argN := 1
	if domain != "" {
		query += fmt.Sprintf(" AND domain_tag = $%d", argN)
		args = append(args, domain)
		argN++
	}
	if assignee != "" {
		query += fmt.Sprintf(" AND assignee = $%d", argN)
		args = append(args, assignee)
		argN++
	} else if provider != "" {
		query += fmt.Sprintf(" AND (provider = $%d OR provider = '')", argN)
		args = append(args, provider)
		argN++
	}
	query += fmt.Sprintf(
		" ORDER BY created_at DESC, memory_id ASC LIMIT $%d OFFSET $%d",
		argN, argN+1,
	)
	args = append(args, limit, offset)

	rows, err := s.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("get open task page: %w", err)
	}
	defer rows.Close()

	records := make([]*memory.MemoryRecord, 0, limit)
	for rows.Next() {
		var r memory.MemoryRecord
		var mt, st, ts string
		var parentHash *string
		var pickedUpAt, statusUpdatedAt *time.Time
		if scanErr := rows.Scan(&r.MemoryID, &r.SubmittingAgent, &r.Content, &r.ContentHash,
			&mt, &r.DomainTag, &r.Provider, &r.ConfidenceScore, &st, &parentHash, &ts,
			&r.Assignee, &r.TaskPickedUpBy, &pickedUpAt, &statusUpdatedAt,
			&r.CreatedAt, &r.CommittedAt, &r.DeprecatedAt); scanErr != nil {
			return nil, fmt.Errorf("scan task page: %w", scanErr)
		}
		r.MemoryType = memory.MemoryType(mt)
		r.Status = memory.MemoryStatus(st)
		r.TaskStatus = memory.TaskStatus(ts)
		r.TaskPickedUpAt = pickedUpAt
		r.TaskStatusUpdatedAt = statusUpdatedAt
		if parentHash != nil {
			r.ParentHash = *parentHash
		}
		records = append(records, &r)
	}
	return records, rows.Err()
}

// GetAllTasks returns all task memories across all statuses for the Kanban board.
func (s *PostgresStore) GetAllTasks(ctx context.Context, domain string, limit int) ([]*memory.MemoryRecord, error) {
	if limit <= 0 {
		limit = 100
	} else if limit > 500 {
		limit = 500
	}
	query := `SELECT memory_id, submitting_agent, content, content_hash,
		memory_type, domain_tag, COALESCE(provider, ''), confidence_score, status, parent_hash, COALESCE(task_status, ''),
		COALESCE(assignee, ''), COALESCE(task_picked_up_by, ''), task_picked_up_at, task_status_updated_at,
		created_at, committed_at, deprecated_at
		FROM memories
		WHERE memory_type = 'task' AND status != 'deprecated'`
	args := []any{}
	argN := 1
	if domain != "" {
		query += fmt.Sprintf(" AND domain_tag = $%d", argN)
		args = append(args, domain)
		argN++
	}
	query += ` ORDER BY CASE task_status
		WHEN 'in_progress' THEN 1
		WHEN 'planned' THEN 2
		WHEN 'done' THEN 3
		WHEN 'dropped' THEN 4
		ELSE 0 END,
		CASE WHEN COALESCE(task_board_position, 0) = 0 THEN 0 ELSE 1 END,
		task_board_position ASC, created_at DESC, memory_id ASC`
	query += fmt.Sprintf(" LIMIT $%d", argN)
	args = append(args, limit)

	rows, err := s.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("get all tasks: %w", err)
	}
	defer rows.Close()
	records := make([]*memory.MemoryRecord, 0)
	for rows.Next() {
		var r memory.MemoryRecord
		var mt, st, ts string
		var parentHash *string
		var pickedUpAt, statusUpdatedAt *time.Time
		if err := rows.Scan(&r.MemoryID, &r.SubmittingAgent, &r.Content, &r.ContentHash,
			&mt, &r.DomainTag, &r.Provider, &r.ConfidenceScore, &st, &parentHash, &ts,
			&r.Assignee, &r.TaskPickedUpBy, &pickedUpAt, &statusUpdatedAt,
			&r.CreatedAt, &r.CommittedAt, &r.DeprecatedAt); err != nil {
			return nil, fmt.Errorf("scan task: %w", err)
		}
		r.MemoryType = memory.MemoryType(mt)
		r.Status = memory.MemoryStatus(st)
		r.TaskStatus = memory.TaskStatus(ts)
		r.TaskPickedUpAt = pickedUpAt
		r.TaskStatusUpdatedAt = statusUpdatedAt
		if parentHash != nil {
			r.ParentHash = *parentHash
		}
		records = append(records, &r)
	}
	return records, rows.Err()
}

func (s *PostgresStore) ReorderTasks(ctx context.Context, taskStatus memory.TaskStatus, orderedIDs []string) error {
	return s.ReorderTaskSlots(ctx, taskStatus, nil, orderedIDs)
}

func (s *PostgresStore) ReorderTaskSlots(ctx context.Context, taskStatus memory.TaskStatus, expected, orderedIDs []string) error {
	if s.pool != nil {
		return s.RunInTx(ctx, func(tx OffchainStore) error {
			return tx.(*PostgresStore).ReorderTaskSlots(ctx, taskStatus, expected, orderedIDs)
		})
	}
	rows, queryErr := s.db.Query(ctx, `SELECT memory_id::text FROM (SELECT memory_id, task_board_position, created_at FROM memories
		WHERE memory_type = 'task' AND status != 'deprecated' AND task_status = $1 ORDER BY memory_id FOR UPDATE) AS locked_cards
		ORDER BY CASE WHEN COALESCE(task_board_position, 0) = 0 THEN 0 ELSE 1 END,
		         task_board_position ASC, created_at DESC, memory_id ASC`, string(taskStatus))
	if queryErr != nil {
		return fmt.Errorf("read task board order: %w", queryErr)
	}
	defer rows.Close()
	all := make([]string, 0)
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return fmt.Errorf("scan task board order: %w", err)
		}
		all = append(all, id)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read task board order: %w", err)
	}
	rows.Close()
	final, err := taskSlotOrder(all, expected, orderedIDs, taskStatus)
	if err != nil {
		return err
	}
	for i, id := range final {
		if _, err := s.db.Exec(ctx, `UPDATE memories SET task_board_position = $2 WHERE memory_id = $1`, id, i+1); err != nil {
			return fmt.Errorf("persist task board order: %w", err)
		}
	}
	return nil
}

// ---- Tag operations ----

// LockMemoryForTagEdit serializes conditional replacements even when the
// memory has no tag rows yet. SQLite already serializes RunInTx writers.
func (s *PostgresStore) LockMemoryForTagEdit(ctx context.Context, id string) error {
	if s.pool != nil {
		return errors.New("tag edit lock requires a transaction")
	}
	_, err := s.db.Exec(ctx, "SELECT memory_id FROM memories WHERE memory_id = $1 FOR UPDATE", id)
	return err
}

func (s *PostgresStore) SetTags(ctx context.Context, memoryID string, tags []string) error {
	return s.RunInTx(ctx, func(tx OffchainStore) error {
		ps := tx.(*PostgresStore)
		if _, err := ps.db.Exec(ctx, `DELETE FROM memory_tags WHERE memory_id = $1`, memoryID); err != nil {
			return fmt.Errorf("clear tags: %w", err)
		}
		for _, tag := range tags {
			if _, err := ps.db.Exec(ctx, `INSERT INTO memory_tags (memory_id, tag) VALUES ($1, $2) ON CONFLICT DO NOTHING`, memoryID, tag); err != nil {
				return fmt.Errorf("insert tag %q: %w", tag, err)
			}
		}
		return nil
	})
}

func (s *PostgresStore) GetTags(ctx context.Context, memoryID string) ([]string, error) {
	rows, err := s.db.Query(ctx, `SELECT tag FROM memory_tags WHERE memory_id = $1 ORDER BY tag`, memoryID)
	if err != nil {
		return nil, fmt.Errorf("query tags: %w", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var tag string
		if err := rows.Scan(&tag); err != nil {
			return nil, fmt.Errorf("scan tag: %w", err)
		}
		out = append(out, tag)
	}
	return out, rows.Err()
}

func (s *PostgresStore) GetTagsBatch(ctx context.Context, memoryIDs []string) (map[string][]string, error) {
	out := make(map[string][]string, len(memoryIDs))
	if len(memoryIDs) == 0 {
		return out, nil
	}
	rows, err := s.db.Query(ctx, `SELECT memory_id, tag FROM memory_tags WHERE memory_id = ANY($1) ORDER BY memory_id, tag`, memoryIDs)
	if err != nil {
		return nil, fmt.Errorf("query tags batch: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var memoryID, tag string
		if err := rows.Scan(&memoryID, &tag); err != nil {
			return nil, fmt.Errorf("scan tag: %w", err)
		}
		out[memoryID] = append(out[memoryID], tag)
	}
	return out, rows.Err()
}

func (s *PostgresStore) ListAllTags(ctx context.Context) ([]TagCount, error) {
	rows, err := s.db.Query(ctx, `SELECT tag, COUNT(*) FROM memory_tags GROUP BY tag ORDER BY COUNT(*) DESC, tag ASC`)
	if err != nil {
		return nil, fmt.Errorf("list tags: %w", err)
	}
	defer rows.Close()
	var out []TagCount
	for rows.Next() {
		var item TagCount
		if err := rows.Scan(&item.Tag, &item.Count); err != nil {
			return nil, fmt.Errorf("scan tag count: %w", err)
		}
		out = append(out, item)
	}
	return out, rows.Err()
}

func (s *PostgresStore) ListMemoriesByTag(ctx context.Context, tag string, limit, offset int) ([]*memory.MemoryRecord, int, error) {
	return s.ListMemories(ctx, ListOptions{Tag: tag, Limit: limit, Offset: offset})
}

// FindByContentHash checks the same dedup predicate as SQLite: a DIFFERENT
// memory that has left status='proposed' carries this content hash. The
// candidate's own row is excluded (the voter runs while its candidate is still
// proposed, so including that row would make every new memory look like a
// duplicate of itself) and so are other proposed rows (two concurrent identical
// submissions must not reject each other). Deprecated rows DO match, so
// rejected bytes cannot re-enter through a fresh memory id.
func (s *PostgresStore) FindByContentHash(ctx context.Context, contentHash, excludeMemoryID string) (bool, error) {
	hashBytes, err := hex.DecodeString(contentHash)
	if err != nil {
		return false, fmt.Errorf("decode content hash: %w", err)
	}
	var exists bool
	if err := s.db.QueryRow(ctx,
		`SELECT EXISTS(SELECT 1 FROM memories
			WHERE content_hash = $1 AND memory_id::text <> $2 AND status <> 'proposed')`,
		hashBytes, excludeMemoryID,
	).Scan(&exists); err != nil {
		return false, fmt.Errorf("find duplicate content hash: %w", err)
	}
	return exists, nil
}

// RepairSelfDupRejected is a no-op for Postgres because the repair is a
// single-node legacy migration; Postgres backs multi-node production daemons.
func (s *PostgresStore) RepairSelfDupRejected(_ context.Context, _ string, _ func(memoryID string) error) (int, error) {
	return 0, nil
}

func (s *PostgresStore) Close() error {
	if s.pool != nil {
		s.pool.Close()
	}
	return nil
}

// Ping checks the database connection.
func (s *PostgresStore) Ping(ctx context.Context) error {
	if s.pool != nil {
		return s.pool.Ping(ctx)
	}
	return nil
}

// ClaimProjectionBatch is the PostgreSQL counterpart to SQLite's receipt.
// ON CONFLICT avoids poisoning a pgx transaction during an exact replay; a
// conflicting AppHash at the same consensus height is a fail-closed database/
// chain mismatch rather than something the mirror may silently overwrite.
// Receipts deliberately cost one indexed row per block and are never pruned,
// because a validator may return after an arbitrarily long Internet partition.
// Paired Badger/SQL/CometBFT restore remains required for operator rollbacks.
func (s *PostgresStore) ClaimProjectionBatch(ctx context.Context, height int64, appHash []byte) (bool, error) {
	if s.pool != nil {
		return false, fmt.Errorf("claim projection batch must run inside RunInTx")
	}
	if height <= 0 {
		return false, fmt.Errorf("claim projection batch: invalid height %d", height)
	}
	if len(appHash) != sha256.Size {
		return false, fmt.Errorf("claim projection batch at height %d: AppHash must be %d bytes, got %d", height, sha256.Size, len(appHash))
	}
	// All validators in the cluster may share one PostgreSQL projection. Keep
	// same-height claim/replay/enrichment transactions in a total order so two
	// enriched receivers cannot race the exact-triple NOT EXISTS guard.
	if _, err := s.db.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, height); err != nil {
		return false, fmt.Errorf("lock projection batch at height %d: %w", height, err)
	}
	tag, err := s.db.Exec(ctx, `
		INSERT INTO abci_projection_batches (block_height, app_hash)
		VALUES ($1, $2)
		ON CONFLICT (block_height) DO NOTHING`, height, appHash)
	if err != nil {
		return false, fmt.Errorf("claim projection batch at height %d: %w", height, err)
	}
	if tag.RowsAffected() == 0 {
		var existing []byte
		if err := s.db.QueryRow(ctx,
			`SELECT app_hash FROM abci_projection_batches WHERE block_height = $1`, height,
		).Scan(&existing); err != nil {
			return false, fmt.Errorf("read projection batch at height %d: %w", height, err)
		}
		if !bytes.Equal(existing, appHash) {
			return false, fmt.Errorf("projection batch height %d already belongs to AppHash %x, refusing %x", height, existing, appHash)
		}
		return false, nil
	}

	return true, nil
}

// RunInTx executes fn within a PostgreSQL transaction. All writes through
// the tx-scoped OffchainStore are atomic — either all succeed or all roll back.
func (s *PostgresStore) RunInTx(ctx context.Context, fn func(tx OffchainStore) error) error {
	if s.pool == nil {
		// Already in a transaction — execute directly.
		return fn(s)
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	txStore := &PostgresStore{db: tx}
	if err := fn(txStore); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// RunInAgentContactTx matches the OffchainStore projection contract. Federated
// pipeline/contact projection is SQLite-only, so PostgreSQL needs no additional
// process-local lease.
func (s *PostgresStore) RunInAgentContactTx(ctx context.Context, fn func(tx OffchainStore) error) error {
	return s.RunInTx(ctx, fn)
}

// --- AgentStore (mirrors SQLiteStore against the agents table) ---

// agentColumns is the SELECT projection shared by ListAgents / GetAgent /
// GetAgentByName. Memory activity is derived live from the memories table.
// Keep the order in lockstep with scanAgent.
const agentColumns = `
	a.agent_id, a.name, a.registered_name, a.role, a.avatar, a.boot_bio,
	a.validator_pubkey, a.node_id, a.p2p_address, a.status, a.clearance,
	a.org_id, a.dept_id, a.domain_access, a.bundle_path,
	a.first_seen, a.last_seen, a.created_at, a.removed_at,
	a.on_chain_height, a.visible_agents, a.capabilities, a.provider,
	COALESCE((SELECT COUNT(*) FROM memories WHERE submitting_agent = a.agent_id), 0)::int,
	(SELECT MAX(COALESCE(committed_at, created_at)) FROM memories WHERE submitting_agent = a.agent_id AND status = 'committed'),
	a.claim_token, a.claim_expires_at`

const postgresFindAgentsByNameSQL = `
	SELECT a.agent_id, a.name, COALESCE(a.registered_name, ''),
		COALESCE(a.provider, ''), a.status, a.removed_at
	FROM agents a
	WHERE a.status = 'active' AND a.removed_at IS NULL
	  AND (
	    a.agent_id COLLATE "C" ILIKE $1 ESCAPE '\'
	    OR a.name COLLATE "C" ILIKE $1 ESCAPE '\'
	    OR COALESCE(a.registered_name, '') COLLATE "C" ILIKE $1 ESCAPE '\'
	    OR COALESCE(a.provider, '') COLLATE "C" ILIKE $1 ESCAPE '\'
	  )
	ORDER BY CASE
		  WHEN a.agent_id COLLATE "C" ILIKE $2 ESCAPE '\'
		    OR a.name COLLATE "C" ILIKE $2 ESCAPE '\'
		    OR COALESCE(a.registered_name, '') COLLATE "C" ILIKE $2 ESCAPE '\'
		    OR COALESCE(a.provider, '') COLLATE "C" ILIKE $2 ESCAPE '\' THEN 0
		  ELSE 1
		END, LOWER(a.name COLLATE "C") COLLATE "C", a.agent_id
		LIMIT $3 OFFSET $4`

// scanAgent reads one agents row in agentColumns order. Satisfied by both
// pgx.Row (QueryRow) and pgx.Rows (after Next).
func scanAgent(row interface{ Scan(...any) error }) (*AgentEntry, error) {
	a := &AgentEntry{}
	var capabilities int64
	if err := row.Scan(
		&a.AgentID, &a.Name, &a.RegisteredName, &a.Role, &a.Avatar, &a.BootBio,
		&a.ValidatorPubkey, &a.NodeID, &a.P2PAddress, &a.Status, &a.Clearance,
		&a.OrgID, &a.DeptID, &a.DomainAccess, &a.BundlePath,
		&a.FirstSeen, &a.LastSeen, &a.CreatedAt, &a.RemovedAt,
		&a.OnChainHeight, &a.VisibleAgents, &capabilities, &a.Provider, &a.MemoryCount, &a.LastCommittedMemoryAt,
		&a.ClaimToken, &a.ClaimExpiresAt,
	); err != nil {
		return nil, err
	}
	if capabilities < 0 || capabilities > int64(^uint32(0)) {
		return nil, fmt.Errorf("agent capability mask %d is outside uint32 range", capabilities)
	}
	a.Capabilities = AgentCapabilities(capabilities)
	if a.RegisteredName == "" {
		a.RegisteredName = a.Name // backfill for pre-existing agents
	}
	return a, nil
}

func (s *PostgresStore) ListAgents(ctx context.Context) ([]*AgentEntry, error) {
	rows, err := s.db.Query(ctx, `SELECT `+agentColumns+`
		FROM agents a WHERE a.status != 'removed' ORDER BY a.created_at ASC`)
	if err != nil {
		return nil, fmt.Errorf("list agents: %w", err)
	}
	defer rows.Close()

	var agents []*AgentEntry
	for rows.Next() {
		a, scanErr := scanAgent(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("scan agent: %w", scanErr)
		}
		agents = append(agents, a)
	}
	return agents, rows.Err()
}

// ListAgentDirectory is the metadata-only local recipient projection. It
// deliberately avoids agentColumns because that projection derives a memory
// count for every agent and sage_directory discards those counts.
func (s *PostgresStore) ListAgentDirectory(ctx context.Context, limit int) ([]*AgentEntry, error) {
	if limit <= 0 {
		return nil, nil
	}
	rows, err := s.db.Query(ctx, `
		SELECT a.agent_id, a.name, COALESCE(a.registered_name, ''),
			COALESCE(a.provider, ''), a.status, a.removed_at
		FROM agents a
		WHERE a.status != 'removed'
		ORDER BY a.created_at ASC, a.agent_id
		LIMIT $1`, limit)
	if err != nil {
		return nil, fmt.Errorf("list agent directory: %w", err)
	}
	defer rows.Close()

	agents := make([]*AgentEntry, 0)
	for rows.Next() {
		agent := &AgentEntry{}
		if scanErr := rows.Scan(
			&agent.AgentID, &agent.Name, &agent.RegisteredName,
			&agent.Provider, &agent.Status, &agent.RemovedAt,
		); scanErr != nil {
			return nil, fmt.Errorf("scan agent directory: %w", scanErr)
		}
		if agent.RegisteredName == "" {
			agent.RegisteredName = agent.Name
		}
		agents = append(agents, agent)
	}
	return agents, rows.Err()
}

// GetAgentDirectoryEntries is the bounded exact-ID metadata projection used by
// response presentation. It avoids GetAgent's derived memory-count work and
// preserves GetAgent's legacy registered_name compatibility fallback.
func (s *PostgresStore) GetAgentDirectoryEntries(ctx context.Context, agentIDs []string) ([]*AgentEntry, error) {
	if len(agentIDs) == 0 {
		return nil, nil
	}
	if len(agentIDs) > 512 {
		agentIDs = agentIDs[:512]
	}
	seen := make(map[string]struct{}, len(agentIDs))
	selected := make([]string, 0, len(agentIDs))
	for _, agentID := range agentIDs {
		if agentID == "" {
			continue
		}
		if _, duplicate := seen[agentID]; duplicate {
			continue
		}
		seen[agentID] = struct{}{}
		selected = append(selected, agentID)
	}
	if len(selected) == 0 {
		return nil, nil
	}
	rows, err := s.db.Query(ctx, `
		SELECT a.agent_id, a.name, COALESCE(a.registered_name, ''),
			COALESCE(a.provider, ''), a.status, a.removed_at
		FROM agents a
		WHERE a.agent_id = ANY($1)
		ORDER BY a.agent_id`, selected)
	if err != nil {
		return nil, fmt.Errorf("load agent directory entries: %w", err)
	}
	defer rows.Close()

	agents := make([]*AgentEntry, 0, len(selected))
	for rows.Next() {
		agent := &AgentEntry{}
		if scanErr := rows.Scan(
			&agent.AgentID, &agent.Name, &agent.RegisteredName,
			&agent.Provider, &agent.Status, &agent.RemovedAt,
		); scanErr != nil {
			return nil, fmt.Errorf("scan agent directory entry: %w", scanErr)
		}
		if agent.RegisteredName == "" {
			agent.RegisteredName = agent.Name
		}
		agents = append(agents, agent)
	}
	return agents, rows.Err()
}

func (s *PostgresStore) GetAgent(ctx context.Context, agentID string) (*AgentEntry, error) {
	a, err := scanAgent(s.db.QueryRow(ctx, `SELECT `+agentColumns+`
		FROM agents a WHERE a.agent_id = $1`, agentID))
	if err != nil {
		return nil, fmt.Errorf("get agent: %w", err)
	}
	return a, nil
}

func (s *PostgresStore) GetAgentByName(ctx context.Context, name string) (*AgentEntry, error) {
	a, err := scanAgent(s.db.QueryRow(ctx, `SELECT `+agentColumns+`
		FROM agents a WHERE a.name = $1 AND a.status != 'removed'`, name))
	if err != nil {
		if err == pgx.ErrNoRows {
			return nil, nil // not found — return nil, nil per interface contract
		}
		return nil, fmt.Errorf("get agent by name: %w", err)
	}
	return a, nil
}

// FindAgentsByName is the Postgres parity path for the signed
// /v1/agents/lookup endpoint used by amid. It deliberately projects only the
// bounded recipient metadata needed by MCP instead of invoking ListAgents'
// roster-wide derived memory-count query. ILIKE under the explicit C collation
// provides SQLite-compatible ASCII case folding while preserving registered
// non-ASCII casing; escaped metacharacters remain literal, and exact field
// matches sort before partials just as they do in SQLite.
func (s *PostgresStore) FindAgentsByName(ctx context.Context, query string, limit int) ([]*AgentEntry, error) {
	if limit > maxAgentNameLookupResults {
		limit = maxAgentNameLookupResults
	}
	return s.FindAgentsByNamePage(ctx, query, limit, 0)
}

// FindAgentLookupCandidates returns one bounded metadata-only candidate batch
// for the signed REST recipient lookup. Canonical enrollment authorization is
// applied by the REST layer after this single SQL query.
func (s *PostgresStore) FindAgentLookupCandidates(ctx context.Context, query string, limit int) ([]*AgentEntry, error) {
	if limit > maxAgentNameLookupCandidates {
		limit = maxAgentNameLookupCandidates
	}
	return s.findAgentsByNamePage(ctx, query, limit, 0, maxAgentNameLookupCandidates)
}

// FindAgentsByNamePage is the Postgres parity path for paged canonical
// recipient lookup. Each SQL page remains capped even though the REST layer may
// continue to later pages after consensus-pending rows are filtered out.
func (s *PostgresStore) FindAgentsByNamePage(
	ctx context.Context,
	query string,
	limit, offset int,
) ([]*AgentEntry, error) {
	return s.findAgentsByNamePage(ctx, query, limit, offset, maxAgentNameLookupResults)
}

func (s *PostgresStore) findAgentsByNamePage(
	ctx context.Context,
	query string,
	limit, offset, maxLimit int,
) ([]*AgentEntry, error) {
	if offset < 0 {
		return nil, nil
	}
	exact, pattern, limit, ok := normalizeAgentNameLookup(query, limit, maxLimit)
	if !ok {
		return nil, nil
	}
	rows, err := s.db.Query(ctx, postgresFindAgentsByNameSQL, pattern, exact, limit, offset)
	if err != nil {
		return nil, fmt.Errorf("find agents by name: %w", err)
	}
	defer rows.Close()

	agents := make([]*AgentEntry, 0, limit)
	for rows.Next() {
		agent := &AgentEntry{}
		if scanErr := rows.Scan(
			&agent.AgentID,
			&agent.Name,
			&agent.RegisteredName,
			&agent.Provider,
			&agent.Status,
			&agent.RemovedAt,
		); scanErr != nil {
			return nil, fmt.Errorf("scan agent name lookup: %w", scanErr)
		}
		if agent.RegisteredName == "" {
			agent.RegisteredName = agent.Name
		}
		agents = append(agents, agent)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate agent name lookup: %w", err)
	}
	return agents, nil
}

func (s *PostgresStore) CreateAgent(ctx context.Context, agent *AgentEntry) error {
	now := time.Now().UTC()
	firstSeen := now
	if agent.FirstSeen != nil {
		firstSeen = *agent.FirstSeen
	}
	createdAt := now
	if !agent.CreatedAt.IsZero() {
		createdAt = agent.CreatedAt
	}
	// ON CONFLICT DO NOTHING — NOT a bare INSERT. The agent_register flush path
	// relies on a conflict signalling "already exists" so it can fall back to
	// UpdateAgent. A raw PK-conflict error would abort the surrounding pgx
	// transaction (the flush runs inside one), and the fallback UpdateAgent would
	// then fail with "current transaction is aborted" and panic the node on any
	// re-registration or block replay. DO NOTHING resolves the conflict without
	// poisoning the tx; we surface it via RowsAffected()==0 so the caller still
	// falls back to UpdateAgent.
	tag, err := s.db.Exec(ctx, `
		INSERT INTO agents (agent_id, name, registered_name, role, avatar, boot_bio, validator_pubkey,
			node_id, p2p_address, status, clearance, org_id, dept_id, domain_access, bundle_path,
			on_chain_height, visible_agents, capabilities, provider, claim_token, claim_expires_at,
			first_seen, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23)
		ON CONFLICT (agent_id) DO NOTHING`,
		agent.AgentID, agent.Name, agent.RegisteredName, agent.Role, agent.Avatar, agent.BootBio, agent.ValidatorPubkey,
		agent.NodeID, agent.P2PAddress, agent.Status, agent.Clearance, agent.OrgID, agent.DeptID,
		agent.DomainAccess, agent.BundlePath, agent.OnChainHeight, agent.VisibleAgents, int64(agent.Capabilities), agent.Provider,
		agent.ClaimToken, agent.ClaimExpiresAt, firstSeen, createdAt)
	if err != nil {
		return fmt.Errorf("create agent: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("create agent: agent %s already exists", agent.AgentID)
	}
	return nil
}

func (s *PostgresStore) UpdateAgent(ctx context.Context, agent *AgentEntry) error {
	// Mirrors SQLite: registered_name, validator_pubkey, node_id, status,
	// first_seen and created_at are intentionally not overwritten here.
	_, err := s.db.Exec(ctx, `
		UPDATE agents SET name=$1, role=$2, avatar=$3, boot_bio=$4, clearance=$5,
			org_id=$6, dept_id=$7, domain_access=$8, p2p_address=$9,
			on_chain_height=$10, visible_agents=$11, capabilities=$12, provider=$13,
			claim_token=$14, claim_expires_at=$15
		WHERE agent_id=$16`,
		agent.Name, agent.Role, agent.Avatar, agent.BootBio, agent.Clearance,
		agent.OrgID, agent.DeptID, agent.DomainAccess, agent.P2PAddress,
		agent.OnChainHeight, agent.VisibleAgents, int64(agent.Capabilities), agent.Provider,
		agent.ClaimToken, agent.ClaimExpiresAt, agent.AgentID)
	if err != nil {
		return fmt.Errorf("update agent: %w", err)
	}
	return nil
}

func (s *PostgresStore) RemoveAgent(ctx context.Context, agentID string) error {
	_, err := s.db.Exec(ctx, `UPDATE agents SET status='removed', removed_at=NOW() WHERE agent_id=$1`, agentID)
	if err != nil {
		return fmt.Errorf("remove agent: %w", err)
	}
	return nil
}

func (s *PostgresStore) UpdateAgentStatus(ctx context.Context, agentID, status string) error {
	_, err := s.db.Exec(ctx, `
		UPDATE agents
		SET status=$1, removed_at=CASE WHEN $1='active' THEN NULL ELSE removed_at END
		WHERE agent_id=$2`, status, agentID)
	if err != nil {
		return fmt.Errorf("update agent status: %w", err)
	}
	return nil
}

func (s *PostgresStore) UpdateAgentLastSeen(ctx context.Context, agentID string, lastSeen time.Time) error {
	_, err := s.db.Exec(ctx, `UPDATE agents SET last_seen=$1, status='active' WHERE agent_id=$2`, lastSeen.UTC(), agentID)
	if err != nil {
		return fmt.Errorf("update agent last seen: %w", err)
	}
	return nil
}

func (s *PostgresStore) BackfillFirstSeen(ctx context.Context, agentID string, firstSeen time.Time) error {
	_, err := s.db.Exec(ctx, `UPDATE agents SET first_seen=$1 WHERE agent_id=$2 AND first_seen IS NULL`, firstSeen.UTC(), agentID)
	if err != nil {
		return fmt.Errorf("backfill first_seen: %w", err)
	}
	return nil
}

func (s *PostgresStore) RotateAgentKey(ctx context.Context, oldAgentID string) (string, []byte, error) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return "", nil, fmt.Errorf("generate key: %w", err)
	}
	newAgentID := hex.EncodeToString(pub)
	newValidatorPubkey := base64.StdEncoding.EncodeToString(pub)
	seed := priv.Seed()

	// Atomic: new agent row + memory re-attribution + retire old. No
	// redeployment_log write — that table is SQLite/personal-mode only.
	err = s.RunInTx(ctx, func(tx OffchainStore) error {
		ps := tx.(*PostgresStore)

		// 1. Verify old agent exists and is not removed.
		var status string
		if scanErr := ps.db.QueryRow(ctx, `SELECT status FROM agents WHERE agent_id=$1`, oldAgentID).Scan(&status); scanErr != nil {
			return fmt.Errorf("agent not found: %s", oldAgentID)
		}
		if status == "removed" {
			return fmt.Errorf("cannot rotate key for removed agent %s", oldAgentID)
		}

		// 2. Insert new agent row (copy of old, with new keys). Mirrors the
		// SQLite column subset — uncopied columns take table defaults.
		if _, err2 := ps.db.Exec(ctx, `
			INSERT INTO agents (agent_id, name, role, avatar, boot_bio, validator_pubkey,
				node_id, p2p_address, status, clearance, org_id, dept_id, domain_access, bundle_path, first_seen, created_at)
			SELECT $1, name, role, avatar, boot_bio, $2,
				node_id, p2p_address, status, clearance, org_id, dept_id, domain_access, '',
				first_seen, created_at
			FROM agents WHERE agent_id=$3`,
			newAgentID, newValidatorPubkey, oldAgentID); err2 != nil {
			return fmt.Errorf("insert rotated agent: %w", err2)
		}

		// 3. Re-attribute all memories to the new agent ID.
		if _, err2 := ps.db.Exec(ctx, `UPDATE memories SET submitting_agent=$1 WHERE submitting_agent=$2`, newAgentID, oldAgentID); err2 != nil {
			return fmt.Errorf("re-attribute memories: %w", err2)
		}

		// 4. Retire the old agent.
		if _, err2 := ps.db.Exec(ctx, `UPDATE agents SET status='removed', removed_at=NOW() WHERE agent_id=$1`, oldAgentID); err2 != nil {
			return fmt.Errorf("retire old agent: %w", err2)
		}
		return nil
	})
	if err != nil {
		return "", nil, err
	}
	return newAgentID, seed, nil
}

func (s *PostgresStore) ReassignMemories(ctx context.Context, sourceAgentID, targetAgentID string) (int64, error) {
	var count int64
	err := s.RunInTx(ctx, func(tx OffchainStore) error {
		ps := tx.(*PostgresStore)

		var status string
		if scanErr := ps.db.QueryRow(ctx, `SELECT status FROM agents WHERE agent_id=$1`, targetAgentID).Scan(&status); scanErr != nil {
			return fmt.Errorf("target agent not found: %s", targetAgentID)
		}
		if status == "removed" {
			return fmt.Errorf("cannot reassign to removed agent %s", targetAgentID)
		}
		if scanErr := ps.db.QueryRow(ctx, `SELECT COUNT(*) FROM memories WHERE submitting_agent=$1`, sourceAgentID).Scan(&count); scanErr != nil {
			return fmt.Errorf("count source memories: %w", scanErr)
		}
		if count == 0 {
			return nil
		}
		if _, execErr := ps.db.Exec(ctx, `UPDATE memories SET submitting_agent=$1 WHERE submitting_agent=$2`, targetAgentID, sourceAgentID); execErr != nil {
			return fmt.Errorf("reassign memories: %w", execErr)
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return count, nil
}

func (s *PostgresStore) ListAgentTags(_ context.Context, _ string) ([]TagCount, error) {
	// Tags are a SQLite/personal-mode feature; Postgres deployments carry none.
	return nil, nil
}

func (s *PostgresStore) ListAgentDomains(ctx context.Context, agentID string) ([]string, error) {
	return s.ListAgentDomainsBounded(ctx, agentID, 0)
}

func (s *PostgresStore) ListAgentDomainsBounded(ctx context.Context, agentID string, limit int) ([]string, error) {
	query := `
		SELECT domain_tag FROM memories
		WHERE submitting_agent = $1 AND domain_tag != ''
		GROUP BY domain_tag
		ORDER BY COUNT(*) DESC, domain_tag ASC`
	args := []any{agentID}
	if limit > 0 {
		query += ` LIMIT $2`
		args = append(args, limit)
	}
	rows, err := s.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list agent domains: %w", err)
	}
	defer rows.Close()

	var domains []string
	for rows.Next() {
		var domain string
		if scanErr := rows.Scan(&domain); scanErr != nil {
			return nil, fmt.Errorf("scan agent domain: %w", scanErr)
		}
		domains = append(domains, domain)
	}
	return domains, rows.Err()
}

func (s *PostgresStore) AcquireRedeployLock(_ context.Context, _, _ string, _ time.Duration) error {
	return fmt.Errorf("AcquireRedeployLock not implemented for PostgresStore")
}

func (s *PostgresStore) ReleaseRedeployLock(_ context.Context) error {
	return fmt.Errorf("ReleaseRedeployLock not implemented for PostgresStore")
}

func (s *PostgresStore) GetRedeployLock(_ context.Context) (*RedeploymentLock, error) {
	return nil, fmt.Errorf("GetRedeployLock not implemented for PostgresStore")
}

func (s *PostgresStore) InsertRedeployLog(_ context.Context, _ *RedeploymentLogEntry) error {
	return fmt.Errorf("InsertRedeployLog not implemented for PostgresStore")
}

func (s *PostgresStore) GetRedeployLog(_ context.Context, _ string) ([]*RedeploymentLogEntry, error) {
	return nil, fmt.Errorf("GetRedeployLog not implemented for PostgresStore")
}

func (s *PostgresStore) GetLatestRedeployLog(_ context.Context) (*RedeploymentLogEntry, error) {
	return nil, fmt.Errorf("GetLatestRedeployLog not implemented for PostgresStore")
}

func (s *PostgresStore) UpdateRedeployLog(_ context.Context, _ int64, _, _ string) error {
	return fmt.Errorf("UpdateRedeployLog not implemented for PostgresStore")
}

func (s *PostgresStore) ClearStaleRedeployLogs(_ context.Context) (int, error) {
	return 0, fmt.Errorf("ClearStaleRedeployLogs not implemented for PostgresStore")
}

// --- Pipeline Store stubs (SQLite-only feature for now) ---

func (s *PostgresStore) InsertPipeline(_ context.Context, _ *PipelineMessage) error {
	return fmt.Errorf("InsertPipeline not implemented for PostgresStore")
}

func (s *PostgresStore) GetPipeline(_ context.Context, _ string) (*PipelineMessage, error) {
	return nil, fmt.Errorf("GetPipeline not implemented for PostgresStore")
}

func (s *PostgresStore) GetInbox(_ context.Context, _, _ string, _ int) ([]*PipelineMessage, error) {
	return nil, fmt.Errorf("GetInbox not implemented for PostgresStore")
}

func (s *PostgresStore) GetInboxHistory(_ context.Context, _, _ string, _ int) ([]*PipelineMessage, error) {
	return nil, fmt.Errorf("GetInboxHistory not implemented for PostgresStore")
}

func (s *PostgresStore) GetOutbox(_ context.Context, _ string, _ int) ([]*PipelineMessage, error) {
	return nil, fmt.Errorf("GetOutbox not implemented for PostgresStore")
}

func (s *PostgresStore) ClaimPipeline(_ context.Context, _, _ string) error {
	return fmt.Errorf("ClaimPipeline not implemented for PostgresStore")
}

func (s *PostgresStore) CompletePipeline(_ context.Context, _, _, _, _ string) error {
	return fmt.Errorf("CompletePipeline not implemented for PostgresStore")
}

// GetCompletedForSender is not implemented for PostgresStore. The whole
// pipeline surface above is stubbed, so a Postgres-backed node cannot serve
// messaging at all. Wrapping ErrPipelineUnsupported lets the REST reply route
// answer 501 (capability gap) instead of 500, which is what keeps a sender from
// reading "this node cannot do replies" as "you have no replies".
// PostgresStore deliberately does NOT implement PipelineResultCounter or
// PipelineReplyPager for the same reason: the payload-free probe and the
// backward pager must report the gap, not a false zero and not a false end of
// list.
func (s *PostgresStore) GetCompletedForSender(_ context.Context, _ string, _ int) ([]*PipelineMessage, error) {
	return nil, fmt.Errorf("GetCompletedForSender not implemented for PostgresStore: %w", ErrPipelineUnsupported)
}

func (s *PostgresStore) ListPipelines(_ context.Context, _ string, _ int) ([]*PipelineMessage, error) {
	return nil, fmt.Errorf("ListPipelines not implemented for PostgresStore")
}

func (s *PostgresStore) PipelineStats(_ context.Context) (map[string]int, error) {
	return nil, fmt.Errorf("PipelineStats not implemented for PostgresStore")
}

func (s *PostgresStore) ExpirePipelines(_ context.Context) (int, error) {
	return 0, fmt.Errorf("ExpirePipelines not implemented for PostgresStore")
}

func (s *PostgresStore) ExpireStalePipelines(_ context.Context, _ time.Time) (int, error) {
	return 0, fmt.Errorf("ExpireStalePipelines not implemented for PostgresStore")
}

func (s *PostgresStore) PurgePipelines(_ context.Context, _ time.Time) (int, error) {
	return 0, fmt.Errorf("PurgePipelines not implemented for PostgresStore")
}

// --- GovernanceStore (mirrors SQLiteStore against the governance_* tables) ---

// govProposalColumns is the SELECT projection shared by GetGovProposal and
// ListGovProposals; keep in lockstep with scanGovProposal.
const govProposalColumns = `proposal_id, operation, target_agent_id, target_pubkey,
	target_power, proposer_id, status, created_height, expiry_height,
	executed_height, reason, created_at`

// scanGovProposal reads one governance_proposals row in govProposalColumns
// order. created_at is rendered as RFC3339 to match the SQLite store's string.
func scanGovProposal(row interface{ Scan(...any) error }) (*GovProposal, error) {
	var p GovProposal
	var createdAt time.Time
	if err := row.Scan(&p.ProposalID, &p.Operation, &p.TargetAgentID, &p.TargetPubkey,
		&p.TargetPower, &p.ProposerID, &p.Status, &p.CreatedHeight, &p.ExpiryHeight,
		&p.ExecutedHeight, &p.Reason, &createdAt); err != nil {
		return nil, err
	}
	p.CreatedAt = createdAt.UTC().Format(time.RFC3339Nano)
	return &p, nil
}

// InsertGovProposal mirrors a governance proposal. ON CONFLICT DO NOTHING + a nil
// return keeps the abci flush replay-safe: a duplicate proposal_id on block
// replay must not error, which would abort the flush transaction and panic the
// node. Status changes flow through UpdateGovProposalStatus, so the original row
// is never overwritten here.
func (s *PostgresStore) InsertGovProposal(ctx context.Context, p *GovProposal) error {
	_, err := s.db.Exec(ctx, `
		INSERT INTO governance_proposals (proposal_id, operation, target_agent_id, target_pubkey,
			target_power, proposer_id, status, created_height, expiry_height, executed_height, reason)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
		ON CONFLICT (proposal_id) DO NOTHING`,
		p.ProposalID, p.Operation, p.TargetAgentID, p.TargetPubkey,
		p.TargetPower, p.ProposerID, p.Status, p.CreatedHeight,
		p.ExpiryHeight, p.ExecutedHeight, p.Reason)
	if err != nil {
		return fmt.Errorf("insert gov proposal: %w", err)
	}
	return nil
}

func (s *PostgresStore) GetGovProposal(ctx context.Context, proposalID string) (*GovProposal, error) {
	p, err := scanGovProposal(s.db.QueryRow(ctx, `SELECT `+govProposalColumns+`
		FROM governance_proposals WHERE proposal_id = $1`, proposalID))
	if err != nil {
		if err == pgx.ErrNoRows {
			return nil, fmt.Errorf("gov proposal not found: %s", proposalID)
		}
		return nil, fmt.Errorf("get gov proposal: %w", err)
	}
	return p, nil
}

func (s *PostgresStore) UpdateGovProposalStatus(ctx context.Context, proposalID, status string, executedHeight *int64) error {
	_, err := s.db.Exec(ctx, `
		UPDATE governance_proposals SET status = $1, executed_height = $2
		WHERE proposal_id = $3`, status, executedHeight, proposalID)
	if err != nil {
		return fmt.Errorf("update gov proposal status: %w", err)
	}
	return nil
}

func (s *PostgresStore) ListGovProposals(ctx context.Context, status string) ([]*GovProposal, error) {
	query := `SELECT ` + govProposalColumns + ` FROM governance_proposals`
	var args []any
	if status != "" {
		query += ` WHERE status = $1`
		args = append(args, status)
	}
	query += ` ORDER BY created_height DESC`

	rows, err := s.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list gov proposals: %w", err)
	}
	defer rows.Close()

	proposals := make([]*GovProposal, 0)
	for rows.Next() {
		p, scanErr := scanGovProposal(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("scan gov proposal: %w", scanErr)
		}
		proposals = append(proposals, p)
	}
	return proposals, rows.Err()
}

// InsertGovVote mirrors SQLite's INSERT OR REPLACE: a validator may revise its
// vote and replays must be idempotent, so upsert on the (proposal_id,
// validator_id) PK rather than erroring on conflict.
func (s *PostgresStore) InsertGovVote(ctx context.Context, v *GovVote) error {
	_, err := s.db.Exec(ctx, `
		INSERT INTO governance_votes (proposal_id, validator_id, decision, height)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (proposal_id, validator_id) DO UPDATE SET
			decision = EXCLUDED.decision, height = EXCLUDED.height`,
		v.ProposalID, v.ValidatorID, v.Decision, v.Height)
	if err != nil {
		return fmt.Errorf("insert gov vote: %w", err)
	}
	return nil
}

func (s *PostgresStore) GetGovVotes(ctx context.Context, proposalID string) ([]*GovVote, error) {
	rows, err := s.db.Query(ctx, `
		SELECT proposal_id, validator_id, decision, height
		FROM governance_votes WHERE proposal_id = $1 ORDER BY validator_id`, proposalID)
	if err != nil {
		return nil, fmt.Errorf("get gov votes: %w", err)
	}
	defer rows.Close()

	votes := make([]*GovVote, 0)
	for rows.Next() {
		var v GovVote
		if scanErr := rows.Scan(&v.ProposalID, &v.ValidatorID, &v.Decision, &v.Height); scanErr != nil {
			return nil, fmt.Errorf("scan gov vote: %w", scanErr)
		}
		votes = append(votes, &v)
	}
	return votes, rows.Err()
}
