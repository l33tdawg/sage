package store

// Domain-sync storage for v11.5 federation shared-domain replication.
//
// Three off-consensus tables (SQLite-only, mcp_tokens precedent — methods live
// on *SQLiteStore, NOT on the OffchainStore interface; Postgres-backed nodes
// disable sync entirely rather than half-running without these):
//
//   - sync_domains: which domains the LOCAL operator has consented to sync
//     with a given peer chain. Local config, deliberately NOT on the on-chain
//     cross_fed record — that blob is AppHash-visible and its tx-33 codec is
//     positional with no version byte, so extending it is a fork. Consent is
//     therefore asymmetric-by-construction: each side configures its own rows
//     and the receiver enforces its OWN rows on every push.
//
//   - sync_outbox: durable store-and-forward queue, keyed (remote_chain_id,
//     memory_id). Survives restarts; every enqueue path is INSERT OR IGNORE
//     on the PK because ABCI block replay after a flush panic legitimately
//     re-fires enqueue signals.
//
//   - sync_origin: provenance + admission ledger on the RECEIVING side, keyed
//     (origin_chain_id, origin_memory_id). Records every terminal admission
//     decision (including rejections) so redelivery replays the recorded
//     outcome instead of re-running gates, the anti-entropy digest never
//     re-offers refused items, and locally-committed copies are never
//     re-forwarded to anyone (loop prevention via local_memory_id lookup).
//
// last_error / outcome columns hold enum codes and status text only — never
// peer memory content (vault hygiene: content at rest is encrypted in the
// memories table; these tables must not leak plaintext beside it).

import (
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"
)

// Sync outbox states. pending -> delivering (claimed) -> delivered | rejected
// | failed; delivering falls back to pending on retryable errors.
const (
	SyncStatePending    = "pending"    // due (or backing off) for delivery
	SyncStateDelivering = "delivering" // claimed by a drainer pass
	SyncStateDelivered  = "delivered"  // handed to the peer's pipeline (peer lifecycle stays sovereign)
	SyncStateRejected   = "rejected"   // peer terminally refused (B-D1 cross-domain dup, clearance, consent, scope)
	SyncStateFailed     = "failed"     // terminal local failure (e.g. memory content no longer available)
)

func (s *SQLiteStore) LockSyncOriginRead() func() {
	s.syncOriginGate.RLock()
	return s.syncOriginGate.RUnlock
}

func (s *SQLiteStore) LockSyncOriginWrite() func() {
	s.syncOriginGate.Lock()
	return s.syncOriginGate.Unlock
}

// Sync origin outcomes recorded at admission time on the receiving side.
const (
	SyncOutcomeAdmitted             = "admitted"
	SyncOutcomeRejectedDupXDomain   = "rejected_dup_cross_domain"
	SyncOutcomeRejectedClearance    = "rejected_clearance"
	SyncOutcomeRejectedNotConsented = "rejected_not_consented"
	SyncOutcomeRejectedDomainScope  = "rejected_domain_scope"
)

// SyncOutboxItem is one queued delivery toward a peer chain.
type SyncOutboxItem struct {
	RemoteChainID string
	MemoryID      string
	State         string
	Attempts      int
	NextAttemptAt time.Time
	LastError     string
	CreatedAt     time.Time
	// OriginChainID is '' for a NATIVE row (this node authored MemoryID; the
	// drainer signs the item with the operator key) or the ORIGINAL origin chain
	// for a v11.8 RELAYED row (the drainer re-serves the stored origin_sig and
	// does NOT re-sign — docs §9.2).
	OriginChainID string
}

// SyncPeerDeliveryStatus is the peer-wide delivery projection used by the
// operator control plane. The v11.8 outbox predates first-class group IDs, so
// these counts deliberately describe the exact peer rather than pretending an
// overlapping domain can be attributed to one group. Backlog is the work that
// can still make progress without an operator requeue (pending + delivering).
type SyncPeerDeliveryStatus struct {
	Pending         int    `json:"pending"`
	Delivering      int    `json:"delivering"`
	Delivered       int    `json:"delivered"`
	Rejected        int    `json:"rejected"`
	Failed          int    `json:"failed"`
	Backlog         int    `json:"backlog"`
	LastDeliveredAt string `json:"last_delivered_at,omitempty"`
}

// SyncOrigin records where a synced copy came from and what the admission
// decision was. LocalMemoryID is set only for admitted copies.
type SyncOrigin struct {
	OriginChainID   string
	OriginMemoryID  string
	OriginCreatedAt string // opaque origin timestamp, stored verbatim
	// OriginAgentPubkey is the exact roster/authenticated ed25519 identity whose
	// signature was verified when this copy was admitted. Group digest/relay
	// queries bind it to the current same-group origin member, preventing two
	// agents on one chain from being conflated across groups.
	OriginAgentPubkey string
	LocalMemoryID     string
	DomainTag         string
	ContentHash       string
	Classification    int
	MemoryType        string
	Outcome           string
	// OriginSig is the ORIGIN agent's ed25519 signature persisted at admission
	// (v11.8 mesh relay, docs §9.2). Nil for pre-v11.8 pairwise rows / rejections;
	// a relayer re-serves it verbatim so the receiver verifies authenticity
	// against the origin's roster key, never the relayer's.
	OriginSig []byte
	CreatedAt time.Time
}

// SyncCopySourceSummary is the durable, content-free provenance catalogue for
// retained copies. It intentionally survives peer revoke with only the origin
// chain, local domain, and count.
type SyncCopySourceSummary struct {
	DomainTag     string `json:"domain"`
	OriginChainID string `json:"chain_id"`
	MemoryCount   int    `json:"memory_count"`
}

// SyncOriginPending is a durable pre-broadcast quarantine. Its local ID is
// excluded from all re-forward scans before the receiver submits the copy to
// consensus, closing the commit-to-provenance crash window.
type SyncOriginPending struct {
	OriginChainID   string
	OriginMemoryID  string
	OriginCreatedAt string
	LocalMemoryID   string
	DomainTag       string
	ContentHash     string
	Classification  int
	MemoryType      string
	SubmittingAgent string
}

type SyncControl struct {
	RemoteChainID     string
	Role              string
	ControllerChainID string
	ControllerAgentID string
	// PeerAgentID is the remote node-operator key frozen during JOIN. It is
	// distinct from ControllerAgentID: on a host-side row the historical
	// controller is local, while peer-authenticated v3 policy/write requests must
	// still be pinned to the guest operator that completed the ceremony.
	PeerAgentID         string
	PolicyEpoch         string
	RemoteCAPin         string
	BindingState        string
	PolicyVersion       int
	Revision            int64
	PolicyHash          string
	DeliveredRevision   int64
	RemotePolicyVersion int
	RemoteRevision      int64
	RemotePolicyHash    string
}

const (
	FederationConnectionRevokedLocally = "revoked_locally"
	FederationConnectionRevokedByPeer  = "revoked_by_peer"
)

// FederationConnectionEvent is node-local presentation metadata for an
// immutable cross_fed audit row. It never grants authority; it only lets
// CEREBRUM explain why a past connection ended.
type FederationConnectionEvent struct {
	RemoteChainID string `json:"remote_chain_id"`
	Event         string `json:"event"`
	Message       string `json:"message,omitempty"`
	CreatedAt     string `json:"created_at"`
}

const (
	SyncDirectionLocalPublish    = "local_publish"
	SyncDirectionLocalSubscribe  = "local_subscribe"
	SyncDirectionRemotePublish   = "remote_publish"
	SyncDirectionRemoteSubscribe = "remote_subscribe"
)

// CommittedHashMatch is one committed memory row matching a content hash,
// used by the B-D1 cross-domain duplicate gate.
type CommittedHashMatch struct {
	MemoryID  string
	DomainTag string
}

// likeEscapeSubtree builds the LIKE pattern that matches a domain's subtree
// ("hr" -> "hr.%"), escaping any LIKE metacharacters in the domain itself so a
// tag containing % or _ can't widen the match (defense-in-depth: sync_domains
// are validated concrete at the CRUD layer, but the store shouldn't rely on
// that). Pair with `ESCAPE '\'` in the query.
func likeEscapeSubtree(domain string) string {
	r := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)
	return r.Replace(domain) + ".%"
}

// migrateSyncTables creates the three domain-sync tables on first boot.
// Idempotent (CREATE IF NOT EXISTS), same shape as migrateMCPTokens.
func (s *SQLiteStore) migrateSyncTables(ctx context.Context) {
	_, _ = s.writeExecContext(ctx, `
	CREATE TABLE IF NOT EXISTS sync_domains (
		remote_chain_id TEXT NOT NULL,
		domain_tag      TEXT NOT NULL,
		created_at      TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
		PRIMARY KEY (remote_chain_id, domain_tag)
	)`)
	_, _ = s.writeExecContext(ctx, `
	CREATE TABLE IF NOT EXISTS sync_outbox (
		remote_chain_id TEXT NOT NULL,
		memory_id       TEXT NOT NULL,
		state           TEXT NOT NULL DEFAULT 'pending'
		                CHECK (state IN ('pending','delivering','delivered','rejected','failed')),
		attempts        INTEGER NOT NULL DEFAULT 0,
		next_attempt_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
		last_error      TEXT,
		created_at      TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
		delivered_at    TEXT NOT NULL DEFAULT '',
		PRIMARY KEY (remote_chain_id, memory_id)
	)`)
	_, _ = s.writeExecContext(ctx,
		`CREATE INDEX IF NOT EXISTS idx_sync_outbox_due ON sync_outbox(state, next_attempt_at)`)
	_, _ = s.writeExecContext(ctx, `
	CREATE TABLE IF NOT EXISTS sync_origin (
		origin_chain_id   TEXT NOT NULL,
		origin_memory_id  TEXT NOT NULL,
		origin_created_at TEXT NOT NULL DEFAULT '',
		origin_agent_pubkey TEXT NOT NULL DEFAULT '',
		local_memory_id   TEXT NOT NULL DEFAULT '',
		domain_tag        TEXT NOT NULL DEFAULT '',
		content_hash      TEXT NOT NULL DEFAULT '',
		classification    INTEGER NOT NULL DEFAULT 0,
		memory_type       TEXT NOT NULL DEFAULT '',
		outcome           TEXT NOT NULL
		                  CHECK (outcome IN ('admitted','rejected_dup_cross_domain','rejected_clearance','rejected_not_consented','rejected_domain_scope')),
		created_at        TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
		PRIMARY KEY (origin_chain_id, origin_memory_id)
	)`)
	_, _ = s.writeExecContext(ctx,
		`CREATE INDEX IF NOT EXISTS idx_sync_origin_domain ON sync_origin(origin_chain_id, domain_tag)`)
	_, _ = s.writeExecContext(ctx,
		`CREATE INDEX IF NOT EXISTS idx_sync_origin_local ON sync_origin(local_memory_id) WHERE local_memory_id != ''`)
	_, _ = s.writeExecContext(ctx, `
	CREATE TABLE IF NOT EXISTS sync_origin_pending (
		origin_chain_id   TEXT NOT NULL,
		origin_memory_id  TEXT NOT NULL,
		origin_created_at TEXT NOT NULL DEFAULT '',
		local_memory_id   TEXT NOT NULL,
		domain_tag        TEXT NOT NULL DEFAULT '',
		content_hash      TEXT NOT NULL,
		classification    INTEGER NOT NULL,
		memory_type       TEXT NOT NULL,
		submitting_agent  TEXT NOT NULL,
		created_at        TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
		PRIMARY KEY (origin_chain_id, origin_memory_id)
	)`)
	_, _ = s.writeExecContext(ctx,
		`CREATE INDEX IF NOT EXISTS idx_sync_origin_pending_local ON sync_origin_pending(local_memory_id)`)
	_, _ = s.writeExecContext(ctx, `
	CREATE TABLE IF NOT EXISTS sync_control (
		remote_chain_id      TEXT PRIMARY KEY,
		role                 TEXT NOT NULL CHECK (role IN ('host','guest')),
		controller_chain_id  TEXT NOT NULL,
		controller_agent_id  TEXT NOT NULL,
		peer_agent_id        TEXT NOT NULL DEFAULT '',
		policy_epoch         TEXT NOT NULL,
		remote_ca_pin        TEXT NOT NULL,
		binding_state        TEXT NOT NULL CHECK (binding_state IN ('pending','active')),
		policy_version       INTEGER NOT NULL DEFAULT 3,
		revision             INTEGER NOT NULL DEFAULT 0,
		policy_hash          TEXT NOT NULL DEFAULT '',
		delivered_revision   INTEGER NOT NULL DEFAULT 0,
		remote_policy_version INTEGER NOT NULL DEFAULT 0,
		remote_revision       INTEGER NOT NULL DEFAULT 0,
		remote_policy_hash    TEXT NOT NULL DEFAULT '',
		updated_at           TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
	)`)
	_, _ = s.writeExecContext(ctx, `
	CREATE TABLE IF NOT EXISTS sync_directional_domains (
		remote_chain_id TEXT NOT NULL,
		direction       TEXT NOT NULL CHECK (direction IN ('local_publish','local_subscribe','remote_publish','remote_subscribe')),
		domain_tag      TEXT NOT NULL,
		created_at      TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
		PRIMARY KEY (remote_chain_id, direction, domain_tag)
	)`)
	// fed_peer_names: the friendly label a peer network chose for itself, learned
	// at join time. Purely a local display convenience (the connections list shows
	// it in place of the raw chain id); never authoritative, never on-chain.
	_, _ = s.writeExecContext(ctx, `
	CREATE TABLE IF NOT EXISTS fed_peer_names (
		remote_chain_id TEXT PRIMARY KEY,
		name            TEXT NOT NULL,
		updated_at      TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
	)`)
	// fed_connection_events explains immutable revoked rows in CEREBRUM. It is
	// deliberately separate from sync_control because revocation purges that
	// live capability binding. A fresh enrollment clears the old event.
	_, _ = s.writeExecContext(ctx, `
	CREATE TABLE IF NOT EXISTS fed_connection_events (
		remote_chain_id TEXT PRIMARY KEY,
		event           TEXT NOT NULL CHECK (event IN ('revoked_locally','revoked_by_peer')),
		message         TEXT NOT NULL DEFAULT '',
		created_at      TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
	)`)
	// v11.8 mesh pull-relay (docs §9.2 must-fix #1). Both additive + idempotent,
	// pragma-guarded (the migrateTaskPickup / sync_control.group_id idiom):
	//   - sync_origin.origin_sig: the ORIGIN agent's ed25519 signature over the
	//     admitted copy, persisted so a relayer can re-serve the copy VERBATIM
	//     and the receiver verifies it against the origin's roster key. Without
	//     it a relayer cannot re-attribute authentically (the blocking gap).
	//   - sync_outbox.origin_chain_id: '' = a NATIVE row (this node is the
	//     origin, sign at drain with the operator key); non-'' = a RELAYED row
	//     carrying the ORIGINAL origin chain while memory_id still points at the
	//     LOCAL copy for content, so one drain loop serves both.
	var hasOriginSig int
	if err := s.conn.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM pragma_table_info('sync_origin') WHERE name='origin_sig'`).Scan(&hasOriginSig); err == nil && hasOriginSig == 0 {
		_, _ = s.writeExecContext(ctx, `ALTER TABLE sync_origin ADD COLUMN origin_sig BLOB`)
	}
	var hasOriginAgent int
	if err := s.conn.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM pragma_table_info('sync_origin') WHERE name='origin_agent_pubkey'`).Scan(&hasOriginAgent); err == nil && hasOriginAgent == 0 {
		_, _ = s.writeExecContext(ctx, `ALTER TABLE sync_origin ADD COLUMN origin_agent_pubkey TEXT NOT NULL DEFAULT ''`)
	}
	for _, col := range []struct {
		name string
		ddl  string
	}{
		{"content_hash", `ALTER TABLE sync_origin ADD COLUMN content_hash TEXT NOT NULL DEFAULT ''`},
		{"classification", `ALTER TABLE sync_origin ADD COLUMN classification INTEGER NOT NULL DEFAULT 0`},
		{"memory_type", `ALTER TABLE sync_origin ADD COLUMN memory_type TEXT NOT NULL DEFAULT ''`},
	} {
		var found int
		if err := s.conn.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM pragma_table_info('sync_origin') WHERE name=?`, col.name).Scan(&found); err == nil && found == 0 {
			_, _ = s.writeExecContext(ctx, col.ddl)
		}
	}
	// Existing admitted rows predate the immutable metadata columns above.
	// Backfill from the locally committed copy instead of accepting the column
	// defaults (notably classification=0, which would relabel confidential
	// retained copies as PUBLIC in recall provenance). Never replace an admitted
	// hash or wire type: a task is intentionally stored locally as a fact.
	_, _ = s.writeExecContext(ctx, `
		UPDATE sync_origin
		   SET content_hash = COALESCE(NULLIF(content_hash, ''), (
		           SELECT lower(hex(m.content_hash)) FROM memories m
		            WHERE m.memory_id = sync_origin.local_memory_id
		       ), content_hash),
		       classification = COALESCE((
		           SELECT m.classification FROM memories m
		            WHERE m.memory_id = sync_origin.local_memory_id
		       ), classification),
		       memory_type = COALESCE(NULLIF(memory_type, ''), (
		           SELECT m.memory_type FROM memories m
		            WHERE m.memory_id = sync_origin.local_memory_id
		       ), memory_type)
		 WHERE outcome = 'admitted' AND local_memory_id != ''`)
	var hasOriginChain int
	if err := s.conn.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM pragma_table_info('sync_outbox') WHERE name='origin_chain_id'`).Scan(&hasOriginChain); err == nil && hasOriginChain == 0 {
		_, _ = s.writeExecContext(ctx, `ALTER TABLE sync_outbox ADD COLUMN origin_chain_id TEXT NOT NULL DEFAULT ''`)
	}
	// Existing v11.5-v11.10 rows have no trustworthy terminal timestamp. Preserve
	// them with an empty value and timestamp only future successful transitions.
	var hasDeliveredAt int
	if err := s.conn.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM pragma_table_info('sync_outbox') WHERE name='delivered_at'`).Scan(&hasDeliveredAt); err == nil && hasDeliveredAt == 0 {
		_, _ = s.writeExecContext(ctx, `ALTER TABLE sync_outbox ADD COLUMN delivered_at TEXT NOT NULL DEFAULT ''`)
	}
	// Existing host-managed links used the bilateral v1 interpretation. Preserve
	// that behavior until their host explicitly publishes a v2 policy; fresh
	// databases get the CREATE-table default above.
	var hasPolicyVersion int
	if err := s.conn.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM pragma_table_info('sync_control') WHERE name='policy_version'`).Scan(&hasPolicyVersion); err == nil && hasPolicyVersion == 0 {
		_, _ = s.writeExecContext(ctx, `ALTER TABLE sync_control ADD COLUMN policy_version INTEGER NOT NULL DEFAULT 1`)
	}
	for _, col := range []struct {
		name string
		ddl  string
	}{
		{"peer_agent_id", `ALTER TABLE sync_control ADD COLUMN peer_agent_id TEXT NOT NULL DEFAULT ''`},
		{"remote_policy_version", `ALTER TABLE sync_control ADD COLUMN remote_policy_version INTEGER NOT NULL DEFAULT 0`},
		{"remote_revision", `ALTER TABLE sync_control ADD COLUMN remote_revision INTEGER NOT NULL DEFAULT 0`},
		{"remote_policy_hash", `ALTER TABLE sync_control ADD COLUMN remote_policy_hash TEXT NOT NULL DEFAULT ''`},
	} {
		var found int
		if err := s.conn.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM pragma_table_info('sync_control') WHERE name=?`, col.name).Scan(&found); err == nil && found == 0 {
			_, _ = s.writeExecContext(ctx, col.ddl)
		}
	}
	// The legacy guest-side controller was the remote host, so that identity is
	// already ceremony-frozen and can be backfilled safely. A legacy host-side
	// row names the LOCAL controller and has no trustworthy key in this table;
	// leave it empty until Manager verifies the exact two-member ceremony roster
	// and freezes the recovered guest key with FreezeSyncControlPeerAgent.
	_, _ = s.writeExecContext(ctx, `UPDATE sync_control SET peer_agent_id=controller_agent_id
		WHERE peer_agent_id='' AND role='guest'`)
}

func (s *SQLiteStore) PrepareSyncControl(ctx context.Context, c SyncControl) error {
	if c.RemoteChainID == "" || (c.Role != "host" && c.Role != "guest") || c.ControllerChainID == "" ||
		c.ControllerAgentID == "" || c.PolicyEpoch == "" || c.RemoteCAPin == "" {
		return fmt.Errorf("incomplete sync control binding")
	}
	if c.PolicyVersion == 0 {
		c.PolicyVersion = 3
	}
	_, err := s.writeExecContext(ctx, `
		INSERT INTO sync_control (remote_chain_id, role, controller_chain_id, controller_agent_id, peer_agent_id,
			policy_epoch, remote_ca_pin, binding_state, policy_version)
		VALUES (?, ?, ?, ?, ?, ?, ?, 'pending', ?)
		ON CONFLICT(remote_chain_id) DO UPDATE SET
			role=excluded.role, controller_chain_id=excluded.controller_chain_id,
			controller_agent_id=excluded.controller_agent_id, peer_agent_id=excluded.peer_agent_id,
			policy_epoch=excluded.policy_epoch,
			remote_ca_pin=excluded.remote_ca_pin, policy_version=excluded.policy_version,
			revision=0, policy_hash='', delivered_revision=0,
			remote_policy_version=0, remote_revision=0, remote_policy_hash='',
			updated_at=strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
		WHERE sync_control.binding_state='pending'`,
		c.RemoteChainID, c.Role, c.ControllerChainID, c.ControllerAgentID, c.PeerAgentID,
		c.PolicyEpoch, c.RemoteCAPin, c.PolicyVersion)
	if err != nil {
		return err
	}
	existing, err := s.GetSyncControl(ctx, c.RemoteChainID)
	if err != nil {
		return err
	}
	if existing == nil || existing.Role != c.Role || existing.ControllerChainID != c.ControllerChainID ||
		existing.ControllerAgentID != c.ControllerAgentID || existing.PeerAgentID != c.PeerAgentID ||
		existing.PolicyEpoch != c.PolicyEpoch ||
		existing.RemoteCAPin != c.RemoteCAPin || existing.PolicyVersion != c.PolicyVersion {
		return fmt.Errorf("different sync controller binding already exists; revoke before re-enrolling")
	}
	return nil
}

// SetFederationConnectionEvent records why a past agreement row is no longer
// live. It is presentation-only and cannot influence any authorization path.
func (s *SQLiteStore) SetFederationConnectionEvent(ctx context.Context, event FederationConnectionEvent) error {
	if strings.TrimSpace(event.RemoteChainID) == "" || strings.TrimSpace(event.RemoteChainID) != event.RemoteChainID {
		return fmt.Errorf("remote chain id is required")
	}
	if event.Event != FederationConnectionRevokedLocally && event.Event != FederationConnectionRevokedByPeer {
		return fmt.Errorf("unsupported federation connection event %q", event.Event)
	}
	if len(event.Message) > 512 {
		return fmt.Errorf("federation connection event message is too long")
	}
	_, err := s.writeExecContext(ctx, `INSERT INTO fed_connection_events(remote_chain_id,event,message)
		VALUES(?,?,?) ON CONFLICT(remote_chain_id) DO UPDATE SET event=excluded.event,
		message=excluded.message, created_at=strftime('%Y-%m-%dT%H:%M:%fZ','now')`,
		event.RemoteChainID, event.Event, event.Message)
	return err
}

func (s *SQLiteStore) GetFederationConnectionEvent(ctx context.Context, remoteChainID string) (*FederationConnectionEvent, error) {
	event := &FederationConnectionEvent{}
	err := s.conn.QueryRowContext(ctx, `SELECT remote_chain_id,event,message,created_at
		FROM fed_connection_events WHERE remote_chain_id=?`, remoteChainID).
		Scan(&event.RemoteChainID, &event.Event, &event.Message, &event.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get federation connection event: %w", err)
	}
	return event, nil
}

// ActivatePrivateSyncControl installs a hidden directory before a new JOIN or
// introduction becomes visible. Retrying an active epoch preserves operator edits.
func (s *SQLiteStore) ActivatePrivateSyncControl(ctx context.Context, remoteChainID, epoch string) error {
	return s.activateSyncControl(ctx, remoteChainID, epoch, true)
}

// ActivateSyncControl retains the original unconfigured directory for legacy bindings.
func (s *SQLiteStore) ActivateSyncControl(ctx context.Context, remoteChainID, epoch string) error {
	return s.activateSyncControl(ctx, remoteChainID, epoch, false)
}

func (s *SQLiteStore) activateSyncControl(ctx context.Context, remoteChainID, epoch string, private bool) error {
	unlock := s.LockSyncPolicyWrite()
	defer unlock()
	return s.RunInTx(ctx, func(txStore OffchainStore) error {
		tx := txStore.(*SQLiteStore)
		var state string
		if err := tx.conn.QueryRowContext(ctx, `SELECT binding_state FROM sync_control WHERE remote_chain_id=? AND policy_epoch=?`,
			remoteChainID, epoch).Scan(&state); err != nil {
			return fmt.Errorf("sync control binding not found: %w", err)
		}
		if state == "active" {
			return nil
		}
		if private {
			if _, err := tx.writeExecContext(ctx, `DELETE FROM federated_agent_exposure_agent WHERE remote_chain_id=?`, remoteChainID); err != nil {
				return err
			}
			result, err := tx.writeExecContext(ctx, `INSERT INTO federated_agent_exposure
				(remote_chain_id, peer_agent_id, policy_epoch, remote_ca_pin, mode, revision)
				SELECT remote_chain_id, peer_agent_id, policy_epoch, remote_ca_pin, 'none', 1
				FROM sync_control WHERE remote_chain_id=? AND policy_epoch=? AND peer_agent_id<>'' AND remote_ca_pin<>''
				ON CONFLICT(remote_chain_id) DO UPDATE SET peer_agent_id=excluded.peer_agent_id,
					policy_epoch=excluded.policy_epoch, remote_ca_pin=excluded.remote_ca_pin,
					mode='none', revision=revision+1, updated_at=strftime('%Y-%m-%dT%H:%M:%fZ', 'now')`, remoteChainID, epoch)
			if err != nil {
				return fmt.Errorf("initialize private directory: %w", err)
			}
			if n, err := result.RowsAffected(); err != nil || n != 1 {
				return fmt.Errorf("private directory requires a bound peer")
			}
		}
		if _, err := tx.writeExecContext(ctx, `DELETE FROM sync_domains WHERE remote_chain_id=?`, remoteChainID); err != nil {
			return err
		}
		if _, err := tx.writeExecContext(ctx, `DELETE FROM sync_outbox WHERE remote_chain_id=?`, remoteChainID); err != nil {
			return err
		}
		if _, err := tx.writeExecContext(ctx, `DELETE FROM sync_directional_domains WHERE remote_chain_id=?`, remoteChainID); err != nil {
			return err
		}
		if _, err := tx.writeExecContext(ctx, `UPDATE sync_control SET binding_state='active', revision=0,
			policy_hash='', delivered_revision=0, remote_policy_version=0, remote_revision=0,
			remote_policy_hash='', updated_at=strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
			WHERE remote_chain_id=? AND policy_epoch=?`, remoteChainID, epoch); err != nil {
			return err
		}
		if _, err := tx.writeExecContext(ctx, `DELETE FROM fed_connection_events WHERE remote_chain_id=?`, remoteChainID); err != nil {
			return fmt.Errorf("clear retired federation connection event: %w", err)
		}
		return nil
	})
}

// FreezeSyncControlPeerAgent upgrades a legacy active binding after the
// Manager has recovered the remote operator from ceremony-authenticated
// artifacts. It is a compare-and-freeze operation: the epoch and CA pin must
// still match, an existing peer key may only match exactly, and no caller can
// use it to replace the identity on an active connection.
func (s *SQLiteStore) FreezeSyncControlPeerAgent(ctx context.Context, remoteChainID, epoch, remoteCAPin, peerAgentID string) error {
	if err := validatePeerRBACIdentity(remoteChainID, peerAgentID, CurrentPeerRBACPolicyVersion); err != nil {
		return err
	}
	if epoch == "" || remoteCAPin == "" {
		return fmt.Errorf("sync peer binding epoch and remote CA pin are required")
	}
	return s.RunInTx(ctx, func(txStore OffchainStore) error {
		tx := txStore.(*SQLiteStore)
		var existingPeer, existingEpoch, existingCAPin, state string
		if err := tx.conn.QueryRowContext(ctx, `SELECT peer_agent_id, policy_epoch, remote_ca_pin, binding_state
			FROM sync_control WHERE remote_chain_id=?`, remoteChainID).
			Scan(&existingPeer, &existingEpoch, &existingCAPin, &state); err != nil {
			return fmt.Errorf("read sync peer binding: %w", err)
		}
		if state != "active" || existingEpoch != epoch || existingCAPin != remoteCAPin {
			return fmt.Errorf("%w: active sync ceremony generation changed", ErrPeerRBACBindingMismatch)
		}
		if existingPeer != "" {
			if existingPeer != peerAgentID {
				return fmt.Errorf("%w: sync peer identity already frozen", ErrPeerRBACBindingMismatch)
			}
			return nil
		}
		if _, err := tx.writeExecContext(ctx, `UPDATE sync_control SET peer_agent_id=?,
			updated_at=strftime('%Y-%m-%dT%H:%M:%fZ','now')
			WHERE remote_chain_id=? AND peer_agent_id='' AND policy_epoch=? AND remote_ca_pin=? AND binding_state='active'`,
			peerAgentID, remoteChainID, epoch, remoteCAPin); err != nil {
			return fmt.Errorf("freeze sync peer binding: %w", err)
		}
		return nil
	})
}

func (s *SQLiteStore) DeleteSyncControl(ctx context.Context, remoteChainID string) error {
	return s.RunInTx(ctx, func(txStore OffchainStore) error {
		tx := txStore.(*SQLiteStore)
		if _, err := tx.writeExecContext(ctx, `DELETE FROM sync_control WHERE remote_chain_id=?`, remoteChainID); err != nil {
			return err
		}
		_, err := tx.writeExecContext(ctx, `DELETE FROM fed_pipe_remote_contact_snapshot WHERE remote_chain_id=?`, remoteChainID)
		if err != nil {
			return err
		}
		_, err = tx.writeExecContext(ctx, `DELETE FROM fed_message_admission_ticket WHERE remote_chain_id=?`, remoteChainID)
		return err
	})
}

func (s *SQLiteStore) PurgeSyncPeerState(ctx context.Context, remoteChainID string) error {
	unlock := s.LockSyncPolicyWrite()
	defer unlock()
	originUnlock := s.LockSyncOriginWrite()
	defer originUnlock()
	return s.RunInTx(ctx, func(txStore OffchainStore) error {
		tx := txStore.(*SQLiteStore)
		// A revoked agreement is a clean break, not a paused relationship. Retire
		// only a legacy two-member group that exists solely for this pairing. A
		// multi-member group belongs to its controller and remaining members; one
		// guest leaving must not make it disappear for everyone else.
		if _, err := tx.writeExecContext(ctx, `
			INSERT OR IGNORE INTO sync_group_retired(group_id, retired_for_chain, reason)
			SELECT m.group_id, ?, 'trusted relationship revoked'
			FROM sync_group_member m
			WHERE m.member_chain_id=?
			  AND (SELECT COUNT(*) FROM sync_group_member all_members
			       WHERE all_members.group_id=m.group_id) = 2`, remoteChainID, remoteChainID); err != nil {
			return fmt.Errorf("retire sync groups for revoked peer: %w", err)
		}
		if _, err := tx.writeExecContext(ctx, `DELETE FROM sync_domains WHERE remote_chain_id=?`, remoteChainID); err != nil {
			return fmt.Errorf("purge sync domains: %w", err)
		}
		if _, err := tx.writeExecContext(ctx, `DELETE FROM sync_outbox WHERE remote_chain_id=?`, remoteChainID); err != nil {
			return fmt.Errorf("purge sync outbox: %w", err)
		}
		if _, err := tx.writeExecContext(ctx, `DELETE FROM sync_control WHERE remote_chain_id=?`, remoteChainID); err != nil {
			return fmt.Errorf("purge sync control: %w", err)
		}
		if _, err := tx.writeExecContext(ctx, `DELETE FROM sync_directional_domains WHERE remote_chain_id=?`, remoteChainID); err != nil {
			return fmt.Errorf("purge directional sync domains: %w", err)
		}
		if _, err := tx.writeExecContext(ctx, `DELETE FROM fed_pipe_contact_acceptance WHERE remote_chain_id=?`, remoteChainID); err != nil {
			return fmt.Errorf("purge federated pipe contact acceptance: %w", err)
		}
		if _, err := tx.writeExecContext(ctx, `DELETE FROM fed_pipe_remote_contact_snapshot WHERE remote_chain_id=?`, remoteChainID); err != nil {
			return fmt.Errorf("purge federated pipe remote contact snapshot: %w", err)
		}
		if _, err := tx.writeExecContext(ctx, `DELETE FROM fed_message_admission_ticket WHERE remote_chain_id=?`, remoteChainID); err != nil {
			return fmt.Errorf("purge federated message admission tickets: %w", err)
		}
		// Retiring a peer generation is terminal for every in-flight pipeline in
		// either direction. Fail the user-visible rows and pending delivery events
		// in the same transaction so they cannot become quota-consuming zombies or
		// revive under a quick re-pair. Keep only payload-free failed metadata until
		// the exact local signing agent claims its one-shot delivery notice; scrub
		// the signed request/proof immediately. Replay tombstones are deliberately
		// preserved in pipeline_transport_dedup.
		if _, err := tx.writeExecContext(ctx, `UPDATE pipeline_messages SET status='failed'
			WHERE status IN ('pending','claimed') AND (source_chain_id=? OR destination_chain_id=?)`,
			remoteChainID, remoteChainID); err != nil {
			return fmt.Errorf("fail retired federated pipelines: %w", err)
		}
		if _, err := tx.writeExecContext(ctx, `UPDATE pipeline_transport_outbox
			SET state='failed',
				attempts=attempts + CASE WHEN state='pending' THEN 1 ELSE 0 END,
				next_attempt_at=strftime('%Y-%m-%dT%H:%M:%fZ','now'),
				last_error=CASE WHEN state='pending'
					THEN 'federation connection revoked before delivery' ELSE last_error END,
				proof_signature=X'', proof_timestamp=0, proof_nonce=X'', proof_canonical=''
			WHERE remote_chain_id=? AND (state='pending' OR (state='failed' AND reported_at IS NULL))`,
			remoteChainID); err != nil {
			return fmt.Errorf("fail retired federated pipeline outbox: %w", err)
		}
		if _, err := tx.writeExecContext(ctx, `DELETE FROM pipeline_transport_outbox
			WHERE remote_chain_id=? AND NOT (state='failed' AND reported_at IS NULL)`, remoteChainID); err != nil {
			return fmt.Errorf("purge federated pipeline outbox: %w", err)
		}
		// Trust revocation must make authorization deny-all immediately. Preserve
		// only the header while a managed Write grant still needs tx-7 cleanup;
		// retaining old domain rows would let Read/Copy (or a stale preview Write)
		// resurrect if the same chain/operator re-paired before cleanup completed.
		if _, err := tx.writeExecContext(ctx, `DELETE FROM peer_rbac_domain WHERE remote_chain_id=?`, remoteChainID); err != nil {
			return fmt.Errorf("clear revoked peer RBAC domains: %w", err)
		}
		var managedGrantCount int
		if err := tx.conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM peer_rbac_managed_grant
			WHERE remote_chain_id=?`, remoteChainID).Scan(&managedGrantCount); err != nil {
			return fmt.Errorf("count managed peer grants: %w", err)
		}
		if managedGrantCount == 0 {
			if _, err := tx.writeExecContext(ctx, `DELETE FROM peer_rbac_policy WHERE remote_chain_id=?`, remoteChainID); err != nil {
				return fmt.Errorf("purge retired peer RBAC policy: %w", err)
			}
		}
		// A revoke removes transport/policy state, not the fact that an already
		// committed local memory originated elsewhere. Promote crash-window
		// quarantines whose deterministic copy exists before clearing pending.
		if _, err := tx.writeExecContext(ctx, `INSERT OR IGNORE INTO sync_origin
			(origin_chain_id, origin_memory_id, origin_created_at, local_memory_id, domain_tag, outcome)
			SELECT p.origin_chain_id, p.origin_memory_id, p.origin_created_at, p.local_memory_id, p.domain_tag, 'admitted'
			FROM sync_origin_pending p WHERE p.origin_chain_id=?
			AND EXISTS (SELECT 1 FROM memories m WHERE m.memory_id=p.local_memory_id
				AND m.domain_tag=p.domain_tag AND lower(hex(m.content_hash))=lower(p.content_hash)
				AND m.classification=p.classification AND m.memory_type=p.memory_type
				AND m.submitting_agent=p.submitting_agent)`, remoteChainID); err != nil {
			return fmt.Errorf("promote pending sync origins: %w", err)
		}
		if _, err := tx.writeExecContext(ctx, `DELETE FROM sync_origin_pending
			WHERE origin_chain_id=? AND EXISTS (
				SELECT 1 FROM sync_origin so WHERE so.origin_chain_id=sync_origin_pending.origin_chain_id
					AND so.origin_memory_id=sync_origin_pending.origin_memory_id
					AND so.local_memory_id=sync_origin_pending.local_memory_id AND so.local_memory_id!='')`, remoteChainID); err != nil {
			return fmt.Errorf("purge pending sync origins: %w", err)
		}
		return nil
	})
}

func (s *SQLiteStore) GetSyncControl(ctx context.Context, remoteChainID string) (*SyncControl, error) {
	c := &SyncControl{}
	err := s.conn.QueryRowContext(ctx, `SELECT remote_chain_id, role, controller_chain_id,
		controller_agent_id, peer_agent_id, policy_epoch, remote_ca_pin, binding_state, policy_version, revision,
		policy_hash, delivered_revision, remote_policy_version, remote_revision, remote_policy_hash
		FROM sync_control WHERE remote_chain_id=?`, remoteChainID).
		Scan(&c.RemoteChainID, &c.Role, &c.ControllerChainID, &c.ControllerAgentID, &c.PeerAgentID, &c.PolicyEpoch,
			&c.RemoteCAPin, &c.BindingState, &c.PolicyVersion, &c.Revision, &c.PolicyHash, &c.DeliveredRevision,
			&c.RemotePolicyVersion, &c.RemoteRevision, &c.RemotePolicyHash)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return c, err
}

// ListSyncControls enumerates every live or crash-stranded local federation
// binding. Authorization never uses this list; the Manager uses it only to
// reconcile node-local artifacts whose on-chain agreement is no longer active.
func (s *SQLiteStore) ListSyncControls(ctx context.Context) ([]SyncControl, error) {
	rows, err := s.conn.QueryContext(ctx, `SELECT remote_chain_id, role, controller_chain_id,
		controller_agent_id, peer_agent_id, policy_epoch, remote_ca_pin, binding_state, policy_version, revision,
		policy_hash, delivered_revision, remote_policy_version, remote_revision, remote_policy_hash
		FROM sync_control ORDER BY remote_chain_id`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := make([]SyncControl, 0)
	for rows.Next() {
		var c SyncControl
		if err := rows.Scan(&c.RemoteChainID, &c.Role, &c.ControllerChainID, &c.ControllerAgentID,
			&c.PeerAgentID, &c.PolicyEpoch, &c.RemoteCAPin, &c.BindingState, &c.PolicyVersion, &c.Revision,
			&c.PolicyHash, &c.DeliveredRevision, &c.RemotePolicyVersion, &c.RemoteRevision, &c.RemotePolicyHash); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

func (s *SQLiteStore) ListPendingSyncControls(ctx context.Context) ([]SyncControl, error) {
	rows, err := s.conn.QueryContext(ctx, `SELECT remote_chain_id, role, controller_chain_id,
		controller_agent_id, peer_agent_id, policy_epoch, remote_ca_pin, binding_state, policy_version, revision,
		policy_hash, delivered_revision, remote_policy_version, remote_revision, remote_policy_hash
		FROM sync_control
		WHERE binding_state='active' AND revision > delivered_revision
		AND (role='host' OR policy_version >= 3) ORDER BY remote_chain_id`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []SyncControl
	for rows.Next() {
		var c SyncControl
		if err := rows.Scan(&c.RemoteChainID, &c.Role, &c.ControllerChainID, &c.ControllerAgentID,
			&c.PeerAgentID, &c.PolicyEpoch, &c.RemoteCAPin, &c.BindingState, &c.PolicyVersion, &c.Revision, &c.PolicyHash, &c.DeliveredRevision,
			&c.RemotePolicyVersion, &c.RemoteRevision, &c.RemotePolicyHash); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

func (s *SQLiteStore) MarkSyncPolicyDelivered(ctx context.Context, remoteChainID, epoch string, revision int64) error {
	_, err := s.writeExecContext(ctx, `UPDATE sync_control SET delivered_revision = CASE
		WHEN delivered_revision < ? THEN ? ELSE delivered_revision END,
		updated_at=strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
		WHERE remote_chain_id=? AND policy_epoch=?`, revision, revision, remoteChainID, epoch)
	return err
}

// ApplySyncPolicy atomically advances the controller snapshot and replaces the
// effective domains. The caller has already authenticated treaty/controller.
func (s *SQLiteStore) ApplySyncPolicy(ctx context.Context, remoteChainID, epoch string, revision int64, policyHash string, domains []string) (string, error) {
	return s.ApplySyncPolicyVersion(ctx, remoteChainID, epoch, 1, revision, policyHash, domains)
}

// ApplySyncPolicyVersion is the version-aware policy snapshot primitive. v1 is
// the legacy bilateral interpretation; v2 keeps the same atomic revision/hash
// guarantees while treating each agreement scope as directional.
func (s *SQLiteStore) ApplySyncPolicyVersion(ctx context.Context, remoteChainID, epoch string, policyVersion int, revision int64, policyHash string, domains []string) (string, error) {
	if policyVersion != 1 && policyVersion != 2 {
		return "", fmt.Errorf("unsupported sync policy version %d", policyVersion)
	}
	unlock := s.LockSyncPolicyWrite()
	defer unlock()
	return s.ApplySyncPolicyVersionLocked(ctx, remoteChainID, epoch, policyVersion, revision, policyHash, domains)
}

// ApplySyncPolicyVersionLocked is the final-write variant for authenticated
// handlers that must revalidate an exact peer generation while holding the
// same sync-policy write lease. The caller MUST hold LockSyncPolicyWrite.
func (s *SQLiteStore) ApplySyncPolicyVersionLocked(ctx context.Context, remoteChainID, epoch string, policyVersion int, revision int64, policyHash string, domains []string) (string, error) {
	if policyVersion != 1 && policyVersion != 2 {
		return "", fmt.Errorf("unsupported sync policy version %d", policyVersion)
	}
	result := "applied"
	err := s.RunInTx(ctx, func(txStore OffchainStore) error {
		tx := txStore.(*SQLiteStore)
		var current int64
		var currentVersion, remoteVersion int
		var currentHash, state string
		if err := tx.conn.QueryRowContext(ctx, `SELECT revision, policy_hash, binding_state,
			policy_version, remote_policy_version FROM sync_control
			WHERE remote_chain_id=? AND policy_epoch=?`, remoteChainID, epoch).
			Scan(&current, &currentHash, &state, &currentVersion, &remoteVersion); err != nil {
			return err
		}
		if state != "active" {
			return fmt.Errorf("sync control is not active")
		}
		if currentVersion >= 3 || remoteVersion >= 3 {
			return fmt.Errorf("peer-RBAC sync policy cannot be downgraded to version %d", policyVersion)
		}
		if revision < current {
			return fmt.Errorf("stale sync policy revision")
		}
		if revision == current {
			if policyHash != currentHash {
				return fmt.Errorf("sync policy revision conflict")
			}
			result = "duplicate"
			return nil
		}
		if _, err := tx.writeExecContext(ctx, `DELETE FROM sync_domains WHERE remote_chain_id=?`, remoteChainID); err != nil {
			return err
		}
		for _, domain := range domains {
			if _, err := tx.writeExecContext(ctx, `INSERT INTO sync_domains (remote_chain_id, domain_tag) VALUES (?, ?)`, remoteChainID, domain); err != nil {
				return err
			}
		}
		_, err := tx.writeExecContext(ctx, `UPDATE sync_control SET policy_version=?, revision=?, policy_hash=?,
			updated_at=strftime('%Y-%m-%dT%H:%M:%fZ', 'now') WHERE remote_chain_id=? AND policy_epoch=?`,
			policyVersion, revision, policyHash, remoteChainID, epoch)
		return err
	})
	return result, err
}

// GetDirectionalSyncDomains returns one normalized v3 permission set. The four
// directions deliberately separate what this node publishes/allows from what
// it requests and from the peer's mirrored declarations.
func (s *SQLiteStore) GetDirectionalSyncDomains(ctx context.Context, remoteChainID, direction string) ([]string, error) {
	switch direction {
	case SyncDirectionLocalPublish, SyncDirectionLocalSubscribe, SyncDirectionRemotePublish, SyncDirectionRemoteSubscribe:
	default:
		return nil, fmt.Errorf("invalid sync direction %q", direction)
	}
	rows, err := s.conn.QueryContext(ctx, `SELECT domain_tag FROM sync_directional_domains
		WHERE remote_chain_id=? AND direction=? ORDER BY domain_tag`, remoteChainID, direction)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var domain string
		if err := rows.Scan(&domain); err != nil {
			return nil, err
		}
		out = append(out, domain)
	}
	return out, rows.Err()
}

func replaceDirectionalDomains(ctx context.Context, tx *SQLiteStore, remoteChainID, direction string, domains []string) error {
	if _, err := tx.writeExecContext(ctx, `DELETE FROM sync_directional_domains WHERE remote_chain_id=? AND direction=?`, remoteChainID, direction); err != nil {
		return err
	}
	for _, domain := range domains {
		if domain == "" {
			return fmt.Errorf("empty domain in directional sync policy")
		}
		if _, err := tx.writeExecContext(ctx, `INSERT INTO sync_directional_domains
			(remote_chain_id, direction, domain_tag) VALUES (?, ?, ?)`, remoteChainID, direction, domain); err != nil {
			return err
		}
	}
	return nil
}

// ApplyLocalDirectionalSyncPolicy advances this node's publisher/subscriber
// snapshot. delivered_revision is advanced separately only after the peer has
// durably acknowledged the same snapshot.
func (s *SQLiteStore) ApplyLocalDirectionalSyncPolicy(ctx context.Context, remoteChainID, epoch string, version int, revision int64, policyHash string, publish, subscribe []string) (string, error) {
	unlock := s.LockSyncPolicyWrite()
	defer unlock()
	return s.ApplyLocalDirectionalSyncPolicyLocked(ctx, remoteChainID, epoch, version, revision, policyHash, publish, subscribe)
}

// ApplyLocalDirectionalSyncPolicyLocked is the atomic local-lane replacement
// used by Manager partial updates. The caller MUST hold LockSyncPolicyWrite so
// omitted Publish/Subscribe lanes can be read and preserved without a stale
// read-modify-write race across dashboard and signed REST callers.
func (s *SQLiteStore) ApplyLocalDirectionalSyncPolicyLocked(ctx context.Context, remoteChainID, epoch string, version int, revision int64, policyHash string, publish, subscribe []string) (string, error) {
	if version < 3 {
		return "", fmt.Errorf("directional sync policy requires version 3 or newer")
	}
	result := "applied"
	err := s.RunInTx(ctx, func(txStore OffchainStore) error {
		tx := txStore.(*SQLiteStore)
		var current int64
		var currentHash, state string
		if err := tx.conn.QueryRowContext(ctx, `SELECT revision, policy_hash, binding_state FROM sync_control
			WHERE remote_chain_id=? AND policy_epoch=?`, remoteChainID, epoch).Scan(&current, &currentHash, &state); err != nil {
			return err
		}
		if state != "active" {
			return fmt.Errorf("sync control is not active")
		}
		if revision < current {
			return fmt.Errorf("stale sync policy revision")
		}
		if revision == current {
			if policyHash != currentHash {
				return fmt.Errorf("sync policy revision conflict")
			}
			result = "duplicate"
			return nil
		}
		if err := replaceDirectionalDomains(ctx, tx, remoteChainID, SyncDirectionLocalPublish, publish); err != nil {
			return err
		}
		if err := replaceDirectionalDomains(ctx, tx, remoteChainID, SyncDirectionLocalSubscribe, subscribe); err != nil {
			return err
		}
		_, err := tx.writeExecContext(ctx, `UPDATE sync_control SET policy_version=?, revision=?, policy_hash=?,
			updated_at=strftime('%Y-%m-%dT%H:%M:%fZ', 'now') WHERE remote_chain_id=? AND policy_epoch=?`,
			version, revision, policyHash, remoteChainID, epoch)
		return err
	})
	return result, err
}

// ApplyRemoteDirectionalSyncPolicy mirrors the peer's independently authored
// publisher/subscriber snapshot. Its revision lane is separate from the local
// lane, so both colleagues can change permissions concurrently.
func (s *SQLiteStore) ApplyRemoteDirectionalSyncPolicy(ctx context.Context, remoteChainID, epoch string, version int, revision int64, policyHash string, publish, subscribe []string) (string, error) {
	if version < 3 {
		return "", fmt.Errorf("directional sync policy requires version 3 or newer")
	}
	unlock := s.LockSyncPolicyWrite()
	defer unlock()
	return s.ApplyRemoteDirectionalSyncPolicyLocked(ctx, remoteChainID, epoch, version, revision, policyHash, publish, subscribe)
}

// ApplyRemoteDirectionalSyncPolicyLocked mirrors
// ApplySyncPolicyVersionLocked for the peer-authored v3 revision lane. The
// caller MUST hold LockSyncPolicyWrite.
func (s *SQLiteStore) ApplyRemoteDirectionalSyncPolicyLocked(ctx context.Context, remoteChainID, epoch string, version int, revision int64, policyHash string, publish, subscribe []string) (string, error) {
	if version < 3 {
		return "", fmt.Errorf("directional sync policy requires version 3 or newer")
	}
	result := "applied"
	err := s.RunInTx(ctx, func(txStore OffchainStore) error {
		tx := txStore.(*SQLiteStore)
		var current int64
		var currentHash, state string
		if err := tx.conn.QueryRowContext(ctx, `SELECT remote_revision, remote_policy_hash, binding_state FROM sync_control
			WHERE remote_chain_id=? AND policy_epoch=?`, remoteChainID, epoch).Scan(&current, &currentHash, &state); err != nil {
			return err
		}
		if state != "active" {
			return fmt.Errorf("sync control is not active")
		}
		if revision < current {
			return fmt.Errorf("stale remote sync policy revision")
		}
		if revision == current {
			if policyHash != currentHash {
				return fmt.Errorf("remote sync policy revision conflict")
			}
			result = "duplicate"
			return nil
		}
		if err := replaceDirectionalDomains(ctx, tx, remoteChainID, SyncDirectionRemotePublish, publish); err != nil {
			return err
		}
		if err := replaceDirectionalDomains(ctx, tx, remoteChainID, SyncDirectionRemoteSubscribe, subscribe); err != nil {
			return err
		}
		_, err := tx.writeExecContext(ctx, `UPDATE sync_control SET remote_policy_version=?, remote_revision=?, remote_policy_hash=?,
			updated_at=strftime('%Y-%m-%dT%H:%M:%fZ', 'now') WHERE remote_chain_id=? AND policy_epoch=?`,
			version, revision, policyHash, remoteChainID, epoch)
		return err
	})
	return result, err
}

// ---- fed_peer_names (local display labels for federated peers) ----

// SetPeerName records (or clears, when name=="") the friendly label a peer
// network reported for itself at join time. Best-effort display metadata; a
// failure never blocks the ceremony.
func (s *SQLiteStore) SetPeerName(ctx context.Context, remoteChainID, name string) error {
	if remoteChainID == "" {
		return fmt.Errorf("remote_chain_id is required")
	}
	if name == "" {
		_, err := s.writeExecContext(ctx, `DELETE FROM fed_peer_names WHERE remote_chain_id = ?`, remoteChainID)
		return err
	}
	_, err := s.writeExecContext(ctx, `
		INSERT INTO fed_peer_names (remote_chain_id, name) VALUES (?, ?)
		ON CONFLICT(remote_chain_id) DO UPDATE SET name = excluded.name,
			updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now')`, remoteChainID, name)
	return err
}

// GetPeerNames returns every known peer display label keyed by remote chain id.
func (s *SQLiteStore) GetPeerNames(ctx context.Context) (map[string]string, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT remote_chain_id, name FROM fed_peer_names`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := make(map[string]string)
	for rows.Next() {
		var id, name string
		if scanErr := rows.Scan(&id, &name); scanErr != nil {
			return nil, scanErr
		}
		out[id] = name
	}
	return out, rows.Err()
}

// ---- sync_domains ----

// SetSyncDomains replaces the full consented-domain set for a peer chain.
// Empty domains list clears consent entirely (same as DeleteSyncDomains).
// Validation (non-empty, concrete, subtree-covered by the on-chain agreement)
// is the caller's job — the store records what the operator consented to.
func (s *SQLiteStore) SetSyncDomains(ctx context.Context, remoteChainID string, domains []string) error {
	if remoteChainID == "" {
		return fmt.Errorf("remote_chain_id is required")
	}
	unlock := s.LockSyncPolicyWrite()
	defer unlock()
	return s.RunInTx(ctx, func(txStore OffchainStore) error {
		tx, ok := txStore.(*SQLiteStore)
		if !ok {
			// RunInTx always hands back a tx-scoped *SQLiteStore (sqlite.go);
			// anything else means sync is running against the wrong backend.
			return fmt.Errorf("sync domains require the SQLite store")
		}
		if _, err := tx.writeExecContext(ctx,
			`DELETE FROM sync_domains WHERE remote_chain_id = ?`, remoteChainID); err != nil {
			return fmt.Errorf("clear sync domains: %w", err)
		}
		for _, d := range domains {
			if d == "" {
				return fmt.Errorf("empty domain in sync set")
			}
			if _, err := tx.writeExecContext(ctx,
				`INSERT OR IGNORE INTO sync_domains (remote_chain_id, domain_tag) VALUES (?, ?)`,
				remoteChainID, d); err != nil {
				return fmt.Errorf("insert sync domain %q: %w", d, err)
			}
		}
		return nil
	})
}

// GetSyncDomains returns the consented sync domains for one peer chain,
// sorted for stable output. Empty slice = sync not configured for this peer.
func (s *SQLiteStore) GetSyncDomains(ctx context.Context, remoteChainID string) ([]string, error) {
	rows, err := s.conn.QueryContext(ctx,
		`SELECT domain_tag FROM sync_domains WHERE remote_chain_id = ? ORDER BY domain_tag`, remoteChainID)
	if err != nil {
		return nil, fmt.Errorf("get sync domains: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var d string
		if err := rows.Scan(&d); err != nil {
			return nil, fmt.Errorf("scan sync domain: %w", err)
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

// ListSyncDomainChains returns the distinct peer chains that have at least
// one consented sync domain — the drainer's iteration set.
func (s *SQLiteStore) ListSyncDomainChains(ctx context.Context) ([]string, error) {
	rows, err := s.conn.QueryContext(ctx,
		`SELECT remote_chain_id FROM (
			SELECT remote_chain_id FROM sync_domains
			UNION
			SELECT remote_chain_id FROM sync_directional_domains
		) ORDER BY remote_chain_id`)
	if err != nil {
		return nil, fmt.Errorf("list sync chains: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var c string
		if err := rows.Scan(&c); err != nil {
			return nil, fmt.Errorf("scan sync chain: %w", err)
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// DeleteSyncDomains removes all sync consent for a peer chain (agreement
// revocation path — called next to the TOTP-seed and CA purges).
func (s *SQLiteStore) DeleteSyncDomains(ctx context.Context, remoteChainID string) error {
	unlock := s.LockSyncPolicyWrite()
	defer unlock()
	_, err := s.writeExecContext(ctx,
		`DELETE FROM sync_domains WHERE remote_chain_id = ?`, remoteChainID)
	if err != nil {
		return fmt.Errorf("delete sync domains: %w", err)
	}
	return nil
}

// LockSyncPolicyRead leases the effective sync policy across the final gate
// recheck and network push. A completed policy removal therefore guarantees no
// later egress begins under its old snapshot. No SQLite transaction is held.
func (s *SQLiteStore) LockSyncPolicyRead() func() {
	if s.syncPolicyGate == nil {
		return func() {}
	}
	s.syncPolicyGate.RLock()
	return s.syncPolicyGate.RUnlock
}

func (s *SQLiteStore) LockSyncPolicyWrite() func() {
	if s.syncPolicyGate == nil {
		return func() {}
	}
	s.syncPolicyGate.Lock()
	return s.syncPolicyGate.Unlock
}

// ---- sync_outbox ----

// EnqueueSyncOutbox queues a memory for delivery to a peer. INSERT OR IGNORE
// on the PK: idempotent under ABCI block replay, watcher/poll overlap, and
// anti-entropy re-discovery. Returns true if a new row was created.
func (s *SQLiteStore) EnqueueSyncOutbox(ctx context.Context, remoteChainID, memoryID string) (bool, error) {
	if remoteChainID == "" || memoryID == "" {
		return false, fmt.Errorf("remote_chain_id and memory_id are required")
	}
	res, err := s.writeExecContext(ctx,
		`INSERT OR IGNORE INTO sync_outbox (remote_chain_id, memory_id) VALUES (?, ?)`,
		remoteChainID, memoryID)
	if err != nil {
		return false, fmt.Errorf("enqueue sync outbox: %w", err)
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

// EnqueueRelayedSyncOutbox queues a RELAYED mesh-backfill copy toward a peer
// (v11.8, docs §9.2). MemoryID is the LOCAL copy this node holds; originChainID
// is the ORIGINAL author chain (never this node) so the drainer re-serves the
// stored origin_sig verbatim and does NOT re-sign — the relayer is a pure cache.
// INSERT OR IGNORE on the same (remote_chain_id, memory_id) PK: idempotent under
// re-discovery, and a pre-existing NATIVE row for the same pair is left intact
// (a synced copy never has a native outbox row — ListSyncCandidates excludes it).
func (s *SQLiteStore) EnqueueRelayedSyncOutbox(ctx context.Context, remoteChainID, localMemoryID, originChainID string) (bool, error) {
	if remoteChainID == "" || localMemoryID == "" || originChainID == "" {
		return false, fmt.Errorf("remote_chain_id, memory_id, and origin_chain_id are required")
	}
	res, err := s.writeExecContext(ctx,
		`INSERT OR IGNORE INTO sync_outbox (remote_chain_id, memory_id, origin_chain_id) VALUES (?, ?, ?)`,
		remoteChainID, localMemoryID, originChainID)
	if err != nil {
		return false, fmt.Errorf("enqueue relayed sync outbox: %w", err)
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

// ResetDeliveringToPending returns all rows stuck in 'delivering' back to
// 'pending' — crash/shutdown recovery. A row is claimed (pending->delivering)
// before a network push; if the process dies before the outcome is recorded,
// the row would otherwise be stranded (nothing re-claims 'delivering', and
// both re-enqueue paths anti-join the outbox). Call once at drainer start,
// BEFORE the first scan. next_attempt_at is left as-is so a mid-backoff row
// resumes its schedule rather than firing immediately.
func (s *SQLiteStore) ResetDeliveringToPending(ctx context.Context) (int, error) {
	res, err := s.writeExecContext(ctx,
		`UPDATE sync_outbox SET state = 'pending' WHERE state = 'delivering'`)
	if err != nil {
		return 0, fmt.Errorf("reset delivering rows: %w", err)
	}
	n, _ := res.RowsAffected()
	return int(n), nil
}

// ClaimDueSyncOutbox claims up to limit due pending rows for one peer chain,
// flipping them pending -> delivering. Same CAS shape as ClaimTask: the
// UPDATE's WHERE clause is the mutual exclusion, so an overlapping drainer
// pass can never double-claim a row. Each claim is a single-row transaction
// that never spans network I/O (ABCI Commit's flush panics the node if the
// write lock is held too long — see the Commit contention budget).
func (s *SQLiteStore) ClaimDueSyncOutbox(ctx context.Context, remoteChainID string, limit int) ([]SyncOutboxItem, error) {
	if limit <= 0 {
		return nil, nil
	}
	rows, err := s.conn.QueryContext(ctx, `
		SELECT memory_id, attempts, created_at, COALESCE(origin_chain_id, '') FROM sync_outbox
		 WHERE remote_chain_id = ? AND state = 'pending'
		   AND next_attempt_at <= strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
		 ORDER BY created_at ASC
		 LIMIT ?`, remoteChainID, limit)
	if err != nil {
		return nil, fmt.Errorf("select due sync outbox: %w", err)
	}
	type cand struct {
		memoryID    string
		attempts    int
		createdAt   string
		originChain string
	}
	var cands []cand
	for rows.Next() {
		var c cand
		if scanErr := rows.Scan(&c.memoryID, &c.attempts, &c.createdAt, &c.originChain); scanErr != nil {
			_ = rows.Close()
			return nil, fmt.Errorf("scan due sync outbox: %w", scanErr)
		}
		cands = append(cands, c)
	}
	_ = rows.Close()
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate due sync outbox: %w", err)
	}

	var claimed []SyncOutboxItem
	for _, c := range cands {
		res, err := s.writeExecContext(ctx, `
			UPDATE sync_outbox SET state = 'delivering'
			 WHERE remote_chain_id = ? AND memory_id = ? AND state = 'pending'`,
			remoteChainID, c.memoryID)
		if err != nil {
			return claimed, fmt.Errorf("claim sync outbox row: %w", err)
		}
		if n, _ := res.RowsAffected(); n > 0 {
			claimed = append(claimed, SyncOutboxItem{
				RemoteChainID: remoteChainID,
				MemoryID:      c.memoryID,
				State:         SyncStateDelivering,
				Attempts:      c.attempts,
				CreatedAt:     parseTime(c.createdAt),
				OriginChainID: c.originChain,
			})
		}
	}
	return claimed, nil
}

// MarkSyncOutboxDelivered flips a row to the delivered terminal state.
// "Delivered" means accepted into the peer's own validation pipeline — the
// peer's sovereign voter may still reject the copy; that never re-opens
// delivery (the digest compares admission, not committed state).
func (s *SQLiteStore) MarkSyncOutboxDelivered(ctx context.Context, remoteChainID, memoryID string) error {
	return s.setSyncOutboxState(ctx, remoteChainID, memoryID, SyncStateDelivered, "")
}

// MarkSyncOutboxRejected records a terminal peer-side refusal (B-D1
// cross-domain dup, clearance, consent, scope). reason is an enum code /
// short status string, never content.
func (s *SQLiteStore) MarkSyncOutboxRejected(ctx context.Context, remoteChainID, memoryID, reason string) error {
	return s.setSyncOutboxState(ctx, remoteChainID, memoryID, SyncStateRejected, reason)
}

// MarkSyncOutboxFailed records a terminal local failure (memory content no
// longer available, etc.).
func (s *SQLiteStore) MarkSyncOutboxFailed(ctx context.Context, remoteChainID, memoryID, reason string) error {
	return s.setSyncOutboxState(ctx, remoteChainID, memoryID, SyncStateFailed, reason)
}

func (s *SQLiteStore) setSyncOutboxState(ctx context.Context, remoteChainID, memoryID, state, lastErr string) error {
	_, err := s.writeExecContext(ctx,
		`UPDATE sync_outbox
		    SET state = ?, last_error = ?,
		        delivered_at = CASE
		            WHEN ? = 'delivered' AND state != 'delivered' AND delivered_at = ''
		                THEN strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
		            WHEN ? != 'delivered' THEN ''
		            ELSE delivered_at END
		  WHERE remote_chain_id = ? AND memory_id = ?`,
		state, lastErr, state, state, remoteChainID, memoryID)
	if err != nil {
		return fmt.Errorf("set sync outbox state %s: %w", state, err)
	}
	return nil
}

// GetSyncPeerDeliveryStatus returns an honest peer-wide operational aggregate.
// It intentionally does not claim group-specific attribution: sync_outbox has
// always been keyed by (peer,memory), and the same domain may be present in more
// than one group. New successful transitions carry delivered_at; upgraded rows
// that were already terminal remain counted but have no fabricated timestamp.
func (s *SQLiteStore) GetSyncPeerDeliveryStatus(ctx context.Context, remoteChainID string) (SyncPeerDeliveryStatus, error) {
	var out SyncPeerDeliveryStatus
	rows, err := s.conn.QueryContext(ctx, `
		SELECT state, COUNT(*), COALESCE(MAX(delivered_at), '')
		  FROM sync_outbox
		 WHERE remote_chain_id = ?
		 GROUP BY state`, remoteChainID)
	if err != nil {
		return out, fmt.Errorf("get sync peer delivery status: %w", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var state, lastDeliveredAt string
		var count int
		if err := rows.Scan(&state, &count, &lastDeliveredAt); err != nil {
			return SyncPeerDeliveryStatus{}, fmt.Errorf("scan sync peer delivery status: %w", err)
		}
		switch state {
		case SyncStatePending:
			out.Pending = count
		case SyncStateDelivering:
			out.Delivering = count
		case SyncStateDelivered:
			out.Delivered = count
			out.LastDeliveredAt = lastDeliveredAt
		case SyncStateRejected:
			out.Rejected = count
		case SyncStateFailed:
			out.Failed = count
		}
	}
	if err := rows.Err(); err != nil {
		return SyncPeerDeliveryStatus{}, fmt.Errorf("iterate sync peer delivery status: %w", err)
	}
	out.Backlog = out.Pending + out.Delivering
	return out, nil
}

// MarkSyncOutboxRetry returns a claimed row to pending with an explicit
// attempts count and next-attempt time. The caller owns backoff policy;
// vault-locked deferrals pass the attempts count through UNCHANGED so a
// locked vault never burns the retry budget.
func (s *SQLiteStore) MarkSyncOutboxRetry(ctx context.Context, remoteChainID, memoryID string, attempts int, nextAttemptAt time.Time, lastErr string) error {
	_, err := s.writeExecContext(ctx, `
		UPDATE sync_outbox
		   SET state = 'pending', attempts = ?, next_attempt_at = ?, last_error = ?
		 WHERE remote_chain_id = ? AND memory_id = ?`,
		attempts, nextAttemptAt.UTC().Format("2006-01-02T15:04:05.000Z"), lastErr, remoteChainID, memoryID)
	if err != nil {
		return fmt.Errorf("mark sync outbox retry: %w", err)
	}
	return nil
}

// CountSyncOutboxByState returns per-state row counts for one peer chain
// (the sync status surface).
func (s *SQLiteStore) CountSyncOutboxByState(ctx context.Context, remoteChainID string) (map[string]int, error) {
	rows, err := s.conn.QueryContext(ctx,
		`SELECT state, COUNT(*) FROM sync_outbox WHERE remote_chain_id = ? GROUP BY state`, remoteChainID)
	if err != nil {
		return nil, fmt.Errorf("count sync outbox: %w", err)
	}
	defer func() { _ = rows.Close() }()
	out := make(map[string]int)
	for rows.Next() {
		var state string
		var n int
		if err := rows.Scan(&state, &n); err != nil {
			return nil, fmt.Errorf("scan sync outbox count: %w", err)
		}
		out[state] = n
	}
	return out, rows.Err()
}

// ListSyncOutbox returns rows in one state for one peer chain, oldest first —
// the status surface uses this for rejected rows (with last_error) and
// pending rows (attempts / next_attempt_at).
func (s *SQLiteStore) ListSyncOutbox(ctx context.Context, remoteChainID, state string, limit int) ([]SyncOutboxItem, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := s.conn.QueryContext(ctx, `
		SELECT memory_id, state, attempts, next_attempt_at, COALESCE(last_error, ''), created_at
		  FROM sync_outbox
		 WHERE remote_chain_id = ? AND state = ?
		 ORDER BY created_at ASC
		 LIMIT ?`, remoteChainID, state, limit)
	if err != nil {
		return nil, fmt.Errorf("list sync outbox: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []SyncOutboxItem
	for rows.Next() {
		var it SyncOutboxItem
		var nextAt, createdAt string
		if err := rows.Scan(&it.MemoryID, &it.State, &it.Attempts, &nextAt, &it.LastError, &createdAt); err != nil {
			return nil, fmt.Errorf("scan sync outbox row: %w", err)
		}
		it.RemoteChainID = remoteChainID
		it.NextAttemptAt = parseTime(nextAt)
		it.CreatedAt = parseTime(createdAt)
		out = append(out, it)
	}
	return out, rows.Err()
}

// RequeueSyncOutbox resets terminal-but-recoverable rows (rejected / failed)
// back to pending & due now, so the operator can retry after fixing whatever
// caused the rejection (e.g. the peer widened consent, or content changed). If
// memoryID is empty, every rejected/failed row for the chain is requeued;
// otherwise just that one. Delivered rows are left alone. Returns how many
// rows were requeued.
func (s *SQLiteStore) RequeueSyncOutbox(ctx context.Context, remoteChainID, memoryID string) (int, error) {
	q := `UPDATE sync_outbox
	         SET state = 'pending', attempts = 0, last_error = NULL,
	             next_attempt_at = strftime('%Y-%m-%dT%H:%M:%fZ','now')
	       WHERE remote_chain_id = ? AND state IN ('rejected','failed')`
	args := []any{remoteChainID}
	if memoryID != "" {
		q += ` AND memory_id = ?`
		args = append(args, memoryID)
	}
	res, err := s.writeExecContext(ctx, q, args...)
	if err != nil {
		return 0, fmt.Errorf("requeue sync outbox: %w", err)
	}
	n, _ := res.RowsAffected()
	return int(n), nil
}

// PurgeSyncOutbox removes ALL outbox rows for a peer chain (agreement
// revocation path).
func (s *SQLiteStore) PurgeSyncOutbox(ctx context.Context, remoteChainID string) error {
	_, err := s.writeExecContext(ctx,
		`DELETE FROM sync_outbox WHERE remote_chain_id = ?`, remoteChainID)
	if err != nil {
		return fmt.Errorf("purge sync outbox: %w", err)
	}
	return nil
}

// ---- sync_origin ----

func (s *SQLiteStore) StageSyncOrigin(ctx context.Context, o SyncOriginPending) error {
	if o.OriginChainID == "" || o.OriginMemoryID == "" || o.LocalMemoryID == "" ||
		o.ContentHash == "" || o.MemoryType == "" || o.SubmittingAgent == "" {
		return fmt.Errorf("pending origin identity fields are required")
	}
	_, err := s.writeExecContext(ctx, `
		INSERT INTO sync_origin_pending
			(origin_chain_id, origin_memory_id, origin_created_at, local_memory_id, domain_tag,
			 content_hash, classification, memory_type, submitting_agent)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(origin_chain_id, origin_memory_id) DO UPDATE SET
			origin_created_at=excluded.origin_created_at,
			local_memory_id=excluded.local_memory_id,
			domain_tag=excluded.domain_tag,
			content_hash=excluded.content_hash,
			classification=excluded.classification,
			memory_type=excluded.memory_type,
			submitting_agent=excluded.submitting_agent`,
		o.OriginChainID, o.OriginMemoryID, o.OriginCreatedAt, o.LocalMemoryID, o.DomainTag,
		o.ContentHash, o.Classification, o.MemoryType, o.SubmittingAgent)
	if err != nil {
		return fmt.Errorf("stage sync origin: %w", err)
	}
	return nil
}

func (s *SQLiteStore) GetPendingSyncOrigin(ctx context.Context, originChainID, originMemoryID string) (*SyncOriginPending, error) {
	p := &SyncOriginPending{}
	err := s.conn.QueryRowContext(ctx, `SELECT origin_chain_id, origin_memory_id, origin_created_at,
		local_memory_id, domain_tag, content_hash, classification, memory_type, submitting_agent
		FROM sync_origin_pending WHERE origin_chain_id=? AND origin_memory_id=?`, originChainID, originMemoryID).
		Scan(&p.OriginChainID, &p.OriginMemoryID, &p.OriginCreatedAt, &p.LocalMemoryID, &p.DomainTag,
			&p.ContentHash, &p.Classification, &p.MemoryType, &p.SubmittingAgent)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, sql.ErrNoRows
	}
	if err != nil {
		return nil, fmt.Errorf("get pending sync origin: %w", err)
	}
	return p, nil
}

func (s *SQLiteStore) DeletePendingSyncOrigin(ctx context.Context, originChainID, originMemoryID string) error {
	_, err := s.writeExecContext(ctx, `DELETE FROM sync_origin_pending WHERE origin_chain_id=? AND origin_memory_id=?`,
		originChainID, originMemoryID)
	if err != nil {
		return fmt.Errorf("delete pending sync origin: %w", err)
	}
	return nil
}

func (s *SQLiteStore) PendingSyncMemoryState(ctx context.Context, p SyncOriginPending) (exists, matches bool, err error) {
	var existsInt, matchesInt int
	if err := s.conn.QueryRowContext(ctx, `SELECT
		EXISTS(SELECT 1 FROM memories WHERE memory_id=?),
		EXISTS(SELECT 1 FROM memories WHERE memory_id=? AND domain_tag=?
			AND lower(hex(content_hash))=lower(?) AND classification=?
			AND memory_type=? AND submitting_agent=?)`, p.LocalMemoryID, p.LocalMemoryID, p.DomainTag, p.ContentHash,
		p.Classification, p.MemoryType, p.SubmittingAgent).Scan(&existsInt, &matchesInt); err != nil {
		return false, false, fmt.Errorf("check pending sync memory: %w", err)
	}
	return existsInt == 1, matchesInt == 1, nil
}

// RecordSyncOrigin persists an admission decision. INSERT OR IGNORE: the
// FIRST recorded decision wins and redelivery replays it via GetSyncOrigin —
// gates must never re-run for an origin pair that already has an outcome.
func (s *SQLiteStore) RecordSyncOrigin(ctx context.Context, o SyncOrigin) error {
	if o.OriginChainID == "" || o.OriginMemoryID == "" || o.Outcome == "" {
		return fmt.Errorf("origin_chain_id, origin_memory_id, and outcome are required")
	}
	// origin_sig is stored as NULL when absent (pre-v11.8 / rejections) so the
	// BLOB column stays clean; a relayer serving a NULL sig is caught fail-closed
	// at the receiver (an unsigned relay is terminally rejected at Gate 5.5).
	var sig any
	if len(o.OriginSig) > 0 {
		sig = o.OriginSig
	}
	_, err := s.writeExecContext(ctx, `
		INSERT OR IGNORE INTO sync_origin
			(origin_chain_id, origin_memory_id, origin_created_at, origin_agent_pubkey, local_memory_id, domain_tag,
			 content_hash, classification, memory_type, outcome, origin_sig)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		o.OriginChainID, o.OriginMemoryID, o.OriginCreatedAt, o.OriginAgentPubkey, o.LocalMemoryID, o.DomainTag,
		o.ContentHash, o.Classification, o.MemoryType, o.Outcome, sig)
	if err != nil {
		return fmt.Errorf("record sync origin: %w", err)
	}
	return nil
}

// GetSyncOrigin returns the recorded admission decision for an origin pair,
// or sql.ErrNoRows if this pair has never been decided.
func (s *SQLiteStore) GetSyncOrigin(ctx context.Context, originChainID, originMemoryID string) (*SyncOrigin, error) {
	row := s.conn.QueryRowContext(ctx, `
		SELECT origin_chain_id, origin_memory_id, origin_created_at, origin_agent_pubkey, local_memory_id, domain_tag,
		       content_hash, classification, memory_type, outcome, origin_sig, created_at
		  FROM sync_origin
		 WHERE origin_chain_id = ? AND origin_memory_id = ?`, originChainID, originMemoryID)
	var o SyncOrigin
	var createdAt string
	if err := row.Scan(&o.OriginChainID, &o.OriginMemoryID, &o.OriginCreatedAt, &o.OriginAgentPubkey,
		&o.LocalMemoryID, &o.DomainTag, &o.ContentHash, &o.Classification, &o.MemoryType,
		&o.Outcome, &o.OriginSig, &createdAt); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, sql.ErrNoRows
		}
		return nil, fmt.Errorf("get sync origin: %w", err)
	}
	o.CreatedAt = parseTime(createdAt)
	return &o, nil
}

// GetSyncOriginByLocalMemoryID resolves the immutable foreign provenance for a
// locally committed synced copy. It is intentionally keyed by the local ID
// used by recall so callers never have to know the origin pair in advance.
func (s *SQLiteStore) GetSyncOriginByLocalMemoryID(ctx context.Context, localMemoryID string) (*SyncOrigin, error) {
	if localMemoryID == "" {
		return nil, sql.ErrNoRows
	}
	row := s.conn.QueryRowContext(ctx, `
		SELECT origin_chain_id, origin_memory_id, origin_created_at, origin_agent_pubkey, local_memory_id, domain_tag,
		       content_hash, classification, memory_type, outcome, origin_sig, created_at
		  FROM sync_origin
		 WHERE local_memory_id = ? AND outcome = 'admitted'
		 LIMIT 1`, localMemoryID)
	var o SyncOrigin
	var createdAt string
	if err := row.Scan(&o.OriginChainID, &o.OriginMemoryID, &o.OriginCreatedAt, &o.OriginAgentPubkey,
		&o.LocalMemoryID, &o.DomainTag, &o.ContentHash, &o.Classification, &o.MemoryType,
		&o.Outcome, &o.OriginSig, &createdAt); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, sql.ErrNoRows
		}
		return nil, fmt.Errorf("get sync origin by local memory id: %w", err)
	}
	o.CreatedAt = parseTime(createdAt)
	return &o, nil
}

// CountAdmittedSyncOriginsByDomain returns exact-domain counts for copies whose
// original source is remoteChainID. Callers apply subtree authorization before
// exposing this operational summary.
func (s *SQLiteStore) CountAdmittedSyncOriginsByDomain(ctx context.Context, remoteChainID string) (map[string]int, error) {
	rows, err := s.conn.QueryContext(ctx, `
		SELECT domain_tag, COUNT(*)
		  FROM sync_origin
		 WHERE origin_chain_id = ? AND outcome = 'admitted' AND local_memory_id != ''
		 GROUP BY domain_tag`, remoteChainID)
	if err != nil {
		return nil, fmt.Errorf("count admitted sync origins by domain: %w", err)
	}
	defer func() { _ = rows.Close() }()
	out := make(map[string]int)
	for rows.Next() {
		var domain string
		var count int
		if err := rows.Scan(&domain, &count); err != nil {
			return nil, fmt.Errorf("scan admitted sync origin count: %w", err)
		}
		out[domain] = count
	}
	return out, rows.Err()
}

// ListAdmittedSyncCopySources groups durable admitted-copy provenance for the
// local domain catalogue. No peer endpoint, key, agent, content, or policy
// metadata is exposed, and revoked peers remain attributable.
func (s *SQLiteStore) ListAdmittedSyncCopySources(ctx context.Context) ([]SyncCopySourceSummary, error) {
	rows, err := s.conn.QueryContext(ctx, `
		SELECT domain_tag, origin_chain_id, COUNT(*)
		  FROM sync_origin
		 WHERE outcome = 'admitted' AND local_memory_id != ''
		 GROUP BY domain_tag, origin_chain_id
		 ORDER BY domain_tag, origin_chain_id`)
	if err != nil {
		return nil, fmt.Errorf("list admitted sync copy sources: %w", err)
	}
	defer func() { _ = rows.Close() }()
	out := make([]SyncCopySourceSummary, 0)
	for rows.Next() {
		var item SyncCopySourceSummary
		if err := rows.Scan(&item.DomainTag, &item.OriginChainID, &item.MemoryCount); err != nil {
			return nil, fmt.Errorf("scan admitted sync copy source: %w", err)
		}
		out = append(out, item)
	}
	return out, rows.Err()
}

// RelayOrigin is the stored provenance a relayer re-serves verbatim for a local
// copy: the ORIGINAL origin memory id, its opaque origin timestamp, and the
// origin agent's persisted signature (v11.8 mesh relay, docs §9.2).
type RelayOrigin struct {
	OriginMemoryID    string
	OriginCreatedAt   string
	OriginAgentPubkey string
	OriginSig         []byte
}

// GetRelayOrigin resolves the stored origin provenance for one local copy this
// node ADMITTED from originChainID — the drainer's per-relayed-row lookup. Keyed
// on (origin_chain_id, local_memory_id) via idx_sync_origin_local (local id is
// the deterministic syncMemoryID, unique per origin pair). Returns sql.ErrNoRows
// when there is no admitted copy (the relayed row is then dropped fail-closed).
// A row whose origin_sig is NULL is returned with a nil OriginSig so the caller
// can refuse to serve an unsigned copy rather than forge one.
func (s *SQLiteStore) GetRelayOrigin(ctx context.Context, originChainID, localMemoryID string) (*RelayOrigin, error) {
	if originChainID == "" || localMemoryID == "" {
		return nil, fmt.Errorf("origin_chain_id and local_memory_id are required")
	}
	var ro RelayOrigin
	err := s.conn.QueryRowContext(ctx, `
		SELECT origin_memory_id, origin_created_at, origin_agent_pubkey, origin_sig
		  FROM sync_origin
		 WHERE origin_chain_id = ? AND local_memory_id = ? AND outcome = 'admitted'`,
		originChainID, localMemoryID).Scan(&ro.OriginMemoryID, &ro.OriginCreatedAt, &ro.OriginAgentPubkey, &ro.OriginSig)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, sql.ErrNoRows
	}
	if err != nil {
		return nil, fmt.Errorf("get relay origin: %w", err)
	}
	return &ro, nil
}

// IsSyncedCopy reports whether a LOCAL memory ID was admitted as a synced
// copy from some peer — the loop-prevention gate: copies are never
// re-forwarded to anyone (kills both the 2-chain echo and A->B->C fanout).
func (s *SQLiteStore) IsSyncedCopy(ctx context.Context, localMemoryID string) (bool, error) {
	if localMemoryID == "" {
		return false, nil
	}
	var n int
	err := s.conn.QueryRowContext(ctx, `SELECT
		(SELECT COUNT(*) FROM sync_origin WHERE local_memory_id <> '' AND local_memory_id = ?) +
		(SELECT COUNT(*) FROM sync_origin_pending WHERE local_memory_id = ?)`, localMemoryID, localMemoryID).Scan(&n)
	if err != nil {
		return false, fmt.Errorf("check synced copy: %w", err)
	}
	return n > 0, nil
}

// ListSyncOriginIDs pages the ADMITTED set for one origin chain + domain
// SUBTREE (an asked "hr" covers recorded "hr.public" — DomainAllowed
// semantics, matching how consent is expressed), sorted ascending by
// origin_memory_id — the anti-entropy digest source.
//
// ADMITTED-ONLY on purpose: the digest answers "what has the receiver
// accepted", so the sender backfills anything not on the list. Rejections are
// deliberately NOT recorded (see the handler) and NOT surfaced here — a
// rejection is receiver-config-dependent (consent/clearance) and must be able
// to succeed on a later push after the operator adjusts scope; and settling a
// reconciled row as "delivered" off a rejection record would be a lie. after
// is an exclusive cursor ("" = from the start).
func (s *SQLiteStore) ListSyncOriginIDs(ctx context.Context, originChainID, domain, after string, limit int) ([]string, error) {
	if limit <= 0 || limit > 2000 {
		limit = 2000
	}
	rows, err := s.conn.QueryContext(ctx, `
		SELECT origin_memory_id FROM sync_origin
		 WHERE origin_chain_id = ? AND (domain_tag = ? OR domain_tag LIKE ? ESCAPE '\')
		   AND origin_memory_id > ? AND outcome = 'admitted'
		 ORDER BY origin_memory_id ASC
		 LIMIT ?`, originChainID, domain, likeEscapeSubtree(domain), after, limit)
	if err != nil {
		return nil, fmt.Errorf("list sync origin ids: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("scan sync origin id: %w", err)
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

// ---- B-D1 domain-aware duplicate lookup ----

// FindCommittedByContentHashDomains returns the committed memories carrying
// this content hash with their domains (capped small — identical content
// realistically lives in at most a handful of domains). The sync-push
// handler's B-D1 gate: a match in the SAME domain as the incoming item is an
// idempotent duplicate (success); a match ONLY in different domains is the
// cross-domain dup that gets rejected + surfaced, never silently moved.
//
// Domain-aware sibling of FindByContentHash. This one intentionally stays
// committed-only — the sync gate compares committed state across chains — while
// FindByContentHash answers the voter's local dedup question (any other row past
// 'proposed', excluding the candidate itself). content_hash is stored as raw
// bytes, so the hex parameter is decoded before comparison.
func (s *SQLiteStore) FindCommittedByContentHashDomains(ctx context.Context, contentHash string) ([]CommittedHashMatch, error) {
	hashBytes, err := hex.DecodeString(contentHash)
	if err != nil {
		return nil, fmt.Errorf("decode content hash: %w", err)
	}
	rows, err := s.conn.QueryContext(ctx, `
		SELECT memory_id, COALESCE(domain_tag, '') FROM memories
		 WHERE content_hash = ? AND status = 'committed'
		 LIMIT 16`, hashBytes)
	if err != nil {
		return nil, fmt.Errorf("find committed by content hash: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []CommittedHashMatch
	for rows.Next() {
		var m CommittedHashMatch
		if err := rows.Scan(&m.MemoryID, &m.DomainTag); err != nil {
			return nil, fmt.Errorf("scan content hash match: %w", err)
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

// ---- sender-side scan ----

// SyncCandidate is one committed memory eligible for enqueueing toward a peer.
type SyncCandidate struct {
	MemoryID       string
	DomainTag      string
	Classification int
}

// SyncAuditDomainPrefix is reserved for federation protocol anchors. These
// records remain in the local ledger for audit/backup but must never become
// user-selected federation content or enter another peer's sync outbox.
const SyncAuditDomainPrefix = "sage-syncaudit-"

// ListSyncCandidates returns committed memories inside the consented domain
// subtrees that have no outbox row for the peer AND are not themselves synced
// copies (loop prevention folded into SQL: any memory with a sync_origin
// local_memory_id mapping is never re-forwarded to anyone). Subtree semantics
// match DomainAllowed: a consented "hr" covers "hr" and "hr.public". Pure
// anti-join on (status, domain) — deliberately NOT a committed_at watermark
// (legacy rows have committed_at NULL and unindexed), so the same call is
// both the steady-state scan and restart recovery.
func (s *SQLiteStore) ListSyncCandidates(ctx context.Context, remoteChainID string, domains []string, limit int) ([]SyncCandidate, error) {
	unlockOrigin := s.LockSyncOriginRead()
	defer unlockOrigin()
	if len(domains) == 0 {
		return nil, nil
	}
	if limit <= 0 || limit > 1000 {
		limit = 1000
	}
	clause := ""
	args := make([]any, 0, len(domains)*2+2)
	for _, d := range domains {
		if d == "" {
			continue // guard on emitted-clause count below, NOT the loop index
		}
		if clause != "" {
			clause += " OR "
		}
		clause += `(m.domain_tag = ? OR m.domain_tag LIKE ? ESCAPE '\')`
		args = append(args, d, likeEscapeSubtree(d))
	}
	if clause == "" {
		return nil, nil
	}
	args = append(args, SyncAuditDomainPrefix+"%", remoteChainID, limit)
	rows, err := s.conn.QueryContext(ctx, `
		SELECT m.memory_id, m.domain_tag, m.classification FROM memories m
		 WHERE m.status = 'committed' AND (`+clause+`)
		   AND LOWER(m.domain_tag) NOT LIKE ?
		   AND NOT EXISTS (SELECT 1 FROM sync_outbox o
		                    WHERE o.remote_chain_id = ? AND o.memory_id = m.memory_id)
		   AND NOT EXISTS (SELECT 1 FROM sync_origin so
		                    WHERE so.local_memory_id = m.memory_id)
		   AND NOT EXISTS (SELECT 1 FROM sync_origin_pending sop
		                    WHERE sop.local_memory_id = m.memory_id)
		 ORDER BY m.created_at ASC
		 LIMIT ?`, args...)
	if err != nil {
		return nil, fmt.Errorf("list sync candidates: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []SyncCandidate
	for rows.Next() {
		var c SyncCandidate
		if err := rows.Scan(&c.MemoryID, &c.DomainTag, &c.Classification); err != nil {
			return nil, fmt.Errorf("scan sync candidate: %w", err)
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// GetSyncCandidateByID resolves one COMMITTED memory's sync metadata
// (domain + classification) from the mirror, or (nil, nil) when the row is
// absent or not committed — the commit-tail watcher's per-ID lookup.
func (s *SQLiteStore) GetSyncCandidateByID(ctx context.Context, memoryID string) (*SyncCandidate, error) {
	row := s.conn.QueryRowContext(ctx, `
		SELECT memory_id, COALESCE(domain_tag, ''), classification FROM memories
		 WHERE memory_id = ? AND status = 'committed'
		   AND LOWER(domain_tag) NOT LIKE ?`, memoryID, SyncAuditDomainPrefix+"%")
	var c SyncCandidate
	if err := row.Scan(&c.MemoryID, &c.DomainTag, &c.Classification); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("get sync candidate: %w", err)
	}
	return &c, nil
}

// GetMemoryClassificationLocal reads the mirror's classification column (the
// sender-side clearance gate; the receiver independently enforces its own
// ceiling). Errors, including not-found, must be treated fail-closed by the
// caller — never default a missing row toward disclosure.
func (s *SQLiteStore) GetMemoryClassificationLocal(ctx context.Context, memoryID string) (int, error) {
	var c int
	err := s.conn.QueryRowContext(ctx,
		`SELECT classification FROM memories WHERE memory_id = ?`, memoryID).Scan(&c)
	if err != nil {
		return 0, fmt.Errorf("get local classification: %w", err)
	}
	return c, nil
}
