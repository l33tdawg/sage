-- SAGE PostgreSQL Schema
-- Sovereign Agent Governed Experience — off-chain state store

-- Extensions
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS "vector";

-- ============================================================
-- 1. memories
-- ============================================================
CREATE TABLE memories (
    memory_id        UUID             PRIMARY KEY DEFAULT uuid_generate_v4(),
    submitting_agent TEXT             NOT NULL,
    content          TEXT             NOT NULL,
    content_hash     BYTEA            NOT NULL,
    embedding        vector(768),
    embedding_hash   BYTEA,
    memory_type      TEXT             NOT NULL CHECK (memory_type IN ('fact', 'observation', 'inference', 'task')),
    domain_tag       TEXT             NOT NULL,
    provider         TEXT             NOT NULL DEFAULT '',
    embedding_provider TEXT           NOT NULL DEFAULT '',
    confidence_score DOUBLE PRECISION NOT NULL CHECK (confidence_score BETWEEN 0 AND 1),
    status           TEXT             NOT NULL DEFAULT 'proposed',
    parent_hash      TEXT,
    task_status      TEXT             DEFAULT '' CHECK (task_status IN ('', 'planned', 'in_progress', 'done', 'dropped')),
    assignee         TEXT             NOT NULL DEFAULT '',
    task_picked_up_at TIMESTAMPTZ,
    task_picked_up_by TEXT            NOT NULL DEFAULT '',
    task_assignment_version BIGINT    NOT NULL DEFAULT 0,
    task_requires_handoff BOOLEAN     NOT NULL DEFAULT FALSE,
    task_status_updated_at TIMESTAMPTZ,
    task_board_position BIGINT           NOT NULL DEFAULT 0,
    created_at       TIMESTAMPTZ      NOT NULL DEFAULT NOW(),
    committed_at     TIMESTAMPTZ,
    deprecated_at    TIMESTAMPTZ
);
CREATE INDEX idx_memories_embedding_provider ON memories(embedding_provider);
CREATE INDEX idx_memories_projection_page ON memories(created_at, memory_id);

-- Transactional invalidation token for CEREBRUM's complete memory-projection
-- audit. Statement-level triggers keep bulk mutations O(1) for revision writes.
CREATE TABLE memory_projection_revision (
    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    revision  BIGINT NOT NULL DEFAULT 0 CHECK (revision >= 0)
);
INSERT INTO memory_projection_revision(singleton, revision) VALUES (TRUE, 0);

CREATE FUNCTION sage_bump_memory_projection_revision()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    UPDATE memory_projection_revision
    SET revision = revision + 1
    WHERE singleton = TRUE;
    RETURN NULL;
END
$$;

CREATE TRIGGER memories_projection_revision_insert_v1
AFTER INSERT ON memories FOR EACH STATEMENT
EXECUTE FUNCTION sage_bump_memory_projection_revision();

CREATE TRIGGER memories_projection_revision_update_v1
AFTER UPDATE OF memory_id, submitting_agent, content, content_hash, domain_tag, status, created_at ON memories
FOR EACH STATEMENT
EXECUTE FUNCTION sage_bump_memory_projection_revision();

CREATE TRIGGER memories_projection_revision_delete_v1
AFTER DELETE ON memories FOR EACH STATEMENT
EXECUTE FUNCTION sage_bump_memory_projection_revision();

-- Independent invalidation token for the vector-space universe. Re-embedding
-- must fence an empty semantic query through its completeness proof without
-- invalidating the canonical SQL-to-ledger inventory audit.
CREATE TABLE memory_space_revision (
    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    revision  BIGINT NOT NULL DEFAULT 0 CHECK (revision >= 0)
);
INSERT INTO memory_space_revision(singleton, revision) VALUES (TRUE, 0);

CREATE FUNCTION sage_bump_memory_space_revision()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    UPDATE memory_space_revision
    SET revision = revision + 1
    WHERE singleton = TRUE;
    RETURN NULL;
END
$$;

CREATE TRIGGER memories_space_revision_update_v1
AFTER UPDATE OF embedding, embedding_provider ON memories FOR EACH STATEMENT
EXECUTE FUNCTION sage_bump_memory_space_revision();

-- Metadata invalidation token for graph nodes and edges. Memory fields already
-- covered by memory_projection_revision are combined with this token in the
-- graph cache key; this tracks the remaining rendered fields and link tables.
CREATE TABLE graph_projection_revision (
    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    revision  BIGINT NOT NULL DEFAULT 0 CHECK (revision >= 0)
);
INSERT INTO graph_projection_revision(singleton, revision) VALUES (TRUE, 0);

CREATE FUNCTION sage_bump_graph_projection_revision()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    UPDATE graph_projection_revision
    SET revision = revision + 1
    WHERE singleton = TRUE;
    RETURN NULL;
END
$$;

CREATE TRIGGER memories_graph_revision_update_v1
AFTER UPDATE OF memory_type, confidence_score, parent_hash ON memories
FOR EACH STATEMENT
EXECUTE FUNCTION sage_bump_graph_projection_revision();

-- ============================================================
-- 1b. memory_links
-- ============================================================
CREATE TABLE memory_links (
    source_id  UUID NOT NULL REFERENCES memories(memory_id),
    target_id  UUID NOT NULL REFERENCES memories(memory_id),
    link_type  TEXT NOT NULL DEFAULT 'related',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (source_id, target_id)
);
CREATE INDEX idx_memory_links_target ON memory_links(target_id);
CREATE TRIGGER memory_links_graph_revision_insert_v1
AFTER INSERT ON memory_links FOR EACH STATEMENT
EXECUTE FUNCTION sage_bump_graph_projection_revision();
CREATE TRIGGER memory_links_graph_revision_update_v1
AFTER UPDATE ON memory_links FOR EACH STATEMENT
EXECUTE FUNCTION sage_bump_graph_projection_revision();
CREATE TRIGGER memory_links_graph_revision_delete_v1
AFTER DELETE ON memory_links FOR EACH STATEMENT
EXECUTE FUNCTION sage_bump_graph_projection_revision();

CREATE TABLE memory_tags (
    memory_id UUID NOT NULL REFERENCES memories(memory_id) ON DELETE CASCADE,
    tag       TEXT NOT NULL,
    PRIMARY KEY (memory_id, tag)
);
CREATE INDEX idx_memory_tags_tag ON memory_tags(tag);
CREATE TRIGGER memory_tags_graph_revision_insert_v1
AFTER INSERT ON memory_tags FOR EACH STATEMENT
EXECUTE FUNCTION sage_bump_graph_projection_revision();
CREATE TRIGGER memory_tags_graph_revision_update_v1
AFTER UPDATE ON memory_tags FOR EACH STATEMENT
EXECUTE FUNCTION sage_bump_graph_projection_revision();
CREATE TRIGGER memory_tags_graph_revision_delete_v1
AFTER DELETE ON memory_tags FOR EACH STATEMENT
EXECUTE FUNCTION sage_bump_graph_projection_revision();

-- ============================================================
-- 2. knowledge_triples
-- ============================================================
CREATE TABLE knowledge_triples (
    id        BIGSERIAL PRIMARY KEY,
    memory_id UUID      REFERENCES memories(memory_id),
    subject   TEXT      NOT NULL,
    predicate TEXT      NOT NULL,
    object    TEXT      NOT NULL
);

-- ============================================================
-- 3. validation_votes
-- ============================================================
CREATE TABLE validation_votes (
    id             BIGSERIAL        PRIMARY KEY,
    memory_id      UUID             REFERENCES memories(memory_id),
    validator_id   TEXT             NOT NULL,
    decision       TEXT             NOT NULL CHECK (decision IN ('accept', 'reject', 'abstain')),
    rationale      TEXT,
    weight_at_vote DOUBLE PRECISION,
    block_height   BIGINT,
    created_at     TIMESTAMPTZ      NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX idx_validation_votes_memory_validator
    ON validation_votes (memory_id, validator_id);

-- ============================================================
-- 4. corroborations
-- ============================================================
CREATE TABLE corroborations (
    id        BIGSERIAL   PRIMARY KEY,
    memory_id UUID        REFERENCES memories(memory_id),
    agent_id  TEXT        NOT NULL,
    evidence  TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE TRIGGER corroborations_graph_revision_insert_v1
AFTER INSERT ON corroborations FOR EACH STATEMENT
EXECUTE FUNCTION sage_bump_graph_projection_revision();
CREATE TRIGGER corroborations_graph_revision_update_v1
AFTER UPDATE ON corroborations FOR EACH STATEMENT
EXECUTE FUNCTION sage_bump_graph_projection_revision();
CREATE TRIGGER corroborations_graph_revision_delete_v1
AFTER DELETE ON corroborations FOR EACH STATEMENT
EXECUTE FUNCTION sage_bump_graph_projection_revision();

-- ============================================================
-- 5. challenges
-- ============================================================
CREATE TABLE IF NOT EXISTS challenges (
    id           BIGSERIAL   PRIMARY KEY,
    memory_id    UUID        NOT NULL REFERENCES memories(memory_id),
    challenger_id TEXT       NOT NULL,
    reason       TEXT        NOT NULL,
    evidence     TEXT,
    block_height BIGINT,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_challenges_memory ON challenges(memory_id);

-- Presence means recovery could reconstruct only AppHash-covered evidence, not
-- the complete historical SQL audit. Absence preserves native projection
-- compatibility; ordinary evidence writes never remove this marker.
CREATE TABLE IF NOT EXISTS memory_evidence_projection_incomplete (
    memory_id UUID PRIMARY KEY REFERENCES memories(memory_id) ON DELETE CASCADE
);

-- ============================================================
-- 6. validator_scores
-- ============================================================
CREATE TABLE validator_scores (
    validator_id   TEXT             PRIMARY KEY,
    weighted_sum   DOUBLE PRECISION NOT NULL DEFAULT 0,
    weight_denom   DOUBLE PRECISION NOT NULL DEFAULT 0,
    vote_count     BIGINT           NOT NULL DEFAULT 0,
    expertise_vec  DOUBLE PRECISION[] NOT NULL DEFAULT '{}',
    last_active_ts TIMESTAMPTZ,
    current_weight DOUBLE PRECISION NOT NULL DEFAULT 0,
    updated_at     TIMESTAMPTZ      NOT NULL DEFAULT NOW()
);

-- ============================================================
-- 6. epoch_scores
-- ============================================================
CREATE TABLE epoch_scores (
    epoch_num        BIGINT           NOT NULL,
    block_height     BIGINT           NOT NULL,
    validator_id     TEXT             NOT NULL,
    accuracy         DOUBLE PRECISION NOT NULL,
    domain_score     DOUBLE PRECISION NOT NULL,
    recency_score    DOUBLE PRECISION NOT NULL,
    corr_score       DOUBLE PRECISION NOT NULL,
    raw_weight       DOUBLE PRECISION NOT NULL,
    capped_weight    DOUBLE PRECISION NOT NULL,
    normalized_weight DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (epoch_num, validator_id)
);

-- ============================================================
-- 7. domains
-- ============================================================
CREATE TABLE domains (
    domain_tag  TEXT             PRIMARY KEY,
    description TEXT,
    decay_rate  DOUBLE PRECISION NOT NULL DEFAULT 0.005,
    created_at  TIMESTAMPTZ      NOT NULL DEFAULT NOW()
);

-- ============================================================
-- 8. agents
-- ============================================================
-- Mirrors SQLite's network_agents — the v8 access-control model. The buffered
-- offchain flush in app.go writes the full AgentEntry here on every
-- agent_register / agent_update / agent_permission tx, so every column the
-- SQLite store carries must exist here too or Commit panics (offchain flush
-- failure halts consensus). Keep this in sync with PostgresStore.ensureAgentSchema.
CREATE TABLE agents (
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
);
CREATE INDEX IF NOT EXISTS idx_agents_name ON agents (name) WHERE status != 'removed';
CREATE INDEX IF NOT EXISTS idx_agents_org ON agents (org_id) WHERE org_id != '';
CREATE INDEX IF NOT EXISTS idx_agents_claim_token ON agents (claim_token) WHERE claim_token != '';

-- Durable one-way task assignment notices. These are separate from pipeline
-- messages: reading a notice does not claim work or require a result.
CREATE TABLE IF NOT EXISTS agent_notifications (
    notification_id    TEXT        PRIMARY KEY,
    agent_id           TEXT        NOT NULL,
    kind               TEXT        NOT NULL CHECK (kind IN ('task_assignment')),
    task_id            UUID        NOT NULL REFERENCES memories(memory_id) ON DELETE CASCADE,
    assignment_version BIGINT      NOT NULL,
    domain             TEXT        NOT NULL DEFAULT '',
    title              TEXT        NOT NULL DEFAULT '',
    state              TEXT        NOT NULL DEFAULT 'unread' CHECK (state IN ('unread','read','superseded')),
    created_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    read_at            TIMESTAMPTZ,
    UNIQUE(kind, task_id, assignment_version, agent_id)
);
CREATE INDEX IF NOT EXISTS idx_agent_notifications_inbox ON agent_notifications(agent_id, state, created_at);
CREATE INDEX IF NOT EXISTS idx_agent_notifications_task ON agent_notifications(task_id, assignment_version, state);

-- Off-chain task changes, bound to the exact record and domain.
CREATE TABLE IF NOT EXISTS task_changes (
    seq BIGSERIAL PRIMARY KEY,
    task_id UUID NOT NULL REFERENCES memories(memory_id) ON DELETE CASCADE,
    domain TEXT NOT NULL, author TEXT NOT NULL, content_hash BYTEA NOT NULL,
    recorded_at TEXT NOT NULL, operation TEXT NOT NULL, actor TEXT NOT NULL,
    prior_status TEXT NOT NULL, next_status TEXT NOT NULL,
    prior_assignee TEXT NOT NULL, next_assignee TEXT NOT NULL,
    prior_pickup TEXT NOT NULL, next_pickup TEXT NOT NULL,
    assignment_version BIGINT NOT NULL
);
CREATE INDEX IF NOT EXISTS task_changes_lookup ON task_changes(task_id, domain, author, content_hash, seq DESC);

-- Payload-free exact-agent novelty clock for task notices and passive replies.
-- This is deliberately separate from canonical message work wake state.
CREATE TABLE IF NOT EXISTS agent_inbox_activity (
    agent_id TEXT PRIMARY KEY,
    seq BIGINT NOT NULL CHECK (seq >= 0)
);
CREATE TABLE IF NOT EXISTS inbox_activity_meta (
    singleton SMALLINT PRIMARY KEY CHECK (singleton = 1),
    epoch TEXT NOT NULL CHECK (length(epoch) = 32)
);
INSERT INTO inbox_activity_meta(singleton, epoch)
VALUES (1, md5(random()::text || clock_timestamp()::text))
ON CONFLICT (singleton) DO NOTHING;

-- ============================================================
-- 9. domain_registry (federation ACL)
-- ============================================================
CREATE TABLE IF NOT EXISTS domain_registry (
    domain_name     TEXT PRIMARY KEY,
    owner_agent_id  TEXT NOT NULL,
    parent_domain   TEXT,
    description     TEXT,
    created_height  BIGINT NOT NULL,
    created_at      TIMESTAMPTZ DEFAULT NOW()
);

-- ============================================================
-- 10. access_grants
-- ============================================================
CREATE TABLE IF NOT EXISTS access_grants (
    id              SERIAL PRIMARY KEY,
    domain          TEXT NOT NULL,
    grantee_id      TEXT NOT NULL,
    granter_id      TEXT NOT NULL,
    access_level    SMALLINT NOT NULL DEFAULT 1,
    expires_at      TIMESTAMPTZ,
    revoked_at      TIMESTAMPTZ,
    created_height  BIGINT NOT NULL,
    created_at      TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE(domain, grantee_id, created_height)
);
CREATE INDEX IF NOT EXISTS idx_access_grants_grantee ON access_grants(grantee_id) WHERE revoked_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_access_grants_domain ON access_grants(domain) WHERE revoked_at IS NULL;

-- ============================================================
-- 11. access_requests
-- ============================================================
CREATE TABLE IF NOT EXISTS access_requests (
    request_id      TEXT PRIMARY KEY,
    requester_id    TEXT NOT NULL,
    target_domain   TEXT NOT NULL,
    justification   TEXT,
    status          TEXT NOT NULL DEFAULT 'pending',
    created_height  BIGINT NOT NULL,
    resolved_height BIGINT,
    created_at      TIMESTAMPTZ DEFAULT NOW()
);

-- ============================================================
-- 12. access_logs
-- ============================================================
CREATE TABLE IF NOT EXISTS access_logs (
    id              SERIAL PRIMARY KEY,
    agent_id        TEXT NOT NULL,
    domain          TEXT NOT NULL,
    action          TEXT NOT NULL,
    memory_ids      TEXT[],
    block_height    BIGINT NOT NULL,
    created_at      TIMESTAMPTZ DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_access_logs_agent ON access_logs(agent_id);
CREATE INDEX IF NOT EXISTS idx_access_logs_domain ON access_logs(domain);

-- ============================================================
-- 13. organizations
-- ============================================================
CREATE TABLE IF NOT EXISTS organizations (
    org_id          TEXT PRIMARY KEY,
    name            TEXT NOT NULL,
    description     TEXT,
    admin_agent_id  TEXT NOT NULL,
    created_height  BIGINT NOT NULL,
    created_at      TIMESTAMPTZ DEFAULT NOW()
);

-- ============================================================
-- 14. org_members
-- ============================================================
CREATE TABLE IF NOT EXISTS org_members (
    org_id          TEXT NOT NULL,
    agent_id        TEXT NOT NULL,
    clearance       SMALLINT NOT NULL DEFAULT 1,
    role            TEXT NOT NULL DEFAULT 'member',
    created_height  BIGINT NOT NULL,
    created_at      TIMESTAMPTZ DEFAULT NOW(),
    removed_at      TIMESTAMPTZ,
    PRIMARY KEY (org_id, agent_id)
);
CREATE INDEX IF NOT EXISTS idx_org_members_agent ON org_members(agent_id) WHERE removed_at IS NULL;

-- ============================================================
-- 15. federations
-- ============================================================
CREATE TABLE IF NOT EXISTS federations (
    federation_id    TEXT PRIMARY KEY,
    proposer_org_id  TEXT NOT NULL,
    target_org_id    TEXT NOT NULL,
    allowed_domains  TEXT[],
    max_clearance    SMALLINT NOT NULL DEFAULT 2,
    expires_at       TIMESTAMPTZ,
    requires_approval BOOLEAN NOT NULL DEFAULT false,
    status           TEXT NOT NULL DEFAULT 'proposed',
    created_height   BIGINT NOT NULL,
    approved_height  BIGINT,
    created_at       TIMESTAMPTZ DEFAULT NOW(),
    revoked_at       TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS idx_federations_proposer ON federations(proposer_org_id) WHERE status = 'active';
CREATE INDEX IF NOT EXISTS idx_federations_target ON federations(target_org_id) WHERE status = 'active';

-- ============================================================
-- 16. departments
-- ============================================================
CREATE TABLE IF NOT EXISTS departments (
    dept_id          TEXT NOT NULL,
    org_id           TEXT NOT NULL,
    dept_name        TEXT NOT NULL,
    description      TEXT,
    parent_dept      TEXT,
    created_height   BIGINT NOT NULL,
    created_at       TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (org_id, dept_id)
);
CREATE INDEX IF NOT EXISTS idx_departments_org ON departments(org_id);

-- ============================================================
-- 17. dept_members
-- ============================================================
CREATE TABLE IF NOT EXISTS dept_members (
    org_id           TEXT NOT NULL,
    dept_id          TEXT NOT NULL,
    agent_id         TEXT NOT NULL,
    clearance        SMALLINT NOT NULL DEFAULT 1,
    role             TEXT NOT NULL DEFAULT 'member',
    created_height   BIGINT NOT NULL,
    created_at       TIMESTAMPTZ DEFAULT NOW(),
    removed_at       TIMESTAMPTZ,
    PRIMARY KEY (org_id, dept_id, agent_id)
);
CREATE INDEX IF NOT EXISTS idx_dept_members_agent ON dept_members(agent_id) WHERE removed_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_dept_members_dept ON dept_members(org_id, dept_id) WHERE removed_at IS NULL;

-- ============================================================
-- 19. governance_proposals / governance_votes
-- ============================================================
-- Off-chain mirror of validator-governance state. The abci flush writes here on
-- every gov_proposal / gov_vote / gov_status_update tx (app.go). Mirrors SQLite's
-- governance_proposals / governance_votes. Keep in sync with PostgresStore.ensureGovSchema.
CREATE TABLE IF NOT EXISTS governance_proposals (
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
);
CREATE INDEX IF NOT EXISTS idx_gov_proposals_status ON governance_proposals (status, created_height DESC);

CREATE TABLE IF NOT EXISTS governance_votes (
    proposal_id  TEXT   NOT NULL,
    validator_id TEXT   NOT NULL,
    decision     TEXT   NOT NULL,
    height       BIGINT NOT NULL,
    PRIMARY KEY (proposal_id, validator_id)
);

-- Exactly-once receipt for a whole consensus block's off-chain projection.
-- The receipt is inserted in the same SQL transaction as every mirror write;
-- CometBFT replay after a crash before Badger Commit therefore skips the
-- already-durable batch without collapsing distinct events inside the block.
-- Receipts are deliberately permanent (one indexed row per block) so a
-- validator returning from an arbitrarily long partition still skips exact
-- historical replays. Operator rollback snapshots must restore Badger, SQL,
-- and CometBFT together; this ledger is not a cross-store rollback protocol.
CREATE TABLE IF NOT EXISTS abci_projection_batches (
    block_height BIGINT PRIMARY KEY,
    app_hash     BYTEA NOT NULL CHECK (octet_length(app_hash) = 32),
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Add classification column to memories table
ALTER TABLE memories ADD COLUMN IF NOT EXISTS classification SMALLINT NOT NULL DEFAULT 1;

-- Add allowed_depts column to federations table
ALTER TABLE federations ADD COLUMN IF NOT EXISTS allowed_depts TEXT[];

-- ============================================================
-- Indexes
-- ============================================================
CREATE INDEX idx_memories_domain ON memories (domain_tag);
CREATE INDEX idx_memories_status ON memories (status);
CREATE INDEX IF NOT EXISTS idx_memories_domain_live_status
    ON memories (domain_tag, status, memory_id)
    WHERE status IN ('committed','challenged');
CREATE INDEX IF NOT EXISTS idx_memories_assignee ON memories (assignee) WHERE assignee != '';
CREATE INDEX IF NOT EXISTS idx_memories_task_picked_up_by ON memories (task_picked_up_by) WHERE task_picked_up_by != '';
-- Serves FindByContentHash, which voter.Run evaluates per pending memory on a
-- 2s poll. NOT partial: the dedup predicate spans every non-proposed status
-- (existing databases migrate via DROP INDEX idx_memories_content_hash +
-- CREATE INDEX idx_memories_content_hash_dedup in postgresTaskAssignmentSchema).
CREATE INDEX IF NOT EXISTS idx_memories_content_hash_dedup ON memories (content_hash);

-- HNSW index for vector similarity search
CREATE INDEX idx_memories_embedding_hnsw ON memories
    USING hnsw (embedding vector_cosine_ops)
    WITH (m = 16, ef_construction = 200);

-- ============================================================
-- Seed default domains
-- ============================================================
INSERT INTO domains (domain_tag, decay_rate) VALUES
    ('crypto',               0.001),
    ('vuln_intel',           0.01),
    ('challenge_generation', 0.005),
    ('solver_feedback',      0.005),
    ('calibration',          0.005),
    ('infrastructure',       0.005);
