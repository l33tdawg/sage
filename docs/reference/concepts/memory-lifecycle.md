<!-- Status model and compatibility notes reconciled with SAGE v11.24.5, source baseline 8a9c75bfbe7365bef031a2ca127885be9b9d9734. -->

# Memory Lifecycle

Status model and compatibility notes verified against SAGE v11.24.5, source
baseline `8a9c75bfbe7365bef031a2ca127885be9b9d9734`. Historical sections below
identify their fork boundaries.

## Overview

A SAGE memory begins as an agent-signed REST request and ends as a consensus-committed (or deprecated) record that appears in queries. Every state change between those endpoints happens through a CometBFT-ordered transaction written to BadgerDB; the PostgreSQL mirror is a write-behind projection updated atomically in `Commit`, never in `FinalizeBlock`.

---

## Status Model

The status values remain defined in `internal/memory/model.go`, `MemoryStatus`.
Current ordinary submissions follow the consensus handlers below; there is no
separate callable transition map.

| From | Result | Current execution path |
|------|--------|------------------------|
| No record | `proposed` | Ordinary submit (`internal/abci/app.go`, `processMemorySubmit`). |
| `proposed` | `committed` or `deprecated` | Weighted content-vote quorum (`internal/abci/app.go`, `processMemoryVote`, `checkAndApplyQuorum`). Commit is direct; it does not pass through `validated`. |
| `committed` | `challenged` or `deprecated` | Authorized challenge: park an open round or resolve immediately when its threshold is met (`internal/abci/app.go`, `processMemoryChallenge`). |
| `challenged` | `committed` or `deprecated` | Authorized reinstatement, or enough distinct challengers to resolve the open round (`internal/abci/app.go`, `processMemoryReinstate`, `processMemoryChallenge`). |

After app-v21 activation, a fresh challenge can open only over a committed
record. A proposed record is rejected by that challenge path; it does not move
to `challenged` or bypass content-vote quorum. Earlier challenge rules retain
their historical behavior for replay, including one-strike deprecation of a
proposed record (`internal/abci/app.go`, `processMemoryChallenge`). Reinstatement
requires a currently challenged record and its open challenge state; it does
not revive a deprecated record (`internal/abci/app.go`, `processMemoryReinstate`).

`validated` has no production writer. It remains a recognized stored status:
`IsValidStatus` (`internal/memory/model.go`) accepts it, and hash re-anchor
validation recognizes the enum while allowing repair only for `committed` or
`deprecated` records (`internal/store/memory_hash_reanchor.go`,
`validateMemoryHashReanchorEntries`, `validateMemoryHashReanchorState`). Keeping
the enum preserves historical status decoding and replay. Recall filters
hard-code `status IN ('committed','challenged')`, so a row in that state is
invisible to agents rather than ranked low. Treat it as reserved wire surface
rather than a lifecycle step; adding a writer means moving the read filters in
the same change.

Deprecated ordinary records are not reopened by current submission or voting:
app-v25 exact-envelope replays are no-ops, conflicting submissions are rejected,
and the voter requires `proposed` (`internal/abci/app.go`, `processMemorySubmit`,
`processMemoryVote`, `checkAndApplyQuorum`). That is not a universal guarantee
that no code can ever overwrite a deprecated status. A valid co-commit writes
`committed` directly and can reclaim its predictable SharedID from a normal
memory that occupied that slot, unless the slot already carries a co-commit
core. This collision defense is distinct from reinstatement, and app-v28 still
checks the co-commit's content hash against other records' tombstones
(`internal/abci/app.go`, `processCoCommitSubmit`). The narrowly guarded legacy
`RepairSelfDupRejectedMemories` helper can reset matching self-dedup rejections
to `proposed` only for an explicitly asserted single-node deployment with
exactly its own validator. It has no production caller and is not the ordinary
transaction lifecycle (`internal/abci/app.go`, `RepairSelfDupRejectedMemories`).

The unused transition helpers and `ValidateMemoryRecord` have been removed.
Submission validation remains in `api/rest/memory_handler.go`,
`handleSubmitMemory`, and consensus independently validates its transaction
payload. Removing the unused helpers changes no statuses, wire formats,
consensus checks or historical replay rules.

---

## State Machine Walkthrough

### 1. Submit (REST → BadgerDB pending)

`POST /v1/memory/submit` → `handleSubmitMemory` (`api/rest/memory_handler.go`) builds a `TxTypeMemorySubmit` transaction, embeds the agent proof, signs with the node's Ed25519 key, and broadcasts via CometBFT RPC. After app-v17 activation, a delegated request also embeds the exact canonical HTTP request so consensus can reconstruct and compare the action; before activation that optional wire tail is absent for byte-identical compatibility.

After signing, just before broadcast, REST stages the embedding, provider,
knowledge triples and any task assignee in the process-local `SupplementaryCache`
keyed by memory ID. Co-commits stage their content and vector under the shared ID.
The wait for a signing slot does not consume the cache lifetime. The production
cache retains unconsumed entries for the configured commit timeout plus 30 seconds
(at least one minute; `api/rest/server.go`, `stageSupplementary`).

### 2. CheckTx

CometBFT calls `CheckTx`. The ABCI app decodes the tx, verifies the Ed25519 node signature, checks the outer-signer nonce for replay protection (BadgerDB `nonce:<agentID>`), and rejects post-fork tx types that arrive pre-fork. Once app-v17 is active it also performs advisory delegated-proof binding and replay checks; `FinalizeBlock` repeats them deterministically and remains authoritative.

### 3. FinalizeBlock — processMemorySubmit

`FinalizeBlock` (`app.go:4189-4262`) is the deterministic execution path, delegating to `finalizeBlockUncommitted` (`app.go:4263`). Key constraint from the code comment: **"CRITICAL: No time.Now(), no map iteration without sorting, no goroutines, and no external I/O except the supplied BadgerStore view."** Block time from `req.Time` is used for all timestamps.

`processMemorySubmit` (`app.go:5557-6160`) does:

1. Post-app-v17, action-binds any delegated agent proof to the exact signed REST request, checks it against block time, and atomically consumes its proof fingerprint. It then verifies the agent Ed25519 identity proof embedded in the tx (same-key node transactions are already payload-bound by the outer signature).
2. Domain-access check: if domain has a registered owner, calls `HasAccessMultiOrg`; if unowned and not a shared domain, auto-registers the domain with the submitting agent as owner (also issues a level-2 access grant to the owner, buffered for Commit).
3. Generates memoryID deterministically from `SHA256(contentHash + ":" + height + ":" + agentID)` if not provided by the caller.
4. Writes content hash + status `"proposed"` to BadgerDB at key `memory:<memoryID>`. Post-v8.4 it also writes `memdomain:<memoryID>` for domain-weighted PoE; app-v16 and higher independently guarantee the same domain write so their mandatory-domain rule cannot create a fresh memory that challenge/forget authorization cannot resolve, including an app-v17 skip-ahead activation where the v8.4 PoE gate remains dormant.
5. Pops supplementary data (embedding, provider, triples) from `SupplementaryCache`.
6. Buffers a `pendingWrite{writeType:"memory"}` with the full `MemoryRecord` for PostgreSQL.
7. Writes classification to BadgerDB at key `mem_class:<memoryID>` — verbatim from the tx field (see `clearance-classification.md`).
8. Buffers a `pendingWrite{writeType:"mem_classification"}`.

### 4. Commit — offchain flush

`Commit` (`app.go:10722-10887`) runs after `FinalizeBlock` for each block. It:

1. Inside the same SQL transaction as every `pendingWrite`, claims the permanent `abci_projection_batches(height, app_hash)` receipt. An exact replay skips the whole already-durable batch; a different AppHash at the same height fails closed.
2. Flushes all `pendingWrites` to PostgreSQL **inside that single database transaction** (via `RunInTx`), with exponential-backoff retry for `SQLITE_BUSY`. Invalid or unknown buffered sink payloads fail the transaction instead of silently committing a receipt.
3. If the flush fails after max retries, **panics** — consensus has committed these writes logically; losing the offchain projection would create undetectable divergence.
4. Saves ABCI state (`height`, `appHash`) to BadgerDB only after SQL success. A SIGKILL after SQL commit but before Badger commit therefore causes CometBFT to replay the block, and the durable receipt prevents duplicate triples, challenges, corroborations, access logs, or governance rows.

Receipts are intentionally never pruned. The storage cost is one indexed height/hash row per projected block, preserving exact-replay safety when a validator returns after an arbitrarily long Internet partition to a shared PostgreSQL projection. This ledger is not a general cross-store rollback mechanism: operator disaster-recovery snapshots must restore BadgerDB, the SQL projection, and CometBFT state as a pair. A one-sided restore or a different chain reusing a height is unsupported and fails closed rather than rewriting projection history.

One narrow PostgreSQL-only merge remains reachable after an exact receipt. `SupplementaryCache` is process-local, so the validator that wins the shared projection receipt may not be the REST receiver holding raw co-commit content, embeddings, provider metadata, an initial task assignee, or knowledge triples. A later validator may fill only previously empty supplementary memory fields and exact-unique triples. Existing non-empty enrichment wins; embedding, embedding hash, and embedding-provider identity are accepted as one hash-bound group so fields from conflicting validators cannot be composed. Status/timestamps, access logs, challenges, corroborations, governance, RBAC, and every other history sink are outside this allowlist and cannot run on receipt replay. These enrichment values remain intentionally off-consensus and never affect AppHash.

### 5. Voting → Committed or Deprecated

Each validator (in personal mode: the single node's own auto-voter; in multi-node mode: every validator node, each voting with its own consensus key) broadcasts a `TxTypeMemoryVote` tx. Note `POST /v1/memory/{id}/vote` signs with the **node's** validator key, not a per-agent identity, so all REST votes through one node collapse into that node's single validator slot — see [`voter-operations.md`](voter-operations.md) §8.

`processMemoryVote` (`app.go:7007-7151`):
- Rejects votes from non-validators.
- Stores vote in BadgerDB at key `state:vote:<memoryID>:<validatorID>` (value: `"accept"` / `"reject"` / `"abstain"`).
- Increments on-chain validator vote stats (used for PoE scoring at epoch boundaries).
- Calls `checkAndApplyQuorum`.

`checkAndApplyQuorum` (`app.go:7152-7408`):
- Loads all validators, reads each vote from BadgerDB.
- Current chains use PoE-weighted votes after the app-v3 fork, with equal-weight replay retained only for pre-fork blocks.
- Calls `validator.CheckQuorum` (threshold: `>= 2/3` of total weight, `internal/validator/quorum.go:6`).
- **Quorum reached** → `SetMemoryHash(memoryID, nil, "committed")` in BadgerDB, buffers `status_update{StatusCommitted}` for PostgreSQL.
- **All validators voted, quorum not reached** (e.g. 2-2 tie) → immediately deprecates to prevent the validator ticker from flooding the chain with re-votes.

### 6. Challenge → Deprecated (or Reinstated)

A committed memory may be challenged via `TxTypeMemoryChallenge`. Chains authorize challenges through the app-v15 domain-access rules: the challenger must be the domain owner or ancestor owner, or hold a level-3 modify grant. Before app-v17 activates, an authorized challenge is decisive on inclusion. From app-v17 until app-v21, that legacy one-strike outcome also applies to a domain with a single modify-verb holder. Post-app-v21, holder count no longer decides this alone: `k=0` still resolves immediately, while `k>0` parks the memory until `k+1` distinct challengers accrue.

In a one-strike path there is no separate voting round: the challenged memory transitions from `committed` → `deprecated` in the same `processMemoryChallenge` call that includes the tx. app-v17 (below) replaces this with a quorum-scaled two-phase path when the domain has two or more modify-verb holders; app-v21 supersedes fresh challenge selection with the corroboration-weighted policy documented below.

**app-v16 - domainless-forget remediation.** The deprecation gate keys off the on-chain `memdomain:<memoryID>` record. Legacy memories committed before app-v8.4 never received one, so the gate rejected even the owner's challenge/forget with a generic "no recorded domain" denial (Code 91). app-v16 hardens the gate to split that into two distinct denials — both still DENY (Code 91, no new authorization): a legacy record predating app-v8.4 ("repair via an `OpMemoryDomainRepair` governance proposal") versus a genuinely unknown memory ("no memory record and no recorded domain") (`app.go:3862-3867`). The domained-but-unauthorized case is unchanged (Code 92). To unblock a legacy record, an **`OpMemoryDomainRepair`** governance proposal (`governance.ProposalOp = 6`, app-v16-gated) backfills the missing domain: it is created through the normal admin-gated propose path with a JSON payload of `[{"memory_id":"…","domain":"…"}]`, requires the default **2/3 supermajority** (`ThresholdFor` is fork-unaware, so a new op must not retroactively change quorum — replay parity), and on execution writes `memdomain:` only for a memory that already exists on-chain, has no domain yet, and whose target domain is already registered — idempotent, never overwriting, skipping unknown, already-domained, or unregistered-target IDs (`applyMemoryDomainRepair`, `app.go:13474-13522`). After repair, a normal challenge/forget by an authorized agent deprecates as usual. app-v16 also requires every submit to carry a non-empty `domain_tag` **and persists that domain under app-v16+ rules even when app-v8.4 was never independently activated**, so the domainless state cannot recur on a skip-ahead chain.

**app-v17 - quorum-scaled two-phase challenge + reinstate.** Ships dormant behind the app-v17 fork and activates only via the governed upgrade ladder (`postAppV17Rules`, strict `>`); every pre-fork block and the activation block itself replay byte-identically. Once active, `processMemoryChallenge` (`app.go:7556-8190`) branches on the memory's domain:

- **Count the modify-verb holders.** At challenge execution the handler enumerates the distinct modify-verb holders on the memory's domain from committed state (the owner, ancestor owners, and unexpired level-3 grantees), in sorted order (`ModifyVerbHolders`, `app.go:3948`).
- **One or fewer holders → legacy one-strike.** The outcome is byte-identical to the pre-fork deprecate above, so personal nodes and single-owner domains see zero change.
- **Two or more holders → park as `challenged`.** A live `committed` memory is parked `challenged` with an AppHash-folded challenge record carrying the challenger, execution height, the measured quorum, and the prior hash/status snapshot (`SetChallengeRecord`, `app.go:3968-3980`; `status_update` stamps `DisputedHeight`/`DisputedQuorum`, `app.go:3993-3999`). The measured count is persisted and **never re-measured** at resolution. A `priorStatus == committed` guard is load-bearing: it confines the two-phase machine to committed memories, so a `deprecated` memory can never be resurrected through the park path and a `proposed` one can never skip the content-validation quorum.
- **Confirm → `deprecated`.** A *distinct* modify-verb holder re-issues the challenge to finalize the deprecation; the original challenger **cannot** self-confirm (Code 93, `app.go:3915-3917`), which would collapse two-phase back into one-strike.

**`TxTypeMemoryReinstate` (`processMemoryReinstate`)** drives the `challenged → committed` transition in consensus (`internal/abci/app.go`, `processMemoryReinstate`). It is a new dual-gated tx (CheckTx + handler, returning Code 10 "unknown tx type" pre-fork so a non-activated chain replays byte-identically) taking a `challenged` memory back to `committed` and restoring the original content hash captured in the challenge record. Current modify-verb holders may reinstate. The original challenger may **always withdraw** using the AppHash-folded `ChallengerID`, even if their level-3 grant expires or is revoked while the dispute is open. Rejections: Code 94 not-challenged/double-resolve, Code 92 unauthorized. The operation is reachable through REST (`POST /v1/memory/{id}/reinstate`), MCP (`sage_reinstate`), and both Python SDK clients (`reinstate()`).

**app-v21 - corroboration-weighted challenge rounds.** App-v21 is a governed, strict-`>` switch: chains that do not activate it retain the exact `legacy_v17` policy above, and the activation block itself still executes under that legacy policy. A fresh post-v21 challenge over a committed memory snapshots the sorted union of current modify holders (owner/ancestor owners plus live level-3 grantees) and current read-authorized AppHash-covered `corrob:<memory>:<agent>` supporters. New post-v21 corroborations themselves require that same read access, preventing arbitrary signed identities from manufacturing immunity. Only a live modify holder may open the dispute; a snapshotted corroborator may then reverse their support by endorsing that open round. The opener's own corroboration is excluded because their challenge already supersedes that support. If the resulting eligible canonical corroborator count is `k`, deprecation requires `k+1` distinct challengers from the frozen union. Thus `k=0` still deprecates on the first challenge, while an eight-corroborator memory requires nine distinct challengers—even when those supporters do not hold the modify verb.

The encoded electorate is capped at 100 and modify-holder enumeration has a
separate raw-work bound; more than 100 modify holders use app-v17's bounded
two-distinct-holder fallback. Supporter selection may examine up to 1,024
canonical markers within a 2,048 raw-key budget because pre-v21 markers can
belong to agents who no longer have read access. If that scan truncates before
the read-authorized electorate is full, the unseen suffix makes `k`
indeterminate and the challenge fails closed with Code 95. Once the electorate
is full, all modify holders plus the deterministic canonical supporter prefix
that fits form a reachable committee; only supporters actually present in that
frozen committee contribute to `k`.

The round is first-class consensus state: `state:challengev21:<memory>` stores the threshold, prior hash/status, execution height, and frozen electorate; `state:challengeroundv21:<memory>` is monotonic; and `challengevotev21:<memory>:<agent>` records each agent's latest round. Open, endorse, threshold resolution, and reinstate are atomic Badger transactions. Duplicate votes are rejected, grant changes cannot rewrite an open electorate, and only a member of that snapshotted electorate may reinstate. Reinstatement removes the open record while the monotonically increasing round prevents stale votes from leaking into a later dispute. An app-v17 challenge already open at activation always finishes under its original legacy rules.

Memory type, author-supplied confidence, and caller-supplied challenge strength are intentionally **not** threshold inputs in app-v21. Ordinary records do not persist those claims as validator-attested consensus facts, so treating them as immunity or challenge weight would let a caller self-assign protection. A future weighted-evidence revision must first define canonical attestations and fixed-point weights.

**Disputed-but-recallable (off-chain surface).** While parked `challenged`, a memory stays recallable across REST and MCP recall on both SQLite and Postgres, flagged `disputed` in the response with a query-time confidence haircut (the shared `0.8` multiplier, presentation-only, leaving the on-chain status and stored confidence untouched; see `rest-api.md` on `POST /v1/memory/query`). The same multiplier is applied during `min_confidence` admission, preserving the guarantee that every returned `confidence_score` clears the caller's floor. The SQLite mirror carries the challenge metadata, clears it on confirm/reinstate, and its boot-time `ResolveChallengedMemories` sweep is scoped to legacy pre-v17 rows only.

### 7. Corroborate (does not change status)

`TxTypeMemoryCorroborate` writes a `Corroboration` row to the serving projection and, under app-v10+, one deduplicated `corrob:<memory>:<agent>` marker to AppHash-covered BadgerDB. It does **not** change the memory's lifecycle status. The SQL distinct-agent count drives query-time confidence; the canonical markers are the only corroborations app-v21 may consult during deterministic challenge execution.

The CEREBRUM distributed-engram projection treats those corroborations as
historical support evidence. A bridge means that a registered, caller-visible
agent corroborated the memory; it does not assert current possession, liveness,
or an active message session. The projection reads at most the first 96 raw rows
ordered by `created_at`, `agent_id`, and row `id`, then visibility-filters and
deduplicates that prefix to at most 12 named bridges. Eligible identities beyond
the raw prefix can therefore remain count-only. The full distinct total is
preserved separately as `corroboration_count`.
Challenged and deprecated memories do not bloom. A governed reinstatement
returns the memory to `committed`, making it eligible for the projection again.

---

## Node-Local vs. On-Chain Data

| Data                            | Storage           | Notes                                                                                         |
|---------------------------------|-------------------|-----------------------------------------------------------------------------------------------|
| Content hash + status           | BadgerDB (on-chain) | Key `memory:<id>`. Every node maintains a consistent copy via BFT replication.               |
| Classification level            | BadgerDB (on-chain) | Key `mem_class:<id>`. Written in `processMemorySubmit`, mirrored to PostgreSQL. |
| Validator votes                 | BadgerDB (on-chain) | Key `state:vote:<memoryID>:<validatorID>`. Deterministic quorum input.                        |
| Access grants / domain owners  | BadgerDB (on-chain) | Keys `grant:<domain>:<agentID>`, `domain:<name>`. Written via tx, not REST-only.             |
| Full content, embedding vector  | PostgreSQL (off-chain) | Written in `Commit`; node-local until replicated by PostgreSQL shared service.              |
| Corroborations                  | BadgerDB marker + SQL audit projection | app-v10+ writes one canonical `corrob:<memory>:<agent>` marker; SQL stores evidence/history and distinct-agent query counts. |
| Challenge rounds/votes          | BadgerDB (on-chain) + SQL audit projection | app-v21 stores the open threshold/electorate and per-agent round markers; SQL `challenge_count` is lifetime distinct audit evidence, not the current open tally. |
| **Tags**                        | SQLite/Postgres serving projection; app-v20 scoped copy in BadgerDB | Both SQL backends implement `SetTags`/`GetTags` and OR-filtered recall. Above app-v20 tags are bounded, sorted, and deduplicated in the signed `MemorySubmit`; for a scoped domain they are also stored in the AppHash-covered canonical envelope and restored with the projection. Ordinary-domain tags remain node-local serving metadata. |
| Embedding vector (supplementary) | Process-local SupplementaryCache → PostgreSQL | Staged in-process pre-broadcast; only the receiving node has it in cache. |
| Knowledge triples               | PostgreSQL (off-chain) | Staged via SupplementaryCache, flushed in Commit.                                            |

Two sinks in this table are write-only today. **Knowledge triples** are accepted
by `POST /v1/memory/submit` and by the Python SDK, and stored in the serving
projection — and nothing reads them back: there is no route, no `SELECT` and no
SDK method for retrieval (`memory_links`, by contrast, has both writers and the
`POST /v1/memory/links` reader). **`access_logs`** remains an audit sink for
app-v23+ `memory_reinstate` and historical `TxTypeAccessQuery` execution, with no
application reader or pruning (`internal/abci/app.go`, `processMemoryReinstate`,
`processAccessQuery`; `internal/store/sqlite.go` and `postgres.go`,
`InsertAccessLog`). Both persist so the history survives a projection replay;
retrieving them today means reading the SQLite/PostgreSQL table directly, and
neither is covered by the app hash. Ordinary REST/MCP recall does not write an
access log.

### Retained compatibility and serving fields

`TxTypeAccessQuery` (wire type 8) and its codec remain for historical decoding
and byte-identical replay, not as a current recall mechanism
(`internal/tx/types.go`, `AccessQuery`; `internal/tx/codec.go`). After app-v15
activation, `CheckTx` rejects it and `processAccessQuery` deterministically
returns Code 10 before any offchain query or audit write. This prevents
node-local vector ranking from affecting consensus results. REST, MCP, CLI,
and the Python SDK do not construct this transaction; use the REST similarity
endpoints for recall (`internal/abci/app.go`, `CheckTx`, `processAccessQuery`).
Removing its wire type, legacy handler, or stored audit history would break
compatibility rather than remove unused application wiring.

`MemoryRecord.CorroborationCount` is a live display augmentation, not a column
persisted from that struct (`internal/memory/model.go`, `MemoryRecord`). List,
detail, related-memory, and graph responses derive the distinct-agent count
from SQL corroboration evidence; the CEREBRUM detail pane and graph consume it
(`web/handler.go`, `handleListMemories`, `computeGraphJSON`;
`api/rest/memory_handler.go`, `handleGetMemory`;
`web/memory_related.go`, `handleMemoryRelated`; `web/static/js/app.js`,
`Corroborations`). Keep the augmentation and its underlying audit records;
their display count does not replace canonical consensus corroboration markers.

`ParentHash` remains the stored/wire lineage pointer. MCP corrections submit
the original record's SHA-256 content hash as hexadecimal, while legacy
callers may have supplied an exact memory ID (`internal/mcp/tools.go`,
`toolRemember`). SQLite and PostgreSQL serving readers resolve an exact legacy
ID first, then use the indexed content hash with `LIMIT 2`. The lookup reads
only ID, author, domain, and hash metadata, without loading parent content.
Exactly one hash
match is required; duplicate hashes leave lineage unresolved, including a
duplicate outside the caller's graph sample (`internal/store/memory_lineage.go`,
`MemoryLineageStore`, `FindMemoryParent`). Related-memory parents still pass
visibility before content loading and canonical-projection checks before
disclosure. Lookup/load failures omit the optional chain signal; a visible
parent's canonical-projection mismatch still fails the related response closed.
Graph parent edges use the resolved
memory ID only when both records are validated rendered nodes; an unresolved,
hidden, quarantined, or unsampled parent produces no edge
(`web/memory_lineage.go`, `findMemoryParent`; `web/memory_related.go`,
`handleMemoryRelated`; `web/handler.go`, `computeGraphJSON`). This serving fix
does not rewrite persisted pointers or change consensus/replay semantics.

---

## Memory Types and Confidence Semantics

Defined in `internal/tx/types.go:74-79` (wire) and `internal/memory/model.go:38-42` (model):

| Type        | Wire byte | Intended use                              | Suggested initial confidence |
|-------------|-----------|-------------------------------------------|------------------------------|
| fact        | 1         | Verified truths, architecture decisions   | 0.95+                        |
| observation | 2         | Noticed patterns, preferences             | 0.80+                        |
| inference   | 3         | Hypotheses, drawn conclusions             | 0.60+                        |
| task        | 4         | Work items; sub-statuses: planned / in_progress / done / dropped | caller-defined |

These are conventions carried in the tx and stored verbatim. The ABCI state machine does not enforce confidence ranges by type — the caller sets `ConfidenceScore` (float64 in [0,1]) and it is stored as-is.

---

## Confidence Decay Formula

Source: `internal/memory/confidence.go`.

```
conf(M, t) = conf₀ · exp(-λ_M · Δt_days) · (1 + 0.1 · ln(1 + corr_count))
```

Where:
- `conf₀` — initial confidence score at submission time
- `λ_M` — domain-specific decay rate (`GetDecayRate`, `confidence.go:20-25`)
- `Δt_days` — elapsed days since `CreatedAt`
- `corr_count` — number of committed corroborations on the memory

**Domain-specific decay rates** (`confidence.go:14-17`):

| Domain      | λ         | Half-life      |
|-------------|-----------|----------------|
| `crypto`    | 0.001     | ~693 days      |
| `vuln_intel`| 0.01      | ~69 days       |
| (default)   | 0.005     | ~139 days      |

Confidence is **computed at query time**, not stored. The PostgreSQL column holds `conf₀`. `handleQueryMemory` calls `memory.ComputeConfidenceForRecord` per record (`memory_handler.go:786`) — the task-aware variant, so open tasks are exempt from decay — and returns the decayed value.

**Task exception** (`confidence.go:29-33`): open tasks (`memory_type=task` with `task_status` in `{planned, in_progress}`) **never decay** — `ComputeConfidenceForRecord` short-circuits and returns `conf₀` unchanged.

---

## Corroboration Strengthening

Each corroboration adds to `corr_count`. The boost term `(1 + 0.1 · ln(1 + n))` is unbounded but logarithmic — the first few corroborations provide the most lift:

| Corroborations | Boost multiplier |
|----------------|-----------------|
| 0              | 1.000           |
| 1              | 1.069           |
| 5              | 1.179           |
| 10             | 1.240           |
| 20             | 1.310           |

Combined with decay: a memory with many corroborations decays more slowly in effective terms — the boost offsets the decay factor. Confidence is clamped to [0, 1].

---

## Deprecation

A memory reaches `deprecated` via these paths:

1. **Quorum failure**: all validators voted, `acceptWeight / totalWeight < 2/3` → deprecated in `checkAndApplyQuorum` (`app.go:7152`).
2. **Challenge (one-strike)**: a `TxTypeMemoryChallenge` is included in a block → immediately deprecated (`app.go:4011`). No secondary vote. This is the behavior before app-v17 activates; between app-v17 and app-v21 it also applies to a domain with a single modify-verb holder. Post-app-v21, immediate resolution instead means `k=0` eligible corroborators.
3. **Challenge confirmed (app-v17 two-phase)**: on a domain with two or more modify-verb holders the first authorized challenge parks the memory `challenged`; a second, *distinct* modify-verb holder's confirming challenge finalizes the deprecation (`app.go:3918-3943`). The original challenger cannot self-confirm.
4. **Corroboration-weighted challenge (app-v21)**: a governed post-v21 chain snapshots current modify holders plus current read-authorized canonical corroborators and requires `k+1` distinct challengers, where `k` is the eligible supporter count excluding the opener. Zero corroborators still resolve immediately; oversized modifier rosters use the bounded app-v17 two-party fallback and oversized supporter rosters use a deterministic bounded committee.

After app-v21 activation, fresh challenges require a committed target; pending proposed records instead reach deprecation through failed content-vote quorum. These are handler-enforced rules, not edges from a separate transition utility (`internal/abci/app.go`, `processMemoryChallenge`, `checkAndApplyQuorum`).

Deprecated memories remain in PostgreSQL for audit purposes and are queryable by ID but are excluded from default similarity search results (callers can override with `status_filter`).
