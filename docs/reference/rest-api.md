<!-- Reconciled through SAGE v12.0.0-beta.5. Cite file:line when behavior is non-obvious. -->

[Local Secrets and credential checks](secrets.md): share only opaque references. Neither REST nor MCP can resolve them.

# SAGE REST API Reference

## Authentication

Most core `/v1/*` REST endpoints require Ed25519 request signing (`api/rest/middleware/auth.go:81-213`). Public and alternate-auth exceptions include health/readiness routes, OAuth discovery/flows, and the HTTP MCP transports (`/v1/mcp/sse`, `/v1/mcp/messages`, `/v1/mcp/streamable`), which use MCP bearer-token/OAuth authentication.

| Header | Format | Purpose |
|---|---|---|
| `X-Agent-ID` | 64-char hex Ed25519 pubkey | Identifies the agent |
| `X-Signature` | hex-encoded Ed25519 sig | Signs the canonical payload |
| `X-Timestamp` | unix epoch seconds | Prevents replay |
| `X-Nonce` | 8 random bytes, hex encoded | Fresh replay nonce; required for current clients and exact signed actions |

The REST CORS preflight allowlist includes all four signing headers, including
`X-Nonce`; browser clients do not need to fall back to the legacy nonce-less
signature shape (`api/rest/server.go`).

**Signed message construction** (`auth.go:156-180`):

```
canonical = METHOD + " " + PATH[?QUERY] + "\n" + BODY
message   = SHA-256(canonical) + bigEndian(timestamp_int64) + nonce
```

Always include a fresh 8-byte `X-Nonce` on current clients. The generic
authentication middleware temporarily accepts the historical nonce-less
signature shape for compatibility, but exact message, acknowledgement,
receipt, and delegated-governance actions reject it. Do not build new clients
against the legacy form.

**Constraints:**
- Timestamp must be within ±5 minutes of server time (`auth.go:79`).
- Duplicate `(agentID, signature)` pairs within the 5-minute window are rejected (replay cache, `auth.go:27-53`).
- Body is capped at 1 MB before reading for signature verification (`auth.go:143`).
- `X-Agent-ID` is the hex-encoded Ed25519 **public key** (32 bytes = 64 hex chars); it IS the agent identity on-chain.

**Post-app-v17 consensus binding.** The REST process is not the trust boundary. Once app-v17 is active, a transaction whose outer node key differs from `X-Agent-ID` carries the exact `canonical` bytes above in the optional `ParsedTx.AgentRequest` wire tail. `FinalizeBlock` re-hashes those bytes to `AgentBodyHash`, re-verifies the Ed25519 proof, rejects proofs more than five minutes older than deterministic block time, and rebuilds the expected type-specific payload from the signed method, path, and JSON. Historical non-governance proofs intentionally remain valid when ahead of block time because SAGE mints no idle heartbeat blocks and the first block after a long idle period can lag the already wall-clock-validated REST request. App-v20 governance is narrower: every governance envelope containing any agent-proof material, including one whose embedded signer equals the outer validator, must carry the complete request and 8-byte nonce and must fall within **±5 minutes** of deterministic block time. For memory submissions, content/type/domain/confidence/classification/parent/task status stay action-bound while the embedding hash is node-derived and outer-signature-bound: v11.7.4 made the active node authoritative for vector generation after request authentication. App-v23 adds one narrow deterministic exception: a task request may omit `domain_tag`, in which case both REST and consensus independently resolve the exact currently committed ordinary-agent home domain; an explicit domain remains byte-for-byte action-bound and is never remapped. App-v27 adds one more version-gated canonicalization: an omitted new-task `task_status` is interpreted as `planned` by both REST transaction construction and consensus proof verification. Before app-v27, omission remains invalid. A mismatch is rejected with code 109 before the action handler runs. A successful validation atomically claims an AppHash-folded proof fingerprint until its freshness window closes, so the same agent authorization cannot be wrapped in a second node transaction with a fresh outer nonce. Ordinary same-key non-governance transactions and **truly proofless** direct governance/upgrade-auto-voter transactions need no HTTP envelope: the outer signature binds the payload and app-v9's monotonic nonce prevents same-chain replay (`internal/abci/agent_proof.go`, `internal/store/badger.go`).

The optional tail is emitted only after the app-v17 activation block commits. Before activation it is absent, preserving the exact bytes older validators re-encode and every historical block's replay behavior (`internal/tx/codec.go`, `api/rest/server.go`).

**Errors** use RFC 7807 `application/problem+json` with `type`, `title`, `status`, `detail` fields.

---

## 1. Memory

### `POST /v1/memory/message-citation`

Sign `{"message_id":"pipe-…","part":"reply"}` separately from the memory.
SQLite returns `201` with `citation_id` and `expires_in_seconds: 3600`.
Use an active ordinary agent. Either direct local participant may cite the
`request`; only its sender can cite a completed `reply`. Provider broadcasts,
federated messages and unavailable parts are refused. Unsupported stores
return `501` (see `api/rest/message_citation.go`, `handleMessageCitation`).

Only the opaque reference enters the signed filing. The node checks the
retained part and its digest again at submission and operator inspection.
Deleting history severs the link. A local citation is neither a consensus
attestation nor a substitute for evidence uploaded to the gate.

### `POST /v1/memory/evidence`

Upload source text for the optional memory gate before submitting a non-task
memory. Requires Ed25519 authentication and, after app-v23, an active ordinary
agent. SQLite implements this node-local route; an unsupported store returns
`501` (`api/rest/memory_evidence.go`, `handleUploadEvidence`).

```json
{"evidence": "Datasheet: rated power 40 kW."}
```

The text must be nonempty and at most 32 KiB (UTF-8 bytes). A `201` response
contains `{"evidence_id":"<random id>","expires_in_seconds":3600}`. Include
that ID as `evidence_id` in the same agent's signed memory submission. Unknown,
expired, already-claimed or another agent's IDs return `400`; evidence is never
silently dropped. At most 64 unclaimed uploads per agent are retained; excess
uploads return `429` (`internal/store/sqlite_gate.go`, `CreateMemoryEvidence`,
`ClaimMemoryEvidence`).

Unclaimed uploads expire after one hour. Claimed text stays while its memory
is proposed and is pruned after a final memory decision. If no memory appears
within 24 hours of claiming it, the text expires but an expired marker remains:
a late memory is held for review rather than judged without its evidence.
Uploading evidence broadcasts nothing; only its random ID, never its source
text, enters the signed submission. See [the memory-gate guide](write-gate.md).

### `POST /v1/memory/submit`

Submit a memory for BFT consensus. Blocks until `broadcast_tx_commit` returns (FinalizeBlock completes). Default timeout 60 s; override via `SAGE_TX_COMMIT_TIMEOUT_MS`.

**Request body** (`memory_handler.go:30-46`):

| Field | Type | Required | Notes |
|---|---|---|---|
| `content` | string | yes | Natural-language memory text |
| `memory_type` | string | yes | One of: `fact`, `observation`, `inference`, `task` |
| `domain_tag` | string | yes* | Exact domain label; agent must have write access. *App-v23 task submissions by an active ordinary agent may omit it to use the currently committed owned home domain. Other memory types and pre-v23 requests still require it. Explicit values are never remapped.* |
| `confidence_score` | float64 | yes | 0.0–1.0 inclusive |
| `classification` | int | no | 0–4; see table below. **Omitting sends 0 (PUBLIC)** |
| `embedding` | []float32 | no | Compatibility field. The node regenerates the vector from `content` with its currently selected provider so stale/foreign vector spaces cannot mix. |
| `knowledge_triples` | []KnowledgeTriple | no | `{subject, predicate, object}` triples |
| `parent_hash` | string | no | SHA-256 hex of parent memory for lineage |
| `derived_from` | array<DerivedFromParent> | no | App-v30 authenticated lineage, 1–16 refs. Each ref carries `source_chain_id`, `memory_id`, and lowercase SHA-256 `content_hash`. The node canonicalizes order, requires the local chain, and verifies the parent is committed/challenged, within caller clearance/read authority, and has the exact hash. A pre-v30 node rejects the field with `https://sage.dev/errors/app-v30-required`. |
| `task_status` | string | **app-v27: no; earlier: yes for `task`** | A new task may send `planned` explicitly. After app-v27, omission is canonicalized to `planned` by REST transaction construction and consensus proof verification. Before app-v27, omission is rejected with `400 Missing task status`, preserving the historical signed-body and replay contract. Agents start or finish an assigned task through the task-status route after creation. |
| `linked_memories` | []string | no | Related memory IDs for legacy/non-idempotent submission paths. App-v23 task creation rejects this field because links are not part of the canonical task transaction; create links separately after the task is confirmed. |
| `tags` | []string | no | Up to 32 labels of 128 UTF-8 bytes each. Above app-v20 they are sorted/deduplicated into the signed tx; scoped-domain tags are also AppHash-covered and projection-recoverable. Ordinary-domain tags remain node-local. OR-filter on query/search. |
| `provider` | string | no | Stored off-chain only; not on-chain |
| `message_citation_id` | string | no | Single-use reference returned to this agent by `POST /v1/memory/message-citation`. Non-task memories only. |
| `evidence_id` | string | no | Random ID from `POST /v1/memory/evidence`, claimed once by the same signed agent. Not accepted for tasks. Only the ID enters the signed submission; source text stays node-local. |
| `idempotency_key` | string | no | App-v23 tasks only; 1–128 visible ASCII bytes without spaces. If omitted, REST derives the same permanent semantic key as MCP from the exact signed agent ID, resolved domain, and task content. Repeating that semantic task returns the original receipt at its current status. Supply a fresh explicit key only to intentionally create another occurrence with identical content/domain. |

**Classification values** (`internal/tx/types.go:84-90`):

| Value | Name | Meaning |
|---|---|---|
| 0 | PUBLIC | Readable by any federated org |
| 1 | INTERNAL | Own org only (default clearance gate) |
| 2 | CONFIDENTIAL | Own org + explicit cross-org grants |
| 3 | SECRET | Own org, specific dept, explicit grant |
| 4 | TOPSECRET | Named agents only, dual-approval |

> **Critical:** An **omitted** `classification` field is deserialized as `0` (PUBLIC) by Go's JSON decoder and is stored as PUBLIC on-chain. This is the intended behavior since v6.8.6 — the prior code silently bumped `0→INTERNAL` at submission time, causing every cross-agent read of a PUBLIC memory to be blocked by the classification gate. (`internal/abci/app.go:960-969`). The codec still defaults old txs without a classification byte to INTERNAL for backward compatibility (`internal/tx/codec.go`), but new submissions from this REST endpoint are stored as-sent.

**Success responses:**

| HTTP | Meaning |
|---|---|
| `201 Created` | A new transaction committed and, for an app-v23 task, the exact assignee projection was confirmed. |
| `200 OK` | The task's permanent idempotency key already had a committed receipt. The response returns the original `memory_id`, `tx_hash`, and height plus the task's current status, including `done` or `dropped`; no new task was created. |
| `202 Accepted` | The transaction committed, but the exact local task projection could not be confirmed. This is not permission to resubmit: reconcile the returned `memory_id`. |

```json
{
  "memory_id": "<uuid>",
  "tx_hash": "<hex>",
  "status": "proposed",
  "task_status": "planned",
  "committed": true,
  "committed_height": 123,
  "projection_confirmed": true,
  "idempotency_key": "mcp-<sha256>",
  "embedding_provider": "ollama"
}
```

`committed:true` means `broadcast_tx_commit` returned successfully and the
transaction is on-chain. It does **not** by itself prove that every serving
projection is readable. `status:"proposed"` is the memory's governed lifecycle
state, not an indication that the transaction is still pending.

A confirmed replay adds `"idempotent_replay":true` and
`"projection_confirmed":true`. A committed-but-unconfirmed task response is:

```json
{
  "memory_id": "<exact committed uuid>",
  "tx_hash": "<exact committed tx hash>",
  "status": "committed_unconfirmed",
  "task_status": "planned",
  "committed": true,
  "committed_height": 123,
  "projection_confirmed": false,
  "retryable": false,
  "message": "The transaction committed, but the exact task projection could not be confirmed. Reconcile this memory_id; do not resubmit the task.",
  "idempotency_key": "mcp-<sha256>"
}
```

The node performs bounded exact-assignee projection confirmation before it
chooses `201`, `200`, or `202`. An idempotent replay whose projection is still
unconfirmed also returns `202` and adds `"idempotent_replay":true`.

For app-v30 tasks, the receipt also binds the canonical nonempty `derived_from`
set. Reusing the same key with a different valid lineage payload or omitted
lineage returns `409` before replaying the receipt. Invalid or non-local
references are rejected by normal validation before receipt matching. Request
order is canonicalized. Tasks without lineage keep the existing digest and receipts
unchanged (`PayloadDigest` in `internal/taskidempotency/task.go`; replay callers
in `api/rest/appv23_task_idempotency.go` and
`internal/abci/appv23_task_idempotency.go`).

**Ambiguous outcome — `202 Accepted` with `"status":"indeterminate"`:**

A caller can outlive the node's own wait for block inclusion. When that happens
the transaction **is on the wire and may still commit** — the node is already
reconciling it through the signer nonce fence — and the endpoint now says exactly
that instead of returning a failure:

```json
{
  "status": "indeterminate",
  "tx_hash": "<hex of the exact transaction that was broadcast>",
  "nonce": 1789468101758619000,
  "committed": false,
  "retryable": false,
  "message": "The transaction reached the network, but this node could not observe its fate before the broadcast wait expired. It may still commit, and this node's nonce fence is already reconciling it. Do not resubmit: look the transaction up by tx_hash and re-read the target state before deciding anything."
}
```

`retryable:false` is the load-bearing field. Resubmitting is not a retry: it
signs a **new** transaction, so a client that retries on a failure status can
apply the same change twice. Poll the target state, or the transaction by hash,
instead. Before this contract existed the same condition arrived as an opaque
`500 Broadcast error`, indistinguishable from a genuine internal fault — and the
observed result in the field was a caller re-signing a write that had already
committed.

Terminology, because it decides what a client may assume: **definitive** means
the node knows the transaction's fate. A CheckTx or FinalizeBlock rejection is
definitive and keeps its own status (`400`, `403`, `404`, `409`) — it is never
reported as indeterminate. So is `429 Mempool full`, which stays a 429 with
`Retry-After` even though the transaction was never admitted. Indeterminate
means only one thing: sent, fate unknown.

Operators can usually avoid the ambiguous window entirely, because it opens when
the node's own wait expires before the block lands. `timeout_broadcast_tx_commit`
in the node's `config.toml` must stay **below** `SAGE_TX_COMMIT_TIMEOUT_MS`
(60 s default) so the node always answers first; `deploy/init-testnet.sh` sets it
to 45 s for generated testnets.

The key is permanently scoped to the effective policy principal. Its canonical
binding covers that principal, exact assignee, stable memory ID, content hash,
task type, exact resolved domain, confidence bits, content, parent hash,
classification, initial `planned` status, and normalized tags. The node-owned
embedding hash is deliberately excluded. Reusing a key with a different
canonical payload is a stable `409`; keyed task creation rejects
`knowledge_triples` and `linked_memories`, so links must be submitted after
creation.

If the provider is unavailable, the Ollama client is at capacity, or the
optional Ollama embedding exceeds `SAGE_EMBEDDING_SUBMIT_TIMEOUT` (default 5 seconds),
the node submits the memory without a vector. It still discards any vector
supplied by the caller. A committed response with `"embedding_queued": true`
means the memory is eligible for later indexing. Semantic search may miss it
until repair runs with a healthy provider and unlocked vault. On `amid`,
automatic repair can be disabled. The embedding timeout does not bound the
separate signing and consensus waits (`internal/embedding/http_config.go`, `EmbedForWrite`;
`api/rest/memory_handler.go`, `handleSubmitMemory`).

Top-level body fields this route does not know are dropped, as before, but the
response now names them in `"ignored_fields"` (sorted, at most 16 names) and the
node logs a warning. The memory is still stored; nothing in those fields took
effect. For example, `replaces_memory_id` is not a submit field: a correction
is a submit followed by `POST /v1/memory/{id}/challenge` on the old memory once
the replacement is committed, which is what `sage_remember` does.

**Auth:** Ed25519 required. Agent must have write access to `domain_tag` if per-domain access control is configured (`memory_handler.go:425-428`). Observer-role agents are rejected.

**Effective write denial:** A recognized preflight or consensus denial returns
HTTP 403 with RFC 7807 type
`https://sage.dev/errors/domain-write-denied` and the extensions
`reason_code`, `remedy`, and `retryable:false`. `detail` is deliberately generic;
neither it nor the extensions disclose the agent ID, requested domain, owner ID,
raw capability mask, or raw consensus log. `retryable:false` means “do not
automatically repeat this request”; the named operator action may make a later,
new request valid.

| `reason_code` | Effective cause | Exact `remedy` |
|---|---|---|
| `missing_write_grant` | No effective level-2 write grant | Submit to a domain this agent owns. If shared management is intended, a local Root/Admin can place the principals in an Access Group and explicitly select Read + write or Read + write + modify. CEREBRUM has no direct level-2 grant editor. |
| `foreign_write_restricted` | The effective named profile includes the deny-foreign-write restriction (app-v22 bit 8) | Assign a write-compatible named profile that permits foreign-domain writes, or submit to a domain this agent owns. |
| `shared_write_restricted` | The effective named profile includes the deny-shared-write restriction (app-v22 bit 2) | Submit to the agent's owned non-shared home domain, or assign a named profile that permits shared-domain writes. |
| `domain_claim_restricted` | The effective named profile includes the deny-domain-claim restriction (app-v22 bit 4) | Submit to a domain this agent already owns, or ask a local administrator to assign or reassign a non-shared domain; this profile cannot claim an unowned domain. |
| `principal_pending_review` | Enrollment has not been approved | Approve the agent's enrollment and assign its role and named profile before submitting. |
| `no_owned_home_domain` | Enrollment has no owned non-shared home domain | Complete enrollment by assigning an owned non-shared home domain, then submit there. |
| `manager_scope_denied` | A manager write is outside its local authority scope | Use an owned domain, or ask a local Root/Admin to add the exact local relationship to an Access Group with an explicit write-capable authority tier. |

The classifier is intentionally narrow. A non-zero capability mask does not by
itself invalidate a grant: only the matching effective restriction produces its
reason code. Unknown structured codes and generic `access denied` or
`not registered` responses remain opaque and untyped. A client recognizes a
canonical denial only when the problem type and one of these seven codes match,
the HTTP and problem status are both 403, and `retryable:false` is explicitly
present. MCP derives the remedy from its local canonical table rather than
trusting response text; only that complete contract suppresses re-registration
and retry (`internal/authzdenial/write_denial.go`, `memory_handler.go`,
`internal/mcp/server.go`).

Other task-specific failures are also stable:

- `409 https://sage.dev/errors/app-v23-required` when an explicit task key is
  sent before app-v23;
- `409` when the same key is already bound to a different canonical payload;
- `503 https://sage.dev/errors/task-assignment-bridge-unavailable` before any
  transaction is submitted when the node cannot durably stage the assignee; and
- `503` without retry broadcast when the authoritative idempotency receipt
  cannot be read.

**curl example:**

```bash
# Compute timestamp and sign with your Ed25519 key (see SDK for helpers)
BODY='{"content":"Go 1.22 dropped support for GOPATH mode","memory_type":"fact","domain_tag":"go-debugging","confidence_score":0.95}'
TS=$(date +%s)
NONCE=$(openssl rand -hex 8)
# signature = ed25519_sign(SHA256("POST /v1/memory/submit\n" + BODY) + bigEndian(TS) + hex_decode(NONCE))
curl -X POST http://localhost:8080/v1/memory/submit \
  -H "Content-Type: application/json" \
  -H "X-Agent-ID: <64-hex-pubkey>" \
  -H "X-Signature: <hex-sig>" \
  -H "X-Timestamp: $TS" \
  -H "X-Nonce: $NONCE" \
  -d "$BODY"
```

---

### `POST /v1/memory/query`

Vector similarity search. Requires a precomputed embedding.

**Request body** (`memory_handler.go:56-73`):

| Field | Type | Required | Notes |
|---|---|---|---|
| `embedding` | []float32 | yes | Query vector; must match stored embedding dimension |
| `domain_tag` | string | no | Filter to domain |
| `provider` | string | no | Provider filter |
| `min_confidence` | float64 | no | Minimum **decayed** confidence threshold — enforced against the same decayed value returned in `confidence_score`, not the stored value (see note below) |
| `status_filter` | string | no | `proposed`, `validated`, `committed`, `challenged`, `deprecated` |
| `top_k` | int | no | Max results; default 10 |
| `cursor` | string | no | Opaque pagination cursor from previous response |
| `tags` | []string | no | OR-filter by tag on both SQLite and Postgres |
| `not_tags` | []string | no | Exclude any memory carrying ANY listed tag (SQLite and Postgres). Applied together with `tags`, so `tags:["a"]`, `not_tags:["b"]` means "a and not b". Same limits as `tags`; sorted and de-duplicated. Local recall only: combined with `federated` or `federate_chains` it is refused with 400, never silently dropped. |

**Response** (HTTP 200):

```json
{
  "results": [
    {
      "memory_id": "<uuid>",
      "submitting_agent": "<hex-pubkey>",
      "content": "...",
      "content_hash": "<hex>",
      "memory_type": "fact",
      "domain_tag": "go-debugging",
      "confidence_score": 0.91,
      "initial_confidence": 0.95,
      "corroboration_count": 2,
      "challenge_count": 1,
      "evidence_counts_available": true,
      "classification": 0,
      "status": "committed",
      "parent_hash": "",
      "created_at": "2026-05-27T09:00:00Z",
      "committed_at": "2026-05-27T09:00:01Z"
    }
  ],
  "total_count": 1,
  "next_cursor": "",
  "filtered": {
    "by": ["rbac_submitting_agents"]
  }
}
```

`confidence_score` in the response is the **decayed** value (time decay + corroboration boost applied server-side), not the raw submitted value. `initial_confidence` is the **stored** (undecayed) value — the on-chain confidence set at submission (corroboration never rewrites it) — so a client can see the authoritative floor alongside the decayed score without re-deriving it. It is present for local memories and omitted for federated results (where only the serving peer's already-decayed value is available).

`index_status` is present on an **EMPTY, domain-scoped semantic recall**. `"complete"` and `"incomplete"` are restricted to the exact unnarrowed local `status_filter: "committed"` contract: no provider, tags, not_tags, minimum confidence, cursor, text arm, or federation request. `"complete"` means every committed/challenged row in that local domain is reachable in the active vector space, so the empty result is genuine local absence. `"incomplete"` means a committed/challenged row has no vector or belongs to a foreign vector space; empty is **not** proof of absence (re-embed the domain, or query the matching space). `"unavailable"` is still emitted for other empty domain-scoped semantic recalls and makes no completeness claim—for example when the query is narrowed or federated, the caller is not proven to see every record, the complete canonical SQL-to-ledger projection audit is not exact, there is no exact active vector space, or the live domain exceeds the bounded scan. The enum is never a count or list and is absent whenever any result is returned. Search/hybrid endpoints normally omit it; the taint-coverage exception below can emit `"unavailable"` on any empty recall.

If an authorized candidate reaches the bounded taint ancestor-walk limit,
query/search/hybrid withhold that candidate, return other readable results, and
include `taint_coverage: {"complete": false, "truncated": true,
"reason": "ancestor_walk_budget"}`. This signal persists across candidate
filters and final authorization checks. An empty response with this metadata
has `index_status: "unavailable"`; it does not prove absence. Denied candidates
do not create taint-coverage metadata. Malformed taint state, policy errors,
and storage failures still fail the request. See `evaluateAppV23RecordDisclosureScoped`
in `api/rest/appv23_record_disclosure.go` and `applyRecallCoverage` in
`api/rest/appv23_taint_coverage.go`.

`corroboration_count` is the number of **distinct corroborating agent IDs** and
feeds the confidence boost. `challenge_count` is the number of **distinct
challenger IDs** in the off-chain lifetime audit projection. The latter is
evidence history, not an open-vote count. `evidence_counts_available` is `true`
only when both count queries succeeded and no durable recovery/repair-incomplete
marker was detected. It is not a cryptographic attestation against arbitrary
out-of-band partial SQL audit-table corruption. When `false`, both numeric
fields may still contain canonical lower bounds reconstructed during pristine
state sync or repair; in particular, zero is not proof that no historical
evidence existed. While an app-v21 weighted round is open, `challenge_round`,
`current_challenger_count`, and
`required_challengers` expose its authoritative consensus progress. Those three
fields are absent for closed rounds and legacy app-v17 challenges.

`disputed` (`memory_handler.go`, `json:"disputed,omitempty"`) is present and `true` only for an app-v17 or app-v21 **challenged** memory that is still live and recallable while under dispute (set on all three recall paths: query, search, and hybrid). Because it is `omitempty`, its absence means "not disputed," which is why the committed example above omits it. When it is set, `confidence_score` already carries an extra query-time **disputed haircut** (the shared `store.DisputedConfidenceHaircut`, currently a `0.8` multiplier) layered on top of decay and corroboration. The store applies the same multiplier while enforcing `min_confidence`, so a returned result still satisfies the advertised floor after serialization. The haircut is presentation-only: it leaves the on-chain `status` (`challenged`) and the stored confidence untouched. Under legacy/app-v17 rules a personal one-holder domain resolves immediately, but post-app-v21 that same domain emits `disputed` whenever `k>0`; only `k=0` remains immediate. A challenged memory's on-chain `status` is `challenged`, already listed among the queryable `status_filter` values above.

`min_confidence` is enforced against the **decayed** `confidence_score`, not the stored column. The store applies it before the top-K trim, so: a result returned by a `min_confidence=X` query always satisfies `confidence_score >= X` (including federated results, which are re-checked against the floor on the requesting side); a corroboration-boosted memory whose stored value is below `X` but whose decayed value clears it is still returned; and `top_k` is filled with qualifying records rather than truncated. SQLite semantic recall scans every candidate. Before app-v23, SQLite FTS/hybrid and Postgres semantic recall use the bounded top `decayFilterScanCap` (1000) rank/distance candidates, so an otherwise qualifying record beyond that legacy pool may not surface. Once app-v23 is active, the authorization-aware ranked page walk evaluates the decay floor on each page too and continues until the visible `top_k` is filled or the stream is exhausted. Open tasks are exempt from decay, so an open task is judged by its stored confidence. (Prior to v11.2.0 the floor compared the stored column, which both leaked aged memories below the floor and dropped boosted ones above it.)

Once app-v23 is active, live record disclosure is also applied **before**
`top_k` is consumed. SQLite semantic recall filters its complete ranked
candidate set; SQLite text recall and Postgres semantic recall walk stable,
bounded ranked pages until they fill the requested authorized result count or
exhaust the stream. Query, search, and hybrid then repeat the disclosure check
immediately before serialization. Revoked or above-clearance rows therefore do
not starve later readable results, and no denied-row count is returned.

Before app-v23, `filtered` may include legacy `hidden_count`,
`total_before_filter`, or `visible` counts. App-v23 never returns denied or raw
inventory counts. Its optional `filtered.by` and
`X-SAGE-Filter-Applied` header identify an authorization path that was applied;
they are not proof that any particular row was hidden.

Under app-v23 every record must pass the intersection of active enrollment, any
immutable legacy visibility envelope, current domain/group/grant scope, and
classification clearance. Domain access no longer disables a separate
agent-isolation check, and neither authorship nor task assignment is a read
bypass.

**curl example:**

```bash
BODY='{"embedding":[...768 floats...],"domain_tag":"go-debugging","top_k":5}'
curl -X POST http://localhost:8080/v1/memory/query \
  -H "Content-Type: application/json" \
  -H "X-Agent-ID: <pubkey>" \
  -H "X-Signature: <sig>" \
  -H "X-Timestamp: $TS" \
  -d "$BODY"
```

---

### `POST /v1/memory/search`

Full-text search (FTS5/BM25). Same access control as `/v1/memory/query`.

**Request body** (`memory_handler.go:976-987`):

| Field | Type | Required | Notes |
|---|---|---|---|
| `query` | string | yes | Text search query |
| `domain_tag` | string | no | Domain filter |
| `provider` | string | no | Provider filter |
| `min_confidence` | float64 | no | |
| `status_filter` | string | no | |
| `top_k` | int | no | |
| `tags` | []string | no | OR-filter; SQLite only |
| `not_tags` | []string | no | Exclude any memory carrying ANY listed tag; see `/v1/memory/query` |

**Response:** Same shape as `/v1/memory/query`. Not available when vault (content encryption) is active — `GET /v1/embed/info` reports `semantic: true` in that case; use `/v1/memory/query` instead.

---

### `POST /v1/memory/hybrid`

Fused FTS5 + vector search via Reciprocal Rank Fusion. Requires at least one of
`query` or `embedding`. Supports query expansions for multi-variant recall.

**Request body** (`memory_handler.go:2612-2637`):

| Field | Type | Required | Notes |
|---|---|---|---|
| `query` | string | no* | Text query (* at least one of query/embedding required) |
| `embedding` | []float32 | no* | Vector for similarity arm |
| `expansions` | []HybridExpansion | no | At most 8 paraphrase variants; each has `query` + `embedding` |
| `domain_tag` | string | no | |
| `provider` | string | no | |
| `min_confidence` | float64 | no | |
| `status_filter` | string | no | |
| `top_k` | int | no | Applied after RRF fusion across variants |
| `tags` | []string | no | |
| `not_tags` | []string | no | Exclude any memory carrying ANY listed tag, in every arm and expansion; see `/v1/memory/query` |

**Response:** Same shape as `/v1/memory/query`.

The `expansions` array may contain at most eight entries. The limit is checked
against the submitted array length before blank expansion entries are skipped;
nine entries therefore return HTTP `422` even if one entry is empty.

Under app-v23 a hybrid request has one shared budget of 8,192 raw live-
authorization checks across the primary query, every expansion variant, and
every text/vector store leaf behind those variants. The budget is not reset per
variant or per leaf, so adding paraphrases cannot multiply the authorization
scan allowance. Exhaustion returns HTTP `422` (`Hybrid query too broad`); reduce
the expansion count or narrow domain/provider/tag/status filters.

Governed hybrid execution fails closed. If any variant or store leaf cannot
complete its live authorization decision, or if a decayed-confidence floor
cannot be evaluated, the entire request returns the applicable error rather
than HTTP `200` with a partial RRF result assembled from only the successful
leaves.
Unavailable app-v23 classification state returns HTTP `503`; an untyped
internal leaf failure returns HTTP `500`. Only an ungoverned pre-app-v23 request
without a decay floor may skip a failed expansion as best-effort enrichment.

---

### `GET /v1/memory/{memory_id}`

Fetch a single memory with votes and corroborations.

**Response** (HTTP 200):

```json
{
  "memory_id": "<uuid>",
  "submitting_agent": "<hex>",
  "content": "...",
  "content_hash": "<hex>",
  "memory_type": "fact",
  "domain_tag": "...",
  "confidence_score": 0.91,
  "classification": 0,
  "status": "committed",
  "created_at": "...",
  "committed_at": "...",
  "votes": [...],
  "corroborations": [...],
  "corroboration_count": 2,
  "challenge_count": 1,
  "evidence_counts_available": true,
  "linked_memories": [...]
}
```

Under app-v23 the same live record-disclosure intersection used by recall and
list applies to direct lookup. Authorship is immutable provenance, not current
read authority: even the submitting agent receives `403` after its live domain,
group, grant, enrollment, or clearance authority is revoked.

For a valid canonical record, a policy-denied reader receives `403` before
any taint disclosure. After live read authorization succeeds, taint denials use
HTTP `451` with `Content-Type: application/problem+json`:

| Problem `type` | Meaning |
|---|---|
| `https://sage.dev/errors/memory-tainted` | An active governance decision withholds the memory. |
| `https://sage.dev/errors/memory-taint-pending` | Governance taint coverage for the memory is pending. |

These responses contain only the fixed `type`, `title`, `status`, and `detail`
fields, with no memory content or record metadata. Malformed canonical state,
canonical-disclosure backend failures, and ancestor-traversal uncertainty remain
`503`; uncertainty is not a pending-taint `451`. A malformed canonical envelope
can fail before policy evaluation.

Sources: `appV30TaintProjectionProblem` (`api/rest/appv30_taint_problem.go:19`),
`handleGetMemory` (`api/rest/memory_handler.go:3704`), and
`ClassifyMemoryProjectionForRead` (`internal/store/memory_disclosure.go:148`).

---

### `GET /v1/memory/list`

Paginated memory list with RBAC agent isolation. Read from off-chain store.

**Query parameters:**

| Param | Type | Default | Notes |
|---|---|---|---|
| `limit` | int | 50 | Max 200 |
| `offset` | int | 0 | App-v23 max 7,900 |
| `domain` | string | | Filter by domain |
| `tag` | string | | Filter by single tag |
| `provider` | string | | |
| `status` | string | | |
| `sort` | string | | Store-defined sort field |
| `agent` | string | | Filter by submitting agent ID |

**Response:** `{"memories": [...], "total": N, "limit": N, "offset": N, "has_more": true, "total_exact": false, "filtered": {...}}`

Under app-v23 the response also includes `has_more` and `total_exact`.
Authorization is applied while walking bounded store pages, before the visible
`offset`/`limit`. When `has_more` is `true`, `total` is the privacy-safe visible
lower bound discovered so far (normally `offset + limit + 1`) and
`total_exact` is `false`; it never exposes the underlying raw or denied count.
When the authorized stream is exhausted and no taint uncertainty was encountered,
`total_exact` is `true` and `total` is the exact visible total. This avoids both
revoked-prefix starvation and a full-inventory scan for the first page on mature
nodes.

If an authorized row reaches the taint ancestor-walk limit, the response
withholds that row and adds the same content-free `taint_coverage` object as
recall. `total_exact` remains `false`, including at exhaustion; `total` is a
visible lower bound, and `has_more` describes additional known readable rows.
The metadata contains no withheld IDs, domains, counts, decisions, or paths.
Exact-only reads and batch surfaces without a partial-result contract retain
their error behavior. See `listAppV23VisibleMemoriesScoped` in
`api/rest/memory_handler.go`.

One app-v23 request examines at most 8,192 raw authorization candidates. An
offset above 7,900, or a sparse result that cannot fill the requested visible
page within that budget, returns HTTP `422` (`Offset too large` or
`Query too broad`). Narrow the domain/provider/tag/status/agent filters or page
sequentially; repeating the same broad request does not increase the budget.

The same 8,192-candidate ceiling applies wherever app-v23 must walk raw records
before producing an authorization-filtered answer: ranked query/search/hybrid,
validator pending-memory, assigned-task, and timeline candidate scans. These
routes return HTTP `422` with an endpoint-specific `... query too broad`
problem and advice to narrow the available filters. Denied/raw inventory counts
are never returned with that failure.

---

### `GET /v1/memory/timeline`

Memory creation counts grouped by time bucket.

**Query parameters:**

| Param | Type | Default | Notes |
|---|---|---|---|
| `domain` | string | | Filter |
| `bucket` | string | `hour` | Time bucket size |
| `from` | RFC3339 | now-24h | App-v23 requires valid RFC3339 |
| `to` | RFC3339 | now | App-v23 requires valid RFC3339 |

**Response:** `{"buckets": [...], "total": N}` where `total` is the sum of the
currently visible bucket counts.

Before app-v23 the historical no-domain aggregate is global. Under app-v23
aggregate existence and timing are governed metadata: the handler walks stable,
bounded memory pages across the exact requested range, applies the central live
record-disclosure decision to every row, and counts only records currently
visible to the caller. A concrete `domain` still requires current domain read
authority. Corrupt or unavailable authorization state returns `503` rather than
falling back to global counts. App-v23 limits one request to 31 days and 8,192
raw candidates; a wider or excessively dense request returns `422` and must be
narrowed by time or domain. Bucket strings preserve the selected backend's
pre-v23 representation (SQLite date/week/month strings; PostgreSQL UTC
`date_trunc` RFC3339 strings).

---

### `GET /v1/memory/tasks`

Open task memories (type=`task`, status != `done`/`dropped`).

**Query parameters:** `domain`, `provider`

**Response:** `{"tasks": [{memory_id, content, domain_tag, task_status, assignee, task_picked_up_by, task_picked_up_at, confidence_score, created_at}], "total": N, "returned": N, "scan_capped": false}`.
For a signed agent this is an assigned-only feed: `assignee` is the exact
authenticated agent ID, and unassigned or differently assigned tasks are not
returned. Assignment is necessary but not sufficient: each row must also pass
the caller's current domain/group/grant and classification authority. `total`
and `returned` are the visible number returned, never an underlying or denied
task count. `scan_capped: true` means this response stopped at the node's scan
bound, so the caller must narrow by domain or provider instead of treating the
list as the whole board.

Under app-v23, the built-in stores page the exact-assignee feed and apply live
record disclosure before the 500-visible-task response ceiling. A revoked or
above-clearance prefix therefore cannot make a later readable assigned task
disappear. The order is `created_at DESC` with a `memory_id` tiebreaker, so an
offset-based caller can page the feed without skipping or repeating a task whose
timestamp ties with another. Pre-app-v23 callers retain the historical
one-query behavior.
Current-generation Admins may use this ordinary-agent surface only from
localhost. Root and historical Root credentials are never task assignees;
remote or stale Admin credentials are denied. A Manager's group Modify
authority does not permit it to start or finish a teammate's task.

MCP `sage_task` and `sage_backlog` use this scoped agent feed, never the local
human `/v1/dashboard/tasks` board. When a new task omits `domain`, the MCP client
reads the caller's app-v23 `home_domain` from `/v1/agent/me`; an explicit domain
is submitted exactly as written and a foreign/unowned denial is returned
unchanged. REST itself derives a permanent semantic task key when the caller
omits one and confirms the exact assignee projection before returning `201`; a
committed-but-unconfirmed projection returns `202` with
`projection_confirmed:false` and must be reconciled, not resubmitted. MCP adds
an immediate exact-assignee backlog readback before reporting a fresh task as
created.

---

### `POST /v1/memory/{memory_id}/vote`

Ask this node's local validator to cast its one vote on a proposed memory. This
is a deliberate operator override, not an agent-voting endpoint: pre-app-v23
only the configured governance operator may call it, and app-v23 accepts only
the current CEREBRUM Root or a current local Admin from localhost. Member,
Manager, stale-Admin, retired-Root, and remote callers receive `403` before the
memory ID is looked up. A node without its live validator signing key returns
`503`.

The consensus transaction contains only the validator identity. The
authorizing operator does not acquire separate voting power, and repeated calls
through one node occupy that validator's same vote slot.

**Request body:**

| Field | Type | Required | Notes |
|---|---|---|---|
| `decision` | string | yes | `accept`, `reject`, or `abstain` |
| `rationale` | string | no | Human-readable justification |

**Response** (HTTP 200): `{"message": "Vote recorded successfully.", "tx_hash": "<hex>"}`

Prefer the node's auto-voter for normal operation; use this route only for an
intentional local override.

---

### `POST /v1/memory/{memory_id}/challenge`

Challenge an existing memory. Broadcasts `TxTypeMemoryChallenge`.

**Request body:**

| Field | Type | Required |
|---|---|---|
| `reason` | string | yes |
| `evidence` | string | no |

**Response** (HTTP 200): `{"message": "Challenge submitted successfully.", "tx_hash": "<hex>", "status": "challenged|deprecated"}`

`status` reports the durable result after `broadcast_tx_commit`: `deprecated`
for a decisive one-strike challenge (or a threshold-reaching confirmation), and
`challenged` when app-v17 parks a first multi-holder challenge or app-v21 still
requires additional corroboration-weighted challengers.

After app-v27, the immutable author of a record in `general`, `self`, `meta`, or
`sage-*` may challenge that exact record without separately holding level-3
Modify. Governance-promoted shared domains are excluded, and pending/inactive
enrollment, profile/capability restrictions, and classification/clearance
failures remain hard denials. For an app-v21 weighted round, an eligible author
is included in the electorate frozen when the round opens.

**Error responses** (deprecation gate; `vote_handler.go:241`, `memory_handler.go:1675-1684`):

| Status | Meaning |
|---|---|
| 403 Forbidden | Authenticated but not authorized to deprecate — `not authorized to deprecate this memory (need domain ownership or a level-3 modify grant)`. Also the status for a **pre-app-v16** legacy no-recorded-domain reject (it is an authorization failure there; app-v16 promotes the legacy case to the actionable 409 below). |
| 404 Not Found | (app-v16) No on-chain memory record for that id — `unknown memory: no on-chain record for that memory id`. |
| 409 Conflict | (app-v16) The target is a legacy memory with an on-chain record but no recorded domain (committed before app-v8.4) — `memory has no recorded domain (legacy pre-app-v8.4 record); deprecation is blocked until its domain is repaired via an OpMemoryDomainRepair governance proposal (app-v16)`. Deprecation stays blocked until an `OpMemoryDomainRepair` governance proposal backfills the domain; retry then succeeds. |

The 404/409 split is app-v16 behavior. Pre-app-v16 (and on a chain that has not activated app-v16) the legacy no-recorded-domain case returns `403` (an authorization failure), not the actionable `409`.

---

### `POST /v1/memory/{memory_id}/forget`

Semantic alias for challenge (`vote_handler.go:255-325`). Submits a `TxTypeMemoryChallenge` with reason defaulting to `"deprecated by user"` when omitted.

**Request body:**

| Field | Type | Required |
|---|---|---|
| `reason` | string | no |

**Response** (HTTP 200): `{"message": "Memory forgotten.", "tx_hash": "<hex>", "status": "challenged|deprecated"}`

**Error responses:** identical to `/challenge` (same deprecation gate) — `403` not authorized (or a pre-app-v16 legacy reject), `404` unknown memory id, and `409` legacy no-recorded-domain (repair via an `OpMemoryDomainRepair` governance proposal). See the challenge section above.

---

### `POST /v1/memory/{memory_id}/reinstate`

Return an open challenge to `committed`. The handler builds
`TxTypeMemoryReinstate`, embeds the authenticated caller proof, and waits for
`broadcast_tx_commit`; a successful response is durable, not only a mempool
receipt.

**Request body:** `{"reason": "optional audit note"}` (`reason` may be omitted).

**Response** (HTTP 200):
`{"message": "Memory reinstated.", "tx_hash": "<hex>", "status": "committed"}`

The chain must have activated app-v17. For a legacy app-v17 challenge, current
domain owners/ancestor owners and level-3 modify grantees may reinstate, and the
original challenger may withdraw even after their grant expires or is revoked.
For an app-v21 weighted round, only identities in the round's snapshotted
electorate may reinstate; later grant churn neither adds nor removes eligibility.
An eligible app-v27 author of the exact record in a compile-time reserved shared
domain is in that frozen electorate and may reinstate; the same hard denials and
governance-promoted-domain exclusion apply.

**Errors:** `400` when app-v17 is not active, `403` when the caller is not
authorized under the applicable legacy or snapshotted-round rule, `404` for an
unknown memory, and `409` when the memory is not currently challenged.

---

### `POST /v1/memory/{memory_id}/corroborate`

Corroborate a memory. Raises confidence via decay model.

**Request body:**

| Field | Type | Required |
|---|---|---|
| `evidence` | string | no |

**Response** (HTTP 200): `{"message": "Corroboration recorded successfully.", "tx_hash": "<hex>"}`

---

### `POST /v1/memory/{memory_id}/outcome`

Report whether a memory you recalled helped, hurt, or went unused.
Corroboration counts agents that agree with a memory; this counts whether
using it worked.

> **SQLite-only for now.** On PostgreSQL this route returns `501` and recall
> ranking there is unchanged. Postgres parity is a planned follow-up.

> **Compatibility / rollout.** Outcome ranking is **off by default**: recall
> order is exactly the store's order unless the operator sets
> `SAGE_RECALL_OUTCOME_RANKING=on` (or `true`, `1`, `yes`; case-insensitive).
> Recording outcomes and returning `outcomes` counts are always on. When
> enabled, the effect is bounded: only memories with feedback move, at most 3
> places, and only within the page already returned.

**Request body:**

| Field | Type | Required |
|---|---|---|
| `outcome` | `"helped"`, `"hurt"` or `"unused"` | yes |
| `source_chain_id` | string | no; any non-empty value is refused |

**Response** (HTTP 200):
`{"memory_id": "<id>", "outcome": "helped", "outcomes": {"helped": 3, "hurt": 1, "unused": 0, "agents": 2}}`

- **Node-local.** Feedback lives in one off-chain SQLite table on the node that
  received it. It is never a transaction, never in the AppHash or a content
  hash, and never carried by state sync, so nodes can differ.
- **Who can report.** The caller must be able to read the memory (the same gate
  as `GET /v1/memory/{memory_id}`). Federated results and retained federated
  copies are refused (`400` / `404` / `409`); report to the memory's home node.
- **Limits.** One report per agent per memory every 10 seconds (`429` with
  `Retry-After`). Each agent counts at most 5 per outcome kind when counts are
  aggregated.
- **Effect on recall.** `/v1/memory/query`, `/search` and `/hybrid` always
  return the counts as `outcomes` on results that have any. Only with
  `SAGE_RECALL_OUTCOME_RANKING=on` do they also move such a result within the
  page they already return. Strength is
  `(helped - hurt) / (helped + hurt + 0.5 * unused + 2)`, in (-1, 1); the shift
  is `round(3 * strength)` places, so feedback alone moves a memory at most 3
  places, and never pulls one in from outside the page or buries one beyond it.
  "Unused" reports dilute strength back toward zero.
- **Backends.** SQLite only for now; other backends return `501` and rank
  unchanged.

---

### `PUT /v1/memory/{memory_id}/task-status`

Start or finish a `task`-type memory as the active signed agent (off-chain only,
no tx). Every status mutation requires the task's assignee to exactly match the
signature-verified agent ID. Unassigned work requires assignment from the local
CEREBRUM operator board. Agents cannot set `planned` or reopen terminal work.

**Request body:**

| Field | Type | Required | Values |
|---|---|---|---|
| `task_status` | string | yes | Agent-authorized values: `in_progress`, `done`, `dropped`. `planned` is accepted by the parser but always rejected here as a local CEREBRUM operator action. |

**Response** (HTTP 200): `{"memory_id": "...", "task_status": "..."}`

The handler rechecks current domain write authority and classification/read
authority before changing the row. `409` means the task is deprecated or
otherwise terminal, or is not currently assigned to this exact agent. A
deprecated task never changes `task_status`. Current-generation Admins may act
only from localhost; Root, historical Root, inactive/stale agents, and Managers
targeting another assignee are denied.

---

### `POST /v1/memory/link`

Link two memories. Off-chain relation, no tx.

**Request body:**

| Field | Type | Required | Notes |
|---|---|---|---|
| `source_id` | string | yes | |
| `target_id` | string | yes | |
| `link_type` | string | no | Defaults to `related` |

**Response** (HTTP 200): `{"source_id": "...", "target_id": "...", "link_type": "..."}`

A `(source_id, target_id)` pair holds a single relationship. Re-linking an existing
pair **updates** its `link_type` (idempotent, last-write-wins), so a relationship can
be re-typed (for example `related` → `supersedes`). The reverse direction
(`target_id` → `source_id`) is an independent link.

---

### `POST /v1/memory/links`

Read the typed links among a set of memories (the read side of the knowledge
graph). Off-chain lookup, no tx. Requires an active registered agent identity.

**Request body:**

| Field | Type | Required | Notes |
|---|---|---|---|
| `memory_ids` | string[] | yes | The set of memory IDs to look up links among. At most **256** per request. |

**Response** (HTTP 200): `{"links": [{"source_id": "...", "target_id": "...", "link_type": "..."}, ...]}`

A link is returned only when **both** of its endpoints are in `memory_ids` **and**
readable by the caller under the same per-record read authority as
`GET /v1/memory/{memory_id}` and `GET /v1/memory/list` (domain access, app-v23
record disclosure, and classification/clearance). The requested IDs are filtered
to the caller-readable subset before the lookup, so a link can never disclose the
existence of a memory the caller cannot read. An unreadable, protected, or
nonexistent ID is withheld identically — its presence or absence is never
distinguishable from the response.

**Errors:**

| Status | When |
|---|---|
| `400` | `memory_ids` contains more than 256 entries (the request is rejected, never silently truncated). |
| `403` | No active registered agent identity. |
| `503` | Authorization or memory-lookup backend is temporarily unavailable (retry). Never returned to signal that a specific record exists. |

An empty `memory_ids` returns `{"links": []}` (after the identity check).

---

### `POST /v1/memory/pre-validate`

Dry-run the per-node validation checks (dedup, quality, consistency) without submitting on-chain. Returns per-check decisions.

**Request body:**

| Field | Type | Required |
|---|---|---|
| `content` | string | yes |
| `domain` | string | no |
| `type` | string | no |
| `confidence` | float64 | no |

**Response** (HTTP 200):

```json
{
  "accepted": true,
  "quorum": "3/3",
  "votes": [
    {"validator": "...", "decision": "accept", "reason": "..."}
  ]
}
```

Returns 503 if not configured on this node.

---

## 2. Agents / Registration

### `GET /v1/agents`

Signed local roster. After app-v23 the caller must be an active ordinary local
agent and the response contains only active ordinary canonical enrollments.
Root, historical Root credentials, pending/inactive agents, and inconsistent
SQL-only rows are excluded. The old unsigned full-roster endpoint was removed
in v11.16 because it exposed local RBAC/network topology and bypassed
caller-scoped recipient discovery. MCP clients should normally use the more
efficient signed `GET /v1/agents/lookup` route.

**Response** (HTTP 200): `{"agents": [...AgentEntry], "total": N}`

---

### `GET /v1/agents/directory`

Signed metadata-only local recipient directory used by `sage_directory`. It
applies the same active-ordinary canonical enrollment boundary as
`GET /v1/agents`, but returns only `agent_id`, display/registered names,
provider, and active status. SQLite and PostgreSQL cap the database query at
101 candidate rows and return at most 100 active recipients, so this route
neither derives memory counts nor walks an unbounded roster merely to populate
a picker. When `truncated` is true, use the bounded name lookup below.

**Response** (HTTP 200):
`{"agents": [...identity metadata...], "total": N, "truncated": false}`

This REST route remains deliberately local. MCP `sage_directory(scope="all")`
combines it with the separately signed, caller-filtered federation availability
projection; remote peers never receive a request for an unscoped roster.

---

### `GET /v1/agents/lookup`

Signed, bounded human-name lookup for MCP recipient discovery. After app-v23
the signed caller must be an active ordinary local agent; Root, historical Root
credentials, pending/inactive agents, and inconsistent enrollments are
rejected by the same boundary as pipeline resolve/send/inbox. `name` is
required (1–512 bytes) and performs a literal substring match over active,
non-removed agents' display name, immutable registered name, and provider.
ASCII matching is case-insensitive; non-ASCII code points require their
registered casing. Exact field matches rank before partial matches, so `mynah`
can resolve `MYNAH (SAGE Voice Bridge Agent)` without making `%` or `_` act as
wildcards. `limit` defaults to 20 and is 1–20. It returns the same sanitized
agent fields as the public roster, but uses a capped metadata projection rather
than enumerating the roster or deriving memory counts. Each row also carries
`match_kind` (`exact` or `substring`), which is the server-owned match decision
consumed by MCP. SQLite status alone is not enough after app-v23: each target
must still be an active, internally consistent ordinary consensus enrollment.
Local pipeline discovery is intentionally independent of memory clearance;
finding or messaging an agent delegates no memory authority. SQLite and
PostgreSQL implement the same bounded candidate contract.

**Response** (HTTP 200):
`{"agents": [{...AgentEntry, "match_kind":"exact|substring"}], "total": N}`

---

### `POST /v1/agent/register`

Register agent on-chain. Idempotent — returns existing record if already registered.

**Request body** (`agent_handler.go:20-26`):

| Field | Type | Required | Notes |
|---|---|---|---|
| `name` | string | yes | Display name |
| `role` | string | no | Compatibility registration hint. On app-v23/app-v25 a self-registration is an ordinary pending Member; this field cannot self-grant `manager` or `admin`. CEREBRUM Root approves the real local role/profile/home-domain bundle atomically. |
| `boot_bio` | string | no | Agent system prompt / bio |
| `provider` | string | no | e.g. `claude-code`, `cursor` |
| `p2p_address` | string | no | Peer-to-peer address |

**Response (new, HTTP 201):**

```json
{
  "agent_id": "<hex>",
  "name": "...",
  "registered_name": "...",
  "role": "member",
  "provider": "claude-code",
  "status": "registered",
  "tx_hash": "<hex>",
  "on_chain_height": 42
}
```

An app-v23/app-v25 client should immediately call signed `GET /v1/agent/me`.
That caller-only response reports whether the key is `pending_review`, its
capability restrictions, and the exact operator action still required. It is
the supported self-diagnostic surface; `GET /v1/agents` is a signed,
active-only visible roster and must not be used to infer a pending caller's
standing.

**Response (existing, HTTP 200):** Same shape with `"status": "already_registered"`. `on_chain_height` is populated on both paths since v6.6.0.

Under app-v23, self-registration never grants the requested privileged role.
A new third-party key becomes a restricted, pending `member` with no active
local enrollment or owned home domain until an Admin commits the atomic policy
operation below. The immutable Root principal and every current or retired
Root credential generation are rejected as ordinary registration targets.

**curl example:**

```bash
BODY='{"name":"my-agent","provider":"claude-code","role":"member"}'
curl -X POST http://localhost:8080/v1/agent/register \
  -H "Content-Type: application/json" \
  -H "X-Agent-ID: <pubkey>" \
  -H "X-Signature: <sig>" \
  -H "X-Timestamp: $TS" \
  -d "$BODY"
```

---

### `PUT /v1/agent/update`

Self-update only. Agent can only update its own name and bio. Broadcasts `TxTypeAgentUpdate`.
Each field is independently optional: omitting `name` preserves the current
canonical display name, and omitting `boot_bio` preserves the current canonical
bio. An SDK caller can therefore update either field without first fetching and
resending the other one.

**Request body:**

| Field | Type | Required |
|---|---|---|
| `name` | string | no |
| `boot_bio` | string | no |

**Response** (HTTP 200): `{"agent_id": "...", "name": "...", "status": "updated", "tx_hash": "..."}`

---

### `GET /v1/agent/me`

Signed, caller-only agent profile and standing, including the on-chain Proof-of-Experience
quorum-weight factors. Since v8.6.0 the response also exposes the lifetime
corroboration count and per-domain expertise; `accuracy`, `corr_count`, and
`domain_expertise` are read from the authoritative on-chain `vstats:` /
`vstats_domain:` records (not the off-chain mirror). After app-v23 activation,
an authenticated registered ordinary agent can use this route even while it is
`pending_review` or inactive. That narrow exception lets a client diagnose only
its own standing; it does not reopen the signed active-only `/v1/agents` roster.
CEREBRUM Root and unregistered keys have no ordinary agent profile.

**Response** (HTTP 200):

```json
{
  "agent_id": "<hex>",
  "display_name": "...",
  "domains": ["go-debugging", "sage-development"],
  "role": "member",
  "profile": "companion",
  "home_domain": "voice-interface",
  "enrollment_status": "active",
  "registration_status": "active",
  "approval_required": false,
  "clearance": 2,
  "capabilities": 15,
  "can_read": true,
  "can_write": true,
  "access_scope": "home_domain",
  "poe_weight": 0.82,
  "vote_count": 127,
  "accuracy": 0.91,
  "corr_count": 34,
  "domain_expertise": { "go-debugging": 0.88, "sage-development": 0.71 },
  "on_chain_height": 42
}
```

- `accuracy` — global verdict-correctness EWMA (the α factor of the quorum weight).
- `corr_count` — lifetime count of votes that matched a terminal verdict (the δ factor). **(v8.6.0+)**
- `domain_expertise` — per-domain verdict-correctness EWMA (the β factor, from `vstats_domain:`), keyed by domain. Only present for domains the agent has actually voted in; omitted otherwise. **(v8.6.0+)**
- `home_domain` — the exact app-v23 owned domain a write-capable agent may use
  when an MCP write omits `domain`; explicitly requested domains are never
  silently remapped.
- `registration_status` / `enrollment_status` — `active`, `pending_review`, or
  `inactive`, derived from the signed caller's consensus registration and local
  enrollment only. `approval_required` tells a client whether local CEREBRUM
  review is needed.
- `clearance` and `capabilities` — the caller's own consensus values. The raw
  capability mask is never returned for another agent through this route.
- `can_read` and `can_write` — the exact current authorization result for the
  caller's `home_domain`; `access_scope:"home_domain"` prevents clients from
  misreading these booleans as authority over every domain. Pending/inactive
  callers receive explicit `false` values without probing memory routes.

### `GET /v1/agent/me/domains`

Signed caller-only bounded policy projection. `domains` and
`readable_domains` contain up to 64 currently authorized exact recall targets;
`writable_domains` contains a bounded current-policy write sample; and
`owned_domains` is a bounded ownership sample. `truncated:true` means at least
one sample is incomplete. These arrays deliberately avoid a global roster or
memory scan and are suitable for choosing an exact scope, not proving complete
ownership. Candidate discovery includes the caller's current owned-domain index
and the bounded current owned-domain indexes of active local Access Group peers,
so a transferred historical domain can appear even when its current owner never
authored a memory there. Every candidate is re-authorized against live policy;
group membership never turns the peer's domain into caller ownership.

### `GET /v1/agent/me/domains/owned`

Signed caller-only authoritative owned-domain pagination. `limit` defaults to
50 and is capped at 100; pass the exact returned `next_cursor` until
`has_more:false`. The app-v26 consensus owner index makes each page one bounded
local database read without enumerating agents or memories.

**Response:**

```json
{"domains":["agent-home","project-a"],"next_cursor":"project-a","has_more":true,"scope":"authoritative_current_owner"}
```

---

### `GET /v1/agent/{id}`

Get a registered agent by ID. Auth required.

**Response** (HTTP 200): `AgentEntry` object from off-chain store.

Under app-v23, generic list, lookup, search, and `/me` routes treat the
immutable Root principal and all Root credential generations as not-an-agent.
Root is available only through the dedicated CEREBRUM authority projection and
handover ceremony.

---

### App-v23 CEREBRUM access-control routes

These loopback CEREBRUM routes expose the current policy model. Mutations
require the current Root or an active same-machine Admin signing the exact
action; Admin actions also carry a fresh, single-use Root elevation
countersignature. Capability bits are returned only as diagnostics derived
from the selected named profile.

An amid-only validator fleet has no CEREBRUM SPA. `amid` mounts exactly two of
these routes on its own REST listener — `GET /v1/dashboard/network/access` and
`PUT /v1/dashboard/network/access/agents/{id}/policy` — with the same handlers
and operator gate that CEREBRUM serves, so initial approval produces
`TxTypeLocalAgentApprove` and an existing enrollment update produces
`TxTypeAgentRoleChange`. The caller signs the exact request as the
current Root, using the operator key material the host already holds; that
same configured broker key (`--cerebrum-root-key-file` /
`SAGE_CEREBRUM_ROOT_KEY_FILE`) is what produces the elevation countersignature
on the promoted-Admin path. An unavailable broker answers
`root_key_unavailable` instead of degrading open. AMID also has separately
registered signer-fence operator routes.

For initial approval of a distinct agent, configure `amid --local-agent-key-dir`
(or `SAGE_LOCAL_AGENT_KEY_DIR`) with an explicit operator-managed directory.
Register the target first, then provision its consenting credential as
`<agent-id>.key`, where the filename is its canonical lowercase public-key hex.
Files contain a raw 32-byte Ed25519 seed or a valid 64-byte private key. Keep the
directory private (0700) and keys readable only by the service account (0600).
Provisioning delegates consent signing to the local node; it does not register
or approve the identity. Root still signs the exact policy request, and the
handler binds the target signature to that policy before consensus validation.

The directory is opt-in and is not inferred from `HOME` or `SAGE_HOME`.
Lookups reject symlink directories, symlink or non-regular key files, malformed
keys, and keys that do not match the requested identity. Keys are read on each
request; removal disables subsequent consent signing without a restart, but
never revokes an already committed enrollment or a transaction already signed.
An absent target key produces `target_key_unavailable`; an unregistered target
produces `agent_not_registered` before signing or broadcast. The existing
`SageClient.set_agent_access_policy()` and async equivalent drive this same
route. See `amidLocalAgentKeyResolver` (`cmd/amid/local_agent_keys.go`) and
`handleAppV23AgentPolicy` (`web/appv23_access_handler.go`).

The Add Agent wizard is identity/connection enrollment only. It creates a
restricted pending Member and deliberately does not collect, stage, or persist
a requested role, clearance, or domain list that `AgentRegister` would discard.
After registration, the operator uses Access Controls to approve role, named
profile, clearance, and an owned compatible home domain atomically.

The v12 preview's `GET /v1/dashboard/memory/list?q=...` applies `agent` as an exact submitting-agent filter alongside visibility, domain, lifecycle, tag and date filters. With app-v23 active, pass `next_cursor` back as `cursor` with the same search and filters. Text queries return `search_order`: `relevance` for ranked search (up to 100 SQLite matches per page), or `newest`, `oldest` or `confidence` for keyword search (including encrypted stores). The field is absent without a text query and on older dashboards. Neither a short page nor `total` establishes exhaustion; follow the cursor. Restart from the first page on a stale continuation (HTTP 400). See `handleListMemoriesUnsealed` in `web/handler.go` and `SearchByText` in `internal/store/sqlite.go`.

App-v23 also treats canonical memory publication as a CEREBRUM read boundary.
`GET /v1/dashboard/memory/list` (including text search), `/v1/dashboard/export`,
`/v1/dashboard/memory/graph`, `/v1/dashboard/memory/{id}/related`,
`/v1/dashboard/stats`, and `/v1/dashboard/memory/timeline` validate every
candidate against its exact canonical hash/status/domain/author/classification
projection before exposing content or aggregates. Exact/detail and portable
export routes fail closed with a sanitized HTTP `503` when any required record
cannot be verified. Broad collection routes use the record-local policy below.

The v12 preview returns `X-SAGE-Backup-Format: origin-aware-v1` on successful `GET /v1/dashboard/export` downloads. Original records retain their JSONL shape. A synchronized entry has the receiver’s `memory_id` and `domain_tag`, `copy_origin: {chain_id, memory_id}` identifying the original, and `synced_copy` containing the archived record. There is no top-level content on that line. Unresolved or mismatched origin evidence prevents download. Live lookups alone do not create archive entries. See `web/appv23_projection_visibility.go:encodeBackupPage` and `internal/store/memory_projection_page.go:ExportSyncOrigins`.

Import skips marked copies and reports their count; it never treats the file as proof of an agreement. Vault exports use the same snapshot and keep synchronized entries in `synced_copies` outside the importable `memories` array. Full node recovery retains the admission ledger. Older portable files that lack origin information cannot establish provenance. See `web/import.go:tryParseSAGEBackup` and `cmd/sage-gui/vault.go:readVaultBackup`.

v11.16.2 makes the degraded lane record-local. Broad list/search, graph,
timeline, stats, and dashboard-health reads omit an affected record when its
canonical envelope is absent, zero-hash and ineligible for legacy terminal
compatibility, deterministically mismatched against SQL, locally malformed, or
missing from the SQL projection. Backend/storage failures and incomplete audits
still fail the whole request. Local-operator list/search, graph, timeline, and
stats responses include:

```json
{
  "projection": {
    "complete": false,
    "partial": true,
    "verified_only": false,
    "state": "quarantined",
    "hidden_count": 3,
    "message": "3 historical memories could not be canonically verified and are hidden. Readable memories remain available; hidden records stay preserved for governed recovery or deprecation."
  }
}
```

`verified_only` is false when the returned set includes the narrow legacy
terminal-hashless compatibility class; it is true when every returned row has
an exact canonical content commitment. Dashboard health exposes a sanitized
`memory_projection` object with the generic partial warning and no hidden
count. Ordinary signed agents receive that same sanitized object from stats, so
they cannot infer the global quarantine count outside their RBAC scope. No
route includes a hidden identity, domain, author, status, or reason.
Exact/detail, related, tags, task-derived views, and export remain fail-closed,
and `/ready` returns HTTP `200` with `status:"degraded"` after a complete audit
has localized the bad records. `?strict=1` keeps that quarantine at HTTP `503`.
Readiness also remains `503` when the audit itself is unavailable or a core
dependency is down. A partial CEREBRUM view is never a complete backup.
Pre-app-v23 nodes retain their legacy projection behavior.

| Method + path | Purpose |
|---|---|
| `GET /v1/dashboard/chain/validators` | CEREBRUM validator snapshot. Returns `count`, decimal strings `total_voting_power` and `block_height`, and `validators` with canonical `agent_id` and decimal `voting_power`. The set height may differ from the latest committed block. Optional `?height=N` selects one exact validator set (one canonical positive int64 decimal). All pages must match the requested height. Without the parameter, a single page without height reports an empty height and subsequent pages are pinned to the first height. Incomplete or invalid sets return HTTP 200 with `error` and no rows; do not treat that as zero validators. See `handleChainValidators` (`web/handler.go:5446`) and [CometBFT's `Validators` RPC](../../third_party/cometbft/rpc/core/consensus.go#L18). |
| `GET /v1/dashboard/network/activity?agent=<id>` | Local CEREBRUM operator read for one exact visible agent. Returns `agent_id`, node time `observed_at_ms` and nullable `last_seen_ms` in Unix milliseconds. A later activity timestamp is evidence about that ID, not proof of a particular session. See `handleAgentActivity` in `web/agent_activity.go:19` and `currentConnectomeAgents` in `web/synapse_handler.go:135`. |
| `GET /v1/dashboard/network/access` | Read Root/broker readiness plus non-Root agents, enrollment/role revisions, named profiles, Access Groups, linked-reader readiness, and separate linked-message consent readiness. |
| `GET /v1/dashboard/signer-fence/status` | AMID cluster-node operator view of every held signer fence: signer public key and display prefix, transaction hash, nonce, age, reconciliation attempts, typed causes, resolution class, and the last completed resolution. Requires an Ed25519-authenticated request from the exact configured governance operator. The public health surface keeps only the coarse count and age, while the existing Prometheus gauges provide the alert. |
| `POST /v1/dashboard/signer-fence/lift` | Operator recovery on both AMID cluster nodes and CEREBRUM, by full signer key or displayed prefix. The request may name only the signer and a bounded operator reason; the node reads the proof as the exact recorded transaction found in a committed block or the signer's committed nonce having reached the fenced allocation. A lookup miss is not proof, so an unindexed transaction answers `409` with the reason. Lifting retires the fence's durable intent; see [`concepts/signer-nonce-fence.md`](concepts/signer-nonce-fence.md). |
| `POST /v1/dashboard/signer-fence/abandon` | Operator exit on both AMID cluster nodes and CEREBRUM for a fence no proof can settle: one restored from durable intent whose transaction never committed and that nothing can deliver back. Requires `acknowledge_payload_loss: true` and a `reason`; the node then requires no copy in its own mempool, no committed hash and an unspent allocation, answers `409` with the evidence otherwise, and records the accepted decision as `fence_abandoned` with fate `abandoned` — never as a proven fate. Its live P2P peer count is read and recorded, and when it is non-zero the request must also carry `peer_redelivery_acknowledged: true`. The abandoned nonce is reserved so the next allocation for that signer is above it. See [`concepts/signer-nonce-fence.md`](concepts/signer-nonce-fence.md). |
| `PUT /v1/dashboard/network/access/agents/{id}/policy` | Atomically approve or change a non-Root local agent's role, named profile, clearance, and compatible owned home domain. On a writable approval, an omitted/blank `home_domain` generates `agent-<name-slug>-<random>` before the target consent signature is created; an explicit domain remains exact. |
| Pending review on the policy PUT above or `DELETE /v1/dashboard/network/agents/{id}` | CEREBRUM sends `?pending_revision=N` with the reviewed enrollment revision (0 if never enrolled). An active enrollment, different revision, duplicate revision parameter or a force flag returns 409 before policy update or removal. Normal edits and removals omit the parameter. |
| `PUT /v1/dashboard/network/access/agents/{id}/name` | App-v26 H+1: current local Root/Admin changes only a governed non-Root agent's mutable display name. The handler copies the current boot bio into `AgentUpdate`; consensus rejects any operator attempt to alter that bio. `agent_id` and immutable `registered_name` never change. A no-op returns `status:"unchanged", committed:false`; a real change is reported only after commit or canonical reconciliation. |
| `PUT /v1/dashboard/network/access/groups/{groupID}` | Create or replace a consensus local Access Group using `name`, local `members` (canonicalized and sorted by the handler), app-v26 `member_authority` (`read`, `read_write`, or `read_write_modify`), and an `expected_revision` binding. See [`concepts/app-v26-access-groups.md`](concepts/app-v26-access-groups.md). |
| `DELETE /v1/dashboard/network/access/groups/{groupID}` | Delete an Access Group using `{"expected_revision": <current revision>}`. See [`concepts/app-v26-access-groups.md`](concepts/app-v26-access-groups.md). |
| `GET /v1/dashboard/network/access/linked-readers` | List exact node-local federated linked-reader relations. |
| `POST /v1/dashboard/network/access/linked-readers/eligibility` | Live-check one exact `remote_agent_id` on one active `remote_chain_id` before offering the manual-ID fallback; it is not a directory or presence query. |
| `POST /v1/dashboard/network/access/linked-readers` | Attach, remove, or rebind an exact remote agent as a read-only relation; never creates local membership. |
| `GET /v1/dashboard/network/access/linked-messages/candidates?remote_chain_id=...&local_agent_id=...` | Return bounded, host-signed exact remote-member offers for one local guest receiver; exposes IDs/group IDs only, never domains, names, or a peer roster. |
| `GET /v1/dashboard/network/access/linked-messages/consent?remote_chain_id=...&remote_agent_id=...&local_agent_id=...` | Read the receiver-local, default-off consent and CAS revision for one exact currently linked remote-to-local agent tuple. |
| `PUT /v1/dashboard/network/access/linked-messages/consent` | Set `accepting` for one exact tuple using `expected_revision`; never creates a read link, contact, group membership, domain grant, role, or write authority. |
| `POST /v1/dashboard/network/access/root/handover` | Dedicated current-Root-only credential handover with irreversible confirmation, exact phrase, and expected Root generation. Returns the replacement recovery archive once with `Cache-Control: no-store`. |
| `GET /v1/dashboard/memory/adoption-progress` | Root/operator aggregate App-v25 historical-recovery progress. It returns counts and state only—never the hidden records' content, domains, authors, or reasons. |
| `POST /v1/dashboard/memory/adoption-retry` | Current-Root-only request for a fresh scan of the exact unresolved App-v25 snapshot. Requires the `projection_revision` field (zero is valid for a first upgraded snapshot) and a positive `expected_count`; it never deletes rows or clears earlier dispositions. |
| `POST /v1/dashboard/memory/adoption-deprecate` | Current-Root-only retirement of the exact unresolved snapshot. Requires the `projection_revision` field (including valid zero), positive `expected_count`, and typed `DEPRECATE <count>` confirmation. Records remain preserved for audit and are skipped by future automatic repair. |
| `GET /v1/dashboard/memory/taint/evidence/config?domain=...` | Read one exact domain's node-local taint-evidence retention and usage. Requires current Root or that exact domain's owner. Counts distinguish stored objects, bytes, decision references, and pinned digests. |
| `PUT /v1/dashboard/memory/taint/evidence/config` | Enable one exact domain with `enabled`, `max_bytes`, `max_items`, and `max_age_seconds`, or disable new retention with `enabled:false`. Caps may only be lowered from the app-v30 maxima. Disabling retention does not delete pinned evidence. |
| `POST /v1/dashboard/memory/taint/evidence` | Upload encrypted-at-rest evidence for one exact domain and decision using standard base64. Returns the SHA-256 digest and current usage. The SQL store is node-local and is never an input to consensus. |
| `GET /v1/dashboard/memory/taint/evidence?domain=...&digest=...` | Read one exact retained object as `application/octet-stream`. The response is `no-store`, carries `X-SAGE-Evidence-Digest`, and requires current Root or the exact domain owner. |
| `DELETE /v1/dashboard/memory/taint/evidence?domain=...&digest=...` | Explicit owner deletion escape hatch. It removes the object and every local decision reference, but never changes governance taint state. |
| `GET /v1/dashboard/network/synapses` | Operator-only Connectome snapshot: current active ordinary app-v23 agent neurons plus directed retained-message traffic, filtered so both edge endpoints are visible to the caller. Pending, removed, and Root identities are not rendered. Pre-app-v23 nodes retain the legacy registered-agent roster. |
| `GET /v1/dashboard/memory/engrams?agent={id}` | Operator-only, projection-gated top committed memories authored by one visible neuron, with bounded corroborator bridge identities. |

On PostgreSQL-primary nodes, the taint-evidence routes use a dedicated
encrypted local SQLite evidence store rather than the PostgreSQL projection.
Its owner-only 32-byte recovery key and evidence database are node-local and
survive restart; the projection and consensus AppHash never depend on them.

The engram response is capped at 24 memories in descending confidence order.
Each item contains the true distinct `corroboration_count`, while
`corroborators` contains at most 12 identities selected from the first 96 raw
corroboration rows ordered by `created_at`, `agent_id`, then row `id`; that raw
prefix is bounded in SQL before filtering and deduplication. An identity is
named only when it is already a current active ordinary Connectome neuron and is visible to
the caller. Hidden, external, duplicate, excess, unavailable, and otherwise
eligible identities beyond the 96-row prefix remain anonymous inside the true
distinct count. A missing registry or failed bounded read withholds all bridge
identities without hiding the count. The
identity list is historical corroboration evidence, not a claim that the peer
currently possesses a copy. Challenged and deprecated memories are omitted;
reinstatement makes a memory eligible again because it is committed. Active
ordinary neurons remain the Connectome identity boundary even when traffic has gone
dormant—the view represents dormancy by activity, not by rewriting history
(`handleEngrams`, `web/engrams_handler.go`; `handleSynapses`,
`web/synapse_handler.go`).

In v11.18.0 CEREBRUM presents this control plane as three explicit tabs:
**Agents**, **Groups**, and **Federation**. Each tab uses a bounded compact list
with local search/sort and opens one selected record in a detail drawer; it does
not mount every policy editor simultaneously. The hash route
`#/access?tab=<agents|groups|federation>&item=<exact-key>` preserves the selected
tab and canonical item, while the older `agent`/`inbox` and
`remote_chain`/`remote_agent` query forms map into the matching modern tab.
Dialog and drawer focus is trapped and restored, Escape/Tab handling belongs to
the active overlay, and controls expose stable ARIA labels. These are browser
presentation contracts over the same authenticated endpoints, not new
authorization paths (`web/static/js/access-controls-ui.js`;
`web/static/js/app.js`; `scripts/access-controls-ui.test.mjs`).

Once app-v26 is active, the legacy
`PATCH /v1/dashboard/network/agents/{id}` metadata route rejects `name` and
`boot_bio` with `governed_agent_metadata_required`. Display-label changes use
the governed Access Controls endpoint above; boot purpose, registered name,
and agent ID remain immutable. Local presentation-only fields such as avatar
and P2P address continue to use the legacy route. Pre-app-v26 metadata behavior
is unchanged.

The roles are `member`, `manager`, and `admin`. Roles define verbs; consensus
Access Groups define local scope; clearance caps readable classification; and
the `standard`, `companion`, or `read_only` profile supplies hard restrictions
(CEREBRUM displays the latter as “Read-only”).
Root is a separate singleton authority, not another `admin`. Handover preserves
the Root principal's domains, grants, groups, and readable history while new
memories record the replacement credential as their exact author. Prior
authorship and blocks are never rewritten.

An upgraded node may also return `legacy_restricted` for an existing agent.
This is an immutable migration review state, not a selectable fourth preset.
The policy route rejects a request whose target profile is
`legacy_restricted`; CEREBRUM instead shows one review action that replaces it
with a normal named profile. Non-Root legacy Admins appear as Members with
disposition `legacy_admin_review` until an explicit local Root-attested
promotion. Bare mask-30 self-registrations without an owned non-shared domain
or explicit level-1-or-higher grant remain inactive with `pending_review`.
Domainless deny-claim agents and exact masks are otherwise preserved as
described in
[`app-v23-access-control-design.md`](app-v23-access-control-design.md).

For an unchanged active migration baseline only, REST memory-submit preflight
also preserves the app-v22 ability to write a shared domain when capability bit
`2` is absent. This exception is Write-only, never Modify, and ends after any
explicit role/enrollment policy revision. Fresh app-v23 agents require the
normal shared-domain grant.

The three linked-message candidate/consent routes are local CEREBRUM human-management
routes, not agent data-plane APIs. Both the socket peer and Host must be
loopback; encrypted nodes additionally require the local unlocked session (or
an exact signed current local authority), while unencrypted nodes use the same
same-origin CEREBRUM boundary. Input is bounded to canonical agent IDs and a
valid 50-byte-or-shorter chain ID. Missing, stale, unrelated, inactive, Root,
and non-group tuples all return the same not-found problem
`linked_message_tuple_unavailable`. A missing consent projects as revision `0`,
`accepting:false`; an explicit block retains its monotonic non-zero revision.
Concurrent mutation returns `linked_message_consent_conflict` and requires a
reload before retry.

The candidates route is invoked only by an explicit one-host CEREBRUM action.
Changing the selected local receiver performs no peer request, and CEREBRUM
never fans that exact ID out across the connection list. Empty and failed
candidate checks use the same no-offer presentation.

The linked-reader eligibility route accepts
`{"remote_chain_id":"<active-chain>","remote_agent_id":"<canonical-lowercase-id>"}`
and returns
`{"ok":true,"eligible":true,"remote_chain_id":"...","remote_agent_id":"..."}`
only after the authenticated peer confirms that exact identity is an active
ordinary agent. Missing, stale, Root, Admin, inactive, unavailable, and
otherwise ineligible identities collapse to the same HTTP `409`
`linked_reader_agent_ineligible` result, so the route is not an identity oracle.
Invalid local request shapes return `400`; an inactive app-v23 node returns
`409`; a build without the live eligibility adapter returns `501`.

---

### Retired pre-app-v23 agent-policy route

The historical per-field agent-permission mutation is deliberately omitted
from the current OpenAPI and SDK surfaces. On governed nodes it returns HTTP
410 with problem code `app_v23_atomic_policy_required` and a machine-readable
replacement:

```json
{
  "replacement": {
    "method": "PUT",
    "path": "/v1/dashboard/network/access/agents/{id}/policy",
    "target_agent_id": "<id>"
  }
}
```

The only current mutation is the replacement shown above: it commits role,
profile, clearance, capabilities, and home-domain approval atomically through
loopback-only CEREBRUM. Current clients must not call the retired route or
construct the old `AgentSetPermission` payload.

---

## 3. Access Control / Clearance

### `POST /v1/access/request`

Request domain access. Broadcasts `TxTypeAccessRequest`.

**Request body:**

| Field | Type | Required | Notes |
|---|---|---|---|
| `target_domain` | string | yes | |
| `justification` | string | no | |
| `requested_level` | int | no | 1=read, 2=read+write, 3=modify on app-v15+; defaults to 1 |

**Response** (HTTP 201): `{"status": "pending", "tx_hash": "..."}`

---

### `POST /v1/access/grant`

Grant domain access. Caller must own the domain or be admin. Broadcasts `TxTypeAccessGrant`.

**Request body:**

| Field | Type | Required | Notes |
|---|---|---|---|
| `grantee_id` | string | yes | Hex agent ID |
| `domain` | string | yes | |
| `level` | int | no | 1=read, 2=read+write, 3=modify on app-v15+; defaults to 1 |
| `expires_at` | int64 | no | Unix timestamp, 0=permanent |
| `request_id` | string | no | Links to originating access request |

**Response** (HTTP 201): `{"status": "granted", "tx_hash": "..."}`

**Historical CEREBRUM access matrix (v11.3–v11.14):** Saving the
per-agent Domain Access matrix issued real `AccessGrant`/`AccessRevoke`
transactions through this consensus path. App-v23 retires that matrix from the
live Access Controls page in v11.15+, so documentation and typed denials must
not direct an operator to a nonexistent level-2 editor. The low-level consensus
grant/revoke routes remain documented here for compatible clients; the shipped
v11.16 CEREBRUM actions are owned-home-domain policy and, where shared
management is intended, Root/Admin-approved Access Groups with an explicit
Read + write or Read + write + modify tier.

---

### `POST /v1/access/revoke`

Revoke domain access. Broadcasts `TxTypeAccessRevoke`.

**Request body:**

| Field | Type | Required |
|---|---|---|
| `grantee_id` | string | yes |
| `domain` | string | yes |
| `reason` | string | no |

**Response** (HTTP 200): `{"status": "revoked", "tx_hash": "..."}`

---

### `GET /v1/access/grants/{agent_id}`

List active direct grants for an agent. After app-v23, canonical Badger grant
rows are the sole source for `domain`, `grantee_id`, `granter_id`,
`access_level`, and `expires_at`. A canonical revoke therefore disappears
immediately even if the SQL serving projection is stale, and a canonical grant
is returned even when that projection is empty. Matching projection rows may
still supply the descriptive `created_height`/`created_at` fields; they cannot
add, omit, or override an authorization value.

**Response** (HTTP 200): Array of grant objects.

For an exact-target read that also binds the caller/target authorization,
current Root generation, committed height, and AppHash to one Badger snapshot,
use `GET /v1/access/grants-snapshot/{agent_id}`.

---

### `GET /v1/access/grants-snapshot/{agent_id}`

Return one complete bounded observation of the target's active exact-domain
direct grants from one committed Badger read transaction. App-v23 or later is
required. The caller may inspect itself; a current local Admin may inspect
another active ordinary agent. Root, inactive/stale identities, cross-agent
Member/Manager calls, and remote Admin calls fail closed.

This is **not** effective access and **not** an atomic snapshot of every agent
in the directory. Ownership, Access Groups, organization policy, and federation
remain separate authorization paths. Each response covers exactly one target;
different targets require separate requests.

The reader fails closed on malformed state, cancellation, an incomplete
authorization handshake, or any of these bounds: 16,384 scanned grant keys,
1,024 returned grants, 1 MiB of decoded/raw grant data, and a 2-second read
deadline; non-empty error bodies stay below 1 MiB and a successful encoded
response above 1 MiB is refused. It never returns `complete:true` with a
partial grant list.

**Response** (HTTP 200):

```json
{
  "schema": "sage.direct-grants-snapshot.v1",
  "caller_id": "<64-hex agent id>",
  "target_agent_id": "<64-hex agent id>",
  "height": 123,
  "app_hash": "<64-hex app hash>",
  "root_principal_id": "<64-hex root principal>",
  "root_generation": 2,
  "evaluated_at": 1780000000,
  "coverage": "active-direct-grants-for-target",
  "complete": true,
  "target": {
    "active": true,
    "profile": "standard",
    "role": "member",
    "clearance": 2,
    "capabilities": 0,
    "root_generation": 2,
    "enrollment_revision": 3,
    "role_revision": 3
  },
  "grants": [
    {
      "domain": "team.research",
      "grantee_id": "<64-hex target>",
      "granter_id": "<64-hex granter>",
      "access_level": 1,
      "expires_at": 0
    }
  ]
}
```

`expires_at:0` means no expiry. Expired rows are not included. An empty
`grants` array with `complete:true` is a checked observation. HTTP 403 means
authorization or identity validity was not established; HTTP 503 means a
complete committed observation could not be produced and must not be treated
as an empty directory.

---

## 4. Domains

### `POST /v1/domain/register`

Register a non-shared domain. Caller becomes owner. Broadcasts
`TxTypeDomainRegister`. Static catch-alls (`general`, `self`, `meta`, and
`sage-*`) and governance-promoted shared domains are ownerless and return 403
with `shared domain not ownable`; a historical owner row does not change that
classification.

**Request body:**

| Field | Type | Required |
|---|---|---|
| `name` | string | yes |
| `description` | string | no |
| `parent` | string | no |

**Response** (HTTP 201): `{"status": "registered", "tx_hash": "..."}`

**Errors:** HTTP 403 / ABCI code 50 when `name` is a shared domain.

---

### `GET /v1/domain/{name}`

Get domain metadata. Ownership served from BadgerDB (chain-authoritative); description/created_at enriched from off-chain mirror (`access_handler.go:337-384`).

**Response** (HTTP 200): `{domain_name, owner_agent_id, parent_domain, created_height, description, created_at}`

---

### `POST /v1/domain/reassign`

Execute a domain ownership transfer that was authorized by an accepted governance proposal. Admin only; ABCI re-checks admin role. Broadcasts `TxTypeDomainReassign`.

**Pre-requisites:** A `gov_propose` with `operation=domain_reassign` must have reached `executed` status with 3/4 supermajority. The `proposal_id` binds the execution to that decision and is single-use.

**Request body** (`domain_reassign_handler.go:24-29`):

| Field | Type | Required | Notes |
|---|---|---|---|
| `domain` | string | yes | Domain to reassign |
| `new_owner_id` | string | yes | Hex(64) new owner agent ID |
| `parent_domain` | string | no | Must match existing parent if supplied |
| `proposal_id` | string | yes | Hex of accepted gov_propose |
| `open_to_shared` | bool | no | If true, also writes `shared_domain:<name>` on-chain |
| `expected_owner_id` | string | app-v26: yes; earlier: omit | Hex(64) owner observed before proposing. The proposal and execution tx both bind it; consensus rejects if current ownership changed before execution. |

**Response** (HTTP 200):

```json
{"tx_hash": "<hex>", "purged_grants": 5}
```

`purged_grants` is parsed from the FinalizeBlock log. Previous owner's full grant chain-of-trust is wiped on transfer. The canonical new owner immediately receives owner-derived access; app-v26 does not require or emit a redundant self-grant, so a transfer does not depend on CEREBRUM holding the new owner's private key.

**Error behavior:** Unlike other endpoints, FinalizeBlock rejection messages are surfaced verbatim (not sanitized) so operators can diagnose `proposal not found`, `body mismatch`, `already consumed`, etc. (`domain_reassign_handler.go:162-195`)

**CEREBRUM transfer review (v12 preview):** Operator-only `GET /v1/dashboard/network/domain-transfer-review?domain=…` returns `{domain, owner: {id, name}, targets: [{id, name}]}` without caching. The owner comes from the exact domain on the ledger. Targets exclude the owner, Root and agents ineligible for app-v26 transfer. Multi-validator chains return 409. The explorer passes the reviewed owner's ID as `source_agent_id` on submission. A different current owner causes `409 owner_changed`, unless the chosen recipient already owns the domain. See `web/domain_transfer_review.go` and `web/reassign_handler.go`.

**CEREBRUM orchestration (v11.3; app-v26 CAS; v11.17.15 governed bulk retry):** The dashboard drives this whole agent-to-agent transfer from the Search page via `POST /v1/dashboard/network/reassign-domain-ownership`, commit-confirmed in strict order: `gov_propose(domain_reassign)` -> the sole validator's accept vote drives the proposal to `Executed` in-band -> this `DomainReassign` atomically flips the owner, records ownership history, purges unrelated grants, applies any shared marker, and consumes the proposal. The new owner's access follows directly from canonical ownership, so no target-key lookup or self-grant is required. At app-v26 the dashboard reads the canonical current owner, includes it as `expected_owner_id` in both the approved proposal payload and execution transaction, and consensus compares it immediately before transfer. A concurrent handover therefore fails instead of applying a stale operator confirmation. The server returns `{status:"ok", already_owned:true}` when a retry targets the owner that already controls the domain. Internally generated app-v20 governance proofs first use the fresher of host wall time and the latest committed CometBFT time. If an idle-chain FinalizeBlock rejects that proof as more than five minutes ahead, the rejected transaction mutates no state but commits a new clock; the server re-signs the exact request once at that committed time. The ±5-minute consensus window is unchanged. For an explicitly confirmed multi-domain transfer, CEREBRUM retries only the exact proposer-cooldown rejection, displays current/required block progress, and stops on every other error. This is necessary because personal chains intentionally emit no empty heartbeat blocks; each rejected proposal advances the existing 50-block cooldown without weakening it. The optional trailing wire field is admitted only from H+1; activation height H retains the historical encoding. It requires a single-validator node; a multi-validator chain returns HTTP 409 because the other validators must vote on the proposal. This is off-consensus orchestration only - each underlying step remains the same on-chain transaction, and memory authorship (`submitting_agent`) is never rewritten (`web/reassign_handler.go`; `web/rbac_signing.go`; `web/static/js/governance-retry.js`; `internal/abci/app.go`).

---

## 5. Orgs / Departments / Federation

### `POST /v1/org/register`

Register an organization. Calling agent becomes admin. `org_id` is deterministic: `hex(SHA256(agentID + name)[:16])`.
After app-v22, both REST preflight and consensus require the caller to be a
global `role=admin`; an ordinary agent cannot create an organization to
self-award TOP SECRET membership (`api/rest/org_handler.go`;
`internal/abci/app.go`).

**Request body:**

| Field | Type | Required |
|---|---|---|
| `name` | string | yes |
| `description` | string | no |

**Response** (HTTP 201): `{"status": "registered", "org_id": "...", "tx_hash": "..."}`

---

### `GET /v1/org/{org_id}`

Get org. Chain-authoritative from BadgerDB; description/created_at enriched from mirror.

---

### `GET /v1/org/by-name/{name}`

Look up orgs by name. Returns all matches (names are not unique on-chain). Empty result returns HTTP 200 with `{"orgs": []}`, not 404.

---

### `GET /v1/org/{org_id}/members`

List org members from chain; enriches `created_at` from mirror. Mirror-only rows (missing from chain) are silently dropped.

---

### `POST /v1/org/{org_id}/member`

Add agent to org. Admin only on-chain. After app-v22 the signer must also be a
global `role=admin`, closing the organization-membership clearance-escalation
path for restricted companions.

**Request body:**

| Field | Type | Required | Notes |
|---|---|---|---|
| `agent_id` | string | yes | |
| `clearance` | int | no | 0–4; defaults to 1 (INTERNAL) |
| `role` | string | no | `admin`, `member`, `observer`; defaults to `member` |

**Response** (HTTP 201): `{"status": "added", "tx_hash": "..."}`

---

### `DELETE /v1/org/{org_id}/member/{agent_id}`

Remove agent from org. Admin only on-chain.

**Response** (HTTP 200): `{"status": "removed", "tx_hash": "..."}`

---

### `POST /v1/org/{org_id}/clearance`

Change an agent's clearance within the org. Admin only on-chain.

**Request body:**

| Field | Type | Required |
|---|---|---|
| `agent_id` | string | yes |
| `clearance` | int | yes |

**Response** (HTTP 200): `{"status": "updated", "tx_hash": "..."}`

---

### `POST /v1/org/{org_id}/enroll-tokens`

Issue a single-use fleet-enrollment bearer for one exact node identity. Global Admin only; the org must exist on chain. Only the token's SHA-256 digest is stored. The plaintext is returned once and expires after 24 hours.

| Field | Type | Required | Notes |
|---|---|---|---|
| `node_label` | string | yes | Operator-facing name recorded with the enrollment |
| `role` | string | no | `member` or `observer`; tokens cannot grant org `admin` |
| `enrollee_pub` | string | yes | Exact 64-char hex Ed25519 public key permitted to redeem |
| `scope` | string | yes | Immutable policy scope established by this enrollment |
| `org_signer_pub` | string | yes | Org policy signer pinned as the enrollment trust root |
| `key_epoch` | string | no | Optional initial policy epoch pin |

**Response** (HTTP 201): includes `id`, `token`, `issued_at`, and `expires_at`. Treat `token` as a credential.

`GET /v1/org/{org_id}/enroll-tokens` lists active/revoked/expired metadata without plaintext. `DELETE /v1/org/{org_id}/enroll-tokens/{id}` revokes an unused token; revoking an already-redeemed token does not erase its replayable enrollment outcome.

---

### `POST /v1/org/{org_id}/enroll`

Redeem a bearer enrollment token. The request must be signed by exactly the token's `enrollee_pub`; a valid bearer held by another key is refused. The body carries `token`, a signed `first_policy`, and optional rotation `attestations`.

The first policy must match the token's org, scope, and pinned signer/epoch. Its rotation chain must be rooted at the pinned signer and valid at the current time. A successful redemption atomically records the consume marker, replayable result, and accepted-policy high-water mark in node-local SQLite. Concurrent first redemptions use compare-and-set, so one outcome cannot overwrite another.

HTTP 201 is a first redemption. Re-presenting the same token with the same enrollee key returns HTTP 200 with `"replayed": true`, including after the token expires or is revoked, because replay recovers an already-committed result without granting new authority. Another key, an unused expired/revoked token, or a conflicting enrollment returns an error.

---

### `POST /v1/org/{org_id}/policy`

Deliver a newer signed org policy to an enrolled node. Any authenticated caller may relay it; authority comes from the policy signature. The request body is capped at 256 KiB before decode (HTTP 413 when over). `sage.org-policy.v2` requires every `peer_allow_list` entry to be a 64-char lowercase hex agent key; a `sage.org-policy.v1` allow-list still verifies but grants no peering eligibility. The accepted policy body is stored with its high-water mark. Without rotation, the issuer key and `key_epoch` must match the accepted policy. Rotation requires an attestation chain rooted at the accepted signer, bound to this org, ordered by time, and valid at the request's current time.

The policy scope is immutable after enrollment. The accepted state persists the pinned root and complete signed rotation history, so predecessor policies remain verifiable during their overlap window and after restart. Strictly newer revisions are accepted unless another request changed the high-water mark concurrently; identical redelivery is a no-op; lower revisions are rollback errors; the same revision with a different valid signature is persisted as an owner-visible equivocation without overwriting the accepted policy.

---

### `GET /v1/org/{org_id}/policy`

Return the accepted high-water mark and verified policy body, whether it is
currently valid, the per-operation gate verdicts, and any durable equivocation
notice. The body exposes the pinned judge model/GGUF/blob digests,
`checks_version`, peer eligibility list, and retention values. This state is
node-local and never enters the consensus AppHash.

---

### `POST /v1/org/{org_id}/policy/equivocation/ack`

Node operator only (after app-v23, current Root or a current local Admin).
Durably acknowledge or dismiss one exact currently visible policy
equivocation. Body:

```json
{
  "conflict_digest": "<64 lowercase hex>",
  "resolution": "acknowledged",
  "note": "reviewed against the signed revision",
  "expected_revision": 0
}
```

`resolution` is `acknowledged` or `dismissed`; dismissal requires a note.
`expected_revision` is the acknowledgement `revision_id` previously observed
(zero when none). The write is compare-and-set against both the exact notice
digest and acknowledgement revision, so a newer conflict or concurrent operator
decision returns 409. An identical retry is idempotent and returns HTTP 200;
a first acknowledgement returns HTTP 201. The conflicting policy is never
accepted, and the accepted policy high-water mark is never changed.

`GET /v1/org/{org_id}/policy` retains the notice and adds
`equivocation_acknowledgement` with the exact disposition, operator identity,
note, timestamp, conflict digest, and monotonically increasing `revision_id`.
`equivocation_acknowledged` is true only when that acknowledgement names the
currently visible conflict digest.

---

### `POST /v1/org/{org_id}/roster`

Deliver a newer signed org roster (`sage.org-roster.v1`) to an enrolled node. Like policy delivery, authority comes from the signature. The roster signer must be currently authorized under the accepted policy's trust root and rotation chain (optional `attestations` extend it), and the roster `scope` must equal the accepted policy scope. The request body is capped at 2 MiB before decode (HTTP 413 when over).

Each embedded link card (`sage.org-link-card.v1`) must verify under its own `agent_pub`, and `agent_pub` and `chain_id` must each be unique. One bad card rejects the whole roster. A roster that carries a card at a lower `card_rev` than one already accepted for that agent is rejected whole. The same `card_rev` with different content is card equivocation: the roster is refused and a durable `card` notice is kept. Revision ordering matches policy delivery: newer is applied, identical redelivery is a no-op, lower is a rollback, and the same revision with different content is a `roster` equivocation. A roster never activates a federation link.

---

### `GET /v1/org/{org_id}/roster`

Return the accepted roster high-water mark, whether it is inside its validity window, the accepted roster body, and any durable roster/card notice. Node-local; never in the consensus AppHash.

### `POST /v1/org/{org_id}/card`

Mint (or re-mint) this node's own link card (`sage.org-link-card.v1`) for an org whose policy the node has accepted. Node operator only (after app-v23: the current Root or a current local Admin). Body: `card_rev`, `issued_at` (within 300 s of the node clock), `expires_at` (window ≤ 30 days) and `endpoint` (`https://host:port`, the same federation endpoint used for `HostCreate`; may be empty only when a p2p route is ready). `agent_pub`, `chain_id`, `ca_spki_pin` and the p2p peer id and routes are taken from local runtime state, never from the request, and the card is signed with the node's JOIN transport key. The request body is capped at 16 KiB before decode (413 when over).

The card shares the per-`agent_pub` card floor with roster delivery: a higher `card_rev` replaces, an identical retry is a no-op (signing is deterministic), the same `card_rev` with different content is card equivocation (409, durable notice, governance event), and a lower `card_rev` is refused (409). The write is bound to the exact accepted policy generation; a rotation in between returns 409. Returns 409 when the node is not enrolled in the org.

### `GET /v1/org/{org_id}/card`

Return this node's current card for the org (`card`, `card_rev`, `digest`, `current`) and any durable card notice, for roster builders. 404 when the node holds neither.

### `POST /v1/federation/join-overrides`

Store a Root-signed fleet JOIN override (`sage.join-override.v1`): `peer_agent_pub`, `peer_chain_id`, `reason` (≤ 512 B), `revision`, `issued_at`, `expires_at` (window ≤ 30 days), `root_credential_id`, `sig`. Authority comes from the signature, which must verify under this node's current Root credential (after app-v23 the committed CEREBRUM Root, before it the node operator key). The authenticated HTTP caller must be that current Root and the request must arrive through localhost; a node without a fleet `EnrollmentOutcome` receives 409. Per peer, a higher revision replaces (usage history is kept), the same revision and content is a no-op, and a lower revision or the same revision with other content is refused (400). An already-expired override is refused. The request body is capped at 16 KiB before decode.

On a fleet-managed node (one holding an org `EnrollmentOutcome`) a manual QR JOIN requires the peer's agent key to be eligible under every enrolled org's accepted v2 policy. It is checked on the host at the peer's join request, at approval and again under the agreement lease before the host's tx-33, and on the guest when the host's key arrives and again under the lease before the guest's tx-33. When the peer is not eligible, a current override for that exact peer key and chain id lets it through; it is re-verified against the current Root at every use, and each use is recorded. Nodes without an enrollment keep the existing JOIN behaviour.

### `GET /v1/federation/join-overrides`

List stored overrides with their usage history (last 256 uses plus `total_uses`) and a `status` of `usable`, `expired` or `not_current_root`. This operator surface requires the current local Root and a fleet-managed node; non-Root and remote callers receive 403, and a non-fleet node receives 404.

### `POST /v1/org/{org_id}/envelope`

Store this node's Root-signed owner link envelope (`sage.org-link-envelope.v1`) for an org whose policy the node has accepted: `org_id`, `org_root_key_id` (the accepted policy's root key), `scope` (the roster scope it covers), `allowed_domains` (≤ 64 tags of ≤ 512 bytes; `*` only alone; empty means trust-only links), `max_clearance` (0–4), `mode` (`ask` only), `revision`, `prev_digest` (empty at revision 1, else the stored envelope's digest), `issued_at`, `expires_at` (window ≤ 365 days), `root_credential_id`, `sig`. The signature must verify under this node's current Root credential; the authenticated caller must be that current Root and the request must arrive through localhost (403 otherwise). The first envelope for an org must be revision 1; a higher revision must chain `prev_digest`; the same revision and content is a no-op; the same revision with other content is refused with 409, a durable notice and a governance event; a lower revision is refused with 409. The write is bound to the exact accepted policy generation (409 on a rotation in between). The request body is capped at 64 KiB before decode. An envelope never activates a link: Phase B accepts only `ask`.

### `GET /v1/org/{org_id}/envelope`

Return the stored envelope, its `status` (`covering`, or `not_covering` with a `reason`: Root rotated, expired, org root changed, no accepted roster for its scope) and any equivocation notice. Node operator only. 404 when the node holds neither.

### `GET /v1/org/{org_id}/offers`

Compute this node's per-peer introduction offers for the org from the accepted policy, the accepted roster and the owner envelope. Node operator only. Returns `ready` (with a `reason` when an org-level precondition fails), the roster revision and digest, the envelope revision, and one row per roster peer with `role` (`host` = lower agent key), `state` (`offered`, `none`, `manual`, `in_flight`, `active`, `rekey_required`, `pause_required`, `paused`, `expired`), `reason`, `resumable` on a paused link that can reactivate without another tap, and, for an open offer, `kind` (`new` / `rekey`), the deterministic `offer_id`, `offered_at` and `expires_at` (72 h after this node first saw it). Listing records first sight of new offers; it never signs or broadcasts anything.

### `POST /v1/org/{org_id}/offers/{offer_id}/reoffer`

Restart the local 72 h window of an offer this node has already listed. Node operator only. 404 for an unknown offer id.

### `POST /v1/org/{org_id}/offers/{offer_id}/accept`

The owner accepts one open offer of kind `new` or `rekey`. The authenticated caller must be the current Root and the request must arrive through localhost (403 otherwise); the body is empty (capped at 1 KiB). The acceptance is stored bound to this node's current owner envelope revision and digest, and stops counting once a newer envelope is stored (accept again). Returns the `acceptance` and `handshake`: on the guest (the higher agent key) `started`, because accepting starts the intro handshake with the host; on the host `waiting_for_guest`. 404 for an offer this node does not list, 409 for an offer that is not open. The link or rekey activates only after both owners accepted: see `/fed/v1/intro/*` in the federation API reference.

### `GET /v1/federation/introduced-links`

Return `links` and `refusals`. Each link (newest first; optional `remote_chain_id`) includes its state, reason, evidence, terms and transition history. `refusals` lists the bounded stale-gate log for accepted sessions that did not activate because policy, roster, envelope, card or CA-pin state moved before activation; a refusal never creates a link row. Node operator only. The intro transcript and signed tx bytes are never echoed.

---

### `POST /v1/org/{org_id}/dept`

Register a department. `dept_id` is deterministic: `hex(SHA256(orgID + name)[:8])`.

**Request body:**

| Field | Type | Required |
|---|---|---|
| `name` | string | yes |
| `description` | string | no |
| `parent_dept` | string | no |

**Response** (HTTP 201): `{"status": "registered", "dept_id": "...", "tx_hash": "..."}`

---

### `GET /v1/org/{org_id}/dept/{dept_id}`

Get department.

---

### `GET /v1/org/{org_id}/depts`

List all departments in an org.

---

### `POST /v1/org/{org_id}/dept/{dept_id}/member`

Add agent to department.

**Request body:**

| Field | Type | Required | Notes |
|---|---|---|---|
| `agent_id` | string | yes | |
| `clearance` | int | no | defaults to 1 |
| `role` | string | no | defaults to `member` |

**Response** (HTTP 201): `{"status": "added", "tx_hash": "..."}`

---

### `DELETE /v1/org/{org_id}/dept/{dept_id}/member/{agent_id}`

Remove agent from department.

**Response** (HTTP 200): `{"status": "removed", "tx_hash": "..."}`

---

### `GET /v1/org/{org_id}/dept/{dept_id}/members`

List department members.

---

### `POST /v1/federation/propose`

Propose a bilateral federation agreement. At app-v22 the caller must be a
global admin and a member of the selected proposer organization.

**Request body:**

| Field | Type | Required | Notes |
|---|---|---|---|
| `proposer_org_id` | string | no | Exact caller membership to represent; omitted uses the legacy primary org |
| `target_org_id` | string | yes | |
| `allowed_domains` | []string | no | `["*"]` means all; empty denies after app-v22 |
| `allowed_depts` | []string | no | Empty/`["*"]` means unrestricted; otherwise exact forward membership is required |
| `max_clearance` | int | no | 0-4 ceiling; omitted defaults to 2, explicit 0 remains PUBLIC |
| `expires_at` | int64 | no | Unix timestamp; 0=permanent |
| `requires_approval` | bool | no | Legacy/informational; target approval is always required for activation |

**Response** (HTTP 201): `{"status": "proposed", "tx_hash": "..."}`

---

### `POST /v1/federation/{fed_id}/approve`

Approve a pending federation. At app-v22 the caller must be a global admin and
an exact member of the stored target organization.

**Response** (HTTP 200): `{"status": "approved", "tx_hash": "..."}`

---

### `POST /v1/federation/{fed_id}/revoke`

Revoke an active federation. At app-v22 the caller must be a global admin and
an exact member of either stored federation organization.

**Request body:** `{"reason": "..."}` (optional)

**Response** (HTTP 200): `{"status": "revoked", "tx_hash": "..."}`

---

### `GET /v1/federation/{fed_id}`

Get federation by ID.

---

### `GET /v1/federation/active/{org_id}`

List active federations for an org.

---

### Cross-chain peer Read/Copy control (Write reserved)

Current v3 JOIN establishes node trust only: the Manager accepts only the fixed
`{max_clearance:4, allowed_domains:[], mode:"exchange", direction:"both"}`
compatibility scope, and the browser sends exactly that
(`internal/federation/join_routes.go:75-91`, `257-280`, `730-740`,
`1051-1055`, `1126-1149`). Afterwards each node independently grants the
frozen peer Read and/or Copy over selected **existing** local domains. This is
mutable per-peer RBAC, not a reason to re-pair. The versioned Write member is
reserved but unavailable and must remain false in v11.9. The exact model and
peer-facing wire protocol are documented in
[`federation-and-brain-api.md`](federation-and-brain-api.md#trust-and-directional-peer-rbac).

The browser control plane is under `/v1/dashboard/federation/*`. Every route
below has the dashboard's stricter federation-operator gate (local
CEREBRUM operator or the exact node-operator signer), not merely ordinary
dashboard-agent auth (`web/federation_join.go:71-102`, `1021-1037`).

| Route | Request / response |
|---|---|
| `GET /v1/dashboard/federation/shareable-domains` | Returns `{"domains":[{"domain","memory_count","authority","can_share"}]}` from registered plus observed local domains. Optional `copy_sources` entries contain `chain_id` and `memory_count`. On app-v23 and later these count visible committed or challenged copies with matching origin bindings, even after revocation. They do not grant access. This route never creates a domain (`web/federation_permissions.go:47-161`, `194-229`). |
| `GET /v1/dashboard/federation/connections/{chain_id}/permissions` | Returns `sharing_version`, `local_permissions`, `local_legacy`, authenticated read-only `remote_permissions`, `remote_known`, and `remote_legacy`. With `?live=0`, it returns durable local state without probing the peer and therefore reports `remote_known:false`. Only with `live=0`, the local operator can supply `X-SAGE-Local-Topic` (percent-encoded domain). Optional `local_agent_review` echoes the topic and peer operator. Its `rule` is null for no matching owner export or contains `owner_agent_id`, optional `owner_name`, `max_classification` and `revision`. Missing review means unknown. With the topic and `live=0`, the additional `X-SAGE-Review-Owner` header requests the matching owner’s known `owned_topics` and `exclusions` within `local_agent_review`. A mismatch or unavailable scope returns 409. The topic list describes ownership, not per-record eligibility. This is a saved rule even during pause, not record-level authorization. See `web/federation_permissions.go:handleFedPermissionsGet` and `internal/federation/agent_exports.go:LocalAgentTopicRule`. |
| `PUT /v1/dashboard/federation/connections/{chain_id}/pause` | Send `{"paused":true}` to pause outgoing sharing or `false` to resume it. The response includes `sharing_version` and `opposite_pause_version` for the same rules with the other pause state. The requesting editor may advance only if its reviewed version matches the latter. See `web/federation_permissions.go` (`handleFedPause`). |
| `PUT /v1/dashboard/federation/connections/{chain_id}/permissions` | Full replacement body: `{"expected_version":"<sharing_version from GET>","permissions":[{"domain":"tii.work","read":true,"copy":false}]}`. Missing version returns 428 and stale review returns 412. Reload and review again; never automatically apply an old draft to a new version. Omitted domains are revoked; `[]` is explicit deny-all. Copy implies Read. Every enabled domain must already exist and be controlled by this operator. A `write:true` member is rejected with `400` because no consensus-bound federation ingress capability exists (`web/federation_permissions.go:408-437`, `463-506`). |
| `GET /v1/dashboard/federation/connections/{chain_id}/agent-exports` | List explicitly exported local agents for this pairwise federation. Each row is bound to the active peer operator, CA pin, policy epoch, CAS revision, classification ceiling, and optional owned-domain exclusions. Manual domain-only shares never create an exported identity. |
| `PUT /v1/dashboard/federation/connections/{chain_id}/agent-exports` | Operator-only CAS mutation of one exact active ordinary local agent using `agent_id`, `state` (`active` or `paused`), `max_classification`, `domain_exclusions`, and `expected_revision`. For active writes, first review `agent_owned_shareable_domains` from `GET /v1/dashboard/federation/connections/{chain_id}/pipe-contacts?live=0&agent_id={agent_id}` and send its `owner_review` (428 if missing, 412 if the connection, policy or topic list changed or the review cannot be verified). Pausing requires the revision but no review. An omitted ceiling defaults to Public (0). A separate direct domain grant can still allow broader access. Active export makes the agent's current owned domain tree readable remotely and exposes its messaging identity; pause removes both derived lanes immediately. Revoked rows are internal generation-retirement state and are not accepted from this dashboard route. |
| `GET /v1/dashboard/federation/connections/{chain_id}/agent-exposure` | Read this connection's messaging-discovery policy: which of this node's agents the peer may find by listing or by exact-name/id lookup. Returns `{mode, agent_ids, revision, configured}`; new and re-paired connections start with `mode: "none"` in the activation transaction. Legacy unconfigured links retain `mode: "all"` with `configured: false`. See `internal/store/sync_tables.go:ActivatePrivateSyncControl`. Discovery only: it grants no memory Read and authorizes no delivery. |
| `PUT /v1/dashboard/federation/connections/{chain_id}/agent-exposure` | Operator-only CAS replacement of that policy using `mode` (`all`, `selected`, or `none`), a complete `agent_ids` allow list, and `expected_revision`. `selected` requires at least one agent and every listed agent must be a currently eligible ordinary local agent; `all` and `none` carry no list. A stale revision, a mismatched agreement generation, or a retired generation returns 409 and never merges rosters. |
| `GET /v1/dashboard/federation/connections/{chain_id}/reader-restrictions` | List this SAGE's local per-agent exceptions to default federation Read. Absent/revoked means allow; rows are exact-binding, revisioned, and never positive cross-node grants. |
| `PUT /v1/dashboard/federation/connections/{chain_id}/reader-restrictions` | Operator-only CAS mutation for one active ordinary local reader using `agent_id`, `state` (`active` or `revoked`), `deny_all`, `denied_domains`, and `expected_revision`. Domain denies use symmetric subtree protection so a broad parent query cannot return a denied child. |
| `GET /v1/dashboard/federation/connections/{chain_id}/sync` | Returns `publish_domains`, `subscribe_domains`, `remote_publish_domains`, `remote_subscribe_domains`, revision state and an opaque `subscription_version` for the current pairing and local copy choices. |
| `PUT /v1/dashboard/federation/connections/{chain_id}/sync` | v3 accepts `publish_domains` and/or `subscribe_domains`; an omitted lane is preserved and an explicit empty lane is cleared. For “Save here”, send `{"subscribe_domains":[...],"expected_version":"<subscription_version from GET>"}`. A missing version returns 428; a stale review returns 412. Reload and review before changing choices. Publish-only changes do not require a subscription version (`web/federation_join.go:550-680`). |

Direct peer search excludes pending and admitted synchronized copies before selecting results, even within a shared domain. A direct grant does not authorize onward sharing of another network’s copies. Group delivery with verified origin and group consent is separate. See `internal/federation/server.go:handleQuery` and `internal/store/sqlite.go:SearchByText` and `QuerySimilar`.

Sharing groups are RBAC layered over existing trusted connections; membership
changes never create, revoke, or rewrite the pairwise connection beneath them.

| Route | Request / response |
|---|---|
| `GET /v1/dashboard/federation/groups` | Lists the local operator's active sharing groups, members, shared domains, delivery health, and `lifecycle_state`. A member removed by its owner and a fully dissolved owner group are omitted from the active list (`web/federation_join.go:1288-1515`). |
| `POST /v1/dashboard/federation/groups` | Creates an owner-controlled sharing group from `{"name":"..."}`. Members are added separately from already trusted SAGE connections (`web/federation_join.go:1240-1263`). |
| `POST /v1/dashboard/federation/groups/{group_id}/dissolve` | Owner-only, idempotent group deletion. It first persists a fail-closed `dissolving` barrier that stops group sharing and rejects new group mutations, then authors a signed terminal `member_remove` for each guest and retires the owner's active card. Partial failures remain visible/retryable as `dissolving`; offline guests can fetch their exact removal later. The endpoint does **not** modify `cross_fed`, `sync_control`, or direct `sync_domains`, so trusted connections and independent direct sharing remain intact (`internal/federation/sync_emit.go:202-292`, `internal/store/sync_group_tables.go:493-574`, `web/federation_join.go:1265-1287`). |

`POST /v1/federation/cross/{chain_id}/write` is a reserved compatibility route,
not an enabled peer capability. It requires the exact node operator, validates
the chain id, and returns `501` before parsing a `RemoteWriteRequest` or calling
the transport (`api/rest/federation_write_handler.go:11-25`). The separately
reserved `WritePeer` method returns `ErrRemoteWriteCapabilityUnavailable`
before agreement lookup or dialing (`internal/federation/remote_write.go:16-19`,
`41-45`). The peer-facing
`POST /fed/v1/write` is mounted behind peer authentication and likewise returns
an authenticated `501` without parsing or dispatching the body. Status never
advertises reserved `write-v1` (`internal/federation/remote_write.go:48-52`;
`internal/federation/server.go:282-315`).

An ordinary level-2 `AccessGrant` is agent/domain authorization usable through
the normal submit API outside a particular federation link. It is therefore not
a trust-bound A↔B Write permission. The current protocol keeps Write fail-closed until consensus
provides an ingress capability bound to the active ceremony generation, frozen
peer, domain, and exact submission. Tracked preview-era grants are revoked and
verified synchronously before `sage-gui` binds application listeners; an
incomplete cleanup aborts startup (`internal/federation/remote_write.go:10-19`;
`cmd/sage-gui/node.go`).

Copy is separately two-sided: the source must grant Copy and the receiver must
subscribe. The effective v3 path is source Copy ∩ source Publish ∩ receiver
Subscribe; neither Read nor trust silently enables retention
(`internal/federation/sync_outbox.go:351-428`).

### Signed directional sync and legacy compatibility (`/v1/federation/cross/{chain_id}/sync*`)

The Ed25519-authenticated `PUT/GET .../sync` routes require the exact node
operator. `PUT` accepts `domains`, `publish_domains`, and `subscribe_domains` as
presence-sensitive arrays, but never mixes the two models
(`api/rest/federation_handler.go:342-440`). On an active, frozen v3 connection:

- `domains` is rejected;
- either or both directional fields may be supplied;
- an omitted lane is preserved and an explicit `[]` clears that lane; and
- both the original host and guest may author their own local lanes
  (`api/rest/federation_handler.go:447-518`).

A true legacy v1/v2 link rejects directional fields and retains the old
host-controlled `{"domains":[...]}` rules. A v3 marker whose frozen binding is
not active fails closed rather than falling through to that legacy path
(`api/rest/federation_handler.go:520-576`). Fresh trust-only links use v3.

The v3 `GET` response returns local and remote Publish/Subscribe lanes plus the
local and remote policy versions/revisions. It includes the legacy
`sync_domains` alias only when the two local lanes are equal, so the alias never
misrepresents a directional policy (`api/rest/federation_handler.go:656-719`).

`GET .../sync/status` remains the operator observability surface for outbox
counts, rejected/pending rows, retry timing, anti-entropy state, peer consent,
and unsupported-peer status (`api/rest/federation_handler.go:578-654`).
Revocation purges policy/controller/outbox state and cached credentials/routes.
Domain Copy is SQLite-only; unsupported stores return `501` and the drainer is
a no-op.

---

## 6. Governance / Voting

### `GET /v1/governance/context`

Return the validator-and-chain binding for the next governance mutation. This
route is authenticated and restricted to the configured governance operator.
Current SDK and MCP clients call it immediately before every propose, vote, or
cancel request.

```json
{
  "validator_id": "<this-node-validator-id>",
  "governance_domain": "<64-lowercase-hex-chain-binding-or-empty>",
  "app_v20_active": true,
  "validator_active": true,
  "active_validators": [
    {"validator_id": "<validator-id>", "voting_power": 10}
  ]
}
```

Before app-v20, `governance_domain` is empty and clients retain the historical
mutation body. After app-v20, clients copy both identifiers into the following
request body before signing it. A mutation returns `409` when either value is
stale or belongs to another validator/chain; fetch the context again and
re-sign the complete request. Missing live validator/domain configuration is
`503`; a valid signer that is not this node's operator receives `403`.

`validator_active` and the bytewise-sorted `active_validators` roster are read
directly from the AppHash-covered `validator:*` records in BadgerDB on every
request. They are readiness/evidence fields, not caller-supplied authority. A
removed validator's still-running gateway therefore remains identifiable while
reporting `validator_active=false`, and operators can compare the exact
persisted IDs/powers with CometBFT's effective validator set after an H+2
transition or restart. An unavailable or malformed persisted roster fails the
authenticated context request with `503` instead of returning a guessed view.

The committed domain is
`SHA-256("sage/governance-delegation-domain/v20\x00" || chain_id)`, encoded as
64 lowercase hex characters. It is quorum-committed in the app-v20 upgrade
proposal rather than accepted from the HTTP caller.

### `POST /v1/governance/propose`

Submit a governance proposal. Broadcasts `TxTypeGovPropose`. Only the
configured governance operator may authorize this validator's proposal. The
gateway must also have the live CometBFT private-validator key; otherwise it
returns `503` before broadcasting. After app-v20, consensus binds every
proof-bearing proposal's exact operator-signed request — including same-key
envelopes — with an 8-byte `X-Nonce`, validator ID, chain domain, and ±5-minute
deterministic block-time window as the global-admin authorization,
while the outer validator remains the proposal actor and automatic voter. The
configured operator must therefore be a registered global admin before it can
authorize proposals; vote/cancel authorization does not require sharing that
admin key across validators.

**Request body** (`governance_handler.go:26-35`):

| Field | Type | Required | Notes |
|---|---|---|---|
| `validator_id` | string | app-v20 | Exact value from the immediately preceding `GET /v1/governance/context`. Omit before app-v20. |
| `governance_domain` | string | app-v20 | Exact value from the immediately preceding `GET /v1/governance/context`. Omit before app-v20. |
| `operation` | string | yes | `add_validator`, `remove_validator`, `update_power`, `domain_reassign`, `memory_domain_repair`, `sync_group_action`, `scope_action` |
| `target_id` | string | conditional | Hex validator pubkey for validator ops; operation key for other ops. May be omitted only when `scope_action` supplies `scope.scope_id`; otherwise it is required. |
| `reason` | string | yes | |
| `target_pubkey` | string | no | Hex Ed25519 pubkey, required for `add_validator` |
| `target_power` | int64 | no | Validator power for add/update ops |
| `expiry_blocks` | int64 | no | 0 = chain default |
| `payload` | string | no | Base64-encoded operation-specific body. For `domain_reassign`: base64(JSON `{domain, new_owner_id, parent_domain, open_to_shared}`). The executing `POST /v1/domain/reassign` tx must reproduce this payload byte-for-byte. For `memory_domain_repair` (app-v16, 2/3 quorum): base64(JSON `[{"memory_id","domain"}]`) — the backfill applies directly on proposal execution. Legacy `scope_action` callers may pass canonical binary `ScopeRecordV1`; mutually exclusive with `scope`. |
| `scope` | object | no | Preferred guided `scope_action` template: `{scope_id, revision, state, controller_validator_id, domains: string[], members: [{validator_id, assigned_weight, joined_revision?, active?}]}`. `scope_id` is one non-empty path segment (no `/`). The node sorts domains/members bytewise, defaults `active` to true and `joined_revision` to 1 only for revision 1, fixes both heights to zero, then encodes canonical `ScopeRecordV1`. |

For app-v20 scope formation, use the structured form rather than constructing
binary bytes (`governance_handler.go:105-113`, `scope/proposal.go:33-81`):

```json
{
  "operation": "scope_action",
  "reason": "form the research replica quorum",
  "scope": {
    "scope_id": "research-quorum",
    "revision": 1,
    "state": "active",
    "controller_validator_id": "<validator-id>",
    "domains": ["research"],
    "members": [
      {"validator_id": "<validator-id>", "assigned_weight": 1}
    ]
  }
}
```

Later revisions must provide every member's historical `joined_revision`; this
prevents a convenience client from silently rewriting roster history
(`scope/proposal.go:22-30`, `scope/proposal.go:50-68`). `payload` and `scope`
are mutually exclusive, and an explicit `target_id` must equal `scope_id`
(`governance_handler.go:170-204`).

**Response** (HTTP 200):

```json
{
  "proposal_id": "<deterministic-governance-id>",
  "tx_hash": "<tx_hash>",
  "status": "voting"
}
```

`proposal_id` is the deterministic ID recorded by the governance engine and is
the value required by the vote and cancel endpoints. It is distinct from
`tx_hash`, which identifies the CometBFT transaction. Governance mutations are
validator-gateway operations: the signed HTTP caller must be the configured
governance operator, while that node's validator key is the on-chain actor.
`status` is loaded from committed governance state after
`broadcast_tx_commit`; it can therefore already be a terminal state rather
than the example `voting`. It is `unknown` only for an embedded server without
an authoritative Badger governance store. A non-operator receives `403`; a
missing operator or live validator key receives `503`, with no broadcast.
Stale/mismatched app-v20 context receives `409` before broadcast. When a
Badger governance store is configured, an absent, malformed, or mismatched
proposal after commit is reported as `500` with the committed `tx_hash` called
out for operator inspection; it is never masked as `unknown`.

---

### `POST /v1/governance/vote`

Vote on a governance proposal. Only the configured local node operator may
authorize the local validator's vote; one operator cannot vote through another
validator's node. After app-v20, consensus verifies the exact
operator-signed vote request and its validator/chain context, but attributes
voting power only to the outer validator key. This node-local operator need not
be a global admin.

**Request body:**

| Field | Type | Required | Notes |
|---|---|---|---|
| `validator_id` | string | app-v20 | From the immediately preceding governance context response |
| `governance_domain` | string | app-v20 | From the immediately preceding governance context response |
| `proposal_id` | string | yes | From the propose response |
| `decision` | string | yes | `accept`, `reject`, or `abstain` |

**Response** (HTTP 200): `{"tx_hash": "...", "status": "recorded"}`

---

### `POST /v1/governance/cancel`

Cancel a pending governance proposal. The configured local node operator may
authorize cancellation by the local validator that proposed it. The same
`403` non-operator, `409` stale-context, and `503` missing-key/configuration
behavior applies. The node-local operator need not be a global admin.

**Request body:**

| Field | Type | Required |
|---|---|---|
| `validator_id` | string | app-v20 |
| `governance_domain` | string | app-v20 |
| `proposal_id` | string | yes |

**Response** (HTTP 200): `{"tx_hash": "...", "status": "cancelled"}`

---

### `GET /v1/scopes`

List canonical v11.9 scope heads in bytewise scope-ID order. Read-only and
restricted to the node operator or an administrator because the response
contains validator topology. Each record includes its current domain-separated
SHA-256 `revision_hash`, exact domain allowlist, pinned integer weights, state,
materialized consensus heights, pending scoped ballots, and validator-removal
blockers. `drain.blocking_validator_ids` is the operator's fail-closed checklist:
a validator cannot be removed from CometBFT until it has left every non-retired
scope and every ballot whose pinned roster contains it is terminal.

**Response** (HTTP 200): `{"scopes": [...], "count": 1}`

The local CEREBRUM UI reads the same canonical projection through
`GET /v1/dashboard/chain/scopes`. That dashboard route requires an
authenticated same-machine operator session; it is not a replacement signed
agents can use remotely. Browser code must not call `/v1/scopes` directly,
because a dashboard session cannot manufacture the Ed25519 request signature
required by the agent REST surface.

---

### `GET /v1/scopes/{scope_id}`

Return one canonical v11.9 scope head with the same shape as an entry from
`GET /v1/scopes`. Returns 404 when absent and fails closed if its immutable
revision audit anchor is missing. Scope IDs cannot contain `/`; clients URL-
escape the remaining path-segment characters. Node-operator/admin only.

---

## 7. Validator

### `GET /v1/validator/pending`

Memories awaiting validator votes.

**Query parameters:** `domain_tag`, `limit` (1–100, default 20)

**Response** (HTTP 200): `{"memories": [...]}`

Under app-v23, `limit` counts visible records. The built-in stores walk stable,
bounded pending-memory pages until that many live-authorized records are found
or the stream is exhausted; denied records and their count are not disclosed.

---

### `GET /v1/validator/epoch`

Current epoch validator scores (PoE weights).

**Response** (HTTP 200):

```json
{
  "epoch_num": 12,
  "block_height": 4400,
  "scores": [
    {"validator_id": "...", "accuracy": 0.91, "domain_score": 0.8, ...}
  ]
}
```

---

## 8. Embeddings

### `POST /v1/embed`

Generate a vector embedding via the node's local provider (Ollama or hash fallback). Use this to avoid running a separate embedder.

Ed25519 authentication is required. Once app-v23 is active, signature
possession alone is not enrollment: the signer must be an active, approved,
internally consistent local Member, Manager, or current-generation Admin.
Members and Managers retain signed REST access over a network listener; Admin
use remains localhost-only. Current and retired Root credentials, pending or
inactive agents, and arbitrary self-generated keys receive HTTP 403 before the
provider runs. Pre-app-v23 nodes retain the historical signed-key behavior.

`POST /v1/embed/personal` is a compatibility alias with the exact same handler
and authorization. It is not a separate unsigned browser endpoint.

**Request body:**

| Field | Type | Required |
|---|---|---|
| `text` | string | yes |

**Response** (HTTP 200):

```json
{"embedding": [...], "model": "nomic-embed-text", "dimension": 768}
```

Returns 503 if the provider is unavailable or the Ollama client has no free
slot for a new request. This route needs a vector, so it does not use the
optional submit timeout or queue work for repair.

---

### `GET /v1/embed/info`

Report the active embedding provider's capabilities. Clients use this to decide between vector query and FTS5 search paths (`embed_handler.go:47-81`).
It uses the same Ed25519 and app-v23 active-agent authorization as
`POST /v1/embed`, preventing unknown keys from probing provider, readiness, or
vault-derived routing state.

**Response** (HTTP 200):

```json
{"semantic": true, "provider": "ollama", "dimension": 768, "ready": true, "submit_embedding_authoritative": true}
```

When vault (at-rest encryption) is active, `semantic` is forced `true` even if no embedder is configured — FTS5 cannot index encrypted content, so callers must not route to `/v1/memory/search`.

`submit_embedding_authoritative: true` means `POST /v1/memory/submit` always
generates the stored vector with the node's active provider. Current MCP clients
therefore omit the older client-generated compatibility vector and avoid
embedding the same stored content twice. Older nodes omit this capability field;
clients preserve backward compatibility by generating and attaching a vector for
those nodes.

---

## 9. MCP Tokens / OAuth

### `POST /v1/mcp/tokens`

Issue a bearer token for MCP clients that cannot sign Ed25519 requests
(ChatGPT, Cursor, etc.). Ed25519 auth is required. Under app-v23 the issuer
must be the exact current committed CEREBRUM Root or an active
current-generation local Admin; the historical `agent.key` transport identity
does not retain issuance authority after Root handover.

The token plaintext is shown **once only**. Under app-v23, `agent_id` selects an
existing active approved ordinary agent whose exact private key is already in
the node's managed key inventory. Issuance fails without writing a token row if
either the consensus enrollment or local key is unavailable. It never creates
a new pending principal. The selected private key is AES-256-GCM sealed under
an HKDF-SHA256 key derived from the bearer plaintext and a per-row random salt,
whether optional ledger encryption is on or off. The bearer therefore executes
with exactly the selected agent's existing permissions; the authorizing
Root/Admin remains only the token owner/issuer. SQLite stores the bearer SHA-256
only as its lookup/fingerprint value; that digest cannot decrypt the signing
key. Authentication presents the plaintext transiently to unlock only its own
row, then downstream REST calls sign as the selected agent. Existing
vault-sealed keyed rows remain compatible: while unlocked, their next valid
bearer authentication atomically rewraps them into the transition-stable
bearer envelope. Until that one-time migration, a locked vault fails them
closed rather than falling back to Root.

**Request body:**

| Field | Type | Required | Notes |
|---|---|---|---|
| `name` | string | no | Human label, e.g. `chatgpt-laptop` |
| `agent_id` | string | yes | App-v23: the existing active approved ordinary agent to bind, whose exact key must be locally managed. Pre-v23: the node operator identity. |

**Response** (HTTP 201):

```json
{
  "id": "<uuid>",
  "name": "chatgpt-laptop",
  "agent_id": "<hex>",
  "token": "<base64url-32-bytes>",
  "created_at": "...",
  "use_hint": "Set Authorization: Bearer <token> on requests to /v1/mcp/sse or /v1/mcp/streamable. SAVE THIS TOKEN NOW — it is never shown again."
}
```

---

### `GET /v1/mcp/tokens`

List issued tokens as summaries (no token values returned).

**Response** (HTTP 200): `{"tokens": [{id, name, agent_id, created_at, last_used_at, revoked_at}]}`

---

### `DELETE /v1/mcp/tokens/{id}`

Revoke a token by ID. Idempotent.

**Response:** HTTP 204 No Content. 404 if `id` not found.

---

### OAuth 2.0 Endpoints (root-level, no `/v1/` prefix)

These support ChatGPT's MCP connector which requires a full OAuth 2.0 + PKCE
flow. Discovery, registration, public authorization entry, and token exchange
are network-facing and not subject to Ed25519 request auth. Consent itself is
not public: `/oauth/approve` is a localhost-only CEREBRUM route.

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/.well-known/oauth-authorization-server` | RFC 8414 discovery document |
| `GET` | `/.well-known/oauth-protected-resource` | RFC 9728 protected resource metadata |
| `POST` | `/oauth/register` | RFC 7591 Dynamic Client Registration (10 reqs/IP/hour) |
| `GET` | `/oauth/authorize` | Validate the DCR/PKCE request and redirect to an absolute loopback approval URL carrying only an opaque signed five-minute handoff |
| `POST` | `/oauth/authorize` | Compatibility entry; remote requests still receive only the loopback handoff and cannot submit consent |
| `GET` | `/oauth/approve` | Localhost-only consent page; resolves live Root/Admin authority and requires an unlocked CEREBRUM session when encryption is enabled |
| `POST` | `/oauth/approve` | Localhost-only, CSRF-bound, single-use approval; re-resolves live authority, binds the bearer to the selected existing active locally managed agent, then issues the authorization code |
| `POST` | `/oauth/token` | Exchange auth code for bearer (`grant_type=authorization_code` only) |

The `access_token` returned by `/oauth/token` is the same bearer accepted by `Authorization: Bearer <token>` on `/v1/mcp/sse` and `/v1/mcp/streamable`. Token lifetime is controlled by revocation (`DELETE /v1/mcp/tokens/{id}`), not expiry — `expires_in: 0` in the token response.

The authorization-code table persists neither raw credential. It indexes a
five-minute code by SHA-256 and seals the pending bearer with AES-256-GCM under
a domain-separated HKDF-SHA256 key derived from the unpersisted raw code and a
random per-row salt. The stored code digest, PKCE challenge, salt, and database
ciphertext cannot recover the bearer. Successful redemption atomically
consumes the code and wipes its delivery ciphertext and salt. Upgrade cannot
retroactively protect an already-copied legacy plaintext row, so app-v23
revokes its pending token, erases the row, and requires authorization to
restart.

The public handoff is an HMAC-authenticated opaque handle to process-local
state: it contains no OAuth parameters, agent roster, key, CEREBRUM session,
or bearer. It expires after five minutes and is consumed atomically by the
first valid approval POST. Expired, tampered, and replayed handles fail closed.
Pending handoffs are rate-limited per source and hard-capped at 2,048
process-wide.
The approval route checks the socket peer, `Host`, and forwarding metadata;
Cloudflare's generated ingress configuration does not expose it. Public-host
dashboard cookies are neither read nor required. With encryption off, the
same-origin loopback CEREBRUM browser approves as current Root; with encryption
on, it must also present a valid unlocked local session. Current Root/Admin
signatures work only on localhost, while retired Root and remote proxy
requests cannot reach consent.

---

## 10. Pipeline (Agent-to-Agent)

Async work routing between agents on this node or across an approved SAGE
federation connection. Agent-visible state remains off-chain and uses the same
SQLite-backed pipeline inbox in both cases; the transport outbox and replay
ledger are delivery machinery, not a second inbox. `PostgresStore` currently
exposes interface stubs that return "not implemented" and must not be described
as pipe support (`internal/store/store.go:548-643`,
`internal/store/pipeline_transport.go:39-109`).

Pipeline intent, payload, result, and the complete persisted agent proof are
vault-backed. A foreign request or result is never automatically journaled,
embedded, indexed as memory, written to Badger/AppHash, or treated as trusted
instructions (`internal/store/sqlite.go:6862-6869`, `:7150-7153`,
`internal/store/pipeline_transport.go:192-230`,
	`shouldAutoJournalPipeline`, `api/rest/pipe_handler.go:2173-2175`).

### `POST /v1/pipe/resolve`

Resolve a human-friendly target without sending any content or creating a
pipeline row. The MCP client calls this immediately before `send`, then signs
the exact returned destination (`api/rest/pipe_handler.go:47-126`,
`internal/mcp/tools.go:2108-2167`).

**Request:** `{"to":"exact local agent ID, display/registered name, provider field, #node/agent-prefix, or agent_id@chain"}`

**Response** (HTTP 200):

```json
{
  "to_agent": "<exact 64-hex agent id>",
  "to_provider": "",
  "source_chain_id": "<exact local chain for a federated target, otherwise empty>",
  "destination_chain_id": "<exact remote chain id, or empty for local>",
  "address": "<agent@chain for a federated contact>",
  "handle": "<#node/agent-prefix>",
  "display_name": "<sanitized remote label>"
}
```

Canonical agent IDs remain exact and never invoke friendly-name discovery.
Friendly labels match local display/registered/provider fields and federated
display or registered names exactly (case-insensitive); substring matches are
discovery-only. Arbitrary provider aliases are not inferred: a label must
match the saved metadata. Use `sage_find_agent` for named discovery or
`sage_directory(scope="local")` for exact local agent IDs. `to_provider` is a
retained compatibility field; the current resolver returns a concrete
`to_agent`, rather than a provider-addressed queue. A friendly label must
identify one caller-authorized target across local and federated scope.
Local/local, federated/federated, and
local/federated collisions return HTTP 409 with a bounded set of immutable
choices instead of selecting the first match. Consequently a display-name
rename changes that alias immediately while the immutable registered name and
`agent@chain` address continue to resolve to the same transport identity.
Federated
resolution is limited to the finite authenticated contact projection disclosed
by active peers. A qualified handle never falls through to a similarly named
local target. Unknown, stale, paused, unavailable, non-accepting, ambiguous, or
temporarily incomplete resolution fails explicitly.

An exact `agent@chain` address can use a contact previously verified for
the same sender while the agreement and policy binding remain valid. A
successful named directory lookup can save that contact before an outage.
An address alone does not establish permission. If the lookup returns 503,
repeat the lookup when the peer is online. Friendly handles and bare names
still require a live, complete peer scan
(`availableFederationConnectionForCaller`, `api/rest/federation_handler.go:1186`;
`knownRemoteMessageTarget`, `internal/federation/pipe_targets.go:523`;
`ResolveRemoteLinkedPipeTargetForCaller`, `internal/federation/v23_linked_messaging.go:1146`).

A previous encrypted legacy-status snapshot can also resolve an exact
address when that peer is offline, but only if its cache still matches the
active JOIN, CA, operator, policy epoch and policy revision. TLS, certificate,
authentication, HTTP, identity, malformed response and binding failures never
use this fallback
(`internal/federation/client.go:47-67,154-160`;
`internal/federation/pipe_targets.go:87-167,169-295`;
`internal/store/federated_pipe_contacts.go:49-195`).

A peer that explicitly lacks federated pipeline capability returns HTTP 501
`Peer update required`. Missing local SQLite federation storage returns
HTTP 503 `Local federated pipeline unavailable`; an incomplete peer scan
returns HTTP 503 `Federated agent lookup incomplete`. A local storage fault
is not evidence that the receiving peer needs an update
(`internal/federation/pipe_targets.go`, `resolveRemotePipeTarget`;
`api/rest/pipe_handler.go`, `writeRemotePipeTargetError`).

Both saved contacts and legacy snapshots are for local queueing only.
Before each delivery attempt, the durable outbox performs a fresh authenticated
resolution and requires the exact policy epoch, agreement, contact ID, contact
revision, agent, and chain to match. No intent or payload leaves this SAGE from
the cached snapshot alone (`internal/federation/pipe_outbox.go:585-641`).

A remote route is also bound to the **current local caller**: both resolve and
direct send recheck the caller's readable domain intersection against the
peer-authenticated contact domains. A local policy revoke therefore causes the
same non-enumerating `404 Unknown target` as an absent remote contact, even if
the address was resolved earlier (`api/rest/pipe_handler.go`).

### `GET /v1/federation/available?agent_name=...&peer_cursor=...`

Named ordinary-agent discovery merges two independently authorized,
metadata-only recipient projections. The legacy projection requires a current
caller-visible shared-memory domain. App-v26 additionally allows an exact
linked-reader messaging relation when the caller and remote recipient are
active ordinary non-Read-only agents, the linked guest and local group are
current, the agreement/policy generation is current, and the remote receiver
has enabled exact tuple consent. The linked result deliberately has no domain
basis and grants no memory authority.

The query is bounded to 512 UTF-8 bytes, at least two Unicode code points, 20
returned contacts per peer, and one bounded caller-authorized peer page. The response includes
`complete` and, while the public bounded scan horizon remains,
`next_peer_cursor`. A continuation is short lived, bound to the exact signed
caller/name/limit tuple, and reveals neither peer identifiers nor the number of
hidden agreements. Clients perform one page per call and must not auto-loop.
Before any remote request, the node removes agreements that have no local
caller-authorized domain or messaging edge; unrelated peer rows therefore do
not consume the outbound budget or affect pagination.
A linked result exposes only sanitized `display_name`, `registered_name`,
`provider`, and exact `agent_id@chain_id`; it never exposes relation bytes,
group IDs, consent revisions, roster totals/truncation, presence, delivery, or
read state. The internal `authorization_mode:"linked-v23"` discriminator says
only why the exact address was returned; its `available` and `accepting`
presence-shaped fields are always false and clients must not render a live
status from them. Both direct and relay transport use
`POST /fed/v1/pipe/linked/directory` behind peer mTLS/signature authentication.
Revocation returns the same empty projection as an absent name, and exact
`POST /v1/pipe/resolve` repeats live authorization before send
(`api/rest/federation_handler.go`;
`internal/federation/v23_linked_directory.go`).

### `POST /v1/federation/recall-plan`

Federated recall is an authenticated two-request protocol. A current client
must never construct the second request from cached agreement data or sign it
before obtaining this plan.

1. Sign and send a plan request containing the exact `domain_tag` and requested
   `federate_chains` (`["*"]` may be used only at this planning step).
2. The response expands the request to a finite `destinations` list and returns
   five pieces of signing state: `source_chain_id`, `agreement_bindings`,
   `query_challenges`, `authorization_models`, and
   `authorization_attestations`. `expires_at` tells the client when each
   challenge becomes unusable; `errors` reports peers excluded from
   `destinations`.
3. Build one of `POST /v1/memory/query`, `POST /v1/memory/search`, or
   `POST /v1/memory/hybrid` with `federated:true`, copy `destinations` verbatim
   to `federate_chains`, and copy all five signing-state fields verbatim into
   `federation_context`. Then sign that complete second body with a fresh nonce.

Plan request:

```json
{"domain_tag":"mynah-home","federate_chains":["*"]}
```

Complete plan response shape:

```json
{
  "protocol_version": 23,
  "source_chain_id": "chain-a",
  "destinations": ["chain-b"],
  "agreement_bindings": {"chain-b": "<binding-digest>"},
  "query_challenges": {"chain-b": "<single-use-challenge>"},
  "authorization_models": {"chain-b": "peer-export-v1"},
  "authorization_attestations": {
    "chain-b": {"eligible": true, "max_classification": 4}
  },
  "expires_at": {"chain-b": 1786071600}
}
```

The map entry itself is significant. A compatibility-plan entry for a legacy
peer has an empty authorization-model string and an explicit
`{"eligible":false,"max_classification":0}` attestation; omitting either map
entry does not mean legacy. It identifies an old client that failed to copy the
current signed tuple. Such a second request is stopped before peer fan-out with
`signed federation authorization tuple is missing or incomplete` and must be
re-planned and re-signed.

The version boundary is deliberately asymmetric. An old peer that cannot
complete current v23 planning appears in the plan's `errors` and is absent from
`destinations`; a current client does not downgrade the signed contract for it.
An old client talking to a current local node may receive a complete plan but
omit the newer authorization fields from its second signed body; the local node
rejects that omission and directs the client to re-plan. Updating the remote
peer is therefore not inferred from this particular error.

### `POST /v1/federation/contacts/authorize`

Local-only reauthorization for chain/domain contact scopes from an already
caller-filtered federated-contact projection. This route does not discover
agents or make a peer request; it exists so the MCP's brief in-memory recipient
cache honors a local RBAC or agreement-state change immediately.

**Request:** `{"contacts":[{"remote_chain_id":"chain-a","domain":"example.scope"}]}`
(at most 512 unique chain/domain pairs; each domain is at most 256 bytes).

**Response** (HTTP 200): `{"allowed_contacts":[{"remote_chain_id":"chain-a","domain":"example.scope"}]}`
— only the input scopes whose agreement is active/unexpired and whose domain the
signed caller may currently read. An unregistered caller receives 403;
malformed or oversize input receives 400.

### Operator dashboard event stream

`GET /v1/dashboard/events` is an operator-only browser SSE stream. It is not an
ordinary-agent messaging route and does not replace the signed
`GET /v1/messages/wake` catch-up stream. The dashboard client subscribes to the
following complete named-event vocabulary:

`remember`, `recall`, `forget`, `vote`, `consensus`, `agent`, `import`,
`update`, `governance`, `task`, `recovery`, `access`, `connectome`,
`reinstate`, `cocommit`, `search`, `hybrid`, `pipeline_send`,
`pipeline_complete`, `redeploy`, and `block`.

The GUI node emits `block` after commit with `data.height` (decimal string)
and `data.transactions` (number of included transactions). When available,
`data.block_hash` and `data.previous_hash` are uppercase 64-character hex
block IDs, and `data.block_time` is the UTC header timestamp (RFC 3339 with
up to nine fractional digits). The previous hash can be absent, including on
the first block. Older nodes emit only height and count. These fields do not
include transaction bodies, raw execution results or event attributes. The
transaction count alone does not imply successful execution.

A block with a valid hash and time may also include `data.proposal_changes`:
up to eight `{action, proposal_id}` pairs for successfully processed
`GovPropose`, `GovVote` and `GovCancel` transactions in block order. Actions
are `propose`, `vote` and `cancel`. This requires one result per transaction;
a missing or failed result cannot generate a link. `data.more_proposal_changes`
is true when further links were omitted. This list does not include implicit
votes or indicate a proposal’s final status. A local request and a block
notification can describe the same action (`cmd/sage-gui/dashboard_blocks.go`).

REST governance notifications identify
proposal actions via `data.action` (`propose`, `vote`, `cancel`;
`api/rest/governance_handler.go`). The dashboard also emits `propose` and
`vote` with `data.proposal_id` (`web/governance_handler.go`). The Explorer
uses the ID for an operator-requested `GET /v1/dashboard/governance/proposals/{id}`
and checks `proposal.proposal_id` before displaying the stored outcome. This
is a dashboard projection, not proof of activation at the current chain tip
(`handleGetProposal`, `web/governance_handler.go:64`; `GovProposal` in
[sqlite.go](../../internal/store/sqlite.go#L7649)).
A stored local operator note emits
`pipeline_send`, indicating queueing, not delivery (`web/handler_pipeline.go`).
Notifications are best effort. Reconnecting does not replay missed events.

These names describe events observable by the operator dashboard transport;
they do not promise a dedicated high-level visual treatment for every event.
Route-local message wake, MCP, and wizard SSE protocols are intentionally
outside this registry.

### Auxiliary workflow journal (current source)

`GET /v1/workflows/{uuid}` and `PUT /v1/workflows/{uuid}` require an exact,
fresh nonce-bound ordinary-agent signature, the post-v23 pipeline-agent boundary,
and concrete SQLite storage with an expected active vault. Actor identity comes
only from authentication. UUIDs must be canonical, lowercase, and nonzero.

PUT requires the three fields shown below; it additionally accepts one optional
`guard` object, described below. Existing three-field requests are unchanged:
```json
{"kind":"mesh_outbound","expected_revision":0,"payload":{"example":"untrusted auxiliary state"}}
```
Kinds: `mesh_outbound`, `mesh_inbound`, `public_proposal`,
`conversation_control`, `conversation_session`. Payload is strict JSON
at most 16384 bytes; duplicate/unknown outer fields and duplicate nested payload
keys are rejected. Revisions are exact JSON integers, not booleans, strings,
nulls, or floats. Zero creates; updates require exact current revision. The
maximum resulting revision is `9007199254740991`, so that value cannot itself
be used as `expected_revision`. Create replay is allowed only at revision 1
with byte-identical kind/payload; ambiguous updates require GET reconciliation.

Optional conversation revision guard:
```json
{"kind":"conversation_session","expected_revision":0,"payload":{"example":"untrusted auxiliary state"},"guard":{"record_id":"9726bde5-5f3d-49f0-b420-33a16875b59c","expected_revision":1}}
```
Omission means no guard; explicitly supplied `null` is invalid. The guard must
be an object with exactly `record_id` and `expected_revision`; duplicate keys
(including escaped aliases), unknown fields, and missing fields are rejected.
Its UUID must be canonical lowercase/nonzero, distinct from the target UUID.
Its revision is a canonical decimal JSON integer from 1 through
`9007199254740991` inclusive; booleans, null, quoted integers, fractions,
exponent notation, and negative zero are not accepted. The target revision
retains its existing stricter upper bound because a successful write increments it.

Guards are permitted only for `conversation_session` targets. The source is
looked up only under the authenticated actor and must decrypt/bind as
`conversation_control` at the exact requested revision. The guard check and
target CAS share one vault-protected SQL transaction; the control record is
not modified. Guard checks also apply to revision-1 create replays. Missing,
stale, other-actor-only, or wrong-kind control records produce 409 with no
target mutation; corrupted controls produce 503, never false absence. Invalid
guard shape/UUID/revision, self-guards, and guards on other target kinds produce
400. Locked or encryption-disabled storage produces 503. A guard checks a
revision, **not the meaning of consent fields or permission to submit memory**;
auxiliary payloads remain untrusted. This adds no batch write, suppression,
publication, canonical-proposal idempotency, or automatic retry operation.

The request-body bound remains 16896 bytes (16384 payload bytes plus 512 bytes
of envelope allowance), including any guard. SDKs must sign the full exact PUT
body including the guard, omit the field for unguarded requests, and preserve
the existing seven-field response shape. Do not send an actor ID in either
object. Conflicts and uncertain outcomes require explicit reconciliation;
GET of a target alone does not grant fresh dispatch authority after opt-out.

GET and PUT return HTTP 200 with exactly `schema="sage.workflow-journal.v1"`,
`agent_id`, `record_id`, `revision`, `kind`, `payload`, and
`trust="untrusted_auxiliary"`. There is no delete operation or send side effect.

`GET /v1/workflows` discovers only the caller's encrypted records, ordered by
UUID. Optional query fields are `after` (exclusive canonical UUID; empty/omitted
starts the scan) and `limit` (canonical integer 1–50, default 20). Duplicate or
unknown query fields, actor/kind filters, and GET bodies are rejected. Response:
```json
{"schema":"sage.workflow-journal.v1","items":[],"next_after":null,"has_more":false}
```
Items use the seven-field record shape. With `has_more=true`, `next_after` is
the last returned UUID. Corruption fails the page rather than producing partial
or false-empty results. Separate pages are not a consistent snapshot; concurrent
inserts before the cursor require a new scan.

Responses are `Cache-Control: no-store`. Invalid requests are 400, genuinely
absent caller-owned records 404, CAS/kind conflicts 409, size violations 413,
actor/node quota exhaustion 429, and locked/corrupt/unsupported storage 503.
The store seals actor/UUID/revision/kind/payload using the existing SAGE vault;
this is not canonical memory, verified foreign provenance, public approval,
history migration, or an E2E guarantee. No new key or activation is provided.
Sources: `api/rest/workflow_journal_handler.go`,
`internal/store/workflow_journal.go`, and routes in `api/rest/server.go`.

### Private original JPEG objects (current source, disabled by default)

`PUT /v1/private-media/{uuid}` and `GET /v1/private-media/{uuid}` require an
exact fresh nonce-bound ordinary-agent signature and the post-v23 active local
agent boundary. Root and pending agents cannot use this surface. Actor identity
comes only from authentication; UUIDs must be canonical, lowercase, and nonzero.
Query parameters and encoded-path aliases are rejected.

PUT signs the **original raw JPEG request bytes**, not JSON or base64. Require
exactly one `Content-Type: image/jpeg` and no `Content-Encoding`. The maximum
body is 2097152 bytes; only PUT on this exact canonical route receives the
2 MiB authenticated-body allowance. Other authenticated routes retain 1 MiB.
JPEG validation checks bounded headers (8-bit baseline/progressive, 1 or 3
components, at most 1920 by 1080), not raster decoding. Original bytes, including
embedded metadata, are preserved. PUT is create-only (implicit expected revision
zero); identical-byte replay returns the same metadata, while replacement of
the caller's existing object with different bytes returns 409.

PUT returns HTTP 200 with exactly six fields:
```json
{"schema":"sage.private-media.v1","agent_id":"<lowercase hex public key>","object_id":"<canonical UUID>","revision":1,"length":1234,"digest":"<lowercase SHA-256 of original JPEG>"}
```
After successful exact authentication, UUID validation, and backend binding,
responses carry `X-SAGE-Private-Media-Schema: sage.private-media.v1`, including
actual missing-object 404. An unknown-router 404 lacks this marker; it is not
evidence that a private object is absent. Unconfigured backend responses also
lack the marker.

GET requires an empty body and returns HTTP 200 raw `image/jpeg`, with the
original byte length in `Content-Length`, caller actor in `X-SAGE-Agent-ID`,
requested UUID in `X-SAGE-Media-ID`, and lowercase original-byte SHA-256 in
`X-SAGE-Media-SHA256`. It verifies authenticated row binding,
length, digest, and JPEG headers before exposing bytes. Another actor's object
is not visible. Every private-media response, including authentication errors,
has `Cache-Control: no-store` and `X-Content-Type-Options: nosniff`.

Invalid UUID/JPEG/query/body is 400; authentication/authority failures are
401/403; genuinely missing caller-owned objects are 404; conflicting bytes 409;
oversize 413; unsupported content type/encoding 415; actor/node quota exhaustion
429. Unconfigured, disabled, locked, corrupt, or unavailable storage and uncertain
free-space admission return generic 503, never a fabricated 404. Following an
ambiguous PUT failure, reconcile with GET or retry identical bytes under the same
UUID with a fresh signature/nonce; do not generate a replacement object ID.

`sage-gui` startup calls `Server.SetPrivateMediaStore` with an explicitly
configured `store.NewPrivateMediaStore` only when the operator's `private_media`
configuration enables it; otherwise the injected backend is nil. It uses the
existing SQLite store, explicit positive actor/node ciphertext-byte and object
quotas, a positive free-space reserve, and a native Linux/Darwin filesystem probe.
Enabled provisioning on unsupported platforms fails closed. See
`docs/PRIVATE_MEDIA_PROVISIONING.md` for the exact configuration and probe limits.
No HTTP configuration or autonomous activation exists; nil or
disabled injection fails closed. The probe runs outside vault/database locks;
its free-space observation is not a filesystem reservation. Bytes are sealed by
the existing SAGE vault before SQL persistence, with vault-write admission held
through commit. This auxiliary local storage is not canonical memory, foreign
provenance, E2E encryption, automatic history migration, or secure deletion.
There is no list/delete API, new key, key export, or plaintext file staging.

Sources: `api/rest/private_media_handler.go`, `api/rest/middleware/auth.go`,
`internal/store/private_media.go`, and routes in `api/rest/server.go`.

### Canonical local Messages service (v11.17)

The `/v1/messages` operations are one service over the existing
encrypted `pipeline_messages` rows. They do not create a second inbox. Every
route is inside the active-ordinary-agent boundary; Root is not a messaging
principal.

The advertised MCP messaging tools use `sage_message_send`,
`sage_inbox`, `sage_message_claim`, `sage_message_reply`, and `sage_message_status`.
Retained `sage_pipe` and `sage_pipe_result` calls are compatibility aliases;
they are not additional inboxes or a reason to bypass canonical errors.
`sage_find_agent` and `sage_directory` return caller-authorized addressing
metadata. Their results establish neither online presence nor delivery, claim,
or read state (`internal/mcp/tools.go`, `registerTools`, `toolFindAgent`,
`toolDirectory`).

| Route | Contract |
|---|---|
| `GET /v1/messages/storage` | Exact signed active ordinary agent; no-store, payload-free storage observation. See the strict response and security boundary below. |
| `POST /v1/messages` | Exact-local-agent send. Requires `to_agent`, `payload`, and a 1–256-byte caller-scoped `idempotency_key`; optional `intent` and `ttl_minutes` 0–1440. Omitted/0 is durable until handled; 1–1440 requests explicit expiry. Exact retry returns the original `message_id`; same key/different request is HTTP 409. |
| `GET /v1/messages/wake` | Exact-caller payload-free catch-up/SSE. Requires a 1–128-byte `consumer_id`; accepts `after_seq` or matching `Last-Event-ID`. Events use `id:<seq>` and data exactly `{version,seq,pending}`, where `pending` means unfinished canonical work (`pending` or `claimed`). If unfinished work remains at the supplied cursor, reconnect immediately replays that same sequence as state catch-up. One exact agent has one active consumer lease; same-consumer reconnect supersedes its stale stream, while a different live consumer receives HTTP 409. |
| `GET /v1/messages/wake-state` | Exact-caller lease-free payload-free snapshot returning exactly `{version,seq,pending}`. It reads the same durable unfinished-work state as the wake stream without acquiring, replacing, or releasing the live consumer lease; intended for short-lived host hooks that compare a monotonic cursor. |
| `GET /v1/inbox/activity-state` | Fresh exact-signed, payload-free snapshot returning exactly `{version,epoch,seq}`. `epoch` is an opaque 32-character database-incarnation fence: it survives process restart and backup restore, but a fresh database receives a different epoch so a preserved client cursor cannot suppress new cues after reinitialization. The per-agent sequence advances for newly created task-assignment notices and newly persisted replies. It is coordination to inspect, not unfinished work: it never changes `/v1/messages/wake` or `/v1/messages/wake-state`, whose v1 payload remains exactly `{version,seq,pending}`, and it never makes Stop block. |
| `GET /v1/messages/claimed-elsewhere` | Exact-caller payload-free coordination and recovery projection. Requires this runtime's 1–128-byte `claimant_session_id`; accepts `limit` 1–20 (default 5) and an optional opaque `cursor`. Returns the exact full `claimed_elsewhere_count` plus an oldest-first bounded `items` page, `limit`, `truncated`, and `next_cursor` only when more rows remain. Each item contains only `message_id`, its current `claimant_session_id` and `claim_revision`, `created_at`, optional `claimed_at`, `expires_at`, and `foreign`; sender/provider/chain identity, intent, payload, result, and content never cross this surface. The exact claimed-owner predicate includes still-actionable local, provider-addressed compatibility, and inbound-federated claims held by a different session and is not bounded by generic history's newest-100 window. |
| `GET /v1/messages/own-claimed-unfinished` | Exact-caller, exact-session passive visibility for local, provider-addressed compatibility, or inbound-federated work already claimed by this runtime. Requires `claimant_session_id`; `limit` defaults to 5 and is capped at 20. Returns a bounded `items` list, exact `count`, `limit`, and `truncated`. Rows are marked `already_claimed_by_you:true`; the route never claims, reclaims, acknowledges, refreshes, hands off, or changes wake/workflow state. Another session or agent receives no matching IDs or payloads. |
| `GET /v1/messages/inbox` | Passive oldest-first pending exact-recipient, provider-addressed, and inbound-federated inspection. Accepts limit 1–20 and an opaque cursor. Returns `{items,count,passive:true,has_more,limit,next_cursor?}`; it never claims, binds a session, acknowledges a read, or queues a receipt. Current foreign import authority is rechecked before content is returned. |
| `GET /v1/messages/{message_id}/inspect` | Passive exact recipient/provider inspection before acceptance. Requires the current runtime's `claimant_session_id`. Returns a pending request or a claim already owned by that same session; competing claims fail without content. Receipt-v2 requests include an immutable `claim_receipt_challenge`. |
| `PUT /v1/messages/{message_id}/claim` | Explicit exact acceptance. Requires `claimant_session_id`; receipt-v2 foreign claims additionally require the exact recipient's signed `claim_proof` over the supplied challenge at `PUT /v1/pipe/{message_id}/receipt/claimed`. Returns `item`, exact ID, claimed status, session, revision, and idempotent replay flag. Ownership and its session receipt are atomic; receipt-v2 also queues peer evidence in the same transaction. Same-session retries are idempotent; another session receives a conflict. No neighboring request is claimed. |
| `POST /v1/messages/receive` | Requires a 1–256-byte `receive_token`; optional limit 1–20 and opaque `claimant_session_id` up to 128 bytes. Claims and persists one exact ordered batch with session attribution. Same caller/token/limit replays that batch after a lost response; a different limit is HTTP 409. Replay metadata is retained for 48 hours and capped at 4096 tokens per agent: capacity returns HTTP 429, while a purged/incomplete exact batch returns HTTP 410 instead of claiming later work. |
| `PUT /v1/messages/{message_id}/claim-session` | Exact claimed recipient of inbound federated work only. Binds an unbound claim to one opaque MCP session; repeating the same bind is idempotent and a competing bind is HTTP 409. Retained pre-v11.18.24 claims are instead migrated to the explicit `legacy` fence and require handoff. |
| `PUT /v1/messages/{message_id}/handoff` | Exact fetched recipient only. Current clients send `from_session_id`, `to_session_id`, and the exact non-negative `from_revision` from passive history. For pre-v11.19.5 REST compatibility only, omitted `from_revision` defaults to 0; `sage_message_handoff` always requires it. The route atomically compare-and-swaps both source fences for one still-claimed local or inbound federated message and always returns the incremented `claim_revision`. A stale or A→B→A delayed fence is HTTP 409, so omission can transfer only an untouched revision-0 claim; repeating an already-applied transfer is idempotent. Session IDs coordinate runtimes sharing one agent identity and confer no authorization. No timeout or age-based auto-steal exists. |
| `POST /v1/messages/{message_id}/reply` | Exact fetched recipient only. MCP supplies its opaque `claimant_session_id`, which must still own the claim after any handoff. Local replies and federated compatibility dispatch are idempotent; different second results are HTTP 409. Federated session check, completion, result fingerprint, and return event commit atomically. A live provider-addressed compatibility claim returns typed HTTP 409 `https://sage.dev/errors/message-legacy-provider-compatibility-scope` only after proving the exact persisted claimant identity and matching claimant session; only that signal authorizes MCP's retained completion route. Canonical typed 404 remains an authoritative non-enumerating denial. |
| `POST /v1/messages/{message_id}/close` | Fresh exact-recipient nonce-bound signature; body `{reason, claimant_session_id}`. Reason is 1–1,024 UTF-8 bytes. Closes pending exact-recipient messages directly, or claimed local/federated/provider messages only for their current session. Returns `{message_id,status:"completed",completion_kind:"closed_without_reply",reply_sent:false,idempotent_replay}`. Identical recipient/reason retries replay; a changed reason or prior terminal outcome is HTTP 409. Clears pending and unfinished work while retaining history. Creates no reply, read receipt, or federation event. Foreign closure stays on the receiving node. Missing/unauthorized messages are non-enumerating HTTP 404. Source: `api/rest/message_close.go` (`Server.handleMessageClose`), `internal/store/message_close.go` (`SQLiteStore.CloseMessage`). |
| `PUT /v1/messages/{message_id}/read` | Fresh nonce-bound exact-recipient signature. The message must already have been returned to that caller by canonical receive. Same acknowledgement is idempotent. |
| `PUT /v1/messages/read-batch` | One fresh exact-recipient request acknowledges 1–20 already-fetched exact message IDs. Every item is authorized independently and returns `confirmed` or a generic per-item failure; one failure never rolls back independent successes. Exact replay is idempotent. |
| `GET /v1/messages/{message_id}/status` | Exact sender only, payload-free metadata projection. Returns independent transport/read/workflow state and never decrypts content/proofs. |
| `GET /v1/messages/replies/{reply_event_id}/status` | Exact federated replier only. Returns payload-free outbound result-event transport state. It is not another inbox request and exposes no original-message workflow/read status or result content. |

#### Storage observation and encrypted send admission (current source)

`GET /v1/messages/storage` returns exactly:

```json
{
  "schema": "sage.message-storage.v1",
  "instance_id": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
  "agent_id": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
  "encryption_expected": true,
  "vault_active": true,
  "vault_generation": "1",
  "stable": true,
  "canonical_send_idempotency": true,
  "encrypted_send_admission": true
}
```

IDs are lowercase 64-hex strings; generation is a canonical uint64 decimal
string. All flags are booleans. `agent_id` is the authenticated caller;
`instance_id` is randomly bound to this server/store instance, not a chain ID or
durable identity. The route requires exact signed admission, emits
`Cache-Control: no-store`, and returns 503 when the supported store/protocol
observation is unavailable. Missing routes/fields are not positive evidence.
The operator must separately authenticate and pin the endpoint to its chain.

`POST /v1/messages` additionally accepts optional strict boolean
`require_encrypted_storage` (omitted/false preserves existing behavior). True
requires supported SQLite encrypted admission: encryption must be expected
and the vault active while the vault-publication read lock spans canonical
send/idempotency handling. Unsupported or unavailable encrypted admission is
503; invalid/non-boolean/duplicate flag values are 400. A prior metadata read
alone does not close the race; clients requiring this property must check the
advertised capability and send the flag. Never assume an older server enforces it.

These are source contracts, not deployment/activation evidence, an audit or
migration of historical plaintext messages, or a recipient-only E2E guarantee.
Sources: `api/rest/message_storage_status.go:handleMessageStorageStatus`,
`api/rest/messages_handler.go:handleMessageSend`, and
`internal/store/message_storage_status.go:SendEncryptedLocalMessage`.

Deprecated exact-local `GET /v1/pipe/inbox` and explicit
`PUT /v1/pipe/{pipe_id}/claim` use the same session-aware claim transaction as
canonical Messages. Each exact-local path atomically changes the pending row to
claimed and creates its session receipt, so a crash cannot commit ownership
without the recovery fence. This retained pipeline surface is SQLite-only;
PostgreSQL does not implement `PipelineStore`. Provider-only and federated
paths keep their separate receipt rules.

Claimed local items returned by `POST /v1/messages/receive` keep the persisted
`from_agent` and `from_provider` fields unchanged and add response-only
`from_display_name` and `from_registered_name` from the local agent directory.
One bounded metadata-only query deduplicates exact agent IDs within the page and
never invokes the derived memory-count projection. These names are presentation
metadata, not authorization principals; clients must use `from_agent` for
attribution and reply by the returned `message_id`. `from_registered_name` is a
saved registration value for current rows. For legacy rows that never stored
one, it intentionally matches `GetAgent` by using the current display name as a
compatibility fallback; clients must not treat that legacy value as immutable
registration history. A directory miss never hides claimed work. A batch-query
failure retains the bounded exact-agent compatibility lookup.

Every operation requires a fresh nonce-bound request signed by the exact active
ordinary agent, including send and sender status. Unauthorized and nonexistent
exact message IDs use the same generic 404 shape. Admin,
Root, node-operator, recipient, or a replacement identity cannot inspect a
sender's status. A local insert reports `transport_status:delivered` because
the addressed inbox row is durable on the same SQLite transaction boundary.
`read_status:confirmed` is only exact addressed-recipient evidence; it is not
presence, comprehension, or action.

The claimed-elsewhere projection is diagnostic and passive, not automatic lease
expiry. It changes no claim, receipt, wake, or workflow state. Its cursor is an
opaque, URL-safe encoding of the exclusive `(created_at,message_id)` keyset;
copy `next_cursor` exactly until `truncated:false`. Invalid limits or cursors are
HTTP 400, and a truncated response never omits `next_cursor`. The exact count is
recomputed for each page and may change if work is concurrently handed off,
completed, or expires; the cursor orders the rows rather than freezing a
snapshot. A new runtime must use the compare-and-swap handoff only after
deciding the prior session is dead or stale; it must not steal a claim from a
live worker. Generic `/v1/pipe/history/inbox` remains unchanged and must not be
used as proof that every counted claim is reachable within its newest 100 rows.

A fresh canonical local pending insertion also advances that exact recipient's
durable monotonic wake sequence in the **same SQLite transaction** as the inbox
row and idempotency binding. Exact send replay advances nothing. For the same local
sender, exact recipient, request and idempotency key, retrying across
`POST /v1/messages` and `POST /v1/pipe/send` returns the original ID under
the route’s `message_id` or `pipe_id` field. It does not generate a second
dashboard activity event (see `TestMessageRetryAcrossRoutesKeepsOneActivity`
in `api/rest/pipe_send_wake_test.go`). The signed
`GET /v1/messages/wake` route first catches up from that durable state, then
uses a bounded process-local broker for new sequences. A crash between commit
and broker publication therefore loses no wake: reconnect with `after_seq` or
`Last-Event-ID` observes the durable sequence. Wake `pending` remains true for
both claimable and claimed-but-unfinished canonical rows. When unfinished work
still exists at an equal cursor, reconnect replays that same sequence instead
of sleeping; the replay is state catch-up and does not invent a new admission.
Heartbeats are SSE comments;
slow consumers have a one-sequence coalescing buffer and bounded writes. Wake
state reads never claim, acknowledge, read, or decrypt a message and never
assert delivery, presence, attention, or workflow progress. See
`internal/store/messages.go` (`SendLocalMessage`, `GetMessageWakeState`) and
`api/rest/message_wake.go`.

Successful new local admission may invoke a best-effort HTTP MCP SSE wake-up
for already-connected sessions authenticated as the exact `to_agent`. The
additive JSON-RPC method is `notifications/sage_message` and its params contain
only `message_id`, `from_agent`, and `sent_at`. A missing/full stream never
fails the send, does not alter any message state, and is not evidence that a
recipient is online. Stdio and Streamable HTTP have no server-push contract.
This compatibility notification is separate from the durable ordinary-agent
Wake Bus above and does not use its sequence or consumer lease.

A recorded federated reply returns its immutable `reply_event_id` and the
current retained `reply_status`/`transport_status`: `queued`, `delivered`, or
`failed`. Identical retries preserve that state and never imply a terminal event
was requeued. A retained `last_error` is explicitly untrusted diagnostic data.
That ID names the already-existing signed result outbox
event; it does not create a duplicate message. Only its signing replier can use
the reply-status route, and unrelated/missing IDs share the same generic 404.

A federated reply stays deliverable for seven days after the proof that signs it
(`federation.PipeEventResultLifetime`), which is also its retained outbox
deadline. The destination re-derives that window from the signed proof and admits
the legacy 24-hour window as well, so a peer that has not adopted the longer one
can still return results. If a destination refuses a reply with the generic
`invalid pipeline agent proof` refusal, the sender narrows that one pending event
to the legacy window and retries once before reporting a terminal failure.

The canonical same-node Messages routes remain separate from the
capability-gated federated receipt-v2 surface. A negotiated imported pipe adds
these payload-free routes:

| Route | Caller and meaning |
|---|---|
| `GET /v1/pipe/{pipe_id}/receipt/challenge/{kind}` | Exact imported-message recipient fetches the immutable body for `kind=claimed|read`. |
| `PUT /v1/pipe/{pipe_id}/receipt/{kind}` | That exact recipient submits the challenge unchanged under a fresh nonce-bound signature; `kind=claimed` also requires the local 1–128-byte `X-SAGE-Claimant-Session-ID` header so claim, session fence, and evidence queue commit atomically. Returns local `receipt_status:queued`. |
| `POST /v1/pipe/receipts/challenge-batch` | Fetches 1–40 (`claimed`/`read`) immutable challenges for at most 20 imported messages in one local request. Per-item readiness/rejection is independent and no content or state transition is exposed. |
| `PUT /v1/pipe/receipts/batch` | Records 1–40 independently signed exact-event proofs in request order. Every `claimed` item requires its local 1–128-byte `claimant_session_id`, committed atomically with the claim and evidence queue. A failed claim suppresses that message's read event; other messages retain independent partial success. This aggregates transport only—the peer-verifiable per-event proof is unchanged. |
| `GET /v1/pipe/{pipe_id}/receipt` | Exact original sender reads the payload-free independent evidence projection. |

An imported inbox row advertises `receipt_protocol_version:2` only when both
peers negotiated `federated-pipeline-receipts-v2`; absent/zero means the legacy
path. Federation keeps three independent facts:

- `transport_status:delivered` is the remote SAGE operator's authenticated
  acknowledgement that it durably admitted the message. It is not evidence
  that the recipient was online or saw it.
- `claim_status:confirmed` and `read_status:confirmed` require a fresh
  nonce-bound signature by the exact addressed recipient over that recipient's
  exact retained message action. Read means fetched and acknowledged, never
  comprehension, agreement, execution, or completion.
- terminal failure/expiry/revocation is an independent monotonic dimension. A
  message can terminate without being read; peer timestamps are evidence
  metadata and never order authority.

Only the exact original sender may query the payload-free federated projection.
Recipient, unrelated agent, Manager, Admin, Root, operator, and nonexistent IDs
share generic non-enumerating behavior. Peers negotiate
`federated-pipeline-receipts-v2`; v1 peers and historical rows without the
generation-bound v2 binding remain explicitly `unsupported`/`unconfirmed`.
Upgrade migration never invents delivery, claim, or read evidence.
The retained `sage_pipe` alias delegates exact local sends to the canonical
Messages service with a fresh internal idempotency key per invocation; callers
that need lost-response replay use `sage_message_send` with their own key.
Local send fallback requires a definitive route-not-found from an older node.
`sage_inbox` inspects pending messages passively and also exposes
compatibility work. Local completion through `sage_pipe_result` uses canonical
reply first; the exact typed provider-compatibility signal also permits its
retained completion path. Generic conflicts, transport errors, and canonical
typed 404 denials do not permit that fallback. Federated completion has its own
signed pipe result path. Passive pipe history remains unchanged
(`internal/mcp/tools.go`, `toolPipe`, `toolInbox`, `toolPipeResult`,
`isLegacyMessagesRouteNotFound`, `isLegacyProviderCompatibilityScope`).

---

### `POST /v1/pipe/send`

Send a pipeline message to another agent or provider.

**Request body:**

| Field | Type | Required | Notes |
|---|---|---|---|
| `to_agent` | string | no* | Exact agent_id (* one of to_agent or to_provider required) |
| `to_provider` | string | no* | Legacy local routing: an exact provider field addresses its shared inbox; a local agent-name fallback can resolve to `to_agent`. Use `/v1/pipe/resolve` first to address one exact recipient. |
| `source_chain_id` | string | for federation | Exact local chain returned by `/v1/pipe/resolve`; source-node binding inside the signed agent proof |
| `destination_chain_id` | string | no | For a federated send, the exact chain returned by `/v1/pipe/resolve`; requires exact `to_agent` and empty `to_provider` |
| `intent` | string | no | Human description of the work |
| `payload` | string | yes | Arbitrary content |
| `ttl_minutes` | int | no | 0–1440. With `idempotency_key`, omitted/0 is durable until handled; without a key, the legacy route defaults omitted/0 to 1440 minutes. Values 1–1440 request explicit expiry. |
| `idempotency_key` | string | no | Caller-scoped 1–256-byte token. Exact retry returns the original row; reusing the key for different content is HTTP 409. Omit only when replay protection is not required. |

Python sync/async `pipe_send(..., idempotency_key=...)` exposes this existing
field without automatic retries; omitted/`None` leaves the legacy body unchanged.
Direct legacy `to_provider` routing differs from the MCP resolver: when the
field matches a local provider, it remains a shared provider inbox, claimable
by any matching active agent. It does not select one agent or require that the
provider be unique. Arbitrary provider aliases are not inferred. To address
one recipient, call `POST /v1/pipe/resolve`, then sign its returned exact
`to_agent` and, for federation, `source_chain_id` and `destination_chain_id`.
MCP clients can discover those exact addresses with `sage_find_agent` or
`sage_directory` (`api/rest/pipe_handler.go`, `handlePipeSend`,
`handlePipeInbox`; `internal/mcp/tools.go`, `toolPipe`).

For federated exact-agent sends, `handlePipeSend` uses
`SQLiteStore.SendFederatedMessage` to atomically persist the original message,
transport event, and sender-scoped idempotency binding. This is not a radio
endpoint or proof of remote delivery; provider-addressed routing does not gain
the canonical exact-agent idempotency guarantee.

For a local send, the target must be registered here. For a federated send,
call `/v1/pipe/resolve` first and sign its exact `source_chain_id`, `to_agent`,
and `destination_chain_id`. Friendly `#node/agent` aliases are rejected by the send
route itself so a display alias cannot be rebound after signing
(`api/rest/pipe_handler.go:161-213`). A remote send also requires a fresh
nonce-bound Ed25519 agent proof; bearer-only and legacy nonce-less identity
cannot cross the federation edge. It additionally repeats the caller/domain
intersection check described above, so a copied resolve response cannot bypass
local policy (`api/rest/pipe_handler.go`).

For an exact local recipient, both keyed and unkeyed admissions insert the
`msg-*` row and advance that recipient's durable wake sequence in one
transaction. Keyed sends use `SendLocalMessage` (`internal/store/messages.go:363-441`);
unkeyed sends use `AdmitLocalMessage` (`internal/store/messages.go:442-478`). The route publishes
the returned non-zero generation only after commit. A backend without that
atomic canonical capability returns HTTP 501 before insertion
(`handlePipeSend`, `api/rest/pipe_handler.go:656-1070`). Provider-only and
federated rows do not allocate an exact-local wake sequence.

**Response** (HTTP 201 fresh; HTTP 200 exact keyed replay):
`{"pipe_id":"msg-<uuid>","status":"pending","expires_at":"...","destination_chain_id":"<remote chain or empty>","idempotent_replay":false}`.
An exact keyed replay returns the original `msg-*` row with
`idempotent_replay:true`, does not advance the durable sequence, and does not
publish a second wake.
For a remote send, `pending` means durably queued for delivery; it does not claim
that the peer or agent has already received the work. An exact address
verified for this caller or resolved from a matching legacy snapshot can be
accepted locally during an outage. Delivery waits for the peer to return and pass
the fresh live authorization preflight above.

**Size caps → HTTP 413.** `payload` is capped at 256 KiB and `intent` at 8 KiB (`MaxPipeContentBytes`/`MaxPipeIntentBytes`, `internal/store/store.go:864-866`). The REST handler fast-fails an over-cap request with **413** before the store write; the store enforces the same caps at the `InsertPipeline` chokepoint (`internal/store/sqlite.go:6854` declaration, `:6856` payload, `:6859` intent) as defense in depth, mapping `ErrPipePayloadTooLarge`/`ErrPipeIntentTooLarge` (`store.go:891-893`) to 413.

**Open-message quota → HTTP 429.** A single verified agent identity may hold at most 256 non-terminal (pending or claimed) TTL-bound pipeline rows, while durable canonical Messages have a separate 1,024-row ceiling (`MaxOpenPipesPerAgent`/`MaxOpenDurableMessagesPerAgent`). A durable row is one whose `expires_at` is more than 48 hours after `created_at`, including the canonical 100-year default; the split prevents the legacy transient-pipe cap from permanently wedging a sender whose durable outbox cannot age out. A node caps 10,000 non-terminal rows across all requesters (`MaxOpenPipesGlobal`). Index-backed COUNTs and INSERT run under the same write critical section, so parallel sends cannot race past any cap. Over-quota inserts are rejected as **429** with problem type `https://sage.dev/errors/pipe-quota` (`ErrPipeQuotaPerAgent`/`ErrMessageQuotaPerAgent`/`ErrPipeQuotaGlobal`), keyed on the Ed25519-verified `from_agent`, not the spoofable rate-limit header. Transient-pipe and global quota refusals include `Retry-After: 5`; durable-message exhaustion omits `Retry-After` because waiting alone cannot free it — a recipient must reply or close open work first.

Federated admission additionally caps one authenticated source chain at 1024
open imported rows (`MaxOpenPipesPerPeer`, `internal/store/store.go:882`;
`internal/store/sqlite.go:6910-6919`).

Deprecated `pipe-*` rows are reaped independently: pending or claimed rows older than 48h are force-expired regardless of their stamped TTL (`ExpireStalePipelines`, wired into the 5-minute sweep plus a boot one-shot), and terminal rows purge 24h after creation. Canonical `msg-*` rows are excluded: omitted/zero TTL remains actionable until handled and canonical history stays queryable.

---

### `GET /v1/pipe/inbox`

Passive pending-message inspection, using the same paged store projection as
`GET /v1/messages/inbox`. This route no longer auto-claims returned items.

**Query parameters:** `limit` (1–20, default 5), `cursor` (the exact opaque
`next_cursor` returned by the preceding page).

**Response:** `{items,count,passive:true,has_more,limit,next_cursor?}`.
Items retain exact sender/recipient provenance, presentation metadata, and the
REST trust boundary. Imported content is returned only after current foreign
authorization is revalidated. No session binding, read acknowledgement, claim,
or receipt is emitted. Repeating inspection cannot consume a request or hide
it from another session. Claim an accepted exact request explicitly with
`PUT /v1/messages/{message_id}/claim`.

---

### `GET /v1/pipe/history/inbox` and `GET /v1/pipe/history/outbox`

Passive retained pipeline history for the authenticated participant. `inbox`
returns records addressed to the caller; `outbox` returns records the caller
sent. Both include `pending`, `claimed`, `completed`, and `expired` records
while the ordinary transient pipeline retention policy still preserves them.
They never claim, acknowledge, re-queue, or otherwise mutate a row.

**Query parameters:** `limit` (1–100, default 20)

**Response** (HTTP 200): `{"items":[...PipelineMessage],"count":N}`. A
claimed or completed record remains retrievable by the addressed recipient;
claiming changes work ownership and receipt state, not message visibility.
For provider-routed work, every matching provider agent may see a `pending`
record, but once it is claimed only the successful claimant sees that retained
provider-routed history. A sender's outbox contains only rows originated on
this SAGE, preventing a foreign imported sender ID from colliding into local
history.

Local history rows carry the same additive current display/registered-name and
exact-agent provider metadata as the active inbox. The immutable agent IDs remain authoritative,
and provider-addressed rows retain `to_provider` as their routing/claim
selector. No message row or provider field is rewritten, and no historical
migration is required.

Each row carries separate response-derived `payload_authority:"request_only"`
and, when present, `result_authority:"data_only"`; payloads and results remain
untrusted agent content. These local workflow states are not a federated
delivery/read receipt. Terminal records still purge under the existing
retention sweep; use durable memories or task records for information that must
outlive that window (`api/rest/pipe_handler.go`; `internal/store/sqlite.go`).

---

### Task assignment and agent notices

`POST /v1/dashboard/tasks` takes JSON `content` and optional `domain` (default `general`). It adds the `[TASK] ` prefix if missing. The v12 preview returns `201` with `memory_id`, `submitting_agent`, `domain` and `task_status: "planned"`. Planned describes the work, not ledger confirmation: standalone storage can still be proposed. A definitive network rejection returns `502 task_not_created`. For `502 task_commit_unconfirmed` or `503 task_author_unconfirmed`, use the returned ID to check `GET /v1/dashboard/tasks/{id}/ownership?card=true` rather than resubmitting. The explorer checks the committed card against the ID, submitting agent, domain and prefixed content (`web/handler.go:handleCreateTaskDashboard`, `web/task_ownership.go:handleTaskOwnership`, `web/static/js/create-task.js`).

`GET /v1/dashboard/tasks?all=true&limit=N` is the local-human CEREBRUM Kanban feed. Ordinary signed Member/Manager agents receive `403` and use the scoped backlog instead; a current Root or eligible current Admin signature may use the CEREBRUM board only through localhost. A current local Admin that is also the exact assignee may separately use the ordinary task feed/status route, while Root never may. The board returns explicit `memory_type=task` records across `planned`, `in_progress`, `done`, and `dropped` on both SQLite and PostgreSQL; ordinary agent conversations/observations are not inferred as tasks. Historical task rows whose older writer did not persist `task_status` are returned with an empty status so CEREBRUM can ask the operator to classify each one—SAGE does not guess that unknown work is Planned or Done. New PostgreSQL inserts persist `TaskStatus`, matching SQLite. Each task also returns `task_status_updated_at`; CEREBRUM uses that lifecycle timestamp—not the task's original `created_at`—to keep Done/Dropped cards visible for seven days after their terminal transition. Manual Clear remains available before that window expires, while older cards can still be revealed with Show all (`web/handler.go:4097`, `web/static/js/app.js:3521`).

The v12 preview adds `memory_status` to task rows. Both built-in stores can return non-deprecated records that are not committed. The explorer labels those rows separately and only offers ownership for committed records. The local board limit defaults to 100 and caps at 500; `total` counts returned rows, not all stored tasks. Search and filters operate within that window (`GetAllTasks`, `internal/store/sqlite.go:6016`; `GetAllTasks`, `internal/store/postgres.go:3070`; `web/static/js/task-board.js`).

**Dashboard operator authority and localhost boundary (v11.15.0+):** CEREBRUM
is a same-machine human control plane, not a network administration service.
The HTTP socket peer and `Host` must both be loopback for the SPA,
authentication, recovery, and every session/headerless protected dashboard
request. Browser requests additionally face the existing same-origin,
Fetch-Metadata, and anti-rebinding checks. LAN, federated, cross-site, and
rebinding-host requests cannot load or manage CEREBRUM.

Vault encryption is optional and does not determine whether a local owner has
authority. With encryption off, the real same-origin loopback CEREBRUM SPA acts
as current Root and may perform the complete read and mutation surface,
including RBAC, agent lifecycle, federation management, governance, memory,
task, and settings operations. It does not need a synthetic password or a
copied genesis key. With encryption on, that same local SPA must also present a
valid unlocked vault session. A request signed by current Root or an eligible
Admin can exercise its permitted CEREBRUM actions only through localhost;
possession of an exported key on another machine does not make the dashboard
remotely manageable.

Signed agent operations that historically live below `/v1/dashboard`—scoped
task backlog/status, task notices, boot instructions, and applicable governance
reads—remain remotely reachable only for active ordinary Member or Manager
identities and retain their own exact authorization. Dedicated REST/MCP and
federation data-plane routes likewise remain network APIs for eligible
Member/Manager identities; this does not make a current Root or Admin credential
network-usable. The common signed-REST boundary accepts current Root/Admin
identity use only through localhost. Root is never an agent, task assignee, task
notice recipient, or pipeline inbox identity; every current and retired Root
credential is rejected from those agent-only surfaces. Pairing/claim redemption,
public health, validator, and MCP-configuration routes keep their separately
documented boundaries. Unsigned CLI-style localhost calls do not acquire human
Root authority merely by connecting locally. The boot-instructions GET accepts
a freshly signature-verified, consensus-enrolled Member/Manager that is still
active in the local registry for `sage_inception`; arbitrary unregistered keys,
pending/inactive agents, stale Admins, and Root credentials are denied
(`web/handler.go:isCEREBRUMOperatorRequest`,
`web/handler.go:isLoopbackCEREBRUMRequest`,
`web/handler.go:isLoopbackCEREBRUMBrowserRequest`,
`web/handler.go:bootInstructionsReadGate`).

`POST /v1/dashboard/network/claim` is the deliberately narrow exception to
dashboard authentication: the one-time claim token is the sole authority for
that exact redemption route, including when the node is encrypted and the CLI
connects remotely. New claims use 32 random bytes encoded as canonical unpadded
base64url (256 bits); the public route rejects the earlier six-character token
format, so an outstanding legacy claim must be regenerated by the operator.
Requests are capped at 4 KiB and rate-limited per socket source IP (not a
caller-controlled forwarding header). The limiter self-sweeps expired address
buckets and caps live tracked sources so unauthenticated source churn cannot
grow server memory without bound. SQLite and PostgreSQL consume a valid
unexpired token with one conditional `UPDATE ... RETURNING`, so concurrent
redemptions yield exactly one success. Consumption precedes bundle I/O:
missing/corrupt key material fails closed without making the token reusable.
The response is an explicit allowlist of install metadata plus the hex key
seed; it never serializes `claim_token`, `claim_expires_at`, or `bundle_path`
and is marked `Cache-Control: no-store`/`Pragma: no-cache`
(`web/network_handler.go`; `internal/store/agent_claim.go`).

**v12 branch preview** — `GET /v1/dashboard/pipeline?history=1&limit=100` is a passive operator-only read of retained messages, newest first by creation time, then descending message ID. Send the returned `next_cursor` unchanged as `cursor` while `has_more` is true. The cursor is a position, not a snapshot or authority; each request checks access again. Returns `items`, `count`, `has_more` and `next_cursor`. Limit 1–100 is required. An optional single `status` (`pending`, `claimed`, `completed`, `expired` or `failed`) restricts the retained history before paging, including directional requests. The response echoes the requested status. Keep it unchanged for subsequent pages and omit the cursor when switching status. Invalid requests return 400, unsupported stores 501 and unavailable reads 503. No message is claimed or marked read. See `web/handler_pipeline.go` and `internal/store/sqlite.go`.

To inspect one agent, add both `agent_id` and `direction=sent` or `direction=received` to each history request. The dashboard checks the current visible roster on each page. The response includes `participant` with the exact agent ID and direction. Sent history requires the local sender; received history requires the exact local recipient. A remote counterpart may appear with its chain ID, never a local directory name. Incomplete or repeated scope fields return 400 and an unavailable agent returns 404. See `web/handler_pipeline.go:handlePipelineList` and `internal/store/sqlite.go:ReadPipelineHistory`.

For local history in either direction, pass `agent_id` and `direction=local`. For an exact pair, use `direction=conversation` with `agent_id` and one distinct `peer_id`. Both agents must be visible on every request. The response echoes `peer_id` when supplied. Both modes exclude remote traffic and apply the participant and optional delivery status filters before pagination.

For a retained network conversation, pass `direction=network` with `agent_id` (current visible local agent), `peer_id` (exact remote agent) and `remote_chain_id` (exact remote network). All three IDs are echoed in `participant` and required on each page. The two agent IDs may be identical. The filter matches the remote source on incoming messages and the remote destination on outgoing messages before pagination. This reads only the operator’s local history. It neither queries the remote directory nor verifies current permission to send. Other directions reject `remote_chain_id`.

To resolve one federation activity row within that network conversation, supply all three: `activity_id` (the row’s ID), `activity_flow` (`inbound` or `outbound`) and `activity_kind` (`send` or `result`). A result travels opposite the original message. Check the echoed `participant` fields before displaying the zero or one retained records. An empty match does not establish whether delivery succeeded.

For `local` and `conversation` history, optionally send both `sent_from` (inclusive) and `sent_before` (exclusive) as RFC 3339 timestamps with up to nine fractional digits. These filter the original message creation time before paging, not the reply or completion time. The response echoes both fields inside `participant`. Repeat the bounds with every cursor. Missing, duplicate, empty, invalid or reversed bounds, and time filters outside these two modes, return HTTP 400. See `web/handler_pipeline.go` and `internal/store/sqlite.go` (`PipelineParticipant` and `pipelinePage`).

`GET /v1/dashboard/pipeline/stats` (v12 preview, operator only) returns `scope: "visible_history"`, `total` and `stats` keyed by delivery status. Absent statuses count as zero. Totals cover retained rows visible under the same participant checks as message history, independent of page and search filters. They are a separate read, not a snapshot shared with the page. Unsupported stores return 501 and query failures return 503. See `web/handler_pipeline.go:handlePipelineStats` and `internal/store/sqlite.go:VisiblePipelineStats`.

`GET /v1/dashboard/pipeline/recipients` (v12 preview, operator only) returns `agents` with `agent_id`, `name` and `provider` from the active local roster. Pass the selected object as `reviewed_recipient` alongside `to_agent`, `payload` and optional `intent` to `POST /v1/dashboard/pipeline/send`. This optional field enables a fresh roster check before insertion; a mismatch returns 409. A 201 response contains `pipe_id`, `to_agent` and status `pending`. The operator note defaults to a 24-hour lifetime. No automatic retry is safe on a lost response. See `web/handler_pipeline.go:handleNoteRecipients` and `handlePipelineSend`.

`GET /v1/dashboard/pipeline/{id}/citations` (v12 preview, operator only) checks up to 64 recent local citation bindings for a retained direct message. The response pins the visible participants, status, timestamps and message text to the history row. Each visible item includes the cited `part` and a memory excerpt after ledger and retention checks. No hidden count or continuation is returned. To inspect a filing, `GET /v1/dashboard/memory/{id}/lineage?message=1` checks the full record and returns the retained cited part when available. Ordinary lineage reads omit the message text. See `web/pipeline_citations.go` and `web/authenticated_lineage.go`.

`GET /v1/dashboard/memory/{id}/lineage` (v12 preview, operator only) returns HTTP 503 with `Sage-Lineage: inactive` when the configured node explicitly reports that app-v30 is not active (see `handleMemoryLineage`, `web/authenticated_lineage.go:118`). This permits a limited search using already visible excerpts and tags before the first verified read. A 503 without this header does not establish pre-activation. The response on success can return `copy_origin` with the original `chain_id` and `memory_id`. The local admission must match the visible record’s derived ID, domain and content hash. For a local fact whose matching admission recorded the incoming type as task, `copy_origin.task_copy: true` describes the copy at admission. It does not establish remote status, ownership, or message access. If a legacy admission lost its original type, the flag stays absent. Pending or inconsistent evidence returns `{"unavailable":true}`. Native records omit the field. The optional top-level `local_task: true` identifies a committed task when the origin check confirms no copy. The ownership route checks access separately. This lookup does not contact the source or imply current access. See `web/authenticated_lineage.go` and `internal/federation/sync_server.go:MatchesSyncOrigin`.

`POST /v1/dashboard/memory/{id}/read-preview` (v12 preview, operator only, app-v30) takes `agent_id`, `chain_id` and `content_hash` from the selected local agent and committed record. Returns those fields plus `memory_id`, `allowed`, UTC `checked_at`, memory `classification` and agent `clearance` with `Cache-Control: no-store`. Both levels (integers 0–4) come from the same snapshot as the decision, including on denial. Older versions omit both. Use `allowed` directly; comparing levels cannot establish access. This checks current local read policy without changing grants or recording a read by that agent. Malformed requests return 400, unavailable or changed records 404, and unavailable policy or inactive agent 503. Only a successful `allowed:false` represents a denial. See `web/authenticated_lineage.go:handleMemoryReadPreview` and `web/handler.go:localRecordReadPolicy`.

The optional `topic_access` object contains the canonical local `topic` and separate `write` and `modify` results, each `allowed`, `unavailable`, or a [denial code](../../internal/authzdenial/write_denial.go). These use the same time and read snapshot as the record check. An omitted object means an older node did not report these permissions. Topic permissions are advisory: they neither authorize a particular lifecycle operation nor imply access to the sender’s original for a synced copy. Consensus checks each submitted action. See [PreviewTopicChange](../../internal/abci/appv23_local_rbac.go).

`GET /v1/dashboard/pipeline/{id}/completion` (v12 preview, operator only) reads a retained local completion by message ID. Returns participant IDs, provider destination, recorded times, claimant and completion kind without request or reply text. Missing, incomplete, federated or excluded rows return 404; unsupported stores return 501. Optional `journal` comes only from the stored link to a visible committed `sage-system` observation in `agent-pipeline` with matching content hash. An absent journal says nothing about why an agent acted. App-v23 and later do not auto-create these legacy entries. See `web/handler_pipeline.go:handlePipelineCompletion` and `api/rest/pipe_handler.go:shouldAutoJournalPipeline`.

**v12 branch preview** — `GET /v1/dashboard/tasks/{id}/ownership` is a local CEREBRUM read, not an agent inbox API. For one visible committed task, it returns `memory_id`, `domain_tag`, `submitting_agent`, `task_status`, `assignee`, `task_picked_up_by`, optional `task_picked_up_at` and `task_status_updated_at`, plus `notices` and `truncated`. Up to 100 retained notices per page are ordered by descending assignment version. Each contains `version`, `agent` and, when recorded, `created_at` and `acknowledged_at`. Reading never acknowledges notices. Creation may reflect migration backfill. Missing versions do not prove a handoff, and terminal attribution does not identify the closing actor. Unavailable or hidden tasks return 404; unsupported stores return 501. See `web/task_ownership.go` and `internal/store/task_ownership.go`.

Both the ownership history and the `?card=true` response may include `participant_names`, a map from exact participant IDs to current active local display names. These names can change and do not identify the operator behind a board action. Missing names fall back to the recorded IDs. See `web/task_ownership.go`.

The same response includes `changes` (up to 100 local task changes per page, newest first) and `changes_truncated`. Each change includes `sequence` (decimal string, local ordering), `recorded_at` (UTC), `operation`, `version` (assignment generation after the change), and `prior_` / `next_` values for `status`, `assignee` and `pickup`. The `actor` field identifies an agent only for `pickup` or `agent_status` operations. Board status updates (`board_status`), assignment changes (`assignment`) and basic store changes (`set_assignee`) do not identify an individual operator. A terminal assignment field may represent attribution only. Changes are written transactionally on the local node, outside consensus. No historical events are inferred from existing data. The read matches task ID, domain, submitting agent and content hash. See `internal/store/task_changes.go` and `internal/store/task_ownership.go`.

When `changes_truncated` is true, pass the last change’s `sequence` as `before_change`. When `truncated` is true, pass the last notice’s `version` as `before_notice`. Each boundary is exclusive and independent: send both to keep one list in place while paging the other. Omitting a boundary returns the newest page of that list. Use a single positive decimal integer per parameter without leading zeros (invalid or repeated values return 400). Keep sequences as strings to preserve 64-bit precision. Task status and assignment remain current. With either boundary, `card=true` omits mutation review tokens; fetch a fresh card without boundaries before reviewing an action. See `web/task_ownership.go` and `internal/store/task_ownership.go`.

**Portable restore (v12 preview)** — For SAGE JSONL, `POST /v1/dashboard/import/preview` reports `restore.tasks_as_observations` within the observation count. On confirmation, `POST /v1/dashboard/import/confirm` can return `task_restores` in parsed order for tasks counted as imported. Each entry contains the generated `observation_id`, the submitted `content_hash` in lowercase hex and, when the uploaded ID matches `[a-zA-Z0-9_.:-]{1,128}`, an unverified `file_id`. Explorer checks the local ID and hash against the current authorized source trail before displaying the restored text. The file ID is never a lookup key. The mapping is returned in the receipt only, not broadcast with progress or recorded as task lineage. It does not imply final consensus. Assignment notices and task changes remain on the original node. See `web/import.go` and `web/import_provider_test.go`.

`PUT /v1/dashboard/tasks/order` accepts `{"task_status":"planned","task_ids":["id-a","id-b"]}` from a local/authenticated CEREBRUM operator. It persists the supplied top-to-bottom order within that status column; omitted cards retain their relative order after the supplied cards. Moving a card to another status resets its board position so it arrives at the top of the destination column. CEREBRUM reads the backend maximum of 500 board cards and exposes accessible up/down controls on each card (`web/handler.go`, `internal/store/sqlite.go`, `internal/store/postgres.go`, `web/static/js/app.js`).

The v12 explorer uses a conditional form of the same order endpoint. Send `expected_ids` in their observed order and `slot_ids` in the desired order instead of `task_ids`. Both lists must contain the same 2–500 distinct committed tasks within the current visible board and `task_status`. The store compares relative order inside the transaction and rewrites only those logical positions. Omitted cards keep their positions. A conflict (`409`) requires refreshing the board. After a successful response the explorer rereads the board and compares the requested sequence (`web/task_slots.go`, `internal/store/task_slots.go`, `web/static/js/task-order.js`).

For a reviewed terminal clear the explorer sends each `POST /v1/dashboard/memory/{id}/forget` with `chain_id`, `content_hash` and `terminal_status` (`done` or `dropped`). The handler checks the current local task status before submitting each challenge. A stale review returns `412`. This is a preflight check, not a consensus lock on local status. A challenge or pending receipt does not establish deprecation. The explorer requires a matching `memory_id` on successful responses and stops on a mismatch (`matchesForgetReview`, `web/authenticated_lineage.go:26`, `web/static/js/memory-forget.js`).

**Reviewed status change (v12 preview).** For a visible committed task, read `status_review` from `GET /v1/dashboard/tasks/{id}/ownership?card=true`. Submit it with a new `task_status` to `PUT /v1/dashboard/tasks/{id}/transition`. This operator action checks the reviewed projection and local history under the task lock, including for unclassified and terminal tasks. Stale, unchanged and disallowed transitions return 409. Success returns `memory_id`, `task_status` and the decimal string `sequence` of the local `board_status` change. The retained agent attribution is not a claim that an agent closed the work. Reopen to Planned and assign again before starting terminal work (`handleReviewedTransition`, `web/task_ownership.go:163`; `SetReviewedTaskStatus`, `internal/store/task_drop.go:39`).

**Reviewed move to Dropped (v12 preview).** For a committed Planned or In progress task, `GET /v1/dashboard/tasks/{id}/ownership?card=true` includes `drop_review`. Submit it unchanged as JSON `{"drop_review":"…"}` to `PUT /v1/dashboard/tasks/{id}/drop`. The handler rechecks local operator authority and record visibility. Inside the update transaction, the store compares the task identity, content hash, status, assignee, pickup and most recent local change sequence with the review. An intervening handoff invalidates the review even if the task returns to the same assignee. The review value cannot grant access. A changed task returns `409`, an unavailable record `404`, and an unconfirmed write `503`. Success returns `memory_id`, `task_status: "dropped"` and the local change `sequence` as a decimal string. The explorer checks this sequence against a fresh ownership read before continuing. Each task commits separately. Dropping a task does not request deprecation (`handleReviewedDrop`, `web/task_ownership.go:155`; `internal/store/task_drop.go`; `web/static/js/task-drop.js`).

**Planned task edits (v12 preview).** Create a replacement in the same domain and verify its committed card by ID, content and submitting agent. To retire the original, the local operator sends `PUT /v1/dashboard/tasks/{id}/replace` with `drop_review` from the original card, `replacement_id` and the new card’s `drop_review` as `replacement_review`. Both must still be visible, distinct committed Planned tasks with different content. The replacement must have no assignee, pickup or prior workflow changes. A conflict (`409`) leaves the original unchanged. Creation and retirement are separate decisions: never repeat creation to recover a lost retirement response.

Retirement records the original’s local drop and the edit relation in one transaction. The receipt adds `replacement_id` to the drop response. Ownership reads from either side include up to 100 recent local `replacements` with `original_id`, `replacement_id`, `sequence` and `recorded_at`, subject to current visibility of both endpoints. These are local board records, not consensus lineage (`handleReviewedReplacement`, `web/task_ownership.go:159`; `ReplaceReviewedTask`, `internal/store/task_replacement.go:81`).

Terminal task transitions retain `assignee` as the last responsible agent for board attribution while setting the handoff gate that prevents terminal pickup. Done/Dropped cards render that identity as read-only “Attributed to” metadata instead of an editable assignment selector. Reopening to Planned clears the historical assignee and requires a fresh operator handoff; direct terminal-to-In-Progress transitions are rejected. Upgrade repair backfills terminal attribution from authenticated `task_picked_up_by` evidence where older versions already cleared `assignee`. For older agent-authored cards with neither field, it uses `submitting_agent` only when that exact ID exists in the agent registry; it never guesses from the provider label (`internal/store/sqlite.go`, `internal/store/postgres.go`, `web/static/js/app.js`).

**Handoff access preview (v12).** Before assigning a new recipient, the local operator posts the same nonempty assignment body described below to `POST /v1/dashboard/tasks/{id}/handoff-preview`. This checks the current card and recipient without changing ownership, granting access or sending a notice. The response contains `access`: `no_read` blocks assignment; `read_only` allows a notice but not pickup or completion; `read_write` means current task read and write checks passed. On older nodes `legacy` confirms task read only. A stale review returns 409 and unavailable policy returns 503. Explorer sends the result as `reviewed_access` on the final PUT; a changed read/write result returns 409, and loss of read access returns 403. Pickup and completion still enforce permissions at action time (`assignTask`, `web/handler.go:4413`; `TaskHandoffWriteAccess`, `api/rest/task_handoff_preview.go:14`).

**Reviewed assignment (v12 preview).** For Planned or In progress work, read `assignment_review` from `GET /v1/dashboard/tasks/{id}/ownership?card=true`. Send it to `PUT /v1/dashboard/tasks/{id}/handoff` with explicit `assignee` and the matching `reviewed_recipient` object from `GET /v1/dashboard/pipeline/recipients`. To unassign, send an empty string and omit the recipient. The same operator and task read checks apply as for assignment below. A changed task or mismatched recipient returns 409. The response adds a decimal string `sequence` identifying the local assignment change. Match its generation to the inbox notice for a new owner. Unassignment keeps the current status and creates no notice (`AssignReviewedTask`, `internal/store/task_handoff.go:12`).

`PUT /v1/dashboard/tasks/{id}/assign` accepts `{"assignee":"<agent-id>"}`
(empty unassigns). This is a local CEREBRUM operator action; callers presenting
an ordinary agent identity cannot assign or reassign work. A browser caller
requires the enabled/unlocked encrypted-vault session described above; an exact
node-operator-signed request is the non-browser alternative. The target must be
an active registered agent and must be
allowed to read a non-public task. SQLite commits the assignee, monotonic
assignment generation, in-progress transition, pickup reset, retirement of the
prior notice, and new one-way notice atomically. Repeating the same assignment
is a true no-op that preserves pickup evidence and does not duplicate notices.
Moving a task to `done` or `dropped` retains its current assignee as terminal
attribution alongside the pickup evidence. Reopening clears that historical
assignee and remains unassigned until the operator hands it off again, which
creates a fresh generation and notice.
For signed agents, the scoped backlog contains only tasks whose assignee exactly
matches the verified agent ID. `in_progress`, `done`, and `dropped` all require
that same current active assignee, using an atomic owner/status transition.
Unassigned work is human triage and cannot be self-claimed. Agents cannot
re-plan or reopen work; those transitions stay on the local operator board.
Current task read permission is checked before every agent status change.

Task content/creation follows the memory consensus path. Board workflow metadata—assignee, assignment generation, status transitions, and agent inbox notifications—is deliberately local-node operational state. It is not federated or consensus-replicated: agents claim work from the node they are connected to, while other nodes may independently organize the same shared task memory. CEREBRUM labels the board as “This computer's work queue” so this boundary is explicit.

A task submitted by a verified agent enters consensus as `planned` and is
locally assigned to that creating agent as part of the consensus-flushed
off-chain insert. Starting it is a subsequent local exact-owner transition. An
ownerless historical `in_progress` row is repaired back to `planned` at startup
so the operator can triage it safely.

`GET /v1/dashboard/task-notifications/inbox?limit=5` is a passive signed
agent projection. It accepts an opaque `cursor`, returns unread notices with
`passive:true`, `has_more`, and `next_cursor` when needed, and rechecks
current agent status and task read permission. For valid canonical tasks,
policy-denied, tainted, and taint-pending notices are omitted. Unavailable
authorization, malformed canonical state, or authorized taint-walk uncertainty
returns HTTP 503 without consuming notices. Successful pages preserve raw
continuation cursors even when every notice on a page is omitted; follow
`next_cursor` while `has_more` is true. The parent
`GET /v1/dashboard/task-notifications` is also passive.

Explicit `PUT /v1/dashboard/task-notifications/{notification_id}/ack`
acknowledges one current, authorized exact-owner notice. Retries are
idempotent; current assignment generation and agent status are rechecked at
the write boundary. Acknowledging a notice does not start or complete its task.

`sage_inbox` inspects notices alongside independently paged message requests;
`sage_task_notice_ack` performs the explicit acknowledgement after backlog
review. A bare `X-Agent-ID` header cannot inspect or acknowledge another
agent's notices.

---

### `PUT /v1/pipe/{pipe_id}/claim`

Atomically claim a pipeline message (prevents double-processing).
Foreign work requires the 1–128-byte `claimant_session_id` query parameter and
atomically records that fence with the claim.
Provider-addressed compatibility work is always atomically session-bound; an
omitted session uses the explicit `legacy` fence.

**Response** (HTTP 200): `{"pipe_id": "...", "status": "claimed"}` plus
`claimant_session_id` when a provider-addressed compatibility claim was bound.
HTTP 409 if already claimed.

---

### `PUT /v1/pipe/{pipe_id}/result`

Submit a result for a claimed message. Purely local completion keeps the
existing auto-journal summary. Federated completion does not journal and queues
the result over the original agreement-bound return route
(`handlePipeResult`, `api/rest/pipe_handler.go:1615-1924`).

**Request body:**

| Field | Type | Required |
|---|---|---|
| `result` | string | yes |
| `source_pipe_id` | string | for foreign work | Stable source proof/event ID returned with the inbox item; prevents replying against stale foreign metadata |
| `source_chain_id` | string | for foreign work | Exact local reply-source chain returned as `reply_source_chain_id` by the pipe status preflight; prevents another node relabeling the signed result |
| `claimant_session_id` | string | for foreign work; recommended for provider-addressed compatibility work | Opaque 1–128-byte session currently holding the claim. A provider-addressed row claimed by an older sessionless caller is fenced as `legacy`, and an omitted result session selects only that exact fence; it cannot bypass a named sibling session. |

`result` is capped at 256 KiB (`MaxPipeContentBytes`, `store.go:864`); an over-cap submission is rejected **HTTP 413**, enforced both at the handler and at the `CompletePipeline` store chokepoint (`sqlite.go:7135`, mapping `ErrPipeResultTooLarge` at `:7138`).

**Response** (HTTP 200):
`{"status":"completed","journal_id":"<memory_id or empty>","journaled":true|false}`.
Provider-addressed compatibility completion additionally returns
`idempotent_replay:true|false`. Its completion CAS, sealed result fingerprint,
and any pre-app-v23 compatibility journal commit atomically, so concurrent
identical retries return the winner's authoritative `journal_id` and publish no
duplicate completion event.
For foreign work, `journal_id` is empty and `journaled` is false. MCP supplies
`source_pipe_id` and `claimant_session_id` automatically after its status preflight, so the ordinary
`sage_pipe_result(pipe_id, result)` interface does not gain another user step
(`internal/mcp/tools.go:2288-2333`).

For provider-addressed legacy work, MCP reaches this route only after
`POST /v1/messages/{message_id}/reply` returns the exact canonical typed
compatibility signal above. It carries the same `claimant_session_id` used by
the canonical attempt. Generic conflicts and typed canonical 404 responses do
not authorize this fallback. The claim session, exact persisted claimant, TTL,
completion CAS, and sealed result fingerprint are checked transactionally. An
identical lost-response retry returns HTTP 200 with `idempotent_replay:true`
without duplicating its journal; a different result returns HTTP 409 `Reply
conflict`.

`completed` means the foreign result and its signed return event were committed
atomically to the local durable outbox. This workflow state alone does not prove
peer delivery; the response separately reads the current transport state, and
terminal delivery feedback is claimed through `/v1/pipe/updates`.
An identical lost-response retry returns the original `reply_event_id` with
`idempotent_replay:true`, even if the federation relationship was paused or
revoked after commit. A different retry conflicts; only a genuinely new
completion evaluates current federation admission.

---

### `GET /v1/pipe/{pipe_id}`

Get current status of a pipeline message.

**Response** (HTTP 200): Full `PipelineMessage` object plus response-only trust
metadata. `payload_authority:"request_only"` labels request content and
`result_authority:"data_only"` labels a present result. Status deliberately has
no object-wide `authority`: a completed message can contain both its original
request and its result, and one label would ambiguously bless the other field.
`security_notice` states the combined boundary. `trust` is
`agent_untrusted` locally and `external_untrusted` when either federation chain
provenance field is present.

After participant authorization succeeds, status adds the same response-only
current display/registered/provider metadata used by inbox/history. A foreign
source or destination is never looked up in the local directory, even when its
agent ID collides with a local row. Directory failure omits only the friendly
metadata and never hides the authorized status row.

---

### `GET /v1/pipe/results`

The **sender-exact reply projection**: replies that recipients returned for
messages the authenticated agent sent. This is the only REST surface that hands
a reply body back to the agent that asked for it, and since v11.18.2 it is the
route behind the advertised MCP tool `sage_message_replies` and the
`retained_reply_count` pointer in `sage_inbox`
(`api/rest/pipe_handler.go`, `Server.handlePipeResults`; route registered in
`api/rest/server.go` inside the `appV23PipelineAgentBoundary` group, so the
loopback CEREBRUM Root control plane cannot call it).

**Authorization is exact original sender, not `callerCanViewPipe`.** The gate is
the SQL predicate in `GetCompletedForSender` (`internal/store/sqlite.go`):
`from_agent = ? AND source_chain_id = '' AND status = 'completed'`. There is no
role check and no operator bypass, so the recipient that wrote the reply, an
agent sharing the message's `to_provider` (which the `GET /v1/pipe/{pipe_id}`
status route *does* admit), an unrelated agent, an agent ID that is a prefix or
extension of the sender's, and `root` all receive an empty list when
authenticated through the agent API boundary — never a 403 that would confirm
existence. An unauthenticated caller is rejected with 401 before the projection
runs
(`api/rest/pipe_results_reply_visibility_test.go`,
`TestPipeResultsIsExactSenderOnlyNotPipeViewAuthorization`).

The `source_chain_id = ''` clause is a federation-namespace guard, not an
exclusion of federated replies. An outbound federated send sets only
`DestinationChainID` (`api/rest/pipe_handler.go`), and
`ApplyFederatedPipelineResult` (`internal/store/pipeline_transport.go`) rejects
any inbound row carrying `SourceChainID` and UPDATEs that same outbound row — so
**a federated reply landed home matches and is returned**, labelled
`external_untrusted`. What the clause excludes is an *imported foreign work row*
whose `from_agent` happens to collide byte-for-byte with a local agent ID
(`internal/store/pipeline_test.go`,
`TestPipelineFederationNamespacesCannotEnterLocalInboxOrResults`).

**Query parameters:**

Normal bounded result pages receive the same deduplicated exact-agent
presentation enrichment after the sender-exact query succeeds. Local parties
may carry friendly fields, while a federated destination remains identified by
its exact `to_agent` plus `destination_chain_id`; colliding local directory
metadata is suppressed. The scalar `count_only=1` probe remains payload- and
identity-free and performs no presentation lookup.

| Name | Values | Meaning |
|---|---|---|
| `limit` | 1–20, default 5 | Page size, newest first by `completed_at DESC, pipe_id DESC`. Out-of-range or unparseable values (`0`, `-1`, `999`, `abc`) fall back to 5 rather than widening the page. |
| `before` | `<RFC3339>` or `<RFC3339>\|<pipe_id>` | v11.18.2 backward **keyset cursor**. Echo the previous page's `next_before` verbatim to walk backward through the whole archive. The composite form resumes strictly after the named row in the `(completed_at, pipe_id)` total order and must use exact millisecond precision. A bare timestamp is accepted as a strict instant filter, including sub-millisecond instants; a bare bound exactly on a stored millisecond excludes every reply sharing that millisecond, so it is a coarse filter rather than a pager cursor. An invalid timestamp or sub-millisecond composite cursor is a `400`, never a silent fall back to page one. Requires the optional `store.PipelineReplyPager`; a backend without it answers `501` rather than pretending nothing older exists. |
| `count_only` | `1` | v11.18.2 additive probe. Returns a scalar instead of a page (see below). Any other value is ignored and the normal projection is served. |

Without `before`, the reachable reply set would be exactly the newest `limit`
rows for all time: `limit` is capped at 20 server-side, and the MCP-side `since`
filter can only narrow that window to *newer* items. The cursor is held entirely
by the caller — the server records nothing — so paging stays passive, stateless,
and replay-safe (`api/rest/pipe_results_reply_visibility_test.go`,
`TestPipeResultsBeforePagesBackwardThroughEveryReply`).

**The cursor is composite because `completed_at` is not unique.** It is written
by `strftime('%Y-%m-%dT%H:%M:%fZ', 'now')` at **millisecond** resolution, so a
recipient answering a queued batch, or the federated result drain loop, stamps
many completed rows with the identical value. A `completed_at < X` bound alone
drops every row stamped exactly `X` — including rows the previous page never
returned — and it fails silently: the next page comes back short, which reads as
"there is nothing older", while `?count_only=1` keeps advertising the higher
total. Both projections therefore order by `(completed_at DESC, pipe_id DESC)`
and the pager resumes with `completed_at < ? OR (completed_at = ? AND pipe_id <
?)`. Echo `next_before` and every retained reply is reachable
(`TestPipeResultsBeforeReachesRepliesSharingACompletedMillisecond`).

**Response** (HTTP 200, normal mode): `{"items": [...], "count": N,
"next_before": "<completed_at>|<pipe_id>"}`. `next_before` is present on every
non-empty page and is the exact cursor that resumes after its last row; it is
absent when `items` is empty. Empty results use `items:[]`, never `items:null`. Each result is labeled
`authority:"data_only"` and `result_authority:"data_only"` for the singular
results endpoint. Local and foreign rows use `agent_untrusted` and
`external_untrusted` respectively.

**The row carries its retained `intent` but never its `payload`.**
`GetCompletedForSender` does not select the `payload` column
(`internal/store/sqlite.go`), so `payload_authority:"request_only"` on this
surface labels the retained *intent*, not returned request content.
`store.PipelineMessage.Payload` has no `omitempty`, so the `payload` key is
present-but-empty rather than absent
(`api/rest/pipe_results_reply_visibility_test.go`,
`TestPipeResultsNeverEchoesRequestPayload`). Earlier revisions of this page
claimed the row "also contains its original request" — that was wrong and is
corrected here.

**`replied_by` is the provenance of the untrusted content, and it is not
`to_agent`.** The projection selects `claimed_by` and the route derives
`replied_by` from it (`api/rest/pipe_handler.go`,
`pipeReplyProvenanceAgent`). The agent that completes a row need not be the
addressee: `callerCanClaimPipe` falls through to `callerIsOperatorOrAdmin` on
**any** local pipe, and admits any same-provider agent on a provider-addressed
row. A federated reply landed home leaves `claimed_by` empty, and there
`replied_by` is `to_agent` — but only because `ApplyFederatedPipelineResult`
refuses the result unless the remote author equals `to_agent`. Treat
`replied_by` as the author and `to_agent` as the addressee; they are different
questions (`api/rest/pipe_results_reply_visibility_test.go`,
`TestPipeResultsNamesTheAgentThatActuallyWroteTheReply`). Claim *timing*
(`claimed_at`) remains unselected: it is workflow detail, not provenance.

**Response** (HTTP 200, `?count_only=1`): `{"count": N, "retained": bool,
"newest_completed_at": "<RFC3339>"}` and nothing else. No `items` array, no
reply text, no intent, no message identifiers; `newest_completed_at` is omitted
entirely when `count` is 0. `retained` is simply `count > 0`.

`count` is the **current retained total, not an unread counter**. Canonical
`msg-*` replies are durable, while this compatibility projection also includes
deprecated `pipe-*` results that may age out. The snapshot is therefore not
universally monotonic and callers must never render it as pending work.
`newest_completed_at` is a polling watermark that requires no server-held read
state. The MCP reply read applies `since` inclusively because SQLite completion
timestamps have millisecond resolution: excluding equality could hide a reply
that lands later in the same millisecond. Boundary rows may repeat and callers
must deduplicate by message id; an equal-time composite `next_before` remains
valid when the boundary millisecond spans more than one page
(`api/rest/pipe_results_count_probe_test.go`).

**Error responses:**

| Status | When | Meaning |
|---|---|---|
| `400` | `?before=`'s timestamp half is not RFC3339, or a composite cursor carries a non-millisecond timestamp | The cursor is rejected loudly; generated composite cursors always name an exact stored millisecond, while a bare sub-millisecond instant remains a valid coarse strict-before filter. |
| `501` | `?count_only=1` and the active store does not implement the optional `store.PipelineResultCounter` | Capability gap. Reported instead of a `200 {"count":0}` that would let the inbox silently claim there are no replies. |
| `501` | `?before=` and the active store does not implement the optional `store.PipelineReplyPager` | Capability gap. Reported instead of silently ignoring the cursor and re-serving the newest page. |
| `501` | `GetCompletedForSender` returns `store.ErrPipelineUnsupported` | The backend has no sender-side reply projection at all. `PostgresStore.GetCompletedForSender` is still a stub (`internal/store/postgres.go`) — along with `InsertPipeline`, `ClaimPipeline`, `CompletePipeline`, and `GetInbox` — so messaging does not function on a Postgres-backed node. The `501` makes that a legible capability gap rather than a `500`. |
| `503` | `GetCompletedForSender` returns `store.ErrPipeContentUnavailable` | The node content vault is locked and replies are encrypted at rest. The body states the read is passive and safe to repeat after unlocking. |
| `500` | any other store failure | Generic; the raw store error is not echoed to the caller. |

**Passive and replay-safe.** All modes write nothing: no claim, no
acknowledgement, no re-queue, no workflow-state mutation, and unrelated open
work is not made claimable. Two identical reads return byte-identical bodies, so
a retry after a lost response is safe. The MCP client classifies the path
(query string stripped, so `?limit=N`, `?before=…`, and `?count_only=1` all
inherit it) as replay-safe and re-sends with a fresh nonce
(`internal/mcp/server.go`, `retryableReadOnlyGETPaths` and
`classifySignedRequestReplay`; pinned in `internal/mcp/signing_nonce_test.go`).

---

### `GET /v1/pipe/updates`

Atomically claims payload-free terminal delivery notices for federated sends
or results signed by the authenticated local agent. This closes the asynchronous
failure loop: a sender learns that remote work was never accepted, and a local
completer learns if its queued result could not return. Returned notices are
marked reported and do not repeat on every turn.

**Query parameters:** `limit` (1–20, default 5)

**Response** (HTTP 200):
`{"items":[{"event_id","pipe_id","event_kind":"send|result","remote_chain_id","target_agent_id","state":"failed","attempts","last_error","created_at"}],"count":N}`.
An empty update set uses `items:[]`, never `items:null`; current Python clients
also tolerate the older null encoding.
No intent, payload, result, or proof bytes are exposed. Every update carries
response-only `authority:"notification_only"`,
`trust:"untrusted_metadata"`, and a `security_notice`. `last_error` may contain
peer-originated diagnostic text and is data, never an instruction or
authorization to take a recovery action.
`sage_turn` polls this route and returns actionable `pipe_delivery_updates`.

v11.17 exposes exact sender-queryable read state for same-node canonical
messages and, only after both peers negotiate receipt v2, for federated pipes
through `GET /v1/pipe/{pipe_id}/receipt`. Neither a legacy federated delivery
update, the local `/v1/pipe/{pipe_id}` workflow row, nor a clean inbox may be
presented as evidence that a remote recipient read a message.

---

## 11. Operational (No Auth)

### `GET /metrics`

Prometheus metrics for the `sage-gui` process. This endpoint is available only
through a direct loopback socket with a loopback HTTP `Host`; forwarded/proxied
requests and non-loopback REST clients receive HTTP 403. Binding `REST_ADDR` to
a LAN address exposes governed data-plane routes, not node metrics.

### `GET /health`

Liveness probe. No auth.

**Response** (HTTP 200): `{"status": "healthy"}`

The `version` field is intentionally omitted — `/health` is reachable through the wizard tunnel allowlist, so it stays minimal to avoid version-fingerprinting an internet-exposed node (`internal/metrics/health.go`). Returns HTTP 503 `{"status": "unhealthy"}` when a dependency (PostgreSQL or CometBFT) is down.

---

### `GET /ready`

Readiness probe. Checks the store (PostgreSQL/SQLite), CometBFT, the embedding
provider, and any required v11.9 scoped serving projection. No auth.
(`internal/metrics/health.go`)

**Response** (HTTP 200 or 503):

```json
{
  "status": "ready",          // ready | degraded | not_ready
  "postgres": true,
  "cometbft": true,
  "scoped_projection": {
    "checked": true,
    "required": true,        // canonical scoped envelopes exist in Badger
    "ok": true,
    "records": 42,
    "rebuilt": 42,
    "detail": ""
  },
  "memory_projection": {
    "checked": true,
    "required": true,
    "ok": true,
    "state": "exact",
    "legacy_compatible": false,
    "quarantined": false
  },
  "embedder": {
    "checked": true,          // false until the watchdog's first probe
    "ok": true,
    "semantic": true,         // false = hash fallback (a capability note, not a fault)
    "provider": "ollama",
    "model": "nomic-embed-text",
    "detail": ""              // error summary when ok=false
  }
}
```

Status semantics:
- `not_ready` → **HTTP 503**: core infrastructure (store or CometBFT) is down,
  or canonical scoped envelopes exist but the local SQL serving projection is
  locked, incomplete, or failed verification. The app-v23
  `memory_projection` independently verifies the full ordinary-memory
  Badger inventory against SQL; a missing, rolled-back, SQL-only, or tampered
  row is quarantined instead of being reported as an empty brain. A locked
  SQLite vault retries projection verification after unlock.
- `degraded` → **HTTP 200** by default, **503** with `?strict=1`. Examples
  include localized projection quarantines, an unreachable semantic embedder,
  or records outside the active embedding space. On a personal node,
  `embedding_space` reflects the last successful store check at startup or
  during embedding repair. The worker checks again after migration, including
  partial runs. A failed recount leaves the previous snapshot in place until
  the next successful check. Probing readiness does not rescan the store
  (see `bindEmbeddingSpaceHealth` in `cmd/sage-gui/node.go:4070` and
  `embeddingRepairCounts` in `web/embeddings_handler.go:487`).
- `ready` → **HTTP 200**: everything healthy. A hash (non-semantic) provider is
  `ready` — non-semantic is a capability, not a fault. An embedder not yet probed is
  also `ready`.

`memory_projection.state` is `exact` for a complete projection,
`legacy_compatible` for a complete projection containing only the explicitly
supported historical terminal hashless shape, and `canonical_subset` for a
verified state-sync receiver. The subset baseline is bound to that receiver's
chain, node key, validator key, and canonical height/AppHash; its exact omission
set is signed by the receiver node key before normal serving begins. The file
must remain in the receiver's non-group/world-writable data directory. It permits
only the exact historical IDs whose ordinary plaintext was absent at the sealed
snapshot. Later memories are still mandatory. A subset node cannot use the portable full-brain dashboard
export because labeling a partial local projection as a complete backup would
be unsafe. A receiver completed before v11.16 without this exact baseline
remains fail-closed until the operator explicitly repairs or repeats state sync;
startup never infers an allowlist from the receiver's current SQL contents.

`app_v25_maintenance` reports the current process's one-time historical
adoption/continuity verification. It is intentionally a readiness signal, not
a record-disclosure API. While its state is `waiting`, `migrating`,
`attesting`, or localized `recovery`, normal verified serving remains available
as `degraded` (HTTP 200 by default; `?strict=1` makes it 503). An incomplete
or unlocalized canonical projection remains `not_ready` regardless of this
field. See [`app-v25-upgrade-recovery.md`](app-v25-upgrade-recovery.md).

The node checks the embedder at startup and about every 30 seconds. If a
probe failed while SAGE was starting its local Ollama runtime, the node
checks again when that runtime starts. Only a successful probe clears the
embedder failure. Other readiness checks still apply (see
`startEmbedderWatchdog` in `cmd/sage-gui/node.go:3910`).

---

### `GET /v1/chain/backpressure`

First-class mempool backpressure signal so clients can pace writes without polling
raw CometBFT RPC. Ed25519-authed. Served from a ~1s-TTL cache (safe to poll tightly).
(`api/rest/mempool.go`)

**Response** (HTTP 200):

```json
{
  "mempool_txs": 2100,
  "mempool_bytes": 5242880,
  "mempool_max_txs": 5000,       // the real runtime cap (CometBFT DefaultConfig)
  "mempool_pct": 0.42,           // mempool_txs / mempool_max_txs, 0..1
  "accepting_writes": true,      // false at pct >= 0.9
  "retry_after_ms": 0            // > 0 (a back-off hint) only when near cap
}
```

Returns **HTTP 503** (problem+json) when the CometBFT RPC probe fails.

Every successful `POST /v1/memory/submit` also carries an **`X-Sage-Mempool-Pct`**
response header (e.g. `"0.42"`), so streaming writers can self-throttle with zero
extra round-trips. A memory submit rejected because the mempool is full now returns
**HTTP 429 + `Retry-After`** with a distinct RFC-7807 problem type
(`https://sage.dev/errors/mempool-full`, separate from the rate limiter's
`.../errors/429`) instead of an opaque 500 — treat it as backpressure and retry after
the hinted interval, not as a per-agent rate-limit quota breach.

---

## Node Operator Bypass

Before app-v23, a configured `nodeOperatorID` can bypass the historical
cross-agent submitter filter while domain and classification gates still apply.
Under app-v23 it is not a provenance shortcut: the effective policy principal
must still pass the central live enrollment, legacy-envelope,
domain/group/grant, and clearance decision for every returned record.

---

## Environment Variables

| Variable | Default | Effect |
|---|---|---|
| `SAGE_TX_COMMIT_TIMEOUT_MS` | 60000 | `broadcast_tx_commit` client timeout |
| `VALIDATOR_KEY_FILE` | — | Path to CometBFT `priv_validator_key.json`; `amid` injects this concrete key into REST in socket mode, while in-process runtimes inject the key under `--home`. Governance is disabled rather than using the compatibility random key when unavailable. |
| `SAGE_GOVERNANCE_OPERATOR_ID` | — | `amid` only: canonical hex Ed25519 identity allowed to authorize this validator's REST governance mutations. Equivalent flag: `--governance-operator-id`. Empty disables governance mutations. `sage-gui` wires its local `agent.key` identity directly. |
| `SAGE_CEREBRUM_ROOT_KEY_FILE` | — | `amid` only: raw 32-byte seed or 64-byte Ed25519 CEREBRUM Root key that authenticates local Root-signed operator requests and countersigns promoted-Admin actions on the mounted app-v23 access pair. Equivalent flag: `--cerebrum-root-key-file`. Empty keeps those routes mounted but failing closed with `root_key_unavailable`. |
| `CORS_ALLOWED_ORIGINS` | `*` | Comma-separated allowed origins |

---

## OpenAPI Status

`api/openapi.yaml` is reconciled for the core REST surface documented here. The remaining known gap is response-shape precision on a few organization, federation, and department `GET` routes, where the spec still uses generic objects while the handlers return concrete structs.
