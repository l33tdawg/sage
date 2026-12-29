<!-- Reference index reconciled for SAGE v11.26.10. Core REST, MCP, concepts, Python SDK, federation/brain graph, reranker, and environment references are current-facing for v11. -->

[Local Secrets and credential checks](secrets.md): share only opaque references. Neither REST nor MCP can resolve them.


# SAGE Reference — Agent Integration Index

**This is the authoritative, code-verified reference for integrating with SAGE.**
If you are an agent (or building one) and you have a question about how SAGE behaves,
the answer is here or in a linked file — **read this before reverse-engineering the source.**

Every document in this directory was verified against the actual code and cites
stable source files and symbols (and exact lines where useful) for non-obvious
behavior. Where this reference disagrees with `docs/ARCHITECTURE.md`
or `api/openapi.yaml`, **trust this reference** — those two have known drift (see *Known-stale sources* below).

---

## The map

| Document | What it answers |
|----------|-----------------|
| [`rest-api.md`](rest-api.md) | HTTP endpoints: method, path, request/response fields, auth, clearance, and examples. |
| [`python-sdk.md`](python-sdk.md) | Every `SageClient` / `AsyncSageClient` method, signatures, and the REST endpoint each maps to. Package: `sage-agent-sdk`. |
| [`mcp-tools.md`](mcp-tools.md) | Every `sage_*` MCP tool, parameters, and *when* to call it. Start here if you are an LLM agent with SAGE wired in. |
| [`environment-variables.md`](environment-variables.md) | Every env var SAGE reads (`SAGE_HOME`, embeddings, hybrid recall, TLS, snapshots, …), with defaults and the `file:line` that consumes each. |
| [`recall-backed-compaction.md`](recall-backed-compaction.md) | Capturing harness-evicted conversation turns as governed memories so a later session restores them verbatim: the `nevercompact` consent/enable/purge CLI, what is captured, the safety and idempotency guarantees, thread-scoped recall, retention/deletion, and the env knobs. |
| [`cpu-only-embeddings.md`](cpu-only-embeddings.md) | Model/dimension pairing, CPU timeout sizing, Ollama and TEI/OpenAI-compatible deployment, plus the reproducible real-endpoint latency/request-count benchmark. |
| [`concepts/memory-lifecycle.md`](concepts/memory-lifecycle.md) | submit → proposed → committed/deprecated; node-local vs on-chain data; confidence decay; corroboration. |
| [`concepts/message-reply-lifecycle.md`](concepts/message-reply-lifecycle.md) | send → claim → reply → **read the reply**. Which surface returns a reply body, why the exact original sender is the only reader, why `replied_by` (not the addressee) is the provenance of the untrusted content, why a reply is untrusted data and never inbound work, why the request payload never comes back through the reply path, and how `before` pages backward so no reply is stranded. Read this if a reply looks "invisible". |
| [`concepts/message-wake-bus.md`](concepts/message-wake-bus.md) | Durable payload-free local inbox wake-up: exact-recipient monotonic sequence allocation, signed `GET /v1/messages/wake` catch-up/SSE, `after_seq` / `Last-Event-ID`, single-consumer leases, crash/reconnect behavior, and why a wake is never delivery, read, presence, claim, or message content. |
| [`concepts/clearance-classification.md`](concepts/clearance-classification.md) | Per-record classification (0–4), the REST-vs-wire default gotcha, and the per-record query gate. |
| [`concepts/rbac-orgs-federation.md`](concepts/rbac-orgs-federation.md) | Orgs, departments, agent clearance, cross-org federation, current fail-closed cross-chain Read/Copy policy, the five-gate query pipeline, and the app-v20 one-chain quorum-scope boundary. |
| [`concepts/app-v26-access-groups.md`](concepts/app-v26-access-groups.md) | The local Access Group contract: explicit Read / Read+Write / Read+Write+Modify member authority, ownership-preserving join/leave semantics, CAS revisions, hard-deny intersections, and the app-v25 → app-v26 migration boundary. |
| [`concepts/app-v27-lifecycle.md`](concepts/app-v27-lifecycle.md) | The current consensus boundary: static reserved shared-domain record-author challenge/reinstate authority with hard denials preserved, and omitted new-task `task_status` canonicalization to `planned`. |
| [`concepts/app-v28-lifecycle.md`](concepts/app-v28-lifecycle.md) | The app-v28 design contract, **activated in v11.23.0**: the public-memory Merkle commitment and the consensus-side co-commit tombstone rule both land in one fork, the ceiling bump is what activates them, and the evidence that landed with it. |
| [`concepts/app-v29-poe-determinism.md`](concepts/app-v29-poe-determinism.md) | The app-v29 contract for architecture-independent PoE arithmetic: deterministic EWMA updates, portable explicitly-rounded log/exp, native cross-architecture golden vectors, mixed-architecture activation evidence, and the strict H+1 replay boundary. |
| [`concepts/app-v30-lifecycle.md`](concepts/app-v30-lifecycle.md) | Active app-v30 H+1 lineage, provenance, taint, generated-write, recovery, and activation-evidence contract. |
| [`concepts/app-v30-taint-payloads.md`](concepts/app-v30-taint-payloads.md) | Active app-v30 taint payload categories: opaque `reason_category` bytes, identity binding, and the defined version/action/scope discriminants. |
| [`concepts/app-v30-taint-client-parity.md`](concepts/app-v30-taint-client-parity.md) | Code-verified serving, count, MCP, SDK, dashboard, and evidence-operator parity for app-v30 taint, including dedicated encrypted evidence storage on PostgreSQL-primary deployments. |
| [`app-v23-access-control-design.md`](app-v23-access-control-design.md) | The v11.16.0 contract for Root, Member/Manager/Admin roles, named security profiles, Access Groups, atomic enrollment, linked federated readers, app-v24 readiness and memory integrity, migration, replay, and state sync. |
| [`app-v25-upgrade-recovery.md`](app-v25-upgrade-recovery.md) | The v11.16.2 strict App-v25 upgrade: immutable new-memory envelopes, automatic historical repair, local writer continuity, record-local quarantine, Root retry/deprecation controls, and readiness semantics. |
| [`concepts/consensus-confidence-decay.md`](concepts/consensus-confidence-decay.md) | CometBFT BFT path, "CometBFT-committed" vs "SAGE-committed", quorum, PoE weights, epochs. |
| [`concepts/block-production-and-idle.md`](concepts/block-production-and-idle.md) | Why an idle chain mints **no** blocks (SAGE has no heartbeat), when a block *is* minted, and how to tell healthy-idle from actually-stuck. Read this before alarming on a frozen block height. |
| [`concepts/voter-operations.md`](concepts/voter-operations.md) | How `proposed` memories become `committed` (the per-node auto-voter), how to *guarantee* auto-commit (`--require-voter` / `voter:` config), the stuck-memory alarm + triage, key safety, and the honest REST-vote caveat. |
| [`write-gate.md`](write-gate.md) | Optional, default-off memory-quality judging: loopback Hunch or a managed local judge, source-evidence uploads, cached verdicts, qualification limits, and the operator review queue. |
| [`writing-memories.md`](writing-memories.md) | How to word memories and tasks so the memory judge keeps the lasting ones: the shape, examples by kind, and what it rejects by design. |
| [`concepts/signer-nonce-fence.md`](concepts/signer-nonce-fence.md) | Per-signing-key nonce ordering and durable fence records across desktop and AMID restarts; chain-proven reconciliation, desktop operator recovery, and the limits when signed bytes are lost. Read this before restarting a fenced signer or claiming nonce inversion is "fixed". |
| [`concepts/content-validation-gate.md`](concepts/content-validation-gate.md) | The optional Layer-2 content-validation gate (`outcome_class`-keyed reject hook) and the deployment **arming seam** — both the stateless `contentvalidator.SetProvider` and the context-aware `SetProviderWithContext` (exposes the on-chain `RoleResolver` for signer-authority checks) — enabling it without patching the cmd entrypoints. |
| [`federation-and-brain-api.md`](federation-and-brain-api.md) | The v11 HTTP surface: trust-only JOIN over direct HTTPS or libp2p relay/NAT traversal; explicit pairwise agent exports with default borrowed Read of their owned trees and receiver-side narrowing; independent manual Read/Copy grants; receiver-controlled Copy subscriptions; authenticated agent messaging; and `/fed/v1/pipe/event`. Transport, peer policy, contacts, and pipeline work are off-consensus; tx-33/34 preserves agreement compatibility. The Write field/route remains reserved and fails closed. |
| [`reranker-and-setup.md`](reranker-and-setup.md) | The v11 local-engine and setup surface: create-or-join/private-or-shared onboarding, Synaptic Ledger recovery acknowledgement, portable memory-backup boundaries, recall-tuning clamps, managed semantic memory setup (`/v1/dashboard/embeddings/*`, pinned Ollama runtime + readiness-gated model pull), the reranker config endpoint (`kind` field + verify-on-enable), the managed llama.cpp sidecar (`/v1/dashboard/reranker/setup/*`, pinned assets + sha256 + adopt-not-respawn), the TEI vs llama.cpp rerank dialects, and `embedding_provider` stamped at insert. Mostly off-consensus; imported memories re-enter the normal consensus lifecycle. |

**Experimental interoperability:** [`../design/noesis-outcome-receipts.md`](../design/noesis-outcome-receipts.md)
defines the public-only, off-consensus outcome receipt used to exchange
reproducible memory-evaluation evidence with external value systems. It adds no
stable REST or MCP route and grants no memory or governance authority.

---

## Quick answers

| You want to… | Go to |
|--------------|-------|
| Upgrade an existing node to a newer release (incl. v10.x → v11) | [`../UPGRADING.md`](../UPGRADING.md) — v11.18.0 minimum, full backup/restore, preflight, the app-version ladder, governed legacy-lineage recovery, and app-v23 admin migration |
| Upgrade without handling governance state manually | Use the desktop updater; it validates canonical `/upgrade/governance-status`, snapshots compatible in-flight state, and restarts automatically. `sage-gui upgrade status` is a technical diagnostic; see [`../UPGRADING.md`](../UPGRADING.md) |
| Boot your memory at conversation start | **Boot sequence** below, then [`mcp-tools.md`](mcp-tools.md) |
| Submit a memory with a clearance level | [`python-sdk.md`](python-sdk.md) `propose()` / [`rest-api.md`](rest-api.md) `POST /v1/memory/submit` |
| Understand why another agent can't see your memory | [`concepts/clearance-classification.md`](concepts/clearance-classification.md) + [`concepts/rbac-orgs-federation.md`](concepts/rbac-orgs-federation.md) |
| Sign a request correctly | **Request signing** below |
| Know what "committed" actually means | [`concepts/consensus-confidence-decay.md`](concepts/consensus-confidence-decay.md) |
| Know if a memory will decay | [`concepts/memory-lifecycle.md`](concepts/memory-lifecycle.md) |
| Configure uncapped, consensus-safe memory cleanup | [`concepts/memory-cleanup.md`](concepts/memory-cleanup.md) |
| Understand why your chain's block height isn't moving | [`concepts/block-production-and-idle.md`](concepts/block-production-and-idle.md) |
| Make sure submitted memories actually get committed (not stuck at `proposed`) | [`concepts/voter-operations.md`](concepts/voter-operations.md) |
| Work out why one signing key suddenly refuses everything with `ErrSignerFenced` (503), or why an update refuses to restart | [`concepts/signer-nonce-fence.md`](concepts/signer-nonce-fence.md) — and do **not** restart to clear it; that is the action that loses the transaction |
| Pair two SAGE nodes, export participating agents for default borrowed Read, or change manual Read/Copy without re-pairing | [`federation-and-brain-api.md`](federation-and-brain-api.md) — “Trust and directional peer RBAC” |
| Find and message an agent on this SAGE or a connected SAGE in one lookup | [`mcp-tools.md`](mcp-tools.md) — `sage_find_agent` searches both by default, then pass its exact `to` to `sage_message_send`; [`federation-and-brain-api.md`](federation-and-brain-api.md) — internal compatibility transport `POST /fed/v1/pipe/event` |
| Read the reply a recipient returned for a message **you** sent | [`mcp-tools.md`](mcp-tools.md) — `sage_inbox.reply_items` for the normal one-call poll (v11.18.4+) or `sage_message_replies` for explicit backward paging; [`concepts/message-reply-lifecycle.md`](concepts/message-reply-lifecycle.md). `sage_message_status` remains deliberately payload-free. |
| Name the exact MCP session of this agent that should act | [`mcp-tools.md`](mcp-tools.md) — `sage_sessions` lists this caller's own live claimant sessions on this node; session IDs are coordination metadata, not authorization principals. |
| Wake an exact local supervisor when canonical inbox work is durably inserted | [`rest-api.md`](rest-api.md) — signed `GET /v1/messages/wake`; [`concepts/message-wake-bus.md`](concepts/message-wake-bus.md) |
| Discover connected SAGEs and live-read a domain they share | [`mcp-tools.md`](mcp-tools.md) — `sage_federation`, then `sage_recall` with `federated=true` |
| Distinguish internet federation, app-v20 quorum replication, and local-vs-network snapshot recovery | [`concepts/rbac-orgs-federation.md`](concepts/rbac-orgs-federation.md) — “v11.9 quorum scopes are not cross-chain federation” |
| Understand Root handover or why a federated agent is read-only | [`app-v23-access-control-design.md`](app-v23-access-control-design.md) + [`concepts/rbac-orgs-federation.md`](concepts/rbac-orgs-federation.md) |
| Create a local Access Group, choose its authority, or understand join/leave behavior | [`concepts/app-v26-access-groups.md`](concepts/app-v26-access-groups.md) |
| Understand why an upgrade is repairing, partially displaying, or preserving historical memories | [`app-v25-upgrade-recovery.md`](app-v25-upgrade-recovery.md) |
| Configure SAGE via environment variables | [`environment-variables.md`](environment-variables.md) |
| Benchmark or tune embeddings on a CPU-only node | [`cpu-only-embeddings.md`](cpu-only-embeddings.md) |

---

## Critical facts (the ones agents get wrong)

### Boot sequence (MCP)
1. `sage_inception` — **very first action every conversation.** Loads your stored memory context. The superseded `sage_red_pill` alias is no longer registered or callable.
2. `sage_turn` — **every turn.** Atomically recalls committed memories for the topic *and* stores your observation. Also auto-checks the unified message inbox.
3. `sage_reflect` — after tasks. Store dos and don'ts.

This is advisory. The server never blocks or pads unrelated work merely because
`sage_turn` has not been called recently. See [`mcp-tools.md`](mcp-tools.md).

### App-v23 access control: role, scope, clearance, and Root are separate

Current app-v23 policy composes four independent questions:

- **Member, Manager, or Admin** determines which verbs a local agent may use.
- **Access Groups** determine the local-agent/domain scope for derived access.
- **Clearance 0–4** caps the classification an agent may read.
- **Named security profiles** add hard restrictions that override roles,
  groups, and grants.

CEREBRUM Root is not an Admin role or an agent roster entry. It is one immutable
authority principal whose current credential can be handed over without
rewriting domains, memories, authorship, or earlier blocks. Federated linked
readers are a separate node-local principal kind: they can receive exact,
classification-bounded live Read and untrusted pipeline messages, but never
local membership or mutation authority. See
[`app-v23-access-control-design.md`](app-v23-access-control-design.md).

### App-v24 memory integrity and first-party readiness

App-v24 is the strict H+1 successor to app-v23. It binds every new memory's
canonical content hash to the exact submitted content and preserves that hash
through terminal lifecycle transitions. A governed re-anchor can repair
eligible historical terminal rows without changing content, authorship,
domains, or prior blocks.

A fresh direct-v23 Mynah node remains `waiting_for_app_v24` until its next
admitted transaction will execute under app-v24. Consensus independently blocks
that exact Companion enrollment's pre-v24 memory/co-commit writes. The barrier
does not apply to ordinary upgraded agents, which retain app-v23 write behavior
while activation completes. See
[`app-v23-access-control-design.md`](app-v23-access-control-design.md) — “App-v24
readiness and memory-write barrier.”

### App-v25 historical recovery and domain continuity

App-v25 is the strict H+1 successor to app-v24. It gives every new memory ID a
single immutable canonical envelope—content hash, author, domain, and
classification—so an ID can be replayed exactly but cannot be repurposed into a
different memory. During the one-time upgrade worker, sound historical evidence
is repaired automatically through bounded, Root-authorized and
validator-attested batches. Invalid or incomplete evidence is quarantined one
record at a time; it does not make the whole brain empty or prevent other
agents from working.

For a recovered multi-writer local domain, SAGE restores the verified writers'
read/write continuity through a dedicated local Access Group. The earliest
verified historical writer remains owner; if that identity cannot safely be
used, CEREBRUM Root owns the domain rather than guessing. Unresolved records
remain preserved, and only current Root may retry the scan or explicitly
deprecate the exact unresolved inventory. See
[`app-v25-upgrade-recovery.md`](app-v25-upgrade-recovery.md).

### Clearance / classification (legacy overloaded integer)

Before app-v23's explicit role model, the same `0–4` integer was also described
with an operational meaning:

| Value | As **data classification** (memory records) | As **operational clearance** (agent capability) |
|-------|---------------------------------------------|-------------------------------------------------|
| 0 | PUBLIC — any federated org (gate-exempt) | (None) |
| 1 | INTERNAL — own-org agents (clearance ≥1) | Read |
| 2 | CONFIDENTIAL — own-org agents (clearance ≥2); grants/federation add cross-org | Read + Write |
| 3 | SECRET — own-org agents (clearance ≥3), dept scope; grants/federation additive | Validate |
| 4 | TOP SECRET — named agents via grant, dual-approval | Admin |

The **memory record** meaning remains the data-classification column. Under
app-v23, do not infer Member/Manager/Admin from this number. See
[`concepts/clearance-classification.md`](concepts/clearance-classification.md).

**Within-org reads are clearance-gated, not grant-gated.** The per-record gate is an **OR** over three additive paths (`HasAccessMultiOrg`): *direct grant* → *same-org clearance ≥ the record's level* → *federation ceiling ≥ level*. So a same-org agent with sufficient clearance reads a CONFIDENTIAL/SECRET record **without** any grant; explicit grants and federation extend access (typically cross-org), they are not a within-org requirement. See [`concepts/rbac-orgs-federation.md`](concepts/rbac-orgs-federation.md) for the resolution algorithm.

### The classification submit rule (v6.8.6+)
- On a **REST/SDK submit**, an **omitted** `classification` is stored as **PUBLIC (0)** — *not* INTERNAL.
- Pass an explicit level to classify: `classification=3` for SECRET, `4` for TOP SECRET.
- Python SDK: `client.propose(content=..., memory_type="fact", domain_tag="audit", confidence=0.9, classification=3)`.
- The INTERNAL default you may have heard about applies only to the **wire codec when replaying old on-chain txs** that predate the classification byte — it does *not* affect new submissions.

### Request signing
All authenticated REST endpoints use an Ed25519 signed-request scheme. The signed message includes the **method, path, body, timestamp, and a fresh 8-byte nonce**, with the nonce sent in the `X-Nonce` header. The SDK does this for you. Hand-written current clients must also include it: although the generic verifier temporarily recognizes the historical nonce-less shape, exact message, acknowledgement, receipt, and delegated-governance actions reject it. After app-v17 activation, consensus also binds delegated proofs to that exact signed action, block-time freshness, and a single-use on-chain marker; the REST process is not trusted to attest the action. See [`python-sdk.md`](python-sdk.md) (`auth.py`) and [`rest-api.md`](rest-api.md).

After app-v20, governance adds a validator-and-chain session binding: the
configured operator first signs `GET /v1/governance/context`, then includes its
`validator_id` and `governance_domain` in the signed propose/vote/cancel body.
Consensus validates both before claiming the proof, so a proof cannot be
transplanted to another validator or chain. Current SDK and MCP clients perform
this context fetch automatically. The authenticated response also reports
`validator_active` and an exact sorted `active_validators` ID/power roster read
from persisted ABCI state, allowing restart readiness to be checked against
CometBFT without treating the consensus RPC as proof of application storage.

---

## Drift corrected in v11.18.2

Three claims inside this reference directory were wrong and have been fixed. They
are recorded here because agents may have cached them.

- **`mcp-tools.md` listed `GET /v1/pipe/results` under `sage_turn`'s REST calls.**
  False. `sage_turn` never called it — a repo-wide grep for `pipe/results` in
  `internal/mcp/tools.go` returned zero hits before v11.18.2, and the retired
  `message_replies` turn channel was removed in `b0e7ca9e`. What `sage_turn`
  actually does is three payload-free reads, all issued by
  `Server.checkPipelineInbox` (`internal/mcp/tools.go`, called from `toolTurn`):
  `GET /v1/pipe/history/inbox?count_only=1`,
  `GET /v1/dashboard/task-notifications?limit=5`, and `GET /v1/pipe/updates?limit=5`.
  It calls neither `GET /v1/pipe/results` **nor `GET /v1/pipe/inbox`** — the
  latter is a claiming route, registered in `nonReplayableGETPaths`
  (`internal/mcp/server.go`) and pinned as single-attempt by
  `internal/mcp/signing_nonce_test.go`, and naming it here would have made
  turn-time reads look like they consume pending work. The advertised reply read
  is now `sage_message_replies`.
- **`rest-api.md` said a `GET /v1/pipe/results` row "also contains its original
  request".** False. `GetCompletedForSender` (`internal/store/sqlite.go`) never
  selects `payload`. `payload_authority:"request_only"` on that surface labels
  the retained `intent` only. The `payload` key is present-but-empty because
  `store.PipelineMessage.Payload` has no `omitempty`. The projection *does*
  select `claimed_by` and expose it as `replied_by`: that is the provenance of
  untrusted, model-consumed content, not request payload, and the same sender
  already sees it via `sage_message_history(folder="outbox")`.
- **`mcp-tools.md` told a sender to "inspect it with `sage_message_status`" when
  the inbox was clean.** Misdirecting: `sage_message_status` is deliberately
  payload-free and returns no reply body. The correct read is
  `sage_message_replies`, or `sage_message_history(folder="outbox")` for the
  untruncated text.

## Related docs (reconciled through v11.26.10)

These were stale earlier in v8 and have now been reconciled against the code. Where any of them still disagrees with this reference, this reference wins.

- **[`upgrade-lineage-repair.md`](upgrade-lineage-repair.md)** — app-v21 → app-v22 create-only legacy-lineage inventory, independent validator verification, explicit-vote ceremony, and unverified-history anchor fallback.

- **`api/openapi.yaml`** — the machine-readable **network/agent REST** spec, reconciled to the core remotely callable surface (including the v11.5 `reinstateMemory` operation; `classification` on `MemorySubmitRequest`; `task` in `MemoryType`; `tx_hash` on vote responses; clearance-0 labeled PUBLIC; `/v1/agent/register` documents 201-new / 200-idempotent). It intentionally excludes the same-machine, loopback-only human CEREBRUM control plane under `/v1/dashboard/**`; those operator routes are documented in [`rest-api.md`](rest-api.md), the app-v23 design, and the app-v26 Access Group reference. This exclusion is a trust boundary, not missing SDK coverage. *(A few org/federation/dept GET responses are typed as generic objects — their store models live outside the REST package; fill in later if needed.)*
- **`docs/ARCHITECTURE.md`** — accurate: it documents *both* the operational and data-classification meanings of the 0–4 integer, and treats BadgerDB as authoritative with SQLite as legacy fallback. Documents PoE-weighted quorum (Phase 2, live since v8.2/`app-v3` and complete through v8.4/`app-v5`): post-fork blocks weight each vote by the validator's demonstrated PoE track record; the equal-weight (1.0) branch is retained only for pre-fork byte-identical replay. For precise per-record gate logic with file:line, prefer [`concepts/`](concepts/).
- **`sdk/python/README.md`** — reconciled: signing docs now include the nonce/`X-Nonce`, `propose()` documents `classification`, and `hybrid()`/`forget()`/`list_orgs_by_name()` are in the tables. [`python-sdk.md`](python-sdk.md) is the fuller reference.

**Known gap (v11.18.2, Python SDK):** `SageClient.pipe_results()` /
`AsyncSageClient.pipe_results()` already reach `GET /v1/pipe/results`, so a Python
sender *can* read replies today. Three things are missing and are documented as
"not yet implemented" in [`python-sdk.md`](python-sdk.md) rather than as shipped
API: (1) no client method exposes the additive `?count_only=1` probe, (2) no
client method exposes the `?before=` backward cursor, so a Python caller can only
reach the newest ≤20 replies, and (3) there is no canonical `message_replies()`
name matching the MCP tool and the rest of the v11.17 Messages vocabulary. All
three are additive client-side changes; the REST route needs nothing further.

---

## How this reference stays honest

Each file carries its own `Verified against …` header. Some stable legacy surfaces intentionally
retain older verification pins; v11-specific files carry v11 headers. The documents are derived
from — and cite — the actual code, not aspirational design. When the code changes, re-verify the
affected file and bump its header. **Never document a feature that isn't in the code yet.**
