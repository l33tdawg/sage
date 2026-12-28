# CEREBRUM temporal audit trail — receipt inventory

**Date:** 2026-12-16
**Scope:** live `Try v12` read-only Audit trail view
**Status:** implemented as a client-side composition of existing authorized reads;
no consensus change, transaction type, or AppHash state is added.

The offline study shows the intended time-scrubbable subject-thread model, but
its sample arrays are not evidence. The live view joins only receipts that the
node already exposes with their own authorization checks, identity bindings,
timestamps and failure semantics.

## Available receipts

| Receipt | Authoritative read | Evidence class | Time semantics | Identity semantics | Authorization / failure boundary |
|---|---|---|---|---|---|
| Committed record and declared lineage | `GET /v1/dashboard/memory/{id}/lineage` | Consensus ledger projection | Record `created_at`; declared sources and derived records have their own creation times | Redacted `CEREBRUM Root` label or exact submitting identity; `content_hash` and domain pin the record | Current dashboard visibility and taint classification; inactive app-v30 returns `Sage-Lineage: inactive`; reverse fan-out is bounded to 32 visible children |
| Filing citation metadata | `lineage.message_citation` (body only with `message=1`) | Commitment-time citation binding on the local filing | Cited request `sent_at` or reply completion time | Exact sender and recipient IDs, `message_id`, `part` | The citation can disappear when retention or message visibility changes; body reveal rechecks both lineage and message history |
| Loaded memory graph | `GET /v1/dashboard/memory/graph` | Bounded committed-memory projection | Node `created_at`; graph retrieval time is separate | Filing agent ID and optional current local name hint | Up to 250 committed records; domain edges are layout hints and never evidence; cached or partial projections are labeled |
| Local task changes | `GET /v1/dashboard/tasks/{id}/ownership?card=true` | Local off-chain workflow record | `recorded_at`, local decimal `sequence` | `actor` only for `pickup` and `agent_status`; board assignment/status changes have no individual actor | Requires current task visibility; newest 100 per page; missing history is not reconstructed; an edit link must be visible from both sides |
| Assignment notices | Same ownership response | Local durable notice record | `created_at` and optional `acknowledged_at`, independent of assignment change time | Exact recipient `agent` and assignment `version` | Newest 100 per page; acknowledgment does not prove pickup; version gaps are shown, not filled |
| Retained message history | `GET /v1/dashboard/pipeline?history=1…` through `TrailMessages` | Retained local/federated message history | `created_at`, optional `claimed_at`/`completed_at`; delivery deadline is not deletion time | Sender/recipient IDs or chain-scoped remote identities; participant direction stays separate | Checked separately from memory access; bounded pages; retention/visibility changes clear the result; a message ID mention is not a citation |
| Live activity stream | `GET /v1/dashboard/events` and federation activity SSE | Present-time operational notification | Delivery/arrival time on this device, not historical event time | Often absent or payload-free | Never replayed into the audit trail; it only prompts fresh authorized reads |

## Explicitly separate receipts

Claimant-session receipts (`GET /v1/messages/claimed-elsewhere`,
`GET /v1/messages/own-claimed-unfinished`, and per-message claim/handoff
responses) are exact-caller coordination metadata. They can identify a current
claimant session or payload-free claim revision, but they are not task
assignments, completions, or memory citations. They are not joined to this
view because the dashboard has no generic operator projection that preserves
their exact-caller boundary.

## Implemented scope

The live **Trace audit trail** dialog joins:

- the selected committed record, its declared sources and derived records;
- a filing citation header, without fetching message text;
- local task changes, assignment notices, separately timed acknowledgments
  and edit links for a verified native task, each labeled outside consensus;
- an exact-ID contributor filter, loaded-evidence text search and a recorded
  time cutoff over those entries;
- a separate **Messages tied to this record** view using the existing
  `TrailMessages` authorization and citation checks.

The view never derives an assignment, handoff, completion or citation from
free text, current status, a display name, or a same-day timestamp. It hides
all evidence if any required recheck fails or changes. Undated entries are
shown separately and are never assigned an inferred time.

Refreshing keeps the selected timestamp even if an earlier event disappears.
Search and the contributor list use the events within the cutoff. A later
acknowledgment is not part of the original notice, and neither proves pickup.

## Remaining limits

- The timeline shows the newest 100 local task changes and notices and states
  when older pages may exist; full paging remains in Task ownership.
- Message history stays a separate lazy subview so memory access alone never
  grants message access or triggers payload reads.
- The view is read-only and does not create, amend, backfill or export events.
- Claimant-session evidence remains separate until an operator-scoped,
  privacy-preserving projection exists.
- Automated Chromium and WebKit fixture coverage is not installed-app,
  VoiceOver, signed-candidate or production-node acceptance.
