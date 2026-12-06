# App-v30 taint client and count parity

This matrix records the code-verified serving behavior for governance taint. It
does not activate app-v30 or claim that an unavailable result proves absence.

| Surface | Contract | Verification |
|---|---|---|
| REST query, search, hybrid | Authorized records that hit the bounded taint ancestor walk are withheld. The response relays the content-free `taint_coverage` object; an empty affected recall sets `index_status="unavailable"`. | `appV23_taint_coverage_test.go` |
| REST list | Tainted rows are withheld. `taint_coverage` makes `total_exact=false`; `total` remains a visible lower bound and `has_more` describes further known readable rows. | `appV23_taint_coverage_test.go` |
| REST get by ID | Policy denial is evaluated first. A confirmed taint returns problem type `memory-tainted`; pending coverage returns `memory-taint-pending`; indeterminate traversal remains a `503`. | `appv30_taint_disclosure_test.go` |
| REST tasks, pending, and timeline | These exact-only routes do not represent partial records. Authorized taint uncertainty returns `503` without `taint_coverage` and without record content. | `appV23_taint_coverage_test.go` |
| REST task notices | Definitive taint and pending lineage holds omit the task. Authorization or canonical-state uncertainty fails the page rather than silently consuming the notice. | `appv30_task_notice_canonical_test.go` |
| MCP recall and turn | `taint_coverage` is relayed; an affected empty recall is not treated as a complete empty result. | `internal/mcp/taint_coverage_test.go` |
| MCP list, status, and stats | Per-page uncertainty is sticky. `breakdowns_complete=false`, and a zero total is reportable only with an exact exhausted stream. | `internal/mcp/taint_coverage_test.go` |
| MCP inbox | Tainted and taint-pending task notices are omitted; canonical or authorization uncertainty fails closed. | `appv30_task_notice_canonical_test.go`, `messages_tools_test.go` |
| Python sync and async clients | `MemoryQueryResponse` preserves `index_status` and `taint_coverage`; `MemoryListResponse` preserves `taint_coverage`. Typed `SageTaintError.taint_state` distinguishes tainted from pending. | `sdk/python/tests/test_taint_errors.py`, `test_client.py`, `test_async_client.py` |
| `sage-cli` | The CLI exposes key generation, Comet status, health, and version only. It has no memory read, count, export, or task surface that can misreport taint coverage. | `cmd/sage-cli/main.go` |
| CEREBRUM reads, stats, tags, tasks, and exports | The app-v23 canonical projection walk withholds tainted content and does not classify taint as projection corruption. Aggregate and tag counts are derived from the canonical safe subset. | `appv23_projection_taint_audit_test.go`, `appv23_projection_visibility_test.go` |
| SQLite and PostgreSQL serving queries | SQL taint mirrors are pre-filters only. Badger canonical classification remains authoritative for disclosure and uncertainty. Raw store statistics are not directly exposed as app-v23 serving totals. | `domain_space_taint_completeness_test.go`, `memory_projection_taint_state_parity_test.go` |
| Operator evidence config/upload/read/delete | Current Root or the exact domain owner may operate one domain. Evidence is content-addressed, encrypted at rest when the node vault is enabled, and never enters consensus input. | `web/taint_evidence_handler_test.go`, `internal/store/taint_evidence_test.go` |
| Decision pin/release | Apply execution pins the canonical digest to its decision. Cleanup completion queues release until the matching consensus commit succeeds; missing evidence stays missing rather than clearing taint. | `internal/abci/appv30_governance_test.go` |

## PostgreSQL-primary deployment

The consensus projection remains PostgreSQL, while evidence retention uses a
dedicated local SQLite database and a separate owner-only 32-byte recovery key.
The evidence database is encrypted with that key and is never copied into the
PostgreSQL projection or consensus state. The same operator routes are mounted
through AMID and CEREBRUM. Evidence survives restart and remains unavailable
when the local key is missing or has unsafe permissions.
