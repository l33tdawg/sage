# App-v30 lineage, provenance, and taint lifecycle

App-v30 is the active consensus state-machine version from v11.26.0. The
auto-vote readiness ceiling and the compiled ceiling are now 30 and 31
respectively: app-v30 can advance through ordinary validator auto-votes, while
app-v31 remains compiled but explicit and dormant.

The activation block itself still executes app-v29 behavior. Authenticated
lineage, app-v30 provenance, taint admission, taint governance, generated-write
accounting, and the app-v30 recovery rules begin strictly at H+1. Historical
blocks continue to replay under the app version that originally committed them.

## Active rules

- A memory submission may carry 1–16 canonical `derived_from` parents. Every
  parent must name the local chain, a committed or challenged memory, its exact
  lowercase SHA-256 content hash, and a record the submitting caller can read.
- The consensus path stores deterministic forward and reverse lineage indexes.
  The same-block parent case is resolved against committed block state rather
  than an eventually consistent SQL projection.
- App-v30 provenance binds each accepting credential, principal, and applicable
  Root generation. Co-commit provenance binds every coauthor. SQL mirrors are
  advisory and never authorization or consensus input.
- Taint apply and clear decisions are canonical governance payloads. The
  consensus path validates the target, scope, signer independence, and clear
  reference before changing committed state.
- Generated writes are reserved before execution and checked again in Prepare,
  Process, and Finalize. A block may generate at most 4 MiB of app-v30 state,
  and may execute at most four expand or cleanup work transactions.
- Startup recovery rebuilds missing reverse-lineage edges where the canonical
  forward state proves them, then validates lineage and taint indexes. A
  malformed index or taint record fails closed instead of serving a partial
  authority view.

## Activation evidence

The ceiling bump ships only with all of the following evidence:

- the complete app-v6 through app-v30 governance ladder on four native arm64
  validators and four native amd64 validators, with byte-identical AppHash at
  the activation block and the first two post-activation blocks;
- the same ladder on a genuinely mixed two-arm64/two-amd64 validator quorum;
- the consensus fault gates, including real-process partition, crash, restart,
  replay, and authorized state-sync recovery at exact app-v30 state;
- the real-code taint benchmark on arm64 and amd64 with one matching
  deterministic result digest;
- app-v30 fresh-quorum lineage, taint apply/clear, crash/restart, catch-up, and
  authorized network state-sync proofs; and
- app-v31 remains explicit: it requires the exact app-v30 predecessor and a
  quorum-approved plan, with invocation decisions beginning at H+1.

No activation step resets a chain or rewrites historical app versions.
