# Concrete owner change request: invocation authority and BLUE producer designation

Implementation base core: `3167b816444b10d19328063e2925d34699ea3441` (v11.25.13). Its auto-vote ceiling is29 and compiled execution ceiling30. Product remains pinned to core62723cc. Product issue2240 remains open; corePR525 remains closed, with no new owner reply after our focused11/28 request. This proposal follows the closure's request for a minimal provider extension, not the abandoned Tx41/state design.

## Recommended approval wording

Approve the focused core invocation-context extension and product policy below: an active normalized member principal (never Root/admin/unknown) may produce `blue-observation` only when official submit authorization independently allows its write AND the current Root principal owns the exact `blue-observation-producer` designation domain and issued that principal an exact, unexpired level1 membership grant there. Do not reinterpret ordinary observation write grants as designation. Activate the changed decision only at a newly allocated, governed future consensus upgrade boundary; preserve all earlier execution, including H381371 Code18. Implement and qualify this extension without Tx41/new authority storage or live grants. Allocate the concrete fork identifier and chain-specific activation height through the existing coordinated upgrade mechanism before any release enables it. There is no universal height381371 floor: old-chain replay at that height remains unchanged, while a fresh chain may activate its governed fork at a lower height. Production dispatch uses the standard chain-bound fork-active predicate, never a caller-supplied height argument.

This is one policy approval, not a request for the user to choose a Go API. The remaining technical allocation is the next accepted upgrade identifier and its future committed activation height; app-v30 is already used for lineage/taint, so this proposal does not reuse it or invent app-v31 silently.

## Existing protocol can represent separate designation

* `appV23GrantControlDecision` (`internal/abci/appv23_local_rbac.go:692`) lets Root claim an unowned non-shared domain through the existing grant flow. Admin/ordinary permitted actors can also claim domains, so a merely existing marker is insufficient.
* `processAccessGrant` (`internal/abci/app.go:8482`) validates level, future expiry, identity, ownership and optional expected-owner binding. Its stored granter is normalized by `appV23PrincipalIDForCredential` (`app.go:9085`) to the stable Root principal, not a transient Root credential.
* `GetAccessGrant` (`internal/store/badger.go:3020`) reads the exact tuple through `s.view`, including the active scoped transaction. It can distinguish missing from backend failure. `GetDomainOwner` supplies exact leaf ownership; do not substitute owning ancestor.
* Proposed designation is only exact level1 on the reserved marker, exact Root leaf owner and exact Root granter, exact effective producer principal, active normalized member enrollment, non-Root recipient, unexpired by deterministic block time. Admin-issued grants, ancestor/group/federated grants, write/modify levels, unknown/error evidence and raw legacy role all fail closed.
* Normal Root credential rotation preserves the principal; designation therefore survives until existing revoke/expiry. No nonexistent grant purpose or Root-generation field is claimed. Root can revoke through the existing grant mechanism. A preclaimed marker is a provisioning conflict: fail, never seize it automatically.

## Minimal implementation delta requiring owner approval

1. Add an optional context-aware validation entry point, keeping existing Provider, ProviderWithContext, RoleResolver and Validate behavior unchanged. Frozen registration remains boot-time; request context is supplied only during execution and must never be retained.
2. At the existing content-validation call in `SageApp` around app.go5824, build copied evidence from the EXECUTING app/scoped Badger transaction. Bind chain, height, block time, authenticated subject, effective principal, target domain AND one requested designation domain. Reuse the already computed official ordinary-write decision, including capabilities/denials and multi-org rules; do not recreate it from grants.
3. Implement only the bounded exact ownership/grant/enrollment projection needed by this call. No raw store, arbitrary SQL/iteration, committed REST snapshot, wall clock, network or boot-app closure exposed to validators. Same-block grant/revoke and finalize clone isolation must be tested against real store fixtures.
4. Product BLUE provider uses the separate marker policy only after the future upgrade. Before that boundary invoke the exact old validator. Default core without the optional product provider stays unchanged. Historical replay fixtures must pin H381371 Code18, inline/staged migration, and pre-boundary bytes.

## Prepared additive qualification artifact

Isolated worktree `/private/tmp/sage-provider-authority-contract-20261129`, branch `codex/invocation-authority-contract-proposal-20261129`, base3167b816. Only new proposal files, no existing implementation edited:

* `internal/contentvalidator/invocation_authority_proposal.go`
* `internal/contentvalidator/invocation_authority_proposal_test.go`

The proposed DTO explicitly separates target `Domain` and `RequestedDesignationDomain`. Resolve binds the full invocation and exact grant to the requested designation, rejects cross-scope substitution, copies scalar values and has no lifetime cache. The test-only product qualification (production policy belongs exclusively in the product overlay) requires the exact marker policy above. Test heights are synthetic, not a production fork allocation.

Validation: `GOCACHE=/private/tmp/sage-provider-contract-gocache GOPROXY=off go test ./internal/contentvalidator -run TestProposal -count=1` PASS. Includes cross chain/height/time/subject/principal/target/designation, unavailable evidence, copy isolation, exact malformed grant, ordinary-write-only refusal, Root owner/granter, level1-only, expiry and historical/future boundary negatives.

This is reviewable executable contract qualification, NOT implemented production authority. No real store adapter, registry dispatch, fork wiring, producer designation, deployment or chain mutation has occurred. Those owner-approved implementation steps and real scoped-store/replay tests remain necessary; the fact DTO alone does not close issue2240 or prove fullSOC readiness.


## Approved optional implementation (still no activation)

The subsequent user approval authorizes the generic implementation now on this branch. Existing `ContentValidatorRegistry.Validate`, Provider, ProviderWithContext and RoleResolver remain unchanged. `RegisterInvocationValidator(domain,class,designationDomain,requiredVersion,validator)` requires a matching legacy validator and explicit version above the existing compiled-rule floor30. No version is allocated by this API.

`SageApp` now independently routes future invocation validation alongside its existing v7/v14 legacy window. All current builds remain on their old path: the production resolver requires a requested version above30 AND at or below the binary's actual `maxCompiledAppVersion` (currently30). `maxSupportedAppVersion`29 is only auto-vote readiness and is not used for authority. A future separately reviewed compiled fork allocation is still required. The resolver uses authenticated fresh-genesis baseline or exact canonical applied-upgrade audit record, with strict height greater than AppliedHeight (H+1). It does not use a deployment callback, boolean flag, environment setting or arbitrary height.

Facts are extracted by the executing app from its scoped Badger store after the full official write authorization succeeds. Same-block exact grant/revoke changes are visible to that clone and invisible to the original app until commit. The registry receives copied scalar evidence, never an app/store callback. Missing/unreadable context is a deterministic rejection after activation; unsupported future versions leave legacy behavior untouched. Future domain activation includes unknown/empty classes so existing closed-domain rejection cannot be bypassed on fresh or post-v14 chains.

Focused tests cover real scoped-store grant/revoke/expiry and clone isolation, actual existing upgrade receipt storage with a simulated future compiled ceiling, strict activation H/H+1, fresh lower-height activation, current inactive dispatch, and future closed-domain unknown/empty classes. The BLUE-specific membership policy remains test-only in core and is implemented separately in the product overlay. No new transaction, consensus storage schema, fork allocation, producer grant, deployment or activation is included.
