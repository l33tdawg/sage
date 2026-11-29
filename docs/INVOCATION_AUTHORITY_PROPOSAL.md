# Optional invocation-scoped content validation

The generic registry now supports an optional invocation-aware validator alongside its existing legacy validator. The executing `SageApp` projects copied deterministic authority facts from its own scoped Badger transaction. No new transaction type or consensus storage schema is added.

App-v31 is the compiled activation boundary for this optional mechanism. Existing and fresh pre-v31 chains retain their previous decisions. Core does not install a product provider, designate a producer, grant access, change a release pin, or activate a deployment. A downstream provider must explicitly register its rule for version 31; an existing chain also requires an explicit quorum-approved app-v31 plan.

## Registration and dispatch

`RegisterInvocationValidator(domain, outcomeClass, designationDomain, requiredVersion, validator)` is boot-only and requires a matching legacy content validator. The invocation validator receives the memory record and scalar `InvocationAuthorityEvidence`; the registry never captures an executing app/store callback or retains request context. Existing Provider, ProviderWithContext, RoleResolver and `Validate` APIs keep their behavior.

Registration requires an explicit version greater than the existing compiled-rule floor 30. Production dispatch additionally requires that version at or below `maxCompiledAppVersion`, currently 31. Registrations above 31 remain inactive. `maxSupportedAppVersion`29 controls auto-vote readiness; it is not the execution-capability ceiling and is not used for this decision.

The app-v31 allocation uses the existing authenticated fresh-genesis baseline or exact canonical applied-upgrade record. Applied records must match the requested name/version and have a positive applied height; execution begins strictly after that height (H+1). A fresh chain can begin at its approved version from height 1. There is no universal height 381371 minimum, environment enable flag, arbitrary provider predicate, or caller-selected production height.

The invocation path is independent of the old v7/v14 validation window, allowing fresh and post-v14 chains to reach it after activation. The old window remains unchanged before activation. Activation is considered across the domain's invocation registrations, so an unknown/empty outcome class still reaches existing closed-domain rejection. Open unknown classes retain their legacy pass-through behavior.

## Authority projection

The copied invocation binds chain ID, execution height, deterministic block time, authenticated signing credential, effective principal, target domain, and requested designation domain. Evidence includes current normalized enrollment role/active status, current Root principal, exact designation-domain owner, and the exact grant tuple for that domain and effective principal. Missing grant is distinct from a lookup failure; unavailable or mismatched evidence rejects deterministically after activation.

The app supplies ordinary-write success only after the complete existing submit authorization path has succeeded. It does not substitute an intermediate `v23WriteAllowed` result, raw role, grant-only approximation, or REST projection for that decision. Exact grant expiry is copied without wall-clock filtering; product policy evaluates it against the invocation's block time.

The extraction method runs on the executing app/clone. Same-block scoped grant/revoke changes are visible there, while the original app cannot observe speculative state. The shared frozen registry receives only copied facts.

## BLUE policy boundary

Core contains no BLUE-specific production policy. A test-only qualification illustrates the separately approved product rule: active normalized member, non-Root recipient, ordinary write independently allowed, exact Root-owned `blue-observation-producer` domain, and exact unexpired level 1 grant issued by the stable Root principal to the effective producer principal. Ordinary observation write grants, admin/ancestor grants, and raw legacy roles do not designate a producer. Production policy belongs in the downstream product overlay.

Existing grant/claim and revoke transactions can represent that separate designation; no Tx41 or new purpose field is invented. Root credential rotation preserves the principal, so a designation survives rotation until existing revoke/expiry. A preclaimed marker is a provisioning conflict, never permission to seize it automatically.

## Validation and limits

Focused tests cover generic registration/legacy dispatch, exact invocation binding, unavailable facts, copied values, real scoped-store grant/revoke/expiry and clone isolation, existing upgrade receipt storage, H/H+1, fresh-chain lower heights, pre-v31 inactive dispatch, and activated unknown/empty closed classes on fresh/post-v14 chains. Existing provider/RoleResolver and content-gate tests remain part of the compatibility checks.

The historical rejection fixture is not a replay of the full historical chain. Production rollout still needs historical replay qualification, product policy integration and coordinated deployment review. This implementation alone does not establish telemetry authority or full SOC readiness.


## App-v31 lifecycle

App-v31 requires an exact authenticated applied app-v30 predecessor, or a signed fresh app-v30 origin. The activation block keeps its old content rules; the invocation rules begin strictly at H+1. Constructor/reopen validation rejects malformed, ahead-of-state, missing-predecessor, or unordered app-v31 receipts rather than silently reporting an older version. Scoped FinalizeBlock clones carry and publish the activation height together with the existing transaction state.

A signed fresh app-v31 origin starts the rules at height 1 and creates no fake historical applied-upgrade records. It retains all inherited app-v30 lineage/taint initialization and recovery checks. Exact-version state-sync authorizations support 31 while retaining every earlier supported version. `init-genesis --app-version latest` still selects 29; version 31 requires an explicit selection. Auto-vote readiness remains 29, independently of compiled capability 31.

The lifecycle tests exercise signed fresh 30→31 activation, commit/reopen, native 31 initialization/recovery, predecessor rejection, malformed recovery, clone propagation and the strict block boundary. No test or source change issues a live upgrade or authority grant.
