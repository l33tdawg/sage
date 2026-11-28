# Optional invocation-scoped content validation

The generic registry now supports a future invocation-aware validator alongside its existing legacy validator. The executing `SageApp` projects copied deterministic authority facts from its own scoped Badger transaction. No new transaction type or consensus storage schema is added.

This implementation remains inactive in every currently compiled version. It does not designate a producer, grant access, allocate a fork, change a release pin, or activate a deployment. A separately reviewed future fork allocation and coordinated rollout are still required before the new decision can run.

## Registration and dispatch

`RegisterInvocationValidator(domain, outcomeClass, designationDomain, requiredVersion, validator)` is boot-only and requires a matching legacy content validator. The invocation validator receives the memory record and scalar `InvocationAuthorityEvidence`; the registry never captures an executing app/store callback or retains request context. Existing Provider, ProviderWithContext, RoleResolver and `Validate` APIs keep their behavior.

Registration requires an explicit version greater than the existing compiled-rule floor30. It does not increase core version support. Production dispatch additionally requires that version at or below `maxCompiledAppVersion`, currently30, so every registration is presently inactive. `maxSupportedAppVersion`29 controls auto-vote readiness; it is not the execution-capability ceiling and is not used for this decision.

A future compiled allocation can use the existing authenticated fresh-genesis baseline or exact canonical applied-upgrade record. Applied records must match the requested name/version and have a positive applied height; execution begins strictly after that height (H+1). A fresh chain can begin at its approved version from height1. There is no universal height381371 minimum, environment enable flag, arbitrary provider predicate, or caller-selected production height.

The future path is independent of the old v7/v14 validation window, allowing fresh and post-v14 chains to reach it after activation. The old window remains unchanged before activation. Activation is considered across the domain's invocation registrations, so an unknown/empty outcome class still reaches existing closed-domain rejection. Open unknown classes retain their legacy pass-through behavior.

## Authority projection

The copied invocation binds chain ID, execution height, deterministic block time, authenticated signing credential, effective principal, target domain, and requested designation domain. Evidence includes current normalized enrollment role/active status, current Root principal, exact designation-domain owner, and the exact grant tuple for that domain and effective principal. Missing grant is distinct from a lookup failure; unavailable or mismatched evidence rejects deterministically after activation.

The app supplies ordinary-write success only after the complete existing submit authorization path has succeeded. It does not substitute an intermediate `v23WriteAllowed` result, raw role, grant-only approximation, or REST projection for that decision. Exact grant expiry is copied without wall-clock filtering; product policy evaluates it against the invocation's block time.

The extraction method runs on the executing app/clone. Same-block scoped grant/revoke changes are visible there, while the original app cannot observe speculative state. The shared frozen registry receives only copied facts.

## BLUE policy boundary

Core contains no BLUE-specific production policy. A test-only qualification illustrates the separately approved product rule: active normalized member, non-Root recipient, ordinary write independently allowed, exact Root-owned `blue-observation-producer` domain, and exact unexpired level1 grant issued by the stable Root principal to the effective producer principal. Ordinary observation write grants, admin/ancestor grants, and raw legacy roles do not designate a producer. Production policy belongs in the downstream product overlay.

Existing grant/claim and revoke transactions can represent that separate designation; no Tx41 or new purpose field is invented. Root credential rotation preserves the principal, so a designation survives rotation until existing revoke/expiry. A preclaimed marker is a provisioning conflict, never permission to seize it automatically.

## Validation and limits

Focused tests cover generic registration/legacy dispatch, exact invocation binding, unavailable facts, copied values, real scoped-store grant/revoke/expiry and clone isolation, existing upgrade receipt storage with a simulated future compiled capability, H/H+1, fresh-chain lower heights, current inactive dispatch, and future unknown/empty closed classes on fresh/post-v14 chains. Existing provider/RoleResolver and content-gate tests remain part of the compatibility checks.

The synthetic future version in tests is not a production allocation. The historical rejection fixture is not a replay of the full historical chain. Production activation still needs the allocated fork's predecessor/recovery checks, real historical replay qualification, product policy integration and coordinated deployment review. This implementation alone does not establish telemetry authority or full SOC readiness.
