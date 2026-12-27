# ADR: macOS production bundle and migration contract

**Status:** Frozen for v12 qualification; distribution remains gated by the
evidence in [`native-shell-quality-gates.md`](../native-shell-quality-gates.md)
**Date:** 2026-12-17
**Scope:** the first distributed macOS native shell and its update path

## Decision

The v12 production application keeps the installed identity and data contract
users already have:

| Property | v12 production value |
|---|---|
| Mounted application | `SAGE.app` |
| Bundle identifier | `com.sage.brain` |
| Display name | `SAGE` |
| Main executable | `Contents/MacOS/sage-shell` |
| Deep-link scheme | `sage` |
| Minimum macOS | `26.0` |
| Architecture | thin `arm64` DMG for Apple Silicon only |
| DMG name | `SAGE-v<version>-macOS-arm64.dmg` |
| User data | `${SAGE_HOME}`, normally `~/.sage`; unchanged |

Keeping `SAGE.app` and `com.sage.brain` preserves the installed path,
LaunchServices identity, login-item target, and user data location. The Tauri
shell replaces the Swift tray as the application executable; it does not run
alongside it.

macOS 26.0 is the supported floor for v12, on Apple Silicon (`arm64`) hardware
that can upgrade to macOS 28. Apple's Intel/Rosetta support ends with macOS 28,
so v12 does not build, package, distribute, or qualify an `x86_64` candidate.
Intel Macs and Apple Silicon Macs that cannot upgrade to macOS 26 remain on
v11, which continues to receive bug fixes and security updates. A Rosetta
rehearsal is never v12 release evidence.

The preview build retains `SAGE Native Preview` and
`com.sage.native-preview` until the signed-candidate promotion is approved.
The production values above are applied only to that promoted build.

## Bundle layout

The updater recognizes exactly two signed layouts and rejects a bundle that
mixes them:

| Bundle path | Legacy v11 | v12 production |
|---|---:|---:|
| `Contents/Info.plist` | yes | yes |
| `Contents/MacOS/sage-shell` | no | yes |
| `Contents/MacOS/sage-tray` | yes | no |
| `Contents/MacOS/sage-gui` | yes | no |
| `Contents/MacOS/sage-update-helper` | yes | yes |
| `Contents/Resources/binaries/sage-gui` | no | yes |

In the v12 bundle:

- `sage-shell` is the only main executable and has code-signing identifier
  `com.sage.brain`.
- `Resources/binaries/sage-gui` is the only bundled daemon and has
  code-signing identifier `sage-gui`.
- `MacOS/sage-update-helper` is the separately signed outside-the-bundle
  recovery owner and has code-signing identifier `sage-update-helper`.
  It links the same [update and rollback code](../../internal/appupdate/)
  as the daemon, without importing the dashboard or starting a node.
- The outer app, all three executables, and their nested code are signed by
  Team ID `2N7GKZ8D8Z`. They ship inside the notarized, stapled DMG, and the
  release verifies the exact signatures and Gatekeeper acceptance.
- The shell, daemon, and helper are real regular executable files. The app does
  not carry a second daemon, a legacy tray, or a `MacOS/sage-gui` alias.

Update state remains outside the signed bundle, beside `SAGE.app`:
`.update-pending`, `.update-old`, `.update-started`, and `.update-helper`.
Nothing inside the signed bundle is edited in place.

The detached `sage-update-helper` binds its watch to both the updater PID and
that process's kernel start identity, passed by the current updater as the
private `--pid-start SEC:USEC` argument. The helper treats a zombie or a PID
whose start identity changed as the old process being gone, so PID reuse
cannot masquerade as a still-running updater and strand rollback. Invocations
from an older updater without `--pid-start` remain accepted and begin
identity checking from the helper's first observation.

The watcher also keeps the exact pending marker open through the handoff. A
retry with the same version is a different update. The installer retires the
previous startup proof before publishing a new marker. Restart retries never
clear a proof, and a restart veto cancels the helper with the prepared drain.

A nonblocking lock on that marker serializes startup, activation, confirmation
and the final rollback exchange across profiles. A launch that loses the lock
must stop before serving. The helper prepares the rollback copy outside the
lock, then checks the marker, both bundle identities and absence of startup
again under the lock. The daemon captures the marker and version before
probing readiness, so an old health response cannot clear a later backup.

`desktop/sage-shell/Cargo.toml` keeps the final release shell stripped while
setting `[profile.release.build-override] strip = false`. This leaves host
proc-macro dylibs intact for clean Rust 1.97.1/macOS 27 builds; stripping them
can produce a malformed `LINKEDIT` string pool and fail the build before the
shell exists.

## Update and migration contract

The updater in [`internal/appupdate/update_darwin.go`](../../internal/appupdate/update_darwin.go) selects the
daemon path from the recognized layout. A v12 update therefore verifies and
executes `Contents/Resources/binaries/sage-gui`, stages a whole signed bundle,
verifies the new layout after activation, and restores the previous layout on
failure. The external helper accepts both daemon locations and continues to
watch the bundle-sibling startup marker.

Open at Login follows the same two-layout rule. The daemon resolves `SAGE.app`
from either `Contents/MacOS/` or `Contents/Resources/binaries/`, so its
LaunchAgent opens the application instead of launching a direct daemon that
would compete with the app for instance ownership. Existing direct-daemon
LaunchAgents are migrated to the app launcher on startup from either layout.

An in-app layout change is refused before any app mutation. In particular,
neither a v11 installer nor the v12 updater may swap a v11 bundle for a v12
bundle while the legacy tray is still running. That combination would leave
the old tray supervising a removed executable path and could prevent
LaunchServices from opening the new application.

The supported v12 entry path is for existing v11 users on Apple Silicon
hardware that can upgrade to macOS 28, after upgrading to macOS 26 or later.
Intel Macs and older macOS releases stay on the supported v11 bug-fix path:

1. Fully quit the running v11 SAGE app so both its tray and owned daemon exit.
2. Download the signed, notarized Apple Silicon `arm64` v12 DMG.
3. Verify its signature and notarization ticket, then drag `SAGE.app` to
   Applications and replace the v11 copy.
4. Open `SAGE.app`; it launches the bundled v12 daemon against the unchanged
   `${SAGE_HOME}`.

No database migration, re-enrollment, new bundle identifier, or data copy is
part of the app transition. If a v11 client offers v12 through its older
in-app updater, bundle verification fails closed because the v11 layout is
absent; the operator uses the signed-DMG path above.

An automatic v11-to-v12 in-app bridge is a separate release deliverable. It
must carry the layout-aware updater, a handoff that retires the legacy tray,
failure/rollback tests, and a signed qualification on Apple Silicon. This
contract does not treat a bridge as delivered.

[`scripts/package-native-shell-macos-production.sh`](../../scripts/package-native-shell-macos-production.sh)
is the production candidate packager. It accepts only `aarch64-apple-darwin`
and requires a Developer ID Application identity for team `2N7GKZ8D8Z`,
refuses a pre-26 build host before compiling or signing, builds the shell with
the production Tauri overlay, embeds the separately signed update helper, signs the bundle and both
nested executables, notarizes and staples the DMG, assesses the installed copy
with Gatekeeper, compares byte manifests and file modes across the built app,
mounted DMG app, and writable installed copy, and writes arm64
evidence and checksums. The evidence records SHA-256 values for the exact three
shell recovery UI assets embedded in `sage-shell`; the promotion verifier binds
both accessibility axe reports to that build inventory as well as the signed
shell, daemon, and DMG hashes. Its mock contract test exercises the `arm64`
packaging path and rejects `x86_64` without claiming real signing or notarization
evidence.
[`scripts/verify-native-shell-bundle.sh`](../../scripts/verify-native-shell-bundle.sh)
also enforces the v12 floor at the binary level: for a `12.x` package it
requires `LSMinimumSystemVersion` to be `26.0` and parses each thin executable's
Mach-O `LC_BUILD_VERSION` or `LC_VERSION_MIN_MACOSX` load command, rejecting
the shell, daemon, or helper unless its declared minimum is exactly `26.0`.
The packager runs that verifier before signing, so a mismatched or missing
floor fails closed before notarization.
The packager invokes Tauri with Cargo `--locked`; ordinary, production-overlay,
and release evidence package builds enforce the same flag, so a stale Cargo
lockfile fails instead of being rewritten during a build.
Ordinary macOS native CI also builds and verifies the real production Tauri
overlay for arm64, then restores the preview bundle before upload;
this is compile/layout coverage, not signing or candidate acceptance.

[`.github/workflows/native-shell-production.yml`](../../.github/workflows/native-shell-production.yml)
is the manual, protected-environment workflow that runs that packager on a
GitHub-hosted `macos-26` Apple Silicon runner and fails closed unless the host
reports macOS 26 or later. It validates an exact v12.0.x
tag and refuses unless the workflow dispatch ref, `GITHUB_SHA`, and checked-out
commit all identify that exact tag commit. It imports the Developer ID
certificate into an ephemeral keychain, builds and verifies the signed arm64 DMG,
generates an SBOM, runs the installed lifecycle smoke against each exact signed
DMG on its native runner, uploads the private candidate and
`native-shell-runtime-<arch>-<release-tag>` evidence artifacts, and never
publishes or promotes a release.

The runtime smoke writes `runtime-result.json` only after its full install,
relaunch, uninstall, reinstall, and rollback sequence passes, and records the
host `os_version` and `os_build`. The v12 smoke harnesses and qualification
verifiers reject hosts below macOS 26, so performance, offline, accessibility,
promotion, and production-rollout evidence cannot be collected on an
unsupported OS.
[`scripts/verify-native-shell-macos-promotion.py`](../../scripts/verify-native-shell-macos-promotion.py)
cross-checks the arm64 signed candidate evidence against those
runtime receipts, including exact DMG, shell, daemon, and embedded recovery UI
asset SHA-256 values and native host architecture, and requires the arm64
CycloneDX SBOM to identify `sage-shell` at the same version. A
missing receipt or SBOM,
Rosetta-translated runtime, mismatched hash/version, wrong team, incomplete
verification, failed nine-budget performance qualification, or failed offline
pack or accessibility qualification fails closed.

[`.github/workflows/native-shell-promotion.yml`](../../.github/workflows/native-shell-promotion.yml)
is the manual, protected-environment verification gate. It refuses to run
unless dispatched from the current protected `main` commit with the candidate
tag reachable from `main`, and checks that the candidate and runtime runs are
successful production-workflow dispatches at the exact tag commit. It also
requires the performance, offline, and accessibility run IDs to identify
successful manual runs of the qualification packaging workflow from protected
`main`. It downloads the arm64 private signed candidate from the candidate run
and its installed-runtime evidence artifact from the qualification run, plus the
nine-budget performance qualification artifact from the named real-GPU Mac and
the offline qualification artifact from the isolated clean-profile run, plus
the accessibility qualification artifact, then calls
[`scripts/record-native-shell-macos-promotion.py`](../../scripts/record-native-shell-macos-promotion.py).
That recorder rejects missing, duplicate, or symlinked evidence, assembles the
exact verifier layout, invokes the verifier, performance evaluator, offline
verifier and accessibility verifier with the requested release version, and
writes deterministic verification receipts only after all checks pass.
Performance, offline and accessibility evidence must bind their tested native
architecture, shell, daemon and release version to the exact signed candidate.
Offline evidence must also pass the kernel egress negative control, pinned-pack
byte check, loopback socket review, WebKit XPC attribution, supervised restart
and artifact-loss repair. Accessibility evidence must carry zero axe
critical/serious/moderate/minor/unresolved findings, the native AX transcripts
and the named human VoiceOver/keyboard attestation. Both axe reports and the
qualification must name the exact recovery UI asset hashes recorded by the
packager for that signed candidate.
The workflow has read-only permissions, never publishes or promotes, and
rejects any candidate, runtime, performance, offline or accessibility evidence
that disagrees with the requested tag.

[`.github/workflows/native-shell-qualification.yml`](../../.github/workflows/native-shell-qualification.yml)
is the manual packaging bridge between evidence collected on a named real Mac
and the artifact run IDs required by promotion. The exact qualification
directory is committed to protected `main` at
`desktop/cerebrum-v12/qualification/<release-tag>/<kind>/`, where `<kind>` is
`performance`, `offline`, or `accessibility`. A reviewer dispatches the
workflow from current `main` with `release_tag`, `kind`, and `evidence_commit`.
The workflow verifies that the commit is on `main`, follows the candidate tag,
extracts only that committed directory from the Git tree, rejects symlinks, and
reruns the matching evaluator or verifier against the requested tag before
uploading `native-shell-macos-<kind>-qualification-<release-tag>`. It never
signs, builds, or publishes a release, and the promotion workflow still
re-verifies the packaged evidence against the exact signed candidates and
refuses qualification runs that were not successful manual dispatches from
`main`.

`scripts/record-native-shell-macos-offline-qualification.py` turns a signed
candidate's `production-evidence.json` plus the exact
`native-shell-macos-offline-smoke.sh` diagnostics into that offline
qualification directory. It refuses mismatched candidate hashes or versions,
missing or symlinked diagnostics, copies only the ten evidence files named by
the verifier, re-runs the complete offline verifier, and publishes the output
directory atomically only after it passes.

`scripts/record-native-shell-macos-accessibility-qualification.py` similarly
packages the exact candidate's signed production receipt, AX-enabled runtime
receipts, both axe reports, and the named human VoiceOver/keyboard attestation.
It requires the attestation to match the signed DMG, shell, daemon and release
version, rejects missing or symlinked evidence, re-runs the complete
accessibility verifier, and publishes the qualification directory atomically
only after it passes.

`scripts/record-native-shell-macos-performance-qualification.py` packages at
least three complete raw performance run directories with declared host,
workload, baseline and optional disposition metadata. It binds the exact signed
candidate's DMG, shell and daemon hashes, copies only the seven evidence files per
run, and re-runs the nine-budget evaluator, publishing the qualification
directory only when every budget and regression rule passes. A failed budget
or missing host/baseline detail leaves no qualification artifact.

[`.github/workflows/native-shell-production-rollout.yml`](../../.github/workflows/native-shell-production-rollout.yml)
records the three ordered production rollout stages for a v12 candidate. The
exact promoted candidate must run in production first on the owner's primary
Mac, then on the secondary Mac mini, and finally on the third production Mac;
the private operations record maps those hosts to `stage-1`, `stage-2`, and
`stage-3`. Each protected `workflow_dispatch` requires the successful promotion
run, the exact candidate tag, explicit operator and host metadata, and all seven
required production checks. Stage 2 requires the successful stage-1 run and its
artifact; stage 3 requires stage 2. Every stage stores the exact promotion
receipt hash and candidate hashes, must have a strictly later timestamp than
the previous stage, and uploads the cumulative private
`native-shell-macos-production-rollout-<tag>` artifact. The workflow has only
`actions: read` and `contents: read`, never publishes a release, and refuses to
skip or reorder stages.

The normal [Release workflow](../../.github/workflows/release.yml) holds every
v12 public cut until the signed promotion and ordered production rollout have
passed. A `v12.0.x` tag push intentionally stops at the metadata gate but still
creates the immutable tag needed by the private production-candidate workflow.
After promotion and `stage-3` complete, a reviewer dispatches Release from
protected `main` with `release_tag`, `native_shell_promotion_run_id`, and
`native_shell_rollout_run_id`. The protected
`native-shell-production-release` job checks that both runs succeeded from
protected `main` at commits reachable from the release workflow commit, verifies
that both commits contain the candidate tag, binds the signed-candidate run to
the exact tag commit, verifies the promotion receipt, release signatures and
ordered rollout hashes, and stages the exact production DMGs under the normal
public macOS asset names. The legacy Swift-tray DMG job is skipped for v12, so
an unsigned or tray-based macOS DMG cannot replace the production shell. The
final GitHub-draft verifier repeats signature, Team ID, Gatekeeper, stapling,
Tauri layout, and byte-parity checks against the exact staged DMGs before
immutable channel publication begins.

Every protected v12 production job fails closed unless the
`native-shell-production` GitHub environment exists and has at least one
required reviewer. The reviewer is the repository owner for the single-operator
release; explicit approval is required before signing, promotion recording,
each rollout stage, and the final production handoff.
The repository environment is configured with `l33tdawg` as required reviewer
and deployment restrictions for the `main` branch and `v12.0.*` tags.

## Required acceptance

The contract is qualified only when the exact signed Apple Silicon `arm64`
candidate has complete evidence, and the nine-budget performance, offline-pack,
and accessibility qualifications all bind to that exact candidate:

- fresh install, Gatekeeper launch, and first-run data creation;
- existing v11 data opened by v12 with the same chain, agents, tasks, memories,
  and preferences, followed by a safe read-only copy of the pre-upgrade state;
- v12-to-v12 in-app update, interrupted activation, rollback, and restart;
- refusal before mutation for mixed layouts and for an unbridged
  v11-to-v12 in-app swap;
- one daemon only, with the exact daemon and helper signatures recorded;
- native Apple Silicon execution, with no `x86_64`, Rosetta-translated, or
  Intel candidate in the v12 release.
- three complete passing performance runs on a named real-GPU Mac covering all
  nine budgets, with raw samples, a recorded baseline or explicit
  missing-baseline reason, and explicit dispositions for any >10% regression.
- isolated clean-profile onboarding, local-pack provisioning, embedding,
  reranking, recall, supervised restart and artifact-loss repair with kernel
  egress denial, zero external/default-port sockets, WebKit content-rule
  confinement on macOS 26+, proxy confinement on macOS 14+, attributed WebKit
  XPC observation and exact pinned pack artifacts.
- zero critical/serious/unresolved automated axe findings across standard and
  high-contrast shell/browser surfaces, native AX install and reinstall
  transcripts, and a named human VoiceOver/keyboard attestation covering all
  required surfaces, checks and retests.

Current evidence records unsigned arm64 12.0.0 lifecycle rehearsals and
Developer ID-signed-only arm64 `12.0.0-rc.1` layout/helper/lifecycle
rehearsals. Historical `x86_64` rehearsals under Rosetta and the pre-cutoff
macOS 12 minimum no longer count toward v12 qualification. A disposable
Developer ID-signed-only arm64 `12.0.0-rc.1` candidate
from `96a79e6d` with a temporary bundle identifier also passed a direct
LaunchServices rehearsal covering cold-start and warm deep links, agent-scoped
Search including replacement of an active filter, invalid-route refusal,
repeated-launch focus, and route restoration after supervised daemon restart;
see
[`native-shell-quality-gates.md`](../native-shell-quality-gates.md).
Current-head `ce6d9424` was also rebuilt with the production overlay and
Developer ID-signed for `arm64` in a disposable clone; strict app, leaf, DMG,
and mounted-copy verification plus byte parity passed, while the temporary
identifier remains unnotarized and unreleased.
That rehearsal found the Tauri shell and `Info.plist` at macOS 26.0 while the
Go-built daemon and helper remained internally linked at `minos 12.0`. Commit
`53318dab` makes the v12 Go builds use cgo plus external linking with an
explicit macOS 26.0 target for both compiler and linker, and a fresh signed
`arm64` staging rehearsal confirmed the shell, daemon, helper, and
`LSMinimumSystemVersion` all declare `26.0`. The v11 stager path and published
v11 artifacts remain unchanged.
None of these signed-only rehearsals is notarized or stapled, and all are
rejected by Gatekeeper as `Unnotarized Developer ID`, so they do not satisfy
installed Gatekeeper acceptance. The fully signed and notarized
arm64 candidate built against the macOS 26 floor, production-identity
Gatekeeper launch, current-updater acceptance on Apple Silicon, and
tray-to-shell migration remain open.

A signed-only arm64 rehearsal also exercised the production pending-update and
rollback core with real Developer ID-signed `12.0.0-rc.1` and `12.0.0-rc.2`
bundles from `96a79e6d`, including post-activation failure restoration. It uses
the cryptographic verifier because neither bundle is notarized; see the
[update rehearsal evidence](../native-shell-quality-gates.md). The same
rehearsal also launched the real signed rc.2 helper through the production
recovery path and confirmed its startup handoff and pending-update cleanup. The
signed helper's failed-start automatic rollback-and-relaunch branch and the
Gatekeeper-accepted installed updater path remain open.
The three signed filesystem and helper-startup tests were rerun successfully on
current-head `d8509a5c` with fresh rc.1/rc.2 signed-only apps; that refreshes
the same scope without changing the arm64 notarization, automatic failed-start
relaunch, or installed-updater limits. Historical translated `x86_64`
rehearsals do not qualify v12 under the Apple Silicon-only policy.
