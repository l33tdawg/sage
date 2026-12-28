# Native-shell quality gates

These gates are release criteria, not aspirational telemetry. A native package
is not promoted on any platform without immutable CI evidence for that platform.
Browser CEREBRUM and the existing Go release matrix remain mandatory.

Each gate names the release milestone that must establish it. Most begin in
v11.11; the performance budgets beyond incremental shell RSS and the
accessibility gates are v11.14 hardening work. Because the shell remains a
private, undistributed alpha throughout v11 and first distribution is targeted
at v12, those rows block native-shell distribution rather than unrelated v11
release channels. A later distribution gate is still a gate: the bridge
releases must establish the architecture, record what is measurable, and ship
nothing that forecloses it.

**December 2026 scope:** macOS is the first v12 native release target.
Windows remains in CI; its signing, Narrator, runtime and other platform
checks gate its own later distribution. Windows evidence is not a prerequisite
for macOS promotion. Existing Windows channels remain supported.

## Current enforcement status

**v11.11 distributes no native shell on any platform.** The shell is alpha; see
"The native shell is alpha and does not gate releases" below. macOS and Windows
are its *target* platforms — the scope for the eventual distribution at v12, and
what CI produces release evidence for meanwhile. **Linux is not a target
platform.** Linux users are served by browser CEREBRUM and the CLI, both fully
supported and unaffected by this decision. Linux still compiles and runs its
full installed-package lifecycle smoke in
[`native-shell.yml`](../.github/workflows/native-shell.yml) so cross-platform
regressions in the shared shell and SSCP code are still caught — it is simply
never staged as release evidence. See [Linux re-entry](#linux-re-entry) below.

The tracked preview now enforces locked dependency compilation, Rust
format/test/Clippy, full platform shell-control tests, isolated Codex endpoint
acceptance tests, dependency audit, a license-bearing CycloneDX SBOM, and
unsigned package construction on the declared macOS and Windows targets, plus
the non-distributed Linux CI target. Each constructed package is unpacked and
must contain exactly one bundled daemon whose embedded Go OS/architecture
matches the declared target
and whose embedded version matches the version supplied to the shell package
build. Those checks emit a machine-readable release-pair record beside
the package with the target, build version, packaged shell artifact size/hash,
and bundled daemon path/size/hash. They establish the foundation; unsigned CI
artifacts and their records are not release evidence.
Each macOS job also builds the real `tauri.production.conf.json` overlay as
`SAGE.app`, verifies its production identity, minimum OS and single bundled
daemon, then restores the preview bundle before artifact upload.
All native Tauri package commands pass `-- --locked` to Cargo, including the
signed macOS packager and the release preview-evidence build; a stale lockfile
fails before compiling rather than being rewritten.

For macOS, run `scripts/verify-native-shell-bundle.sh` from the checkout
that built the package. For both the app and the mounted DMG it checks the
app name, bundle identifier, version strings, executable name and URL schemes
against the shell configuration. It checks both single-architecture Mach-O
executable headers and requires Go build metadata without running the daemon.
The bundle verifier retains `x86_64-apple-darwin` parsing for historical v11
preview evidence. The v12 Mac builds reject Intel and use macOS 26.0 as
the minimum for both the preview and production app. The Mac CI jobs that
run those binaries use `macos-26`. Windows and Linux still build matching
daemons for private CI checks. The stager defaults to the shell crate
version; use `SAGE_DAEMON_VERSION` for an explicit v11 bridge test.
Use separate checkouts: staging replaces the shared binaries
directory. Matching a preview configuration does not approve an upgrade
identity, signing team, minimum OS or production URL handler. The frozen
production identity, arm64 bundle layout, and v11-to-v12 migration path are
recorded in
[`design/macos-production-bundle.md`](design/macos-production-bundle.md).

On December 16, 2026, every macOS DMG attach in legacy packaging, production
packaging, bundle verification, installed runtime smoke, and release
verification moved behind
[`scripts/macos-hdiutil.sh`](../scripts/macos-hdiutil.sh). The helper retries
only host-reported `Resource temporarily unavailable` and `Resource busy`
failures, up to five attempts with a one-second delay, while preserving normal
stdout/stderr and failing immediately on deterministic errors. This addresses
the transient arm64 `hdiutil attach` failure in the first v11.26.5 release run;
the retried release run passed 39/39 jobs. The behavior is covered by
[`scripts/macos-hdiutil.test.sh`](../scripts/macos-hdiutil.test.sh) and the
production packager test's injected first-attach failure.

The embedded Tauri `bundle_dmg.sh` still invoked bare `hdiutil attach` directly.
After Intel native-shell job `153416216561` passed WebKit, Rust and Tauri
checks but failed inside that upstream bundler, the workflow now prepends
[`scripts/macos-hdiutil-wrapper.sh`](../scripts/macos-hdiutil-wrapper.sh) as an
`hdiutil` PATH shim for unsigned macOS native-shell and preview DMG builds.
The shim routes only `attach` through the retry helper and executes
`/usr/bin/hdiutil` unchanged for every other subcommand. The signed production
packager already used the retry helper directly. Tests cover attach retries and
non-attach passthrough. Native-shell run `49802933924` verified the wrapper in
both arm64 and Intel package builds; the later Intel performance failure was
separate sustained-sampler cold-start jitter noted below. Final matrix
[native-shell run 49806925574](https://github.com/l33tdawg/sage/actions/runs/49806925574)
passed all five jobs on `306132d1` across arm64, Intel, Linux and Windows.

The Go in-app updater's signed-DMG mount now applies the same exact
five-attempt, one-second retry to `/usr/bin/hdiutil attach` in
`internal/appupdate/update_darwin.go`. It retries only `Resource temporarily unavailable` and
`Resource busy`, returns deterministic failures immediately with their original
diagnostics, and stops waiting when the update context is cancelled. Focused
Darwin updater tests cover both transient errors, immediate deterministic
failure, retry exhaustion and context cancellation.

Failure cleanup now preserves the external signed recovery helper whenever a
pending-update marker exists or cannot be inspected, instead of removing it on
every installation error. The helper is removed only when no pending marker
remains. Tests cover readable, malformed and absent marker states so a partial
activation or rollback failure cannot strand recovery ownership. The pending
state check now runs before copying a new helper; only when no pending marker
exists may an orphan helper from a crash before marker creation be replaced,
so recovery state is never overwritten and a stale helper cannot block future
updates. Native-shell run
[`49814241995`](https://github.com/l33tdawg/sage/actions/runs/49814241995)
passed all five jobs on `e4a28a54`, including both native architectures'
updater/rollback gates.

After the Tauri recovery-copy correction (`792987ff`) and owned-child PID guard
(`377e7d99`), native-shell run
[`49822677449`](https://github.com/l33tdawg/sage/actions/runs/49822677449)
passed all five jobs on `33d3839e` across arm64, Intel, Linux and Windows,
including Rust tests, installed lifecycle, offline, performance, and the
updater/recovery gates.

## The native shell is alpha and does not gate releases

**Browser CEREBRUM is the product. The native shell is a background track.**
Through the v11.11–v11.14 bridge the shell is **alpha**: built, linted, and
runtime-tested in CI, never staged as a public release asset, and not intended
for end-user use. Users stay on the web version, and normal releases continue to
ship bug fixes and capabilities on their usual cadence — federation, agent
messaging, and the rest of the roadmap do not wait behind desktop packaging.

The tagged release workflow version-locks the Tauri and Cargo metadata to the
tag and constructs private per-platform package-pair and SBOM evidence. Those
artifacts are deliberately excluded from public GitHub release staging:
`stage-github-release` downloads only `release-assets-*`, and
`release-workflow.test.mjs` asserts native evidence never appears there. The
identity is pinned to `SAGE Native Preview` / `com.sage.native-preview` at the
metadata gate.

An earlier revision of this record froze the **entire** v11.11 publication graph
— Docker, SDK, MCP, legacy installers, and the GitHub release — until the native
shell carried signed, runtime, recovery, performance, and accessibility
evidence. That was a mistake and has been removed. It blocked every shipping
channel on productizing an artifact **no user receives**, which bought nothing:
the exclusion from public staging and the pinned preview identity already
prevent an unsigned shell from reaching anyone.

The promotion gate remains, but fail-closed on the thing that actually matters:
if a release ever declares a native release class other than
`unsigned-preview-evidence` — i.e. it intends to **distribute** the shell — it
fails until the signing/notarization, installed-runtime, update/rollback, and
recovery evidence below exists. **That bar applies at first distribution, which
the roadmap places at v12**, not at every release that merely builds the shell.

Recovery runs for tags older than v11.11 remain supported.

### `RUSTSEC-2024-0429` (glib) — dismissed, not fixed

GitHub Dependabot alert 37 (`RUSTSEC-2024-0429` / `GHSA-wrw7-89jp-8q8g`)
concerns `glib` 0.18.5, which the Linux Tauri stack receives through
Wry/WebKitGTK; the affected safe iterator API can trigger undefined behavior and
optimized-build crashes.

**The alert was dismissed as not-used on the decision that v11.11 does not
distribute a Linux native shell.** It was not fixed, and the vulnerable code is
still compiled by the non-distributed Linux CI build. This is a scope decision,
not a remediation. It rests on two verified facts:

- Wry declares its whole GTK chain under
  `cfg(any(target_os = "linux", target_os = "dragonfly", target_os = "freebsd",
  target_os = "openbsd", target_os = "netbsd"))`. macOS resolves the web view
  through WKWebView and Windows through WebView2, so **neither target platform
  compiles `gtk`, `webkit2gtk`, `soup3`, or `glib` at all**.
- No user receives the affected code, because the only artifact containing it is
  never published.

There is no upgrade path, and this is a hard version wall rather than a pending
release: Wry 0.55.1 is the latest published version and requires `gtk ^0.18`;
the GTK3 Rust binding line is capped at `gtk` 0.18.2, last released 2024-12-09,
which pins `glib` 0.18.x. The advisory is first fixed in `glib` 0.20.0, and
`glib` 0.20+ belongs to the GTK4 line — a differently named `gtk4` crate, not a
newer `gtk`. `cargo update`, a `--precise` pin, and a `[patch.crates-io]`
override all fail: the first two are semver-excluded by `gtk ^0.18`, and the
third compile-fails because `gtk`/`gdk`/`cairo-rs` 0.18 are not written against
the glib 0.20+ API.

`cargo audit` reads the lockfile rather than the per-target build graph, so it
still reports this advisory on every platform's CI run. That is expected and
must not be silenced.

> **This dismissal is conditional and must be revisited.** If a Linux native
> shell is ever distributed again, this alert must be re-opened and treated as
> release-blocking before that artifact ships. Do not treat the dismissed state
> as a standing judgement that the advisory is harmless.

### Linux re-entry

A distributed Linux native shell returns only when **upstream Wry ships
GTK4/webkitgtk-6.0 support**, tracked in `tauri-apps/wry#1769` (open, no
activity since 2026-07-15). That migration also clears this advisory, because
the `gtk4` line depends on `glib ^0.22`.

SAGE does not plan to fork or vendor Wry onto GTK4. Owning a fork of the web
view layer in a security-sensitive component is a worse position than not
shipping the platform. Until upstream moves, Linux native shell work stays out
of scope and Linux users are served by browser CEREBRUM and the CLI.

The install/launch/deep-link/offline, performance, assistive-technology,
signing/notarization, update/rollback, and uninstall-preservation rows below are
the bar for **distributing** the native shell. They are not a v11.11 shipping
requirement, because v11.11 does not distribute it. Work through them as the
bridge releases land; they become release-blocking at first distribution.
Windows named-pipe reads and writes now use overlapped cancellable deadlines
with native stalled/partial-frame tests in the code gate.

The remaining performance budgets and the accessibility gates are the
**v11.14** accessibility/performance/offline hardening milestone. The current
private alpha records the evidence it can measure, including idle CPU, but
these rows become release-blocking when the native shell is first distributed
at v12. See the notes on each section below — private-alpha status is not
licence to ship a native package that lacks the required evidence.

All three platforms now run an installed-package lifecycle smoke on a hosted
runner. Each one installs from the constructed package, launches the installed
executable against an isolated `SAGE_HOME`, proves single-instance handoff
(a second launch exits cleanly and the instance generation is unchanged), proves
the daemon survives an ordinary shell close, uninstalls, confirms the node data
root is preserved byte-for-byte, and reinstalls to a genuinely new generation.
The macOS harness mounts the built DMG and installs by copying the app out of
it, and derives the serving daemon PID from the control socket with
`LOCAL_PEERPID` — the direct analogue of the Windows `GetNamedPipeServerProcessId`
check — so cleanup only ever signals an exact, socket-derived PID whose
executable path matches the bundled daemon. No harness matches a process by name.

These runs are *constrained* evidence and must not be read as more than they are:

- they are **unsigned**. They prove nothing about code signing, notarization,
  stapling, Gatekeeper, or SmartScreen, and they are not rollback or
  update-failure evidence;
- macOS runs **arm64 only** on the declared runner image, installs into an
  isolated root rather than `/Applications`, and does not exercise Intel, deep
  links, or LaunchServices registration;
- the Windows row remains limited to the runner image's edition and cannot
  complete the Windows 11 / arm64 / signing / SmartScreen matrix;
- none of them measure the performance budgets or the accessibility gates below.

The exact OS build, architecture, and WebKit/WebView version observed on each run
are recorded in the uploaded runtime diagnostics so the constraint above is
checkable rather than asserted.

Local lifecycle check, December 13, 2026: arm64 11.26.1 preview at
`3b9b48f4`, macOS 27.2.1 (26B131), isolated profiling identifier and scheme.
The Tauri Finder layout step stalled, so the test used a plain unsigned
`hdiutil` DMG containing the built app. In the temporary install root,
the second launch handed off to the existing instance, the daemon survived
shell shutdown and removal, and the staged app and reinstall each started a
distinct generation. The preservation marker survived both removals. This
does not verify the release DMG, the contents of every data file, signing,
or LaunchServices.

**12.0 compatibility rehearsal (December 13, 2026).** The shell still accepts
the 11.10–11.26 bridge series. A 12.0 daemon must match the shell crate
version exactly, including any prerelease and build suffix, after removing
an optional leading `v`. The stager checks this before replacing resources.
Protocol, API schema, origin and startup proof checks still apply.

On arm64 macOS 27.2.1 (26B131), a disposable checkout of `c6180e53` plus
the compatibility change used `12.0.0-rc.1` in Cargo, Tauri and the daemon,
with a separate app identifier and URL scheme. This was a test version only.
The bundle verifier checked the daemon in the locally assembled HFS+ image.
The installed runtime harness passed in temporary Applications and data
directories: second launch reused the service, closing and removing the app
left it running, staged launch and reinstall produced fresh generations,
and the preservation marker survived. All 228 socket observations in the
staged offline check were loopback.

- Unsigned test DMG SHA-256: `10a0ca820b07f4eea557955c0bbc57d21a03e3075e51f16f7ef9f536e49b9591`
- Embedded daemon SHA-256: `f8884dd04fd56e9b0afbeef2544b3df1ddcba56402485c4db4100dee4a905f67`

This does not qualify a signed install, blocked-network startup, visible
Explorer paint, real data preservation, upgrade or rollback.

**Stable-version rehearsal (December 13, 2026).** On the same arm64 Mac,
an isolated checkout of `ff4f0e34` used `12.0.0` in Cargo, its lockfile,
Tauri and the staged daemon. The app used a separate identifier and URL
scheme. The mounted HFS+ image passed the bundle verifier. The runtime
harness verified the exact daemon version and lifecycle in temporary
Applications and data directories. With `SAGE_CHECK_EXPLORER_BROWSER=1`,
Chromium opened the submitted task from Live activity, checked the title
and ID, returned focus to the notification and found the same task after
reinstall. This is unsigned test evidence, not a published version or a
VoiceOver, signed upgrade or Intel qualification.

- Unsigned test DMG SHA-256: `ee76d08304d3e156926706d5494ad002429f59cb0976e788c7036e7ba5809ed8`
- Embedded daemon SHA-256: `854172d991da8464f0964c030e57993e67ac8acf4d17891c2d58e76cbfcae771`

**Package checks (December 13).** The strengthened verifier passed both
unsigned DMGs recorded here against their respective rehearsal configurations
and the arm64 11.26.1 preview app. The fixture rejected mismatched identifiers,
schemes, shell and daemon versions, and mixed architectures. A separate
Go 1.26.12 cross-build of `./cmd/sage-gui` at `d8156cb4` with the rehearsal
version 12.0.0 produced a darwin/amd64 Mach-O executable (SHA-256
`3a96792d0deb8cc8e5f16b4e25319e436a6c081f6577a59e0582b3bd270b51ef`).
**Intel rehearsal under translation (December 13).** The above daemon and
the x86_64 shell built from `01e020ae` with isolated 12.0.0 metadata passed
app and DMG verification. On arm64 macOS 27.2.1 (26B131), the installed
runtime harness passed with `SAGE_CHECK_EXPLORER_BROWSER=1` and
`SAGE_CHECK_EXPLORER_AX=1`. Checks included relaunch, daemon survival,
sharing practice, saved display preferences and task ownership after
reinstall. This unsigned rehearsal does not qualify native Intel hardware,
production migration or spoken VoiceOver.

The harness compares installed and reinstalled executables with the staged
pair. Its `runtime-pair.json` separates host and executable architectures
and records SHA-256 hashes. Use a short `RUNNER_TEMP` such as `/private/tmp`:
the resolved control socket path must fit in 103 bytes before the terminator.

- Intel test DMG: `076e1b1d5f8ceb43f75769951fcc1faca26f9139cf0334ad298aa9e45433bb04`
- Intel shell: `5ea83d50a9a6f2f3eea60d554e3bf9d257c4e3757c119818c2ef5e194ac2896f`

**Apple Silicon-only v12 support cutoff (December 17, 2026).** macOS is
retiring Intel/Rosetta application support with macOS 28. v12 therefore
supports **Apple Silicon (`arm64`) only, minimum macOS 26.0**, on hardware that
can upgrade to macOS 28. Intel Macs and Apple Silicon Macs below macOS 26 stay
on v11 with bug fixes and security updates. The production overlay, packager,
bundle verifier, promotion/release gates, rollout recorder, offline pack tools,
and macOS qualification evaluators now reject `x86_64` and any lower macOS
floor. Historical Intel and Rosetta rehearsals remain recorded below as
history; they do not qualify v12.

**Production bundle contract (December 15, 2026; architecture and OS floor superseded December 17).** The production identity,
minimum OS, architecture split, and signed-DMG migration path are frozen in
[`design/macos-production-bundle.md`](design/macos-production-bundle.md). The
macOS updater and external recovery helper now recognize both the legacy
`Contents/MacOS/sage-gui` layout and the v12
`Contents/Resources/binaries/sage-gui` layout, select layout-specific signed
leaves, and refuse mixed or cross-layout in-app swaps before mutation. Focused
updater tests pass as arm64 and as an `x86_64` test binary under Rosetta. This
is updater-logic evidence only: the signed arm64 macOS 26+ candidate, real
current-updater acceptance on Apple Silicon, and tray retirement remain open.

**Signed-candidate promotion evidence gate (December 16, 2026).** A new manual,
protected-environment workflow
([`.github/workflows/native-shell-promotion.yml`](../.github/workflows/native-shell-promotion.yml))
requires the private signed arm64 candidate artifact from the
production build run, its installed-runtime evidence artifact from the
qualification run, the nine-budget performance qualification artifact from
the named baseline Mac, the offline-pack qualification artifact from the
isolated clean-profile run, and the accessibility qualification artifact from
the AX/human accessibility run. The workflow has only `actions: read` and
`contents: read`; it downloads the five artifacts, rejects malformed
tags/run IDs/artifact names, rejects missing, duplicate, or symlinked
evidence, and invokes
`scripts/record-native-shell-macos-promotion.py`. That recorder runs
`scripts/verify-native-shell-macos-promotion.py` with the requested exact
release version and writes `promotion-verification.json` only after candidate
runtime hashes, native host architecture, SBOM, signing receipt, and DMG hash
all match and the nine-budget evaluator passes for the tested native
architecture. The performance receipt binds its shell and daemon SHA-256 values
to that architecture's exact signed candidate. The offline verifier also
requires the exact candidate shell/daemon hashes, kernel egress denial,
negative-control `EPERM`, the shared pinned pack bytes, loopback-only sampled
sockets, attributed WebKit XPC processes, supervised restart and artifact-loss
repair. The workflow uploads the promotion, performance, offline and
accessibility verification receipts and never publishes or promotes a release.
Accessibility evidence must match the exact candidate DMG, shell and
daemon hashes, carry zero axe critical/serious/moderate/minor/unresolved
findings across at least 46 standard and 84 high-contrast surfaces, contain the
AX install/reinstall transcripts, and include a named human VoiceOver/keyboard
attestation with all required surfaces, checks and retests recorded.
The packager also records the three embedded shell recovery UI asset hashes in
production evidence; both axe reports and the accessibility qualification must
match that inventory, so stale UI evidence from another build cannot pass.

Evidence collected on the named real Mac is committed under
`desktop/cerebrum-v12/qualification/<release-tag>/<kind>/` on protected `main`.
The manual `native-shell-qualification.yml` workflow dispatches from current
`main` with the exact tag, kind, and evidence commit. It verifies that the
commit is protected-main history that follows the candidate tag, extracts only
the committed evidence directory from the Git tree, rejects symlinks, reruns the
matching performance evaluator or offline/accessibility verifier against the
requested tag, and uploads
`native-shell-macos-<kind>-qualification-<release-tag>`. The resulting run ID
and artifact name are the inputs consumed by the promotion workflow, which
still re-verifies the evidence against the exact signed candidates. This
packages genuine local evidence; it does not turn a synthetic fixture or an
unperformed human attestation into a pass.

**Ordered production rollout gate (December 16, 2026).**
`native-shell-production-rollout.yml` records the exact promoted candidate's
three production stages in order. `stage-1`, `stage-2`, and `stage-3` map in
private operations records to the owner's primary Mac, the secondary Mac mini,
and the third production Mac. Each manual, protected run requires the successful
promotion run ID and exact tag from protected `main`, verifies that the
promotion and previous rollout runs were protected-main dispatches and that the
promotion commit still contains the candidate tag, records the host
OS/build/hardware, operator, summary, and all seven checks (`install_verified`,
`launch_single_daemon`,
`data_preserved`, `health_and_pairing`, `restart_recovery`,
`core_workflow_smoke`, `rollback_ready`), and binds the stage to the promotion
receipt SHA-256 and exact candidate hashes. Stage 2 requires the successful
stage-1 run and its artifact; stage 3 requires stage 2, with strictly
increasing stage timestamps. The workflow uploads only a private cumulative
artifact, never publishes, and cannot skip stages. A v12 public cut is not
authorized until all three stages pass.

For v12, the Release workflow refuses a public tag push at the metadata gate.
After signed promotion and `stage-3` complete, a protected dispatch from
protected `main` supplies `release_tag`, `native_shell_promotion_run_id`, and
`native_shell_rollout_run_id`. The
`native-shell-production-release` job verifies both successful protected-main
runs, that their commits are in the release workflow history and contain the
candidate tag, the exact tag commit bound to the candidate run, the promotion
receipt, signed candidates, and all three ordered rollout stages before staging
the exact signed production DMGs. The production-candidate workflow itself
refuses any dispatch ref or `GITHUB_SHA` that is not the exact candidate tag
commit. The promotion workflow refuses any dispatch other than current
protected `main`, checks the candidate and runtime runs against that exact tag
commit, and requires the performance, offline and accessibility run IDs to be
successful manual runs of the qualification packaging workflow from `main`. The
legacy Swift-tray DMG job is skipped for v12.
The GitHub draft verifier then repeats signature, Team ID, Gatekeeper,
stapling, Tauri layout, and byte-parity checks on both the versioned and
stable-alias DMGs before any immutable channel publishes.

The production candidate, promotion, rollout, and release-handoff jobs fail
closed unless the `native-shell-production` environment exists with at least
one required reviewer. For this single-operator repository, the reviewer is the
owner; self-review configuration must not bypass the explicit approval step.
The environment is configured with `l33tdawg` as required reviewer and
deployment restrictions for the `main` branch and `v12.0.*` tags.

The preceding protected candidate workflow now also runs
`scripts/native-shell-macos-runtime-smoke.sh` against each exact signed DMG on
its matching native `macos-26` arm64 runner and uploads the resulting diagnostics as
`native-shell-runtime-<arch>-<release-tag>`. Those receipts cover the
temporary-app install, relaunch handoff, daemon survival after shell exit,
uninstall preservation, reinstall, and distinct instance generations for the
exact signed candidate; they are the inputs the promotion workflow downloads.
The workflow validates the runner's macOS major version before signing, and
the runtime smoke records `os_version` and `os_build` in `runtime-result.json`.
Promotion verifies that host OS is macOS 26 or later.

**macOS 26 host floor enforcement (December 17, 2026).** The protected
signed-candidate workflow previously used `macos-15`, which cannot launch
binaries linked with the v12 macOS 26.0 minimum. That job now uses GitHub's
documented `macos-26` arm64 image and fails closed below major version 26.
The shared `native-shell-macos-host.sh` helper is sourced by the runtime,
performance, offline, and LaunchServices harnesses so v12 runs fail early on
older hosts while v11 preview checks retain their historical behavior. The
performance, offline, and accessibility verifiers, the promotion runtime
receipt check, and the ordered production-rollout recorder all reject host OS
versions below 26. Runtime receipts now bind `os_version` and `os_build`.
The production packager itself also reads `sw_vers` and fails closed below
macOS 26 before building or signing, rather than relying only on the workflow
runner label.
Native-shell run
[`49953215039`](https://github.com/l33tdawg/sage/actions/runs/49953215039)
passed **4/4 jobs on attempt 1** at `44bb0f3e`, including the packager host
guard contract:
[`mac-packager-host-guard-ci-44bb0f3e.json`](../desktop/cerebrum-v12/mac-packager-host-guard-ci-44bb0f3e.json).
Contract tests cover the host-floor helper, each smoke harness, all three
qualification verifiers, promotion, and rollout rejection.
Native-shell run
[`49948584661`](https://github.com/l33tdawg/sage/actions/runs/49948584661)
passed **4/4 jobs on attempt 1** at `2920077c`, including the new CI gate
step for the host-floor, rollout, and release-handoff tests. Raw evidence:
[`mac-host-floor-ci-2920077c.json`](../desktop/cerebrum-v12/mac-host-floor-ci-2920077c.json).
The `native-shell-production` environment readback confirms the required
reviewer, `main` and `v12.0.*` deployment policies, and required signing
secret names are configured; no secret values were read. No candidate tag was
created, so the protected `macos-26` production workflow itself has not yet
run.

The verifier tests now cover a matching requested version, a malformed requested
version, and a requested `12.0.0` that disagrees with `12.0.0-rc.1` candidate
evidence; recorder tests exercise real nested artifact layouts and confirm the
receipt contains the arm64 candidate and runtime hashes plus
the performance, offline and accessibility qualification bindings. All 24
Python promotion tests, five release-handoff tests, four rollout-stage tests,
11 performance-evaluator tests, four offline-verifier tests, four
accessibility-verifier tests, and the production/release workflow contract
tests pass. The production packager now also requires every signed
leaf to have mode
`0755` and compares byte manifests across the built app, mounted DMG app, and
writable installed copy; the promotion verifier requires the resulting
`writable_copy` receipt bit and binds both accessibility axe UI inventories to
the signed candidate's three-asset production evidence. This is the executable
evidence gate for the future signed/notarized candidate; the real arm64
candidate, Gatekeeper-installed acceptance, and human checks remain
open.

**Runtime receipt binding hardening (December 16, 2026).** Commit `ecec56d0`
makes the promotion verifier read `runtime-result.json`, not only
`runtime-pair.json`. It requires the runtime result and pair to carry the exact
signed candidate DMG, shell and daemon SHA-256 values; requires the receipt to
bind canonical install, staged and reinstall generations that are all distinct;
and requires `first-install.json` to report the same install generation. The
promotion suite now covers each runtime-result hash mismatch, missing,
duplicate and malformed generations, and a mismatched first-install generation.
All 24 Python promotion/recorder tests pass. This closes the mixed-runtime
evidence gap in the executable gate; real signed-candidate evidence and the
external production, hardware and human gates remain open.

Commit `7f2f2d3a` extends the same fail-closed boundary to symlinked candidate
and runtime roots and signed-DMG evidence, and corrects the diagnostic for an
invalid requested version to name the actual input. Negative tests now cover
symlinked roots, runtime receipts and signed DMGs as well as every runtime hash
and generation mismatch.

**December 26 recheck.** Keep the raw `first-install.json`, `staged.json` and
`reinstall.json` from the same run. For each launch the harness checks which
daemon answered on the control socket, verifies the path in that app and
hashes the executable. Promotion checks all three statuses against their
respective generations, the same loopback origin and the candidate daemon.
The release handoff requires all three file hashes. Older runs without staged
evidence must be repeated. These launches do not simulate an interrupted update.

On the same date, Tauri 2.11.4 with `--no-sign` and the checked-in production
overlay produced an unsigned `SAGE.app` containing `com.sage.brain`,
`sage-shell`, `LSMinimumSystemVersion=12.0`, the `sage` URL scheme, and the
bundled `Resources/binaries/sage-gui` daemon. The bundle verifier accepted the
clean app copy. This was an overlay/layout check against the 11.26.1 base
version, not a v12 signed candidate or a qualifying install.

**Production-layout Intel rehearsal under translation (December 15, 2026).**
From an isolated checkout of `c4bf84b0` with Cargo, Cargo.lock, Tauri and the
bundled daemon all aligned to the disposable `12.0.0` rehearsal version,
Tauri 2.11.4 produced an unsigned x86_64 `SAGE.app` with `com.sage.brain`,
minimum macOS 12.0, the `sage` scheme, the x86_64 `Contents/Resources/binaries/sage-gui`,
and the x86_64 `Contents/MacOS/sage-update-helper`. The bundle verifier
accepted both the app and a locally assembled HFS+ DMG with the helper present.

On the same arm64 M5 Max running macOS 27.2.1 (26B131),
`scripts/native-shell-macos-runtime-smoke.sh` passed with
`SAGE_CHECK_EXPLORER_BROWSER=1` and `SAGE_CHECK_EXPLORER_AX=1`. It installed
the x86_64 pair under Rosetta and verified relaunch handoff, daemon survival,
uninstall preservation, three distinct install/staged/reinstall generations,
the embedded Chromium record-open path, the complete Accessibility practice
data and sharing tours, saved display preferences, and task ownership after
reinstall. The [raw evidence](../desktop/cerebrum-v12/mac-runtime-x86_64-c4bf84b0.json)
records the host/pair architecture, OS and WebKit versions, generation IDs and
checksums:

- DMG SHA-256: `8f0ccfed45a557105824c50ca410ca13843a966dac6768e25acd27d85634709a`
- Shell SHA-256: `f00cecbcd0c30901576594be65b3b37cf2a7cd34bcf57c7a90b5701c9078114d`
- Daemon SHA-256: `1d7f64098273cfef49d25c5759a44fb14df955dcb0feebe666b8589972823bbc`
- Update helper SHA-256: `25c210d8cc05cce4e10b18be81e9cb752cb0ed924e05b38fc7c36397af903312`

This extends translated compatibility evidence to the production layout and
helper. It is not native Intel hardware, a signed/notarized candidate,
LaunchServices, installed updater acceptance or spoken VoiceOver.

An isolated unsigned 11.26.1 production-layout app with the separately
installed `sage-update-helper` also passed the DMG install, relaunch,
uninstall-preservation, reinstall and generation checks, writing the new
`runtime-result.json` receipt. On the same M5 Max baseline, removing the
supervisor's steady-state WebView URL poll (`09ce7062`) brought three
consecutive 30-second sustained shell CPU p95 results to **0.10%, 0.00% and
0.00%** with RSS p95 **99,600–105,840 KiB**. The separate 12-second
`after_ready` window still records a 2.1–5.7% dashboard startup burst, while
the settled blank recovery shell measured 0.00% and a `sage://explore`
launch measured 0.10% sustained CPU p95 with 105,872 KiB RSS p95. This is
unsigned production-layout evidence; the signed candidate remains required.
See
[`desktop/cerebrum-v12/atlas-profile.md`](../desktop/cerebrum-v12/atlas-profile.md#steady-state-url-polling-removed).
The same unsigned bundle passed the offline startup smoke with 220 observed
sockets, all loopback and no external endpoint. The later kernel-egress
workflow adds local onboarding, hash embedding, task persistence and
supervised restart checks; fully offline model-backed embedding, reranking,
recall and signed-candidate acceptance remain open.

**Cross-version messaging compatibility (December 15, 2026).** Using the
immutable v11.26.1 baseline and 12.0.0 source rehearsal binaries above, the
current daemon passed both
`node web/testdata/explorer-live.mjs ... --messages <v11-binary>` and
`node web/testdata/explorer-live.mjs ... --message-sdk <v11-sdk-source>`.
The v11 and v12 MCP clients observed the same queue, same-key replay kept the
original message ID, the v11 `sage_pipe` request was claimed and replied to
through `sage_pipe_result`, passive `sage_turn` remained payload-free, and
`sage_message_replies` returned both attributed replies while the dashboard
showed one combined history. The older Python SDK rejected the durable-send
receipt as expected; the current SDK recovered the original ID with the same
request, completed it after restart, and kept the timed and durable sends as
separate entries. This covers local MCP/SDK clients, not installed signed-app
or mixed-network federation.

**Released v11.26.2 client matrix (December 16, 2026).** The exact published
`v11.26.2` arm64 daemon was extracted read-only from the signed release DMG
(daemon SHA-256 `7d995bf6…`) and tested against a disposable `12.0.0-rc.1`
daemon built from `3727f364`. The v12-to-v12 canonical messages journey passed
with passive inbox, exact claim/read confirmation, attributed reply, restart
and reconnect. Against the v12 daemon, the published v11.26.2 MCP client and
the v12 client shared one queue: same-key replay kept the original ID, the
v11.26.2 `sage_pipe` request was claimed and completed through
`sage_pipe_result`, `sage_turn` stayed payload-free, and
`sage_message_replies` plus one dashboard history showed both attributed
replies. With the published `sage-agent-sdk 11.26.2` sdist, the older parser
again rejected the durable-send receipt; the current v12 SDK recovered the
original ID with the same request, replied after restart, and kept timed and
durable sends distinct. This adds v12-to-v12 and exact released-v11.26.2
client evidence; it still does not qualify the installed signed app or
mixed-network federation. Raw details:
[`mac-messaging-v11.26.2-to-12.0.0-rc.1-3727f364.json`](../desktop/cerebrum-v12/mac-messaging-v11.26.2-to-12.0.0-rc.1-3727f364.json).

**Published v11.26.3 client matrix (December 16, 2026).** The exact published
`v11.26.3` arm64 daemon was extracted read-only from the notarized release DMG
(daemon SHA-256 `97c6f672…`) and tested against a disposable `12.0.0-rc.1`
daemon built from the current v12 head `c2b97be3` (which includes `v11.26.3`
merged at `6ec8dd3e`). The v12-to-v12 canonical messaging journey passed,
including passive inbox inspection, exact claim/read confirmation, attributed
reply, restart, reconnect and fresh Explorer readback. With the exact released
`v11.26.3` MCP client, the two clients shared one queue: same-key replay kept
the original ID, the v11.26.3 `sage_pipe` request was completed through
`sage_pipe_result`, bounded `sage_turn` stayed payload-free, and
`sage_message_replies` plus one dashboard history showed both attributed
replies.

With the exact published `sage-agent-sdk 11.26.3` sdist, the released Python
parser still rejected the durable-send receipt that omits `expires_at`; the
current v12 SDK recovered the original ID with the same request, replied after
restart, verified attribution, and kept timed and durable sends as separate
entries. Raw details:
[`mac-messaging-v11.26.3-to-12.0.0-rc.1-c2b97be3.json`](../desktop/cerebrum-v12/mac-messaging-v11.26.3-to-12.0.0-rc.1-c2b97be3.json).
This adds exact released-v11.26.3 local client/daemon evidence; it does not
qualify the installed signed app or mixed-network federation. The v12 SDK
parser fix was subsequently published in v11.26.4 and verified below.

**Signed bundled-daemon v11.26.3 compatibility matrix (December 16, 2026).**
The same three messaging runs were repeated against the Developer ID-signed-only
arm64 `12.0.0-rc.1` production-layout app from `96a79e6d`, using its bundled
`SAGE.app/Contents/Resources/binaries/sage-gui` daemon leaf directly in isolated
temporary homes. The signed leaf reports `sage-gui 12.0.0-rc.1 (commit 96a79e6d)`,
has SHA-256
`5ff31c174f0fac4dfcabd536d21c3a3aa509e3db2376ea225e3522426fb52976`,
identifier `sage-gui`, Team ID `2N7GKZ8D8Z`, and CDHash
`35a319d099070f9f070a3136127f8818c36adad5`. Canonical v12 messaging,
exact published v11.26.3 MCP cross-version replay/passive turns/reply attribution,
and exact published `sage-agent-sdk 11.26.3` retry recovery all passed, including
restart and one dashboard history. Raw details:
[`mac-messaging-v11.26.3-to-signed-12.0.0-rc.1-96a79e6d.json`](../desktop/cerebrum-v12/mac-messaging-v11.26.3-to-signed-12.0.0-rc.1-96a79e6d.json).
This ties compatibility to a real signed daemon leaf, but the rc.1 app is
signed-only, not notarized or Gatekeeper-installed, and the test did not exercise
mixed-network federation or the installed app. The released v11.26.3 Python
parser limitation is recorded as the state of that run; the published v11.26.4
client matrix below closes the downstream distribution follow-up.

**Published v11.26.4 client matrix (December 16, 2026).** The exact published
`v11.26.4` arm64 daemon was extracted read-only from the notarized release DMG
(daemon SHA-256 `5494e998…`, DMG SHA-256 `69e64fbc…`) and tested against a
disposable `12.0.0-rc.1` daemon built from merged v12 head `3a0841c2` (which
includes `v11.26.4` merged at `ebd6a6cb`). The v12-to-v12 canonical messaging
and legacy pipe REST journeys passed, including passive inbox inspection, exact
claim/read confirmation, attributed reply, restart, reconnect and fresh
Explorer readback. With the exact published `v11.26.4` MCP client, both clients
shared one queue: same-key replay kept the original ID, the v11.26.4
`sage_pipe` request was completed through `sage_pipe_result`, bounded
`sage_turn` stayed payload-free, and `sage_message_replies` plus one dashboard
history showed both attributed replies.

With the exact published `sage-agent-sdk 11.26.4` sdist (SHA-256 `c5a47868…`)
and the public wheel (SHA-256 `861aa08d…`), the released Python client accepted
the durable receipt with `retention="durable_until_handled"` and
`expires_at=None`. The current v12 SDK recovered the same message ID with the
same idempotency key, replied after restart, verified attribution, and kept
timed and durable sends as separate entries. Raw details:
[`mac-messaging-v11.26.4-to-12.0.0-rc.1-3a0841c2.json`](../desktop/cerebrum-v12/mac-messaging-v11.26.4-to-12.0.0-rc.1-3a0841c2.json).
This closes the v12/12 downstream SDK distribution follow-up for the released
Python client; it still does not qualify the installed signed app or
mixed-network federation.

**Published v11.26.5 client matrix (December 16, 2026).** The exact published
`v11.26.5` arm64 daemon was extracted read-only from the notarized release DMG
(daemon SHA-256 `00f3248a…`, DMG SHA-256 `50a7c373…`) and tested against a
disposable `12.0.0-rc.1` daemon built from merged v12 head `96a93e7f` (which
includes `v11.26.5` merged at `3c636310`). The v12-to-v12 canonical messaging
and legacy pipe REST journeys passed, including passive inbox inspection, exact
claim/read confirmation, attributed reply, restart, reconnect and fresh
Explorer readback. With the exact published `v11.26.5` MCP client, both clients
shared one queue: same-key replay kept the original ID, the v11.26.5
`sage_pipe` request was completed through `sage_pipe_result`, bounded
`sage_turn` stayed payload-free, and `sage_message_replies` plus one dashboard
history showed both attributed replies.

With the exact published `sage-agent-sdk 11.26.5` sdist (SHA-256 `0cf3797f…`)
and wheel (SHA-256 `5b65fbd7…`), the released Python client accepted the
durable receipt, the current v12 SDK recovered the same ID and key, replied
after restart, verified attribution, and kept timed and durable sends
separate. The exact `v11.26.5` tag (release workflow 49752501043, 39/39 jobs
success on attempt 2 after one transient arm64 `hdiutil` rerun) also passed the
new durable-message quota regression tests. Raw details:
[`mac-messaging-v11.26.5-to-12.0.0-rc.1-96a93e7f.json`](../desktop/cerebrum-v12/mac-messaging-v11.26.5-to-12.0.0-rc.1-96a93e7f.json).
This is loopback daemon compatibility and released-test evidence, not an
installed signed app or mixed-network federation.

**Legacy pipe REST on the shared messaging queue (December 16, 2026).** The
messaging harness now signs fresh Ed25519 REST requests and exercises
`POST /v1/pipe/send`, its identical idempotency-key retry,
`GET /v1/pipe/inbox`, a session-bound `PUT /v1/pipe/{id}/claim`,
`PUT /v1/pipe/{id}/result`, sender status, and `GET /v1/pipe/results` against
the same v12 daemon used by the MCP journey. The keyed exact-local send created
one `msg-*` row; the retry returned the same ID with `idempotent_replay:true`;
the passive inbox returned the payload once with `request_only` authority; the
claim and result completed that same row; and status/results exposed the result
with `data_only` authority and exact `replied_by` attribution.

Both the v12-to-v12 run and the run with the exact published `v11.26.3` MCP
client passed the canonical journey and the legacy REST journey. `sage_turn`
stayed payload-free with only its unread pointer/count and action; the
historical `pipe_inbox` and `pipe_results` turn channels were deliberately
removed before v12 and remain absent in both v11.26.3 and v12, as corrected in
[`agent-message-receipts.md`](design/agent-message-receipts.md). Raw details:
[`mac-messaging-v11.26.3-to-12.0.0-rc.1-8acc0052.json`](../desktop/cerebrum-v12/mac-messaging-v11.26.3-to-12.0.0-rc.1-8acc0052.json).
This is loopback daemon compatibility evidence, not an installed signed app,
mixed-network federation, or a rerun of the published Python SDK parser case.

Native shell CI checks the version in `server.json` against the release
metadata before staging. Linux, macOS and Windows runtime checks require
the exact packaged version, even when a different bridge daemon would be
compatible with the shell.

**Version mismatch recovery (December 13, 2026).** To exercise an unsupported
pair, set `SAGE_CHECK_MISMATCH_APP` to the absolute path of a separate test
app built with the new recovery UI and an incompatible version. Give it its
own identifier and URL scheme. Run `scripts/native-shell-macos-runtime-smoke.sh`
with the matching bundle root and version as usual. After the staged shell
closes, the harness starts the incompatible shell against the still-running
test daemon. It requires the version recovery navigation, unchanged socket
peer PID and generation, and no additional daemon launch markers, including
two seconds after the daemon is deliberately stopped.

The arm64 11.26.1 test shell passed against the isolated 12.0.0 daemon above.
The process check observes navigation being requested, not screen paint.
The separate 200% Swift WebKit check verified the visible heading, keyboard
focus and layout. Neither check qualifies spoken VoiceOver output.

**Stopped-profile upgrade and rollback rehearsal (December 13, 2026).**
The optional third argument runs a supplied v11 bridge app before the
candidate and again against the stopped pre-upgrade snapshot afterward. The
harness reads the bridge version from its `Info.plist` and accepts either
the v12 native-shell layout or the published v11
`Contents/MacOS/sage-tray` + `Contents/MacOS/sage-gui` layout. For a legacy
bridge it launches the bundled daemon directly with an inherited one-shot
startup challenge so the Swift tray does not auto-open a browser; that path
does not qualify the tray UI:

```sh
scripts/native-shell-macos-runtime-smoke.sh "$bundle_root" "$version" "$bridge_app"
```

Use a dedicated test Mac or private test identifiers and URL schemes for
both builds. The harness copies the bridge into temporary Applications,
creates one completed and one planned task through the dashboard and waits
for both to appear as committed on the map. It stops the bridge before
copying the profile. After upgrading it adds a third task, then compares
the complete original board fields (including author, assignment and
timestamps), committed map membership and a historical block hash across
launches. It sets aside the upgraded profile before restoring the snapshot.
The old service never opens the upgraded database.

The arm64 test image above and bridge built from `v11.26.1` (`3994b201`,
daemon SHA-256 `39d19252a3fad527151ffe6013f7fc4fdd75877b8436d65d9684785a1ac3d61a`)
passed on macOS 27.2.1. Task counts were 2 → 3 → 3 → 3 → 2 across seed,
upgrade, staged launch, reinstall and rollback. The chain ID and block 5
hash matched throughout. Both versions ran app-v30. This verifies selected
records in a disposable profile, not a schema downgrade, restoration of
post-upgrade work to v11, the production updater or signed distribution.

**v11.26.2-to-v12 cross-version runtime rehearsal (December 15, 2026).** The
dynamic bridge-version path was exercised end to end with an exact
`v11.26.2` bridge (`1891fb81`) and an unsigned disposable `12.0.0-rc.1`
production-overlay candidate built from `9fa739ab`. On the M5 Max / macOS
27.2.1 arm64 host, the harness passed seed, upgrade, staged launch, reinstall
and stopped-copy rollback. Task counts were 2 → 3 → 3 → 3 → 2, both versions
ran app-v30, and the original chain ID, block 5 ID and original task rows
matched throughout. Install, staged and reinstall produced three distinct
instance generations. [Raw evidence](../desktop/cerebrum-v12/mac-runtime-v11.26.2-to-12.0.0-rc.1-9fa739ab.json)
records the bridge/candidate hashes and exact results.

The same transition passed for the x86_64 pair under Rosetta on that arm64
host: seed, upgrade, staged launch, reinstall and rollback again produced
2 → 3 → 3 → 3 → 2 tasks, app-v30 on both sides, and the same original chain
and block 3 ID. [Raw x86_64 evidence](../desktop/cerebrum-v12/mac-runtime-x86_64-v11.26.2-to-12.0.0-rc.1-5cd8915e.json)
records the exact binaries and generations. These are unsigned disposable
arm64/Rosetta rehearsals, not signed distribution, LaunchServices, native
Intel, in-app v11-to-v12 update, VoiceOver or installed user acceptance.

**Signed-only v11.26.2-to-v12 candidate rehearsal (December 16, 2026).** A
disposable `12.0.0-rc.1` production-layout arm64 candidate from `37617f2c`
was signed with `Developer ID Application: Dhillon Kannabhiran
(2N7GKZ8D8Z)`, hardened runtime, secure timestamps, and the camera
entitlement. The outer app, `sage-shell`, `sage-update-helper`, and bundled
`sage-gui` all carry the committed authority chain, and
`codesign --verify --deep --strict` passed on the app mounted read-only from
the signed DMG. The DMG itself also passed `codesign --verify --strict`.
Exact sizes and hashes are recorded in
[raw evidence](../desktop/cerebrum-v12/mac-signed-only-v11.26.2-to-12.0.0-rc.1-37617f2c.json).

The published `v11.26.2` bridge (`1891fb81`) ran through its bundled legacy
daemon and then handed the isolated profile to the signed v12 candidate. The
harness passed seed, upgrade, staged launch, reinstall, and stopped-copy
rollback: task counts were 2 → 3 → 3 → 3 → 2, both sides stayed on app-v30,
and the chain ID, original task rows, and block 5 ID matched throughout.
Install, staged, and reinstall produced three distinct instance generations.

This is signed package-staging and signed-only lifecycle evidence, not
notarization or promotion evidence. Local notary credentials were
unavailable, so no ticket was stapled. `spctl` rejects both the app and DMG
as `Unnotarized Developer ID`, and `stapler` finds no ticket. The Swift v11
tray UI, Gatekeeper-launched installation, LaunchServices and deep links,
the installed updater, VoiceOver, and human
acceptance remain open.

**Signed-only x86_64 candidate rehearsal (December 16, 2026).** A disposable
`12.0.0-rc.1` production-layout `x86_64` candidate from `e1e3ed94` was signed
on the arm64 M5 Max with the same Developer ID, hardened runtime, secure
timestamps, and camera entitlement. The mounted app, all three Mach-O leaves,
and the signed DMG passed strict `codesign` verification. A local rustc/cargo
1.97.1 build with the checked-in `strip = true` profile produced malformed
proc-macro dylibs on this macOS 27.2.1 host, so the rehearsal used
`CARGO_PROFILE_RELEASE_STRIP=false`; the candidate is unstripped and is not
production-packager or CI evidence. Exact signed sizes and hashes:
[raw evidence](../desktop/cerebrum-v12/mac-signed-only-x86_64-v11.26.2-to-12.0.0-rc.1-e1e3ed94.json).

The published `v11.26.2` bridge daemon handed the isolated profile to the
signed x86_64 candidate under Rosetta. Seed, upgrade, staged launch, reinstall,
and rollback produced 2 → 3 → 3 → 3 → 2 tasks, both sides stayed on app-v30,
and the chain ID, original task rows, and block 5 hash matched throughout.
Install, staged, and reinstall produced three distinct generations. `spctl`
still rejects the app and DMG as `Unnotarized Developer ID` and neither has a
stapled ticket. This does not qualify native Intel hardware, Gatekeeper-launched
installation, LaunchServices or deep links, the Swift v11 tray UI, the
installed updater, VoiceOver, or human acceptance.

**Clean production-profile x86_64 follow-up (December 16, 2026).** Commit
`789bec4d` adds `[profile.release.build-override] strip = false`, keeping host
proc-macro dylibs loadable while the final shell remains stripped. A fresh
target built from `789bec4d` completed the x86_64 Tauri production-overlay
build with the checked-in `strip = true` release profile, produced a
3,482,560-byte signed shell, passed strict `codesign` on the app, DMG, and all
three leaves, and again passed the published-v11.26.2-to-v12 runtime rehearsal
under Rosetta: 2 → 3 → 3 → 3 → 2 tasks, app-v30, matching chain ID, task rows,
and block 5 hash, with three distinct generations. Raw signed evidence:
[`mac-signed-only-x86_64-v11.26.2-to-12.0.0-rc.1-789bec4d.json`](../desktop/cerebrum-v12/mac-signed-only-x86_64-v11.26.2-to-12.0.0-rc.1-789bec4d.json).
Gatekeeper still rejects the app and DMG as `Unnotarized Developer ID`; native
Intel hardware, Gatekeeper installation, LaunchServices, the installed
updater, VoiceOver, and human acceptance remain open.

**Current-HEAD dual-architecture signed staging (December 17, 2026).** A
disposable clone of `ce6d9424` was rebuilt with the production overlay and
`12.0.0-rc.1` rehearsal metadata for both `arm64` and `x86_64`, using the
checked-in `strip = true` release profile with `build-override strip = false`
and a temporary bundle identifier
`com.sage.stageprobe.20261217`. The daemon was staged from the same commit,
the update helper was built and embedded, and the app, `sage-shell`,
`sage-update-helper`, bundled `sage-gui`, and DMG were signed with the
Developer ID Application identity for team `2N7GKZ8D8Z`, hardened runtime,
secure timestamps, and the camera entitlement.

Strict `codesign` verification passed for both apps, all three Mach-O leaves,
and both DMGs; the app copied from each DMG mounted read-only also verified,
and its byte-and-mode manifest matched the packed app with an empty diff. Both
release-pair records and the production bundle verifier passed for app and DMG.
`LSMinimumSystemVersion` is `12.0`, every leaf is thin for its declared
architecture with Mach-O `minos 12.0`, and each embedded daemon reports
`sage-gui 12.0.0-rc.1 (commit ce6d9424, ... max-app-v31, auto-vote-v30)`.
Exact sizes, SHA-256 values, CDHashes, UI asset hashes, and signature metadata:
[`mac-signed-staging-v12.0.0-rc.1-ce6d9424.json`](../desktop/cerebrum-v12/mac-signed-staging-v12.0.0-rc.1-ce6d9424.json).

No local notary credentials were available, so neither DMG was submitted or
stapled; `spctl` rejects both apps and DMGs as `Unnotarized Developer ID`, and
`stapler` finds no ticket. The temporary bundle identifier and historical
`x86_64` build executed on the arm64 host predate the Apple Silicon-only
cutoff and are not the protected production candidate. The desktop
remained locked, so launch, LaunchServices, runtime recovery, VoiceOver, human
acceptance, and the ordered three-host rollout remain open.

**Arm64 signed staging and linked macOS 26 floor (December 17, 2026).**
The `ce6d9424` rehearsal above exposed a gap in the Go-built leaves: the Tauri
shell and `Info.plist` declared macOS 26.0, but the internally linked
`sage-gui` daemon and `sage-update-helper` still carried Mach-O `minos 12.0`.
Commit `53318dab` makes v12 Go builds use `CGO_ENABLED=1`,
`MACOSX_DEPLOYMENT_TARGET=26.0`, matching `CGO_CFLAGS` and `CGO_LDFLAGS`, and
external linking with `-mmacosx-version-min=26.0`; the v11 stager path remains
cgo-free and unchanged.

A fresh disposable clone of `53318dab` with rehearsal version
`12.0.0-rc.1`, the production overlay, and temporary identifier
`com.sage.stageprobe.20261217` was built and Developer ID-signed for `arm64`.
Strict `codesign` verification passed for the app, all three Mach-O leaves, and
the DMG; the app mounted from the DMG and a copy made from that mount verified
again, and their byte-and-mode manifests matched. The production bundle
verifier and both release-pair records passed. `LSMinimumSystemVersion` is
`26.0`, and the shell, bundled `sage-gui` daemon, and `sage-update-helper` are
all thin `arm64` executables with Mach-O `minos 26.0`; the embedded daemon
reports `sage-gui 12.0.0-rc.1 (commit 53318da, ... max-app-v31,
auto-vote-v30)`. The full local native-shell quality gate also passed,
including 45 Rust tests, Clippy with warnings denied, release build, Go,
Python and Node suites, offline-pack checks, and packaging/assembly
diagnostics. The bundle verifier now enforces that same floor on every v12
executable leaf: it parses Mach-O `LC_BUILD_VERSION` and
`LC_VERSION_MIN_MACOSX` load commands and rejects any missing, pre-26.0, or
post-26.0 declaration before signing; the contract tests cover `25.0` and
`27.0` mismatches for the shell, daemon, and helper. Exact sizes, SHA-256
values, full CDHashes, and metadata:
[`mac-signed-staging-v12.0.0-rc.1-53318dab.json`](../desktop/cerebrum-v12/mac-signed-staging-v12.0.0-rc.1-53318dab.json).

No local notary credentials were available, so the DMG was not submitted or
stapled; `spctl` rejects the app and DMG as `Unnotarized Developer ID` and
`stapler` finds no ticket. This is signed-only staging evidence, not the
protected production candidate, Gatekeeper-installed acceptance, an exact
macOS 26.0 installation run, installed update/rollback, VoiceOver or human
acceptance. The ordered three-host production rollout remains open.

**Cold-start and agent-scoped Search deep-link repair (December 16, 2026).**
Commits `64970bdb` and `96a79e6d` fix three routing defects found while
exercising LaunchServices directly. A cold `open -a ... -u "sage://..."` launch
previously opened on Home because the startup URL event could arrive before the
live `on_open_url` listener was registered; the shell now consumes the plugin's
current startup URL before installing that listener. Separately,
`sage://search/<agent>` had been queued as `/search/<agent>`, while CEREBRUM
routes an agent-filtered Search through `#/search?agent=<id>`; the shell now
emits that bounded query route and preserves only that narrow query shape
across reattachment, while rejecting nested paths on other routes.
Finally, a second agent-search link delivered while Search was already open
updated the hash without refreshing the page's mount-only filter state; the
Search route now remounts on each validated search hash so the new agent filter
and result request replace the old one immediately.

The new `scripts/native-shell-macos-launchservices-smoke.sh` harness refuses
`/Applications` apps and the production `com.sage.brain` identifier, copies a
unique disposable bundle into a temporary directory, registers and then
unregisters only that copy, launches it through `/usr/bin/open -a` with an
isolated `SAGE_HOME` and loopback ports, and verifies the visible page and agent
filter through Accessibility. It also steals focus before each warm launch,
rejects an invalid route without navigation, checks one shell process, and
SIGKILLs the exact socket-derived disposable daemon to confirm route
restoration through supervision. Its contract test is wired into the native
shell quality gate.

A Developer ID-signed-only disposable arm64 `12.0.0-rc.1` candidate built from
`96a79e6d` with the production overlay and a temporary bundle identifier passed
that rehearsal on macOS 27.2.1 (26B131): cold `sage://search/agent-cold`, warm
Tasks, invalid `sage://admin/root` refusal, warm `sage://search/agent-warm`,
then `sage://search/agent-warm-2` while Search stayed open, `sage://explore`,
warm `sage://search/agent-restart`, and the same filtered Search route after a
supervised daemon restart with a new generation. Warm LaunchServices launches
restored the original shell process as frontmost; the Rust suite passed 28/28
with Clippy warnings denied, `npm test` passed 476/476, and the focused
Search/library Playwright run passed 4/4. Raw details:
[`mac-launchservices-v12.0.0-rc.1-96a79e6d.json`](../desktop/cerebrum-v12/mac-launchservices-v12.0.0-rc.1-96a79e6d.json).
The candidate is not notarized or stapled, is rejected by Gatekeeper as
`Unnotarized Developer ID`, and uses a temporary identity rather than
`com.sage.brain`. This proves the routing repair and LaunchServices behavior on
this host, not Gatekeeper-installed production acceptance, native Intel,
VoiceOver, or the separate warm-window focus budget; those gates remain open.

A matching Developer ID-signed-only `x86_64` `12.0.0-rc.2` production-overlay
candidate from the same `96a79e6d` source also passed the complete
LaunchServices/deep-link matrix under Rosetta: cold agent Search, warm Tasks,
invalid-route refusal, consecutive agent-search filter replacement, Explorer,
and filtered Search restoration after daemon restart, all in one shell process.
Raw details:
[`mac-launchservices-x86_64-v12.0.0-rc.2-96a79e6d.json`](../desktop/cerebrum-v12/mac-launchservices-x86_64-v12.0.0-rc.2-96a79e6d.json).
This extends translated compatibility evidence to both v12 shell architectures;
native Intel hardware, Gatekeeper installation, and spoken VoiceOver remain
open.

The same Developer ID-signed-only `96a79e6d` arm64 candidate was assembled into
a signed disposable DMG and passed
`SAGE_CHECK_EXPLORER_BROWSER=1 SAGE_CHECK_EXPLORER_AX=1 scripts/native-shell-macos-runtime-smoke.sh`
against the embedded daemon UI. Install, staged launch and reinstall produced
three distinct generations; the daemon survived shell close; uninstall
preserved the isolated home; Chromium opened the submitted task notification on
install and after reinstall; and the Accessibility tour verified the first-run
setup, Live activity controls, sample search, both sharing practices, theme and
display preferences, and task ownership after reinstall. The harness now saves
the install and reinstall Accessibility transcripts beside its diagnostics.
Raw summary:
[`mac-signed-only-runtime-v12.0.0-rc.1-96a79e6d.json`](../desktop/cerebrum-v12/mac-signed-only-runtime-v12.0.0-rc.1-96a79e6d.json).
This extends embedded-UI and Accessibility evidence to a Developer ID-signed
disposable pair, but still uses a temporary bundle identity and directory and
is not a Gatekeeper-installed candidate, spoken VoiceOver, native Intel,
installed updater or human first-use pass.

**Signed-only update staging and rollback core rehearsal (December 16, 2026).**
`internal/appupdate/update_darwin_signed_rehearsal_test.go` contains opt-in Darwin integration
coverage for the production pending-update, rollback and detached-helper
startup paths. Two real Developer ID-signed-only `12.0.0-rc.1` and
`12.0.0-rc.2` production-layout apps built from `96a79e6d` (production
identifier, hardened runtime, secure timestamps, camera entitlement, and signed
daemon/helper leaves) were supplied through `SAGE_SIGNED_UPDATE_OLD_APP` and
`SAGE_SIGNED_UPDATE_NEW_APP`. The first case staged rc.2, verified the pending
marker and rollback copy, activated the signed replacement, verified the final
path cryptographically, then rolled back to a freshly copied rc.1 and cleared
recovery state. The second case simulated a post-activation verification
failure after the signed rc.2 reached the final path and confirmed the same
signed rc.1 rollback restored cleanly. The third case copied the signed rc.2
helper to its external recovery path and launched it through the production
`startPendingUpdateRecovery` path. The real helper remained alive across
multiple polls of the updater's PID and kernel start identity, observed the
startup marker written by `MarkPendingUpdateStartup`, and exited without
rolling back the signed rc.2 app. `ConfirmPendingUpdate` then removed the
pending marker, rollback copy and external helper while retaining the startup
marker; the final app still passed cryptographic verification and reported
rc.2.

The test deliberately calls the cryptographic bundle verifier rather than
`spctl`, because neither candidate is notarized and Gatekeeper rejects them
as `Unnotarized Developer ID`; it therefore exercises the filesystem
activation/rollback core without falsely claiming installed updater acceptance.
Raw details:
[`mac-signed-update-v12.0.0-rc.1-to-rc.2-96a79e6d.json`](../desktop/cerebrum-v12/mac-signed-update-v12.0.0-rc.1-to-rc.2-96a79e6d.json).
The signed helper's failed-start automatic rollback-and-relaunch branch remains
covered by the helper unit tests and the signed rollback-core rehearsal rather
than one signed helper process. Real `/Applications` installation,
Gatekeeper/notarized candidates, native Intel and human acceptance remain open.

**Current-HEAD signed update regression rehearsal (December 17, 2026).** The
same three opt-in signed tests were rerun on `d8509a5c` with freshly built
Developer ID-signed-only `12.0.0-rc.1` and `12.0.0-rc.2` production-layout
arm64 apps, thereby covering the later updater-helper retention, transient
`hdiutil` retry, and owned-child PID hardening. All three tests passed:
pending install, cryptographic verification, rollback and cleanup (3.51 s);
post-activation failure restoration of signed rc.1 (2.87 s); and the real
signed rc.2 helper observing updater identity, confirming
`MarkPendingUpdateStartup`, and exiting before `ConfirmPendingUpdate` removed
rollback state (2.65 s). Neither app was launched, installed into
`/Applications`, or allowed to touch the live node. `spctl` still rejects both as
`Unnotarized Developer ID`. Raw sizes, hashes, CDHashes, versions, and test
results:
[`mac-signed-update-current-d8509a5c.json`](../desktop/cerebrum-v12/mac-signed-update-current-d8509a5c.json).
The signed helper's failed-start automatic relaunch, Gatekeeper-accepted
installed update, native Intel and human acceptance remain open.

**macOS 26 current-HEAD signed update rehearsal (December 17, 2026).** The
`d8509a5c` rehearsal above predates the macOS 26 external-link change. Fresh
Developer ID-signed-only arm64 `12.0.0-rc.1` and `12.0.0-rc.2`
production-layout apps were rebuilt from current source `7d99214c` with the
v12 cgo/external-link build and macOS 26.0 compiler/linker target. The shell,
daemon, update helper, and `LSMinimumSystemVersion` all report `26.0`; strict
`codesign` passes and `spctl` still rejects both as `Unnotarized Developer ID`.
The three opt-in signed tests passed in 3.49 s, 3.05 s, and 2.31 s: pending
install and rollback, post-activation verification-failure restoration, and
real signed-helper startup confirmation and cleanup. Neither app was launched
or installed into `/Applications`, and the live node was untouched. Exact
sizes, SHA-256 values, full CDHashes, timestamps, and version outputs:
[`mac-signed-update-current-7d99214c.json`](../desktop/cerebrum-v12/mac-signed-update-current-7d99214c.json).
The signed helper's failed-start automatic relaunch, notarization/Gatekeeper
acceptance, and human update acceptance remain open.

**Translated x86_64 signed update rehearsal (December 17, 2026).** The same
three opt-in tests were run with a freshly compiled `x86_64` Go test binary
under Rosetta against Developer ID-signed-only `x86_64` `12.0.0-rc.1` and
`12.0.0-rc.2` production-layout apps built from `d8509a5c`. All three passed:
pending install, cryptographic verification, rollback and cleanup (14.51 s);
post-activation failure restoration (11.87 s); and the real signed x86_64
helper observing updater identity, confirming startup and exiting before
cleanup (6.83 s). The apps were not launched, installed into `/Applications`,
or connected to the live node, and `spctl` rejects both as `Unnotarized
Developer ID`. Raw hashes, CDHashes, versions, and results:
[`mac-signed-update-x86_64-rosetta-d8509a5c.json`](../desktop/cerebrum-v12/mac-signed-update-x86_64-rosetta-d8509a5c.json).
This is translated compatibility evidence, not native Intel hardware, the
signed failed-start relaunch, Gatekeeper-installed update or human acceptance.

**Stopped-backup transition rehearsals (December 15, 2026).** A freshly built
immutable `v11.26.1` baseline (`3994b201`, `sage-gui 11.26.1`, SHA-256
`693c49eb157f7ef809bdb9af764918448ee7f7163df62e0df6508687bab020d0`)
and a `12.0.0` build from the same checkout (`6d4dab6f`, SHA-256
`28b95144a5b4eb7d8230874da7094cb58a91dfb097b179daf722efd7b4c96e3a`)
both reported `max-app-v31, auto-v30`; the rehearsed chains remained on
app-v30 and did not activate app-v31.

On isolated loopback homes,
`node web/testdata/explorer-live.mjs ... --upgrade-board ...` passed: the v11
node created completed and planned tasks, approved a read-only reviewer, formed
an Access Group and assigned work. A stopped full backup was restored under
the 12.0.0 binary with the sampled block ID, chain ID and live app version
preserved. The original board, author, assignment, notice and read-only pickup
refusal survived restart; reopening a task recorded one new v12 change.
`--upgrade-peers` also passed on two v11 nodes: after separate stopped full
restores, receiver first, both retained their peer and role identity, clearance,
two distinct sharing rules, pause state and retained copy. The lookup-only
topic remained absent from delivery and portable export. Explicit Resume,
including cancel and confirm, caught up only the agreed topic; paired restarts
preserved the state and export boundaries.

`TestSecretsBackupIsSeparateAndReferenceSurvivesNodeRestore` verifies that a
synthetic local Secrets reference remains valid in a restored node database
while the encrypted value exists only in the separately backed-up
`sage-secrets` directory. Restoring that directory with its passphrase resolves
the reference; the node database and full archive contain neither the value nor
the Secrets directory. This is a local synthetic-function check, not an
interactive terminal walkthrough or an installed signed-app pass.

**Installed encrypted layout rehearsal (December 15, 2026).** An isolated
unsigned 11.26.1 production-overlay app from `c75b4b8c` with
`sage-update-helper` installed in `Contents/MacOS` passed
`SAGE_CHECK_EXPLORER_LOCK=1 SAGE_CHECK_EXPLORER_BROWSER=1` through the
temporary DMG lifecycle. The harness opened the submitted task from Live
activity, enabled encryption in the disposable profile, locked from task
ownership, unlocked, reopened the original task by ID, and completed the
reinstall journey with preserved state. The emitted `runtime-result.json`
recorded DMG SHA-256
`807e51f5d111f735d54162b7885c3446df11eced4d23dc9b56a892f309ac5f77`,
shell SHA-256
`013a624f69960d8b5422fba563a3d93334dc9fb12a01b7797779cf15d673bc3a`,
and daemon SHA-256
`b58ddadd4a30af42e2490e91436befcb6cd150b5ca7b26e5700da423008ec7b0`.
The separate browser-only daemon lock journey also passed across restart.
This remains unsigned temporary-layout evidence, not a signed installed
candidate or VoiceOver pass.

### Offline startup (macOS)

macOS additionally runs an offline smoke. It launches the shell with every
proxy variable pointed at a dead loopback port, waits for the daemon to report
a renderable SSCP state, completes onboarding on the fresh home, creates and
waits for one task to commit through the local CEREBRUM browser boundary,
checks the active local hash embedding, kills the exact verified bundled
daemon PID, requires a new daemon PID and instance generation in `ready`
state, and verifies onboarding, task and embedding state survived. It holds a
five-second settle window after startup and another after restart. This
measures daemon readiness, local state persistence and shell supervision, not
a visible paint. The offline, runtime and performance harnesses allocate
separate loopback ports for REST, HTTPS, RPC and P2P so a running personal
node can keep its ports.

Throughout, it **continuously samples** the internet sockets of every process
running the exact staged shell executable or the exact bundled daemon path,
the managed local model processes when enabled, and the WebKit XPC services
that LaunchServices attributes to the application's exact display name. It
fails on any non-loopback endpoint and requires at least one attributed
`com.apple.WebKit.Networking` process to be observed. Sampling is continuous
rather than a single end-state check because a one-shot check cannot see a
transient boot-time request. Wildcard binds are reported as well as outbound
connections. Shell, daemon and model processes are matched on absolute
executable path; WebKit services require an exact LaunchServices owner-name
match, never the generic `com.apple.WebKit` process name alone.

Enforcement limit, stated plainly: when `sandbox-exec` is available, the
harness wraps the shell and its daemon in a Seatbelt profile that denies
`network-outbound` except loopback and the exact `run/shell-control.sock` Unix
socket. It records a negative control showing external TCP and the
`/private/var/run/mDNSResponder` socket both return `EPERM`, so outbound DNS and
external connections are kernel-blocked for the shell, daemon and model
processes. Every supported macOS version also installs a WKContentRuleList
that blocks HTTP(S) and WS(S) web resource loads outside the loopback and
bundled application origins. On macOS 14+, the shell also builds its WKWebView
with a `WKWebsiteDataStore.proxyConfigurations` entry for a dead loopback HTTP
CONNECT proxy and explicitly disables failover. Local loopback UI origins
remain reachable; non-loopback WebKit Networking traffic cannot fall back to a
direct connection. This is a Network.framework policy for the WebKit data
store, not a kernel sandbox on the separate WebKit XPC processes, so the
harness still attributes those processes through LaunchServices and samples
their sockets every 200 ms as an independent check. Because sampling is
periodic rather than a syscall trace, a connection opened and closed entirely
between samples could escape the observer if the data-store policy were
bypassed. The shell retains its runtime-availability fallback for the
historical macOS 12/13 preview paths: those hosts record
`webkit_proxy_confinement: false` and enforce the WebKit content rule instead.
They are not v12 support targets, which start at macOS 26.0 where the proxy API
is present. The harness
fails closed unless the shell reports content-rule confinement
active on every supported OS and proxy confinement active on macOS 14+. The
qualification verifier requires `webkit_content_rule_confinement: true`
everywhere and `webkit_proxy_confinement: true` on macOS 14 and later. If
`sandbox-exec` is unavailable, the preflight records
`kernel_egress_block: false` and falls back to the proxy sinkhole and sampling.

The detector is verified in both directions against a synthetic bundle: a
deliberate outbound connection is caught and reported with the offending socket,
and a realistic loopback-only topology passes. Zero observed sockets fail the run.

December 13, 2026: the staged arm64 11.26.1 preview at `3b9b48f4` (isolated
profiling identifier and URL scheme) reached a renderable state on macOS
27.2.1 (26B131). The offline harness recorded 238 loopback socket observations
and no external endpoints.

**Kernel-egress-blocked startup (December 15, 2026).** The updated harness
(`1eba5e8c`) ran on the same M5 Max / macOS 27.2.1 host with `sandbox-exec`
active. Its native negative control recorded `EPERM` for both an external TCP
connect (`192.0.2.1:9`) and the DNS resolver socket. It then launched two
isolated unsigned pairs under the same profile:

- arm64 `11.26.1` profiling app: daemon reached `ready`, stayed alive through
  the five-second settle, and produced 68 loopback-only socket observations.
  Shell SHA-256
  `32d880b119eea1c5c93cf3147256178c1143e41942ad1522a0d141492d650c22`;
  daemon SHA-256
  `4093bba62b600bc752825b5a5137b96a649d5925c1452381db6615a9f34095e9`.
- x86_64 `12.0.0` production-layout pair under Rosetta: daemon reached
  `ready`, stayed alive through the five-second settle, and produced 70
  loopback-only socket observations. Shell SHA-256
  `f00cecbcd0c30901576594be65b3b37cf2a7cd34bcf57c7a90b5701c9078114d`;
  daemon SHA-256
  `1d7f64098273cfef49d25c5759a44fb14df955dcb0feebe666b8589972823bbc`.

The [raw evidence](../desktop/cerebrum-v12/mac-offline-kernel-egress-1eba5e8c.json)
records the enforcement and run details. The full v12/09 release check remains
open: WKWebView XPC network processes are outside the sandbox and sampler, and
this startup-only run did not exercise onboarding, embedding, reranking,
recall, restart or recovery.

**Kernel-egress-blocked local workflow and supervised restart (December 15,
2026).** The extended harness (`9a8cd11e`) ran on the same M5 Max / macOS
27.2.1 host. Its native negative control again returned `EPERM` for external
TCP (`192.0.2.1:9`) and the DNS resolver socket. Both isolated unsigned pairs
completed onboarding, created one planned task, waited for it to commit, saw
`embedding_provider: hash` with one embedded memory, replaced the
`SIGKILL`ed bundled daemon through the shell supervisor, and verified the
same task and onboarding state after restart:

- arm64 `11.26.1` profiling app: 153 loopback-only socket observations,
  shell SHA-256
  `32d880b119eea1c5c93cf3147256178c1143e41942ad1522a0d141492d650c22`,
  daemon SHA-256
  `4093bba62b600bc752825b5a5137b96a649d5925c1452381db6615a9f34095e9`.
- x86_64 `12.0.0` rehearsal pair under Rosetta: 199 loopback-only socket
  observations, shell SHA-256
  `3f8527277886af901d35c95991f00584d4caf7eb5695636a845673efcd027627`,
  daemon SHA-256
  `1d7f64098273cfef49d25c5759a44fb14df955dcb0feebe666b8589972823bbc`.

The [raw evidence](../desktop/cerebrum-v12/mac-offline-workflow-9a8cd11e.json)
records both runs, restart identities and limits. This is API-level evidence
through the local browser boundary, not a rendered UI or human onboarding
walkthrough. Hash embedding is the built-in local fallback; semantic model
embedding, reranking and semantic recall are not exercised. WKWebView XPC
processes remain outside the sandbox and sampler, the x86 run is translated
rather than native Intel hardware, and the signed installed candidate remains
required for v12/09 sign-off.

**Signed-only kernel-egress-blocked workflow recheck (December 16, 2026).** The
disposable Developer ID-signed-only arm64 `12.0.0-rc.1` candidate from
`96a79e6d` repeated the kernel-blocked offline workflow. The negative control
denied external TCP and the DNS resolver socket with `EPERM`; continuous
sampling observed 179 sockets, all loopback. Onboarding completed, hash
embedding produced a committed task, and after killing the verified bundled
daemon the shell produced a new PID/generation in `ready` state with the
onboarding and task preserved. Raw evidence:
[`mac-offline-signed-v12.0.0-rc.1-96a79e6d.json`](../desktop/cerebrum-v12/mac-offline-signed-v12.0.0-rc.1-96a79e6d.json).
This is hash-embedding, API-level evidence only; semantic models are supplied
locally rather than bundled, WKWebView XPC network processes remain outside
the kernel profile and sampler, and the signed installed candidate still
remains required for v12/09.

**Real local-model embedding, reranking and recall (December 16, 2026).**
The offline harness now has an opt-in local-model mode that starts disposable
loopback `llama-server` processes under the same Seatbelt policy and checks
the real weights, without downloading or bundling them. On the M5 Max /
macOS 27.2.1 arm64 host, commit `e83691c7` ran an isolated unsigned
production-layout app with the existing 11.26.1 bridge shell and a bundled
daemon rebuilt as `11.26.2`. The negative control again returned `EPERM` for
external TCP and the DNS resolver socket.

Five committed records were embedded in the real
`openai-compatible:nomic-embed-text:768` vector space (35 embedding model log
entries, zero unreadable or errored records). The signed MCP `sage_recall`
path reported `recall_mode: "hybrid"` with `semantic_degraded: false` and
returned the expected top fact. Hot-disabling the real
`bge-reranker-v2-m3-Q8_0` cross-encoder preserved the candidate set but
changed its order; re-enabling restored the original order. After killing the
verified bundled daemon, the supervisor produced a new PID and generation in
`ready` state, and onboarding, the task, vector space, reranker preference and
the same hybrid order all survived. Continuous sampling observed 759 sockets
across the shell, daemon and both model processes, all loopback, with no
external endpoint.

The run pinned the weight hashes `970aa74c…` (embedding) and `a43c7c9b…`
(reranker) and runtime hash `1579d213…` in
[`mac-offline-models-e83691c7.json`](../desktop/cerebrum-v12/mac-offline-models-e83691c7.json).
This proves local model-backed embedding, hybrid recall, reranker invocation
and persistence with the runtime and weights supplied from local storage. It
does **not** close v12/09: the model files and `llama-server` are not bundled
in `SAGE.app`, the run did not render the native UI, WKWebView XPC processes
remain outside the sandbox and sampler, no retrieval-quality improvement is
claimed, and the signed installed arm64 candidate on macOS 26+ remains required.

**Local offline-pack provisioning primitives (December 16, 2026).** The managed
embedding and reranker runtimes now accept content-pinned local files without a
download path: `internal/offlinepack` validates all four artifacts before any
mutation and orchestrates runtime/model staging under the SAGE instance lock.
`sage-gui models provision-offline` exposes the same flow for an offline pack
directory or explicit local paths. The Ollama importer starts a private ephemeral
loopback server with an isolated model directory, runs local `ollama create`,
verifies a 768-dimensional embedding, and stops the server; a live default-port
Ollama runtime is refused so provisioning cannot race a node.

The real-runtime embedding check ran on the M5 Max / macOS 27.2.1 arm64 host with
the installed `ollama` binary and the pinned 274,290,656-byte
`nomic-embed-text.gguf` in a temporary SAGE home and completed in 1.73 seconds,
including the live 768-dimensional embedding probe. Synthetic pinned-archive and
GGUF tests cover runtime extraction, size and checksum refusal, atomic replacement
without clobbering a good reranker model, orchestration order, progress events,
and CLI argument validation. Raw run details:
[`mac-offline-provisioning-0ab4de8a.json`](../desktop/cerebrum-v12/mac-offline-provisioning-0ab4de8a.json).

The native shell now also consumes `<SAGE_HOME>/offline-pack` before first daemon
launch: it runs the bundled daemon's provisioning command, logs output, and writes
`offline-pack.installed` with a local file fingerprint only after success.
Unchanged packs are skipped; changed packs retry; failures leave the marker absent
and still allow normal launch. Rust tests cover fingerprint changes, one-time
idempotency, changed-pack retry, and failed-pack safety; shell formatting,
Clippy with warnings denied, and 39 unit tests pass. This remains a rehearsal
mechanism rather than installed-app sign-off because a complete pinned pack was
not present locally at the time of that run; the complete pinned pack and signed
installed candidate gates are tracked separately below.

On macOS, the native app menu now includes **Install Offline Model Pack…**, backed
by `NSOpenPanel`. It stores the canonical selected folder in
`<SAGE_HOME>/offline-pack.path` without copying or modifying pack files; the next
shell launch or in-place daemon restart resolves that path, includes it and the
bundled daemon identity in the marker fingerprint, and runs the same verified
provisioning command. Daemon startup checks the same pack/pointer and computes
the matching fingerprint before opening stores or supervised sidecars, so a
pack selected from the menu while the node is running applies after **Settings →
Maintenance → Restart SAGE** as well as after a stopped-node shell launch. A
provisioning failure stays non-fatal and logs a warning. Rust tests cover
canonical path persistence, missing-folder refusal, direct-folder precedence,
selected-folder provisioning, changed-pack and app-update retries, and passing
the exact path to the bundled daemon; Go tests cover the matching fingerprint,
pointer resolution, one-time marker behavior, and changed-pack/daemon retries.
The native menu click and alert flow on an installed signed app still require
human/keyboard acceptance.

This is managed-provisioning evidence, not v12/09 sign-off: the pack is not yet
bundled, and the signed installed arm64 candidate remains required,
installed menu-picker acceptance is outstanding, and that rehearsal did not
sample WKWebView XPC traffic; the later December 16 sampler adds periodic
observation, while kernel confinement remains open.

**Complete real offline pack and native auto-provisioning (December 16, 2026).**
The exact pinned `ollama-darwin.tgz` (129,037,451 bytes, SHA-256 `0c4f9238…`),
`llama-b9870-bin-macos-arm64.tar.gz` (11,138,009 bytes, SHA-256 `9384fc29…`),
`nomic-embed-text.gguf` (274,290,656 bytes, SHA-256 `970aa74c…`) and
`bge-reranker-v2-m3-Q8_0.gguf` (635,676,416 bytes, SHA-256 `a43c7c9b…`) were
verified in `/private/tmp` and passed the production
`sage-gui models provision-offline --dir` path in an isolated SAGE home. Installed
Ollama reported `0.31.1`; installed llama.cpp reported version `9870
(2d973636e)` for Darwin arm64. The managed Ollama runtime returned a 768-dimensional
embedding, and the managed reranker ranked the expected document first on a
loopback `/v1/rerank` probe.

A disposable unsigned native shell from the current worktree then launched with
`<SAGE_HOME>/offline-pack` pointing at that real pack. It auto-provisioned all four
artifacts and launched a healthy daemon in both a direct run and a run under the
kernel `network-outbound` deny profile. That rehearsal also fixed a real isolation
bug: an unrelated listener on the default Ollama port no longer blocks the private
ephemeral import; only a live managed Ollama recorded by the SAGE home is refused.
Raw details:
[`mac-offline-pack-full-555591a4.json`](../desktop/cerebrum-v12/mac-offline-pack-full-555591a4.json).
This remains unsigned preview-shell evidence: the complete pack is still not
bundled in the notarized installed app, that run predates LaunchServices-attributed
WebKit XPC sampling, and signed-installed, native Intel and human setup acceptance
remain required for v12/09 with WebKit kernel confinement still open.

**Complete offline-pack managed-runtime rehearsal (December 16, 2026).** The
macOS offline harness now accepts `SAGE_OFFLINE_PACK_DIR` and exercises the real
pack end to end through an isolated unsigned `11.26.3` bridge shell with a
daemon rebuilt from `a953b89e`. In that run the shell auto-provisioned all four
pinned artifacts from `<SAGE_HOME>/offline-pack`; a fresh hash-mode node then
started managed Ollama through the dashboard setup endpoint, switched Smart
memory through the coordinated in-process restart, re-embedded the existing
task into the `ollama` vector space, started the staged managed reranker through
its setup endpoint, and passed hybrid recall plus reranker ablation. The same
hybrid order, five embedded memories, task, onboarding, and managed reranker
preference all survived a forced bundled-daemon recovery. Continuous sampling
recorded 1,182 sockets across the shell, daemon, managed Ollama, and
`llama-server`; every observation was loopback and none used the host's
pre-existing default Ollama `11434` or reranker `8082` listeners. External TCP
and DNS resolver sockets remained kernel-denied with `EPERM`. The explicit
`llama-server` mode also passed as a 771-observation regression.

This run also fixed a source-level isolation defect: managed Ollama and
reranker managers previously ignored explicit loopback base URLs and always
returned to ports `11434` and `8082`. They now bind/adopt the configured
loopback port, and Smart-memory selection persists the managed manager's exact
URL. Raw details:
[`mac-offline-pack-e2e-a953b89e.json`](../desktop/cerebrum-v12/mac-offline-pack-e2e-a953b89e.json).
This closes the previously missing automatic pack-to-semantic-runtime rehearsal,
but it is still unsigned preview-shell evidence: neither runtime nor the real
pack is bundled in a signed installed app, the rendered WebKit surface and
human keyboard/VoiceOver setup were not exercised, native Intel hardware remains
unqualified, and that run predates LaunchServices-attributed WebKit XPC
sampling. Those gates, including WebKit kernel confinement, still block v12/09
sign-off.

**Offline-pack installed-artifact recovery (December 16, 2026).** A second
isolated rehearsal closed an offline-recovery defect: the source-only install
marker previously let both the shell and daemon skip repair after managed
outputs were deleted or truncated. Both sides now verify the installed runtime
paths, Ollama model blob and manifest, and pinned model sizes before treating
the marker as complete; a mismatch runs the idempotent local-pack installer,
and the runtime installers replace an installed-but-unusable binary when repair
runs. On the M5 Max / macOS 27.2.1 arm64 host, the harness stopped both managed
sidecars, removed `ollama/ollama`, removed the 274,290,656-byte Ollama blob,
truncated `llama-server` to 1 byte, truncated the 635,676,416-byte reranker
model to 1 byte, and killed the daemon. The replacement daemon logged all four
offline-pack stages before becoming ready, restored every file to its exact
prior SHA-256, restarted managed Ollama and the reranker on isolated loopback
ports, and retained five embedded memories plus the same hybrid recall order.
Continuous sampling recorded 1,042 sockets across the shell, daemon, Ollama,
and `llama-server`, all loopback and none on the host's pre-existing `11434`
or `8082` listeners; external TCP and the DNS resolver socket remained
kernel-denied with `EPERM`. Raw details:
[`mac-offline-pack-repair-bf036268.json`](../desktop/cerebrum-v12/mac-offline-pack-repair-bf036268.json).
This remains unsigned preview-shell recovery evidence and does not replace the
signed installed candidate, native Intel, rendered UI, or human acceptance
gates.

**Independent runtime repair (December 26, 2026).** The combined fault above
can conceal an unusable executable because the missing model forces repair
on its own. With the Apple Silicon pack, truncate only Ollama to one byte,
restart the supervised daemon, then repeat with only `llama-server` damaged.
On each restart verify both executable permissions and all four installed
hashes. The third restart covers the original combined failure. A qualification
receipt must include both `isolated_runtime_repairs` entries in addition to
the combined repair. Recheck unpacked sizes in the Go installers and Rust
shell when updating either pinned Mac runtime archive.

**Distributable offline model pack (December 16, 2026).**
`scripts/package-macos-offline-pack.sh` turns the four pinned host files into a
transferable archive without downloading model artifacts. It rejects missing or
extra source files, verifies them by running the built daemon's production
`models provision-offline` path with network sinkholes, and writes one
versioned top-level folder containing the four files, `MANIFEST.json`, and
inner `SHA256SUMS`. The builder emits a `.tar.gz` plus an outer `.sha256`, avoids
AppleDouble metadata, and is covered by positive and negative contract tests in
the native-shell quality gate and macOS CI.

On the M5 Max / macOS 27.2.1 arm64 host, the real pinned inputs produced
`SAGE-Offline-Model-Pack-v12.0.0-rc.1-macOS-arm64.tar.gz` (991,537,481 bytes,
SHA-256 `0d218bd1…`). Extracting it and checking `SHA256SUMS` verified every
contained file. A current-commit `70965293` production-layout shell then
completed the full offline smoke from that extracted archive: all four
artifacts auto-provisioned, semantic embedding and reranker ablation passed,
the four-output artifact-loss repair restored exact hashes, and supervised
recovery preserved five embedded memories and the same hybrid order. Continuous
sampling recorded 1,049 sockets, all loopback and none on the host's default
`11434`/`8082` ports; external TCP and DNS resolver sockets remained kernel-denied
with `EPERM`. Raw details:
[`mac-offline-pack-distribution-70965293.json`](../desktop/cerebrum-v12/mac-offline-pack-distribution-70965293.json).
This makes the complete pack a verified distributable artifact, but it is not
yet bundled or published with the signed notarized app, the x86_64/native Intel
pack was not built here, and human menu-picker plus WKWebView XPC containment
gates remain open for v12/09.

**Translated x86_64 offline-pack rehearsal (December 16, 2026).** A current
x86_64 shell, update helper and daemon cross-built from `382e7fb2` (expected
version `11.26.3`) ran the complete offline-pack smoke under Rosetta on the
M5 Max / macOS 27.2.1 arm64 host. Translated x86_64 SAGE deliberately launches
the native arm64 `llama-server` sidecar and Ollama's macOS runtime is universal,
so the rehearsal used the extracted `12.0.0-rc.1` arm64 pack archive. The
unsigned production-layout pair auto-provisioned all four artifacts, migrated
the existing task to Ollama embeddings, passed hybrid recall and reranker
ablation, repaired missing/truncated runtimes and weights, and recovered after a
forced daemon kill with the same five embedded memories and recall order.
Continuous sampling observed 1,370 sockets across the x86_64 daemon and native
managed sidecars, all loopback and none on default `11434`/`8082`. Raw details:
[`mac-offline-pack-rosetta-x86_64-382e7fb2.json`](../desktop/cerebrum-v12/mac-offline-pack-rosetta-x86_64-382e7fb2.json).
This extends offline compatibility under Rosetta; it does not build the native
Intel `llama-b9870-bin-macos-x64.tar.gz` pack, qualify native Intel hardware,
or replace the signed installed and human gates.

**Native x86_64 offline pack archive (December 16, 2026).** The pack builder now
accepts `SAGE_OFFLINE_PACK_ARCH=x86_64` for cross-packaging from Apple Silicon.
Native host builds still run the production provisioning path; cross-arch mode
verifies every pinned file size and SHA-256 before writing the archive and
records native execution as an Intel hardware gate. The official
`llama-b9870-bin-macos-x64.tar.gz` release asset matched its pinned
11,452,018-byte size and SHA-256 `8f12b275…`. The resulting
`SAGE-Offline-Model-Pack-v12.0.0-rc.1-macOS-x86_64.tar.gz` is 991,849,244 bytes
with SHA-256 `3c2d2a21…`; its outer checksum, extracted inner checksums, manifest
and exact four-artifact listing all verified. Its extracted x86_64
`llama-server` ran its version probe under Rosetta and reported `9870
(2d973636e)`, built by AppleClang 17 for Darwin x86_64. Raw details:
[`mac-offline-pack-x86_64-c01b53b9.json`](../desktop/cerebrum-v12/mac-offline-pack-x86_64-c01b53b9.json).
This supplies the native-Intel pack artifact, but native x86_64 SAGE
provisioning/semantic recall on Intel hardware, the signed installed app,
human picker/VoiceOver, and WKWebView containment remain open for v12/09.

**Shared offline-pack distribution verification (December 16, 2026).** The
packaging builder and a standalone transfer verifier now share
`scripts/macos-offline-pack-pins.json`, which records the exact filename, byte
size, and SHA-256 of all four artifacts for both `arm64` and `x86_64`. A Node
contract test compares those pins with the authoritative Ollama, llama.cpp,
embedding-model, and reranker constants in the Go provisioning path. The builder
validates the complete two-architecture pins document before packaging, so an
incomplete override cannot silently skip an artifact during cross-arch
generation.

`scripts/verify-macos-offline-pack.sh` verifies a transferred archive without
extracting or executing it. It first checks the adjacent outer `.sha256`, then
streams the tar archive and rejects unsafe paths, AppleDouble metadata, symlinks,
hard links, duplicate or nested entries, missing or unexpected files, and
oversized metadata. It validates the inner `SHA256SUMS`, manifest
schema/version/architecture/file list, and every artifact against the shared
pins. Negative contract tests cover each refusal path and run in both the
macOS compile matrix and the Linux gate-definition job.

Both real archives were re-verified through the new path on the M5 Max /
macOS 27.2.1 host:

- `SAGE-Offline-Model-Pack-v12.0.0-rc.1-macOS-arm64.tar.gz` (991,537,481 bytes,
  SHA-256 `0d218bd1…`) and
- `SAGE-Offline-Model-Pack-v12.0.0-rc.1-macOS-x86_64.tar.gz` (991,849,244 bytes,
  SHA-256 `3c2d2a21…`)

Each passed its outer sidecar, six-member structure, inner checksums, manifest,
and four pinned artifact checks. Raw details:
[`mac-offline-pack-verification-7af92ff4.json`](../desktop/cerebrum-v12/mac-offline-pack-verification-7af92ff4.json).
This proves distribution integrity, not native Intel execution, a signed
installed candidate, human picker/VoiceOver use, or WebKit kernel containment;
those v12/09 gates remain open.

**Recording an offline qualification bundle (December 16, 2026).**
`scripts/record-native-shell-macos-offline-qualification.py` accepts the exact
signed candidate's `production-evidence.json` and the diagnostics directory
emitted by `native-shell-macos-offline-smoke.sh`, verifies that preflight
version, architecture, shell and daemon hashes match that signed receipt, copies
only the ten declared evidence files, writes `qualification.json`, and re-runs
`verify-native-shell-macos-offline.py` before atomically publishing the output
directory. Missing or symlinked files, unsigned or mismatched candidates, and
failed containment checks leave no qualification output. Its five contract
tests cover a passing bundle and each refusal path. The recorder packages
evidence; it does not qualify a candidate without a genuine exact-candidate
offline run and does not close the WebKit XPC kernel-confinement gate.

**LaunchServices-attributed WebKit XPC socket sampling (December 16, 2026).**
The offline harness previously excluded WKWebView's out-of-process networking
from its socket observer. It now maps the staged app's `CFBundleName` to the
exact LaunchServices entries `<name> Networking`, `<name> Graphics and Media`,
and `<name> Web Content`, excludes any same-name WebKit processes that existed
before launch, records the attributed PIDs in `webkit-processes.txt`, and
includes them in the same continuous 200 ms `lsof` sampling loop as the shell,
daemon and managed models. A run fails if no attributed
`com.apple.WebKit.Networking` process is observed.

All three isolated unsigned 11.26.3 smoke runs passed with the kernel egress
block active and all observed sockets loopback:

- arm64 app from daemon commit `a953b89e`: 166 socket observations and three
  attributed WebKit XPC processes; zero disallowed sockets.
- x86_64 app under Rosetta from daemon commit `382e7fb2`: 177 socket
  observations and three attributed WebKit XPC processes; zero disallowed
  sockets.
- arm64 app from daemon commit `70965293` with the complete extracted offline
  pack: 977 socket observations across the shell, daemon, managed Ollama and
  `llama-server`, plus three attributed WebKit XPC processes; zero disallowed
  sockets and no use of the host's default `11434`/`8082` ports.

No WebKit socket was open at a 200 ms sample instant in those idle-after-start
runs. A simultaneous read-only probe during the existing passing
`TestExplorerMacWebKit` regression confirmed that `lsof` sees WebKit
Networking's live loopback TCP connections (`127.0.0.1:<ephemeral> ->
127.0.0.1:54945`), so the sampler is not blind to that process class. Raw
details:
[`mac-offline-webkit-sampling-630aff24.json`](../desktop/cerebrum-v12/mac-offline-webkit-sampling-630aff24.json).
This closes the harness visibility gap, not the full v12/09 gate: WebKit XPC
traffic is observed periodically rather than kernel-confined, the exact signed
installed arm64 candidate on macOS 26+ still requires a pass, and the
human menu-picker/VoiceOver checks remain open.

**WKWebView loopback-proxy confinement on macOS 14+ (December 16, 2026).**
The native shell now constructs its main WKWebView with a failover-disabled
HTTP CONNECT proxy at `127.0.0.1:9` in
`WKWebsiteDataStore.proxyConfigurations`, then reads the property back and
verifies the retained proxy still disallows failover before creating the
window. The offline harness records `webkit_proxy_confinement: true`, fails if
the shell does not report the policy active on macOS 14+, and the qualifier
requires that flag on those hosts.

The unsigned production-layout arm64 rehearsal at `213a3643` on macOS 27.2.1
(26B131) completed onboarding, hash embedding, task commit and supervised
daemon restart with 146 loopback-only socket observations, three attributed
WebKit XPC processes and zero WebKit socket observations. Shell SHA-256
`14703044b29e2f68a4607b5f636b5dc2d3c9469cd4eb68b21a01cbcfd85f52d7`;
daemon SHA-256
`6d6641e910f23f0584fee1535bf4eeacfee2ad5db44403f64394f372c0cff3b6`.
Raw evidence:
[`mac-offline-webkit-confinement-213a3643.json`](../desktop/cerebrum-v12/mac-offline-webkit-confinement-213a3643.json).
This is unsigned hash-mode rehearsal evidence, not the signed installed
candidate, native Intel, model-backed offline pack or human acceptance.

**WKWebView content-rule confinement on all supported macOS (December 16,
2026).** The native shell now installs a `WKContentRuleList` before creating
its main window on every supported macOS version (12 and later), in addition
to the macOS 14+ proxy. Ordered block rules deny HTTP(S) and WS(S) resource
types, then narrow allow rules preserve `127.0.0.1`, `localhost`, `[::1]` and
Tauri's local HTTP-compatible origin. The list compiles on the main thread
during window configuration and startup fails closed if compilation fails.
The verifier now requires `webkit_content_rule_confinement: true` on every
offline qualification host and retains the proxy requirement on macOS 14+.

A standalone unsigned WKWebView probe on macOS 27.2.1 (26B131) compiled the
same rule list with `WKContentRuleListStore`. Against a temporary loopback
server, the allowed image and WebSocket requests reached the server while
matching requests to a non-whitelisted loopback alias were stopped before the
server received a request. This is engine-policy evidence only: it does not
replace a signed installed candidate or human acceptance. macOS 12/13 hardware
and native Intel execution are outside v12 support. The content rule
is WebKit engine enforcement, not a kernel policy for WebKit's separate XPC
processes, so 200 ms socket sampling and the kernel sandbox for the shell,
daemon and managed models remain independent checks. Raw details:
[`mac-webkit-content-rule-4c8d676a.json`](../desktop/cerebrum-v12/mac-webkit-content-rule-4c8d676a.json).

**Named-agent local setup without a terminal (December 16, 2026).** The
**Register a named agent → Local project** step now accepts an absolute Claude Code
project folder and calls the same-origin `/v1/dashboard/connect/claude-code` writer
with the one-time claim token. SAGE claims the pre-created identity and writes
`.mcp.json`, hooks and `CLAUDE.md` in place, then reports the exact files and
status without displaying a terminal command or token. A Playwright regression
covers the disabled button, local-project selection, request body, configured
receipt and absence of terminal instructions; the seven related registration
fixtures and all 476 JavaScript/static tests pass. This closes the legacy wizard's
terminal-only path in the browser and embedded UI; the native installed candidate
and spoken VoiceOver/keyboard acceptance remain required for v12/08 sign-off.

**Network join and named-agent setup without a terminal (December 16, 2026).**
Federation now exposes **Join a SAGE network** on both the standalone page and
the Explorer setup modal. For a running node, the modal opens the existing
authenticated `/v1/dashboard/network/join/guest/start` ceremony, shows the
six-digit comparison code, and can be cancelled with Escape without nesting
dialogs. The host's **Connect agent → Add a SAGE node** screen now routes the
other person to **Federation → Join a SAGE network** instead of
`sage-gui pair`. The guest dialog also moves focus to its announced pairing-code
status when the submit button disappears and restores focus to the opener on
close. The named-agent wizard no longer offers the legacy short-code “Pair on
your network” path: that `SAG-…` code belongs to a compatibility redemption API,
while the displayed `sage-gui pair` command accepts only the newer long
node-join token. Named-agent registration now offers local project setup or a
downloadable bundle and points multi-computer setup to the working host/join
screens.

`npm test` passes 477 JavaScript/static checks, including static ownership of
the new entry points and removal of the broken terminal instruction. The
Federation/Pairing Playwright subset passes 9/9, including two new regressions
for the Explorer modal and standalone page: the first verifies the authenticated
join request, SAS announcement/focus, Escape cancellation, and opener focus
return; the second verifies the standalone page path. The related join and
named-agent registration subset passes 6/6. These are Chromium fixture tests,
not a real two-computer LAN join or installed signed-app keyboard/VoiceOver
acceptance, so v12/08 sign-off remains open. The user guide now describes the
in-app host/join path and headless full-token CLI separately.

**Signer-fence recovery without a terminal (December 16, 2026).** CEREBRUM's
System Status no longer leaves a held signing key to `sage-gui fence list`.
Every operator-visible fence row now has **Check chain & lift**, which calls the
proof-read `/v1/dashboard/signer-fence/lift` route and reports an unproven
`409` without dismissing the row. Waiting-on-proof rows also have **Resolve
without proof…**, which opens an accessible dialog showing the exact signer
public key, transaction and nonce, requires a recorded reason and an explicit
payload-loss acknowledgement, and requires the separate peer-redelivery
acknowledgement when peers are connected. If the node reports peers in a `409`
evidence response after the dialog opened, the dialog adds that second
acknowledgement before the request can be retried. Reconciling rows keep only
the safe proof check; the node still rechecks every chain, mempool, nonce and
peer precondition before changing the fence.

The recovery work also moved `useModalDialog` to `useLayoutEffect` so its
opener and focus trap are captured synchronously rather than deferred after a
fast keyboard or scripted input; Escape now returns focus to the invoking
control. Wizard overlays now honor `prefers-reduced-motion`.

`npm test` passes 482/482 JavaScript/static checks. The new Playwright fixture
`e2e/signer-fence-recovery.spec.js` passes 6/6: held-row actions, `409` proof
reporting, required acknowledgements, Escape focus return, successful
resolution refresh, server-observed peer acknowledgement, and dark/light axe
scans with zero critical or serious violations. The existing 14-test
`e2e/dashboard-startup.spec.js` keyboard/focus suite also passes. The existing
`go test ./web -run SignerFence` and `go test ./api/rest -run SignerFence`
handler suites also pass. These are Chromium fixtures and isolated node-side
handler tests, not a real fenced node in the signed installed app, spoken
VoiceOver, or user acceptance; v12/08 and v12/11 remain open.

**Native full backup from the macOS menu (December 16, 2026).** The SAGE app menu
now offers **Save Full Backup…**. `NSSavePanel` chooses a new archive destination,
and the shell refuses to replace an existing file. The supervisor sends SIGTERM
only to a daemon it launched or adopted, waits for that owned child to exit, runs
the bundled daemon's `backup --full --out <path>` command while the instance lock
is free, then relaunches the daemon and reports success or failure in a native
alert. An externally owned node is never signaled; the menu refuses with an
explanation. The Settings maintenance copy now directs managed macOS users to the
menu and keeps the CLI procedure only for headless or externally managed nodes.
Rust tests cover external-service refusal, owned-child stop and wait, and
stop→backup→relaunch ordering. The installed signed-app menu interaction and human
keyboard/VoiceOver acceptance remain part of v12/06 and v12/08. Raw details:
[`mac-native-full-backup-6187395d.json`](../desktop/cerebrum-v12/mac-native-full-backup-6187395d.json).

**Full backup during startup or restart (December 27, 2026).** The daemon
registers for graceful shutdown before publishing Ready. After the file picker
closes, the Mac shell rechecks the live control socket, process ID, generation
and state before asking its child to stop. An unknown or changing owner cannot
be stopped for backup. After 30 seconds, a pending stop cancels the archive,
without force-killing the daemon. The shell waits for the original child to
exit before relaunching once. A new generation cancels that pending relaunch.
Check the alert and retry after the dashboard reconnects. Verify this on the
installed signed app before release.

## Supported matrix

| Platform | Build/install floor | Required package evidence |
|---|---|---|
| macOS | Apple Silicon `arm64` only; macOS 26.0 or later on hardware eligible for macOS 28. Intel and older macOS remain on v11 | signed `.app`, notarized/stapled arm64 DMG, clean install, Gatekeeper launch, rollback |
| Windows | Windows 11 x64 and arm64 where distributed | signed NSIS installer, clean install/uninstall, SmartScreen/signature check, rollback |
| Linux | **not distributed in v11.11** | none — build and installed-runtime smoke run in CI for regression coverage only, and are never release evidence |

The exact OS image identifiers, WebView versions, CPU/RAM, and artifact hashes
must appear in the release evidence. “Builds on a developer machine” is not a
platform pass.

## Automated hard gates

- exact Cargo lockfile; `cargo fmt --check`, `cargo test`, Clippy with warnings
  denied, dependency audit, license/SBOM generation;
- release shell and existing `sage-gui` build on every matrix target;
- package, install, launch, re-launch/focus, deep link, close/reopen, uninstall;
- SSCP malformed/oversized frame, wrong peer, stale socket/pipe, malicious port
  occupant, protocol skew, daemon crash/restart, and generation-change tests;
- navigation denial for `file:`, `data:`, `javascript:`, non-pinned loopback,
  remote HTTP, redirects, popups, and page-initiated native calls;
- offline startup with outbound DNS/HTTP blocked and zero external requests;
- browser fallback and daemon-only operation after native-shell removal;
- package signature, notarization, update, failed-update rollback, previous
  version recovery, and preservation of `~/.sage` on uninstall.

## Performance budgets

These budgets are set in v11.11, instrumented/hardened through v11.14, and
become release-blocking for the first distributed native shell in v12. That split is the
roadmap's, not a relaxation: v11.11 "set budgets ... and establish [the]
architecture now even though v11.14 performs the full hardening pass", and
v11.14 "hold[s] the v11.11 performance budgets for the embedded experience on
large memory stores and the 3D connectome view". Nothing below is being
weakened; the column records the release at which each becomes release-blocking.

Report p50/p95 and raw samples on named baseline hardware. Separate shell cost
from daemon boot, model boot, consensus, and queries.

| Measure | Budget | Blocking from | Measurable today? |
|---|---:|---|---|
| Incremental shell RSS, daemon excluded | <= 200 MiB p95 | **v11.11** | yes — process RSS |
| Settled shell idle CPU | <= 1% p95 | first distribution (v12) | yes — sampled over the settle window |
| Warm re-open to focused existing window | <= 500 ms p95 | first distribution (v12) | **blocked** — background passed at 61 ms p95; minimized native AppKit floor is 537–554 ms p95 across all animation modes; product disposition and signed-candidate recheck outstanding |
| Cold launch to bundled recovery paint | <= 1,000 ms p95 | first distribution (v12) | partly — [staged recovery](../desktop/cerebrum-v12/atlas-profile.md#recovery-after-a-daemon-loss) checks visible controls across animation callbacks; installed paint outstanding |
| Ready daemon to interactive CEREBRUM | <= 2,000 ms p95 | first distribution (v12) | partly — setup and 250-task relaunch with instrumented UI; embedded release assets outstanding |
| Daemon loss to visible recovery action | <= 2,000 ms | first distribution (v12) | partly — staged Mac interruption and [current-checkout sixteen-scenario recovery recheck](../desktop/cerebrum-v12/atlas-profile.md#recovery-after-a-daemon-loss) covering focused help, route restoration, stale control takeover, interrupted startup, locked/draining/incompatible guidance, real encrypted-vault unlock focus, ENOSPC failure, version-skew browser fallback and a fixed 10-second delayed-dashboard action; installed timing outstanding |
| Shell/navigation input response | <= 100 ms p95 | first distribution (v12) | partly — staged setup, Explorer and domain filter DOM response; native input and presentation outstanding |
| Native overhead over same browser action | <= 25 ms p95 | first distribution (v12) | partly — [matched domain navigation](../desktop/cerebrum-v12/atlas-profile.md#matched-domain-navigation) in staged WebKit and visible Chromium; installed input and presentation outstanding |
| MRI frame pacing | >= 55 FPS median; no recurring >100 ms stalls | first distribution (v12) | partly — [window-compositor delivery](../desktop/cerebrum-v12/atlas-profile.md#presented-frame-pacing) passed three 500-record runs at ~60 FPS median with zero >100 ms gaps; signed candidate, real input and system Reduce Motion outstanding |

**RSS blocks from v11.11 because it is the premise of the framework decision,
not because it is convenient.** `desktop-shell-decision.md` rejected Electron at
358,720 KiB against this exact 200 MiB ceiling and selected Tauri at 142,544 KiB;
the promoted foundation measured 128,448 KiB. If the shipped shell drifts past
200 MiB, SAGE has taken on Rust and a per-platform WebView matrix — and given up
Electron's stronger tooling and accessibility — for a benefit it no longer has.
That makes RSS the one performance number with a decision riding on it today.

**Signed-only embedded idle recheck (December 16, 2026).** The disposable
Developer ID-signed-only arm64 `12.0.0-rc.1` candidate from `96a79e6d`
measured embedded Home and `sage://explore` with the exact shell executable
only. Both 30-second sustained windows recorded 0.00% p95 shell CPU and
105,568 KiB p95 RSS across 96 samples, with one shell process; both 12-second
`after_ready` windows still included a 3.0–4.2% p95 WebKit startup burst.
Daemon RSS and unattributed WebKit XPC processes remain excluded. See
[`atlas-profile.md`](../desktop/cerebrum-v12/atlas-profile.md#signed-only-embedded-ui-idle-check-december-16-2026)
and the [raw performance evidence](../desktop/cerebrum-v12/mac-performance-v12.0.0-rc.1-96a79e6d.json).
This supports the RSS and settled-idle rows but does not close the full
nine-budget performance gate, installed notarized measurements, or
representative-store evidence.

**Nine-budget qualification evaluator (December 16, 2026).**
`scripts/evaluate-native-shell-macos-performance.py` evaluates a qualification
directory containing at least three complete runs against all nine v12
performance budgets. Each run binds raw process samples, the matching sustained
report, 20-sample background and minimized focus measurements, installed
startup and daemon-loss observations, the populated profile's
`readyToMapUpperMs`, six matched WKWebView/Chromium navigation runs, and raw
presented-frame offsets. The evaluator recomputes RSS/CPU/FPS percentiles,
paired native overhead, cold recovery paint and daemon-loss recovery time from
the raw data and hashes every input file into its verification receipt.
Each run needs its own files, including both recovery measurements. The gate
compares raw values before rounding for display. A reported 55.00 FPS cannot
pass if the raw frame offsets show 54.996 FPS.

The qualification manifest must declare the exact version, native host
architecture, named baseline machine, GPU/os metadata and shell/daemon SHA-256
bindings. When a previous release baseline is supplied, every measure is
compared against it; a regression over 10% fails closed unless the manifest
carries an explicit disposition for that exact metric. With no prior published
native baseline, the manifest must record that reason honestly and the absolute
budgets apply. A measured breach still writes the receipt, with the failed
metric and observed value, before exiting non-zero.

`web/testdata/atlas-native.mjs --presented` now also retains each interaction's
raw `frameOffsetsMs` array so the FPS and >100 ms gap results are independently
recomputable. The Python contract suite drives a passing three-run fixture, a
failure for each budget, missing/symlinked/traversal evidence, version/arch/
baseline mismatches, tampered summaries, and baseline-regression disposition
handling. The protected promotion workflow now requires this evaluator to pass
before it will record a receipt. This enforces the nine budgets without turning
the current rehearsals into a pass: a complete raw bundle for the exact signed
candidate is still missing, and minimized warm focus remains above its 500 ms
budget pending product disposition. The existing
`atlas-native.mjs` navigation probe drives scripted DOM actions; the evaluator
records that limit and does not treat its timings as proof of physical native
input or display presentation.

**Performance qualification recorder (December 16, 2026).**
`scripts/record-native-shell-macos-performance-qualification.py` accepts the
exact signed candidate's `production-evidence.json`, a runs directory with at
least three regular run directories, and a metadata JSON declaring the named
host, GPU/display, workload, baseline and optional regression dispositions.
Each run directory must contain exactly the seven raw evidence files the
evaluator consumes. Supply the 30-second `sustained-samples.txt` alongside
`sustained.json`. The recorder stores that sample under `process-samples.txt`
in the output bundle. The sampler's own `process-samples.txt` covers only
the first 12 seconds. The recorder rejects missing, shared or symlinked
inputs, binds the candidate DMG, shell and daemon hashes, copies only those files, writes
`qualification.json`, and publishes the output directory atomically only when
the evaluator reports `passed` for all nine budgets and all required regression
dispositions. Contract tests cover the passing bundle, invalid candidate
metadata, fewer than three runs, host-architecture mismatch, missing/symlinked
evidence, a warm-focus budget breach that preserves no partial output, and
existing-output refusal. Packaging a pass does not close the open minimized
warm-focus product disposition or turn scripted input into physical-native
input evidence.

**Map startup evidence.** For each run save the final JSON line of the
[populated profile](../desktop/cerebrum-v12/atlas-profile.md#installed-profiling-build-with-250-committed-tasks)
as `startup.json`. Use the exact candidate daemon in the dedicated profiling
bundle. The report binds its hash, SSCP version and fresh generation to
the 250 committed rows, ready observation window and map, ownership and
Back timings. The two-task demo, repeated generations and older summaries
cannot qualify. This workload is independent of the synthetic frame scene.
It exercises an instrumented UI, not installed-shell launch or physical input.

### Warm window focus

On an unlocked Mac with Accessibility already enabled for the runner, use
a disposable DMG with a unique application identifier and URL scheme:

```sh
SAGE_CHECK_WARM_FOCUS=1 bash scripts/native-shell-macos-runtime-smoke.sh "$bundle_root" "$version"
```

The helper brings its own test window to the front. In one case the installed
window stays open behind it; in the other it is minimized. The helper waits
600 ms and verifies the starting state before each launch. Each pair runs
both cases, alternating which goes first across 20 pairs.

Timing starts immediately before launching the installed
executable again. It ends when the original process is frontmost and its
focused window is the same, no longer minimized, Accessibility element.
The runner requires a successful second-process exit. It waits about 10 ms
between polls. Accessibility calls can block, so exit times indicate when
the runner observed exit, not precisely when the process terminated.

After both batches the helper restores the minimized window 20 times
directly via Accessibility, without launching another process. This control
times the restore request through the first non-minimized reading. It
excludes subsequent activation and does not count toward the budget.
The runtime harness writes `warm-focus.json` with raw observations and
nearest-rank focus p50/p95 for each relaunch case. It binds the DMG, shell
and daemon hashes and the first installed daemon generation. The evaluator
requires an exit observation for every launch, a restoration time no later
than focus for each minimized trial, and the direct control. The exit can
be observed after focus. Neither diagnostic is subtracted. Either p95 above 500 ms
fails the run. With installed recovery enabled, a complete report whose raw
timings confirm the budget miss lets the harness collect recovery diagnostics
before it exits 42 without a passing `runtime-result.json`. Without recovery,
the harness stops before uninstall. Probe errors, invalid reports and write
failures always stop the run immediately.
This measures direct executable relaunch, not Dock clicks, first paint or a
user input response.

For qualification, use the harness report with top-level `schema`
`dev.sage.native-shell.macos-warm-focus/v1`. Its `version`, `shell_sha256`
and `daemon_sha256` must match the signed candidate. The harness uses the
first installed daemon's verified SSCP `instance_generation` as `run_id`.
Each run needs a fresh installation session. Reusing an ID or both raw
focus sample sequences under a different name fails verification. Older
reports and standalone Swift output lack this binding and are diagnostic only.

**Installed recovery.** Use an isolated, unlocked Apple Silicon Mac with
existing Accessibility access, no other running SAGE shell, and the exact
candidate DMG and staged app. A build with a different app identifier is
diagnostic only. Use the same baseline name as the sustained sampler and
`qualification.baseline.name`. Run each of the three or more complete
lifecycle sessions separately:

```sh
SAGE_CHECK_WARM_FOCUS=1 SAGE_CHECK_INSTALLED_RECOVERY=1 \
  SAGE_PERFORMANCE_BASELINE="$baseline" \
  scripts/acceptance-endpoint-guard.sh scripts/native-shell-macos-runtime-smoke.sh "$bundle_root" "$version"
```

The observer starts the clock just before releasing the first installed
launch on a fresh private profile. This includes the handoff and process
spawn. The harness checks that the observed shell owns the serving daemon
and binds the measurement to its first-install generation before warm focus.
This measures the first launch of that copy, not a guarantee of empty OS caches.

After reinstall, a separate probe starts the installed copy on another fresh
profile. It waits for the dashboard, verifies the bundled child against the
control socket, interrupts that child once, and checks the new daemon and
returning dashboard. Keep `recovery.json` and `warm-focus.json` from the same
diagnostics directory. The installed recovery v2 report adds `first_launch`
(generation, launch and Starting times in monotonic nanoseconds) to the
candidate, host, baseline and post-reinstall evidence. Recollect v1 reports;
they lack this observation. Each first launch and the post-reinstall p95
must independently reach Starting in ≤1,000 ms. Interruption to Retrying
must take ≤2,000 ms in every sample. A measured miss preserves the raw
report but exits 42 without a passing `runtime-result.json`. The performance
receipt lists first launches in `details.first_launch_ms` in run order and
post-reinstall times separately in `details.recovery_starting_ms`.

The observer requires a focused recovery heading and a usable help control
across a display refresh. This bounds accessibility readiness; it cannot
identify the first frame the compositor presented. A skipped state or lost
observation leaves the run incomplete. Preserve failed runs. Do not substitute
the instrumented CI outage profile for an installed run.

**December 13, 2026 · failed rehearsal.** On the M5 Max running macOS
27.2.1, the unsigned arm64 12.0.0 rehearsal from `ff4f0e34` restored the
original window in all [40 observations](../desktop/cerebrum-v12/mac-focus-ff4f0e34.json).
Focus p50/p95 was 704/716 ms in the first batch. The second batch added
exit and restoration observations. Exit was 48/62 ms, restoration 580/593 ms
and focus 581/593 ms. Both batches exceeded the target. Investigate the
restore interval separately from foregrounding a background window.
These timings include Accessibility calls and do not isolate the cause.

**Paired follow-up on the same rehearsal.** All three
[batches](../desktop/cerebrum-v12/mac-focus-paired-ff4f0e34.json) returned
focus to the original window every time. Values are p50 / p95 in ms.

| Batch | Background | Minimized | Direct restore only |
| --- | ---: | ---: | ---: |
| 1 | 48 / 61 | 586 / 618 | not measured |
| 2 | 48 / 63 | 583 / 597 | 533 / 541 |
| 3 (after AppKit comparison) | 45 / 58 | 583 / 606 | 532 / 536 |

Even the fastest direct restore took 526 ms. Optimizing process launch alone
is unlikely to bring this configuration under budget. The control still
includes the app's own handling of window events and Accessibility overhead.
The minimized case remains a release failure.

**Plain AppKit control.** On the same unlocked test Mac, run:

```sh
SAGE_COMPARE_RESTORE=1 bash scripts/native-shell-macos-runtime-smoke.sh "$bundle_root" "$version"
```

The helper starts a second process with an empty AppKit window and checks
its frame size against the installed window. It uses the same Accessibility
calls to minimize and restore each window, alternating the order across 20
pairs. Each trial starts with the target focused, minimizes it, brings the
test panel forward and verifies the initial state. Timing covers the restore
request through the first non-minimized reading. The helper confirms focus
on the original window again outside the measured interval.

`restore-control.json` records the frame size in points and both timing arrays
in pair order. This diagnostic does not launch a second shell and cannot
qualify warm focus. Set `SAGE_CHECK_WARM_FOCUS=1` as well to run the
release check after the comparison.

On the same M5 Max, the [20 pairs](../desktop/cerebrum-v12/mac-restore-control-ff4f0e34.json)
at 1180 × 800 points measured 533/537 ms p50/p95 for the unsigned SAGE
rehearsal and 531/542 ms for AppKit. The median paired difference (SAGE
minus AppKit) was +0.3 ms. Every direct restoration exceeded 500 ms in
both apps. This reproduces the delay without WebKit, Tauri or a daemon
in the control process. Both measurements still include Accessibility
and system window handling. Do not subtract the control from the user-facing budget.

In a [second 20-pair run](../desktop/cerebrum-v12/mac-restore-notifications-ff4f0e34.json),
the empty window recorded system uptime in `didDeminiaturizeNotification`.
The helper matched one event to each request through focus confirmation.
AppKit reported restoration at 537/543 ms p50/p95 (minimum 526 ms).
Accessibility observed it 0.14–0.49 ms later, with a median gap of 0.39 ms.
SAGE direct restoration measured 540/548 ms. Late polling does not explain
the control's miss. The notification does not measure display presentation
or the duration of an individual animation. Keep the minimized case open
for release review with the system settings and candidate recorded.

**AppKit animation-mode probe (December 16, 2026).** The standalone
[`native-shell-macos-animation-probe.swift`](../scripts/native-shell-macos-animation-probe.swift)
diagnostic ran from an Accessibility-trusted terminal on macOS 27.2.1
(26B131). It set each disposable plain `NSWindow` to `default`,
`documentWindow`, `utilityWindow`, `alertPanel`, and `none`, then ran eight
minimize/restore trials per mode. P50 / P95 restore times were 548.8 / 552.1,
543.1 / 549.8, 548.3 / 554.8, 548.0 / 550.6, and 547.5 / 553.1 ms. Even
`.none` stayed above 500 ms. `animationBehavior` therefore does not control
this native minimize/restore interval. Avoiding the delay would require
bypassing native minimization or changing system animation settings, neither
of which is accepted here. Raw samples:
[`mac-minimize-animation-modes-9594e217.json`](../desktop/cerebrum-v12/mac-minimize-animation-modes-9594e217.json).
The minimized case remains open for an explicit product decision and
signed-candidate recheck; it is not a pass.

### Startup and idle measurements

The [Mac startup probe](../web/testdata/atlas-startup.mjs) observes the
SSCP status transition and a response to the first setup action in a staged
WebView. It also times navigation to Explorer and opening a focused domain
filter. See [method and samples](../desktop/cerebrum-v12/atlas-profile.md#first-run-interaction).
These are synthetic clicks in a disposable first-run profile. A successful
bootstrap, daemon status or animation callback alone cannot prove interaction.

macOS now measures the two rows that are observable without shell-side
instrumentation. `native-shell-macos-perf-smoke.sh` launches the staged app
against an isolated `SAGE_HOME`, waits for a renderable SSCP state, then samples
every process running the exact shell executable — the daemon is identified
separately and excluded from the budget, but recorded for context. Sampling
starts when the daemon reports ready. WebKit can still be loading then.
`shell_cpu_windows` reports p95 and sample count in consecutive three-second
intervals from the first observation to distinguish startup from ongoing work.
The original 12-second report (`performance.json`) keeps every sample. An
independent sustained follow-up (`sustained.json`) measures continued idle use
with the same `libproc` accounting and RSS ceiling. The raw files are
`process-samples.txt` and `sustained-samples.txt`. Never pool the windows:
later idle time could mask a launch regression. A daemon-only sample fails
either window. The sustained observation starts with a nominal 30-second
window and may extend it up to 45 seconds only until at least 60 timestamped
samples are present; it still requires at least 29 seconds of coverage with no
gap over one second. The same daemon PID and generation must be renderable at
the end. This is a bounded observation window, not a WebKit readiness signal;
it cannot prove that the dashboard is interactive.

The sampler enumerates PIDs in-process with macOS `libproc`
(`proc_listallpids`, `proc_pidpath`, and `proc_pidinfo`). The kernel's fixed
`pbi_comm` name is only a cheap candidate prefilter; every candidate then has
to match the exact absolute executable path, so duplicate shell processes are
counted and same-name binaries elsewhere are excluded. RSS comes from
`pti_resident_size`; CPU is each PID's interval task-time delta, with process
start time in the identity, converted through `mach_timebase_info`. No `pgrep`
or `ps` subprocess is spawned per sample. The 10 Hz loop keeps an absolute
phase and discards missed whole slots instead of resetting its deadline to now
after a host-induced wake delay.
Before starting each timed window, the harness waits for the sampler's first
row so cold Python/libproc startup cannot shrink the measured coverage. macOS
offers no stable event subscription for this process set, so this remains a
bounded 10 Hz poll. The evaluator's strict coverage, sample-count and <=1
second gap assertions are unchanged.

Earlier subprocess samplers failed that strict gate on Intel runs
`49860556599` (full `ps -Ao`, 1.234-second gap) and `49901813408` (targeted
`pgrep`/`ps`, 1.518-second gap during the first ten seconds) while shell RSS
and CPU stayed healthy. Those gaps measured runner scheduling and subprocess
startup, not a shell resource regression.

On the earlier targeted-subprocess native-shell run
[`49875641299`](https://github.com/l33tdawg/sage/actions/runs/49875641299) at
`e4c2c4db`, all five jobs passed. On arm64, the 12-second `after_ready` window
recorded 48 samples over 11.599 seconds (0.407-second maximum gap, 72,320 KiB
shell RSS p95, 4.2% diagnostic CPU p95); the sustained window recorded **123
samples over 30.066 seconds** with a **0.375-second** maximum gap, **72,144 KiB**
shell RSS p95 and **0.5%** diagnostic idle CPU p95. On native Intel,
`after_ready` recorded 45 samples over 12.041 seconds (0.347-second maximum gap,
46,628 KiB shell RSS p95, 9.8% diagnostic CPU p95); the sustained window
recorded **101 samples over 30.137 seconds** with a **0.731-second** maximum
gap, **46,540 KiB** shell RSS p95 and **0.6%** diagnostic idle CPU p95. Every
sample had one shell process. Hosted-runner CPU remains diagnostic-only; the
named baseline Mac still owns the enforced 1% idle budget and the
signed-candidate nine-budget qualification. Raw values:
[`mac-performance-sampler-ci-e4c2c4db.json`](../desktop/cerebrum-v12/mac-performance-sampler-ci-e4c2c4db.json).

**Continuous-sampler floor (December 16, 2026).** On the GitHub
`macos-15-intel` runner after the `09f887e1` cadence fix, the 12-second
`after_ready` window recorded 42 samples, shell RSS p95 45,952 KiB and
startup-burst CPU p95 5.50%. The 30-second sustained window recorded **100
samples**, one shell process, shell RSS p95 **45,828 KiB** and settled idle CPU
p95 **0.60%**. The smoke passed, and all five jobs in
[native-shell run 49753847195](https://github.com/l33tdawg/sage/actions/runs/49753847195)
passed across Intel, arm64, Linux and Windows. This is hosted-runner evidence,
not the named baseline Mac or the signed-candidate nine-budget qualification.

**Arm64-only in-process sampler CI evidence (December 17, 2026).**
Commit `4ba52d99` removed x86_64/Intel from v12 and made macOS 26.0 the
production floor. Native-shell run
[`49929202593`](https://github.com/l33tdawg/sage/actions/runs/49929202593)
now contains four jobs with one native arm64 macOS runner and no Intel runner.
Attempt 1 hit two hosted-runner test flakes—a Linux script test returned
transient `ETXTBSY`, and the arm64 `dock-first` recovery scenario left the
prior draining view after its control socket vanished. A failed-only attempt 2
passed Linux, all sixteen arm64 recovery scenarios, offline, performance, and
the real production-overlay build, completing **4/4 jobs**.

**Fixture-lock and Mach-O floor hardening (December 17, 2026).** The Linux
`ETXTBSY` failure was a test-only fork race: one Rust test thread wrote an
executable fake daemon while a sibling test thread forked and briefly
inherited its write descriptor. Commit `eca87ebb` serializes executable
fixture writes and process launches across the shell test modules; 20 repeated
parallel local runs passed. Commit `6501b498` closes the matching verifier gap
found during signed staging: `verify-native-shell-bundle.sh` now parses each
v12 Mach-O leaf's `LC_BUILD_VERSION` or `LC_VERSION_MIN_MACOSX` load command
and requires the shell, daemon, and helper to declare exactly `26.0`, alongside
`LSMinimumSystemVersion=26.0`; the packager runs that verifier before signing.
Regression tests reject `25.0` and `27.0` on each leaf and reject a pre-26
shell in the packaging contract before signing. The tightened verifier also
accepted the actual signed-only arm64 staging app and DMG from `53318dab`.

Native-shell run
[`49943670479`](https://github.com/l33tdawg/sage/actions/runs/49943670479)
passed **4/4 jobs on attempt 1** at `6501b498`, covering gate-definition,
Ubuntu, Windows, and arm64 macOS with all sixteen recovery scenarios, installed
package lifecycle, offline startup, in-process performance, and the production
overlay build. Raw details:
[`mac-shell-hardening-ci-6501b498.json`](../desktop/cerebrum-v12/mac-shell-hardening-ci-6501b498.json).
This closes the residual CI flake and verifier gap; the signed/notarized
candidate, human VoiceOver/keyboard acceptance, exact macOS 26.0 installation,
and ordered three-host production rollout remain open.

On hosted arm64 macOS 15.8.3, the 12-second `after_ready` window recorded
**87 samples over 12.002 seconds** with a **0.242-second** maximum gap,
**72,432 KiB** shell RSS p95 and **6.6%** diagnostic CPU p95. The sustained
window recorded **187 samples over 29.935 seconds** with a **0.246-second**
maximum gap, **72,320 KiB** shell RSS p95 and **1.0%** diagnostic idle CPU p95.
Every sample contained exactly one shell and one separately recorded daemon.
Re-running the strict evaluator directly on the downloaded raw
`sustained-samples.txt` reproduced `sustained.json` byte-for-byte. The local
dynamic sampler regression also passed three runs with duplicate exact-path
shells counted, a foreign same-name binary excluded, and spinner CPU attributed
at 104–106%. Hosted-runner CPU remains diagnostic-only; this does not replace
the named baseline Mac or signed-candidate nine-budget qualification. Raw
values and artifact hashes:
[`mac-performance-sampler-ci-4ba52d99.json`](../desktop/cerebrum-v12/mac-performance-sampler-ci-4ba52d99.json).

**Incremental shell RSS is enforced from v11.11** in both windows. On the
named Mac used for v12 qualification, run the following three consecutive
times with the same staged bundle and machine label:

```sh
scripts/native-shell-macos-perf-smoke.sh "$bundle_root" "$version" --baseline "$machine_label"
```

The sustained window also fails if shell CPU p95 exceeds 1%. Keep both reports
and both raw sample files for each run. Check `baseline_machine` and
`budgets.idle_cpu_enforced` in `sustained.json`. A run without a baseline
label records CPU for diagnostics only and cannot qualify the release.
The label identifies the machine by operator declaration; record hardware,
workload and build identity separately. A fresh smoke home does not replace
the representative large-store benchmarks.

The threshold logic lives in `native-shell-perf-evaluate.py` so its
FAILING path is testable without a macOS runner: the suite drives it over the
ceiling, exactly at it, with zero samples, and with two shell processes whose
sum breaches it. A harness whose failure path has never executed is not
evidence.

The seven latency and frame budgets still need release evidence. Repeat
the interaction measurements on installed builds with representative data,
native input and a matched browser comparison. Verify window focus, recovery
paint, visible daemon loss handling and frame presentation independently.

For the first distributed native shell in v12, three consecutive benchmark runs
must pass independently. For cold recovery, check the slower of the first
launch and the post-reinstall p95 per run. Check every run's single startup measurement
against the interaction budget. Pooling runs can hide a failed run. A regression of more
than 10% against the last published release fails even when the absolute ceiling
passes, unless the release record accepts the tradeoff with evidence. Hosted CI
runners are acceptable for the RSS row; the latency and frame-pacing rows
require a named baseline machine, because runner variance is wider than those
budgets.

## Accessibility gates

These follow the same split as the performance budgets, and for the same
roadmap reason: v11.11 "establish[es] keyboard navigation, focus visibility,
screen-reader naming, and reduced-motion architecture now even though v11.14
performs the full hardening pass", and v11.14 "meet[s] the accessibility bar v12
treats as a release criterion". **The requirements below become release-blocking
for the first distributed native shell in v12.** v11.11 must establish the architecture that makes them
achievable, and must not ship anything that forecloses them.

The screen-reader matrix cannot be automated on hosted runners and needs a
manual pass on a named machine regardless of release.

In an unlocked macOS GUI session, run `go test ./web -tags=webkit -run '^TestExplorerMacWebKit$' -count=1 -v`.
The native shell workflow runs this check in a temporary WKWebView at 200% zoom.
It loads the embedded dashboard, projects committed SQLite fixtures, and checks
camera rotation and settling, the guided tour, local setup cancellation, focus return
and clearing of source details on a simulated denial. It also checks a live graph
refresh, agent traffic, a visible corroborator and navigation to an exact local
conversation. It uses scripted DOM events and isolated database and registry fixtures.
It does not launch the packaged shell or enroll a live agent.

From `web/`, run `swift testdata/explorer.swift --recovery` to open the
local recovery assets in the same nonpersistent WebKit window. It starts
at the locked screen, changes states and checks heading focus, help and
horizontal fit. From the repo root, run
`node_modules/.bin/playwright test e2e/native-recovery.spec.js` to check
offline keyboard navigation at 320 CSS pixels and the conditional browser
link. These checks simulate all eleven views. A pending launch should keep the
connecting screen across missed checks, show local help after 30 seconds,
and retain a startup failure until another service state is observed. A
disconnection after a successful start should show reconnect guidance.
If SAGE reports ready but the recovery page is still open ten seconds
after requesting the dashboard, expect **Try opening the dashboard again**.
Retry should open the requested page once without restarting SAGE.
These checks do not prove that a running node emits each state, time a real
outage or verify VoiceOver. In particular,
the current daemon can report ready while the dashboard itself handles
unlocking. Test that path separately from the shell's locked view.

On December 15, 2026, the current checkout passed all three checks:
`swift testdata/explorer.swift --recovery` covered eleven states with heading
focus and horizontal fit; the Playwright recovery suite passed both cases;
and the full `TestExplorerMacWebKit` run passed in 45.79 seconds, including
the previously intermittent `same sent cursor after retention` path with a
visible document and the recorded check/retry diagnostics. The private Tauri
Explorer (`TestExplorerMacTauri`) also passed standalone in 53.78 seconds
through the same retention path. A later Tauri run timed out with
`Visibility: hidden` because the unfocused accessory test window used plain
`orderFront`; the example now disables hiding on deactivation and uses
`orderFrontRegardless` without taking focus. With that change, 11 completed
journeys passed at 46.70–47.33 seconds and each recorded the two
`status=200 rows=0` retention requests. One separate run timed out at
`review exact network` while still visible, before the additional focus and
permissions-panel diagnostics were added; it did not recur in the following
ten runs. The earlier concurrent-run timeout remains unexplained and is not
cleared by a standalone pass. These are temporary WebKit and Chromium
surfaces, not the installed signed app or spoken VoiceOver.

On December 16, after the dialog-reconciliation and federation-map fixes in
`22263b3c` and the semantic-recall routing fix in `06471e82`, the standalone
native `TestExplorerMacTauri` journey passed in 50.87 seconds. It completed the
full temporary Tauri/WebKit walkthrough, including registration step/back
focus, source trails, map and federation controls, both `status=200 rows=0`
sent-retention requests, off-map task recovery and return-focus checks. This
is a native-engine regression pass, not the installed signed candidate,
VoiceOver or real-user gates.

On December 16, after the federation review-focus recovery in `05d93b36`, the
local arm64 `TestExplorerMacWebKit` journey passed in 52.34 seconds, including
the exact-agent map review and the retention retry (`rows=0` on both the check
and retry; report diagnostics were `hidden: false`, `offline: false`,
`elapsedMs: 15023`). Native-shell CI run `49793576332` failed on Intel because
Swift frontend compilation consumed about 51 seconds of the same 90-second
command context and the helper was killed before its UI watchdog could report.
The helper now compiles separately under a three-minute bound, flushes each
progress line, and keeps a 90-second UI watchdog inside a 120-second runtime
context; per-step assertions and waits are unchanged. Raw details:
[`mac-webkit-journey-ba8e5702.json`](../desktop/cerebrum-v12/mac-webkit-journey-ba8e5702.json).
Native-shell run `49796204793` then passed the arm64 job in full (WebKit,
Tauri, Rust, unsigned offline smoke and performance) and passed Intel's WebKit,
Rust and Tauri checks; Intel's later failure was confined to the separate
bundled DMG script covered above. Final run `49806925574` passed both native
architectures' complete matrices, including Intel WebKit/Tauri Explorer, the
Go updater/rollback tests, the `hdiutil`-wrapped package build, offline smoke
and warmed sustained performance.

**Always-on Explorer retention diagnostics (December 16, 2026).**
Commits `55320513` and `a0a68083` make every Explorer run print a sanitized
`Retention:` JSON line after the older-page retention retry and update the Swift
and Tauri runners to treat it as progress. The line records whether the window
started or became hidden, visibility transitions during retention, offline and
retry state, elapsed time, whether both sent-history requests used the same
cursor, and each request's duration, completion, cursor presence and page limit.
It never reports cursor values, request URLs or message text.

Native-shell run
[`49833866084`](https://github.com/l33tdawg/sage/actions/runs/49833866084)
passed all five jobs on `a0a68083`. On both arm64 and native Intel runners, the
WebKit and Tauri journeys recorded `hidden:false`, no visibility changes,
`offline:false`, `retryClicked:true`, `sameCursor:true`, and two completed
`limit:25` reads with cursor present. The local headless Chromium journey on the
same commit recorded the same shape. Raw values:
[`mac-explorer-retention-a0a68083.json`](../desktop/cerebrum-v12/mac-explorer-retention-a0a68083.json).
A concurrent Tauri/WebKit/Chromium recheck on `67ed26e0` also passed. A separate
local Tauri run failed with `Visibility: hidden` after macOS auto-locked the
console at 23:22:20 (WebKit observed window occlusion; `CGSession` reported the
screen locked and `loginwindow` became frontmost). That explains that hidden
failure, not the earlier December 13 timeout. The earlier timeout remains
unexplained, but every pass now carries the visibility, retry-page and
same-cursor evidence needed to distinguish those causes. These remain temporary
fixture journeys, not installed signed-app or human acceptance.

With Playwright Chromium installed, run the same fixture journey headlessly with
`go test ./web -tags=explorerchromium -run '^TestExplorerChromium$' -count=1 -v`.
This checks the embedded app and handlers without a GUI; it does not satisfy the
native WebKit, zoom or screen-reader gates.

Automated semantic checks supplement, never replace, the OS smoke matrix:

- all actions are keyboard-complete with visible focus and logical order;
- every control/window/state has an accessible name and status changes use an
  appropriate live region without stealing focus;
- 200% zoom, high contrast, light/dark mode, and OS reduced-motion work without
  clipping or lost content;
- VoiceOver (macOS) and Narrator (Windows) can launch, identify
  daemon state, reach browser fallback, navigate primary CEREBRUM areas, and
  recover from daemon loss;
- camera denial/revocation and every permission error remain operable without a
  pointer or camera;
- no severity-critical axe violations and no unresolved serious violation in
  the native and browser surfaces.

**Automated axe audit (December 15, 2026).** With `axe-core 4.14.1`, run:

```sh
SAGE_A11Y_REPORT=/private/tmp/axe.json \
  node web/testdata/explorer-live.mjs /path/to/built/sage-gui --a11y
```

The runner resets onboarding on that disposable profile, scans the first-run
wizard in dark and light, opens and checks all ten CEREBRUM guide topics,
scans all eleven served pages in dark, Overview/Home/Explorer/Tasks/Settings
in light, Explorer at 720 × 450 light, and 17 shell recovery views including
expanded help and narrow dark states. It fails on a critical or serious
violation and on any serious `incomplete` result that does not belong to a
reviewed CSS surface.

The [raw report](../desktop/cerebrum-v12/mac-axe-21135da9.json) from
`21135da9` covers **46 surfaces** with **0 critical, 0 serious, 0 moderate,
0 minor and 0 unresolved serious incomplete** results. Axe could not determine
the background for 378 serious `color-contrast` checks because a dialog
overlay, gradient, canvas or image was involved. All 378 matched one of the
reviewed CSS surfaces (guide modal, chain health, MRI canvas/panels, domain
inventory badges/buttons, sidebar gradient, empty-state overlay, map hint,
status glyphs) and were calculated against both themes, gradient stops and
pressed states. The lowest reviewed text ratio is 4.56:1 and the lowest
status-glyph ratio is 4.6:1. This follows the landmark-cleared run in
[`mac-axe-483cd727.json`](../desktop/cerebrum-v12/mac-axe-483cd727.json),
which reduced moderate findings from 235 to 7 heading-order items.
A current-branch rerun on December 16 (`e83691c7`, after the CEREBRUM dialog
and federation-map toolbar sizing fixes) again scanned 46 surfaces with 0
critical, serious, moderate or minor findings, 379 reviewed color-contrast
incomplete checks and 0 unresolved serious incomplete results. Raw report:
[`mac-axe-e83691c7.json`](../desktop/cerebrum-v12/mac-axe-e83691c7.json).

**High-contrast palette audit (December 16, 2026).** Commit `a08989a7` adds
explicit `prefers-contrast: more` tokens for CEREBRUM in dark and light themes
and for the native recovery page. Focused Playwright tests check both shell
and Explorer palettes without horizontal overflow, and `npm test` passes
476/476. The expanded axe run at `a08989a7` scanned 84 surfaces: the original
46 plus 38 high-contrast shell and dashboard surfaces in both themes. It
reported 0 critical, 0 serious, 0 moderate and 0 minor violations, with 498
reviewed color-contrast incomplete checks and 0 unresolved serious incomplete
results. Raw report:
[`mac-axe-high-contrast-a08989a7.json`](../desktop/cerebrum-v12/mac-axe-high-contrast-a08989a7.json).
This is emulated `prefers-contrast: more` evidence, not the physical macOS
Increase Contrast setting or spoken VoiceOver.

**Accessibility qualification gate (December 16, 2026).**
`web/testdata/dashboard-axe.mjs` now records the candidate build version,
daemon SHA-256 and the SHA-256 values of the three shell recovery UI assets in
every axe report. `scripts/verify-native-shell-macos-accessibility.py` requires
the exact candidate DMG, shell and daemon hashes in the matching runtime
result/pair and human attestation, at least 46 standard and 84 high-contrast
axe surfaces with zero critical, serious, moderate, minor, incomplete-critical
or unresolved-incomplete findings, the native install and reinstall AX
transcripts with all required controls exercised, and a named human
VoiceOver/keyboard attestation covering launch, daemon state, browser fallback,
primary navigation, recovery, camera denial, focus, live status, contrast,
200% zoom, both themes and reduced motion. The protected promotion workflow now
requires this qualification receipt before recording a promotion receipt.

The historical reports above predate the candidate metadata fields, and no
signed-candidate human VoiceOver attestation exists yet, so the promotion gate
remains fail-closed until the accessibility run is repeated on the exact
candidate. The verifier checks recorded human evidence; it cannot itself prove
spoken VoiceOver output or physical system settings.
The accessibility qualification and both axe reports must carry the exact
three shell recovery UI asset hashes recorded in the signed candidate's
production evidence, and the promotion verifier fails closed on any missing,
extra, malformed, or mismatched asset hash.

`scripts/record-native-shell-macos-accessibility-qualification.py` packages
that evidence for the qualification workflow. It accepts the signed candidate's
`production-evidence.json`, the AX-enabled runtime diagnostics directory, both
axe reports, a named human attestation JSON, and the tested host name and OS
build. It refuses a mismatched or unsigned candidate, missing or symlinked
inputs, or a placeholder/failed attestation, re-runs the complete
accessibility verifier, and atomically publishes the qualification directory
only when every check passes. It packages a genuine human test; it does not
generate or validate spoken VoiceOver output by itself.

The AX transcripts must show the offline installation and backup menu actions
both before and after reinstall. Use the same macOS version and build for the
runtime and qualification host, and the same macOS version for the human test.
At least 46 scans must use standard contrast. Only serious `color-contrast`
checks with a reviewed background and matching node counts qualify as reviewed
incomplete findings.

A live worktree-daemon run on `0b616b1f` plus this slice confirmed the new
metadata fields and scanned 84 surfaces (38 `prefers-contrast: more`) with zero
critical, serious, moderate, minor or unresolved findings. Raw summary:
[`mac-axe-accessibility-metadata-0b616b1f.json`](../desktop/cerebrum-v12/mac-axe-accessibility-metadata-0b616b1f.json).
That is harness validation against a worktree build, not signed-candidate or
spoken VoiceOver qualification.

A fresh disposable-daemon audit on `fd2b1b5a` with the corrected Tauri recovery
copy again scanned 84 surfaces, including 38 high-contrast surfaces, and
reported zero critical, serious, moderate, minor or unresolved serious
incomplete findings. All 500 color-contrast incomplete checks mapped to
reviewed CSS-surface groups, leaving zero unresolved. The report records the
current daemon and all three recovery UI asset hashes:
[`mac-axe-fd2b1b5a.json`](../desktop/cerebrum-v12/mac-axe-fd2b1b5a.json).
This is automated Chromium and shell-HTML evidence, not installed spoken
VoiceOver or signed-candidate qualification.

The fixes from this audit are part of `d6714161`: theme-aware primary, accent,
warning and danger-text tokens; accessible status pills; dark-theme muted text
and MRI labels; correct foregrounds on filled controls; SVG/CSS icon glyphs
with explicit names for close, help, refresh, zoom and arrow buttons; 24 px
help targets; a status description separated from the Live activity button;
an accessible typed-links state; a focusable Import scroll region; valid
`group` roles; removal of the nested help button inside an agent row; and the
single `<main>` workspace landmark in `483cd727`. Promoting the top-level
Overview, Settings, Brain-domain and Federation section headings from `h3` to
`h2` under the global `h1` in `21135da9` cleared the final seven moderate
heading-order findings without changing layout.
Targeted Playwright runs passed for startup/guide/help (14/14), Live activity
and typed brain controls (2/2), and offline recovery (2/2).
`scripts/cerebrum-shell.test.mjs` passes all 77 tests, and the five connectome
suites pass all 115 tests.

**Current-worktree automated axe recheck (December 17, 2026).** A fresh
disposable daemon built from `aa510931` plus the current shell recovery assets
was scanned across 84 surfaces, including 38 increased-contrast surfaces, with
axe 4.14.1. Totals were zero critical, serious, moderate, minor, or unresolved
serious incomplete findings; all 498 serious incomplete color-contrast checks
mapped to reviewed CSS-surface groups. The three recovery UI hashes match the
current checkout; the report accurately records the worktree build stamp
`v11.26.5-437-gaa510931`. Raw report:
[`mac-axe-aa510931.json`](../desktop/cerebrum-v12/mac-axe-aa510931.json).
This is automated Chromium and shell-HTML evidence, not installed WebKit,
spoken VoiceOver, the signed candidate, or user acceptance.

The earlier audit also recorded automated Chromium and shell-HTML coverage.
The high-contrast emulation is not the physical macOS System Settings switch.
It does not replace
WebKit/Tauri, spoken VoiceOver, real macOS Increase Contrast, OS Reduce Motion,
camera denial or the signed installed candidate, so v12/11 remains open.

## Recovery sign-off

Release sign-off records clean install, existing-data upgrade, interrupted
startup, daemon already running, stale control endpoint, locked vault, daemon
crash, coordinated restart, no network, disk full, incompatible shell/daemon,
failed update, rollback, browser fallback, uninstall, and reinstall. Each case
must state what data remains safe and must never start a second daemon.

**Tauri recovery guidance correction (December 16, 2026).** Commit
`792987ff` removes the retired v11 Swift Dock-app instructions (`Start SAGE`,
`Stop SAGE`, `Open CEREBRUM`, `Show Log`) from the v12 native recovery page.
The Tauri shell has no custom Dock menu: it starts and supervises its own
bundled daemon, reconnects automatically, and opens the unlock screen in the
embedded dashboard. Unavailable, exhausted and locked states now describe the
actual actions: quit and reopen the SAGE app once to retry an owned launch,
use the managing app's dashboard for an external service, and enter the
passphrase on the real `SAGE is Encrypted` screen. The support panel names
`$SAGE_HOME/logs/sage.log` directly instead of a nonexistent Dock `Show Log`
action. The static production contract test, three offline Chromium recovery
cases (including keyboard/focus and high contrast), and
`swift testdata/explorer.swift --recovery` across all eleven 200% WebKit states
passed; `npm test` passed 484/484. The recovery spec is now part of
`npm run test:e2e:fixtures`, and that expanded 370-test fixture suite passed.
These are local automated checks, not installed spoken VoiceOver acceptance,
so v12/05 and v12/11 remain open.

As of December 15, 2026, the unsigned disposable sixteen-scenario matrix in
[`atlas-profile.md`](../desktop/cerebrum-v12/atlas-profile.md#recovery-after-a-daemon-loss)
exercises crash, stop, retry exhaustion, external handoff, coordinated restart,
Dock/window ownership, stale control endpoint, interrupted startup, version
skew, incompatible protocol, staged and real locked vaults, draining,
dashboard delay, and disk-full failure. The unsigned runtime harness covers
clean install, bridge seed/upgrade/rollback, reinstall, and uninstall
preservation; the offline smoke covers blocked network startup with hash
embedding. These do not close the installed rows: the exact signed arm64
candidate on macOS 26+ still needs production-identity Gatekeeper-installed
LaunchServices/deep links, installed disk-full, failed/interrupted update, safe
rollback, signed uninstall/reinstall preservation, a real browser-fallback
click, and keyboard/VoiceOver evidence.

**Current-checkout recovery matrix rerun (December 16, 2026).** A fresh
disposable, unsigned, instrumented Tauri build from `6ee25ec6` (bundle
`11.26.5`; shell SHA-256 `95eb2b86…`, daemon SHA-256 `5c7ae6c1…`) passed all
sixteen recovery scenarios: automatic crash recovery, stop, retry exhaustion,
external handoff, coordinated restart, Dock-first and shell-first ownership,
stale control socket, interrupted startup, version skew, incompatible
protocol, locked, draining, delayed dashboard, real encrypted-vault unlock,
and disk-full. Daemon-loss and disk-full help appeared within 454 ms;
version-mismatch, incompatible, locked and draining views appeared within
563 ms, and delayed-dashboard help appeared at 10,464 ms after its deliberate
10-second pause. Every launched replacement matched the expected
single-daemon and launch-count assertions, and route restoration/retry
behavior passed. The first cold invocations after
the rebuild recorded slower initial displays (`automatic` 1576 ms start /
1962 ms Explorer; `stop` 578 / 1034 ms), while immediate warm repeats returned
to 465 / 875 ms and 403 / 822 ms. Raw results:
[`mac-recovery-6ee25ec6.json`](../desktop/cerebrum-v12/mac-recovery-6ee25ec6.json).
This is current-checkout disposable evidence, not signed installed,
Gatekeeper, native Intel, spoken VoiceOver or human acceptance.

**Native CI coverage for both Dock launch orders (December 16, 2026).**
Commits `c9da9bb3`, `19ce1740` and `5888c7ea` add disposable instrumented
recovery builds to the macOS native-shell CI jobs. The workflow clones the exact
commit under `/private/tmp/sage-outage.*`, patches only that clone's recovery
observer, builds an unsigned app with identifier `com.sage.recovery.profile`,
and runs both `dock-first` and `shell-first`. The observer emits metadata-only
visibility heartbeats; timeout snapshots include phase, route sequence,
heartbeat age, Dock menu/liveness, launch counts, daemon children, readiness
timings, generation change and bounded SSCP status. The harness excludes a
fast shell-first startup from the transient `starting`-screen assertion and
handles macOS `EPERM` cleanup races only after verifying same-UID live group
members.

Native-shell run
[`49846294476`](https://github.com/l33tdawg/sage/actions/runs/49846294476)
passed all five jobs on `5888c7ea`. Disposable apps ran on arm64 and native
Intel: Dock-first recorded 685 / 1,686 ms stop-to-help and 1,423 / 1,942 ms
start-to-Explorer with two Dock launches and zero shell launches; Shell-first
kept one shell launch and zero Dock launches on both. Raw values:
[`mac-dock-recovery-ci-5888c7ea.json`](../desktop/cerebrum-v12/mac-dock-recovery-ci-5888c7ea.json).
This adds permanent two-architecture regression coverage, not installed signed
pair, physical Dock icon, VoiceOver or a root cause for the earlier timeout.

**Full recovery matrix in native CI (December 16, 2026).** Commits `02af4888`,
`f3440a77` and `a5f93188` extend that job to all sixteen scenarios, make the
transient starting screen optional on fast launches, and repair the older-runner
disk-full fallback to a writable UDIF image. Native-shell run
[`49860556599`](https://github.com/l33tdawg/sage/actions/runs/49860556599) on
`a5f93188` passed every scenario on arm64 and native Intel. Attempt 1 passed the
full recovery matrix on both jobs but failed later in Intel's separate sustained
performance smoke on a hosted-runner `ps` scan gap (69 samples over 29.852 s,
maximum gap 1.234 s); the strict sampler requirement was unchanged. A
failed-only attempt 2 completed 5/5 jobs with 87 sustained samples, one shell
process, 0.80% shell idle CPU p95 and 46,728 KiB shell RSS p95. Raw scenario
values:
[`mac-recovery-matrix-ci-a5f93188.json`](../desktop/cerebrum-v12/mac-recovery-matrix-ci-a5f93188.json).
This is permanent disposable-app regression coverage, not installed signed
pair, physical Dock icon, VoiceOver or production-host rollout.

**Production-overlay build in native CI (December 16, 2026).** Commit
`b29e614f` adds a macOS-only step after the preview runtime checks in
`native-shell.yml`. It moves the verified preview bundle aside, runs
`cargo tauri build --ci --no-sign --bundles app` with
`desktop/sage-shell/tauri.production.conf.json` for the job's native
architecture, copies the resulting `SAGE.app` to an isolated verification root,
runs `verify-native-shell-bundle.sh` with that overlay, and restores the preview
bundle only after asserting that no production `SAGE.app` remains for upload.

Native-shell run
[`49884853740`](https://github.com/l33tdawg/sage/actions/runs/49884853740) on
`b29e614f` completed **5/5 jobs** on attempt 2. Attempt 1 passed Linux, Windows,
the contract gate, the full Intel job including this new step, but arm64's
`handoff` recovery showed help at 2,362 ms against the unchanged 2,000 ms gate
during a 3–4× hosted-runner slowdown. With no shell or threshold change, a
failed-only arm64 rerun passed all sixteen scenarios—`handoff` at 556 ms and a
maximum non-stop `lossToHelpMs` of 885 ms—then built and verified the arm64
production overlay. Intel built and verified the production overlay independently
in the original run. Raw timings, daemon hashes, and attempt history:
[`mac-production-overlay-ci-b29e614f.json`](../desktop/cerebrum-v12/mac-production-overlay-ci-b29e614f.json).
This is continuous unsigned compile/layout coverage, not signing, notarization,
Gatekeeper install, installed runtime acceptance or a v12 release candidate.

On December 16, the detached macOS update helper was hardened to bind its
watch to the updater's kernel start identity as well as its numeric PID.
Zombies and reused PIDs are treated as the old updater being gone, while an
in-place `exec` that preserves the PID still hands off when the replacement
writes its startup marker. Focused helper and update/rollback tests pass on
arm64 and for the `x86_64` test binary under Rosetta. This closes the
recovery-owner PID-reuse defect; it does not substitute for signed installed
Gatekeeper update/rollback acceptance on arm64/macOS 26+.

**Native owned-child PID reuse guard (December 16, 2026).** Commit `377e7d99`
changes shell supervision to retain the `Child` handle and cache its exit
status until observed instead of reaping it asynchronously while a raw PID
remains available for a later signal. The macOS full-backup stop path now
checks that retained child before sending a stop signal, and a
relinquished owner is detached with a reaper thread without any further
signaling. A regression test represents an already-observed exit whose PID now
belongs to an unrelated live process; `stop_owned_for_backup` reports the clean
exit and leaves the unrelated process running. `cargo fmt --check`, Clippy with
warnings denied, and all 44 Rust shell tests pass. This closes the backup-path
PID-reuse hazard in local unit evidence; installed signed backup acceptance
and the full v12/05 lifecycle gate remain open.

**Recovery-to-recovery WebView getter hardening (December 17, 2026).**
Native-shell run `49929202593` attempt 1 exposed a hosted arm64 `dock-first`
timeout: the daemon exited and the control socket disappeared, while the shell
stayed alive on its prior draining view and did not launch a duplicate daemon.
The shell previously queried `window.url()` synchronously on every recovery
presentation, including transitions between two recovery views where no
dashboard route exists to preserve. Commit `65e68e9f` now consults the WebView
URL only while a dashboard is still attached; recovery-to-recovery updates no
longer wait on that main-thread getter. The new Rust regression test
`recovery_only_queries_the_webview_url_while_dashboard_attached` passes, along
with all 45 shell unit tests, Clippy with warnings denied, and the full local
native-shell quality gate.

Native-shell run
[`49936012982`](https://github.com/l33tdawg/sage/actions/runs/49936012982) at
`65e68e9f` completed **4/4 jobs green on attempt 1**, including all sixteen
arm64 recovery scenarios, offline startup, performance budgets, and the
production-overlay build. Raw metadata:
[`mac-recovery-ci-65e68e9f.json`](../desktop/cerebrum-v12/mac-recovery-ci-65e68e9f.json).
This hardens the observed path; it is not proof of a deterministic root cause,
and signed installed, human VoiceOver/keyboard, named-baseline and ordered
three-host production gates remain open.

The initial macOS candidate POC selected Tauri at 142,544 KiB settled RSS with
a 14,586,400-byte executable. The promoted attach/recovery foundation then
built to 3,847,408 bytes and measured 128,448 KiB RSS. These are selection and
local implementation baselines only; neither is release evidence for the full
shell.
