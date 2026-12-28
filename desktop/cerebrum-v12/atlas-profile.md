# Brain view: browser motion profile

## Staged macOS shell

Build from a disposable checkout with the matching daemon staged in
`desktop/sage-shell/binaries`. In `desktop/sage-shell`, use a distinct app
identifier and URL scheme so the installed preview cannot receive the run:

```sh
cargo tauri build --ci --target aarch64-apple-darwin --bundles app --config '{"identifier":"com.sage.explorer.profile","plugins":{"deep-link":{"desktop":{"schemes":["sage-explorer-profile"]}}}}'
```

From the repository root, with Node 24 and the window visible:

```sh
node web/testdata/atlas-native.mjs "desktop/sage-shell/target/aarch64-apple-darwin/release/bundle/macos/SAGE Native Preview.app" 250
node web/testdata/atlas-native.mjs "desktop/sage-shell/target/aarch64-apple-darwin/release/bundle/macos/SAGE Native Preview.app" 500
```

Append `--frames /path/to/new-file.json` to either command to save raw
measurements without overwriting an earlier run. Each interaction's `draws`
array contains one row per drawing callback, in milliseconds: frame timestamp
relative to the first draw, synchronous callback duration, and callback start
relative to the beginning of the interaction. Subtract consecutive timestamps
within one interaction to check gaps. `over100` counts gaps strictly over
100 ms. These callbacks do not measure display presentation.

The [runner](../../web/testdata/atlas-native.mjs) starts the bundled daemon with
a fresh SAGE home and four private loopback ports. It serves a temporary copy
of the checkout UI via `SAGE_UI_DIR`, replacing the entry page and graph response
for the same synthetic workload used below. This exercises the actual shell
window, not the installed dashboard entry point or a production data set.

### Current checkout: idle and motion

**December 13, 2026 · `4a86a18d`** · arm64 11.26.1 profiling build,
Apple M5 Max, 128 GiB, macOS 27.2.1 (26B131). SHA-256 of the shell:
`a546c0a26292a32d0baba47ec3678b4ad98176d03dca10eaf82e432cc3ae5bd8`;
bundled daemon: `4cfc84c31ff63327085a99134e7537b5931d1b5c6fa22f9f7dba42b05d2df02a`.

Three consecutive launches with fresh homes passed the [named Mac check](../../docs/native-shell-quality-gates.md).
[Shell samples](mac-idle-4a86a18d.csv) measure the bundled dashboard from the
first observation after daemon readiness. The table shows p95 for each window.

| Run | First 12 s CPU | First 12 s RSS (KiB) | Next 30 s CPU | Next 30 s RSS (KiB) |
| --- | ---: | ---: | ---: | ---: |
| 1 | 5.8% | 110,896 | 0.1% | 104,480 |
| 2 | 4.0% | 111,120 | 0.0% | 110,688 |
| 3 | 4.7% | 110,784 | 0.1% | 110,640 |

One of 288 sustained samples exceeded 1% (1.9% in run 3). Zero is below
the resolution of `ps`. The shell measurement excludes the daemon and WebKit
services. Early CPU p95 was higher than in all three `a1bd716e` runs below.
Neither build is a published release baseline.

The same app ran three pairs of 250- and 500-memory synthetic scenes at
1180 × 768, scale 2, canvas 1492 × 600. [Raw draws](mac-draws-4a86a18d.jsonl)
cover link flow, selection, rotation, dragging, zoom and time playback.
All 36 interaction windows had a median draw interval of 17 ms (about
59 callbacks per second). Across 2,971 drawing callbacks the largest
within-interaction gap was 19 ms. The slowest interaction p95 callback
duration was 2 ms. All six runs stopped drawing after simulated Reduce
Motion, redrew once for an arrow key and selected the expected point.
This does not establish presented FPS or real input latency.

### Earlier staged build

**December 13, 2026 · arm64 preview 11.26.1 at `497ccbde`** · M5 Max,
macOS 27.2.1, 1180 × 768 viewport, scale 2, 1492 × 600 canvas. Median draw
interval was 17 ms throughout. Maximum interval was 19 ms at 250 memories and
20 ms at 500. Both stopped drawing after simulated Reduce Motion, redrew once
on keyboard input and picked the expected point.

An 8 s Animation Hitches trace attached to the 500-record shell matched 94 of
544 frame lifetimes to shell updates by display, swap ID and surface ID.
That does not identify a continuous stream of presented WebKit frames.
That trace did not establish the 55 FPS gate. The
[presented-frame follow-up](#presented-frame-pacing) supplies
window-compositor delivery timing; real pointer input, the system Reduce
Motion setting and the signed candidate remain open.

Two separate 12 s runs of `scripts/native-shell-macos-perf-smoke.sh` used
the bundled dashboard, without the synthetic workload. Shell RSS p95 was
109,776 and 110,944 KiB (limit 204,800); CPU p95 was 3.3% and 4.7% (target
≤1%). The second run followed trace completion. Investigate idle work on the
release baseline; these measurements do not isolate the Explorer's cost.

### Presented-frame pacing

Use a **disposable** `com.sage.explorer.profile` build on a visible desktop:

```sh
node web/testdata/atlas-native.mjs \
  "desktop/sage-shell/target/aarch64-apple-darwin/release/bundle/macos/SAGE Native Preview.app" \
  500 --presented /private/tmp/sage-presented-500.json
```

[`atlas-native.mjs`](../../web/testdata/atlas-native.mjs) compiles two helpers
from `web/testdata`. [`raise-window.swift`](../../web/testdata/raise-window.swift)
waits for the exact disposable PID's layer-0 window and brings it forward,
using Accessibility only if it is not naturally frontmost.
[`window-frames.swift`](../../web/testdata/window-frames.swift) captures only
that window with ScreenCaptureKit at a requested 1/120 s minimum interval,
ignores non-complete frames and reduces sampled pixels to an in-memory
fingerprint so unchanged capture frames are discarded. No pixels are written
or transmitted. The workload waits on `/ready` until the window is frontmost
and capture is active, then the existing 250/500-record
[`atlas-profile.js`](../../web/testdata/atlas-profile.js) sequence runs. Each
interaction records host wall-clock start and end; `--presented` attributes
captured changed frames to those six windows and fails if median FPS is below
55 or any gap exceeds 100 ms. New reports also retain each interaction's raw
`frameOffsetsMs` array, allowing the nine-budget evaluator to recompute FPS
and >100 ms gaps independently; the historical reports below predate that
field and must be rerun before they can serve as qualification evidence.

**December 15, 2026 · harness `a6a79c10` · standalone arm64 profiling app
built from `a9062fe6` with checkout UI** · Apple M5 Max, 128 GiB, macOS 27.2.1
(26B131), 120 Hz display, 1180 × 768 content viewport, scale 2, 2360 × 1600
captured window pixels, 1492 × 600 canvas. Three consecutive fresh-home
500-record runs and one 250-record run passed:

| Run | Records | rAF draws | Captured changed frames | Median FPS | Min FPS | p95 gap | Max gap | >100 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 500 run 1 | 500 | 495 | 495 | 60.27 | 59.35 | 24.96 | 30.70 | 0 |
| 500 run 2 | 500 | 495 | 495 | 60.16 | 59.59 | 25.40 | 27.45 | 0 |
| 500 run 3 | 500 | 495 | 496 | 60.42 | 59.78 | 25.25 | 28.39 | 0 |
| 250 run | 250 | 494 | 494 | 60.22 | 60.00 | 24.91 | 29.49 | 0 |

Raw runs: [500 record 1](mac-presented-500-a6a79c10-run1.json),
[500 record 2](mac-presented-500-a6a79c10-run2.json),
[500 record 3](mac-presented-500-a6a79c10-run3.json) and
[250 record](mac-presented-250-a6a79c10.json).

Across the measured interactions, window capture counted nearly the same
number of changed frames as the page's canvas rAF callbacks. Raw capture
callbacks included repeated or idle frames (821–949 per run), which the
fingerprint discarded, so the pacing figures are conservative. The capture
was allowed 120 frames/s on a 120 Hz display, yet both the canvas callbacks
and delivered window changes settled at about 60 FPS. No gap exceeded 31 ms
across the four runs and none exceeded 100 ms.

This passes the staged synthetic frame-pacing budget using actual
window-compositor delivery rather than JavaScript callbacks alone. It does not
qualify the signed installed candidate, real OS pointer input, system Reduce
Motion or physical scan-out hardware, and the earlier 4 s/45 s stall remains
open.

**Visibility control discovered during these runs.** Before the harness raised
its own window, one 500-record run failed at first draw with
`surface unavailable: {"visibility":"hidden","explorer":true,"records":500,"canvas":true,"alert":false,"draws":0}`,
and a 250-record `--frames` run timed out at `drag hidden draws=194`, while the
disposable window was behind the active terminal. `raise-window.swift` now
raises only the exact test PID and the page waits for that gate. A later
occlusion still fails because the workload requires visible state. This
records a test-runner visibility cause for those runs; it does not explain
every earlier no-report timeout.

### Follow-up: launch versus sustained idle

**December 13, 2026 · arm64 preview 11.26.1 at `a1bd716e`** · Apple M5 Max,
128 GiB, macOS 27.2.1 (26B131). Three consecutive launches of the same staged
app, each in a fresh home with the bundled dashboard and no synthetic workload.
The [performance smoke](../../scripts/native-shell-macos-perf-smoke.sh) records
12 seconds after the daemon becomes renderable, then another 30 seconds.
[Raw shell samples](mac-idle-a1bd716e.csv) use elapsed time from each run’s
first sample. Each observation contained one shell process.

| Run | Window | Samples | CPU % p50 / p95 | RSS KiB p50 / p95 |
| --- | --- | ---: | ---: | ---: |
| 1 | after_ready | 38 | 0.0 / 3.3 | 104,752 / 104,928 |
| 1 | sustained | 95 | 0.0 / 0.0 | 98,672 / 98,720 |
| 2 | after_ready | 38 | 0.0 / 4.1 | 104,800 / 105,072 |
| 2 | sustained | 95 | 0.0 / 0.0 | 104,800 / 104,848 |
| 3 | after_ready | 38 | 0.0 / 3.2 | 104,512 / 104,720 |
| 3 | sustained | 96 | 0.0 / 0.1 | 104,480 / 104,528 |

All readings above 1% fell within 1.032 s of the first sample. The 12 s
p95 still exceeds 1% in all three runs. The sustained p95 is below 1% in
each run; zero means below the resolution of `ps`. RSS stayed below
204,800 KiB in both windows. These figures exclude the daemon and separate
WebKit processes. They do not establish presented frames, dashboard readiness
or the release baseline comparison required by the [quality gates](../../docs/native-shell-quality-gates.md).

SHA-256: shell `b0c1d4860d40b6ad0755344a506e50eb40f901e0caaf98d3e3b1b527b72e5a97`;
daemon `6a73a6567a88273998228a4b19ca310afd95cdd78a71ad72b5172aa543b3511a`.

### First-run CPU follow-up

On the same machine, a static control initially reported 23.4%, 9.9% and
2.1% CPU before dropping to 0.0%. A temporary page probe counted 120 animation
callbacks over two seconds with Home visible behind setup. Direct Explorer
navigation settled to zero callbacks. The former Home renderer now waits
for the setup decision, with a 500 ms fallback if the check stalls.

With the updated checkout UI in the profiling shell, all five two-second
observations showed a visible setup wizard and no Home renderer. After six
initial callbacks, the next four observations counted none. Shell CPU p95
was 16.1%, 0.0%, 0.0% and 0.0% in successive three-second windows at the
sampler's precision. Full-run p95 was **3.2%** across 38 samples. This is
startup evidence, not a pass for the 1% gate or a populated workspace.
The [Chromium checks](../../e2e/dashboard-startup.spec.js) cover opening
Home after setup, direct Explorer navigation, and a late setup response.

### Steady-state URL polling removed

**December 15, 2026 · arm64 production-overlay rehearsal from `09ce7062`** ·
Apple M5 Max, macOS 27.2.1 (26B131), unsigned 11.26.1 app with the production
`SAGE.app` identity, minimum macOS 12.0 and bundled daemon layout. A pre-fix
run of the same isolated performance smoke failed the 30-second sustained
gate at **1.10% CPU p95**.

The supervisor called `window.url()` on every 250 ms control poll after
attachment, even when the daemon generation, pinned origin and route were
unchanged. `09ce7062` now reads the WebView URL only on initial or generation
changes, dashboard retry, or the 10-second delayed-page check. Control-socket
polling and daemon-loss detection remain at 250 ms.

Three consecutive fresh-home runs used the same staged app and baseline
label. [Raw shell samples](mac-idle-09ce7062.csv) cover all six windows.

| Run | Window | Samples | CPU % p50 / p95 | RSS KiB p50 / p95 |
| --- | --- | ---: | ---: | ---: |
| 1 | after_ready | 38 | 0.0 / 5.7 | 106,224 / 106,480 |
| 1 | sustained | 96 | 0.0 / 0.1 | 99,552 / 99,600 |
| 2 | after_ready | 39 | 0.0 / 2.1 | 105,840 / 106,048 |
| 2 | sustained | 97 | 0.0 / 0.0 | 105,792 / 105,840 |
| 3 | after_ready | 39 | 0.0 / 4.2 | 105,776 / 106,096 |
| 3 | sustained | 96 | 0.0 / 0.0 | 105,712 / 105,776 |

All three sustained runs pass the 1% CPU and 200 MiB RSS gates. The
`after_ready` window still contains the WebKit startup burst; it is not
claimed as settled idle. These figures still exclude the daemon and separate
WebKit XPC processes.

SHA-256: shell `c89409b434cf639d0b0efcbf3df2844e19a5822c527519602e3f051fa04f9d5d`;
daemon `174079fa66e0d4416e0f115ec1d630e6674f7ae9700e942d7d45b357e11b8fa1`.

**Blank shell and settled Explorer comparison (December 15, 2026).** The same
M5 Max baseline used the unsigned production-overlay build from `f8fb1573`
(shell SHA-256
`0aac36f50d2d0f69fbb2bffae204dd3ed2dea1681b9d8bf84a095c40dc828d99`;
daemon SHA-256
`b58ddadd4a30af42e2490e91436befcb6cd150b5ca7b26e5700da423008ec7b0`).
The blank case used a disposable app copy without its bundled daemon, waited
five seconds for the local recovery screen to settle, then sampled 12 seconds.
The Explorer case launched normally with `sage://explore`, which the route
test maps to `/ui/#/explore`, and kept the same 12-second plus 30-second
windows.

| Scene | Window | Samples | CPU % p50 / p95 | RSS KiB p50 / p95 |
| --- | --- | ---: | ---: | ---: |
| Blank recovery shell | blank_after_settle | 37 | 0.0 / 0.0 | 102,928 / 103,024 |
| Bundled dashboard (runs 1–3) | sustained | 96–97 | 0.0 / 0.0–0.1 | 99,552–105,792 / 99,600–105,840 |
| Deep-linked Explorer | after_ready | 39 | 0.0 / 4.0 | 105,856 / 106,000 |
| Deep-linked Explorer | sustained | 97 | 0.0 / 0.1 | 105,824 / 105,872 |

The settled blank shell and Explorer are below the 1% CPU and 200 MiB RSS
budgets, matching the settled bundled dashboard. Both dashboard and Explorer
still show a multi-percent `after_ready` burst during initial WebKit content
startup; the blank after-settle window does not. Raw reports:
[blank](mac-idle-blank-f8fb1573.json),
[Explorer after_ready](mac-idle-explorer-after-ready-f8fb1573.json), and
[Explorer sustained](mac-idle-explorer-sustained-f8fb1573.json).

The same unsigned app with `sage-update-helper` installed in
`Contents/MacOS` also passed the isolated DMG lifecycle smoke: install,
relaunch handoff, daemon survival, uninstall preservation, reinstall and
fresh generations. Its `runtime-result.json` recorded DMG SHA-256
`74341a3a30092bc12519f10380d4a840e4bf5ac04d354428dcaf815093c126ab` and
the exact shell and daemon hashes above.

### Signed-only embedded-UI idle check (December 16, 2026)

The disposable Developer ID-signed-only arm64 `12.0.0-rc.1` candidate from
`96a79e6d` used embedded daemon UI and no `SAGE_UI_DIR`. Two fresh isolated
history-free runs exercised Home and `sage://explore` with the same 12-second
`after_ready` and 30-second `sustained` observation windows.

| Scene | Window | Samples | CPU % p50 / p95 | RSS KiB p50 / p95 |
| --- | --- | ---: | ---: | ---: |
| Embedded Home | after_ready | 39 | 0.0 / 3.0 | 105,568 / 105,824 |
| Embedded Home | sustained | 96 | 0.0 / 0.0 | 105,488 / 105,568 |
| Embedded Explorer | after_ready | 39 | 0.0 / 4.2 | 105,600 / 105,776 |
| Embedded Explorer | sustained | 96 | 0.0 / 0.0 | 105,504 / 105,568 |

Both sustained windows are below the 1% idle CPU and 200 MiB shell RSS
budgets, with one shell process throughout. The `after_ready` windows still
contain WebKit startup bursts; these figures exclude the daemon and separate
WebKit XPC processes and do not replace the nine-budget installed qualification
or representative-store work. Raw data:
[`mac-performance-v12.0.0-rc.1-96a79e6d.json`](mac-performance-v12.0.0-rc.1-96a79e6d.json).

### Recovery after a daemon loss

Use a **disposable** export of the checkout under
`/private/tmp/sage-outage.XXXXXX` (create the directory with `mktemp -d`).
Stage the matching daemon in its `desktop/sage-shell/binaries` folder.
From the original repository root, with `shell_dir` pointing at the exported
`desktop/sage-shell`, prepare the temporary Rust source and build it:

```sh
node web/testdata/recovery-profile.mjs "$shell_dir"
(
  cd "$shell_dir" || exit 1
  cargo tauri build --ci --target aarch64-apple-darwin --bundles app --config '{"identifier":"com.sage.recovery.profile","plugins":{"deep-link":{"desktop":{"schemes":["sage-recovery-profile"]}}}}'
)
node web/testdata/recovery-outage.mjs "$shell_dir/target/aarch64-apple-darwin/release/bundle/macos/SAGE Native Preview.app"
```

The [observer](../../web/testdata/recovery-profile.mjs) runs in the temporary
app only. Each [run](../../web/testdata/recovery-outage.mjs) uses a fresh
home, four loopback ports and the daemon’s embedded dashboard. In crash
scenarios, the runner checks the exact bundled child path, parent and process
group before abruptly terminating that child. It times from the signal to receipt of
a fixed window-title marker. The recovery page must have a focused heading
and hit-testable help control, still visible on the next animation callback.
A crash response over 2 seconds fails. The runner checks direct return to
`#/explore` with a visible **Browse domains** button after recovery.

Run the command above with each scenario after the app path. Each checks
the number of launches in the fresh shell log, including short-lived attempts.

**Sharing a service with the Mac Dock app.** Append `dock-first` or
`shell-first` to the runner command. Swift compiles the current Dock
delegate with a [test entry point](../../web/testdata/recovery-dock.swift)
that selects AppKit menu items, points service checks at the isolated port
and uses the same staged daemon as the window. It skips the normal launch
callback, browser opening and background watchdogs. Check both launch logs:

- `dock-first`: open the window only after SAGE is ready. The starting
  screen can be skipped. Choose Stop SAGE, require focused offline help within
  two seconds and wait three seconds with no replacement. Choose Start SAGE.
  Require a new service session and visible Explorer. Expect two Dock
  launches and zero launches by the window.
- `shell-first`: attach the Dock app to the window’s service. Verify the
  external status and absence of Stop and Restart. Choose Quit Dock App Only.
  After three seconds require the same child and session with Explorer still
  the last observed page. Expect one window launch and zero Dock launches.

Neither scenario exercises the installed Dock icon or VoiceOver.

On December 13, 2026, the arm64 preview built from `eff8767b` passed three
alternating pairs with the standard observer. Dock-first Stop to focused help
took 316 / 316 / 239 ms, and Start to Explorer took 533 / 531 / 563 ms.
All three window-first runs kept the same process and session after Quit.
Both launch counts matched in all six runs. The same build returned to Explorer
2,650 ms after a forced crash and showed help 289 ms after deliberate shutdown.

An earlier Dock-first trial timed out after reporting the unavailable screen
despite the second service reaching ready in its log. Four diagnostic runs
and the three standard repeats did not reproduce it. The cause remains open;
repeat with the installed pair before relying on this handoff.

**Dock-first timeout diagnostics (December 16, 2026).** The disposable recovery
profile now reports a metadata-only `PROFILE:heartbeat` two seconds after each
fixed milestone and immediately on `visibilitychange`: route state, hidden flag
and visibility word. The runner keeps heartbeats separate from route milestones.
If a scenario times out, it reports watchdog phase, elapsed time, the profile
state sequence and heartbeat age, Dock liveness and last menu, shell/child
process liveness, a bounded SSCP control snapshot, initial and restarted ready
timings, generation change and Dock/shell launch counts. It includes no page
text, message data or filesystem paths. Node syntax, the patched observer's
`PROFILE:restored` plus heartbeat in headless Chromium, a bounded Unix-socket
round trip for the shared control-status reader, and all 485 JavaScript/static
tests passed. Native-shell CI run
[`49846294476`](https://github.com/l33tdawg/sage/actions/runs/49846294476)
then passed all five jobs on `5888c7ea` and exercised both scenarios in
disposable instrumented apps on arm64 and native Intel. Dock-first recorded
685 / 1,686 ms stop-to-help and 1,423 / 1,942 ms start-to-Explorer; shell-first
kept one shell launch and zero Dock launches on both. Raw values:
[`mac-dock-recovery-ci-5888c7ea.json`](mac-dock-recovery-ci-5888c7ea.json).
This adds permanent two-architecture regression coverage for both launch
orders. The historical intermittent timeout remains unexplained, and the
installed signed pair plus VoiceOver acceptance remain open.

**Full recovery matrix in native CI (December 16, 2026).** The disposable-app
workflow now runs all sixteen scenarios. Run
[`49860556599`](https://github.com/l33tdawg/sage/actions/runs/49860556599)
on `a5f93188` passed every scenario on arm64 and native Intel. Its first Intel
attempt passed the recovery matrix and then hit a hosted-runner `ps` gap in the
separate sustained performance smoke; the strict threshold was unchanged, and
the failed-only second attempt passed all five jobs with 87 sustained samples
and 0.80% shell idle CPU p95. Raw scenario values:
[`mac-recovery-matrix-ci-a5f93188.json`](mac-recovery-matrix-ci-a5f93188.json).
The run uses disposable unsigned apps, so the installed signed pair,
VoiceOver and production-host rollout remain open.

**Before the dashboard opens.** On December 13, 2026, a disposable
arm64 debug build with the same observer and a fresh data directory
reported `starting → slow-start → failed` in order. For this case only,
stage the instrumented executable in a temporary `Contents/MacOS` and
substitute a test executable that runs `/bin/sleep 35` for the bundled
`sage-gui` in `Contents/Resources/binaries`. Set `SAGE_HOME` to an empty
temporary directory and `SAGE_NO_BROWSER=1`. Observe the shell for 40
seconds, then close it. Expect one launch marker in the test log and no
`unavailable` observation. The 30-second threshold changes the help text
only. This tests the native window without a running service; it does not
measure a real daemon's startup time or exercise an installed package.

**Dashboard handoff.** On December 13, 2026, a disposable Mac build
exercised the shell's ready-state navigation with a fixed test service
address, a queued Settings route and a loopback HTTP fixture. The first
`/ui/` request returned 204 (no document). The recovery page offered
**Try opening the dashboard again** after ten seconds. A scripted click
after checking heading focus and control layout triggered the only other
request, which returned 200 and reported `#/settings`. This passed at
normal and 200% WebKit zoom. At 200% the viewport measured 590 × 384 CSS
pixels, with the link inside the viewport and no horizontal overflow.
This checks layout and navigation, not daemon startup, actual screen
presentation or VoiceOver. The separate Swift recovery sweep reported
a hidden document on a locked Mac and needs an unlocked desktop rerun.

**Shell crash and shutdown samples**

| Scenario | Expected behavior | Mac observation, December 13, 2026 |
| --- | --- | --- |
| `automatic` (default) | Shell restarts its verified child | Help at 290 ms, Explorer at 2,613 ms; 2 launches including initial startup |
| `stop` | SIGTERM instead of a crash; no restart for 3 seconds after shutdown | 1 launch |
| `handoff` | Runner supplies a replacement while the shell waits; no competing launch | Explorer at 807 ms; 1 shell launch |
| `exhaust` | Four successive crashes; no fifth launch for at least 9 seconds | Explorer returned after 2,579 / 4,490 / 8,465 ms. Retry limit shown in 121 ms; 4 launches |

These are staged checks on the M5 Max below, with a new supervisor and the
`deb980d8` daemon. The first automatic run returned to Explorer in 2,602 ms
but missed the starting marker and failed. The marker requires two animation
callbacks before navigation; a missing marker is not proof of a painted
starting page. Three further automatic runs observed it at 408–417 ms.

**Planned restart followed by a crash.** Use the `coordinated` scenario
on the dedicated recovery build. It opens Settings → Maintenance, clicks
Restart and confirms in the dashboard. It checks that Settings returns,
the session generation changes and the same child process still serves
SAGE. It then returns to Explorer and interrupts that child. Exactly two
shell launches are expected: initial startup and crash recovery. The
planned restart must not count as a new shell launch.

On the same Mac, three consecutive runs of the supervision fix on top
of `62ae2ab7` returned to Settings in 555, 637 and 656 ms from starting
the scripted navigation. After the subsequent crash, help appeared in
68, 121 and 106 ms and Explorer returned in 2,387, 2,439 and 2,441 ms.
The first launch showed the starting page after 1,374 ms; the next two
took 295 and 294 ms. Separate stop and handoff checks each recorded
only the initial shell launch.

The launch measurement starts before spawning the shell and ends at the
first observed starting screen using the same help check. Each process is
new, but OS caches are not cleared. Neither measurement identifies the
compositor’s first presented frame. An installed candidate, real input,
and VoiceOver still need separate verification.

**Current-checkout sixteen-scenario recovery recheck (December 15, 2026).**
A disposable unsigned `com.sage.recovery.profile` build from the merged
`11.26.2` product sources at `063f23c5`, with runner `7ffaf931`, on the same
M5 Max, 128 GiB, macOS 27.2.1 (26B131) reran all sixteen
[`recovery-outage.mjs`](../../web/testdata/recovery-outage.mjs) scenarios.
The instrumented shell SHA-256 was
`0573a6516c3bfa8f785da399296ccb01b27fec95b0ef11ab049e9107a5b339fe`
and the bundled daemon was
`cc30f992b0bda89fb8c540ba0dd78335e6ec06d90ec1131f33b88c29bdfbab71`
(both `11.26.2` after merging mainline into this branch).
[Raw results](mac-recovery-7ffaf931.json) record the exact observer output:

| Scenario | Starting screen | Initial Explorer | Recovery observations | Shell launches |
| --- | ---: | ---: | --- | ---: |
| `automatic` | 333 ms | 562 ms | Help 327 ms after crash; Explorer 2,662 ms after crash | 2 |
| `stop` | 326 ms | 564 ms | Unavailable help 337 ms after SIGTERM; no restart for 3 s | 1 |
| `exhaust` | 323 ms | 561 ms | Help 335 / 128 / 127 ms; Explorer 2,670 / 4,545 / 8,628 ms across three retries; `exhausted` help 143 ms and no fifth launch for 9 s | 4 |
| `handoff` | 327 ms | 564 ms | Help 335 ms after crash; external replacement reached Explorer 622 ms after crash without a shell launch | 1 |
| `coordinated` | 333 ms | 823 ms | Settings returned 646 ms after Explorer; restart kept the same child with a new session generation; later crash help 104 ms and Explorer 2,440 ms | 2 |
| `dock-first` | 328 ms | 558 ms | Dock Stop showed unavailable help in 316 ms; Dock Start reached Explorer in 575 ms; 2 Dock launches | 0 |
| `shell-first` | 333 ms | 564 ms | Quit Dock App Only left the same child, session and Explorer view intact; 1 window launch, 0 Dock launches | 1 |
| `stale-control` | 334 ms | 807 ms | A stale user-owned control socket was replaced; one bundled daemon launched and Explorer opened | 1 |
| `interrupted-startup` | 333 ms | — | The exact child was held before readiness and killed; focused `failed` help appeared 282 ms later, no replacement launched for 3.5 s, and the data sentinel survived | 1 |
| `version-skew` | 347 ms | — | An incompatible service made the shell show focused `version-mismatch` help 398 ms after launch, with the validated `/ui/` browser fallback visible and no daemon launch for 3 s | 0 |
| `incompatible` | 319 ms | — | An incompatible control protocol showed focused `incompatible` help 386 ms after launch, with the validated `/ui/` browser fallback visible and no daemon launch | 0 |
| `locked` | 327 ms | — | A staged `locked` control state showed focused vault-locked instructions 378 ms after launch without starting a daemon | 0 |
| `draining` | 326 ms | — | A staged `draining` state showed focused draining guidance 374 ms after launch without starting a daemon | 0 |
| `dashboard-delayed` | 311 ms | — | A ready service with an unresponsive HTTP UI showed focused delayed-dashboard help 10,429 ms after launch, with a visible retry link and no daemon launch | 0 |
| `real-locked` | 325 ms | — | A real encrypted daemon restarted without a passphrase, reported ready in 301 ms and stayed locked; the native shell showed the focused CEREBRUM unlock field in 480 ms, with one daemon for 3 s | 1 |
| `disk-full` | 330 ms | — | A 64 MiB disposable disk image filled to ENOSPC showed focused `failed` help 380 ms after launch; one attempted launch left no daemon running and the data sentinel survived | 1 |

All sixteen runs passed the runner's marker, route, process-ownership,
launch-count and bounded-retry assertions. The `real-locked` fixture generated
its passphrase in memory, initialized a disposable vault through the isolated
daemon, then discarded the process and temporary home; no passphrase or
recovery key entered the evidence. The staged `locked` scenario separately
verifies the shell's native recovery view when SSCP reports `locked`.
The `disk-full` fixture used a disposable mounted ExFAT image and detached and
removed it after the run.

The earlier `dashboard-delayed` run reproduced a real shell bug: WebKit reports
the requested target URL before a slow navigation commits, so the previous
local-document check suppressed help forever. `2848269b` removes that
dependency; the shell now shows the focused 10-second recovery action without
starting another daemon.

This is a current-checkout rehearsal with unsigned disposable instrumentation,
not evidence for the signed installed candidate, the installed Dock icon, real
input or VoiceOver.

**Earlier fifteen-scenario recovery recheck (December 15, 2026).** The
post-merge `063f23c5` run recorded in
[raw results](mac-recovery-063f23c5.json) added `real-locked`; `7ffaf931` then
added the `disk-full` image case.

**Earlier fourteen-scenario recovery recheck (December 15, 2026).** The
pre-merge `2848269b` build recorded in
[raw results](mac-recovery-2848269b.json) covered the ten cases above plus
`incompatible`, `locked`, `draining` and the fixed `dashboard-delayed` path.

**Earlier ten-scenario recovery recheck (December 15, 2026).** The disposable
`6c076516` build recorded in
[raw results](mac-recovery-6c076516.json) added `stale-control`,
`interrupted-startup` and `version-skew` to the original seven scenarios.

**Earlier seven-scenario recovery recheck (December 15, 2026).** A disposable
unsigned `com.sage.recovery.profile` build from `4f55b708` on the same M5 Max,
128 GiB, macOS 27.2.1 (26B131) reran all seven
[`recovery-outage.mjs`](../../web/testdata/recovery-outage.mjs) scenarios.
The instrumented shell SHA-256 was
`932692f90b84de8ac62aa37600b731276c1109351378dad243dfb7eaff8fdc71`
and the bundled daemon was
`b58ddadd4a30af42e2490e91436befcb6cd150b5ca7b26e5700da423008ec7b0`.
[Raw results](mac-recovery-4f55b708.json) record the exact observer output:

| Scenario | Starting screen | Initial Explorer | Recovery observations | Shell launches |
| --- | ---: | ---: | --- | ---: |
| `automatic` | 422 ms | 624 ms | Help 110 ms after crash; Explorer 2,427 ms after crash | 2 |
| `stop` | 431 ms | 667 ms | Unavailable help 329 ms after SIGTERM; no restart for 3 s | 1 |
| `handoff` | 412 ms | 615 ms | Help 107 ms after crash; external replacement reached Explorer 393 ms after crash without a shell launch | 1 |
| `exhaust` | 423 ms | 614 ms | Help 121 / 137 / 128 ms; Explorer 2,422 / 4,489 / 8,546 ms across three retries; `exhausted` help 127 ms and no fifth launch for 9 s | 4 |
| `coordinated` | 430 ms | 625 ms | Settings returned 674 ms after Explorer; restart kept the same child with a new session generation; later crash help 128 ms and Explorer 2,447 ms | 2 |
| `dock-first` | 428 ms | 629 ms | Dock Stop showed unavailable help in 325 ms; Dock Start reached Explorer in 330 ms; 2 Dock launches | 0 |
| `shell-first` | 424 ms | 616 ms | Quit Dock App Only left the same child, session and Explorer view intact; 1 window launch, 0 Dock launches | 1 |

All seven runs passed the runner's marker, route, process-ownership, launch-count
and bounded-retry assertions.

**Earlier manual replacement baseline**: the following samples predate
automatic restart. The runner itself started the replacement in every case.

**December 13, 2026 · `44b40cd7`**, M5 Max, 128 GiB, macOS 27.2.1 (26B131),
arm64 preview 11.26.1. [Raw samples](mac-outage-44b40cd7.csv). Three
consecutive batches of 20 fresh homes. Cells are median / nearest-rank
p95 / maximum, in milliseconds. The first two columns of timings share
the same launch time. The last starts immediately before replacement.

| Batch | Starting screen | Initial Explorer | Loss to recovery help | Restart to Explorer |
| --- | ---: | ---: | ---: | ---: |
| 1 | 309 / 352 / 1,795 | 764 / 1,378 / 2,201 | 70 / 276 / 276 | 302 / 319 / 602 |
| 2 | 301 / 328 / 384 | 520.5 / 806 / 851 | 70.5 / 300 / 301 | 293 / 302 / 319 |
| 3 | 333 / 429 / 441 | 804.5 / 913 / 914 | 227 / 296 / 301 | 302 / 570 / 575 |

All 60 interruptions returned to Explorer. The very first launch took
1,795 ms to show the starting screen, above the 1,000 ms p95 target as
an individual sample. Keep first-launch timing separate in release testing.
SHA-256: shell `9f800164d6b01ffd9631e1378e016af58d2493f1f78c0270c9aa004125f09b88`;
daemon `93079f422983945050541932a13cb84d7176f62cd1ebcb51df527cff86eba4fa`.

### Matched domain navigation

Use the dedicated profiling app above, with the desktop visible. Each mode
starts a fresh home with the same bundled daemon and checkout UI. Run from
the repository root with `app` set to the profiling .app path:

```sh
(
  set -e
  for mode in navigation browser-navigation browser-navigation navigation navigation browser-navigation; do
    node web/testdata/atlas-native.mjs "$app" "$mode"
  done
) > navigation.jsonl
node web/testdata/atlas-navigation.mjs navigation.jsonl
```

**December 13, 2026** · same M5 Max and staged binaries at `4a86a18d`
as the idle test. WKWebView and visible Chromium 145.0.7632.6 both used
1180 × 768 at scale 2. Each fresh Explorer opened **Browse domains** and
closed it 25 times. Starting on an animation callback, the probe clicks
a visible control and waits for the first callback with the expected focus
and an unobstructed target: the filter on open, the original button on close.
Setup and first entry into Explorer are outside these timings.

[Raw timings](mac-navigation-4a86a18d.jsonl) are in execution order. Each
cell below shows nearest-rank p95 in ms: Mac / Chromium / paired difference.
Pair each action by repetition number within its batch before taking p95.
The evaluator fails if Mac p95 exceeds 100 ms or the difference exceeds
25 ms for either action in any batch.

| Batch | Open and focus filter | Close and return focus |
| --- | ---: | ---: |
| 1 | 18 / 9.4 / 13.5 | 18 / 8.9 / 10.5 |
| 2 | 18 / 9.3 / 9.9 | 18 / 8.8 / 13.1 |
| 3 | 18 / 9.0 / 10.7 | 18 / 10.2 / 10.8 |

The longest Mac response was 39 ms. Chromium's second open in batch 1
took 618.9 ms. This unexplained pause is retained in the comparison.
The result includes differences in engine scheduling. It cannot isolate
shell cost or establish physical input or display latency. Repeat with
representative data and real input on the installed release.

### First-run interaction

Run the dedicated build above with `startup` instead of a graph size:

```sh
node web/testdata/atlas-native.mjs "desktop/sage-shell/target/aarch64-apple-darwin/release/bundle/macos/SAGE Native Preview.app" startup
```

This mode keeps the dashboard entry page and real API responses. The runner
adds a [probe](../../web/testdata/atlas-startup.mjs) to a temporary UI copy.
It polls the fresh home's shell control socket every 10 ms until ready on
the expected origin. The setup bound starts at the **start of the preceding
poll** and ends when the runner receives confirmation that clicking **Start
my own SAGE** reached **Smart search**. This includes polling uncertainty
and the loopback report. The probe closes setup without installing a model,
clicks **Try v12**, then **Browse domains**. Each action requires a visible,
enabled target under its center point. Response times end on the first
animation callback with the expected control available; the last also
requires focus in the domain filter.

**December 13, 2026** · Same Mac and app hashes as the idle follow-up, Node
24.22.0, checkout UI at `e6b57a0f`. Three consecutive batches of 20 fresh
homes. [Raw observations](mac-startup-a1bd716e.csv). Each cell is median /
nearest-rank p95 in ms. The widest readiness observation was 13 ms.

| Batch | Launch to observed ready | Ready to setup response (upper bound) | Setup click | Open Explorer | Focus domain filter |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 393.5 / 431 | 396.5 / 424 | 9.5 / 12 | 17 / 20 | 48.5 / 58 |
| 2 | 401 / 465 | 405 / 439 | 10 / 15 | 17 / 19 | 49 / 58 |
| 3 | 359 / 398 | 403 / 416 | 8 / 12 | 17 / 18 | 40 / 53 |

This covers first-run setup and a fresh Explorer with synthetic DOM clicks.
It does not measure native input, display composition, returning users with
populated stores, or an installed release with embedded assets.

Separate 500-memory motion checks after the startup batches exposed one
unresolved four-second timeout waiting for the first surface draw. Two
subsequent runs completed (17 ms median draw gap, 18 ms maximum). A timeout
now reports visibility, Explorer mount, record count, canvas, alert and draw
state without including memory text. The startup results do not test that
surface.

### Guided local setup

```sh
node web/testdata/atlas-native.mjs "/path/to/Applications/SAGE Native Preview.app" guide
```

On December 13, 2026 the disposable installation described below ran
**Home → Try v12 → Quick tour → Open setup → On this computer → Cursor**.
The runner uses a new temporary project with a space in its name. It checks
review focus, enters the project path, saves through the dashboard and checks
the displayed receipt. **Done** must restore the Connect agent button and
the same filtered search. Before removing the temporary home and project,
the runner reads the generated `.cursor/mcp.json` and verifies the bundled
daemon path, MCP invocation, Cursor provider, isolated home and API origin.

The test used the checkout UI with the native probe. It did not run Cursor,
enroll an agent or test VoiceOver. First contact and access approval require
separate checks.

### First contact and pending review

```sh
node web/testdata/atlas-native.mjs "/path/to/Applications/SAGE Native Preview.app" browser-contact
node web/testdata/atlas-native.mjs "/path/to/Applications/SAGE Native Preview.app" contact
```

Both modes use a fresh project, the checkout UI and the bundled daemon.
After checking the generated Cursor configuration, the runner calls
`sage_inception` over stdio with the fixed bundled binary. It requires
`pending_review` and `approval_required`, then follows **Review pending
registrations** from the receipt. The full ID must match in the queue,
the review link and the Agents detail. The runner stops before approval.

On December 13, 2026 **browser-contact** passed in headless Chromium and
**contact** passed in the visible Mac profiling build at `4a86a18d`.
The native run matched the pending ID through Agents review. This does
not exercise Cursor itself, approval or subsequent activity.

### Approval and activity

```sh
node web/testdata/atlas-native.mjs "/path/to/Applications/SAGE Native Preview.app" browser-activity
node web/testdata/atlas-native.mjs "/path/to/Applications/SAGE Native Preview.app" activity
```

These modes continue from the pending review and approve only the test
identity inside the disposable profile. The runner checks the selected ID
before approval and on the active registration, waits for a baseline, and
starts a second stdio session. It checks the ID and readiness returned by
`sage_inception` before requesting a local `sage_recall`. **Check again** must
show newer activity for that same ID. This verifies a successful lookup,
not a nonempty result or attribution of the timestamp to a specific call.

On December 13, 2026 **browser-activity** passed in headless Chromium and
**activity** passed in a separate fresh profile on the same Mac build.
The native run verified the approved ID, baseline and subsequent activity
after a local lookup. Both use the bundled daemon and checkout UI. Keyboard
and VoiceOver in an installed release with embedded assets remain unverified.

### Returning to a committed task

```sh
node web/testdata/atlas-native.mjs "desktop/sage-shell/target/aarch64-apple-darwin/release/bundle/macos/SAGE Native Preview.app" returning
```

The first launch closes setup and submits two tasks through the dashboard
in the disposable home. The probe verifies each committed card before stopping
the shell and daemon. The second launch reuses that home and origin. It opens
Explorer from Home, waits for a draw on the attached map canvas and a clickable
record, then selects the older task. It follows **View source trail → Task
ownership**, checks the exact original task ID and Planned status, and verifies
that Back restores keyboard focus. No mock graph or ownership responses.

On the same M5 Max profiling build with the updated checkout UI, the final
smoke observed readiness within 252 ms of relaunch (11 ms observation width).
The map and record were available within 301 ms of daemon readiness, including
82 ms after **Try v12**. Source to ownership took 49 ms; Back took 32 ms.
This is a functional check with two tasks, not a latency percentile or a
measurement of a large installed store.

One additional 500-memory synthetic run timed out at the runner’s 45 s limit
without a report. The runner now records the last observed phase, page
visibility and draw count for this timeout. The final 500-memory run passed
including picking after motion. Neither timeout has a confirmed cause.

**Current-build synthetic recheck (December 15, 2026).** Ten further fresh
500-record runs against the disposable preview build (shell SHA-256
`32d880b119eea1c5c93cf3147256178c1143e41942ad1522a0d141492d650c22`,
daemon `4093bba62b600bc752825b5a5137b96a649d5925c1452381db6615a9f34095e9`)
all completed and picked `Finding 497`. Every phase reported a 17 ms median
draw gap; per-phase maxima were 17–20 ms with zero gaps over 25 or 100 ms.
The runner now includes the age of the last report in a timeout, and the
instrumented page sends a fixed two-second visibility/draw heartbeat so a
hidden or throttled WebView can be distinguished from a blocked main thread.
On timeout the runner reports whether the page reached the visibility gate,
whether the gate was released, the last workload phase and the most recent
page report. A heartbeat or visibility change cannot reset the phase age.
The 45-second watchdog still starts at launch, after helper compilation.
These observations narrow the search; a missing heartbeat alone cannot
distinguish a blocked page from a lost report.
[Raw summary](mac-atlas-500-heartbeat-3b3e679c.json) records the ten runs.
Follow-up harness fixes (`d6894a68`, covered by `scripts/cerebrum-shell.test.mjs`)
eliminated profile port-close, chunked-report, and hidden-`rAF` stalls in the
diagnostic runner itself.
This narrows current-build reproducibility but does not close the stall task
(`3e724134`): the runs are synthetic/source-UI evidence, not an installed
profile with a representative committed store, and no 4 s first-draw or
45 s no-report stall reproduced.

### Installed profiling build with 250 committed tasks

Pass the path to a disposable copy of the dedicated profiling build. Allow
several minutes for consensus; the measured relaunch starts after the last
commit and shutdown.

```sh
node web/testdata/atlas-native.mjs "/path/to/Applications/SAGE Native Preview.app" populated
```

This extends the two-task check to a full Explorer window. The probe files
the target first, then up to five submissions at a time across four more
domains. It checks each exact card and rejects duplicate IDs. It never
resubmits on a lost receipt. On relaunch, all 250 rows, an attached canvas
that drew the brain, and the oldest task must be present before inspection.
Only the population phase gets the longer timeout.

**December 13, 2026 · Apple M5 Max, macOS 27.2.1 · 5ead85ec**. A local
unsigned UDZO image was mounted read-only, the profiling app copied with
`ditto` to a temporary Applications directory and the image ejected.
The shell and daemon ran from that copy. The checkout UI with the probe
was served through `SAGE_UI_DIR`; this does not qualify embedded release
assets, a signed installation or a mixed production workload.

| Committed tasks | Launch to observed ready | Poll width | Ready to map upper bound | Try v12 to map | Source to ownership | Back |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 250 | 367 ms | 11 ms | 450 ms | 92 ms | 48 ms | 32 ms |

The inspector showed the original ID and Planned status; Back restored
focus. This is a single functional observation. Five separate synthetic
500-record runs on the earlier staged shell with the same checkout UI
did not reproduce the previous stalls. A sixth synthetic run from the
installed profile with UI at `5e48bc3c` also passed: median 17 ms, maximum
19 ms between draws, correct pick after simulated Reduce Motion. Draw gaps
do not measure presentation. The cause of the earlier timeouts remains open.

SHA-256: DMG `ab46fbb74f05d283acccf7bd6fdeb249c4d61af645331f553ff8f2d2a91b407f`;
shell `b0c1d4860d40b6ad0755344a506e50eb40f901e0caaf98d3e3b1b527b72e5a97`;
daemon `09264bae10add001a42c273d5e84623727e67762770b52c6eae1f770bf0e9813`.

## Matched WebKit and Chromium runs

Run these separately from the checkout on an idle Mac with the console unlocked, Swift available and Playwright Chromium installed:

```sh
node web/testdata/atlas-profile.mjs webkit
node web/testdata/atlas-profile.mjs chromium
```

The [runner](../../web/testdata/atlas-profile.mjs) serves the same [synthetic scenes](../../web/testdata/explorer-scene.mjs) and real Explorer modules on an ephemeral loopback port. Each size gets a fresh nonpersistent view. No live daemon or agent data is used. The [workload](../../web/testdata/atlas-profile.js) drives the UI from inside the page. It sends 60 synthetic drag steps, one per animation callback, with pointer capture stubbed because there is no native pointer stream. The older Playwright profile below uses actual browser mouse input instead.

**December 13, 2026 · Explorer at `0a5116a9`** · Apple M5 Max, macOS 27.2.1 (26B131), 1440 × 960 CSS pixels, scale 2. WKWebView 22625.2.8.11.9 used a 1600 × 770 canvas in an offscreen window on a display reporting a 120 Hz maximum. Headless Chromium 145.0.7632.6 used 1600 × 767. Each cell reports **p95 synchronous callback duration / p95 gap between surface draws**, in ms, for one window. WebKit timestamps here have whole-millisecond precision.

| Interaction | WebKit 250 | WebKit 500 | Chromium 250 | Chromium 500 |
| --- | ---: | ---: | ---: | ---: |
| Repeated link flow | 1 / 18 | 1 / 18 | 0.1 / 10.3 | 0.2 / 10.3 |
| Change selection | 1 / 19 | 1 / 18 | 0.2 / 10 | 0.2 / 10.3 |
| Auto-rotate | 2 / 19 | 3 / 18 | 0.7 / 15.1 | 0.7 / 16.6 |
| Pointer drag | 2 / 18 | 2 / 18 | 0.7 / 15.8 | 0.8 / 15.5 |
| Zoom after drag | 2 / 19 | 2 / 18 | 1.1 / 16.4 | 0.7 / 16.9 |
| Creation-time playback | 1 / 18 | 1 / 18 | 0.2 / 10.3 | 0.2 / 10.3 |

Median gaps were 17 ms in WebKit and 8.3–8.4 ms in Chromium. The largest gaps at 250 / 500 records were 19 / 24 ms and 18.6 / 18.4 ms respectively. No observed gap exceeded 25 ms. The per-run `ATLAS` JSON includes the sample count and `first`, the delay from the start of the sample window to entry into the first callback that draws the surface. This ranged from 4–17 ms in WebKit and 0.2–10.3 ms in Chromium. Repeating link flow was already running, so this does not measure input-to-paint latency.

Both sizes in both engines stopped rotating when dragged, advanced the creation-time slider, stopped drawing when idle, and redrew once for an arrow key after a simulated Reduce Motion change. A pointer at a painted position selected the expected record after motion. If the OS already requests reduced motion, the workload skips continuous animation and checks the static path only. A simulated preference change does not replace testing macOS Accessibility settings.

These measurements do **not** establish the [native shell frame pacing gate](../../docs/native-shell-quality-gates.md). The callbacks exclude asynchronous rasterization and display composition. The installed app still needs presented-frame measurements on a named machine.

## Earlier Chromium mouse profile

Run from the repository root on an idle machine with Playwright Chromium installed:

```sh
SAGE_ATLAS_PROFILE=1 node_modules/.bin/playwright test e2e/memory-explorer.spec.js --project=chromium --workers=1 -g 'atlas profile'
```

The fixture serves the explorer and its real brain mesh locally. The normal graph request is for 250 records. The second fixture deliberately returns 500 to stress the renderer. Each record links to earlier records at offsets 1, 4 and 11 where available. This exercises a dense point cloud with a few visible links per selection, not an all-to-all network.

### December 13, 2026

Headless Chromium 145.0.7632.6, viewport 1440 × 960, device scale 2, canvas 1600 × 764. Each row is one sample window. The first time is the 95th percentile of synchronous animation callback duration; the second is the 95th percentile of intervals between animation timestamps for frames drawing the surface. Both are milliseconds. The final column counts gaps over 25 ms across both sizes.

| Interaction | 250 records: callback / gap | 500 records: callback / gap | Gaps over 25 ms |
| --- | ---: | ---: | ---: |
| Repeated link flow | 0.1 / 10.3 | 0.2 / 10.3 | 0 |
| Change selection | 0.2 / 10.2 | 0.2 / 10.1 | 0 |
| Auto-rotate | 0.6 / 10.3 | 0.7 / 15.0 | 0 |
| Pointer drag | 0.6 / 10.3 | 0.7 / 10.3 | 0 |
| Zoom after drag | 1.1 / 16.7 | 0.7 / 15.2 | 1 (500 records) |
| Creation-time playback | 0.2 / 10.3 | 0.2 / 10.3 | 0 |

The initial baseline at `4ddfea3c` used the newest record throughout the camera tests and had no gaps above 25 ms. The final run also changes focus and therefore draws a different neighborhood. These short runs do not establish a speedup. The functional checks cover offscreen suspension, matching a painted point to a record, filtering without a selection change, and consistent travel for identical flicks at simulated 30, 60 and 120 Hz.

Callback time excludes asynchronous rasterization and display composition. Before switching the dashboard, repeat the interaction sequence in the installed Mac app on a Retina display. Record build, hardware, refresh rate and presented-frame intervals, then repeat with Reduce Motion and verify the camera settles and the selection remains accurate.
