<!-- Reconciled through SAGE v12.0.0-rc.10. Cite file:line when behavior is non-obvious. -->

# SAGE Local Engines and First-Run Setup Reference (v11)

**The v11 dashboard surface for standing up SAGE's optional local inference engines
and ChatGPT tunnel runtime without a terminal, plus the onboarding and recall-tuning
knobs, plus the embedder provenance column that ties each memory to the embedder
that produced it.**

Everything here is **off-consensus**: the reranker only reorders recall candidates,
onboarding is a per-node UI flag, recall tuning is a per-node preference, and the
`embedding_provider` stamp is an off-chain column on the SQLite mirror. None of it
touches chain state. Normal memory submission (which does reach consensus) is
documented in [`rest-api.md`](rest-api.md) and [`concepts/memory-lifecycle.md`](concepts/memory-lifecycle.md).

The reranker ships off by default (`internal/embedding/reranker_test.go`,
`TestResolveRerankerConfig_DefaultsOff`). Its relevance and latency depend on
the model, query and candidate set. The committed historical benchmark changed
query expansion and reranking together and does not establish the reranker's
isolated effect. See [benchmark evidence and the comparison plan](../../bench/REPRODUCIBILITY.md)
before drawing quality or performance conclusions.

All endpoints below live on the **dashboard listener** and normally use the
dashboard's cookie/session auth (`authMiddleware`), not the Ed25519 signed-request
scheme the `/v1/*` public API uses. The forgotten-passphrase recovery exception is
called out explicitly below; the immediate post-encryption acknowledgement remains
session-authenticated because enable issues that session. The managed semantic-
memory, managed-reranker, and managed-ChatGPT-tunnel **setup** endpoints additionally
sit behind a strict same-origin gate (see below).

---

## 1. First-run onboarding - `/v1/dashboard/settings/onboarding`

A single per-node preference flag (`onboarding_done`) drives the first-run wizard.
The dashboard shows the wizard until this is set, and only on an empty brain, so
upgrades of lived-in nodes never see it; Settings > Maintenance offers a
"run setup again" entry that ignores the flag (`web/onboarding_handler.go:8-11`).
Routes are registered at `web/handler.go:1469-1470`.

### `GET /v1/dashboard/settings/onboarding`

Reports whether onboarding has been completed or dismissed (`handleGetOnboarding`,
`web/onboarding_handler.go:15`).

**Response** (HTTP 200): `{"done": false}` on a fresh node or `{"done": true}`
after the wizard is completed or dismissed.

When the node has no preference store there is nowhere to remember a dismissal, so
the handler reports `done: true` rather than nag on every load
(`web/onboarding_handler.go:16-21`). When a preference store exists but its state
cannot be read, the handler returns HTTP 503 instead of falsely reporting that
first-run onboarding is complete.

### `POST /v1/dashboard/settings/onboarding`

Marks onboarding done (any close of the wizard) or un-done. Idempotent
(`handleSaveOnboarding`, `web/onboarding_handler.go:33`).

**Request:** `{"done": true}`
**Response** (HTTP 200): `{"done": true}`

Persists `onboarding_done` as `"1"` / `"0"` (`web/onboarding_handler.go:46-52`).
Returns HTTP 501 when the node has no preference store
(`web/onboarding_handler.go:42-44`).

### Browser wizard flow

`OnboardingWizard` in `web/static/js/app.js` is a router over existing setup
surfaces, not a second implementation of their security logic:

1. choose **Start my own SAGE** or **Join an existing SAGE network**;
2. configure semantic memory;
3. connect an AI tool;
4. skip sharing setup (the default) or show a shortcut to the existing
   Federation page on the final step. Neither choice changes existing access;
5. inspect real encryption/recovery status and open `SynapticLedger` when setup or
   backup is needed.

Same-chain node join and cross-chain federation are deliberately described as
different operations. Choosing sharing does not grant anything inside the wizard;
it routes to the existing federation permission surface, where pairing alone still
shares nothing. The join and ledger setup surfaces replace the onboarding dialog
while open so two modal dialogs are never exposed simultaneously. The same exclusive
return applies to semantic-memory, reranker, AI-tool, and ChatGPT setup. All of these
dialogs use the shared `useModalDialog` focus owner: focus enters the dialog, Tab and
Escape stay with the active modal, non-modal app branches become inert, and focus is
restored to a surviving opener or the returning onboarding dialog.

### Synaptic Ledger recovery and backup acknowledgement

`GET /v1/dashboard/settings/ledger` returns encryption status plus
`recovery_backup_confirmed`. The latter is an advisory preference only: a newly
generated vault resets it to `false`, and it becomes `true` only after the operator
explicitly confirms safe storage. Downloading or copying the key does not silently
mark it as backed up (`web/handler_ledger.go`, `SynapticLedger` in
`web/static/js/app.js`).

`POST /v1/dashboard/settings/ledger/recovery-key/confirm` stores that acknowledgement
without receiving a passphrase or recovery key. A successful enable-encryption
response establishes the dashboard session in the same response that turns auth on,
so confirmation remains behind ordinary cookie/session authentication without an
extra login ceremony. The state is never used for authorization or cryptographic
decisions (`web/handler.go`, `web/handler_ledger.go`).

`POST /v1/dashboard/settings/ledger/recover` remains the unauthenticated forgotten-
passphrase escape hatch because possession of the recovery key is the credential.
Before changing anything, SAGE verifies that the submitted key matches the current
vault's stored verification hash. A correctly formatted key from another SAGE is
rejected without creating a backup or rewriting the vault. The matching recovery
key resets access to the existing vault; it is not a portable copy of the node or
its memories (`internal/vault/vault.go`, `web/handler_ledger.go`).

### Portable memory backup and fresh-node import

`GET /v1/dashboard/export` streams active (non-deprecated) memories as JSONL.
Deprecated memories are audit-only and are deliberately excluded; import also skips
deprecated rows found in older backup files so a routine restore cannot make
forgotten content recallable again. An export with no active memories contains only
a versioned format marker, allowing Import to explain truthfully that there is
nothing to restore instead of guessing another JSONL format. The export is readable
plaintext even when the source Synaptic Ledger is encrypted, so CEREBRUM always shows the shared privacy
confirmation before downloading and labels the file unencrypted.

For `source: "sage-backup"` the preview includes a `restore` object with
`facts`, `inferences` and `observations` counts across all records to submit.
They sum to `total`. The `tasks_as_observations` count is a subset of observations,
not an additional category. Facts and inferences keep their type. Tasks and
other entries become observations; no board ownership, pickup or handoff is
recreated. A malformed JSON record in a recognized backup stops the preview
rather than offering a partial restore (`web/import.go`, `tryParseSAGEBackup`).

On app-v23 and later the importing actor submits new records to the original
domains, subject to current write permissions. Original authorship and votes
do not transfer. Records receive new IDs, re-enter consensus as proposals, and
bind a freshly computed SHA-256 content hash to the imported bytes. A receipt
can show pending votes; check the original domain in the active inventory
before retrying (`web/import.go`, `handleImportPreview` and `runImport`).

This is intentionally described as a **memory backup**, not a complete node backup.
It does not contain trusted connections, synchronization groups, RBAC grants, AI-tool
credentials, node preferences, or full chain history. Those boundaries are rendered
in both Settings → Maintenance and the Import page.

---

## 2. Recall tuning - `/v1/dashboard/settings/recall`

Two per-node preferences tune the recall path the MCP `sage_turn` / `sage_recall`
tools read: `recall_top_k` and `recall_min_confidence`. Routes at
`web/handler.go:1463-1464`.

### `GET /v1/dashboard/settings/recall`

Returns the current values (`handleGetRecallSettings`, `web/handler.go:5694`).

**Response** (HTTP 200): `{"top_k": 5, "min_confidence": 70}`

Defaults when unset: `top_k` = 5, `min_confidence` = 70 percent
(`web/handler.go`, `handleGetRecallSettings`). The 70% floor admits facts and
observations whose effective confidence remains at least 0.70; it excludes
the base 0.60 inference tier and observations that have decayed below 0.70.
The query floor applies before the top-K trim. `sage_recall` discloses the
applied `confidence_floor`; a caller may explicitly lower `min_confidence`
to inspect lower-confidence results within the same authorization scope
(`api/rest/memory_handler.go`, `setFilterInfo`; `internal/mcp/tools.go`,
`confidenceFloorDisclosure`; `internal/store/sqlite.go`, `QuerySimilar`).

### `POST /v1/dashboard/settings/recall`

Saves both values, **clamped** (`handleSaveRecallSettings`, `web/handler.go:5744`).

**Request:** `{"top_k": 10, "min_confidence": 75}`
**Response** (HTTP 200): `{"ok": true, "top_k": 10, "min_confidence": 75}`

Both responses also include `warning`: an empty string when no standard score
is excluded, otherwise a description of the scores below the minimum.
For a conditional save, include `"expected": {"top_k": 5, "min_confidence": 70}`
with the two values last read. The node checks the pair and writes both settings
in one transaction. A mismatch returns HTTP 409 without changing either value.
Omitting `expected` preserves unconditional saves for older clients.

**Clamp bounds** (`web/handler.go`, `handleSaveRecallSettings`):

| Field | Min | Max | Why |
|-------|-----|-----|-----|
| `top_k` | 3 | 20 | The floor of 3 keeps recall from being starved into uselessness; k tops out at 20 because with the reranker on, high k stays sharp (over-sample + re-score). |
| `min_confidence` | 50 | 100 | Floor 50 is low enough to include inferences (0.60+) and the documented 70% default; the old floor of 85 made the default unrepresentable the moment anyone pressed Save. |

> This clamp is a **dashboard-only** control. It does not gate the `top_k` /
> `min_confidence` fields on the SDK / REST query endpoints (`POST /v1/memory/query`
> and friends), which pass those values through unclamped (`api/rest/memory_handler.go`).

---

## 3. Managed semantic-memory setup - `/v1/dashboard/embeddings/*` (v11.0.2)

Smart-memory setup follows the same no-terminal pattern as the managed reranker.
The dashboard starts from `EmbeddingsSetupModal` (`web/static/js/app.js`), but the
long-running work is server-side:

1. install a pinned Ollama runtime under `~/.sage/ollama`;
2. spawn or adopt `ollama serve` on `127.0.0.1:11434`;
3. pull `nomic-embed-text` through Ollama;
4. re-embed existing memories as a background node job;
5. switch SAGE to the Ollama embedder and restart when needed.

Routes are registered by `RegisterEmbeddingsRoutes` (`web/embeddings_handler.go`).
The subprocess/download endpoints (`install-ollama`, `start-ollama`, `pull-model`)
carry `authMiddleware` plus `wizardSecurityGate`; status, check, re-embed,
recover/deprecate, and enable remain dashboard-authenticated routes. The gate matters
because these endpoints download a runtime and spawn a local subprocess; a cross-origin
browser tab must not be able to drive them.

### `GET /v1/dashboard/embeddings/status`

Reports the active embedder, migration counts, and managed-Ollama setup state
(`handleEmbeddingsStatus`, `web/embeddings_handler.go:80`):

```json
{
  "provider": "hash",
  "is_semantic": false,
  "model": "nomic-embed-text",
  "dimension": 768,
  "ollama_running": false,
  "model_available": false,
  "ollama_binary_found": false,
  "ollama_engine_installed": false,
  "ollama_install_supported": true,
  "ollama_engine_bytes": 129037451,
  "ollama_installing": false,
  "ollama_pulling": false,
  "ollama_model_done": 0,
  "ollama_model_total": 0,
  "ollama_pull_status": "",
  "ollama_url": "http://127.0.0.1:11434",
  "total_memories": 6948,
  "need_reembed": 6948,
  "on_ollama": 0,
  "on_hash": 0,
  "unreadable": 0,
  "errored": 0,
  "vault_locked": false
}
```

`ollama_running` is a live `/api/tags` probe, not a pid check. `model_available`
requires a real embedding probe through the Ollama API and a 768-dimensional vector,
so the UI does not declare setup complete merely because `/api/tags` listed a model.
`on_hash` includes the default `hash` stamp and custom dimensions such as
`hash:64`. This count is for display. Recall still matches the exact vector
space. `need_reembed` counts active rows outside the target space, including
hash vectors and legacy blank provenance. Skipped and errored rows have
separate counts.

### `POST /v1/dashboard/embeddings/provider`

Selects the active embedding mode with `{"provider":"ollama"}` or
`{"provider":"hash"}` and performs the same controlled restart used by the setup
flow. Ollama must be healthy and have `nomic-embed-text` ready before it can be
selected. The node automatically migrates every non-matching active row to the
selected provider after startup/unlock. The Ollama setup wizard activates the new
provider first, then migrates in the background: vector recall filters candidates to
the exact active vector-space stamp, so results can be temporarily incomplete but
never compare hash and Ollama vectors. New writes immediately use the selected space,
so migration converges even while MCP agents remain active.

### `POST /v1/dashboard/embeddings/install-ollama`

Streams the pinned Ollama runtime download and extraction. `internal/ollamad`
maps supported platforms to official `ollama/ollama` release assets, pinned by
asset name, exact size, and sha256 digest (`internal/ollamad/install.go`). The
installer refuses oversized, truncated, checksum-mismatched, or binary-missing
archives before the runtime becomes active.

### `POST /v1/dashboard/embeddings/start-ollama`

Spawns or adopts `ollama serve` and waits until `GET /api/tags` answers. On success
it persists `ollama_managed=1` and `ollama_url`, so node boot re-starts/adopts the
managed runtime. The node then probes it every 30 seconds and automatically
restarts it after a crash, so the persisted managed choice cannot silently decay
into an offline Smart Memory state (`cmd/sage-gui/node.go`).

**Response** (HTTP 200): `{"ok": true, "url": "http://127.0.0.1:11434"}`.

### `POST /v1/dashboard/embeddings/pull-model`

Pulls `nomic-embed-text` through the running Ollama API. This is readiness-gated:
the handler returns success only after `ModelReady` can generate a 768-dimensional
embedding (`internal/ollamad/ollamad.go`). Unlike the runtime archive, the model is
pulled by Ollama tag through Ollama's registry protocol; SAGE verifies the runtime
asset itself, but delegates model integrity/storage semantics to Ollama.

### Offline pack provisioning (v12)

`internal/offlinepack` and `sage-gui models provision-offline` stage the same
managed runtimes and pinned weights from local files without making network
requests:

```sh
sage-gui models provision-offline --dir /Volumes/SAGE-Offline-Pack
```

The v12 macOS pack uses the Apple Silicon `arm64` pinned Ollama runtime archive,
the `arm64` pinned llama.cpp archive, `nomic-embed-text.gguf` (274,290,656 bytes,
SHA-256 `970aa74c…`), and `bge-reranker-v2-m3-Q8_0.gguf` (635,676,416 bytes,
SHA-256 `a43c7c9b…`). Explicit `--ollama-runtime`, `--embedding-model`,
`--reranker-runtime`, and `--reranker-model` flags are available instead.

The native shell can run this without a terminal. Put those four files in
`<SAGE_HOME>/offline-pack` (normally `~/.sage/offline-pack`). Before the first
daemon launch, the shell runs the bundled daemon's
`models provision-offline --dir <SAGE_HOME>/offline-pack` command and writes
`<SAGE_HOME>/offline-pack.installed` with a file fingerprint only after success.
Subsequent launches skip an unchanged pack; changing the pack retries
provisioning. A matching marker is also skipped only while the installed
managed binary paths, Ollama blob and manifest, and pinned model sizes are
intact; deleting or truncating an installed output retries the local-pack
install and replaces an unusable runtime binary. A failure is logged to
`logs/sage.log` and SAGE still launches in hash mode so the node is not bricked
by a bad pack.

On macOS, the app menu also offers **Install Offline Model Pack…**. The native
folder picker records the selected absolute folder in
`<SAGE_HOME>/offline-pack.path` without copying the large files. After the user
restarts SAGE from **Settings → Maintenance**, or starts a stopped node, both the
daemon startup path and the native shell resolve that folder (the fixed
`offline-pack` directory takes precedence when both exist) and verify the four
pinned artifacts before installing anything. The selected folder is never
modified.

All four paths are validated before any mutation, the SAGE instance lock must be
free, and every artifact is verified against its pinned size and SHA-256 before
installation. The embedding import starts a private ephemeral loopback Ollama
server against the managed model directory, runs local `ollama create`, verifies a
768-dimensional embedding, and stops that server again. The reranker model is
copied to an adjacent temporary file and atomically renamed only after full
verification. No download path is invoked.

To turn the four exact files for the host architecture into a transferable pack,
run:

```sh
scripts/package-macos-offline-pack.sh v12.0.0-rc.10 /path/to/four-artifacts /path/to/output
```

The v12 builder supports Apple Silicon `arm64` only and rejects `x86_64` or a
non-arm64 host. It rejects missing or extra source files, builds `sage-gui` from
the current checkout unless `SAGE_GUI_BIN` is supplied, and runs the production
offline provisioning path with network sinkholes before writing anything. The
output is `SAGE-Offline-Model-Pack-v<version>-macOS-arm64.tar.gz` plus an outer
`.sha256`. The archive contains one top-level folder with the four pinned files,
`MANIFEST.json`, and inner `SHA256SUMS`; extracting that folder and selecting it
from **Install Offline Model Pack…** uses the same normal provisioning path.
Packaging never downloads artifacts and verifies the host architecture through
`models provision-offline`. Intel Macs and Apple Silicon Macs below macOS 26
remain on v11; v12 does not build or accept the retired `x86_64` pack.

The builder and distribution verifier share
`scripts/macos-offline-pack-pins.json`, which records the exact four artifact
names, byte sizes, and SHA-256 values for both `arm64` and `x86_64`.
`scripts/offline-pack-pins.test.mjs` keeps those values aligned with the Go
provisioning constants. To verify a transferred archive before use, without
extracting it:

```sh
scripts/verify-macos-offline-pack.sh v12.0.0-rc.10 arm64 \
  /path/to/SAGE-Offline-Model-Pack-v12.0.0-rc.10-macOS-arm64.tar.gz
```

The v12 verifier accepts `arm64` only and rejects `x86_64`. It checks the
adjacent outer `.sha256` first, then reads the `.tar.gz`
as a stream. It rejects unsafe paths, AppleDouble metadata, links, and duplicate,
nested, missing, or unexpected members; verifies the inner `SHA256SUMS`; checks
the manifest version, architecture, and exact file list; and compares all four
artifacts with the shared pins. Verification does not execute the archived
binaries.

After provisioning, Smart memory and Reranker setup in the app see the installed
engine and model, start the managed loopback runtimes, and skip both downloads.
When an explicit plain-HTTP loopback URL is configured for Ollama embeddings or
the `llamacpp` reranker, the managed sidecar binds/adopts that URL's port instead
of the default `11434` or `8082`; switching Smart memory on persists the exact
managed manager URL. This lets isolated profiles coexist with other local model
services. `scripts/native-shell-macos-offline-smoke.sh` accepts
`SAGE_OFFLINE_PACK_DIR` to exercise this complete path under the macOS Seatbelt
offline profile.
The offline pack is not embedded in the DMG yet, and the menu picker has not
been qualified on an installed signed app, so v12/09 still requires packaging
and installed UI acceptance, signed installed arm64 acceptance, and
kernel-level WebKit egress containment. The harness attributes WebKit XPC
services through LaunchServices and periodically samples their internet
sockets alongside the shell, daemon and managed models.

### Streaming protocol

`install-ollama` and `pull-model` both stream `text/plain` lines:

| Line | Meaning |
|------|---------|
| `progress: <done> <total>` | Bytes so far and total, when available. |
| `status: <message>` | Ollama pull status text. |
| `done: 0` | Success terminator. |
| `error: <message>` followed by `done: 1` | Failure. |

The long-running install/pull contexts are detached from the browser request, so a
closed tab does not cancel the node-side work. A later request attaches to the
in-flight operation and streams the manager's current progress instead of failing
with "already in progress".

---

## 4. Reranker configuration - `/v1/dashboard/settings/reranker`

The optional cross-encoder reranker refines the top-K after hybrid recall
(BM25 + vector via RRF). It is off by default and off-consensus. These endpoints
configure a **bring-your-own** reranker endpoint; the **managed sidecar** flow
(section 5) drives the same store hot-swap but downloads the engine itself.
Routes at `web/handler.go:1465-1466`. The reranker is hot-swapped LIVE on the recall
path via `SetReranker` (no restart) and persisted to preferences so it survives a
restart independent of the `SAGE_RERANK_*` env vars (`web/handler_reranker.go:63-65`).

### `GET /v1/dashboard/settings/reranker`

Returns the current reranker configuration (`handleGetReranker`,
`web/handler_reranker.go:34`). It reports the live store state, then lets persisted
preferences override it.

**Response** (HTTP 200):
```json
{"enabled": false, "url": "", "model": "BAAI/bge-reranker-v2-m3", "kind": "llamacpp"}
```

### `POST /v1/dashboard/settings/reranker`

Enables/disables and configures the reranker (`handleSaveReranker`,
`web/handler_reranker.go:67`).

**Request:**
```json
{"enabled": true, "url": "http://localhost:8081", "model": "BAAI/bge-reranker-v2-m3", "kind": "tei"}
```

| Field | Meaning |
|-------|---------|
| `enabled` | Turn the reranker on/off. When true, `url` is required (`web/handler_reranker.go:75-78`). |
| `url` | The reranker endpoint. |
| `model` | Informational model id; defaults to `BAAI/bge-reranker-v2-m3`. |
| `kind` | **v11 field.** Endpoint dialect: `"tei"` (default) or `"llamacpp"` (the managed sidecar). Settings keeps llama.cpp for the current managed server and defaults to TEI elsewhere (`web/handler_reranker.go:24-29`). |

**The `kind` field** selects which wire dialect the reranker HTTP client speaks (see
section 7). For other endpoints, an unknown or omitted value selects TEI. It is lower-cased and trimmed
before use (`web/handler_reranker.go:93`).

**Verify-on-enable (v11):** when `enabled` is true, the handler probes the URL with a
trivial rerank call **before** accepting the change (`web/handler_reranker.go:120-140`).
A URL that does not answer is rejected with HTTP 400
(`"reranker not reachable at that URL: ..."`) rather than left silently "On" while
every recall falls back to RRF ordering. Turning the reranker **off** never probes.

**Response** (HTTP 200): the accepted view, e.g.
`{"enabled": true, "url": "http://localhost:8081", "model": "BAAI/bge-reranker-v2-m3", "kind": "tei"}`.

**Managed server:** Saving its current address while enabled keeps the managed
flag and llama.cpp dialect. A trailing slash or equivalent localhost address works
too. Disabling it (even with the same URL) or switching endpoints stops the old
process before changing the active settings. A failed stop returns HTTP 502
without discarding ownership. HTTP 503 means the app could not read ownership or verify the managed process.
A simultaneous settings save, setup start or setup stop returns HTTP 409; wait
for the pending change to finish before retrying (`web/handler_reranker.go:85-164`,
`beginRerankerChange`, `web/reranker_setup_handler.go:211`).

### `POST /v1/dashboard/settings/reranker/test`

Probes a candidate endpoint with a trivial rerank call so the operator can validate a
URL before enabling it. Does NOT touch the live reranker (`handleTestReranker`,
`web/handler_reranker.go:192`).

**Request:** `{"url": "http://localhost:8081", "model": "..."}`
**Response** (HTTP 200): `{"ok": true}` or `{"ok": false, "error": "..."}`

### `GET /v1/dashboard/settings/reranker/detect` (v11)

Probes the conventional local reranker address so the dashboard can pre-fill the URL
field instead of presenting a blank one (`handleDetectReranker`,
`web/handler_reranker.go:175`). The candidate list is a **fixed** loopback set
(`http://localhost:8081`, `http://127.0.0.1:8081`) - no caller-supplied URL is
accepted, so this is a convenience probe, not an SSRF surface. Both `localhost` and
`127.0.0.1` are tried in case `localhost` resolves to `::1` while the reranker binds
IPv4 only.

**Response** (HTTP 200): `{"found": true, "url": "http://localhost:8081"}` or `{"found": false}`

> Port note: the **detect** probe targets `8081` (the bring-your-own TEI convention).
> The **managed** sidecar (section 5) binds `8082` deliberately, to stay out of a
> hand-run TEI server's way (`internal/rerankd/rerankd.go:39-42`).

---

## 5. Managed reranker setup - `/v1/dashboard/reranker/setup/*` (v11)

Ollama-style guided setup: SAGE downloads a pinned llama.cpp engine and a pinned GGUF
model itself, then spawns and manages the process - no package manager, no sudo, no
terminal. Routes are registered by `RegisterRerankerSetupRoutes`
(`web/reranker_setup_handler.go:38-44`). The frontend contract to the manager is the
`RerankdManager` interface (`web/reranker_setup_handler.go:18-34`); a nil manager
means the feature is unavailable on this node and every endpoint returns
`{"available": false}` or HTTP 501.

> **Host compatibility.** The managed engine is a prebuilt llama.cpp binary, and the
> pinned `linux/arm64` asset is compiled on a newer base than the `amd64` one. On an
> older-glibc arm64 host — notably a Jetson on JetPack 6 / Ubuntu 22.04 — that binary
> downloads and sha256-verifies, but the dynamic loader cannot run it (`GLIBC_2.38` /
> `GLIBCXX_3.4.32` not found). The install now **preflights the engine** after extraction:
> on such a host it fails with the loader's own reason instead of reporting success over an
> engine that never starts, and points at the bring-your-own path — run your own
> `llama-server` and set `SAGE_RERANK_ENABLED=1`, `SAGE_RERANK_KIND=llamacpp`, and
> `SAGE_RERANK_URL` (section 4). A non-loader failure (an unrecognized flag, a timeout) is
> not treated as an incompatibility, so a good install is never blocked on an ambiguous signal.

**Auth:** these routes carry `authMiddleware` **plus** a strict same-origin gate
(`wizardSecurityGate`, `web/handler.go:1915`, `web/handler.go:1449-1450`). Because setup
downloads and `chmod`s a binary and spawns `llama-server` as a subprocess, the same
gate the ChatGPT / federation / network-join wizards use rejects any request whose
`Origin` / `Sec-Fetch-Site` is not local, independent of cookie or session state - a
cross-origin tab must never be able to drive subprocess execution.

### `GET /v1/dashboard/reranker/setup/status`

Drives the guided flow: which of engine / model / process are already in place, plus
the OS so the frontend shows the right guidance (`handleRerankerSetupStatus`,
`web/reranker_setup_handler.go:50`).

**Response** (HTTP 200) when available:
```json
{
  "available": true,
  "os": "darwin",
  "binary_found": true,
  "binary_path": "/Users/you/.sage/llama.cpp/llama-server",
  "engine_installed": true,
  "install_supported": true,
  "engine_bytes": 11138009,
  "model_name": "bge-reranker-v2-m3 (Q8_0)",
  "model_bytes": 635676416,
  "model_ready": true,
  "downloading": false,
  "installing": false,
  "running": true,
  "url": "http://127.0.0.1:8082",
  "managed": true
}
```

`binary_found` reflects any usable `llama-server` (managed install, PATH, or the usual
brew/`/usr/local` prefixes; `internal/rerankd/rerankd.go:91-109`); `engine_installed`
is specifically the **managed** engine. `install_supported` is false on platforms with
no pinned release asset (the UI then falls back to manual-install guidance).
`running` is a live rerank **probe** of the port, not a pid check.

### `POST /v1/dashboard/reranker/setup/install-engine`

Streams the pinned llama.cpp release download + extract (`handleRerankerSetupInstallEngine`,
`web/reranker_setup_handler.go:84`).

### `POST /v1/dashboard/reranker/setup/download`

Streams the pinned GGUF model download (`handleRerankerSetupDownload`,
`web/reranker_setup_handler.go:126`). A download detached from a closed tab keeps
running; a reopened tab **attaches** to the live download and streams its progress
rather than failing the retry with "already in progress"
(`web/reranker_setup_handler.go:148-151`, `streamRerankerDownloadProgress` at :182).

**Streaming progress protocol (both endpoints):** `Content-Type: text/plain`, one
`key: value\n` line per event, flushed as it happens (`web/reranker_setup_handler.go:101`,
`:143`). The dashboard server's 15s write deadline is cleared for these minutes-long
streams (`:99`, `:141`).

| Line | Meaning |
|------|---------|
| `progress: <done> <total>` | Bytes so far and total, throttled to ~4 lines/sec (`:107-111`, `:159-163`). |
| `done: 0` | Success terminator (`:118`, `:176`). |
| `error: <message>` followed by `done: 1` | Failure (`:114-116`, `:172-174`). |

This is the same `text/plain` "key: value" shape the embeddings pull-model flow uses.
Both downloads are detached from the request context, so a dropped browser tab does
not abort a 600MB download at 95% (`:103`, `:153`).

### `POST /v1/dashboard/reranker/setup/start`

Spawns (or adopts) the sidecar, waits for it to come healthy, then enables + persists
the reranker in **llama.cpp dialect** so it survives restarts
(`handleRerankerSetupStart`, `web/reranker_setup_handler.go:240`). `Start` blocks up
to 150s while the sidecar loads the model, so the write deadline is pushed just past
that budget (`:258`).

**Response** (HTTP 200): `{"ok": true, "url": "http://127.0.0.1:8082"}`; HTTP 502 if
the sidecar does not come up, or HTTP 409 if a change is in progress.

On success it persists `reranker_enabled=1`, `reranker_url`, `reranker_model`,
`reranker_kind=llamacpp`, and `reranker_managed=1` (`:274-280`) so node boot
re-starts the managed sidecar.

### `POST /v1/dashboard/reranker/setup/stop`

The handler stops the managed process first. On success it detaches the live
reranker and saves `reranker_enabled=0` and `reranker_managed=0`. If shutdown
fails, HTTP 502 leaves the active and saved settings in place. HTTP 409 means
another change (including startup at boot) is in progress (`handleRerankerSetupStop`, `web/reranker_setup_handler.go:285`).

**Response** (HTTP 200): `{"ok": true}`

---

## 6. Managed ChatGPT tunnel setup - `/v1/dashboard/chatgpt-tunnel/*` (v11.4.11)

The ChatGPT MCP setup flow is now a CEREBRUM-managed tunnel-client runtime: the
user stays in the dashboard, opens the OpenAI / ChatGPT browser tabs requested by
the wizard, pastes the tunnel id plus runtime API key, then clicks one button. SAGE
downloads the pinned OpenAI `tunnel-client` if needed, writes the profile, starts
the client in the background, and surfaces the final connector URL. Routes are
registered by `RegisterChatGPTTunnelRoutes` (`web/chatgpt_tunnel_handler.go:30-35`)
inside the same `wizardSecurityGate` group as the ChatGPT wizard
(`web/handler.go:1915`).

**Auth:** these routes carry dashboard auth plus the strict same-origin wizard gate.
They download a binary and spawn a subprocess, so a cross-origin browser tab must
not be able to drive them even if it can send cookies.

### `GET /v1/dashboard/chatgpt-tunnel/status`

Reports whether the local tunnel-client is supported, installed, running, and where
its generated files live (`handleChatGPTTunnelStatus`,
`web/chatgpt_tunnel_handler.go:38-59`).

**Response** (HTTP 200):
```json
{
  "available": true,
  "binary_found": true,
  "binary_path": "/Users/you/.sage/tunnel-client/tunnel-client",
  "engine_installed": true,
  "install_supported": true,
  "engine_bytes": 7100022,
  "installing": false,
  "running": true,
  "url": "http://127.0.0.1:8081",
  "ui_url": "http://127.0.0.1:8081/ui",
  "profile": "sage-chatgpt",
  "profile_path": "/Users/you/.sage/tunnel-client-profiles/sage-chatgpt.yaml",
  "health_port_free": false,
  "mcp_command": "\"/Applications/SAGE.app/Contents/MacOS/sage-gui\" mcp"
}
```

The example above shows the v11 bundle path. The v12 production bundle keeps the
same MCP command shape but moves the daemon leaf to
`/Applications/SAGE.app/Contents/Resources/binaries/sage-gui`; SAGE derives the
command from the running executable rather than hardcoding either layout.

`running` is a live health probe, not a pid-only check. `ui_url` deliberately uses
`127.0.0.1:8081`, so it does not collide with SAGE's dashboard on port 8080.

### `POST /v1/dashboard/chatgpt-tunnel/setup`

The one-click setup path (`handleChatGPTTunnelSetup`,
`web/chatgpt_tunnel_handler.go:109-190`). It validates the tunnel id and runtime
API key, installs the client when missing, writes the profile, starts the process,
and streams progress back to the browser.

**Request:**
```json
{"tunnel_id": "tun_...", "api_key": "<paste-runtime-api-key-here>", "profile": "sage-chatgpt"}
```

`profile` is optional and defaults to `sage-chatgpt`. The API key is required for
process startup but is never written to preferences or the profile. The generated
profile references `env:CONTROL_PLANE_API_KEY` instead
(`internal/tunnelclientd/manager.go:417-433`), and `Start` injects that environment
variable only into the child process (`internal/tunnelclientd/manager.go:301-309`).

**Streaming protocol:** `Content-Type: text/plain`, one line per event, flushed as
it happens (`web/chatgpt_tunnel_handler.go:193-215`).

| Line | Meaning |
|------|---------|
| `status: <message>` | Human-readable setup phase. |
| `progress: <done> <total>` | Download bytes so far and total, when available. |
| `url: <https-url>` | Connector URL to paste into ChatGPT. |
| `done: 0` | Success terminator. |
| `error: <message>` followed by `done: 1` | Failure. |

### Diagnostic endpoints

`POST /v1/dashboard/chatgpt-tunnel/install`,
`POST /v1/dashboard/chatgpt-tunnel/start`, and
`POST /v1/dashboard/chatgpt-tunnel/stop` remain available for diagnostics and
advanced recovery (`web/chatgpt_tunnel_handler.go:61-107`, `:217-275`). The wizard
uses `/setup` for the normal path.

### Runtime manager behavior (`internal/tunnelclientd`)

SAGE does **not** require a globally installed `tunnel-client` and does not assume
anything is on `$PATH`. `internal/tunnelclientd` downloads pinned OpenAI
`tunnel-client` v0.0.10 release assets for supported OS/arch pairs, verifies each
asset by sha256 before install, and stores the binary under
`~/.sage/tunnel-client` (`internal/tunnelclientd/manager.go:25-48`,
`:142-210`).

`Start` launches `tunnel-client run --profile-file <profile>` with `exec.Command`
and no terminal window. stdout/stderr go to `~/.sage/tunnel-client.log`, the health
UI binds `127.0.0.1:8081`, and readiness is confirmed before the handler reports
success (`internal/tunnelclientd/manager.go:264-348`). Stop targets only the managed
process/pidfile path and cleans up process-group children on Unix.

---

## 7. Internals: the managed reranker sidecar (`internal/rerankd`)

Package `rerankd` manages SAGE's optional reranker sidecar: a llama.cpp `llama-server`
process serving `bge-reranker-v2-m3` on loopback (`internal/rerankd/rerankd.go:1-7`).
Ollama has no rerank endpoint (the upstream PR died unmerged), so SAGE bundles
llama.cpp "the same way as Ollama": detect the binary (guide/perform the install when
missing), download a pinned GGUF once, then spawn and manage the process. Everything
runs locally; nothing leaves the machine.

### Pinned, checksum-verified assets

- **Model:** `bge-reranker-v2-m3-Q8_0.gguf`, pinned URL + `sha256` +
  `ModelSizeBytes` = 635676416 (`internal/rerankd/rerankd.go:31-37`). The download
  hashes as it writes, aborts early if the stream runs past the pinned size, and
  refuses to install on a size or checksum mismatch, then does an atomic rename
  (`rerankd.go:190-234`).
- **Engine:** the official `ggml-org/llama.cpp` GitHub release, pinned to a single
  build tag `b9870` (`internal/rerankd/install.go:27`), with a per-platform
  `{name, sha256, size, format}` table (`install.go:38-45`, six GOOS/GOARCH targets).
  `InstallEngine` buffers the (~11-17MB) archive in memory while hashing so the
  `sha256` is verified **before any byte touches disk** (`install.go:145-176`), then
  extracts into a temp dir and atomically moves it into place.
- **Archive-bomb guard:** total decompressed output is capped at 512MB
  (`install.go:47-49`); the extractor flattens every file to its basename
  (sidestepping path traversal) and materializes only intra-archive symlinks whose
  target is a regular file from the same archive, needed for the dylib soname chain
  (`install.go:210-300`).
- **Rosetta correctness (v11 bridge/preview only):** an amd64 SAGE binary translated by Rosetta on Apple Silicon
  fetches the **native arm64** engine (the child process is separate and the arm64
  build is the one with Metal), via `effectiveArch()`
  (`internal/rerankd/install_arch_darwin.go:14`).

### Adopt-not-respawn (the port is the source of truth)

A daemon restart via `syscall.Exec` can leave the local server running.
SAGE adopts a listener that returns a score for the test document at
`/v1/rerank` (`Probe`, `rerankd.go:256`). A new server has to pass both `/health` and the same ranking
probe before setup succeeds (`Start`, `rerankd.go:278`). The
default address is `127.0.0.1:8082`.

Stop waits for the child to exit. For an adopted server it checks the saved
PID against the process name before signaling, then waits for that process
to disappear. If the five-second grace period expires, the manager remembers
the retiring process. Start cannot adopt it while it drains
(`stopLocked`, `internal/rerankd/rerankd.go:430`). On Unix the process name check is in
`pidIsLlamaServer` (`internal/rerankd/rerankd_unix.go:33`).

### Secret hygiene

The third-party binary is handed a sanitized environment: every `SAGE_*` variable is
stripped so the vault passphrase (`SAGE_PASSPHRASE`) and embedding key never reach a
separate, network-listening process where they'd surface in `/proc/<pid>/environ` or a
crash dump. Every platform-critical var (PATH, HOME, TMPDIR, ...) is preserved
(`rerankd.go:329-343`). The sidecar is launched with the documented cross-encoder trio
`--embedding --pooling rank --rerank` (`rerankd.go:318-325`).

### The llama.cpp rerank dialect (beside TEI)

The reranker HTTP client (`internal/embedding/reranker.go`) speaks two dialects,
selected by `kind`:

| Dialect | Constant | Path | Request | Response |
|---------|----------|------|---------|----------|
| TEI (default) | `RerankKindTEI` = `"tei"` | `POST /rerank` | `{query, texts}` | `[{index, score}]` |
| llama.cpp | `RerankKindLlamaCpp` = `"llamacpp"` | `POST /v1/rerank` | `{model, query, documents}` | `{results: [{index, relevance_score}]}` |

Constants at `internal/embedding/reranker.go:41-44`; the request/response structs at
`:89-111`; dialect branch at `:127-130` (request) and `:162-172` (response decode).
TEI is the default so operators can drop in HuggingFace text-embeddings-inference (or
any TEI-compatible server) with no SAGE-specific adapter; llama.cpp is the dialect the
**managed** sidecar uses, since Ollama has no rerank endpoint. `BuildReranker` returns
`nil` when disabled or URL-less, which the store treats as "skip the rerank pass"
(`reranker.go:248-256`).

---

## 8. Embedding provenance: `embedding_provider` stamped at insert (v11)

Each memory record carries an `embedding_provider` string recording **which embedder**
produced its vector - distinct from `provider`, which is the submitting agent's LLM
identity (`internal/memory/model.go:65-68`). The default legacy-compatible spaces are
`ollama` (`nomic-embed-text`, 768 dimensions) and `hash` (768 dimensions); other
model/dimension combinations use `provider:model:dimension` (or
`provider:dimension`) via `embedding.SpaceID` (`internal/embedding/provider.go:92`).
Empty string means no/unknown vector. The dashboard migration selects every row whose
stamp differs from the target, while `QueryOptions.VectorProvider` makes vector reads
admit only the exact active stamp (`internal/store/store.go:107-110`,
`internal/store/sqlite.go:2192-2194`).

**Why it is stamped at insert (v11 fix):** the off-chain record is stamped at insert
time via `SupplementaryData.EmbeddingProvider` (`internal/memory/model.go:119-123`).
Without it, every new memory would land at `embedding_provider = ''` and the dashboard
would forever count it as "needs re-embed" even though its vector is already semantic
(v11.0.2 release behavior).

- **Where the vector and stamp are computed:** the REST submit boundary regenerates
  the vector from content with the node's currently selected provider, ignoring an
  agent-supplied vector that may belong to an old setting. `Server.embedderStampFor`
  records the exact `SpaceID`; `""` is reserved for a provider outage/no vector. The successful submit response reports
  `embedding_provider`, or `embedding_queued=true` when automatic repair is needed.
- **Where it is applied:** on the submit and co-commit paths
  (`api/rest/memory_handler.go:1519`, `api/rest/cocommit_handler.go:242`).
- **Direct-ingest paths:** CEREBRUM task creation and imports stamp vectors with
  the same semantic-provider rule, while pipeline auto-journals generate and
  stamp their vector before the off-chain insert. These paths do not traverse
  the REST supplementary-data cache, so omitting this step would make the
  Settings repair count grow again after a successful repair
  (`web/handler.go`, `web/import.go`, `api/rest/pipe_handler.go`).
- **Where it is persisted:** `SQLiteStore.InsertMemory` writes the
  `embedding_provider` column (`internal/store/sqlite.go:1721-1762`). The upsert uses
  `COALESCE(NULLIF(excluded.embedding_provider, ''), memories.embedding_provider)`
  (`sqlite.go:1757`) so a re-insert that omits the stamp never clobbers an existing one.
  The column is added by an idempotent migration with a supporting index
  (`sqlite.go:1374-1381`). PostgreSQL uses the same exact-space filter and repair
  operations. Pre-v11.7.4 pgvector rows remain deliberately unstamped because
  older REST clients could supply an arbitrary vector; amid's lifecycle repair
  regenerates them through the active provider instead of guessing and risking
  a mixed space (`internal/store/postgres.go`, `api/rest/embedding_repair.go`).

The same column carries the re-embed lifecycle states the embeddings-setup flow uses:
`''` (no vector), `'skipped'` (undecryptable under the current vault, hidden from
views), and `'error'` (`internal/store/sqlite.go:1965-1985`). The provider-targeted
backfill (`sqlite.go:1913-1924`, `web/embeddings_handler.go:503`) is node-local
and off-consensus. A lifecycle-owned provider watchdog retries it after late startup
or transient outages; for the on-chain lifecycle a record
moves through (submit -> proposed -> committed / deprecated) see
[`concepts/memory-lifecycle.md`](concepts/memory-lifecycle.md).

Semantic embedding input is bounded to the first 1,024 Unicode code points
(`internal/embedding/input.go`) for submit, co-commit, direct embed, import and
repair; the stored content remains complete. The `amid` repair loop processes
bounded batches, uses a PostgreSQL advisory lock so one replica repairs at a
time, and retries rows tagged `'error'` at most once every five minutes
(`api/rest/embedding_repair.go`). Operators can pause repair without editing
the database by setting `SAGE_EMBEDDING_REPAIR_ENABLED=0` on every replica.

---

## Related environment variables

The managed flow persists its choices as preferences, but the reranker can also be
configured entirely via env vars (they set the startup default the dashboard then
overrides). See [`environment-variables.md`](environment-variables.md) - notably the
v11 `SAGE_RERANK_KIND` selector alongside `SAGE_RERANK_ENABLED` / `SAGE_RERANK_URL` /
`SAGE_RERANK_MODEL` / `SAGE_RERANK_TIMEOUT_MS` / `SAGE_RERANK_OVERSAMPLE` /
`SAGE_RERANK_MAX_CANDIDATES`.

Rerank cost grows with every candidate. Hybrid recall sends the reranker the caller's
`top_k` × `SAGE_RERANK_OVERSAMPLE` fused candidates, even though app-v23 recall scans
wider for authorization; `SAGE_RERANK_MAX_CANDIDATES` caps that further. The managed
sidecar runs a CPU build everywhere except macOS on Apple silicon, and on CPU even a
modest pool can exceed `SAGE_RERANK_TIMEOUT_MS`. A call that fails or times out keeps
RRF order and logs a rate-limited `hybrid recall reranker failed` warning with the
pool size.
