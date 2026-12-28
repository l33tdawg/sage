# v12.0.0-beta.5 federation Docker acceptance

This harness gives two SAGE personal nodes separate persisted homes, separate
Docker edge networks, and one self-hosted natter relay. A temporary third
network models a shared LAN. It is intentionally isolated from developer SAGE
state and binds REST only on `127.0.0.1:28080` and `127.0.0.1:28081` by
default (`FED_NODE_A_PORT` / `FED_NODE_B_PORT` override them).

The runner needs Docker Compose v2, Node.js 22+ and curl. It creates a private
test directory under `/tmp` per run. To choose where the disposable profiles
are written, set `FED_ACCEPTANCE_STATE` to a new or empty directory under
`/tmp` (existing parent required). Use a fresh pair for every run: subscription
state from another run would invalidate the pre-consent backfill test. Keep
the printed fixture directory private; it contains generated test keys.
Teardown removes the test containers and networks but leaves that directory
for inspection. Use distinct Compose project names and host ports for
concurrent runs.

```sh
deploy/federation-acceptance/run.sh topology
deploy/federation-acceptance/run.sh full
FED_ACCEPTANCE_NIGHTLY=1 deploy/federation-acceptance/run.sh full
```

`topology` checks LAN name resolution and JOIN, disjoint container networks,
address changes on recreate, node health and relay restart. It cannot prove
traffic followed the expected route.

`full` is the release gate. Both nodes run one shared build. The test client
signs loopback dashboard requests inside the containers. The real JOIN and
Mynah enrollment run against the two disposable homes. Both companions must
be active at app-v26 or newer (45-minute ceiling). No mirrored Access Group,
manual linked-reader row or manual PeerRBAC grant is installed.

Each MCP process has a 100-second deadline
(`FED_ACCEPTANCE_MCP_TIMEOUT_SECONDS`). The driver checks the JSON-RPC ID
and result for each call. It claims the exact receiver-local message and
replies in the same MCP session. The quick run verifies durable pending
status while the receiver is stopped and then tests actual delivery.
Sending, checking status from a fresh client and recalling a previously
stored copy must each take at most five seconds while delivery retries.
The nightly variant holds the receiver offline for 61 minutes before
restarting it, beyond the old default expiry. The runner makes up to 45
inbox requests, two seconds apart. It reports elapsed time from restart to
the matching item. A timeout includes counts and timings only; an error
response cannot supply a match. A pass also requires the exact reply and
the sender’s confirmed read and completed status.

For diagnostics only, `FED_ACCEPTANCE_PAIR_COMMAND` can replace JOIN,
`FED_ACCEPTANCE_MIGRATION_COMMAND` the legacy migration and
`FED_ACCEPTANCE_FLOW_COMMAND` the message flow. These are trusted shell
commands. `FED_ACCEPTANCE_SKIP_BUILD=1` reuses existing images. Any of these
options disables the release PASS marker.

## Matrix

| Phase | Topology/fault | Required assertion |
|---|---|---|
| LAN | both nodes temporarily share `lan` | direct names resolve; real JOIN and authenticated direct probes succeed |
| Internet-like | nodes only share natter indirectly | no edge-to-edge route; relay route succeeds |
| Address churn | recreate A, recreate B, restart both | new edge IPs and authenticated relay probes in both directions after each step |
| Stale snapshot | expire one exact peer on each stopped node | live probes recover and fresh snapshots retain peer and generation |
| Relay outage | stop then restart natter | explicit offline/no-route while down; automatic recovery after restart |
| Upgrade | v11.17.4 `p2p_peers` fixture | mirror survives on the stopped node; on restart its snapshot regains the original peer and generation |
| Pairwise Read | reciprocal exported Mynah agents; no mirrored Access Group or linked-reader fixture | B reads A’s exact committed memory, source chain and qualified submitting agent |
| Copy backfill | each source independently offers Copy; each receiver independently subscribes | each receiver finds the exact committed source ID, domain, content, JOIN operator, chain and external trust label on a stored copy |
| Copy incremental | create a new source memory after consent | receiver-local recall finds the new copy in both directions |
| Copy restart | restart both nodes, then stop each source in turn | each receiver still recalls both backfilled and incremental copies locally while its source is offline |
| Hyphenated domain & denied read | `sage-autoresearch-benchmark` shared to authorized peer; unrelated ordinary identity denied | authorized peer recalls exact committed `sage-autoresearch-benchmark` fact; unrelated identity fails closed; `sage-syncaudit-*` hidden across dashboard views |
| LAN return | re-attach `lan` after relay churn/outage | direct route recovers (`p2p_direct`) in both directions |
| Copy after revoke | revoke trust after Copy verification | receiver retains local Copy provenance after revocation while live reads stop; `sage-syncaudit-*` stays absent |
| Offline inbox | recipient stopped after send | durable inbox delivery, read, reply, and final sender status |

## Two-Mac Physical Qualification Sheet (`v12/13`)

Do not mark the six user-reported rows in
[docs/v11.12-clean-machine-acceptance.md](../../docs/v11.12-clean-machine-acceptance.md)
as `Pass` from single-host loopback or Docker runs alone. Record both physical
Apple Silicon Macs on the signed candidate below:

- **Mac A**: model / macOS / candidate tag / DMG SHA-256 / node ID / ordinary agent ID
- **Mac B**: model / macOS / candidate tag / DMG SHA-256 / node ID / ordinary agent ID
- **`sage-autoresearch-benchmark` committed memory ID(s)**: `<record exact ID>`
- **Route transitions observed**: `LAN (p2p_direct)` → `Secure relay` → `LAN (p2p_direct)`

| Row (from `v11.12-clean-machine-acceptance.md`) | Physical two-Mac observation | Status |
| --- | --- | --- |
| 1. Already-shared domains rendered above Not shared (`sage-autoresearch-benchmark`, save, reload, filter `auto`) | _Pending physical two-Mac run_ | Open |
| 2. Agent on B discovers & recalls `sage-autoresearch-benchmark` (plus intentional denial for unrelated ordinary identity & `sage_turn` notice) | _Pending physical two-Mac run_ | Open |
| 3. Real B MCP client reconnects and queries `sage_federation` read-only without CEREBRUM/terminal | _Pending physical two-Mac run_ | Open |
| 4. Physical LAN (`Direct`) → off-LAN (`Secure relay`) → LAN (`Direct`) migration & relay-outage fallback without topology chooser | _Pending physical two-Mac run_ | Open |
| 5. Hidden `sage-syncaudit-*` absent across Home, Search, graph, stats, filters & shareable-domain controls after share/Copy/revoke | _Pending physical two-Mac run_ | Open |
| 6. Main Brain separates local vs shared domains (`Shared domains` Read-only → `Saved here` Copy → retained `copied from` attribution after revoke) | _Pending physical two-Mac run_ | Open |

The local checks do not require Docker:

```sh
node --test scripts/federation-acceptance-{contract,mcp}.test.mjs
go test ./scripts/federation-acceptance-client
```
