<!-- Verified against SAGE v12.0.0-beta.4 code. Cite file:line when behavior is non-obvious. This doc covers the federation and brain graph surface; rest-api.md governs the core /v1/* endpoints. -->

# SAGE Federation and Brain HTTP API Reference (v11)

v11 adds two independent HTTP surfaces. v11.6 can carry the same mTLS HTTP protocol over direct HTTPS or libp2p, including NAT traversal and Circuit Relay v2 fallback. The dashboard JOIN wizard now exposes one topology-free flow: it prepares every usable Direct and Secure relay candidate and sends `transport:"auto"`. Preparation is not a reachability claim; the selected route is reported only after an authenticated exchange actually uses it. A valid Direct route no longer waits for a relay reservation: it is usable immediately, while the secure relay remains the automatic roaming/NAT fallback. Current peers exchange and persist roaming routes over their authenticated agreement after signing, while older peers remain compatible through Direct. The relay is outside the trust boundary and sees only encrypted traffic.

1. **Cross-network federation** - a trusted connection between two independent SAGE chains is itself a pairwise federation group. Each operator explicitly exports local agents; their current owned domain trees become remotely readable by active ordinary agents by default, subject to receiver-local deny exceptions. Mutable manual per-domain Read/Copy policy remains separate, and domain-only sharing never exposes an owner identity. Write is reserved in the versioned wire shape but unavailable in the current protocol. The existing agent pipeline carries exported-agent messages over the trust edge; it remains off-consensus and is not remote memory Write. This spans three listeners: a dedicated peer-facing mTLS listener (`/fed/v1/*`), the signed local-control REST surface (`/v1/federation/*`), and a cookie-authed dashboard proxy (`/v1/dashboard/federation/*`).
2. **The brain as a tool** - the memory "train of thought" endpoint (`GET /v1/dashboard/memory/{id}/related`) that powers the MRI click-to-explore board.

### The trust / consensus boundary (read this first)

Federation transport, routing, policy, and foreign recall results are **OFF-consensus**. Borrowed query results are merged into REST responses only and never persisted. Treaty lifecycle reaches chain state through each node's own `TxTypeCrossFedSet` (tx-33) and `TxTypeCrossFedRevoke` (tx-34) broadcasts. Before app-v23 those Manager-originated transactions retain the historical operator signer; after app-v23 they resolve and sign with the exact currently committed CEREBRUM Root credential. A peer receipt (Mode-2) reaches chain state as signed bytes inside `TxTypeCoCommitAttest` and remains bound to the peer-pinned transport/coauthor identity. Domain-sync copies enter independently as ordinary locally authorized `TxTypeMemorySubmit` (tx-1) transactions and pass the receiver's consensus/RBAC gates; after app-v23 this new local write is likewise signed by current Root while its remote origin remains immutable SyncItem provenance. Remote Write does **not** enter this path in the current protocol: the reserved route returns an authenticated `501` and never dispatches a body to `/v1/memory/submit` (`internal/federation/remote_write.go:41-52`). Trust and authorization checks fail **closed** on an unreachable peer, revoked/expired/unknown agreement, missing current Root key, missing remote CA, SPKI pin mismatch, peer-operator mismatch, or absent domain permission; Write remains unavailable regardless of credentials.

**The JOIN ceremony's peer-auth anchor is HUMAN** - an in-person / on-camera QR scan (or a spoken-code fallback). The TOTP factor proves co-possession of a shared seed and bilateral consent; it does **not** prove the secret reached the right peer. Do not read the ceremony as machine-authenticated key exchange. CEREBRUM opens the common guest path directly on the reciprocal scan and progressively discloses remote/address fallbacks. It presents the remaining six-digit value as one short fingerprint check against a swapped or relayed QR, not as another login factor or protocol counter (`web/static/js/app.js`, `GuestJoinWizard`, `FedCodeCompare`).

### Stable node transport identity versus CEREBRUM Root

`config.yaml`'s `agent_key_file` (normally `~/.sage/agent.key`) is the stable
node federation transport credential (and historical pre-v23 operator
credential). JOIN freezes that exact public key at each peer alongside the
chain, CA pin, and policy epoch. App-v23
CEREBRUM Root is a separate authority lifecycle: the same credential may be
the initial Root on a fresh/legacy node, but Root handover does not rotate the
transport key, rewrite agreements, or change peer pins. The retired Root
credential has no Root authority after handover; it remains usable only in the
domain-separated federation transport role peers already pinned.

That separation applies in both directions. Outbound `/fed/v1/*` request
signatures, JOIN attestations, agreement peer pins, co-commit receipts, sync
origin signatures, and mTLS identity continue to use the stable transport key.
Manager-originated local consensus mutations do not: after app-v23, tx-33,
tx-34, and a receiver's new local Copy `MemorySubmit` resolve the exact current
Root from the local CEREBRUM key vault for each build. If Root state or that
exact key is unavailable, the mutation fails before broadcast; there is no
fallback to the retired transport credential. A promoted local Admin may drive
the local REST control surface and receives the normal one-action Root
elevation where that REST transaction preserves the Admin as actor.

A genuinely fresh node may generate `agent_key_file` once. If genesis,
CometBFT identity/state, SQLite/Badger state, or federation trust material
already exists, a missing or malformed file is a recovery failure. Startup
does not create a replacement or start the federation Manager, because a new
key would be rejected by every existing peer. Restore the original key from
backup. If it is unrecoverable, create a new node identity and explicitly
re-pair every peer. Encryption does not change this rule: the memory vault may
be locked or unlocked, while the peer-pinned transport credential remains the
same local key (`cmd/sage-gui/federation_transport_identity.go`;
`cmd/sage-gui/node.go`; `internal/federation/manager.go`).

### Pairwise federation groups and exported agents

Every active trusted node-to-node connection is already a federation group.
The two operators do not create matching local Access Groups, receiving
domains, or same-named objects. Each side independently exports only the local
ordinary agents it intends to place in that pairwise federation. An exported
agent appears to the peer as an exact `agent@chain` identity; a manual
domain-only PeerRBAC share remains readable but never synthesizes its owner's
remote identity (`internal/federation/agent_exports.go`;
`internal/store/federated_agent_exports.go`).

Exporting an agent exports its current owned domain tree for live Read. Any
active ordinary local agent on the receiving SAGE may read that tree by
default, without a receiving group, receiving domain, exact linked-reader row,
or local same-name grant. The receiving operator may only narrow that default
with a local per-agent federation restriction: deny all, or deny exact
domain/subtree scopes. Restrictions use compare-and-swap revisions and bind to
the exact peer operator, CA pin, agreement generation, and policy epoch;
revocation restores the default and re-pairing does not resurrect an old rule
(`internal/federation/reader_restrictions.go`;
`internal/store/federated_reader_restrictions.go`).

Each recall still starts with an authenticated destination plan and a durable,
short-lived, single-use query challenge. The plan and challenge bind the
negotiated authorization model plus the source eligibility/classification
attestation; the original local requester signs that complete tuple in the
canonical request. A capability or source-attestation change after planning
fails locally before query delivery, and a mismatched final tuple cannot consume
the challenge. The source SAGE attests that requester is an active ordinary
agent and carries its current classification ceiling. The destination
verifies the nested proof after the outer peer-operator, mTLS CA-pin, active
agreement, and policy checks, then clamps disclosure to the minimum of the
source clearance, agreement ceiling, exported-agent ceiling, active peer Read
policy, requested domain, and record classification. Export pause/revoke,
ownership loss, restriction change, stale generation, expired/replayed
challenge, or any binding mismatch fails closed
(`internal/federation/client.go`; `internal/federation/query_v23.go`;
`internal/federation/v23_guest.go`).

The negotiated authorization model is `peer-export-v1`. Omission preserves
the legacy exact linked-reader behavior for an older peer; an unknown model is
denied. Consequently mixed-version operation never widens access. Legacy
linked-reader rows remain an advanced compatibility mechanism and never
narrow or replace the new exported-agent lane.

Exported agents receive live Read and messaging reachability only. They never
receive local membership, Copy, remote Write, Modify, claim, ownership, grants,
roles, governance, or transitive identity disclosure. `/fed/v1/write` remains
authenticated `501`. An active export accepts ordinary agent-to-agent messages
over the trusted connection unless the applicable Agent RBAC includes
`DenyFederatedPipe`; messages remain untrusted request data and delegate no
memory authority. Pausing or revoking the export immediately removes the
derived remote identity, Read lane, and messaging lane. Separately configured
legacy linked-message consent continues to govern only its legacy relation.

### Trust and directional peer RBAC

JOIN answers one question: **which SAGE node is on the other end?** A fresh
ceremony freezes the remote chain, node-operator key, CA pin, and policy epoch
on each side (`internal/federation/join_routes.go:450-455`, `1219-1222`;
`internal/store/sync_tables.go:119-138`). The v3 ceremony accepts only
`max_clearance:4`, `allowed_domains:[]`, `mode:"exchange"`, and
`direction:"both"`; any other scope is rejected because mutable domain access
belongs after pairing (`internal/federation/join_routes.go:75-91`, `257-280`,
`730-740`, `1051-1055`, `1126-1149`).
The dashboard sends that exact compatibility envelope
(`web/static/js/app.js:11680-11694`, `11803-11806`, `11922-11931`). Its empty
domain list grants no legacy access. The tx-33 clearance value remains a
fail-closed classification ceiling during compatibility migration; the
trust-only UI uses the maximum so it does not silently narrow a later peer-RBAC
grant (`internal/federation/server.go:321-326`).

After pairing, each node owns one complete, mutable permission snapshot for the
other node's frozen operator:

| Permission | What it authorizes on the source node |
|---|---|
| **Read** | Live remote lookup in the selected existing-domain subtree. Results are borrowed, not retained. |
| **Copy** | Permission for the peer to retain synchronized local copies. The peer must separately opt in with its own subscription. |
| **Write (reserved)** | No authority in the current protocol. The field remains for mixed-version compatibility, but persisted and advertised peer policy keeps it false and permission updates reject it. |

For A → B, A edits “what A shares with B”; B can only observe that snapshot.
B edits its own independent “what B shares with A” snapshot for the reverse
direction (`web/federation_permissions.go:279-364`). `Copy` implies `Read`,
domains are concrete, and replacing the snapshot does not re-run JOIN
(`internal/store/peer_rbac_policy.go:34-53`, `113-142`, `226-260`). A node may
therefore start with zero shared domains, later add every existing `tii*`
domain, remove one, or change Read/Copy while the trusted connection stays
active. A request containing `write:true` is rejected; it is not silently
converted into an ordinary grant (`web/federation_permissions.go:390-420`).

**Pause sharing** is a local, reversible kill switch for that complete
directional snapshot. It immediately makes this node's Read, every Copy lane,
and agent work-request route
(direct, group-native, and relayed) evaluate as deny-all while preserving the
JOIN trust, group membership, and saved domain choices. The operator may edit
the dormant choices while paused; Resume activates the latest saved snapshot
without another ceremony (`internal/store/peer_rbac_policy.go:425-463`;
`internal/federation/peer_rbac.go:239-255`, `293-320`;
`internal/federation/sync_outbox.go:318-364`). Pause is intentionally different
from permanent revocation, which destroys the agreement generation and requires
a fresh JOIN to reconnect.

An existing v11.8-era trusted connection can migrate without pairing again
when its original ceremony evidence still identifies the peer unambiguously.
Legacy guest rows already name the remote host operator. A legacy host row is
upgraded only when the deterministic enrollment group has exactly the local
operator and the CA-pinned remote member; that recovered key is then frozen by
epoch and CA pin and cannot be replaced (`internal/federation/peer_rbac.go:62-118`,
`193-229`; `internal/store/sync_tables.go:300-306`, `378-415`). If those exact
artifacts are absent or disagree, migration fails closed and re-pairing is
required instead of guessing an identity.

A configured snapshot with zero domain rows is explicit **deny-all**. Fresh
JOIN activation installs exactly that present, empty policy for the frozen peer
(`internal/federation/peer_rbac.go:219-251`). A genuinely missing policy is
different: only a legacy/unconfigured connection may fall back to its historical
tx-33 behavior. A frozen v3 binding with missing policy storage is synthesized
as deny-all instead of taking that fallback (`internal/store/peer_rbac_policy.go:3-6`,
`173-224`; `internal/federation/peer_rbac.go:121-190`).

---

## 1. The federation mTLS listener - `/fed/v1/*` (peer-facing)

A **separate port and router** from the local API. It listens on the effective
`cfg.Federation.ListenAddr` (default `0.0.0.0:8444`) with `TLS 1.3` and
`ClientAuth = tls.RequireAnyClientCert`; the local REST/TLS listeners keep
`NoClientCert` semantics untouched (`cmd/sage-gui/node.go`; `internal/federation/trust.go`).
The dashboard receives that same effective bind address and uses its exact port
when generating JOIN endpoints. Explicit host binds are advertised exactly;
only wildcard binds expand to detected LAN addresses (`web/federation_join.go`).
Port `0` is rejected at startup because an ephemeral kernel-selected port cannot
be truthfully embedded in a code before the listener binds.
JOIN endpoints themselves must be complete literal `https://host:port` values
with an explicit numeric port from 1 through 65535 (including explicit `:443`);
IPv6 hosts must be bracketed. A dangling colon, implicit/default port, userinfo,
path, query, or fragment fails validation before QR generation or camera
scanning becomes actionable (`internal/federation/join_routes.go`;
`web/static/js/app.js`).
This matters cryptographically because both endpoints are frozen into the
two-party enrollment attestation. The peer router is built in
`internal/federation/server.go`.

### Two middleware groups on one listener

| Group | Routes | Middleware | Why |
|---|---|---|---|
| Established peers | `status`, `query`, reserved `write`, `receipt`, `connection/revoke-notice`, `p2p/routes`, `sync/*`, `pipe/event`, `pipe/contacts/lookup` | `peerAuth` (`internal/federation/server.go:137-302`) | Requires an ACTIVE cross_fed agreement; reserved Write returns `501` |
| Pre-agreement JOIN | `join/ca`, `join/request`, `join/status`, `join/confirm`, `join/abort` | `joinAuth` (`internal/federation/join_routes.go`) | No agreement exists yet during a join |

### `peerAuth` - the established-peer authenticator (`internal/federation/server.go:137-302`)

Every established-peer request, including `query`, `write`, and `sync`, is authenticated end-to-end:

1. The claimed sender chain (`X-Chain-ID`) must have an ACTIVE, unexpired agreement (`ActiveAgreement`, fail-closed on revoked/expired/unknown/self).
2. The mTLS client cert on this connection must verify against THAT agreement's pin-checked CA (`loadPinnedRemoteCA` + `verifyChainAgainstCA`, `ExtKeyUsageClientAuth`) - binding the transport identity to the claimed chain.
3. The chain-qualified Ed25519 signature must verify for `(sender=claimed chain, receiver=our chain)` with a required nonce and `±5 min` timestamp skew (`maxTimestampSkew`, `server.go:30`).
4. The signature must be fresh - a per-peer-chain sharded replay cache (`replayFresh`, `server.go:240-275`).

**Required headers** (`internal/federation/types.go:22-35`):

| Header | Value |
|---|---|
| `X-Chain-ID` | sender chain id |
| `X-Agent-ID` | 64-char hex Ed25519 pubkey of the requesting agent |
| `X-Signature` | hex Ed25519 sig over the chain-qualified canonical message |
| `X-Timestamp` | unix epoch seconds |
| `X-Nonce` | hex nonce, 1-64 bytes (required, not optional here) |
| `X-Sig-Version` | `2` (chain-qualified) or `3` (adds rotating per-agreement TOTP factor) |
| `X-Sage-Capabilities` | optional comma-separated client features; `federated-pipeline-contact-lookup-v1` asks status for compact policy/capability preflight without a legacy contact roster |

**Signature version gate** (`server.go:156-194`): fail-closed and driven by the agreement's persisted `seed_established` flag + the in-memory seed cache - never by running a KDF. If a seed is established and unlocked, `v3` is required (verified against every known seed epoch via `verifyV3AnyEpoch`); established-but-locked returns `503 federation locked - unlock to resume`; no seed established accepts `v2`.

### `GET /fed/v1/status`

Authenticated reachability / identity and permission preflight (`handleStatus`,
`internal/federation/server.go:461-589`). Distinguishes "peer unreachable" from
"peer misconfigured" and carries the caller-bound current grant.

**Response** (`StatusResponse`, `internal/federation/types.go:118-166`):

| Field | Type | Notes |
|---|---|---|
| `chain_id` | string | the serving node's own chain id |
| `time` | int64 | serving node's unix time |
| `capabilities` | []string | optional features. A SQLite-backed v11.13.5 node advertises `sync`, `federated-pipeline-v1`, and `federated-pipeline-contact-lookup-v1`; it never advertises reserved `write-v1`. |
| `peer_rbac_grant` | object, optional | the serving node's current `{policy_version, paused, domains:[{domain,read,write,copy}]}` snapshot, disclosed only to the exact bound peer; present with zero rows means deny-all. While paused, current peers see `paused:true` and an empty domain list; the empty list also keeps older peers fail-closed. The versioned `write` member is always false in the current protocol (`internal/federation/peer_rbac.go:313-330`). |
| `pipe_contacts` | object, optional | Compatible v1 peer-scoped projection of domain owners and **active local agents with current level-1 Read access** for shared Read/Copy domains. App-v23 named profiles retain the app-v22 `ReadAllDomains` / `DenyFederatedPipe` bits as derived compatibility restrictions: ReadAll qualifies an active reviewed target, while the deny excludes a target even when it owns the domain. Without the advisory `X-Sage-Capabilities: federated-pipeline-contact-lookup-v1` request header it is a deterministic valid subset: eligible effective owners plus a stable first 128 active-agent candidates, bounded again to 1,024 contacts and 1 MiB. This keeps old consumers safe without a roster-wide RBAC scan. A lookup-capable requester receives the policy/capability preflight without this roster (and locally caps that compact response at 1 MiB), then uses the bounded live lookup route below. A v11.13.0 peer ignores that advisory header; if its historic full status exceeds the compact cap, the requester retries its normal legacy status once through a single-worker compatibility lane and filters it immediately. |
| `sharing_grant` | object, optional | legacy compatibility envelope (`allowed_domains`, `max_clearance`) |

### `POST /fed/v1/pipe/event`

Authenticated transport for the existing agent pipeline. v1 accepts only
`send` and `result`; other internal outbox labels are reserved and rejected on
the wire (`internal/federation/server.go:67`,
`internal/federation/pipe_transport.go:404-473`).

The outer `peerAuth` proof binds the exact active chain/operator/CA/epoch and
agreement. The nested Ed25519 agent proof is the original nonce-bound local
REST request and signs the exact source chain, destination chain, recipient,
content, TTL, and—for results—the stable source event. The receiver requires
those signed values to match the authenticated envelope, so a node cannot
reroute a friendly alias, relabel another source chain's proof, extend its TTL,
or substitute the agent (`api/rest/pipe_handler.go:132-321`,
`internal/federation/pipe_transport.go:72-169`, `:404-473`).

Under app-v23, the named Companion profile derives the app-v22
`ReadAllDomains` compatibility restriction. It satisfies the sender's local
caller/domain intersection for authenticated contact discovery without
bypassing numeric memory clearance. Federated inbox messaging is enabled by
default for that profile; Access Controls may independently enable or block it
without changing the profile. The independent
`DenyFederatedPipe` bit (`16`) makes targeted recipient discovery, cached
contact reauthorization, resolve, and send fail closed for that caller. The
general federation view still returns authorized peer/domain topology but
suppresses its remote-agent contact roster. Return results follow the same
durable pipeline to the originating SAGE. The outbox re-checks the source
agent's live consensus profile/restrictions before every network delivery and holds that
authorization lease through the side effect, so enabling the deny bit also
parks queued payloads and cannot return while an older payload remains in
flight. Results travel back to the originating SAGE
and appear through `sage_turn`/`sage_inbox`
(`internal/store/appv23_local_rbac.go`; `internal/store/agent_capabilities.go`; `api/rest/pipe_handler.go`;
`api/rest/federation_handler.go`).

### `POST /fed/v1/pipe/contacts/lookup`

Authenticated, peer-scoped, deadline-limited recipient discovery and exact
route resolution. The body supplies exactly one of `name` (at least two
Unicode code points; ASCII
case-insensitive substring match across display, registered, and provider
names; exact matches rank first and non-ASCII names use SQLite's registered
casing behavior) or `target`
(canonical address, handle, exact agent ID, or exact display name), plus an
optional `limit` (default 20, maximum 20). Human-name candidate SQL has a
two-second deadline. A v11.13.5 requester advertises the
lookup capability on the preceding status preflight, receives no status roster,
and obtains this live result instead. Candidate metadata is capped at 64 before
live RBAC evaluation, and the response carries at most 20 contacts plus `total`
and `truncated`; targeted results are live-only and never
replace a legacy status routing hint. The handler narrows to a fixed 64-agent
local name candidate budget before re-deriving live policy, access, and
agent-contact state; it does not expose an enumerable remote agent directory.
The leading-wildcard substring query may still scan the local registration
table, but it runs before revocation-sensitive leases and is deadline-limited.
Callers must provide at least two characters from a known agent name,
registered name, or provider name.

Discovery returns authorized routing metadata, not online presence or delivery
evidence. Friendly send resolution uses exact display/registered names or a
returned qualified handle/address; substring discovery matches do not become
send aliases. Local provider labels must exactly match saved agent metadata,
and arbitrary provider aliases are not inferred. Use `sage_find_agent` or
`sage_directory` and pass the returned exact `to` value to
`sage_message_send` (`internal/mcp/tools.go`, `toolFindAgent`, `toolDirectory`;
`api/rest/pipe_handler.go`, `handlePipeResolve`).

Target capabilities are cached only for that bounded live projection:
`ReadAllDomains` substitutes for the ordinary level-1 domain grant, while
`DenyFederatedPipe` wins over ReadAll and domain ownership.
Admission then re-derives the recipient's current shared-domain RBAC access and
exact agreement/policy/contact revision under the policy, ownership/direct-grant,
organization membership/clearance, federation-state, department-membership, and
agent-contact read leases. It requires the receiver's per-contact work-request
switch to be on. Imported work gets a fresh local pipe ID and appears through ordinary
`sage_turn`/`sage_inbox`; only the stable proof-derived event ID crosses the
wire. Delivery is at-least-once with durable idempotence and equivocation
rejection. Replay tombstones survive revoke/re-pair cleanup
(`internal/store/pipeline_transport.go:251-402`,
`internal/store/sync_tables.go:496-531`).
Inbound admission, inbox claim, and imported-result completion rebuild the same
exact-target projection under the consensus authorization lease, so a
published target deny cannot leave older work authorized or race an already
authorized local action.

The whole inner proof plus intent/payload/result use the local vault-backed
storage path. Foreign completion creates no memory journal, and the result is
atomically paired with its durable return outbox event before the peer is
acknowledged (`internal/store/pipeline_transport.go:192-230`, `:403-526`;
`handlePipeResult`, `api/rest/pipe_handler.go:1615-1924`).

### `POST /fed/v1/query/available`

Authenticated, bounded preflight for caller-facing read discovery. The request
contains one exact `agent_id` and at most 128 exact `domain_tags`. The serving
peer validates the active agreement generation and app-v23 binding, then runs
each candidate through its authoritative Read policy and negotiated
exported-agent authorization. Under `peer-export-v1`, the source attests that
the caller is an active ordinary local agent and applies any receiving-side
per-agent deny; no mirrored Access Group, linked-reader row, receiving domain,
or same-name local grant is required. The response repeats the protocol/source/destination/agent
binding and returns only `readable_domains`, which must be a subset of the
request. It issues no recall challenge and discloses no memory, group, or
principal metadata. Capability `federated-query-availability-v1` advertises
support (`internal/federation/server.go`; `internal/federation/client.go`).

### `POST /fed/v1/query`

Live read-only recall served to an authenticated peer
(`internal/federation/server.go:321-482`). When a `PeerRBACPolicy` exists, its
`Read` rows are authoritative for both the requested domain and every returned
record, including the configured-empty deny-all case. Only a missing policy
uses legacy tx-33 `AllowedDomains`. Committed-only and the compatibility
`MaxClearance` ceiling remain defense-in-depth gates; local org membership is
not substituted for the peer policy (`server.go:321-355`, `427-453`). Read does
not persist a copy on either node.

**Request body** (`QueryRequest`, `internal/federation/types.go:46-61`):

| Field | Type | Notes |
|---|---|---|
| `mode` | string | `semantic`, `text`, or `hybrid` (`types.go:38-42`) |
| `query` | string | required for `text`; used by `hybrid` |
| `embedding` | []float32 | required for `semantic`; used by `hybrid` |
| `embedding_provider` | string | exact vector-space ID; required whenever `embedding` is present. A serving peer filters candidates to this space and rejects an unstamped vector rather than comparing mixed spaces. |
| `domain_tag` | string | must be covered by a configured `Read` row (subtree semantics); legacy-only links use tx-33 scope. A configured concrete policy never permits an empty domain. |
| `min_confidence` | float64 | optional filter |
| `top_k` | int | default 10, capped at 50 (`server.go:28-29`) |
| `tags` | []string | optional OR-filter |

**Response** (`QueryResponse`, `internal/federation/types.go:83-94`):

| Field | Type | Notes |
|---|---|---|
| `chain_id` | string | serving node's chain id |
| `results` | []MemoryResult | see `MemoryResult`, `types.go:63-80` |
| `total_count` | int | length of `results` |

Each result includes lifetime distinct `corroboration_count` and
`challenge_count` values. `evidence_counts_available` is `true` only when both
were read successfully and no durable recovery/repair-incomplete marker was
detected. It is not an attestation against arbitrary out-of-band partial SQL
audit-table corruption. When it is `false`, the numeric values may still be
canonical lower bounds reconstructed during pristine state sync or repair; zero
is not proof that no historical evidence existed.

Per-record enforcement runs as defense in depth over the store filter
(`internal/federation/server.go:427-453`): non-committed, out-of-Read-policy,
or above-ceiling records are dropped. A classification read error hides the
record (fail closed). The count of records hidden by the classification ceiling
is **logged, never returned** - disclosing it would turn the response into an
existence/keyword oracle (`internal/federation/types.go:83-94`).

Semantic and vector-assisted hybrid federation are also vector-space gated: the
request's `embedding_provider` becomes `QueryOptions.VectorProvider`. Text-only
federation is unchanged. This makes a provider transition temporarily reduce
semantic coverage while rows are repaired, but never compares Ollama vectors with
hash or another model/dimension space (`server.go`, `types.go`).

### `POST /fed/v1/write`

This is a **reserved, fail-closed endpoint** in the current protocol. It remains mounted behind
`peerAuth`, so an unauthenticated request is rejected before the handler. After
successful peer authentication, the handler returns `501 Not Implemented` with
`ErrRemoteWriteCapabilityUnavailable`; it deliberately does not parse the body
or dispatch credentials to `/v1/memory/submit`
(`internal/federation/server.go:48-55`; `internal/federation/remote_write.go:16-23`,
`48-52`).

The `write-v1` constant and `RemoteWriteRequest` envelope remain reserved for
mixed-version compatibility, but current SAGE never advertises the capability. The
outbound `WritePeer` method returns the typed unavailable error before agreement
lookup or dialing (`internal/federation/remote_write.go:44-50`), and status adds
only capabilities actually supported by the running node
(`internal/federation/server.go:282-315`).

This is a security boundary, not merely an unfinished UI. An ordinary
`AccessGrant` authorizes an agent for a domain and is reusable through the
normal submit API outside this particular A↔B connection. It therefore cannot
honestly represent connection-scoped Write. Enabling Write requires a future
consensus-bound ingress capability tied to the active ceremony generation,
frozen peer, domain, and exact submission; until then all federation Write paths
fail closed (`internal/federation/remote_write.go:10-19`;
`internal/store/peer_rbac_policy.go:26-41`, `106-110`, `128-130`).

Agent-to-agent messaging is the supported alternative, not a hidden Write
escape hatch: a sender asks the remote agent to perform work, and that receiving
agent may write only through its own SAGE's normal consensus path and local
authorization. The returned pipeline result is transient untrusted input and is
not automatically committed as memory.

Preview builds could leave an ordinary level-2 grant recorded in the managed
ledger. Migration clears every stored peer-policy Write bit before it can be
served, while `sage-gui` synchronously reconciles every managed grant before
binding its REST, TLS, federation, or federation-P2P application listeners.
Startup fails closed if the exact grant cannot be revoked and its absence
confirmed; cleanup is not
conditional on the federation Manager starting (`internal/store/peer_rbac_policy.go:106-110`;
`cmd/sage-gui/node.go`; `web/federation_grant_cleanup.go:71-161`).

### `POST /fed/v1/receipt`

Accepts a peer's Mode-2 `CommitReceipt` push and anchors it via `TxTypeCoCommitAttest` on the receiver's own chain (`handleReceipt`, `server.go:485-505`).

**Request body** (`ReceiptPush`, `types.go:97-101`):

| Field | Type | Notes |
|---|---|---|
| `receipt` | []byte | verbatim `tx.EncodeCommitReceipt` bytes (sans ValSig) |
| `val_sig` | []byte | sender's Ed25519 sig over exactly those bytes, from a declared coauthor of the SharedID |
| `signer_pub_key` | []byte | optional hint; receiver still resolves the signer against its recorded coauthor set |

**Response** (`ReceiptPushResponse`, `types.go:106-111`): `status` (`anchored` | `already_anchored`), `shared_id`, `tx_hash`, `height`.

### JOIN ceremony routes (behind `joinAuth`)

`joinAuth` (`internal/federation/join_routes.go:240-275`) requires a client cert
but NOT an active agreement; it rate-limits on the direct TCP peer (never
`X-Forwarded-For`), caps the body at 64 KB (`joinBodyCap`), and threads the
client-cert leaf SPKI into context for per-session binding. Nothing here is on
the consensus path. One source receives at most 20 JOIN mutations per minute;
ordinary request/abort traffic can consume only 16 of those slots, reserving
four for final confirmation/recovery. Read polling has an independent budget,
and a limited mutation receives `Retry-After: 60`. This keeps an authenticated
ACTIVE confirmation replay reachable without increasing the total mutation
cap (`internal/federation/joinsession.go`; `internal/federation/join_routes.go`).

The cryptographic JOIN session and guest draft each expire after **15 minutes**
(`joinSessionTTL`, `guestDraftTTL`). CEREBRUM gives each scan/paste route-
discovery attempt up to **five minutes** (`fedJoinDiscoveryTimeout`) while the
pairing screen remains open. That discovery allowance never extends the
15-minute session; session expiry still wins, and leaving the screen cancels
the browser request (`internal/federation/joinsession.go`;
`internal/federation/join_routes.go`; `web/federation_join.go`).

Final confirmation may contain two sequential consensus waits: the guest
commits its local tx-33 and the host then commits its tx-33. The guest-to-host
peer deadline covers one configured broadcast timeout plus headroom, while the
dashboard/REST listener budget covers both commits plus headroom. These budgets
derive from `SAGE_TX_COMMIT_TIMEOUT_MS`, so an operator who raises the consensus
timeout does not silently recreate a shorter HTTP deadline
(`internal/federation/broadcast.go`; `cmd/sage-gui/node.go`;
`web/federation_join.go`).

| Method + path | Handler | Purpose |
|---|---|---|
| `GET /fed/v1/join/ca?session_id=…` | `handleJoinCA` (`join_routes.go:289-301`) | Serves the host's own CA PEM to a scanning guest (guest authenticates it by the scanned pin, not the transport). Returns `{chain_id, ca_pem}` (`JoinCAResp`). `404` if no live session. |
| `POST /fed/v1/join/request` | `handleJoinRequest` (`join_routes.go`) | Guest -> host. Rejects non-trust-only scope, exact host/guest endpoint drift from either scanned card, binds the guest to the session, asserts the presented guest CA SPKI equals the scanned anchor pin, verifies the TLS client cert chains to that CA, and stages (does not commit) the guest CA. |
| `GET /fed/v1/join/status?session_id=…` | `handleJoinStatus` (`join_routes.go:437-468`) | Guest polls state flags; once the host approves, also returns the fixed compatibility scope. Only the bound client cert may read. |
| `POST /fed/v1/join/abort` | `handleJoinAbort` (`join_routes.go`) | A bound guest propagates Stop to the host. The exact bound client-cert SPKI is required; active connections must use permanent revoke instead. |
| `POST /fed/v1/join/confirm` | `handleJoinConfirm` (`join_routes.go`) | Guest -> host approval #2. Verifies the guest's signatures over the frozen attestation E, then the host broadcasts its tx-33, commits the staged CA + seed, and marks ACTIVE. An identical confirm from the same bound certificate replays the stored activation result after a lost HTTP response without a second broadcast; changed certificates/signatures still fail. |

Org-introduced links (RFC #443 Phase B) use their own routes on the same
listener, authenticated by roster card pins instead of a QR code: the guest
presents its node certificate chained to its CA, and the handshake admits the
chain only when that CA's SPKI is a current roster card pin. Each route then
requires the pin of the offer's peer card. Caps are checked before decode. The
Phase B2c policy pass applies owner-envelope and roster pauses, follows
endpoint-only card changes, requires a fresh owner-accepted handshake for a CA
pin rekey, and keeps stale-gate refusals in a bounded diagnostics log. See
`docs/design/org-introduced-links.md` §§7-8.

| Method + path | Handler | Purpose |
|---|---|---|
| `POST /fed/v1/intro/request` | `handleIntroRequest` (`intro_wire.go`) | Guest -> host, 32 KiB each way. Checks the offer is open with this node as host, the caller is the peer card's CA, and both nodes hold the same policy and roster (else 409 `policy_mismatch` / `roster_mismatch`, retryable). Returns the host nonce and evidence, a fresh 32-byte seed with its commitment, the host CA and the canonical E_intro. |
| `GET /fed/v1/intro/{offer_id}/accept?session_id=…` | `handleIntroAccept` (`intro_wire.go`) | The guest polls. 200 with `host_accept_sig` once the host owner accepted under the current envelope, 202 while not, 404 for a session that is not the live one. |
| `POST /fed/v1/intro/confirm` | `handleIntroConfirm` (`intro_wire.go`) | Guest -> host, 8 KiB each way. Verifies guest-accept and guest-ack over E_intro against the guest card key, then runs the host's introduced-link write path. A replay reports the row without a second broadcast. |
| `GET /fed/v1/intro/{offer_id}/status` | `handleIntroStatus` (`intro_wire.go`) | 4 KiB. The host's row state for the caller, else `awaiting_accept`, `awaiting_confirm` or `none`. The guest's `bound_pending_peer` window uses it and re-sends confirm while the host waits for it. |

An automatic enrollment with a prepared relay bundle adds
`x_sage_transport=p2p`, protocol, peer ID, and up to four complete peer
multiaddrs to the otherwise compatible TOTP URI. Parsing is all-or-nothing: the
peer ID must match every terminal `/p2p/<id>`, at least one route must contain
`/p2p-circuit`, and malformed or partial P2P metadata is rejected. P2P route and
peer identity digests are included in the frozen attestation E, so route
substitution makes the signed confirmation fail. The spoken codes separately
bind the seed, CA pins, session nonces, and step. Temporary pre-agreement stream
admission is bounded by session and peer and becomes a durable allowlist entry
only after the agreement commits. When no authoritative Direct address exists,
automatic setup uses a reserved transcript endpoint while every ceremony call
travels over the attested P2P candidates. Established-peer dialing recognizes
that exact value as P2P-only and never attempts it as a direct TCP fallback; a
missing route is classified as offline so exact-address work may remain queued
without sending bytes (`internal/federation/join_routes.go`;
`internal/federation/client.go`).

### `POST /fed/v1/p2p/routes` (established peers)

Authenticated v11.6 peers use this endpoint after a compatible Direct ceremony
to exchange `JoinP2PBundle{peer_id, protocol, addrs}`. Both bundles receive the
same strict validation as automatic enrollment and are persisted atomically
with the runtime allowlist. Older peers return 404 and remain Direct-only; the
agreement itself stays valid. Revocation removes the stored route and inbound
admission.

Route repair already runs at startup, every five minutes, and after local
address changes. A non-security request failure, or a Direct winner when a P2P
selector is available, also admits an asynchronous refresh, deduplicated for the
exact agreement/control generation and limited to once per minute. Refresh
exchanges the current bundle under pinned peer authentication; it cannot fix an
unreachable listener or replace JOIN trust (`internal/federation/routes.go`,
`runScheduledRouteRefresh`, `StartRouteRefresher`; `internal/federation/client.go`,
`doPeerRequestWithHeaders`; `cmd/sage-gui/federation_routes.go`,
`watchFederationRouteChanges`).

For a known peer, use the connection's **Retry** action to share one bounded
route exchange and one authenticated `/fed/v1/status` re-probe of the frozen
agreement/control generation. A retained old-generation address may bootstrap
only `/fed/v1/p2p/routes` under the current pinned credentials; protected data
requests still refuse its stale route binding. Authentication failures stop
recovery. Pair again only when the recovery verdict reports an unprovable legacy
binding or the operator has verified that JOIN trust needs replacement; a
timeout alone does not establish that. These checks use recorded candidates,
without inferring a route from an old IP address (`internal/federation/client.go`,
`RetryPeerStatus`, `runPeerStatusRetry`, `doPeerRequestWithHeaders`;
`internal/federation/routes.go`, `routeRefreshAgreementBinding`;
`internal/federation/concrete_endpoint_generation_recovery_test.go`;
`internal/federation/p2p_only_generation_recovery_test.go`).

### `POST /fed/v1/connection/revoke-notice` (established peers)

Permanent revoke first commits the initiating operator's local tx-34. Only
after that succeeds does it make one best-effort authenticated call to the
exact peer, retaining the old CA/seed just long enough to sign that notice and
purging them on return. This ordering prevents a failed local consensus write
from revoking only the remote side. The notice carries the current ceremony
`policy_epoch`; `peerAuth` captures the exact chain/operator/CA/epoch/binding
generation, and the receiver revalidates that snapshot under the
agreement-mutation lease before signing its own tx-34. Identical consensus
terms after a fresh JOIN therefore cannot make an in-flight old request valid
again. The receiver does not echo a notice, so bilateral and simultaneous
revokes cannot loop (`internal/federation/revoke_notice.go`;
`internal/federation/server.go`, `currentRequestAgreementBound`).

Notification failure never rolls back or blocks the initiating operator's
already-committed local revoke. A startup/tick reconciliation also purges any
definitively revoked local sync binding left by a process crash between tx-34
and cleanup; transient authoritative-store read failures leave credentials
intact and retry rather than being mistaken for revocation. CEREBRUM reports
whether the live peer was notified and retains a local `revoked_locally` /
`revoked_by_peer` explanation for the collapsed past-connections audit row.

**`JoinRequestWire`** (guest -> host, `internal/federation/join_routes.go:129-140`):
`session_id`, `guest_chain`, `guest_agent_id` (hex ed25519), `guest_nonce`
(hex 16B), `guest_pin` (hex 32B SPKI = scanned anchor), `guest_ca_pem`,
`guest_endpoint`, optional `expected_host_endpoint`, and the compatibility `scope` shape
(`{max_clearance, allowed_domains, mode, direction}`). No secret seed is carried
- the seed rode the QR; the nonce is freshness-only. The handler accepts only
the fixed trust-only `{4, [], "exchange", "both"}` values
(`internal/federation/join_routes.go:75-91`, `257-280`); do not interpret these
retained fields as mutable peer-RBAC policy.
The guest freezes its endpoint when it generates the return card and uses that
same value for request and confirmation. The host requires it to equal the
scanned return card. New guests send the host endpoint they scanned so a new
host rejects a rewritten code before staging; every guest also verifies the
anchored host's response echo. Endpoint drift therefore fails before either
tx-33 rather than creating a one-sided agreement.

**`JoinRequestResp`** (`join_routes.go:143-150`): `host_chain`, `host_agent_id`, `host_nonce` (hex 16B), `confirm_step`, `host_pin` (echo), `host_endpoint`.

**`JoinStatusResp`** (`join_routes.go:154-162`): `state`, `host_approved`, `aborted`, `expired`, `active`, and (once approved) `host_scope` + `host_endpoint`.

**`JoinConfirmWire`** (`join_routes.go:166-171`): `session_id`, `guest_sig`
(hex ed25519 over E), `guest_ack_sig` (hex ed25519 over E), and the signed
pairwise group invite proof. **`JoinConfirmResp`** (`join_routes.go:181-187`):
`status`, `host_chain`, `tx_hash`, plus optional sync-group bootstrap fields.
The guest requires an active status and the scanned host chain before it marks
the connection complete. ACTIVE sessions retain the original activation hash for their bounded cleanup
grace so an authenticated identical confirmation can recover a lost response.

---

## 2. Federation REST - `/v1/federation/*` (Ed25519-authed)

These routes sit inside the standard signed `/v1/` group. Before app-v23,
trust, policy, and outbound peer controls require the historical **exact node
operator** identity. After app-v23 the stable transport key no longer grants
local control: the same gate requires current CEREBRUM Root or a
current-generation local Admin, and the privileged REST boundary also requires
localhost. The ordinary-agent discovery routes are read-only and
caller-filtered.

### Cross_fed agreement builder (tx-33 / tx-34)

| Method + path | Handler | Auth | Purpose |
|---|---|---|---|
| `POST /v1/federation/cross` | `handleCrossFedSet` (`federation_handler.go`) | Pre-v23 exact operator; app-v23 current local Root/Admin + on-chain authz | Stage remote CA, derive SPKI pin, broadcast tx-33 CrossFedSet with that pin as `PeerPubKey`. |
| `GET /v1/federation/cross` | `handleCrossFedList` (`federation_handler.go`) | Pre-v23 exact operator; app-v23 current local Root/Admin | List on-chain agreements (reads chain state directly; works without the transport wired). |
| `POST /v1/federation/cross/{chain_id}/revoke` | `handleCrossFedRevoke` (`federation_handler.go`) | Pre-v23 exact operator; app-v23 current local Root/Admin + on-chain authz | Best-effort notify the exact active peer, then broadcast local tx-34 and purge the connection generation. |
| `GET /v1/federation/cross/{chain_id}/status` | `handleCrossFedPeerStatus` (`federation_handler.go`) | Pre-v23 exact operator; app-v23 current local Root/Admin | Live reachability preflight against the peer's `/fed/v1/status`. |
| `GET /v1/federation/available` | `handleFederationAvailable` | Registered Ed25519 caller | Probe a bounded page of active peers and return caller-filtered contacts, copy state, and live read authorization. `read_candidate_domains` are policy intersections only; `shared_read_domains` additionally passed negotiated exported-agent authorization (or the legacy exact linked-reader compatibility gate). A local reader restriction invalidates the short discovery cache immediately. Optional `agent_name` and `agent_limit` (default 20, 1–20) use compact status preflight plus a bounded remote substring contact lookup; that named form returns only the peer label and matching contacts, not general policy, capabilities, subtree, or sync metadata. App-v22 `DenyFederatedPipe` suppresses messaging contacts but does not itself revoke exported Read. Never returns endpoints, CA pins, agreement generations, secrets, or mutation controls. |
| `POST /v1/federation/contacts/authorize` | `handleFederatedContactAuthorize` | Registered Ed25519 caller | Local-only reauthorization of supplied chain/domain contact pairs. Returns only input pairs whose agreement remains active/unexpired and whose domain is still readable by this caller; it neither probes a peer nor discloses contacts. |
| `POST /v1/federation/cross/{chain_id}/write` | `handleCrossFedWrite` (`api/rest/federation_write_handler.go`) | Ed25519 + pre-v23 exact operator or app-v23 current local Root/Admin | Reserved compatibility surface. After authority and chain-id validation it returns `501` before parsing an inner credential or dialing a peer. |
| `GET/PUT /v1/federation/cross/{chain_id}/sync` | `handleSyncDomainsGet/Set` (`api/rest/federation_handler.go`) | Ed25519 + pre-v23 exact operator or app-v23 current local Root/Admin | Read or replace local v3 Publish/Subscribe lanes; true legacy links retain their `domains` contract. |

**`CrossFedSetRequest`** (`federation_handler.go`): `remote_chain_id` (≤50 chars), `endpoint` (`https://host[:port]`, no path/query/fragment), `remote_ca_pem`, `max_clearance` (0-4), `allowed_domains` (required; `["*"]` = chain-admin treaty), `allowed_depts` (v11.0 accepts only `["*"]` or empty - dept scoping not yet enforced), `expires_at` (optional, must be future). The remote CA is **staged** and only committed after the tx is authorized on-chain, so an unauthorized set can never overwrite a live pinned CA. App-v23 consensus requires current Root/Admin for both concrete and wildcard scopes; the historical pre-v23 concrete-domain owner exception remains only on the replay-compatible branch (`api/rest/federation_handler.go`; `internal/abci/app.go`).

Agreement generation changes are process-wide serialized across Manager and
REST control surfaces. The lease covers tx-33 through its matching CA/JOIN
activation and tx-34 through local purge. It also cancels and joins that exact
peer's outbound policy-delivery lane; tx-33 then takes the sync-policy write
side while it replaces the effective generation. The fixed lock order is
agreement mutation, per-peer policy delivery, then sync policy. This prevents
set/revoke interleavings from deleting or resurrecting the wrong local
generation, prevents an E1 policy payload from using fresh E2 credentials, and prevents a
completed narrowing from leaving an old broad response in flight
(`internal/federation/manager.go`; `internal/federation/join_routes.go`;
`api/rest/federation_handler.go`).

**`CrossFedSetResponse`** (`federation_handler.go:61-67`): `remote_chain_id`, `spki_pin` (hex), `tx_hash`, `status`. Returns `201 Created`.

`GET /v1/federation/cross` returns `{agreements: []CrossFedListEntry, total}` where each entry (`federation_handler.go:253-264`) carries `remote_chain_id`, `endpoint`, `spki_pin`, `max_clearance`, `allowed_domains`, `allowed_depts`, `expires_at`, `status`, `expired`.

`GET …/status` returns `{remote_chain_id, reachable, peer_time}` on success and
adds the authenticated peer's `network_name`, `capabilities`,
`peer_rbac_grant` (or legacy `sharing_grant`), and `pipe_contacts` when
advertised. These additions give operator MCP clients read-only discovery of
the same directional remote disclosure CEREBRUM consumes; the route remains
pre-v23 exact-operator/app-v23 current-local-Root-or-Admin only and never
returns or mutates this node's outbound policy
(`api/rest/federation_handler.go`). The error response remains
`{remote_chain_id, reachable:false, error}` with `502`; `reachable` stays a bool
across both branches by design.

`GET /v1/federation/available` is the agent-facing broker used by
`sage_federation`. Status probes run concurrently with a maximum of eight and a
single four-second request window. An unavailable peer is omitted for ordinary
callers because no current authenticated grant exists to filter. Read scopes
use the same dotted-subtree semantics as memory ACLs; a local parent grant
covers a remote child, while a remote parent is narrowed to an explicitly
allowed local child. The broker reports that intersection as
`read_candidate_domains`, then asks a peer advertising
`federated-query-availability-v1` to evaluate each exact candidate through the
same peer policy and negotiated exported-agent authorization used by federated
recall. The source also applies the signed caller's local reader-restriction
overlay. Only the returned subset becomes `shared_read_domains` and retains
`remote_permissions[].read=true`. `read_authorization` is `verified`,
`unsupported`, `unavailable`, or `partial`; clients must not present candidates
as readable unless verification completed. This availability check issues no
recall challenge and returns no memory metadata. Copy status exposes only
authorized subscribed domains, saved-copy counts, and reconcile health.

`POST /v1/federation/contacts/authorize` accepts
`{"contacts":[{"remote_chain_id":"chain-a","domain":"example.scope"}]}`
and returns the subset as `allowed_contacts`. It accepts at most 512 unique
chain/domain pairs, each domain at most 256 bytes, and requires the referenced
agreement still be active and unexpired as well as readable by the signed
caller. This is deliberately a local policy check for a short-lived MCP
discovery cache, not a federation directory or a peer-status probe; a local
revoke is therefore effective on the next cache hit.

Federated recall remains an exact-domain opt-in at the REST layer. Operators
and admins may delegate broadly; an ordinary registered caller must hold local
read access to the requested subtree, and every remote record is filtered by
the caller's clearance in addition to the chain treaty ceiling. Semantic calls
carry their original query text and use remote hybrid search, so a peer whose
embedding provider differs can still contribute via its keyword arm. Local and
peer rankings are origin/content deduplicated, reciprocal-rank fused, and
globally capped by `top_k`. Live results are marked `federated_live`; retained
sync copies resolve `sync_origin` and are marked `federated_copy`. Both preserve
origin chain/agent/hash/classification and carry
`trust:"external_untrusted"`.

The notifying revoke response adds `peer_notified` and, when the live notice
failed, `notification_warning`; local revocation still succeeds. A peer that
accepts the notice signs and commits its own tx-34 rather than trusting the
remote node to mutate its chain (`api/rest/federation_handler.go:252-279`;
`internal/federation/revoke_notice.go:113-150`).

`POST …/write` reserves the path and `RemoteWriteRequest` wire type for
compatibility. Its local controller is the exact configured node operator
before app-v23 and current local Root/Admin after app-v23. In the current protocol the control
handler returns `501` before parsing any inner credential or calling a
transport implementation (`api/rest/federation_write_handler.go`). The
Manager's separately reserved `WritePeer` method likewise returns the typed
capability-unavailable error before agreement lookup or network dial
(`internal/federation/remote_write.go:41-45`). Once operator authentication and
chain-id validation succeed, even a malformed preview envelope receives the
same fail-closed `501`; its contents are never interpreted.

### JOIN ceremony - operator localhost control surface

Historical node-operator-only before app-v23; current local Root/Admin after
app-v23 (`federationJoinReady`, `api/rest/federation_join_handler.go`);
off-consensus except for activation. Each endpoint drives the federation
Manager, which performs the peer-facing `/fed/v1/join/*` calls and fires this
node's compatibility tx-33 after human confirmation. Post-v23 that tx actor is
current Root, resolved again at build time; the JOIN identity and pins remain
the stable transport credential. This
low-level API retains the historical scope-shaped fields, but the Manager
accepts only the trust-only empty-domain values documented above. Mutable
authorization belongs to the post-JOIN permission endpoints.

| Method + path | Handler | Wizard step |
|---|---|---|
| `POST /v1/federation/join/host/create` | `handleJoinHostCreate` (`:39`) | H1: open session + enrollment QR |
| `POST /v1/federation/join/host/scan-return` | `handleJoinHostScanReturn` (`:63`) | Host scans the guest's return QR (the anchor) |
| `GET /v1/federation/join/host/{session_id}` | `handleJoinHostStatus` (`:80`) | Host wizard poll (CODE_G, then CODE_H after approve) |
| `POST /v1/federation/join/host/{session_id}/approve` | `handleJoinHostApprove` (`:103`) | Approval #1: verify heard code, set grant, freeze E |
| `POST /v1/federation/join/host/{session_id}/abort` | `handleJoinHostAbort` (`:126`) | Burn the session |
| `POST /v1/federation/join/guest/scan` | `handleJoinGuestScan` (`:143`) | Validate scanned host QR + fetch/pin host CA |
| `POST /v1/federation/join/guest/request` | `handleJoinGuestRequest` (`:173`) | Fire `/fed/v1/join/request`, return CODE_G/CODE_H |
| `POST /v1/federation/join/guest/confirm` | `handleJoinGuestConfirm` (`:212`) | Approval #2: broadcast guest tx-33, tell host to activate |

(All handlers in `api/rest/federation_join_handler.go`.) Bodies: `HostCreateBody{endpoint}`; `HostScanReturnBody{session_id, return_uri}`; `HostApproveBody{typed_code, max_clearance, allowed_domains, mode, direction}`; `GuestScanBody{uri, endpoint}`; `GuestRequestBody{session_id, endpoint, max_clearance, allowed_domains, mode, direction}`; `GuestConfirmBody{session_id, endpoint, host_scope{…}}`. Guest scan/request/confirm return the Manager result structs (`GuestScanResult`, `GuestRequestResult` with `code_g`/`code_h`/`confirm_step`, and `{session_id, status:"active", tx_hash}`).
All caller-supplied JOIN endpoints use the complete explicit-port validation
described above. Repeating the guest's identical final confirmation returns the
original activation hash during the bounded draft lifetime instead of
broadcasting another agreement; CEREBRUM also synchronously latches the first
submission so same-tick clicks share one request.

---

## 3. Dashboard proxy - `/v1/dashboard/federation/*` (cookie-authed)

The browser holds a dashboard session, not the operator's signing key, so it
cannot call the Ed25519-signed REST endpoints. The complete federation surface
is therefore mounted behind the stricter local-operator gate: an authenticated
CEREBRUM operator session or, before app-v23, an exact node-operator-signed
request; after app-v23 an agent-signed privileged request must be current local
Root/Admin. Ordinary
dashboard-authenticated agents cannot inspect ceremonies or change peer policy
(`web/federation_join.go:71-102`, `1021-1037`). Everything remains
off-consensus except the ordinary transactions explicitly described here.
Every route 501s when the transport is not wired (`fedReady`,
`federation_join.go:98-107`).

| Method + path | Handler | Purpose |
|---|---|---|
| `GET /v1/dashboard/federation/shareable-domains` | `handleFedShareableDomains` (`web/federation_permissions.go`) | List existing registered/observed local domains and whether this operator may share them; never creates a domain. A row may include durable `copy_sources:[{chain_id,memory_count}]` from admitted local copies, without peer endpoints, keys, content, or policy metadata. |
| `GET /v1/dashboard/federation/connections` | `handleFedConnections` (`web/federation_join.go:870-933`) | List agreements with `sharing_paused` and durable end-event context for past rows. |
| `GET /v1/dashboard/federation/connections/{chain_id}/permissions` | `handleFedPermissionsGet` (`web/federation_permissions.go:284-410`) | Return `sharing_version`, editable `local_permissions`, `local_paused`, and the authenticated peer's read-only permissions/pause state. `?live=0` deliberately skips the peer probe and returns the durable local snapshot immediately with `remote_known:false`; CEREBRUM uses that for first paint, then consumes the single authenticated connection-status refresh owned by the parent page. |
| `PUT /v1/dashboard/federation/connections/{chain_id}/permissions` | `handleFedPermissionsPut` (`web/federation_permissions.go:492-677`) | Replace this node's complete existing-domain Read/Copy snapshot for the frozen peer. A true `write` field is rejected. |
| `GET/PUT /v1/dashboard/federation/connections/{chain_id}/agent-exposure` | `handleFedAgentExposureGet/Put` (`web/federation_agent_exposure.go`) | Operator-only discovery policy for this connection. GET returns `{remote_chain_id, exposure, agents}`; `agents` is the complete active ordinary roster admitted by the same consensus eligibility checks as PUT, independent of the exposure-filtered contact pages. Metadata includes `agent_id`, `display_name`, `registered_name`, `provider`, and optional `messaging_blocked`. PUT accepts `{mode: "all" | "selected" | "none", agent_ids, expected_revision}`; selected IDs are exact, while all mode includes future eligible agents. Root identities, inactive enrollments, stale Admin generations, and inconsistent projections are excluded. Discovery never grants memory Read or delivery authority. CEREBRUM stages individual/filtered changes beside the directory and applies them with Save visibility. See `internal/federation/agent_exposure.go` (`ListFederatedAgentExposureAgents`, `SetFederatedAgentExposure`). |
| `GET/PUT /v1/dashboard/federation/connections/{chain_id}/agent-exports` | `handleFedAgentExportsGet/Put` (`web/federation_agent_exports.go`) | List or CAS-mutate (`active`/`paused`) the exact active ordinary local agents exported into this pairwise federation. Current owned domains are derived live; classification ceiling and domain exclusions may narrow them. Pause removes the derived memory Read grant. On peers using `node-messaging-v1`, discovery and messaging are independent of exports; legacy contacts still require an export. Revocation is reserved for internal generation retirement. |
| `GET/PUT /v1/dashboard/federation/connections/{chain_id}/reader-restrictions` | `handleFedReaderRestrictionsGet/Put` (`web/federation_reader_restrictions.go`) | List or CAS-mutate receiver-local per-agent deny-all/domain-subtree exceptions. Absent/revoked means default allow; ceremony binding is server-derived and cannot be supplied by the browser. |
| `PUT /v1/dashboard/federation/connections/{chain_id}/pause` | `handleFedPause` (`web/federation_permissions.go:411-456`) | Set `{"paused":true|false}` for this node's directional grant without deleting trust or saved domains. |
| `GET/PUT /v1/dashboard/federation/connections/{chain_id}/sync` | `handleFedSyncGet/Set` (`web/federation_join.go:462-729`) | Read or change directional copy lanes; current UI changes only the receiver's `subscribe_domains` choice. |
| `GET /v1/dashboard/federation/connections/{chain_id}/pipe-contacts` | `handleFedPipeContactsGet` (`web/federation_pipe_contacts.go:34-119`) | Return the explicit memory-export projection as `local_contacts`, automatic messaging membership as `local_node_contacts`, and the peer's authenticated contacts. `local_cursor` and `remote_cursor` continue bounded node-agent pages. Manual domain-only policy never creates a legacy contact. `?live=0` skips the peer probe and reports `remote_known:false`. |
| `PUT /v1/dashboard/federation/connections/{chain_id}/pipe-contacts` | `handleFedPipeContactsPut` (`web/federation_pipe_contacts.go:145-192`) | Legacy exact-contact acceptance control. Current exported agents accept messaging by membership unless `DenyFederatedPipe`; this route never creates export membership or memory authority. |
| `POST /v1/dashboard/federation/connections/{chain_id}/revoke` | `handleFedRevoke` (`web/federation_join.go`) | Commit local tx-34, best-effort notify the peer with the retained exact old credentials, purge locally, and return notification status. |
| `GET /v1/dashboard/federation/connections/{chain_id}/status` | `handleFedPeerStatus` (`web/federation_join.go`) | The panel's cheap authenticated peer reachability preflight. `?retry=1` is reserved for an operator click: concurrent clicks share one bounded route refresh for the exact active JOIN/policy generation and then exactly one authenticated status re-probe. Polling never enters that recovery workflow. Retry copies the exact checked snapshot targets before dialing, treats route-exchange 401/403 as a typed security stop, and revalidates the complete agreement/control tuple after the status response before success. A stale generation is never dialed; an unprovable legacy binding returns explicit pair-again guidance instead of inventing a P2P identity. Typed manager diagnostics distinguish disabled, missing/expired bundles, stale Direct, relay unavailable, trust-generation mismatch, security block, and legacy pair-again. On success the route preserves the peer's advertised `capabilities` plus the peer-scoped `peer_rbac_grant`, legacy `sharing_grant`, and `pipe_contacts` projections from `/fed/v1/status`, while omitting the agreement-binding digest and transport internals. CEREBRUM uses missing current capabilities only as a non-blocking mixed-version warning; capability advertisement is not read authorization, presence, or delivery evidence. |
| `POST /v1/dashboard/federation/groups/refresh` | `handleFedGroupRefresh` (`web/federation_join.go`) | Prompt one bounded group-journal anti-entropy pass and wait for it to finish before CEREBRUM reloads the local group projection. Ordinary group-list polling remains a local SQLite read. |
| `GET /v1/dashboard/federation/join/routes` | `handleFedJoinRoutes` (`web/federation_join.go`) | Return locally prepared Direct/Secure relay candidates. `ready` means prepared locally, not proven reachable and not currently selected. |
| `POST /v1/dashboard/federation/join/host/create` | `handleFedHostCreate` (`web/federation_join.go`) | Host H1; current CEREBRUM sends `transport:"auto"`. `lan` and `internet` remain compatibility inputs for older clients. |
| `POST /v1/dashboard/federation/join/host/scan-return` | `handleFedHostScanReturn` (`web/federation_join.go:1154`) | Host scans guest return QR |
| `GET /v1/dashboard/federation/join/host/{session_id}` | `handleFedHostStatus` (`web/federation_join.go:1173`) | Host wizard poll |
| `POST /v1/dashboard/federation/join/host/{session_id}/approve` | `handleFedHostApprove` (`web/federation_join.go:1185`) | Host approval #1 |
| `POST /v1/dashboard/federation/join/host/{session_id}/abort` | `handleFedHostAbort` (`web/federation_join.go:1235`) | Burn session |
| `POST /v1/dashboard/federation/join/guest/scan` | `handleFedGuestScan` (`web/federation_join.go:1252`) | Guest scan host QR |
| `POST /v1/dashboard/federation/join/guest/request` | `handleFedGuestRequest` (`web/federation_join.go:1278`) | Guest request |
| `GET /v1/dashboard/federation/join/guest/{session_id}/status` | `handleFedGuestStatus` (`web/federation_join.go:1309`) | Guest poll host approval |
| `POST /v1/dashboard/federation/join/guest/{session_id}/abort` | `handleFedGuestAbort` (`web/federation_join.go`) | Propagate a guest-side Stop and zeroize the local draft |
| `POST /v1/dashboard/federation/join/guest/confirm` | `handleFedGuestConfirm` (`web/federation_join.go:1343`) | Guest approval #2. A dropped reply can trigger one identical retry within the same peer deadline. HTTP 502 with `status: "confirmation_pending"` means the local agreement committed but the host reply is missing. Retry with the original session, endpoint and scope. Going back does not undo the agreement. |

(JOIN handlers live in `web/federation_join.go`.) The dashboard owns automatic
route intent and the fixed trust-only compatibility scope; the remaining join
request/response bodies mirror the operator REST bodies of §2. Scan/paste calls
use the bounded five-minute discovery context above; the underlying session
remains bounded to 15 minutes.

The dashboard connection-status response is HTTP `200` for both successful and
failed probes so a row does not disappear during recovery. A failure includes
`reachable:false`, `error`, and a typed `failure_state` (`locked`, `offline`,
`old_peer`, `route_failure`, `trust_failure`, `security_blocked`, or
`disabled`). It may also retain historical `route` diagnostics, but CEREBRUM
must render `failure_state` first; a previous Direct/Relay success cannot
override a current trust or reachability failure
(`web/federation_route_status.go`; `web/static/js/federation-route-state.js`).

Failed authenticated status probes retain `route.request_failure` operational
metadata: the sanitized status `endpoint`, `transport_verdict`, optional
`http_status`, bounded `candidates`, and an operator `remedy`. Each candidate
contains `kind`, `target`, and `verdict` and is recorded only when its dial
actually starts, after any race delay; at most eight are retained. A
`p2p_selector_started` flag reports entry into a selector even when a custom
selector does not provide candidate hooks. An absent relay attempt therefore
does not prove relay unavailability. Connected transport can coexist with an
HTTP, response-decoding, or peer-identity failure. Candidate snapshots cannot
be rewritten by a late losing worker (`internal/federation/request_diagnostics.go`;
`internal/federation/client.go`, `fetchPeerStatusWithHeaders`;
`internal/federation/routes.go`, `RouteDiagnostics`;
`cmd/sage-gui/federation_routes.go`, `dialFederationP2PRouteTargets`).

Reply delivery preflight checks the exact originating chain and its current
policy epoch before probing that recorded peer's `/fed/v1/status`. A failed
probe keeps the completed reply and return event for the existing retry path;
its persisted outbox `last_error` now names the failing endpoint, verdict,
actual candidate attempts, and the same remedy. URL credentials, queries,
fragments, raw transport messages, and peer response bodies are excluded.
Recipient-resolution HTTP problems keep their generic responses, so this
operational evidence does not become a directory or authorization proof
(`internal/federation/pipe_outbox.go`, `preflightPipelineResultPeer`,
`recordPipelineDeliveryError`; `internal/federation/request_diagnostics.go`;
`api/rest/pipe_handler.go`, `writeRemotePipeTargetError`).

CEREBRUM treats this as an admin-management surface: active connection rows
open their Read/Copy details and expose the everyday Pause/Resume action;
permanent Revoke lives inside the expanded danger section. Revoked/expired rows
are retained for accountability but collapsed under `Past connections` by
default, avoiding dead-row clutter. A peer-originated revoke also produces an
immediate toast plus a persistent dismissible explanation above the collapsed
history, and a failed poll retains the last good rows and any unsaved permission
draft instead of rendering a false empty state (`web/static/js/app.js`,
`FederationPage`). On a wide viewport the initial host exchange shows “they scan
this SAGE” and “scan their SAGE back” side by side; it stacks into the page's
real vertical scroll container on narrow/short viewports and bounds the camera
preview so it cannot be cut off (`web/static/js/app.js:11928-11950`;
`web/static/css/sage.css:4597-4604`, `4726-4753`, `4870-4892`).

The main MRI view also renders a **Domain sources** panel. `Local domains` means
the memory is stored on this SAGE (including a federated copy retained here);
`Shared domains` means an active peer currently advertises Read/Copy access.
Each shared row names its source SAGE and distinguishes live Read, Copy offered,
Copy saved here, paused access, and a last-known persisted Copy route while the
peer cannot be reached. A local copied domain retains its `copied from` origin
after Pause or Revoke; stopping a connection never rewrites a foreign copy as
native. Remote-only domains remain catalogue rows rather than
fake MRI nodes, because the graph still represents this node's stored brain
(`web/static/js/domain-inventory.js`; `web/static/js/app.js`,
`BrainDomainInventory`).

The same expanded detail contains **Agent work requests**, not a chat composer.
Every surfaced message is untrusted request content, never system/user
authority. MCP marks inbox payloads `authority:"request_only"` with an explicit
prompt-injection warning; results are `authority:"data_only"`. This applies to
local and federated agents alike, while federated content additionally carries
`trust:"external_untrusted"`. Receiving agents must independently authorize
consequential actions against their current user/task and policy.
For local surfaced recipients, the operator independently enables inbound work
from that peer; a recipient must be active and currently hold ordinary local
level-1 Read access to a shared domain (the owner is eligible by definition). Every
new/changed contact starts Off. CEREBRUM shows remote friendly handles but
makes exact `agent@chain` the primary copyable address. Saving a changed domain
snapshot warns that enabled contact choices will reset, then refreshes both
projections authoritatively. The independent `DenyFederatedPipe` restriction
still wins over ownership and domain access. Access Controls exposes that one
restriction as the explicit **Allow messages from connected SAGEs** switch;
the Federation agent picker detects a blocked local agent before changing the
shared-domain snapshot and points the operator to that control. Pause preserves the domain and contact choices
while suspending delivery
(`web/static/js/app.js`, `web/static/js/appv23-policy.js`,
`web/federation_pipe_contacts.go:20-107`).

The permissions `PUT` body is
`{"expected_version":"<sharing_version from GET>","permissions":[{"domain":"tii.work","read":true,"write":false,"copy":true}]}`.
Use the opaque version returned with the reviewed local rules. A missing version
returns 428; a changed pairing or policy returns 412 before replacement. Never
replay a draft against a new version without review. Successful responses
return the saved version. A 409 with `copy_alignment_pending:true` also returns
the saved rules and version: retry delivery using that same snapshot.
A missing or null permissions list returns 400.
It is a full snapshot: omitted domains are removed, and an empty array is
deny-all. Only concrete domains already present in the local catalogue and
controlled by the operator may be enabled
(`web/federation_permissions.go:443-506`). A trailing `*` in the UI
is a prefix filter, and bulk actions affect only visible rows, so filtering
`tii*` is a convenient way to grant the same verb across existing TII domains
without creating a wildcard permission (`web/static/js/app.js:12014-12021`,
`12153-12165`). Read and Copy stay boundary permissions and do not create an
ordinary AccessGrant. The versioned `write` member must remain false;
`write:true` returns `400` with the consensus-bound-ingress explanation
(`web/federation_permissions.go:408-437`, `463-494`). Saving Copy also aligns
the source's transport Publish lane while
preserving this node's independent Subscribe choices
(`web/federation_permissions.go:530-571`).

**Trust boundary:** JOIN/revoke changes trust with the operator's ordinary
tx-33/tx-34. Read and Copy policy remains off-consensus. Permission updates do
not mint an ordinary AccessGrant; preview-era managed grants are cleanup-only.
Federation Write is unavailable, while accepted copies enter through ordinary
tx-1 submission. `sage-gui` retires tracked preview grants synchronously before
binding application listeners and refuses startup if cleanup cannot be confirmed
(`runServe` in `cmd/sage-gui/node.go:1960-1969`).

---

## Source trail (v12 preview) — `GET /v1/dashboard/memory/{id}/lineage`

The local CEREBRUM operator can inspect one record on an active app-v30 node.
The response includes `chain_id`, the full `record`, available creation-time
signing principal IDs in `signers` (Root is labeled), and excerpts in
`sources` and `derivatives`. Every record includes `id`, `content_hash`,
`author`, `domain`, `created_at`, `status`, and `content`. A challenged record
is explicitly marked. A hash-only co-commit may have no text.

Only canonical `derived_from` assertions matching the local chain, memory ID
and SHA-256 hash qualify. Both endpoints must pass current projection checks.
Reverse traversal checks the first `child_window` (32) reverse index entries
against their forward assertions. No hidden counts or cursors are returned.
An empty result does not establish that there were no other sources. Responses
are not cached. Unavailable records return 404; unavailable verification or
inactive lineage support returns 503. See `web/authenticated_lineage.go` and
`internal/store/memory_graph_lineage.go`.

## 4. The brain as a tool - `GET /v1/dashboard/memory/{id}/related`

Powers the MRI click-to-explore "train of thought" board. Cookie-authed dashboard route (`web/handler.go:328`), handler `handleMemoryRelated` (`web/memory_related.go:98-325`).

**Query params:** `k` (default 50, capped at 120; `memory_related.go:31-32`, `105-111`).

**Auth / RBAC:** an MCP-agent request (carrying `X-Agent-ID`) is restricted to its visible agents; the operator dashboard (cookie session, no `X-Agent-ID`) sees all (`resolveAgentRBAC`, `memory_related.go:120-125`). `404` if the memory is not found.

**How related memories are ranked** (no embeddings required, `memory_related.go:17-28`): chain lineage via `parent_hash` (weight 6.0, `chain`), shared tags (2.0, `same-topic`), full-text content overlap (FTS when available, else in-process word overlap on an encrypted vault; `similar`), and same-domain high-confidence filler (0.25, `same-lobe`) so the panel is never empty. Ties break on memory id for stability.

**Parent resolution:** a correction's `parent_hash` is the original record's
SHA-256 content hash, not its UUID (`internal/mcp/tools.go`, `toolRemember`).
SQLite and PostgreSQL first accept an exact legacy memory-ID pointer, then
resolve the indexed hash with at most two matching metadata rows, without
loading parent content. Zero or multiple hash
matches yield no chain relation; visibility filtering does not turn an
ambiguous hash into a unique parent. The selected record must still pass the
handler's visibility check before content loading and canonical-projection
check before disclosure. Ordinary lookup/load failures omit the chain signal;
a visible parent's canonical mismatch still fails the response closed
(`internal/store/memory_lineage.go`, `FindMemoryParent`;
`web/memory_related.go`, `handleMemoryRelated`). The MRI graph follows the same
resolution and only draws a parent edge to a validated node already rendered
in that response (`web/handler.go`, `computeGraphJSON`). Persisted pointers
and consensus semantics remain unchanged. Third-party stores without the
optional `MemoryLineageStore` retain exact-ID lookup only
(`web/memory_lineage.go`, `findMemoryParent`).

**Response** (`memory_related.go:256-261`):

| Field | Type | Notes |
|---|---|---|
| `id` | string | the clicked memory id |
| `domain` | string | its domain tag |
| `content` | string | truncated to 160 chars |
| `related` | []RelatedMemory | ranked list |

**`RelatedMemory`** (`memory_related.go:38-50`): `id`, `content` (≤160 chars), `domain`, `confidence`, `corroboration_count`, `status`, `created_at` (RFC 3339), `memory_type`, `kind` (`do` | `dont` | `observation` | `note` - the board columns, `classifyKind`, `:56-68`), `relation` (`chain` | `same-topic` | `similar` | `same-lobe`), `score`.

**Trust boundary:** read-only over local chain state; no consensus writes, no federation calls.

---

## Directional domain Copy (peer-RBAC v3; legacy v1/v2 compatible)

Copy is opt-in store-and-forward replication of committed memories in concrete
domain subtrees over the authenticated federation transport. It is not implied
by trust or Read. Everything about routing and copy policy is off-consensus (no
fork); accepted copies enter the receiving chain as ordinary locally
authorized `TxTypeMemorySubmit` transactions and pass the receiver's normal
consensus gates. The historical operator signs before app-v23; current
CEREBRUM Root signs after app-v23.

### Source permission and receiver choice

For a direct v3 peer, the source grants `Copy` in its normal peer-RBAC snapshot
and publishes that domain. The receiver independently decides whether to retain
it in local `subscribe_domains`. Effective source egress is:

```
connection not paused ∩ source PeerRBAC Copy ∩ source Publish ∩ receiver Subscribe
```

Receiver admission independently rechecks `remote Publish ∩ local Subscribe`.
An absent peer-RBAC policy and a configured-empty policy both deny v3 Copy; v3
never falls back to tx-33. These intersections and the fail-closed identity/CA
binding are applied by `pairwiseEgressPolicy`
(`internal/federation/sync_outbox.go:571-622`) and `pairwiseIngressPolicy`
(`internal/federation/sync_outbox.go:628-662`).

Both original host and original guest may publish their own Copy offer and
subscription after JOIN. They cannot edit the other node's choice. Lanes are
complete, sorted, revisioned snapshots: an omitted lane is preserved by the
dashboard API, while an explicit empty array clears that lane. Changing either
lane requires no re-pair (`web/federation_join.go:414-527`). Subtree semantics
remain: selecting `hr` covers `hr.public`.

The permissions endpoint keeps the local Publish lane aligned with the current
peer-RBAC `Copy` rows while preserving the receiver's separate Subscribe lane
(`web/federation_permissions.go:530-571`). `SetDirectionalSyncPolicy` also
rejects any v3 Publish domain that lacks the source's current `Copy` grant, so a
caller cannot bypass the permissions UI (`internal/federation/sync_policy.go:252-306`).

The permission and lane snapshots can still be edited while paused; those are
local configuration changes, while effective network authorization stays
deny-all until Resume. Pending directional policy—including its domain
labels—is withheld from the peer while paused, and Resume nudges delivery of
only the latest saved revision. Policy delivery is bounded, uses the exact
agreement snapshot that produced its payload, and is canceled/joined by Pause,
revoke, or re-pair before their generation change completes. Claimed Copy work
remains retryable rather than being terminally rejected if Pause races a drain.
The same per-edge pause gate runs before group-owner and relay routing, so group
membership cannot bypass an operator's temporary stop
(`internal/federation/sync_outbox.go`; `internal/federation/sync_policy.go`).

### `PUT /fed/v1/sync/policy` (peer-facing, behind `peerAuth`)

Current direct peers exchange
`{version:3, epoch, revision, publish_domains, subscribe_domains}` and receive
`{status, revision}`. The receiver requires an active frozen chain/operator/CA
binding, validates concrete domains, verifies the monotonic revision and
snapshot hash, and atomically replaces that peer's remote lanes
(`internal/federation/sync_policy.go:154-196`, `221-249`). Replays are
idempotent; conflicting content at the same revision fails closed.

Versions 1 and 2 retain the historical host-controlled `domains` snapshot for
compatibility with legacy links. Current dashboard links use v3. A historical
tx-33/sync-domain fallback never becomes a v3 Copy grant.

### `POST /fed/v1/sync/push` (peer-facing, behind peerAuth)

`{items: [{origin_chain_id, origin_memory_id, origin_created_at, domain, classification, memory_type, confidence_score, content, content_hash, tags}]}` - max 8 items, 64KB content each, and at most 32 canonical tags of 128 bytes each; `content_hash` must equal sha256(content). For pairwise delivery the origin chain must equal the authenticated peer. A different origin is accepted only as an authorized sync-group relay with a verifiable origin signature (`internal/federation/sync_server.go:140-160`, `535-553`). Handler: `handleSyncPush` in that file.

For a direct v3 origin, admission uses the Copy/Subscribe intersection instead
of tx-33 domain scope. For a v3 group relay, the exact active group
owner/member/domain projection is a separate RBAC capability: it neither
borrows nor requires the direct pairwise Copy/Subscribe lanes. It still sits
under the original JOIN trust edge, so the live relayer must match that edge's
frozen chain/operator/CA binding before any group capability is considered.
Membership removal closes the group lane without changing transport trust;
JOIN revocation closes every lane. Legacy pairwise and legacy group-relay paths
retain their historical tx-33 treaty gates. All paths then enforce
`classification <= max_clearance`, idempotency through the `sync_origin`
ledger, cross-domain duplicate protection, vault-locked retry behavior, and
ordinary locally authorized submission. After app-v23 the receiver resolves
current Root for this new local `MemorySubmit`; it never grants the remote
origin or retired transport key a local write identity
(`internal/federation/sync_server.go`).

Group member/domain removals also commit an audit-only subchain-head anchor as
an ordinary fact in the reserved `sage-syncaudit-<group_id>` namespace. This is
consensus evidence for anti-truncation, not user knowledge: it remains in the
ledger and portable backups, while CEREBRUM excludes the reserved namespace
from memory search/list, headline counts, graph/timeline, related-memory,
ownership, unregistered-agent, and federation share-policy surfaces and rejects
direct dashboard edits to those records. Both the periodic and commit-tail
outbox candidate paths reject the namespace, so an audit anchor cannot itself
replicate as shared content (`internal/federation/sync_removal.go`;
`internal/store/sync_tables.go`; `web/internal_memory_visibility.go`).

For relays, `sync_origin` also stores the exact verified origin operator key.
Digest enumeration and sender routing require that key and its signature to
match the origin roster entry in the same eligible group as sender/receiver;
same-domain groups are tried independently so a lexically earlier group with a
different origin key cannot shadow the correct route. The sender verifies the
persisted provenance again before the network call, and the receiver accepts
only a signature under one of its eligible same-group origin keys
(`internal/store/sync_group_tables.go`; `internal/federation/sync_outbox.go`;
`internal/federation/sync_server.go`).

Per-item outcomes: `accepted`, `duplicate`, `rejected_cross_domain_dup`,
`rejected_clearance`, `rejected_not_consented`, `rejected_domain_scope`,
`rejected_write_access`, `rejected_origin_sig`, `rejected_not_admitted`, and
`retry` (`internal/federation/types.go:215-252`).

### `POST /fed/v1/sync/digest` (peer-facing, behind peerAuth)

Anti-entropy: the sender asks which of its memories the receiver has already
**admitted** in a domain subtree. `{domain, after, limit}` -> `{consented,
consented_domains, origin_memory_ids (sorted asc), next_cursor}` - cursor-paged,
2000 ids per page. It is answered from the admitted-origin ledger, not the
current committed set, so the receiver's sovereign lifecycle can deprecate a
copy later without re-opening delivery. Policy/clearance rejections are not
recorded there and remain eligible after permissions change
(`internal/federation/sync_server.go:239-310`, `452-514`).

`GET /fed/v1/status` now advertises `capabilities: ["sync"]` when the backend supports it; pre-v11.5 peers 404 on the sync routes and the sender parks deliveries on a 1-hour backoff.

### Local operator surfaces

| Route | Purpose |
|---|---|
| `GET /v1/dashboard/federation/connections/{chain_id}/sync` | Return local/remote Publish and Subscribe lanes plus revision state and `subscription_version`. |
| `PUT /v1/dashboard/federation/connections/{chain_id}/sync` | For v3, replace `publish_domains` and/or `subscribe_domains`; omitted lanes are preserved. When changing `subscribe_domains`, send `expected_version` from the reviewed `subscription_version`. The dashboard never replaces Publish when saving “Save here”. |
| `GET .../sync/status` | Outbox counts per state, rejected rows with reasons, pending retry schedule, last anti-entropy run, peer consent, and unsupported-peer state. |
| `GET/PUT /v1/federation/cross/{chain_id}/sync` | Signed operator surface for the same v3 directional lanes; true legacy v1/v2 links retain the old host-controlled `{"domains": [...]}` model. |

For receiver edits the opaque version covers the pairing and current local
subscription list. It is independent of the delivery revision: changing an
outgoing offer alone does not invalidate an incoming review. Missing versions
return 428; stale versions return 412 without replacing either direction.
Fetch the latest choices and have the operator review again before applying a
new selection. Use the version returned by the successful save for later edits
(`internal/federation/sync_policy.go`, `UpdateReviewedSyncPolicy`).

The v3 dashboard and signed REST GET/PUT response fields include
`publish_domains`, `subscribe_domains`, `remote_publish_domains`, and
`remote_subscribe_domains` (`web/federation_join.go:462-680`;
`api/rest/federation_handler.go:447-518`, `676-719`). The signed PUT accepts
either or both directional fields, preserves an omitted lane, and clears an
explicit empty lane. It rejects the legacy `domains` field on v3; legacy links
reject directional fields. Revoking an
agreement atomically purges the peer's sync domains, queued deliveries,
controller binding, cached CA/seed, and persisted P2P route. Durable
pending-origin quarantine markers are retained until an exact committed mirror
can be promoted, because deleting an ambiguous in-flight marker could later
make a committed foreign copy look native.

### Delivery semantics - the honest version

- **Sender**: a 30s drainer scans committed memories in effective Copy subtrees into a durable outbox (`sync_outbox`, survives restarts; recovery is the scan itself - no watermark), delivers in batches of 8, and re-runs **every** gate at send time (withdrawn Copy, removed receiver subscription, narrower legacy scope, or a re-domained/re-classified memory drops out). A commit-tail hook accelerates delivery; the poll is the correctness backstop. Backoff `min(30s * 2^attempts, 1h)`. Vault-locked content defers without burning attempts.
- **"Delivered" means handed to the peer's pipeline.** The copy lands `proposed` (co-commit-style direct commit does not apply) and the receiver's own voter governs it. Peer lifecycle stays sovereign: decay, corroboration, and deprecation never propagate in either direction.
- **The copy's on-chain author is the receiving node's operator agent** - everything entering chain state is a locally-signed tx. Origin truth (`origin_chain_id`, `origin_agent_pubkey`, `origin_memory_id`, `origin_created_at`) lives in the receiver's off-consensus `sync_origin` ledger.
- **Direct pairwise copies are never silently re-forwarded.** An A->B copy cannot become B->C merely because B trusts C. Re-forwarding exists only through an explicit sync-group relay in which A, B, and C are exact active members for that domain and A's stored origin signature verifies under A's same-group roster key.
- Before broadcasting a received copy, the receiver writes a durable pending-origin quarantine keyed to its deterministic local memory ID and immutable content/domain/classification/type/operator tuple. Commit watchers and restart scans treat pending and admitted origins alike for loop prevention. After a crash, retry promotes an exact already-committed copy without rebroadcasting. A definitive rejection removes the marker; an ambiguous timeout retains it, including across revocation, because the transaction may still commit later.
- Copies arrive **without embeddings** (semantic recall needs a receiver-side re-embed; keyword/FTS recall works immediately). User tags are replicated with the memory in v11.6.
- SQLite-only: Postgres-backed nodes disable sync loudly (501 on the routes, drainer no-op, no `sync` capability).
- **First sync into a domain that does not yet exist on the receiver auto-registers that domain** with the receiving node's operator agent as owner (a level-2 self-grant), exactly as an ordinary local submit into a new domain does. This is a consensus-visible RBAC effect triggered by a peer's push - benign (the receiver's own operator owns it, never the peer) but worth knowing: an operator wanting tighter control should pre-create the domains they consent to sync.
- **Rejections are re-evaluable, not permanent.** Only admissions are recorded on the receiver; a `rejected_not_consented` / `rejected_domain_scope` / `rejected_clearance` outcome is receiver-config-dependent and stays retryable on the sender (long backoff, attempt-capped), so widening permission, subscription, or clearance later lets a backlog self-heal. A `rejected_cross_domain_dup` is content-derived and terminal on the sender. The duplicate check only inspects domains visible to that peer (peer-RBAC Read for v3, treaty scope for legacy), so it never reveals hidden-domain holdings.


### Automatic agent messaging after trusted pairing

Peers negotiate `federated-node-messaging-v1` in authenticated status and the
client capability header. Their active ordinary agents are exposed as
`node-messaging-v1` contacts with an empty domain list. Memory ownership,
agent exports, Read grants and Copy subscriptions are not required. Root and
historical Root credentials, inactive or inconsistent enrollments are excluded;
`DenyFederatedPipe` remains a hard messaging block. These contacts grant no
memory authority. Existing domain Read/Copy checks are unchanged.

`POST /fed/v1/pipe/contacts/lookup` accepts a targeted `target` or `name` with
`authorization_mode:"node-messaging-v1"`. Enumeration instead supplies
`list:true`, an optional `after` agent cursor, and a bounded `limit` (maximum 20).
`grant.next_cursor` continues the scan even when a candidate page contains no
eligible contacts. The cursor is an encrypted roster position bound to the exact agreement and
expires after 30 minutes. It grants no authority; each page evaluates current
standing. Filtering a credential also hides its identity from continuation metadata. `total` on enumeration is the returned
count plus one when another candidate page exists, not a global roster count.

Ordinary `GET /v1/federation/available` exposes continuation as
`next_agent_cursor` per connection; pass it as `agent_cursor` alongside the exact
`peer_chain`. Old peers retain their explicit-export protocol, and queued
messages retain their original authorization mode throughout delivery/retry.

Sources: `internal/federation/node_contacts.go` (`buildNodeContactPage`,
`ListRemoteNodeContacts`); `internal/federation/pipe_contacts.go`
(`buildPipeContactGrantForCandidates`, `pipeContactID`);
`internal/federation/pipe_targets.go` (`lookupRemotePipeContacts`);
`api/rest/federation_handler.go` (`handleFederationAvailable`);
`internal/store/pipeline_transport.go` (transport mode persistence).

### Federation connectome and operator activity (v11.20.1)

The Federation landing page provides a connectome and a text-equivalent List
view. Each cluster is one trusted SAGE; agents are loaded through the existing
operator-only, bounded `pipe-contacts` pages. Search covers the loaded pages.
The diagram displays at most 24 matching agents per node; List retains all
loaded agents. At most six peers are displayed per node page, with two directory
requests in flight. Agent paths appear only for the selected agent and only
when both peer-specific contact grants support automatic node messaging.
They describe permitted messaging, not running-agent presence or memory access.
Ambient drift is decorative and independent of transport; it pauses for pointer
or keyboard interaction and hidden tabs, has an explicit toggle, and respects
reduced-motion preferences.
See `web/static/js/federation-connectome.js` (`FederationConnectome`,
`permittedNodePair`).

`GET /v1/dashboard/federation/activity` is an operator-only metadata snapshot;
`Accept: text/event-stream` streams named `federation_activity` snapshots. This
route is separate from the global dashboard event vocabulary. Each item has
`id`, `chain_id`, `source`, `target`, `direction`, `kind`, `state`, and `at`.
It contains no payload, intent, result text, proof, or diagnostic error. It reads
at most the latest 100 transport observations for records created or delivered
in the last 24 hours, plus replies received during that window, and filters to
currently active, unexpired trusted chains. Outbound states distinguish pending,
delivered and failed; inbound observations are received sends or replies.
`at` is delivery/receipt time when available, otherwise creation time, not a
fabricated failure timestamp. This is a bounded view of records observed by
this node, not a federation-wide durable event log.

The stream reconciles snapshots every two seconds, rechecks operator access
and active trust, uses the existing stream admission budget, and reconnects
through authentication after 20 seconds. Initial/reconnected snapshots populate
history without pulses; changes on an uninterrupted stream may animate only
when both endpoints are in the loaded diagram. Hidden pages close the stream.
When both endpoints are present, **View retained conversation** requests
local pipeline history separately with `direction=network`. The local agent is
the outbound source or inbound target, including for replies. **Find linked message** adds
the event ID, direction and kind to that scoped read. Outgoing events resolve
through the local outbox. Incoming sends use the local message ID; incoming
replies use `reply:` plus the original completed message ID. No activity read claims,
acknowledges, retries, or sends work. See
`web/federation_activity.go` (`handleFedActivity`) and
`internal/store/federation_activity.go` (`RecentFederationActivity`).

Connection selection opens controls for existing pause/revoke operations and
memory sharing. Removing trust retains its existing explicit confirmation.
Dragging or selecting domains into Read, Copy or Clear domain permissions changes only
the permission draft; saving remains explicit. Removing a memory grant does
not remove automatic node messaging, revoke separate agent exports or matching
ancestor-domain permissions, or erase copies already held by a peer.
The pairing flow remains the same independently verified, two-sided trust
ceremony; the revised onboarding explains Exchange codes → Verify together →
Explore agents without changing proofs or approval conditions.
