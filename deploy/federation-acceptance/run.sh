#!/bin/sh
set -eu

ROOT=$(CDPATH= cd -P -- "$(dirname "$0")/../.." && pwd -P)
COMPOSE="$ROOT/deploy/federation-acceptance/docker-compose.yml"
STATE=${FED_ACCEPTANCE_STATE:-}
MODE=${1:-full}
PORT_A=${FED_NODE_A_PORT:-28080}
PORT_B=${FED_NODE_B_PORT:-28081}
export FED_NODE_A_PORT=$PORT_A FED_NODE_B_PORT=$PORT_B
CHURN_IDS=""
MCP_TIMEOUT_SECONDS=${FED_ACCEPTANCE_MCP_TIMEOUT_SECONDS:-100}
RUN_TOKEN=${FED_ACCEPTANCE_RUN_TOKEN:-$(date +%s)-$$}

dc() { docker compose -f "$COMPOSE" "$@"; }
die() { echo "federation acceptance: $*" >&2; exit 1; }
phase() { echo "==> $*"; }
monotonic_ms() { node -e 'process.stdout.write(String(process.hrtime.bigint() / 1000000n))'; }
api() { dc exec -T "$1" federation-acceptance-client "$2" "$3" "${4:-}"; }
jfield() {
  printf '%s' "$1" | node -e 'let v=JSON.parse(require("node:fs").readFileSync(0,"utf8")); for (const k of process.argv[1].split(".")) v=v[k]; process.stdout.write(typeof v === "string" ? v : JSON.stringify(v))' "$2"
}
mcp_call() {
  svc=$1 tool=$2 args=$3
  case "$svc" in
    node-a) project=voice-bridge-a ;;
    node-b) project=voice-bridge-b ;;
    *) die "unknown MCP acceptance service $svc" ;;
  esac
  # A claim belongs to its MCP session. The helper claims and replies in
  # sequence on one stream and validates the response to each call.
  node "$ROOT/scripts/federation-acceptance-mcp.mjs" "$tool" "$args" \
    docker compose -f "$COMPOSE" exec -T \
    -e SAGE_PROVIDER=mynah -e SAGE_PROJECT="$project" \
    -e SAGE_IDENTITY_PATH=/root/.sage/agents/mynah/agent.key "$svc" \
    timeout "$MCP_TIMEOUT_SECONDS" sage-gui mcp
}
remember_committed() {
  remember_svc=$1 remember_args=$2
  remember_result=$(mcp_call "$remember_svc" sage_remember "$remember_args")
  node -e '
    const result = JSON.parse(process.argv[1]);
    if (result.skipped || result.status === "skipped" || result.status === "rejected") {
      console.error(`sage_remember did not create a memory: ${JSON.stringify(result)}`);
      process.exit(1);
    }
    if (!result.memory_id || result.committed !== true) {
      console.error(`sage_remember did not confirm a committed memory: ${JSON.stringify(result)}`);
      process.exit(1);
    }
  ' "$remember_result" || die "sage_remember on $remember_svc did not commit a new source memory"
  jfield "$remember_result" memory_id
}
wait_health() {
  url=$1
  i=0
  until curl --max-time 3 -fsS "$url/health" >/dev/null 2>&1; do
    i=$((i + 1)); [ "$i" -lt 90 ] || die "$url did not become healthy"
    sleep 1
  done
}
container_id() { dc ps -q "$1"; }
network_ip() {
  docker inspect -f '{{json .NetworkSettings.Networks}}' "$(container_id "$1")" |
    node -e 'const nets=JSON.parse(require("node:fs").readFileSync(0,"utf8"));
      const ip=nets[process.argv[1]]?.IPAddress;
      if (!ip) process.exit(1);
      process.stdout.write(ip)' "$2"
}
lan_ip() { network_ip "$1" "$LAN_NAME"; }

# Probe the exact peer. Both /health and a cached previous route can look
# healthy while the authenticated request failed.
wait_route() {
  route_deadline=$(( $(date +%s) + 100 ))
  while :; do
    if route_status=$(api "$1" GET "/v1/dashboard/federation/connections/$2/status") &&
       printf '%s' "$route_status" | node "$ROOT/scripts/federation-acceptance-route.mjs" "$2" "$3"; then
      echo "verified $1 peer route: $3"
      return
    fi
    [ "$(date +%s)" -lt "$route_deadline" ] || die "$1 peer route did not become $3"
    sleep 2
  done
}
verify_routes() {
  [ "$MODE" = full ] || return 0
  wait_route node-a "$chain_a" "$1"
  wait_route node-b "$chain_b" "$1"
}

cleanup() {
  for cid in $CHURN_IDS; do docker stop --time 1 "$cid" >/dev/null 2>&1 || true; done
  dc down >/dev/null 2>&1 || true
  if [ -n "$LAN_ID" ]; then docker network rm "$LAN_ID" >/dev/null; fi
}

case "$MODE" in topology|full) ;; *) die "expected topology or full";; esac
# Pre-consent seeds need a fresh pair; a previously subscribed profile
# would turn the backfill check into ordinary incremental delivery.
umask 077
if [ -z "$STATE" ]; then STATE=$(mktemp -d /tmp/sage-fed.XXXXXXXX); fi
STATE=${STATE%/}
case "$STATE" in /tmp/*|/private/tmp/*) ;; *) die "state must be below /tmp";; esac
node -e '
  const fs = require("node:fs"), path = require("node:path");
  const dir = process.argv[1];
  if (/[:\n]/.test(dir) || path.resolve(dir) !== dir) process.exit(1);
  const parent = fs.realpathSync(path.dirname(dir));
  const tmp = fs.realpathSync("/tmp");
  if (parent !== tmp && !parent.startsWith(tmp + "/")) process.exit(1);
  if (fs.existsSync(dir) && (fs.lstatSync(dir).isSymbolicLink() || fs.readdirSync(dir).length)) process.exit(1);
' "$STATE" || die "state must be a new or empty private directory under /tmp"
mkdir -p "$STATE/a" "$STATE/b" "$STATE/relay"
export FED_ACCEPTANCE_STATE=$STATE
echo "Fixture state: $STATE"
# Resolve Compose's real project-scoped names rather than duplicating a
# release prefix in this script. Never adopt an existing stack or shared LAN.
configuration=$(dc config --format json)
active=$(dc ps -aq)
[ -z "$active" ] || die "acceptance project already in use"
LAN_NAME="sage-acceptance-lan-$(date +%s)-$$"
LAN_ID=""
trap cleanup EXIT
trap 'exit 1' INT TERM
phase "build relay and one shared SAGE image"
if [ "${FED_ACCEPTANCE_SKIP_BUILD:-0}" != 1 ]; then dc build relay node-a; fi
phase "start isolated relay"
dc up -d --wait --wait-timeout 60 relay
i=0
while :; do
  RELAY_ADDR=$(dc logs relay 2>&1 | sed -n 's|.*\(/dns4/relay/tcp/4001/p2p/[A-Za-z0-9]*\).*|\1|p' | head -1)
  [ -n "$RELAY_ADDR" ] && break
  i=$((i + 1)); [ "$i" -lt 60 ] || die "could not discover relay peer ID"
  sleep 1
done

render_config() {
  name=$1 dir=$2
  sed -e "s|__RELAY_ADDR__|$RELAY_ADDR|g" -e "s|__NETWORK_NAME__|$name|g" \
    "$ROOT/deploy/federation-acceptance/config.template.yaml" > "$dir/config.yaml"
}
[ -f "$STATE/a/config.yaml" ] || render_config docker-a "$STATE/a"
[ -f "$STATE/b/config.yaml" ] || render_config docker-b "$STATE/b"

phase "start nodes on different private networks (relay-only reachability)"
dc up -d node-a node-b
wait_health "http://127.0.0.1:$PORT_A"
wait_health "http://127.0.0.1:$PORT_B"

phase "same-LAN topology"
LAN_ID=$(docker network create --internal "$LAN_NAME")
docker network connect --alias node-a "$LAN_ID" "$(container_id node-a)"
docker network connect --alias node-b "$LAN_ID" "$(container_id node-b)"
dc exec -T node-a getent hosts node-b >/dev/null
dc exec -T node-b getent hosts node-a >/dev/null

if [ -n "${FED_ACCEPTANCE_PAIR_COMMAND:-}" ]; then
  phase "pair nodes and enable reciprocal Mynah read/message contacts"
  sh -c "$FED_ACCEPTANCE_PAIR_COMMAND"
else
  phase "automatic real JOIN ceremony over LAN"
  endpoint_a="https://$(lan_ip node-a):8444"
  endpoint_b="https://$(lan_ip node-b):8444"
  create_body=$(node -e 'process.stdout.write(JSON.stringify({endpoint:process.argv[1],transport:""}))' "$endpoint_a")
  created=$(api node-a POST /v1/dashboard/federation/join/host/create \
    "$create_body")
  sid=$(jfield "$created" session_id)
  uri=$(jfield "$created" otpauth_uri)
  scan_body=$(node -e 'process.stdout.write(JSON.stringify({uri:process.argv[1],endpoint:process.argv[2]}))' "$uri" "$endpoint_b")
  scanned=$(api node-b POST /v1/dashboard/federation/join/guest/scan "$scan_body")
  return_uri=$(jfield "$scanned" return_uri)
  scan_return=$(node -e 'process.stdout.write(JSON.stringify({session_id:process.argv[1],return_uri:process.argv[2]}))' "$sid" "$return_uri")
  api node-a POST /v1/dashboard/federation/join/host/scan-return "$scan_return" >/dev/null
  request_body=$(node -e 'process.stdout.write(JSON.stringify({session_id:process.argv[1],endpoint:process.argv[2],max_clearance:4,allowed_domains:[],mode:"exchange",direction:"both"}))' "$sid" "$endpoint_b")
  requested=$(api node-b POST /v1/dashboard/federation/join/guest/request "$request_body")
  code_g=$(jfield "$requested" code_g)
  approve_body=$(node -e 'process.stdout.write(JSON.stringify({typed_code:process.argv[1],max_clearance:4,allowed_domains:[],mode:"exchange",direction:"both"}))' "$code_g")
  api node-a POST "/v1/dashboard/federation/join/host/$sid/approve" "$approve_body" >/dev/null
  guest_status=$(api node-b GET "/v1/dashboard/federation/join/guest/$sid/status")
  host_scope=$(jfield "$guest_status" host_scope)
  confirm_body=$(node -e 'process.stdout.write(JSON.stringify({session_id:process.argv[1],endpoint:process.argv[2],host_scope:JSON.parse(process.argv[3])}))' "$sid" "$endpoint_b" "$host_scope")
  api node-b POST /v1/dashboard/federation/join/guest/confirm "$confirm_body" >/dev/null
fi

if [ "$MODE" = full ]; then
  # Copy authenticates the JOIN operator. Live recall identifies the
  # submitting companion instead. Take both pins from the exact agreement.
  pair_info() {
    api "$1" GET /v1/dashboard/federation/connections | node -e '
      const list = JSON.parse(require("node:fs").readFileSync(0, "utf8")).connections;
      const c = list?.[0];
      if (!Array.isArray(list) || list.length !== 1 || c?.status !== "active" ||
          c.expired !== false || c.sharing_paused !== false || !c.remote_chain_id ||
          !/^[0-9a-f]{64}$/.test(c.peer_agent_id)) {
        throw Error("expected one active JOIN with a peer operator");
      }
      process.stdout.write(JSON.stringify(c))'
  }
  peer_a=$(pair_info node-a)
  peer_b=$(pair_info node-b)
  chain_a=$(jfield "$peer_a" remote_chain_id)
  chain_b=$(jfield "$peer_b" remote_chain_id)
  operator_a=$(jfield "$peer_a" peer_agent_id)
  operator_b=$(jfield "$peer_b" peer_agent_id)
  [ "$chain_a" != "$chain_b" ] || die "expected two distinct chains"
  phase "wait for active companions and app-v26 or newer (bounded 45m)"
  deadline=$(( $(date +%s) + 2700 ))
  while :; do
    status_a=$(mcp_call node-a sage_status '{}') || true
    status_b=$(mcp_call node-b sage_status '{}') || true
    state_a=$(jfield "$status_a" enrollment_status 2>/dev/null || true)
    state_b=$(jfield "$status_b" enrollment_status 2>/dev/null || true)
    ready_a=$(api node-a GET /v1/dashboard/federation/readiness)
    ready_b=$(api node-b GET /v1/dashboard/federation/readiness)
    app_a=$(jfield "$ready_a" app_version)
    app_b=$(jfield "$ready_b" app_version)
    if [ "$state_a" = active ] && [ "$state_b" = active ] &&
       [ "$app_a" -ge 26 ] && [ "$app_b" -ge 26 ]; then
      break
    fi
    [ "$(date +%s)" -lt "$deadline" ] || die "Mynah companions and receipt-v2 did not activate within 45m"
    echo "waiting: A app=$app_a height=$(jfield "$ready_a" block_height); B app=$app_b height=$(jfield "$ready_b" block_height); Mynah=$state_a/$state_b"
    sleep 20
  done
  agent_a=$(jfield "$status_a" agent_id)
  agent_b=$(jfield "$status_b" agent_id)

  verify_routes lan
  phase "explicitly add reciprocal Mynah agents to this federation"
  # Memory export is not directory visibility. Expose only the two test
  # companions for the friendly-name messaging journey, never future agents.
  select_companion() {
    endpoint="/v1/dashboard/federation/connections/$2/agent-exposure"
    current=$(api "$1" GET "$endpoint")
    selection=$(node -e 'process.stdout.write(JSON.stringify({mode:"selected",agent_ids:[process.argv[1]],expected_revision:Number(process.argv[2])}))' "$3" "$(jfield "$current" exposure.revision)")
    api "$1" PUT "$endpoint" "$selection" >/dev/null
  }
  select_companion node-a "$chain_a" "$agent_a"
  select_companion node-b "$chain_b" "$agent_b"
  exports_a=$(api node-a GET "/v1/dashboard/federation/connections/$chain_a/agent-exports")
  exports_b=$(api node-b GET "/v1/dashboard/federation/connections/$chain_b/agent-exports")
  rev_a=$(node -e 'const x=JSON.parse(process.argv[1]); const a=(x.exports||[]).find(v=>v.local_agent_id===process.argv[2]); process.stdout.write(String(a?a.revision:0))' "$exports_a" "$agent_a")
  rev_b=$(node -e 'const x=JSON.parse(process.argv[1]); const a=(x.exports||[]).find(v=>v.local_agent_id===process.argv[2]); process.stdout.write(String(a?a.revision:0))' "$exports_b" "$agent_b")
  review_a=$(jfield "$(api node-a GET "/v1/dashboard/federation/connections/$chain_a/pipe-contacts?live=0&agent_id=$agent_a")" owner_review)
  export_a=$(node -e 'process.stdout.write(JSON.stringify({agent_id:process.argv[1],state:"active",owner_review:process.argv[3],max_classification:4,domain_exclusions:[],expected_revision:Number(process.argv[2])}))' "$agent_a" "$rev_a" "$review_a")
  review_b=$(jfield "$(api node-b GET "/v1/dashboard/federation/connections/$chain_b/pipe-contacts?live=0&agent_id=$agent_b")" owner_review)
  export_b=$(node -e 'process.stdout.write(JSON.stringify({agent_id:process.argv[1],state:"active",owner_review:process.argv[3],max_classification:4,domain_exclusions:[],expected_revision:Number(process.argv[2])}))' "$agent_b" "$rev_b" "$review_b")
  api node-a PUT "/v1/dashboard/federation/connections/$chain_a/agent-exports" "$export_a" >/dev/null
  api node-b PUT "/v1/dashboard/federation/connections/$chain_b/agent-exports" "$export_b" >/dev/null

	phase "prove peer-export read has no legacy linked-reader fixture"
	linked_a=$(api node-a GET /v1/dashboard/network/access/linked-readers)
	linked_b=$(api node-b GET /v1/dashboard/network/access/linked-readers)
	[ "$(jfield "$linked_a" total)" = 0 ] || die "node A contains legacy linked-reader state; peer-export acceptance is not isolated"
	[ "$(jfield "$linked_b" total)" = 0 ] || die "node B contains legacy linked-reader state; peer-export acceptance is not isolated"

  phase "directional peer export read needs no mirrored group"
  export_probe="federation default read probe $RUN_TOKEN"
  remember_args=$(node -e 'process.stdout.write(JSON.stringify({content:process.argv[1],domain:"mynah-a-home",type:"fact",confidence:0.95}))' "$export_probe")
  export_id=$(remember_committed node-a "$remember_args")
  i=0
  while :; do
    exported=$(mcp_call node-b sage_federation '{}') || true
		if node -e '
			const response=JSON.parse(process.argv[1]);
			const connection=(response.connections||[]).find(v=>v.remote_chain_id===process.argv[2]);
			if (!connection) process.exit(1);
			if (!(connection.capabilities||[]).includes("federated-peer-export-read-v1")) process.exit(1);
			if (connection.read_authorization!=="verified" || connection.read_authorization_complete!==true) process.exit(1);
			if (!(connection.shared_read_domains||[]).includes(process.argv[3])) process.exit(1);
		' "$exported" "$chain_b" "mynah-a-home"; then
			break
		fi
    i=$((i + 1)); [ "$i" -lt 45 ] || die "node B never discovered node A's directional domain export"
    sleep 2
  done
  recall_args=$(node -e 'process.stdout.write(JSON.stringify({query:process.argv[1],domain:"mynah-a-home",scope:"federated",federate_chains:[process.argv[2]],top_k:5}))' "$export_probe" "$chain_b")
  i=0
  while :; do
    if recalled=$(mcp_call node-b sage_recall "$recall_args") &&
       printf '%s' "$recalled" | node "$ROOT/scripts/federation-acceptance-memory.mjs" \
         federated_live "$chain_b" "$agent_a" mynah-a-home "$export_id" "$export_probe"; then break; fi
    i=$((i + 1)); [ "$i" -lt 45 ] || die "ordinary node B companion could not read node A's export without a mirrored group"
    sleep 2
  done

  phase "bidirectional Copy: seed pre-consent memories for initial backfill"
  mirror_a_initial="federation mirror A initial $RUN_TOKEN"
  mirror_b_initial="federation mirror B initial $RUN_TOKEN"
  remember_a_initial=$(node -e 'process.stdout.write(JSON.stringify({content:process.argv[1],domain:"mynah-a-home",type:"fact",confidence:0.96}))' "$mirror_a_initial")
  remember_b_initial=$(node -e 'process.stdout.write(JSON.stringify({content:process.argv[1],domain:"mynah-b-home",type:"fact",confidence:0.96}))' "$mirror_b_initial")
  origin_a_initial=$(remember_committed node-a "$remember_a_initial")
  origin_b_initial=$(remember_committed node-b "$remember_b_initial")

  phase "bidirectional Copy: each owner offers Copy and each receiver independently subscribes"
  offer_copy() {
    snapshot=$(api "$1" GET "/v1/dashboard/federation/connections/$2/permissions?live=0")
    version=$(jfield "$snapshot" sharing_version)
    permission=$(node -e 'process.stdout.write(JSON.stringify({expected_version:process.argv[1],permissions:[{domain:process.argv[2],read:true,copy:true}]}))' "$version" "$3")
    api "$1" PUT "/v1/dashboard/federation/connections/$2/permissions" "$permission" >/dev/null
  }
  offer_copy node-a "$chain_a" mynah-a-home
  offer_copy node-b "$chain_b" mynah-b-home
  subscription_body() {
    snapshot=$(api "$1" GET "/v1/dashboard/federation/connections/$2/sync")
    version=$(jfield "$snapshot" subscription_version)
    node -e 'process.stdout.write(JSON.stringify({expected_version:process.argv[1],subscribe_domains:[process.argv[2]]}))' "$version" "$3"
  }
  subscribe_a=$(subscription_body node-a "$chain_a" mynah-b-home)
  subscribe_b=$(subscription_body node-b "$chain_b" mynah-a-home)
  has_a="" has_b=""
  i=0
  while :; do
    if [ "$has_a" != mynah-b-home ]; then
      saved_a=$(api node-a PUT "/v1/dashboard/federation/connections/$chain_a/sync" "$subscribe_a" 2>/dev/null || true)
      has_a=$(jfield "$saved_a" subscribe_domains.0 2>/dev/null || true)
    fi
    if [ "$has_b" != mynah-a-home ]; then
      saved_b=$(api node-b PUT "/v1/dashboard/federation/connections/$chain_b/sync" "$subscribe_b" 2>/dev/null || true)
      has_b=$(jfield "$saved_b" subscribe_domains.0 2>/dev/null || true)
    fi
    [ "$has_a" = mynah-b-home ] && [ "$has_b" = mynah-a-home ] && break
    i=$((i + 1)); [ "$i" -lt 60 ] || die "bidirectional receiver Copy consent did not become active"
    sleep 2
  done

  wait_local_copy() {
    copy_svc=$1 copy_token=$2 copy_domain=$3 copy_id=$4
    case "$copy_svc" in
      node-a) copy_chain=$chain_a copy_agent=$operator_a ;;
      node-b) copy_chain=$chain_b copy_agent=$operator_b ;;
      *) die "unknown Copy acceptance service" ;;
    esac
    copy_args=$(node -e 'process.stdout.write(JSON.stringify({query:process.argv[1],domain:process.argv[2],scope:"local",top_k:10}))' "$copy_token" "$copy_domain")
    copy_i=0
    while :; do
      if copy_result=$(mcp_call "$copy_svc" sage_recall "$copy_args") &&
         printf '%s' "$copy_result" | node "$ROOT/scripts/federation-acceptance-memory.mjs" \
           federated_copy "$copy_chain" "$copy_agent" "$copy_domain" "$copy_id" "$copy_token"; then
        echo "verified $copy_svc stored $copy_domain copy and provenance"
        return 0
      fi
      copy_i=$((copy_i + 1)); [ "$copy_i" -lt 90 ] || die "$copy_svc never stored local mirrored copy for $copy_domain"
      sleep 2
    done
  }

  phase "bidirectional Copy: initial anti-entropy backfill"
  wait_local_copy node-b "$mirror_a_initial" mynah-a-home "$origin_a_initial"
  wait_local_copy node-a "$mirror_b_initial" mynah-b-home "$origin_b_initial"

  phase "bidirectional Copy: incremental delivery after consent"
  # Keep these deliberately unlike the initial-backfill probes. sage_remember
  # rejects >60%-similar content as a duplicate, and a skipped source write
  # must never be misreported as a Copy delivery failure.
  mirror_a_incremental="post-consent orchid telescope quartz from node A $RUN_TOKEN"
  mirror_b_incremental="live delta copper nebula violin from node B $RUN_TOKEN"
  remember_a_incremental=$(node -e 'process.stdout.write(JSON.stringify({content:process.argv[1],domain:"mynah-a-home",type:"fact",confidence:0.97}))' "$mirror_a_incremental")
  remember_b_incremental=$(node -e 'process.stdout.write(JSON.stringify({content:process.argv[1],domain:"mynah-b-home",type:"fact",confidence:0.97}))' "$mirror_b_incremental")
  origin_a_incremental=$(remember_committed node-a "$remember_a_incremental")
  origin_b_incremental=$(remember_committed node-b "$remember_b_incremental")
  wait_local_copy node-b "$mirror_a_incremental" mynah-a-home "$origin_a_incremental"
  wait_local_copy node-a "$mirror_b_incremental" mynah-b-home "$origin_b_incremental"

  phase "bidirectional Copy: restart persistence and source-offline local reads"
  dc restart node-a node-b >/dev/null
  wait_health "http://127.0.0.1:$PORT_A"
  wait_health "http://127.0.0.1:$PORT_B"
  dc stop node-a >/dev/null
  wait_local_copy node-b "$mirror_a_initial" mynah-a-home "$origin_a_initial"
  wait_local_copy node-b "$mirror_a_incremental" mynah-a-home "$origin_a_incremental"
  dc start node-a >/dev/null
  wait_health "http://127.0.0.1:$PORT_A"
  dc stop node-b >/dev/null
  wait_local_copy node-a "$mirror_b_initial" mynah-b-home "$origin_b_initial"
  wait_local_copy node-a "$mirror_b_incremental" mynah-b-home "$origin_b_incremental"
  dc start node-b >/dev/null
  wait_health "http://127.0.0.1:$PORT_B"
fi

phase "remove LAN; only the relay bridges edge_a and edge_b"
docker network disconnect "$LAN_ID" "$(container_id node-a)"
docker network disconnect "$LAN_ID" "$(container_id node-b)"

check_isolation() {
  docker inspect -f '{{json .NetworkSettings.Networks}}' "$(container_id node-a)" "$(container_id node-b)" |
    node -e '
      const rows = require("node:fs").readFileSync(0, "utf8").trim().split("\n").map(x => JSON.parse(x));
      if (rows.length !== 2 || rows.some(r => Object.keys(r).length !== 2) ||
          Object.keys(rows[0]).some(k => Object.hasOwn(rows[1], k))) {
        throw Error("nodes must have separate edge and control networks");
      }'
}
check_isolation

phase "restart A, B, then both and require container IP churn"
for svc in node-a node-b; do
  side=${svc#node-}
  edge=$(jfield "$configuration" "networks.edge_$side.name")
  control=$(jfield "$configuration" "networks.control_$side.name")
  before=$(network_ip "$svc" "$edge")
  dc stop "$svc" >/dev/null
  dc rm -f "$svc" >/dev/null
  # Occupy the just-freed addresses so Docker cannot hand the recreated node
  # the same pair and accidentally skip the stale-address recovery condition.
  churn_id=$(docker run -d --rm --network "$edge" alpine:3.22 sleep 300)
  CHURN_IDS="$CHURN_IDS $churn_id"
  docker network connect "$control" "$churn_id"
  dc up -d "$svc" >/dev/null
  if [ "$svc" = node-a ]; then wait_health "http://127.0.0.1:$PORT_A"
  else wait_health "http://127.0.0.1:$PORT_B"; fi
  after=$(network_ip "$svc" "$edge")
  docker stop --time 1 "$churn_id" >/dev/null
  CHURN_IDS=""
  [ "$before" != "$after" ] || die "Docker reused $svc IP; address-churn gate did not run"
  echo "verified $svc changed edge address"
  verify_routes relay
done
dc restart node-a node-b >/dev/null
wait_health "http://127.0.0.1:$PORT_A"
wait_health "http://127.0.0.1:$PORT_B"

phase "relay outage and recovery"
check_isolation
verify_routes relay
dc stop relay >/dev/null
[ -z "$(container_id relay)" ] || die "relay still running"
verify_routes offline
dc up -d --wait --wait-timeout 60 relay >/dev/null
verify_routes relay
wait_health "http://127.0.0.1:$PORT_A"
wait_health "http://127.0.0.1:$PORT_B"

# Never rewrite a running node's configuration. Mutate the exact peer only
# and verify the persisted snapshot, not just a successful HTTP response.
route_fixture() {
  dc run --no-deps --rm -T --entrypoint federation-acceptance-client "$1" fixture "$2" "$3"
}
wait_snapshot() {
  snapshot_deadline=$(( $(date +%s) + 100 ))
  until recovered=$(dc exec -T "$1" federation-acceptance-client fixture fresh "$2"); do
    [ "$(date +%s)" -lt "$snapshot_deadline" ] || die "$3"
    api "$1" GET "/v1/dashboard/federation/connections/$2/status" >/dev/null || true
    sleep 2
  done
  [ -n "$4" ] && [ "$recovered" = "$4" ] || die "$1 changed peer or JOIN generation"
  echo "verified $1 current peer snapshot with original identity"
}

if [ "$MODE" = full ]; then
  phase "expired route snapshot fixture"
  dc stop node-a node-b >/dev/null
  pin_a=$(route_fixture node-a expire "$chain_a")
  pin_b=$(route_fixture node-b expire "$chain_b")
  dc start node-a node-b >/dev/null
  wait_health "http://127.0.0.1:$PORT_A"
  wait_health "http://127.0.0.1:$PORT_B"
  verify_routes relay
  wait_snapshot node-a "$chain_a" "expired node A route did not refresh" "$pin_a"
  wait_snapshot node-b "$chain_b" "expired node B route did not refresh" "$pin_b"
fi

phase "v11.17.4 persisted p2p_peers compatibility shape"
grep -q 'p2p_peers:' "$ROOT/deploy/federation-acceptance/v11.17.4-config.template.yaml"
if [ -n "${FED_ACCEPTANCE_MIGRATION_COMMAND:-}" ]; then
  sh -c "$FED_ACCEPTANCE_MIGRATION_COMMAND"
elif [ "$MODE" = full ]; then
  dc stop node-a >/dev/null
  pin_a=$(route_fixture node-a legacy "$chain_a")
  dc start node-a >/dev/null
  wait_health "http://127.0.0.1:$PORT_A"
  verify_routes relay
  wait_snapshot node-a "$chain_a" "v11.17.4 p2p_peers did not migrate to a current route snapshot" "$pin_a"
fi

if [ -n "${FED_ACCEPTANCE_FLOW_COMMAND:-}" ]; then
	phase "canonical MCP flow: friendly registered-name send -> reply receipt -> offline inbox -> read -> reply/status"
  sh -c "$FED_ACCEPTANCE_FLOW_COMMAND"
elif [ "$MODE" = full ]; then
  phase "canonical MCP flow: friendly registered-name send -> reply receipt -> offline inbox -> read -> reply/status"
  find_args=$(node -e 'process.stdout.write(JSON.stringify({name:"mynah",peer_chain:process.argv[1]}))' "$chain_a")
  found=$(mcp_call node-a sage_find_agent "$find_args")
  target=$(jfield "$found" matches.0.to)
  [ -n "$target" ] || die "sage_find_agent returned no exact remote Mynah target"
  friendly_target=$(jfield "$found" matches.0.registered_name)
  [ -n "$friendly_target" ] || die "sage_find_agent returned no immutable registered name"
  friendly_payload="v11.18 friendly registered-name probe $RUN_TOKEN"
  friendly_args=$(node -e 'process.stdout.write(JSON.stringify({to:process.argv[1],intent:"acceptance",payload:process.argv[2],idempotency_key:"v1118-friendly-probe-"+process.argv[3]}))' "$friendly_target" "$friendly_payload" "$RUN_TOKEN")
  friendly_sent=$(mcp_call node-a sage_message_send "$friendly_args")
  friendly_message_id=$(jfield "$friendly_sent" message_id)
  [ -n "$friendly_message_id" ] || die "friendly registered-name send returned no canonical message_id"
  [ "$(jfield "$friendly_sent" destination_chain_id)" = "$chain_a" ] || die "friendly registered-name send did not resolve the expected immutable peer chain"
  i=0
  while :; do
    friendly_inbox=$(mcp_call node-b sage_inbox '{"limit":5}') || true
    friendly_received_id=$(node "$ROOT/scripts/federation-acceptance-find-inbox-message.mjs" \
      "$friendly_inbox" acceptance "$friendly_payload" "$agent_a" "$chain_b" 2>/dev/null || true)
    [ -n "$friendly_received_id" ] && break
    i=$((i + 1)); [ "$i" -lt 45 ] || die "friendly registered-name message did not reach the exact remote inbox"
    sleep 2
  done
  friendly_reply_args=$(node -e 'process.stdout.write(JSON.stringify({message_id:process.argv[1],result:"v11.18 friendly acceptance reply"}))' "$friendly_received_id")
  friendly_reply=$(mcp_call node-b sage_message_reply "$friendly_reply_args")
  reply_event_id=$(jfield "$friendly_reply" reply_event_id)
  [ -n "$reply_event_id" ] || die "federated reply returned no immutable reply_event_id"
  reply_status_args=$(node -e 'process.stdout.write(JSON.stringify({message_id:process.argv[1]}))' "$reply_event_id")
  reply_status=$(mcp_call node-b sage_message_status "$reply_status_args")
  [ "$(jfield "$reply_status" reply_event_id)" = "$reply_event_id" ] || die "replying agent cannot inspect its own immutable reply event"
  [ -z "$(jfield "$reply_status" workflow_status 2>/dev/null || true)" ] || die "reply event status leaked original message workflow"
  friendly_sender_status_args=$(node -e 'process.stdout.write(JSON.stringify({message_id:process.argv[1]}))' "$friendly_message_id")
  i=0
  while :; do
    friendly_sender_status=$(mcp_call node-a sage_message_status "$friendly_sender_status_args") || true
    friendly_read_status=$(jfield "$friendly_sender_status" read_status 2>/dev/null || true)
    friendly_workflow_status=$(jfield "$friendly_sender_status" workflow_status 2>/dev/null || true)
    [ "$(jfield "$friendly_sender_status" message_id 2>/dev/null || true)" = "$friendly_message_id" ] &&
      [ "$friendly_read_status" = confirmed ] && [ "$friendly_workflow_status" = completed ] && break
    i=$((i + 1)); [ "$i" -lt 45 ] || die "friendly sender status lacks confirmed read and completed reply after retry window (read=$friendly_read_status workflow=$friendly_workflow_status)"
    sleep 2
  done
  echo "verified friendly send, exact reply event and completed sender status"
  dc stop node-b >/dev/null
  offline_payload="v11.18.1 durable offline inbox probe $RUN_TOKEN"
  send_args=$(node -e 'process.stdout.write(JSON.stringify({to:process.argv[1],intent:"acceptance",payload:process.argv[2],idempotency_key:"v111800-offline-probe-"+process.argv[3]}))' "$target" "$offline_payload" "$RUN_TOKEN")
  send_started=$(monotonic_ms)
  sent=$(mcp_call node-a sage_message_send "$send_args")
  send_elapsed=$(( $(monotonic_ms) - send_started ))
  message_id=$(jfield "$sent" message_id)
  [ -n "$message_id" ] || die "sage_message_send returned no message_id"
  [ "$(jfield "$sent" idempotent_replay)" = false ] || die "offline probe replayed a prior run instead of admitting fresh work"
  [ "$(jfield "$sent" transport_status)" = queued ] || die "offline sage_message_send was not queued"
  [ "$(jfield "$sent" peer_status)" = unconfirmed ] || die "offline sage_message_send incorrectly claimed peer confirmation"
  [ "$send_elapsed" -le 5000 ] || die "offline sage_message_send was not immediate (${send_elapsed}ms)"
  [ "$(jfield "$sent" destination_chain_id)" = "$chain_a" ] || die "offline delivery targeted the wrong chain"
  status_args=$(node -e 'process.stdout.write(JSON.stringify({message_id:process.argv[1]}))' "$message_id")
  status_started=$(monotonic_ms)
  queued=$(mcp_call node-a sage_message_status "$status_args")
  status_elapsed=$(( $(monotonic_ms) - status_started ))
  [ "$(jfield "$queued" message_id)" = "$message_id" ] || die "offline status for another message"
  [ "$(jfield "$queued" workflow_status)" = pending ] || die "offline message was not pending"
  [ "$(jfield "$queued" retention)" = durable_until_handled ] || die "offline message was not durable"
  [ "$status_elapsed" -le 5000 ] || die "local status lookup stalled behind offline delivery (${status_elapsed}ms)"
  echo "verified durable send in ${send_elapsed}ms and local status in ${status_elapsed}ms while recipient offline"
  # A new client and an existing local copy must not wait behind the delivery.
  recall_started=$(monotonic_ms)
  wait_local_copy node-a "$mirror_b_incremental" mynah-b-home "$origin_b_incremental"
  recall_elapsed=$(( $(monotonic_ms) - recall_started ))
  [ "$recall_elapsed" -le 5000 ] || die "local recall stalled behind offline delivery (${recall_elapsed}ms)"
  echo "verified local recall in ${recall_elapsed}ms while recipient offline"
  if [ "${FED_ACCEPTANCE_NIGHTLY:-0}" = 1 ]; then
    phase "keep recipient offline beyond the previous 60-minute expiry"
    sleep 3660
  fi
  restart_started=$(monotonic_ms)
  dc start node-b >/dev/null
  wait_health "http://127.0.0.1:$PORT_B"
  inbox_started=$(monotonic_ms)
  inbox_errors=0
  last_inbox=
  i=0
  while :; do
    if inbox=$(mcp_call node-b sage_inbox '{"limit":5}' 2>/dev/null); then
      last_inbox=$inbox
      received_id=$(node "$ROOT/scripts/federation-acceptance-find-inbox-message.mjs" \
        "$inbox" acceptance "$offline_payload" "$agent_a" "$chain_b" 2>/dev/null) || received_id=
      [ -n "$received_id" ] && break
    else
      inbox_errors=$((inbox_errors + 1))
    fi
    i=$((i + 1))
    if [ "$i" -ge 45 ]; then
      stopped=$(monotonic_ms)
      # Do not dump the inbox, identifiers, payloads or MCP diagnostics.
      last_count=$(printf '%s' "$last_inbox" | node -e '
        try {
          const page = JSON.parse(require("node:fs").readFileSync(0, "utf8"));
          process.stdout.write(Array.isArray(page?.items) ? String(page.items.length) : "invalid");
        } catch { process.stdout.write("unavailable"); }
      ')
      die "offline message did not persist/deliver to restarted inbox (attempts=$i mcp_errors=$inbox_errors last_items=$last_count restart_health_ms=$((inbox_started - restart_started)) poll_ms=$((stopped - inbox_started)) since_send_ms=$((stopped - send_started)))"
    fi
    sleep 2
  done
  inbox_ready=$(monotonic_ms)
  echo "verified exact offline inbox item after $((i + 1)) polls in $((inbox_ready - restart_started))ms from restart"
  reply_args=$(node -e 'process.stdout.write(JSON.stringify({message_id:process.argv[1],result:"v11.18.1 acceptance reply"}))' "$received_id")
  mcp_call node-b sage_message_reply "$reply_args" >/dev/null
  i=0
  while :; do
    final_status=$(mcp_call node-a sage_message_status "$status_args") || true
    read_status=$(jfield "$final_status" read_status 2>/dev/null || true)
    workflow_status=$(jfield "$final_status" workflow_status 2>/dev/null || true)
    [ "$(jfield "$final_status" message_id 2>/dev/null || true)" = "$message_id" ] &&
      [ "$read_status" = confirmed ] && [ "$workflow_status" = completed ] && break
    i=$((i + 1)); [ "$i" -lt 45 ] || die "sender status lacks confirmed read and completed reply after retry window (read=$read_status workflow=$workflow_status)"
    sleep 2
  done
  echo "verified exact offline delivery, reply and completed sender status"
fi

if [ "$MODE" = full ]; then
  phase "LAN return: re-attach shared LAN after relay churn and verify direct route recovery"
  docker network connect --alias node-a "$LAN_ID" "$(container_id node-a)"
  docker network connect --alias node-b "$LAN_ID" "$(container_id node-b)"
  verify_routes lan
  echo "verified LAN -> relay -> LAN direct route recovery"

  phase "hyphenated domain sage-autoresearch-benchmark: denied before grant, allowed after grant"
  bench_exports=$(api node-a GET "/v1/dashboard/federation/connections/$chain_a/agent-exports")
  bench_rev=$(node -e 'const x=JSON.parse(process.argv[1]); const a=(x.exports||[]).find(v=>v.local_agent_id===process.argv[2]); process.stdout.write(String(a?a.revision:0))' "$bench_exports" "$agent_a")
  bench_review=$(jfield "$(api node-a GET "/v1/dashboard/federation/connections/$chain_a/pipe-contacts?live=0&agent_id=$agent_a")" owner_review)
  bench_excl=$(node -e 'process.stdout.write(JSON.stringify({agent_id:process.argv[1],state:"active",owner_review:process.argv[3],max_classification:4,domain_exclusions:["sage-autoresearch-benchmark"],expected_revision:Number(process.argv[2])}))' "$agent_a" "$bench_rev" "$bench_review")
  api node-a PUT "/v1/dashboard/federation/connections/$chain_a/agent-exports" "$bench_excl" >/dev/null
  bench_fact="hyphenated benchmark probe sapphire compass $RUN_TOKEN"
  bench_remember=$(node -e 'process.stdout.write(JSON.stringify({content:process.argv[1],domain:"sage-autoresearch-benchmark",type:"fact",confidence:0.96}))' "$bench_fact")
  bench_origin=$(remember_committed node-a "$bench_remember")
  bench_recall_args=$(node -e 'process.stdout.write(JSON.stringify({query:process.argv[1],domain:"sage-autoresearch-benchmark",scope:"federated",federate_chains:[process.argv[2]],top_k:5}))' "$bench_fact" "$chain_b")
  bench_denied=$(mcp_call node-b sage_recall "$bench_recall_args")
  printf '%s' "$bench_denied" | node -e '
    const r = JSON.parse(require("node:fs").readFileSync(0, "utf8"));
    const hits = Array.isArray(r.memories) ? r.memories : [];
    if (hits.some(x => x.id === process.argv[1] || x.origin_memory_id === process.argv[1] || String(x.content || "").includes(process.argv[2]))) {
      throw Error("unauthorized ordinary identity recalled excluded sage-autoresearch-benchmark memory");
    }
  ' "$bench_origin" "$bench_fact"
  ver_bench=$(jfield "$(api node-a GET "/v1/dashboard/federation/connections/$chain_a/permissions?live=0")" sharing_version)
  perm_bench=$(node -e 'process.stdout.write(JSON.stringify({expected_version:process.argv[1],permissions:[{domain:"mynah-a-home",read:true,copy:true},{domain:"sage-autoresearch-benchmark",read:true,copy:false}]}))' "$ver_bench")
  api node-a PUT "/v1/dashboard/federation/connections/$chain_a/permissions" "$perm_bench" >/dev/null
  i=0
  while :; do
    if bench_allowed=$(mcp_call node-b sage_recall "$bench_recall_args") &&
       printf '%s' "$bench_allowed" | node "$ROOT/scripts/federation-acceptance-memory.mjs" \
         federated_live "$chain_b" "$agent_a" sage-autoresearch-benchmark "$bench_origin" "$bench_fact"; then
      break
    fi
    i=$((i + 1)); [ "$i" -lt 30 ] || die "authorized peer could not recall hyphenated domain sage-autoresearch-benchmark"
    sleep 2
  done
  echo "verified denied-then-allowed recall for hyphenated domain sage-autoresearch-benchmark"

  check_no_syncaudit_leak() {
    svc=$1
    for ep in /v1/dashboard/federation/shareable-domains /v1/dashboard/stats /v1/dashboard/memory/list /v1/dashboard/memory/graph; do
      body=$(api "$svc" GET "$ep")
      if printf '%s' "$body" | grep -q 'sage-syncaudit-'; then
        die "$svc leaked hidden sage-syncaudit-* domain in $ep"
      fi
    done
  }

  phase "hidden sage-syncaudit-* exclusion and Copy provenance after trust revocation"
  check_no_syncaudit_leak node-a
  check_no_syncaudit_leak node-b
  api node-b POST "/v1/dashboard/federation/connections/$chain_b/revoke" '{}' >/dev/null
  wait_local_copy node-b "$mirror_a_initial" mynah-a-home "$origin_a_initial"
  wait_local_copy node-b "$mirror_a_incremental" mynah-a-home "$origin_a_incremental"
  check_no_syncaudit_leak node-b
  echo "verified Copy provenance survives revocation and sage-syncaudit-* stays hidden"
fi

if [ -n "${FED_ACCEPTANCE_PAIR_COMMAND:-}${FED_ACCEPTANCE_MIGRATION_COMMAND:-}${FED_ACCEPTANCE_FLOW_COMMAND:-}" ] ||
   [ "${FED_ACCEPTANCE_SKIP_BUILD:-0}" = 1 ]; then
  phase "diagnostic only ($MODE): custom command or unverified images"
else
  phase "PASS ($MODE)"
fi
