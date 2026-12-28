import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { hasMemory } from './federation-acceptance-memory.mjs';
import { matchesRoute } from './federation-acceptance-route.mjs';
import { findInboxMessage } from './federation-acceptance-find-inbox-message.mjs';

const root = path.resolve(import.meta.dirname, '..');
const base = path.join(root, 'deploy', 'federation-acceptance');
const compose = fs.readFileSync(path.join(base, 'docker-compose.yml'), 'utf8');
const runner = fs.readFileSync(path.join(base, 'run.sh'), 'utf8');
const legacy = fs.readFileSync(path.join(base, 'v11.17.4-config.template.yaml'), 'utf8');

for (const service of ['relay:', 'node-a:', 'node-b:']) assert.match(compose, new RegExp(`\\n  ${service}`));
assert.equal(compose.split('image: ${COMPOSE_PROJECT_NAME}-node:local').length - 1, 2,
  'both nodes must run the exact same built image');
for (const network of ['edge_a:', 'edge_b:', 'control_a:', 'control_b:']) assert.match(compose, new RegExp(`\\n  ${network}`));
assert.match(compose, /SAGE_VENDORED_AGENT_HOME_DOMAIN: mynah-a-home/);
assert.match(compose, /SAGE_VENDORED_AGENT_HOME_DOMAIN: mynah-b-home/);

for (const gate of [
  'same-LAN topology',
  'only the relay bridges',
  'restart A, B, then both',
  'relay outage and recovery',
  'expired route snapshot fixture',
  'v11.17.4 persisted p2p_peers compatibility shape',
  'canonical MCP flow: friendly registered-name send -> reply receipt -> offline inbox -> read -> reply/status',
  'directional peer export read needs no mirrored group',
  'bidirectional Copy: seed pre-consent memories for initial backfill',
  'bidirectional Copy: each owner offers Copy and each receiver independently subscribes',
  'bidirectional Copy: initial anti-entropy backfill',
  'bidirectional Copy: incremental delivery after consent',
  'bidirectional Copy: restart persistence and source-offline local reads',
]) assert.ok(runner.includes(gate), `missing matrix gate: ${gate}`);

// A previous release mixed three version prefixes for its Compose
// project, manual LAN and churn networks. Test independently of the tag.
assert.doesNotMatch(runner, /sage-v[0-9]+-federation-(?:edge|control|lan)/);
assert.match(runner, /dc config --format json/);
assert.match(runner, /docker network create --internal/);
assert.match(runner, /docker network rm "\$LAN_ID"/);
assert.doesNotMatch(runner, /mcp_call node-b sage_message_claim/);

const row = {
  content: 'seed', domain: 'D', origin_memory_id: 'id', source_chain_id: 'B',
  source_kind: 'federated_copy', origin_agent_id: 'agent', foreign: true, trust: 'external_untrusted',
};
const check = (r, kind='federated_copy') => hasMemory(r, kind, 'B', 'agent', 'D', 'id', 'seed');
assert.ok(check({memories: [null, row]}));
assert.ok(!check({query: row.content, memories: []}), 'query echo is not a copy');
for (const field of Object.keys(row)) {
  assert.ok(!check({memories: [{...row, [field]: 'other'}]}), 'must check ' + field);
}
const live = {...row, source_kind: 'federated_live', origin_agent_id: 'agent@B'};
assert.ok(check({memories: [live]}, 'federated_live'));
assert.ok(!check({memories: [live]}), 'live read is not stored Copy');
assert.ok(!check({memories: [{...live, origin_agent_id: 'agent@C'}]}, 'federated_live'));
assert.ok(!check({memories: [row]}, 'federated_live'));

const online = { remote_chain_id: "B", reachable: true, route: {active_kind: "relay"} };
const offline = { ...online, reachable: false, failure_state: "offline" };
assert.equal(matchesRoute(online, "B", "relay"), true);
assert.equal(matchesRoute(online, "A", "relay"), false);
assert.equal(matchesRoute(online, "B", "lan"), false);
assert.equal(matchesRoute({ ...online, route: {active_kind: "p2p_direct"} }, "B", "lan"), true);
assert.equal(matchesRoute(offline, "B", "relay"), false, "a stale successful route cannot prove recovery");
assert.equal(matchesRoute(offline, "B", "offline"), true);
assert.equal(matchesRoute({...offline, failure_state: "trust_failure"}, "B", "offline"), false);
assert.equal(matchesRoute({ remote_chain_id: "B" }, "B", "offline"), false);

assert.match(runner, /automatic real JOIN ceremony over LAN/);
assert.match(runner, /federation\/join\/guest\/confirm/);
assert.match(runner, /sage_find_agent/);
assert.match(runner, /sage_message_send/);
assert.match(runner, /node-a\) project=voice-bridge-a[\s\S]*node-b\) project=voice-bridge-b/,
  'fresh nodes need distinct immutable registered names so the friendly-name gate is not an intentional local/federated collision');
assert.match(runner, /friendly_target=.*registered_name/);
assert.equal((runner.match(/federation-acceptance-find-inbox-message\.mjs/g) || []).length, 2,
  'friendly and offline inbox gates must use the exact correlation helper');
assert.doesNotMatch(runner, /items\.0\.message_id/,
  'inbox order is not a delivery guarantee');
assert.doesNotMatch(runner, /friendly_received_id.*friendly_message_id/,
  'federated delivery intentionally translates the sender-local message ID');

const correlation = {
  intent: 'acceptance',
  payload: 'unique run payload',
  senderAgent: 'agent-a',
  sourceChain: 'chain-a',
};
const translated = findInboxMessage({ items: [
  { message_id: 'stale-local', ...correlation, sender_agent: 'agent-a', source_chain: 'wrong-chain' },
  { message_id: 'msg-fed-receiver-local', intent: correlation.intent, payload: correlation.payload,
    sender_agent: correlation.senderAgent, source_chain: correlation.sourceChain },
  { message_id: 'sender-local-id', intent: correlation.intent, payload: 'other run',
    sender_agent: correlation.senderAgent, source_chain: correlation.sourceChain },
] }, correlation);
assert.equal(translated?.message_id, 'msg-fed-receiver-local',
  'correlation must select the translated receiver-local ID regardless of inbox order');
assert.equal(findInboxMessage({ items: [
  { message_id: 'near-match', intent: correlation.intent, payload: correlation.payload,
    sender_agent: correlation.senderAgent, source_chain: 'wrong-chain' },
] }, correlation), undefined, 'correlation must reject a near-match from the wrong source chain');
assert.match(runner, /reply_event_id/);
assert.match(runner, /reply event status leaked original message workflow/);
assert.match(runner, /friendly_sender_status=.*sage_message_status/);
assert.match(runner, /friendly_read_status.*confirmed/);
assert.match(runner, /friendly_workflow_status.*completed/);
assert.match(runner, /friendly sender status lacks confirmed read and completed reply after retry window/);
assert.match(runner, /transport_status.*queued/);
assert.match(runner, /peer_status.*unconfirmed/);
assert.match(runner, /send_elapsed.*-le 5000/);
assert.match(runner, /idempotent_replay.*false/);
assert.match(runner, /retention.*durable_until_handled/);
assert.match(runner, /sage_inbox/);
assert.match(runner, /sage_message_reply/);
assert.match(runner, /sage_message_status/);
assert.ok(runner.includes('remember_committed node-a "$remember_args"'));
assert.match(runner, /remember_committed\(\)/);
assert.match(runner, /result\.skipped \|\| result\.status === "skipped" \|\| result\.status === "rejected"/);
assert.match(runner, /!result\.memory_id \|\| result\.committed !== true/);
for (const call of [
  'remember_committed node-a "$remember_a_initial"',
  'remember_committed node-b "$remember_b_initial"',
  'remember_committed node-a "$remember_a_incremental"',
  'remember_committed node-b "$remember_b_incremental"',
]) assert.ok(runner.includes(call), `missing fail-closed source admission: ${call}`);
assert.equal((runner.match(/remember_committed node-[ab] /g) || []).length, 6,
  'the directional probe, four source seeds, and hyphenated benchmark probe must use the fail-closed admission helper');
const marker = name => runner.match(new RegExp(`${name}="([^"]+)"`))?.[1];
const significant = value => {
  const seen = new Set();
  for (const raw of value.toLowerCase().trim().split(/\s+/)) {
    const word = raw.replace(/^[.,;:!?"'()[\]{}—-]+|[.,;:!?"'()[\]{}—-]+$/g, '');
    if (word.length >= 4) seen.add(word);
  }
  return [...seen];
};
for (const side of ['a', 'b']) {
  const initial = significant(marker(`mirror_${side}_initial`));
  const incremental = significant(marker(`mirror_${side}_incremental`));
  const existing = initial.join(' ').toLowerCase();
  const overlap = incremental.filter(word => existing.includes(word)).length / incremental.length;
  assert.ok(overlap <= 0.60,
    `node ${side.toUpperCase()} incremental fixture would trip the >60% duplicate guard (${overlap})`);
}
assert.match(runner, /connections\/\$chain_a\/agent-exports/);
assert.match(runner, /connections\/\$chain_b\/agent-exports/);
assert.doesNotMatch(runner, /grant reciprocal Mynah home-domain read and exact inbox consent/);
assert.match(runner, /mcp_call node-b sage_federation/);
assert.match(runner, /mcp_call node-b sage_recall/);
assert.match(runner, /network\/access\/linked-readers/);
assert.match(runner, /contains legacy linked-reader state/);
assert.match(runner, /federated-peer-export-read-v1/);
assert.match(runner, /read_authorization!=="verified"/);
assert.match(runner, /read_authorization_complete!==true/);
assert.match(runner, /shared_read_domains/);
assert.doesNotMatch(runner, /echo "\$exported" \| grep -q 'mynah-a-home'/,
  'a candidate-only domain string must not satisfy peer-export acceptance');
assert.match(runner, /ordinary node B companion could not read node A's export without a mirrored group/);
for (const side of ['a', 'b']) {
  const peer = side === 'a' ? 'b' : 'a';
  assert.ok(runner.includes(`review_${side}=$(jfield "$(api node-${side} GET "/v1/dashboard/federation/connections/$chain_${side}/pipe-contacts?live=0&agent_id=$agent_${side}")" owner_review)`));
  assert.ok(runner.includes(`"$agent_${side}" "$rev_${side}" "$review_${side}"`));
  assert.ok(runner.includes(`offer_copy node-${side} "$chain_${side}" mynah-${side}-home`));
  assert.ok(runner.includes(`subscribe_${side}=$(subscription_body node-${side} "$chain_${side}" mynah-${peer}-home)`));
}
assert.equal((runner.match(/owner_review:process.argv\[3\]/g) || []).length, 3);
assert.ok(runner.includes('expected_version:process.argv[1],permissions:[{domain:process.argv[2],read:true,copy:true}]'));
assert.ok(runner.includes('api "$1" PUT "/v1/dashboard/federation/connections/$2/permissions" "$permission"'));
assert.ok(runner.includes('expected_version:process.argv[1],subscribe_domains:[process.argv[2]]'));
assert.match(runner, /scope:\"local\"/,
  'mirroring must be verified from receiver-local storage, not live federation recall');
for (const call of [
  'wait_local_copy node-b "$mirror_a_initial" mynah-a-home',
  'wait_local_copy node-a "$mirror_b_initial" mynah-b-home',
  'wait_local_copy node-b "$mirror_a_incremental" mynah-a-home',
  'wait_local_copy node-a "$mirror_b_incremental" mynah-b-home',
]) assert.ok(runner.includes(call), `missing receiver-local mirror assertion: ${call}`);
const initialPhase = runner.slice(
  runner.indexOf('phase "bidirectional Copy: initial anti-entropy backfill"'),
  runner.indexOf('phase "bidirectional Copy: incremental delivery after consent"'),
);
assert.ok(initialPhase.includes('wait_local_copy node-b "$mirror_a_initial" mynah-a-home'));
assert.ok(initialPhase.includes('wait_local_copy node-a "$mirror_b_initial" mynah-b-home'));
const incrementalPhase = runner.slice(
  runner.indexOf('phase "bidirectional Copy: incremental delivery after consent"'),
  runner.indexOf('phase "bidirectional Copy: restart persistence and source-offline local reads"'),
);
assert.ok(incrementalPhase.includes('wait_local_copy node-b "$mirror_a_incremental" mynah-a-home'));
assert.ok(incrementalPhase.includes('wait_local_copy node-a "$mirror_b_incremental" mynah-b-home'));
assert.match(runner, /dc stop node-a[\s\S]*wait_local_copy node-b "\$mirror_a_initial"/);
assert.match(runner, /dc stop node-b[\s\S]*wait_local_copy node-a "\$mirror_b_initial"/);
assert.match(runner, /timeout "\$MCP_TIMEOUT_SECONDS" sage-gui mcp/);
assert.match(runner, /\[ "\$app_a" -ge 26 \]/);
assert.match(runner, /\[ "\$app_b" -ge 26 \]/);
assert.match(runner, /read_status.*confirmed/);
assert.match(runner, /workflow_status.*completed/);
assert.match(runner, /docker network connect --alias node-a "\$LAN_ID" "\$\(container_id node-a\)"[\s\S]*verify_routes lan/,
  'full acceptance must prove LAN -> relay -> LAN direct route recovery');
assert.match(runner, /sage-autoresearch-benchmark/,
  'full acceptance must cover hyphenated domain sage-autoresearch-benchmark');
assert.match(runner, /unauthorized ordinary identity recalled excluded sage-autoresearch-benchmark/,
  'full acceptance must assert denied ordinary-agent read before grant');
assert.match(runner, /federated_live "\$chain_b" "\$agent_a" sage-autoresearch-benchmark "\$bench_origin" "\$bench_fact"/,
  'full acceptance must verify full federated provenance for sage-autoresearch-benchmark');
assert.match(runner, /POST "\/v1\/dashboard\/federation\/connections\/\$chain_b\/revoke"[\s\S]*wait_local_copy node-b "\$mirror_a_initial"/,
  'full acceptance must verify Copy provenance survives trust revocation');
assert.match(runner, /\/v1\/dashboard\/federation\/shareable-domains \/v1\/dashboard\/stats \/v1\/dashboard\/memory\/list \/v1\/dashboard\/memory\/graph/,
  'full acceptance must check actual dashboard routes for hidden sage-syncaudit-* exclusion');
assert.match(runner, /sage-syncaudit-/,
  'full acceptance must assert hidden sage-syncaudit-* domains never appear in dashboard views');
assert.match(runner, /v11\.17\.4 p2p_peers did not migrate/);
assert.match(legacy, /p2p_peers:/);
assert.doesNotMatch(legacy, /p2p_routes:/);

console.log('federation acceptance contract: ok');
