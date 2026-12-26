import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { test } from 'node:test';

const root = path.resolve(import.meta.dirname, '..');
const runner = fs.readFileSync(path.join(root, 'deploy/federation-acceptance/run.sh'), 'utf8');
// Exercise the very same offline flow as the real Compose acceptance test.
// The fixture never sources setup/teardown or invokes a real transport.
const start = runner.indexOf('  dc stop node-b >/dev/null\n  offline_payload=');
const finish = runner.indexOf('\nfi', start);
assert.ok(start > 0 && finish > start);
const tail = runner.slice(start, finish);
assert.match(tail, /verified exact offline delivery, reply and completed sender status/);
const jfield = runner.match(/^jfield\(\) \{[\s\S]*?^\}/m)[0];

const mocks = String.raw`
set -eu
PORT_B=28081
target=fixture-recipient agent_a=sender chain_a=peer-B chain_b=peer-A
mirror_b_incremental=copy origin_b_incremental=seed
die() { echo "$*" >&2; exit 1; }
phase() { echo "$*"; }
node() { "$NODE_BIN" "$@"; }
mark() { echo "$*" >> trace; }
monotonic_ms() { read -r t < clock; echo "$t"; }
advance() { read -r t < clock; echo $((t + $1)) > clock; }
echo 0 > clock
dc() {
  case "$*" in
    "stop node-b") mark stopped ;;
    "start node-b") mark started; advance 500 ;;
    *) exit 83 ;;
  esac
}
wait_health() { [ "$1" = "http://127.0.0.1:$PORT_B" ]; mark healthy; advance 1500; }
wait_local_copy() { [ "$*" = "node-a copy mynah-b-home seed" ]; mark copy; advance 300; }
sleep() { mark sleep "$1"; advance $(($1 * 1000)); }
mcp_call() {
  case "$1:$2" in
    node-a:sage_message_send)
      mark send
      advance 100
      echo '{"message_id":"local","idempotent_replay":false,"transport_status":"queued","peer_status":"unconfirmed","destination_chain_id":"peer-B"}' ;;
    node-a:sage_message_status)
      [ "$3" = '{"message_id":"local"}' ] || exit 81
      if [ -e replied ]; then
        mark final
        echo '{"message_id":"local","read_status":"confirmed","workflow_status":"completed"}'
      else
        mark status
        advance 200
        echo '{"message_id":"local","workflow_status":"pending","retention":"durable_until_handled"}'
      fi ;;
    node-b:sage_inbox)
      [ "$3" = '{"limit":5}' ] || exit 82
      mark poll
      advance 100
      # A transient failing command must not be accepted even if it wrote
      # an exact-looking item to stdout, or emit its arbitrary stderr.
      if [ "$i" -eq 0 ]; then
        echo "private response $RUN_TOKEN" >&2
        echo "$MATCH"
        return 1
      fi
      if [ "$i" -eq 44 ] && [ "$CASE" = last ]; then
        echo "$MATCH"
      elif [ "$CASE" = immediate ]; then
        echo "$MATCH"
      elif [ "$i" -lt 43 ]; then
        echo '{"items":[]}'
      else
        echo "$WRONG_CHAIN"
      fi ;;
    node-b:sage_message_reply)
      [ "$3" = '{"message_id":"translated","result":"v11.18.1 acceptance reply"}' ] || exit 84
      mark reply
      : > replied ;;
    *) exit 85 ;;
  esac
}
`;

function run(mode, nightly) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'fed-tail-'));
  try {
    const token = 'DO-NOT-LOG-123';
    const row = {
      intent: 'acceptance', payload: 'v11.18.1 durable offline inbox probe ' + token,
      message_id: 'translated', sender_agent: 'sender', source_chain: 'peer-A',
    };
    const stale = { ...row, message_id: 'stale', source_chain: 'wrong-chain' };
    const child = spawnSync('/bin/sh', ['-c', [mocks, jfield, tail].join('\n')], {
      cwd: dir, encoding: 'utf8', timeout: 45000,
      // No PATH executables. Only the Node interpreter and the exact matcher
      // used in the production runner are available to the shell.
      env: {
        PATH: dir, NODE_BIN: process.execPath, ROOT: root, RUN_TOKEN: token,
        FED_ACCEPTANCE_NIGHTLY: nightly ? '1' : '0', CASE: mode,
        MATCH: JSON.stringify({ items: [stale, row] }),
        WRONG_CHAIN: JSON.stringify({ items: [stale] }),
      },
    });
    assert.ifError(child.error);
    assert.ok(!(child.stdout + child.stderr).includes(token), 'leaked private fixture data');
    const trace = fs.readFileSync(path.join(dir, 'trace'), 'utf8').trim().split('\n');
    assert.deepEqual(trace.slice(0, 5), ['stopped', 'send', 'status', 'copy', ...(nightly ? ['sleep 3660'] : ['started'])]);
    assert.deepEqual(trace.slice(nightly ? 5 : 4, nightly ? 7 : 6), ['started', 'healthy']);
    return { ...child, trace };
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
}

for (const [mode, nightly, polls] of [['immediate', false, 2], ['last', true, 45]]) {
  test('offline receipt on poll ' + polls + ' (nightly=' + nightly + ')', () => {
    const check = run(mode, nightly);
    assert.equal(check.status, 0, check.stderr);
    assert.equal(check.trace.filter(x => x === 'poll').length, polls);
    assert.equal(check.trace.filter(x => x === 'sleep 2').length, polls - 1);
    assert.deepEqual(check.trace.slice(-2), ['reply', 'final']);
    assert.match(check.stdout, /verified exact offline delivery/);
  });
}
test('nightly timeout rejects wrong-chain message with bounded diagnostics', () => {
  const check = run('timeout', true);
  assert.equal(check.status, 1, check.stderr);
  assert.equal(check.trace.filter(x => x === 'poll').length, 45);
  assert.equal(check.trace.filter(x => x === 'sleep 2').length, 44);
  assert.ok(!check.trace.includes('reply'));
  assert.match(check.stderr, /offline message did not persist.*attempts=45 mcp_errors=1 last_items=1 restart_health_ms=2000 poll_ms=92500 since_send_ms=3755100/);
});
