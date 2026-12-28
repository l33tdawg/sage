import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { test } from 'node:test';

const script = import.meta.dirname + '/federation-acceptance-mcp.mjs';
const reply = { message_id: 'translated-id', result: 'a reply with spaces' };

// A fresh process starts at initialize; any concurrent requests or cross-session
// replies break the sequence. Notifications must not be mistaken for results.
const server = String.raw`
  const assert = require('node:assert/strict');
  const [mode, name, args] = process.argv.slice(1);
  const input = JSON.parse(args);
  const expected = ['initialize', 'sage_inception'];
  if (name === 'sage_message_reply') expected.push('sage_message_claim');
  expected.push(name);
  let sent = 0;
  const emit = msg => console.log(JSON.stringify({ jsonrpc: '2.0', ...msg }));
  require('node:readline').createInterface({ input: process.stdin }).on('line', line => {
    const { id, method, params } = JSON.parse(line);
    assert.equal(id, sent + 1);
    assert.equal(method, id === 1 ? 'initialize' : 'tools/call');
    assert.equal(params.name || method, expected[sent]);
    const last = id === expected.length;
    const claim = params.name === 'sage_message_claim';
    if (claim) assert.deepEqual(params.arguments, { message_id: input.message_id });
    if (last) assert.deepEqual(params.arguments, input);
    if (id === 1) assert.equal(params.protocolVersion, '2024-11-05');
    emit({ method: 'notifications/tools/list_changed' });
    setImmediate(() => {
      sent++;
      if (id === 1) return emit({ id, result: { protocolVersion: params.protocolVersion } });
      if (last && mode === 'rpc') return emit({ id, error: { code: -32602 } });
      if (last && mode === 'eof') return process.exit(0);
      if (last && mode === 'exit') process.exitCode = 7;
      const data = claim
        ? { message_id: mode === 'wrong' ? 'other' : input.message_id,
            status: mode === 'pending' ? 'pending' : 'claimed' }
        : last ? { tool: name, ...input } : { boot: true };
      if (last && mode === 'mismatch') data.message_id = 'other';
      const isError = (last && mode === 'error') || (claim && mode === 'denied');
      const text = isError ? 'Error: denied' : JSON.stringify(data, null, 2);
      emit({ id: last && mode === 'stale' ? 2 : id, result: { isError, content: [{ type: 'text', text }] } });
    });
  });
`;

function run(name, data, mode = 'ok') {
  const args = JSON.stringify(data);
  const child = spawnSync(process.execPath, [
    script, name, args, process.execPath, '-e', server, mode, name, args,
  ], { encoding: 'utf8', timeout: 5000 });
  assert.ifError(child.error);
  return child;
}

test('only the requested JSON object reaches stdout, with literal argv intact', () => {
  const args = { query: 'with spaces, "quotes" and $HOME' };
  const result = run('sage_recall', args);
  assert.equal(result.status, 0, result.stderr);
  assert.equal(result.stdout, JSON.stringify({ tool: 'sage_recall', ...args }));
});

test('a reply follows the exact claim in the same initialized session', () => {
  const result = run('sage_message_reply', reply);
  assert.equal(result.status, 0, result.stderr);
  assert.equal(result.stdout, JSON.stringify({ tool: 'sage_message_reply', ...reply }));
});

for (const [mode, reason] of [
  ['wrong', /exact message claim/], ['pending', /exact message claim/],
  ['denied', /sage_message_claim: MCP tool error/], ['mismatch', /reply message ID/],
  ['stale', /response ID/], ['rpc', /RPC error/], ['error', /sage_message_reply: MCP tool error/],
  ['eof', /MCP closed/], ['exit', /exit 7/],
]) {
  test('rejects ' + mode + ' without emitting partial data', () => {
    const result = run('sage_message_reply', reply, mode);
    assert.equal(result.status, 1);
    assert.match(result.stderr, reason);
    assert.equal(result.stdout, '');
  });
}
