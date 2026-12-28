import { spawn } from 'node:child_process';
import { createInterface } from 'node:readline';

const protocolVersion = '2024-11-05';
const object = value => value !== null && typeof value === 'object' && !Array.isArray(value);

async function run(name, input, command, ...argv) {
  const args = JSON.parse(input);
  if (!name || !command || !object(args)) throw Error('Expected tool, JSON object and MCP command');
  const replying = name === 'sage_message_reply';
  if (replying && (!args.message_id?.trim() || !args.result?.trim())) {
    throw Error('Reply requires message_id and result before claiming');
  }

  const child = spawn(command, argv, { stdio: ['pipe', 'pipe', 'inherit'] });
  const lines = createInterface({ input: child.stdout })[Symbol.asyncIterator]();
  const closed = new Promise(resolve => child.once('close', resolve));
  let failure;
  child.on('error', err => { failure = err; });
  child.stdin.on('error', err => { failure = err; });

  // SAGE dispatches tool calls concurrently. Send only one request at a time.
  let id = 0;
  async function request(method, params) {
    child.stdin.write(JSON.stringify({ jsonrpc: '2.0', id: ++id, method, params }) + '\n');
    for (;;) {
      const line = await lines.next();
      if (line.done) throw failure || Error('MCP closed before ' + (params.name || method));
      const msg = JSON.parse(line.value);
      if (msg.jsonrpc !== '2.0') throw Error('Invalid MCP response');
      if (!('id' in msg) && typeof msg.method === 'string') continue; // notification
      if (msg.id !== id) throw Error('Unexpected MCP response ID');
      if (msg.error) throw Error((params.name || method) + ': RPC error ' + msg.error.code);
      if (!object(msg.result)) throw Error('Missing MCP result');
      return msg.result;
    }
  }
  async function call(tool, params) {
    const result = await request('tools/call', { name: tool, arguments: params });
    if (result.isError) throw Error(tool + ': MCP tool error');
    const part = result.content?.[0];
    if (part?.type !== 'text' || typeof part.text !== 'string') throw Error(tool + ': missing text');
    const data = JSON.parse(part.text);
    if (!object(data)) throw Error(tool + ': expected a JSON object');
    return data;
  }

  try {
    const init = await request('initialize', {
      protocolVersion, capabilities: {}, clientInfo: { name: 'fed-acceptance', version: '1' },
    });
    if (init.protocolVersion !== protocolVersion) throw Error('Unexpected MCP protocol version');
    if (name !== 'sage_inception') await call('sage_inception', {});
    if (replying) {
      // The exact receiver-local claim must belong to this same MCP session.
      const claim = await call('sage_message_claim', { message_id: args.message_id });
      if (claim.message_id !== args.message_id || claim.status !== 'claimed') {
        throw Error('MCP did not confirm the exact message claim');
      }
    }
    const data = await call(name, args);
    if (replying && data.message_id !== args.message_id) throw Error('Unexpected reply message ID');
    return data;
  } finally {
    child.stdin.end();
    const code = await closed;
    if (failure) throw failure;
    if (code !== 0) throw Error('MCP command failed (exit ' + code + ')');
  }
}

try {
  process.stdout.write(JSON.stringify(await run(...process.argv.slice(2))));
} catch (err) {
  console.error('federation acceptance:', err.message);
  process.exitCode = 1;
}
