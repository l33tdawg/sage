import { realpathSync } from 'node:fs';
import { pathToFileURL } from 'node:url';

// A failed authenticated probe can still return HTTP 200 with the last
// successful route. Never infer availability from active_kind alone.
export function matchesRoute(status, chain, expected) {
  if (!chain || status?.remote_chain_id !== chain) return false;
  if (expected === 'offline') {
    return status.reachable === false &&
      ['offline', 'relay_unavailable', 'no_route', 'timeout'].includes(status.failure_state);
  }
  if (status.reachable !== true || status.failure_state) return false;
  const kind = status.route?.active_kind;
  if (expected === 'lan') return kind === 'direct' || kind === 'p2p_direct';
  return expected === 'relay' && kind === 'relay';
}

if (process.argv[1] && import.meta.url === pathToFileURL(realpathSync(process.argv[1])).href) {
  const [chain, expected] = process.argv.slice(2);
  let raw = '';
  for await (const chunk of process.stdin.setEncoding('utf8')) raw += chunk;
  const status = JSON.parse(raw);
  if (!matchesRoute(status, chain, expected)) {
    const label = v => typeof v === 'string' && /^[a-z_]{1,30}$/.test(v) ? v : '-';
    console.error('Waiting for', expected, {
      peerMatches: status?.remote_chain_id === chain,
      reachable: status?.reachable === true,
      failure: label(status?.failure_state),
      state: label(status?.route?.state),
      active: label(status?.route?.active_kind),
    });
    process.exitCode = 1;
  }
}
