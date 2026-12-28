import { realpathSync } from 'node:fs';
import { pathToFileURL } from 'node:url';

// An echoed query, an unrelated local row or a live result must not count as
// a delivered copy. Bind the row back to this run's committed source memory.
export function hasMemory(response, kind, chain, agent, domain, id, content) {
  if (!['federated_live', 'federated_copy'].includes(kind) ||
      ![chain, agent, domain, id, content].every(v => typeof v === 'string' && v.length)) return false;
  // Live reads qualify the submitter at the proxy; Copy records the pinned JOIN operator.
  const origin = kind === 'federated_live' ? agent + '@' + chain : agent;
  return Array.isArray(response?.memories) && response.memories.some(m =>
    m?.content === content && m.domain === domain && m.source_kind === kind &&
    m.source_chain_id === chain && m.origin_memory_id === id && m.origin_agent_id === origin &&
    m.foreign === true && m.trust === 'external_untrusted');
}

if (process.argv[1] && import.meta.url === pathToFileURL(realpathSync(process.argv[1])).href) {
  let raw = '';
  for await (const chunk of process.stdin.setEncoding('utf8')) raw += chunk;
  const response = JSON.parse(raw);
  if (!hasMemory(response, ...process.argv.slice(2))) {
    console.error('No matching ' + process.argv[2] + ' memory with the expected provenance');
    process.exitCode = 1;
  }
}
