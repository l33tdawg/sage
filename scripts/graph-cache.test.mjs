import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import test from 'node:test';

import {
  cloneGraphSnapshot,
  createGraphSnapshotCache,
  snapshotSignature,
} from '../web/static/js/connectome-map.js';

const mriSource = await readFile(new URL('../web/static/js/mri-brain.js', import.meta.url), 'utf8');

test('createGraphSnapshotCache keys entries by mode and domain without cross-contamination', () => {
  let now = 1_000;
  const cache = createGraphSnapshotCache({ ttlMs: 300_000, now: () => now });
  const memAll = { live: true, nodes: [{ id: 'm1', domain: 'ops', label: 'a' }], links: [], total: 1 };
  const memOps = { live: true, nodes: [{ id: 'm2', domain: 'ops', label: 'b' }], links: [], total: 1 };
  const agents = { live: true, nodes: [{ id: 'agent:a', isNeuron: true, agent_id: 'a' }], links: [], total: 1 };

  cache.set('memory', null, memAll);
  cache.set('memory', 'ops', memOps);
  cache.set('connectome', 'ignored-domain', agents);

  assert.equal(cache.peek('memory', null), true);
  assert.equal(cache.peek('memory', 'ops'), true);
  assert.equal(cache.peek('connectome', null), true);
  assert.equal(cache.peek('connectome', 'any'), true);
  assert.equal(cache.get('memory', null).data.nodes[0].id, 'm1');
  assert.equal(cache.get('memory', 'ops').data.nodes[0].id, 'm2');
  assert.equal(cache.get('connectome', null).data.nodes[0].id, 'agent:a');

  // Mode-scoped clear drops only memory entries, keeping connectome warm.
  cache.clear('memory');
  assert.equal(cache.peek('memory', null), false);
  assert.equal(cache.peek('memory', 'ops'), false);
  assert.equal(cache.peek('connectome', null), true);

  // Global clear drops everything.
  cache.clear();
  assert.equal(cache.peek('connectome', null), false);
});

test('cloneGraphSnapshot strips ForceGraph/focus runtime mutations and isolates cached data', () => {
  const nodeA = {
    id: 'm1', domain: 'ops', label: 'hello', status: 'committed',
    corroboration_count: 2, confidence: 0.9, created_at: '2026-12-30T00:00:00Z',
    x: 10, y: 20, z: 30, fx: 10, fy: 20, fz: 30, vx: 1, vy: 2, vz: 3,
    index: 0, _age: 0.1, _fresh: 0.9, _bornAt: 12345, __threeObj: { mesh: true },
  };
  const nodeB = { id: 'm2', domain: 'ops', label: 'world' };
  const addedNode = { id: 'm3', _added: true, label: 'ephemeral' };
  const engramNode = { id: 'engram:1', isEngram: true, label: 'bloom' };
  const raw = {
    live: true,
    nodes: [nodeA, nodeB, addedNode, engramNode],
    links: [
      { source: nodeA, target: nodeB, link_type: 'supports', _firedAt: 999, __lineObj: {} },
      { source: nodeA, target: addedNode, link_type: 'focus' },
      { source: engramNode, target: nodeA, link_type: 'engram-bridge' },
    ],
    total: 2,
    domainCounts: { ops: 2 },
    domainLast: { ops: '2026-12-30T00:00:00Z' },
  };

  const cloned = cloneGraphSnapshot(raw);
  assert.equal(cloned.nodes.length, 2);
  assert.equal(cloned.nodes[0].__threeObj, undefined);
  assert.equal(cloned.nodes[0].fx, undefined);
  assert.equal(cloned.nodes[0]._bornAt, undefined);
  assert.equal(cloned.links.length, 1);
  assert.equal(cloned.links[0].source, 'm1');
  assert.equal(cloned.links[0].target, 'm2');
  assert.equal(cloned.links[0]._firedAt, undefined);
  assert.equal(cloned.links[0].__lineObj, undefined);

  // Mutating a retrieved snapshot never mutates the cached copy.
  const cache = createGraphSnapshotCache();
  cache.set('memory', null, raw);
  const first = cache.get('memory', null);
  first.data.nodes.push({ id: 'mutated' });
  first.data.nodes[0].label = 'tampered';
  first.data.domainCounts.ops = 999;

  const second = cache.get('memory', null);
  assert.equal(second.data.nodes.length, 2);
  assert.equal(second.data.nodes[0].label, 'hello');
  assert.equal(second.data.domainCounts.ops, 2);
});

test('createGraphSnapshotCache expires stale entries by TTL and enforces maxEntries LRU cap', () => {
  let now = 10_000;
  const cache = createGraphSnapshotCache({ ttlMs: 5_000, maxEntries: 2, now: () => now });
  cache.set('memory', 'a', { nodes: [{ id: '1' }], links: [], total: 1 });
  cache.set('memory', 'b', { nodes: [{ id: '2' }], links: [], total: 1 });
  cache.set('connectome', null, { nodes: [{ id: '3' }], links: [], total: 1 });

  // Oldest entry ('a') evicted by maxEntries: 2.
  assert.equal(cache.peek('memory', 'a'), false);
  assert.equal(cache.peek('memory', 'b'), true);
  assert.equal(cache.peek('connectome', null), true);

  // Advance past TTL.
  now += 5_000;
  assert.equal(cache.peek('memory', 'b'), false);
  assert.equal(cache.get('connectome', null), null);
});

test('snapshotSignature detects real graph changes, domainLast updates, and resists delimiter collisions', () => {
  const base = {
    nodes: [{ id: 'n1', domain: 'd', label: 'x', status: 'committed', corroboration_count: 1, confidence: 0.8 }],
    links: [{ source: 'n1', target: 'n2', link_type: 'supports', count: 3, last_fired: '2026-12-30T00:00:00Z' }],
    total: 1,
    domainCounts: { d: 1 },
    domainLast: { d: '2026-12-30T00:00:00Z' },
  };
  const wrapped = {
    ...base,
    links: [{ source: { id: 'n1' }, target: { id: 'n2' }, link_type: 'supports', count: 3, last_fired: '2026-12-30T00:00:00Z' }],
  };
  assert.equal(snapshotSignature(base), snapshotSignature(wrapped));

  const changedLink = {
    ...base,
    links: [{ source: 'n1', target: 'n2', link_type: 'supports', count: 4, last_fired: '2026-12-30T00:01:00Z' }],
  };
  assert.notEqual(snapshotSignature(base), snapshotSignature(changedLink));

  const changedDomainLast = { ...base, domainLast: { d: '2026-12-30T01:00:00Z' } };
  assert.notEqual(snapshotSignature(base), snapshotSignature(changedDomainLast));

  // Delimiter collision check on domainCounts keys.
  const c1 = snapshotSignature({ nodes: [], links: [], total: 0, domainCounts: { 'a:1,b': 2 } });
  const c2 = snapshotSignature({ nodes: [], links: [], total: 0, domainCounts: { a: 1, b: 2 } });
  assert.notEqual(c1, c2);
});

test('createGraphSnapshotCache rejects stale writes when mode epoch advanced mid-flight', () => {
  const cache = createGraphSnapshotCache();
  const epochBefore = cache.epoch('memory');
  cache.clear('memory');
  const wrote = cache.set('memory', null, { nodes: [{ id: 'stale' }], links: [], total: 1 }, undefined, epochBefore);
  assert.equal(wrote, false);
  assert.equal(cache.peek('memory', null), false);

  const epochAfter = cache.epoch('memory');
  const wroteFresh = cache.set('memory', null, { nodes: [{ id: 'fresh' }], links: [], total: 1 }, undefined, epochAfter);
  assert.equal(wroteFresh, true);
  assert.equal(cache.get('memory', null).data.nodes[0].id, 'fresh');
});

test('cloneGraphSnapshot strips _engram nodes alongside _added nodes', () => {
  const cloned = cloneGraphSnapshot({
    nodes: [{ id: 'agent:a', isNeuron: true }, { id: 'engram:m1', _engram: true }],
    links: [],
  });
  assert.equal(cloned.nodes.length, 1);
  assert.equal(cloned.nodes[0].id, 'agent:a');
});

test('mri-brain wires cache invalidation for access, mutations, domain switch, 401/403, and cleanup', () => {
  assert.match(mriSource, /const reauthorize=\(\)=>\{\s*graphLoads\.clearCache\?\.\(\);/,
    'reauthorize must clear every cached mode and domain before resetting scope');
  assert.match(mriSource, /function selectDomain\(next\)\s*\{[\s\S]*?graphLoads\.clearCache\?\.\('memory'\);\s*resetGraphScope\(\);/,
    'manual domain switch must evict memory cache before resetting scope');
  assert.match(mriSource, /err\.status === 401 \|\| err\.status === 403[\s\S]*?graphLoads\.clearCache\?\.\(\);/,
    '401/403 must fail closed and drop all cached snapshots');
  assert.match(mriSource, /return function cleanup\(\)\{\s*disposed = true;\s*graphCache\.clear\(\);/,
    'cleanup must release cached snapshots on unmount');
});
