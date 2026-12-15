import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';

const root = new URL('../', import.meta.url);
const read = (path) => readFileSync(new URL(path, root), 'utf8');
const base = JSON.parse(read('desktop/sage-shell/tauri.conf.json'));
const production = JSON.parse(read('desktop/sage-shell/tauri.production.conf.json'));
const contract = read('docs/design/macos-production-bundle.md');
const server = JSON.parse(read('server.json'));

test('preview identity stays isolated from the production macOS overlay', () => {
  assert.equal(base.productName, 'SAGE Native Preview');
  assert.equal(base.identifier, 'com.sage.native-preview');
  assert.equal(base.version, server.version);
  assert.deepEqual(base.plugins['deep-link'].desktop.schemes, ['sage']);

  assert.equal(production.productName, 'SAGE');
  assert.equal(production.identifier, 'com.sage.brain');
  assert.equal(production.bundle.macOS.minimumSystemVersion, '12.0');
  assert.equal('version' in production, false,
    'release version remains owned by the checked-in base Tauri config');
  assert.doesNotMatch(JSON.stringify(production), /native-preview|Native Preview/);
});

test('production overlay matches the frozen macOS bundle contract', () => {
  assert.match(contract, /\| Mounted application \| `SAGE\.app` \|/);
  assert.match(contract, /\| Bundle identifier \| `com\.sage\.brain` \|/);
  assert.match(contract, /\| Minimum macOS \| `12\.0` \|/);
  assert.match(contract, /\| Architectures \| separate thin `arm64` and `x86_64` DMGs \|/);
  assert.match(contract, /`Contents\/MacOS\/sage-shell`/);
  assert.match(contract, /`Contents\/Resources\/binaries\/sage-gui`/);
  assert.match(contract, /`Contents\/MacOS\/sage-update-helper`/);
  assert.match(contract, /supported entry path for existing v11 users/i);
  assert.match(contract, /v11-to-v12 in-app bridge is a separate release deliverable/i);
});
