import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';

const root = new URL('../', import.meta.url);
const read = (path) => readFileSync(new URL(path, root), 'utf8');
const base = JSON.parse(read('desktop/sage-shell/tauri.conf.json'));
const production = JSON.parse(read('desktop/sage-shell/tauri.production.conf.json'));
const contract = read('docs/design/macos-production-bundle.md');
const packager = read('scripts/package-native-shell-macos-production.sh');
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

test('production macOS packager fails closed on identity, signature, and notarization', () => {
  assert.match(packager, /APPLE_TEAM_ID.*2N7GKZ8D8Z/);
  assert.match(packager, /SIGN_IDENTITY must name a Developer ID Application certificate/);
  assert.match(packager, /cargo tauri build --ci --no-sign/);
  assert.match(packager, /--identifier sage-gui --sign/);
  assert.match(packager, /--identifier sage-update-helper --sign/);
  assert.match(packager, /--identifier "\$\{EXPECTED_IDENTIFIER\}" \\\n\s+--entitlements/);
  assert.match(packager, /xcrun notarytool submit/);
  assert.match(packager, /xcrun stapler staple/);
  assert.match(packager, /xcrun stapler validate/);
  assert.match(packager, /spctl --assess --type execute/);
  assert.match(packager, /SAGE_REQUIRE_NATIVE_UPDATE_HELPER=1/);
  assert.match(packager, /dev\.sage\.native-shell\.macos-production\/v1/);
});
