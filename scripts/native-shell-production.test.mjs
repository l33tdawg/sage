import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import test from 'node:test';

const root = new URL('../', import.meta.url);
const read = (path) => readFileSync(new URL(path, root), 'utf8');
const base = JSON.parse(read('desktop/sage-shell/tauri.conf.json'));
const production = JSON.parse(read('desktop/sage-shell/tauri.production.conf.json'));
const contract = read('docs/design/macos-production-bundle.md');
const packager = read('scripts/package-native-shell-macos-production.sh');
const daemonStager = read('scripts/stage-native-shell-daemon.sh');
const bundleVerifier = read('scripts/verify-native-shell-bundle.sh');
const hdiutilHelper = read('scripts/macos-hdiutil.sh');
const hdiutilWrapper = read('scripts/macos-hdiutil-wrapper.sh');
const productionWorkflow = read('.github/workflows/native-shell-production.yml');
const nativeShellWorkflow = read('.github/workflows/native-shell.yml');
const promotionWorkflow = read('.github/workflows/native-shell-promotion.yml');
const rolloutWorkflow = read('.github/workflows/native-shell-production-rollout.yml');
const qualificationWorkflow = read('.github/workflows/native-shell-qualification.yml');
const promotionRecorder = read('scripts/record-native-shell-macos-promotion.py');
const promotionVerifier = read('scripts/verify-native-shell-macos-promotion.py');
const rolloutRecorder = read('scripts/record-native-shell-macos-production-rollout-stage.py');
const releaseHandoffVerifier = read('scripts/verify-native-shell-macos-release-handoff.py');
const productionEvidence = read('scripts/native_shell_macos_production_evidence.py');
const performanceEvaluator = read('scripts/evaluate-native-shell-macos-performance.py');
const performanceRecorder = read('scripts/record-native-shell-macos-performance-qualification.py');
const offlineVerifier = read('scripts/verify-native-shell-macos-offline.py');
const offlineSmoke = read('scripts/native-shell-macos-offline-smoke.sh');
const offlineRecorder = read('scripts/record-native-shell-macos-offline-qualification.py');
const shellMain = read('desktop/sage-shell/src/main.rs');
const webviewNetwork = read('desktop/sage-shell/src/webview_network.rs');
const accessibilityVerifier = read('scripts/verify-native-shell-macos-accessibility.py');
const accessibilityRecorder = read('scripts/record-native-shell-macos-accessibility-qualification.py');
const recoveryHtml = read('desktop/sage-shell/ui/index.html');
const server = JSON.parse(read('server.json'));
const cargoToml = read('desktop/sage-shell/Cargo.toml');
const nativeShellQuality = read('scripts/native-shell-quality.sh');

function tauriBuildCommands(source) {
  const lines = source.split('\n');
  const commands = [];
  for (let index = 0; index < lines.length; index += 1) {
    let command = lines[index].trim();
    if (!command.startsWith('cargo tauri build --ci')) continue;
    while (command.endsWith('\\')) {
      index += 1;
      command = command.slice(0, -1).trimEnd() + ' ' + lines[index].trim();
    }
    commands.push(command);
  }
  return commands;
}

test('preview identity stays isolated from the production macOS overlay', () => {
  assert.equal(base.productName, 'SAGE Native Preview');
  assert.equal(base.identifier, 'com.sage.native-preview');
  assert.equal(base.version, server.version);
  assert.deepEqual(base.plugins['deep-link'].desktop.schemes, ['sage']);

  assert.equal(production.productName, 'SAGE');
  assert.equal(production.identifier, 'com.sage.brain');
  assert.equal(production.bundle.macOS.minimumSystemVersion, '26.0');
  assert.equal('version' in production, false,
    'release version remains owned by the checked-in base Tauri config');
  assert.doesNotMatch(JSON.stringify(production), /native-preview|Native Preview/);
  assert.match(recoveryHtml, /<header>.*<\/div>SAGE<\/header>/);
  assert.doesNotMatch(recoveryHtml, /SAGE Native Preview|this preview|the preview’s/);
});

test('native recovery guidance describes the Tauri shell, not the retired Dock app', () => {
  assert.match(recoveryHtml, /If you opened SAGE to start it, quit this app and open it again once/);
  assert.match(recoveryHtml, /enter your vault passphrase on the <strong>SAGE is Encrypted<\/strong> screen/);
  assert.match(recoveryHtml, /If this app starts SAGE, quit and reopen it once to try again/);
  assert.match(recoveryHtml, /For a custom data folder, this app’s log is at/);
  assert.doesNotMatch(
    recoveryHtml,
    /right-click the SAGE icon|Start SAGE|Stop SAGE|Show Log|Quit Dock App Only|SAGE is running outside this app/,
  );
});

test('production overlay matches the frozen macOS bundle contract', () => {
  assert.match(contract, /\| Mounted application \| `SAGE\.app` \|/);
  assert.match(contract, /\| Bundle identifier \| `com\.sage\.brain` \|/);
  assert.match(contract, /\| Minimum macOS \| `26\.0` \|/);
  assert.match(contract, /\| Architecture \| thin `arm64` DMG for Apple Silicon only \|/);
  assert.match(contract, /v12 does not build, package, distribute, or qualify an `x86_64` candidate/);
  assert.match(contract, /Intel Macs and Apple Silicon Macs that cannot upgrade to macOS 26 remain on\s+v11/);
  assert.match(contract, /`Contents\/MacOS\/sage-shell`/);
  assert.match(contract, /`Contents\/Resources\/binaries\/sage-gui`/);
  assert.match(contract, /`Contents\/MacOS\/sage-update-helper`/);
  assert.match(contract, /supported v12 entry path is for existing v11 users/i);
  assert.match(contract, /v11-to-v12 in-app bridge is a separate release deliverable/i);
});

test('production macOS packager fails closed on identity, signature, and notarization', () => {
  assert.match(packager, /APPLE_TEAM_ID.*2N7GKZ8D8Z/);
  assert.match(packager, /SIGN_IDENTITY must name a Developer ID Application certificate/);
  assert.match(packager, /cargo tauri build --ci --no-sign/);
  assert.match(packager, /CGO_ENABLED=1 GOOS=darwin GOARCH="\$\{GO_ARCH\}"/);
  assert.match(packager, /MACOSX_DEPLOYMENT_TARGET=26\.0/);
  assert.match(packager, /CGO_CFLAGS=-mmacosx-version-min=26\.0/);
  assert.match(packager, /CGO_LDFLAGS=-mmacosx-version-min=26\.0/);
  assert.match(packager, /-linkmode=external -extldflags=-mmacosx-version-min=26\.0/);
  assert.match(packager, /v12 production macOS packaging requires macOS 26 or later/);
  assert.match(packager, /command -v "\$\{required\}"/);
  assert.match(daemonStager, /MACOSX_DEPLOYMENT_TARGET=26\.0/);
  assert.match(daemonStager, /CGO_CFLAGS=-mmacosx-version-min=26\.0/);
  assert.match(daemonStager, /CGO_LDFLAGS=-mmacosx-version-min=26\.0/);
  assert.match(daemonStager, /-linkmode=external -extldflags=-mmacosx-version-min=26\.0/);
  assert.match(bundleVerifier, /required_executable_macos = 26 << 16/);
  assert.match(bundleVerifier, /executable minimum macOS must be 26\.0/);
  assert.match(packager, /-- --locked/);
  assert.match(packager, /--identifier sage-gui --sign/);
  assert.match(packager, /--identifier sage-update-helper --sign/);
  assert.match(packager, /--identifier "\$\{EXPECTED_IDENTIFIER\}" \\\n\s+--entitlements/);
  assert.match(packager, /xcrun notarytool submit/);
  assert.match(packager, /xcrun stapler staple/);
  assert.match(packager, /xcrun stapler validate/);
  assert.match(packager, /spctl --assess --type execute/);
  assert.match(packager, /SAGE_REQUIRE_NATIVE_UPDATE_HELPER=1/);
  assert.match(packager, /bundle_byte_manifest/);
  assert.match(packager, /\. "\$\{HDIUTIL_HELPER\}"/);
  assert.match(packager, /sage_hdiutil_attach "\$\{DMG_PATH\}"/);
  assert.match(packager, /DMG contents differ from the signed app/);
  assert.match(packager, /writable app copy differs from the mounted signed app/);
  assert.match(packager, /signed leaf must have mode 0755/);
  assert.match(packager, /"writable_copy": True/);
  assert.match(packager, /dev\.sage\.native-shell\.macos-production\/v1/);
  assert.match(packager, /expected_ui = \("index\.html", "recovery\.css", "recovery\.js"\)/);
  assert.match(packager, /"shell_ui_sha256": shell_ui_sha256/);
  assert.match(hdiutilHelper, /SAGE_HDIUTIL_ATTACH_ATTEMPTS/);
  assert.match(hdiutilHelper, /local hdiutil_bin=\$\{SAGE_HDIUTIL_BIN:-hdiutil\}/);
  assert.match(hdiutilHelper, /Resource temporarily unavailable/);
  assert.match(hdiutilHelper, /Resource busy/);
  assert.match(hdiutilWrapper, /SAGE_HDIUTIL_REAL_BIN:-\/usr\/bin\/hdiutil/);
  assert.match(hdiutilWrapper, /if \[ "\$\{1:-\}" = "attach" \]/);
  assert.match(hdiutilWrapper, /export SAGE_HDIUTIL_BIN="\$\{REAL_HDIUTIL\}"/);
  assert.match(hdiutilWrapper, /exec "\$\{REAL_HDIUTIL\}" "\$@"/);
});

test('release stripping keeps host procedural macros loadable', () => {
  assert.match(cargoToml, /\[profile\.release\][\s\S]*?\bstrip = true/);
  assert.match(cargoToml, /\[profile\.release\.build-override\]\nstrip = false/);
});

test('macOS native CI builds and verifies the real production Tauri overlay', () => {
  assert.match(nativeShellWorkflow, /name: Exercise production Tauri overlay build/);
  assert.match(nativeShellWorkflow, /target='\$\{\{ matrix\.rust-target \}\}'/);
  assert.match(nativeShellWorkflow, /cargo tauri build --ci --no-sign/);
  assert.match(nativeShellWorkflow, /-- --locked/);
  assert.match(nativeShellWorkflow, /--config "\$\{PWD\}\/tauri\.production\.conf\.json"/);
  assert.match(
    nativeShellWorkflow,
    /SAGE_NATIVE_SHELL_CONFIG_OVERLAY="\$\{PWD\}\/desktop\/sage-shell\/tauri\.production\.conf\.json"/,
  );
  assert.match(nativeShellWorkflow, /scripts\/verify-native-shell-bundle\.sh/);
  assert.match(nativeShellWorkflow, /mv "\$\{bundle_root\}" "\$\{probe_root\}\/preview-bundle"/);
  assert.match(nativeShellWorkflow, /test ! -e "\$\{bundle_root\}\/macos\/SAGE\.app"/);

  const commands = tauriBuildCommands(nativeShellWorkflow);
  assert.equal(commands.length, 3);
  for (const command of commands) {
    assert.match(command, / -- --locked$/, `native-shell build must enforce Cargo.lock: ${command}`);
  }
});

test('macOS native CI gates updater mount retries and rollback mutations', () => {
  assert.match(nativeShellWorkflow, /name: Go updater and rollback tests/);
  assert.match(nativeShellWorkflow, /if: runner\.os == 'macOS'/);
  assert.match(nativeShellQuality, /if \[ "\$\(uname -s\)" = "Darwin" \]; then/);
  for (const commands of [nativeShellWorkflow, nativeShellQuality]) {
    assert.ok(commands.includes('go test ./internal/appupdate ./internal/updateprocess ./cmd/sage-update-helper -count=1'));
    assert.match(commands, /TestPendingUpdateConflict\|TestHandleRestart\|TestHandleApplyUpdate/);
  }
});

test('candidate tag must match the release metadata before signing', () => {
  const check = productionWorkflow.match(/^          source_version=.*?^          fi$/ms)?.[0];
  assert.ok(check && productionWorkflow.indexOf(check) < productionWorkflow.indexOf('secrets.APPLE_CERTIFICATE_BASE64'));
  for (const [tag, expected] of [[`v${server.version}`, 0], [`v${server.version}-different`, 1]]) {
    const result = spawnSync('bash', ['-euc', check], {
      cwd: root, env: { PATH: process.env.PATH, RELEASE_TAG: tag }, encoding: 'utf8',
    });
    assert.equal(result.status, expected, result.stderr);
    if (expected) assert.match(result.stdout, /Candidate tag does not match/);
  }
});

test('signed production workflow is manual, private, Apple-Silicon-only, and publish-free', () => {
  assert.match(productionWorkflow, /^on:\n  workflow_dispatch:/m);
  assert.doesNotMatch(productionWorkflow, /^  (push|pull_request):/m);
  assert.match(productionWorkflow, /environment: native-shell-production/);
  assert.match(productionWorkflow, /deployments: read/);
  assert.match(productionWorkflow, /select\(\.type == "required_reviewers"\)/);
  assert.match(productionWorkflow, /os: macos-26\n\s+host-arch: arm64\n\s+host-macos-major: 26\n\s+rust-target: aarch64-apple-darwin/);
  assert.doesNotMatch(productionWorkflow, /macos-15-intel|x86_64-apple-darwin|label: x86_64/);
  assert.doesNotMatch(productionWorkflow, /os: macos-15\n/);
  assert.match(productionWorkflow, /uname -m.*HOST_ARCH/);
  assert.match(productionWorkflow, /HOST_MACOS_MAJOR:.*matrix\.host-macos-major/);
  assert.match(productionWorkflow, /host_macos_major=\$\(sw_vers -productVersion/);
  assert.match(productionWorkflow, /test "\$\{host_macos_major\}" -ge "\$\{HOST_MACOS_MAJOR\}"/);
  assert.match(productionWorkflow, /test "\$\{GITHUB_REF\}" = "refs\/tags\/\$\{RELEASE_TAG\}"/);
  assert.match(productionWorkflow, /tag_commit=\$\(git rev-parse "refs\/tags\/\$\{RELEASE_TAG\}\^\{commit\}"\)/);
  assert.match(productionWorkflow, /test "\$\{GITHUB_SHA\}" = "\$\{tag_commit\}"/);
  assert.match(productionWorkflow, /test "\$\(git rev-parse HEAD\)" = "\$\{tag_commit\}"/);
  assert.match(productionWorkflow, /scripts\/package-native-shell-macos-production\.sh \$\{\{ matrix\.rust-target \}\}/);
  assert.match(productionWorkflow, /scripts\/version-alignment\.test\.mjs/);
  assert.match(productionWorkflow, /secrets\.APPLE_CERTIFICATE_BASE64/);
  assert.match(productionWorkflow, /secrets\.APPLE_SIGN_IDENTITY/);
  assert.match(productionWorkflow, /secrets\.APPLE_TEAM_ID/);
  assert.match(productionWorkflow, /security find-identity -v -p codesigning/);
  assert.match(productionWorkflow, /security delete-keychain/);
  assert.match(productionWorkflow, /cargo install cargo-audit --version 0\.22\.2 --locked/);
  assert.match(productionWorkflow, /cargo audit --file desktop\/sage-shell\/Cargo\.lock/);
  assert.ok(
    productionWorkflow.indexOf('cargo audit --file desktop/sage-shell/Cargo.lock') <
      productionWorkflow.indexOf('secrets.APPLE_CERTIFICATE_BASE64'),
    'cargo audit must fail closed before importing the Developer ID certificate',
  );
  // Keychain must be deleted immediately after signing, before SBOM tooling or
  // runtime smoke executes the freshly built binaries (with an always() fallback).
  const packagePos = productionWorkflow.indexOf('scripts/package-native-shell-macos-production.sh');
  const destroyPos = productionWorkflow.indexOf('Destroy ephemeral signing keychain immediately after signing');
  const sbomPos = productionWorkflow.indexOf('cargo cyclonedx');
  const smokePos = productionWorkflow.indexOf('scripts/native-shell-macos-runtime-smoke.sh');
  assert.ok(
    packagePos > 0 && destroyPos > packagePos && sbomPos > destroyPos && smokePos > destroyPos,
    'ephemeral signing keychain must be destroyed immediately after packaging and before SBOM or runtime smoke',
  );
  assert.doesNotMatch(productionWorkflow, /^\s+cache:\s*true$/m, 'signing job must not mount mutable Go caches');
  assert.doesNotMatch(productionWorkflow, /Swatinem\/rust-cache/, 'signing job must not mount mutable Rust caches');
  assert.match(productionWorkflow, /cargo cyclonedx/);
  assert.match(productionWorkflow, /cargo install tauri-cli --version 2\.11\.4 --locked --debug/);
  assert.match(productionWorkflow, /scripts\/native-shell-macos-runtime-smoke\.sh "\$\{bundle_root\}" "\$\{version\}"/);
  assert.match(productionWorkflow, /native-shell-runtime-bundle\.XXXXXX/);
  assert.match(productionWorkflow, /name: native-shell-production-\$\{\{ matrix\.label \}\}-\$\{\{ inputs\.release_tag \}\}/);
  assert.match(productionWorkflow, /name: native-shell-runtime-\$\{\{ matrix\.label \}\}-\$\{\{ inputs\.release_tag \}\}/);
  assert.match(productionWorkflow, /runner\.temp \}\}\/sage-native-shell-macos-runtime\.\*\/diagnostics/);
  assert.doesNotMatch(productionWorkflow, /gh release|action-gh-release|twine upload|docker push/);
  for (const match of productionWorkflow.matchAll(/uses: ([^@\s]+)@([^\s]+)/g)) {
    assert.match(match[2], /^[0-9a-f]{40}$/, `${match[1]} must be pinned to an immutable commit`);
  }
});

test('manual macOS promotion gate binds exact signed candidates to runtime, performance, offline, and accessibility evidence', () => {
  assert.match(promotionWorkflow, /^on:\n  workflow_dispatch:/m);
  assert.doesNotMatch(promotionWorkflow, /^  (push|pull_request):/m);
  assert.match(promotionWorkflow, /permissions:\n  actions: read\n  contents: read/);
  assert.match(promotionWorkflow, /environment: native-shell-production/);
  assert.match(promotionWorkflow, /deployments: read/);
  assert.match(promotionWorkflow, /select\(\.type == "required_reviewers"\)/);
  assert.match(promotionWorkflow, /fetch-depth: 0\n\s+fetch-tags: true/);
  assert.match(promotionWorkflow, /test "\$\{GITHUB_REF\}" = refs\/heads\/main/);
  assert.match(promotionWorkflow, /test "\$\{GITHUB_SHA\}" = "\$\(git rev-parse refs\/remotes\/origin\/main\)"/);
  assert.match(promotionWorkflow, /\[\[ "\$\{RELEASE_TAG\}" =~ \^v12/);
  assert.match(promotionWorkflow, /tag_commit=\$\(git rev-parse "refs\/tags\/\$\{RELEASE_TAG\}\^\{commit\}"\)/);
  assert.match(promotionWorkflow, /git merge-base --is-ancestor "\$\{tag_commit\}" refs\/remotes\/origin\/main/);
  assert.match(promotionWorkflow, /gh api "repos\/\$\{GH_REPO\}\/actions\/runs\/\$\{run_id\}" > "\$\{name\}-run\.json"/);
  assert.match(promotionWorkflow, /\.path == "\.github\/workflows\/native-shell-production\.yml"/);
  assert.match(promotionWorkflow, /\.path == "\.github\/workflows\/native-shell-qualification\.yml"/);
  assert.match(promotionWorkflow, /\.head_sha == \$sha/);
  assert.match(promotionWorkflow, /\.head_branch == "main"/);
  assert.match(promotionWorkflow, /git merge-base --is-ancestor "\$\{head_sha\}" refs\/remotes\/origin\/main/);
  assert.match(promotionWorkflow, /native-shell-production-arm64-\$\{\{ inputs\.release_tag \}\}/);
  assert.doesNotMatch(promotionWorkflow, /x86_64/i);
  assert.match(promotionWorkflow, /run-id: \$\{\{ inputs\.candidate_run_id \}\}/);
  assert.match(promotionWorkflow, /name: \$\{\{ inputs\.runtime_arm64_artifact \}\}/);
  assert.match(promotionWorkflow, /performance_run_id:/);
  assert.match(promotionWorkflow, /performance_artifact:/);
  assert.match(promotionWorkflow, /offline_run_id:/);
  assert.match(promotionWorkflow, /offline_artifact:/);
  assert.match(promotionWorkflow, /accessibility_run_id:/);
  assert.match(promotionWorkflow, /accessibility_artifact:/);
  assert.match(promotionWorkflow, /name: \$\{\{ inputs\.performance_artifact \}\}/);
  assert.match(promotionWorkflow, /run-id: \$\{\{ inputs\.performance_run_id \}\}/);
  assert.match(promotionWorkflow, /name: \$\{\{ inputs\.offline_artifact \}\}/);
  assert.match(promotionWorkflow, /run-id: \$\{\{ inputs\.offline_run_id \}\}/);
  assert.match(promotionWorkflow, /name: \$\{\{ inputs\.accessibility_artifact \}\}/);
  assert.match(promotionWorkflow, /run-id: \$\{\{ inputs\.accessibility_run_id \}\}/);
  assert.match(promotionWorkflow, /run-id: \$\{\{ inputs\.runtime_run_id \}\}/);
  assert.match(
    promotionWorkflow,
    /scripts\/record-native-shell-macos-promotion\.py \\\n\s+incoming \\\n\s+promotion-output \\\n\s+"\$\{RELEASE_TAG\}" \\\n\s+"\$\{CANDIDATE_RUN_ID\}" \\\n\s+"\$\{RUNTIME_RUN_ID\}"/,
  );
  assert.match(
    promotionWorkflow,
    /"\$\{RUNTIME_ARM64_ARTIFACT\}" \\\n\s+"\$\{PERFORMANCE_RUN_ID\}" \\\n\s+"\$\{PERFORMANCE_ARTIFACT\}"/,
  );
  assert.match(
    promotionWorkflow,
    /"\$\{PERFORMANCE_ARTIFACT\}" \\\n\s+"\$\{OFFLINE_RUN_ID\}" \\\n\s+"\$\{OFFLINE_ARTIFACT\}"/,
  );
  assert.match(
    promotionWorkflow,
    /"\$\{OFFLINE_ARTIFACT\}" \\\n\s+"\$\{ACCESSIBILITY_RUN_ID\}" \\\n\s+"\$\{ACCESSIBILITY_ARTIFACT\}"/,
  );
  assert.match(promotionWorkflow, /promotion-output\/performance-verification\.json/);
  assert.match(promotionWorkflow, /promotion-output\/offline-verification\.json/);
  assert.match(promotionWorkflow, /promotion-output\/accessibility-verification\.json/);
  assert.match(promotionWorkflow, /native-shell-macos-promotion-verification-\$\{\{ inputs\.release_tag \}\}/);
  assert.doesNotMatch(promotionWorkflow, /contents: write|gh release|action-gh-release|twine upload|docker push/);
  for (const match of promotionWorkflow.matchAll(/uses: ([^@\s]+)@([^\s]+)/g)) {
    assert.match(match[2], /^[0-9a-f]{40}$/, `${match[1]} must be pinned to an immutable commit`);
  }
  assert.match(promotionRecorder, /verify-native-shell-macos-promotion\.py/);
  assert.match(promotionRecorder, /evaluate-native-shell-macos-performance\.py/);
  assert.match(promotionRecorder, /verify-native-shell-macos-offline\.py/);
  assert.match(promotionRecorder, /verify-native-shell-macos-accessibility\.py/);
  assert.match(promotionRecorder, /performance-evidence/);
  assert.match(promotionRecorder, /offline-evidence/);
  assert.match(promotionRecorder, /accessibility-evidence/);
  assert.match(promotionRecorder, /performance-verification\.json/);
  assert.match(promotionRecorder, /offline-verification\.json/);
  assert.match(promotionRecorder, /accessibility-verification\.json/);
  assert.match(promotionRecorder, /"performance_qualified": True/);
  assert.match(promotionRecorder, /"offline_qualified": True/);
  assert.match(promotionRecorder, /"accessibility_qualified": True/);
  assert.match(promotionRecorder, /"shell_ui_sha256": candidate\["shell_ui_sha256"\]/);
  assert.match(
    promotionRecorder,
    /"shell_ui_sha256": accessibility\["candidate"\]\["shell_ui_sha256"\]/,
  );
  assert.match(promotionRecorder, /"publishes_release": False/);
  assert.match(promotionRecorder, /VERSION_RE/);
  assert.match(promotionVerifier, /evaluate-native-shell-macos-performance\.py/);
  assert.match(promotionVerifier, /def validate_performance/);
  assert.match(promotionVerifier, /performance shell hash does not match the signed candidate/);
  assert.match(promotionVerifier, /performance qualification failed/);
  assert.match(performanceEvaluator, /frame_pacing_median_fps_min/);
  assert.match(performanceRecorder, /evaluate-native-shell-macos-performance\.py/);
  assert.match(performanceRecorder, /status.*!=.*"passed"/);
  assert.match(performanceRecorder, /os\.replace\(staging, output\)/);
  assert.match(promotionVerifier, /verify-native-shell-macos-offline\.py/);
  assert.match(promotionVerifier, /def validate_offline/);
  assert.match(promotionVerifier, /offline shell hash does not match the signed candidate/);
  assert.match(promotionVerifier, /offline qualification did not pass/);
  assert.match(offlineVerifier, /disallowed non-loopback or default-port socket/);
  assert.match(offlineVerifier, /WebKit content-rule confinement was not active/);
  assert.match(offlineVerifier, /WebKit proxy confinement was not active/);
  assert.match(offlineSmoke, /WKContentRuleList/);
  assert.match(offlineSmoke, /WKWebsiteDataStore proxy confinement/);
  assert.match(offlineSmoke, /webkit_content_rule_confinement_required/);
  assert.match(offlineSmoke, /webkit_proxy_confinement_required/);
  assert.match(
    offlineSmoke,
    /native-shell: WebKit non-loopback content rule active/,
  );
  assert.match(
    offlineSmoke,
    /native-shell: WebKit non-loopback network confinement active/,
  );
  assert.match(
    webviewNetwork,
    /native-shell: WebKit non-loopback content rule active/,
  );
  assert.match(
    webviewNetwork,
    /native-shell: WebKit non-loopback network confinement active/,
  );
  assert.match(webviewNetwork, /WKContentRuleListStore/);
  assert.match(webviewNetwork, /addContentRuleList/);
  assert.match(webviewNetwork, /libc::dlsym\(libc::RTLD_DEFAULT/);
  assert.doesNotMatch(webviewNetwork, /fn nw_proxy_config_create_http_connect/);
  assert.doesNotMatch(webviewNetwork, /fn nw_proxy_config_set_failover_allowed/);
  assert.doesNotMatch(webviewNetwork, /fn nw_proxy_config_get_failover_allowed/);
  assert.match(webviewNetwork, /resolve\("nw_proxy_config_set_failover_allowed"\)/);
  assert.match(webviewNetwork, /\(api\.set_failover_allowed\)\([^;]+false\)/);
  assert.match(webviewNetwork, /WKWebsiteDataStore rejected proxy confinement/);
  assert.match(shellMain, /with_webview_configuration\(confinement\.configuration\)/);
  assert.match(offlineRecorder, /verify-native-shell-macos-offline\.py/);
  assert.match(offlineRecorder, /signed production evidence/);
  assert.match(offlineRecorder, /os\.replace\(staging, output\)/);
  assert.match(promotionVerifier, /verify-native-shell-macos-accessibility\.py/);
  assert.match(promotionVerifier, /def validate_accessibility/);
  assert.match(promotionVerifier, /accessibility \{label\} hash does not match the signed candidate/);
  assert.match(promotionVerifier, /shell UI hash inventory mismatch/);
  assert.match(promotionVerifier, /accessibility shell UI hashes do not match the signed candidate/);
  assert.match(promotionVerifier, /accessibility qualification did not pass/);
  assert.match(accessibilityVerifier, /Human VoiceOver\/keyboard evidence/);
  assert.match(
    accessibilityVerifier,
    /SHELL_UI_ASSETS = \("index\.html", "recovery\.css", "recovery\.js"\)/,
  );
  assert.match(accessibilityVerifier, /shell UI hashes do not match candidate/);
  assert.match(accessibilityRecorder, /verify-native-shell-macos-accessibility\.py/);
  assert.match(accessibilityRecorder, /human VoiceOver\/keyboard attestation/);
  assert.match(accessibilityRecorder, /os\.replace\(staging, output\)/);
});

test('qualification packaging workflow uploads only verified evidence from protected main', () => {
  assert.match(qualificationWorkflow, /^on:\n  workflow_dispatch:/m);
  assert.doesNotMatch(qualificationWorkflow, /^  (push|pull_request):/m);
  assert.match(qualificationWorkflow, /permissions:\n  contents: read/);
  assert.match(qualificationWorkflow, /runs-on: ubuntu-24\.04/);
  assert.match(qualificationWorkflow, /fetch-depth: 0\n\s+fetch-tags: true/);
  assert.match(qualificationWorkflow, /test "\$\{GITHUB_REF\}" = refs\/heads\/main/);
  assert.match(qualificationWorkflow, /test "\$\{GITHUB_SHA\}" = "\$\(git rev-parse refs\/remotes\/origin\/main\)"/);
  assert.match(qualificationWorkflow, /performance\|offline\|accessibility/);
  assert.match(qualificationWorkflow, /\[\[ "\$\{EVIDENCE_COMMIT\}" =~ \^\[0-9a-f\]\{40\}\$ \]\]/);
  assert.match(qualificationWorkflow, /git merge-base --is-ancestor "\$\{EVIDENCE_COMMIT\}" refs\/remotes\/origin\/main/);
  assert.match(qualificationWorkflow, /git merge-base --is-ancestor "\$\{tag_commit\}" refs\/remotes\/origin\/main/);
  assert.match(qualificationWorkflow, /git merge-base --is-ancestor "\$\{tag_commit\}" "\$\{EVIDENCE_COMMIT\}"/);
  assert.match(
    qualificationWorkflow,
    /desktop\/cerebrum-v12\/qualification\/\$\{RELEASE_TAG\}\/\$\{KIND\}/,
  );
  assert.match(qualificationWorkflow, /git archive --format=tar --output="\$\{archive\}" "\$\{EVIDENCE_COMMIT\}" "\$\{evidence_dir\}"/);
  assert.match(qualificationWorkflow, /symlink=\$\(find "\$\{evidence_root\}" -type l -print -quit\)/);
  assert.match(qualificationWorkflow, /if \[ -n "\$\{symlink\}" \]; then/);
  assert.match(qualificationWorkflow, /evaluate-native-shell-macos-performance\.py/);
  assert.match(qualificationWorkflow, /verify-native-shell-macos-offline\.py/);
  assert.match(qualificationWorkflow, /verify-native-shell-macos-accessibility\.py/);
  assert.match(
    qualificationWorkflow,
    /name: native-shell-macos-\$\{\{ inputs\.kind \}\}-qualification-\$\{\{ inputs\.release_tag \}\}/,
  );
  assert.match(qualificationWorkflow, /if-no-files-found: error/);
  assert.doesNotMatch(qualificationWorkflow, /contents: write|gh release|action-gh-release|twine upload|docker push/);
  for (const match of qualificationWorkflow.matchAll(/uses: ([^@\s]+)@([^\s]+)/g)) {
    assert.match(match[2], /^[0-9a-f]{40}$/, `${match[1]} must be pinned to an immutable commit`);
  }
});

test('production rollout evidence is manual, protected, ordered, and private', () => {
  assert.match(rolloutWorkflow, /^on:\n  workflow_dispatch:/m);
  assert.doesNotMatch(rolloutWorkflow, /^  (push|pull_request):/m);
  assert.match(rolloutWorkflow, /permissions:\n  actions: read\n  contents: read/);
  assert.match(rolloutWorkflow, /environment: native-shell-production/);
  assert.match(rolloutWorkflow, /deployments: read/);
  assert.match(rolloutWorkflow, /select\(\.type == "required_reviewers"\)/);
  assert.match(rolloutWorkflow, /release_tag:/);
  assert.match(rolloutWorkflow, /promotion_run_id:/);
  assert.match(rolloutWorkflow, /previous_stage_run_id:/);
  assert.match(rolloutWorkflow, /- stage-1\n\s+- stage-2\n\s+- stage-3/);
  assert.match(rolloutWorkflow, /test "\$\{GITHUB_SHA\}" = "\$\(git rev-parse refs\/remotes\/origin\/main\)"/);
  assert.match(rolloutWorkflow, /git merge-base --is-ancestor "refs\/tags\/\$\{RELEASE_TAG\}\^\{commit\}" refs\/remotes\/origin\/main/);
  assert.match(rolloutWorkflow, /\.event == "workflow_dispatch"/);
  assert.match(rolloutWorkflow, /\.head_branch == "main"/);
  assert.match(rolloutWorkflow, /promotion_sha=\$\(jq -er '\.head_sha' promotion-run\.json\)/);
  assert.match(rolloutWorkflow, /git merge-base --is-ancestor "\$\{promotion_sha\}" refs\/remotes\/origin\/main/);
  assert.match(rolloutWorkflow, /git merge-base --is-ancestor "\$\{tag_commit\}" "\$\{promotion_sha\}"/);
  assert.match(rolloutWorkflow, /previous_sha=\$\(jq -er '\.head_sha' previous-rollout-run\.json\)/);
  assert.match(rolloutWorkflow, /test -z "\$\{PREVIOUS_STAGE_RUN_ID\}"/);
  assert.match(rolloutWorkflow, /\[\[ "\$\{PREVIOUS_STAGE_RUN_ID\}" =~ \^\[1-9\]\[0-9\]\*\$ \]\]/);
  assert.match(rolloutWorkflow, /test "\$\{CONFIRMATION\}" = "validated-\$\{STAGE\}"/);
  assert.match(rolloutWorkflow, /\.path == "\.github\/workflows\/native-shell-promotion\.yml"/);
  assert.match(rolloutWorkflow, /\.path == "\.github\/workflows\/native-shell-production-rollout\.yml"/);
  assert.match(rolloutWorkflow, /name: native-shell-macos-promotion-verification-\$\{\{ inputs\.release_tag \}\}/);
  assert.match(rolloutWorkflow, /name: native-shell-macos-production-rollout-\$\{\{ inputs\.release_tag \}\}/);
  assert.match(rolloutWorkflow, /run-id: \$\{\{ inputs\.promotion_run_id \}\}/);
  assert.match(rolloutWorkflow, /run-id: \$\{\{ inputs\.previous_stage_run_id \}\}/);
  assert.match(rolloutWorkflow, /record-native-shell-macos-production-rollout-stage\.py/);
  assert.match(rolloutWorkflow, /--previous-root incoming\/previous/);
  assert.match(rolloutWorkflow, /--install-verified/);
  assert.match(rolloutWorkflow, /--launch-single-daemon/);
  assert.match(rolloutWorkflow, /--data-preserved/);
  assert.match(rolloutWorkflow, /--health-and-pairing/);
  assert.match(rolloutWorkflow, /--restart-recovery/);
  assert.match(rolloutWorkflow, /--core-workflow-smoke/);
  assert.match(rolloutWorkflow, /--rollback-ready/);
  assert.match(rolloutWorkflow, /name: native-shell-macos-production-rollout-\$\{\{ inputs\.release_tag \}\}\n\s+path: rollout-output\/\*\.json/);
  assert.doesNotMatch(rolloutWorkflow, /contents: write|gh release|action-gh-release|twine upload|docker push/);
  for (const match of rolloutWorkflow.matchAll(/uses: ([^@\s]+)@([^\s]+)/g)) {
    assert.match(match[2], /^[0-9a-f]{40}$/, `${match[1]} must be pinned to an immutable commit`);
  }

  assert.match(productionEvidence, /STAGE_IDS = \("stage-1", "stage-2", "stage-3"\)/);
  assert.match(productionEvidence, /"install_verified"/);
  assert.match(productionEvidence, /"rollback_ready"/);
  assert.match(productionEvidence, /rollout stages must be recorded in strict sequential order/);
  assert.match(productionEvidence, /promotion_receipt_sha256/);
  assert.match(rolloutRecorder, /STAGE_IDS\.index\(args\.stage\) \+ 1/);
  assert.match(rolloutRecorder, /load_rollout_stages\(\s*args\.previous_root\.resolve\(\),\s*order - 1/s);
  assert.match(rolloutRecorder, /rollout stages must be recorded in strict sequential order/);
  assert.match(releaseHandoffVerifier, /load_rollout_stages\(\s*rollout_root,\s*3/s);
  assert.match(releaseHandoffVerifier, /release-assets-macos-\{arch\}/);
  assert.match(releaseHandoffVerifier, /"ordered_production_rollout_passed": True/);
  assert.match(releaseHandoffVerifier, /"publishes_release": False/);
});

test('production packager enforces Hardened Runtime, private GOCACHE, and disallowed-entitlement checks', () => {
  assert.doesNotMatch(packager, /\/tmp\/sage-native-shell-gocache\b/);
  assert.match(packager, /GOCACHE="\$\{GOCACHE:-\$\{WORK_ROOT\}\/gocache\}"/);
  assert.match(packager, /verify_hardened_runtime_and_entitlements/);
  assert.match(packager, /Hardened Runtime flag missing/);
  assert.match(packager, /--entitlements - --xml/);
  assert.doesNotMatch(packager, /--entitlements :-/);
  assert.match(packager, /com\\\.apple\\\.security\\\.\(get-task-allow\|cs\\\.disable-library-validation/);
  assert.match(packager, /NOTARY_KEYCHAIN_PROFILE/);
});
