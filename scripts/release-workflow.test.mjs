import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';

const workflowPath = new URL('../.github/workflows/release.yml', import.meta.url);
const workflow = readFileSync(workflowPath, 'utf8');
const ciWorkflow = readFileSync(new URL('../.github/workflows/ci.yml', import.meta.url), 'utf8');
const codeqlWorkflow = readFileSync(
  new URL('../.github/workflows/codeql.yml', import.meta.url),
  'utf8',
);
const nativeShellWorkflow = readFileSync(
  new URL('../.github/workflows/native-shell.yml', import.meta.url),
  'utf8',
);
const codeqlBaseline = JSON.parse(
  readFileSync(new URL('./codeql-cometbft-baseline.json', import.meta.url), 'utf8'),
);
const faultWorkflow = readFileSync(
  new URL('../.github/workflows/v11.9-fault-gates.yml', import.meta.url),
  'utf8',
);
const dependabot = readFileSync(new URL('../.github/dependabot.yml', import.meta.url), 'utf8');
const macosBuild = readFileSync(new URL('../installer/macos/build-dmg.sh', import.meta.url), 'utf8');
const hdiutilHelper = readFileSync(new URL('../scripts/macos-hdiutil.sh', import.meta.url), 'utf8');
const hdiutilWrapper = readFileSync(
  new URL('../scripts/macos-hdiutil-wrapper.sh', import.meta.url),
  'utf8',
);
const windowsBuild = readFileSync(new URL('../installer/windows/build-exe.sh', import.meta.url), 'utf8');
const windowsInstaller = readFileSync(
  new URL('../installer/windows/sage-installer.nsi', import.meta.url),
  'utf8',
);
const rootDockerfile = readFileSync(new URL('../Dockerfile', import.meta.url), 'utf8');
const dockerComposeGuide = readFileSync(
  new URL('../docker-compose.sage-gui.yml', import.meta.url),
  'utf8',
);
const bundleVerifier = readFileSync(
  new URL('../scripts/verify-native-shell-bundle.sh', import.meta.url),
  'utf8',
);
const daemonStager = readFileSync(
  new URL('../scripts/stage-native-shell-daemon.sh', import.meta.url),
  'utf8',
);
const v119Chaos = readFileSync(
  new URL('../deploy/scripts/run-v11.9-chaos.sh', import.meta.url),
  'utf8',
);
const v119StateSync = readFileSync(
  new URL('../deploy/scripts/run-v11.9-state-sync.sh', import.meta.url),
  'utf8',
);
const determinismHarness = readFileSync(
  new URL('../deploy/scripts/run-determinism.sh', import.meta.url),
  'utf8',
);
const mixedArchitectureCompose = readFileSync(
  new URL('../deploy/docker-compose.det-mixed.yml', import.meta.url),
  'utf8',
);
const stateSyncRuntime = readFileSync(
  new URL('../cmd/sage-gui/state_sync_runtime.go', import.meta.url),
  'utf8',
);
const v119StateSyncFixture = readFileSync(
  new URL('../cmd/sage-gui/v119_state_sync_fixture_command_v119testfixture.go', import.meta.url),
  'utf8',
);
const v119RetryCeiling = readFileSync(
  new URL('../cmd/sage-gui/v119_p2p_retry_ceiling_v119testfixture.go', import.meta.url),
  'utf8',
);
const vendoredNode = readFileSync(new URL('../cmd/sage-gui/node.go', import.meta.url), 'utf8');

function job(id) {
  const marker = `  ${id}:\n`;
  const start = workflow.indexOf(marker);
  assert.notEqual(start, -1, `missing release job: ${id}`);
  const remainder = workflow.slice(start + marker.length);
  const next = remainder.search(/^  [a-z0-9][a-z0-9-]*:\n/m);
  return next === -1 ? remainder : remainder.slice(0, next);
}

function ciJob(id) {
  const marker = `  ${id}:\n`;
  const start = ciWorkflow.indexOf(marker);
  assert.notEqual(start, -1, `missing CI job: ${id}`);
  const remainder = ciWorkflow.slice(start + marker.length);
  const next = remainder.search(/^  [a-z0-9][a-z0-9-]*:\n/m);
  return next === -1 ? remainder : remainder.slice(0, next);
}

function faultJob(id) {
  const marker = `  ${id}:\n`;
  const start = faultWorkflow.indexOf(marker);
  assert.notEqual(start, -1, `missing consensus fault job: ${id}`);
  const remainder = faultWorkflow.slice(start + marker.length);
  const next = remainder.search(/^  [a-z0-9][a-z0-9-]*:\n/m);
  return next === -1 ? remainder : remainder.slice(0, next);
}

function shellFunction(source, name) {
  const marker = `${name}() {\n`;
  const start = source.indexOf(marker);
  assert.notEqual(start, -1, `missing shell function: ${name}`);
  const remainder = source.slice(start + marker.length);
  const end = remainder.indexOf('\n}\n');
  assert.notEqual(end, -1, `unterminated shell function: ${name}`);
  return remainder.slice(0, end);
}

function assertNeeds(id, expected) {
  const body = job(id);
  for (const dependency of expected) {
    assert.match(
      body,
      new RegExp(`(?:needs: \\[[^\\n]*\\b${dependency}\\b[^\\n]*\\]|^      - ${dependency}$)`, 'm'),
      `${id} must wait for ${dependency}`,
    );
  }
}

test('release actions stay pinned to immutable commits', () => {
  const uses = [...workflow.matchAll(/^\s+- uses: (.+)$/gm)].map((match) => match[1]);
  assert.ok(uses.length > 0);
  for (const action of uses) {
    if (action.startsWith('./')) continue;
    assert.match(action, /@[0-9a-f]{40}(?:\s+#\s+v[^\s]+)?$/, `unpinned release action: ${action}`);
  }
});

test('Linux native packaging preloads a bounded verified AppImage helper cache', () => {
  const workflowTriggers = nativeShellWorkflow.slice(
    nativeShellWorkflow.indexOf('on:'),
    nativeShellWorkflow.indexOf('\npermissions:')
  );
  assert.match(workflowTriggers, /scripts\/prepare-tauri-appimage-tools\.sh/,
    'helper preparation changes must trigger the Native Shell workflow');
  assert.match(workflowTriggers, /scripts\/prepare-tauri-appimage-tools\.test\.sh/,
    'helper test changes must trigger the Native Shell workflow');
  assert.match(workflowTriggers, /scripts\/tauri-appimage-tools\.sha256/,
    'helper pin changes must trigger the Native Shell workflow');
  assert.match(nativeShellWorkflow, /GITHUB_TOKEN: \$\{\{ github\.token \}\}/,
    'the helper downloader must authenticate public API asset downloads');
  const prepare = nativeShellWorkflow.indexOf('Prepare verified AppImage helper cache');
  const build = nativeShellWorkflow.indexOf('Build unsigned installable package smoke');
  assert.ok(prepare >= 0 && build >= 0 && prepare < build,
    'verified AppImage helpers must be prepared before Tauri packaging');
  const stepEnd = nativeShellWorkflow.indexOf('\n      - name:', prepare + 1);
  const step = nativeShellWorkflow.slice(prepare, stepEnd);
  assert.match(step, /if: runner\.os == 'Linux'/);
  assert.match(step, /scripts\/prepare-tauri-appimage-tools\.sh/);
});

test('CodeQL uses the exact bundle audited by the CometBFT baseline', () => {
  const expected = `https://github.com/github/codeql-action/releases/download/codeql-bundle-v${codeqlBaseline.codeql.semanticVersion}/codeql-bundle-linux64.tar.gz`;
  const initMarkers = [...codeqlWorkflow.matchAll(/^      - name: Initialize CodeQL$/gm)];
  assert.equal(initMarkers.length, 1);
  const initStart = initMarkers[0].index;
  const followingStep = codeqlWorkflow.indexOf('\n      - name:', initStart + 1);
  const initStep = codeqlWorkflow.slice(
    initStart,
    followingStep === -1 ? codeqlWorkflow.length : followingStep,
  );
  assert.match(codeqlWorkflow, /^    runs-on: ubuntu-latest$/m);
  assert.equal([...codeqlWorkflow.matchAll(/^          tools:/gm)].length, 1);
  assert.match(
    initStep,
    new RegExp(`^          tools: '${expected.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}'$`, 'm'),
  );
});

test('Docker preparation retries the BuildKit pull before creating Buildx', () => {
  const docker = job('docker-image');
  assert.match(docker, /Warm BuildKit image with bounded retry/);
  assert.match(docker, /for attempt in 1 2 3/);
  assert.match(docker, /docker pull moby\/buildkit:buildx-stable-1/);
  assert.ok(
    docker.indexOf('Warm BuildKit image with bounded retry') < docker.indexOf('Set up Docker Buildx'),
    'BuildKit must be warm before Buildx bootstraps it',
  );
});

test('metadata, source, race, frontend, and fault checks converge before packaging', () => {
  assert.match(workflow, /concurrency:\n  group: sage-release-publication\n  cancel-in-progress: false/);
  assert.match(job('v119-fault-gates'), /name: Consensus Fault Gates/);
  assert.match(ciJob('v119-fault-gates'), /name: Consensus Fault Gates/);
  assert.match(faultWorkflow, /name: Consensus Fault Gates/);
  assert.doesNotMatch(faultWorkflow, /name: v11\.9 Fault Gates/);
  assert.match(job('release-metadata'), /GITHUB_REF_TYPE.*tag/);
  assert.match(job('release-metadata'), /refs\/remotes\/origin\/main/);
  assert.match(job('release-metadata'), /merge-base --is-ancestor/);
  assert.match(job('release-metadata'), /NEWEST_STABLE_TAG/);
  assert.match(job('release-metadata'), /server\.json/);
  assert.match(job('release-metadata'), /DASHBOARD_VERSION/);
  assert.match(job('release-metadata'), /Verify module metadata is already tidy/);
  assert.match(job('release-metadata'), /go mod tidy/);
  assert.match(job('release-metadata'), /git diff --exit-code -- go\.mod go\.sum/);
  assert.match(job('v119-fault-gates'), /require_scoped_reconfiguration: true/);
  assert.match(job('v119-fault-gates'), /require_authorized_state_sync: true/);
  assertNeeds('quality-gate', [
    'release-metadata',
    'lint',
    'test',
    'vulncheck',
    'frontend-static',
    'v119-fault-gates',
  ]);
  for (const id of [
    'goreleaser-prepare',
    'linux-desktop',
    'macos-dmg',
    'windows-exe',
    'docker-image',
    'python-package',
    'mcp-package',
  ]) {
    assertNeeds(id, ['quality-gate', 'release-metadata']);
  }
});

test('release and CI vulnerability gates scan the exact mandated Go floor', () => {
  for (const source of [workflow, ciWorkflow, codeqlWorkflow, faultWorkflow]) {
    assert.doesNotMatch(source, /^\s+go-version: '1\.26'$/m);
    assert.match(source, /go-version-file: go\.mod/);
  }
  for (const source of [job('vulncheck'), ciJob('vulncheck')]) {
    assert.match(source, /govulncheck@v1\.6\.0/);
    assert.match(source, /govulncheck \.\/\.\.\./);
    assert.match(source, /cd natter\n\s+govulncheck \.\/\.\.\./);
  }
  // v12+ tags skip unsigned native-shell preview evidence, so the unconditional
  // release vulncheck job must still audit the locked native shell Cargo.lock.
  assert.match(job('vulncheck'), /cargo install cargo-audit --version 0\.22\.2 --locked/);
  assert.match(job('vulncheck'), /cargo audit --file desktop\/sage-shell\/Cargo\.lock/);
  for (const path of [
    '../go.mod',
    '../natter/go.mod',
  ]) {
    assert.match(readFileSync(new URL(path, import.meta.url), 'utf8'), /^go 1\.26\.12$/m);
  }
  for (const [path, stage, platform = ''] of [
    ['../Dockerfile', 'builder'],
    ['../deploy/Dockerfile.node', 'builder', ' --platform=$BUILDPLATFORM'],
    ['../deploy/Dockerfile.abci', 'source', ' --platform=$BUILDPLATFORM'],
    ['../deploy/federation-acceptance/Dockerfile.node', 'builder'],
    ['../deploy/federation-acceptance/Dockerfile.natter', 'build'],
  ]) {
    const source = readFileSync(new URL(path, import.meta.url), 'utf8');
    const expected = `FROM${platform} golang:1.26.12-alpine AS ${stage}`;
    assert.ok(source.split(/\r?\n/).includes(expected), `${path} must declare ${expected}`);
  }
  assert.match(
    readFileSync(new URL('../deploy/init-testnet.sh', import.meta.url), 'utf8'),
    /golang:1\.26\.12-alpine/,
  );
});

test('superseded checks stop spending runner minutes without weakening the newest commit', () => {
  const cancellable = /concurrency:\n  group: \$\{\{ github\.workflow \}\}-\$\{\{ github\.event\.pull_request\.number \|\| github\.ref \}\}\n  cancel-in-progress: true/;
  assert.match(ciWorkflow, cancellable);
  assert.match(codeqlWorkflow, cancellable);
  assert.match(nativeShellWorkflow, cancellable);
});

test('CI builds Docker once and keeps CometBFT hardening in the mandatory fault gate', () => {
  assert.doesNotMatch(ciWorkflow, /^  docker:\n/m);
  assert.match(ciJob('byzantine'), /docker compose -p sage -f deploy\/docker-compose\.yml -f deploy\/docker-compose\.test\.yml up -d --build/);
  assert.doesNotMatch(ciJob('test'), /make test-cometbft-patch/);
  assert.doesNotMatch(job('test'), /make test-cometbft-patch/);
  assert.match(faultWorkflow, /make test-cometbft-patch/);
  assert.doesNotMatch(job('v119-fault-gates'), /needs: test/);
});

test('Byzantine runs after a successful Build even when an earlier PR consensus ancestor was skipped', () => {
  const oracle = ciJob('byzantine');
  assert.match(oracle, /^    needs: \[build\]$/m);
  assert.match(oracle, /^    if: \$\{\{ always\(\) && !cancelled\(\) && needs\.build\.result == 'success' \}\}$/m);
  assert.match(oracle, /^    timeout-minutes: 20$/m);
  assert.doesNotMatch(oracle, /continue-on-error/);
});

test('Byzantine controls the same explicitly named network through published test-only RPC ports', () => {
  const oracle = ciJob('byzantine');
  const compose = 'docker compose -p sage -f deploy/docker-compose.yml -f deploy/docker-compose.test.yml';
  assert.equal(oracle.split(compose).length - 1, 3, 'startup, diagnostics and cleanup must use the same project and overrides');
  assert.ok(oracle.includes(`${compose} up -d --build`));
  assert.ok(oracle.includes(`${compose} down -v --remove-orphans`));
  assert.match(oracle, /SAGE_BYZANTINE_RPC_URL: http:\/\/127\.0\.0\.1:36657/);
  assert.match(oracle, /for port in 18080 18081 18082 18083/);
  assert.match(oracle, /for port in 36657 36757 36857 36957/);
  assert.match(oracle, /latest_block_height/);
  assert.match(oracle, /catching_up/);
});

test('Byzantine requires all three actual runtime passes and keeps their JSON receipt', () => {
  const oracle = ciJob('byzantine');
  const selected = 'TestOneNodeDown|TestTwoNodesDown|TestRecovery';
  assert.ok(oracle.includes(`-run '^(${selected})$'`));
  assert.match(oracle, /go test .* -v -count=1 -timeout 120s -tags=byzantine -json/);
  assert.match(oracle, /set -euo pipefail/);
  assert.match(oracle, /python3 deploy\/scripts\/assert-go-test-json\.py output\/byzantine\/run\.jsonl github\.com\/l33tdawg\/sage\/test\/byzantine TestOneNodeDown TestTwoNodesDown TestRecovery/);
  assert.match(oracle, /path: output\/byzantine/);
  const runtimeTests = readFileSync(new URL('../test/byzantine/fault_test.go', import.meta.url), 'utf8');
  assert.doesNotMatch(runtimeTests, /t\.Skip\(/);
  assert.match(runtimeTests, /SAGE_BYZANTINE_RPC_URL/);
});

test('CI runs only the tagged canonical ladder helpers alongside the ordinary suite', () => {
  const suite = ciJob('test-suite');
  assert.match(suite, /go test \.\/\.\.\. -v -count=1 -timeout 30m/);
  assert.match(suite, /timeout-minutes: 45/);
  assert.ok(suite.includes("go test -race -tags=integration -count=1 -timeout 60s -run '^TestLadderCanonicalPlan(DelayedQuorum|RejectsInconsistentOrMissedEvidence|QueryFailsClosed|LegacyAndDomain)$' ./test/integration"));
  assert.doesNotMatch(suite, /-run ['"]?\^?TestAppHashDeterminism_AppV30Activation/);
});

test('native daemon staging rejects unsupported pairs before replacing resources', (t) => {
  const cwd = mkdtempSync(join(tmpdir(), 'sage-staging-'));
  t.after(() => rmSync(cwd, { recursive: true, force: true }));
  mkdirSync(join(cwd, 'scripts'));
  mkdirSync(join(cwd, 'desktop/sage-shell'), { recursive: true });
  writeFileSync(join(cwd, 'scripts/stage.sh'), daemonStager);
  writeFileSync(join(cwd, 'desktop/sage-shell/Cargo.toml'), 'version = "12.0.0-rc.1"\n');
  writeFileSync(join(cwd, 'git'), '#!/bin/sh\necho abc123\n', { mode: 0o755 });
  writeFileSync(join(cwd, 'go'), '#!/bin/sh\nprintf "%s\\n" "CGO_ENABLED=${CGO_ENABLED:-}" "MACOSX_DEPLOYMENT_TARGET=${MACOSX_DEPLOYMENT_TARGET:-}" "CGO_CFLAGS=${CGO_CFLAGS:-}" "CGO_LDFLAGS=${CGO_LDFLAGS:-}" "$@" > go-args.txt\nwhile [ "$1" != -o ]; do shift || exit 1; done\necho "$SAGE_DAEMON_VERSION" > "$2"\necho "$GOOS/$GOARCH" > target.txt\n', { mode: 0o755 });
  const resource = join(cwd, 'desktop/sage-shell/binaries/sage-gui');
  function stage(version, status, target = 'aarch64-apple-darwin') {
    const result = spawnSync('bash', ['scripts/stage.sh', target], {
      cwd, env: { PATH: cwd + ':' + process.env.PATH, SAGE_DAEMON_VERSION: version },
    });
    assert.equal(result.status, status, version + ': ' + result.stderr);
  }
  stage(undefined, 0);
  assert.match(readFileSync(join(cwd, 'go-args.txt'), 'utf8'), /-X main\.version=12\.0\.0-rc\.1 /);
  for (const version of ['11.10.0', '11.26.1', '11.26.2', 'v12.0.0-rc.1']) {
    stage(version, 0);
    assert.equal(readFileSync(resource, 'utf8').trim(), version);
  }
  assert.equal(readFileSync(join(cwd, 'target.txt'), 'utf8').trim(), 'darwin/arm64');
  stage('v12.0.0-rc.1', 2, 'x86_64-apple-darwin');
  assert.equal(readFileSync(join(cwd, 'target.txt'), 'utf8').trim(), 'darwin/arm64');
  stage('v11.26.1', 0, 'x86_64-apple-darwin');
  assert.equal(readFileSync(join(cwd, 'target.txt'), 'utf8').trim(), 'darwin/amd64');
  stage('v12.0.0-rc.1', 0);
  assert.equal(readFileSync(join(cwd, 'target.txt'), 'utf8').trim(), 'darwin/arm64');
  const v12GoArgs = readFileSync(join(cwd, 'go-args.txt'), 'utf8');
  assert.match(v12GoArgs, /^CGO_ENABLED=1$/m);
  assert.match(v12GoArgs, /^MACOSX_DEPLOYMENT_TARGET=26\.0$/m);
  assert.match(v12GoArgs, /^CGO_CFLAGS=-mmacosx-version-min=26\.0$/m);
  assert.match(v12GoArgs, /^CGO_LDFLAGS=-mmacosx-version-min=26\.0$/m);
  assert.match(v12GoArgs, /-linkmode=external/);
  assert.match(v12GoArgs, /-extldflags=-mmacosx-version-min=26\.0/);
  for (const [target, platform, executable] of [
    ['x86_64-pc-windows-msvc', 'windows/amd64', 'sage-gui.exe'],
    ['x86_64-unknown-linux-gnu', 'linux/amd64', 'sage-gui'],
  ]) {
    stage('v12.0.0-rc.1', 0, target);
    assert.equal(readFileSync(join(cwd, 'target.txt'), 'utf8').trim(), platform);
    const args = readFileSync(join(cwd, 'go-args.txt'), 'utf8');
    assert.match(args, /^CGO_ENABLED=0$/m);
    assert.doesNotMatch(args, /mmacosx-version-min|-linkmode=external/);
    stage('v12.0.0-rc.2', 2, target);
    assert.equal(readFileSync(join(cwd, 'desktop/sage-shell/binaries', executable), 'utf8').trim(), 'v12.0.0-rc.1');
  }
  for (const version of ['11.27.0', '12.0.0-rc.2', '12.0.0', '12.1.0', '12.0.01']) {
    stage(version, 2);
    assert.equal(readFileSync(resource, 'utf8').trim(), 'v12.0.0-rc.1');
  }
});

test('native shell evidence is version-locked, private, and cannot promote an unsigned standalone release', () => {
  const metadata = job('release-metadata');
  const evidence = job('native-shell-release-evidence');
  const promotion = job('native-shell-production-promotion');
  const productionRelease = job('native-shell-production-release');
  const publication = job('publication-gate');
  const stagedVerifier = job('verify-staged-macos-release');

  assert.match(metadata, /NATIVE_SHELL_VERSION=.*tauri\.conf\.json/);
  assert.match(metadata, /NATIVE_SHELL_CRATE_VERSION=.*Cargo\.toml/);
  assert.match(metadata, /Native shell metadata drift/);
  assert.match(metadata, /SAGE Native Preview/);
  assert.match(metadata, /NATIVE_SHELL_RELEASE_CLASS=unsigned-preview-evidence/);
  assert.match(metadata, /NATIVE_SHELL_RELEASE_CLASS=production-promoted/);
  assert.match(metadata, /native_shell_required=\$\{NATIVE_SHELL_REQUIRED\}/);
  assert.match(metadata, /native_shell_production_required=\$\{NATIVE_SHELL_PRODUCTION_REQUIRED\}/);
  assert.match(metadata, /native_shell_preview_evidence=\$\{NATIVE_SHELL_PREVIEW_EVIDENCE\}/);
  assert.match(metadata, /VERSION_MINOR.*-ge 11/);
  assert.match(metadata, /VERSION_MAJOR.*-ge 12/);
  assert.doesNotMatch(metadata, /v12 native distribution is held/);
  const nativeRequirement = metadata.indexOf('NATIVE_SHELL_REQUIRED=false');
  const gatedNativeReads = metadata.indexOf(
    'if [ "${NATIVE_SHELL_REQUIRED}" = true ]; then\n            NATIVE_SHELL_VERSION=',
  );
  assert.ok(nativeRequirement >= 0 && gatedNativeReads > nativeRequirement);
  assert.doesNotMatch(metadata.slice(0, nativeRequirement), /desktop\/sage-shell/);

  assertNeeds('native-shell-release-evidence', ['quality-gate', 'release-metadata']);
  assert.match(evidence, /if: needs\.release-metadata\.outputs\.native_shell_preview_evidence == 'true'/);
  assert.match(evidence, /id: macos-arm64/);
  assert.match(evidence, /id: windows-x64/);
  assert.match(evidence, /id: macos-arm64\n\s+os: macos-15/);
  const preview = JSON.parse(readFileSync(new URL('../desktop/sage-shell/tauri.conf.json', import.meta.url)));
  assert.equal(preview.bundle.macOS.minimumSystemVersion, '26.0');
  assert.match(
    nativeShellWorkflow,
    /- os: macos-26\n\s+host-arch: arm64\n\s+rust-target: aarch64-apple-darwin/,
  );
  assert.doesNotMatch(nativeShellWorkflow, /macos-15-intel|x86_64-apple-darwin/);
  assert.match(nativeShellWorkflow, /uname -m.*matrix\.host-arch/);
  assert.doesNotMatch(workflow, /macos-14/);
  assert.doesNotMatch(nativeShellWorkflow, /macos-14/);
  // macOS and Windows are the shell's target platforms; Linux is not. (v11.11
  // distributes no shell on any platform -- the shell is alpha -- so this is the
  // scope for the eventual v12 distribution and for what CI produces release
  // evidence for meanwhile.) Linux still builds and runs its installed-package
  // lifecycle smoke in native-shell.yml, but is never staged as release
  // evidence. Assert the deliberate absence so a Linux entry cannot reappear in
  // the evidence matrix without the scope decision in
  // docs/native-shell-quality-gates.md being revisited.
  assert.doesNotMatch(evidence, /id: linux-x64/);
  assert.match(evidence, /SAGE_DAEMON_VERSION/);
  assert.match(evidence, /Repair v11\.12\.0 native staging helper for immutable-tag recovery/);
  assert.match(evidence, /github\.event_name == 'workflow_dispatch'.*RELEASE_TAG == 'v11\.12\.0'/);
  assert.match(evidence, /grep -Fq "SEMVER_PATTERN='\^11\\\\\.\(10\|11\)\\\\\."/);
  assert.match(evidence, /grep -Fq "SEMVER_PATTERN='\^11\\\\\.\(10\|11\|12\)\\\\\."/);
  // The daemon MUST be staged before the Rust build. tauri's build script
  // resolves the bundle.resources glob "binaries/*" at compile time, so cargo
  // test/clippy die with "glob pattern binaries/* path not found" if staging has
  // not run. This job only executes for version >= 11.11, so the wrong order sat
  // latent until v11.11.0 became the first tag to run it -- and it failed both
  // the macOS and Windows evidence builds, skipping every publication step.
  // Nothing else exercises this path: it cannot run on a PR.
  {
    const staged = evidence.indexOf('Stage version-matched bundled daemon');
    const built = evidence.indexOf('Test and lint the locked native shell');
    assert.ok(staged >= 0 && built >= 0, 'evidence job lost a required step');
    assert.ok(
      staged < built,
      'the bundled daemon must be staged before the Rust build, or tauri fails to resolve binaries/*',
    );
  }
  assert.match(evidence, /go test \.\/internal\/shellcontrol/);
  assert.match(evidence, /cargo fmt --manifest-path/);
  assert.match(evidence, /components: rustfmt, clippy/);
  assert.match(evidence, /cargo audit --file desktop\/sage-shell\/Cargo\.lock/);
  // Regression guard: the dependency audit was once gated on
  // `runner.os == 'Linux'`, so dropping the Linux matrix entry silently
  // disabled it for releases. cargo audit reads the lockfile and is
  // platform-independent, so it must never be gated on a runner OS again.
  assert.doesNotMatch(evidence, /if: runner\.os == 'Linux'/);
  assert.match(evidence, /if: matrix\.id == 'macos-arm64'\n\s+shell: bash\n\s+run: \|\n\s+cargo install cargo-audit/);
  assert.match(evidence, /cargo tauri build --ci/);
  assert.match(evidence, /verify-native-shell-bundle\.sh/);
  assert.match(evidence, /cargo cyclonedx/);
  assert.match(evidence, /UNSIGNED PREVIEW EVIDENCE ONLY/);
  assert.match(evidence, /find \. -type f ! -name SHA256SUMS/);
  assert.match(evidence, /command -v sha256sum/);
  assert.match(evidence, /shasum -a 256 -c SHA256SUMS/);
  assert.match(evidence, /name: release-evidence-native-shell-\$\{\{ matrix\.id \}\}/);
  assert.doesNotMatch(evidence, /name: release-assets-native-shell/);

  assertNeeds('native-shell-production-promotion', [
    'release-metadata',
    'native-shell-release-evidence',
  ]);
  assert.match(promotion, /always\(\)/);
  assert.match(promotion, /Native standalone promotion does not apply before v11\.11\.0/);
  // The native shell is alpha through the v11.11-v11.15 bridge: built in CI,
  // never staged as a public asset. The gate must NOT block the release, or
  // every other channel is held hostage to an artifact no user receives.
  assert.doesNotMatch(promotion, /whole-release hold/);
  assert.match(promotion, /is alpha CI evidence and is not distributed/);
  assert.match(promotion, /production-promoted\)/);
  assert.match(promotion, /native-shell-production-release/);
  // Unknown or unfinished distribution classes still fail closed.
  assert.match(promotion, /Distribution requires signed\/notarized packages/);
  assert.match(promotion, /exit 1/);

  assertNeeds('native-shell-production-release', ['quality-gate', 'release-metadata']);
  assert.match(
    productionRelease,
    /if: needs\.release-metadata\.outputs\.native_shell_production_required == 'true'/,
  );
  assert.match(productionRelease, /runs-on: macos-26/);
  assert.doesNotMatch(productionRelease, /environment: native-shell-production/);
  assert.match(productionRelease, /permissions:\n\s+contents: read/);
  assert.match(productionRelease, /cargo audit --file desktop\/sage-shell\/Cargo\.lock/);
  assert.match(productionRelease, /APPLE_CERTIFICATE_BASE64/);
  assert.match(productionRelease, /umask 077/);
  assert.match(productionRelease, /scripts\/package-native-shell-macos-production\.sh aarch64-apple-darwin/);
  assert.match(productionRelease, /scripts\/native-shell-macos-runtime-smoke\.sh/);
  assert.match(productionRelease, /cargo cyclonedx/);
  assert.match(productionRelease, /security delete-keychain/);
  assert.doesNotMatch(productionRelease, /x86_64/i);
  assert.match(productionRelease, /name: release-assets-macos-arm64/);
  assert.doesNotMatch(productionRelease, /release-assets-macos-x86_64/);
  assert.match(productionRelease, /name: release-evidence-native-shell-production/);

  assertNeeds('publication-gate', [
    'native-shell-production-promotion',
    'native-shell-production-release',
  ]);
  assert.match(publication, /always\(\) && !cancelled\(\)/);
  assert.match(publication, /needs\.native-shell-production-release\.result == 'success'/);
  assert.match(publication, /needs\.native-shell-production-release\.result == 'skipped'/);
  assert.match(publication, /verify_native_release_pair\(\)/);
  assert.match(publication, /NATIVE_SHELL_REQUIRED:.*native_shell_required/);
  assert.match(publication, /NATIVE_SHELL_RELEASE_CLASS:.*native_shell_release_class/);
  assert.match(publication, /if \[ "\$\{NATIVE_SHELL_RELEASE_CLASS\}" = "unsigned-preview-evidence" \]; then/);
  assert.match(publication, /if \[ "\$\{NATIVE_SHELL_RELEASE_CLASS\}" = "production-promoted" \]; then/);
  assert.match(publication, /staged\/release-evidence-native-shell-production\/production-evidence\.json/);
  assert.match(publication, /\.verified\.notarized == true/);
  assert.match(publication, /cmp -s "\$\{versioned\}" "\$\{stable\}"/);
  assert.match(publication, /test ! -e staged\/release-assets-macos-x86_64/);
  // The publication gate must not verify Linux evidence that is never produced:
  // a missing linux-x64 artifact would fail the gate on a missing file.
  assert.doesNotMatch(publication, /native-shell-release-pair-deb\.json/);
  assert.doesNotMatch(publication, /native-shell-release-pair-appimage\.json/);
  assert.doesNotMatch(publication, /release-evidence-native-shell-linux-x64/);
  assert.match(publication, /for evidence_id in macos-arm64 windows-x64; do/);
  assert.match(publication, /sha256sum -c SHA256SUMS/);
  assert.match(publication, /native-shell-\$\{evidence_id\}\.cdx\.json/);

  assert.match(stagedVerifier, /runs-on: macos-26/);
  assert.match(stagedVerifier, /actions: read/);
  assert.match(stagedVerifier, /name: release-evidence-native-shell-production/);
  assert.match(stagedVerifier, /NATIVE_SHELL_RELEASE_CLASS:.*native_shell_release_class/);
  assert.match(stagedVerifier, /expected_executable=sage-shell/);
  assert.match(stagedVerifier, /Contents\/MacOS\/sage-shell:com\.sage\.brain/);
  assert.match(stagedVerifier, /Contents\/Resources\/binaries\/sage-gui:sage-gui/);
  assert.match(stagedVerifier, /\.shell_artifact\.sha256/);

  const publicStaging = job('stage-github-release');
  assert.match(publicStaging, /pattern: .*mac_beta_only == 'true' && 'release-assets-macos-arm64' \|\| 'release-assets-\*'/);
  assert.doesNotMatch(publicStaging, /release-evidence-native-shell/);
});

test('publication gate expects the artifact kinds the bundle verifier actually records', () => {
  // verify-native-shell-bundle.sh writes the KIND it measured into the
  // release-pair record; the publication gate asserts .shell_artifact.kind
  // equals a string hard-coded in release.yml. Nothing declares those strings in
  // one place, so they drifted: the gate expected "app" while the verifier
  // records "app-executable" for a macOS .app. Neither file is exercised by PR
  // CI -- the evidence and publication jobs only run for version >= 11.11 on a
  // real tag -- so the mismatch failed the first genuine release, after every
  // build job had already gone green.
  const recorded = new Set(
    [...bundleVerifier.matchAll(/SHELL_ARTIFACT_KIND=([A-Za-z0-9-]+)/g)].map((m) => m[1]),
  );
  assert.ok(recorded.size > 0, 'could not read any SHELL_ARTIFACT_KIND from the bundle verifier');

  const publication = job('publication-gate');
  const expected = [...publication.matchAll(/^\s+\S+ (\S+)$/gm)]
    .map((m) => m[1])
    .filter((token) => /^(app|app-executable|dmg|nsis|deb|appimage)$/.test(token));
  assert.ok(expected.length > 0, 'could not read any expected artifact kind from the publication gate');

  for (const kind of expected) {
    assert.ok(
      recorded.has(kind),
      `publication gate expects artifact kind "${kind}", which verify-native-shell-bundle.sh never records (it records: ${[...recorded].sort().join(', ')})`,
    );
  }
});

test('manual release recovery checks out the immutable tag in every source job', () => {
  assert.match(workflow, /workflow_dispatch:\n    inputs:\n      release_tag:/);
  assert.match(workflow, /RELEASE_TAG:.*inputs\.release_tag.*github\.ref_name/);
  assert.match(job('release-metadata'), /CHECKED_OUT_COMMIT=\$\(git rev-parse HEAD\)/);
  assert.match(job('release-metadata'), /GITHUB_REF.*refs\/heads\/main/);
  assert.match(job('release-metadata'), /refs\/tags\/\$\{RELEASE_TAG\}\^\{commit\}/);
  assert.match(job('v119-fault-gates'), /release_ref:.*inputs\.release_tag.*github\.ref/);

  const checkoutCount = (workflow.match(/actions\/checkout@/g) || []).length;
  const mainRefCount = (workflow.match(/ref: \$\{\{ github\.sha \}\}/g) || []).length;
  const recoveryRefCount = (
    workflow.match(/\$\{\{ github\.event_name == 'workflow_dispatch' && format\('refs\/tags\/\{0\}', inputs\.release_tag\) \|\| github\.ref \}\}/g)
    || []
  ).length;
  assert.equal(mainRefCount, 0, 'every release source job must check out the immutable tag');
  assert.equal(recoveryRefCount, checkoutCount + 1);
  assert.match(faultWorkflow, /release_ref:\n[\s\S]*?type: string/);
  assert.equal(
    (faultWorkflow.match(/ref: \$\{\{ inputs\.release_ref \|\| github\.ref \}\}/g) || []).length,
    (faultWorkflow.match(/actions\/checkout@/g) || []).length,
  );
});

test('v12.0 Mac betas use only the verified GitHub path, never the registry chain', (t) => {
  const work = mkdtempSync(join(tmpdir(), 'sage-channel-'));
  t.after(() => rmSync(work, { recursive: true, force: true }));
  const metadata = job('release-metadata');
  const start = metadata.indexOf('PRERELEASE=false');
  const end = metadata.indexOf('if [ "$PRERELEASE" = false ]; then', start);
  assert.ok(start > 0 && end > start);
  for (const [release, kind, want] of [
    ['v12.0.0-beta.4', 'production-promoted', 'true'],
    ['v12.0.1-beta.12', 'production-promoted', 'true'],
    ['v12.0.0-beta.4', 'unsigned-preview-evidence', null],
    ['v12.0.0-beta.04', 'production-promoted', null],
    ['v12.0.0-Beta.4', 'production-promoted', null],
    ['v12.0.0-beta', 'production-promoted', null],
    ['v12.0.0-b4', 'production-promoted', null],
    ['v12.0.0-B.4', 'production-promoted', null],
    ['v12.0.0-b-4', 'production-promoted', null],
    ['v12.0.1-b', 'production-promoted', null],
    ['v12.0.1-b4.post1', 'production-promoted', null],
    ['v12.0.1-Bdev1', 'production-promoted', null],
    ['v12.0.1-rc.4', 'production-promoted', 'false'],
    ['v12.0.1-build.4', 'production-promoted', 'false'],
    ['v11.26.8-b4', 'unsigned-preview-evidence', 'false'],
    ['v11.26.8', 'unsigned-preview-evidence', 'false'],
    ['v12.0.0', 'production-promoted', 'false'],
  ]) {
    const result = spawnSync('bash', ['-euc', metadata.slice(start, end)], {
      encoding: 'utf8',
      env: { RELEASE_TAG: release, VERSION: release.slice(1), NATIVE_SHELL_RELEASE_CLASS: kind, GITHUB_OUTPUT: join(work,release) },
    });
    if (want === null) {
      assert.notEqual(result.status, 0, release);
    } else {
      assert.equal(result.status, 0, result.stderr);
      assert.equal(readFileSync(join(work,release), 'utf8').trim(), 'mac_beta_only=' + want, release);
    }
  }
  for (const id of ['publish-docker-version', 'publish-github-release']) {
    assert.match(job(id), /needs\.release-metadata\.outputs\.mac_beta_only == 'false'/);
  }
  assertNeeds('publish-mac-beta', ['verify-staged-macos-release', 'release-metadata']);
  assert.match(job('publish-mac-beta'), /always\(\) && !cancelled\(\)/);
  assert.match(job('publish-mac-beta'), /needs\.verify-staged-macos-release\.result == 'success'/);
  assert.match(job('publish-mac-beta'), /needs\.release-metadata\.result == 'success'/);
  assert.match(job('publish-mac-beta'), /needs\.stage-github-release\.result == 'success'/);
  assert.match(job('publish-mac-beta'), /mac_beta_only == 'true'/);
  assert.match(job('publish-mac-beta'), /prerelease == 'true'/);
  assert.match(job('publish-mac-beta'), /native_shell_release_class == 'production-promoted'/);
  assert.doesNotMatch(job('publish-mac-beta'), /packages: write|id-token: write/);
});

test('publication chain guards against transitive skipped ancestors from mutually exclusive macOS jobs', () => {
  // publication-gate intentionally has mutually exclusive macOS ancestors
  // (macos-dmg is skipped on v12+, native-shell-production-release is skipped
  // on v11). In GitHub Actions, a downstream job without an explicit status
  // function inherits implicit success(), which evaluates false when any
  // transitive ancestor was skipped. Every publication job must therefore opt
  // out of implicit success() with always() && !cancelled() while still
  // strictly requiring every direct dependency to have result == 'success'.
  const chain = [
    ['stage-github-release', ['publication-gate', 'release-metadata']],
    ['verify-staged-macos-release', ['stage-github-release', 'release-metadata']],
    ['publish-mac-beta', ['verify-staged-macos-release', 'release-metadata', 'stage-github-release']],
    ['publish-docker-version', ['verify-staged-macos-release', 'release-metadata']],
    ['publish-mcp', ['publish-docker-version', 'release-metadata']],
    ['publish-pypi', ['publish-mcp', 'release-metadata']],
    ['publish-docker-latest', ['publish-pypi', 'release-metadata']],
    ['publish-github-release', ['publish-docker-latest', 'verify-staged-macos-release', 'release-metadata']],
  ];
  for (const [id, deps] of chain) {
    const body = job(id);
    assert.match(body, /always\(\) && !cancelled\(\)/, `${id} must override implicit success()`);
    for (const dep of deps) {
      assert.match(
        body,
        new RegExp(`needs\\.${dep}\\.result == 'success'`),
        `${id} must strictly require ${dep} to succeed`,
      );
    }
  }
});

test('wheel smoke installs declared runtime dependencies and verifies durable message receipts', () => {
  const pythonPackage = job('python-package');
  assert.doesNotMatch(pythonPackage, /--no-deps/);
  assert.match(pythonPackage, /sage-wheel-smoke\/bin\/pip" install dist\/\*\.whl/);
  assert.match(
    pythonPackage,
    /sage-wheel-smoke\/bin\/python" \\\n\s+"\$\{GITHUB_WORKSPACE\}\/scripts\/verify-python-sdk-wheel\.py" "\$\{RELEASE_VERSION\}"/,
  );

  const verifier = readFileSync(
    new URL('../scripts/verify-python-sdk-wheel.py', import.meta.url),
    'utf8',
  );
  const sdkReadme = readFileSync(new URL('../sdk/python/README.md', import.meta.url), 'utf8');
  const upgrading = readFileSync(new URL('../docs/UPGRADING.md', import.meta.url), 'utf8');
  const rootReadme = readFileSync(new URL('../README.md', import.meta.url), 'utf8');
  for (const marker of [
    'metadata.version(PACKAGE_NAME)',
    'durable_until_handled',
    'idempotent_replay',
    'ValidationError',
    'ambiguous lifetime accepted',
  ]) {
    assert.ok(verifier.includes(marker), `wheel verifier is missing marker: ${marker}`);
  }
  assert.match(sdkReadme, /retention="durable_until_handled"/);
  assert.match(sdkReadme, /v11\.26\.1 through v11\.26\.3 SDKs/);
  assert.match(sdkReadme, /same\s+sender identity and the same idempotency key/);
  assert.match(
    upgrading,
    /\| v11\.26\.4 \|[^\n]*`MessageSendResponse`[^\n]*same sender identity and the same idempotency key/,
  );
  assert.match(
    rootReadme,
    /## What's New in v11\.26\.4[\s\S]*`MessageSendResponse`[\s\S]*same sender identity and the same idempotency key/,
  );
});

test('PR and main CI require the same v11.9 composite proofs as release', () => {
  assert.match(ciJob('v119-fault-gates'), /require_scoped_reconfiguration: true/);
  assert.match(ciJob('v119-fault-gates'), /require_authorized_state_sync: true/);
  // Both workflows run the plain suite and the race checks as SEPARATE jobs:
  // bundling them put both behind one 40-minute job budget, and a slow suite run
  // (8-17 minutes) cancelled the ~23-minute race step at the wall clock rather
  // than failing a suite. The commands are asserted where they now live, and
  // both workflows must still run the identical set.
  for (const suiteJob of [ciJob('test-suite'), job('test-suite')]) {
    assert.match(suiteJob, /go test \.\/\.\.\.(?: -v)? -count=1 -timeout 30m/);
  }
  for (const raceJob of [ciJob('test-race'), job('test-race')]) {
    // The eight shared-state packages are race-checked one GROUP PER RUNNER.
    // Sharing one 4-core runner made internal/federation cross its per-package
    // timeout while still making progress (main, run 36101755840), so the
    // timeout now matches the plain suite's 30m and the assertion below still
    // has to find every package inside the job.
    assert.match(raceJob, /go test -race -count=1 -timeout 30m/);
    for (const sharedStatePackage of [
      './api/rest',
      './internal/store',
      './internal/federation',
      './internal/mcp',
      './internal/p2p',
      './internal/snapshot',
      './internal/statesync',
      './internal/tx',
    ]) {
      assert.match(raceJob, new RegExp(sharedStatePackage.replaceAll('/', '\\/')));
    }
    assert.match(raceJob, /go test -race -count=1 -timeout 5m/);
    assert.match(raceJob, /-run 'Race\|Concurrent\|TOCTOU\|Linear'/);
    assert.match(raceJob, /\.\/internal\/abci \.\/web/);
  }
  for (const crossArchJob of [ciJob('poe-cross-arch'), job('poe-cross-arch')]) {
    assert.match(crossArchJob, /go test \.\/internal\/poe -run '\^TestDeterministic'/);
    assert.match(crossArchJob, /go test \.\/internal\/store -run '\^TestUpdateVerdictStatsDeterministic_GoldenBits\$'/);
    assert.match(crossArchJob, /runner: ubuntu-24\.04-arm/);
  }
  // The required "Test" context is the fan-in for all three jobs, and it has to
  // FAIL when any suite fails: without `if: always()` GitHub skips it when a
  // dependency fails, which reports the required check as missing rather than as
  // the failure it is.
  for (const fanIn of [ciJob('test'), job('test')]) {
    assert.match(fanIn, /needs: \[test-suite, test-race, poe-cross-arch\]/);
    assert.match(fanIn, /if: always\(\)/);
    assert.match(fanIn, /needs\.test-suite\.result/);
    assert.match(fanIn, /needs\.test-race\.result/);
    assert.match(fanIn, /needs\.poe-cross-arch\.result/);
  }
});

test('storage race shards preserve the complete inventory and mandatory gate', () => {
  const selected = [
    'TestTaintAdversarialTenThousandFanoutDiamondAndBeforeCursor',
    'TestTaintAdversarialSQLiteSparseCandidateTail8192And8193',
  ];
  const selector = '^TestTaintAdversarial(TenThousandFanoutDiamondAndBeforeCursor|SQLiteSparseCandidateTail8192And8193)$';
  const inventory = (packageName) => {
    const directory = new URL(`../internal/${packageName}/`, import.meta.url);
    return readdirSync(directory)
      .filter((name) => name.endsWith('_test.go'))
      .flatMap((name) => [...readFileSync(new URL(name, directory), 'utf8')
        .matchAll(/^func (Test\w+)\(/gm)].map((match) => match[1]));
  };
  const storeTests = inventory('store');
  const snapshotTests = inventory('snapshot');
  assert.deepEqual(storeTests.filter((name) => new RegExp(selector).test(name)).sort(), [...selected].sort());
  assert.deepEqual(snapshotTests.filter((name) => new RegExp(selector).test(name)), []);

  for (const raceJob of [ciJob('test-race'), job('test-race')]) {
    const rows = [...raceJob.matchAll(/^          - group: ([^\n]+)\n([\s\S]*?)(?=^          - group:|^    steps:)/gm)]
      .map((match) => {
        const field = (key) => match[2].match(new RegExp(`^            ${key}: (.*)$`, 'm'))?.[1]
          ?.replace(/^'|'$/g, '');
        return { group: match[1], packages: field('packages'), run: field('test_run'), skip: field('test_skip') };
      });
    assert.deepEqual(rows.map((row) => row.group), [
      'federation', 'messaging-p2p', 'storage-snapshot', 'storage-adversarial', 'tx-statesync-rest', 'app-and-shell',
    ]);
    const ordinary = rows.find((row) => row.group === 'storage-snapshot');
    const adversarial = rows.find((row) => row.group === 'storage-adversarial');
    assert.equal(ordinary.packages, './internal/store ./internal/snapshot');
    assert.equal(ordinary.run, undefined);
    assert.equal(ordinary.skip, selector);
    assert.equal(adversarial.packages, './internal/store');
    assert.equal(adversarial.run, selector);
    assert.equal(adversarial.skip, undefined);
    for (const row of rows.filter((row) => !row.group.startsWith('storage-'))) {
      assert.equal(row.run, undefined, `${row.group} must retain its existing selection`);
      assert.equal(row.skip, undefined, `${row.group} must not acquire exclusions`);
    }
    const runs = (row, name) => new RegExp(row.run ?? '.').test(name) && !new RegExp(row.skip ?? '^$').test(name);
    for (const name of storeTests) {
      assert.equal(Number(runs(ordinary, name)) + Number(runs(adversarial, name)), 1, name);
    }
    for (const name of snapshotTests) assert.ok(runs(ordinary, name), name);
    assert.ok(!selector.includes('/'), 'select parent tests so every nested case executes');
    assert.match(raceJob, /TEST_RUN: \$\{\{ matrix\.test_run \|\| '\.' \}\}/);
    assert.match(raceJob, /TEST_SKIP: \$\{\{ matrix\.test_skip \|\| '\^\$' \}\}/);
    assert.match(raceJob, /go test -race -count=1 -timeout 30m\s+-run "\$TEST_RUN" -skip "\$TEST_SKIP"\s+\$\{\{ matrix\.packages \}\}/);
    assert.match(raceJob, /fail-fast: false/);
    assert.doesNotMatch(raceJob, /continue-on-error:/);
  }
  for (const fanIn of [ciJob('test'), job('test')]) {
    assert.match(fanIn, /needs: \[test-suite, test-race, poe-cross-arch\]/);
    assert.match(fanIn, /if: always\(\)/);
    assert.match(fanIn, /test "\$\{\{ needs\.test-race\.result \}\}" = "success"/);
  }
});

test('the composite fault gate rechecks frozen source after every companion', () => {
  const companion = v119Chaos.lastIndexOf('if [ "${V119_REQUIRE_SCOPED_RECONFIG:-0}" = "1" ]');
  const finalCheck = v119Chaos.lastIndexOf('final_source_id=$(python3 deploy/scripts/v11.9-source-id.py)');
  const pass = v119Chaos.lastIndexOf('=== v11.9 REAL MULTI-PROCESS FAULT GATE PASSED ===');
  assert.ok(companion >= 0 && finalCheck > companion && pass > finalCheck);
  assert.match(v119Chaos.slice(finalCheck, pass), /docker image inspect/);
});

test('the Linux cold gate atomically replaces container-owned config files', () => {
  assert.match(v119StateSync, /mktemp "\$\{home\}\/\.config\.yaml\.XXXXXX"/);
  assert.match(v119StateSync, /mv -f -- "\$\{staged\}" "\$\{target\}"/);
  assert.doesNotMatch(v119StateSync, /cat >"\$\{(?:PROVIDER_HOME|home)\}\/config\.yaml"/);
});

test('the Linux cold gate proves the closed placeholder through the real Comet dial path', () => {
  assert.match(v119StateSync, /wait_closed_provider_placeholder\(\)/);
  assert.match(
    v119StateSync,
    /dial tcp \$\{expected_ip\}:26656: connect: connection refused/,
  );
  assert.match(v119StateSync, /"\$\{provider_id\}@provider-p2p:26656"/);
  assert.match(
    v119StateSync,
    /wait_closed_provider_placeholder "\$\{candidate\}" "\$\{placeholder_ip\}"/,
  );
  assert.doesNotMatch(v119StateSync, /busybox nslookup provider-p2p/);
});

test('the mandatory cold gate transfers one exact app-v30 session', () => {
  const realCometChaos = faultJob('real-comet-chaos');
  assert.match(
    realCometChaos,
    /name: App-v30 real Comet\/ABCI crash, partition, and state-sync gate/,
  );
  assert.equal(
    (realCometChaos.match(/^    timeout-minutes: 40$/gm) || []).length,
    1,
    'the bounded job ceiling must cover pinned image builds, the real-process gate, and cleanup',
  );
  assert.match(v119StateSync, /^TARGET_APP_VERSION=30$/m);
  assert.match(v119StateSync, /"app_version": \$\{TARGET_APP_VERSION\}/);
  assert.doesNotMatch(v119StateSync, /"app_version": (?:20|21|22|23)/);
  assert.match(
    v119StateSync,
    /wait_app_version "\$\{PROVIDER\}" "\$\{TARGET_APP_VERSION\}"/,
  );
  assert.match(
    v119StateSync,
    /python3 - "\$\{snapshot_height\}" "\$\{snapshot_app_hash\}" "\$\{TARGET_APP_VERSION\}" "\$\{pre_publish_evidence\}"/,
  );
  assert.match(
    v119StateSync,
    /\[ "\$\{receiver_app_version\}" != "\$\{TARGET_APP_VERSION\}" \]/,
  );
  assert.match(
    v119StateSync,
    /\[ "\$\{success_receiver_app_version\}" != "\$\{TARGET_APP_VERSION\}" \]/,
  );
  assert.equal(
    (
      v119StateSync.match(
        /\[ "\$\{provider_app_version\}" != "\$\{TARGET_APP_VERSION\}" \]/g,
      ) || []
    ).length,
    2,
  );
  assert.match(
    v119StateSync,
    /\[ "\$\{post_restart_provider_version\}" != "\$\{TARGET_APP_VERSION\}" \]/,
  );
  assert.match(
    v119StateSync,
    /\[ "\$\{post_restart_receiver_version\}" != "\$\{TARGET_APP_VERSION\}" \]/,
  );
  assert.match(
    stateSyncRuntime,
    /Uint64\("app_version", expectedAppVersion\)[\s\S]*?Msg\("authorized state-sync session assembled and exact-version candidate verified"\)/,
  );
});

test('the app-v30 evidence harness can run a genuinely mixed architecture quorum', () => {
  assert.match(determinismHarness, /DET_MIXED_ARCH/);
  assert.match(
    determinismHarness,
    /DET_TEST=TestAppHashDeterminism_AppV30Activation/,
  );
  assert.match(determinismHarness, /docker build --platform "\$\{platform\}"/);
  assert.match(determinismHarness, /"abci0 aarch64" "abci1 x86_64"/);
  assert.match(determinismHarness, /docker exec "\$\{PROJECT\}-\$\{service\}-1" uname -m/);
  for (const [node, arch] of [
    ['abci0', 'arm64'],
    ['abci1', 'amd64'],
    ['abci2', 'arm64'],
    ['abci3', 'amd64'],
    ['cometbft0', 'arm64'],
    ['cometbft1', 'amd64'],
    ['cometbft2', 'arm64'],
    ['cometbft3', 'amd64'],
  ]) {
    const service = mixedArchitectureCompose.match(
      new RegExp(`  ${node}:\\n[\\s\\S]*?platform: linux/${arch}\\n`),
    );
    assert.ok(service, `${node} must run linux/${arch} in the mixed quorum`);
  }
});

test('CI and release require native app-v30 activation on arm64 and amd64', () => {
  const native = faultJob('app-v30-native-architecture');
  assert.match(native, /arch: amd64/);
  assert.match(native, /runner: ubuntu-24\.04$/m);
  assert.match(native, /arch: arm64/);
  assert.match(native, /runner: ubuntu-24\.04-arm$/m);
  assert.match(native, /DET_TEST: TestAppHashDeterminism_AppV30Activation/);
  assert.match(native, /bash deploy\/scripts\/run-determinism\.sh/);
});

test('CI and release require the app-v30 mixed-architecture quorum gate', () => {
  const mixed = faultJob('app-v30-mixed-architecture');
  assert.match(mixed, /docker\/setup-qemu-action@99012661954931238ded8c8b007157a8430204e1/);
  assert.match(mixed, /DET_MIXED_ARCH: '1'/);
  assert.match(mixed, /DET_TEST: TestAppHashDeterminism_AppV30Activation/);
  assert.match(mixed, /bash deploy\/scripts\/run-determinism\.sh/);
});

test('the cold gate pins and exercises two independent RPC origins without trusting Docker DNS', () => {
  const writeReceivingConfig = shellFunction(v119StateSync, 'write_receiving_config');
  const networkAddress = shellFunction(v119StateSync, 'rpc_network_ipv4');
  const remoteCommit = shellFunction(v119StateSync, 'remote_rpc_commit_hash');
  const remoteValidators = shellFunction(v119StateSync, 'remote_rpc_validator_count');
  const originProof = shellFunction(v119StateSync, 'assert_remote_rpc_origins');

  assert.match(writeReceivingConfig, /local provider_rpc_url=\$7/);
  assert.match(writeReceivingConfig, /local observer_rpc_url=\$8/);
  assert.match(writeReceivingConfig, /- "\$\{provider_rpc_url\}"/);
  assert.match(writeReceivingConfig, /- "\$\{observer_rpc_url\}"/);
  assert.doesNotMatch(writeReceivingConfig, /provider-rpc:26657|observer-rpc:26657/);
  assert.match(networkAddress, /ipaddress\.ip_address\(raw\)/);
  assert.match(networkAddress, /address\.version != 4 or address\.is_unspecified/);
  assert.match(v119StateSync, /\[ "\$\{provider_rpc_ip\}" = "\$\{observer_rpc_ip\}" \]/);
  assert.match(remoteCommit, /--post-data=/);
  assert.match(remoteCommit, /\\"method\\":\\"commit\\"/);
  assert.match(remoteCommit, /"\$\{rpc_url\}\/"/);
  assert.match(remoteValidators, /\\"method\\":\\"validators\\"/);
  assert.match(originProof, /"\$\{snapshot\}" "\$\(\(snapshot \+ 1\)\)" "\$\(\(snapshot \+ 2\)\)"/);
  assert.match(originProof, /wait_remote_rpc_light_height "\$\{container\}" provider/);
  assert.match(originProof, /wait_remote_rpc_light_height "\$\{container\}" observer/);
  assert.equal(
    (v119StateSync.match(/assert_remote_rpc_origins "\$\{[^}]+\}"/g) || []).length,
    2,
  );
});

test('the cold gate freezes its serving provider before advertising the old snapshot', () => {
  const servingConfig = shellFunction(v119StateSync, 'write_provider_serving_config');
  const quiescence = shellFunction(v119StateSync, 'wait_height_quiescent');

  assert.match(servingConfig, /voter:\n  enabled: false/);
  assert.match(quiescence, /SECONDS - stable_since/);
  assert.match(v119StateSync, /latest_height=\$\(wait_height_quiescent "\$\{PROVIDER\}" 12\)/);
  assert.equal(
    (v119StateSync.match(/"\$\{provider_serving_height\}" != "\$\{latest_height\}"/g) || []).length,
    2,
  );
  assert.equal(
    (v119StateSync.match(/"\$\{observer_serving_height\}" != "\$\{latest_height\}"/g) || []).length,
    2,
  );
});

test('the cold gate secures pristine data roots for the signed app-v24 projection baseline', () => {
  const initCometHome = shellFunction(v119StateSync, 'init_pristine_comet_home');
  const copyGenesis = shellFunction(v119StateSync, 'copy_provider_genesis');
  const copyLineageMarkers = shellFunction(v119StateSync, 'copy_provider_lineage_markers');
  const secureDataDir = shellFunction(v119StateSync, 'secure_fixture_data_dir');

  assert.match(
    v119StateSync,
    /ABCI_RUNTIME_IDENTITY=\$\(docker run --rm --pull never --network none[\s\S]*?"\$\(id -u\)" "\$\(id -g\)"/,
  );
  assert.match(
    secureDataDir,
    /"\$\{OBSERVER_HOME\}"\|"\$\{RECEIVER_HOME\}"\|"\$\{SUCCESS_RECEIVER_HOME\}"\|"\$\{ATTACKER_HOME\}"/,
  );
  assert.match(secureDataDir, /\[ ! -d "\$\{home\}\/data" \] \|\| \[ -L "\$\{home\}\/data" \]/);
  assert.match(secureDataDir, /chown "\$1:\$2" \/fixture-data; chmod 0700 \/fixture-data/);
  assert.match(secureDataDir, /"\$\{ABCI_RUNTIME_UID\}" "\$\{ABCI_RUNTIME_GID\}"/);
  assert.match(initCometHome, /chown -R "\$1:\$2" \/cometbft/);
  assert.match(initCometHome, /"\$\{ABCI_RUNTIME_UID\}" "\$\{ABCI_RUNTIME_GID\}"/);
  assert.match(copyGenesis, /chown "\$1:\$2" \/target\/genesis\.json/);
  assert.match(copyGenesis, /"\$\{ABCI_RUNTIME_UID\}" "\$\{ABCI_RUNTIME_GID\}"/);
  assert.match(
    copyLineageMarkers,
    /"\$\{OBSERVER_HOME\}"\|"\$\{RECEIVER_HOME\}"\|"\$\{SUCCESS_RECEIVER_HOME\}"\|"\$\{ATTACKER_HOME\}"/,
  );
  assert.match(copyLineageMarkers, /\[ ! -d "\$\{PROVIDER_HOME\}" \] \|\| \[ -L "\$\{PROVIDER_HOME\}" \]/);
  assert.match(copyLineageMarkers, /\[ ! -d "\$\{target_home\}" \] \|\| \[ -L "\$\{target_home\}" \]/);
  assert.match(copyLineageMarkers, /docker run --rm --pull never --network none/);
  assert.match(copyLineageMarkers, /-v "\$\{PROVIDER_HOME\}:\/provider:ro"/);
  assert.match(copyLineageMarkers, /-v "\$\{target_home\}:\/target"/);
  assert.match(copyLineageMarkers, /"\$\{NODE_IMAGE\}" sh -ec/);
  assert.match(copyLineageMarkers, /set -eu/);
  assert.match(copyLineageMarkers, /test -f \/provider\/version\.txt/);
  assert.match(copyLineageMarkers, /test ! -L \/provider\/version\.txt/);
  assert.match(copyLineageMarkers, /test -f \/provider\/fork-version\.txt/);
  assert.match(copyLineageMarkers, /test ! -L \/provider\/fork-version\.txt/);
  assert.match(
    copyLineageMarkers,
    /test "\$\(cat \/provider\/version\.txt\)" = "v11\.9\.0-state-sync-fixture"/,
  );
  assert.match(copyLineageMarkers, /test "\$\(cat \/provider\/fork-version\.txt\)" = "1"/);
  assert.match(
    copyLineageMarkers,
    /for marker in version\.txt fork-version\.txt; do\s+test ! -e "\/target\/\$\{marker\}"\s+test ! -L "\/target\/\$\{marker\}"\s+done\s+for marker in version\.txt fork-version\.txt; do\s+cp "\/provider\/\$\{marker\}" "\/target\/\$\{marker\}"/,
  );
  assert.match(copyLineageMarkers, /cmp "\/provider\/\$\{marker\}" "\/target\/\$\{marker\}"/);
  assert.match(copyLineageMarkers, /chown "\$1:\$2" "\/target\/\$\{marker\}"/);
  assert.match(copyLineageMarkers, /chmod 0600 "\/target\/\$\{marker\}"/);
  assert.match(
    copyLineageMarkers,
    /test "\$\(stat -c "%u:%g:%a" "\/target\/\$\{marker\}"\)" = "\$1:\$2:600"/,
  );
  assert.match(
    copyLineageMarkers,
    /"\$\{ABCI_RUNTIME_UID\}" "\$\{ABCI_RUNTIME_GID\}"/,
  );
  assert.doesNotMatch(initCometHome, /100:101/);
  assert.doesNotMatch(copyGenesis, /100:101/);
  assert.doesNotMatch(copyLineageMarkers, /100:101/);
  assert.doesNotMatch(secureDataDir, /100:101/);
  assert.match(secureDataDir, /stat -c '%u:%g:%a' \/fixture-data/);
  assert.match(
    secureDataDir,
    /"\$\{state\}" != "\$\{ABCI_RUNTIME_UID\}:\$\{ABCI_RUNTIME_GID\}:700"/,
  );
  assert.match(
    v119StateSync,
    /copy_provider_genesis "\$\{home\}"\n  copy_provider_lineage_markers "\$\{home\}"\n  secure_fixture_data_dir "\$\{home\}"/,
  );
});

test('the mandatory cold gate fails closed unless every seed reports its exact successful count', () => {
  const seedMemories = shellFunction(v119StateSync, 'seed_memories');
  assert.match(seedMemories, /local expected_count=\$3/);
  assert.match(seedMemories, /output=\$\(docker exec "\$\{container\}"/);
  assert.match(seedMemories, /lines\[-1\] != summary/);
  assert.match(seedMemories, /matches\[0\] != summary/);
  assert.doesNotMatch(seedMemories, />\/dev\/null/);
  assert.match(v119StateSync, /seed_memories "\$\{PROVIDER\}" \/sage\/post-v30\.txt 1/);
  assert.match(v119StateSync, /seed_memories "\$\{PROVIDER\}" \/sage\/advance\.txt 2/);
  assert.match(v119StateSync, /seed_memories "\$\{PROVIDER\}" \/sage\/restart\.txt 1/);
  assert.match(
    v119StateSync,
    /seed_memories "\$\{PROVIDER\}" \/sage\/post-v30\.txt 1\nwait_height_at_least/,
  );
  assert.match(
    v119StateSync,
    /seed_memories "\$\{PROVIDER\}" \/sage\/advance\.txt 2\nwait_height_at_least/,
  );
  assert.match(
    v119StateSync,
    /seed_memories "\$\{PROVIDER\}" \/sage\/restart\.txt 1\nwait_height_at_least/,
  );
});

test('the real-process state-sync gate preserves Root semantics without promoting receiver keys', () => {
  const rootAssertion = shellFunction(v119StateSync, 'assert_root_semantics');
  assert.match(rootAssertion, /provider\[:4\] != receiver\[:4\]/);
  assert.match(rootAssertion, /receiver\[4\] in receiver\[:2\]/);
  assert.match(
    v119StateSync,
    /assert_root_semantics "\$\{PROVIDER\}" "\$\{RECEIVER\}"/,
  );
  assert.match(
    v119StateSync,
    /assert_root_semantics "\$\{PROVIDER\}" "\$\{SUCCESS_RECEIVER\}"/,
  );
  assert.match(v119StateSyncFixture, /case "appv23-root-state":/);
  assert.match(v119StateSyncFixture, /state\.PrincipalID/);
  assert.match(v119StateSyncFixture, /state\.CredentialID/);
  assert.match(v119StateSyncFixture, /state\.Generation/);
  assert.match(v119StateSyncFixture, /state\.HistoryDigest/);
  assert.match(v119StateSyncFixture, /localAgentID/);
  assert.match(v119StateSyncFixture, /url\.QueryEscape\(`"\/appv23\/root"`\)/);
});

test('Dependabot ignores only incompatible post-v0 go-libp2p versions', () => {
  assert.match(
    dependabot,
    /dependency-name: github\.com\/libp2p\/go-libp2p\n\s+versions:\n\s+- ">= 1\.0\.0"/,
  );
});

test('the staged Mac verifier gets its mount helper from the release tag before use', () => {
  const body = job('verify-staged-macos-release');
  const helper = body.indexOf('. scripts/macos-hdiutil.sh');
  assert.ok(helper >= 0);
  const checkout = body.slice(0, helper).split(/^      - /m)
    .find(step => step.includes('uses: actions/checkout@'));
  assert.ok(checkout, 'the draft verifier starts on a clean Mac without the mount helper');
  assert.match(checkout, /ref: .*inputs\.release_tag.*github\.ref/);
  assert.match(checkout, /persist-credentials: false/);
});

test('macOS release artifacts must be signed, notarized, stapled, and assessed', () => {
  const body = job('macos-dmg');
  const stagedBody = job('verify-staged-macos-release');
  assert.match(body, /if: needs\.release-metadata\.outputs\.native_shell_production_required != 'true'/);
  assert.match(body, /APPLE_CERTIFICATE_BASE64/);
  assert.match(body, /APPLE_CERTIFICATE_PASSWORD/);
  assert.match(body, /NOTARIZE: '1'/);
  assert.ok(
    body.includes(
      String.raw`'s/# Create DMG\n/echo "==> Reclaiming Go caches before DMG assembly..."\ndf -h \/\ngo clean -cache -modcache\ndf -h \/\n\n# Create DMG\n/'`,
    ),
    'the runtime patch must reclaim Go caches at the tagged script DMG boundary',
  );
  assert.ok(
    body.indexOf('go clean -cache -modcache') <
      body.indexOf('./installer/macos/build-dmg.sh'),
    'the cache-reclamation injection must be installed before the tagged build script runs',
  );
  assert.ok(
    body.includes(
      String.raw`'s/hdiutil create -volname/hdiutil create -size 1024m -volname/'`,
    ),
    'release recovery must add explicit DMG filesystem headroom to the immutable tagged script',
  );
  assert.match(body, /grep -q 'hdiutil create -size 1024m -volname'/);
  assert.match(macosBuild, /hdiutil create -size 1024m -volname/);
  assert.match(body, /codesign --verify --deep --strict/);
  assert.doesNotMatch(
    macosBuild,
    /codesign --force[^\n]*--deep/,
    'nested executables must be signed leaf-first; signing-time --deep can invalidate the outer seal',
  );
  assert.match(macosBuild, /\. "\$\{PROJECT_ROOT\}\/scripts\/macos-hdiutil\.sh"/);
  assert.match(macosBuild, /sage_hdiutil_attach -readonly -nobrowse -mountpoint/);
  assert.match(body, /\. scripts\/macos-hdiutil\.sh/);
  assert.match(body, /sage_hdiutil_attach -readonly -nobrowse -mountpoint/);
  assert.match(stagedBody, /\. scripts\/macos-hdiutil\.sh/);
  assert.match(stagedBody, /sage_hdiutil_attach -readonly -nobrowse -mountpoint/);
  assert.match(hdiutilHelper, /Resource temporarily unavailable/);
  assert.match(hdiutilHelper, /Resource busy/);
  assert.match(macosBuild, /codesign --verify --deep --strict --verbose=2 "\$VERIFY_MOUNT\/SAGE\.app"/);
  assert.match(macosBuild, /Contents\/MacOS\/sage-gui:sage-gui/);
  assert.match(macosBuild, /Contents\/MacOS\/sage-update-helper:sage-update-helper/);
  assert.match(macosBuild, /Contents\/MacOS\/sage-tray:com\.sage\.brain/);
  assert.match(macosBuild, /codesign --verify --strict --verbose=2 "\$leaf"/);
  assert.match(macosBuild, /grep -Fx "TeamIdentifier=\$\{APPLE_TEAM_ID\}"/);
  assert.match(macosBuild, /bundle_byte_manifest/);
  assert.match(macosBuild, /\/usr\/bin\/ditto "\$VERIFY_MOUNT\/SAGE\.app" "\$COPY_VERIFY_APP"/);
  assert.match(macosBuild, /diff -u "\$\{COPY_VERIFY_ROOT\}\/mounted\.manifest" "\$\{COPY_VERIFY_ROOT\}\/copied\.manifest"/);
  assert.match(macosBuild, /verify_app_release_metadata "\$COPY_VERIFY_APP" "\$\{VERSION\}"/);
  assert.match(macosBuild, /stat -f '%Lp' "\$leaf"/);
  assert.match(macosBuild, /require_writable_apfs_path "\$COPY_VERIFY_ROOT"/);
  assert.match(macosBuild, /Print :CFBundleShortVersionString/);
  assert.match(body, /\/usr\/bin\/ditto "\$\{MOUNT_POINT\}\/SAGE\.app" "\$\{COPY_VERIFY_APP\}"/);
  assert.match(stagedBody, /\/usr\/bin\/ditto "\$\{mount_point\}\/SAGE\.app" "\$\{copy_verify_app\}"/);
  assert.match(body, /bundle_byte_manifest/);
  assert.match(body, /diff -u "\$\{COPY_VERIFY_ROOT\}\/mounted\.manifest" "\$\{COPY_VERIFY_ROOT\}\/copied\.manifest"/);
  assert.match(body, /version_output=\$\("\$\{COPY_VERIFY_APP\}\/Contents\/MacOS\/sage-gui" version\)/);
  assert.match(body, /awk 'NR == 1 \{ print \$2 \}'\)" = "\$\{SAGE_VERSION#v\}"/);
  assert.match(stagedBody, /version_output=\$\("\$\{copy_verify_app\}\/Contents\/MacOS\/sage-gui" version\)/);
  assert.match(stagedBody, /awk 'NR == 1 \{ print \$2 \}'\)" = "\$\{RELEASE_TAG#v\}"/);
  assert.match(body, /Contents\/MacOS\/sage-gui:sage-gui/);
  assert.match(body, /Contents\/MacOS\/sage-update-helper:sage-update-helper/);
  assert.match(body, /Contents\/MacOS\/sage-tray:com\.sage\.brain/);
  assert.match(body, /test -f "\$\{leaf\}" && test ! -L "\$\{leaf\}" && test -x "\$\{leaf\}"/);
  assert.match(body, /stat -f '%Lp' "\$\{leaf\}"/);
  assert.match(body, /codesign --verify --strict --verbose=2 "\$\{leaf\}"/);
  assert.match(body, /grep -Fx "TeamIdentifier=\$\{APPLE_TEAM_ID\}"/);
  assert.match(body, /grep -Fx "Identifier=com\.sage\.brain"/);
  assert.match(stagedBody, /grep -Fx "TeamIdentifier=2N7GKZ8D8Z"/);
  assert.match(stagedBody, /Contents\/MacOS\/sage-update-helper:sage-update-helper/);
  assert.match(stagedBody, /"SAGE-macOS-\$\{arch\}\.dmg"/);
  assert.match(stagedBody, /test "\$\{published_name\}" = "\$\(basename "\$\{dmg\}"\)"/);
  assert.match(stagedBody, /File System Personality:\[\[:space:\]\]\+APFS/);
  assert.match(stagedBody, /spctl --assess --type execute --verbose=4 "\$\{copy_verify_app\}"/);
  assert.match(stagedBody, /Print :CFBundleShortVersionString/);
  assert.match(body, /stapler validate/);
  assert.match(body, /spctl --assess --type execute/);
});

test('Tauri DMG packaging routes hdiutil attach through the retry wrapper', () => {
  assert.match(hdiutilWrapper, /SAGE_HDIUTIL_REAL_BIN:-\/usr\/bin\/hdiutil/);
  assert.match(hdiutilWrapper, /if \[ "\$\{1:-\}" = "attach" \]/);
  assert.match(hdiutilWrapper, /exec "\$\{REAL_HDIUTIL\}" "\$@"/);
  for (const [label, yaml, marker] of [
    ['native-shell', nativeShellWorkflow, 'Build unsigned installable package smoke'],
    ['release', workflow, 'Build unsigned preview package evidence'],
  ]) {
    const start = yaml.indexOf(marker);
    assert.ok(start >= 0, `${label} workflow is missing ${marker}`);
    const next = yaml.indexOf('\n      - name:', start + 1);
    const step = yaml.slice(start, next === -1 ? yaml.length : next);
    assert.match(step, /if \[ "\$\{\{ runner\.os \}\}" = "macOS" \]/);
    assert.match(step, /hdiutil_shim=\$\(mktemp -d "\$\{RUNNER_TEMP\}\/sage-hdiutil-shim\.XXXXXX"\)/);
    assert.match(
      step,
      /cp "\$\{GITHUB_WORKSPACE\}\/scripts\/macos-hdiutil-wrapper\.sh" "\$\{hdiutil_shim\}\/hdiutil"/,
    );
    assert.match(step, /export PATH="\$\{hdiutil_shim\}:\$\{PATH\}"/);
    assert.match(
      step,
      /export SAGE_HDIUTIL_HELPER="\$\{GITHUB_WORKSPACE\}\/scripts\/macos-hdiutil\.sh"/,
    );
    assert.match(step, /cargo tauri build --ci/);
    assert.match(step, /-- --locked/);
    assert.match(step, /rm -rf -- "\$\{hdiutil_shim\}"/);
  }
});

test('the exact GoReleaser Linux archive crosses extraction and atomic updater swap', () => {
  const body = job('goreleaser-prepare');
  assert.match(body, /SAGE_PACKAGED_UPDATE_ARCHIVE:/);
  assert.match(body, /sage-gui_\$\{\{ needs\.release-metadata\.outputs\.version \}\}_linux_amd64\.tar\.gz/);
  assert.match(body, /go test \.\/web -run '\^TestLinuxPackagedBinarySwapEndToEnd\$' -count=1/);
});

test('public package publication waits for the exact staged macOS assets', () => {
  assert.match(
    job('publish-docker-version'),
    /needs:\s*\[verify-staged-macos-release, release-metadata\]/,
  );
});

test('desktop release metadata strips the tag prefix without renaming versioned assets', () => {
  for (const script of [macosBuild, windowsBuild]) {
    assert.match(script, /ASSET_VERSION="\$\{SAGE_VERSION:-dev\}"/);
    assert.match(script, /VERSION="\$\{ASSET_VERSION#v\}"/);
  }
  assert.match(macosBuild, /DMG_NAME="SAGE-\$\{ASSET_VERSION\}-macOS-\$\{ARCH_LABEL\}"/);
  assert.match(windowsBuild, /-DVERSION="\$\{VERSION\}" -DASSET_VERSION="\$\{ASSET_VERSION\}"/);
  assert.match(windowsInstaller, /!define PRODUCT_VERSION "\$\{VERSION\}"/);
  assert.match(windowsInstaller, /OutFile "SAGE-\$\{ASSET_VERSION\}-Windows-Setup\.exe"/);
  assert.match(rootDockerfile, /^ARG VERSION=dev$/m);
  assert.doesNotMatch(rootDockerfile, /^ARG VERSION=4\.5\.7$/m);
});

test('Docker guidance keeps stdio MCP in the running SAGE container', () => {
  assert.match(rootDockerfile, /^ENV SAGE_HOME=\/root\/\.sage$/m);
  assert.match(rootDockerfile, /docker exec -i .*sage \/usr\/local\/bin\/sage-gui mcp/s);
  assert.doesNotMatch(
    rootDockerfile,
    /docker run -i ghcr\.io\/l33tdawg\/sage:latest mcp/,
  );

  assert.match(dockerComposeGuide, /sage_data:\/root\/\.sage/);
  assert.match(dockerComposeGuide, /SAGE_HOME: "\/root\/\.sage"/);
  assert.match(
    dockerComposeGuide,
    /docker compose .* exec -T .*sage \/usr\/local\/bin\/sage-gui mcp/s,
  );
  assert.doesNotMatch(
    dockerComposeGuide,
    /Configure your agent to connect to http:\/\/localhost:8080/,
  );
});

test('the fresh real-Comet fixture cannot skip historical app forks', () => {
  const heartbeat = shellFunction(v119Chaos, 'governance_heartbeat');
  const heartbeatSubmission = shellFunction(
    v119Chaos,
    'submit_governance_heartbeat_for_progress',
  );
  const restartPair = shellFunction(v119Chaos, 'restart_pair_and_converge');

  assert.match(
    v119Chaos,
    /for target in 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 22 23; do/,
  );
  assert.doesNotMatch(v119Chaos, /for target in 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 22 23; do/);
  assert.match(v119Chaos, /\[ "\$\{version\}" -ne 23 \]/);
  assert.match(
    heartbeat,
    /fixture_request_with_key "\$\{V119_GOVERNANCE_HEARTBEAT_KEY\}" 0 PUT \/v1\/agent\/update/,
  );
  assert.doesNotMatch(heartbeat, /fixture_request 0 PUT \/v1\/agent\/update/);
  assert.match(
    v119Chaos,
    /"name":"v11\.9-chaos-heartbeat","role":"member"[\s\S]*?heartbeat registration did not commit the exact per-run member identity/,
  );
  assert.match(
    v119Chaos,
    /governance Root, agent heartbeat, and validator probe identities must be distinct/,
  );
  assert.match(
    v119Chaos,
    /for identity in[\s\S]*?"\$\{V119_GOVERNANCE_OPERATOR_ID\}"[\s\S]*?"\$\{V119_GOVERNANCE_HEARTBEAT_ID\}"[\s\S]*?"\$\{V119_VALIDATOR_PROBE_ID\}"; do/,
  );
  assert.match(
    v119Chaos,
    /for node_pubkey in "\$\{NODE_PUBKEYS\[@\]\}"; do[\s\S]*?\[ "\$\{V119_VALIDATOR_PROBE_ID\}" = "\$\{node_pubkey\}" \][\s\S]*?validator probe collides with a generated CometBFT validator/,
  );
  assert.match(
    v119Chaos,
    /heartbeat_probe=\$\(governance_heartbeat\)[\s\S]*?post-app-v23 heartbeat did not execute as the enrolled Member[\s\S]*?validated app-v23 progress signer as the distinct enrolled Member identity/,
  );
  assert.match(
    v119Chaos,
    /restart_pair_and_converge\(\)[\s\S]*?assert_matched_apphash "\$\{label\}" 180[\s\S]*?wait_all_app_version 23 180/,
  );
  assert.match(
    heartbeatSubmission,
    /output=\$\(governance_heartbeat 2>&1\)[\s\S]*?HTTP 500:[\s\S]*?"title":"Broadcast error"[\s\S]*?broadcast response indeterminate; requiring bounded committed-height proof[\s\S]*?return 0/,
  );
  assert.match(heartbeatSubmission, /return 1\s*$/);
  assert.equal(
    (restartPair.match(/submit_governance_heartbeat_for_progress/g) || []).length,
    2,
    'each stopped pair must receive exactly two bounded progress submissions',
  );
  assert.match(
    restartPair,
    /submit_governance_heartbeat_for_progress "\$\{label\} heartbeat 1"[\s\S]*?submit_governance_heartbeat_for_progress "\$\{label\} heartbeat 2"[\s\S]*?wait_progress "\$\{RPC_PORTS\[\$progress_port_index\]\}" "\$\{before\}" 2 120/,
  );
  const removedVoteProbeStart = v119Chaos.indexOf(
    'removed_vote_probe=$(governance_propose 0 add_validator',
  );
  const removedVoteProbeEnd = v119Chaos.indexOf(
    'removed_vote_probe_id=',
    removedVoteProbeStart,
  );
  assert.ok(removedVoteProbeStart >= 0 && removedVoteProbeEnd > removedVoteProbeStart);
  const removedVoteProbe = v119Chaos.slice(removedVoteProbeStart, removedVoteProbeEnd);
  assert.match(
    removedVoteProbe,
    /"\$\{V119_VALIDATOR_PROBE_ID\}" "\$\{V119_VALIDATOR_PROBE_ID\}"/,
  );
  assert.doesNotMatch(
    removedVoteProbe,
    /V119_GOVERNANCE_OPERATOR_ID/,
    'CEREBRUM Root must never be reused as a disposable validator target',
  );
  assert.equal(
    (v119Chaos.match(/wait_all_app_version 23 180/g) || []).length,
    3,
    'restart recovery plus both healed partition phases must reassert app-v23',
  );
});

test('the app-v23 chaos gate keeps every Root operation on true node loopback', () => {
  const localRootRequest = shellFunction(v119Chaos, 'fixture_local_root_request');
  assert.match(localRootRequest, /exec -T "abci\$\{index\}"/);
  assert.match(localRootRequest, /--key \/dev\/stdin/);
  assert.match(localRootRequest, /--local/);
  assert.match(localRootRequest, /< "\$\{V119_GOVERNANCE_OPERATOR_KEY\}"/);

  for (const [name, nextName] of [
    ['governance_context', 'governance_propose'],
    ['governance_propose', 'governance_vote'],
    ['governance_vote', 'governance_cancel'],
    ['governance_cancel', 'assert_abci_validator_state'],
  ]) {
    const start = v119Chaos.indexOf(`${name}() {\n`);
    const end = v119Chaos.indexOf(`\n${nextName}() {\n`, start);
    assert.ok(start >= 0 && end > start, `cannot isolate shell function ${name}`);
    const body = v119Chaos.slice(start, end);
    assert.match(
      body,
      /fixture_local_root_request "\$\{index\}"/,
      `${name} must execute Root authority inside the target ABCI loopback namespace`,
    );
    assert.doesNotMatch(
      body,
      /^\s*fixture_request "\$\{index\}"/m,
      `${name} must not send Root authority through the Docker bridge`,
    );
  }

  assert.match(
    v119Chaos,
    /stdin_operator_id=\$\(docker run --rm --pull never -i --network none[\s\S]*?--key \/dev\/stdin identity[\s\S]*?governance fixture stdin key transport changed the Root identity/,
  );
  assert.match(
    v119Chaos,
    /remote_root_probe=\$\(fixture_request 0 GET \/v1\/governance\/context 2>&1\)[\s\S]*?HTTP 403[\s\S]*?Local Root required/,
    'the intentional bridge probe must prove non-loopback Root denial',
  );
});

test('the real-Comet fixture proves governance-domain binding before the long fork ladder', () => {
  assert.match(v119Chaos, /wait_all_governance_domain_bindings 30/);
  assert.match(
    v119Chaos,
    /app-v20 upgrade voter bound to authoritative CometBFT chain-id/,
  );
  const bindingGate = v119Chaos.lastIndexOf('wait_all_governance_domain_bindings 30');
  const forkLadder = v119Chaos.indexOf(
    'for target in 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 22 23; do',
  );
  assert.ok(bindingGate >= 0 && bindingGate < forkLadder);
});

test('the real-Comet firewall proof allows one symmetric endpoint to count the rejection', () => {
  assert.match(
    v119Chaos,
    /wait_partition_firewalls_exercised\(\)[\s\S]*?for service in "\$@"; do[\s\S]*?total=\$\(\(total \+ packets\)\)[\s\S]*?if \[ "\$\{total\}" -gt 0 \]/,
  );
  assert.doesNotMatch(v119Chaos, /wait_partition_firewall_exercised\(\)/);
  assert.equal(
    (v119Chaos.match(/wait_partition_firewalls_exercised 30 cometbft0 cometbft1 cometbft2 cometbft3/g) || []).length,
    2,
  );

  for (const marker of [
    '--- fault 1: isolate lower-power validator1',
    '--- fault 2: post-removal stable-IP 2+2 split',
  ]) {
    const start = v119Chaos.indexOf(marker);
    const counterGate = v119Chaos.indexOf('wait_partition_firewalls_exercised 30', start);
    const heal = v119Chaos.indexOf('remove_partition_firewall', counterGate);
    assert.ok(start >= 0 && counterGate > start && heal > counterGate);
    assert.equal(
      (v119Chaos.slice(counterGate, heal).match(/wait_exact_peer_set/g) || []).length,
      4,
      `${marker} must still prove the exact peer set on every node`,
    );
  }
});

test('the real-Comet fixture proves full mesh recovery before the 2+2 split', () => {
  const helperStart = v119Chaos.indexOf('wait_full_peer_mesh() {');
  const helperEnd = v119Chaos.indexOf('\n}\n\ninstall_partition_firewall()', helperStart);
  const helper = v119Chaos.slice(helperStart, helperEnd);
  const healedAppHash = v119Chaos.indexOf(
    'assert_matched_apphash "post-one-validator partition" 180',
  );
  const healedAppVersion = v119Chaos.indexOf('wait_all_app_version 23 180', healedAppHash);
  const recoveryCall = v119Chaos.indexOf(
    'wait_full_peer_mesh "${FULL_MESH_RECOVERY_TIMEOUT}" 2',
    healedAppVersion,
  );
  const recoveredMesh = v119Chaos.indexOf(
    'proved the full peer mesh recovered before the next partition',
    healedAppVersion,
  );
  const faultTwo = v119Chaos.indexOf(
    '--- fault 2: post-removal stable-IP 2+2 split',
    recoveredMesh,
  );
  const firstFirewallAfterHeal = v119Chaos.indexOf('\ninstall_partition_firewall ', healedAppVersion);
  const exactFirstFaultTwoFirewall = v119Chaos.indexOf(
    '\ninstall_partition_firewall cometbft0 "${COMET_IPS[2]}" "${COMET_IPS[3]}"',
    healedAppVersion,
  );

  assert.ok(
    helperStart >= 0 &&
      helperEnd > helperStart &&
      healedAppHash >= 0 &&
      healedAppVersion > healedAppHash &&
      recoveryCall > healedAppVersion &&
      recoveredMesh > recoveryCall &&
      faultTwo > recoveredMesh &&
      firstFirewallAfterHeal > faultTwo,
  );
  assert.equal(
    firstFirewallAfterHeal,
    exactFirstFaultTwoFirewall,
    'the first firewall after healing must be the exact opening mutation of fault 2',
  );
  const recoveryWindow = v119Chaos.slice(healedAppVersion, recoveredMesh);
  assert.equal(
    (recoveryWindow.match(/wait_full_peer_mesh "\$\{FULL_MESH_RECOVERY_TIMEOUT\}" 2/g) || [])
      .length,
    1,
    'fault 2 must have one bounded two-round full-mesh precondition',
  );
  assert.ok(
    v119Chaos.slice(recoveredMesh, firstFirewallAfterHeal).includes(
      '--- fault 2: post-removal stable-IP 2+2 split',
    ),
    'the full-mesh proof must precede the first actual fault-2 firewall mutation',
  );

  for (const exactLine of [
    'expected0=$(expected_peer_ids "${NODE_IDS[1]}" "${NODE_IDS[2]}" "${NODE_IDS[3]}")',
    'expected1=$(expected_peer_ids "${NODE_IDS[0]}" "${NODE_IDS[2]}" "${NODE_IDS[3]}")',
    'expected2=$(expected_peer_ids "${NODE_IDS[0]}" "${NODE_IDS[1]}" "${NODE_IDS[3]}")',
    'expected3=$(expected_peer_ids "${NODE_IDS[0]}" "${NODE_IDS[1]}" "${NODE_IDS[2]}")',
    'actual0=$(rpc_peer_ids "${RPC_PORTS[0]}" 2>/dev/null || echo ERROR)',
    'actual1=$(rpc_peer_ids "${RPC_PORTS[1]}" 2>/dev/null || echo ERROR)',
    'actual2=$(rpc_peer_ids "${RPC_PORTS[2]}" 2>/dev/null || echo ERROR)',
    'actual3=$(rpc_peer_ids "${RPC_PORTS[3]}" 2>/dev/null || echo ERROR)',
  ]) {
    assert.equal(
      (helper.match(new RegExp(exactLine.replace(/[.*+?^${}()|[\]\\]/g, '\\$&'), 'g')) || [])
        .length,
      1,
      `full-mesh helper must retain exactly one ${exactLine}`,
    );
  }
  const exactSamplingBlock = `while [ "\${SECONDS}" -lt "\${deadline}" ]; do
    actual0=$(rpc_peer_ids "\${RPC_PORTS[0]}" 2>/dev/null || echo ERROR)
    actual1=$(rpc_peer_ids "\${RPC_PORTS[1]}" 2>/dev/null || echo ERROR)
    actual2=$(rpc_peer_ids "\${RPC_PORTS[2]}" 2>/dev/null || echo ERROR)
    actual3=$(rpc_peer_ids "\${RPC_PORTS[3]}" 2>/dev/null || echo ERROR)
    if [ "\${actual0}" = "\${expected0}" ] &&
       [ "\${actual1}" = "\${expected1}" ] &&
       [ "\${actual2}" = "\${expected2}" ] &&
       [ "\${actual3}" = "\${expected3}" ]; then`;
  assert.ok(
    helper.includes(exactSamplingBlock),
    'every fresh RPC snapshot must be sampled inside the bounded loop immediately before comparison',
  );
  assert.match(
    helper,
    /consecutive=\$\(\(consecutive \+ 1\)\)[\s\S]*?\[ "\$\{consecutive\}" -ge "\$\{required_rounds\}" \][\s\S]*?else[\s\S]*?consecutive=0/,
    'one bounded sampling loop must observe every exact peer set in two consecutive rounds',
  );
});

test('one pre-fault snapshot separates an existing gap from a later recovery failure', () => {
  const firstFault = v119Chaos.indexOf('--- fault 1: isolate');
  const baseline = v119Chaos.indexOf('\nrecord_peer_mesh_baseline ||', firstFault);
  assert.ok(firstFault >= 0 && baseline > firstFault &&
    baseline < v119Chaos.indexOf('\ninstall_partition_firewall ', firstFault));
  const helpers = ['expected_peer_ids', 'summarize_peer_mesh_round', 'record_peer_mesh_baseline']
    .map(name => `${name}() {\n${shellFunction(v119Chaos, name)}\n}`);
  const code = [
    'set -euo pipefail', ...helpers,
    'NODE_IDS=(a b c d)', 'RPC_PORTS=(0 1 2 3)', 'exec 3>&1',
    'rpc_peer_ids() { echo "sample $1" >&3; [ "${rows[$1]}" != failed ] || return 1; echo "${rows[$1]}"; }',
    'rows=(b,c,d a,c,d a,b,d a,b,c)', 'record_peer_mesh_baseline',
    'rows=(c,d c,d a,b,d a,b,c)', 'record_peer_mesh_baseline',
    'rows=(failed a,c,d a,b,d a,b,c)', 'record_peer_mesh_baseline',
  ].join('\n');
  const result = spawnSync('bash', ['-c', code], { encoding: 'utf8', timeout: 10000 });
  assert.equal(result.status, 0, result.stderr);
  assert.deepEqual(result.stdout.match(/^sample \d$/gm), Array(3).fill(['sample 0', 'sample 1', 'sample 2', 'sample 3']).flat());
  assert.match(result.stdout, /status=exact .*missing_pairs=none/);
  assert.match(result.stdout, /status=mismatch .*missing_pairs=0<->1/);
  assert.match(result.stdout, /status=rpc_error .*rpc_err=0 .*missing_pairs=none/);
});

test('wait_full_peer_mesh retains bounded per-round evidence and enforces the 90s two-round gate synthetically', () => {
  const syntax = spawnSync('bash', ['-n', 'deploy/scripts/run-v11.9-chaos.sh'], {
    cwd: new URL('..', import.meta.url),
    encoding: 'utf8',
  });
  assert.equal(syntax.status, 0, syntax.stderr);

  const timeoutMatch = v119Chaos.match(/^FULL_MESH_RECOVERY_TIMEOUT=(\d+)$/m);
  assert.ok(timeoutMatch, 'FULL_MESH_RECOVERY_TIMEOUT must be defined');
  assert.equal(timeoutMatch[1], '90', '90s recovery gate must stay unchanged');

  const wrapFn = (name) => `${name}() {\n${shellFunction(v119Chaos, name)}\n}`;
  const expectedFn = wrapFn('expected_peer_ids');
  const summarizeFn = wrapFn('summarize_peer_mesh_round');
  const waitFn = wrapFn('wait_full_peer_mesh');
  const ids = ['0', '1', '2', '3'].map(digit => digit.repeat(40));

  function runSyntheticMesh(rpcCaseBody, callArgs, logs = null) {
    const dir = mkdtempSync(join(tmpdir(), 'sage-mesh-diag-'));
    const rpcCountFile = join(dir, 'rpc-calls.txt');
    try {
      // Never contact a Docker daemon, including on diagnostic errors.
      writeFileSync(join(dir, 'docker'), [
        '#!/bin/sh',
        'echo "$*" >> "$MESH_FIXTURE/log-calls"',
        logs === null ? 'exit 17' : 'cat "$MESH_FIXTURE/logs"',
      ].join('\n'), { mode: 0o755 });
      if (logs !== null) writeFileSync(join(dir, 'logs'), logs);
      const script = [
        '#!/usr/bin/env bash',
        'set -euo pipefail',
        'PERSISTENT_PEER_MAX_DIAL_PERIOD=5s',
        `FULL_MESH_RECOVERY_TIMEOUT=${timeoutMatch[1]}`,
        'RPC_PORTS=(37657 37757 37857 37957)',
        `NODE_IDS=(${ids.join(' ')})`,
        'mesh_trace_since=2026-11-03T13:09:33Z',
        'mesh_gate_open=2026-11-03T13:09:55Z',
        'COMPOSE=(docker compose -p mesh-fixture)',
        // Unsetting Bash's special clock makes SECONDS an ordinary variable.
        // A slow runner must not change the number or timestamps of simulated rounds.
        'unset SECONDS',
        'SECONDS=0',
        'sleep() { SECONDS=$((SECONDS + $1)); }',
        'service_container() { return 1; }',
        'rpc_peer_ids() {',
        '  local port=$1',
        `  echo 1 >> "${rpcCountFile}"`,
        '  local round=$((SECONDS + 1))',
        rpcCaseBody.replace(/node([0-3])/g, (_, index) => ids[index]),
        '}',
        expectedFn,
        summarizeFn,
        waitFn,
        `wait_full_peer_mesh ${callArgs}`,
      ].join('\n');
      const scriptPath = join(dir, 'run.sh');
      writeFileSync(scriptPath, script, 'utf8');
      const result = spawnSync('bash', [scriptPath], {
        cwd: new URL('..', import.meta.url),
        encoding: 'utf8',
        env: { ...process.env, PATH: dir + ':' + process.env.PATH, MESH_FIXTURE: dir },
      });
      const logCalls = readdirSync(dir).includes('log-calls')
        ? readFileSync(join(dir, 'log-calls'), 'utf8') : '';
      const rpcCalls = readFileSync(rpcCountFile, 'utf8').trim().split('\n').filter(Boolean).length;
      return { ...result, rpcCalls, logCalls };
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  }

  // 1. Missing 0<->1 edge across the full unchanged 90s / 2-round gate.
  const event = (node, second, message, fields) =>
    `cometbft${node}-1  | 2026-11-03T13:09:${second}.000Z I[2026-11-03|13:09:${second}.000] ${message}    module=p2p ${fields}`;
  const target = `addr=${ids[1]}@127.0.0.1:26656`;
  const retry = 'Error reconnecting to peer. Trying again';
  const missing01 = runSyntheticMesh(
    `  case "\${port}" in
    37657) echo "node2,node3" ;;
    37757) echo "node2,node3" ;;
    37857) echo "node0,node1,node3" ;;
    37957) echo "node0,node1,node2" ;;
  esac`,
    '"${FULL_MESH_RECOVERY_TIMEOUT}" 2',
    [
      event(1, 35, 'Stopping peer for error', `peer="Peer{MConn{loopback} ${ids[0]} in}"`),
      event(0, 36, 'Reconnecting to peer', target),
      ...[37, 38, 39].map((s, i) => event(0, s, retry, `tries=${i} err="private detail" ${target}`)),
      event(0, 40, 'Failed to reconnect to peer. Beginning exponential backoff', target),
      ...[41, 42, 43].map((s, i) => event(0, s, retry, `tries=${i + 1} ${target}`)),
      event(2, 44, 'Reconnecting to peer', 'addr=unrecognized@127.0.0.1:26656'),
      'cometbft2-1  | 2026-11-03T13:11:18.000Z unrelated consensus log\n'.repeat(4095),
    ].join('\n'),
  );
  assert.equal(missing01.status, 1, 'persistent missing 0<->1 edge must fail the 90s two-round gate');
  assert.equal(missing01.rpcCalls, 90 * 4, 'diagnostics must not introduce any extra RPC traffic');
  assert.equal(missing01.logCalls,
    'compose -p mesh-fixture logs --no-color --timestamps --since=2026-11-03T13:09:33Z --tail=4096 cometbft0 cometbft1 cometbft2 cometbft3\n');
  assert.match(missing01.stderr, /mesh switch trace: edges=2 unmatched=1/);
  assert.match(missing01.stderr, /mesh log node=2 lines=4096 first=2026-11-03T13:09:44.000Z .*at_limit=1/);
  assert.match(missing01.stderr, /mesh log node=3 lines=0 first=none last=none at_limit=0/);
  assert.match(missing01.stderr, /mesh switch 1->0 disconnect=1 .*\/disconnect:in/);
  assert.match(missing01.stderr, /mesh switch 0->1 disconnect=0 start=1 retry=6 backoff=1 gave_up=0 omitted=3/);
  assert.match(missing01.stderr, /13:09:40\.000Z\/backoff .*13:09:43\.000Z\/retry:3/);
  assert.doesNotMatch(missing01.stderr, /127\.0\.0\.1|private detail|unrelated consensus log/);
  assert.match(
    missing01.stderr,
    /ERROR: full peer mesh did not remain exact for 2 consecutive rounds within 90s/,
  );
  assert.match(
    missing01.stderr,
    /ERROR: full peer mesh round summary: total_rounds=90 exact_rounds=0 max_consecutive=0 rpc_error_rounds=0 mismatch_rounds=90 retained=16 omitted=74 limit=16/,
  );
  assert.match(
    missing01.stderr,
    /ERROR: full peer mesh \.\.\. omitted 74 middle rounds \(retained first 4 and last 12 of 90\)/,
  );
  const retainedLines = missing01.stderr
    .split('\n')
    .filter((line) => line.startsWith('ERROR: full peer mesh round='));
  assert.equal(retainedLines.length, 16, 'per-round failure output must stay bounded to 16 lines');
  assert.match(
    retainedLines[0],
    /^ERROR: full peer mesh round=1 elapsed=0s status=mismatch consecutive=0 rpc_err=none mismatch=0,1 missing_pairs=0<->1 extra=none$/,
  );
  assert.match(
    retainedLines[3],
    /^ERROR: full peer mesh round=4 elapsed=3s status=mismatch consecutive=0 rpc_err=none mismatch=0,1 missing_pairs=0<->1 extra=none$/,
  );
  assert.match(
    retainedLines[4],
    /^ERROR: full peer mesh round=79 elapsed=78s status=mismatch consecutive=0 rpc_err=none mismatch=0,1 missing_pairs=0<->1 extra=none$/,
  );
  assert.match(
    retainedLines[15],
    /^ERROR: full peer mesh round=90 elapsed=89s status=mismatch consecutive=0 rpc_err=none mismatch=0,1 missing_pairs=0<->1 extra=none$/,
  );

  // 2. Distinguish RPC errors vs mismatches, one-way edges, extra peers, and non-consecutive exact resets.
  const mixed = runSyntheticMesh(
    `  case "\${round}:\${port}" in
    1:37657) return 1 ;;
    1:37757) echo "node0,node2,node3" ;;
    1:37857) echo "node0,node1,node3" ;;
    1:37957) echo "node0,node1,node2" ;;
    2:37657|6:37657) echo "node1,node2,node3" ;;
    2:37757|6:37757) echo "node0,node2,node3" ;;
    2:37857|6:37857) echo "node0,node1,node3" ;;
    2:37957|6:37957) echo "node0,node1,node2" ;;
    3:37657) echo "node2,node3" ;;
    3:37757) echo "node0,node2,node3" ;;
    3:37857) echo "node0,node1,node3" ;;
    3:37957) echo "node0,node1,node2" ;;
    4:37657) return 1 ;;
    4:37757) echo "node2,node3" ;;
    4:37857) echo "node0,node1,node3" ;;
    4:37957) echo "node0,node1,node2" ;;
    5:37657) echo "node1,node2,node3" ;;
    5:37757) echo "node0,node2,node3" ;;
    5:37857) echo "node0,node1,node3,zzzz" ;;
    5:37957) echo "node0,node1,node2" ;;
  esac`,
    '6 2',
  );
  assert.equal(mixed.status, 1, 'non-consecutive exact rounds must not satisfy the two-round gate');
  assert.equal(mixed.rpcCalls, 6 * 4);
  assert.match(mixed.stderr, /mesh switch trace unavailable: CalledProcessError/);
  assert.match(
    mixed.stderr,
    /ERROR: full peer mesh round summary: total_rounds=6 exact_rounds=2 max_consecutive=1 rpc_error_rounds=2 mismatch_rounds=3 retained=6 omitted=0 limit=16/,
  );
  assert.doesNotMatch(mixed.stderr, /middle rounds/);
  for (const expectedLine of [
    'ERROR: full peer mesh round=1 elapsed=0s status=rpc_error consecutive=0 rpc_err=0 mismatch=none missing_pairs=none extra=none',
    'ERROR: full peer mesh round=2 elapsed=1s status=exact consecutive=1 rpc_err=none mismatch=none missing_pairs=none extra=none',
    'ERROR: full peer mesh round=3 elapsed=2s status=mismatch consecutive=0 rpc_err=none mismatch=0 missing_pairs=0->1 extra=none',
    'ERROR: full peer mesh round=4 elapsed=3s status=rpc_error+mismatch consecutive=0 rpc_err=0 mismatch=1 missing_pairs=1->0 extra=none',
    'ERROR: full peer mesh round=5 elapsed=4s status=mismatch consecutive=0 rpc_err=none mismatch=2 missing_pairs=none extra=2',
    'ERROR: full peer mesh round=6 elapsed=5s status=exact consecutive=1 rpc_err=none mismatch=none missing_pairs=none extra=none',
  ]) {
    assert.ok(mixed.stderr.includes(expectedLine), `missing expected round line: ${expectedLine}\n${mixed.stderr}`);
  }

  // 3. Recovery succeeds only after two consecutive exact rounds following a missing 0<->1 edge.
  const recovered = runSyntheticMesh(
    `  if [ "\${round}" -eq 1 ] || [ "\${round}" -eq 3 ]; then
    case "\${port}" in
      37657|37757) echo "node2,node3" ;;
      37857) echo "node0,node1,node3" ;;
      37957) echo "node0,node1,node2" ;;
    esac
  else
    case "\${port}" in
      37657) echo "node1,node2,node3" ;;
      37757) echo "node0,node2,node3" ;;
      37857) echo "node0,node1,node3" ;;
      37957) echo "node0,node1,node2" ;;
    esac
  fi`,
    '"${FULL_MESH_RECOVERY_TIMEOUT}" 2',
  );
  assert.equal(recovered.status, 0, recovered.stderr);
  assert.equal(recovered.rpcCalls, 5 * 4, 'must stop immediately on the second consecutive exact round');
  assert.match(
    recovered.stdout,
    /all four RPCs reported the exact full peer mesh for 2 consecutive rounds/,
  );
  assert.equal(recovered.stderr, '');
  assert.equal(recovered.logCalls, '', 'a passing gate must not collect diagnostic logs');
});

test('App-v26 fixtures bound persistent-peer retries below their recovery assertions', () => {
  const chaosConfig = v119Chaos.slice(
    v119Chaos.indexOf('python3 - "${APP_V20_MEMPOOL_MAX_TX_BYTES}"'),
    v119Chaos.indexOf("echo \"validated external Comet profile", v119Chaos.indexOf('python3 - "${APP_V20_MEMPOOL_MAX_TX_BYTES}"')),
  );
  const mutualPeers = shellFunction(v119StateSync, 'wait_mutual_authorized_peers');

  for (const script of [v119Chaos, v119StateSync]) {
    assert.match(script, /^PERSISTENT_PEER_MAX_DIAL_SECONDS=5$/m);
    assert.match(script, /^PERSISTENT_PEER_MAX_DIAL_PERIOD="\$\{PERSISTENT_PEER_MAX_DIAL_SECONDS\}s"$/m);
  }
  assert.match(v119Chaos, /^FULL_MESH_RECOVERY_TIMEOUT=90$/m);
  assert.match(v119Chaos, /FULL_MESH_RECOVERY_TIMEOUT.*PERSISTENT_PEER_MAX_DIAL_SECONDS \* 6/s);
  assert.match(chaosConfig, /persistent_peers_max_dial_period/);
  assert.match(chaosConfig, /path\.write_text\(text\)/);
  assert.match(
    v119StateSync,
    /-e "SAGE_V119_PERSISTENT_PEER_MAX_DIAL_PERIOD=\$\{PERSISTENT_PEER_MAX_DIAL_PERIOD\}"/,
  );
  assert.match(v119RetryCeiling, /time\.ParseDuration\(raw\)/);
  assert.match(v119RetryCeiling, /period <= 0/);
  assert.match(v119RetryCeiling, /cfg\.PersistentPeersMaxDialPeriod = period/);
  assert.match(
    vendoredNode,
    /cometCfg\.P2P\.PersistentPeers = joinPeers\(cfg\.Quorum\.Peers\)[\s\S]*?fixtureErr := applyV119FixturePersistentPeerDialCeiling\(cometCfg\.P2P\); fixtureErr != nil[\s\S]*?return fmt\.Errorf\("configure fixture persistent-peer retry ceiling: %w", fixtureErr\)/,
  );
  assert.match(mutualPeers, /provider_peers=.*rpc_peer_ids "\$\{PROVIDER\}"/);
  assert.match(mutualPeers, /receiver_peers=.*rpc_peer_ids "\$\{RECEIVER\}"/);
  const exactReciprocalPeerSet = `if [ "\${provider_peers}" = "\${receiver_id}" ] &&
       [ "\${receiver_peers}" = "\${provider_id}" ]; then`;
  assert.ok(
    mutualPeers.includes(exactReciprocalPeerSet),
    'authorized provider and receiver must both report exactly the reciprocal peer ID',
  );
  assert.doesNotMatch(mutualPeers, /\]\s*\|\|\s*\[/);
  assert.match(mutualPeers, /persistent-peer max dial=\$\{PERSISTENT_PEER_MAX_DIAL_PERIOD\}/);
});

test('the authorized receiver restart preserves the pre-publication readiness sentinel', () => {
  const placeholderSwap = v119StateSync.indexOf(
    'docker network disconnect "${P2P_NETWORK}" "${RECEIVER}"',
  );
  const receiverReconnect = v119StateSync.indexOf(
    'docker network connect --alias receiver-p2p "${P2P_NETWORK}" "${RECEIVER}"',
    placeholderSwap + 1,
  );
  const sealWait = v119StateSync.indexOf('wait_pre_publish_marker', receiverReconnect);
  const swap = v119StateSync.slice(placeholderSwap, sealWait);
  const probe = shellFunction(v119StateSync, 'start_readiness_probe');

  assert.ok(
    placeholderSwap >= 0 && receiverReconnect > placeholderSwap && sealWait > receiverReconnect,
  );
  assert.match(swap, /stop_readiness_probe[\s\S]*?stop_sage "\$\{RECEIVER\}"/);
  assert.match(swap, /docker start "\$\{RECEIVER\}"[\s\S]*?start_readiness_probe[\s\S]*?wait_rpc "\$\{RECEIVER\}"/);
  assert.match(swap, /wait_mutual_authorized_peers\s*$/m);
  assert.doesNotMatch(probe, /rm -f/);
  assert.equal((v119StateSync.match(/rm -f "\$\{READINESS_VIOLATION\}"/g) || []).length, 1);
});

test('all private artifacts converge at one publication gate', () => {
  assert.match(job('goreleaser-prepare'), /release --clean --skip=publish/);
  assert.doesNotMatch(job('docker-image'), /push:\s+true/);
  assert.match(job('docker-image'), /timeout-minutes: 45/);
  assert.match(job('docker-image'), /tar -xOf "\$\{ARCHIVE\}" index\.json/);
  assert.match(job('docker-image'), /blobs\/sha256\/\$\{INDEX_DIGEST#sha256:\}/);
  assert.doesNotMatch(job('docker-image'), /apt-get|skopeo/);

  assertNeeds('publication-gate', [
    'release-metadata',
    'goreleaser-prepare',
    'linux-desktop',
    'macos-dmg',
    'windows-exe',
    'docker-image',
    'python-package',
    'mcp-package',
    'native-shell-production-promotion',
    'native-shell-production-release',
  ]);
  assert.match(job('publication-gate'), /sha256sum -c checksums\.txt/);
  // The gate used to require a PyPI token; publishing is Trusted Publishing
  // (OIDC) now, so the token must be gone from both the gate and the publish
  // step, and the step must carry the OIDC + environment binding that PyPI
  // authenticates. A password in the publish step silently disables
  // attestations, so this asserts the exact inverse of the old contract.
  assert.doesNotMatch(job('publication-gate'), /PYPI_API_TOKEN/);
  assert.doesNotMatch(job('publish-pypi'), /password:/);
  assert.match(job('publish-pypi'), /id-token: write/);
  assert.match(job('publish-pypi'), /environment: pypi/);
  assert.match(job('publication-gate'), /PyPI is immutable/);
  assert.match(job('publication-gate'), /remote != local/);
});

test('every published Windows executable has a verified SHA-256 sidecar', () => {
  const windows = job('windows-exe');
  const checksumLoopMatch = windows.match(/for file in ([\s\S]*?); do\n([\s\S]*?)\n\s+done/);
  assert.ok(checksumLoopMatch, 'missing Windows executable checksum loop');
  const checksumInputs = checksumLoopMatch[1];
  const checksumBody = checksumLoopMatch[2];
  for (const executable of [
    'SAGE-${RELEASE_TAG}-Windows-Setup.exe',
    'SAGE-Windows-Setup.exe',
    'sage-cli.exe',
    'sage-gui.exe',
    'sage-launcher.exe',
  ]) {
    assert.match(
      checksumInputs,
      new RegExp(`"${executable.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}"`),
      `Windows staging must generate a checksum for ${executable}`,
    );
  }
  assert.equal(
    [...checksumInputs.matchAll(/"([^"\n]+\.exe)"/g)].length,
    5,
    'Windows checksum loop must contain exactly the five published executables',
  );
  assert.match(checksumBody, /sha256sum "\$\{file\}" > "\$\{file\}\.sha256"/);
  assert.match(checksumBody, /sha256sum -c "\$\{file\}\.sha256"/);

  const publication = job('publication-gate');
  assert.match(
    publication,
    /find staged\/release-assets-windows -maxdepth 1 -type f -name '\*\.exe' -print \| sort/,
  );
  assert.match(publication, /checksum="\$\{executable\}\.sha256"/);
  assert.match(publication, /^\s+test -f "\$\{checksum\}"$/m);
  assert.match(publication, /^\s+test ! -L "\$\{checksum\}"$/m);
  assert.match(publication, /^\s+test -s "\$\{checksum\}"$/m);
  assert.doesNotMatch(publication, /test -f "\$\{checksum\}"\s*&&/);
  assert.match(publication, /read -r published_hash published_name checksum_extra < "\$\{checksum\}"/);
  assert.match(publication, /test -z "\$\{checksum_extra:-\}"/);
  assert.match(publication, /test "\$\{published_name\}" = "\$\(basename "\$\{executable\}"\)"/);
  assert.match(publication, /test "\$\{published_hash\}" = "\$\(sha256sum "\$\{executable\}" \| awk '\{print \$1\}'\)"/);
});

test('public mutations are serial, resumable, and downstream of the gate', () => {
  assertNeeds('stage-github-release', ['publication-gate', 'release-metadata']);
  assert.match(job('stage-github-release'), /gh release create/);
  assert.match(job('stage-github-release'), /--draft/);
  assert.match(job('stage-github-release'), /GH_REPO:.*github\.repository/);
  assert.match(
    job('verify-staged-macos-release'),
    /repos\/\$\{GH_REPO\}\/releases\/\$\{release_id\}"/,
  );
  assert.match(
    job('verify-staged-macos-release'),
    /repos\/\$\{GH_REPO\}\/releases\/assets\/\$\{asset_id\}/,
  );
  assert.doesNotMatch(job('verify-staged-macos-release'), /gh release download/);

  assert.doesNotMatch(workflow, /^  manual-publication-approval:$/m);
  assert.doesNotMatch(workflow, /release-two-mac-acceptance/);
  assertNeeds('publish-docker-version', ['verify-staged-macos-release', 'release-metadata']);
  assertNeeds('publish-mcp', ['publish-docker-version', 'release-metadata']);
  assertNeeds('publish-pypi', ['publish-mcp', 'release-metadata']);
  assertNeeds('publish-docker-latest', ['publish-pypi', 'release-metadata']);
  assertNeeds('publish-github-release', ['publish-docker-latest', 'release-metadata']);

  assert.match(job('publish-docker-version'), /skopeo copy --all/);
  assert.match(job('publish-docker-version'), /skopeo list-tags/);
  assert.match(job('publish-docker-version'), /grep -rl 'packages\.microsoft\.com'/);
  assert.match(job('publish-docker-version'), /timeout --foreground 180/);
  assert.match(job('publish-docker-version'), /already exists with a different manifest digest/);
  assert.match(job('publish-mcp'), /mcp-publisher publish/);
  assert.match(job('publish-mcp'), /mcp-existing-server\.json/);
  assert.match(job('publish-mcp'), /mcp-published-server\.json/);
  assert.match(job('publish-pypi'), /pypa\/gh-action-pypi-publish@/);
  assert.match(job('publish-pypi'), /Verify exact public PyPI digests/);
  assert.match(job('publish-docker-latest'), /skopeo copy --all --preserve-digests/);
  assert.match(job('publish-docker-latest'), /grep -rl 'packages\.microsoft\.com'/);
  assert.match(job('publish-docker-latest'), /timeout --foreground 180/);
  assert.match(job('publish-github-release'), /gh release edit/);
  assert.match(job('publish-github-release'), /--draft=false/);
  assert.match(job('publish-github-release'), /GH_REPO:.*github\.repository/);

  assert.doesNotMatch(workflow, /git push/);
});

test('write permissions exist only at the private verification and publication boundary', () => {
  assert.match(workflow, /^permissions:\n  contents: read$/m);
  assert.doesNotMatch(job('goreleaser-prepare'), /contents: write|packages: write|id-token: write/);
  assert.doesNotMatch(job('docker-image'), /contents: write|packages: write|id-token: write/);
  assert.match(job('stage-github-release'), /contents: write/);
  assert.match(job('verify-staged-macos-release'), /contents: write/);
  assert.match(job('publish-docker-version'), /packages: write/);
  assert.match(job('publish-mcp'), /id-token: write/);
  assert.match(job('publish-docker-latest'), /packages: write/);
  assert.match(job('publish-github-release'), /contents: write/);
});

test('release workflow hardens signing keychain cleanup, Python pins, and tag-commit verification', () => {
  const macDmg = job('macos-dmg');
  assert.doesNotMatch(macDmg, /\/tmp\/cert\.p12/);
  assert.match(macDmg, /umask 077/);
  assert.match(macDmg, /Remove temporary signing keychain[\s\S]*if: always\(\)[\s\S]*security delete-keychain build\.keychain/);

  const pythonPkg = job('python-package');
  assert.match(pythonPkg, /"build==1\.2\.2\.post1" "twine==6\.1\.0"/);
  assert.match(pythonPkg, /"packaging==24\.2"/);

  const publishGh = job('publish-github-release');
  assert.match(publishGh, /TAG_COMMIT: \$\{\{ needs\.release-metadata\.outputs\.tag_commit \}\}/);
  assert.match(publishGh, /commits\/refs\/tags\/\$\{RELEASE_TAG\}/);
  assert.match(publishGh, /gh release view "\$\{RELEASE_TAG\}" --json tagName,isDraft,isPrerelease/);

  assert.doesNotMatch(daemonStager, /\/tmp\/sage-native-shell-gocache\b/);
  assert.match(daemonStager, /mktemp -d "\$\{TMPDIR:-\/tmp\}\/sage-native-shell-gocache\.XXXXXX"/);
  assert.match(macosBuild, /verify_hardened_runtime_and_entitlements/);
});
