import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';

const read = (path) => readFileSync(new URL(`../${path}`, import.meta.url), 'utf8');
const pins = JSON.parse(read('scripts/macos-offline-pack-pins.json'));

function requireMatch(source, pattern, label) {
  const match = source.match(pattern);
  assert.ok(match, `${label}: expected pin pattern was not found`);
  return match;
}

function goRuntimeAsset(source, goArch, label) {
  const match = requireMatch(
    source,
    new RegExp(
      `"darwin/${goArch}"\\s*:\\s*\\{\\s*"([^"]+)"\\s*,\\s*"([0-9a-f]{64})"\\s*,\\s*([0-9]+)\\s*,\\s*"([^"]+)"\\s*\\}`,
    ),
    label,
  );
  assert.equal(match[4], 'tar.gz', `${label}: macOS runtime must be a tar.gz asset`);
  return { name: match[1], size_bytes: Number(match[3]), sha256: match[2] };
}

test('shared macOS offline-pack pins match authoritative Go provisioning constants', () => {
  assert.equal(pins.schema, 'dev.sage.native-shell.macos-offline-pack-pins/v1');
  assert.deepEqual(Object.keys(pins.architectures).sort(), ['arm64', 'x86_64']);

  const ollamaInstall = read('internal/ollamad/install.go');
  const ollamaOffline = read('internal/ollamad/offline.go');
  const rerankInstall = read('internal/rerankd/install.go');
  const reranker = read('internal/rerankd/rerankd.go');

  const embeddingName = requireMatch(
    ollamaOffline,
    /defaultModelGGUFFilename\s*=\s*"([^"]+)"/,
    'embedding filename',
  )[1];
  const embeddingSize = Number(
    requireMatch(
      ollamaOffline,
      /DefaultModelGGUFSizeBytes\s+int64\s*=\s*([0-9]+)/,
      'embedding size',
    )[1],
  );
  const embeddingSHA = requireMatch(
    ollamaOffline,
    /DefaultModelGGUFSHA256\s*=\s*"([0-9a-f]{64})"/,
    'embedding SHA-256',
  )[1];

  const rerankerName = requireMatch(
    reranker,
    /modelFileName\s*=\s*"([^"]+)"/,
    'reranker filename',
  )[1];
  const rerankerSize = Number(
    requireMatch(reranker, /ModelSizeBytes\s*=\s*([0-9]+)/, 'reranker size')[1],
  );
  const rerankerSHA = requireMatch(
    reranker,
    /modelSHA256\s*=\s*"([0-9a-f]{64})"/,
    'reranker SHA-256',
  )[1];

  for (const [arch, goArch] of [
    ['arm64', 'arm64'],
    ['x86_64', 'amd64'],
  ]) {
    assert.deepEqual(pins.architectures[arch], [
      goRuntimeAsset(ollamaInstall, goArch, `${arch} Ollama runtime`),
      goRuntimeAsset(rerankInstall, goArch, `${arch} llama.cpp runtime`),
      { name: embeddingName, size_bytes: embeddingSize, sha256: embeddingSHA },
      { name: rerankerName, size_bytes: rerankerSize, sha256: rerankerSHA },
    ]);
  }
});
