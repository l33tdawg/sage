package offlinepack

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/l33tdawg/sage/internal/ollamad"
	"github.com/l33tdawg/sage/internal/rerankd"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func writePinnedPack(t *testing.T, packDir string) {
	t.Helper()
	sources, err := SourcesFromDirectory(packDir)
	if err != nil {
		t.Skip(err)
	}
	require.NoError(t, os.MkdirAll(packDir, 0o755))
	for _, path := range []string{
		sources.OllamaRuntime,
		sources.EmbeddingModel,
		sources.RerankerRuntime,
		sources.RerankerModel,
	} {
		require.NoError(t, os.WriteFile(path, []byte("fixture "+filepath.Base(path)), 0o600))
	}
}

func useSmallInstalledSizes(t *testing.T) {
	t.Helper()
	embedding, reranker := installedEmbeddingBytes, installedRerankerBytes
	installedEmbeddingBytes, installedRerankerBytes = 8, 16
	t.Cleanup(func() {
		installedEmbeddingBytes, installedRerankerBytes = embedding, reranker
	})
}

func writeInstalledArtifacts(t *testing.T, home string) {
	t.Helper()
	for _, path := range []string{
		filepath.Join(home, "ollama", "ollama"),
		filepath.Join(home, "ollama-models", "blobs", "sha256-970aa74c0a90ef7482477cf803618e776e173c007bf957f635f1015bfcfef0e6"),
		filepath.Join(home, "ollama-models", "manifests", "registry.ollama.ai", "library", "nomic-embed-text", "latest"),
		filepath.Join(home, "llama.cpp", "llama-server"),
	} {
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
		require.NoError(t, os.WriteFile(path, []byte("installed"), 0o600))
	}
	if runtime.GOOS == "darwin" && runtime.GOARCH == "arm64" {
		for path, size := range map[string]int64{
			filepath.Join(home, "ollama", "ollama"):          ollamad.DarwinARM64ExecutableBytes,
			filepath.Join(home, "llama.cpp", "llama-server"): rerankd.DarwinARM64ExecutableBytes,
		} {
			require.NoError(t, os.Truncate(path, size))
			require.NoError(t, os.Chmod(path, 0o755))
		}
	}
	require.NoError(t, os.Truncate(
		filepath.Join(home, "ollama-models", "blobs", "sha256-970aa74c0a90ef7482477cf803618e776e173c007bf957f635f1015bfcfef0e6"),
		installedEmbeddingBytes,
	))
	modelPath := filepath.Join(home, "models", "bge-reranker-v2-m3-Q8_0.gguf")
	require.NoError(t, os.MkdirAll(filepath.Dir(modelPath), 0o755))
	model, err := os.Create(modelPath)
	require.NoError(t, err)
	require.NoError(t, model.Truncate(installedRerankerBytes))
	require.NoError(t, model.Close())
}

func TestProvisionIfPresentRunsOnceThenTracksPackAndDaemonChanges(t *testing.T) {
	useSmallInstalledSizes(t)
	root := t.TempDir()
	home := filepath.Join(root, "home")
	pack := filepath.Join(home, packFolderName)
	writePinnedPack(t, pack)
	writeInstalledArtifacts(t, home)
	daemon := filepath.Join(root, "sage-gui")
	require.NoError(t, os.WriteFile(daemon, []byte("daemon one"), 0o755))

	var calls []string
	ollama := &fakeOllama{calls: &calls}
	reranker := &fakeReranker{calls: &calls}
	changed, err := ProvisionIfPresent(context.Background(), home, daemon, ollama, reranker, nil)
	require.NoError(t, err)
	assert.True(t, changed)
	assert.Len(t, calls, 4)
	fingerprint, err := PackFingerprint(pack, daemon)
	require.NoError(t, err)
	marker, err := os.ReadFile(filepath.Join(home, packMarker))
	require.NoError(t, err)
	assert.Equal(t, fingerprint, string(marker))

	changed, err = ProvisionIfPresent(context.Background(), home, daemon, ollama, reranker, nil)
	require.NoError(t, err)
	assert.False(t, changed)
	assert.Len(t, calls, 4)

	sources, err := SourcesFromDirectory(pack)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(sources.EmbeddingModel, []byte("changed pack bytes"), 0o600))
	changed, err = ProvisionIfPresent(context.Background(), home, daemon, ollama, reranker, nil)
	require.NoError(t, err)
	assert.True(t, changed)
	assert.Len(t, calls, 8)

	require.NoError(t, os.WriteFile(daemon, []byte("daemon two updated"), 0o755))
	changed, err = ProvisionIfPresent(context.Background(), home, daemon, ollama, reranker, nil)
	require.NoError(t, err)
	assert.True(t, changed)
	assert.Len(t, calls, 12)
}

func TestProvisionIfPresentUsesSelectedPointerDirectory(t *testing.T) {
	useSmallInstalledSizes(t)
	root := t.TempDir()
	home := filepath.Join(root, "home")
	selected := filepath.Join(root, "selected pack")
	writePinnedPack(t, selected)
	writeInstalledArtifacts(t, home)
	require.NoError(t, os.MkdirAll(home, 0o700))
	canonical, err := filepath.EvalSymlinks(selected)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(home, packPointer), []byte(canonical+"\n"), 0o600))
	daemon := filepath.Join(root, "sage-gui")
	require.NoError(t, os.WriteFile(daemon, []byte("daemon"), 0o755))

	resolved, ok, err := ResolveDirectory(home)
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, canonical, resolved)
	assert.NoDirExists(t, filepath.Join(home, packFolderName))

	var calls []string
	changed, err := ProvisionIfPresent(
		context.Background(),
		home,
		daemon,
		&fakeOllama{calls: &calls},
		&fakeReranker{calls: &calls},
		nil,
	)
	require.NoError(t, err)
	assert.True(t, changed)
	assert.Len(t, calls, 4)
}

func TestNeedsProvisioningRepairsMissingOrTruncatedInstalledArtifacts(t *testing.T) {
	useSmallInstalledSizes(t)
	root := t.TempDir()
	home := filepath.Join(root, "home")
	pack := filepath.Join(home, packFolderName)
	writePinnedPack(t, pack)
	writeInstalledArtifacts(t, home)
	daemon := filepath.Join(root, "sage-gui")
	require.NoError(t, os.WriteFile(daemon, []byte("daemon"), 0o755))

	var calls []string
	ollama := &fakeOllama{calls: &calls}
	reranker := &fakeReranker{calls: &calls}
	changed, err := ProvisionIfPresent(context.Background(), home, daemon, ollama, reranker, nil)
	require.NoError(t, err)
	require.True(t, changed)
	needed, _, err := NeedsProvisioning(home, daemon)
	require.NoError(t, err)
	assert.False(t, needed)
	assert.True(t, installedArtifactsIntact(home))

	modelPath := filepath.Join(home, "models", "bge-reranker-v2-m3-Q8_0.gguf")
	require.NoError(t, os.Truncate(modelPath, installedRerankerBytes-1))
	needed, _, err = NeedsProvisioning(home, daemon)
	require.NoError(t, err)
	assert.True(t, needed)
	assert.False(t, installedArtifactsIntact(home))

	changed, err = ProvisionIfPresent(context.Background(), home, daemon, ollama, reranker, nil)
	require.NoError(t, err)
	assert.True(t, changed)
	assert.Len(t, calls, 8)

	writeInstalledArtifacts(t, home) // The fake installer doesn't restore the model.
	blobPath := filepath.Join(home, "ollama-models", "blobs", "sha256-970aa74c0a90ef7482477cf803618e776e173c007bf957f635f1015bfcfef0e6")
	require.NoError(t, os.Remove(blobPath))
	needed, _, err = NeedsProvisioning(home, daemon)
	require.NoError(t, err)
	assert.True(t, needed)
	assert.False(t, installedArtifactsIntact(home))
}

func TestNeedsProvisioningDetectsSingleDamagedMacRuntime(t *testing.T) {
	if runtime.GOOS != "darwin" || runtime.GOARCH != "arm64" {
		t.Skip("Apple Silicon offline runtime pins")
	}
	useSmallInstalledSizes(t)
	home := t.TempDir()
	pack := filepath.Join(home, packFolderName)
	writePinnedPack(t, pack)
	daemon := filepath.Join(home, "sage-gui")
	require.NoError(t, os.WriteFile(daemon, []byte("daemon"), 0o755))
	fingerprint, err := PackFingerprint(pack, daemon)
	require.NoError(t, err)
	require.NoError(t, MarkProvisioned(home, fingerprint))

	for _, runtimePath := range []string{"ollama/ollama", "llama.cpp/llama-server"} {
		for _, fault := range []string{"truncated", "not executable"} {
			t.Run(runtimePath+"/"+fault, func(t *testing.T) {
				writeInstalledArtifacts(t, home)
				needed, _, err := NeedsProvisioning(home, daemon)
				require.NoError(t, err)
				require.False(t, needed)

				path := filepath.Join(home, runtimePath)
				if fault == "truncated" {
					require.NoError(t, os.Truncate(path, 1))
				} else {
					require.NoError(t, os.Chmod(path, 0o644))
				}
				needed, _, err = NeedsProvisioning(home, daemon)
				require.NoError(t, err)
				require.True(t, needed)
			})
		}
	}

	t.Run("Ollama selects the first existing binary", func(t *testing.T) {
		writeInstalledArtifacts(t, home)
		primary := filepath.Join(home, "ollama", "ollama")
		alternate := filepath.Join(home, "ollama", "bin", "ollama")
		require.NoError(t, os.MkdirAll(filepath.Dir(alternate), 0o755))
		require.NoError(t, os.Rename(primary, alternate))
		needed, _, err := NeedsProvisioning(home, daemon)
		require.NoError(t, err)
		require.False(t, needed, "a valid bin/ollama alone is supported")

		require.NoError(t, os.WriteFile(primary, []byte{1}, 0o755))
		needed, _, err = NeedsProvisioning(home, daemon)
		require.NoError(t, err)
		require.True(t, needed, "bin/ollama must not mask a truncated primary")
	})
}

func TestResolveDirectoryRejectsUnavailableSelectedFolder(t *testing.T) {
	home := t.TempDir()
	missing := filepath.Join(t.TempDir(), "missing-pack")
	require.NoError(t, os.WriteFile(filepath.Join(home, packPointer), []byte(missing+"\n"), 0o600))
	_, ok, err := ResolveDirectory(home)
	require.ErrorContains(t, err, "folder is unavailable")
	assert.False(t, ok)
}

func TestPackFingerprintShapeMatchesNativeShell(t *testing.T) {
	root := t.TempDir()
	pack := filepath.Join(root, "pack")
	require.NoError(t, os.MkdirAll(pack, 0o755))
	model := filepath.Join(pack, "a.bin")
	require.NoError(t, os.WriteFile(model, []byte("abc"), 0o600))
	packTime := time.Unix(1_700_000_000, 123_000_000)
	require.NoError(t, os.Chtimes(model, packTime, packTime))
	daemon := filepath.Join(root, "sage-gui")
	require.NoError(t, os.WriteFile(daemon, []byte("daemon"), 0o755))
	daemonTime := time.Unix(1_700_000_001, 456_000_000)
	require.NoError(t, os.Chtimes(daemon, daemonTime, daemonTime))

	canonicalPack, err := filepath.EvalSymlinks(pack)
	require.NoError(t, err)
	canonicalDaemon, err := filepath.EvalSymlinks(daemon)
	require.NoError(t, err)
	fingerprint, err := PackFingerprint(pack, daemon)
	require.NoError(t, err)
	expected := "pack\t" + canonicalPack + "\n" +
		"a.bin\t3\t1700000000.123000000\n" +
		"daemon\t" + canonicalDaemon + "\t6\t1700000001.456000000\n"
	assert.Equal(t, expected, fingerprint)
}
