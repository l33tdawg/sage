package rerankd

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// withFakeAsset points the download seams at srv serving `payload` and
// restores production values afterwards.
func withFakeAsset(t *testing.T, payload []byte, sha string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(payload)
	}))
	prevURL, prevSHA, prevSize := modelSrcURL, modelWantSHA, modelWantSize
	modelSrcURL, modelWantSHA, modelWantSize = srv.URL, sha, int64(len(payload))
	t.Cleanup(func() {
		modelSrcURL, modelWantSHA, modelWantSize = prevURL, prevSHA, prevSize
		srv.Close()
	})
	return srv
}

func TestDownload_VerifiesAndInstalls(t *testing.T) {
	payload := []byte("not really a gguf but exactly these bytes")
	sum := sha256.Sum256(payload)
	withFakeAsset(t, payload, hex.EncodeToString(sum[:]))

	m := New(t.TempDir())
	require.False(t, m.ModelReady())

	var lastDone, lastTotal int64
	err := m.Download(context.Background(), func(done, total int64) { lastDone, lastTotal = done, total })
	require.NoError(t, err)
	assert.True(t, m.ModelReady())
	assert.Equal(t, int64(len(payload)), lastDone)
	assert.Equal(t, int64(len(payload)), lastTotal)

	// Idempotent: a second call is a no-op success.
	require.NoError(t, m.Download(context.Background(), nil))

	// The temp .part file must be gone.
	_, err = os.Stat(m.ModelPath() + ".part")
	assert.True(t, os.IsNotExist(err))
}

func TestDownload_RejectsChecksumMismatch(t *testing.T) {
	payload := []byte("tampered payload bytes")
	withFakeAsset(t, payload, "0000000000000000000000000000000000000000000000000000000000000000")

	m := New(t.TempDir())
	err := m.Download(context.Background(), nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "checksum mismatch")
	assert.False(t, m.ModelReady())
	// Nothing half-installed.
	_, statErr := os.Stat(m.ModelPath())
	assert.True(t, os.IsNotExist(statErr))
}

func TestDownload_RejectsTruncatedBody(t *testing.T) {
	payload := []byte("full payload the server will truncate")
	sum := sha256.Sum256(payload)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(payload[:10]) // short write
	}))
	defer srv.Close()
	prevURL, prevSHA, prevSize := modelSrcURL, modelWantSHA, modelWantSize
	modelSrcURL, modelWantSHA, modelWantSize = srv.URL, hex.EncodeToString(sum[:]), int64(len(payload))
	t.Cleanup(func() { modelSrcURL, modelWantSHA, modelWantSize = prevURL, prevSHA, prevSize })

	m := New(t.TempDir())
	err := m.Download(context.Background(), nil)
	require.Error(t, err)
	assert.False(t, m.ModelReady())
}

func TestModelPathUnderDataDir(t *testing.T) {
	dir := t.TempDir()
	m := New(dir)
	assert.Equal(t, filepath.Join(dir, "models", modelFileName), m.ModelPath())
	assert.Contains(t, m.URL(), "127.0.0.1")
}

func TestNewAtPortUsesExplicitLoopbackPort(t *testing.T) {
	manager, err := NewAtPort(t.TempDir(), 18082)
	require.NoError(t, err)
	assert.Equal(t, "http://127.0.0.1:18082", manager.URL())

	_, err = NewAtPort(t.TempDir(), 65536)
	require.ErrorContains(t, err, "port must be between 1 and 65535")
}

func TestImportModel_VerifiesAndInstallsFromLocalFile(t *testing.T) {
	payload := []byte("local reranker gguf bytes")
	sum := sha256.Sum256(payload)
	withFakeAsset(t, payload, hex.EncodeToString(sum[:]))
	source := filepath.Join(t.TempDir(), ModelFilename())
	require.NoError(t, os.WriteFile(source, payload, 0o600))

	m := New(t.TempDir())
	var lastDone, lastTotal int64
	require.NoError(t, m.ImportModel(context.Background(), source, func(done, total int64) {
		lastDone, lastTotal = done, total
	}))
	assert.True(t, m.ModelReady())
	assert.Equal(t, int64(len(payload)), lastDone)
	assert.Equal(t, int64(len(payload)), lastTotal)
	installed, err := os.ReadFile(m.ModelPath())
	require.NoError(t, err)
	assert.Equal(t, payload, installed)
	require.NoError(t, m.ImportModel(context.Background(), source, nil))
}

func TestImportModel_RejectsMismatchWithoutReplacingVerifiedModel(t *testing.T) {
	good := []byte("good local reranker gguf")
	bad := []byte("bad! local reranker gguf")
	require.Len(t, bad, len(good))
	sum := sha256.Sum256(good)
	withFakeAsset(t, good, hex.EncodeToString(sum[:]))

	m := New(t.TempDir())
	goodSource := filepath.Join(t.TempDir(), "good.gguf")
	require.NoError(t, os.WriteFile(goodSource, good, 0o600))
	require.NoError(t, m.ImportModel(context.Background(), goodSource, nil))

	badSource := filepath.Join(t.TempDir(), "bad.gguf")
	require.NoError(t, os.WriteFile(badSource, bad, 0o600))
	err := m.ImportModel(context.Background(), badSource, nil)
	require.ErrorContains(t, err, "checksum mismatch")
	installed, readErr := os.ReadFile(m.ModelPath())
	require.NoError(t, readErr)
	assert.Equal(t, good, installed)
	assert.True(t, m.ModelReady())

	shortSource := filepath.Join(t.TempDir(), "short.gguf")
	require.NoError(t, os.WriteFile(shortSource, good[:10], 0o600))
	err = m.ImportModel(context.Background(), shortSource, nil)
	require.ErrorContains(t, err, "size mismatch")
}
