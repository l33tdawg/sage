package rerankd

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// makeTarGz builds a release-shaped tar.gz: files nested under a top dir,
// plus hostile entries (path traversal name, symlink) that must be neutered.
func makeTarGz(t *testing.T, binName string) []byte {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	add := func(name string, mode int64, body []byte) {
		require.NoError(t, tw.WriteHeader(&tar.Header{Name: name, Mode: mode, Size: int64(len(body)), Typeflag: tar.TypeReg}))
		_, err := tw.Write(body)
		require.NoError(t, err)
	}
	add("llama-b9870/"+binName, 0o755, []byte("#!/bin/sh\necho fake llama-server\n"))
	add("llama-b9870/libggml.dylib", 0o644, []byte("dylib bytes"))
	add("llama-b9870/../../evil.txt", 0o644, []byte("escape attempt")) // flattens to evil.txt at worst
	// Hostile symlink: target outside the archive - must be dropped.
	require.NoError(t, tw.WriteHeader(&tar.Header{Name: "llama-b9870/link", Typeflag: tar.TypeSymlink, Linkname: "/etc/passwd"}))
	// Soname chain like the real release: libx.dylib -> libx.0.dylib -> real file.
	add("llama-b9870/libx.0.0.1.dylib", 0o644, []byte("real dylib"))
	require.NoError(t, tw.WriteHeader(&tar.Header{Name: "llama-b9870/libx.0.dylib", Typeflag: tar.TypeSymlink, Linkname: "libx.0.0.1.dylib"}))
	require.NoError(t, tw.WriteHeader(&tar.Header{Name: "llama-b9870/libx.dylib", Typeflag: tar.TypeSymlink, Linkname: "libx.0.dylib"}))
	require.NoError(t, tw.Close())
	require.NoError(t, gz.Close())
	return buf.Bytes()
}

func withFakeEngine(t *testing.T, payload []byte, format string) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(payload)
	}))
	sum := sha256.Sum256(payload)
	prevURL, prevFor := engineBaseURL, engineAssetFor
	engineBaseURL = srv.URL + "/"
	engineAssetFor = func() (engineAsset, bool) {
		return engineAsset{name: "fake." + format, sha256: hex.EncodeToString(sum[:]), size: int64(len(payload)), format: format}, true
	}
	t.Cleanup(func() { engineBaseURL, engineAssetFor = prevURL, prevFor; srv.Close() })
}

func TestInstallEngine_TarGzFlattensAndVerifies(t *testing.T) {
	payload := makeTarGz(t, serverBinaryName())
	withFakeEngine(t, payload, "tar.gz")

	m := New(t.TempDir())
	require.False(t, m.EngineInstalled())
	var lastDone int64
	require.NoError(t, m.InstallEngine(context.Background(), func(done, total int64) { lastDone = done }))
	assert.Equal(t, int64(len(payload)), lastDone)
	assert.True(t, m.EngineInstalled())

	// Flattened: binary + dylib at the top of engineDir, no nested dirs, no
	// traversal escape. Intra-archive soname symlinks are materialized;
	// hostile links (absolute / outside targets) are dropped.
	entries, err := os.ReadDir(m.engineDir())
	require.NoError(t, err)
	names := map[string]bool{}
	for _, e := range entries {
		names[e.Name()] = true
		assert.False(t, e.IsDir())
	}
	assert.True(t, names[serverBinaryName()])
	assert.True(t, names["libggml.dylib"])
	assert.False(t, names["evil.txt"], "traversal entries must be dropped")
	assert.False(t, names["link"], "hostile symlink must be dropped")
	_, err = os.Stat(filepath.Join(m.dataDir, "..", "evil.txt"))
	assert.True(t, os.IsNotExist(err), "traversal must not escape")

	// The soname chain resolves to the real file for both link names.
	for _, ln := range []string{"libx.0.dylib", "libx.dylib"} {
		st, err := os.Stat(filepath.Join(m.engineDir(), ln)) // follows symlinks
		require.NoError(t, err, ln)
		assert.True(t, st.Mode().IsRegular(), ln)
		body, err := os.ReadFile(filepath.Join(m.engineDir(), ln))
		require.NoError(t, err)
		assert.Equal(t, "real dylib", string(body), ln)
	}

	if runtime.GOOS != "windows" {
		st, err := os.Stat(filepath.Join(m.engineDir(), serverBinaryName()))
		require.NoError(t, err)
		assert.NotZero(t, st.Mode()&0o111, "server binary must be executable")
	}

	// BinaryPath prefers the managed install.
	p, ok := m.BinaryPath()
	require.True(t, ok)
	assert.Equal(t, m.managedBinaryPath(), p)

	// Idempotent.
	require.NoError(t, m.InstallEngine(context.Background(), nil))
}

func TestInstallEngine_ZipFormat(t *testing.T) {
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	w, err := zw.Create(serverBinaryName())
	require.NoError(t, err)
	_, _ = w.Write([]byte("fake exe"))
	w2, err := zw.Create("ggml.dll")
	require.NoError(t, err)
	_, _ = w2.Write([]byte("dll"))
	require.NoError(t, zw.Close())
	withFakeEngine(t, buf.Bytes(), "zip")

	m := New(t.TempDir())
	require.NoError(t, m.InstallEngine(context.Background(), nil))
	assert.True(t, m.EngineInstalled())
}

func TestInstallEngine_ChecksumMismatchRefuses(t *testing.T) {
	payload := makeTarGz(t, serverBinaryName())
	withFakeEngine(t, payload, "tar.gz")
	// Sabotage the pin AFTER the seam captured the real hash.
	prev := engineAssetFor
	engineAssetFor = func() (engineAsset, bool) {
		a, _ := prev()
		a.sha256 = "1111111111111111111111111111111111111111111111111111111111111111"
		return a, true
	}
	t.Cleanup(func() { engineAssetFor = prev })

	m := New(t.TempDir())
	err := m.InstallEngine(context.Background(), nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "checksum mismatch")
	assert.False(t, m.EngineInstalled())
	_, statErr := os.Stat(m.engineDir())
	assert.True(t, os.IsNotExist(statErr), "nothing may be installed on mismatch")
}

func TestInstallEngineFromFile_VerifiesPinnedArchive(t *testing.T) {
	payload := makeTarGz(t, serverBinaryName())
	withFakeEngine(t, payload, "tar.gz")
	archivePath := filepath.Join(t.TempDir(), PinnedEngineFilename())
	require.NoError(t, os.WriteFile(archivePath, payload, 0o600))

	m := New(t.TempDir())
	var lastDone int64
	require.NoError(t, m.InstallEngineFromFile(context.Background(), archivePath, func(done, _ int64) {
		lastDone = done
	}))
	assert.Equal(t, int64(len(payload)), lastDone)
	assert.True(t, m.EngineInstalled())
	require.NoError(t, m.InstallEngineFromFile(context.Background(), archivePath, nil))
}

func TestInstallEngineFromFile_RepairsUnusableInstalledBinary(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell-script fixture is only executable on Unix")
	}
	payload := makeTarGz(t, serverBinaryName())
	// This is a local archive test: no download server or external runtime.
	sum := sha256.Sum256(payload)
	previous := engineAssetFor
	engineAssetFor = func() (engineAsset, bool) {
		return engineAsset{name: "test.tar.gz", sha256: hex.EncodeToString(sum[:]), size: int64(len(payload)), format: "tar.gz"}, true
	}
	t.Cleanup(func() { engineAssetFor = previous })
	archivePath := filepath.Join(t.TempDir(), "llama-test.tar.gz")
	require.NoError(t, os.WriteFile(archivePath, payload, 0o600))

	m := New(t.TempDir())
	require.NoError(t, m.InstallEngineFromFile(context.Background(), archivePath, nil))
	original, err := os.ReadFile(m.managedBinaryPath())
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(m.managedBinaryPath(), []byte("corrupt installed runtime"), 0o755))

	require.NoError(t, m.InstallEngineFromFile(context.Background(), archivePath, nil))
	repaired, err := os.ReadFile(m.managedBinaryPath())
	require.NoError(t, err)
	assert.Equal(t, original, repaired)

	if runtime.GOOS != "darwin" || runtime.GOARCH != "arm64" {
		return
	}
	path := m.managedBinaryPath()
	for _, fault := range []string{"wrong size but runnable", "not executable"} {
		t.Run(fault, func(t *testing.T) {
			if fault == "wrong size but runnable" {
				require.NoError(t, os.WriteFile(path, []byte("#!/bin/sh\nexit 0\n# stale\n"), 0o755))
				require.True(t, m.managedEngineRuns(context.Background()))
			} else {
				require.NoError(t, os.Truncate(path, DarwinARM64ExecutableBytes))
				require.True(t, m.OfflineEngineIntact())
				require.NoError(t, os.Chmod(path, 0o644))
			}
			require.NoError(t, m.InstallEngineFromFile(context.Background(), archivePath, nil))
			got, err := os.ReadFile(path)
			require.NoError(t, err)
			require.Equal(t, original, got)
			require.True(t, m.managedEngineRuns(context.Background()))
		})
	}
}

func TestInstallEngineFromFile_RefusesWrongSizeOrChecksum(t *testing.T) {
	payload := makeTarGz(t, serverBinaryName())
	for _, tc := range []struct {
		name   string
		mutate func([]byte) []byte
		want   string
	}{
		{
			name: "wrong size",
			mutate: func([]byte) []byte {
				return payload[:len(payload)-1]
			},
			want: "size mismatch",
		},
		{
			name: "wrong checksum",
			mutate: func(in []byte) []byte {
				out := append([]byte(nil), in...)
				out[len(out)-1] ^= 0xff
				return out
			},
			want: "checksum mismatch",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			withFakeEngine(t, payload, "tar.gz")
			archivePath := filepath.Join(t.TempDir(), PinnedEngineFilename())
			require.NoError(t, os.WriteFile(archivePath, tc.mutate(payload), 0o600))
			m := New(t.TempDir())
			err := m.InstallEngineFromFile(context.Background(), archivePath, nil)
			require.ErrorContains(t, err, tc.want)
			assert.False(t, m.EngineInstalled())
		})
	}
}

func TestInstallEngine_MissingServerBinaryRefuses(t *testing.T) {
	payload := makeTarGz(t, "some-other-tool") // archive without llama-server
	withFakeEngine(t, payload, "tar.gz")

	m := New(t.TempDir())
	err := m.InstallEngine(context.Background(), nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "did not contain")
	assert.False(t, m.EngineInstalled())
}

func TestSafeArchivePathRejectsEscapes(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"../evil", "/tmp/evil", ".hidden", ""} {
		if _, err := safeArchivePath(dir, name); err == nil {
			t.Fatalf("safeArchivePath accepted %q", name)
		}
	}
	path, err := safeArchivePath(dir, "llama-server")
	require.NoError(t, err)
	assert.Equal(t, filepath.Join(dir, "llama-server"), path)
}

func TestExtractZipFlat_RejectsUint64OverflowSize(t *testing.T) {
	// Build a minimal valid zip with a single entry, then forge a ZIP64
	// uncompressed size >= 1<<63 in the central directory to verify unsigned
	// bounds checking rejects it instead of wrapping signed int64 negative.
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	w, err := zw.Create("llama-server")
	require.NoError(t, err)
	_, err = w.Write([]byte("x"))
	require.NoError(t, err)
	require.NoError(t, zw.Close())

	raw := buf.Bytes()
	// Patch the central directory header (PK\x01\x02) with ZIP64 extra field
	// carrying uncompressed size 1<<63.
	cdOff := bytes.Index(raw, []byte{0x50, 0x4b, 0x01, 0x02})
	require.Greater(t, cdOff, 0)
	eocdOff := bytes.Index(raw, []byte{0x50, 0x4b, 0x05, 0x06})
	require.Greater(t, eocdOff, cdOff)

	extra := make([]byte, 12)
	// Header ID 0x0001 (ZIP64), data size 8, uncompressed size 1<<63.
	extra[0], extra[1] = 0x01, 0x00
	extra[2], extra[3] = 0x08, 0x00
	extra[11] = 0x80

	nameLen := int(raw[cdOff+28]) | int(raw[cdOff+29])<<8
	oldExtraLen := int(raw[cdOff+30]) | int(raw[cdOff+31])<<8
	newExtraLen := oldExtraLen + len(extra)
	patched := make([]byte, 0, len(raw)+len(extra))
	insertAt := cdOff + 46 + nameLen + oldExtraLen
	patched = append(patched, raw[:insertAt]...)
	patched = append(patched, extra...)
	patched = append(patched, raw[insertAt:]...)
	// Set uncompressed size field in CD to 0xffffffff so zip reader reads ZIP64.
	patched[cdOff+24], patched[cdOff+25], patched[cdOff+26], patched[cdOff+27] = 0xff, 0xff, 0xff, 0xff
	patched[cdOff+30] = byte(newExtraLen)
	patched[cdOff+31] = byte(newExtraLen >> 8)
	// Update EOCD central directory size.
	newEocd := eocdOff + len(extra)
	oldCDSize := uint32(patched[newEocd+12]) | uint32(patched[newEocd+13])<<8 | uint32(patched[newEocd+14])<<16 | uint32(patched[newEocd+15])<<24
	newCDSize := oldCDSize + uint32(len(extra))
	patched[newEocd+12] = byte(newCDSize)
	patched[newEocd+13] = byte(newCDSize >> 8)
	patched[newEocd+14] = byte(newCDSize >> 16)
	patched[newEocd+15] = byte(newCDSize >> 24)

	err = extractZipFlat(patched, t.TempDir())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "safety cap")
}
