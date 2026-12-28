package appupdate

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPendingBinaryInstallRollbackAndConfirmation(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("executable replacement semantics differ on Windows")
	}
	makeExecutable := func(path, version string) {
		require.NoError(t, os.WriteFile(path, []byte("#!/bin/sh\necho sage-gui "+version+"\n"), 0755))
	}

	t.Run("rollback restores previous executable", func(t *testing.T) {
		dir := t.TempDir()
		execPath := filepath.Join(dir, "sage-gui")
		newPath := filepath.Join(dir, "downloaded")
		makeExecutable(execPath, "v11.6.1")
		makeExecutable(newPath, "v11.7.0")

		require.NoError(t, InstallPendingBinary(execPath, newPath, "v11.7.0"))
		require.Equal(t, "v11.7.0", PendingUpdateVersion(execPath))
		markerData, err := os.ReadFile(execPath + pendingUpdateSuffix)
		require.NoError(t, err)
		require.Equal(t, pendingUpdateRecord{
			Version: "v11.7.0", RollbackVersion: "v11.6.1",
		}, decodePendingUpdateRecord(markerData))
		require.FileExists(t, execPath+".old")
		require.Equal(t, "v11.7.0", DiskBinaryVersion(context.Background(), execPath))

		rolledBack, err := RollbackPendingUpdate(execPath)
		require.NoError(t, err)
		require.True(t, rolledBack)
		require.Equal(t, "v11.6.1", DiskBinaryVersion(context.Background(), execPath))
		require.NoFileExists(t, execPath+pendingUpdateSuffix)
	})

	t.Run("prepared crash clears only the exact structured marker", func(t *testing.T) {
		dir := t.TempDir()
		execPath := filepath.Join(dir, "sage-gui")
		backupPath := execPath + ".old"
		makeExecutable(execPath, "v11.6.1")
		makeExecutable(backupPath, "v11.6.1")
		marker, err := json.Marshal(pendingUpdateRecord{
			Version: "v11.7.0", RollbackVersion: "v11.6.1",
		})
		require.NoError(t, err)
		require.NoError(t, writeFileAtomicDurable(execPath+pendingUpdateSuffix, append(marker, '\n'), 0600))

		reconciled, err := ReconcilePreparedPendingBinaryUpdate(execPath)
		require.NoError(t, err)
		require.True(t, reconciled)
		require.NoFileExists(t, execPath+pendingUpdateSuffix)
		require.Equal(t, "v11.6.1", DiskBinaryVersion(context.Background(), execPath))
		require.Equal(t, "v11.6.1", DiskBinaryVersion(context.Background(), backupPath))
	})

	t.Run("prepared crash does not guess across a lineage mismatch", func(t *testing.T) {
		dir := t.TempDir()
		execPath := filepath.Join(dir, "sage-gui")
		makeExecutable(execPath, "v11.5.9")
		makeExecutable(execPath+".old", "v11.6.1")
		marker, err := json.Marshal(pendingUpdateRecord{
			Version: "v11.7.0", RollbackVersion: "v11.6.1",
		})
		require.NoError(t, err)
		require.NoError(t, writeFileAtomicDurable(execPath+pendingUpdateSuffix, append(marker, '\n'), 0600))

		reconciled, err := ReconcilePreparedPendingBinaryUpdate(execPath)
		require.ErrorContains(t, err, "expected either v11.7.0 or rollback v11.6.1")
		require.False(t, reconciled)
		require.FileExists(t, execPath+pendingUpdateSuffix)
	})

	t.Run("activated crash keeps exact marker and rollback binary", func(t *testing.T) {
		dir := t.TempDir()
		execPath := filepath.Join(dir, "sage-gui")
		newPath := filepath.Join(dir, "downloaded")
		makeExecutable(execPath, "v11.6.1")
		makeExecutable(newPath, "v11.7.0")

		require.NoError(t, InstallPendingBinary(execPath, newPath, "v11.7.0"))
		reconciled, err := ReconcilePreparedPendingBinaryUpdate(execPath)
		require.NoError(t, err)
		require.False(t, reconciled, "an activated update must remain pending until readiness confirmation")
		require.Equal(t, "v11.7.0", DiskBinaryVersion(context.Background(), execPath))
		require.Equal(t, "v11.6.1", DiskBinaryVersion(context.Background(), execPath+".old"))
		require.Equal(t, "v11.7.0", PendingUpdateVersion(execPath))
	})

	t.Run("legacy marker remains untouched during prepared reconciliation", func(t *testing.T) {
		dir := t.TempDir()
		execPath := filepath.Join(dir, "sage-gui")
		makeExecutable(execPath, "v11.6.1")
		makeExecutable(execPath+".old", "v11.6.1")
		require.NoError(t, writeFileAtomicDurable(execPath+pendingUpdateSuffix, []byte("v11.7.0\n"), 0600))

		reconciled, err := ReconcilePreparedPendingBinaryUpdate(execPath)
		require.NoError(t, err)
		require.False(t, reconciled)
		require.Equal(t, "v11.7.0", PendingUpdateVersion(execPath))
		require.FileExists(t, execPath+pendingUpdateSuffix)
	})

	t.Run("linked pending marker blocks a new install", func(t *testing.T) {
		dir := t.TempDir()
		execPath := filepath.Join(dir, "sage-gui")
		newPath := filepath.Join(dir, "downloaded")
		makeExecutable(execPath, "v11.6.1")
		makeExecutable(newPath, "v11.7.0")
		realMarker := filepath.Join(dir, "real-marker")
		require.NoError(t, os.WriteFile(realMarker, []byte("v11.7.0\n"), 0600))
		require.NoError(t, os.Symlink(realMarker, execPath+pendingUpdateSuffix))

		err := InstallPendingBinary(execPath, newPath, "v11.7.0")
		require.ErrorContains(t, err, "must be a real regular file")
		require.Equal(t, "v11.6.1", DiskBinaryVersion(context.Background(), execPath))
	})

	t.Run("linked rollback binary is never followed", func(t *testing.T) {
		dir := t.TempDir()
		execPath := filepath.Join(dir, "sage-gui")
		makeExecutable(execPath, "v11.7.0")
		realBackup := filepath.Join(dir, "real-old")
		makeExecutable(realBackup, "v11.6.1")
		require.NoError(t, os.Symlink(realBackup, execPath+".old"))
		marker, err := json.Marshal(pendingUpdateRecord{
			Version: "v11.7.0", RollbackVersion: "v11.6.1",
		})
		require.NoError(t, err)
		require.NoError(t, writeFileAtomicDurable(execPath+pendingUpdateSuffix, append(marker, '\n'), 0600))

		rolledBack, err := RollbackPendingUpdate(execPath)
		require.ErrorContains(t, err, "must be a real regular file")
		require.False(t, rolledBack)
		require.Equal(t, "v11.7.0", DiskBinaryVersion(context.Background(), execPath))
		require.FileExists(t, execPath+pendingUpdateSuffix)
	})

	t.Run("linked installed binary is rejected before mutation", func(t *testing.T) {
		dir := t.TempDir()
		realExec := filepath.Join(dir, "real-sage-gui")
		execPath := filepath.Join(dir, "sage-gui")
		newPath := filepath.Join(dir, "downloaded")
		makeExecutable(realExec, "v11.6.1")
		makeExecutable(newPath, "v11.7.0")
		require.NoError(t, os.Symlink(realExec, execPath))

		err := InstallPendingBinary(execPath, newPath, "v11.7.0")
		require.ErrorContains(t, err, "installed binary must be a real regular file")
		require.Equal(t, "v11.6.1", DiskBinaryVersion(context.Background(), realExec))
		require.NoFileExists(t, execPath+pendingUpdateSuffix)
		require.NoFileExists(t, execPath+".old")
	})

	t.Run("existing linked rollback artifact blocks install", func(t *testing.T) {
		dir := t.TempDir()
		execPath := filepath.Join(dir, "sage-gui")
		newPath := filepath.Join(dir, "downloaded")
		realBackup := filepath.Join(dir, "real-backup")
		makeExecutable(execPath, "v11.6.1")
		makeExecutable(newPath, "v11.7.0")
		makeExecutable(realBackup, "v11.5.0")
		require.NoError(t, os.Symlink(realBackup, execPath+".old"))

		err := InstallPendingBinary(execPath, newPath, "v11.7.0")
		require.ErrorContains(t, err, "existing rollback binary must be a real regular file")
		require.Equal(t, "v11.6.1", DiskBinaryVersion(context.Background(), execPath))
		require.Equal(t, "v11.5.0", DiskBinaryVersion(context.Background(), realBackup))
		require.NoFileExists(t, execPath+pendingUpdateSuffix)
	})

	t.Run("oversized update binary is rejected instead of truncated", func(t *testing.T) {
		dir := t.TempDir()
		execPath := filepath.Join(dir, "sage-gui")
		newPath := filepath.Join(dir, "downloaded")
		makeExecutable(execPath, "v11.6.1")
		makeExecutable(newPath, "v11.7.0")
		require.NoError(t, os.Truncate(newPath, MaxBinarySize+1))

		err := InstallPendingBinary(execPath, newPath, "v11.7.0")
		require.ErrorContains(t, err, "verified update binary has an invalid size")
		require.Equal(t, "v11.6.1", DiskBinaryVersion(context.Background(), execPath))
		require.NoFileExists(t, execPath+pendingUpdateSuffix)
		require.NoFileExists(t, execPath+".old")
	})

	t.Run("copied update must report the exact requested version", func(t *testing.T) {
		dir := t.TempDir()
		execPath := filepath.Join(dir, "sage-gui")
		newPath := filepath.Join(dir, "downloaded")
		makeExecutable(execPath, "v11.6.1")
		makeExecutable(newPath, "v11.7.1")

		err := InstallPendingBinary(execPath, newPath, "v11.7.0")
		require.ErrorContains(t, err, "verified update binary reports v11.7.1, expected v11.7.0")
		require.Equal(t, "v11.6.1", DiskBinaryVersion(context.Background(), execPath))
		require.NoFileExists(t, execPath+pendingUpdateSuffix)
	})

	t.Run("oversized marker is visible as invalid recovery state", func(t *testing.T) {
		dir := t.TempDir()
		execPath := filepath.Join(dir, "sage-gui")
		makeExecutable(execPath, "v11.7.0")
		makeExecutable(execPath+".old", "v11.6.1")
		require.NoError(t, os.WriteFile(execPath+pendingUpdateSuffix, make([]byte, 4097), 0600))

		rolledBack, err := RollbackPendingUpdate(execPath)
		require.ErrorContains(t, err, "pending update marker has an invalid size")
		require.False(t, rolledBack)
		require.FileExists(t, execPath+pendingUpdateSuffix)
		require.FileExists(t, execPath+".old")
	})

	t.Run("unlaunchable activated binary restores a fresh exact rollback copy", func(t *testing.T) {
		dir := t.TempDir()
		execPath := filepath.Join(dir, "sage-gui")
		newPath := filepath.Join(dir, "downloaded")
		makeExecutable(execPath, "v11.6.1")
		makeExecutable(newPath, "v11.7.0")
		require.NoError(t, InstallPendingBinary(execPath, newPath, "v11.7.0"))
		backupInfo, err := os.Stat(execPath + ".old")
		require.NoError(t, err)
		require.NoError(t, os.Chmod(execPath, 0644))

		rolledBack, err := RollbackPendingUpdate(execPath)
		require.NoError(t, err)
		require.True(t, rolledBack)
		restoredInfo, err := os.Stat(execPath)
		require.NoError(t, err)
		require.False(t, os.SameFile(backupInfo, restoredInfo), "rollback must validate a fresh final-path inode")
		require.Equal(t, "v11.6.1", DiskBinaryVersion(context.Background(), execPath))
		require.NoFileExists(t, execPath+pendingUpdateSuffix)
		require.NoFileExists(t, execPath+".old")
	})

	t.Run("legacy marker still permits explicit rollback", func(t *testing.T) {
		dir := t.TempDir()
		execPath := filepath.Join(dir, "sage-gui")
		makeExecutable(execPath, "v11.7.0")
		makeExecutable(execPath+".old", "v11.6.1")
		require.NoError(t, writeFileAtomicDurable(execPath+pendingUpdateSuffix, []byte("v11.7.0\n"), 0600))

		rolledBack, err := RollbackPendingUpdate(execPath)
		require.NoError(t, err)
		require.True(t, rolledBack)
		require.Equal(t, "v11.6.1", DiskBinaryVersion(context.Background(), execPath))
		require.NoFileExists(t, execPath+pendingUpdateSuffix)
	})

	t.Run("healthy replacement removes rollback state", func(t *testing.T) {
		dir := t.TempDir()
		execPath := filepath.Join(dir, "sage-gui")
		newPath := filepath.Join(dir, "downloaded")
		makeExecutable(execPath, "v11.6.1")
		makeExecutable(newPath, "v11.7.0")

		require.NoError(t, InstallPendingBinary(execPath, newPath, "v11.7.0"))
		require.NoError(t, ConfirmPendingUpdate(execPath))
		require.FileExists(t, execPath+".old", "one previous healthy binary is retained for recovery")
		require.NoFileExists(t, execPath+pendingUpdateSuffix)
		require.Equal(t, "v11.7.0", DiskBinaryVersion(context.Background(), execPath))
	})

	t.Run("second update cannot replace unconfirmed rollback ancestry", func(t *testing.T) {
		dir := t.TempDir()
		execPath := filepath.Join(dir, "sage-gui")
		firstPath := filepath.Join(dir, "first")
		secondPath := filepath.Join(dir, "second")
		makeExecutable(execPath, "v11.6.1")
		makeExecutable(firstPath, "v11.7.0")
		makeExecutable(secondPath, "v11.8.0")

		require.NoError(t, InstallPendingBinary(execPath, firstPath, "v11.7.0"))
		require.Error(t, InstallPendingBinary(execPath, secondPath, "v11.8.0"))
		require.Equal(t, "v11.7.0", DiskBinaryVersion(context.Background(), execPath))
		require.Equal(t, "v11.6.1", DiskBinaryVersion(context.Background(), execPath+".old"))
		require.Equal(t, "v11.7.0", PendingUpdateVersion(execPath))
	})
}

func TestParseVersionOutput(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  string
	}{
		{"release build", "sage-gui v10.4.4 (commit e55b431, built 2026-06-10)\n", "v10.4.4"},
		{"dev build", "sage-gui dev (commit none, built unknown)\n", "dev"},
		{"multi-line takes first", "sage-gui v10.5.0 (commit abc, built now)\nextra noise\n", "v10.5.0"},
		{"wrong binary name", "other-tool v1.0.0\n", ""},
		{"garbage", "command not found\n", ""},
		{"empty", "", ""},
		{"name only", "sage-gui\n", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, parseVersionOutput(tt.input))
		})
	}
}

func TestDiskBinaryVersion(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("uses shell scripts to fake the binary")
	}
	dir := t.TempDir()
	writeScript := func(name, body string) string {
		p := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(p, []byte("#!/bin/sh\n"+body+"\n"), 0755))
		return p
	}
	ctx := context.Background()

	t.Run("parses version from fake binary", func(t *testing.T) {
		p := writeScript("good", `echo "sage-gui v10.5.0 (commit abc1234, built 2026-06-11)"`)
		assert.Equal(t, "v10.5.0", DiskBinaryVersion(ctx, p))
	})

	t.Run("unparseable output is graceful", func(t *testing.T) {
		p := writeScript("garbage", `echo "totally unexpected output"`)
		assert.Equal(t, "", DiskBinaryVersion(ctx, p))
	})

	t.Run("non-zero exit is graceful", func(t *testing.T) {
		p := writeScript("failing", `exit 1`)
		assert.Equal(t, "", DiskBinaryVersion(ctx, p))
	})

	t.Run("missing binary is graceful", func(t *testing.T) {
		assert.Equal(t, "", DiskBinaryVersion(ctx, filepath.Join(dir, "does-not-exist")))
	})
}

func TestDiskBinaryMaxSupportedAppVersion(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("uses shell scripts to fake the binary")
	}
	writeScript := func(body string) string {
		path := filepath.Join(t.TempDir(), "sage-gui")
		require.NoError(t, os.WriteFile(path, []byte("#!/bin/sh\n"+body+"\n"), 0o755))
		return path
	}

	t.Run("reads exact replacement ceiling", func(t *testing.T) {
		path := writeScript(`echo "sage-gui v11.19.4 (commit abc, built now, max-app-v27)"`)
		got, err := DiskBinaryMaxSupportedAppVersion(context.Background(), path)
		require.NoError(t, err)
		require.Equal(t, uint64(27), got)
	})

	t.Run("legacy replacement fails closed", func(t *testing.T) {
		path := writeScript(`echo "sage-gui v11.19.3 (commit abc, built now)"`)
		_, err := DiskBinaryMaxSupportedAppVersion(context.Background(), path)
		require.ErrorContains(t, err, "did not report")
	})

	t.Run("malformed ceiling fails closed", func(t *testing.T) {
		path := writeScript(`echo "sage-gui v11.19.4 (max-app-vnope)"`)
		_, err := DiskBinaryMaxSupportedAppVersion(context.Background(), path)
		require.ErrorContains(t, err, "invalid app-version ceiling")
	})
}

func TestSanitizedUpdaterEnv(t *testing.T) {
	t.Setenv("SAGE_PASSPHRASE", "secret")
	t.Setenv("sage_token", "secret-lower")
	t.Setenv("DYLD_INSERT_LIBRARIES", "/tmp/evil.dylib")
	t.Setenv("LD_PRELOAD", "/tmp/evil.so")
	for _, kv := range sanitizedUpdaterEnv() {
		upper := strings.ToUpper(kv)
		assert.False(t, strings.HasPrefix(upper, "SAGE_"), "unexpected SAGE_* var: %s", kv)
		assert.False(t, strings.HasPrefix(upper, "DYLD_"), "unexpected DYLD_* var: %s", kv)
		assert.False(t, strings.HasPrefix(upper, "LD_"), "unexpected LD_* var: %s", kv)
	}
}
