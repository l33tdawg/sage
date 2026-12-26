package main

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func macRestoreFixture(t *testing.T, separateData bool) (string, []string, backupManifest) {
	t.Helper()
	t.Setenv(instanceLockFDEnv, "")
	base := t.TempDir()
	home := filepath.Join(base, "home")
	t.Setenv("SAGE_HOME", home)
	writeTree(t, home, map[string]string{"generation": "old"})
	source := filepath.Join(base, "source")
	writeTree(t, source, map[string]string{"generation": "new", "sage.instance.lock": ""})
	targets := []string{home}
	roots := []string{source}
	manifest := backupManifest{Kind: backupKindFull, ForkVersion: ConsensusForkVersion, SageHome: home}
	if separateData {
		data := filepath.Join(base, "data")
		writeTree(t, data, map[string]string{"block": "original"})
		incoming := filepath.Join(base, "incoming")
		writeTree(t, incoming, map[string]string{"block": "restored"})
		targets = append(targets, data)
		roots = append(roots, incoming)
		manifest.DataDir = data
		manifest.DataDirLink = filepath.Join(home, "data")
	}
	manifest.Roots = targets
	archive := filepath.Join(base, "backup.tar.gz")
	_, _, err := writeBackupArchive(archive, roots, manifest)
	require.NoError(t, err)
	return archive, targets, manifest
}

func requireRestoreFile(t *testing.T, dir, name, expected string) {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(dir, name))
	require.NoError(t, err)
	require.Equal(t, expected, string(b))
}

func TestRestoreDarwinLocksAcrossSwap(t *testing.T) {
	archive, targets, manifest := macRestoreFixture(t, false)
	home := targets[0]
	before, err := lockForRestore(home)
	require.NoError(t, err)
	defer func() {
		if before != nil {
			_ = before.Close()
		}
	}()
	path := filepath.Join(home, "sage.instance.lock")
	// Model a launcher that finished open(2) but was descheduled before flock.
	stale, err := os.OpenFile(path, os.O_RDWR, 0)
	require.NoError(t, err)
	defer stale.Close()
	excluded := func(dir string) {
		t.Helper()
		lock, lockErr := acquireInstanceLock(dir)
		if lock != nil {
			_ = lock.Close()
		}
		require.ErrorIs(t, lockErr, errInstanceLockHeld)
	}
	swap := func(from, to string, flags uint32) error {
		excluded(home)
		excluded(from)
		if renameErr := unix.RenamexNp(from, to, flags); renameErr != nil {
			return renameErr
		}
		excluded(home)
		excluded(to)
		return nil
	}
	require.NoError(t, restoreDarwinTrees(archive, targets, "test", manifest, swap))
	require.NoError(t, before.Close())
	before = nil
	requireRestoreFile(t, home, "generation", "new")
	requireRestoreFile(t, home+".pre-restore-test", "generation", "old")
	require.ErrorContains(t, flockInstance(int(stale.Fd()), path), "changed")
	require.NoError(t, requireStoppedNode(home))
}

func TestRestoreDarwinSeparateData(t *testing.T) {
	archive, targets, _ := macRestoreFixture(t, true)
	held, err := acquireInstanceLock(targets[0])
	require.NoError(t, err)
	args := []string{"--from", archive, "--force"}
	err = runRestore(args)
	require.NoError(t, held.Close())
	require.ErrorContains(t, err, "Stop SAGE")
	requireRestoreFile(t, targets[0], "generation", "old")
	require.NoError(t, runRestore(args))
	requireRestoreFile(t, targets[0], "generation", "new")
	requireRestoreFile(t, targets[0], "data/block", "restored")
	originals, err := filepath.Glob(targets[1] + ".pre-restore-*")
	require.NoError(t, err)
	require.Len(t, originals, 1)
	requireRestoreFile(t, originals[0], "block", "original")
	require.NoError(t, requireStoppedNode(targets[0]))
}

func TestRestoreDarwinRefusesStagedLockSymlink(t *testing.T) {
	archive, targets, manifest := macRestoreFixture(t, false)
	source := t.TempDir()
	writeTree(t, source, map[string]string{"generation": "bad"})
	require.NoError(t, os.Symlink("generation", filepath.Join(source, "sage.instance.lock")))
	require.NoError(t, os.Remove(archive))
	_, _, err := writeBackupArchive(archive, []string{source}, manifest)
	require.NoError(t, err)
	require.ErrorContains(t, runRestore([]string{"--from", archive, "--force"}), "lock")
	requireRestoreFile(t, targets[0], "generation", "old")
	require.NoError(t, requireStoppedNode(targets[0]))
}

func TestRestoreDarwinDestinationFailure(t *testing.T) {
	for _, tc := range []struct {
		name        string
		cause       error
		unsupported bool
	}{
		{"unsupported swap", unix.ENOTSUP, true},
		{"unsupported operation", unix.EOPNOTSUPP, true},
		{"no space", unix.ENOSPC, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			archive, targets, manifest := macRestoreFixture(t, false)
			home := targets[0]
			guard, err := lockForRestore(home)
			require.NoError(t, err)
			defer guard.Close()
			var staged string
			swap := func(from, to string, flags uint32) error {
				require.Empty(t, staged, "a refused swap must not fall back to a second rename")
				require.Equal(t, home, to)
				require.EqualValues(t, unix.RENAME_SWAP, flags)
				staged = from
				requireRestoreFile(t, staged, "generation", "new")
				return &os.LinkError{Op: "rename", Old: from, New: to, Err: tc.cause}
			}
			err = restoreDarwinTrees(archive, targets, "test", manifest, swap)
			require.ErrorIs(t, err, tc.cause)
			require.ErrorContains(t, err, home)
			if tc.unsupported {
				require.ErrorContains(t, err, "atomic directory rename")
				require.ErrorContains(t, err, "APFS")
			} else {
				require.NotContains(t, err.Error(), "APFS")
			}
			requireRestoreFile(t, home, "generation", "old")
			require.NoDirExists(t, staged)
			require.NoDirExists(t, home+".pre-restore-test")
		})
	}
}

func TestRestoreDarwinSwapFailureReversesSeparateData(t *testing.T) {
	archive, targets, manifest := macRestoreFixture(t, true)
	guard, err := lockForRestore(targets[0])
	require.NoError(t, err)
	defer guard.Close()
	swap := func(from, to string, flags uint32) error {
		if to == targets[0] {
			requireRestoreFile(t, targets[1], "block", "restored")
			return unix.ENOTSUP
		}
		return unix.RenamexNp(from, to, flags)
	}
	err = restoreDarwinTrees(archive, targets, "test", manifest, swap)
	require.ErrorIs(t, err, unix.ENOTSUP)
	require.ErrorContains(t, err, "APFS")
	requireRestoreFile(t, targets[0], "generation", "old")
	requireRestoreFile(t, targets[1], "block", "original")
}

func TestRestoreDarwinAsideCollisionPreservesOriginal(t *testing.T) {
	archive, targets, manifest := macRestoreFixture(t, false)
	guard, err := lockForRestore(targets[0])
	require.NoError(t, err)
	defer guard.Close()
	var original string
	aside := targets[0] + ".pre-restore-test"
	swap := func(from, to string, flags uint32) error {
		if to == aside {
			// Another entry appeared after preflight. An ordinary rename
			// would silently replace an empty directory.
			original = from
			require.NoError(t, os.Mkdir(aside, 0700))
		}
		return unix.RenamexNp(from, to, flags)
	}
	err = restoreDarwinTrees(archive, targets, "test", manifest, swap)
	require.True(t, errors.Is(err, unix.EEXIST) || errors.Is(err, unix.ENOTEMPTY), "unexpected error: %v", err)
	require.ErrorContains(t, err, original)
	requireRestoreFile(t, original, "generation", "old")
	requireRestoreFile(t, targets[0], "generation", "new")
	entries, err := os.ReadDir(aside)
	require.NoError(t, err)
	require.Empty(t, entries)
}

func TestRestoreDarwinFailedUndoRetainsOriginalData(t *testing.T) {
	archive, targets, manifest := macRestoreFixture(t, true)
	guard, err := lockForRestore(targets[0])
	require.NoError(t, err)
	defer guard.Close()
	var retained string
	swap := func(from, to string, flags uint32) error {
		switch {
		case to == targets[0]:
			return unix.ENOTSUP
		case from == targets[1]:
			retained = to
			return unix.EIO
		default:
			return unix.RenamexNp(from, to, flags)
		}
	}
	err = restoreDarwinTrees(archive, targets, "test", manifest, swap)
	require.ErrorIs(t, err, unix.ENOTSUP)
	require.ErrorIs(t, err, unix.EIO)
	require.ErrorContains(t, err, "Keep SAGE stopped")
	require.NotContains(t, err.Error(), "APFS")
	requireRestoreFile(t, targets[1], "block", "restored")
	require.NotEmpty(t, retained)
	require.ErrorContains(t, err, retained)
	requireRestoreFile(t, targets[0], "generation", "old")
	requireRestoreFile(t, retained, "block", "original")
}
