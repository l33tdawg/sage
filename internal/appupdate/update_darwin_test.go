//go:build darwin

package appupdate

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/l33tdawg/sage/internal/updateprocess"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func mustReadFile(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	return data
}

func writeFakeAppBundle(t *testing.T, path, version string) string {
	t.Helper()
	binDir := filepath.Join(path, "Contents", "MacOS")
	require.NoError(t, os.MkdirAll(binDir, 0755))
	execPath := filepath.Join(binDir, "sage-gui")
	contents := "#!/bin/sh\nprintf 'sage-gui %s\\n' '" + version + "'\n"
	require.NoError(t, os.WriteFile(execPath, []byte(contents), 0755))
	return execPath
}

func writeFakeNativeShellAppBundle(t *testing.T, path, version string) string {
	t.Helper()
	macOSDir := filepath.Join(path, "Contents", "MacOS")
	daemonDir := filepath.Join(path, "Contents", "Resources", "binaries")
	require.NoError(t, os.MkdirAll(macOSDir, 0755))
	require.NoError(t, os.MkdirAll(daemonDir, 0755))
	require.NoError(t, os.WriteFile(
		filepath.Join(macOSDir, "sage-shell"),
		[]byte("#!/bin/sh\nexit 0\n"),
		0755,
	))
	require.NoError(t, os.WriteFile(
		filepath.Join(macOSDir, "sage-update-helper"),
		[]byte("#!/bin/sh\nexit 0\n"),
		0755,
	))
	execPath := filepath.Join(daemonDir, "sage-gui")
	contents := "#!/bin/sh\nprintf 'sage-gui %s\\n' '" + version + "'\n"
	require.NoError(t, os.WriteFile(execPath, []byte(contents), 0755))
	return execPath
}

func fakeAppBundleFingerprint(t *testing.T, path string) string {
	t.Helper()
	var entries []string
	require.NoError(t, filepath.Walk(path, func(current string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(path, current)
		if err != nil {
			return err
		}
		entry := fmt.Sprintf("%s %s", filepath.ToSlash(rel), info.Mode())
		if info.Mode().IsRegular() {
			data, err := os.ReadFile(current)
			if err != nil {
				return err
			}
			entry += fmt.Sprintf(" %x", sha256.Sum256(data))
		} else if info.Mode()&os.ModeSymlink != 0 {
			target, err := os.Readlink(current)
			if err != nil {
				return err
			}
			entry += " -> " + target
		}
		entries = append(entries, entry)
		return nil
	}))
	sort.Strings(entries)
	return strings.Join(entries, "\n")
}

func TestMacOSAppBundleForExecutable(t *testing.T) {
	assertPath := "/Applications/SAGE.app/Contents/MacOS/sage-gui"
	require.Equal(t, "/Applications/SAGE.app", macOSAppBundleForExecutable(assertPath))
	nativePath := "/Applications/SAGE.app/Contents/Resources/binaries/sage-gui"
	require.Equal(t, "/Applications/SAGE.app", macOSAppBundleForExecutable(nativePath))
	require.Empty(t, macOSAppBundleForExecutable("/usr/local/bin/sage-gui"))
	require.Empty(t, macOSAppBundleForExecutable("/Applications/SAGE.app/Contents/MacOS/other"))
	require.Empty(t, macOSAppBundleForExecutable("/Applications/SAGE.app/Contents/MacOS/sage-shell"))
	require.Empty(t, macOSAppBundleForExecutable("/Applications/SAGE.app/Contents/Resources/binaries/other"))
}

func TestMacOSBundleAtRecognizesLayoutsAndRejectsMixedBundles(t *testing.T) {
	root := t.TempDir()
	legacyRoot := filepath.Join(root, "Legacy.app")
	legacyExec := writeFakeAppBundle(t, legacyRoot, "11.26.1")
	legacy, err := macOSBundleAt(legacyRoot)
	require.NoError(t, err)
	require.Equal(t, macOSBundleLayoutLegacy, legacy.Layout)
	require.Equal(t, legacyExec, legacy.Daemon)
	require.Equal(t, filepath.Join(legacyRoot, "Contents", "MacOS", "sage-tray"), legacy.Launcher)

	nativeRoot := filepath.Join(root, "Native.app")
	nativeExec := writeFakeNativeShellAppBundle(t, nativeRoot, "12.0.0")
	native, err := macOSBundleAt(nativeRoot)
	require.NoError(t, err)
	require.Equal(t, macOSBundleLayoutNativeShell, native.Layout)
	require.Equal(t, nativeExec, native.Daemon)
	require.Equal(t, filepath.Join(nativeRoot, "Contents", "MacOS", "sage-shell"), native.Launcher)

	mixedRoot := filepath.Join(root, "Mixed.app")
	writeFakeNativeShellAppBundle(t, mixedRoot, "12.0.0")
	require.NoError(t, os.WriteFile(
		filepath.Join(mixedRoot, "Contents", "MacOS", "sage-gui"),
		[]byte("#!/bin/sh\nexit 0\n"),
		0755,
	))
	_, err = macOSBundleAt(mixedRoot)
	require.ErrorContains(t, err, "mixes legacy v11 and v12 native-shell layouts")

	emptyRoot := filepath.Join(root, "Empty.app")
	require.NoError(t, os.MkdirAll(filepath.Join(emptyRoot, "Contents", "MacOS"), 0755))
	_, err = macOSBundleAt(emptyRoot)
	require.ErrorContains(t, err, "no recognized legacy v11 or v12 native-shell layout")
}

func TestMacOSBundleUpdateLayoutRequiresQualifiedMigration(t *testing.T) {
	require.NoError(t, validateMacOSBundleUpdateLayout(macOSBundleLayoutLegacy, macOSBundleLayoutLegacy))
	require.NoError(t, validateMacOSBundleUpdateLayout(macOSBundleLayoutNativeShell, macOSBundleLayoutNativeShell))
	for _, pair := range [][2]macOSBundleLayout{
		{macOSBundleLayoutLegacy, macOSBundleLayoutNativeShell},
		{macOSBundleLayoutNativeShell, macOSBundleLayoutLegacy},
	} {
		err := validateMacOSBundleUpdateLayout(pair[0], pair[1])
		require.ErrorContains(t, err, "in-app update from")
		require.ErrorContains(t, err, "fully quit SAGE and install the signed v12 DMG")
	}
}

func TestNativeShellBundleSiblingMarkers(t *testing.T) {
	root := t.TempDir()
	bundle := filepath.Join(root, "SAGE.app")
	execPath := writeFakeNativeShellAppBundle(t, bundle, "12.0.0")
	require.Equal(t, bundle+pendingUpdateSuffix, platformPendingUpdateMarker(execPath))
	require.Equal(t, bundle+".update-started", pendingAppStartupMarker(execPath))
	require.Equal(t, bundle+".update-helper", pendingAppExternalHelper(execPath))
}

func TestDarwinUpdateDMGAttachRetriesTransientResourceFailures(t *testing.T) {
	for _, diagnostic := range []string{
		"hdiutil: attach failed - Resource temporarily unavailable",
		"hdiutil: attach failed - Resource busy",
	} {
		t.Run(diagnostic, func(t *testing.T) {
			calls := 0
			var observed []string
			attempts, err := runHdiutilAttachWithRetry(
				context.Background(),
				5,
				0,
				func(_ context.Context, args ...string) ([]byte, error) {
					calls++
					observed = append([]string(nil), args...)
					if calls < 3 {
						return []byte("stdout from failed attempt\n" + diagnostic), errors.New("exit status 1")
					}
					return []byte("attached"), nil
				},
				"-readonly",
				"-mountpoint",
				"/tmp/sage-mount",
				"/tmp/SAGE.dmg",
			)
			require.NoError(t, err)
			require.Equal(t, 3, attempts)
			require.Equal(t, 3, calls)
			require.Equal(t, []string{
				"attach",
				"-readonly",
				"-mountpoint",
				"/tmp/sage-mount",
				"/tmp/SAGE.dmg",
			}, observed)
		})
	}
}

func TestDarwinUpdateDMGAttachFailsImmediatelyOnDeterministicError(t *testing.T) {
	calls := 0
	attempts, err := runHdiutilAttachWithRetry(
		context.Background(),
		5,
		time.Hour,
		func(_ context.Context, _ ...string) ([]byte, error) {
			calls++
			return []byte("hdiutil: attach failed - No such file or directory\n"), errors.New("exit status 16")
		},
		"/tmp/missing.dmg",
	)
	require.Equal(t, 1, attempts)
	require.Equal(t, 1, calls)
	require.ErrorContains(t, err, "mount signed DMG: exit status 16")
	require.ErrorContains(t, err, "No such file or directory")
}

func TestDarwinUpdateDMGAttachBoundsTransientRetries(t *testing.T) {
	calls := 0
	attempts, err := runHdiutilAttachWithRetry(
		context.Background(),
		updateHdiutilAttachAttempts,
		0,
		func(_ context.Context, _ ...string) ([]byte, error) {
			calls++
			return []byte("hdiutil: attach failed - Resource busy\n"), errors.New("exit status 1")
		},
		"/tmp/contended.dmg",
	)
	require.Equal(t, updateHdiutilAttachAttempts, attempts)
	require.Equal(t, updateHdiutilAttachAttempts, calls)
	require.ErrorContains(t, err, "after 5 attempts")
	require.ErrorContains(t, err, "Resource busy")
}

func TestDarwinUpdateDMGAttachStopsWaitingWhenContextCancels(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	calls := 0
	started := time.Now()
	attempts, err := runHdiutilAttachWithRetry(
		ctx,
		5,
		5*time.Second,
		func(_ context.Context, _ ...string) ([]byte, error) {
			calls++
			return []byte("hdiutil: attach failed - Resource temporarily unavailable\n"), errors.New("exit status 1")
		},
		"/tmp/contended.dmg",
	)
	require.Equal(t, 1, attempts)
	require.Equal(t, 1, calls)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Less(t, time.Since(started), time.Second)
}

func TestPendingUpdateHelperArgsBindUpdaterStartIdentity(t *testing.T) {
	execPath := "/Applications/SAGE.app/Contents/Resources/binaries/sage-gui"
	require.Equal(t, []string{
		"watch",
		"--pid", "4242",
		"--exec", execPath,
		"--pid-start", "1797353405:123456",
	}, pendingUpdateHelperArgs(4242, execPath, updateprocess.Identity{
		Sec:  1_797_353_405,
		Usec: 123_456,
	}))
}

func TestRequireRealDirectoryRejectsBundleSymlink(t *testing.T) {
	root := t.TempDir()
	realBundle := filepath.Join(root, "real", "SAGE.app")
	require.NoError(t, os.MkdirAll(realBundle, 0755))
	linkedBundle := filepath.Join(root, "SAGE.app")
	require.NoError(t, os.Symlink(realBundle, linkedBundle))
	require.ErrorContains(t, requireRealDirectory(linkedBundle, "SAGE.app"), "not a link")
}

func TestRequireRealRegularFileRejectsNonExecutableLeaf(t *testing.T) {
	leaf := filepath.Join(t.TempDir(), "sage-tray")
	require.NoError(t, os.WriteFile(leaf, []byte("signed-looking leaf"), 0644))
	require.ErrorContains(t, requireRealRegularFile(leaf, "SAGE executable"), "not executable")
}

func TestSyncAppBundleTreeRejectsSpecialFiles(t *testing.T) {
	root := t.TempDir()
	fifo := filepath.Join(root, "unexpected-fifo")
	require.NoError(t, unix.Mkfifo(fifo, 0600))
	require.ErrorContains(t, syncAppBundleTree(root), "unsupported special file")
}

func TestVerifySignedSAGEAppRejectsCryptographicallyInvalidBundle(t *testing.T) {
	appPath := filepath.Join(t.TempDir(), "SAGE.app")
	execPath := writeFakeAppBundle(t, appPath, "v11.7.2")
	require.NoError(t, os.WriteFile(filepath.Join(appPath, "Contents", "Info.plist"), []byte(`<?xml version="1.0" encoding="UTF-8"?>
<plist version="1.0"><dict>
<key>CFBundleIdentifier</key><string>com.sage.brain</string>
<key>CFBundleExecutable</key><string>sage-gui</string>
<key>CFBundlePackageType</key><string>APPL</string>
</dict></plist>`), 0644))
	out, err := exec.Command("/usr/bin/codesign", "--force", "--deep", "--sign", "-", appPath).CombinedOutput() // #nosec G204 -- test-owned path
	require.NoError(t, err, string(out))
	require.NoError(t, os.WriteFile(execPath, []byte("#!/bin/sh\necho tampered\n"), 0755))

	err = verifySignedSAGEApp(context.Background(), appPath)
	require.ErrorContains(t, err, "code signature is invalid")
}

func TestPendingAppBundleInstallAndRollback(t *testing.T) {
	root := t.TempDir()
	destination := filepath.Join(root, "SAGE.app")
	execPath := writeFakeAppBundle(t, destination, "v11.7.1")
	stageDir := filepath.Join(root, "stage")
	stagedBundle := filepath.Join(stageDir, "SAGE.app")
	writeFakeAppBundle(t, stagedBundle, "v11.7.2")

	require.NoError(t, installPendingAppBundleWithVerifier(execPath, stagedBundle, "v11.7.2", "v11.7.1", nil, nil))
	require.Equal(t, "v11.7.2", PendingUpdateVersion(execPath))
	markerData, err := os.ReadFile(platformPendingUpdateMarker(execPath))
	require.NoError(t, err)
	require.Equal(t, pendingUpdateRecord{Version: "v11.7.2", RollbackVersion: "v11.7.1"}, decodePendingUpdateRecord(markerData))
	newData, err := os.ReadFile(execPath)
	require.NoError(t, err)
	require.Contains(t, string(newData), "v11.7.2")
	require.FileExists(t, filepath.Join(destination+".update-old", "Contents", "MacOS", "sage-gui"))
	backupInfo, err := os.Stat(filepath.Join(destination+".update-old", "Contents", "MacOS", "sage-gui"))
	require.NoError(t, err)

	handled, rolledBack, err := rollbackPendingAppBundleWithVerifier(execPath, nil)
	require.NoError(t, err)
	require.True(t, handled)
	require.True(t, rolledBack)
	oldData, err := os.ReadFile(execPath)
	require.NoError(t, err)
	require.Contains(t, string(oldData), "v11.7.1")
	restoredInfo, err := os.Stat(execPath)
	require.NoError(t, err)
	require.False(t, os.SameFile(backupInfo, restoredInfo),
		"rollback must copy to a fresh final-path inode instead of moving a previously inspected vnode")
	require.Empty(t, PendingUpdateVersion(execPath))
}

func TestNativeShellPendingAppBundleInstallAndRollback(t *testing.T) {
	root := t.TempDir()
	destination := filepath.Join(root, "SAGE.app")
	execPath := writeFakeNativeShellAppBundle(t, destination, "12.0.0")
	stagedBundle := filepath.Join(root, "stage", "SAGE.app")
	writeFakeNativeShellAppBundle(t, stagedBundle, "12.0.1")
	verifyVersion := func(appPath, expectedVersion string) error {
		paths, err := macOSBundleAt(appPath)
		if err != nil {
			return err
		}
		got := DiskBinaryVersion(context.Background(), paths.Daemon)
		if got != expectedVersion {
			return fmt.Errorf("bundle reports %s, expected %s", got, expectedVersion)
		}
		return nil
	}

	require.NoError(t, installPendingAppBundleWithVerifier(
		execPath,
		stagedBundle,
		"12.0.1",
		"12.0.0",
		func(appPath string) error { return verifyVersion(appPath, "12.0.1") },
		func(appPath string) error { return verifyVersion(appPath, "12.0.0") },
	))
	require.Equal(t, "12.0.1", PendingUpdateVersion(execPath))
	require.FileExists(t, destination+".update-pending")
	require.FileExists(t, destination+".update-old/Contents/Resources/binaries/sage-gui")
	backupInfo, err := os.Stat(destination + ".update-old/Contents/Resources/binaries/sage-gui")
	require.NoError(t, err)

	handled, rolledBack, err := rollbackPendingAppBundleWithVerifier(execPath, nil)
	require.NoError(t, err)
	require.True(t, handled)
	require.True(t, rolledBack)
	require.Equal(t, "12.0.0", DiskBinaryVersion(context.Background(), execPath))
	restoredInfo, err := os.Stat(execPath)
	require.NoError(t, err)
	require.False(t, os.SameFile(backupInfo, restoredInfo),
		"rollback must create a fresh inode at the final launch path")
	require.Empty(t, PendingUpdateVersion(execPath))
	require.NoDirExists(t, destination+".update-old")
}

func TestPendingAppInstallRejectsExistingLinkedMarkerBeforeMutation(t *testing.T) {
	root := t.TempDir()
	destination := filepath.Join(root, "SAGE.app")
	execPath := writeFakeAppBundle(t, destination, "v11.7.1")
	stagedBundle := filepath.Join(root, "stage", "SAGE.app")
	writeFakeAppBundle(t, stagedBundle, "v11.7.2")
	realMarker := filepath.Join(root, "real-marker")
	require.NoError(t, os.WriteFile(realMarker, []byte("v11.7.0\n"), 0600))
	require.NoError(t, os.Symlink(realMarker, platformPendingUpdateMarker(execPath)))

	err := installPendingAppBundleWithVerifier(execPath, stagedBundle, "v11.7.2", "v11.7.1", nil, nil)
	require.ErrorContains(t, err, "pending update marker must be a real regular file")
	require.Equal(t, "v11.7.1", DiskBinaryVersion(context.Background(), execPath))
	require.Equal(t, "v11.7.0\n", string(mustReadFile(t, realMarker)))
	require.NoDirExists(t, destination+".update-old")
}

func TestExternalUpdateHelperCleanupPreservesRecoveryOwnership(t *testing.T) {
	root := t.TempDir()
	destination := filepath.Join(root, "SAGE.app")
	execPath := writeFakeNativeShellAppBundle(t, destination, "12.0.0")
	helperPath := pendingAppExternalHelper(execPath)
	require.NoError(t, os.WriteFile(helperPath, []byte("signed helper placeholder"), 0755))

	// A readable or malformed marker still represents possible recovery state.
	markerPath := platformPendingUpdateMarker(execPath)
	require.NoError(t, writeFileAtomicDurable(markerPath, []byte(`{"version":"12.0.1"}`+"\n"), 0600))
	cleanupExternalUpdateHelperAfterFailure(execPath, helperPath)
	require.FileExists(t, helperPath)

	require.NoError(t, os.WriteFile(markerPath, nil, 0600))
	cleanupExternalUpdateHelperAfterFailure(execPath, helperPath)
	require.FileExists(t, helperPath, "an unreadable pending marker must also retain the helper")

	require.NoError(t, os.Remove(markerPath))
	cleanupExternalUpdateHelperAfterFailure(execPath, helperPath)
	require.NoFileExists(t, helperPath)
}

func TestExternalUpdateHelperRefusesToOverwritePendingRecovery(t *testing.T) {
	root := t.TempDir()
	destination := filepath.Join(root, "SAGE.app")
	execPath := writeFakeNativeShellAppBundle(t, destination, "12.0.0")
	helperPath := pendingAppExternalHelper(execPath)
	require.NoError(t, os.WriteFile(helperPath, []byte("existing recovery helper"), 0755))
	require.NoError(t, writeFileAtomicDurable(
		platformPendingUpdateMarker(execPath),
		[]byte(`{"version":"12.0.1","rollback_version":"12.0.0"}`+"\n"),
		0600,
	))
	stagedBundle := filepath.Join(root, "stage", "SAGE.app")
	stagedMacOS := filepath.Join(stagedBundle, "Contents", "MacOS")
	require.NoError(t, os.MkdirAll(stagedMacOS, 0755))
	require.NoError(t, os.WriteFile(
		filepath.Join(stagedMacOS, sageUpdateHelperName),
		[]byte("new recovery helper"),
		0755,
	))

	_, err := installExternalUpdateHelper(execPath, stagedBundle)
	require.ErrorContains(t, err, "still pending boot confirmation")
	require.Equal(t, "existing recovery helper", string(mustReadFile(t, helperPath)))

	require.NoError(t, os.Remove(platformPendingUpdateMarker(execPath)))
	installed, err := installExternalUpdateHelper(execPath, stagedBundle)
	require.NoError(t, err)
	require.Equal(t, helperPath, installed)
	require.Equal(t, "new recovery helper", string(mustReadFile(t, helperPath)))
}

func TestLegacyExecutableSiblingMarkerUsesBinaryRecoveryPath(t *testing.T) {
	root := t.TempDir()
	destination := filepath.Join(root, "SAGE.app")
	execPath := writeFakeAppBundle(t, destination, "v11.7.2")
	backupPath := execPath + ".old"
	require.NoError(t, os.WriteFile(backupPath, []byte("#!/bin/sh\nprintf 'sage-gui v11.7.1\\n'\n"), 0755))
	require.NoError(t, writeFileAtomicDurable(execPath+pendingUpdateSuffix, []byte("v11.7.2\n"), 0600))

	rolledBack, err := RollbackPendingUpdate(execPath)
	require.NoError(t, err)
	require.True(t, rolledBack)
	require.Equal(t, "v11.7.1", DiskBinaryVersion(context.Background(), execPath))
	require.NoFileExists(t, execPath+pendingUpdateSuffix)
}

func TestConfirmPendingAppUpdateRemovesExternalMarker(t *testing.T) {
	root := t.TempDir()
	destination := filepath.Join(root, "SAGE.app")
	execPath := writeFakeAppBundle(t, destination, "v11.7.1")
	stageDir := filepath.Join(root, "stage")
	stagedBundle := filepath.Join(stageDir, "SAGE.app")
	writeFakeAppBundle(t, stagedBundle, "v11.7.2")

	require.NoError(t, installPendingAppBundleWithVerifier(execPath, stagedBundle, "v11.7.2", "v11.7.1", nil, nil))
	require.NoError(t, os.WriteFile(pendingAppExternalHelper(execPath), []byte("helper"), 0755))
	require.NoError(t, MarkPendingUpdateStartup(execPath))
	require.NoError(t, ConfirmPendingUpdate(execPath))
	require.Empty(t, PendingUpdateVersion(execPath))
	require.NoDirExists(t, destination+".update-old")
	require.FileExists(t, pendingAppStartupMarker(execPath),
		"the startup proof must outlive confirmation so the detached helper cannot miss it")
	require.NoFileExists(t, pendingAppExternalHelper(execPath))
}

func TestConfirmPendingAppUpdateRetainsRollbackUntilMarkerIsCleared(t *testing.T) {
	root := t.TempDir()
	destination := filepath.Join(root, "SAGE.app")
	execPath := writeFakeAppBundle(t, destination, "v11.7.1")
	stagedBundle := filepath.Join(root, "stage", "SAGE.app")
	writeFakeAppBundle(t, stagedBundle, "v11.7.2")
	require.NoError(t, installPendingAppBundleWithVerifier(execPath, stagedBundle, "v11.7.2", "v11.7.1", nil, nil))
	backupPath := destination + ".update-old"
	require.DirExists(t, backupPath)

	require.NoError(t, os.Chmod(root, 0500))
	t.Cleanup(func() { _ = os.Chmod(root, 0700) })
	err := ConfirmPendingUpdate(execPath)
	require.ErrorContains(t, err, "clear confirmed app update marker")
	require.DirExists(t, backupPath, "marker cleanup failure must retain the only rollback app")
}

func TestPendingAppBundlePreservesVerifiedBundleBytes(t *testing.T) {
	root := t.TempDir()
	destination := filepath.Join(root, "SAGE.app")
	execPath := writeFakeAppBundle(t, destination, "v11.7.1")
	stagedBundle := filepath.Join(root, "stage", "SAGE.app")
	stagedExec := writeFakeAppBundle(t, stagedBundle, "v11.7.2")
	stagedInfo, err := os.Stat(stagedExec)
	require.NoError(t, err)
	verifiedFingerprint := fakeAppBundleFingerprint(t, stagedBundle)
	verifyCalls := 0

	require.NoError(t, installPendingAppBundleWithVerifier(execPath, stagedBundle, "v11.7.2", "v11.7.1", func(installed string) error {
		verifyCalls++
		installedInfo, statErr := os.Stat(filepath.Join(installed, "Contents", "MacOS", "sage-gui"))
		if statErr != nil {
			return statErr
		}
		if os.SameFile(stagedInfo, installedInfo) {
			return fmt.Errorf("installed bundle reused the staging vnode")
		}
		if got := fakeAppBundleFingerprint(t, installed); got != verifiedFingerprint {
			return fmt.Errorf("installed bundle differs from verified staging bundle")
		}
		return nil
	}, nil))
	require.Equal(t, 1, verifyCalls)
	require.Equal(t, verifiedFingerprint, fakeAppBundleFingerprint(t, destination))
	require.False(t, strings.HasPrefix(platformPendingUpdateMarker(execPath), destination+string(filepath.Separator)),
		"the pending marker must never be written inside the signed app bundle")

	require.NoError(t, ConfirmPendingUpdate(execPath))
	require.Equal(t, verifiedFingerprint, fakeAppBundleFingerprint(t, destination),
		"boot confirmation must not mutate the signed app bundle")
}

func TestPendingAppBundleRejectsPostVerificationMutationAndRollsBack(t *testing.T) {
	root := t.TempDir()
	destination := filepath.Join(root, "SAGE.app")
	execPath := writeFakeAppBundle(t, destination, "v11.7.1")
	oldFingerprint := fakeAppBundleFingerprint(t, destination)
	stagedBundle := filepath.Join(root, "stage", "SAGE.app")
	stagedExec := writeFakeAppBundle(t, stagedBundle, "v11.7.2")
	verifiedFingerprint := fakeAppBundleFingerprint(t, stagedBundle)

	// Simulate bytes changing after the staging verification but before the
	// atomic activation. The post-swap verifier must reject the exact path that
	// macOS would launch and restore the previous bundle.
	require.NoError(t, os.WriteFile(stagedExec, []byte("#!/bin/sh\necho tampered\n"), 0755))
	err := installPendingAppBundleWithVerifier(execPath, stagedBundle, "v11.7.2", "v11.7.1", func(installed string) error {
		if got := fakeAppBundleFingerprint(t, installed); got != verifiedFingerprint {
			return fmt.Errorf("signature changed after staging verification")
		}
		return nil
	}, func(restored string) error {
		if got := fakeAppBundleFingerprint(t, restored); got != oldFingerprint {
			return fmt.Errorf("rollback bundle differs from previous app")
		}
		return nil
	})
	require.ErrorContains(t, err, "signature changed after staging verification")
	require.ErrorContains(t, err, "previous app restored")
	require.Equal(t, oldFingerprint, fakeAppBundleFingerprint(t, destination))
	require.Empty(t, PendingUpdateVersion(execPath))
	require.NoDirExists(t, destination+".update-old")
}

func TestReconcilePreparedNativeAppAfterInterruptedSwap(t *testing.T) {
	const old, next = "12.0.0-beta.4", "12.0.0"
	prepare := func(t *testing.T) (app, daemon, marker, backup string) {
		t.Helper()
		app = filepath.Join(t.TempDir(), "SAGE.app")
		daemon = writeFakeNativeShellAppBundle(t, app, old)
		backup = app + ".update-old"
		writeFakeNativeShellAppBundle(t, backup, old)
		marker = app + pendingUpdateSuffix
		data, err := json.Marshal(pendingUpdateRecord{Version: next, RollbackVersion: "v" + old})
		require.NoError(t, err)
		require.NoError(t, writeFileAtomicDurable(marker, append(data, '\n'), 0600))
		require.NoError(t, os.WriteFile(pendingAppExternalHelper(daemon), []byte("fixture"), 0700))
		require.NoError(t, MarkPendingUpdateStartup(daemon))
		return
	}

	t.Run("old app stays in place and update can be retried", func(t *testing.T) {
		app, daemon, marker, backup := prepare(t)
		before, err := os.Stat(daemon)
		require.NoError(t, err)
		require.Error(t, ensureNoPendingAppUpdate(daemon))
		cleared, err := reconcilePreparedAppWithVerifier(daemon, old, func(current, saved macOSBundlePaths) error {
			require.Equal(t, app, current.Root)
			require.Equal(t, backup, saved.Root)
			return nil
		})
		require.NoError(t, err)
		require.True(t, cleared)
		after, err := os.Stat(daemon)
		require.NoError(t, err)
		require.True(t, os.SameFile(before, after), "reconciliation must never exchange the installed app")
		require.NoFileExists(t, marker)
		require.NoDirExists(t, backup)
		require.NoFileExists(t, pendingAppExternalHelper(daemon))
		require.NoFileExists(t, pendingAppStartupMarker(daemon))
		require.NoError(t, ensureNoPendingAppUpdate(daemon))
	})
	t.Run("production verifier refuses unsigned files", func(t *testing.T) {
		_, daemon, marker, backup := prepare(t)
		cleared, err := ReconcilePreparedPendingUpdate(daemon, old)
		require.ErrorContains(t, err, "verify installed app")
		require.False(t, cleared)
		require.FileExists(t, marker)
		require.DirExists(t, backup)
	})
	t.Run("activated app must await health confirmation", func(t *testing.T) {
		app, daemon, marker, backup := prepare(t)
		writeFakeNativeShellAppBundle(t, app, next)
		cleared, err := ReconcilePreparedPendingUpdate(daemon, next)
		require.NoError(t, err)
		require.False(t, cleared)
		require.FileExists(t, marker)
		require.DirExists(t, backup)
		require.Equal(t, next, DiskBinaryVersion(context.Background(), daemon))
	})

	for _, fault := range []string{"live updater", "mismatched running release", "unknown running release",
		"installed changed", "saved changed", "bad signature", "legacy marker", "ambiguous marker", "linked marker",
		"linked backup", "linked daemon", "linked helper", "marker exchanged during verification"} {
		t.Run(fault, func(t *testing.T) {
			app, daemon, marker, backup := prepare(t)
			running := old
			switch fault {
			case "live updater":
				guard, err := lockPreparedAppCopy(backup)
				require.NoError(t, err)
				defer func() { _ = guard.Close() }()
			case "mismatched running release":
				running = "12.0.0-beta.3"
			case "unknown running release":
				running = "dev"
			case "installed changed":
				writeFakeNativeShellAppBundle(t, app, next)
			case "saved changed":
				writeFakeNativeShellAppBundle(t, backup, "12.0.0-beta.3")
			case "legacy marker":
				require.NoError(t, os.WriteFile(marker, []byte(next+"\n"), 0600))
			case "ambiguous marker":
				require.NoError(t, os.WriteFile(marker, []byte(`{"version":"dev","version":"12.0.0","rollback_version":"12.0.0-beta.4"}`), 0600))
			case "linked marker", "linked backup", "linked daemon", "linked helper":
				path := map[string]string{"linked marker": marker, "linked backup": backup, "linked daemon": daemon, "linked helper": pendingAppExternalHelper(daemon)}[fault]
				require.NoError(t, os.Rename(path, path+".original"))
				require.NoError(t, os.Symlink(path+".original", path))
			}
			cleared, err := reconcilePreparedAppWithVerifier(daemon, running, func(_, _ macOSBundlePaths) error {
				switch fault {
				case "bad signature":
					return errors.New("untrusted recovery copy")
				case "marker exchanged during verification":
					data, err := os.ReadFile(marker)
					require.NoError(t, err)
					return writeFileAtomicDurable(marker, data, 0600)
				}
				return nil
			})
			if fault != "legacy marker" {
				require.Error(t, err)
			}
			require.False(t, cleared)
			require.FileExists(t, marker)
			if fault == "linked backup" {
				target, err := os.Readlink(backup)
				require.NoError(t, err)
				require.Equal(t, backup+".original", target)
				require.DirExists(t, target)
			} else {
				require.DirExists(t, backup)
			}
			require.FileExists(t, daemon)
			require.FileExists(t, pendingAppExternalHelper(daemon))
		})
	}
}

func TestPreparedDaemonIdentityChecksRunningAndSavedCode(t *testing.T) {
	// Use this go test executable and a private, differently ad-hoc signed
	// copy. No installed SAGE app or production signing identity is needed.
	self, err := os.Executable()
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	other := filepath.Join(t.TempDir(), "other")
	require.NoError(t, copyFileDurable(self, other, 0o755))
	require.NoError(t, verifyPreparedCodeIdentity(ctx, self, other, true))
	output, err := exec.CommandContext(ctx, "/usr/bin/codesign", "--force", "--sign", "-", "--identifier", "dev.sage.fixture", other).CombinedOutput()
	require.NoError(t, err, string(output))
	require.ErrorContains(t, verifyPreparedCodeIdentity(ctx, self, other, true), "does not match installed code")
	require.ErrorContains(t, verifyPreparedCodeIdentity(ctx, other, other, true), "does not match installed code")
	require.NoError(t, verifyPreparedCodeIdentity(ctx, other, other, false))
	require.ErrorContains(t, verifyPreparedCodeIdentity(ctx, self, other, false), "does not match installed code")
}

func TestPreparedPendingAppUpdateDoesNotRollForwardDuringRecovery(t *testing.T) {
	root := t.TempDir()
	destination := filepath.Join(root, "SAGE.app")
	execPath := writeFakeAppBundle(t, destination, "v11.7.1")
	backupPath := destination + ".update-old"
	writeFakeAppBundle(t, backupPath, "v11.7.1")
	require.NoError(t, writeFileAtomicDurable(platformPendingUpdateMarker(execPath), []byte("v11.7.2\n"), 0600))

	handled, rolledBack, err := rollbackPendingAppBundleWithVerifier(execPath, nil)
	require.NoError(t, err)
	require.True(t, handled)
	require.False(t, rolledBack)
	require.Empty(t, PendingUpdateVersion(execPath))
	require.NoDirExists(t, backupPath)
	require.Equal(t, "v11.7.1", DiskBinaryVersion(context.Background(), execPath))
}

func TestPreparedPendingAppUpdateDoesNotHideMarkerCleanupFailure(t *testing.T) {
	root := t.TempDir()
	destination := filepath.Join(root, "SAGE.app")
	execPath := writeFakeAppBundle(t, destination, "v11.7.1")
	backupPath := destination + ".update-old"
	writeFakeAppBundle(t, backupPath, "v11.7.2")
	markerPath := platformPendingUpdateMarker(execPath)
	require.NoError(t, os.MkdirAll(markerPath, 0700))
	require.NoError(t, os.WriteFile(filepath.Join(markerPath, "blocked"), []byte("v11.7.2\n"), 0600))

	handled, rolledBack, err := rollbackPendingAppBundleWithVerifier(execPath, nil)
	require.ErrorContains(t, err, "marker must be a real regular file")
	require.True(t, handled)
	require.False(t, rolledBack)
	require.DirExists(t, backupPath, "cleanup failure must retain the recovery bundle for the next boot")
	require.DirExists(t, markerPath, "cleanup failure must remain visible instead of being reported as success")
	require.Equal(t, "v11.7.1", DiskBinaryVersion(context.Background(), execPath))
}

func TestPendingAppRecoveryRestoresWhenActivatedBinaryCannotReportVersion(t *testing.T) {
	root := t.TempDir()
	destination := filepath.Join(root, "SAGE.app")
	execPath := writeFakeAppBundle(t, destination, "v11.7.1")
	stagedBundle := filepath.Join(root, "stage", "SAGE.app")
	writeFakeAppBundle(t, stagedBundle, "v11.7.2")
	require.NoError(t, installPendingAppBundleWithVerifier(execPath, stagedBundle, "v11.7.2", "v11.7.1", nil, nil))

	// Model the exact recovery case: the new app reached its final path, but its
	// executable cannot launch, so DiskBinaryVersion returns empty.
	require.NoError(t, os.Chmod(execPath, 0644))
	verifyOld := func(appPath string) error {
		got := DiskBinaryVersion(context.Background(), filepath.Join(appPath, "Contents", "MacOS", "sage-gui"))
		if got != "v11.7.1" {
			return fmt.Errorf("rollback app reports %s", got)
		}
		return nil
	}
	handled, rolledBack, err := rollbackPendingAppBundleWithVerifier(execPath, verifyOld)
	require.NoError(t, err)
	require.True(t, handled)
	require.True(t, rolledBack)
	require.Equal(t, "v11.7.1", DiskBinaryVersion(context.Background(), execPath))
	require.Empty(t, PendingUpdateVersion(execPath))
	require.NoDirExists(t, destination+".update-old")
}

func TestPendingAppRecoveryRejectsLinkedRollbackBundle(t *testing.T) {
	root := t.TempDir()
	destination := filepath.Join(root, "SAGE.app")
	execPath := writeFakeAppBundle(t, destination, "v11.7.2")
	realBackup := filepath.Join(root, "real-backup", "SAGE.app")
	writeFakeAppBundle(t, realBackup, "v11.7.1")
	require.NoError(t, os.Symlink(realBackup, destination+".update-old"))
	require.NoError(t, writeFileAtomicDurable(platformPendingUpdateMarker(execPath), []byte("v11.7.2\n"), 0600))

	handled, rolledBack, err := rollbackPendingAppBundleWithVerifier(execPath, nil)
	require.ErrorContains(t, err, "must be a real directory")
	require.True(t, handled)
	require.False(t, rolledBack)
	require.FileExists(t, platformPendingUpdateMarker(execPath))
	require.Equal(t, "v11.7.2", DiskBinaryVersion(context.Background(), execPath))
}

func TestPendingAppRecoveryRejectsLinkedMarker(t *testing.T) {
	root := t.TempDir()
	destination := filepath.Join(root, "SAGE.app")
	execPath := writeFakeAppBundle(t, destination, "v11.7.2")
	writeFakeAppBundle(t, destination+".update-old", "v11.7.1")
	realMarker := filepath.Join(root, "marker")
	require.NoError(t, os.WriteFile(realMarker, []byte("v11.7.2\n"), 0600))
	require.NoError(t, os.Symlink(realMarker, platformPendingUpdateMarker(execPath)))

	handled, rolledBack, err := rollbackPendingAppBundleWithVerifier(execPath, nil)
	require.ErrorContains(t, err, "marker must be a real regular file")
	require.True(t, handled)
	require.False(t, rolledBack)
	require.DirExists(t, destination+".update-old")
}

func TestActivationFailureRetainsRecoveryStateWhenRollbackCopyIsInvalid(t *testing.T) {
	root := t.TempDir()
	destination := filepath.Join(root, "SAGE.app")
	execPath := writeFakeAppBundle(t, destination, "v11.7.1")
	stagedBundle := filepath.Join(root, "stage", "SAGE.app")
	writeFakeAppBundle(t, stagedBundle, "v11.7.2")
	backupPath := destination + ".update-old"

	err := installPendingAppBundleWithVerifier(execPath, stagedBundle, "v11.7.2", "v11.7.1", func(string) error {
		backupExec := filepath.Join(backupPath, "Contents", "MacOS", "sage-gui")
		if writeErr := os.WriteFile(backupExec, []byte("corrupt rollback\n"), 0755); writeErr != nil {
			return writeErr
		}
		return fmt.Errorf("activated app rejected")
	}, func(appPath string) error {
		if got := DiskBinaryVersion(context.Background(), filepath.Join(appPath, "Contents", "MacOS", "sage-gui")); got != "v11.7.1" {
			return fmt.Errorf("rollback app reports %s", got)
		}
		return nil
	})
	require.ErrorContains(t, err, "verify app rollback bundle")
	require.Equal(t, "v11.7.2", DiskBinaryVersion(context.Background(), execPath),
		"an invalid rollback bundle must not replace the activated destination")
	require.Equal(t, "v11.7.2", PendingUpdateVersion(execPath),
		"failed recovery must remain pending and visible")
	require.DirExists(t, backupPath, "failed recovery evidence must be retained")
}

func TestPendingAppRecoveryBindsRollbackToCapturedVersion(t *testing.T) {
	root := t.TempDir()
	destination := filepath.Join(root, "SAGE.app")
	execPath := writeFakeAppBundle(t, destination, "v11.7.1")
	stagedBundle := filepath.Join(root, "stage", "SAGE.app")
	writeFakeAppBundle(t, stagedBundle, "v11.7.2")
	// Model a corrupted/tampered recovery manifest. A signed-looking runnable
	// bundle is not sufficient; it must be the exact version captured at install.
	require.NoError(t, installPendingAppBundleWithVerifier(execPath, stagedBundle, "v11.7.2", "v11.7.0", nil, nil))

	handled, rolledBack, err := rollbackPendingAppBundleWithVerifier(execPath, nil)
	require.ErrorContains(t, err, "app rollback bundle reports v11.7.1, expected v11.7.0")
	require.True(t, handled)
	require.False(t, rolledBack)
	require.Equal(t, "v11.7.2", DiskBinaryVersion(context.Background(), execPath))
	require.Equal(t, "v11.7.2", PendingUpdateVersion(execPath))
	require.DirExists(t, destination+".update-old")
}

func TestPreparedPendingAppRecoveryRequiresCapturedInstalledVersion(t *testing.T) {
	root := t.TempDir()
	destination := filepath.Join(root, "SAGE.app")
	execPath := writeFakeAppBundle(t, destination, "v11.6.9")
	writeFakeAppBundle(t, destination+".update-old", "v11.7.1")
	marker, err := json.Marshal(pendingUpdateRecord{Version: "v11.7.2", RollbackVersion: "v11.7.1"})
	require.NoError(t, err)
	require.NoError(t, writeFileAtomicDurable(platformPendingUpdateMarker(execPath), append(marker, '\n'), 0600))

	handled, rolledBack, err := rollbackPendingAppBundleWithVerifier(execPath, nil)
	require.ErrorContains(t, err, "expected either v11.7.2 or rollback v11.7.1")
	require.True(t, handled)
	require.False(t, rolledBack)
	require.Equal(t, "v11.6.9", DiskBinaryVersion(context.Background(), execPath))
	require.FileExists(t, platformPendingUpdateMarker(execPath))
	require.DirExists(t, destination+".update-old")
}

func TestDecodePendingUpdateRecordRejectsMalformedStructuredMarker(t *testing.T) {
	require.Empty(t, decodePendingUpdateRecord([]byte(`{"version":`)).Version)
	require.Equal(t, pendingUpdateRecord{Version: "v11.16.4"}, decodePendingUpdateRecord([]byte("v11.16.4\n")))
}

func TestValidateMacOSMinimumSystemVersion(t *testing.T) {
	require.NoError(t, validateMacOSMinimumSystemVersion("26.0", "26.0"))
	require.NoError(t, validateMacOSMinimumSystemVersion("26.1.2", "26.0"))
	require.NoError(t, validateMacOSMinimumSystemVersion("26", "26.0"))
	require.NoError(t, validateMacOSMinimumSystemVersion("15.7.2", ""))
	err := validateMacOSMinimumSystemVersion("15.7.2", "26.0")
	require.ErrorContains(t, err, "requires macOS 26.0 or later")
	require.ErrorContains(t, err, "running macOS 15.7.2")
	err = validateMacOSMinimumSystemVersion("26.0", "26.1")
	require.ErrorContains(t, err, "requires macOS 26.1 or later")
}

func TestReadMacOSBundleMinimumSystemVersion(t *testing.T) {
	root := t.TempDir()
	bundle := filepath.Join(root, "SAGE.app")
	contentsDir := filepath.Join(bundle, "Contents")
	require.NoError(t, os.MkdirAll(contentsDir, 0755))

	// Absent Info.plist returns empty (no floor).
	minVer, err := readMacOSBundleMinimumSystemVersion(context.Background(), bundle)
	require.NoError(t, err)
	require.Empty(t, minVer)

	// XML Info.plist with LSMinimumSystemVersion.
	plist := `<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
	<key>CFBundleIdentifier</key>
	<string>com.sage.brain</string>
	<key>LSMinimumSystemVersion</key>
	<string>26.0</string>
</dict>
</plist>`
	require.NoError(t, os.WriteFile(filepath.Join(contentsDir, "Info.plist"), []byte(plist), 0644))
	minVer, err = readMacOSBundleMinimumSystemVersion(context.Background(), bundle)
	require.NoError(t, err)
	require.Equal(t, "26.0", minVer)
}
