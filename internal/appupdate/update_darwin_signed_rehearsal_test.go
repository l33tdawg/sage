//go:build darwin

package appupdate

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/l33tdawg/sage/internal/updateprocess"
	"github.com/stretchr/testify/require"
)

const (
	signedRehearsalOldAppEnv     = "SAGE_SIGNED_UPDATE_OLD_APP"
	signedRehearsalNewAppEnv     = "SAGE_SIGNED_UPDATE_NEW_APP"
	signedRehearsalOldVersionEnv = "SAGE_SIGNED_UPDATE_OLD_VERSION"
	signedRehearsalNewVersionEnv = "SAGE_SIGNED_UPDATE_NEW_VERSION"
)

func signedRehearsalApps(t *testing.T) (string, string, string, string) {
	t.Helper()
	oldApp := os.Getenv(signedRehearsalOldAppEnv)
	newApp := os.Getenv(signedRehearsalNewAppEnv)
	if oldApp == "" || newApp == "" {
		t.Skipf("set %s and %s to run signed macOS update staging rehearsal",
			signedRehearsalOldAppEnv, signedRehearsalNewAppEnv)
	}
	oldVersion := os.Getenv(signedRehearsalOldVersionEnv)
	newVersion := os.Getenv(signedRehearsalNewVersionEnv)
	if oldVersion == "" || newVersion == "" {
		t.Skipf("set %s and %s to run signed macOS update staging rehearsal",
			signedRehearsalOldVersionEnv, signedRehearsalNewVersionEnv)
	}
	for _, appPath := range []string{oldApp, newApp} {
		require.DirExists(t, appPath)
	}
	return oldApp, newApp, oldVersion, newVersion
}

func signedRehearsalVerifier(expectedVersion string) func(string) error {
	return func(appPath string) error {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := verifySignedSAGEAppCryptographic(ctx, appPath); err != nil {
			return err
		}
		paths, err := macOSBundleAt(appPath)
		if err != nil {
			return err
		}
		if got := DiskBinaryVersion(ctx, paths.Daemon); !SameReleaseVersion(got, expectedVersion) {
			return fmt.Errorf("bundle reports %s, expected %s", got, expectedVersion)
		}
		return nil
	}
}

func stageSignedRehearsalApp(t *testing.T, source, destination string) string {
	t.Helper()
	require.NoError(t, copyFreshAppBundle(source, destination))
	paths, err := macOSBundleAt(destination)
	require.NoError(t, err)
	require.Equal(t, macOSBundleLayoutNativeShell, paths.Layout)
	execPath := paths.Daemon
	require.FileExists(t, execPath)
	return execPath
}

func signedRehearsalHelperPID(t *testing.T, helperPath, execPath string) int {
	t.Helper()
	updaterPID := os.Getpid()
	deadline := time.Now().Add(5 * time.Second)
	for {
		out, err := exec.Command("/bin/ps", "-axww", "-o", "pid=,ppid=,command=").Output()
		require.NoError(t, err)
		for _, line := range strings.Split(string(out), "\n") {
			fields := strings.Fields(line)
			if len(fields) < 3 {
				continue
			}
			pid, pidErr := strconv.Atoi(fields[0])
			ppid, ppidErr := strconv.Atoi(fields[1])
			if pidErr != nil || ppidErr != nil || ppid != updaterPID {
				continue
			}
			if strings.Contains(line, helperPath+" watch ") &&
				strings.Contains(line, "--pid "+strconv.Itoa(updaterPID)+" ") &&
				strings.Contains(line, "--exec "+execPath+" ") &&
				strings.Contains(line, "--pid-start ") {
				return pid
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("signed update helper %s did not start under updater PID %d", helperPath, updaterPID)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func signedRehearsalWaitForHelperExit(t *testing.T, pid int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		_, err := updateprocess.Lookup(pid)
		if errors.Is(err, updateprocess.ErrGone) {
			return
		}
		require.NoError(t, err)
		if time.Now().After(deadline) {
			t.Fatalf("signed update helper PID %d did not exit after replacement startup", pid)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// These opt-in tests prove the production pending-update and rollback core with
// real Developer ID signatures and real native-shell bundle layouts. They use
// the cryptographic bundle verifier (not spctl), so a signed-only candidate
// without a notarization ticket can exercise the filesystem transition. They do
// not claim Gatekeeper-installed or notarized updater acceptance.
func TestSignedNativeShellPendingUpdateInstallAndRollback(t *testing.T) {
	oldApp, newApp, oldVersion, newVersion := signedRehearsalApps(t)
	root := t.TempDir()
	destination := filepath.Join(root, "Applications", "SAGE.app")
	execPath := stageSignedRehearsalApp(t, oldApp, destination)
	staged := filepath.Join(root, "staged", "SAGE.app")
	stageSignedRehearsalApp(t, newApp, staged)

	require.NoError(t, installPendingAppBundleWithVerifier(
		execPath,
		staged,
		newVersion,
		oldVersion,
		signedRehearsalVerifier(newVersion),
		signedRehearsalVerifier(oldVersion),
	))
	record, err := os.ReadFile(platformPendingUpdateMarker(execPath))
	require.NoError(t, err)
	require.Equal(t, pendingUpdateRecord{
		Version:         newVersion,
		RollbackVersion: oldVersion,
	}, decodePendingUpdateRecord(record))
	require.Equal(t, newVersion, DiskBinaryVersion(context.Background(), execPath))
	require.DirExists(t, destination+".update-old")
	require.NoError(t, signedRehearsalVerifier(newVersion)(destination))
	require.NoError(t, signedRehearsalVerifier(oldVersion)(destination+".update-old"))

	handled, rolledBack, err := rollbackPendingAppBundleWithVerifier(
		execPath,
		signedRehearsalVerifier(oldVersion),
	)
	require.NoError(t, err)
	require.True(t, handled)
	require.True(t, rolledBack)
	require.Equal(t, oldVersion, DiskBinaryVersion(context.Background(), execPath))
	require.NoError(t, signedRehearsalVerifier(oldVersion)(destination))
	require.NoDirExists(t, destination+".update-old")
	require.Empty(t, PendingUpdateVersion(execPath))
}

func TestSignedNativeShellPendingUpdateRestoresAfterActivationFailure(t *testing.T) {
	oldApp, newApp, oldVersion, newVersion := signedRehearsalApps(t)
	root := t.TempDir()
	destination := filepath.Join(root, "Applications", "SAGE.app")
	execPath := stageSignedRehearsalApp(t, oldApp, destination)
	staged := filepath.Join(root, "staged", "SAGE.app")
	stageSignedRehearsalApp(t, newApp, staged)

	err := installPendingAppBundleWithVerifier(
		execPath,
		staged,
		newVersion,
		oldVersion,
		func(appPath string) error {
			if verifyErr := signedRehearsalVerifier(newVersion)(appPath); verifyErr != nil {
				return verifyErr
			}
			return errors.New("simulated post-activation verification failure")
		},
		signedRehearsalVerifier(oldVersion),
	)
	require.ErrorContains(t, err, "simulated post-activation verification failure")
	require.ErrorContains(t, err, "previous app restored")
	require.Equal(t, oldVersion, DiskBinaryVersion(context.Background(), execPath))
	require.NoError(t, signedRehearsalVerifier(oldVersion)(destination))
	require.NoDirExists(t, destination+".update-old")
	require.Empty(t, PendingUpdateVersion(execPath))
}

func TestSignedNativeShellDetachedHelperConfirmsStartup(t *testing.T) {
	oldApp, newApp, oldVersion, newVersion := signedRehearsalApps(t)
	root := t.TempDir()
	destination := filepath.Join(root, "Applications", "SAGE.app")
	execPath := stageSignedRehearsalApp(t, oldApp, destination)
	staged := filepath.Join(root, "staged", "SAGE.app")
	stageSignedRehearsalApp(t, newApp, staged)

	helperSource := filepath.Join(staged, "Contents", "MacOS", sageUpdateHelperName)
	helperPath := pendingAppExternalHelper(execPath)
	require.NoError(t, copyFileDurable(helperSource, helperPath, 0755))
	require.NoError(t, verifySignedSAGELeaf(context.Background(), helperPath, sageHelperIdentifier))

	require.NoError(t, installPendingAppBundleWithVerifier(
		execPath,
		staged,
		newVersion,
		oldVersion,
		signedRehearsalVerifier(newVersion),
		signedRehearsalVerifier(oldVersion),
	))

	commit, abort, err := StartPendingUpdateRecovery(execPath)
	require.NoError(t, err)
	defer abort()

	helperPID := signedRehearsalHelperPID(t, helperPath, execPath)
	t.Cleanup(func() { _ = syscall.Kill(helperPID, syscall.SIGTERM) })
	commit()

	// Keep the updater alive through several helper polls. A broken start
	// identity contract would make the signed helper exit and begin rollback.
	time.Sleep(750 * time.Millisecond)
	_, err = updateprocess.Lookup(helperPID)
	require.NoError(t, err, "signed helper must keep watching its live updater")
	require.Equal(t, newVersion, DiskBinaryVersion(context.Background(), execPath))
	require.Equal(t, newVersion, PendingUpdateVersion(execPath))

	require.NoError(t, MarkPendingUpdateStartup(execPath))
	signedRehearsalWaitForHelperExit(t, helperPID)

	require.Equal(t, newVersion, DiskBinaryVersion(context.Background(), execPath))
	require.FileExists(t, platformPendingUpdateMarker(execPath))
	require.DirExists(t, destination+".update-old")

	require.NoError(t, ConfirmPendingUpdate(execPath))
	require.Empty(t, PendingUpdateVersion(execPath))
	require.NoDirExists(t, destination+".update-old")
	require.NoFileExists(t, helperPath)
	require.FileExists(t, pendingAppStartupMarker(execPath))
	require.NoError(t, signedRehearsalVerifier(newVersion)(destination))
}
