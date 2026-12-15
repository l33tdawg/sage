//go:build darwin

package web

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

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
		if got := diskBinaryVersion(ctx, paths.Daemon); !sameReleaseVersion(got, expectedVersion) {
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
	require.Equal(t, newVersion, diskBinaryVersion(context.Background(), execPath))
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
	require.Equal(t, oldVersion, diskBinaryVersion(context.Background(), execPath))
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
	require.Equal(t, oldVersion, diskBinaryVersion(context.Background(), execPath))
	require.NoError(t, signedRehearsalVerifier(oldVersion)(destination))
	require.NoDirExists(t, destination+".update-old")
	require.Empty(t, PendingUpdateVersion(execPath))
}
