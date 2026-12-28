//go:build darwin

package appupdate

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func pendingNativeUpdate(t *testing.T) (string, string) {
	t.Helper()
	root := t.TempDir()
	app := filepath.Join(root, "SAGE.app")
	daemon := writeFakeNativeShellAppBundle(t, app, "v12.0.0-beta.3")
	next := filepath.Join(root, "stage", "SAGE.app")
	writeFakeNativeShellAppBundle(t, next, "v12.0.0-beta.4")
	require.NoError(t, installPendingAppBundleWithVerifier(daemon, next, "v12.0.0-beta.4", "v12.0.0-beta.3", nil, nil))
	return app, daemon
}

func TestPendingAppRecoveryRechecksGenerationAtCommit(t *testing.T) {
	for _, tc := range []string{"late startup", "same version new generation", "concurrent restore"} {
		t.Run(tc, func(t *testing.T) {
			app, daemon := pendingNativeUpdate(t)
			pending := platformPendingUpdateMarker(daemon)
			intervened := false
			var restored os.FileInfo
			handled, swapped, err := rollbackPendingAppBundleWithVerifier(daemon, func(path string) error {
				if path != app+".update-old" {
					return nil
				}
				intervened = true
				switch tc {
				case "late startup":
					return MarkPendingUpdateStartup(daemon)
				case "same version new generation":
					return writeFileAtomicDurable(pending, mustReadFile(t, pending), 0600)
				case "concurrent restore":
					_, success, err := rollbackPendingAppBundleWithVerifier(daemon, nil)
					require.NoError(t, err)
					require.True(t, success)
					restored, err = os.Stat(app)
					require.NoError(t, err)
				}
				return nil
			})
			require.True(t, intervened)
			require.True(t, handled)
			require.False(t, swapped, "a superseded watcher must never relaunch")
			require.NoError(t, err)
			if restored != nil {
				current, statErr := os.Stat(app)
				require.NoError(t, statErr)
				require.True(t, os.SameFile(restored, current))
				require.NoFileExists(t, pending)
				return
			}
			require.Equal(t, "v12.0.0-beta.4", DiskBinaryVersion(context.Background(), daemon))
			require.DirExists(t, app+".update-old")
			require.FileExists(t, pending)
			if tc == "late startup" {
				require.FileExists(t, pendingAppStartupMarker(daemon))
			}
		})
	}
}

func TestPendingAppRecoveryPinsWatchBeforeGracePeriod(t *testing.T) {
	app, daemon := pendingNativeUpdate(t)
	watch, err := OpenPendingAppRecovery(daemon)
	require.NoError(t, err)
	defer watch.Close()

	require.NoError(t, MarkPendingUpdateStartup(daemon))
	require.NoError(t, ConfirmPendingUpdate(daemon))
	// Retrying the same package can publish byte-identical metadata at the
	// same path. A watcher still in its grace period owns neither file.
	next := filepath.Join(filepath.Dir(app), "retry", "SAGE.app")
	writeFakeNativeShellAppBundle(t, next, "v12.0.0-beta.4")
	require.NoError(t, installPendingAppBundleWithVerifier(daemon, next, "v12.0.0-beta.4", "v12.0.0-beta.4", nil, nil))
	require.NoFileExists(t, pendingAppStartupMarker(daemon))
	swapped, err := watch.Rollback(daemon)
	require.NoError(t, err)
	require.False(t, swapped)
	require.FileExists(t, platformPendingUpdateMarker(daemon))
	require.DirExists(t, app+".update-old")
}

func TestPendingAppRecoveryExcludesStartupDuringExchange(t *testing.T) {
	app, daemon := pendingNativeUpdate(t)
	// At the final-path verifier the exchange has committed but cleanup has
	// not. A competing launch must not start serving a now-stale executable.
	checked := false
	_, swapped, err := rollbackPendingAppBundleWithVerifier(daemon, func(path string) error {
		if path == app {
			checked = true
			require.ErrorIs(t, MarkPendingUpdateStartup(daemon), unix.EWOULDBLOCK)
			require.ErrorIs(t, ConfirmPendingUpdate(daemon), unix.EWOULDBLOCK)
			require.NoFileExists(t, pendingAppStartupMarker(daemon))
			require.FileExists(t, platformPendingUpdateMarker(daemon))
		}
		return nil
	})
	require.NoError(t, err)
	require.True(t, checked)
	require.True(t, swapped)
	require.Equal(t, "v12.0.0-beta.3", DiskBinaryVersion(context.Background(), daemon))
	require.NoFileExists(t, platformPendingUpdateMarker(daemon))
}

func TestPendingAppActivationProtectsProvisionalBundle(t *testing.T) {
	app := filepath.Join(t.TempDir(), "SAGE.app")
	daemon := writeFakeNativeShellAppBundle(t, app, "v12.0.0-beta.3")
	next := filepath.Join(filepath.Dir(app), "staged", "SAGE.app")
	writeFakeNativeShellAppBundle(t, next, "v12.0.0-beta.4")
	err := installPendingAppBundleWithVerifier(daemon, next, "v12.0.0-beta.4", "v12.0.0-beta.3", func(string) error {
		// Another profile must not start serving while final-path verification
		// could still send this candidate back to the old version.
		require.ErrorIs(t, MarkPendingUpdateStartup(daemon), unix.EWOULDBLOCK)
		require.NoFileExists(t, pendingAppStartupMarker(daemon))
		return errors.New("final verification failed")
	}, nil)
	require.ErrorContains(t, err, "previous app restored")
	require.Equal(t, "v12.0.0-beta.3", DiskBinaryVersion(context.Background(), daemon))
	require.NoFileExists(t, platformPendingUpdateMarker(daemon))
}

func TestPendingAppConfirmationCannotRetireLaterAttempt(t *testing.T) {
	app, daemon := pendingNativeUpdate(t)
	require.NoError(t, MarkPendingUpdateStartup(daemon))
	version, delayed := PendingUpdateConfirmation(daemon)
	require.Equal(t, "v12.0.0-beta.4", version)
	require.NoError(t, ConfirmPendingUpdate(daemon))
	require.NoError(t, delayed(), "another profile confirmed the same generation")
	next := filepath.Join(filepath.Dir(app), "second", "SAGE.app")
	writeFakeNativeShellAppBundle(t, next, "v12.0.0-beta.5")
	require.NoError(t, installPendingAppBundleWithVerifier(daemon, next, "v12.0.0-beta.5", version, nil, nil))
	require.ErrorContains(t, delayed(), "changed during confirmation")
	require.Equal(t, "v12.0.0-beta.5", PendingUpdateVersion(daemon))
	require.DirExists(t, app+".update-old")
}
