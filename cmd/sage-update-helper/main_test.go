//go:build darwin

package main

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/l33tdawg/sage/internal/updateprocess"
	"github.com/stretchr/testify/require"
)

func TestBundleForExecutableRequiresExactSAGEAppLayout(t *testing.T) {
	for _, valid := range []string{
		filepath.Join("/Applications", "SAGE.app", "Contents", "MacOS", "sage-gui"),
		filepath.Join("/Applications", "SAGE.app", "Contents", "Resources", "binaries", "sage-gui"),
	} {
		bundle, ok := bundleForExecutable(valid)
		require.True(t, ok, valid)
		require.Equal(t, filepath.Join("/Applications", "SAGE.app"), bundle)
	}

	for _, invalid := range []string{
		filepath.Join("/Applications", "SAGE", "Contents", "MacOS", "sage-gui"),
		filepath.Join("/Applications", "SAGE.app", "Contents", "MacOS", "other"),
		filepath.Join("/Applications", "SAGE.app", "Contents", "Resources", "binaries", "other"),
		filepath.Join("/Applications", "SAGE.app", "Contents", "MacOS", "sage-shell"),
		filepath.Join("/tmp", "sage-gui"),
	} {
		_, ok := bundleForExecutable(invalid)
		require.False(t, ok, invalid)
	}
}

func TestUpdaterStillRunningBindsNumericPIDToStartIdentity(t *testing.T) {
	expected := updateprocess.Identity{Sec: 100, Usec: 200}
	columns := []struct {
		name   string
		lookup updateprocess.LookupFunc
		alive  bool
		want   error
	}{
		{
			name: "same process",
			lookup: func(int) (updateprocess.Identity, error) {
				return expected, nil
			},
			alive: true,
		},
		{
			name: "reused pid",
			lookup: func(int) (updateprocess.Identity, error) {
				return updateprocess.Identity{Sec: 101, Usec: 200}, nil
			},
			alive: false,
		},
		{
			name: "exited",
			lookup: func(int) (updateprocess.Identity, error) {
				return updateprocess.Identity{}, updateprocess.ErrGone
			},
			alive: false,
		},
		{
			name: "lookup failure",
			lookup: func(int) (updateprocess.Identity, error) {
				return updateprocess.Identity{}, errors.New("sysctl failed")
			},
			want: errors.New("sysctl failed"),
		},
	}
	for _, column := range columns {
		t.Run(column.name, func(t *testing.T) {
			alive, err := updaterStillRunning(42, expected, column.lookup)
			if column.want != nil {
				require.ErrorContains(t, err, column.want.Error())
				return
			}
			require.NoError(t, err)
			require.Equal(t, column.alive, alive)
		})
	}
}

func TestWatcherRollsBackWhenPIDWasReusedWithoutStartupMarker(t *testing.T) {
	expected := updateprocess.Identity{Sec: 100, Usec: 200}
	clock := time.Unix(1_000, 0)
	var rollbackPath, relaunchPath string
	watcher := updateWatcher{
		pid:           42,
		execPath:      "/Applications/SAGE.app/Contents/MacOS/sage-gui",
		bundle:        "/Applications/SAGE.app",
		startupMarker: "/Applications/SAGE.app.update-started",
		expected:      &expected,
		grace:         time.Second,
		poll:          250 * time.Millisecond,
		lookup: func(int) (updateprocess.Identity, error) {
			return updateprocess.Identity{Sec: 101, Usec: 200}, nil
		},
		rollback: func(path string) (bool, error) {
			rollbackPath = path
			return true, nil
		},
		relaunch: func(path string) error {
			relaunchPath = path
			return nil
		},
		startupExists: func(string) (bool, error) { return false, nil },
		sleep:         func(duration time.Duration) { clock = clock.Add(duration) },
		now:           func() time.Time { return clock },
	}
	require.NoError(t, watcher.run())
	require.Equal(t, watcher.execPath, rollbackPath)
	require.Equal(t, watcher.bundle, relaunchPath)
}

func TestWatcherExitsWhenReplacementStartupMarkerAppears(t *testing.T) {
	expected := updateprocess.Identity{Sec: 100, Usec: 200}
	rollbackCalls := 0
	watcher := updateWatcher{
		pid:           42,
		execPath:      "/Applications/SAGE.app/Contents/MacOS/sage-gui",
		bundle:        "/Applications/SAGE.app",
		startupMarker: "/Applications/SAGE.app.update-started",
		expected:      &expected,
		grace:         time.Second,
		poll:          time.Second,
		lookup: func(int) (updateprocess.Identity, error) {
			return updateprocess.Identity{}, updateprocess.ErrGone
		},
		rollback: func(string) (bool, error) {
			rollbackCalls++
			return true, nil
		},
		relaunch:      func(string) error { return nil },
		startupExists: func(string) (bool, error) { return true, nil },
		sleep:         func(time.Duration) {},
		now:           time.Now,
	}
	require.NoError(t, watcher.run())
	require.Zero(t, rollbackCalls)
}

func TestWatcherExitsWhenInPlaceExecKeepsPIDAndWritesStartupMarker(t *testing.T) {
	expected := updateprocess.Identity{Sec: 100, Usec: 200}
	lookupCalls := 0
	rollbackCalls := 0
	watcher := updateWatcher{
		pid:           42,
		execPath:      "/Applications/SAGE.app/Contents/MacOS/sage-gui",
		bundle:        "/Applications/SAGE.app",
		startupMarker: "/Applications/SAGE.app.update-started",
		expected:      &expected,
		grace:         time.Second,
		poll:          time.Second,
		lookup: func(int) (updateprocess.Identity, error) {
			lookupCalls++
			return expected, nil
		},
		rollback: func(string) (bool, error) {
			rollbackCalls++
			return true, nil
		},
		relaunch:      func(string) error { return nil },
		startupExists: func(string) (bool, error) { return true, nil },
		sleep:         func(time.Duration) {},
		now:           time.Now,
	}
	require.NoError(t, watcher.run())
	require.Zero(t, lookupCalls, "a confirmed startup marker must stop observation before PID liveness")
	require.Zero(t, rollbackCalls)
}

func TestWatcherWaitsForLiveUpdaterThenHandsOff(t *testing.T) {
	expected := updateprocess.Identity{Sec: 100, Usec: 200}
	lookupCalls := 0
	sleepCalls := 0
	startupChecks := 0
	rollbackCalls := 0
	watcher := updateWatcher{
		pid:           42,
		execPath:      "/Applications/SAGE.app/Contents/MacOS/sage-gui",
		bundle:        "/Applications/SAGE.app",
		startupMarker: "/Applications/SAGE.app.update-started",
		expected:      &expected,
		grace:         time.Second,
		poll:          250 * time.Millisecond,
		lookup: func(int) (updateprocess.Identity, error) {
			lookupCalls++
			return expected, nil
		},
		rollback: func(string) (bool, error) {
			rollbackCalls++
			return true, nil
		},
		relaunch: func(string) error { return nil },
		startupExists: func(string) (bool, error) {
			startupChecks++
			return startupChecks > 1, nil
		},
		sleep: func(time.Duration) { sleepCalls++ },
		now:   time.Now,
	}
	require.NoError(t, watcher.run())
	require.Equal(t, 1, lookupCalls)
	require.Equal(t, 1, sleepCalls)
	require.Zero(t, rollbackCalls)
}

func TestStartupMarkerOnlyChecksItsExactPath(t *testing.T) {
	dir := t.TempDir()
	marker := filepath.Join(dir, "SAGE.app.update-started")
	exists, err := startupMarkerExists(marker)
	require.NoError(t, err)
	require.False(t, exists)
	require.NoError(t, os.WriteFile(marker, []byte("12.0.1\n"), 0600))
	exists, err = startupMarkerExists(marker)
	require.NoError(t, err)
	require.True(t, exists)
}
