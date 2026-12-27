//go:build darwin

// sage-update-helper is a separately signed, outside-the-app recovery owner.
// It restores the preserved app only when exec never entered the replacement
// binary. Once replacement startup is observed, downgrade is permanently off.
package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/l33tdawg/sage/internal/appupdate"
	"github.com/l33tdawg/sage/internal/updateprocess"
)

const replacementStartupGrace = 30 * time.Second
const helperPollInterval = 250 * time.Millisecond

type updateWatcher struct {
	pid           int
	execPath      string
	bundle        string
	startupMarker string
	expected      *updateprocess.Identity
	grace         time.Duration
	poll          time.Duration
	lookup        updateprocess.LookupFunc
	rollback      func(string) (bool, error)
	relaunch      func(string) error
	startupExists func(string) (bool, error)
	sleep         func(time.Duration)
	now           func() time.Time
}

func main() {
	if len(os.Args) < 2 || os.Args[1] != "watch" {
		fmt.Fprintln(os.Stderr, "usage: sage-update-helper watch --pid PID --exec PATH [--pid-start SEC:USEC]")
		os.Exit(2)
	}
	flags := flag.NewFlagSet("watch", flag.ContinueOnError)
	pid := flags.Int("pid", 0, "process ID being replaced")
	execPath := flags.String("exec", "", "installed sage-gui path")
	pidStart := flags.String("pid-start", "", "updater process start identity SEC:USEC")
	if err := flags.Parse(os.Args[2:]); err != nil || *pid < 2 || *execPath == "" || !filepath.IsAbs(*execPath) {
		os.Exit(2)
	}
	// Derive from the exact canonical bundle layout rather than accepting an
	// arbitrary deletion/rollback target from the command line.
	bundle, ok := bundleForExecutable(*execPath)
	if !ok {
		os.Exit(2)
	}
	var expected *updateprocess.Identity
	if *pidStart != "" {
		identity, err := updateprocess.Parse(*pidStart)
		if err != nil {
			os.Exit(2)
		}
		expected = &identity
	} else {
		// Older updaters do not pass --pid-start. Preserve that invocation while
		// checking identity from the helper's first observation onward.
		identity, err := updateprocess.Lookup(*pid)
		if err == nil {
			expected = &identity
		} else if !errors.Is(err, updateprocess.ErrGone) {
			os.Exit(1)
		}
	}
	recovery, err := appupdate.OpenPendingAppRecovery(*execPath)
	if os.IsNotExist(err) {
		return // Confirmation already retired this attempt.
	}
	if err != nil {
		os.Exit(1)
	}
	defer func() { _ = recovery.Close() }()
	startupMarker := bundle + ".update-started"
	watcher := updateWatcher{
		pid:           *pid,
		execPath:      filepath.Clean(*execPath),
		bundle:        bundle,
		startupMarker: startupMarker,
		expected:      expected,
		grace:         replacementStartupGrace,
		poll:          helperPollInterval,
		lookup:        updateprocess.Lookup,
		rollback:      recovery.Rollback,
		relaunch: func(bundle string) error {
			// Deliberately not exec.CommandContext: this launcher must outlive the
			// caller, which is exiting precisely so the bundle can be replaced.
			// Binding it to a context would kill the relaunch mid-update.
			//nolint:noctx // must outlive the caller, which is exiting to let the bundle be replaced
			return exec.Command("/usr/bin/open", bundle).Start() // #nosec G204 -- fixed launcher and derived app path
		},
		startupExists: startupMarkerExists,
		sleep:         time.Sleep,
		now:           time.Now,
	}
	if err := watcher.run(); err != nil {
		os.Exit(1)
	}
}

func (w updateWatcher) run() error {
	for {
		exists, err := w.startupExists(w.startupMarker)
		if err != nil {
			return err
		}
		if exists {
			return nil
		}
		if w.expected != nil {
			alive, err := updaterStillRunning(w.pid, *w.expected, w.lookup)
			if err != nil {
				return fmt.Errorf("verify updater process: %w", err)
			}
			if alive {
				w.sleep(w.poll)
				continue
			}
		}
		// The replacement cannot create its startup marker until the old process
		// releases the single-instance lock and launchd/the tray starts the new app.
		// Give that normal handoff a bounded window before deciding launch failed.
		deadline := w.now().Add(w.grace)
		for {
			exists, err := w.startupExists(w.startupMarker)
			if err != nil {
				return err
			}
			if exists {
				return nil
			}
			if !w.now().Before(deadline) {
				break
			}
			w.sleep(w.poll)
		}
		rolledBack, err := w.rollback(w.execPath)
		if err != nil || !rolledBack {
			return err
		}
		return w.relaunch(w.bundle)
	}
}

func updaterStillRunning(pid int, expected updateprocess.Identity, lookup updateprocess.LookupFunc) (bool, error) {
	current, err := lookup(pid)
	if errors.Is(err, updateprocess.ErrGone) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return current == expected, nil
}

func startupMarkerExists(path string) (bool, error) {
	if _, err := os.Lstat(path); err == nil {
		return true, nil
	} else if os.IsNotExist(err) {
		return false, nil
	} else {
		return false, err
	}
}

func bundleForExecutable(execPath string) (string, bool) {
	clean := filepath.Clean(execPath)
	for bundle := filepath.Dir(clean); bundle != filepath.Dir(bundle); bundle = filepath.Dir(bundle) {
		if !strings.HasSuffix(strings.ToLower(filepath.Base(bundle)), ".app") {
			continue
		}
		rel, err := filepath.Rel(bundle, clean)
		if err != nil {
			return "", false
		}
		switch filepath.ToSlash(rel) {
		case "Contents/MacOS/sage-gui", "Contents/Resources/binaries/sage-gui":
			return bundle, true
		default:
			return "", false
		}
	}
	return "", false
}
