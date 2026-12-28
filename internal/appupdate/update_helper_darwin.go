//go:build darwin

package appupdate

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"

	"github.com/l33tdawg/sage/internal/updateprocess"
)

const sageUpdateHelperName = "sage-update-helper"

func pendingAppStartupMarker(execPath string) string {
	bundle := macOSAppBundleForExecutable(execPath)
	if bundle == "" {
		return execPath + ".update-started"
	}
	return bundle + ".update-started"
}

func pendingAppExternalHelper(execPath string) string {
	bundle := macOSAppBundleForExecutable(execPath)
	if bundle == "" {
		return execPath + ".update-helper"
	}
	return bundle + ".update-helper"
}

func markPendingUpdateStartup(execPath string) error {
	version, path, expected := pendingUpdateSnapshot(execPath)
	if version == "" {
		return nil
	}
	if path != execPath+pendingUpdateSuffix {
		pending, err := OpenPendingAppRecovery(execPath)
		if err != nil {
			return fmt.Errorf("bind pending app startup: %w", err)
		}
		defer func() { _ = pending.Close() }()
		if err = pending.lock(); err != nil {
			return err
		}
		if !samePendingMarker(pending.info, expected) {
			return errAppRecoverySuperseded
		}
	}
	return writeFileAtomicDurable(pendingAppStartupMarker(execPath), []byte(version+"\n"), 0600)
}

func pendingUpdateHelperArgs(pid int, execPath string, identity updateprocess.Identity) []string {
	return []string{
		"watch",
		"--pid", strconv.Itoa(pid),
		"--exec", execPath,
		"--pid-start", identity.String(),
	}
}

func platformStartPendingUpdateRecovery(execPath string) (func(), func(), error) {
	if PendingUpdateVersion(execPath) == "" || macOSAppBundleForExecutable(execPath) == "" {
		return func() {}, func() {}, nil
	}
	helperPath := pendingAppExternalHelper(execPath)
	if _, err := requireUpdateBinaryFile(helperPath, "external update recovery helper"); err != nil {
		return nil, nil, err
	}
	if err := verifySignedSAGELeaf(context.Background(), helperPath, sageUpdateHelperName); err != nil {
		return nil, nil, fmt.Errorf("verify external update recovery helper: %w", err)
	}
	updaterPID := os.Getpid()
	updaterIdentity, err := updateprocess.ForPID(updaterPID)
	if err != nil {
		return nil, nil, fmt.Errorf("record updater process start identity: %w", err)
	}
	// A retry must never erase another profile's startup proof for this
	// attempt. The installer retires old proofs before publishing the marker.
	if _, err := os.Lstat(pendingAppStartupMarker(execPath)); err == nil {
		return func() {}, func() {}, nil
	} else if !os.IsNotExist(err) {
		return nil, nil, fmt.Errorf("inspect update startup guard: %w", err)
	}
	// Deliberately not exec.CommandContext: the helper is setsid-detached so it
	// survives the node it is about to replace. A context here would cancel the
	// updater at exactly the moment it must keep running.
	//nolint:noctx // setsid-detached helper must survive the node it replaces
	cmd := exec.Command( // #nosec G204 -- exact updater-owned signed helper and executable
		helperPath,
		pendingUpdateHelperArgs(updaterPID, execPath, updaterIdentity)...,
	)
	cmd.Dir = filepath.Dir(helperPath)
	cmd.Stdin, cmd.Stdout, cmd.Stderr = nil, nil, nil
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := cmd.Start(); err != nil {
		return nil, nil, fmt.Errorf("start external update recovery helper: %w", err)
	}
	var finish sync.Once
	commit := func() {
		finish.Do(func() { _ = cmd.Process.Release() })
	}
	abort := func() {
		finish.Do(func() {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		})
	}
	return commit, abort, nil
}
