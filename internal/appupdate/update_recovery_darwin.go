//go:build darwin

package appupdate

import (
	"errors"
	"fmt"
	"io"
	"os"

	"golang.org/x/sys/unix"
)

// PendingAppRecovery pins one bundle-sibling marker for the lifetime of a
// detached watcher. The same path and version may be reused on a later retry.
type PendingAppRecovery struct {
	marker *os.File
	info   os.FileInfo
	record pendingUpdateRecord
}

var errAppRecoverySuperseded = errors.New("app update was superseded or startup already began")

// OpenPendingAppRecovery binds the watch before waiting for the updater to
// exit, not after the handoff grace period. The caller must close the watch.
func OpenPendingAppRecovery(execPath string) (*PendingAppRecovery, error) {
	if macOSAppBundleForExecutable(execPath) == "" {
		return nil, errors.New("cannot locate installed SAGE.app")
	}
	path := platformPendingUpdateMarker(execPath)
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("pending app marker must be a real regular file")
	}
	if info.Size() <= 0 || info.Size() > 4096 {
		return nil, errors.New("pending app marker has an invalid size")
	}
	file, err := os.OpenFile(path, os.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return nil, fmt.Errorf("open pending app marker: %w", err)
	}
	opened, err := file.Stat()
	if err != nil || !os.SameFile(info, opened) {
		_ = file.Close()
		return nil, errAppRecoverySuperseded
	}
	data, err := io.ReadAll(io.LimitReader(file, 4097))
	record := decodePendingUpdateRecord(data)
	if err != nil || int64(len(data)) != info.Size() || record.Version == "" {
		_ = file.Close()
		return nil, errors.New("pending app update marker is empty or unreadable")
	}
	return &PendingAppRecovery{file, info, record}, nil
}

// Close releases the marker and any exclusive recovery lock.
func (p *PendingAppRecovery) Close() error { return p.marker.Close() }

func (p *PendingAppRecovery) current() error {
	info, err := os.Lstat(p.marker.Name())
	if err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("inspect pending app marker: %w", err)
	}
	if err != nil || !samePendingMarker(info, p.info) {
		return errAppRecoverySuperseded
	}
	return nil
}

// Startup and the final exchange are mutually exclusive across profiles.
// Never wait through a competing exchange and then serve the stale image.
func (p *PendingAppRecovery) lock() error {
	if err := unix.Flock(int(p.marker.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return fmt.Errorf("lock pending app update: %w", err)
	}
	return p.current()
}

func (p *PendingAppRecovery) canRestore(execPath string) error {
	if err := p.current(); err != nil {
		return err
	}
	if _, err := os.Lstat(pendingAppStartupMarker(execPath)); !os.IsNotExist(err) {
		if err != nil {
			return fmt.Errorf("check replacement startup: %w", err)
		}
		return errAppRecoverySuperseded
	}
	return nil
}

// Rollback restores only this watch's update. It must not fall back to
// executable-sibling binary recovery if the bundle update has disappeared.
func (p *PendingAppRecovery) Rollback(execPath string) (bool, error) {
	if platformPendingUpdateMarker(execPath) != p.marker.Name() {
		return false, errors.New("app update watch does not match executable")
	}
	return p.rollback(execPath, verifyAppForRollback)
}
