// Package appupdate owns installation, boot confirmation and rollback.
// Keep it independent of the dashboard and node: the Mac recovery helper
// links this same implementation as a standalone executable.
package appupdate

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

func SameReleaseVersion(actual, expected string) bool {
	return strings.TrimPrefix(strings.TrimSpace(actual), "v") ==
		strings.TrimPrefix(strings.TrimSpace(expected), "v")
}

// sanitizedUpdaterEnv strips SAGE_* secrets and dynamic-linker overrides from
// child version/compatibility probes run against candidate update binaries.
func sanitizedUpdaterEnv() []string {
	env := os.Environ()
	out := make([]string, 0, len(env))
	for _, kv := range env {
		upper := strings.ToUpper(kv)
		if strings.HasPrefix(upper, "SAGE_") ||
			strings.HasPrefix(upper, "LD_") ||
			strings.HasPrefix(upper, "DYLD_") {
			continue
		}
		out = append(out, kv)
	}
	return out
}

// DiskBinaryVersion runs binPath with the "version" arg and parses the version
// from its output. Returns "" on any failure — callers treat that as "unknown".
func DiskBinaryVersion(ctx context.Context, binPath string) string {
	if _, err := requireUpdateBinaryFile(binPath, "version probe binary"); err != nil {
		return ""
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	// G702: the executable is intentionally selected by the updater and was
	// just proven to be a non-symlink, bounded, executable regular file.
	cmd := exec.CommandContext(ctx, binPath, "version") //nolint:gosec
	cmd.Env = sanitizedUpdaterEnv()
	out, err := cmd.Output()
	if err != nil {
		return ""
	}
	return parseVersionOutput(string(out))
}

// DiskBinaryMaxSupportedAppVersion asks the exact replacement executable for
// its consensus compatibility ceiling. A release version alone cannot prove
// this property, so missing or malformed capability output fails closed.
func DiskBinaryMaxSupportedAppVersion(ctx context.Context, binPath string) (uint64, error) {
	if _, err := requireUpdateBinaryFile(binPath, "compatibility probe binary"); err != nil {
		return 0, err
	}
	probeCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	cmd := exec.CommandContext(probeCtx, binPath, "version") //nolint:gosec
	cmd.Env = sanitizedUpdaterEnv()
	out, err := cmd.Output()
	if err != nil {
		return 0, fmt.Errorf("run replacement compatibility probe: %w", err)
	}
	for _, field := range strings.Fields(string(out)) {
		field = strings.Trim(field, "(),")
		if !strings.HasPrefix(field, "max-app-v") {
			continue
		}
		value, parseErr := strconv.ParseUint(strings.TrimPrefix(field, "max-app-v"), 10, 64)
		if parseErr != nil || value == 0 {
			return 0, fmt.Errorf("replacement binary reported invalid app-version ceiling %q", field)
		}
		return value, nil
	}
	return 0, errors.New("replacement binary did not report its max supported app version")
}

// parseVersionOutput extracts the version from sage-gui's version line,
// e.g. "sage-gui v10.4.4 (commit abc1234, built 2026-06-11)".
// Returns "" if the output doesn't look like that.
func parseVersionOutput(out string) string {
	line := strings.TrimSpace(out)
	if idx := strings.IndexByte(line, '\n'); idx >= 0 {
		line = strings.TrimSpace(line[:idx])
	}
	fields := strings.Fields(line)
	if len(fields) < 2 || fields[0] != "sage-gui" {
		return ""
	}
	return fields[1]
}

const (
	pendingUpdateSuffix = ".update-pending"
	MaxBinarySize       = int64(500 << 20)
)

// InstallPendingBinary stages the verified executable in the destination
// directory, durably snapshots the current executable, then atomically replaces
// it. The backup remains until the replacement process proves its own boot ID
// healthy. Automatic binary downgrades are intentionally disabled after the
// chain-compatibility safety floor; the retained evidence is for prepared-state
// reconciliation and explicit operator recovery only.
func InstallPendingBinary(execPath, extractedPath, version string) error {
	if markerPath, exists, err := existingPendingUpdateMarker(execPath); err != nil {
		return fmt.Errorf("inspect pending update state: %w", err)
	} else if exists {
		pending := PendingUpdateVersion(execPath)
		if pending == "" {
			pending = "with an unreadable marker at " + markerPath
		}
		return fmt.Errorf("update %s is still pending boot confirmation", pending)
	}
	version = strings.TrimSpace(version)
	installedInfo, err := requireUpdateBinaryFile(execPath, "installed binary")
	if err != nil {
		return err
	}
	extractedInfo, err := requireUpdateBinaryFile(extractedPath, "verified update binary")
	if err != nil {
		return err
	}
	rollbackVersion := DiskBinaryVersion(context.Background(), execPath)
	if version == "" || version == "dev" || rollbackVersion == "" || rollbackVersion == "dev" {
		return fmt.Errorf("binary update requires exact pending and rollback release versions")
	}
	if stagedVersion := DiskBinaryVersion(context.Background(), extractedPath); !SameReleaseVersion(stagedVersion, version) {
		return fmt.Errorf("verified update binary reports %s, expected %s", stagedVersion, version)
	}
	dir := filepath.Dir(execPath)
	mode := installedInfo.Mode().Perm()
	staged, err := os.CreateTemp(dir, ".sage-gui-staged-*")
	if err != nil {
		return fmt.Errorf("stage beside installed binary: %w", err)
	}
	stagedPath := staged.Name()
	defer func() { _ = os.Remove(stagedPath) }()
	copyErr := copyUpdateBinaryContents(extractedPath, extractedInfo, staged, mode)
	closeStageErr := staged.Close()
	if copyErr == nil {
		copyErr = closeStageErr
	}
	if copyErr != nil {
		return fmt.Errorf("stage verified binary: %w", copyErr)
	}
	if stagedVersion := DiskBinaryVersion(context.Background(), stagedPath); !SameReleaseVersion(stagedVersion, version) {
		return fmt.Errorf("staged update binary reports %s, expected %s", stagedVersion, version)
	}

	backupPath := execPath + ".old"
	markerPath := platformPendingUpdateMarker(execPath)
	if backupInfo, statErr := os.Lstat(backupPath); statErr == nil {
		if backupInfo.Mode()&os.ModeSymlink != 0 || !backupInfo.Mode().IsRegular() {
			return fmt.Errorf("existing rollback binary must be a real regular file")
		}
		if removeErr := removeFileDurable(backupPath); removeErr != nil {
			return fmt.Errorf("remove previous rollback binary: %w", removeErr)
		}
	} else if !os.IsNotExist(statErr) {
		return fmt.Errorf("inspect previous rollback binary: %w", statErr)
	}
	if err = copyFileDurable(execPath, backupPath, mode); err != nil {
		return fmt.Errorf("preserve rollback binary: %w", err)
	}
	if backupVersion := DiskBinaryVersion(context.Background(), backupPath); !SameReleaseVersion(backupVersion, rollbackVersion) {
		// G703: backupPath is a fixed sibling of the already validated executable.
		cleanupErr := removeFileDurable(backupPath) //nolint:gosec
		return errors.Join(
			fmt.Errorf("preserved rollback binary reports %s, expected %s", backupVersion, rollbackVersion),
			cleanupErr,
		)
	}
	markerData, err := json.Marshal(pendingUpdateRecord{
		Version:         version,
		RollbackVersion: rollbackVersion,
	})
	if err != nil {
		cleanupErr := removeFileDurable(backupPath)
		return errors.Join(fmt.Errorf("encode pending update: %w", err), cleanupErr)
	}
	markerData = append(markerData, '\n')
	if err = writeFileAtomicDurable(markerPath, markerData, 0600); err != nil {
		cleanupErr := cleanupPreparedBinaryUpdate(markerPath, backupPath)
		return errors.Join(fmt.Errorf("record pending update: %w", err), cleanupErr)
	}
	if err = os.Rename(stagedPath, execPath); err != nil {
		cleanupErr := cleanupPreparedBinaryUpdate(markerPath, backupPath)
		return errors.Join(fmt.Errorf("atomically replace installed binary: %w", err), cleanupErr)
	}
	return syncDirectory(dir)
}

func requireUpdateBinaryFile(path, label string) (os.FileInfo, error) {
	// G703: callers constrain path to os.Executable-derived update paths or a
	// private os.CreateTemp result; Lstat is also a non-mutating validation step.
	info, err := os.Lstat(path) //nolint:gosec
	if err != nil {
		return nil, fmt.Errorf("%s is unavailable: %w", label, err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%s must be a real regular file, not a link", label)
	}
	if info.Size() <= 0 || info.Size() > MaxBinarySize {
		return nil, fmt.Errorf("%s has an invalid size", label)
	}
	if info.Mode().Perm()&0111 == 0 {
		return nil, fmt.Errorf("%s is not executable", label)
	}
	return info, nil
}

func copyUpdateBinaryContents(srcPath string, expectedInfo os.FileInfo, dst *os.File, mode os.FileMode) error {
	src, err := os.Open(srcPath) //nolint:gosec // G703: caller passes the path whose exact FileInfo was just Lstat-verified.
	if err != nil {
		return err
	}
	openedInfo, statErr := src.Stat()
	if statErr != nil || !openedInfo.Mode().IsRegular() || !os.SameFile(expectedInfo, openedInfo) ||
		openedInfo.Size() != expectedInfo.Size() {
		_ = src.Close()
		if statErr != nil {
			return statErr
		}
		return fmt.Errorf("source binary changed while it was being opened")
	}
	written, copyErr := io.Copy(dst, io.LimitReader(src, MaxBinarySize+1))
	closeSrcErr := src.Close()
	if copyErr == nil {
		copyErr = closeSrcErr
	}
	if copyErr == nil && written != expectedInfo.Size() {
		copyErr = fmt.Errorf("copied %d bytes, expected %d", written, expectedInfo.Size())
	}
	if copyErr == nil {
		copyErr = dst.Chmod(mode.Perm())
	}
	if copyErr == nil {
		copyErr = dst.Sync()
	}
	return copyErr
}

func removeFileDurable(path string) error {
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		return err
	}
	return syncDirectory(filepath.Dir(path))
}

// The marker is the recovery key. Make its removal durable before discarding
// the backup so a power loss can leave, at worst, an unreferenced old binary --
// never a resurrected marker whose only rollback artifact is gone.
func cleanupPreparedBinaryUpdate(markerPath, backupPath string) error {
	if err := removeFileDurable(markerPath); err != nil {
		return fmt.Errorf("clear pending update marker: %w", err)
	}
	if err := removeFileDurable(backupPath); err != nil {
		return fmt.Errorf("remove prepared rollback binary: %w", err)
	}
	return nil
}

func existingPendingUpdateMarker(execPath string) (string, bool, error) {
	paths := []string{platformPendingUpdateMarker(execPath), execPath + pendingUpdateSuffix}
	for i, path := range paths {
		if i > 0 && path == paths[0] {
			continue
		}
		info, err := os.Lstat(path)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return path, false, err
		}
		if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
			return path, true, fmt.Errorf("pending update marker must be a real regular file")
		}
		if info.Size() <= 0 || info.Size() > 4096 {
			return path, true, fmt.Errorf("pending update marker has an invalid size")
		}
		return path, true, nil
	}
	return "", false, nil
}

// ReconcilePreparedPendingUpdate runs under the node's instance lock, after
// signalling startup to any detached helper. A prepared Mac bundle needs the
// running release identity as well as the versions on disk.
func ReconcilePreparedPendingUpdate(execPath, runningVersion string) (bool, error) {
	if platformPendingUpdateMarker(execPath) != execPath+pendingUpdateSuffix {
		return reconcilePreparedPendingAppUpdate(execPath, runningVersion)
	}
	return ReconcilePreparedPendingBinaryUpdate(execPath)
}

// ReconcilePreparedPendingBinaryUpdate handles the only crash window in which
// the durable marker exists but the atomic executable rename did not happen.
// It never rolls a binary backward. Exact pending/rollback versions plus the
// preserved sibling prove that the executable at the launch path is still the
// captured old release; clearing the marker lets that intact release boot.
// App-bundle markers are handled by the macOS recovery path instead.
func ReconcilePreparedPendingBinaryUpdate(execPath string) (bool, error) {
	markerPath := platformPendingUpdateMarker(execPath)
	if markerPath != execPath+pendingUpdateSuffix {
		return false, nil
	}
	_, exists, err := existingPendingUpdateMarker(execPath)
	if err != nil || !exists {
		return false, err
	}
	data, err := os.ReadFile(markerPath) //nolint:gosec // Lstat-verified executable sibling.
	if err != nil {
		return false, fmt.Errorf("read pending update marker: %w", err)
	}
	record := decodePendingUpdateRecord(data)
	if record.Version == "" {
		return false, fmt.Errorf("pending update marker is unreadable")
	}
	// Legacy one-line markers do not contain enough evidence to distinguish a
	// prepared install from an unrelated on-disk replacement. Leave them alone.
	if record.RollbackVersion == "" {
		return false, nil
	}
	if _, err := requireUpdateBinaryFile(execPath, "installed binary"); err != nil {
		return false, err
	}
	installedVersion := DiskBinaryVersion(context.Background(), execPath)
	if SameReleaseVersion(installedVersion, record.Version) {
		return false, nil
	}
	if !SameReleaseVersion(installedVersion, record.RollbackVersion) {
		return false, fmt.Errorf(
			"installed binary reports %s; pending update expected either %s or rollback %s",
			installedVersion, record.Version, record.RollbackVersion,
		)
	}
	backupPath := execPath + ".old"
	if _, err := requireUpdateBinaryFile(backupPath, "prepared rollback binary"); err != nil {
		return false, err
	}
	if backupVersion := DiskBinaryVersion(context.Background(), backupPath); !SameReleaseVersion(backupVersion, record.RollbackVersion) {
		return false, fmt.Errorf("prepared rollback binary reports %s, expected %s", backupVersion, record.RollbackVersion)
	}
	if err := os.Remove(markerPath); err != nil {
		return false, fmt.Errorf("clear prepared update marker: %w", err)
	}
	if err := syncDirectory(filepath.Dir(execPath)); err != nil {
		return true, fmt.Errorf("prepared update cleared but directory sync failed: %w", err)
	}
	return true, nil
}

func copyUpdateBinaryToTemp(srcPath, dir, pattern string, mode os.FileMode) (string, error) {
	srcInfo, err := requireUpdateBinaryFile(srcPath, "source binary")
	if err != nil {
		return "", err
	}
	dst, err := os.CreateTemp(dir, pattern)
	if err != nil {
		return "", err
	}
	path := dst.Name()
	keep := false
	defer func() {
		if !keep {
			_ = os.Remove(path)
		}
	}()
	if err = copyUpdateBinaryContents(srcPath, srcInfo, dst, mode); err != nil {
		_ = dst.Close()
		return "", err
	}
	if err = dst.Close(); err != nil {
		return "", err
	}
	keep = true
	return path, nil
}

func copyFileDurable(srcPath, dstPath string, mode os.FileMode) error {
	srcInfo, err := requireUpdateBinaryFile(srcPath, "source binary")
	if err != nil {
		return err
	}
	dst, err := os.OpenFile(dstPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, mode) //nolint:gosec // sibling rollback path
	if err != nil {
		return err
	}
	err = copyUpdateBinaryContents(srcPath, srcInfo, dst, mode)
	closeErr := dst.Close()
	if err == nil {
		err = closeErr
	}
	if err != nil {
		cleanupErr := removeFileDurable(dstPath)
		return errors.Join(err, cleanupErr)
	}
	return err
}

func writeFileAtomicDurable(path string, data []byte, mode os.FileMode) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), ".sage-update-marker-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	defer func() { _ = os.Remove(tmpPath) }()
	if err = tmp.Chmod(mode); err == nil {
		_, err = tmp.Write(data)
	}
	if err == nil {
		err = tmp.Sync()
	}
	closeErr := tmp.Close()
	if err == nil {
		err = closeErr
	}
	if err == nil {
		err = os.Rename(tmpPath, path)
	}
	if err != nil {
		return err
	}
	return syncDirectory(filepath.Dir(path))
}

func syncDirectory(dir string) error {
	f, err := os.Open(dir) //nolint:gosec // trusted executable directory
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

// PendingUpdateVersion reports the release awaiting boot confirmation.
func PendingUpdateVersion(execPath string) string {
	version, _, _ := pendingUpdateSnapshot(execPath)
	return version
}

func pendingUpdateSnapshot(execPath string) (string, string, os.FileInfo) {
	paths := []string{platformPendingUpdateMarker(execPath), execPath + pendingUpdateSuffix}
	for i, path := range paths {
		if i > 0 && path == paths[0] {
			continue
		}
		info, err := os.Lstat(path)
		if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() ||
			info.Size() <= 0 || info.Size() > 4096 {
			continue
		}
		data, readErr := os.ReadFile(path) //nolint:gosec // Lstat-verified executable/app sibling.
		if readErr == nil {
			if version := decodePendingUpdateRecord(data).Version; version != "" {
				return version, path, info
			}
		}
	}
	return "", "", nil
}

type pendingUpdateRecord struct {
	Version         string `json:"version"`
	RollbackVersion string `json:"rollback_version,omitempty"`
}

func decodePendingUpdateRecord(data []byte) pendingUpdateRecord {
	trimmed := strings.TrimSpace(string(data))
	if trimmed == "" {
		return pendingUpdateRecord{}
	}
	var record pendingUpdateRecord
	if strings.HasPrefix(trimmed, "{") {
		if json.Unmarshal([]byte(trimmed), &record) != nil {
			return pendingUpdateRecord{}
		}
		record.Version = strings.TrimSpace(record.Version)
		record.RollbackVersion = strings.TrimSpace(record.RollbackVersion)
		return record
	}
	// Binary updates and app-bundle markers written before the structured
	// format contain only the pending version. Keep them readable, but they do
	// not gain an invented rollback identity.
	return pendingUpdateRecord{Version: trimmed}
}

// PendingUpdateConfirmation captures the attempt before the readiness probe.
// A second profile may finish it and install another update (even the same
// version) while the probe is outstanding. Never retire the new backup.
func PendingUpdateConfirmation(execPath string) (string, func() error) {
	version, path, expected := pendingUpdateSnapshot(execPath)
	return version, func() error {
		if expected == nil {
			return nil
		}
		if path != execPath+pendingUpdateSuffix {
			return confirmPendingAppBundle(execPath, expected)
		}
		// Legacy binary updates own only the executable-sibling marker.
		if err := syncDirectory(filepath.Dir(execPath)); err != nil {
			return err
		}
		current, err := os.Lstat(path)
		if os.IsNotExist(err) {
			return nil
		}
		if err != nil {
			return err
		}
		if !samePendingMarker(current, expected) {
			return fmt.Errorf("pending binary update changed during confirmation")
		}
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			return err
		}
		_ = syncDirectory(filepath.Dir(execPath))
		return nil
	}
}

func samePendingMarker(current, expected os.FileInfo) bool {
	return os.SameFile(current, expected) && current.Size() == expected.Size() && current.ModTime().Equal(expected.ModTime())
}

// ConfirmPendingUpdate removes rollback state after boot confirmation.
// Callers performing an asynchronous check should use PendingUpdateConfirmation.
func ConfirmPendingUpdate(execPath string) error {
	_, confirm := PendingUpdateConfirmation(execPath)
	return confirm()
}

// RollbackPendingUpdate atomically restores the previous executable after an
// exec or early-boot failure. It returns false when no update is pending.
func RollbackPendingUpdate(execPath string) (bool, error) {
	// App-bundle recovery must inspect the marker itself before the generic
	// PendingUpdateVersion fast path. A malformed or unreadable external marker
	// otherwise looks like "no update" and silently strands the rollback bundle.
	if handled, rolledBack, err := rollbackPendingAppBundle(execPath); handled {
		return rolledBack, err
	}
	markerPath, markerExists, markerInspectErr := existingPendingUpdateMarker(execPath)
	if markerInspectErr != nil {
		return false, fmt.Errorf("inspect pending update marker before rollback: %w", markerInspectErr)
	}
	if !markerExists {
		return false, nil
	}
	markerData, err := os.ReadFile(markerPath) //nolint:gosec // Marker was Lstat-verified above.
	if err != nil {
		return false, fmt.Errorf("read pending update marker before rollback: %w", err)
	}
	record := decodePendingUpdateRecord(markerData)
	if record.Version == "" {
		return false, fmt.Errorf("pending update marker is empty or unreadable")
	}
	backupPath := execPath + ".old"
	backupInfo, err := requireUpdateBinaryFile(backupPath, "pending update rollback binary")
	if err != nil {
		return false, err
	}
	if record.RollbackVersion != "" {
		if backupVersion := DiskBinaryVersion(context.Background(), backupPath); !SameReleaseVersion(backupVersion, record.RollbackVersion) {
			return false, fmt.Errorf("rollback binary reports %s, expected %s", backupVersion, record.RollbackVersion)
		}
		installedVersion := DiskBinaryVersion(context.Background(), execPath)
		if installedVersion != "" && !SameReleaseVersion(installedVersion, record.Version) {
			return false, fmt.Errorf(
				"installed binary reports %s; pending update expected %s before rollback",
				installedVersion, record.Version,
			)
		}
	}
	dir := filepath.Dir(execPath)
	restorePath, err := copyUpdateBinaryToTemp(backupPath, dir, ".sage-gui-rollback-*", backupInfo.Mode().Perm())
	if err != nil {
		return false, fmt.Errorf("prepare rollback binary: %w", err)
	}
	defer func() { _ = os.Remove(restorePath) }()
	if record.RollbackVersion != "" {
		if stagedVersion := DiskBinaryVersion(context.Background(), restorePath); !SameReleaseVersion(stagedVersion, record.RollbackVersion) {
			return false, fmt.Errorf("staged rollback binary reports %s, expected %s", stagedVersion, record.RollbackVersion)
		}
	}
	if err := os.Rename(restorePath, execPath); err != nil {
		return false, fmt.Errorf("atomically restore rollback binary: %w", err)
	}
	// Make the restored executable durable and validate the exact launch path
	// before removing either the recovery marker or its source bundle.
	if err := syncDirectory(dir); err != nil {
		return true, fmt.Errorf("rollback binary restored but directory sync failed: %w", err)
	}
	if record.RollbackVersion != "" {
		if restoredVersion := DiskBinaryVersion(context.Background(), execPath); !SameReleaseVersion(restoredVersion, record.RollbackVersion) {
			return true, fmt.Errorf("restored binary reports %s, expected %s", restoredVersion, record.RollbackVersion)
		}
	}
	var markerCleanupErr error
	for _, path := range []string{platformPendingUpdateMarker(execPath), execPath + pendingUpdateSuffix} {
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) && markerCleanupErr == nil {
			markerCleanupErr = err
		}
	}
	markerSyncErr := syncDirectory(dir)
	if markerCleanupErr != nil || markerSyncErr != nil {
		var cleanupErr error
		if markerCleanupErr != nil {
			cleanupErr = fmt.Errorf("rollback binary restored but pending marker cleanup failed: %w", markerCleanupErr)
		}
		if markerSyncErr != nil {
			cleanupErr = errors.Join(cleanupErr, fmt.Errorf("sync pending marker cleanup: %w", markerSyncErr))
		}
		return true, cleanupErr
	}
	if err := removeFileDurable(backupPath); err != nil {
		return true, fmt.Errorf("rollback binary restored but rollback artifact cleanup failed: %w", err)
	}
	return true, nil
}
