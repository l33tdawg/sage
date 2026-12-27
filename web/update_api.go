package web

import "github.com/l33tdawg/sage/internal/appupdate"

// Preserve the daemon-facing update API while sharing recovery with the
// standalone helper. No HTTP or dashboard setup belongs in the helper.

// MarkPendingUpdateStartup records that the replacement process entered its
// own executable. The external macOS recovery helper uses this as the strict
// boundary after which it must never launch an older binary automatically.
func MarkPendingUpdateStartup(execPath string) error {
	return appupdate.MarkPendingUpdateStartup(execPath)
}

// ReconcilePreparedPendingUpdate runs under the node's instance lock, after
// signalling startup to any detached helper. A prepared Mac bundle needs the
// running release identity as well as the versions on disk.
func ReconcilePreparedPendingUpdate(execPath, runningVersion string) (bool, error) {
	return appupdate.ReconcilePreparedPendingUpdate(execPath, runningVersion)
}

// ReconcilePreparedPendingBinaryUpdate handles the only crash window in which
// the durable marker exists but the atomic executable rename did not happen.
// It never rolls a binary backward. Exact pending/rollback versions plus the
// preserved sibling prove that the executable at the launch path is still the
// captured old release; clearing the marker lets that intact release boot.
// App-bundle markers are handled by the macOS recovery path instead.
func ReconcilePreparedPendingBinaryUpdate(execPath string) (bool, error) {
	return appupdate.ReconcilePreparedPendingBinaryUpdate(execPath)
}

// PendingUpdateVersion reports the release awaiting boot confirmation.
func PendingUpdateVersion(execPath string) string {
	return appupdate.PendingUpdateVersion(execPath)
}

// PendingUpdateConfirmation captures the attempt before the readiness probe.
// A second profile may finish it and install another update (even the same
// version) while the probe is outstanding. Never retire the new backup.
func PendingUpdateConfirmation(execPath string) (string, func() error) {
	return appupdate.PendingUpdateConfirmation(execPath)
}

// ConfirmPendingUpdate removes rollback state after boot confirmation.
// Callers performing an asynchronous check should use PendingUpdateConfirmation.
func ConfirmPendingUpdate(execPath string) error {
	return appupdate.ConfirmPendingUpdate(execPath)
}

// RollbackPendingUpdate atomically restores the previous executable after an
// exec or early-boot failure. It returns false when no update is pending.
func RollbackPendingUpdate(execPath string) (bool, error) {
	return appupdate.RollbackPendingUpdate(execPath)
}
