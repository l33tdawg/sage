//go:build darwin

package web

import "github.com/l33tdawg/sage/internal/appupdate"

// PendingAppRecovery pins a single update attempt for a detached watcher.
type PendingAppRecovery = appupdate.PendingAppRecovery

// OpenPendingAppRecovery opens the installed app's pending marker.
func OpenPendingAppRecovery(execPath string) (*PendingAppRecovery, error) {
	return appupdate.OpenPendingAppRecovery(execPath)
}
