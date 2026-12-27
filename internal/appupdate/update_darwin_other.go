//go:build !darwin

package appupdate

import (
	"context"
	"fmt"
	"os"
)

func platformPendingUpdateMarker(execPath string) string {
	return execPath + pendingUpdateSuffix
}

func reconcilePreparedPendingAppUpdate(string, string) (bool, error) {
	return false, nil
}

func InstallDarwinAppUpdate(context.Context, string, string, string, func(string) (func(), error)) (string, error) {
	return "", fmt.Errorf("macOS app updates are unavailable on this platform")
}

func rollbackPendingAppBundle(string) (bool, bool, error) {
	return false, false, nil
}

func confirmPendingAppBundle(string, os.FileInfo) error {
	return nil
}
