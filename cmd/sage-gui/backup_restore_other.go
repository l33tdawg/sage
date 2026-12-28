//go:build !darwin

package main

import (
	"fmt"
	"os"
	"path/filepath"
)

func lockForRestore(home string) (*instanceLock, error) {
	// On Windows the open file would prevent renaming the home.
	return nil, requireStoppedNode(home)
}

func restoreTrees(absFrom string, targets []string, stamp string, manifest backupManifest) error {
	// Extract into staging directories first, then swap. A failure part-way
	// through must never leave a half-populated tree at the live path.
	staging := make([]string, len(targets))
	for i, target := range targets {
		staging[i] = fmt.Sprintf("%s.restore-%s", target, stamp)
		if _, statErr := os.Stat(staging[i]); statErr == nil {
			return fmt.Errorf("staging path %s already exists", staging[i])
		}
	}
	cleanupStaging := func() {
		for _, s := range staging {
			_ = os.RemoveAll(s)
		}
	}
	if err := extractBackupArchive(absFrom, staging); err != nil {
		cleanupStaging()
		return err
	}

	for i, target := range targets {
		if _, statErr := os.Stat(target); statErr == nil {
			aside := fmt.Sprintf("%s.pre-restore-%s", target, stamp)
			if renameErr := os.Rename(target, aside); renameErr != nil {
				cleanupStaging()
				return fmt.Errorf("move existing %s aside: %w", target, renameErr)
			}
			fmt.Printf("  moved aside: %s -> %s\n", target, aside)
		}
		if err := os.MkdirAll(filepath.Dir(target), 0700); err != nil {
			return fmt.Errorf("create parent of %s: %w", target, err)
		}
		if renameErr := os.Rename(staging[i], target); renameErr != nil {
			return fmt.Errorf("move restored tree into place at %s: %w (the restored data is at %s)",
				target, renameErr, staging[i])
		}
	}

	if err := restoreDataDirLink(manifest, targets); err != nil {
		// The trees are already in place; a missing link is recoverable by hand,
		// so report it loudly rather than failing the whole restore.
		fmt.Fprintf(os.Stderr, "warning: %v\n", err)
	}
	return nil
}
