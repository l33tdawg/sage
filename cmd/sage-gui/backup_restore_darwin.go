package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

// The active home stays locked while we extract, swap, and put the previous
// tree aside. A second lock follows the staged directory into the live path.
func lockForRestore(home string) (*instanceLock, error) {
	return lockStoppedNode(home)
}

func restoreTrees(archive string, targets []string, stamp string, manifest backupManifest) error {
	return restoreDarwinTrees(archive, targets, stamp, manifest, unix.RenamexNp)
}

type restoreRename func(from, to string, flags uint32) error

func restoreDarwinTrees(archive string, targets []string, stamp string, manifest backupManifest, rename restoreRename) error {
	staging := make([]string, len(targets))
	flags := make([]uint32, len(targets))
	aside := make([]string, len(targets))
	// Only clean up fresh staging directories. After an exchange a staging
	// path holds the operator's ORIGINAL tree, including its backups.
	cleanup := true
	defer func() {
		if cleanup {
			for _, dir := range staging {
				if dir != "" {
					_ = os.RemoveAll(dir)
				}
			}
		}
	}()
	for i, target := range targets {
		info, statErr := os.Lstat(target)
		switch {
		case statErr == nil && info.IsDir():
			flags[i] = unix.RENAME_SWAP
		case i > 0 && os.IsNotExist(statErr):
			// A separate data directory may not yet exist on this machine.
			flags[i] = unix.RENAME_EXCL
		default:
			return fmt.Errorf("restore requires a real directory at %s", target)
		}
		aside[i] = target + ".pre-restore-" + stamp
		if _, err := os.Lstat(aside[i]); !os.IsNotExist(err) {
			return fmt.Errorf("cannot safely move %s aside to %s", target, aside[i])
		}
		parent := filepath.Dir(target)
		if err := os.MkdirAll(parent, 0700); err != nil {
			return fmt.Errorf("create restore parent for %s: %w", target, err)
		}
		dir, err := os.MkdirTemp(parent, filepath.Base(target)+".restore-*")
		if err != nil {
			return fmt.Errorf("create staging directory for %s: %w", target, err)
		}
		staging[i] = dir
	}
	next, err := lockStoppedNode(staging[0])
	if err != nil {
		return fmt.Errorf("lock staged home: %w", err)
	}
	defer func() { _ = next.Close() }()
	if err := extractBackupArchive(archive, staging); err != nil {
		return err
	}
	if manifest.DataDirLink != "" && len(targets) > 1 {
		if manifest.SageHome == "" {
			return fmt.Errorf("archive has a data directory link without a home")
		}
		if err := restoreDataDirLink(manifest, []string{staging[0], targets[1]}); err != nil {
			return err
		}
	}
	// Archive entries must not have replaced the locked inode with a
	// symlink or another file, including through a case-insensitive alias.
	if err := flockInstance(int(next.file.Fd()), filepath.Join(staging[0], "sage.instance.lock")); err != nil {
		return fmt.Errorf("validate staged instance lock: %w", err)
	}

	// The manifest has one home and at most one separate data tree. Publish
	// data first, then the home. Never fall back to a two-rename gap.
	for i := len(targets) - 1; i >= 0; i-- {
		if err := rename(staging[i], targets[i], flags[i]); err != nil {
			if i == 0 && len(targets) == 2 {
				if undoErr := rename(targets[1], staging[1], flags[1]); undoErr != nil {
					return fmt.Errorf("home swap at %s failed: %w; cannot undo data installation at %s: %w. "+
						"Keep SAGE stopped and preserve %s for recovery", targets[0], err, targets[1], undoErr, staging[1])
				}
				cleanup = true // rollback put both incoming trees back in staging
			}
			if errors.Is(err, unix.ENOTSUP) || errors.Is(err, unix.EOPNOTSUPP) {
				return fmt.Errorf("atomic restore of %s failed: %w. "+
					"This destination does not support the required atomic directory rename. "+
					"Use an APFS volume for the restore destination", targets[i], err)
			}
			return fmt.Errorf("atomic restore of %s failed: %w", targets[i], err)
		}
		cleanup = false
	}
	for i, target := range targets {
		if flags[i] != unix.RENAME_SWAP {
			continue
		}
		if err := rename(staging[i], aside[i], unix.RENAME_EXCL); err != nil {
			return fmt.Errorf("restore activated; previous trees retained at %v; cannot move %s to %s: %w", staging[i:], staging[i], aside[i], err)
		}
		fmt.Printf("  moved aside: %s -> %s\n", target, aside[i])
	}
	return nil
}
