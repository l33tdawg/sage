package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRefreshLegacyMacCLISymlink(t *testing.T) {
	root := t.TempDir()
	appDir := filepath.Join(root, "Applications", "SAGE.app")
	v12Exec := filepath.Join(appDir, "Contents", "Resources", "binaries", "sage-gui")
	v11Legacy := filepath.Join(appDir, "Contents", "MacOS", "sage-gui")
	require.NoError(t, os.MkdirAll(filepath.Dir(v12Exec), 0o755))
	require.NoError(t, os.WriteFile(v12Exec, []byte("#!/bin/sh\n"), 0o755))

	// 1. Stale symlink pointing to removed v11 Contents/MacOS/sage-gui is updated.
	binDir := filepath.Join(root, "bin")
	require.NoError(t, os.MkdirAll(binDir, 0o755))
	staleLink := filepath.Join(binDir, "sage-gui")
	require.NoError(t, os.Symlink(v11Legacy, staleLink))

	require.NoError(t, refreshLegacyMacCLISymlink(staleLink, v12Exec))
	got, err := os.Readlink(staleLink)
	require.NoError(t, err)
	require.Equal(t, v12Exec, got)

	// 2. Symlink pointing to an unrelated binary is untouched.
	customTarget := filepath.Join(root, "custom-sage-gui")
	customLink := filepath.Join(binDir, "custom")
	require.NoError(t, os.Symlink(customTarget, customLink))
	require.NoError(t, refreshLegacyMacCLISymlink(customLink, v12Exec))
	got, err = os.Readlink(customLink)
	require.NoError(t, err)
	require.Equal(t, customTarget, got)

	// 3. Regular file (not a symlink) is untouched.
	regular := filepath.Join(binDir, "regular")
	require.NoError(t, os.WriteFile(regular, []byte("keep"), 0o600))
	require.NoError(t, refreshLegacyMacCLISymlink(regular, v12Exec))
	fi, err := os.Lstat(regular)
	require.NoError(t, err)
	require.Zero(t, fi.Mode()&os.ModeSymlink)

	// 4. Non-v12 execPath is a no-op.
	staleLink2 := filepath.Join(binDir, "sage-gui-2")
	require.NoError(t, os.Symlink(v11Legacy, staleLink2))
	require.NoError(t, refreshLegacyMacCLISymlink(staleLink2, "/usr/local/bin/other"))
	got, err = os.Readlink(staleLink2)
	require.NoError(t, err)
	require.Equal(t, v11Legacy, got)
}
