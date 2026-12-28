package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMigratePrimaryAutostartProtectsLoginItem(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	plist := filepath.Join(home, "Library", "LaunchAgents", "com.sage.personal.plist")
	require.NoError(t, os.MkdirAll(filepath.Dir(plist), 0o700))
	require.NoError(t, os.WriteFile(plist, []byte("existing launcher"), 0o600))
	migrate := func() error {
		return os.WriteFile(plist, []byte("replacement launcher"), 0o600)
	}

	t.Setenv("SAGE_HOME", t.TempDir())
	require.NoError(t, migratePrimaryAutostart(migrate))
	got, err := os.ReadFile(plist)
	require.NoError(t, err)
	require.Equal(t, "existing launcher", string(got))

	t.Setenv("SAGE_HOME", "")
	require.NoError(t, migratePrimaryAutostart(migrate))
	got, err = os.ReadFile(plist)
	require.NoError(t, err)
	require.Equal(t, "replacement launcher", string(got))
}
