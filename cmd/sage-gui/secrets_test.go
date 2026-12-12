package main

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/l33tdawg/sage/internal/vault"
	"github.com/stretchr/testify/require"
)

func TestSecretsLocalRecords(t *testing.T) {
	dir := t.TempDir()
	key := filepath.Join(dir, "vault.key")
	require.NoError(t, vault.Init(key, "disposable test passphrase"))
	v, err := vault.Open(key, "disposable test passphrase")
	require.NoError(t, err)
	value := []byte("synthetic test value")
	ref, err := putSecret(dir, v, value)
	require.NoError(t, err)
	id, err := secretID(ref)
	require.NoError(t, err)
	raw, err := os.ReadFile(filepath.Join(dir, id))
	require.NoError(t, err)
	require.False(t, bytes.Contains(raw, value))
	got, err := loadSecret(dir, v, id)
	require.NoError(t, err)
	require.Equal(t, value, got)
	other, err := putSecret(dir, v, []byte("different value"))
	require.NoError(t, err)
	otherID, err := secretID(other)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, otherID), raw, 0600))
	_, err = loadSecret(dir, v, otherID)
	require.Error(t, err)
	_, err = secretID(secretPrefix + "../vault.key")
	require.Error(t, err)
	_, err = putSecret(dir, v, []byte("unsafe\x1b[2J"))
	require.Error(t, err)
	require.Error(t, runSecrets([]string{"put", "unexpected-argument"}))
}
