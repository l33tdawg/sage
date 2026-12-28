package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/l33tdawg/sage/internal/memory"
	"github.com/l33tdawg/sage/internal/store"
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
	root, err := os.OpenRoot(dir)
	require.NoError(t, err)
	defer root.Close()
	got, err := loadSecret(root, v, id)
	require.NoError(t, err)
	require.Equal(t, value, got)
	other, err := putSecret(dir, v, []byte("different value"))
	require.NoError(t, err)
	otherID, err := secretID(other)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, otherID), raw, 0600))
	_, err = loadSecret(root, v, otherID)
	require.Error(t, err)
	_, err = secretID(referenceScheme + "../vault.key")
	require.Error(t, err)
	_, err = putSecret(dir, v, []byte("unsafe\x1b[2J"))
	require.Error(t, err)
	require.Error(t, runSecrets([]string{"put", "unexpected-argument"}))
}

func TestSecretsBackupIsSeparateAndReferenceSurvivesNodeRestore(t *testing.T) {
	ctx := t.Context()
	passphrase := "synthetic test passphrase"
	value := []byte("synthetic local secret value")

	configRoot := t.TempDir()
	secretsDir := filepath.Join(configRoot, "sage-secrets")
	require.NoError(t, os.Mkdir(secretsDir, 0700))
	key := filepath.Join(secretsDir, "vault.key")
	require.NoError(t, vault.Init(key, passphrase))
	secretVault, err := vault.Open(key, passphrase)
	require.NoError(t, err)
	ref, err := putSecret(secretsDir, secretVault, value)
	require.NoError(t, err)

	nodeHome := t.TempDir()
	db, err := store.NewSQLiteStore(ctx, filepath.Join(nodeHome, "sage.db"))
	require.NoError(t, err)
	content := []byte("Synthetic service credential reference: " + ref)
	contentHash := sha256.Sum256(content)
	memoryID := hex.EncodeToString(contentHash[:])
	require.NoError(t, db.InsertMemory(ctx, &memory.MemoryRecord{
		MemoryID:        memoryID,
		Content:         string(content),
		ContentHash:     contentHash[:],
		Embedding:       []float32{1, 0},
		DomainTag:       "operations",
		SubmittingAgent: "operator",
		MemoryType:      memory.TypeFact,
		Status:          memory.StatusCommitted,
		CreatedAt:       time.Now().UTC(),
	}))
	require.NoError(t, db.Close())

	roots, _, err := backupRoots(nodeHome, filepath.Join(nodeHome, "data"))
	require.NoError(t, err)
	resolvedNodeHome, err := filepath.EvalSymlinks(nodeHome)
	require.NoError(t, err)
	require.Equal(t, []string{resolvedNodeHome}, roots,
		"the node backup must not include the separate user Secrets directory")
	archive := filepath.Join(t.TempDir(), "full.tar.gz")
	_, _, err = writeBackupArchive(archive, roots, backupManifest{
		Kind:        backupKindFull,
		Roots:       roots,
		ForkVersion: ConsensusForkVersion,
	})
	require.NoError(t, err)
	for name, data := range readArchiveContents(t, archive) {
		require.NotContains(t, name, "sage-secrets")
		require.NotContains(t, string(data), string(value))
	}

	secretBackup := filepath.Join(t.TempDir(), "sage-secrets", "backup-copy")
	copyDirectoryContents(t, secretsDir, secretBackup, 0700)
	require.NoError(t, os.RemoveAll(secretsDir))

	restoredNode := t.TempDir()
	require.NoError(t, extractBackupArchive(archive, []string{restoredNode}))
	restoredDB, err := store.NewSQLiteStore(ctx, filepath.Join(restoredNode, "sage.db"))
	require.NoError(t, err)
	restoredMemory, err := restoredDB.GetMemory(ctx, memoryID)
	require.NoError(t, err)
	require.Equal(t, string(content), restoredMemory.Content)
	require.Contains(t, restoredMemory.Content, ref)
	require.NotContains(t, restoredMemory.Content, string(value))
	require.NoError(t, restoredDB.Close())
	restoredBytes, err := os.ReadFile(filepath.Join(restoredNode, "sage.db"))
	require.NoError(t, err)
	require.NotContains(t, string(restoredBytes), string(value),
		"the restored node database must keep only the reference")
	require.NoDirExists(t, filepath.Join(restoredNode, "sage-secrets"))

	copyDirectoryContents(t, secretBackup, secretsDir, 0700)
	restoredVault, err := vault.Open(key, passphrase)
	require.NoError(t, err)
	root, err := os.OpenRoot(secretsDir)
	require.NoError(t, err)
	defer root.Close()
	id, err := secretID(ref)
	require.NoError(t, err)
	restoredValue, err := loadSecret(root, restoredVault, id)
	require.NoError(t, err)
	require.Equal(t, value, restoredValue)
	_, err = vault.Open(key, "wrong synthetic passphrase")
	require.Error(t, err)
}

func readArchiveContents(t *testing.T, path string) map[string][]byte {
	t.Helper()
	file, err := os.Open(path)
	require.NoError(t, err)
	defer file.Close()
	gzipReader, err := gzip.NewReader(file)
	require.NoError(t, err)
	defer gzipReader.Close()
	tarReader := tar.NewReader(gzipReader)
	contents := map[string][]byte{}
	for {
		header, err := tarReader.Next()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		if header.Typeflag != tar.TypeReg {
			continue
		}
		data, err := io.ReadAll(tarReader)
		require.NoError(t, err)
		contents[header.Name] = data
	}
	return contents
}

func copyDirectoryContents(t *testing.T, source, destination string, mode os.FileMode) {
	t.Helper()
	require.NoError(t, os.MkdirAll(destination, mode))
	require.NoError(t, filepath.Walk(source, func(path string, info os.FileInfo, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		relative, err := filepath.Rel(source, path)
		if err != nil {
			return err
		}
		target := filepath.Join(destination, relative)
		if info.IsDir() {
			return os.MkdirAll(target, mode)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(target, data, mode)
	}))
}
