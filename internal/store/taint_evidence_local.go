package store

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/l33tdawg/sage/internal/vault"
)

const localTaintEvidenceKeyBytes = 32

// OpenLocalTaintEvidenceStore opens the dedicated node-local evidence database.
// PostgreSQL-primary nodes use this SQLite store because evidence is local,
// encrypted material rather than an off-chain projection. The 32-byte recovery
// key is stored separately with owner-only permissions so a node can reopen the
// encrypted evidence after restart.
func OpenLocalTaintEvidenceStore(
	ctx context.Context,
	basePath string,
) (*SQLiteStore, error) {
	if strings.TrimSpace(basePath) == "" {
		return nil, errors.New("taint evidence base path is required")
	}
	dataKey, err := loadOrCreateLocalTaintEvidenceKey(basePath + ".taint-evidence.key")
	if err != nil {
		return nil, err
	}
	evidenceVault, err := vault.FromDataKey(dataKey)
	if err != nil {
		return nil, fmt.Errorf("open local taint-evidence key: %w", err)
	}
	evidenceStore, err := NewSQLiteStore(ctx, basePath+".taint-evidence.db")
	if err != nil {
		return nil, fmt.Errorf("open local taint-evidence store: %w", err)
	}
	if err := os.Chmod(basePath+".taint-evidence.db", 0o600); err != nil {
		_ = evidenceStore.Close()
		return nil, fmt.Errorf("secure local taint-evidence database: %w", err)
	}
	evidenceStore.SetVault(evidenceVault)
	return evidenceStore, nil
}

func loadOrCreateLocalTaintEvidenceKey(path string) (string, error) {
	data, err := readLocalTaintEvidenceKey(path)
	if err == nil {
		return data, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}

	raw := make([]byte, localTaintEvidenceKeyBytes)
	if _, readErr := io.ReadFull(rand.Reader, raw); readErr != nil {
		return "", fmt.Errorf("generate local taint-evidence key: %w", readErr)
	}
	encoded := base64.StdEncoding.EncodeToString(raw)
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if errors.Is(err, os.ErrExist) {
		return readLocalTaintEvidenceKey(path)
	}
	if err != nil {
		return "", fmt.Errorf("create local taint-evidence key: %w", err)
	}
	writeErr := func() error {
		if _, err := file.WriteString(encoded); err != nil {
			return err
		}
		return file.Sync()
	}()
	closeErr := file.Close()
	if writeErr != nil {
		return "", fmt.Errorf("write local taint-evidence key: %w", writeErr)
	}
	if closeErr != nil {
		return "", fmt.Errorf("close local taint-evidence key: %w", closeErr)
	}
	return encoded, nil
}

func readLocalTaintEvidenceKey(path string) (string, error) {
	info, err := os.Stat(path)
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0o077 != 0 {
		return "", errors.New("local taint-evidence key must be a regular owner-only file")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("read local taint-evidence key: %w", err)
	}
	encoded := strings.TrimSpace(string(data))
	raw, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil || len(raw) != localTaintEvidenceKeyBytes {
		return "", errors.New("local taint-evidence key is not canonical 32-byte base64")
	}
	return encoded, nil
}
