package main

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/l33tdawg/sage/internal/federation"
	"github.com/l33tdawg/sage/internal/memory"
	"github.com/l33tdawg/sage/internal/store"
)

func TestVaultRequestsDoNotForwardSignedHeadersOnRedirect(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/dashboard/export" {
			t.Error("signed export followed a redirect")
			return
		}
		http.Redirect(w, r, "/other", http.StatusTemporaryRedirect)
	}))
	defer server.Close()
	_, key, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	resp, err := signedVaultResponse(server.URL, key, http.MethodGet, "/v1/dashboard/export", nil)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusTemporaryRedirect, resp.StatusCode)
}

func TestVaultArchiveSeparatesSynchronizedCopies(t *testing.T) {
	local, copies, err := readVaultBackup(strings.NewReader(`{"memory_id":"mine","content":"local"}
{"memory_id":"received","copy_origin":{"chain_id":"source","memory_id":"original"},"synced_copy":{"content":"received content"}}`))
	require.NoError(t, err)
	require.Len(t, local, 1)
	require.Equal(t, "mine", local[0].MemoryID)
	require.Len(t, copies, 1)
	raw, err := json.Marshal(VaultFile{Memories: local, SyncedCopies: copies})
	require.NoError(t, err)
	key := filepath.Join(t.TempDir(), "fixture.key")
	require.NoError(t, os.WriteFile(key, make([]byte, 32), 0600))
	encrypted, err := encryptVault(raw, key)
	require.NoError(t, err)
	plain, err := decryptVault(encrypted, key)
	require.NoError(t, err)
	var restored VaultFile
	require.NoError(t, json.Unmarshal(plain, &restored))
	require.Equal(t, local, restored.Memories)
	require.Len(t, restored.SyncedCopies, 1)
	require.JSONEq(t, string(copies[0]), string(restored.SyncedCopies[0]))
}

func TestBackupFullPreservesSyncAdmission(t *testing.T) {
	ctx := t.Context()
	src := t.TempDir()
	db, err := store.NewSQLiteStore(ctx, filepath.Join(src, "sage.db"))
	require.NoError(t, err)
	id := fmt.Sprintf("%x", sha256.Sum256([]byte("sync1|source|original")))
	hash := sha256.Sum256([]byte("shared report"))
	require.NoError(t, db.InsertMemory(ctx, &memory.MemoryRecord{
		MemoryID: id, Content: "shared report", ContentHash: hash[:], Embedding: []float32{1, 0},
		DomainTag: "reports", SubmittingAgent: "receiver", MemoryType: memory.TypeFact,
		Status: memory.StatusCommitted, CreatedAt: time.Now().UTC(),
	}))
	require.NoError(t, db.RecordSyncOrigin(ctx, store.SyncOrigin{
		OriginChainID: "source", OriginMemoryID: "original", DomainTag: "reports",
		LocalMemoryID: id, ContentHash: fmt.Sprintf("%x", hash), Outcome: store.SyncOutcomeAdmitted,
	}))
	localHash := sha256.Sum256([]byte("local report"))
	require.NoError(t, db.InsertMemory(ctx, &memory.MemoryRecord{
		MemoryID: "native", Content: "local report", ContentHash: localHash[:], Embedding: []float32{0.8, 0.2},
		DomainTag: "reports", SubmittingAgent: "receiver", MemoryType: memory.TypeFact,
		Status: memory.StatusCommitted, CreatedAt: time.Now().UTC(),
	}))
	require.NoError(t, db.Close())
	archive := filepath.Join(t.TempDir(), "full.tar.gz")
	manifest := backupManifest{Kind: backupKindFull, Roots: []string{src}, ForkVersion: ConsensusForkVersion}
	_, _, err = writeBackupArchive(archive, manifest.Roots, manifest)
	require.NoError(t, err)
	dest := filepath.Join(t.TempDir(), "restored")
	require.NoError(t, extractBackupArchive(archive, []string{dest}))
	restored, err := store.NewSQLiteStore(ctx, filepath.Join(dest, "sage.db"))
	require.NoError(t, err)
	defer restored.Close()
	record, err := restored.GetMemory(ctx, id)
	require.NoError(t, err)
	origin, err := restored.GetSyncOriginByLocalMemoryID(ctx, id)
	require.NoError(t, err)
	require.True(t, federation.MatchesSyncOrigin(origin, id, record.DomainTag, fmt.Sprintf("%x", record.ContentHash)))
	query := []float32{1, 0}
	local, err := restored.QuerySimilar(ctx, query, store.QueryOptions{TopK: 1})
	require.NoError(t, err)
	require.Len(t, local, 1)
	require.Equal(t, id, local[0].MemoryID)
	opts := store.QueryOptions{LocalOriginalsOnly: true, TopK: 1}
	for name, search := range map[string]func() ([]*memory.MemoryRecord, error){
		"text":   func() ([]*memory.MemoryRecord, error) { return restored.SearchByText(ctx, "report", opts) },
		"vector": func() ([]*memory.MemoryRecord, error) { return restored.QuerySimilar(ctx, query, opts) },
		"hybrid": func() ([]*memory.MemoryRecord, error) { return restored.SearchHybrid(ctx, "report", query, opts) },
	} {
		t.Run(name, func(t *testing.T) {
			rows, err := search()
			require.NoError(t, err)
			require.Len(t, rows, 1)
			require.Equal(t, "native", rows[0].MemoryID)
		})
	}
}
