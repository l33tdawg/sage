package ollamad

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func installFakeOllama(t *testing.T, m *Manager) {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("fake Ollama launcher uses a POSIX shell script")
	}
	require.NoError(t, os.MkdirAll(m.engineDir(), 0o755))
	testBinary, err := os.Executable()
	require.NoError(t, err)
	script := fmt.Sprintf("#!/bin/sh\nexec %q -test.run='^TestOllamaHelperProcess$' -- \"$@\"\n", testBinary)
	require.NoError(t, os.WriteFile(m.managedBinaryPath(), []byte(script), 0o755))
}

func TestOllamaHelperProcess(t *testing.T) {
	if os.Getenv("GO_WANT_OLLAMA_HELPER") != "1" {
		return
	}
	separator := -1
	for i, arg := range os.Args {
		if arg == "--" {
			separator = i
			break
		}
	}
	if separator < 0 || separator+1 >= len(os.Args) {
		os.Exit(2)
	}
	mode := os.Args[separator+1]
	switch mode {
	case "serve":
		if os.Getenv("OLLAMA_MODELS") == "" || os.Getenv("OLLAMA_NO_CLOUD") != "1" {
			fmt.Fprintln(os.Stderr, "missing isolated Ollama environment")
			os.Exit(2)
		}
		host := os.Getenv("OLLAMA_HOST")
		if !strings.HasPrefix(host, "127.0.0.1:") {
			fmt.Fprintln(os.Stderr, "Ollama helper must bind loopback")
			os.Exit(2)
		}
		mux := http.NewServeMux()
		mux.HandleFunc("/api/tags", func(w http.ResponseWriter, _ *http.Request) {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"models": []map[string]any{{"name": ModelName + ":latest"}},
			})
		})
		mux.HandleFunc("/api/embed", func(w http.ResponseWriter, _ *http.Request) {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"embeddings": [][]float32{make([]float32, ModelDimension)},
			})
		})
		server := &http.Server{Addr: host, Handler: mux}
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		os.Exit(0)
	case "create":
		modelfile, err := os.ReadFile("Modelfile")
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		hasSageEnv := false
		for _, env := range os.Environ() {
			if strings.HasPrefix(env, "SAGE_") {
				hasSageEnv = true
			}
		}
		cwd, _ := os.Getwd()
		record, _ := json.Marshal(map[string]any{
			"args":         os.Args[separator+1:],
			"cwd":          cwd,
			"host":         os.Getenv("OLLAMA_HOST"),
			"models":       os.Getenv("OLLAMA_MODELS"),
			"modelfile":    string(modelfile),
			"has_sage_env": hasSageEnv,
		})
		marker := os.Getenv("GO_OLLAMA_HELPER_MARKER")
		if marker == "" || os.WriteFile(marker, record, 0o600) != nil {
			os.Exit(1)
		}
		os.Exit(0)
	default:
		os.Exit(2)
	}
}

func withFakeOfflineModel(t *testing.T, payload []byte) {
	t.Helper()
	sum := sha256.Sum256(payload)
	oldSize, oldSHA := offlineModelWantSize, offlineModelWantSHA
	offlineModelWantSize, offlineModelWantSHA = int64(len(payload)), hex.EncodeToString(sum[:])
	t.Cleanup(func() {
		offlineModelWantSize, offlineModelWantSHA = oldSize, oldSHA
	})
}

func TestImportModelFromGGUFVerifiesAndRegisters(t *testing.T) {
	payload := []byte("local embedding gguf bytes")
	withFakeOfflineModel(t, payload)
	m := New(t.TempDir())
	unrelated := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/tags" {
			w.WriteHeader(http.StatusOK)
			return
		}
		http.NotFound(w, r)
	}))
	defer unrelated.Close()
	m.port = testServerPort(t, unrelated)
	installFakeOllama(t, m)
	marker := filepath.Join(t.TempDir(), "create.json")
	t.Setenv("GO_WANT_OLLAMA_HELPER", "1")
	t.Setenv("GO_OLLAMA_HELPER_MARKER", marker)
	source := filepath.Join(t.TempDir(), ModelFilename())
	require.NoError(t, os.WriteFile(source, payload, 0o600))

	var statuses []string
	var lastDone, lastTotal int64
	require.NoError(t, m.ImportModelFromGGUF(context.Background(), source, func(status string) {
		statuses = append(statuses, status)
	}, func(done, total int64) {
		lastDone, lastTotal = done, total
	}))
	assert.Contains(t, statuses, "verifying embedding model")
	assert.Contains(t, statuses, "registering embedding model")
	assert.Equal(t, int64(len(payload)), lastDone)
	assert.Equal(t, int64(len(payload)), lastTotal)

	raw, err := os.ReadFile(marker)
	require.NoError(t, err)
	var call struct {
		Args       []string `json:"args"`
		Cwd        string   `json:"cwd"`
		Host       string   `json:"host"`
		Models     string   `json:"models"`
		Modelfile  string   `json:"modelfile"`
		HasSageEnv bool     `json:"has_sage_env"`
	}
	require.NoError(t, json.Unmarshal(raw, &call))
	assert.Equal(t, []string{"create", ModelName, "-f", "Modelfile"}, call.Args)
	assert.NotEqual(t, m.modelDir(), call.Cwd)
	assert.Equal(t, "FROM "+ModelFilename()+"\n", call.Modelfile)
	assert.Equal(t, m.modelDir(), call.Models)
	assert.True(t, strings.HasPrefix(call.Host, "127.0.0.1:"))
	assert.NotEqual(t, fmt.Sprintf("127.0.0.1:%d", m.port), call.Host)
	assert.False(t, call.HasSageEnv, "the provisioning process must not inherit SAGE secrets")

	entries, err := os.ReadDir(m.modelDir())
	require.NoError(t, err)
	for _, entry := range entries {
		assert.False(t, strings.HasPrefix(entry.Name(), ".offline-model-"), "staging directory must be removed")
	}
}

func TestManagedRuntimeRunningRequiresLiveManagedPID(t *testing.T) {
	m := New(t.TempDir())
	assert.False(t, m.managedRuntimeRunning())
	require.NoError(t, os.WriteFile(m.pidFilePath(), []byte(strconv.Itoa(os.Getpid())), 0o600))
	previous := pidLooksLikeOllama
	t.Cleanup(func() { pidLooksLikeOllama = previous })
	pidLooksLikeOllama = func(int) bool { return false }
	assert.False(t, m.managedRuntimeRunning())
	pidLooksLikeOllama = func(int) bool { return true }
	assert.True(t, m.managedRuntimeRunning())
}

func TestImportModelFromGGUFRejectsWrongModelOrBadSource(t *testing.T) {
	payload := []byte("local embedding gguf bytes")
	withFakeOfflineModel(t, payload)
	m := New(t.TempDir())
	port, err := reserveLoopbackPort(t.Context())
	require.NoError(t, err)
	m.port = port
	installFakeOllama(t, m)
	source := filepath.Join(t.TempDir(), ModelFilename())
	tampered := append([]byte(nil), payload...)
	tampered[len(tampered)-1] ^= 0xff
	require.NoError(t, os.WriteFile(source, tampered, 0o600))
	err = m.ImportModelFromGGUF(context.Background(), source, nil, nil)
	require.ErrorContains(t, err, "checksum mismatch")

	custom, err := NewConfigured(t.TempDir(), "custom-embed", 384)
	require.NoError(t, err)
	err = custom.ImportModelFromGGUF(context.Background(), source, nil, nil)
	require.ErrorContains(t, err, "offline pack currently provisions only")
}

// Opt-in real-runtime check:
//
//	SAGE_TEST_OLLAMA_GGUF=/path/to/nomic-embed-text.gguf \
//	  go test ./internal/ollamad -run TestImportModelFromGGUFRealOllama -count=1 -v
func TestImportModelFromGGUFRealOllama(t *testing.T) {
	source := os.Getenv("SAGE_TEST_OLLAMA_GGUF")
	if source == "" {
		t.Skip("set SAGE_TEST_OLLAMA_GGUF to a local pinned nomic-embed-text GGUF")
	}
	m := New(t.TempDir())
	port, err := reserveLoopbackPort(t.Context())
	require.NoError(t, err)
	m.port = port
	if _, ok := m.BinaryPath(); !ok {
		t.Skip("ollama runtime is not available on PATH")
	}
	var lastDone int64
	require.NoError(t, m.ImportModelFromGGUF(context.Background(), source, nil, func(done, _ int64) {
		lastDone = done
	}))
	assert.Equal(t, DefaultModelGGUFSizeBytes, lastDone)
	entries, err := os.ReadDir(m.modelDir())
	require.NoError(t, err)
	for _, entry := range entries {
		assert.False(t, strings.HasPrefix(entry.Name(), ".offline-model-"), "staging directory must be removed")
	}
	url, err := m.Start(context.Background())
	require.NoError(t, err)
	defer func() { _ = m.Stop() }()
	assert.Contains(t, url, fmt.Sprintf(":%d", port))
	assert.True(t, m.ModelReady(context.Background()))
}
