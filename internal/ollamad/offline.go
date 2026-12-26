package ollamad

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const (
	// The default semantic embedding model pinned by the offline pack. These
	// identify the GGUF bytes that Ollama imports into its own blob store.
	DefaultModelGGUFSizeBytes int64 = 274290656
	DefaultModelGGUFSHA256          = "970aa74c0a90ef7482477cf803618e776e173c007bf957f635f1015bfcfef0e6"
	defaultModelGGUFFilename        = "nomic-embed-text.gguf"
)

// Test seams for the pinned GGUF verification.
var (
	offlineModelWantSize = DefaultModelGGUFSizeBytes
	offlineModelWantSHA  = DefaultModelGGUFSHA256
	pidLooksLikeOllama   = pidIsOllama
)

// ModelFilename returns the canonical local file name for the pinned GGUF.
func ModelFilename() string { return defaultModelGGUFFilename }

func (m *Manager) envForPort(port int) []string {
	base := m.childEnv()
	env := make([]string, 0, len(base))
	for _, entry := range base {
		if strings.HasPrefix(entry, "OLLAMA_HOST=") {
			continue
		}
		env = append(env, entry)
	}
	return append(env, "OLLAMA_HOST=127.0.0.1:"+strconv.Itoa(port))
}

func (m *Manager) managedRuntimeRunning() bool {
	raw, err := os.ReadFile(m.pidFilePath())
	if err != nil {
		return false
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(raw)))
	if err != nil || pid <= 1 {
		return false
	}
	return pidLooksLikeOllama(pid)
}

func reserveLoopbackPort(ctx context.Context) (int, error) {
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return 0, fmt.Errorf("reserve local Ollama provisioning port: %w", err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	if err := listener.Close(); err != nil {
		return 0, fmt.Errorf("release local Ollama provisioning port: %w", err)
	}
	return port, nil
}

func ollamaAPIReachable(ctx context.Context, baseURL string) bool {
	probeCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(probeCtx, http.MethodGet, baseURL+"/api/tags", nil)
	if err != nil {
		return false
	}
	resp, err := (&http.Client{Timeout: time.Second}).Do(req)
	if err != nil {
		return false
	}
	_ = resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

func (m *Manager) copyPinnedGGUF(ctx context.Context, sourcePath string, progress func(done, total int64)) (string, error) {
	source, err := os.Open(sourcePath) //nolint:gosec // operator-supplied local model is size-checked and hashed before use
	if err != nil {
		return "", fmt.Errorf("open embedding model: %w", err)
	}
	defer func() { _ = source.Close() }()
	info, err := source.Stat()
	if err != nil {
		return "", fmt.Errorf("inspect embedding model: %w", err)
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("embedding model must be a regular file")
	}
	if info.Size() != offlineModelWantSize {
		return "", fmt.Errorf("embedding model size mismatch (got %d, expected %d) - refusing it", info.Size(), offlineModelWantSize)
	}
	if mkdirErr := os.MkdirAll(m.modelDir(), 0o755); mkdirErr != nil {
		return "", fmt.Errorf("create Ollama model dir: %w", mkdirErr)
	}
	tmpDir, err := os.MkdirTemp(m.modelDir(), ".offline-model-*")
	if err != nil {
		return "", fmt.Errorf("create offline model staging dir: %w", err)
	}
	keep := false
	defer func() {
		if !keep {
			_ = os.RemoveAll(tmpDir)
		}
	}()
	destination := filepath.Join(tmpDir, defaultModelGGUFFilename)
	target, err := os.OpenFile(destination, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return "", fmt.Errorf("create staged embedding model: %w", err)
	}
	hasher := sha256.New()
	buf := make([]byte, 1<<20)
	var done int64
	for {
		if ctxErr := ctx.Err(); ctxErr != nil {
			_ = target.Close()
			return "", ctxErr
		}
		n, readErr := source.Read(buf)
		if n > 0 {
			if _, writeErr := target.Write(buf[:n]); writeErr != nil {
				_ = target.Close()
				return "", fmt.Errorf("write staged embedding model: %w", writeErr)
			}
			_, _ = hasher.Write(buf[:n])
			done += int64(n)
			if done > offlineModelWantSize {
				_ = target.Close()
				return "", fmt.Errorf("embedding model larger than pinned size - refusing it")
			}
			if progress != nil {
				progress(done, offlineModelWantSize)
			}
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			_ = target.Close()
			return "", fmt.Errorf("read embedding model: %w", readErr)
		}
	}
	if done != offlineModelWantSize {
		_ = target.Close()
		return "", fmt.Errorf("embedding model incomplete: got %d of %d bytes", done, offlineModelWantSize)
	}
	if sum := hex.EncodeToString(hasher.Sum(nil)); sum != offlineModelWantSHA {
		_ = target.Close()
		return "", fmt.Errorf("embedding model checksum mismatch (got %s) - refusing to install it", sum)
	}
	if err := target.Sync(); err != nil {
		_ = target.Close()
		return "", fmt.Errorf("sync staged embedding model: %w", err)
	}
	if err := target.Close(); err != nil {
		return "", fmt.Errorf("close staged embedding model: %w", err)
	}
	keep = true
	return tmpDir, nil
}

// ImportModelFromGGUF imports the pinned embedding GGUF into the managed
// Ollama model store without using the network. It starts a private loopback
// Ollama server on an isolated port, registers the model, verifies its
// embedding dimension, and stops that server again. A live managed Ollama
// recorded by this SAGE home is refused so provisioning cannot race a node;
// an unrelated listener on the default port does not block the private import.
func (m *Manager) ImportModelFromGGUF(ctx context.Context, ggufPath string, status func(string), progress func(done, total int64)) error {
	if status == nil {
		status = func(string) {}
	}
	if m.model != ModelName || m.dim != ModelDimension {
		return fmt.Errorf("offline pack currently provisions only %s (%d dimensions); configured model is %s (%d)", ModelName, ModelDimension, m.model, m.dim)
	}
	if m.managedRuntimeRunning() {
		return fmt.Errorf("stop the managed Ollama runtime before provisioning an offline embedding model")
	}
	bin, ok := m.BinaryPath()
	if !ok {
		return fmt.Errorf("ollama runtime not installed yet")
	}
	status("verifying embedding model")
	tmpDir, err := m.copyPinnedGGUF(ctx, ggufPath, progress)
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()
	port, err := reserveLoopbackPort(ctx)
	if err != nil {
		return err
	}
	env := m.envForPort(port)
	logf, err := os.OpenFile(m.logFilePath(), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return fmt.Errorf("open Ollama provisioning log: %w", err)
	}
	serveCtx, cancelServe := context.WithCancel(context.Background())
	cmd := exec.CommandContext(serveCtx, bin, "serve")
	cmd.Stdout = logf
	cmd.Stderr = logf
	cmd.Env = env
	cmd.SysProcAttr = sidecarSysProcAttr()
	if err := cmd.Start(); err != nil {
		_ = logf.Close()
		cancelServe()
		return fmt.Errorf("start private Ollama provisioning server: %w", err)
	}
	exited := make(chan struct{})
	var serveErr error
	go func() {
		serveErr = cmd.Wait()
		_ = logf.Close()
		close(exited)
	}()
	defer func() {
		killSidecar(cmd.Process.Pid)
		cancelServe()
		select {
		case <-exited:
		case <-time.After(5 * time.Second):
			_ = cmd.Process.Kill()
		}
	}()
	baseURL := "http://127.0.0.1:" + strconv.Itoa(port)
	deadline := time.Now().Add(60 * time.Second)
	for !ollamaAPIReachable(ctx, baseURL) {
		select {
		case <-exited:
			return fmt.Errorf("private Ollama provisioning server exited: %v", serveErr)
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("private Ollama provisioning server did not become ready")
		}
		time.Sleep(250 * time.Millisecond)
	}
	modelfile := "FROM " + defaultModelGGUFFilename + "\n"
	if err := os.WriteFile(filepath.Join(tmpDir, "Modelfile"), []byte(modelfile), 0o600); err != nil {
		return fmt.Errorf("write embedding Modelfile: %w", err)
	}
	status("registering embedding model")
	create := exec.CommandContext(ctx, bin, "create", m.model, "-f", "Modelfile")
	create.Dir = tmpDir
	create.Env = env
	if out, createErr := create.CombinedOutput(); createErr != nil {
		return fmt.Errorf("ollama create %s: %w: %s", m.model, createErr, strings.TrimSpace(string(out)))
	}
	probe := &Manager{dataDir: m.dataDir, port: port, model: m.model, dim: m.dim}
	readyDeadline := time.Now().Add(120 * time.Second)
	for !probe.ModelReady(ctx) {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		if time.Now().After(readyDeadline) {
			return fmt.Errorf("%s was created but did not answer the %d-dimension embedding probe", m.model, m.dim)
		}
		time.Sleep(500 * time.Millisecond)
	}
	return nil
}
