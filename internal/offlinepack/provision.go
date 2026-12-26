package offlinepack

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"time"

	"github.com/l33tdawg/sage/internal/ollamad"
	"github.com/l33tdawg/sage/internal/rerankd"
)

const (
	packFolderName = "offline-pack"
	packPointer    = "offline-pack.path"
	packMarker     = "offline-pack.installed"
)

var (
	installedEmbeddingBytes = ollamad.DefaultModelGGUFSizeBytes
	installedRerankerBytes  = int64(rerankd.ModelSizeBytes)
)

// ResolveDirectory returns the offline pack source without copying it. A fixed
// <SAGE_HOME>/offline-pack directory wins; otherwise <SAGE_HOME>/offline-pack.path
// points at a folder selected through the native macOS picker.
func ResolveDirectory(sageHome string) (string, bool, error) {
	sageHome = strings.TrimSpace(sageHome)
	if sageHome == "" {
		return "", false, fmt.Errorf("SAGE home is required")
	}
	direct := filepath.Join(sageHome, packFolderName)
	if info, err := os.Stat(direct); err == nil && info.IsDir() {
		canonical, canonicalErr := canonicalDirectory(direct)
		if canonicalErr != nil {
			return "", false, canonicalErr
		}
		return canonical, true, nil
	} else if err != nil && !os.IsNotExist(err) {
		return "", false, fmt.Errorf("inspect offline model pack folder: %w", err)
	}
	raw, err := os.ReadFile(filepath.Join(sageHome, packPointer))
	if os.IsNotExist(err) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("read offline model pack path: %w", err)
	}
	selected := strings.TrimRight(string(raw), "\r\n")
	if selected == "" {
		return "", false, fmt.Errorf("offline model pack path is empty")
	}
	if !filepath.IsAbs(selected) {
		return "", false, fmt.Errorf("offline model pack path must be absolute")
	}
	// The native picker supports external drives, so the selected folder
	// can be outside the SAGE home. Require an accessible directory.
	folder, err := os.OpenRoot(selected)
	if err != nil {
		return "", false, fmt.Errorf("configured offline model pack folder is unavailable: %s", selected)
	}
	defer func() { _ = folder.Close() }()
	canonical, err := canonicalDirectory(folder.Name())
	if err != nil {
		return "", false, err
	}
	return canonical, true, nil
}

func canonicalDirectory(path string) (string, error) {
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		return "", fmt.Errorf("resolve offline model pack folder: %w", err)
	}
	absolute, err := filepath.Abs(resolved)
	if err != nil {
		return "", fmt.Errorf("absolute offline model pack folder: %w", err)
	}
	return absolute, nil
}

func modTimeFingerprint(value time.Time) string {
	if value.IsZero() {
		return ""
	}
	return fmt.Sprintf("%d.%d", value.Unix(), value.Nanosecond())
}

func packFileFingerprint(packDir string) (string, error) {
	entries, err := os.ReadDir(packDir)
	if err != nil {
		return "", fmt.Errorf("read offline model pack directory: %w", err)
	}
	var lines []string
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasPrefix(name, ".") {
			continue
		}
		info, statErr := os.Stat(filepath.Join(packDir, name))
		if statErr != nil {
			return "", fmt.Errorf("inspect offline model pack entry %q: %w", name, statErr)
		}
		if !info.Mode().IsRegular() {
			continue
		}
		lines = append(lines, fmt.Sprintf("%s\t%d\t%s", name, info.Size(), modTimeFingerprint(info.ModTime())))
	}
	if len(lines) == 0 {
		return "", nil
	}
	sort.Strings(lines)
	return strings.Join(lines, "\n") + "\n", nil
}

// PackFingerprint mirrors the native shell's marker fingerprint byte-for-byte.
// It includes the canonical pack directory, every regular non-hidden pack file
// (name, size, nanosecond mtime), and the canonical bundled daemon identity.
func PackFingerprint(packDir, daemonPath string) (string, error) {
	canonicalPack, err := canonicalDirectory(packDir)
	if err != nil {
		return "", err
	}
	entries, err := packFileFingerprint(canonicalPack)
	if err != nil {
		return "", err
	}
	if entries == "" {
		return "", nil
	}
	canonicalDaemon, err := filepath.EvalSymlinks(daemonPath)
	if err != nil {
		return "", fmt.Errorf("resolve bundled SAGE daemon for offline pack: %w", err)
	}
	canonicalDaemon, err = filepath.Abs(canonicalDaemon)
	if err != nil {
		return "", fmt.Errorf("absolute bundled SAGE daemon: %w", err)
	}
	info, err := os.Stat(canonicalDaemon)
	if err != nil {
		return "", fmt.Errorf("inspect bundled SAGE daemon for offline pack: %w", err)
	}
	return fmt.Sprintf(
		"pack\t%s\n%sdaemon\t%s\t%d\t%s\n",
		canonicalPack,
		entries,
		canonicalDaemon,
		info.Size(),
		modTimeFingerprint(info.ModTime()),
	), nil
}

func markerPath(sageHome string) string {
	return filepath.Join(sageHome, packMarker)
}

func regularNonEmpty(path string) bool {
	info, err := os.Stat(path)
	return err == nil && info.Mode().IsRegular() && info.Size() > 0
}

func regularSize(path string, want int64) bool {
	info, err := os.Stat(path)
	return err == nil && info.Mode().IsRegular() && info.Size() == want
}

// installedArtifactsIntact distinguishes a completed install from a stale
// source marker. Checking the final paths and pinned model sizes keeps the
// common startup path cheap while letting missing or truncated outputs trigger
// an idempotent repair from the still-local pack.
func installedArtifactsIntact(sageHome string) bool {
	exe := ""
	if runtime.GOOS == "windows" {
		exe = ".exe"
	}
	ollamaInstalled := false
	for _, candidate := range []string{
		filepath.Join(sageHome, "ollama", "ollama"+exe),
		filepath.Join(sageHome, "ollama", "bin", "ollama"+exe),
		filepath.Join(sageHome, "ollama", "ollama", "ollama"+exe),
	} {
		if regularNonEmpty(candidate) {
			ollamaInstalled = true
			break
		}
	}
	if !ollamaInstalled {
		return false
	}
	embeddingBlob := filepath.Join(
		sageHome,
		"ollama-models",
		"blobs",
		"sha256-"+ollamad.DefaultModelGGUFSHA256,
	)
	if !regularSize(embeddingBlob, installedEmbeddingBytes) {
		return false
	}
	embeddingManifest := filepath.Join(
		sageHome,
		"ollama-models",
		"manifests",
		"registry.ollama.ai",
		"library",
		ollamad.ModelName,
		"latest",
	)
	if !regularNonEmpty(embeddingManifest) {
		return false
	}
	if !regularNonEmpty(filepath.Join(sageHome, "llama.cpp", "llama-server"+exe)) {
		return false
	}
	return regularSize(
		filepath.Join(sageHome, "models", rerankd.ModelFilename()),
		installedRerankerBytes,
	)
}

// NeedsProvisioning reports whether the configured pack/daemon fingerprint
// differs from the last successfully installed marker, or whether any pinned
// output it should represent is missing or truncated.
func NeedsProvisioning(sageHome, daemonPath string) (bool, string, error) {
	packDir, ok, err := ResolveDirectory(sageHome)
	if err != nil || !ok {
		return false, "", err
	}
	fingerprint, err := PackFingerprint(packDir, daemonPath)
	if err != nil || fingerprint == "" {
		return false, "", err
	}
	current, err := os.ReadFile(markerPath(sageHome))
	if err == nil && string(current) == fingerprint && installedArtifactsIntact(sageHome) {
		return false, fingerprint, nil
	}
	if err != nil && !os.IsNotExist(err) {
		return false, "", fmt.Errorf("read offline model pack marker: %w", err)
	}
	return true, fingerprint, nil
}

// MarkProvisioned records a successful verified install atomically.
func MarkProvisioned(sageHome, fingerprint string) error {
	if err := os.MkdirAll(sageHome, 0o700); err != nil {
		return fmt.Errorf("create SAGE home for pack marker: %w", err)
	}
	file, err := os.CreateTemp(sageHome, ".offline-pack.installed.*")
	if err != nil {
		return fmt.Errorf("create offline model pack marker: %w", err)
	}
	temporary := file.Name()
	keep := false
	defer func() {
		_ = file.Close()
		if !keep {
			_ = os.Remove(temporary)
		}
	}()
	if err := file.Chmod(0o600); err != nil {
		return fmt.Errorf("secure offline model pack marker: %w", err)
	}
	if _, err := file.WriteString(fingerprint); err != nil {
		return fmt.Errorf("write offline model pack marker: %w", err)
	}
	if err := file.Sync(); err != nil {
		return fmt.Errorf("sync offline model pack marker: %w", err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("close offline model pack marker: %w", err)
	}
	if err := os.Rename(temporary, markerPath(sageHome)); err != nil {
		return fmt.Errorf("install offline model pack marker: %w", err)
	}
	keep = true
	return nil
}

// ProvisionIfPresent installs the configured local pack when its fingerprint
// has changed. It returns true only when a fresh installation ran.
func ProvisionIfPresent(
	ctx context.Context,
	sageHome string,
	daemonPath string,
	ollama OllamaInstaller,
	reranker RerankerInstaller,
	report func(Event),
) (bool, error) {
	needed, fingerprint, err := NeedsProvisioning(sageHome, daemonPath)
	if err != nil || !needed {
		return false, err
	}
	packDir, ok, err := ResolveDirectory(sageHome)
	if err != nil {
		return false, err
	}
	if !ok {
		return false, nil
	}
	sources, err := SourcesFromDirectory(packDir)
	if err != nil {
		return false, err
	}
	if err := Install(ctx, ollama, reranker, sources, report); err != nil {
		return false, err
	}
	if err := MarkProvisioned(sageHome, fingerprint); err != nil {
		return false, err
	}
	return true, nil
}
