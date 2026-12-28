package ollamad

import (
	"archive/tar"
	"archive/zip"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/klauspost/compress/zstd"
)

const engineRelease = "v0.31.1"

// DarwinARM64ExecutableBytes is the unpacked ollama in the pinned Mac archive.
const DarwinARM64ExecutableBytes int64 = 66_986_864

type engineAsset struct {
	name   string
	sha256 string
	size   int64
	format string // "tar.gz" | "tar.zst" | "zip"
}

var engineAssets = map[string]engineAsset{
	"darwin/amd64":  {"ollama-darwin.tgz", "0c4f92389fcc1f651c17282e2eaffd68c8d3d06e1f7b307604102ad0e09a10c9", 129037451, "tar.gz"},
	"darwin/arm64":  {"ollama-darwin.tgz", "0c4f92389fcc1f651c17282e2eaffd68c8d3d06e1f7b307604102ad0e09a10c9", 129037451, "tar.gz"},
	"linux/amd64":   {"ollama-linux-amd64.tar.zst", "d297381efc136451f6fabb9dd644a67f70fe51c16815a0c4a95ff0e327a3afb4", 1408625102, "tar.zst"},
	"linux/arm64":   {"ollama-linux-arm64.tar.zst", "47c82a67e59e060a735d1cb50a2acf020126a3a4be3f6847d5b58b7dd59620b6", 1528984840, "tar.zst"},
	"windows/amd64": {"ollama-windows-amd64.zip", "9ecf5a631561c7dff3a143925f11e2008327be738a7279fcf0c5462b9c422700", 1497028570, "zip"},
	"windows/arm64": {"ollama-windows-arm64.zip", "f529ac520435fba895f652922ef0dc7f1be1b951bcea5eaf360701c06d3f5e82", 16171764, "zip"},
}

const maxExtractedBytes int64 = 8 << 30

var (
	engineBaseURL  = "https://github.com/ollama/ollama/releases/download/" + engineRelease + "/"
	engineAssetFor = func() (engineAsset, bool) {
		a, ok := engineAssets[runtime.GOOS+"/"+runtime.GOARCH]
		return a, ok
	}
)

func (m *Manager) InstallSupported() bool {
	_, ok := engineAssetFor()
	return ok
}

// PinnedEngineFilename returns the exact Ollama runtime archive name expected
// for this host, so an offline pack can stage the same verified artifact.
func PinnedEngineFilename() string {
	asset, ok := engineAssetFor()
	if !ok {
		return ""
	}
	return asset.name
}

func (m *Manager) EngineSizeBytes() int64 {
	a, ok := engineAssetFor()
	if !ok {
		return 0
	}
	return a.size
}

// OfflineEngineIntact checks the installed binary without starting it. On
// Apple Silicon check the same candidate that managedBinaryPath will launch:
// a second copy must not hide a broken higher-priority executable.
func (m *Manager) OfflineEngineIntact() bool {
	if runtime.GOOS == "darwin" && runtime.GOARCH == "arm64" {
		st, err := os.Stat(m.managedBinaryPath())
		return err == nil && st.Mode().IsRegular() && st.Size() == DarwinARM64ExecutableBytes && st.Mode()&0o100 != 0
	}
	for _, path := range m.managedBinaryCandidates() {
		if st, err := os.Stat(path); err == nil && st.Mode().IsRegular() && st.Size() > 0 {
			return true
		}
	}
	return false
}

func (m *Manager) installedRuntimeRuns(ctx context.Context) bool {
	cmd := exec.CommandContext(ctx, m.managedBinaryPath(), "--version")
	cmd.Env = m.childEnv()
	return cmd.Run() == nil
}

func (m *Manager) installVerifiedEngineArchive(ctx context.Context, asset engineAsset, archivePath string, installed func() bool) error {
	tmpDir := m.engineDir() + ".part"
	_ = os.RemoveAll(tmpDir)
	if mkdirErr := os.MkdirAll(tmpDir, 0o755); mkdirErr != nil {
		return fmt.Errorf("create runtime dir: %w", mkdirErr)
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()
	var err error
	switch asset.format {
	case "tar.gz":
		err = extractTarGz(archivePath, tmpDir)
	case "tar.zst":
		err = extractTarZst(archivePath, tmpDir)
	case "zip":
		err = extractZip(archivePath, tmpDir)
	default:
		err = fmt.Errorf("unknown archive format %q", asset.format)
	}
	if err != nil {
		return fmt.Errorf("extract Ollama runtime: %w", err)
	}
	if !binaryExistsIn(tmpDir) {
		return fmt.Errorf("ollama runtime archive did not contain %s", binaryName)
	}
	if installed() && m.installedRuntimeRuns(ctx) {
		return nil
	}
	_ = os.RemoveAll(m.engineDir())
	if err := os.Rename(tmpDir, m.engineDir()); err != nil {
		return fmt.Errorf("install Ollama runtime: %w", err)
	}
	return nil
}

func (m *Manager) InstallEngine(ctx context.Context, progress func(done, total int64)) error {
	if m.EngineInstalled() {
		return nil
	}
	m.dlMu.Lock()
	if m.installing {
		m.dlMu.Unlock()
		return fmt.Errorf("an Ollama runtime install is already in progress")
	}
	m.installing = true
	m.dlDone, m.dlTotal = 0, m.EngineSizeBytes()
	m.dlMu.Unlock()
	defer func() {
		m.dlMu.Lock()
		m.installing = false
		m.dlMu.Unlock()
	}()
	asset, ok := engineAssetFor()
	if !ok {
		return fmt.Errorf("no pinned Ollama runtime for %s/%s", runtime.GOOS, runtime.GOARCH)
	}
	if err := os.MkdirAll(m.dataDir, 0o755); err != nil {
		return err
	}
	tmpArchive := filepath.Join(m.dataDir, asset.name+".part")
	f, err := os.Create(tmpArchive)
	if err != nil {
		return fmt.Errorf("create temp archive: %w", err)
	}
	defer func() {
		_ = f.Close()
		_ = os.Remove(tmpArchive)
	}()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, engineBaseURL+asset.name, nil)
	if err != nil {
		return err
	}
	resp, err := (&http.Client{Timeout: 0}).Do(req)
	if err != nil {
		return fmt.Errorf("download Ollama runtime: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("download Ollama runtime: http %d", resp.StatusCode)
	}
	hasher := sha256.New()
	var done int64
	buf := make([]byte, 1<<20)
	for {
		n, rerr := resp.Body.Read(buf)
		if n > 0 {
			chunk := buf[:n]
			if _, writeErr := f.Write(chunk); writeErr != nil {
				return fmt.Errorf("write runtime archive: %w", writeErr)
			}
			_, _ = hasher.Write(chunk)
			done += int64(n)
			if done > asset.size {
				return fmt.Errorf("ollama runtime archive larger than pinned size - refusing it")
			}
			m.dlMu.Lock()
			m.dlDone = done
			m.dlMu.Unlock()
			if progress != nil {
				progress(done, asset.size)
			}
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return fmt.Errorf("download Ollama runtime: %w", rerr)
		}
	}
	if done != asset.size {
		return fmt.Errorf("ollama runtime download incomplete: got %d of %d bytes", done, asset.size)
	}
	if sum := hex.EncodeToString(hasher.Sum(nil)); sum != asset.sha256 {
		return fmt.Errorf("ollama runtime checksum mismatch (got %s) - refusing to install it", sum)
	}
	if closeErr := f.Close(); closeErr != nil {
		return fmt.Errorf("close runtime archive: %w", closeErr)
	}

	return m.installVerifiedEngineArchive(ctx, asset, tmpArchive, m.EngineInstalled)
}

// InstallEngineFromFile installs the pinned Ollama runtime archive from local
// storage after verifying its exact size and SHA-256. It never uses the
// network and never changes the node's model directory.
func (m *Manager) InstallEngineFromFile(ctx context.Context, archivePath string, progress func(done, total int64)) error {
	installed := m.EngineInstalled
	if runtime.GOOS == "darwin" && runtime.GOARCH == "arm64" {
		installed = m.OfflineEngineIntact
	}
	if installed() && m.installedRuntimeRuns(ctx) {
		return nil
	}
	m.dlMu.Lock()
	if m.installing {
		m.dlMu.Unlock()
		return fmt.Errorf("an Ollama runtime install is already in progress")
	}
	m.installing = true
	m.dlDone, m.dlTotal = 0, m.EngineSizeBytes()
	m.dlMu.Unlock()
	defer func() {
		m.dlMu.Lock()
		m.installing = false
		m.dlMu.Unlock()
	}()
	asset, ok := engineAssetFor()
	if !ok {
		return fmt.Errorf("no pinned Ollama runtime for %s/%s", runtime.GOOS, runtime.GOARCH)
	}
	info, err := os.Stat(archivePath)
	if err != nil {
		return fmt.Errorf("inspect Ollama runtime archive: %w", err)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("expected a regular file for the Ollama runtime archive")
	}
	if info.Size() != asset.size {
		return fmt.Errorf("local Ollama runtime archive size mismatch (got %d, expected %d) - refusing it", info.Size(), asset.size)
	}
	if mkErr := os.MkdirAll(m.dataDir, 0o700); mkErr != nil {
		return mkErr
	}
	file, err := os.Open(archivePath) //nolint:gosec // operator-supplied local archive is staged into m.dataDir and hashed before use
	if err != nil {
		return fmt.Errorf("open Ollama runtime archive: %w", err)
	}
	defer func() { _ = file.Close() }()
	staged, err := os.CreateTemp(m.dataDir, ".ollama-offline-*.archive")
	if err != nil {
		return fmt.Errorf("create staged Ollama runtime archive: %w", err)
	}
	stagedPath := staged.Name()
	defer func() {
		_ = staged.Close()
		_ = os.Remove(stagedPath)
	}()
	hasher := sha256.New()
	var done int64
	buf := make([]byte, 1<<20)
	for {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		n, rerr := file.Read(buf)
		if n > 0 {
			done += int64(n)
			if done > asset.size {
				return fmt.Errorf("local Ollama runtime archive grew past expected %d bytes - refusing it", asset.size)
			}
			if _, werr := staged.Write(buf[:n]); werr != nil {
				return fmt.Errorf("stage Ollama runtime archive: %w", werr)
			}
			_, _ = hasher.Write(buf[:n])
			m.dlMu.Lock()
			m.dlDone = done
			m.dlMu.Unlock()
			if progress != nil {
				progress(done, asset.size)
			}
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return fmt.Errorf("read Ollama runtime archive: %w", rerr)
		}
	}
	if done != asset.size {
		return fmt.Errorf("ollama runtime archive incomplete: got %d of %d bytes", done, asset.size)
	}
	if sum := hex.EncodeToString(hasher.Sum(nil)); sum != asset.sha256 {
		return fmt.Errorf("ollama runtime checksum mismatch (got %s) - refusing to install it", sum)
	}
	if closeErr := staged.Close(); closeErr != nil {
		return fmt.Errorf("close staged Ollama runtime archive: %w", closeErr)
	}
	return m.installVerifiedEngineArchive(ctx, asset, stagedPath, installed)
}

func pathWithinRoot(root, candidate string) bool {
	rel, err := filepath.Rel(filepath.Clean(root), filepath.Clean(candidate))
	return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

func binaryExistsIn(root string) bool {
	exe := binaryName
	if runtime.GOOS == "windows" {
		exe += ".exe"
	}
	resolvedRoot, err := filepath.EvalSymlinks(root)
	if err != nil {
		resolvedRoot = filepath.Clean(root)
	}
	for _, p := range []string{
		filepath.Join(root, exe),
		filepath.Join(root, "bin", exe),
		filepath.Join(root, "ollama", exe),
	} {
		resolved, rerr := filepath.EvalSymlinks(p)
		if rerr != nil {
			continue
		}
		if !pathWithinRoot(resolvedRoot, resolved) {
			continue
		}
		if st, serr := os.Stat(resolved); serr == nil && st.Mode().IsRegular() {
			return true
		}
	}
	return false
}

func extractTarGz(src, dst string) error {
	f, err := os.Open(src)
	if err != nil {
		return err
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		return err
	}
	defer func() { _ = gz.Close() }()
	return extractTar(gz, dst)
}

func extractTarZst(src, dst string) error {
	f, err := os.Open(src)
	if err != nil {
		return err
	}
	defer f.Close()
	zr, err := zstd.NewReader(f)
	if err != nil {
		return err
	}
	defer zr.Close()
	return extractTar(zr, dst)
}

func extractTar(r io.Reader, dst string) error {
	tr := tar.NewReader(r)
	root := filepath.Clean(dst)
	dstRoot, err := os.OpenRoot(root)
	if err != nil {
		return err
	}
	defer func() { _ = dstRoot.Close() }()
	var total uint64
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		name, ok := safeArchiveName(hdr.Name)
		if !ok {
			continue
		}
		path, err := safeArchivePath(dst, name)
		if err != nil {
			return err
		}
		switch hdr.Typeflag {
		case tar.TypeDir:
			if err := dstRoot.MkdirAll(name, 0o755); err != nil {
				return err
			}
		case tar.TypeReg:
			if hdr.Size < 0 {
				return fmt.Errorf("archive entry %q has negative size", name)
			}
			size := uint64(hdr.Size)
			if size > uint64(maxExtractedBytes) || total > uint64(maxExtractedBytes)-size {
				return fmt.Errorf("archive expands past the %dGB safety cap", maxExtractedBytes>>30)
			}
			total += size
			mode := os.FileMode(0o644)
			if hdr.FileInfo().Mode()&0o111 != 0 {
				mode = 0o755
			}
			if err := writeLimitedFileInRoot(dstRoot, name, tr, hdr.Size, mode); err != nil {
				return err
			}
		case tar.TypeSymlink:
			// A symlink's target is resolved relative to the link's OWN real
			// directory (after resolving any existing symlinks along its parent)
			// so chained symlinks like a/b -> .. followed by a/b/x -> ../../out
			// cannot escape the extraction root.
			target := filepath.Clean(hdr.Linkname)
			if !archiveTargetWithinRoot(root, filepath.Dir(path), target) {
				continue
			}
			if dir := filepath.Dir(name); dir != "." {
				if err := dstRoot.MkdirAll(dir, 0o755); err != nil {
					return err
				}
			}
			realRoot, rerr := filepath.EvalSymlinks(root)
			if rerr != nil {
				realRoot = root
			}
			realParent, perr := filepath.EvalSymlinks(filepath.Dir(path))
			if perr != nil || !pathWithinRoot(realRoot, realParent) || !archiveTargetWithinRoot(realRoot, realParent, target) {
				return fmt.Errorf("archive symlink %q escapes extract root", name)
			}
			_ = dstRoot.Symlink(target, name)
		case tar.TypeLink:
			// A hard link's target is an archive-relative path (relative to the root),
			// referencing an already-extracted file. Confine it inside os.Root too.
			target := filepath.Clean(hdr.Linkname)
			if !archiveTargetWithinRoot(root, root, target) {
				continue
			}
			if dir := filepath.Dir(name); dir != "." {
				if err := dstRoot.MkdirAll(dir, 0o755); err != nil {
					return err
				}
			}
			_ = dstRoot.Link(target, name)
		}
	}
}

func extractZip(src, dst string) error {
	zr, err := zip.OpenReader(src)
	if err != nil {
		return err
	}
	defer func() { _ = zr.Close() }()
	dstRoot, err := os.OpenRoot(filepath.Clean(dst))
	if err != nil {
		return err
	}
	defer func() { _ = dstRoot.Close() }()
	var total uint64
	for _, f := range zr.File {
		name, ok := safeArchiveName(f.Name)
		if !ok {
			continue
		}
		if _, err := safeArchivePath(dst, name); err != nil {
			return err
		}
		if f.FileInfo().IsDir() {
			if mkdirErr := dstRoot.MkdirAll(name, 0o755); mkdirErr != nil {
				return mkdirErr
			}
			continue
		}
		if !f.Mode().IsRegular() {
			continue
		}
		if f.UncompressedSize64 > uint64(maxExtractedBytes) || total > uint64(maxExtractedBytes)-f.UncompressedSize64 {
			return fmt.Errorf("archive expands past the %dGB safety cap", maxExtractedBytes>>30)
		}
		total += f.UncompressedSize64
		rc, err := f.Open()
		if err != nil {
			return err
		}
		mode := os.FileMode(0o644)
		if f.Mode()&0o111 != 0 || strings.HasSuffix(strings.ToLower(name), ".exe") {
			mode = 0o755
		}
		err = writeLimitedFileInRoot(dstRoot, name, rc, int64(f.UncompressedSize64), mode)
		_ = rc.Close()
		if err != nil {
			return err
		}
	}
	return nil
}

func safeArchiveName(raw string) (string, bool) {
	clean := filepath.Clean(raw)
	if clean == "." || clean == ".." || filepath.IsAbs(clean) ||
		strings.HasPrefix(clean, ".."+string(filepath.Separator)) ||
		strings.HasPrefix(clean, ".git"+string(filepath.Separator)) {
		return "", false
	}
	return clean, true
}

// archiveTargetWithinRoot reports whether a link target (symlink or hard link),
// resolved relative to baseDir, stays inside root. Absolute targets and any target
// whose resolved path escapes root are rejected — validating the RESOLVED path (not
// just the target string) is what makes extracting an archive's links safe against
// arbitrary file write (go/unsafe-unzip-symlink).
func archiveTargetWithinRoot(root, baseDir, linkname string) bool {
	if linkname == "" || filepath.IsAbs(linkname) {
		return false
	}
	resolved := filepath.Join(baseDir, linkname) // Join cleans the joined path
	rel, err := filepath.Rel(root, resolved)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return false
	}
	return true
}

func safeArchivePath(dst, name string) (string, error) {
	if _, ok := safeArchiveName(name); !ok {
		return "", fmt.Errorf("unsafe archive entry %q", name)
	}
	root := filepath.Clean(dst)
	path := filepath.Join(root, name)
	rel, err := filepath.Rel(root, path)
	if err != nil || rel == ".." || filepath.IsAbs(rel) ||
		strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("archive entry escapes destination: %s", name)
	}
	return path, nil
}

func writeLimitedFileInRoot(dstRoot *os.Root, name string, r io.Reader, size int64, mode os.FileMode) error {
	if dir := filepath.Dir(name); dir != "." {
		if err := dstRoot.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	f, err := dstRoot.OpenFile(name, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, mode)
	if err != nil {
		return err
	}
	n, cerr := io.Copy(f, io.LimitReader(r, size+1))
	if err := f.Close(); err != nil {
		return err
	}
	if cerr != nil {
		return cerr
	}
	if n > size {
		return fmt.Errorf("%s: content exceeds declared size", filepath.Base(name))
	}
	return nil
}
