package rerankd

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// ImportModel installs the pinned reranker GGUF from local storage after
// verifying its exact size and SHA-256. It never uses the network and replaces
// ModelPath atomically only after every byte has verified.
func (m *Manager) ImportModel(ctx context.Context, sourcePath string, progress func(done, total int64)) error {
	info, err := os.Stat(sourcePath)
	if err != nil {
		return fmt.Errorf("inspect reranker model: %w", err)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("reranker model must be a regular file")
	}
	if info.Size() != modelWantSize {
		return fmt.Errorf("reranker model size mismatch (got %d, expected %d) - refusing it", info.Size(), modelWantSize)
	}
	destination := m.ModelPath()
	if destInfo, statErr := os.Lstat(destination); statErr == nil {
		if destInfo.Mode()&os.ModeSymlink != 0 || !destInfo.Mode().IsRegular() {
			return fmt.Errorf("reranker model destination must be a regular file")
		}
	} else if !os.IsNotExist(statErr) {
		return fmt.Errorf("inspect reranker model destination: %w", statErr)
	}
	if mkdirErr := os.MkdirAll(filepath.Dir(destination), 0o755); mkdirErr != nil {
		return fmt.Errorf("create reranker models dir: %w", mkdirErr)
	}
	source, err := os.Open(sourcePath) //nolint:gosec // operator-supplied local model is size-checked and hashed before use
	if err != nil {
		return fmt.Errorf("open reranker model: %w", err)
	}
	defer func() { _ = source.Close() }()
	tmp, err := os.CreateTemp(filepath.Dir(destination), ".reranker-model-*")
	if err != nil {
		return fmt.Errorf("create temporary reranker model: %w", err)
	}
	tmpPath := tmp.Name()
	keep := false
	defer func() {
		_ = tmp.Close()
		if !keep {
			_ = os.Remove(tmpPath)
		}
	}()
	hasher := sha256.New()
	buf := make([]byte, 1<<20)
	var done int64
	for {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		n, readErr := source.Read(buf)
		if n > 0 {
			if _, writeErr := tmp.Write(buf[:n]); writeErr != nil {
				return fmt.Errorf("write reranker model: %w", writeErr)
			}
			_, _ = hasher.Write(buf[:n])
			done += int64(n)
			if done > modelWantSize {
				return fmt.Errorf("reranker model larger than pinned size - refusing it")
			}
			if progress != nil {
				progress(done, modelWantSize)
			}
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return fmt.Errorf("read reranker model: %w", readErr)
		}
	}
	if done != modelWantSize {
		return fmt.Errorf("reranker model incomplete: got %d of %d bytes", done, modelWantSize)
	}
	if sum := hex.EncodeToString(hasher.Sum(nil)); sum != modelWantSHA {
		return fmt.Errorf("reranker model checksum mismatch (got %s) - refusing to install it", sum)
	}
	if err := tmp.Sync(); err != nil {
		return fmt.Errorf("sync reranker model: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close reranker model: %w", err)
	}
	if err := source.Close(); err != nil {
		return fmt.Errorf("close source reranker model: %w", err)
	}
	if err := os.Rename(tmpPath, destination); err != nil {
		return fmt.Errorf("install reranker model: %w", err)
	}
	keep = true
	return nil
}
