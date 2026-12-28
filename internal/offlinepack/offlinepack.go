// Package offlinepack stages SAGE's managed semantic-memory runtimes and model
// weights from local files without making network requests.
package offlinepack

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/l33tdawg/sage/internal/ollamad"
	"github.com/l33tdawg/sage/internal/rerankd"
)

// Sources are the four local artifacts needed for a complete managed
// embedding and reranking setup.
type Sources struct {
	OllamaRuntime   string
	EmbeddingModel  string
	RerankerRuntime string
	RerankerModel   string
}

// Event is one progress update from Install. Step names are stable for CLI
// and future UI consumers.
type Event struct {
	Step   string
	Status string
	Done   int64
	Total  int64
}

// SourcesFromDirectory resolves the exact pinned platform filenames inside dir.
func SourcesFromDirectory(dir string) (Sources, error) {
	ollamaRuntime := ollamad.PinnedEngineFilename()
	if ollamaRuntime == "" {
		return Sources{}, fmt.Errorf("no pinned Ollama runtime is available for this platform")
	}
	rerankerRuntime := rerankd.PinnedEngineFilename()
	if rerankerRuntime == "" {
		return Sources{}, fmt.Errorf("no pinned llama.cpp reranker runtime is available for this platform")
	}
	return Sources{
		OllamaRuntime:   filepath.Join(dir, ollamaRuntime),
		EmbeddingModel:  filepath.Join(dir, ollamad.ModelFilename()),
		RerankerRuntime: filepath.Join(dir, rerankerRuntime),
		RerankerModel:   filepath.Join(dir, rerankd.ModelFilename()),
	}, nil
}

// Validate checks that every required local artifact is present as a regular
// non-empty file before any installation step begins.
func Validate(sources Sources) error {
	for _, item := range []struct {
		label string
		path  string
	}{
		{"Ollama runtime", sources.OllamaRuntime},
		{"embedding model", sources.EmbeddingModel},
		{"reranker runtime", sources.RerankerRuntime},
		{"reranker model", sources.RerankerModel},
	} {
		path := strings.TrimSpace(item.path)
		if path == "" {
			return fmt.Errorf("%s path is required", item.label)
		}
		info, err := os.Stat(path)
		if err != nil {
			return fmt.Errorf("inspect %s: %w", item.label, err)
		}
		if !info.Mode().IsRegular() || info.Size() == 0 {
			return fmt.Errorf("%s must be a non-empty regular file", item.label)
		}
	}
	return nil
}

// OllamaInstaller is the managed Ollama surface offline provisioning needs.
type OllamaInstaller interface {
	InstallEngineFromFile(context.Context, string, func(done, total int64)) error
	ImportModelFromGGUF(context.Context, string, func(string), func(done, total int64)) error
}

// RerankerInstaller is the managed llama.cpp sidecar surface offline
// provisioning needs.
type RerankerInstaller interface {
	InstallEngineFromFile(context.Context, string, func(done, total int64)) error
	ImportModel(context.Context, string, func(done, total int64)) error
}

// Install verifies and stages all four artifacts into the managed SAGE
// runtimes. Each step is independently idempotent and content-pinned by the
// underlying manager.
func Install(
	ctx context.Context,
	ollama OllamaInstaller,
	reranker RerankerInstaller,
	sources Sources,
	report func(Event),
) error {
	if ollama == nil || reranker == nil {
		return fmt.Errorf("offline model managers are required")
	}
	if err := Validate(sources); err != nil {
		return err
	}
	emit := func(event Event) {
		if report != nil {
			report(event)
		}
	}
	runStep := func(step, label string, invoke func(func(done, total int64)) error) error {
		emit(Event{Step: step, Status: "running"})
		err := invoke(func(done, total int64) {
			emit(Event{Step: step, Status: "progress", Done: done, Total: total})
		})
		if err != nil {
			emit(Event{Step: step, Status: "failed"})
			return fmt.Errorf("%s: %w", label, err)
		}
		emit(Event{Step: step, Status: "complete"})
		return nil
	}
	if err := runStep("ollama-runtime", "install Ollama runtime", func(progress func(int64, int64)) error {
		return ollama.InstallEngineFromFile(ctx, sources.OllamaRuntime, progress)
	}); err != nil {
		return err
	}
	emit(Event{Step: "embedding-model", Status: "running"})
	if err := ollama.ImportModelFromGGUF(ctx, sources.EmbeddingModel, func(status string) {
		emit(Event{Step: "embedding-model", Status: status})
	}, func(done, total int64) {
		emit(Event{Step: "embedding-model", Status: "progress", Done: done, Total: total})
	}); err != nil {
		emit(Event{Step: "embedding-model", Status: "failed"})
		return fmt.Errorf("import embedding model: %w", err)
	}
	emit(Event{Step: "embedding-model", Status: "complete"})
	if err := runStep("reranker-runtime", "install reranker runtime", func(progress func(int64, int64)) error {
		return reranker.InstallEngineFromFile(ctx, sources.RerankerRuntime, progress)
	}); err != nil {
		return err
	}
	if err := runStep("reranker-model", "import reranker model", func(progress func(int64, int64)) error {
		return reranker.ImportModel(ctx, sources.RerankerModel, progress)
	}); err != nil {
		return err
	}
	return nil
}
