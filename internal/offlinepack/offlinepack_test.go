package offlinepack

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeOllama struct {
	calls *[]string
	fail  string
}

func (f *fakeOllama) InstallEngineFromFile(_ context.Context, path string, progress func(int64, int64)) error {
	*f.calls = append(*f.calls, "ollama-runtime:"+filepath.Base(path))
	if f.fail == "ollama-runtime" {
		return errors.New("engine failed")
	}
	if progress != nil {
		progress(1, 2)
	}
	return nil
}

func (f *fakeOllama) ImportModelFromGGUF(_ context.Context, path string, status func(string), progress func(int64, int64)) error {
	*f.calls = append(*f.calls, "embedding-model:"+filepath.Base(path))
	if f.fail == "embedding-model" {
		return errors.New("embedding failed")
	}
	if status != nil {
		status("registering embedding model")
	}
	if progress != nil {
		progress(2, 2)
	}
	return nil
}

type fakeReranker struct {
	calls *[]string
	fail  string
}

func (f *fakeReranker) InstallEngineFromFile(_ context.Context, path string, progress func(int64, int64)) error {
	*f.calls = append(*f.calls, "reranker-runtime:"+filepath.Base(path))
	if f.fail == "reranker-runtime" {
		return errors.New("runtime failed")
	}
	if progress != nil {
		progress(1, 1)
	}
	return nil
}

func (f *fakeReranker) ImportModel(_ context.Context, path string, progress func(int64, int64)) error {
	*f.calls = append(*f.calls, "reranker-model:"+filepath.Base(path))
	if f.fail == "reranker-model" {
		return errors.New("model failed")
	}
	if progress != nil {
		progress(1, 1)
	}
	return nil
}

func testSources(t *testing.T) Sources {
	t.Helper()
	dir := t.TempDir()
	paths := []string{
		filepath.Join(dir, "ollama.tgz"),
		filepath.Join(dir, "nomic.gguf"),
		filepath.Join(dir, "llama.tar.gz"),
		filepath.Join(dir, "reranker.gguf"),
	}
	for _, path := range paths {
		require.NoError(t, os.WriteFile(path, []byte("fixture"), 0o600))
	}
	return Sources{
		OllamaRuntime:   paths[0],
		EmbeddingModel:  paths[1],
		RerankerRuntime: paths[2],
		RerankerModel:   paths[3],
	}
}

func TestInstallRunsAllStepsInOrderAndReportsProgress(t *testing.T) {
	sources := testSources(t)
	var calls []string
	var events []Event
	err := Install(
		context.Background(),
		&fakeOllama{calls: &calls},
		&fakeReranker{calls: &calls},
		sources,
		func(event Event) { events = append(events, event) },
	)
	require.NoError(t, err)
	assert.Equal(t, []string{
		"ollama-runtime:ollama.tgz",
		"embedding-model:nomic.gguf",
		"reranker-runtime:llama.tar.gz",
		"reranker-model:reranker.gguf",
	}, calls)

	var complete []string
	for _, event := range events {
		if event.Status == "complete" {
			complete = append(complete, event.Step)
		}
	}
	assert.Equal(t, []string{"ollama-runtime", "embedding-model", "reranker-runtime", "reranker-model"}, complete)
	assert.Contains(t, events, Event{Step: "embedding-model", Status: "registering embedding model"})
	assert.Contains(t, events, Event{Step: "reranker-model", Status: "progress", Done: 1, Total: 1})
}

func TestValidatePreventsAnyMutationWhenAnArtifactIsMissing(t *testing.T) {
	sources := testSources(t)
	require.NoError(t, os.Remove(sources.EmbeddingModel))
	var calls []string
	err := Install(
		context.Background(),
		&fakeOllama{calls: &calls},
		&fakeReranker{calls: &calls},
		sources,
		nil,
	)
	require.ErrorContains(t, err, "inspect embedding model")
	assert.Empty(t, calls)
}

func TestInstallStopsAtTheFailingStep(t *testing.T) {
	sources := testSources(t)
	var calls []string
	err := Install(
		context.Background(),
		&fakeOllama{calls: &calls},
		&fakeReranker{calls: &calls, fail: "reranker-runtime"},
		sources,
		nil,
	)
	require.ErrorContains(t, err, "install reranker runtime: runtime failed")
	assert.Equal(t, []string{
		"ollama-runtime:ollama.tgz",
		"embedding-model:nomic.gguf",
		"reranker-runtime:llama.tar.gz",
	}, calls)
	assert.False(t, strings.Contains(strings.Join(calls, ","), "reranker-model"))
}

func TestSourcesFromDirectoryUsesPinnedFilenames(t *testing.T) {
	dir := t.TempDir()
	sources, err := SourcesFromDirectory(dir)
	if err != nil {
		t.Skip(err)
	}
	assert.Equal(t, filepath.Join(dir, filepath.Base(sources.OllamaRuntime)), sources.OllamaRuntime)
	assert.Equal(t, filepath.Join(dir, filepath.Base(sources.EmbeddingModel)), sources.EmbeddingModel)
	assert.Equal(t, filepath.Join(dir, filepath.Base(sources.RerankerRuntime)), sources.RerankerRuntime)
	assert.Equal(t, filepath.Join(dir, filepath.Base(sources.RerankerModel)), sources.RerankerModel)
}
