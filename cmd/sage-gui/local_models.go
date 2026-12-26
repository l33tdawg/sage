package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/l33tdawg/sage/internal/offlinepack"
	"github.com/l33tdawg/sage/internal/ollamad"
	"github.com/l33tdawg/sage/internal/rerankd"
)

const offlineModelsUsage = `Usage: sage-gui models provision-offline [--dir DIR] [--ollama-runtime PATH] [--embedding-model PATH] [--reranker-runtime PATH] [--reranker-model PATH]

Provision pinned offline embedding and reranking runtimes/models from local
files. The SAGE node must be stopped. With --dir, SAGE looks for exactly:
  <dir>/<pinned Ollama runtime archive>
  <dir>/<pinned llama.cpp runtime archive>
  <dir>/nomic-embed-text.gguf
  <dir>/bge-reranker-v2-m3-Q8_0.gguf
Every file is verified against its pinned size and SHA-256 before installation.`

func printOfflineModelsUsage() {
	fmt.Println(offlineModelsUsage)
	fmt.Println("\nPinned filenames for this host:")
	for _, item := range []struct {
		label string
		name  string
	}{
		{"Ollama runtime", ollamad.PinnedEngineFilename()},
		{"llama.cpp runtime", rerankd.PinnedEngineFilename()},
		{"embedding model", ollamad.ModelFilename()},
		{"reranker model", rerankd.ModelFilename()},
	} {
		name := item.name
		if name == "" {
			name = "(unsupported on this platform)"
		}
		fmt.Printf("  %-16s %s\n", item.label+":", name)
	}
}

func runModels(args []string) error {
	if len(args) == 0 {
		printOfflineModelsUsage()
		return nil
	}
	if args[0] == "help" || args[0] == "--help" || args[0] == "-h" {
		printOfflineModelsUsage()
		return nil
	}
	if args[0] != "provision-offline" {
		return fmt.Errorf("unknown models subcommand %q\n\n%s", args[0], offlineModelsUsage)
	}
	return runModelsProvisionOffline(args[1:])
}

func runModelsProvisionOffline(args []string) error {
	flags := flag.NewFlagSet("models provision-offline", flag.ContinueOnError)
	flags.SetOutput(os.Stderr)
	dir := flags.String("dir", "", "directory containing the exact pinned offline-pack filenames")
	ollamaRuntime := flags.String("ollama-runtime", "", "local pinned Ollama runtime archive")
	embeddingModel := flags.String("embedding-model", "", "local pinned nomic-embed-text GGUF")
	rerankerRuntime := flags.String("reranker-runtime", "", "local pinned llama.cpp runtime archive")
	rerankerModel := flags.String("reranker-model", "", "local pinned bge-reranker-v2-m3 GGUF")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			printOfflineModelsUsage()
			return nil
		}
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected argument %q for models provision-offline", flags.Arg(0))
	}
	explicit := strings.TrimSpace(*ollamaRuntime) != "" ||
		strings.TrimSpace(*embeddingModel) != "" ||
		strings.TrimSpace(*rerankerRuntime) != "" ||
		strings.TrimSpace(*rerankerModel) != ""
	var sources offlinepack.Sources
	switch {
	case strings.TrimSpace(*dir) != "" && explicit:
		return fmt.Errorf("use either --dir or explicit artifact paths, not both")
	case strings.TrimSpace(*dir) != "":
		var err error
		sources, err = offlinepack.SourcesFromDirectory(strings.TrimSpace(*dir))
		if err != nil {
			return err
		}
	case explicit:
		sources = offlinepack.Sources{
			OllamaRuntime:   strings.TrimSpace(*ollamaRuntime),
			EmbeddingModel:  strings.TrimSpace(*embeddingModel),
			RerankerRuntime: strings.TrimSpace(*rerankerRuntime),
			RerankerModel:   strings.TrimSpace(*rerankerModel),
		}
	default:
		return fmt.Errorf("provide --dir or all four explicit artifact paths\n\n%s", offlineModelsUsage)
	}
	if err := offlinepack.Validate(sources); err != nil {
		return err
	}
	lock, err := acquireInstanceLock(SageHome())
	if err != nil {
		if errors.Is(err, errInstanceLockHeld) {
			return fmt.Errorf("stop SAGE before provisioning offline models: %w", err)
		}
		return err
	}
	defer func() { _ = lock.Close() }()

	ollama, err := ollamad.NewConfigured(SageHome(), ollamad.ModelName, ollamad.ModelDimension)
	if err != nil {
		return err
	}
	reranker := rerankd.New(SageHome())
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()
	lastPercent := map[string]int{}
	report := func(event offlinepack.Event) {
		if event.Status == "progress" {
			percent := 0
			if event.Total > 0 {
				percent = int(event.Done * 100 / event.Total)
			}
			if percent == lastPercent[event.Step] && event.Done != event.Total {
				return
			}
			lastPercent[event.Step] = percent
			fmt.Printf("%s: %d%% (%d/%d bytes)\n", event.Step, percent, event.Done, event.Total)
			return
		}
		fmt.Printf("%s: %s\n", event.Step, event.Status)
	}
	if err := offlinepack.Install(ctx, ollama, reranker, sources, report); err != nil {
		return err
	}
	fmt.Println("Offline model pack installed. Open SAGE and run setup to enable semantic memory and the reranker.")
	return nil
}
