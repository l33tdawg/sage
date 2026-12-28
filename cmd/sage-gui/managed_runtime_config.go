package main

import (
	"net/url"
	"strconv"
	"strings"

	"github.com/l33tdawg/sage/internal/embedding"
	"github.com/l33tdawg/sage/internal/ollamad"
	"github.com/l33tdawg/sage/internal/rerankd"
)

// configuredLoopbackPort extracts an explicit port from a plain HTTP loopback
// URL. Only the loopback hosts SAGE itself binds are accepted so a remote
// bring-your-own endpoint can never redirect a managed sidecar.
func configuredLoopbackPort(raw string) (int, bool) {
	parsed, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || parsed.Scheme != "http" || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return 0, false
	}
	if parsed.Path != "" && parsed.Path != "/" {
		return 0, false
	}
	switch strings.ToLower(parsed.Hostname()) {
	case "127.0.0.1", "localhost", "::1":
	default:
		return 0, false
	}
	rawPort := parsed.Port()
	if rawPort == "" {
		return 0, false
	}
	port, err := strconv.Atoi(rawPort)
	if err != nil || port < 1 || port > 65535 {
		return 0, false
	}
	return port, true
}

func managedOllamaPort(cfg *Config) int {
	if cfg != nil {
		if port, ok := configuredLoopbackPort(cfg.Embedding.BaseURL); ok {
			return port
		}
	}
	return ollamad.DefaultPort
}

func usesManagedEmbedder(cfg EmbeddingConfig, managerURL string) bool {
	port, local := configuredLoopbackPort(cfg.BaseURL)
	managed, ok := configuredLoopbackPort(managerURL)
	return cfg.Provider == "ollama" && local && ok && port == managed
}

func retainManagedOllamaLoopbackURL(cfg *Config, managerURL string) {
	if _, ok := configuredLoopbackPort(cfg.Embedding.BaseURL); ok {
		cfg.Embedding.BaseURL = managerURL
	}
}

func managedRerankerPort(persisted map[string]string) int {
	if persisted["reranker_kind"] == embedding.RerankKindLlamaCpp {
		if port, ok := configuredLoopbackPort(persisted["reranker_url"]); ok {
			return port
		}
	}
	if configured := embedding.ResolveRerankerConfig(); configured.Kind == embedding.RerankKindLlamaCpp {
		if port, ok := configuredLoopbackPort(configured.URL); ok {
			return port
		}
	}
	return rerankd.DefaultPort
}
