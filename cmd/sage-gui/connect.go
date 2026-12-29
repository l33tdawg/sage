package main

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/l33tdawg/sage/web"
)

var mcpConfigAPIURL = "http://127.0.0.1:8080"

// connectProvider is the same-machine one-click connect dispatcher wired into
// the dashboard via DashboardHandler.ConnectFunc (see node.go). It resolves the
// running sage-gui binary + SAGE_HOME, maps the provider id to the matching
// config writer, and returns the list of files touched.
//
// Folder-scoped providers (claude-code, codex, cursor) receive the project dir
// in `path`; app-scoped providers (windsurf, claude-desktop) ignore it. The
// dashboard handler validates provider + path before we get here.
//
// token is only meaningful for claude-code (it claims a pre-configured
// identity). For the other providers a token is accepted but is currently a
// no-op — the agent auto-registers on first connect (same as the CLI without
// --token). Remote (Flow 2) and LAN pairing (Flow 3) are later sub-phases.
func connectProvider(provider, path, token string) ([]web.ConnectFile, error) {
	execPath, err := os.Executable()
	if err != nil {
		return nil, fmt.Errorf("find sage-gui binary: %w", err)
	}
	if resolved, symErr := filepath.EvalSymlinks(execPath); symErr == nil {
		execPath = resolved
	}
	sageHome := SageHome()

	switch provider {
	case "claude-code":
		return installClaudeCodeConfig(path, sageHome, execPath, token)
	case "codex":
		return installCodexConfig(path, sageHome, execPath)
	case "chatgpt-desktop":
		return writeChatGPTDesktopConfig(sageHome, execPath)
	case "cursor":
		return writeCursorConfig(path, sageHome, execPath)
	case "windsurf":
		return writeWindsurfConfig(sageHome, execPath)
	case "claude-desktop":
		return writeClaudeDesktopConfig(sageHome, execPath)
	default:
		return nil, fmt.Errorf("unsupported provider: %s", provider)
	}
}

// writeChatGPTDesktopConfig registers SAGE for Codex mode in the new ChatGPT
// desktop app. Codex CLI and the IDE extension share the same user-level Codex
// host config. ChatGPT Work/Chat do not consume local stdio MCP config and use
// the hosted plugin + Secure MCP Tunnel path instead.
func writeChatGPTDesktopConfig(sageHome, execPath string) ([]web.ConnectFile, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return nil, fmt.Errorf("get home dir: %w", err)
	}
	path := filepath.Join(home, ".codex", "config.toml")
	configDir := filepath.Dir(path)
	if info, statErr := os.Lstat(configDir); statErr == nil && info.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("refusing to use symlinked ChatGPT config directory: %s", configDir)
	} else if statErr != nil && !os.IsNotExist(statErr) {
		return nil, fmt.Errorf("inspect ChatGPT config dir: %w", statErr)
	}
	if mkErr := os.MkdirAll(configDir, 0755); mkErr != nil { //nolint:gosec // fixed directory under user home
		return nil, fmt.Errorf("create ChatGPT config dir: %w", mkErr)
	}
	action, err := mergeCodexConfigForProvider(path, execPath, sageHome, "codex")
	if err != nil {
		return nil, err
	}
	return []web.ConnectFile{{Path: path, Action: action}}, nil
}

// writeCursorConfig registers the sage stdio server in <projectDir>/.cursor/mcp.json
// (folder-scoped). Existing servers are preserved.
func writeCursorConfig(projectDir, sageHome, execPath string) ([]web.ConnectFile, error) {
	path := filepath.Join(projectDir, ".cursor", "mcp.json")
	action, err := mergeMCPServerConfig(path, execPath, sageHome, "cursor")
	if err != nil {
		return nil, err
	}
	return []web.ConnectFile{{Path: path, Action: action}}, nil
}

// writeWindsurfConfig registers the sage stdio server in Windsurf's app-scoped
// MCP config (~/.codeium/windsurf/mcp_config.json). Existing servers are preserved.
func writeWindsurfConfig(sageHome, execPath string) ([]web.ConnectFile, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return nil, fmt.Errorf("get home dir: %w", err)
	}
	path := filepath.Join(home, ".codeium", "windsurf", "mcp_config.json")
	action, err := mergeMCPServerConfig(path, execPath, sageHome, "windsurf")
	if err != nil {
		return nil, err
	}
	return []web.ConnectFile{{Path: path, Action: action}}, nil
}

// writeClaudeDesktopConfig registers the sage stdio server in Claude Desktop's
// app-scoped config at the platform-specific path. Existing servers are preserved.
func writeClaudeDesktopConfig(sageHome, execPath string) ([]web.ConnectFile, error) {
	path, err := claudeDesktopConfigPath()
	if err != nil {
		return nil, err
	}
	action, err := mergeMCPServerConfig(path, execPath, sageHome, "claude-desktop")
	if err != nil {
		return nil, err
	}
	return []web.ConnectFile{{Path: path, Action: action}}, nil
}

// claudeDesktopConfigPath returns the platform-specific claude_desktop_config.json
// location (matches the paths used by handleInstallMCP in wizard.go).
func claudeDesktopConfigPath() (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("get home dir: %w", err)
	}
	switch runtime.GOOS {
	case "darwin":
		return filepath.Join(home, "Library", "Application Support", "Claude", "claude_desktop_config.json"), nil
	case "windows":
		return filepath.Join(os.Getenv("APPDATA"), "Claude", "claude_desktop_config.json"), nil
	default:
		return filepath.Join(home, ".config", "claude", "claude_desktop_config.json"), nil
	}
}

// mergeMCPServerConfig writes (or merges) a single "sage" stdio server entry
// into an MCP-style JSON config file — the mcpServers map shared by Claude
// Code (.mcp.json), Cursor (.cursor/mcp.json), Windsurf, and Claude Desktop.
// Any pre-existing servers (and other top-level keys) are preserved. The parent
// directory is created if needed and the file is written 0600.
//
// Returns "created" when the file did not previously exist, "merged" when an
// existing config was updated.
func mergeMCPServerConfig(path, execPath, sageHome, provider string) (string, error) {
	return mergeMCPServerConfigWithIdentity(path, execPath, sageHome, provider, "")
}

func mergeMCPServerConfigWithIdentity(path, execPath, sageHome, provider, identityOverride string) (string, error) {
	action := "created"
	config := map[string]any{}

	if data, err := os.ReadFile(path); err == nil { //nolint:gosec // path composed from project/home dirs, not remote input
		action = "merged"
		if len(strings.TrimSpace(string(data))) > 0 {
			if jsonErr := json.Unmarshal(data, &config); jsonErr != nil {
				return "", fmt.Errorf("existing config has invalid JSON — edit or remove it manually: %s", path)
			}
		}
	} else if !os.IsNotExist(err) {
		return "", fmt.Errorf("read %s: %w", path, err)
	}

	servers, ok := config["mcpServers"].(map[string]any)
	if !ok {
		servers = map[string]any{}
	}
	identityPath := configuredJSONMCPIdentityPath(config, path, sageHome, provider)
	if strings.TrimSpace(identityOverride) != "" {
		identityPath = filepath.Clean(expandTilde(identityOverride))
	}
	servers["sage"] = map[string]any{
		"command": execPath,
		"args":    []string{"mcp"},
		"env": map[string]string{
			"SAGE_HOME":          sageHome,
			"SAGE_PROVIDER":      provider,
			"SAGE_API_URL":       mcpConfigAPIURL,
			"SAGE_IDENTITY_PATH": identityPath,
			"SAGE_PROJECT":       mcpProjectName(path, sageHome, provider),
		},
	}
	config["mcpServers"] = servers

	if mkErr := os.MkdirAll(filepath.Dir(path), 0755); mkErr != nil { //nolint:gosec // parent dir is under project/home
		return "", fmt.Errorf("create config dir: %w", mkErr)
	}
	data, err := json.MarshalIndent(config, "", "  ")
	if err != nil {
		return "", fmt.Errorf("marshal config: %w", err)
	}
	if writeErr := safeWriteFile(path, append(data, '\n'), 0600); writeErr != nil {
		return "", fmt.Errorf("write %s: %w", path, writeErr)
	}
	return action, nil
}

// mcpIdentityPath makes identity independent of whichever working directory a
// desktop client happens to use when it launches stdio MCP.
func mcpIdentityPath(configPath, sageHome, provider string) string {
	projectDir := mcpProjectDir(configPath, sageHome, provider)
	if projectDir != "" {
		return filepath.Join(providerProjectAgentDir(sageHome, projectDir, provider), "agent.key")
	}
	// Codex's user-level config is shared by every workspace. Leaving the key
	// unset lets `sage-gui mcp` derive the provider-neutral workspace identity
	// from the MCP process working directory. The global hooks use that same
	// path; pinning global-codex here made every Codex project authenticate as
	// one agent even though folder hooks correctly derived separate keys.
	if strings.EqualFold(strings.TrimSpace(provider), "codex") {
		return ""
	}
	return filepath.Join(sageHome, "agents", "global-"+sanitizeDirName(provider), "agent.key")
}

// configuredJSONMCPIdentityPath keeps a caller's explicit key path stable
// during config self-heal. Older configs without one use the legacy project
// key when it exists, then new provider-specific paths on fresh installs.
func configuredJSONMCPIdentityPath(config map[string]any, configPath, sageHome, provider string) string {
	projectDir := mcpProjectDir(configPath, sageHome, provider)
	if servers, ok := config["mcpServers"].(map[string]any); ok {
		if sage, ok := servers["sage"].(map[string]any); ok {
			if env, ok := sage["env"].(map[string]any); ok {
				if path, ok := env["SAGE_IDENTITY_PATH"].(string); ok {
					// Older project installers wrote the node-wide default here.
					// That made every checkout sharing an MCP configuration act as
					// one agent. It was not an operator-selected custom key, so
					// migrate it to the project identity and keep hooks/MCP aligned.
					if projectDir != "" && isLegacySharedNodeIdentity(path, sageHome) {
						return existingIdentityOrDefault("", sageHome, projectDir, provider)
					}
					return existingIdentityOrDefault(path, sageHome, projectDir, provider)
				}
			}
		}
	}
	return existingIdentityOrDefault("", sageHome, projectDir, provider)
}

func isLegacySharedNodeIdentity(path, sageHome string) bool {
	path = filepath.Clean(expandTilde(strings.TrimSpace(path)))
	return path == filepath.Join(filepath.Clean(expandTilde(sageHome)), "agent.key")
}

func mcpConfigIdentityPath(configPath, sageHome, provider string) string {
	data, err := readBoundedConfig(configPath, 1<<20)
	if err != nil {
		return mcpIdentityPath(configPath, sageHome, provider)
	}
	var config map[string]any
	if json.Unmarshal(data, &config) != nil {
		return mcpIdentityPath(configPath, sageHome, provider)
	}
	return configuredJSONMCPIdentityPath(config, configPath, sageHome, provider)
}

func mcpProjectDir(configPath, sageHome, provider string) string {
	projectDir := ""
	switch provider {
	case "claude-code":
		projectDir = filepath.Dir(configPath)
	case "cursor":
		projectDir = filepath.Dir(filepath.Dir(configPath))
	case "codex":
		projectDir = filepath.Dir(filepath.Dir(configPath))
	}
	userHome, _ := os.UserHomeDir()
	if projectDir != "" && filepath.Clean(projectDir) != filepath.Clean(userHome) {
		return projectDir
	}
	return ""
}

func mcpProjectName(configPath, sageHome, provider string) string {
	if projectDir := mcpProjectDir(configPath, sageHome, provider); projectDir != "" {
		return filepath.Base(projectDir)
	}
	return ""
}

// selfHealKnownMCPConfigs repairs app-scoped configs on every node boot. This
// migrates existing users away from stale app-bundle binaries and adds the
// canonical API/identity env without touching unrelated MCP servers.
func selfHealKnownMCPConfigs(sageHome, execPath string) []error {
	home, err := os.UserHomeDir()
	if err != nil {
		return []error{err}
	}
	// App-scoped MCP configuration belongs to the operator's primary, per-user
	// node. Acceptance fixtures and secondary profiles deliberately run with a
	// non-default SAGE_HOME; allowing one of those nodes to refresh ~/.codex (or
	// another global client config) can pin an already-running MCP process to the
	// fixture's temporary API port even after the file is restored. Explicit
	// dashboard Connect actions remain available for custom profiles, but an
	// isolated node must never mutate global client state merely by booting.
	if !sameFilesystemPath(sageHome, filepath.Join(home, ".sage")) {
		return nil
	}
	type target struct {
		path     string
		provider string
		toml     bool
	}
	targets := []target{
		{path: filepath.Join(home, ".codex", "config.toml"), provider: "codex", toml: true},
		{path: filepath.Join(home, ".cursor", "mcp.json"), provider: "cursor"},
		{path: filepath.Join(home, ".codeium", "windsurf", "mcp_config.json"), provider: "windsurf"},
	}
	if claudePath, pathErr := claudeDesktopConfigPath(); pathErr == nil {
		targets = append(targets, target{path: claudePath, provider: "claude-desktop"})
	}
	var errs []error
	for _, item := range targets {
		data, readErr := readBoundedConfig(item.path, 1<<20)
		if readErr != nil {
			if !os.IsNotExist(readErr) {
				errs = append(errs, fmt.Errorf("inspect %s: %w", item.path, readErr))
			}
			continue
		}
		if item.toml {
			if !strings.Contains(string(data), "mcp_servers.sage") && !strings.Contains(string(data), `mcp_servers."sage"`) {
				continue
			}
		} else {
			var existing map[string]any
			if jsonErr := json.Unmarshal(data, &existing); jsonErr != nil {
				errs = append(errs, fmt.Errorf("inspect %s: %w", item.path, jsonErr))
				continue
			}
			servers, _ := existing["mcpServers"].(map[string]any)
			if _, exists := servers["sage"]; !exists {
				continue
			}
		}
		if item.toml {
			_, err = mergeCodexConfigForProvider(item.path, execPath, sageHome, item.provider)
		} else {
			_, err = mergeMCPServerConfig(item.path, execPath, sageHome, item.provider)
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("refresh %s: %w", item.path, err))
		}
	}
	if runtime.GOOS == "darwin" {
		for _, linkPath := range []string{
			filepath.Join(sageHome, "bin", "sage-gui"),
			"/usr/local/bin/sage-gui",
			"/opt/homebrew/bin/sage-gui",
		} {
			if symErr := refreshLegacyMacCLISymlink(linkPath, execPath); symErr != nil {
				errs = append(errs, symErr)
			}
		}
		errs = append(errs, selfHealLegacyMacClientPaths(home, execPath)...)
	}
	return errs
}

// legacyMacBundleExec returns the removed v11 Contents/MacOS/sage-gui path
// paired with a v12 native-shell Contents/Resources/binaries/sage-gui path
// when the legacy path no longer exists on disk.
func legacyMacBundleExec(execPath string) (cleanExec, legacyTarget string, ok bool) {
	const v12Suffix = ".app/Contents/Resources/binaries/sage-gui"
	cleanExec = filepath.Clean(execPath)
	if !strings.HasSuffix(cleanExec, v12Suffix) {
		return "", "", false
	}
	appPrefix := strings.TrimSuffix(cleanExec, "/Contents/Resources/binaries/sage-gui")
	legacyTarget = filepath.Join(appPrefix, "Contents", "MacOS", "sage-gui")
	if _, statErr := os.Lstat(legacyTarget); !os.IsNotExist(statErr) {
		return "", "", false
	}
	return cleanExec, legacyTarget, true
}

// refreshLegacyMacCLISymlink repoints a stale v11 CLI symlink
// (`<App>.app/Contents/MacOS/sage-gui`) to the v12 native-shell bundled daemon
// (`<App>.app/Contents/Resources/binaries/sage-gui`) when the old path no
// longer exists. Non-symlinks, symlinks pointing elsewhere, and unwritable
// system directories are left untouched.
func refreshLegacyMacCLISymlink(linkPath, execPath string) error {
	cleanExec, legacyTarget, ok := legacyMacBundleExec(execPath)
	if !ok {
		return nil
	}

	fi, err := os.Lstat(linkPath)
	if err != nil {
		if os.IsNotExist(err) || os.IsPermission(err) {
			return nil
		}
		return fmt.Errorf("inspect symlink %s: %w", linkPath, err)
	}
	if fi.Mode()&os.ModeSymlink == 0 {
		return nil
	}
	currentTarget, err := os.Readlink(linkPath)
	if err != nil {
		return fmt.Errorf("read symlink %s: %w", linkPath, err)
	}
	if !filepath.IsAbs(currentTarget) {
		currentTarget = filepath.Join(filepath.Dir(linkPath), currentTarget)
	}
	if filepath.Clean(currentTarget) != legacyTarget {
		return nil
	}

	var rnd [8]byte
	if _, randErr := rand.Read(rnd[:]); randErr != nil {
		return fmt.Errorf("refresh symlink %s: %w", linkPath, randErr)
	}
	tmpLink := filepath.Join(filepath.Dir(linkPath), ".sage-gui."+hex.EncodeToString(rnd[:])+".tmp")
	if linkErr := os.Symlink(cleanExec, tmpLink); linkErr != nil {
		if os.IsPermission(linkErr) {
			return nil
		}
		return fmt.Errorf("stage symlink %s: %w", linkPath, linkErr)
	}
	if renameErr := os.Rename(tmpLink, linkPath); renameErr != nil {
		_ = os.Remove(tmpLink)
		if os.IsPermission(renameErr) {
			return nil
		}
		return fmt.Errorf("replace symlink %s: %w", linkPath, renameErr)
	}
	return nil
}

// selfHealLegacyMacClientPaths updates ~/.claude.json and known project-scoped
// Claude Code / Codex configs and SAGE hook scripts when upgrading from v11
// (`Contents/MacOS/sage-gui`) to the v12 native shell
// (`Contents/Resources/binaries/sage-gui`). Only exact references to the
// removed v11 bundle binary are rewritten; unrelated servers and custom paths
// are never modified.
func selfHealLegacyMacClientPaths(home, execPath string) []error {
	cleanExec, legacyTarget, ok := legacyMacBundleExec(execPath)
	if !ok {
		return nil
	}
	var errs []error
	projectSet := make(map[string]struct{})
	addProject := func(raw string) {
		clean := filepath.Clean(strings.TrimSpace(raw))
		if clean == "" || !filepath.IsAbs(clean) || clean == "/" || sameFilesystemPath(clean, home) {
			return
		}
		projectSet[clean] = struct{}{}
	}

	// 1. Heal ~/.claude.json (global mcpServers.sage + per-project entries)
	// and collect registered Claude Code project roots.
	claudeJSONPath := filepath.Join(home, ".claude.json")
	if claudeData, readErr := readBoundedConfig(claudeJSONPath, 16<<20); readErr == nil {
		var doc map[string]any
		if jsonErr := json.Unmarshal(claudeData, &doc); jsonErr != nil {
			errs = append(errs, fmt.Errorf("inspect %s: %w", claudeJSONPath, jsonErr))
		} else {
			if projects, okProj := doc["projects"].(map[string]any); okProj {
				for projPath := range projects {
					addProject(projPath)
				}
			}
			if replaceSageMCPCommandInJSON(doc, legacyTarget, cleanExec) {
				if out, marshalErr := json.MarshalIndent(doc, "", "  "); marshalErr != nil {
					errs = append(errs, fmt.Errorf("encode %s: %w", claudeJSONPath, marshalErr))
				} else if writeErr := safeWriteFilePreservingMode(claudeJSONPath, append(out, '\n'), 0o600); writeErr != nil {
					errs = append(errs, fmt.Errorf("refresh %s: %w", claudeJSONPath, writeErr))
				}
			}
		}
	} else if !os.IsNotExist(readErr) {
		errs = append(errs, fmt.Errorf("inspect %s: %w", claudeJSONPath, readErr))
	}

	// 2. Heal other global JSON MCP configs that v11 / AI clients may point at
	// the removed Contents/MacOS/sage-gui path (without installing hooks in HOME).
	for _, globalJSON := range []string{
		filepath.Join(home, ".mcp.json"),
		filepath.Join(home, ".gemini", "config", "mcp_config.json"),
		filepath.Join(home, ".gemini", "antigravity", "mcp_config.json"),
		filepath.Join(home, ".gemini", "settings.json"),
	} {
		if healErr := healLegacySageMCPJSONFile(globalJSON, legacyTarget, cleanExec, 1<<20); healErr != nil {
			errs = append(errs, healErr)
		}
	}

	// 3. Collect trusted Codex and Cursor project roots.
	codexGlobalPath := filepath.Join(home, ".codex", "config.toml")
	if codexData, readErr := readBoundedConfig(codexGlobalPath, 1<<20); readErr == nil {
		for _, projPath := range extractCodexProjectPaths(string(codexData)) {
			addProject(projPath)
		}
	}
	cursorStoragePath := filepath.Join(home, "Library", "Application Support", "Cursor", "User", "globalStorage", "storage.json")
	if cursorData, readErr := readBoundedConfig(cursorStoragePath, 8<<20); readErr == nil {
		for _, projPath := range extractCursorProjectPaths(cursorData) {
			addProject(projPath)
		}
	}

	// 4. Refresh stale v11 paths inside each registered project directory.
	knownHooks := []string{
		"sage-session-start.sh",
		"sage-session-end.sh",
		"sage-user-prompt.sh",
		"sage-stop.sh",
		"sage-pre-compact.sh",
	}
	for projDir := range projectSet {
		fi, statErr := os.Lstat(projDir)
		if statErr != nil || !fi.IsDir() || fi.Mode()&os.ModeSymlink != 0 {
			continue
		}
		// Project .mcp.json and .cursor/mcp.json
		for _, projJSON := range []string{
			filepath.Join(projDir, ".mcp.json"),
			filepath.Join(projDir, ".cursor", "mcp.json"),
		} {
			if healErr := healLegacySageMCPJSONFile(projJSON, legacyTarget, cleanExec, 1<<20); healErr != nil {
				errs = append(errs, healErr)
			}
		}
		// Project .codex/config.toml
		projCodex := filepath.Join(projDir, ".codex", "config.toml")
		if raw, readErr := readBoundedConfig(projCodex, 1<<20); readErr == nil {
			if updated, changed := replaceCodexSageCommand(string(raw), legacyTarget, cleanExec); changed {
				if writeErr := safeWriteFilePreservingMode(projCodex, []byte(updated), 0o600); writeErr != nil {
					errs = append(errs, fmt.Errorf("refresh %s: %w", projCodex, writeErr))
				}
			}
		}
		// Project .claude/hooks/sage-*.sh and .codex/hooks/sage-*.sh
		for _, hookDir := range []string{
			filepath.Join(projDir, ".claude", "hooks"),
			filepath.Join(projDir, ".codex", "hooks"),
		} {
			for _, hookName := range knownHooks {
				hookPath := filepath.Join(hookDir, hookName)
				raw, readErr := readBoundedConfig(hookPath, 64<<10)
				if readErr != nil {
					continue
				}
				oldSnippet := `SAGE_GUI_BIN="${SAGE_GUI_BIN:-` + legacyTarget + `}"`
				newSnippet := `SAGE_GUI_BIN="${SAGE_GUI_BIN:-` + cleanExec + `}"`
				text := string(raw)
				if !strings.Contains(text, oldSnippet) {
					continue
				}
				updated := strings.ReplaceAll(text, oldSnippet, newSnippet)
				if writeErr := safeWriteFilePreservingMode(hookPath, []byte(updated), 0o755); writeErr != nil {
					errs = append(errs, fmt.Errorf("refresh %s: %w", hookPath, writeErr))
				}
			}
		}
	}
	return errs
}

func healLegacySageMCPJSONFile(path, legacyTarget, cleanExec string, limit int64) error {
	raw, readErr := readBoundedConfig(path, limit)
	if readErr != nil {
		if os.IsNotExist(readErr) || os.IsPermission(readErr) {
			return nil
		}
		return fmt.Errorf("inspect %s: %w", path, readErr)
	}
	if !strings.Contains(string(raw), legacyTarget) {
		return nil
	}
	var doc map[string]any
	if jsonErr := json.Unmarshal(raw, &doc); jsonErr != nil {
		return fmt.Errorf("inspect %s: %w", path, jsonErr)
	}
	if !replaceSageMCPCommandInJSON(doc, legacyTarget, cleanExec) {
		return nil
	}
	out, marshalErr := json.MarshalIndent(doc, "", "  ")
	if marshalErr != nil {
		return fmt.Errorf("encode %s: %w", path, marshalErr)
	}
	if writeErr := safeWriteFilePreservingMode(path, append(out, '\n'), 0o600); writeErr != nil {
		return fmt.Errorf("refresh %s: %w", path, writeErr)
	}
	return nil
}

func extractCursorProjectPaths(raw []byte) []string {
	var doc map[string]any
	if json.Unmarshal(raw, &doc) != nil {
		return nil
	}
	var paths []string
	var collect func(any)
	collect = func(v any) {
		switch typed := v.(type) {
		case string:
			if strings.HasPrefix(typed, "file://") {
				if parsed, err := url.Parse(typed); err == nil && parsed.Path != "" {
					paths = append(paths, parsed.Path)
				}
			}
		case []any:
			for _, item := range typed {
				collect(item)
			}
		case map[string]any:
			for k, item := range typed {
				if k == "folderUri" || k == "folder" || k == "backupWorkspaces" || k == "folders" || k == "profileAssociations" || k == "workspaces" {
					collect(item)
				} else if strings.HasPrefix(k, "file://") {
					collect(k)
				}
			}
		}
	}
	collect(doc)
	return paths
}

func replaceSageMCPCommandInJSON(doc map[string]any, legacyTarget, newExec string) bool {
	changed := false
	updateServers := func(container map[string]any) {
		servers, ok := container["mcpServers"].(map[string]any)
		if !ok {
			return
		}
		sageSrv, ok := servers["sage"].(map[string]any)
		if !ok {
			return
		}
		if cmd, okCmd := sageSrv["command"].(string); okCmd && filepath.Clean(cmd) == legacyTarget {
			sageSrv["command"] = newExec
			changed = true
		}
	}
	updateServers(doc)
	if projects, ok := doc["projects"].(map[string]any); ok {
		for _, rawProj := range projects {
			if projMap, okMap := rawProj.(map[string]any); okMap {
				updateServers(projMap)
			}
		}
	}
	return changed
}

func extractCodexProjectPaths(tomlText string) []string {
	var paths []string
	for _, line := range strings.Split(tomlText, "\n") {
		parts, ok := tomlTableHeader(line)
		if ok && len(parts) == 2 && parts[0] == "projects" && parts[1] != "" {
			paths = append(paths, parts[1])
		}
	}
	return paths
}

func replaceCodexSageCommand(tomlText, legacyTarget, newExec string) (string, bool) {
	lines := strings.Split(tomlText, "\n")
	inSageSection := false
	changed := false
	for i, line := range lines {
		if parts, ok := tomlTableHeader(line); ok {
			inSageSection = len(parts) == 2 && parts[0] == "mcp_servers" && parts[1] == "sage"
			continue
		}
		if !inSageSection {
			continue
		}
		trimmed := strings.TrimSpace(line)
		if !strings.HasPrefix(trimmed, "command") {
			continue
		}
		if strings.Contains(line, `"`+legacyTarget+`"`) {
			lines[i] = strings.Replace(line, `"`+legacyTarget+`"`, `"`+newExec+`"`, 1)
			changed = true
		} else if strings.Contains(line, `'`+legacyTarget+`'`) {
			lines[i] = strings.Replace(line, `'`+legacyTarget+`'`, `'`+newExec+`'`, 1)
			changed = true
		}
	}
	return strings.Join(lines, "\n"), changed
}

func safeWriteFilePreservingMode(path string, data []byte, fallbackPerm os.FileMode) error {
	perm := fallbackPerm
	if fi, err := os.Lstat(path); err == nil {
		if fi.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("refusing to write through a symlink: %s", path)
		}
		perm = fi.Mode().Perm()
	}
	return safeWriteFile(path, data, perm)
}

// sameFilesystemPath compares cleaned absolute paths and, when both sides
// exist, their symlink-resolved targets. It is intentionally fail-closed: an
// invalid or unresolvable relative path cannot authorize global config writes.
func sameFilesystemPath(left, right string) bool {
	leftAbs, leftErr := filepath.Abs(left)
	rightAbs, rightErr := filepath.Abs(right)
	if leftErr != nil || rightErr != nil {
		return false
	}
	leftAbs = filepath.Clean(leftAbs)
	rightAbs = filepath.Clean(rightAbs)
	if leftAbs == rightAbs {
		return true
	}
	leftResolved, leftResolveErr := filepath.EvalSymlinks(leftAbs)
	rightResolved, rightResolveErr := filepath.EvalSymlinks(rightAbs)
	return leftResolveErr == nil && rightResolveErr == nil &&
		filepath.Clean(leftResolved) == filepath.Clean(rightResolved)
}

// safeWriteFile atomically replaces path from a same-directory 0600 temp file.
// Rename replaces (rather than follows) a final-component link, but we reject
// final symlinks explicitly so a surprising link never disappears silently.
// Writing a new inode also prevents an existing hardlink from being mutated.
func safeWriteFile(path string, data []byte, perm os.FileMode) error {
	if fi, lerr := os.Lstat(path); lerr == nil && fi.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("refusing to write through a symlink: %s", path)
	} else if lerr != nil && !os.IsNotExist(lerr) {
		return fmt.Errorf("inspect target %s: %w", path, lerr)
	}
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".sage-config-*") //nolint:gosec // same-directory atomic replacement
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer func() { _ = os.Remove(tmpName) }()
	if err = tmp.Chmod(perm); err == nil {
		_, err = tmp.Write(data)
	}
	if err == nil {
		err = tmp.Sync()
	}
	closeErr := tmp.Close()
	if err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	// Re-check after writing the temp file. A racing final-component symlink is
	// still never followed by Rename, but reject it for predictable semantics.
	if fi, lerr := os.Lstat(path); lerr == nil && fi.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("refusing to replace a symlink: %s", path)
	} else if lerr != nil && !os.IsNotExist(lerr) {
		return fmt.Errorf("reinspect target %s: %w", path, lerr)
	}
	if err = os.Rename(tmpName, path); err != nil {
		return err
	}
	if dirHandle, openErr := os.Open(dir); openErr == nil {
		_ = dirHandle.Sync()
		_ = dirHandle.Close()
	}
	return nil
}

// fileAction reports "merged" when path already exists (an existing config is
// being updated) or "created" when it does not — used to label ConnectFile
// entries for files written by helpers that don't themselves distinguish the
// two (installClaudeHooks, installClaudeMD, installAgentsMD, writeCodexConfig).
// Call it BEFORE the write.
func fileAction(path string) string {
	if _, err := os.Stat(path); err == nil {
		return "merged"
	}
	return "created"
}
