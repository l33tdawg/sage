package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRefreshLegacyMacCLISymlink(t *testing.T) {
	root := t.TempDir()
	appDir := filepath.Join(root, "Applications", "SAGE.app")
	v12Exec := filepath.Join(appDir, "Contents", "Resources", "binaries", "sage-gui")
	v11Legacy := filepath.Join(appDir, "Contents", "MacOS", "sage-gui")
	require.NoError(t, os.MkdirAll(filepath.Dir(v12Exec), 0o755))
	require.NoError(t, os.WriteFile(v12Exec, []byte("#!/bin/sh\n"), 0o755))

	// 1. Stale symlink pointing to removed v11 Contents/MacOS/sage-gui is updated.
	binDir := filepath.Join(root, "bin")
	require.NoError(t, os.MkdirAll(binDir, 0o755))
	staleLink := filepath.Join(binDir, "sage-gui")
	require.NoError(t, os.Symlink(v11Legacy, staleLink))

	require.NoError(t, refreshLegacyMacCLISymlink(staleLink, v12Exec))
	got, err := os.Readlink(staleLink)
	require.NoError(t, err)
	require.Equal(t, v12Exec, got)

	// 2. Symlink pointing to an unrelated binary is untouched.
	customTarget := filepath.Join(root, "custom-sage-gui")
	customLink := filepath.Join(binDir, "custom")
	require.NoError(t, os.Symlink(customTarget, customLink))
	require.NoError(t, refreshLegacyMacCLISymlink(customLink, v12Exec))
	got, err = os.Readlink(customLink)
	require.NoError(t, err)
	require.Equal(t, customTarget, got)

	// 3. Regular file (not a symlink) is untouched.
	regular := filepath.Join(binDir, "regular")
	require.NoError(t, os.WriteFile(regular, []byte("keep"), 0o600))
	require.NoError(t, refreshLegacyMacCLISymlink(regular, v12Exec))
	fi, err := os.Lstat(regular)
	require.NoError(t, err)
	require.Zero(t, fi.Mode()&os.ModeSymlink)

	// 4. Non-v12 execPath is a no-op.
	staleLink2 := filepath.Join(binDir, "sage-gui-2")
	require.NoError(t, os.Symlink(v11Legacy, staleLink2))
	require.NoError(t, refreshLegacyMacCLISymlink(staleLink2, "/usr/local/bin/other"))
	got, err = os.Readlink(staleLink2)
	require.NoError(t, err)
	require.Equal(t, v11Legacy, got)
}

func TestSelfHealLegacyMacClientPaths(t *testing.T) {
	home := t.TempDir()
	appDir := filepath.Join(home, "Applications", "SAGE.app")
	v12Exec := filepath.Join(appDir, "Contents", "Resources", "binaries", "sage-gui")
	v11Legacy := filepath.Join(appDir, "Contents", "MacOS", "sage-gui")
	require.NoError(t, os.MkdirAll(filepath.Dir(v12Exec), 0o755))
	require.NoError(t, os.WriteFile(v12Exec, []byte("#!/bin/sh\n"), 0o755))

	projA := filepath.Join(home, "projects", "alpha")
	projB := filepath.Join(home, "projects", "beta")
	require.NoError(t, os.MkdirAll(filepath.Join(projA, ".claude", "hooks"), 0o755))
	require.NoError(t, os.MkdirAll(filepath.Join(projA, ".codex"), 0o755))
	require.NoError(t, os.MkdirAll(filepath.Join(projB, ".codex"), 0o755))

	// ~/.claude.json with both global and project-scoped sage MCP servers + unrelated server.
	claudeJSON := map[string]any{
		"mcpServers": map[string]any{
			"sage":  map[string]any{"command": v11Legacy, "args": []string{"mcp"}},
			"other": map[string]any{"command": v11Legacy, "args": []string{"unrelated"}},
		},
		"projects": map[string]any{
			projA: map[string]any{
				"mcpServers": map[string]any{
					"sage": map[string]any{"command": v11Legacy, "args": []string{"mcp"}},
				},
			},
			home: map[string]any{},
		},
	}
	claudeBytes, err := json.MarshalIndent(claudeJSON, "", "  ")
	require.NoError(t, err)
	claudePath := filepath.Join(home, ".claude.json")
	require.NoError(t, os.WriteFile(claudePath, claudeBytes, 0o600))

	// Project A .mcp.json + hook + custom hook (custom hook must stay untouched).
	projMCP := filepath.Join(projA, ".mcp.json")
	require.NoError(t, os.WriteFile(projMCP, []byte(`{
  "mcpServers": {
    "sage": {
      "command": "`+v11Legacy+`",
      "args": ["mcp"],
      "env": {"SAGE_PROJECT": "alpha"}
    }
  }
}
`), 0o600))
	hookPath := filepath.Join(projA, ".claude", "hooks", "sage-session-start.sh")
	require.NoError(t, os.WriteFile(hookPath, []byte("#!/bin/sh\nSAGE_GUI_BIN=\"${SAGE_GUI_BIN:-"+v11Legacy+"}\"\n"), 0o755))
	customHook := filepath.Join(projA, ".claude", "hooks", "custom.sh")
	require.NoError(t, os.WriteFile(customHook, []byte("#!/bin/sh\nSAGE_GUI_BIN=\"${SAGE_GUI_BIN:-"+v11Legacy+"}\"\n"), 0o755))

	// ~/.codex/config.toml pointing to Project B, plus Project B .codex/config.toml.
	require.NoError(t, os.MkdirAll(filepath.Join(home, ".codex"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(home, ".codex", "config.toml"),
		[]byte("[projects.\""+projB+"\"]\ntrust_level = \"trusted\"\n"), 0o600))
	projBCodex := filepath.Join(projB, ".codex", "config.toml")
	require.NoError(t, os.WriteFile(projBCodex, []byte(
		"[mcp_servers.sage]\ncommand = \""+v11Legacy+"\"\nargs = [\"mcp\"]\n\n[mcp_servers.other]\ncommand = \""+v11Legacy+"\"\n",
	), 0o600))

	// Home-level .mcp.json must NOT be touched even though home appears in projects.
	homeMCP := filepath.Join(home, ".mcp.json")
	homeMCPOrig := `{"mcpServers":{"sage":{"command":"` + v11Legacy + `"}}}`
	require.NoError(t, os.WriteFile(homeMCP, []byte(homeMCPOrig), 0o600))

	errs := selfHealLegacyMacClientPaths(home, v12Exec)
	require.Empty(t, errs)

	// Verify ~/.claude.json updated sage (global + projA) and preserved unrelated server.
	var gotClaude map[string]any
	rawClaude, err := os.ReadFile(claudePath)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(rawClaude, &gotClaude))
	globalServers := gotClaude["mcpServers"].(map[string]any)
	require.Equal(t, v12Exec, globalServers["sage"].(map[string]any)["command"])
	require.Equal(t, v11Legacy, globalServers["other"].(map[string]any)["command"])
	projAServers := gotClaude["projects"].(map[string]any)[projA].(map[string]any)["mcpServers"].(map[string]any)
	require.Equal(t, v12Exec, projAServers["sage"].(map[string]any)["command"])

	// Verify Project A .mcp.json and known sage hook updated, custom hook untouched.
	rawProjMCP, err := os.ReadFile(projMCP)
	require.NoError(t, err)
	require.Contains(t, string(rawProjMCP), v12Exec)
	require.Contains(t, string(rawProjMCP), `"SAGE_PROJECT": "alpha"`)

	rawHook, err := os.ReadFile(hookPath)
	require.NoError(t, err)
	require.Contains(t, string(rawHook), v12Exec)
	hookInfo, err := os.Lstat(hookPath)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o755), hookInfo.Mode().Perm())

	rawCustomHook, err := os.ReadFile(customHook)
	require.NoError(t, err)
	require.Contains(t, string(rawCustomHook), v11Legacy)

	// Verify Project B .codex/config.toml updated ONLY [mcp_servers.sage].
	rawProjBCodex, err := os.ReadFile(projBCodex)
	require.NoError(t, err)
	require.Contains(t, string(rawProjBCodex), "[mcp_servers.sage]\ncommand = \""+v12Exec+"\"")
	require.Contains(t, string(rawProjBCodex), "[mcp_servers.other]\ncommand = \""+v11Legacy+"\"")

	// Verify home .mcp.json was never touched.
	rawHomeMCP, err := os.ReadFile(homeMCP)
	require.NoError(t, err)
	require.Equal(t, homeMCPOrig, string(rawHomeMCP))
}
