//go:build darwin && webkit

package web

import (
	"context"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestExplorerMacWebKit(t *testing.T) {
	binary := filepath.Join(t.TempDir(), "explorer-webkit")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	out, err := exec.CommandContext(ctx, "swiftc", "testdata/explorer.swift", "-o", binary).CombinedOutput()
	require.NoError(t, err, "compile macOS WebKit explorer helper (context %v):\n%s", ctx.Err(), string(out))
	runExplorerCommand(t, "PASS: Explorer WebKit", binary)
}

func TestExplorerMacTauri(t *testing.T) {
	runExplorerCommand(t, "PASS: Explorer Tauri", "cargo", "run", "--locked", "--offline",
		"--manifest-path", "../desktop/sage-shell/Cargo.toml", "--example", "explorer_webkit", "--")
}
