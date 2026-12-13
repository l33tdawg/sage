//go:build darwin && webkit

package web

import "testing"

func TestExplorerMacWebKit(t *testing.T) {
	runExplorerJourney(t, "swift", "testdata/explorer.swift", "PASS: Explorer WebKit")
}

func TestExplorerMacTauri(t *testing.T) {
	runExplorerCommand(t, "PASS: Explorer Tauri", "cargo", "run", "--locked", "--offline",
		"--manifest-path", "../desktop/sage-shell/Cargo.toml", "--example", "explorer_webkit", "--")
}
