//go:build explorerchromium

package web

import "testing"

func TestExplorerChromium(t *testing.T) {
	runExplorerJourney(t, "node", "testdata/explorer.mjs", "PASS: Explorer Chromium")
}
