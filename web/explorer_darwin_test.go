//go:build darwin && webkit

package web

import "testing"

func TestExplorerMacWebKit(t *testing.T) {
	runExplorerJourney(t, "swift", "testdata/explorer.swift", "PASS: Explorer WebKit")
}
