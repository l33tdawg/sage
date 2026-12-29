package main

import (
	"testing"

	"github.com/stretchr/testify/require"
)

type recordingFederationVaultLoader struct {
	events     *[]string
	passphrase string
	count      int
}

func (l *recordingFederationVaultLoader) SetVaultPassphrase(passphrase string) int {
	l.passphrase = passphrase
	*l.events = append(*l.events, "federation-seeds")
	return l.count
}

func TestChainFederationVaultUnlockRestoresSeedsBeforeAdmission(t *testing.T) {
	events := []string{}
	loader := &recordingFederationVaultLoader{
		events: &events,
		count:  2,
	}
	reported := -1
	unlock := chainFederationVaultUnlock(
		func(passphrase string) {
			require.Equal(t, "correct horse battery staple", passphrase)
			events = append(events, "local-admission")
		},
		loader,
		func(count int) {
			reported = count
			events = append(events, "seed-report")
		},
	)

	unlock("correct horse battery staple")

	require.Equal(t, "correct horse battery staple", loader.passphrase)
	require.Equal(t, 2, reported)
	require.Equal(t, []string{
		"federation-seeds",
		"seed-report",
		"local-admission",
	}, events)
}

func TestChainPostUnlockFederationGrantCleanupRunsAfterAdmissionOpens(t *testing.T) {
	events := []string{}
	startCount := 0
	unlock := chainPostUnlockFederationGrantCleanup(
		func(passphrase string) {
			require.Equal(t, "pass", passphrase)
			events = append(events, "local-admission-open")
		},
		func() error {
			events = append(events, "reconcile-managed-grants")
			return nil
		},
		func() {
			startCount++
			events = append(events, "start-reconciler")
		},
		func(err error) {
			t.Fatalf("unexpected error: %v", err)
		},
	)

	unlock("pass")
	unlock("pass")

	require.Equal(t, 1, startCount)
	require.Equal(t, []string{
		"local-admission-open",
		"reconcile-managed-grants",
		"start-reconciler",
		"local-admission-open",
		"reconcile-managed-grants",
	}, events)
}
