package main

import (
	"testing"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

func TestRunModelsRejectsInvalidProvisioningArguments(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{name: "unknown subcommand", args: []string{"install"}, want: "unknown models subcommand"},
		{name: "no source", args: []string{"provision-offline"}, want: "provide --dir or all four explicit artifact paths"},
		{name: "mixed source", args: []string{"provision-offline", "--dir", "/tmp/pack", "--embedding-model", "/tmp/model.gguf"}, want: "use either --dir or explicit artifact paths"},
		{name: "unknown flag", args: []string{"provision-offline", "--bogus"}, want: "flag provided but not defined"},
		{name: "positional argument", args: []string{"provision-offline", "--dir", "/tmp/pack", "extra"}, want: "unexpected argument"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := runModels(tc.args)
			require.ErrorContains(t, err, tc.want)
		})
	}
}

func TestSimpleCommandValidationAllowsModelsFlags(t *testing.T) {
	require.NoError(t, validateSimpleCommandArgs([]string{
		"models", "provision-offline", "--dir", "/tmp/offline-pack",
	}))
}

func TestServeOfflinePackHookIsNoOpWithoutConfiguredPack(t *testing.T) {
	t.Setenv("SAGE_HOME", t.TempDir())
	installed, err := provisionConfiguredOfflinePack(zerolog.Nop())
	require.NoError(t, err)
	require.False(t, installed)
}
