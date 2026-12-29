package web

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestEvaluateUpdateSupport_MacOSV12Guidance(t *testing.T) {
	orig := readMacOSProductVersionFn
	t.Cleanup(func() { readMacOSProductVersionFn = orig })

	ctx := context.Background()

	// 1. Apple Silicon on macOS 26+ gets manual signed v12 DMG guidance.
	readMacOSProductVersionFn = func(context.Context) (string, error) { return "26.1.0", nil }
	inApp, restart, advice, clearDL := evaluateUpdateSupport(ctx, "darwin", "arm64", "12.0.0")
	require.False(t, inApp)
	require.False(t, restart)
	require.False(t, clearDL)
	require.Contains(t, advice, "signed v12 DMG")
	require.Contains(t, advice, "fully quit SAGE")

	// 2. Apple Silicon on macOS 15 stays safely on v11 with clear explanation.
	readMacOSProductVersionFn = func(context.Context) (string, error) { return "15.4.1", nil }
	inApp, restart, advice, clearDL = evaluateUpdateSupport(ctx, "darwin", "arm64", "12.0.0")
	require.False(t, inApp)
	require.False(t, restart)
	require.True(t, clearDL)
	require.Contains(t, advice, "Apple Silicon and macOS 26 or later")
	require.Contains(t, advice, "stay safely on SAGE v11")

	// 3. Intel Mac stays safely on v11 even on macOS 26.
	readMacOSProductVersionFn = func(context.Context) (string, error) { return "26.1.0", nil }
	inApp, restart, advice, clearDL = evaluateUpdateSupport(ctx, "darwin", "amd64", "12.0.0")
	require.False(t, inApp)
	require.False(t, restart)
	require.True(t, clearDL)
	require.Contains(t, advice, "Apple Silicon and macOS 26 or later")

	// 4. v11 patch updates keep normal macOS in-app updater support.
	inApp, restart, advice, clearDL = evaluateUpdateSupport(ctx, "darwin", "arm64", "11.26.11")
	require.True(t, inApp)
	require.True(t, restart)
	require.False(t, clearDL)
	require.Contains(t, advice, "external recovery helper")
}
