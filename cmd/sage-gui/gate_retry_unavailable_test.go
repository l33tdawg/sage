package main

import (
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

func TestGateRetryUnavailableFromEnv(t *testing.T) {
	for _, tc := range []struct {
		raw  string
		want time.Duration
	}{
		{"", 0},
		{"15m", 15 * time.Minute},
		{" 1h ", time.Hour},
		{"0s", 0},
		{"-5m", 0},
		{"soon", 0},
	} {
		t.Setenv("SAGE_MEMORY_GATE_RETRY_UNAVAILABLE", tc.raw)
		require.Equal(t, tc.want, gateRetryUnavailableFromEnv(zerolog.Nop()), tc.raw)
	}
}
