package updateprocess

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestIdentityStringParseRoundTrip(t *testing.T) {
	identity := Identity{Sec: 1_797_358_409, Usec: 123_456}
	parsed, err := Parse(identity.String())
	require.NoError(t, err)
	require.Equal(t, identity, parsed)
}

func TestParseRejectsMalformedProcessIdentity(t *testing.T) {
	for _, raw := range []string{
		"",
		"123",
		"123:",
		":123",
		"123:456:789",
		"0:1",
		"-1:1",
		"1:-1",
		"1:1000000",
		"not-a-time:1",
	} {
		_, err := Parse(raw)
		require.Error(t, err, raw)
	}
}
