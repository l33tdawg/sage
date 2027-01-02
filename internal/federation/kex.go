package federation

import (
	"crypto/tls"
	"os"
	"strconv"
	"strings"
)

// requirePQCEnv opts a node into refusing federation handshakes that do not
// use a post-quantum hybrid key exchange.
const requirePQCEnv = "SAGE_FED_REQUIRE_PQC"

// federationCurvePreferences returns the key-exchange groups for every
// federation TLS config (listener, agreement client, JOIN clients).
//
// Default (nil): Go's own preference order. On the toolchain go.mod pins this
// already puts X25519MLKEM768 first, so two SAGE nodes negotiate the hybrid
// group; a peer that offers only classical groups is still accepted.
// TestFederationKexIsHybridByDefault holds that default in place.
//
// With SAGE_FED_REQUIRE_PQC set to a true value the list is narrowed to the
// hybrid group alone, so a classical-only peer fails the handshake instead of
// silently downgrading the link. The setting is local and off-consensus: it
// changes only which TLS handshakes this node completes.
func federationCurvePreferences() []tls.CurveID {
	on, err := strconv.ParseBool(strings.TrimSpace(os.Getenv(requirePQCEnv)))
	if err != nil || !on {
		return nil
	}
	return []tls.CurveID{tls.X25519MLKEM768}
}
