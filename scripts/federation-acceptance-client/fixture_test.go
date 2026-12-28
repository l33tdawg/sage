//go:build linux || darwin

package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
	"gopkg.in/yaml.v3"

	"github.com/l33tdawg/sage/internal/federation"
)

func fixtureHome(t *testing.T, anotherPeer bool) (string, map[string]any) {
	t.Helper()
	home := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(home, "sage.instance.lock"), nil, 0600))
	peers := map[string]any{}
	routes := map[string]any{}
	ids := []string{"remote"}
	if anotherPeer {
		ids = append(ids, "remote-backup")
	}
	for i, chain := range ids {
		// Synthetic terminal peer ID: a SHA-256 multihash, no keys or network.
		id := peer.ID("\x12\x20" + strings.Repeat(string(rune('a'+i)), 32)).String()
		peers[chain] = []any{"/ip4/10.20.0.2/tcp/4001/p2p/" + id}
		now := int(time.Now().Unix())
		routes[chain] = map[string]any{
			"peer_id": id, "protocol": "/sage/fed/1.0.0", "addrs": peers[chain],
			"generation": strings.Repeat("ab", 32), "revision": 42,
			"issued_at": now, "expires_at": now + 86400,
		}
	}
	return home, map[string]any{
		"network_name": "docker-a", "unrelated": map[string]any{"expires_at": 1234},
		"federation": map[string]any{"p2p_peers": peers, "p2p_routes": routes, "p2p_force_private": true},
	}
}

func writeFixture(t *testing.T, home string, cfg map[string]any) []byte {
	t.Helper()
	data, err := yaml.Marshal(cfg)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(home, "config.yaml"), data, 0600))
	return data
}

func TestRouteFixtureChangesOnlySelectedPeer(t *testing.T) {
	for _, action := range []string{"expire", "legacy"} {
		t.Run(action, func(t *testing.T) {
			home, expected := fixtureHome(t, true)
			initial := writeFixture(t, home, expected)
			path := filepath.Join(home, "config.yaml")
			require.NoError(t, routeFixture(home, "fresh", "remote"))
			got, err := os.ReadFile(path)
			require.NoError(t, err)
			require.Equal(t, initial, got)
			require.NoError(t, routeFixture(home, action, "remote"))
			require.Error(t, routeFixture(home, "fresh", "remote"))
			require.Error(t, routeFixture(home, "expire", "remote"))
			require.NoError(t, routeFixture(home, "fresh", "remote-backup"))
			got, err = os.ReadFile(path)
			require.NoError(t, err)
			var actual map[string]any
			require.NoError(t, yaml.Unmarshal(got, &actual))
			routes := expected["federation"].(map[string]any)["p2p_routes"].(map[string]any)
			if action == "legacy" {
				delete(routes, "remote")
			} else {
				peerRoute := actual["federation"].(map[string]any)["p2p_routes"].(map[string]any)["remote"].(map[string]any)
				expiry := peerRoute["expires_at"].(int)
				require.LessOrEqual(t, expiry, int(time.Now().Unix())-60)
				original := routes["remote"].(map[string]any)
				original["issued_at"], original["expires_at"] = expiry-86400, expiry
			}
			require.Equal(t, expected, actual)
		})
	}
}

func TestRouteFixtureLegacyLeavesOnlyMirrorUntilRecovery(t *testing.T) {
	home, original := fixtureHome(t, false)
	writeFixture(t, home, original)
	require.NoError(t, routeFixture(home, "legacy", "remote"))
	raw, err := os.ReadFile(filepath.Join(home, "config.yaml"))
	require.NoError(t, err)
	require.NotContains(t, string(raw), "p2p_routes:")
	require.Contains(t, string(raw), "p2p_peers:")
	require.Error(t, routeFixture(home, "fresh", "remote"))
	writeFixture(t, home, original)
	require.NoError(t, routeFixture(home, "fresh", "remote"))
}

func TestRouteFixtureRejectsInvalidOrLiveState(t *testing.T) {
	home, cfg := fixtureHome(t, false)
	fed := cfg["federation"].(map[string]any)
	route := fed["p2p_routes"].(map[string]any)["remote"].(map[string]any)
	path := filepath.Join(home, "config.yaml")
	for key, bad := range map[string]any{
		"generation": "pending:private", "revision": 0, "issued_at": time.Now().Add(time.Hour).Unix(),
		"expires_at": time.Now().Add(-time.Minute).Unix(), "protocol": "/wrong", "peer_id": "wrong-peer",
		"addrs": []string{"/ip4/10.0.1.3/tcp/4001/p2p/" + route["peer_id"].(string)},
	} {
		t.Run(key, func(t *testing.T) {
			prev := route[key]
			route[key] = bad
			before := writeFixture(t, home, cfg)
			route[key] = prev
			for _, action := range []string{"expire", "fresh", "legacy"} {
				err := routeFixture(home, action, "remote")
				require.Error(t, err)
				require.NotContains(t, err.Error(), "private")
			}
			after, err := os.ReadFile(path)
			require.NoError(t, err)
			require.Equal(t, before, after)
		})
	}
	before := writeFixture(t, home, cfg)
	require.Error(t, routeFixture(home, "legacy", "missing"))
	require.Error(t, routeFixture(home, "unknown", "remote"))
	lock, err := os.OpenFile(filepath.Join(home, "sage.instance.lock"), os.O_RDWR, 0)
	require.NoError(t, err)
	defer lock.Close()
	require.NoError(t, unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB))
	require.NoError(t, routeFixture(home, "fresh", "remote"))
	require.Error(t, routeFixture(home, "expire", "remote"))
	require.Error(t, routeFixture(home, "legacy", "remote"))
	after, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, before, after)
}

func TestRoutePinTracksPeerAndTrustNotAddress(t *testing.T) {
	r := federation.RouteSnapshot{PeerID: "one", Generation: strings.Repeat("ab", 32)}
	before := routePin(r)
	r.Revision++
	r.Addrs = []string{"changed"}
	require.Equal(t, before, routePin(r))
	r.Generation = strings.Repeat("cd", 32)
	require.NotEqual(t, before, routePin(r))
	r.Generation = strings.Repeat("ab", 32)
	r.PeerID = "two"
	require.NotEqual(t, before, routePin(r))
}
