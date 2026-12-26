//go:build linux || darwin

package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"golang.org/x/sys/unix"
	"gopkg.in/yaml.v3"

	"github.com/l33tdawg/sage/internal/federation"
	sagep2p "github.com/l33tdawg/sage/internal/p2p"
	"github.com/l33tdawg/sage/internal/totp"
)

// The acceptance nodes mirror each authenticated route into p2p_peers. A
// bootstrap ("pending:...") or unversioned entry is not proof of recovery.
// Live connectivity and trust are checked separately by the acceptance driver.
func currentRoute(r federation.RouteSnapshot, mirror []string, now time.Time) bool {
	generation, err := hex.DecodeString(r.Generation)
	if err != nil || len(generation) != 32 || r.Protocol != string(sagep2p.FederationProtocol) ||
		r.Revision == 0 || r.IssuedAt <= 0 || r.IssuedAt > now.Add(5*time.Minute).Unix() ||
		r.ExpiresAt <= now.Unix() || r.ExpiresAt <= r.IssuedAt || r.ExpiresAt-r.IssuedAt > 7*24*3600 ||
		len(r.Addrs) == 0 || len(r.Addrs) > totp.MaxEnrollmentRouteCount || !slices.Equal(r.Addrs, mirror) {
		return false
	}
	total := 0
	for _, addr := range r.Addrs {
		total += len(addr)
		if len(addr) > totp.MaxEnrollmentRouteLength || total > totp.MaxEnrollmentRouteBytes {
			return false
		}
		id, parseErr := sagep2p.PeerIDFromTarget(addr)
		if parseErr != nil || id.String() != r.PeerID {
			return false
		}
		if !strings.Contains(addr, "/p2p-circuit/") {
			parts := strings.SplitN(addr, "/", 4)
			if len(parts) != 4 || (parts[1] != "ip4" && parts[1] != "ip6") || !net.ParseIP(parts[2]).IsGlobalUnicast() {
				return false
			}
		}
	}
	return true
}

// Exclude volatile route addresses, revisions and timestamps. The same
// authenticated identity must survive both expiry and legacy recovery.
func routePin(r federation.RouteSnapshot) [sha256.Size]byte {
	return sha256.Sum256([]byte(r.PeerID + "\n" + r.Generation))
}

// Keep the original YAML tree, including unrelated fields, peers and comments.
func fixtureField(m *yaml.Node, key string) (*yaml.Node, int) {
	if m != nil && m.Kind == yaml.MappingNode {
		for i := 0; i < len(m.Content); i += 2 {
			if m.Content[i].Value == key {
				return m.Content[i+1], i
			}
		}
	}
	return nil, -1
}

func routeFixture(home, action, chain string) error {
	if (action != "fresh" && action != "expire" && action != "legacy") || strings.TrimSpace(chain) == "" {
		return errors.New("invalid route fixture arguments")
	}
	if action != "fresh" {
		// The driver stops the service first. Hold the same lock as sage-gui
		// serve to reject a live node or a restart racing the config edit.
		lock, err := os.OpenFile(filepath.Join(home, "sage.instance.lock"), os.O_RDWR|unix.O_NOFOLLOW, 0)
		if err != nil {
			return errors.New("fixture instance lock unavailable")
		}
		defer lock.Close()
		if unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB) != nil {
			return errors.New("stop the fixture node before changing routes")
		}
	}
	path := filepath.Join(home, "config.yaml")
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() {
		return errors.New("fixture config unavailable")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return errors.New("cannot read fixture config")
	}
	var cfg struct {
		Network    string `yaml:"network_name"`
		Federation struct {
			Peers  map[string][]string                 `yaml:"p2p_peers"`
			Routes map[string]federation.RouteSnapshot `yaml:"p2p_routes"`
		} `yaml:"federation"`
	}
	var doc yaml.Node
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	if decoder.Decode(&doc) != nil || decoder.Decode(new(yaml.Node)) != io.EOF || doc.Decode(&cfg) != nil ||
		(cfg.Network != "docker-a" && cfg.Network != "docker-b") {
		return errors.New("invalid acceptance fixture config")
	}
	now := time.Now()
	snapshot := cfg.Federation.Routes[chain]
	if !currentRoute(snapshot, cfg.Federation.Peers[chain], now) {
		return errors.New("matching current route snapshot unavailable")
	}
	if action == "fresh" {
		_, err = fmt.Printf("%x\n", routePin(snapshot))
		return err
	}
	fed, _ := fixtureField(doc.Content[0], "federation")
	routes, routesIndex := fixtureField(fed, "p2p_routes")
	route, index := fixtureField(routes, chain)
	issued, _ := fixtureField(route, "issued_at")
	expiry, _ := fixtureField(route, "expires_at")
	if issued == nil || issued.Kind != yaml.ScalarNode || expiry == nil || expiry.Kind != yaml.ScalarNode {
		return errors.New("expected an explicit route entry")
	}
	if action == "expire" {
		// Move the entire validity window so even a just-issued route is
		// actually expired, never a malformed issue-after-expiry interval.
		past := now.Add(-time.Minute).Unix()
		if issued.Encode(past-(snapshot.ExpiresAt-snapshot.IssuedAt)) != nil || expiry.Encode(past) != nil {
			return errors.New("cannot encode route expiry")
		}
	} else if len(routes.Content) == 2 {
		fed.Content = slices.Delete(fed.Content, routesIndex, routesIndex+2)
	} else {
		routes.Content = slices.Delete(routes.Content, index, index+2)
	}
	out, err := yaml.Marshal(&doc)
	if err != nil {
		return errors.New("cannot encode fixture config")
	}
	tmp, err := os.CreateTemp(home, ".fixture-*.yaml")
	if err != nil {
		return errors.New("cannot stage fixture config")
	}
	defer os.Remove(tmp.Name())
	_, err = tmp.Write(out)
	if tmp.Close() != nil || err != nil || os.Rename(tmp.Name(), path) != nil {
		return errors.New("cannot replace fixture config")
	}
	_, err = fmt.Printf("%x\n", routePin(snapshot))
	return err
}
