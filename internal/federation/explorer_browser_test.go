//go:build explorerchromium

package federation_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/l33tdawg/sage/internal/federation"
	"github.com/l33tdawg/sage/internal/store"
	"github.com/l33tdawg/sage/web"
	"github.com/stretchr/testify/require"
)

func TestExplorerFederatedHistory(t *testing.T) {
	t.Setenv("SAGE_UI_DIR", "")
	peers := federation.ExplorerRestartPair(t)
	for _, stage := range []string{"reconnected", "withdrawn"} {
		for i, peer := range peers {
			if stage == "withdrawn" {
				peer.Withdraw()
			}
			direction := []string{"sent", "received"}[i]
			t.Run(direction+"/"+stage, func(t *testing.T) {
				h := web.NewDashboardHandler(peer.DB, "test")
				h.BadgerStore = peer.Registry
				h.FederationEnabled = true
				h.NodeOperatorAgentID = peer.Manager.TransportAgentPub()
				h.SetFederation(peer.Manager)
				h.AdminSigningKey = peer.Operator
				h.AppV23ActiveFn = func() bool { return true }
				r := chi.NewRouter()
				h.RegisterRoutes(r)
				// Isolate startup prompts and update polling from the fixture.
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
					switch {
					case req.URL.Path == "/v1/dashboard/settings/onboarding":
						w.Header().Set("Content-Type", "application/json")
						_, _ = w.Write([]byte(`{"done":true}`))
					case strings.HasPrefix(req.URL.Path, "/v1/dashboard/settings/update/"):
						w.Header().Set("Content-Type", "application/json")
						_, _ = w.Write([]byte(`{}`))
					case req.Method != http.MethodGet:
						w.WriteHeader(http.StatusMethodNotAllowed)
					default:
						r.ServeHTTP(w, req)
					}
				}))
				t.Cleanup(server.Close)
				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				defer cancel()
				out, err := exec.CommandContext(ctx, "node", "../../web/testdata/explorer-federation.mjs", server.URL+"/ui/#/explore", direction, peer.Agent, peer.RemoteAgent, peer.RemoteChain, stage).CombinedOutput()
				require.NoError(t, err, "%s", out)
				require.Contains(t, string(out), "PASS: retained history")
			})
		}
	}
}

func TestExplorerPairing(t *testing.T) {
	t.Setenv("SAGE_UI_DIR", "")
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	args := []string{"../../web/testdata/explorer-pairing.mjs"}
	chains := []string{"explorer-host", "explorer-guest"}
	var registries []*store.BadgerStore
	var managers []*federation.Manager
	for _, id := range chains {
		mgr, db, registry, endpoint, operator := federation.ExplorerJoinNode(t, id)
		registries = append(registries, registry)
		managers = append(managers, mgr)
		h := web.NewDashboardHandler(db, "test")
		h.BadgerStore = registry
		h.FederationEnabled = true
		h.NodeOperatorAgentID = mgr.TransportAgentPub()
		h.AppV23ActiveFn = func() bool { return true }
		h.AppV30ActiveFn = func() bool { return true }
		h.LineageChainID = id
		h.AdminSigningKey = operator
		h.SetFederation(mgr)
		r := chi.NewRouter()
		h.RegisterRoutes(r)
		// Supply only local fixture readiness and discovery. Both browsers use
		// the production JOIN, status, permissions and revocation handlers.
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			p := req.URL.Path
			switch {
			case p == "/v1/dashboard/settings/onboarding":
				_, _ = w.Write([]byte(`{"done":true}`))
			case strings.HasPrefix(p, "/v1/dashboard/settings/update/"):
				_, _ = w.Write([]byte(`{}`))
			case p == "/v1/dashboard/federation/lan-endpoint":
				_ = json.NewEncoder(w).Encode(map[string]string{"suggested_endpoint": endpoint})
			case p == "/v1/dashboard/federation/readiness":
				_, _ = w.Write([]byte(`{"ready":true}`))
			case p == "/v1/dashboard/federation/join/routes":
				_, _ = w.Write([]byte(`{"state":"ready","candidates":[{"kind":"direct","ready":true}]}`))
			case p == "/v1/dashboard/network/agents" || strings.HasPrefix(p, "/v1/dashboard/federation/") || strings.HasPrefix(p, "/ui/") || p == "/v1/dashboard/settings/federation" || p == "/v1/dashboard/auth/check" || p == "/v1/dashboard/export" || p == "/v1/dashboard/memory/graph" || strings.HasSuffix(p, "/lineage"):
				r.ServeHTTP(w, req)
			default:
				_, _ = w.Write([]byte(`{}`))
			}
		}))
		t.Cleanup(server.Close)
		args = append(args, server.URL+"/ui/#/explore")
	}
	records := federation.NewExplorerRecords(t, managers[0], managers[1])
	cmd := exec.CommandContext(ctx, "node", args...)
	var log bytes.Buffer
	cmd.Stderr = &log
	in, err := cmd.StdinPipe()
	require.NoError(t, err)
	out, err := cmd.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())
	defer func() {
		_ = in.Close()
		if cmd.ProcessState == nil {
			cancel()
			_ = cmd.Wait()
		}
	}()
	lines := bufio.NewScanner(out)
	for _, stage := range []string{"paired", "visibility-conflict", "visibility-merged", "visibility-hidden", "read", "owner-shared", "owner-stopped", "owner-shared", "owner-stopped", "reader-blocked", "reader-restored", "paused", "offered", "subscribed", "suspended", "resumed", "withdrawn", "resubscribed", "revoked", "repaired"} {
		if !lines.Scan() {
			_ = cmd.Wait()
			t.Fatalf("Browser stopped before %s: %s", stage, log.String())
		}
		require.Equal(t, stage, lines.Text())
		if stage == "revoked" {
			for i, registry := range registries {
				_, _, _, _, domains, _, status, err := registry.GetCrossFed(chains[1-i])
				require.NoError(t, err)
				require.Equal(t, "revoked", status)
				require.Empty(t, domains)
			}
		}
		records.Check(t, ctx, stage)
		_, err = fmt.Fprintln(in, "continue")
		require.NoError(t, err)
	}
	require.NoError(t, in.Close())
	passed := lines.Scan() && lines.Text() == "PASS: pairing"
	require.NoError(t, cmd.Wait(), "%s", log.String())
	require.True(t, passed)
}
