//go:build explorerchromium

package federation_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/l33tdawg/sage/internal/federation"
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
				out, err := exec.CommandContext(ctx, "node", "../../web/testdata/explorer-federation.mjs", server.URL+"/ui/#/explore", direction, peer.Agent, peer.RemoteAgent, peer.RemoteChain).CombinedOutput()
				require.NoError(t, err, "%s", out)
				require.Contains(t, string(out), "PASS: retained history")
			})
		}
	}
}
