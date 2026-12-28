package web

import (
	"net/http"
	"strings"

	"github.com/l33tdawg/sage/internal/store"
)

// dashboardContentSecurityPolicy forbids 'unsafe-inline' in script-src and
// base-uri so injected HTML or attributes cannot execute inline scripts or
// hijack relative URLs. 'unsafe-eval' remains solely for vendored ngraph 3D
// physics codegen in sage-graph.bundle.js.
const dashboardContentSecurityPolicy = "default-src 'self'; script-src 'self' 'unsafe-eval'; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:; font-src 'self' data:; connect-src 'self'; worker-src 'self' blob:; object-src 'none'; base-uri 'none'; form-action 'self'; frame-ancestors 'none'"

// shortNodeID safely truncates a CometBFT node ID to at most 12 characters
// without panicking on short/empty peer IDs.
func shortNodeID(id string) string {
	if len(id) > 12 {
		return id[:12]
	}
	return id
}

// shouldRevealHealthDetail returns true only when the caller is authorized to
// inspect detailed host/domain/peer health fields:
//   - when the vault is encrypted: requires an authenticated CEREBRUM session
//   - when unencrypted: allows authenticated same-origin CEREBRUM requests or
//     non-browser CLI/direct requests (no Origin and no cross-site Sec-Fetch-Site)
func (h *DashboardHandler) shouldRevealHealthDetail(r *http.Request) bool {
	if h.Encrypted.Load() {
		return h.isCEREBRUMReadRequest(r)
	}
	origin := strings.TrimSpace(r.Header.Get("Origin"))
	fetchSite := strings.TrimSpace(r.Header.Get("Sec-Fetch-Site"))
	if origin == "" && (fetchSite == "" || strings.EqualFold(fetchSite, "same-origin") || strings.EqualFold(fetchSite, "none")) {
		return true
	}
	return h.isCEREBRUMReadRequest(r)
}

func (h *DashboardHandler) healthVisibleStatsAndActivity(r *http.Request) (*store.StoreStats, map[string]string, *appV23ProjectionResponse, error) {
	if !h.shouldRevealHealthDetail(r) {
		return nil, nil, nil, nil
	}
	return h.cerebrumVisibleStatsAndActivity(r.Context())
}

// redactUnauthenticatedHealth removes sensitive host, domain, agent, and peer
// topology fields when the caller is not authorized to read detailed health.
func redactUnauthenticatedHealth(health map[string]any, revealDetail bool) {
	if revealDetail {
		return
	}
	delete(health, "rest_addr")
	delete(health, "memories")
	delete(health, "memory_projection")
	if chain, ok := health["chain"].(map[string]any); ok {
		delete(chain, "moniker")
		delete(chain, "voting_power")
		delete(chain, "app_hash")
		delete(chain, "peer_list")
	}
}
