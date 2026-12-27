package web

// dashboardContentSecurityPolicy forbids 'unsafe-inline' in script-src so
// injected HTML or attributes cannot execute inline scripts. 'unsafe-eval'
// remains solely for vendored ngraph 3D physics codegen in sage-graph.bundle.js.
const dashboardContentSecurityPolicy = "default-src 'self'; script-src 'self' 'unsafe-eval'; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:; font-src 'self' data:; connect-src 'self'; worker-src 'self' blob:; object-src 'none'; base-uri 'self'; form-action 'self'; frame-ancestors 'none'"

// redactUnauthenticatedHealth removes sensitive host, domain, agent, and peer
// topology fields when the node vault is encrypted and the caller has not
// presented an authenticated CEREBRUM session.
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
