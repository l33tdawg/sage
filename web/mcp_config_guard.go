package web

import "net/http"

// handleMCPConfigGuarded enforces operator authentication on /v1/mcp-config
// when the node vault is encrypted so host paths (ExecPath, SAGE_HOME) are
// never disclosed to unauthenticated callers.
func (h *DashboardHandler) handleMCPConfigGuarded(w http.ResponseWriter, r *http.Request) {
	if h.Encrypted.Load() && !h.isCEREBRUMReadRequest(r) {
		writeError(w, http.StatusUnauthorized, "authentication required")
		return
	}
	h.handleMCPConfig(w, r)
}
