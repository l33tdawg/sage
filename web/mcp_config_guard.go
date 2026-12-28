package web

import (
	"net/http"
	"sync"
	"time"
)

type loginAttemptBucket struct {
	mu       sync.Mutex
	attempts []time.Time
}

// allowLoginAttempt enforces the per-IP 5-attempts/minute login rate limit
// with per-bucket synchronization so concurrent requests cannot data-race.
func (h *DashboardHandler) allowLoginAttempt(ip string, now time.Time) bool {
	val, _ := h.loginAttempts.LoadOrStore(ip, &loginAttemptBucket{})
	bucket := val.(*loginAttemptBucket)
	cutoff := now.Add(-1 * time.Minute)
	bucket.mu.Lock()
	defer bucket.mu.Unlock()
	recent := bucket.attempts[:0]
	for _, t := range bucket.attempts {
		if t.After(cutoff) {
			recent = append(recent, t)
		}
	}
	if len(recent) >= 5 {
		bucket.attempts = recent
		return false
	}
	bucket.attempts = append(recent, now)
	return true
}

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

// handleChainValidatorsGuarded enforces operator authentication on
// /v1/dashboard/chain/validators when the node vault is encrypted so validator
// keys, voting power, and internal RPC errors are not exposed pre-auth.
func (h *DashboardHandler) handleChainValidatorsGuarded(w http.ResponseWriter, r *http.Request) {
	if h.Encrypted.Load() && !h.isCEREBRUMReadRequest(r) {
		writeError(w, http.StatusUnauthorized, "authentication required")
		return
	}
	h.handleChainValidators(w, r)
}

// revokeSessionAndSSE deletes the locked dashboard session token and drops
// active SSE streams so locked tabs cannot keep receiving live chain metadata.
func (h *DashboardHandler) revokeSessionAndSSE(token string) {
	h.sessions.Delete(token)
	if h.SSE != nil {
		h.SSE.DisconnectAll()
	}
}
