package federation

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"

	"github.com/l33tdawg/sage/internal/netguard"
	"github.com/l33tdawg/sage/internal/store"
	"github.com/l33tdawg/sage/internal/tlsca"
	"github.com/l33tdawg/sage/internal/totp"
	"github.com/l33tdawg/sage/internal/tx"
)

// v11 real-TOTP JOIN ceremony - the pre-agreement route surface. These routes
// live on the SAME dedicated mTLS federation listener as /fed/v1/query|receipt
// but sit behind a SEPARATE middleware (joinAuth), because during a join there
// is NO active cross_fed agreement yet: peerAuth's ActiveAgreement gate would
// reject every request. Authentication here is by (a) the 64-bit session id
// carried in the QR, (b) the guest CA pin the host scanned off the return QR
// (the anchor), and (c) the per-session TLS-cert binding (RT-2/RT-5). NOTHING
// here is on the consensus path; the only chain writes are the two operators'
// own tx-33 CrossFedSet broadcasts, each fired only after its human confirmation.

const (
	// joinBodyCap bounds a join request body. A CA PEM (~1-2 KB) plus hex fields
	// fits comfortably; anything larger is rejected before parsing.
	joinBodyCap = 64 << 10
	// guestDraftTTL bounds how long a guest keeps the scanned seed in memory
	// between the QR scan and its tx-33.
	guestDraftTTL = 15 * time.Minute
	// joinCADiscoveryTimeout is the hard safety ceiling for the operator-driven
	// CA discovery step. The dashboard supplies the same five-minute budget;
	// deriving from the caller here means client cancellation and any earlier
	// session deadline still win. Later ceremony calls deliberately retain their
	// much smaller request budget.
	joinCADiscoveryTimeout = 5 * time.Minute
	joinCallTimeout        = 20 * time.Second

	// Internet JOIN discovery retries only the exact, QR-attested route bundle.
	// A candidate gets enough time for libp2p relay setup, while exponential
	// backoff bounds repeated offline-peer attempts over the discovery window.
	joinRouteAttemptTimeout = 10 * time.Second
	joinRouteRetryInitial   = 1 * time.Second
	joinRouteRetryMax       = 15 * time.Second
)

// joinP2POnlyEndpoint is transcript material for an Internet ceremony that has
// no truthful LAN/direct address to advertise. All JOIN HTTP travels over the
// attested libp2p bundle, and established-peer dialing recognizes this exact
// value as P2P-only so it is never attempted as a TCP fallback.
const joinP2POnlyEndpoint = "https://127.0.0.1:65535"

type joinCertSPKIKey struct{}

// ---------------------------------------------------------------------------
// Wire types (JSON over the mTLS listener)
// ---------------------------------------------------------------------------

// ScopeWire is a cross_fed scope as exchanged during a join (folded into the
// scope digest each side computes for E - RT-9).
type ScopeWire struct {
	MaxClearance   int      `json:"max_clearance"`
	AllowedDomains []string `json:"allowed_domains"`
	Mode           string   `json:"mode"`
	Direction      string   `json:"direction"`
}

// trustOnlyJoinScope is the sole scope accepted by the v3 JOIN ceremony.
// tx-33 still carries a legacy envelope for consensus/wire compatibility, but
// its empty domain set grants no data access; mutable Read/Copy policy is
// installed only after the two identities and CA pins have been confirmed.
// Write remains reserved until consensus can bind ingress to this ceremony.
var trustOnlyJoinScope = ScopeWire{
	MaxClearance:   4,
	AllowedDomains: []string{},
	Mode:           "exchange",
	Direction:      "both",
}

func validateTrustOnlyJoinScope(scope ScopeWire) error {
	if scope.MaxClearance != trustOnlyJoinScope.MaxClearance || len(scope.AllowedDomains) != 0 ||
		scope.Mode != trustOnlyJoinScope.Mode || scope.Direction != trustOnlyJoinScope.Direction {
		return fmt.Errorf("JOIN establishes trust only; domain access must be configured after pairing")
	}
	return nil
}

func (s ScopeWire) digest() [32]byte {
	cl := s.MaxClearance
	if cl < 0 {
		cl = 0
	}
	if cl > 255 {
		cl = 255
	}
	return ScopeDigest(uint8(cl), s.AllowedDomains, s.Mode, s.Direction) // #nosec G115 -- clamped 0..255
}

// JoinRequestWire is POST /fed/v1/join/request (guest -> host). No secret seed
// is carried (the seed rode the QR); the nonce is freshness-only, exchanged in
// the clear (§2.4). The guest is authenticated by mTLS (its cert chains to a CA
// whose SPKI equals the scanned guest pin) - not by a body signature.
type JoinRequestWire struct {
	SessionID            string    `json:"session_id"`
	GuestChain           string    `json:"guest_chain"`
	GuestName            string    `json:"guest_name,omitempty"` // friendly label (cosmetic, unauthenticated)
	GuestAgentID         string    `json:"guest_agent_id"`       // hex ed25519 operator pub
	GuestNonce           string    `json:"guest_nonce"`          // hex 16B
	GuestPin             string    `json:"guest_pin"`            // hex 32B SPKI (must equal the scanned anchor)
	GuestCAPEM           string    `json:"guest_ca_pem"`
	GuestEndpoint        string    `json:"guest_endpoint"`
	ExpectedHostEndpoint string    `json:"expected_host_endpoint,omitempty"` // exact host endpoint frozen in the scanned QR
	Scope                ScopeWire `json:"scope"`                            // guest's scope_G inputs
}

// JoinRequestResp is returned to the guest - enough to compute CODE_G/CODE_H.
type JoinRequestResp struct {
	HostChain    string `json:"host_chain"`
	HostAgentID  string `json:"host_agent_id"` // hex ed25519 operator pub
	HostNonce    string `json:"host_nonce"`    // hex 16B
	ConfirmStep  int64  `json:"confirm_step"`
	HostPin      string `json:"host_pin"` // hex 32B (echo; guest already holds it from the QR)
	HostEndpoint string `json:"host_endpoint"`
}

// JoinStatusResp reports state flags (no secrets). Once the host approves, it
// also carries the host's granted scope so the guest can compute scope_H + E.
type JoinStatusResp struct {
	State        string     `json:"state"`
	HostApproved bool       `json:"host_approved"`
	Aborted      bool       `json:"aborted"`
	Expired      bool       `json:"expired"`
	Active       bool       `json:"active"`
	HostScope    *ScopeWire `json:"host_scope,omitempty"`
	HostEndpoint string     `json:"host_endpoint,omitempty"`
}

// JoinConfirmWire is POST /fed/v1/join/confirm (guest -> host): the guest's
// approval-#2 signatures over the frozen attestation E (§2.4).
type JoinConfirmWire struct {
	SessionID        string `json:"session_id"`
	GuestSig         string `json:"guest_sig"`          // hex, ed25519 over E (tagEnrollSig)
	GuestAckSig      string `json:"guest_ack_sig"`      // hex, ed25519 over E (tagEnrollAck)
	GroupInviteProof string `json:"group_invite_proof"` // invitee signature over exact group identity + signed scope
}

// JoinAbortWire lets the already-bound guest end the host's copy of an
// unfinished ceremony. It carries no secret; joinAuth plus the exact bound
// client-certificate SPKI is the authorization.
type JoinAbortWire struct {
	SessionID string `json:"session_id"`
}

// JoinConfirmResp reports the host's activation.
type JoinConfirmResp struct {
	Status        string                    `json:"status"`
	HostChain     string                    `json:"host_chain"`
	TxHash        string                    `json:"tx_hash,omitempty"`
	SyncGroupID   string                    `json:"sync_group_id,omitempty"`
	RosterEntries []store.SyncGroupLogEntry `json:"roster_entries,omitempty"`
}

// JoinCAResp serves the host's own CA PEM to a scanning guest. The guest
// validates it against the scanned x_sage_pin (SPKI) - the transport is not the
// authenticator, the pin is.
type JoinCAResp struct {
	ChainID  string `json:"chain_id"`
	HostName string `json:"host_name,omitempty"` // friendly label (cosmetic, unauthenticated)
	CAPEM    string `json:"ca_pem"`
}

// ---------------------------------------------------------------------------
// Route registration + joinAuth
// ---------------------------------------------------------------------------

// mountJoinRoutes attaches the join ceremony routes under joinAuth. Called from
// Router() so they share the listener but not peerAuth.
func (m *Manager) mountJoinRoutes(r chi.Router) {
	// Request/abort use only the non-reserved mutation budget.
	r.Group(func(r chi.Router) {
		r.Use(m.joinAuth(joinRateMutation))
		r.Post("/fed/v1/join/request", m.handleJoinRequest)
		r.Post("/fed/v1/join/abort", m.handleJoinAbort)
	})
	// Final confirmation may use the reserved tail of the same aggregate cap so
	// a lost response or rapid duplicate can reach authenticated ACTIVE replay.
	r.Group(func(r chi.Router) {
		r.Use(m.joinAuth(joinRateConfirm))
		r.Post("/fed/v1/join/confirm", m.handleJoinConfirm)
	})
	// Read-only routes: generous rate limit so a bound guest's ~2s status poll
	// over a multi-minute ceremony is never throttled (the stuck-guest bug).
	r.Group(func(r chi.Router) {
		r.Use(m.joinAuth(joinRateRead))
		r.Get("/fed/v1/join/ca", m.handleJoinCA)
		r.Get("/fed/v1/join/status", m.handleJoinStatus)
	})
}

type joinRateClass uint8

const (
	joinRateMutation joinRateClass = iota
	joinRateConfirm
	joinRateRead
)

// joinAuth is the pre-agreement middleware: it rate-limits on the TLS
// connection (never X-Forwarded-For, RT-3), caps the body, and threads the
// presented client-cert leaf SPKI into the request context for per-session
// binding. It does NOT require an active agreement (that is the whole point).
// rateClass selects the strict non-reserved mutation budget, the reserved
// confirmation tranche, or the independent read-only polling budget.
func (m *Manager) joinAuth(rateClass joinRateClass) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 {
				httpError(w, http.StatusForbidden, "client certificate required")
				return
			}
			// RT-3: key the limiter on the direct TCP peer (this is a direct-connect
			// listener - no trusted proxy - so r.RemoteAddr is the real connection),
			// NOT any forwarded header.
			connKey := r.RemoteAddr
			if host, _, err := net.SplitHostPort(r.RemoteAddr); err == nil {
				connKey = host
			}
			now := time.Now()
			var allowed bool
			switch rateClass {
			case joinRateConfirm:
				allowed = m.joins.AllowConnConfirm(connKey, now)
			case joinRateRead:
				allowed = m.joins.AllowConnRead(connKey, now)
			default:
				allowed = m.joins.AllowConn(connKey, now)
			}
			if !allowed {
				w.Header().Set("Retry-After", "60")
				httpError(w, http.StatusTooManyRequests, "too many join attempts")
				return
			}
			r.Body = http.MaxBytesReader(w, r.Body, joinBodyCap)
			spki := SPKIFingerprint(r.TLS.PeerCertificates[0])
			ctx := context.WithValue(r.Context(), joinCertSPKIKey{}, spki)
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

func joinCertSPKI(ctx context.Context) []byte {
	b, _ := ctx.Value(joinCertSPKIKey{}).([]byte)
	return b
}

// ---------------------------------------------------------------------------
// Host-side route handlers
// ---------------------------------------------------------------------------

// handleJoinCA serves the host's own CA PEM to a guest that presents a live
// session id. The guest authenticates the PEM by the scanned pin, so this only
// needs to gate scanning noise (an open session must exist).
func (m *Manager) handleJoinCA(w http.ResponseWriter, r *http.Request) {
	sid := r.URL.Query().Get("session_id")
	if _, ok := m.joins.Get(sid, time.Now()); !ok {
		httpError(w, http.StatusNotFound, "no such join session")
		return
	}
	caPEM, err := m.ownCAPEM()
	if err != nil {
		httpError(w, http.StatusInternalServerError, "own CA unavailable")
		return
	}
	writeJSON(w, http.StatusOK, &JoinCAResp{ChainID: m.localChainID, HostName: sanitizeName(m.NetworkName()), CAPEM: string(caPEM)})
}

// handleJoinRequest binds the guest to the session, asserts the presented guest
// CA against the scanned anchor pin, stages (does not commit) the guest CA, and
// returns the host nonce + confirm step so both sides can compute the codes.
func (m *Manager) handleJoinRequest(w http.ResponseWriter, r *http.Request) {
	var req JoinRequestWire
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httpError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	now := time.Now()
	js, ok := m.joins.Get(req.SessionID, now)
	if !ok {
		httpError(w, http.StatusNotFound, "no such join session")
		return
	}
	if err := ValidateChainID(req.GuestChain); err != nil {
		httpError(w, http.StatusBadRequest, "invalid guest chain id")
		return
	}
	if req.GuestChain == m.localChainID {
		httpError(w, http.StatusBadRequest, "refusing self-federation")
		return
	}
	// New peers echo the exact endpoint they scanned before the host stages any
	// guest material. Endpoints are part of the signed attestation, so silently
	// accepting a rewritten QR would otherwise fail only after the guest's tx-33.
	// Empty preserves compatibility with older guests; new guests independently
	// verify the response echo below when talking to an older host.
	if req.ExpectedHostEndpoint != "" && req.ExpectedHostEndpoint != js.HostEndpoint {
		httpError(w, http.StatusConflict, "host endpoint does not match the scanned connection code; generate a new code")
		return
	}
	if err := validateTrustOnlyJoinScope(req.Scope); err != nil {
		httpError(w, http.StatusBadRequest, err.Error())
		return
	}
	guestNonce, err := hex.DecodeString(req.GuestNonce)
	if err != nil || len(guestNonce) != 16 {
		httpError(w, http.StatusBadRequest, "invalid guest nonce")
		return
	}
	guestPin, err := hex.DecodeString(req.GuestPin)
	if err != nil || len(guestPin) != sha256.Size {
		httpError(w, http.StatusBadRequest, "invalid guest pin")
		return
	}
	guestAgentPub, err := hex.DecodeString(req.GuestAgentID)
	if err != nil || len(guestAgentPub) != ed25519.PublicKeySize {
		httpError(w, http.StatusBadRequest, "invalid guest agent id")
		return
	}
	if valErr := validateJoinEndpoint(req.GuestEndpoint); valErr != nil {
		httpError(w, http.StatusBadRequest, "invalid guest endpoint")
		return
	}
	// RFC #443 fleet JOIN gate: on a fleet-managed host the guest's agent key
	// must be eligible under the org policy (or a current Root override)
	// before any guest material is staged.
	if gateErr := m.checkJoinPeer(JoinGateSideHost, JoinGateStageReq, req.SessionID, guestAgentPub, req.GuestChain); gateErr != nil {
		httpError(w, http.StatusForbidden, gateErr.Error())
		return
	}
	if js.ExpectedGuestPeer != "" {
		remotePeer, peerErr := joinRemotePeerID(r.RemoteAddr)
		if peerErr != nil || remotePeer != js.ExpectedGuestPeer {
			httpError(w, http.StatusForbidden, "join stream does not match scanned guest peer")
			return
		}
	}
	// Stage the guest CA to a pending sidecar (committed only after the host's
	// tx-33 lands). requireChainCN inside StageRemoteCA binds the CA CN to the
	// claimed guest chain. The SPKI==scanned-pin assertion is the anchor and is
	// enforced under the store lock inside Request (against ExpectedGuestPin).
	pin, commitCA, rollbackCA, err := m.StageRemoteCA(req.GuestChain, []byte(req.GuestCAPEM))
	if err != nil {
		httpError(w, http.StatusBadRequest, "invalid guest CA")
		return
	}
	// Defense in depth: the body pin must equal the CA's real SPKI.
	if subtle.ConstantTimeCompare(pin, guestPin) != 1 {
		rollbackCA()
		httpError(w, http.StatusBadRequest, "guest pin does not match guest CA")
		return
	}
	// Verify the presented TLS client cert actually chains to this guest CA
	// (binds the transport identity to the CA the scanned pin authenticates).
	caCert, caErr := parseCACertPEM([]byte(req.GuestCAPEM))
	if caErr != nil {
		rollbackCA()
		httpError(w, http.StatusBadRequest, "invalid guest CA")
		return
	}
	rawCerts := make([][]byte, 0, len(r.TLS.PeerCertificates))
	for _, c := range r.TLS.PeerCertificates {
		rawCerts = append(rawCerts, c.Raw)
	}
	if vErr := verifyChainAgainstCA(rawCerts, caCert, x509.ExtKeyUsageClientAuth); vErr != nil {
		rollbackCA()
		httpError(w, http.StatusForbidden, "client certificate does not chain to the guest CA")
		return
	}

	bound, bErr := m.joins.Request(req.SessionID, now, GuestRequestInput{
		GuestChain:      req.GuestChain,
		GuestName:       sanitizeName(req.GuestName),
		GuestAgentPub:   guestAgentPub,
		GuestNonce:      guestNonce,
		GuestPin:        guestPin,
		GuestEndpoint:   req.GuestEndpoint,
		GuestScope:      req.Scope.digest(),
		GuestScopeWire:  req.Scope,
		CertSPKI:        joinCertSPKI(r.Context()),
		CommitGuestCA:   commitCA,
		RollbackGuestCA: rollbackCA,
	})
	if bErr != nil {
		rollbackCA()
		m.logger.Warn().Err(bErr).Str("session", shortID(req.SessionID)).Msg("join request rejected")
		httpError(w, http.StatusForbidden, bErr.Error())
		return
	}
	m.logger.Info().Str("guest", req.GuestChain).Str("session", shortID(req.SessionID)).Msg("join request bound")
	writeJSON(w, http.StatusOK, &JoinRequestResp{
		HostChain:    m.localChainID,
		HostAgentID:  hex.EncodeToString(m.agentPub),
		HostNonce:    hex.EncodeToString(js.HostNonce),
		ConfirmStep:  bound.ConfirmStep,
		HostPin:      hex.EncodeToString(mustOwnPin(m)),
		HostEndpoint: js.HostEndpoint,
	})
}

// handleJoinStatus returns state flags to the bound guest, plus the host's
// granted scope once approved (so the guest can compute E).
func (m *Manager) handleJoinStatus(w http.ResponseWriter, r *http.Request) {
	sid := r.URL.Query().Get("session_id")
	now := time.Now()
	js, ok := m.joins.Get(sid, now)
	if !ok {
		// Distinguish expired from unknown without leaking other sessions.
		writeJSON(w, http.StatusOK, &JoinStatusResp{State: JoinExpired, Expired: true})
		return
	}
	// RT-5: once a guest cert is bound, only that cert may read status.
	if len(js.BoundCertSPKI) > 0 && subtle.ConstantTimeCompare(js.BoundCertSPKI, joinCertSPKI(r.Context())) != 1 {
		httpError(w, http.StatusForbidden, "status from an unbound client certificate")
		return
	}
	resp := &JoinStatusResp{
		State:        js.State,
		HostApproved: js.Approved,
		Aborted:      js.State == JoinAborted,
		Expired:      js.State == JoinExpired,
		Active:       js.State == JoinActive,
	}
	if js.Approved {
		resp.HostScope = &ScopeWire{
			MaxClearance:   int(js.HostGrantClearance),
			AllowedDomains: js.HostGrantDomains,
			Mode:           js.HostGrantMode,
			Direction:      js.HostGrantDirection,
		}
		resp.HostEndpoint = js.HostEndpoint
	}
	writeJSON(w, http.StatusOK, resp)
}

// handleJoinAbort propagates a guest-side Stop decision so the host does not
// sit on an unexplained waiting screen. Only the certificate pinned by the
// bound request may burn that session; unknown and pre-bind sessions are not
// remotely abortable.
func (m *Manager) handleJoinAbort(w http.ResponseWriter, r *http.Request) {
	var req JoinAbortWire
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || strings.TrimSpace(req.SessionID) == "" {
		httpError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	err := m.joins.AbortBound(req.SessionID, joinCertSPKI(r.Context()))
	if err != nil {
		switch {
		case errors.Is(err, ErrJoinSessionNotFound):
			httpError(w, http.StatusNotFound, "no such join session")
		case errors.Is(err, ErrJoinAbortUnbound):
			httpError(w, http.StatusForbidden, "abort from an unbound client certificate")
		default:
			httpError(w, http.StatusConflict, "connection confirmation is already in progress; check Federation before revoking")
		}
		return
	}
	if end := m.joinP2PHooks().End; end != nil {
		end(req.SessionID)
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "aborted"})
}

// handleJoinConfirm verifies the guest's approval-#2 signatures over the FROZEN
// E, then broadcasts the host's tx-33, commits the staged guest CA + seed, and
// marks the session ACTIVE. This is the host's half of the 2-of-2 gate.
func (m *Manager) handleJoinConfirm(w http.ResponseWriter, r *http.Request) {
	var req JoinConfirmWire
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httpError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	guestSig, err := hex.DecodeString(req.GuestSig)
	if err != nil || len(guestSig) != ed25519.SignatureSize {
		httpError(w, http.StatusBadRequest, "invalid guest signature")
		return
	}
	guestAckSig, err := hex.DecodeString(req.GuestAckSig)
	if err != nil || len(guestAckSig) != ed25519.SignatureSize {
		httpError(w, http.StatusBadRequest, "invalid guest ack signature")
		return
	}
	txHash, hostChain, err := m.hostConfirm(req.SessionID, joinCertSPKI(r.Context()), guestSig, guestAckSig, req.GroupInviteProof)
	if err != nil {
		m.logger.Warn().Err(err).Str("session", shortID(req.SessionID)).Msg("join confirm rejected")
		httpError(w, http.StatusUnprocessableEntity, err.Error())
		return
	}
	resp := &JoinConfirmResp{Status: "active", HostChain: hostChain, TxHash: txHash}
	writeJSON(w, http.StatusOK, resp)
}

// hostConfirm is the server-side confirm driver: verify frozen E, broadcast the
// host tx-33, commit CA + seed, activate.
func (m *Manager) hostConfirm(sessionID string, certSPKI, guestSig, guestAckSig []byte, groupInviteProof string) (string, string, error) {
	// CheckConfirm verifies the guest's approval-#2 signatures over the frozen E
	// under the store lock; on success it hands us exclusive ownership of the
	// staged-CA closures and the session is in CONFIRMING.
	ctx, err := m.joins.CheckConfirm(sessionID, certSPKI, guestSig, guestAckSig, time.Now())
	if err != nil {
		return "", "", err
	}
	if ctx.AlreadyActive {
		return ctx.ActivationTxHash, m.localChainID, nil
	}
	// CheckConfirm hands the driver its own copy of the ceremony seed. The live
	// session is scrubbed by MarkActive/FailConfirm, so scrub this independent
	// copy on every success and failure path as well.
	defer zeroize(ctx.Seed)
	// One lease owns this agreement generation from local preparation through
	// tx-33 and every activation artifact (or the matching tx-34 rollback).
	// PrepareSyncControl is still pending/non-authoritative here; activation and
	// RBAC persistence take policy W internally. Only the tx helper below takes
	// the nested gate explicitly around the consensus generation change.
	agreementUnlock := m.LockAgreementMutation()
	defer agreementUnlock()
	generation := m.BeginSyncPolicyGenerationMutation(ctx.GuestChain)
	defer generation.Restore()
	// Every return before MarkActive must terminate CONFIRMING. FailConfirm is
	// state-conditional, so it becomes a no-op after successful activation and
	// safely covers preparation, route persistence, and tx-33 failures without
	// duplicating a fragile rollback call at every branch.
	defer m.joins.FailConfirm(sessionID)
	// RFC #443 fleet JOIN gate, re-checked under the agreement lease right
	// before the host's tx-33: a policy rotation since request/approval that
	// removed the guest refuses activation here.
	if gateErr := m.checkJoinPeer(JoinGateSideHost, JoinGateStageConfrm, sessionID, ctx.GuestAgentID, ctx.GuestChain); gateErr != nil {
		ctx.RollbackGuestCA()
		return "", "", gateErr
	}
	epoch := syncPolicyEpoch(ctx.ApprovedE)
	if ss := m.syncStore(); ss != nil {
		if prepareErr := ss.PrepareSyncControl(context.Background(), store.SyncControl{
			RemoteChainID: ctx.GuestChain, Role: "host", ControllerChainID: m.localChainID,
			ControllerAgentID: hex.EncodeToString(m.agentPub), PeerAgentID: hex.EncodeToString(ctx.GuestAgentID), PolicyEpoch: epoch,
			RemoteCAPin: hex.EncodeToString(ctx.GuestPin),
		}); prepareErr != nil {
			ctx.RollbackGuestCA()
			return "", "", fmt.Errorf("prepare host sync policy: %w", prepareErr)
		}
	}
	hooks := m.joinP2PHooks()
	routePrepared := false
	if len(ctx.GuestP2PAddrs) > 0 {
		if hooks.Persist == nil && hooks.PersistSnapshot == nil {
			ctx.RollbackGuestCA()
			if ss := m.syncStore(); ss != nil {
				_ = ss.DeleteSyncControl(context.Background(), ctx.GuestChain)
			}
			return "", "", fmt.Errorf("internet peer route persistence is unavailable")
		}
		if persistErr := m.persistBootstrapRoute(ctx.GuestChain, ctx.GuestPeerID, epoch, ctx.GuestP2PAddrs); persistErr != nil {
			ctx.RollbackGuestCA()
			if ss := m.syncStore(); ss != nil {
				_ = ss.DeleteSyncControl(context.Background(), ctx.GuestChain)
			}
			return "", "", fmt.Errorf("persist guest internet route: %w", persistErr)
		}
		routePrepared = true
	}
	// Broadcast the host's own tx-33 CrossFedSet(remote=guest). App-v23
	// preserves the frozen local Root/Admin actor and adds current-Root
	// elevation for Admin; older chains retain the historical operator signer.
	// crossFedAuthorized re-checks authority on-chain.
	txHash, err := m.broadcastCrossFedSetAgreementLockedAs(
		ctx.HostGrant.ControlActorID,
		&tx.CrossFedTerms{
			RemoteChainID:  ctx.GuestChain,
			Endpoint:       ctx.GuestEndpoint,
			PeerPubKey:     ctx.GuestPin,
			MaxClearance:   tx.ClearanceLevel(ctx.HostGrant.Clearance),
			AllowedDomains: ctx.HostGrant.Domains,
			ExpiresAt:      ctx.HostGrant.Expiry,
			Status:         "active",
		},
	)
	if err != nil {
		if routePrepared && hooks.Remove != nil {
			_ = hooks.Remove(ctx.GuestChain)
		}
		ctx.RollbackGuestCA() // broadcast rejected: discard the staged CA (no leak)
		if ss := m.syncStore(); ss != nil {
			_ = ss.DeleteSyncControl(context.Background(), ctx.GuestChain)
		}
		return "", "", fmt.Errorf("host agreement broadcast failed: %w", err)
	}
	// On-chain authz succeeded: commit the staged guest CA, then the seed. The
	// seed is the ceremony's OWN seed (frozen in ctx), never re-resolved by chain
	// id - so a second/retried session for the same guest can never persist a
	// different seed than the one E was signed over.
	// A persist failure here leaves the tx-33 ON-CHAIN-ACTIVE while the host has
	// no usable guest CA / seed - an unauthenticatable, half-active agreement.
	// Undo it (revoke on-chain, discard the staged CA, burn the session) instead
	// of marking it active, so local and on-chain state stay consistent.
	// MarkActive is reached ONLY when both commits succeed, which is also what
	// makes its seed-scrub safe.
	if cErr := ctx.CommitGuestCA(); cErr != nil {
		m.logger.Error().Err(cErr).Str("guest", ctx.GuestChain).Msg("guest CA commit failed post-broadcast; revoking agreement")
		return m.undoPartialHostConfirmLocked(sessionID, ctx, "guest CA commit failed", cErr)
	}
	if sErr := m.commitPairSeed(ctx.GuestChain, ctx.GuestPin, ctx.Seed); sErr != nil {
		m.logger.Error().Err(sErr).Str("guest", ctx.GuestChain).Msg("host seed commit failed post-broadcast; revoking agreement")
		return m.undoPartialHostConfirmLocked(sessionID, ctx, "host seed commit failed", sErr)
	}
	if ss := m.syncStore(); ss != nil {
		if aErr := ss.ActivatePrivateSyncControl(context.Background(), ctx.GuestChain, epoch); aErr != nil {
			return m.undoPartialHostConfirmLocked(sessionID, ctx, "sync control activation failed", aErr)
		}
	}
	if err := m.initializePeerRBACPolicy(context.Background(), ctx.GuestChain); err != nil {
		return m.undoPartialHostConfirmLocked(sessionID, ctx, "peer RBAC initialization failed", err)
	}
	if activeErr := m.joins.MarkActive(sessionID, txHash); activeErr != nil {
		return m.undoPartialHostConfirmLocked(sessionID, ctx, "join session activation failed", activeErr)
	}
	generation.Activate()
	if hooks.End != nil {
		hooks.End(sessionID)
	}
	// A federation agreement only establishes trust. Sharing groups are explicit
	// workspaces created later by an operator and may contain any number of
	// already-trusted SAGEs; joining never silently creates a two-member group.
	m.rememberPeerName(ctx.GuestChain, ctx.GuestName)
	m.NudgeJournalReconcile()
	m.logger.Info().Str("guest", ctx.GuestChain).Str("tx", txHash).Msg("federation join activated (host side)")
	return txHash, m.localChainID, nil
}

// rememberPeerName stores a peer's friendly label for local display (connections
// list). Best-effort: a nil/Postgres store or a write error never affects the
// ceremony — the label is cosmetic.
func (m *Manager) rememberPeerName(remoteChainID, name string) {
	if name == "" {
		return
	}
	ss := m.syncStore()
	if ss == nil {
		return
	}
	if err := ss.SetPeerName(context.Background(), remoteChainID, name); err != nil {
		m.logger.Debug().Err(err).Str("peer", remoteChainID).Msg("could not store peer display name (cosmetic)")
	}
}

// undoPartialHostConfirmLocked rolls back a host confirm that broadcast tx-33
// but then failed to persist the guest CA or seed. The caller owns
// agreementMutationMu, so the tx-34 + purge use the non-reentrant locked helper
// and remain in the same generation critical section.
func (m *Manager) undoPartialHostConfirmLocked(sessionID string, ctx *ConfirmContext, what string, cause error) (string, string, error) {
	if _, rErr := m.revokeAgreementLockedAs(
		ctx.HostGrant.ControlActorID, ctx.GuestChain,
	); rErr != nil {
		m.logger.Error().Err(rErr).Str("guest", ctx.GuestChain).Msg("revoke after partial host confirm failed - manual cleanup may be needed")
	}
	ctx.RollbackGuestCA()
	m.joins.FailConfirm(sessionID)
	return "", "", fmt.Errorf("%s after broadcast; agreement revoked: %w", what, cause)
}

// ---------------------------------------------------------------------------
// Host-side ceremony drivers (called by the local operator REST endpoints)
// ---------------------------------------------------------------------------

// HostCreateResult is returned to the host wizard (H1).
type HostCreateResult struct {
	SessionID  string `json:"session_id"`
	OTPAuthURI string `json:"otpauth_uri"`
	HostPinHex string `json:"host_pin"`
	Endpoint   string `json:"endpoint"`
	ExpiresAt  int64  `json:"expires_at"`
	Transport  string `json:"transport,omitempty"`
}

// HostCreate opens a join session, generates the shared seed, and returns the
// enrollment QR string (rendered client-side).
func (m *Manager) HostCreate(hostEndpoint string) (*HostCreateResult, error) {
	return m.hostCreateWithBundle(hostEndpoint, nil)
}

// HostCreateAuto is the single product intent. When a direct or relay-backed
// P2P bundle is ready it creates one code carrying every available candidate.
// A relay improves roaming across NATs; a direct-only bundle remains usable
// for a same-LAN connection.
func (m *Manager) HostCreateAuto(hostEndpoint string) (*HostCreateResult, error) {
	hooks := m.joinP2PHooks()
	if hooks.LocalBundle != nil {
		if bundle, err := hooks.LocalBundle(); err == nil {
			bundle.Addrs = append([]string(nil), bundle.Addrs...)
			bundle = m.prepareLocalRouteBundle(bundle)
			if validateP2PBundle(bundle) == nil {
				return m.hostCreateWithBundle(hostEndpoint, &bundle)
			}
		}
	}
	if hostEndpoint == "" {
		return nil, fmt.Errorf("no direct or secure relay route is ready yet")
	}
	return m.HostCreate(hostEndpoint)
}

// HostCreateMode requires a ready direct or relay bundle for explicit internet
// setup. Normal LAN setup keeps its legacy QR byte shape; two v11.6 peers
// exchange roaming routes over authenticated mTLS only after the agreement is
// active.
func (m *Manager) HostCreateMode(hostEndpoint string, requireP2P bool) (*HostCreateResult, error) {
	if !requireP2P {
		return m.hostCreateWithBundle(hostEndpoint, nil)
	}
	hooks := m.joinP2PHooks()
	if hooks.LocalBundle == nil {
		return nil, fmt.Errorf("internet connection is not ready: enable P2P and wait for a direct or relay route")
	}
	bundle, err := hooks.LocalBundle()
	if err != nil {
		return nil, fmt.Errorf("internet connection is not ready: enable P2P and wait for a direct or relay route")
	}
	bundle.Addrs = append([]string(nil), bundle.Addrs...)
	bundle = m.prepareLocalRouteBundle(bundle)
	if err := validateP2PBundle(bundle); err != nil {
		return nil, fmt.Errorf("internet connection is not ready: enable P2P and wait for a direct or relay route")
	}
	return m.hostCreateWithBundle(hostEndpoint, &bundle)
}

// hostCreateWithBundle emits exactly the prepared bundle the caller validated.
// Re-reading live transport addresses here can produce a different QR payload
// from the one that passed validation a moment earlier.
func (m *Manager) hostCreateWithBundle(hostEndpoint string, p2pBundle *JoinP2PBundle) (*HostCreateResult, error) {
	if !m.transportIsEnabled() {
		return nil, fmt.Errorf("federation transport is disabled")
	}
	if p2pBundle != nil && hostEndpoint == "" {
		hostEndpoint = joinP2POnlyEndpoint
	}
	if err := validateJoinEndpoint(hostEndpoint); err != nil {
		return nil, fmt.Errorf("invalid host endpoint: %w", err)
	}
	ownPin, err := m.ownPin()
	if err != nil {
		return nil, fmt.Errorf("own pin unavailable: %w", err)
	}
	seed, err := totp.NewSecret()
	if err != nil {
		return nil, err
	}
	now := time.Now()
	js, err := m.joins.Create(m.localChainID, ownPin, hostEndpoint, seed, now)
	if err != nil {
		return nil, err
	}
	uri := totp.ProvisioningURI(seed, m.localChainID, "SAGE", ownPin, hostEndpoint, sidForQR(js.ID), "host")
	transport := ""
	hooks := m.joinP2PHooks()
	if p2pBundle != nil {
		if setErr := m.joins.SetHostP2P(js.ID, p2pBundle.PeerID, p2pBundle.Addrs); setErr != nil {
			return nil, setErr
		}
		uri = totp.ProvisioningURIWithP2P(seed, m.localChainID, "SAGE", ownPin, hostEndpoint,
			sidForQR(js.ID), "host", p2pBundle.Protocol, p2pBundle.PeerID, p2pBundle.Addrs)
		transport = "p2p"
		if hooks.Begin != nil {
			hooks.Begin(js.ID, js.ExpiresAt)
		}
	}
	return &HostCreateResult{
		SessionID:  js.ID,
		OTPAuthURI: uri,
		HostPinHex: hex.EncodeToString(ownPin),
		Endpoint:   hostEndpoint,
		ExpiresAt:  js.ExpiresAt.Unix(),
		Transport:  transport,
	}, nil
}

// HostScanReturn records the guest pin + endpoint the host scanned off the
// guest's return QR (§2.2.5) - the anchor the first /join/request is asserted
// against. The scanned session id must match this session.
func (m *Manager) HostScanReturn(sessionID, returnURI string) error {
	enr, err := totp.ParseEnrollment(returnURI, true) // pin-only reciprocal card allowed
	if err != nil {
		return err
	}
	if enr.Role != "guest" {
		return fmt.Errorf("scanned code is not a guest return card")
	}
	if sidForQR(sessionID) != strings.ToUpper(joinB32.EncodeToString(enr.SessionB)) {
		return fmt.Errorf("scanned code belongs to a different session")
	}
	now := time.Now()
	if enr.Transport == "p2p" {
		hooks := m.joinP2PHooks()
		if hooks.BindPeer == nil {
			return fmt.Errorf("internet join transport is unavailable")
		}
		js, ok := m.joins.Get(sessionID, now)
		if !ok {
			return fmt.Errorf("join session not found or expired")
		}
		if err := hooks.BindPeer(sessionID, enr.P2PAddrs, js.ExpiresAt); err != nil {
			return fmt.Errorf("bind guest p2p identity: %w", err)
		}
	}
	return m.joins.SetExpectedGuestWithP2P(sessionID, enr.Pin, enr.Endpoint, enr.PeerID, enr.P2PAddrs, now)
}

// HostSessionView is the host wizard's poll payload.
type HostSessionView struct {
	SessionID    string     `json:"session_id"`
	State        string     `json:"state"`
	GuestChain   string     `json:"guest_chain,omitempty"`
	GuestName    string     `json:"guest_name,omitempty"` // friendly label the guest chose (cosmetic)
	GuestScope   *ScopeWire `json:"guest_scope,omitempty"`
	CodeG        string     `json:"code_g,omitempty"` // host compares this to what the guest reads (approval #1)
	CodeH        string     `json:"code_h,omitempty"` // host reads this back (after approval)
	Approved     bool       `json:"approved"`
	Active       bool       `json:"active"`
	ExpectsGuest bool       `json:"expects_guest"`
}

// HostSessionStatus returns the host wizard view, computing CODE_G once a guest
// has requested. CODE_H is exposed only after approval (H6 reveal).
func (m *Manager) HostSessionStatus(sessionID string) (*HostSessionView, error) {
	now := time.Now()
	js, ok := m.joins.Get(sessionID, now)
	if !ok {
		return &HostSessionView{SessionID: sessionID, State: JoinExpired}, nil
	}
	view := &HostSessionView{
		SessionID:    sessionID,
		State:        js.State,
		GuestChain:   js.GuestChain,
		GuestName:    js.GuestName,
		Approved:     js.Approved,
		Active:       js.State == JoinActive,
		ExpectsGuest: len(js.ExpectedGuestPin) == 32,
	}
	if js.GuestChain != "" {
		codeG, codeH := js.confirmCodes()
		view.CodeG = codeG
		scope := js.GuestScopeWire
		scope.AllowedDomains = append([]string(nil), js.GuestScopeWire.AllowedDomains...)
		view.GuestScope = &scope
		if js.Approved {
			view.CodeH = codeH
		}
	}
	return view, nil
}

// HostApprove is approval #1: the host operator types the code they heard; on a
// match it freezes the peer identity and ceremony transcript (RT-6), then moves
// to HOST_APPROVED. JOIN carries the fixed trust-only compatibility scope;
// mutable per-domain Read/Write/Copy permissions are configured after pairing.
func (m *Manager) HostApprove(sessionID, typedCode string, grant ScopeWire) error {
	return m.HostApproveAs("", sessionID, typedCode, grant)
}

func (m *Manager) HostApproveAs(
	controlActorID, sessionID, typedCode string,
	grant ScopeWire,
) error {
	now := time.Now()
	js, ok := m.joins.Get(sessionID, now)
	if !ok {
		return fmt.Errorf("join session not found or expired")
	}
	if js.GuestChain == "" {
		return fmt.Errorf("no guest request to approve yet")
	}
	if err := validateTrustOnlyJoinScope(grant); err != nil {
		return err
	}
	_, _, effectiveActorID, _, _, err :=
		m.localConsensusControlSigner(controlActorID)
	if err != nil {
		return fmt.Errorf("resolve host JOIN authority: %w", err)
	}
	// Re-check the fleet JOIN gate at approval: the org policy may have
	// changed since the guest's request was accepted.
	if gateErr := m.checkJoinPeer(JoinGateSideHost, JoinGateStageApprov, sessionID, js.GuestAgentPub, js.GuestChain); gateErr != nil {
		return gateErr
	}
	// The code compare AND the E freeze happen atomically inside ApproveWithCode
	// (one locked critical section over the session), so a concurrent re-request
	// can never shift the fields between "compared" and "frozen".
	locked, err := m.joins.ApproveWithCode(sessionID, typedCode, HostGrant{
		Clearance:      clampClearance(grant.MaxClearance),
		Domains:        grant.AllowedDomains,
		Expiry:         0,
		Mode:           grant.Mode,
		Direction:      grant.Direction,
		Scope:          grant.digest(),
		ControlActorID: effectiveActorID,
	})
	if locked {
		return fmt.Errorf("code does not match - session locked")
	}
	return err
}

// HostAbort burns a pre-confirm session (H4 "No" / operator ignore). Once a
// verified confirm owns the session, callers receive a conflict instead of a
// misleading successful Stop while activation continues.
func (m *Manager) HostAbort(sessionID string) error {
	if err := m.joins.Abort(sessionID); err != nil {
		return err
	}
	if end := m.joinP2PHooks().End; end != nil {
		end(sessionID)
	}
	return nil
}

// ---------------------------------------------------------------------------
// Guest-side ceremony drivers + draft store
// ---------------------------------------------------------------------------

type guestDraft struct {
	sessionID     string
	hostChain     string
	hostName      string // host's friendly label (cosmetic, from the CA fetch)
	hostEndpoint  string
	guestEndpoint string
	hostPin       []byte
	hostCAPEM     []byte
	hostAgentPub  []byte
	seed          []byte
	guestNonce    []byte
	hostNonce     []byte
	confirmStep   int64
	scope         ScopeWire
	expiresAt     time.Time
	hostPeerID    string
	hostP2PAddrs  []string
	guestPeerID   string
	guestP2PAddrs []string
	state         guestDraftState
	generation    uint64
	txHash        string
}

type guestDraftState string

const (
	guestDraftScanned     guestDraftState = "scanned"
	guestDraftRequesting  guestDraftState = "requesting"
	guestDraftRequested   guestDraftState = "requested"
	guestDraftConfirming  guestDraftState = "confirming"
	guestDraftLocalActive guestDraftState = "local_active"
	guestDraftActive      guestDraftState = "active"
)

func (m *Manager) putGuestDraft(d *guestDraft) error {
	m.guestMu.Lock()
	defer m.guestMu.Unlock()
	// prune expired
	now := time.Now()
	for k, v := range m.guestDrafts {
		if now.After(v.expiresAt) {
			zeroize(v.seed)
			delete(m.guestDrafts, k)
		}
	}
	if current, ok := m.guestDrafts[d.sessionID]; ok {
		if current.state != guestDraftScanned {
			return fmt.Errorf("a connection ceremony for this code is already in progress")
		}
		zeroize(current.seed)
	}
	m.guestGeneration++
	d.generation = m.guestGeneration
	m.guestDrafts[d.sessionID] = cloneGuestDraft(d)
	return nil
}

func (m *Manager) getGuestDraft(sessionID string) (*guestDraft, bool) {
	m.guestMu.Lock()
	defer m.guestMu.Unlock()
	d, ok := m.guestDrafts[sessionID]
	if !ok {
		return nil, false
	}
	if time.Now().After(d.expiresAt) {
		// Expired: zeroize the secret seed and drop it now (do not wait for the
		// next put/prune), so a stalled ceremony never leaves a seed in RAM.
		zeroize(d.seed)
		delete(m.guestDrafts, sessionID)
		return nil, false
	}
	return cloneGuestDraft(d), true
}

// claimGuestDraft serializes guest-side ceremony mutations across double
// clicks and concurrent API clients. The host already has exclusive BOUND /
// CONFIRMING transitions; this is the equivalent ownership claim locally.
func (m *Manager) claimGuestDraft(sessionID string, allowed []guestDraftState, next guestDraftState) (*guestDraft, guestDraftState, bool) {
	m.guestMu.Lock()
	defer m.guestMu.Unlock()
	d, ok := m.guestDrafts[sessionID]
	if !ok || time.Now().After(d.expiresAt) {
		if ok {
			zeroize(d.seed)
			delete(m.guestDrafts, sessionID)
		}
		return nil, "", false
	}
	for _, state := range allowed {
		if d.state == state {
			previous := d.state
			d.state = next
			return cloneGuestDraft(d), previous, true
		}
	}
	return nil, d.state, false
}

func (m *Manager) transitionGuestDraft(sessionID string, generation uint64, from, to guestDraftState) bool {
	m.guestMu.Lock()
	defer m.guestMu.Unlock()
	d, ok := m.guestDrafts[sessionID]
	if !ok || d.generation != generation || d.state != from {
		return false
	}
	d.state = to
	return true
}

func (m *Manager) finishGuestRequest(d *guestDraft) bool {
	m.guestMu.Lock()
	defer m.guestMu.Unlock()
	current, ok := m.guestDrafts[d.sessionID]
	if !ok || current.generation != d.generation || current.state != guestDraftRequesting {
		return false
	}
	d.state = guestDraftRequested
	m.guestDrafts[d.sessionID] = cloneGuestDraft(d)
	return true
}

// finishGuestConfirm retains only a short-lived, zeroized completion receipt.
// It makes the dashboard boundary idempotent for a same-tick double submit or a
// lost HTTP response without retaining the ceremony seed after activation.
func (m *Manager) finishGuestConfirm(sessionID string, generation uint64) bool {
	m.guestMu.Lock()
	defer m.guestMu.Unlock()
	d, ok := m.guestDrafts[sessionID]
	if !ok || d.generation != generation || d.state != guestDraftConfirming || d.txHash == "" {
		return false
	}
	zeroize(d.seed)
	d.seed = nil
	d.hostCAPEM = nil
	d.hostPin = nil
	d.hostAgentPub = nil
	d.guestNonce = nil
	d.hostNonce = nil
	d.scope = ScopeWire{}
	d.state = guestDraftActive
	return true
}

func cloneGuestDraft(d *guestDraft) *guestDraft {
	if d == nil {
		return nil
	}
	cp := *d
	cp.hostPin = append([]byte(nil), d.hostPin...)
	cp.hostCAPEM = append([]byte(nil), d.hostCAPEM...)
	cp.hostAgentPub = append([]byte(nil), d.hostAgentPub...)
	cp.seed = append([]byte(nil), d.seed...)
	cp.guestNonce = append([]byte(nil), d.guestNonce...)
	cp.hostNonce = append([]byte(nil), d.hostNonce...)
	cp.hostP2PAddrs = append([]string(nil), d.hostP2PAddrs...)
	cp.guestP2PAddrs = append([]string(nil), d.guestP2PAddrs...)
	cp.scope.AllowedDomains = append([]string(nil), d.scope.AllowedDomains...)
	return &cp
}

// pruneGuestDrafts zeroizes + drops every expired guest draft (periodic reaper).
func (m *Manager) pruneGuestDrafts(now time.Time) {
	m.guestMu.Lock()
	defer m.guestMu.Unlock()
	for k, v := range m.guestDrafts {
		if now.After(v.expiresAt) {
			zeroize(v.seed)
			delete(m.guestDrafts, k)
		}
	}
}

// StartMaintenance runs a periodic reaper until ctx is cancelled: it reaps
// expired/terminal host sessions (rolling back staged CAs, zeroizing seeds),
// drains the rate-limiter map, and prunes expired guest drafts. Wire it once
// from the node when the federation listener starts; tests may skip it.
func (m *Manager) StartMaintenance(ctx context.Context) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		// RFC #443 B2a: settle introduced-link rows left in flight by a
		// restart, then keep reconciling on every tick. B2c: then apply
		// pauses, rekey_required and card rotation.
		m.reconcileIntroducedLinksLogged(ctx)
		m.applyIntroducedLinkPolicyLogged(ctx)
		m.resumeIntroGuests(ctx)
		t := time.NewTicker(time.Minute)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case now := <-t.C:
				m.joins.Maintain(now)
				m.pruneGuestDrafts(now)
				m.reconcileIntroducedLinksLogged(ctx)
				m.applyIntroducedLinkPolicyLogged(ctx)
				m.resumeIntroGuests(ctx)
			}
		}
	}()
	return done
}

func (m *Manager) dropGuestDraft(sessionID string, generation uint64) {
	m.guestMu.Lock()
	defer m.guestMu.Unlock()
	if d, ok := m.guestDrafts[sessionID]; ok && d.generation == generation {
		zeroize(d.seed)
		delete(m.guestDrafts, sessionID)
	}
}

// dropGuestDraftsForChain invalidates every pending or retained completion for
// a permanently retired peer. A retry must never reuse old ceremony signatures
// or a seed after local revoke/re-pair changed the trust generation.
func (m *Manager) dropGuestDraftsForChain(remoteChainID string) {
	m.guestMu.Lock()
	defer m.guestMu.Unlock()
	for sessionID, d := range m.guestDrafts {
		if d != nil && d.hostChain == remoteChainID {
			zeroize(d.seed)
			delete(m.guestDrafts, sessionID)
		}
	}
}

// GuestScanResult is returned to the guest wizard after a successful scan.
type GuestScanResult struct {
	SessionID    string `json:"session_id"`
	HostChain    string `json:"host_chain"`
	HostName     string `json:"host_name,omitempty"` // host's friendly label (cosmetic)
	HostEndpoint string `json:"host_endpoint"`
	HostPinHex   string `json:"host_pin"`
	ReturnURI    string `json:"return_uri"` // the guest's pin-only return QR (host scans it)
}

// GuestScan parses a scanned host enrollment QR (fail-closed), fetches the host
// CA over the join listener, asserts its SPKI equals the scanned pin (refuse on
// mismatch), and caches a draft. It returns the guest's own return QR string.
func (m *Manager) GuestScan(ctx context.Context, uri, guestEndpoint string) (*GuestScanResult, error) {
	if !m.transportIsEnabled() {
		return nil, fmt.Errorf("federation transport is disabled")
	}
	enr, err := totp.ParseEnrollment(uri, false) // seed REQUIRED for a host enrollment
	if err != nil {
		return nil, err
	}
	defer zeroize(enr.Seed)
	if enr.Transport == "p2p" && guestEndpoint == "" {
		guestEndpoint = joinP2POnlyEndpoint
	}
	if validationErr := validateJoinEndpoint(guestEndpoint); validationErr != nil {
		return nil, fmt.Errorf("invalid guest endpoint: %w", validationErr)
	}
	if enr.Role != "host" {
		return nil, fmt.Errorf("this is not a host connection code")
	}
	if valErr := ValidateChainID(enr.ChainID); valErr != nil {
		return nil, fmt.Errorf("invalid host chain id in code")
	}
	if enr.ChainID == m.localChainID {
		return nil, fmt.Errorf("refusing self-federation")
	}
	sessionID := strings.ToUpper(joinB32.EncodeToString(enr.SessionB))
	// Fetch the host CA over the join listener (payload is pin-authenticated).
	// hostName is the host's cosmetic label from the same response.
	caPEM, hostName, err := m.fetchHostCA(ctx, enr.Endpoint, sessionID, enr.P2PAddrs)
	if err != nil {
		return nil, fmt.Errorf("could not fetch host CA: %w", err)
	}
	caCert, err := parseCACertPEM(caPEM)
	if err != nil {
		return nil, fmt.Errorf("host CA: %w", err)
	}
	if subtle.ConstantTimeCompare(SPKIFingerprint(caCert), enr.Pin) != 1 {
		return nil, fmt.Errorf("host CA does not match the scanned code (possible tampering) - stop")
	}
	if cnErr := requireChainCN(caCert, enr.ChainID); cnErr != nil {
		return nil, cnErr
	}
	ownPin, err := m.ownPin()
	if err != nil {
		return nil, err
	}
	draft := &guestDraft{
		sessionID:     sessionID,
		hostChain:     enr.ChainID,
		hostName:      hostName,
		hostEndpoint:  enr.Endpoint,
		guestEndpoint: guestEndpoint,
		hostPin:       append([]byte(nil), enr.Pin...),
		hostCAPEM:     caPEM,
		seed:          append([]byte(nil), enr.Seed...),
		expiresAt:     time.Now().Add(guestDraftTTL),
		hostPeerID:    enr.PeerID,
		hostP2PAddrs:  append([]string(nil), enr.P2PAddrs...),
		state:         guestDraftScanned,
	}
	returnURI := totp.ProvisioningURI(nil, m.localChainID, "SAGE", ownPin, guestEndpoint, sidForQR(sessionID), "guest")
	if enr.Transport == "p2p" {
		hooks := m.joinP2PHooks()
		if hooks.LocalBundle == nil || hooks.DialTarget == nil {
			return nil, fmt.Errorf("internet join transport is unavailable")
		}
		bundle, bundleErr := hooks.LocalBundle()
		if bundleErr != nil || bundle.PeerID == "" || len(bundle.Addrs) == 0 {
			return nil, fmt.Errorf("internet join route is not ready: %w", bundleErr)
		}
		draft.guestPeerID = bundle.PeerID
		draft.guestP2PAddrs = append([]string(nil), bundle.Addrs...)
		returnURI = totp.ProvisioningURIWithP2P(nil, m.localChainID, "SAGE", ownPin, guestEndpoint,
			sidForQR(sessionID), "guest", bundle.Protocol, bundle.PeerID, bundle.Addrs)
	}
	if err := m.putGuestDraft(draft); err != nil {
		return nil, err
	}
	return &GuestScanResult{
		SessionID:    sessionID,
		HostChain:    enr.ChainID,
		HostName:     hostName,
		HostEndpoint: enr.Endpoint,
		HostPinHex:   hex.EncodeToString(enr.Pin),
		ReturnURI:    returnURI,
	}, nil
}

// GuestRequestResult carries the codes back to the guest wizard.
type GuestRequestResult struct {
	CodeG       string `json:"code_g"` // guest reads this aloud (approval-#1 material)
	CodeH       string `json:"code_h"` // guest compares this to what the host reads back
	ConfirmStep int64  `json:"confirm_step"`
}

// GuestRequest fires POST /fed/v1/join/request against the host, records the
// exchanged nonces, and computes CODE_G/CODE_H. scope is the guest's scope_G.
func (m *Manager) GuestRequest(ctx context.Context, sessionID, guestEndpoint string, scope ScopeWire) (*GuestRequestResult, error) {
	if err := validateTrustOnlyJoinScope(scope); err != nil {
		return nil, err
	}
	d, _, ok := m.claimGuestDraft(sessionID, []guestDraftState{guestDraftScanned}, guestDraftRequesting)
	if !ok {
		return nil, fmt.Errorf("connection request is already in progress or completed")
	}
	finished := false
	defer func() {
		if !finished {
			m.transitionGuestDraft(sessionID, d.generation, guestDraftRequesting, guestDraftScanned)
		}
	}()
	if len(d.hostP2PAddrs) > 0 && guestEndpoint == "" {
		guestEndpoint = d.guestEndpoint
	}
	if err := validateJoinEndpoint(guestEndpoint); err != nil {
		return nil, fmt.Errorf("invalid guest endpoint: %w", err)
	}
	if guestEndpoint != d.guestEndpoint {
		return nil, fmt.Errorf("guest endpoint changed after the return code was generated; re-scan to use a new endpoint")
	}
	ownPin, err := m.ownPin()
	if err != nil {
		return nil, err
	}
	ownCAPEM, err := m.ownCAPEM()
	if err != nil {
		return nil, err
	}
	guestNonce := make([]byte, 16)
	if _, readErr := randRead(guestNonce); readErr != nil {
		return nil, readErr
	}
	body := &JoinRequestWire{
		SessionID:            sessionID,
		GuestChain:           m.localChainID,
		GuestName:            sanitizeName(m.NetworkName()),
		GuestAgentID:         hex.EncodeToString(m.agentPub),
		GuestNonce:           hex.EncodeToString(guestNonce),
		GuestPin:             hex.EncodeToString(ownPin),
		GuestCAPEM:           string(ownCAPEM),
		GuestEndpoint:        d.guestEndpoint,
		ExpectedHostEndpoint: d.hostEndpoint,
		Scope:                scope,
	}
	var resp JoinRequestResp
	if callErr := m.guestCall(ctx, d, http.MethodPost, "/fed/v1/join/request", body, &resp); callErr != nil {
		return nil, callErr
	}
	rejectBoundResponse := func(reason error) (*GuestRequestResult, error) {
		// The host may already have bound and staged this guest. Tell it to burn
		// that unfinished session and drop our seed rather than resetting locally
		// to SCANNED and leaving a misleading, unrecoverable half-ceremony.
		var abortResp map[string]string
		_ = m.guestCall(ctx, d, http.MethodPost, "/fed/v1/join/abort", &JoinAbortWire{SessionID: sessionID}, &abortResp)
		m.dropGuestDraft(sessionID, d.generation)
		return nil, reason
	}
	if resp.HostChain != d.hostChain {
		return rejectBoundResponse(fmt.Errorf("host identity changed since the scan - stop"))
	}
	if resp.HostEndpoint != d.hostEndpoint {
		return rejectBoundResponse(fmt.Errorf("host endpoint changed since the scan; generate and scan a new connection code"))
	}
	hostNonce, err := hex.DecodeString(resp.HostNonce)
	if err != nil || len(hostNonce) != 16 {
		return rejectBoundResponse(fmt.Errorf("host returned an invalid nonce"))
	}
	// The host echoes its pin; it MUST equal the scanned one (anchor).
	if echoed, dErr := hex.DecodeString(resp.HostPin); dErr != nil || subtle.ConstantTimeCompare(echoed, d.hostPin) != 1 {
		return rejectBoundResponse(fmt.Errorf("host pin changed since the scan - stop"))
	}
	hostAgentPub, err := hex.DecodeString(resp.HostAgentID)
	if err != nil || len(hostAgentPub) != ed25519.PublicKeySize {
		return rejectBoundResponse(fmt.Errorf("host returned an invalid agent id"))
	}
	// RFC #443 fleet JOIN gate: the host's agent key is first known here.
	if gateErr := m.checkJoinPeer(JoinGateSideGuest, JoinGateStageReq, sessionID, hostAgentPub, d.hostChain); gateErr != nil {
		return rejectBoundResponse(gateErr)
	}
	d.guestNonce = guestNonce
	d.hostNonce = hostNonce
	d.confirmStep = resp.ConfirmStep
	d.hostAgentPub = hostAgentPub
	d.scope = scope
	if !m.finishGuestRequest(d) {
		return nil, fmt.Errorf("connection request state changed; re-scan")
	}
	finished = true

	codeG, codeH := m.guestConfirmCodes(d, ownPin)
	return &GuestRequestResult{CodeG: codeG, CodeH: codeH, ConfirmStep: resp.ConfirmStep}, nil
}

// GuestPollStatus dials the host's /fed/v1/join/status over the ceremony mTLS
// config so the guest wizard learns when the host has approved (and receives the
// host's granted scope, needed to compute E at confirm).
func (m *Manager) GuestPollStatus(ctx context.Context, sessionID string) (*JoinStatusResp, error) {
	d, ok := m.getGuestDraft(sessionID)
	if !ok {
		return nil, fmt.Errorf("no scanned connection for this session (re-scan)")
	}
	var resp JoinStatusResp
	path := "/fed/v1/join/status?session_id=" + url.QueryEscape(sessionID)
	if err := m.guestCall(ctx, d, http.MethodGet, path, nil, &resp); err != nil {
		return nil, err
	}
	if resp.HostScope != nil {
		if err := validateTrustOnlyJoinScope(*resp.HostScope); err != nil {
			return nil, fmt.Errorf("host offered a legacy data scope during trust pairing: %w", err)
		}
	}
	return &resp, nil
}

// GuestAbort tells the host why this side stopped, then zeroizes the local
// draft regardless of transport success. It is intentionally limited to the
// requested state: once activation starts, GuestConfirm owns recovery and a
// normal connection must use the explicit revoke path.
func (m *Manager) GuestAbort(ctx context.Context, sessionID string) error {
	m.guestConfirmMu.Lock()
	defer m.guestConfirmMu.Unlock()
	d, ok := m.getGuestDraft(sessionID)
	if !ok {
		return fmt.Errorf("no scanned connection for this session (re-scan)")
	}
	if d.state != guestDraftScanned && d.state != guestDraftRequested {
		return fmt.Errorf("connection ceremony cannot be stopped in state %s", d.state)
	}
	defer m.dropGuestDraft(sessionID, d.generation)
	if d.state == guestDraftScanned {
		// The host has not bound this guest certificate yet, so there is no
		// authenticated remote session we are allowed to abort. Local zeroization
		// is the complete cancellation at this stage.
		return nil
	}
	var resp map[string]string
	if err := m.guestCall(ctx, d, http.MethodPost, "/fed/v1/join/abort", &JoinAbortWire{SessionID: sessionID}, &resp); err != nil {
		return fmt.Errorf("tell peer the connection was stopped: %w", err)
	}
	return nil
}

// GuestConfirm is approval #2: it computes E, broadcasts the guest's OWN tx-33
// first (guest-first activation, RT-7), then POSTs /fed/v1/join/confirm so the
// host activates its side. hostScope is what the guest polled from /join/status.
func (m *Manager) GuestConfirm(ctx context.Context, sessionID, guestEndpoint string, hostScope ScopeWire) (string, error) {
	return m.GuestConfirmAs(ctx, "", sessionID, guestEndpoint, hostScope)
}

func (m *Manager) GuestConfirmAs(
	ctx context.Context,
	controlActorID, sessionID, guestEndpoint string,
	hostScope ScopeWire,
) (string, error) {
	if err := validateTrustOnlyJoinScope(hostScope); err != nil {
		return "", err
	}
	m.guestConfirmMu.Lock()
	defer m.guestConfirmMu.Unlock()
	// A completed request retains only endpoint + tx result until the ceremony
	// TTL expires. Return the same success to a rapid duplicate without dialing
	// the host, replaying tx-33, or reconstructing sensitive ceremony material.
	if completed, ok := m.getGuestDraft(sessionID); ok && completed.state == guestDraftActive {
		if len(completed.hostP2PAddrs) > 0 && guestEndpoint == "" {
			guestEndpoint = completed.guestEndpoint
		}
		if err := validateJoinEndpoint(guestEndpoint); err != nil {
			return "", fmt.Errorf("invalid guest endpoint: %w", err)
		}
		if guestEndpoint != completed.guestEndpoint {
			return "", fmt.Errorf("guest endpoint changed after activation")
		}
		if completed.txHash == "" {
			return "", fmt.Errorf("completed connection has no activation receipt")
		}
		if _, err := m.ActiveAgreement(completed.hostChain); err != nil {
			return "", fmt.Errorf("completed connection is no longer active")
		}
		return completed.txHash, nil
	}
	d, previousState, ok := m.claimGuestDraft(sessionID,
		[]guestDraftState{guestDraftRequested, guestDraftLocalActive}, guestDraftConfirming)
	if !ok {
		return "", fmt.Errorf("connection confirmation is already in progress or unavailable")
	}
	// claimGuestDraft returns a deep copy so callers never race the live draft.
	// Scrub this independent seed copy on every success and error path; the live
	// draft retains its own copy only while a retry remains valid.
	defer zeroize(d.seed)
	localActive := previousState == guestDraftLocalActive
	// One agreement-generation lease spans our local tx-33/artifacts and the
	// bounded peer confirmation. A queued revoke therefore runs only after the
	// host is ACTIVE and can receive the terminal notice. Retried confirmation
	// also revalidates the exact local ceremony generation under this lease.
	agreementUnlock := m.LockAgreementMutation()
	agreementLocked := true
	defer func() {
		if agreementLocked {
			agreementUnlock()
		}
	}()
	confirmed := false
	defer func() {
		if !confirmed {
			to := guestDraftRequested
			if localActive {
				to = guestDraftLocalActive
			}
			m.transitionGuestDraft(sessionID, d.generation, guestDraftConfirming, to)
		}
	}()
	if len(d.hostP2PAddrs) > 0 && guestEndpoint == "" {
		guestEndpoint = d.guestEndpoint
	}
	if d.hostNonce == nil || d.guestNonce == nil {
		return "", fmt.Errorf("request step not completed")
	}
	if err := validateJoinEndpoint(guestEndpoint); err != nil {
		return "", fmt.Errorf("invalid guest endpoint: %w", err)
	}
	if guestEndpoint != d.guestEndpoint {
		return "", fmt.Errorf("guest endpoint changed after the return code was generated; re-scan to use a new endpoint")
	}
	ownPin, err := m.ownPin()
	if err != nil {
		return "", err
	}
	e := EnrollInputs{
		GuestChain:    m.localChainID,
		HostChain:     d.hostChain,
		GuestPin:      ownPin,
		HostPin:       d.hostPin,
		GuestEndpoint: d.guestEndpoint,
		HostEndpoint:  d.hostEndpoint,
		GuestScope:    d.scope.digest(),
		HostScope:     hostScope.digest(),
		Seed:          d.seed,
		GuestNonce:    d.guestNonce,
		HostNonce:     d.hostNonce,
		GuestPeerID:   d.guestPeerID,
		GuestP2PAddrs: d.guestP2PAddrs,
		HostPeerID:    d.hostPeerID,
		HostP2PAddrs:  d.hostP2PAddrs,
	}.Attestation()
	guestSig := SignEnroll(m.agentKey, e, false)
	guestAckSig := SignEnroll(m.agentKey, e, true)
	epoch := syncPolicyEpoch(e)
	hooks := m.joinP2PHooks()
	txHash := d.txHash
	if !localActive {
		// The local activation is one agreement generation. Do not release the
		// lease between tx-33, CA/seed/control/RBAC persistence, and the bounded
		// outbound /join/confirm below.
		txHash, err = func() (string, error) {
			// RFC #443 fleet JOIN gate, re-checked under the agreement lease
			// right before the guest's tx-33.
			if gateErr := m.checkJoinPeer(JoinGateSideGuest, JoinGateStageConfrm, sessionID, d.hostAgentPub, d.hostChain); gateErr != nil {
				return "", gateErr
			}
			generation := m.BeginSyncPolicyGenerationMutation(d.hostChain)
			defer generation.Restore()

			if ss := m.syncStore(); ss != nil {
				if prepareErr := ss.PrepareSyncControl(context.Background(), store.SyncControl{
					RemoteChainID: d.hostChain, Role: "guest", ControllerChainID: d.hostChain,
					ControllerAgentID: hex.EncodeToString(d.hostAgentPub), PeerAgentID: hex.EncodeToString(d.hostAgentPub), PolicyEpoch: epoch,
					RemoteCAPin: hex.EncodeToString(d.hostPin),
				}); prepareErr != nil {
					return "", fmt.Errorf("prepare guest sync policy: %w", prepareErr)
				}
			}

			routePrepared := false
			if len(d.hostP2PAddrs) > 0 {
				if hooks.Persist == nil && hooks.PersistSnapshot == nil {
					if ss := m.syncStore(); ss != nil {
						_ = ss.DeleteSyncControl(context.Background(), d.hostChain)
					}
					return "", fmt.Errorf("internet peer route persistence is unavailable")
				}
				if persistErr := m.persistBootstrapRoute(d.hostChain, d.hostPeerID, epoch, d.hostP2PAddrs); persistErr != nil {
					if ss := m.syncStore(); ss != nil {
						_ = ss.DeleteSyncControl(context.Background(), d.hostChain)
					}
					return "", fmt.Errorf("persist host internet route: %w", persistErr)
				}
				routePrepared = true
			}
			// Guest-first: broadcast our own tx-33 (remote=host), then commit
			// every local artifact before another set/revoke generation may run.
			activatedHash, activateErr := m.broadcastCrossFedSetAgreementLockedAs(
				controlActorID,
				&tx.CrossFedTerms{
					RemoteChainID:  d.hostChain,
					Endpoint:       d.hostEndpoint,
					PeerPubKey:     d.hostPin,
					MaxClearance:   tx.ClearanceLevel(clampClearance(d.scope.MaxClearance)),
					AllowedDomains: d.scope.AllowedDomains,
					Status:         "active",
				},
			)
			if activateErr != nil {
				if routePrepared && hooks.Remove != nil {
					_ = hooks.Remove(d.hostChain)
				}
				if ss := m.syncStore(); ss != nil {
					_ = ss.DeleteSyncControl(context.Background(), d.hostChain)
				}
				return "", fmt.Errorf("your agreement broadcast failed: %w", activateErr)
			}
			d.txHash = activatedHash
			m.guestMu.Lock()
			if current := m.guestDrafts[sessionID]; current != nil && current.generation == d.generation && current.state == guestDraftConfirming {
				current.txHash = activatedHash
			}
			m.guestMu.Unlock()
			if _, cErr := m.StoreRemoteCA(d.hostChain, d.hostCAPEM); cErr != nil {
				m.logger.Error().Err(cErr).Str("host", d.hostChain).Msg("host CA commit failed post-broadcast")
				_, _ = m.revokeAgreementLockedAs(controlActorID, d.hostChain)
				return "", fmt.Errorf("host CA persistence failed; agreement rolled back: %w", cErr)
			}
			if sErr := m.commitPairSeed(d.hostChain, d.hostPin, d.seed); sErr != nil {
				m.logger.Error().Err(sErr).Str("host", d.hostChain).Msg("guest seed commit failed post-broadcast")
				_, _ = m.revokeAgreementLockedAs(controlActorID, d.hostChain)
				return "", fmt.Errorf("federation seed persistence failed; agreement rolled back: %w", sErr)
			}
			if ss := m.syncStore(); ss != nil {
				if activateErr := ss.ActivatePrivateSyncControl(context.Background(), d.hostChain, epoch); activateErr != nil {
					_, _ = m.revokeAgreementLockedAs(controlActorID, d.hostChain)
					return "", fmt.Errorf("sync controller activation failed; agreement rolled back: %w", activateErr)
				}
			}
			if initErr := m.initializePeerRBACPolicy(context.Background(), d.hostChain); initErr != nil {
				_, _ = m.revokeAgreementLockedAs(controlActorID, d.hostChain)
				return "", fmt.Errorf("peer RBAC initialization failed; agreement rolled back: %w", initErr)
			}
			generation.Activate()
			return activatedHash, nil
		}()
		if err != nil {
			return "", err
		}
		localActive = true
	}
	if bindErr := m.requireGuestDraftAgreementCurrent(d, epoch); bindErr != nil {
		m.dropGuestDraft(sessionID, d.generation)
		return "", bindErr
	}

	// Tell the host to activate its side.
	confirmBody := &JoinConfirmWire{
		SessionID:        sessionID,
		GuestSig:         hex.EncodeToString(guestSig),
		GuestAckSig:      hex.EncodeToString(guestAckSig),
		GroupInviteProof: "",
	}
	confirmErr := sendJoinConfirmation(ctx, func(attemptCtx context.Context) error {
		var confirmResp JoinConfirmResp
		if err := m.guestCallOnce(attemptCtx, d, http.MethodPost, "/fed/v1/join/confirm", confirmBody, &confirmResp); err != nil {
			return err
		}
		if confirmResp.Status != "active" || confirmResp.HostChain != d.hostChain {
			return errors.New("host did not confirm activation for the scanned network")
		}
		return nil
	})
	if confirmErr != nil {
		// Our side is active. The host may also have activated before its
		// reply was lost; keep the same local-active draft for a manual retry.
		m.logger.Warn().Err(confirmErr).Str("host", d.hostChain).Msg("guest active but host confirmation unavailable")
		return txHash, fmt.Errorf("your side is connected but the host has not confirmed yet: %w", confirmErr)
	}
	confirmed = true
	m.rememberPeerName(d.hostChain, d.hostName)
	// A strictly legacy LAN QR stays compatible with older peers. Once both new
	// nodes are active, opportunistically exchange relay routes over the now-
	// authenticated direct mTLS agreement so the relationship can later roam.
	if len(d.hostP2PAddrs) == 0 && hooks.LocalBundle != nil {
		if bundle, bundleErr := hooks.LocalBundle(); bundleErr == nil {
			routeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			if routeErr := m.ExchangeP2PRoutes(routeCtx, d.hostChain, bundle); routeErr != nil {
				m.logger.Debug().Err(routeErr).Str("host", d.hostChain).Msg("LAN join completed without roaming route upgrade")
			}
			cancel()
		}
	}
	if hooks.End != nil {
		hooks.End(sessionID)
	}
	retainedCompletion := m.finishGuestConfirm(sessionID, d.generation)
	if !retainedCompletion {
		// Bilateral activation already succeeded. Do not turn a bookkeeping miss
		// into a false failure; drop any matching sensitive draft and return the
		// committed result. Only subsequent duplicate-response convenience is lost.
		m.logger.Warn().Str("session", shortID(sessionID)).Msg("could not retain zeroized join completion receipt")
		m.dropGuestDraft(sessionID, d.generation)
	}
	m.NudgeJournalReconcile()
	m.logger.Info().Str("host", d.hostChain).Str("tx", txHash).Msg("federation join activated (guest side)")
	return txHash, nil
}

// ---------------------------------------------------------------------------
// Shared helpers
// ---------------------------------------------------------------------------

// guestConfirmCodes computes CODE_G/CODE_H from the guest's draft.
func (m *Manager) guestConfirmCodes(d *guestDraft, ownPin []byte) (string, string) {
	return ConfirmCodes(d.seed, m.localChainID, ownPin, d.hostChain, d.hostPin,
		d.guestNonce, d.hostNonce, d.confirmStep)
}

// requireGuestDraftAgreementCurrent proves that a local-active retry still
// belongs to the exact ceremony generation whose signatures and seed the draft
// retains. The caller owns agreementMutationMu, so a revoke/re-pair cannot
// change either consensus terms or the sync binding until the peer confirm
// returns.
func (m *Manager) requireGuestDraftAgreementCurrent(d *guestDraft, epoch string) error {
	if d == nil {
		return fmt.Errorf("connection confirmation has no local ceremony state")
	}
	current, err := m.ActiveAgreement(d.hostChain)
	if err != nil {
		return fmt.Errorf("local connection is no longer active: %w", err)
	}
	expected := &store.CrossFedRecord{
		RemoteChainID: d.hostChain, Endpoint: d.hostEndpoint, PeerPubKey: d.hostPin,
		MaxClearance:   uint8(clampClearance(d.scope.MaxClearance)),
		AllowedDomains: d.scope.AllowedDomains, Status: "active",
	}
	if !sameAgreementGeneration(expected, current) {
		return fmt.Errorf("local connection generation changed before peer confirmation")
	}
	ss := m.syncStore()
	if ss == nil {
		return fmt.Errorf("local connection policy binding is unavailable")
	}
	control, err := ss.GetSyncControl(context.Background(), d.hostChain)
	hostAgentID := hex.EncodeToString(d.hostAgentPub)
	if err != nil || control == nil || control.BindingState != "active" || control.Role != "guest" ||
		control.ControllerChainID != d.hostChain || control.ControllerAgentID != hostAgentID ||
		control.PeerAgentID != hostAgentID || control.PolicyEpoch != epoch ||
		control.RemoteCAPin != hex.EncodeToString(d.hostPin) {
		return fmt.Errorf("local connection policy generation changed before peer confirmation")
	}
	return nil
}

// broadcastCrossFedSet builds, agent-proofs, and broadcasts a tx-33
// CrossFedSet. Before app-v23 it retains the historical node-operator signer;
// after app-v23 it preserves the exact Root/Admin control actor and
// countersigns Admin actions with current Root. The JOIN-frozen transport
// credential remains unchanged.
func (m *Manager) broadcastCrossFedSet(terms *tx.CrossFedTerms) (string, error) {
	return m.broadcastCrossFedSetAs("", terms)
}

func (m *Manager) broadcastCrossFedSetAs(
	controlActorID string,
	terms *tx.CrossFedTerms,
) (string, error) {
	agreementUnlock := m.LockAgreementMutation()
	defer agreementUnlock()
	return m.broadcastCrossFedSetAgreementLockedAs(controlActorID, terms)
}

// broadcastCrossFedSetAgreementLocked commits tx-33 while the caller already
// owns agreementMutationMu. It takes policy W only for the consensus generation
// change; JOIN callers retain the outer agreement lease while they subsequently
// commit CA/seed/control artifacts whose authoritative SQLite mutations take
// policy W internally. Lock order is always agreement mutation -> policy.
func (m *Manager) broadcastCrossFedSetAgreementLockedAs(
	controlActorID string,
	terms *tx.CrossFedTerms,
) (string, error) {
	// A tx-33 upsert can replace a live legacy agreement, including narrowing
	// its domains or clearance. Serialize that committed mutation with peer
	// handlers' read leases so no caller can observe the mutation returning
	// while a response still serves the superseded generation.
	if ss := m.syncStore(); ss != nil {
		policyUnlock := ss.LockSyncPolicyWrite()
		defer policyUnlock()
	}
	return m.broadcastCrossFedSetLockedAs(controlActorID, terms)
}

// broadcastCrossFedSetLocked is the tx-33 encoder/broadcaster. The caller must
// hold agreementMutationMu and, when SQLite sync policy is available, its
// write lease. This lower-level form prevents UpdateAgreementSharing from
// recursively taking the non-reentrant policy gate after reading current terms.
func (m *Manager) broadcastCrossFedSetLockedAs(
	controlActorID string,
	terms *tx.CrossFedTerms,
) (string, error) {
	return m.broadcastCrossFedSetHookedLockedAs(controlActorID, terms, nil)
}

// broadcastCrossFedSetHookedLockedAs is broadcastCrossFedSetLockedAs with an
// optional beforeBroadcast hook. The hook runs inside the nonce lease with the
// exact signed bytes and nonce, after encoding and before the bytes leave the
// process; an error from it aborts without broadcasting. The introduced-link
// write path uses it to make intent -> signed durable before any broadcast.
func (m *Manager) broadcastCrossFedSetHookedLockedAs(
	controlActorID string,
	terms *tx.CrossFedTerms,
	beforeBroadcast func(encoded []byte, nonce uint64) error,
) (string, error) {
	signingKey, signingPub, effectiveActorID, root, rootKey, err :=
		m.localConsensusControlSigner(controlActorID)
	if err != nil {
		return "", fmt.Errorf("resolve cross_fed set authority: %w", err)
	}
	var hash string
	leaseCtx, cancelLease := context.WithTimeout(context.Background(), broadcastTimeout())
	defer cancelLease()
	err = tx.WithNonceLease(leaseCtx, signingKey, func(nonce uint64) error {
		body := []byte("cross_fed:" + terms.RemoteChainID)
		bodyHash := sha256.Sum256(body)
		ts := time.Now().Unix()
		tsBytes := make([]byte, 8)
		binary.BigEndian.PutUint64(tsBytes, uint64(ts)) // #nosec G115 -- ts non-negative
		agentSig := ed25519.Sign(signingKey, append(append([]byte{}, bodyHash[:]...), tsBytes...))

		ptx := &tx.ParsedTx{
			Type:           tx.TxTypeCrossFedSet,
			Nonce:          nonce,
			Timestamp:      time.Unix(ts, 0),
			CrossFedTerms:  terms,
			AgentPubKey:    signingPub,
			AgentSig:       agentSig,
			AgentBodyHash:  bodyHash[:],
			AgentTimestamp: ts,
		}
		if elevationErr := m.attachConsensusControlElevation(
			ptx, effectiveActorID, root, rootKey,
		); elevationErr != nil {
			return fmt.Errorf("attach cross_fed set elevation: %w", elevationErr)
		}
		if signErr := tx.SignTx(ptx, signingKey); signErr != nil {
			return fmt.Errorf("sign cross_fed set tx: %w", signErr)
		}
		encoded, encodeErr := tx.EncodeTx(ptx)
		if encodeErr != nil {
			return fmt.Errorf("encode cross_fed set tx: %w", encodeErr)
		}
		if beforeBroadcast != nil {
			if hookErr := beforeBroadcast(encoded, nonce); hookErr != nil {
				return hookErr
			}
		}
		var broadcastErr error
		hash, _, broadcastErr = m.broadcastContext(leaseCtx, signingKey, encoded)
		return broadcastErr
	})
	return hash, err
}

// RevokeAgreement broadcasts a tx-34 CrossFedRevoke for a remote chain (the
// "turn off connection" action, H8) and purges the node-local seed + cached CA
// so the peer relaxes back to v2-accepted for a future re-add. tx-34 deletes
// nothing on disk (consensus cannot touch node-local files); the purge is the
// off-consensus half.
func (m *Manager) RevokeAgreement(remoteChainID string) (string, error) {
	return m.RevokeAgreementAs("", remoteChainID)
}

func (m *Manager) RevokeAgreementAs(controlActorID, remoteChainID string) (string, error) {
	result, err := m.RevokeAgreementNotifyingAs(controlActorID, remoteChainID)
	if result == nil {
		return "", err
	}
	return result.TxHash, err
}

// revokeAgreementLocked commits tx-34 and purges all matching node-local
// capabilities while the caller owns agreementMutationMu. JOIN rollback uses
// this form to avoid recursively acquiring the non-reentrant agreement lease.
func (m *Manager) revokeAgreementLockedAs(controlActorID, remoteChainID string) (string, error) {
	return m.revokeAgreementLockedReasonAs(controlActorID, remoteChainID, "operator disconnect")
}

func (m *Manager) revokeAgreementLockedReason(remoteChainID, reason string) (string, error) {
	return m.revokeAgreementLockedReasonAs("", remoteChainID, reason)
}

func (m *Manager) revokeAgreementLockedReasonAs(
	controlActorID, remoteChainID, reason string,
) (string, error) {
	hash, err := m.broadcastRevokeAgreementLockedReasonAs(controlActorID, remoteChainID, reason)
	if err != nil {
		return "", err
	}
	// Caller holds the matching SyncPolicyGenerationMutation through this purge.
	m.purgeLocalFederationStateQuiesced(remoteChainID)
	return hash, nil
}

// broadcastRevokeAgreementLockedReason commits tx-34 but deliberately leaves
// the old node-local authentication material intact. The notifying revoke path
// uses that short fail-closed window to tell the peer only after local consensus
// has succeeded, then purges in a defer. ActiveAgreement already denies the
// revoked edge during the window, so retained files cannot authorize requests.
func (m *Manager) broadcastRevokeAgreementLockedReason(remoteChainID, reason string) (string, error) {
	return m.broadcastRevokeAgreementLockedReasonAs("", remoteChainID, reason)
}

func (m *Manager) broadcastRevokeAgreementLockedReasonAs(
	controlActorID, remoteChainID, reason string,
) (string, error) {
	if err := ValidateChainID(remoteChainID); err != nil {
		return "", err
	}
	signingKey, signingPub, effectiveActorID, root, rootKey, err :=
		m.localConsensusControlSigner(controlActorID)
	if err != nil {
		return "", fmt.Errorf("resolve cross_fed revoke authority: %w", err)
	}
	var hash string
	leaseCtx, cancelLease := context.WithTimeout(context.Background(), broadcastTimeout())
	defer cancelLease()
	err = tx.WithNonceLease(leaseCtx, signingKey, func(nonce uint64) error {
		body := []byte("cross_fed_revoke:" + remoteChainID)
		bodyHash := sha256.Sum256(body)
		ts := time.Now().Unix()
		tsBytes := make([]byte, 8)
		binary.BigEndian.PutUint64(tsBytes, uint64(ts)) // #nosec G115 -- ts non-negative
		agentSig := ed25519.Sign(signingKey, append(append([]byte{}, bodyHash[:]...), tsBytes...))

		ptx := &tx.ParsedTx{
			Type:      tx.TxTypeCrossFedRevoke,
			Nonce:     nonce,
			Timestamp: time.Unix(ts, 0),
			CrossFedRevoke: &tx.CrossFedRevoke{
				RemoteChainID: remoteChainID,
				Reason:        reason,
			},
			AgentPubKey:    signingPub,
			AgentSig:       agentSig,
			AgentBodyHash:  bodyHash[:],
			AgentTimestamp: ts,
		}
		if elevationErr := m.attachConsensusControlElevation(
			ptx, effectiveActorID, root, rootKey,
		); elevationErr != nil {
			return fmt.Errorf("attach cross_fed revoke elevation: %w", elevationErr)
		}
		if signErr := tx.SignTx(ptx, signingKey); signErr != nil {
			return fmt.Errorf("sign cross_fed revoke tx: %w", signErr)
		}
		encoded, encodeErr := tx.EncodeTx(ptx)
		if encodeErr != nil {
			return fmt.Errorf("encode cross_fed revoke tx: %w", encodeErr)
		}
		var broadcastErr error
		hash, _, broadcastErr = m.broadcastContext(leaseCtx, signingKey, encoded)
		return broadcastErr
	})
	return hash, err
}

// PurgeLocalFederationState removes every node-local capability associated
// with a revoked agreement. REST's independently-broadcast revoke calls this
// same helper so no control surface leaves routes or sync authority behind.
func (m *Manager) PurgeLocalFederationState(remoteChainID string) {
	generation := m.BeginSyncPolicyGenerationMutation(remoteChainID)
	defer generation.Retire()
	m.purgeLocalFederationStateQuiesced(remoteChainID)
}

// purgeLocalFederationStateQuiesced is the destructive half used by callers
// that already own the per-peer generation-delivery lease across tx-34.
func (m *Manager) purgeLocalFederationStateQuiesced(remoteChainID string) {
	// Off-consensus purge (zeroize seed cache + delete seed files + drop cached CA).
	m.purgeSeed(remoteChainID)
	m.invalidateCACache(remoteChainID)
	m.dropGuestDraftsForChain(remoteChainID)
	// v11.5 domain-sync purge: consent + queued deliveries die with the
	// agreement. Best-effort — a failed purge must not fail the revoke (the
	// send-time ActiveAgreement gate already stops delivery); the drainer's
	// scan finds no consent rows and goes quiet.
	if ss, ok := m.memStore.(*store.SQLiteStore); ok && ss != nil {
		ctx := context.Background()
		if err := ss.PurgeSyncPeerState(ctx, remoteChainID); err != nil {
			m.logger.Warn().Err(err).Str("remote", remoteChainID).Msg("revoke: sync state purge failed")
		}
	}
	if remove := m.joinP2PHooks().Remove; remove != nil {
		if err := remove(remoteChainID); err != nil {
			m.logger.Warn().Err(err).Str("remote", remoteChainID).Msg("revoke: p2p route purge failed")
		}
	}
}

// commitPairSeed stages + commits the EXACT ceremony seed for (localChain,
// remoteChain) with the canonical pin-pair binding, and flips seed_established.
// The seed is passed in by the confirm driver (the one E was signed over), never
// re-resolved by chain id, so colliding/retried sessions for the same remote
// chain cannot diverge the pair onto different seeds.
func (m *Manager) commitPairSeed(remoteChain string, remotePin, seed []byte) error {
	if len(seed) == 0 {
		return fmt.Errorf("no seed to commit for %s", remoteChain)
	}
	ownPin, err := m.ownPin()
	if err != nil {
		return err
	}
	pp := pinPair(m.localChainID, ownPin, remoteChain, remotePin)
	commit, _, err := m.stageSeed(remoteChain, seed, pp[:], time.Now().Unix())
	if err != nil {
		return err
	}
	return commit()
}

// fetchHostCA GETs the host CA PEM over the join listener. The transport is not
// the authenticator (InsecureSkipVerify); the caller validates the returned PEM
// against the scanned pin.
// fetchHostCA returns the host's CA PEM (pin-validated by the caller) plus the
// host's friendly label (cosmetic, sanitized, may be empty). The label rides the
// same response but carries no authority — only the CAPEM feeds the pin check.
func (m *Manager) fetchHostCA(ctx context.Context, hostEndpoint, sessionID string, p2pTargets []string) (caPEM []byte, hostName string, err error) {
	tlsCfg, err := m.joinBootstrapTLS()
	if err != nil {
		return nil, "", err
	}
	base, err := netguard.LocalLANHTTPBase(hostEndpoint, "https")
	if err != nil {
		return nil, "", err
	}
	u, err := netguard.JoinPath(base, "/fed/v1/join/ca")
	if err != nil {
		return nil, "", err
	}
	u += "?session_id=" + url.QueryEscape(sessionID)
	reqCtx, cancel := context.WithTimeout(ctx, joinCADiscoveryTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, u, nil)
	if err != nil {
		return nil, "", err
	}
	transport := joinHTTPTransport(tlsCfg)
	if len(p2pTargets) > 0 {
		dial := m.joinP2PHooks().DialTarget
		if dial == nil {
			return nil, "", fmt.Errorf("internet join transport is unavailable")
		}
		transport = joinP2PHTTPTransport(tlsCfg, dial, p2pTargets)
	}
	client := &http.Client{Transport: transport, CheckRedirect: refuseJoinRedirect}
	defer client.CloseIdleConnections()
	// netguard.LocalLANHTTPBase canonicalizes hostEndpoint, and joinHTTPTransport
	// rejects non-local/LAN destinations again at dial time.
	resp, err := client.Do(req) // lgtm[go/request-forgery]
	if err != nil {
		return nil, "", err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, joinBodyCap))
	if err != nil {
		return nil, "", err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, "", fmt.Errorf("host returned %d", resp.StatusCode)
	}
	var out JoinCAResp
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, "", err
	}
	if out.CAPEM == "" {
		return nil, "", fmt.Errorf("host returned an empty CA")
	}
	return []byte(out.CAPEM), sanitizeName(out.HostName), nil
}

// guestCall performs a signed-by-mTLS ceremony call to the host, verifying the
// host's server cert against the fetched+pinned host CA.
func (m *Manager) guestCall(ctx context.Context, d *guestDraft, method, path string, body, out any) error {
	reqCtx, cancel := context.WithTimeout(ctx, joinCallTimeout)
	defer cancel()
	return m.guestCallOnce(reqCtx, d, method, path, body, out)
}

// Only the final, already signed confirmation is replayable: CheckConfirm
// authenticates an ACTIVE replay and returns the original host receipt. Both
// attempts run under the same agreement lease and share one peer deadline.
func sendJoinConfirmation(ctx context.Context, send func(context.Context) error) error {
	peerCtx, cancel := context.WithTimeout(ctx, JoinConfirmationPeerTimeout())
	defer cancel()
	// A dropped TLS handshake can also surface as EOF. Only retry after the
	// transport obtained an authenticated connection for the HTTP exchange.
	var connected atomic.Bool
	trace := &httptrace.ClientTrace{GotConn: func(httptrace.GotConnInfo) { connected.Store(true) }}
	err := send(httptrace.WithClientTrace(peerCtx, trace))
	if err == nil || peerCtx.Err() != nil || !connected.Load() || isSecurityTransportError(err) {
		return err
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, syscall.ECONNRESET) {
		return send(peerCtx)
	}
	return err
}

func (m *Manager) guestCallOnce(reqCtx context.Context, d *guestDraft, method, path string, body, out any) error {
	tlsCfg, err := m.joinClientTLS(d.hostCAPEM, d.hostPin)
	if err != nil {
		return err
	}
	base, err := netguard.LocalLANHTTPBase(d.hostEndpoint, "https")
	if err != nil {
		return err
	}
	u, err := netguard.JoinPath(base, path)
	if err != nil {
		return err
	}
	var reqBody io.Reader = http.NoBody
	if body != nil {
		payload, mErr := json.Marshal(body)
		if mErr != nil {
			return mErr
		}
		reqBody = bytes.NewReader(payload)
	}
	req, err := http.NewRequestWithContext(reqCtx, method, u, reqBody)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	transport := joinHTTPTransport(tlsCfg)
	if len(d.hostP2PAddrs) > 0 {
		dial := m.joinP2PHooks().DialTarget
		if dial == nil {
			return fmt.Errorf("internet join transport is unavailable")
		}
		transport = joinP2PHTTPTransport(tlsCfg, dial, d.hostP2PAddrs)
	}
	client := &http.Client{Transport: transport, CheckRedirect: refuseJoinRedirect}
	defer client.CloseIdleConnections()
	// d.hostEndpoint was captured only after netguard.LocalLANHTTPBase validation,
	// and joinHTTPTransport enforces the same local/LAN constraint at dial time.
	resp, err := client.Do(req) // lgtm[go/request-forgery]
	if err != nil {
		return fmt.Errorf("host unreachable: %w", err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, joinBodyCap))
	if resp.StatusCode != http.StatusOK {
		if err != nil {
			// An explicit rejection is final even if its body was cut short.
			return fmt.Errorf("host returned %d with an incomplete response", resp.StatusCode)
		}
		return fmt.Errorf("host returned %d: %s", resp.StatusCode, truncate(raw, 200))
	}
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, out)
}

// joinBootstrapTLS presents our node cert but does NOT verify the server (the
// CA payload is pin-authenticated afterward). Used only for the CA fetch.
func (m *Manager) joinBootstrapTLS() (*tls.Config, error) {
	cert, err := m.loadNodeKeyPair()
	if err != nil {
		return nil, err
	}
	return &tls.Config{
		Certificates:     []tls.Certificate{cert},
		MinVersion:       tls.VersionTLS13,
		CurvePreferences: federationCurvePreferences(),
		// lgtm[go/disabled-certificate-check] -- this bootstrap call fetches
		// only the CA payload; the caller validates that payload against the
		// scanned SPKI pin before any trusted ceremony call is made.
		InsecureSkipVerify: true, // #nosec G402 -- the fetched CA payload is validated against the scanned SPKI pin
	}, nil
}

// joinClientTLS presents our node cert and pins the host's server cert to the
// (scanned-and-verified) host CA - hostname matching replaced by the pin.
func (m *Manager) joinClientTLS(hostCAPEM, hostPin []byte) (*tls.Config, error) {
	caCert, err := parseCACertPEM(hostCAPEM)
	if err != nil {
		return nil, err
	}
	if subtle.ConstantTimeCompare(SPKIFingerprint(caCert), hostPin) != 1 {
		return nil, fmt.Errorf("host CA pin mismatch")
	}
	cert, err := m.loadNodeKeyPair()
	if err != nil {
		return nil, err
	}
	return &tls.Config{
		Certificates:           []tls.Certificate{cert},
		MinVersion:             tls.VersionTLS13,
		CurvePreferences:       federationCurvePreferences(),
		SessionTicketsDisabled: true,
		InsecureSkipVerify:     true, // #nosec G402 -- verification is the pinned-CA check below
		VerifyPeerCertificate: func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
			return verifyChainAgainstCA(rawCerts, caCert, x509.ExtKeyUsageServerAuth)
		},
	}, nil
}

func joinHTTPTransport(tlsCfg *tls.Config) *http.Transport {
	dialer := &net.Dialer{Timeout: 10 * time.Second}
	return &http.Transport{
		TLSClientConfig: tlsCfg,
		DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			host, port, err := net.SplitHostPort(address)
			if err != nil {
				return nil, fmt.Errorf("join dial: invalid address: %w", err)
			}
			if !netguard.LocalLANHost(host) {
				return nil, fmt.Errorf("join dial: refusing non-local/LAN host %q", host)
			}
			return dialer.DialContext(ctx, network, net.JoinHostPort(host, port))
		},
	}
}

func joinP2PHTTPTransport(tlsCfg *tls.Config, dial func(context.Context, string) (net.Conn, error), targets []string) *http.Transport {
	exact := append([]string(nil), targets...)
	authenticate := authenticatePeerRoute(tlsCfg)
	return &http.Transport{
		TLSClientConfig: tlsCfg,
		DialTLSContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			retryDelay := joinRouteRetryInitial
			var lastErr error
			for {
				attempts := make([]routeDialAttempt, 0, len(exact))
				for _, target := range exact {
					target := target
					delay := time.Duration(0)
					if routeKindForTarget(target) == RouteKindRelay {
						delay = routeCandidateDelay
					}
					attempts = append(attempts, routeDialAttempt{
						delay: delay,
						dial: func(attemptCtx context.Context) (PeerRouteDialResult, error) {
							candidateCtx, cancel := context.WithTimeout(attemptCtx, joinRouteAttemptTimeout)
							defer cancel()
							start := time.Now()
							conn, err := dial(candidateCtx, target)
							return authenticate(candidateCtx, PeerRouteDialResult{
								Conn: conn, Kind: routeKindForTarget(target),
								Target: target, Latency: time.Since(start),
							}, err)
						},
					})
				}
				winner, err := raceRouteDials(ctx, attempts)
				if err == nil {
					return winner.Conn, nil
				}
				lastErr = err
				if ctx.Err() != nil {
					return nil, fmt.Errorf("join p2p discovery stopped: %w (last route error: %v)", ctx.Err(), lastErr)
				}
				// A pin, certificate, or TLS identity failure is not an availability
				// event. Retrying it would weaken fail-closed behavior and could hide
				// a route substitution attempt behind a later candidate.
				if isSecurityTransportError(err) {
					return nil, fmt.Errorf("join p2p target authentication failed: %w", err)
				}
				if err := waitJoinRouteRetry(ctx, retryDelay); err != nil {
					return nil, fmt.Errorf("join p2p discovery stopped: %w (last route error: %v)", err, lastErr)
				}
				retryDelay *= 2
				if retryDelay > joinRouteRetryMax {
					retryDelay = joinRouteRetryMax
				}
			}
		},
	}
}

func waitJoinRouteRetry(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func refuseJoinRedirect(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse }

func joinRemotePeerID(remoteAddr string) (string, error) {
	addr, err := ma.NewMultiaddr(remoteAddr)
	if err != nil {
		return "", err
	}
	info, err := peer.AddrInfoFromP2pAddr(addr)
	if err != nil {
		return "", err
	}
	return info.ID.String(), nil
}

func (m *Manager) loadNodeKeyPair() (tls.Certificate, error) {
	return tls.LoadX509KeyPair(
		filepath.Join(m.certsDir, tlsca.NodeCertFile),
		filepath.Join(m.certsDir, tlsca.NodeKeyFile),
	)
}

// ownCAPEM reads this node's own CA certificate PEM (served to a scanning guest).
func (m *Manager) ownCAPEM() ([]byte, error) {
	return readFileClamped(filepath.Join(m.certsDir, tlsca.CACertFile))
}

// validateJoinEndpoint enforces the exact listener-address grammar frozen into
// a JOIN transcript. The explicit port is mandatory even for 443: accepting a
// partially typed trailing colon as an implicit default made the camera/QR
// actions target a different listener than the operator entered.
func validateJoinEndpoint(endpoint string) error {
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.Port() == "" || u.User != nil ||
		(strings.Contains(u.Hostname(), ":") && !strings.HasPrefix(u.Host, "[")) ||
		(u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
		return fmt.Errorf("endpoint must be an https://host:port URL with no path, query, or fragment")
	}
	if _, err := netguard.LocalLANHTTPBase(endpoint, "https"); err != nil {
		return err
	}
	return nil
}

// maxNetworkNameLen bounds a friendly network label on the wire. Matches the
// dashboard-side cap; enforced again here because inbound peer names are
// untrusted (a hostile peer could send an oversized/control-laden label).
const maxNetworkNameLen = 48

// sanitizeName normalizes a friendly network label from ANY source (the local
// operator OR an untrusted peer over the wire): strips control chars (incl.
// newlines that would forge log lines or split a UI row), collapses internal
// whitespace, trims, and caps the length. The label is purely cosmetic and is
// NEVER an authorization input — the CA pin / SAS is the identity anchor — but
// it is displayed verbatim, so it must be defanged. Returns "" for a blank
// input (callers fall back to the chain id).
func sanitizeName(name string) string {
	var b strings.Builder
	lastSpace := false
	for _, r := range name {
		if r == '\t' || r == '\n' || r == '\r' || r == ' ' {
			if b.Len() > 0 {
				lastSpace = true
			}
			continue
		}
		if r < 0x20 || r == 0x7f {
			continue
		}
		if lastSpace {
			b.WriteByte(' ')
			lastSpace = false
		}
		b.WriteRune(r)
		if len([]rune(b.String())) >= maxNetworkNameLen {
			break
		}
	}
	return b.String()
}

// SanitizeNetworkName is the exported entry point for the dashboard/REST layer
// to defang an operator-supplied friendly label before persisting/displaying it.
// Same rules as the inbound-peer sanitizer.
func SanitizeNetworkName(name string) string { return sanitizeName(name) }

// sidForQR renders a base32 session id string in the exact form the QR carries
// (uppercase, matching ParseEnrollment's decode).
func sidForQR(id string) string { return strings.ToUpper(id) }

func shortID(s string) string {
	if len(s) > 8 {
		return s[:8]
	}
	return s
}

func clampClearance(c int) uint8 {
	if c < 0 {
		return 0
	}
	if c > 4 {
		return 4
	}
	return uint8(c) // #nosec G115 -- clamped 0..4
}

func mustOwnPin(m *Manager) []byte {
	p, _ := m.ownPin()
	return p
}

func zeroize(b []byte) {
	for i := range b {
		b[i] = 0
	}
}

func randRead(b []byte) (int, error) { return rand.Read(b) }

// readFileClamped reads a small on-disk file (a CA PEM), bounding the read.
func readFileClamped(path string) ([]byte, error) {
	f, err := os.Open(path) // #nosec G304 -- fixed path under the node certs dir
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return io.ReadAll(io.LimitReader(f, joinBodyCap))
}
