package web

// Guest side of the LAN node-join ceremony driven from the JOINING node's own
// CEREBRUM ("Join a network"). Unlike the CLI, this node is already running its
// own SAGE, so it cannot wipe+adopt in-process. Instead the driver runs the
// ceremony (prove S → wait for host approval → fetch + decrypt the bundle),
// but keeps approval in memory until the operator confirms a restart. Only
// then may the next startup apply the join before any store opens.

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/l33tdawg/sage/internal/netguard"
	"github.com/l33tdawg/sage/internal/pairing"
	"github.com/l33tdawg/sage/internal/tx"
)

const (
	guestJoinStateConnecting = "connecting"
	guestJoinStateAwaiting   = "awaiting_approval"
	guestJoinStateReady      = "ready" // host approved; operator may confirm
	guestJoinStateError      = "error"
	guestJoinStateCancelled  = "cancelled"
	guestJoinStateRestarting = "restarting"
	guestJoinPollTimeout     = 5 * time.Minute
	guestJoinCancelLimit     = 256
	guestJoinCancelError     = "Could not cancel the network join. A saved join may still be applied. Do not restart SAGE. Retry cancellation."
	guestJoinExpired         = "This join approval expired. Cancel it and start again."
)

// guestJoinSession is the JOINING node's single in-flight ceremony.
type guestJoinSession struct {
	attemptID    string
	legacy       bool // only an attempt started without an ID accepts unscoped mutations
	state        string
	sas          string
	chainID      string
	errMsg       string
	cancel       context.CancelFunc
	cancelFailed bool
	armed        bool
	bundle       []byte
	expires      time.Time
	timer        *time.Timer
}

func (s *guestJoinSession) matches(id string) bool {
	return id == s.attemptID || (id == "" && s.legacy)
}

func (s *guestJoinSession) forgetBundle() {
	if s.timer != nil {
		s.timer.Stop()
		s.timer = nil
	}
	clear(s.bundle)
	s.bundle = nil
}

// Also check wall time on use: the monotonic clock may pause during sleep.
func (s *guestJoinSession) approvalExpired() bool {
	now := time.Now()
	return !now.Before(s.expires) || !now.Before(s.expires.Round(0))
}

// Caller holds the store lock.
func (s *guestJoinSession) expireApproval() {
	if s.bundle != nil && s.approvalExpired() {
		s.forgetBundle()
		if !s.armed {
			s.state, s.errMsg = guestJoinStateError, guestJoinExpired
		}
	}
}

// GuestJoinStore holds the one active guest-side join session.
type GuestJoinStore struct {
	mu     sync.Mutex
	active *guestJoinSession
	// A cancellation can reach us before its start request. Remember only
	// the non-secret browser ID for the lifetime of a pairing attempt.
	cancelled map[string]time.Time
	transport http.RoundTripper
}

// NewGuestJoinStore creates an empty store.
func NewGuestJoinStore() *GuestJoinStore { return &GuestJoinStore{} }

var guestAttemptID = regexp.MustCompile(`^[0-9a-f]{32}$`)

// Only an omitted ID denotes an older client. A bad or empty field must
// never downgrade a scoped start to immediate, durable legacy staging.
type guestRequestID string

func (id *guestRequestID) UnmarshalJSON(data []byte) error {
	var value string
	if json.Unmarshal(data, &value) != nil || !guestAttemptID.MatchString(value) {
		return errors.New("invalid join attempt")
	}
	*id = guestRequestID(value)
	return nil
}

// Older clients use an empty body or {}. An unscoped request must never
// restart or discard a scoped attempt belonging to a different tab.
func guestMutationID(w http.ResponseWriter, r *http.Request) (string, bool) {
	var req struct {
		AttemptID guestRequestID `json:"attempt_id"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
	dec.DisallowUnknownFields()
	err := dec.Decode(&req)
	if (err != nil && !errors.Is(err, io.EOF)) || dec.Decode(new(any)) != io.EOF {
		writeError(w, http.StatusBadRequest, "invalid join attempt")
		return "", false
	}
	return string(req.AttemptID), true
}

// Caller holds mu. Bound retained IDs even if requests arrive faster than
// they expire; never evict a recent cancellation to admit a new attempt.
func (s *GuestJoinStore) wasCancelled(id string) bool {
	now := time.Now()
	for key, until := range s.cancelled {
		if !now.Before(until) {
			delete(s.cancelled, key)
		}
	}
	_, ok := s.cancelled[id]
	return ok
}

// RegisterNetworkJoinGuestRoutes wires the joining-node ceremony routes. Must be
// called inside the authenticated (and same-origin gated) dashboard group.
func (h *DashboardHandler) RegisterNetworkJoinGuestRoutes(r chi.Router) {
	r.Post("/v1/dashboard/network/join/guest/start", h.handleGuestJoinStart)
	r.With(h.cerebrumOperatorGate).Get("/v1/dashboard/network/join/guest/status", h.handleGuestJoinStatus)
	r.Post("/v1/dashboard/network/join/guest/cancel", h.handleGuestJoinCancel)
	r.Post("/v1/dashboard/network/join/guest/restart", h.handleGuestJoinRestart)
}

// setState updates sess's state under lock, but ONLY if it is still the active
// session — a poller from a cancelled or superseded attempt must not mutate the
// replacement (which would corrupt state or stage the wrong bundle).
func (s *GuestJoinStore) setState(sess *guestJoinSession, state, sas, errMsg string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active != sess || sess.cancelFailed {
		return false
	}
	sess.state = state
	if sas != "" {
		sess.sas = sas
	}
	sess.errMsg = errMsg
	return true
}

// handleGuestJoinStart decodes the pairing token, performs the hello handshake
// to obtain the SAS, then spawns a background poller that waits for host
// approval and validates the decrypted bundle.
func (h *DashboardHandler) handleGuestJoinStart(w http.ResponseWriter, r *http.Request) {
	if h.GuestJoin == nil || h.GuestNodeIDFn == nil || h.WritePendingJoinFn == nil || h.RemovePendingJoinFn == nil {
		writeError(w, http.StatusServiceUnavailable, "network join not available on this node")
		return
	}
	var req struct {
		Token     string         `json:"token"`
		AttemptID guestRequestID `json:"attempt_id"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil || dec.Decode(new(any)) != io.EOF {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}
	if req.AttemptID != "" && h.ValidatePendingJoinFn == nil {
		writeError(w, http.StatusServiceUnavailable, "network join validation not available")
		return
	}
	tok, secret, err := pairing.DecodeToken(strings.TrimSpace(req.Token))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid pairing code: "+err.Error())
		return
	}
	nodeID, err := h.GuestNodeIDFn()
	if err != nil || nodeID == "" {
		writeError(w, http.StatusInternalServerError, "cannot read this node's identity")
		return
	}

	// Keep the browser's attempt ID separate from the nonce sent to the host.
	// Give an old client a discoverable ID too, in case a new page resumes it.
	nonceBytes := make([]byte, 32)
	if _, err := rand.Read(nonceBytes); err != nil {
		writeError(w, http.StatusInternalServerError, "nonce")
		return
	}
	nonce := hex.EncodeToString(nonceBytes[:16])
	attemptID := string(req.AttemptID)
	legacy := attemptID == ""
	if legacy {
		attemptID = hex.EncodeToString(nonceBytes[16:])
	}
	guestName, _ := os.Hostname()

	// hello (synchronous) — obtain the SAS to show the operator immediately.
	addr, addrErr := netguard.LocalLANHostPort(tok.Addr)
	if addrErr != nil {
		writeError(w, http.StatusBadRequest, "pairing code address is not a local/LAN endpoint")
		return
	}
	base := "http://" + addr
	helloBody, _ := json.Marshal(map[string]string{
		"session_id":    tok.SessionID,
		"guest_node_id": nodeID,
		"guest_name":    guestName,
		"guest_nonce":   nonce,
		"proof":         pairing.ProofHello(secret, tok.SessionID, nonce, nodeID),
	})
	var hello struct {
		SAS   string `json:"sas"`
		Error string `json:"error"`
	}
	// Reserve before hello, without holding mu across the network. Cancellation
	// must also cover a request that is still waiting for the host to reply.
	store := h.GuestJoin
	store.mu.Lock()
	if store.active != nil || store.wasCancelled(attemptID) {
		store.mu.Unlock()
		writeError(w, http.StatusConflict, "This join was cancelled or another join is already in progress.")
		return
	}
	if len(store.cancelled) >= guestJoinCancelLimit {
		store.mu.Unlock()
		writeError(w, http.StatusTooManyRequests, "Too many recent joins. Wait a few minutes and try again.")
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	sess := &guestJoinSession{attemptID: attemptID, legacy: legacy, state: guestJoinStateConnecting, cancel: cancel}
	store.active = sess
	store.mu.Unlock()
	polling := false
	defer func() {
		if polling {
			return
		}
		cancel()
		store.mu.Lock()
		defer store.mu.Unlock()
		if store.active == sess && sess.state == guestJoinStateConnecting {
			store.active = nil
		}
	}()
	code, herr := store.post(ctx, base+"/pair/hello", helloBody, &hello)
	if ctx.Err() != nil || r.Context().Err() != nil {
		writeError(w, http.StatusConflict, "This join is no longer active.")
		return
	}
	if herr != nil {
		writeError(w, http.StatusBadGateway, "could not reach the host: "+herr.Error())
		return
	}
	if code != http.StatusOK {
		writeError(w, http.StatusBadGateway, "host rejected pairing: "+firstNonEmptyStr(hello.Error, http.StatusText(code)))
		return
	}
	localSAS := pairing.SAS(secret, tok.SessionID, nonce)
	if hello.SAS != localSAS {
		writeError(w, http.StatusBadGateway, "security check failed — the codes do not match; aborting")
		return
	}

	if !store.setState(sess, guestJoinStateAwaiting, localSAS, "") {
		writeError(w, http.StatusConflict, "This join is no longer active.")
		return
	}

	polling = true
	h.runBackground(func(nodeCtx context.Context) {
		pollCtx, pollCancel := context.WithCancel(nodeCtx)
		stopSessionCancel := context.AfterFunc(ctx, pollCancel)
		defer func() { stopSessionCancel(); pollCancel(); cancel() }()
		h.pollForBundle(pollCtx, sess, base, tok.SessionID, secret)
	})

	writeJSONResp(w, http.StatusOK, map[string]any{"sas": localSAS, "attempt_id": attemptID})
}

// pollForBundle waits for the host operator to approve, then fetches + decrypts
// + validates the bundle. Runs in the background; only mutates its OWN session.
func (h *DashboardHandler) pollForBundle(ctx context.Context, sess *guestJoinSession, base, sessionID string, secret []byte) {
	proof := pairing.ProofBundle(secret, sessionID)
	body, _ := json.Marshal(map[string]string{"session_id": sessionID, "proof": proof})
	deadline := time.Now().Add(guestJoinPollTimeout)

	sleep := func() bool { // returns false if cancelled
		select {
		case <-ctx.Done():
			return false
		case <-time.After(2 * time.Second):
			return true
		}
	}

	for {
		if ctx.Err() != nil {
			return
		}
		if time.Now().After(deadline) {
			h.GuestJoin.setState(sess, guestJoinStateError, "", "timed out waiting for the host to approve")
			return
		}
		var enc struct {
			Nonce      string `json:"nonce"`
			Ciphertext string `json:"ciphertext"`
			State      string `json:"state"`
			Error      string `json:"error"`
		}
		code, err := h.GuestJoin.post(ctx, base+"/pair/bundle", body, &enc)
		if err != nil {
			if !sleep() { // transient network error — keep trying until the deadline
				return
			}
			continue
		}
		if code == http.StatusOK {
			bundleJSON, derr := pairing.DecryptBundle(secret, enc.Nonce, enc.Ciphertext)
			if derr != nil {
				h.GuestJoin.setState(sess, guestJoinStateError, "", "could not decrypt the bundle: "+derr.Error())
				return
			}
			h.approveGuestJoin(ctx, sess, bundleJSON)
			return
		}
		if code == http.StatusAccepted || code == http.StatusTooManyRequests {
			if !sleep() {
				return
			}
			continue
		}
		h.GuestJoin.setState(sess, guestJoinStateError, "", "host declined: "+firstNonEmptyStr(enc.Error, http.StatusText(code)))
		return
	}
}

// Legacy browsers expect host approval to stage immediately. For a scoped
// join, an ordinary quit or restart before confirmation must do nothing.
func (h *DashboardHandler) approveGuestJoin(ctx context.Context, sess *guestJoinSession, bundleJSON []byte) {
	var meta struct {
		ChainID string `json:"chain_id"`
	}
	_ = json.Unmarshal(bundleJSON, &meta)
	h.GuestJoin.mu.Lock()
	defer h.GuestJoin.mu.Unlock()
	if h.GuestJoin.active != sess || sess.state != guestJoinStateAwaiting || ctx.Err() != nil {
		return
	}
	validate := h.ValidatePendingJoinFn
	if sess.legacy {
		validate = h.WritePendingJoinFn
	}
	if err := validate(bundleJSON); err != nil {
		sess.state = guestJoinStateError
		sess.errMsg = "could not prepare the join: " + err.Error()
		return
	}
	sess.state, sess.chainID = guestJoinStateReady, meta.ChainID
	if sess.legacy {
		sess.armed = true
		return
	}
	sess.bundle = bundleJSON
	sess.expires = time.Now().Add(guestJoinPollTimeout)
	sess.timer = time.AfterFunc(guestJoinPollTimeout, func() {
		h.GuestJoin.mu.Lock()
		defer h.GuestJoin.mu.Unlock()
		sess.expireApproval()
	})
}

// handleGuestJoinStatus reports the joining node's ceremony state for the poll.
func (h *DashboardHandler) handleGuestJoinStatus(w http.ResponseWriter, r *http.Request) {
	if h.GuestJoin == nil {
		writeError(w, http.StatusServiceUnavailable, "network join not available")
		return
	}
	id := r.URL.Query().Get("attempt_id")
	if id != "" && !guestAttemptID.MatchString(id) {
		writeError(w, http.StatusBadRequest, "invalid join attempt")
		return
	}
	h.GuestJoin.mu.Lock()
	a := h.GuestJoin.active
	if a == nil {
		h.GuestJoin.mu.Unlock()
		writeJSONResp(w, http.StatusOK, map[string]any{"state": "none", "attempt_id": id})
		return
	}
	if id != "" && id != a.attemptID {
		h.GuestJoin.mu.Unlock()
		writeError(w, http.StatusConflict, "A different network join is in progress.")
		return
	}
	a.expireApproval()
	status := map[string]any{
		"attempt_id":    a.attemptID,
		"state":         a.state,
		"sas":           a.sas,
		"chain_id":      a.chainID,
		"error":         a.errMsg,
		"cancel_failed": a.cancelFailed,
		"armed":         a.armed,
	}
	h.GuestJoin.mu.Unlock()
	writeJSONResp(w, http.StatusOK, status)
}

// handleGuestJoinCancel aborts the in-flight ceremony.
func (h *DashboardHandler) handleGuestJoinCancel(w http.ResponseWriter, r *http.Request) {
	if h.GuestJoin == nil || h.RemovePendingJoinFn == nil {
		writeError(w, http.StatusServiceUnavailable, "network join not available")
		return
	}
	id, ok := guestMutationID(w, r)
	if !ok {
		return
	}
	if code, message := h.cancelGuestJoin(id); code != http.StatusOK {
		writeError(w, code, message)
		return
	}
	writeJSONResp(w, http.StatusOK, map[string]any{"state": guestJoinStateCancelled, "attempt_id": id})
}

func (h *DashboardHandler) cancelGuestJoin(id string) (int, string) {
	store := h.GuestJoin
	store.mu.Lock()
	defer store.mu.Unlock()
	if store.wasCancelled(id) {
		return http.StatusOK, "" // The response may have been lost after removing the file.
	}
	a := store.active
	if a != nil {
		if !a.matches(id) {
			return http.StatusConflict, "A different network join is in progress."
		}
		id = a.attemptID
		if a.state == guestJoinStateRestarting {
			return http.StatusConflict, "SAGE is already restarting to join the network."
		}
		if a.cancel != nil {
			a.cancel()
		}
		a.forgetBundle()
		if !h.disarmGuestJoin(a) {
			return http.StatusInternalServerError, guestJoinCancelError
		}
	} else if id != "" && len(store.cancelled) >= guestJoinCancelLimit {
		return http.StatusTooManyRequests, "Too many recent joins. Wait a few minutes and try again."
	}
	store.active = nil
	if id != "" {
		if store.cancelled == nil {
			store.cancelled = make(map[string]time.Time)
		}
		store.cancelled[id] = time.Now().Add(guestJoinPollTimeout)
	}
	return http.StatusOK, ""
}

// Caller holds GuestJoin.mu across every file operation. A removal failure
// must remain visible and retryable: a reboot could still apply this join.
func (h *DashboardHandler) disarmGuestJoin(sess *guestJoinSession) bool {
	if !sess.armed {
		return true
	}
	if err := h.RemovePendingJoinFn(); err != nil {
		sess.state, sess.errMsg, sess.cancelFailed = guestJoinStateError, guestJoinCancelError, true
		sess.forgetBundle()
		return false
	}
	sess.armed = false
	return true
}

// Only an explicit confirmation for this approval may arm the startup file.
func (h *DashboardHandler) handleGuestJoinRestart(w http.ResponseWriter, r *http.Request) {
	if h.GuestJoin == nil {
		writeError(w, http.StatusServiceUnavailable, "network join not available")
		return
	}
	id, ok := guestMutationID(w, r)
	if !ok {
		return
	}
	h.GuestJoin.mu.Lock()
	sess := h.GuestJoin.active
	if sess == nil || !sess.matches(id) {
		h.GuestJoin.mu.Unlock()
		writeError(w, http.StatusConflict, "no matching network join")
		return
	}
	sess.expireApproval()
	if sess.state != guestJoinStateReady || (!sess.armed && sess.bundle == nil) {
		h.GuestJoin.mu.Unlock()
		writeError(w, http.StatusConflict, "no current approval to apply")
		return
	}
	id = sess.attemptID
	if !sess.armed {
		if reason := tx.RestartVetoReason(); reason != "" {
			h.GuestJoin.mu.Unlock()
			writeError(w, http.StatusServiceUnavailable, "SAGE is not safe to restart yet: "+reason)
			return
		}
		// The write callback rechecks compatibility and publishes atomically.
		if err := h.WritePendingJoinFn(sess.bundle); err != nil {
			h.GuestJoin.mu.Unlock()
			writeError(w, http.StatusServiceUnavailable, "Could not save the network join. Restart was not requested.")
			return
		}
		sess.armed = true
	}
	if !restartInProcessSupported() || h.RequestRestart == nil {
		sess.forgetBundle()
		h.GuestJoin.mu.Unlock()
		// Through manualRestartAdvice: while a signing key is fenced, "quit and
		// open it again" is the manual bypass of the restart veto, and the
		// advice must become the hold notice instead.
		writeJSONResp(w, http.StatusOK, map[string]any{
			"ok": false, "restart_required": true, "attempt_id": id, "armed": true,
			"message": "The network is ready to join. " + manualRestartAdvice("Fully quit SAGE and open it again to finish."),
		})
		return
	}
	sess.state = guestJoinStateRestarting
	h.GuestJoin.mu.Unlock()
	if err := h.requestGuestRestart(r.Context(), sess); err != nil {
		h.GuestJoin.mu.Lock()
		failed := sess.cancelFailed
		h.GuestJoin.mu.Unlock()
		if failed {
			writeError(w, http.StatusInternalServerError, guestJoinCancelError)
			return
		}
		writeError(w, http.StatusServiceUnavailable, "could not begin a clean restart: "+err.Error())
		return
	}
	writeJSONResp(w, http.StatusAccepted, map[string]any{"ok": true, "status": "draining", "attempt_id": id, "armed": true, "message": "Joining and restarting cleanly…"})
}

// Queue acceptance is reversible. If the node keeps serving after a signing
// veto, the next unrelated restart must not apply a rejected scoped join.
func (h *DashboardHandler) requestGuestRestart(ctx context.Context, sess *guestJoinSession) error {
	restore := func() {
		h.GuestJoin.mu.Lock()
		defer h.GuestJoin.mu.Unlock()
		if h.GuestJoin.active != sess || sess.state != guestJoinStateRestarting {
			return
		}
		if !sess.legacy && !h.disarmGuestJoin(sess) {
			return
		}
		sess.state = guestJoinStateReady
		if !sess.legacy && (sess.bundle == nil || sess.approvalExpired()) {
			sess.forgetBundle()
			sess.state, sess.errMsg = guestJoinStateError, guestJoinExpired
		}
	}
	if h.PrepareRestartDrain == nil || h.RequestRestartPrepared == nil {
		err := h.RequestRestart()
		if err != nil {
			restore()
		}
		return err
	}
	drainCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	commit, abort, err := h.PrepareRestartDrain(drainCtx)
	cancel()
	if err != nil {
		restore()
		return err
	}
	var decision sync.Once
	backout := func() {
		decision.Do(func() {
			restore()
			abort()
		})
	}
	if err := h.RequestRestartPrepared(nil, func() { decision.Do(commit) }, backout); err != nil {
		backout()
		return err
	}
	return nil
}

// post sends JSON to the host pairing listener and decodes the response.
func (s *GuestJoinStore) post(parent context.Context, url string, body []byte, out any) (int, error) {
	endpoint, err := netguard.LocalLANHTTPBase(url, "http")
	if err != nil {
		return 0, err
	}
	ctx, cancel := context.WithTimeout(parent, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	client := &http.Client{
		Timeout:   10 * time.Second,
		Transport: s.transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	// lgtm[go/request-forgery] -- endpoint is derived from a pairing token but
	// accepted only after netguard.LocalLANHTTPBase validates localhost/RFC1918/ULA.
	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if out != nil {
		_ = json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(out)
	}
	return resp.StatusCode, nil
}

func firstNonEmptyStr(a, b string) string {
	if a != "" {
		return a
	}
	return b
}
