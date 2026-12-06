package rest

// Org policy updates and the operator-visible equivocation surface (RFC #443
// point 3).
//
//	POST /v1/org/{org_id}/policy  deliver a newer signed org policy to this node
//	GET  /v1/org/{org_id}/policy  the accepted state plus any equivocation notice
//
// Authority comes from the policy signature, not from the request signer: any
// authenticated caller may deliver a policy (a peer relaying it, or the owner),
// because only a policy validly signed by the org's current key can change
// anything. The trust root is the key that signed the policy this node already
// accepted (established at enrollment); a rotation to a successor key must be
// proven by an attestation chain rooted there.
//
// Ordering is enforced by orgpolicy.ApplyPolicy: a strictly newer revision is
// applied in one durable write, an identical re-delivery is a no-op, an older
// revision is refused as a rollback, and the SAME revision with a DIFFERENT
// digest — both validly signed — is equivocation. Equivocation never overwrites
// the accepted policy: the notice is persisted durably (so it survives a
// restart and is served by GET) and raised live to the dashboard as a
// governance event through OnEvent.

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/l33tdawg/sage/api/rest/middleware"
	"github.com/l33tdawg/sage/internal/auth"
	"github.com/l33tdawg/sage/internal/orgpolicy"
)

// OrgPolicyUpdateRequest is the JSON body for POST /v1/org/{org_id}/policy.
type OrgPolicyUpdateRequest struct {
	Policy *orgpolicy.Policy `json:"policy"`
	// Attestations is the optional rotation chain, rooted at the signer of the
	// currently accepted policy, proving a successor key now signs.
	Attestations []orgpolicy.RotationAttestation `json:"attestations,omitempty"`
}

// OrgPolicyUpdateResponse reports the ordering decision and resulting state.
type OrgPolicyUpdateResponse struct {
	Decision     orgpolicy.Decision            `json:"decision"`
	Accepted     orgpolicy.AcceptedState       `json:"accepted"`
	Equivocation *orgpolicy.EquivocationNotice `json:"equivocation,omitempty"`
}

// OrgPolicyStatusResponse is the operator view of an org's policy on this node.
type OrgPolicyStatusResponse struct {
	Accepted                    orgpolicy.AcceptedState                `json:"accepted"`
	Policy                      *orgpolicy.Policy                      `json:"policy,omitempty"`
	Current                     bool                                   `json:"current"`    // within its validity window now
	Operations                  []orgpolicy.GateResult                 `json:"operations"` // what may proceed now (RFC #443 point 4)
	Equivocation                *orgpolicy.EquivocationNotice          `json:"equivocation,omitempty"`
	EquivocationAcknowledgement *orgpolicy.EquivocationAcknowledgement `json:"equivocation_acknowledgement,omitempty"`
	EquivocationAcknowledged    bool                                   `json:"equivocation_acknowledged"`
}

// OrgEquivocationAckRequest records one durable operator disposition for the
// exact currently visible conflict. It never accepts the conflicting policy.
type OrgEquivocationAckRequest struct {
	ConflictDigest   string                           `json:"conflict_digest"`
	Resolution       orgpolicy.EquivocationResolution `json:"resolution"`
	Note             string                           `json:"note,omitempty"`
	ExpectedRevision uint64                           `json:"expected_revision"`
}

type OrgEquivocationAckResponse struct {
	Accepted        orgpolicy.AcceptedState                `json:"accepted"`
	Equivocation    *orgpolicy.EquivocationNotice          `json:"equivocation"`
	Acknowledgement *orgpolicy.EquivocationAcknowledgement `json:"acknowledgement"`
}

// orgPolicyNow is the clock for org-policy freshness; a variable so tests can
// move time without signing policies against the wall clock.
var orgPolicyNow = func() int64 { return time.Now().Unix() }

// writeOrgPolicyHold applies the per-operation offline/expiry gate for an org
// this node holds a fleet policy for. It writes a 409 and returns true when op
// must hold. An org with no fleet policy on this node is not fleet-managed and
// is left on its existing path untouched, so the gate never locks out a brain
// that was never enrolled.
func (s *Server) writeOrgPolicyHold(w http.ResponseWriter, orgID string, op orgpolicy.Operation) bool {
	ps := s.orgPolicyStore(context.Background())
	if ps == nil || orgID == "" {
		return false
	}
	accepted, err := ps.LoadAccepted(orgID)
	if err != nil {
		writeProblem(w, http.StatusServiceUnavailable, "Org policy state unavailable",
			"The org fleet policy could not be read; refusing to decide without it.")
		return true
	}
	if accepted.Revision == 0 {
		return false
	}
	if g := orgpolicy.Gate(accepted, op, orgPolicyNow(), false); !g.Allowed {
		writeProblem(w, http.StatusConflict, "Held by org policy",
			"Org "+orgID+": "+g.Reason+". Deliver a current signed org policy to proceed.")
		return true
	}
	return false
}

// orgSignerAuthority is the org signing authority resolved from the node's
// accepted policy: its trust root, the complete rotation chain, and the signers
// currently authorized under it.
type orgSignerAuthority struct {
	rootKeyID    string
	rootKeyEpoch string
	chain        []orgpolicy.RotationAttestation
	signers      []orgpolicy.AuthorizedSigner
}

// resolveOrgSigners resolves the currently authorized org signers from the
// accepted policy's trust root (pinned at enrollment) plus any presented
// rotation attestations. It writes the HTTP error and returns false on failure.
// Shared by policy and roster delivery so both are authorized identically.
func resolveOrgSigners(w http.ResponseWriter, prev orgpolicy.AcceptedState, orgID string, extra []orgpolicy.RotationAttestation) (orgSignerAuthority, bool) {
	rootKeyID := prev.RootKeyID
	rootKeyEpoch := prev.RootKeyEpoch
	if rootKeyID == "" {
		rootKeyID = prev.IssuerKeyID
		rootKeyEpoch = prev.KeyEpoch
	}
	if rootKeyID == prev.IssuerKeyID && (prev.RotationChainJSON == "" || prev.RotationChainJSON == "null") {
		rootKeyEpoch = prev.KeyEpoch
	}
	root, err := auth.AgentIDToPublicKey(rootKeyID)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, "accepted policy has an invalid issuer key")
		return orgSignerAuthority{}, false
	}
	history, err := prev.RotationHistory()
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, "accepted policy has invalid rotation history")
		return orgSignerAuthority{}, false
	}
	chain := append(append([]orgpolicy.RotationAttestation(nil), history...), extra...)
	authorized, err := orgpolicy.AuthorizedSigners(root, orgID, rootKeyEpoch, chain, orgPolicyNow())
	if err != nil {
		writeJSONError(w, http.StatusForbidden, "rotation chain is not rooted at the accepted policy signer")
		return orgSignerAuthority{}, false
	}
	return orgSignerAuthority{rootKeyID: rootKeyID, rootKeyEpoch: rootKeyEpoch, chain: chain, signers: authorized}, true
}

// decodeCappedJSON decodes a request body under a byte cap that covers the
// COMPLETE body, not just the first JSON value: the whole body is read through
// http.MaxBytesReader (so an unknown or lying Content-Length cannot get past
// it) and then decoded with json.Unmarshal, which rejects anything but
// whitespace after the value. Over the cap answers 413, any other failure 400.
// It returns false after writing the error.
func decodeCappedJSON(w http.ResponseWriter, r *http.Request, limit int64, dst any) bool {
	if r.ContentLength > limit {
		writeJSONError(w, http.StatusRequestEntityTooLarge, "request body exceeds the size limit")
		return false
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			writeJSONError(w, http.StatusRequestEntityTooLarge, "request body exceeds the size limit")
			return false
		}
		writeJSONError(w, http.StatusBadRequest, "invalid request body")
		return false
	}
	if err := json.Unmarshal(body, dst); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid request body")
		return false
	}
	return true
}

// handleOrgPolicyUpdate admits a delivered policy against the accepted state.
func (s *Server) handleOrgPolicyUpdate(w http.ResponseWriter, r *http.Request) {
	ps := s.orgPolicyStore(r.Context())
	if ps == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "org policy state is not configured on this node")
		return
	}
	orgID := strings.TrimSpace(chi.URLParam(r, "org_id"))
	if orgID == "" {
		writeJSONError(w, http.StatusBadRequest, "org_id is required")
		return
	}
	var req OrgPolicyUpdateRequest
	if !decodeCappedJSON(w, r, orgpolicy.MaxPolicyRequestBytes, &req) {
		return
	}
	if req.Policy == nil {
		writeJSONError(w, http.StatusBadRequest, "policy is required")
		return
	}
	if req.Policy.OrgID != orgID {
		writeJSONError(w, http.StatusBadRequest, "policy org does not match this org")
		return
	}

	prev, err := ps.LoadAccepted(orgID)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, "org policy state unavailable")
		return
	}
	if prev.Revision == 0 {
		// The first policy is only ever established by enrollment, where the
		// owner's token pins the signer. Accepting one here would let any caller
		// choose the trust root.
		writeJSONError(w, http.StatusConflict, "this node is not enrolled in the org; the first policy is set by enrollment")
		return
	}
	if req.Policy.Scope != prev.Scope {
		writeJSONError(w, http.StatusConflict, "policy scope does not match the enrolled node scope")
		return
	}

	authority, ok := resolveOrgSigners(w, prev, orgID, req.Attestations)
	if !ok {
		return
	}
	rootKeyID, rootKeyEpoch, chain, authorized := authority.rootKeyID, authority.rootKeyEpoch, authority.chain, authority.signers
	signer, err := orgpolicy.AuthorizedSignerForPolicy(req.Policy, authorized)
	if err != nil {
		writeJSONError(w, http.StatusForbidden, "policy is not signed by the org's currently authorized key/epoch")
		return
	}

	accepted, decision, notice, err := ps.ApplyPolicyWithAuthority(req.Policy, orgpolicy.PolicyAuthority{
		AuthorizedKey: signer.PublicKey,
		RootKeyID:     rootKeyID,
		RootKeyEpoch:  rootKeyEpoch,
		RotationChain: chain,
	})
	if err != nil {
		if err == orgpolicy.ErrPolicyStateConflict {
			writeJSONError(w, http.StatusConflict, "accepted policy changed during delivery; reload and retry")
			return
		}
		writeJSONError(w, http.StatusInternalServerError, "failed to apply org policy")
		return
	}

	resp := OrgPolicyUpdateResponse{Decision: decision, Accepted: accepted, Equivocation: notice}
	switch decision {
	case orgpolicy.DecisionApplied, orgpolicy.DecisionNoOpSameDigest:
		if decision == orgpolicy.DecisionApplied {
			s.nudgeIntroducedLinkPolicy()
		}
		writeJSON(w, http.StatusOK, resp)
	case orgpolicy.DecisionRejectedEquivocation:
		if s.OnEvent != nil && notice != nil {
			s.OnEvent("governance", "", "",
				"Org policy equivocation: org "+orgID+" signed two different policies at the same revision",
				map[string]any{
					"action":          "org_policy_equivocation",
					"org_id":          notice.OrgID,
					"revision":        notice.Revision,
					"accepted_digest": notice.AcceptedDigest,
					"conflict_digest": notice.ConflictDigest,
					"issuer_key_id":   notice.IssuerKeyID,
					"key_epoch":       notice.KeyEpoch,
				})
		}
		writeJSON(w, http.StatusConflict, resp)
	default: // DecisionRejectedRollback
		writeJSON(w, http.StatusConflict, resp)
	}
}

// handleOrgPolicyStatus returns the accepted state and the durable equivocation
// notice (if any), so the alarm stays visible after a restart.
func (s *Server) handleOrgPolicyStatus(w http.ResponseWriter, r *http.Request) {
	ps := s.orgPolicyStore(r.Context())
	if ps == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "org policy state is not configured on this node")
		return
	}
	orgID := strings.TrimSpace(chi.URLParam(r, "org_id"))
	if orgID == "" {
		writeJSONError(w, http.StatusBadRequest, "org_id is required")
		return
	}
	accepted, policy, err := ps.LoadAcceptedPolicy(orgID)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, "org policy state unavailable")
		return
	}
	if accepted.Revision == 0 {
		writeJSONError(w, http.StatusNotFound, "this node holds no policy for the org")
		return
	}
	notice, ok, err := ps.LoadEquivocation(orgID)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, "org policy state unavailable")
		return
	}
	now := orgPolicyNow()
	resp := OrgPolicyStatusResponse{Accepted: accepted, Policy: policy, Current: accepted.CurrentAt(now)}
	for _, op := range orgpolicy.Operations {
		resp.Operations = append(resp.Operations, orgpolicy.Gate(accepted, op, now, false))
	}
	if ok {
		resp.Equivocation = notice
	}
	acknowledgement, ackOK, err := ps.LoadEquivocationAcknowledgement(orgID)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, "org policy state unavailable")
		return
	}
	if ackOK {
		resp.EquivocationAcknowledgement = acknowledgement
		resp.EquivocationAcknowledged = notice != nil &&
			acknowledgement.ConflictDigest == notice.ConflictDigest
	}
	writeJSON(w, http.StatusOK, resp)
}

// handleOrgEquivocationAck durably acknowledges or dismisses one exact
// equivocation notice. Dismissal suppresses the persistent alarm state for that
// digest only; it cannot alter the accepted high-water mark or authorize the
// conflicting policy.
func (s *Server) handleOrgEquivocationAck(w http.ResponseWriter, r *http.Request) {
	if !s.requireNodeOperator(w, r) {
		return
	}
	ps := s.orgPolicyStore(r.Context())
	if ps == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "org policy state is not configured on this node")
		return
	}
	orgID := strings.TrimSpace(chi.URLParam(r, "org_id"))
	if orgID == "" {
		writeJSONError(w, http.StatusBadRequest, "org_id is required")
		return
	}
	var req OrgEquivocationAckRequest
	if !decodeCappedJSON(w, r, 8<<10, &req) {
		return
	}
	req.ConflictDigest = strings.TrimSpace(req.ConflictDigest)
	digestBytes, digestErr := hex.DecodeString(req.ConflictDigest)
	if digestErr != nil || len(digestBytes) != 32 ||
		hex.EncodeToString(digestBytes) != req.ConflictDigest {
		writeJSONError(w, http.StatusBadRequest, "conflict_digest must be a canonical SHA-256 digest")
		return
	}
	callerID := middleware.ContextAgentID(r.Context())
	acknowledgement, changed, err := ps.AcknowledgeEquivocation(
		orgID,
		req.ConflictDigest,
		req.Resolution,
		strings.TrimSpace(req.Note),
		callerID,
		orgPolicyNow(),
		req.ExpectedRevision,
	)
	switch {
	case errors.Is(err, orgpolicy.ErrEquivocationNotFound):
		writeJSONError(w, http.StatusNotFound, "no equivocation notice is present")
		return
	case errors.Is(err, orgpolicy.ErrEquivocationStale):
		writeJSONError(w, http.StatusConflict, "the equivocation notice changed; reload before acknowledging")
		return
	case errors.Is(err, orgpolicy.ErrEquivocationConflict):
		writeJSONError(w, http.StatusConflict, "the acknowledgement changed concurrently; reload and retry")
		return
	case err != nil:
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	accepted, err := ps.LoadAccepted(orgID)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, "org policy state unavailable")
		return
	}
	notice, _, err := ps.LoadEquivocation(orgID)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, "org policy state unavailable")
		return
	}
	if changed && s.OnEvent != nil {
		s.OnEvent(
			"governance", "", "",
			"Org policy equivocation "+string(req.Resolution)+" by operator",
			map[string]any{
				"action":          "org_policy_equivocation_" + string(req.Resolution),
				"org_id":          orgID,
				"revision":        acknowledgement.Revision,
				"conflict_digest": acknowledgement.ConflictDigest,
				"resolution":      acknowledgement.Resolution,
				"note":            acknowledgement.Note,
				"acknowledged_by": acknowledgement.AcknowledgedBy,
				"revision_id":     acknowledgement.RevisionID,
			},
		)
	}
	status := http.StatusOK
	if changed {
		status = http.StatusCreated
	}
	writeJSON(w, status, OrgEquivocationAckResponse{
		Accepted:        accepted,
		Equivocation:    notice,
		Acknowledgement: acknowledgement,
	})
}
