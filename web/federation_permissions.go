package web

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/go-chi/chi/v5"

	"github.com/l33tdawg/sage/internal/federation"
	"github.com/l33tdawg/sage/internal/memory"
	"github.com/l33tdawg/sage/internal/store"
)

// federationShareableDomain is deliberately identity-free: the local
// dashboard needs enough information to explain why a domain is selectable,
// but a peer must never receive local owner topology.
type federationShareableDomain struct {
	Domain      string                       `json:"domain"`
	MemoryCount int                          `json:"memory_count"`
	Authority   string                       `json:"authority"`
	CanShare    bool                         `json:"can_share"`
	CopySources []federationDomainCopySource `json:"copy_sources,omitempty"`
}

type federationDomainCopySource struct {
	ChainID     string `json:"chain_id"`
	MemoryCount int    `json:"memory_count"`
}

type syncCopySourceLister interface {
	ListAdmittedSyncCopySources(context.Context) ([]store.SyncCopySourceSummary, error)
}

// handleFedShareableDomains returns the local operator's existing-domain
// catalogue. It unions the AppHash-visible domain registry (including domains
// with zero memories) with the serving store's observed domains. Creation is
// intentionally absent from this surface: federation grants select existing
// work; they do not create new domain namespaces as a side effect.
func (h *DashboardHandler) handleFedShareableDomains(w http.ResponseWriter, r *http.Request) {
	if !h.isFederationMutationOperatorRequest(r) {
		fedWriteErr(w, http.StatusForbidden, "Federation permissions require the local node operator.")
		return
	}
	if h.BadgerStore == nil {
		fedWriteErr(w, http.StatusNotImplemented, "On-chain domain RBAC is unavailable on this node.")
		return
	}

	out, err := h.federationShareableDomains(r.Context())
	if err != nil {
		fedWriteErr(w, http.StatusInternalServerError, "Failed to read the local domain catalogue.")
		return
	}
	fedWriteJSON(w, http.StatusOK, map[string]any{"domains": out})
}

func (h *DashboardHandler) federationShareableDomains(ctx context.Context) ([]federationShareableDomain, error) {
	return h.federationDomainCatalogue(ctx, true)
}

// Permission changes need domain authority, not the history of every copy.
func (h *DashboardHandler) federationDomainCatalogue(ctx context.Context, includeSources bool) ([]federationShareableDomain, error) {
	counts := map[string]int{}
	copySources := map[string][]federationDomainCopySource{}
	if h.store != nil {
		stats, err := h.cerebrumVisibleStats(ctx)
		if err != nil {
			return nil, err
		}
		if stats != nil {
			for domain, count := range stats.ByDomain {
				if domain != "" {
					counts[domain] = count
				}
			}
		}
		if includeSources && h.appV23IsActive() {
			if err := h.visibleCopySources(ctx, copySources); err != nil {
				return nil, err
			}
		} else if lister, ok := h.store.(syncCopySourceLister); includeSources && ok {
			sources, sourceErr := lister.ListAdmittedSyncCopySources(ctx)
			if sourceErr != nil {
				return nil, sourceErr
			}
			for _, source := range sources {
				if source.DomainTag == "" || source.OriginChainID == "" || source.MemoryCount <= 0 {
					continue
				}
				copySources[source.DomainTag] = append(copySources[source.DomainTag], federationDomainCopySource{
					ChainID: source.OriginChainID, MemoryCount: source.MemoryCount,
				})
			}
		}
	}

	registered, err := h.BadgerStore.ListRegisteredDomains()
	if err != nil {
		return nil, err
	}
	for _, domain := range registered {
		if isCerebrumInternalMemoryDomain(domain.DomainName) {
			continue
		}
		if _, ok := counts[domain.DomainName]; !ok {
			counts[domain.DomainName] = 0
		}
	}

	operatorID := h.NodeOperatorAgentID
	isAdmin := false
	if h.appV23IsActive() {
		// Root handover leaves NodeOperatorAgentID attached to the stable
		// federation transport identity. Sharing authority follows the live
		// consensus Root instead; CEREBRUM/Admin locality is enforced by the
		// route gate before this read model is built.
		if root, rootErr := h.BadgerStore.GetAppV23Root(); rootErr == nil && root != nil {
			operatorID = root.CredentialID
			isAdmin = true
		}
	} else if operatorID != "" {
		if agent, getErr := h.BadgerStore.GetRegisteredAgent(operatorID); getErr == nil && agent != nil {
			isAdmin = agent.Role == "admin"
		}
	}
	out := make([]federationShareableDomain, 0, len(counts))
	for domain, count := range counts {
		if isCerebrumInternalMemoryDomain(domain) {
			continue
		}
		authority := "unavailable"
		canShare := false
		switch {
		case isAdmin:
			authority, canShare = "admin", true
		case h.isSharedDomain(domain):
			authority, canShare = "shared", true
		case operatorID != "":
			owner, ownedDomain, resolveErr := h.resolveEffectiveOwningAncestor(domain)
			if resolveErr == nil && owner == operatorID {
				canShare = true
				if ownedDomain == domain {
					authority = "owner"
				} else {
					authority = "ancestor_owner"
				}
			}
		}
		out = append(out, federationShareableDomain{
			Domain: domain, MemoryCount: count, Authority: authority, CanShare: canShare,
			CopySources: copySources[domain],
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Domain < out[j].Domain })
	return out, nil
}

type peerRBACPolicyDriver interface {
	ResolvePeerOperatorAgentID(context.Context, string) (string, error)
	GetPeerRBACPolicy(context.Context, string) (*store.PeerRBACPolicy, error)
	ReplacePeerRBACPolicy(context.Context, string, []store.PeerRBACDomainPermission) (*store.PeerRBACPolicy, error)
}

type peerRBACPauseDriver interface {
	peerRBACPolicyDriver
	SetPeerRBACPaused(context.Context, string, bool) (*store.PeerRBACPolicy, error)
}

type directionalSyncPolicyMutationDriver interface {
	UpdateDirectionalSyncPolicy(context.Context, string, *[]string, *[]string) (*federation.DirectionalSyncPolicyResult, error)
	ReconcileDirectionalPublishToPeerRBAC(context.Context, string) (*federation.DirectionalSyncPolicyResult, error)
}

func legacyDomainPermissions(domains []string) []store.PeerRBACDomainPermission {
	out := make([]store.PeerRBACDomainPermission, 0, len(domains))
	for _, domain := range domains {
		if domain != "" {
			out = append(out, store.PeerRBACDomainPermission{Domain: domain, Read: true})
		}
	}
	return out
}

// An admission can outlive a visible record. Match Source trail's binding
// and classification checks in batches without querying a peer.
func (h *DashboardHandler) visibleCopySources(ctx context.Context, out map[string][]federationDomainCopySource) error {
	pager, ok := h.store.(interface {
		ListSyncCopyProjectionPage(context.Context, string, string) ([]*memory.MemoryRecord, []store.SyncOrigin, error)
	})
	if !ok {
		return nil
	}
	var chain, id string
	for {
		records, origins, err := pager.ListSyncCopyProjectionPage(ctx, chain, id)
		if err != nil {
			return err
		}
		if len(records) == 0 {
			return nil
		}
		checks, err := h.BadgerStore.ClassifyMemoryProjections(records)
		if err != nil {
			return err
		}
		for i, r := range records {
			o := &origins[i]
			chain, id = o.OriginChainID, o.OriginMemoryID
			if checks[i].Err != nil || chain == h.LineageChainID || isCerebrumInternalMemoryDomain(r.DomainTag) ||
				!federation.MatchesSyncOrigin(o, r.MemoryID, r.DomainTag, hex.EncodeToString(r.ContentHash)) {
				continue
			}
			rows := out[r.DomainTag]
			if len(rows) == 0 || rows[len(rows)-1].ChainID != chain {
				rows = append(rows, federationDomainCopySource{ChainID: chain})
			}
			rows[len(rows)-1].MemoryCount++
			out[r.DomainTag] = rows
		}
	}
}

func clonePeerPermissions(in []store.PeerRBACDomainPermission) []store.PeerRBACDomainPermission {
	out := append([]store.PeerRBACDomainPermission(nil), in...)
	for i := range out {
		// The field remains in the versioned wire shape, but v11.9 never presents
		// an ordinary reusable AccessGrant as connection-scoped Write authority.
		out[i].Write = false
		out[i].Read = out[i].Read || out[i].Copy
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Domain < out[j].Domain })
	if out == nil {
		out = []store.PeerRBACDomainPermission{}
	}
	return out
}

func peerRBACGrantPermissions(in []federation.PeerRBACDomainGrant) []store.PeerRBACDomainPermission {
	out := make([]store.PeerRBACDomainPermission, 0, len(in))
	for _, grant := range in {
		out = append(out, store.PeerRBACDomainPermission{
			Domain: grant.Domain,
			Read:   grant.Read,
			Write:  grant.Write,
			Copy:   grant.Copy,
		})
	}
	return clonePeerPermissions(out)
}

// The editor replaces every outgoing rule. Bind the review to this pairing,
// including legacy grants, pause state and the monotonically advancing revision.
// Do not include remote offers or subscriptions: they are separate edits.
func sharingVersion(agreement *store.CrossFedRecord, policy *store.PeerRBACPolicy) string {
	if policy != nil {
		snapshot := *policy
		snapshot.Domains = clonePeerPermissions(policy.Domains)
		policy = &snapshot
	}
	data, _ := json.Marshal(struct {
		Agreement *store.CrossFedRecord
		Policy    *store.PeerRBACPolicy
	}{agreement, policy})
	return fmt.Sprintf("%x", sha256.Sum256(data))
}

type agentTopicRuleDriver interface {
	LocalAgentTopicRule(context.Context, *store.PeerRBACPolicy, string) (*federation.AgentTopicRule, error)
}

// handleFedPermissionsGet presents the two independent directions together:
// local grants are editable here; remote grants are an authenticated snapshot
// advertised by the peer and remain read-only on this node.
func (h *DashboardHandler) handleFedPermissionsGet(w http.ResponseWriter, r *http.Request) {
	if !h.isFederationMutationOperatorRequest(r) {
		fedWriteErr(w, http.StatusForbidden, "Federation permissions require the local node operator.")
		return
	}
	if !h.fedReady(w) {
		return
	}
	chain := chi.URLParam(r, "chain_id")
	// Keep the operator's selected topic out of URLs and never forward it.
	topic, err := url.PathUnescape(r.Header.Get("X-SAGE-Local-Topic"))
	owner := r.Header.Get("X-SAGE-Review-Owner")
	if err != nil || (owner != "" && topic == "") || topic != "" && (r.URL.Query().Get("live") != "0" || store.ValidateAppV23DomainName(topic) != nil) {
		fedWriteErr(w, http.StatusBadRequest, "Topic review requires a valid local topic and live=0.")
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	agreement := h.findAgreement(chain)
	if agreement == nil {
		fedWriteErr(w, http.StatusConflict, "No active agreement for this connection.")
		return
	}
	driver, ok := h.Federation.(peerRBACPolicyDriver)
	if !ok {
		fedWriteErr(w, http.StatusNotImplemented, "Peer RBAC is unavailable on this node.")
		return
	}

	ss := h.syncStore()
	if ss == nil {
		fedWriteErr(w, http.StatusNotImplemented, "Peer RBAC requires the SQLite store backend.")
		return
	}
	unlock := ss.LockSyncPolicyRead()
	localPolicy, err := driver.GetPeerRBACPolicy(r.Context(), chain)
	if err != nil {
		unlock()
		fedWriteErr(w, http.StatusInternalServerError, "Failed to read local peer permissions.")
		return
	}
	localPublish, publishErr := ss.GetDirectionalSyncDomains(r.Context(), chain, store.SyncDirectionLocalPublish)
	var topicReview map[string]any
	var selected *federation.AgentTopicRule
	if topic != "" && localPolicy != nil && localPolicy.RemoteChainID == chain {
		if reviewer, ok := driver.(agentTopicRuleDriver); ok {
			if rule, reviewErr := reviewer.LocalAgentTopicRule(r.Context(), localPolicy, topic); reviewErr == nil {
				topicReview = map[string]any{"topic": topic, "operator": localPolicy.PeerAgentID, "rule": rule}
				if owner != "" && rule != nil && rule.Owner == owner {
					selected = rule
				}
			}
		}
	}
	unlock()
	if owner != "" {
		if selected == nil {
			fedWriteErr(w, http.StatusConflict, "The topic owner or sharing rule changed.")
			return
		}
		owned, err := h.federatedAgentOwnedShareableDomains(r.Context(), owner)
		if err != nil || len(owned) == 0 {
			fedWriteErr(w, http.StatusConflict, "Could not verify the owner's topics.")
			return
		}
		topicReview["owned_topics"] = owned
		topicReview["exclusions"] = append([]string{}, selected.Exclusions...)
	}
	if publishErr != nil {
		fedWriteErr(w, http.StatusInternalServerError, "Failed to verify Copy delivery alignment.")
		return
	}
	localLegacy := localPolicy == nil
	local := legacyDomainPermissions(agreement.AllowedDomains)
	if localPolicy != nil {
		local = clonePeerPermissions(localPolicy.Domains)
	}
	expectedPublish := make([]string, 0)
	for _, permission := range local {
		if permission.Copy {
			expectedPublish = append(expectedPublish, permission.Domain)
		}
	}
	copyAlignmentPending := !slices.Equal(expectedPublish, localPublish)

	remote := []store.PeerRBACDomainPermission{}
	remoteKnown := false
	remoteLegacy := false
	var status *federation.StatusResponse
	var statusErr error
	if r.URL.Query().Get("live") != "0" {
		ctx, cancel := context.WithTimeout(r.Context(), fedStatusTimeout)
		defer cancel()
		status, statusErr = h.Federation.PeerStatus(ctx, chain)
		if statusErr == nil && status != nil {
			switch {
			case status.PeerRBACGrant != nil:
				remote = peerRBACGrantPermissions(status.PeerRBACGrant.Domains)
				remoteKnown = true
			case status.SharingGrant != nil:
				remote = legacyDomainPermissions(status.SharingGrant.AllowedDomains)
				remoteKnown = true
				remoteLegacy = true
			}
		}
	}

	response := map[string]any{
		"remote_chain_id":        chain,
		"local_permissions":      local,
		"sharing_version":        sharingVersion(agreement, localPolicy),
		"local_legacy":           localLegacy,
		"local_paused":           localPolicy != nil && localPolicy.Paused,
		"copy_alignment_pending": copyAlignmentPending,
		"remote_permissions":     remote,
		"remote_known":           remoteKnown,
		"remote_legacy":          remoteLegacy,
		"remote_paused":          statusErr == nil && status != nil && status.PeerRBACGrant != nil && status.PeerRBACGrant.Paused,
	}
	if topicReview != nil {
		response["local_agent_review"] = topicReview
	}
	fedWriteJSON(w, http.StatusOK, response)
}

// handleFedPause is the everyday temporary disconnect control. It preserves
// trust and the complete saved domain snapshot while all authorization paths
// evaluate the local grant as deny-all. Revoke is intentionally separate.
func (h *DashboardHandler) handleFedPause(w http.ResponseWriter, r *http.Request) {
	if !h.isFederationMutationOperatorRequest(r) {
		fedWriteErr(w, http.StatusForbidden, "Pausing federation sharing requires the local node operator.")
		return
	}
	if !h.fedReady(w) {
		return
	}
	h.federationPolicyMu.Lock()
	defer h.federationPolicyMu.Unlock()
	chain := chi.URLParam(r, "chain_id")
	agreement := h.findAgreement(chain)
	if agreement == nil {
		fedWriteErr(w, http.StatusConflict, "No active agreement for this connection.")
		return
	}
	driver, ok := h.Federation.(peerRBACPauseDriver)
	if !ok {
		fedWriteErr(w, http.StatusNotImplemented, "Peer RBAC pause is unavailable on this node.")
		return
	}
	var body struct {
		Paused *bool `json:"paused"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&body); err != nil || body.Paused == nil {
		fedWriteErr(w, http.StatusBadRequest, "Expected {\"paused\": true|false}.")
		return
	}
	policy, err := driver.SetPeerRBACPaused(r.Context(), chain, *body.Paused)
	if err != nil {
		fedWriteErr(w, http.StatusConflict, err.Error())
		return
	}
	// Let the requesting editor advance only from this exact snapshot with
	// the opposite pause state. A different revision or pairing still conflicts.
	opposite := *policy
	opposite.Paused = !policy.Paused
	fedWriteJSON(w, http.StatusOK, map[string]any{
		"opposite_pause_version": sharingVersion(agreement, &opposite),
		"sharing_version":        sharingVersion(agreement, policy),
		"remote_chain_id":        chain,
		"paused":                 policy.Paused,
		"permissions":            clonePeerPermissions(policy.Domains),
	})
}

func normalizeRequestedPeerPermissions(entries []store.PeerRBACDomainPermission) ([]store.PeerRBACDomainPermission, error) {
	if len(entries) > 512 {
		return nil, fmt.Errorf("a peer permission snapshot is capped at 512 domains")
	}
	byDomain := make(map[string]store.PeerRBACDomainPermission, len(entries))
	for _, entry := range entries {
		entry.Domain = strings.TrimSpace(entry.Domain)
		if entry.Domain == "" || entry.Domain == "*" {
			return nil, fmt.Errorf("permissions must name concrete existing domains")
		}
		if entry.Write {
			return nil, fmt.Errorf("write is unavailable until federation has a consensus-bound ingress capability; use Read or Copy")
		}
		if entry.Copy {
			entry.Read = true
		}
		if !entry.Read {
			entry.Copy = false
		}
		if entry.Read {
			byDomain[entry.Domain] = entry
		}
	}
	out := make([]store.PeerRBACDomainPermission, 0, len(byDomain))
	for _, entry := range byDomain {
		out = append(out, entry)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Domain < out[j].Domain })
	return out, nil
}

// handleFedPermissionsPut replaces this node's directional Read/Copy snapshot.
// Write is rejected until a distinct consensus-bound ingress capability exists.
// Preview-era managed AccessGrant rows are cleanup-only and are revoked here;
// no permission save can mint a new ordinary agent grant.
func (h *DashboardHandler) handleFedPermissionsPut(w http.ResponseWriter, r *http.Request) {
	if !h.isFederationMutationOperatorRequest(r) {
		fedWriteErr(w, http.StatusForbidden, "Changing federation permissions requires the local node operator.")
		return
	}
	if !h.fedReady(w) {
		return
	}
	h.federationPolicyMu.Lock()
	defer h.federationPolicyMu.Unlock()
	chain := chi.URLParam(r, "chain_id")
	agreement := h.findAgreement(chain)
	if agreement == nil {
		fedWriteErr(w, http.StatusConflict, "No active agreement for this connection.")
		return
	}
	driver, ok := h.Federation.(peerRBACPolicyDriver)
	if !ok {
		fedWriteErr(w, http.StatusNotImplemented, "Peer RBAC is unavailable on this node.")
		return
	}
	var body struct {
		Permissions     []store.PeerRBACDomainPermission `json:"permissions"`
		ExpectedVersion string                           `json:"expected_version"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&body); err != nil {
		fedWriteErr(w, http.StatusBadRequest, "Expected {\"permissions\": [...]}.")
		return
	}
	if body.Permissions == nil {
		fedWriteErr(w, http.StatusBadRequest, "Provide the complete permissions list. Use an empty list to stop sharing all topics.")
		return
	}
	if body.ExpectedVersion == "" {
		fedWriteErr(w, http.StatusPreconditionRequired, "Reload sharing rules before saving changes.")
		return
	}
	currentPolicy, err := driver.GetPeerRBACPolicy(r.Context(), chain)
	if err != nil {
		fedWriteErr(w, http.StatusInternalServerError, "Failed to recheck the local peer policy.")
		return
	}
	if body.ExpectedVersion != sharingVersion(agreement, currentPolicy) {
		fedWriteErr(w, http.StatusPreconditionFailed, "Sharing rules changed since you opened this review. Your changes were not saved.")
		return
	}
	desired, err := normalizeRequestedPeerPermissions(body.Permissions)
	if err != nil {
		fedWriteErr(w, http.StatusBadRequest, err.Error())
		return
	}

	catalog, err := h.federationDomainCatalogue(r.Context(), false)
	if err != nil {
		fedWriteErr(w, http.StatusInternalServerError, "Failed to verify the local domain catalogue.")
		return
	}
	allowed := make(map[string]bool, len(catalog))
	for _, entry := range catalog {
		allowed[entry.Domain] = entry.CanShare
	}
	for _, entry := range desired {
		if canShare, exists := allowed[entry.Domain]; !exists || !canShare {
			fedWriteErr(w, http.StatusForbidden, "Domain "+strconv.Quote(entry.Domain)+" is not an existing domain controlled by this operator.")
			return
		}
	}

	peerAgentID, err := driver.ResolvePeerOperatorAgentID(r.Context(), chain)
	if err != nil || peerAgentID == "" {
		fedWriteErr(w, http.StatusConflict, "The peer operator identity is not safely bound. Re-pair this legacy connection before changing RBAC.")
		return
	}
	ss := h.syncStore()
	if ss == nil {
		fedWriteErr(w, http.StatusNotImplemented, "Peer RBAC requires the SQLite store backend.")
		return
	}
	// Preflight every fallible dependency before the authoritative RBAC snapshot
	// changes. In particular, an empty Copy selection must still clear a stale
	// publisher lane, and a failed Subscribe read must never be mistaken for an
	// intentional request to erase this receiver's independent Copy choices.
	managed, err := ss.ListManagedPeerAccessGrants(r.Context(), chain)
	if err != nil {
		fedWriteErr(w, http.StatusInternalServerError, "Permissions were not changed because legacy grant cleanup could not be prepared.")
		return
	}
	syncDriver, ok := h.Federation.(directionalSyncPolicyMutationDriver)
	if !ok {
		fedWriteErr(w, http.StatusNotImplemented, "Permissions were not changed because Copy alignment is unavailable on this node.")
		return
	}
	copyDomains := make([]string, 0)
	for _, entry := range desired {
		if entry.Copy {
			copyDomains = append(copyDomains, entry.Domain)
		}
	}
	// First remove any already-stale Publish entries under the old RBAC snapshot.
	// This mutation is narrowing-only and preserves Subscribe atomically, so the
	// following RBAC replacement cannot activate an old Copy lane even if final
	// delivery alignment fails.
	if _, reconcileErr := syncDriver.ReconcileDirectionalPublishToPeerRBAC(r.Context(), chain); reconcileErr != nil {
		fedWriteErr(w, http.StatusConflict, "Permissions were not changed because existing Copy delivery could not be made safe. Retry Save what I share. ("+reconcileErr.Error()+")")
		return
	}
	policyChanged := currentPolicy == nil || currentPolicy.Revision <= 0 || !slices.Equal(clonePeerPermissions(currentPolicy.Domains), desired)
	policy := currentPolicy
	if policyChanged {
		policy, err = driver.ReplacePeerRBACPolicy(r.Context(), chain, desired)
		if err != nil {
			fedWriteErr(w, http.StatusInternalServerError, "Failed to replace the local peer policy.")
			return
		}
	}
	if _, syncErr := syncDriver.UpdateDirectionalSyncPolicy(r.Context(), chain, &copyDomains, nil); syncErr != nil {
		fedWriteJSON(w, http.StatusConflict, map[string]any{
			"error":                  "Permissions were saved, but Copy delivery could not finish. Retry copy delivery to apply the saved rules.",
			"remote_chain_id":        chain,
			"local_permissions":      clonePeerPermissions(policy.Domains),
			"sharing_version":        sharingVersion(agreement, policy),
			"policy_replaced":        policyChanged,
			"copy_alignment_pending": true,
		})
		return
	}
	warnings := make([]string, 0)
	grantResults := make([]grantResult, 0)

	// Every retained row is preview-era cleanup provenance. v11.9 never treats
	// one as desired authorization, even if a stale policy once carried Write.
	for _, grant := range managed {
		grant.State = store.ManagedPeerGrantPendingRevoke
		if markErr := ss.UpsertManagedPeerAccessGrant(r.Context(), grant); markErr != nil {
			warnings = append(warnings, grant.Domain+": grant cleanup could not be queued")
			continue
		}
		level, expiresAt, granterID, grantErr := h.BadgerStore.GetAccessGrant(grant.Domain, grant.PeerAgentID)
		switch {
		case errors.Is(grantErr, store.ErrAccessGrantNotFound):
			if deleteErr := ss.DeleteManagedPeerAccessGrant(r.Context(), grant.RemoteChainID, grant.PeerAgentID, grant.Domain); deleteErr != nil {
				warnings = append(warnings, grant.Domain+": cleaned grant ledger row could not be removed")
			}
			continue
		case grantErr != nil:
			warnings = append(warnings, grant.Domain+": could not verify grant cleanup; background reconciliation will retry")
			continue
		case grant.GranterID == "":
			warnings = append(warnings, grant.Domain+": grant provenance is unknown; refusing automatic revoke")
			continue
		case level != grant.Level || expiresAt != 0 || granterID != grant.GranterID:
			if deleteErr := ss.DeleteManagedPeerAccessGrant(r.Context(), grant.RemoteChainID, grant.PeerAgentID, grant.Domain); deleteErr != nil {
				warnings = append(warnings, grant.Domain+": externally changed grant could not be released from tracking")
			}
			continue
		}
		result := h.revokeFederationManagedGrant(grant.Domain, grant.PeerAgentID)
		grantResults = append(grantResults, result)
		if !result.OK {
			warnings = append(warnings, grant.Domain+": "+result.Error)
			continue
		}
		if _, _, _, remainingErr := h.BadgerStore.GetAccessGrant(grant.Domain, grant.PeerAgentID); !errors.Is(remainingErr, store.ErrAccessGrantNotFound) {
			if remainingErr == nil {
				warnings = append(warnings, grant.Domain+": grant still exists after revoke; background reconciliation will retry")
			} else {
				warnings = append(warnings, grant.Domain+": grant removal could not be verified; background reconciliation will retry")
			}
			continue
		}
		if deleteErr := ss.DeleteManagedPeerAccessGrant(r.Context(), grant.RemoteChainID, grant.PeerAgentID, grant.Domain); deleteErr != nil {
			warnings = append(warnings, grant.Domain+": cleaned grant ledger row could not be removed")
		}
	}

	fedWriteJSON(w, http.StatusOK, map[string]any{
		"remote_chain_id":   chain,
		"local_permissions": clonePeerPermissions(policy.Domains),
		"sharing_version":   sharingVersion(agreement, policy),
		"local_paused":      policy.Paused,
		"grant_results":     grantResults,
		"warnings":          warnings,
		"policy_replaced":   policyChanged,
	})
}
