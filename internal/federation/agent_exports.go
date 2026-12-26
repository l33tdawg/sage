package federation

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/l33tdawg/sage/internal/store"
)

func (m *Manager) effectiveAgentExportDomainPermissions(
	ctx context.Context, peer *peerIdentity, policy *store.PeerRBACPolicy,
) ([]store.PeerRBACDomainPermission, error) {
	if peer == nil || policy == nil || m.badger == nil {
		return nil, nil
	}
	ss := m.syncStore()
	if ss == nil {
		return nil, errors.New("agent exports require the SQLite store backend")
	}
	exports, err := ss.ListActiveFederatedAgentExports(ctx, peer.ChainID)
	if err != nil {
		return nil, err
	}
	byOwner := make(map[string]store.FederatedAgentExport, len(exports))
	for _, export := range exports {
		if export.PeerAgentID != policy.PeerAgentID || export.PolicyEpoch != policy.PolicyEpoch ||
			export.RemoteCAPin != policy.RemoteCAPin {
			continue
		}
		eligible, eligibilityErr := m.localFederatedGuestAgentEligible(export.LocalAgentID)
		if eligibilityErr != nil {
			return nil, eligibilityErr
		}
		if eligible {
			byOwner[strings.ToLower(export.LocalAgentID)] = export
		}
	}
	domains, err := m.badger.ListRegisteredDomains()
	if err != nil {
		return nil, err
	}
	out := make([]store.PeerRBACDomainPermission, 0)
	seen := make(map[string]struct{})
	for _, domain := range domains {
		export, ok := byOwner[strings.ToLower(domain.OwnerAgentID)]
		if !ok || domain.DomainName == "" {
			continue
		}
		shared, sharedErr := m.badger.IsAppV23SharedDomain(domain.DomainName)
		if sharedErr != nil {
			return nil, sharedErr
		}
		if shared {
			continue
		}
		excluded := false
		for _, denied := range export.DomainExclusions {
			if DomainAllowed([]string{denied}, domain.DomainName) ||
				DomainAllowed([]string{domain.DomainName}, denied) {
				excluded = true
				break
			}
		}
		if excluded {
			continue
		}
		if _, duplicate := seen[domain.DomainName]; duplicate {
			continue
		}
		seen[domain.DomainName] = struct{}{}
		out = append(out, store.PeerRBACDomainPermission{Domain: domain.DomainName, Read: true})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Domain < out[j].Domain })
	return out, nil
}

func mergePeerRBACReadDomains(
	base, derived []store.PeerRBACDomainPermission,
) []store.PeerRBACDomainPermission {
	byDomain := make(map[string]store.PeerRBACDomainPermission, len(base)+len(derived))
	for _, permission := range append(append([]store.PeerRBACDomainPermission(nil), base...), derived...) {
		current := byDomain[permission.Domain]
		current.Domain = permission.Domain
		current.Read = current.Read || permission.Read || permission.Copy
		current.Copy = current.Copy || permission.Copy
		current.Write = false
		byDomain[current.Domain] = current
	}
	out := make([]store.PeerRBACDomainPermission, 0, len(byDomain))
	for _, permission := range byDomain {
		out = append(out, permission)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Domain < out[j].Domain })
	return out
}

// ListFederatedAgentExports returns the current connection generation's
// explicit local-agent exports. Historical rows from a retired generation are
// intentionally not projected into the live operator surface.
func (m *Manager) ListFederatedAgentExports(ctx context.Context, remoteChainID string) ([]store.FederatedAgentExport, error) {
	policy, err := m.GetPeerRBACPolicy(ctx, remoteChainID)
	if err != nil {
		return nil, err
	}
	if policy == nil {
		return nil, errors.New("agent exports require an active peer policy binding")
	}
	ss := m.syncStore()
	if ss == nil {
		return nil, errors.New("agent exports require the SQLite store backend")
	}
	exports, err := ss.ListFederatedAgentExports(ctx, remoteChainID)
	if err != nil {
		return nil, err
	}
	live := make([]store.FederatedAgentExport, 0, len(exports))
	for _, export := range exports {
		if export.PeerAgentID == policy.PeerAgentID && export.PolicyEpoch == policy.PolicyEpoch &&
			export.RemoteCAPin == policy.RemoteCAPin {
			live = append(live, export)
		}
	}
	return live, nil
}

// SetFederatedAgentExport creates, pauses, or resumes one explicit local-agent
// export. The caller supplies only mutable intent; the current JOIN generation
// is always derived from the live peer policy and frozen by the store CAS.
func (m *Manager) SetFederatedAgentExport(
	ctx context.Context,
	remoteChainID, localAgentID, state string,
	maxClassification uint8,
	domainExclusions []string,
	expectedRevision int64,
) (*store.FederatedAgentExport, error) {
	if !isCanonicalAgentID(localAgentID) {
		return nil, errors.New("a canonical local agent id is required")
	}
	localAgentID = strings.ToLower(localAgentID)
	if state == store.FederatedAgentExportStateActive {
		eligible, err := m.localFederatedGuestAgentEligible(localAgentID)
		if err != nil || !eligible {
			return nil, errors.New("only an active ordinary local agent may be exported")
		}
	}
	policy, err := m.GetPeerRBACPolicy(ctx, remoteChainID)
	if err != nil {
		return nil, err
	}
	if policy == nil {
		return nil, errors.New("agent exports require an active peer policy binding")
	}
	ss := m.syncStore()
	if ss == nil {
		return nil, errors.New("agent exports require the SQLite store backend")
	}
	releaseDelivery := m.beginPeerLinkedAuthorizationMutation(remoteChainID)
	defer releaseDelivery()
	return ss.PutBoundFederatedAgentExportCAS(ctx, store.FederatedAgentExport{
		RemoteChainID:     remoteChainID,
		LocalAgentID:      localAgentID,
		PeerAgentID:       policy.PeerAgentID,
		PolicyEpoch:       policy.PolicyEpoch,
		RemoteCAPin:       policy.RemoteCAPin,
		MaxClassification: maxClassification,
		DomainExclusions:  domainExclusions,
		Revision:          expectedRevision + 1,
		State:             state,
	}, expectedRevision)
}

// AgentTopicRule is the local operator's view of a saved owner-based Read
// rule. It is not a record-level decision and must never be sent to a peer.
type AgentTopicRule struct {
	Owner             string   `json:"owner_agent_id"`
	Name              string   `json:"owner_name,omitempty"`
	MaxClassification uint8    `json:"max_classification"`
	Revision          int64    `json:"revision"`
	Exclusions        []string `json:"-"`
}

// LocalAgentTopicRule checks the same owner and exclusions as peer queries,
// even when a direct topic rule also exists or the connection is paused.
func (m *Manager) LocalAgentTopicRule(ctx context.Context, policy *store.PeerRBACPolicy, domain string) (*AgentTopicRule, error) {
	if policy == nil || policy.RemoteChainID == "" || m.badger == nil || store.ValidateAppV23DomainName(domain) != nil {
		return nil, errors.New("agent sharing unavailable")
	}
	rule, err := m.resolveAgentTopic(ctx, policy.RemoteChainID, policy, domain)
	if rule != nil {
		if agent, lookupErr := m.badger.GetRegisteredAgent(rule.Owner); lookupErr == nil && agent != nil && agent.AgentID == rule.Owner {
			rule.Name = agent.Name
		}
	}
	return rule, err
}

// Re-evaluate ownership and standing on every plan, query and record filter;
// stale membership never follows a transferred domain.
func (m *Manager) resolveAgentTopic(ctx context.Context, chain string, policy *store.PeerRBACPolicy, domain string) (*AgentTopicRule, error) {
	owner, owningDomain, err := m.badger.ResolveAppV23OwningAncestor(domain)
	if err != nil {
		return nil, err
	}
	if owner == "" || owningDomain == "" || !isCanonicalAgentID(owner) {
		return nil, nil
	}
	owner = strings.ToLower(owner)
	shared, err := m.badger.IsAppV23SharedDomain(owningDomain)
	if err != nil || shared {
		return nil, err
	}
	ss := m.syncStore()
	if ss == nil {
		return nil, errors.New("agent exports require the SQLite store backend")
	}
	export, err := ss.GetFederatedAgentExport(ctx, chain, owner)
	if err != nil || export == nil {
		return nil, err
	}
	if export.State != store.FederatedAgentExportStateActive ||
		export.PeerAgentID != policy.PeerAgentID ||
		export.PolicyEpoch != policy.PolicyEpoch ||
		export.RemoteCAPin != policy.RemoteCAPin {
		return nil, nil
	}
	eligible, err := m.localFederatedGuestAgentEligible(owner)
	if err != nil || !eligible {
		return nil, err
	}
	for _, excluded := range export.DomainExclusions {
		// An ancestor query can return a denied child, so either-direction
		// overlap is denied. Sibling subtrees remain independent.
		if DomainAllowed([]string{excluded}, domain) || DomainAllowed([]string{domain}, excluded) {
			return nil, nil
		}
	}
	return &AgentTopicRule{
		Owner: owner, MaxClassification: export.MaxClassification,
		Revision: export.Revision, Exclusions: export.DomainExclusions,
	}, nil
}

func (m *Manager) peerDomainExportCeiling(
	ctx context.Context,
	peer *peerIdentity,
	agreement *store.CrossFedRecord,
	domain string,
) (uint8, error) {
	policy, err := m.getPeerRBACPolicyForAgreement(ctx, agreement)
	if err != nil {
		return 0, err
	}
	if policy == nil || policy.Paused {
		return 0, errors.New("peer Read export is inactive")
	}
	if peerRBACAllowsRead(policy, domain) {
		return uint8(store.ClearanceTopSecret), nil
	}
	if peer == nil || m.badger == nil || domain == "" {
		return 0, fmt.Errorf("domain %q is not exported to this peer", domain)
	}
	rule, err := m.resolveAgentTopic(ctx, peer.ChainID, policy, domain)
	if err != nil {
		return 0, err
	}
	if rule == nil {
		return 0, fmt.Errorf("domain %q is not exported to this peer", domain)
	}
	return rule.MaxClassification, nil
}
