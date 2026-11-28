package contentvalidator

// Invocation authority is copied from the executing scoped app per submission.
// Registration is optional and remains dormant until a future supported governed
// app version activates it; legacy providers and RoleResolver are unchanged.

import "errors"

var ErrInvocationAuthorityUnavailable = errors.New("invocation authority unavailable")

// AuthorityInvocation binds immutable value metadata, not a boot-time app.
// Subject is the authenticated signing credential; EffectiveAuthority is the
// canonical principal selected by the normal active-fork submit authorization.
type AuthorityInvocation struct {
	ChainID                    string
	Height                     int64
	BlockTimeUnix              int64
	Subject                    string
	EffectiveAuthority         string
	Domain                     string
	RequestedDesignationDomain string
}

// ExactGrantEvidence is a raw EXACT tuple, never ancestor/group/federation
// effective access. Present=false is distinct from failed lookup (an error).
// Its interpretation as functional designation belongs to deployment policy.
type ExactGrantEvidence struct {
	Domain    string
	Grantee   string
	Granter   string
	Level     uint8
	ExpiresAt int64
	Present   bool
}

// InvocationAuthorityEvidence is a copied, bounded projection from the executing
// store. OrdinaryWriteAllowed must reuse official active-fork authorization,
// never a home-grown grant-only substitute. Neither this fact nor an RBAC role
// by itself designates a functional producer.
type InvocationAuthorityEvidence struct {
	Invocation       AuthorityInvocation
	EnrollmentActive bool
	// EnrollmentRole is the current normalized actor role, never stored legacy role.
	EnrollmentRole        string
	OrdinaryWriteAllowed  bool
	CurrentRootPrincipal  string
	ExactDesignationOwner string
	ExactGrant            ExactGrantEvidence
}

// InvocationAuthorityContext cannot be rebound by a validator. It holds a
// callback only for this invocation; a frozen registry must never retain it.
// The callback factory/wiring is deliberately NOT implemented by this proposal.
type InvocationAuthorityContext struct {
	invocation AuthorityInvocation
	lookup     func() (InvocationAuthorityEvidence, error)
}

func NewInvocationAuthorityContext(invocation AuthorityInvocation, lookup func() (InvocationAuthorityEvidence, error)) InvocationAuthorityContext {
	return InvocationAuthorityContext{invocation: invocation, lookup: lookup}
}

func (c InvocationAuthorityContext) Invocation() AuthorityInvocation { return c.invocation }

// Resolve rejects missing scope, errors and cross-invocation substitution.
// Returned fields are scalar values: mutating a caller's copy cannot alter
// consensus state, the captured scope, or another invocation's evidence.
func (c InvocationAuthorityContext) Resolve() (InvocationAuthorityEvidence, error) {
	i := c.invocation
	if c.lookup == nil || i.ChainID == "" || i.Height <= 0 || i.BlockTimeUnix <= 0 || i.Subject == "" || i.EffectiveAuthority == "" || i.Domain == "" || i.RequestedDesignationDomain == "" {
		return InvocationAuthorityEvidence{}, ErrInvocationAuthorityUnavailable
	}
	evidence, err := c.lookup()
	if err != nil || evidence.Invocation != i {
		return InvocationAuthorityEvidence{}, ErrInvocationAuthorityUnavailable
	}
	if evidence.ExactGrant.Present && (evidence.ExactGrant.Domain != i.RequestedDesignationDomain || evidence.ExactGrant.Grantee != i.EffectiveAuthority || evidence.ExactGrant.Level < 1 || evidence.ExactGrant.Level > 3 || evidence.ExactGrant.ExpiresAt < 0 || evidence.ExactGrant.Granter == "") {
		return InvocationAuthorityEvidence{}, ErrInvocationAuthorityUnavailable
	}
	return evidence, nil
}
