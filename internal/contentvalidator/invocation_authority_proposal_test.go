package contentvalidator

import (
	"errors"
	"testing"
)

func proposalInvocation() AuthorityInvocation {
	return AuthorityInvocation{ChainID: "test-chain", Height: 381372, BlockTimeUnix: 1800000000, Subject: "credential", EffectiveAuthority: "principal", Domain: "blue-observation", RequestedDesignationDomain: "blue-observation-producer"}
}

func TestProposalInvocationRejectsCrossScopeEvidence(t *testing.T) {
	original := proposalInvocation()
	cases := map[string]func(*AuthorityInvocation){
		"chain":               func(v *AuthorityInvocation) { v.ChainID = "other" },
		"height":              func(v *AuthorityInvocation) { v.Height++ },
		"block_time":          func(v *AuthorityInvocation) { v.BlockTimeUnix++ },
		"subject":             func(v *AuthorityInvocation) { v.Subject = "other" },
		"effective_principal": func(v *AuthorityInvocation) { v.EffectiveAuthority = "other" },
		"domain":              func(v *AuthorityInvocation) { v.Domain = "other" },
		"designation_domain":  func(v *AuthorityInvocation) { v.RequestedDesignationDomain = "other" },
	}
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			changed := original
			change(&changed)
			context := NewInvocationAuthorityContext(original, func() (InvocationAuthorityEvidence, error) {
				return InvocationAuthorityEvidence{Invocation: changed}, nil
			})
			if _, err := context.Resolve(); !errors.Is(err, ErrInvocationAuthorityUnavailable) {
				t.Fatal("cross-scope evidence accepted")
			}
		})
	}
}

func TestProposalInvocationNoUnknownOrErrorFallback(t *testing.T) {
	context := NewInvocationAuthorityContext(proposalInvocation(), nil)
	if _, err := context.Resolve(); err == nil {
		t.Fatal("nil lookup accepted")
	}
	context = NewInvocationAuthorityContext(proposalInvocation(), func() (InvocationAuthorityEvidence, error) {
		return InvocationAuthorityEvidence{}, errors.New("private backend detail")
	})
	if _, err := context.Resolve(); err != ErrInvocationAuthorityUnavailable {
		t.Fatal("backend error leaked or allowed")
	}
}

func TestProposalInvocationEvidenceIsValueCopyAndPerCall(t *testing.T) {
	invocation := proposalInvocation()
	calls := 0
	context := NewInvocationAuthorityContext(invocation, func() (InvocationAuthorityEvidence, error) {
		calls++
		return InvocationAuthorityEvidence{Invocation: invocation, EnrollmentActive: true, OrdinaryWriteAllowed: true}, nil
	})
	first, err := context.Resolve()
	if err != nil {
		t.Fatal(err)
	}
	first.Invocation.Domain = "forged"
	first.EnrollmentActive = false
	second, err := context.Resolve()
	if err != nil || second.Invocation != invocation || !second.EnrollmentActive || calls != 2 {
		t.Fatal("scope mutated or unrelated cache reused")
	}
	if context.Invocation() != invocation {
		t.Fatal("caller changed captured scope")
	}
}

func TestProposalInvocationRejectsNonExactGrantTuple(t *testing.T) {
	invocation := proposalInvocation()
	grant := ExactGrantEvidence{Domain: invocation.RequestedDesignationDomain, Grantee: invocation.EffectiveAuthority, Granter: "owner", Level: 2, Present: true}
	for _, change := range []func(*ExactGrantEvidence){
		func(g *ExactGrantEvidence) { g.Domain = "ancestor" }, func(g *ExactGrantEvidence) { g.Grantee = "other" },
		func(g *ExactGrantEvidence) { g.Level = 0 }, func(g *ExactGrantEvidence) { g.Level = 4 },
		func(g *ExactGrantEvidence) { g.ExpiresAt = -1 }, func(g *ExactGrantEvidence) { g.Granter = "" },
	} {
		bad := grant
		change(&bad)
		context := NewInvocationAuthorityContext(invocation, func() (InvocationAuthorityEvidence, error) {
			return InvocationAuthorityEvidence{Invocation: invocation, ExactGrant: bad}, nil
		})
		if _, err := context.Resolve(); err == nil {
			t.Fatal("nonexact/malformed grant accepted")
		}
	}
}

func TestProposalOrdinaryWriteDoesNotAssertFunctionalAssignment(t *testing.T) {
	invocation := proposalInvocation()
	context := NewInvocationAuthorityContext(invocation, func() (InvocationAuthorityEvidence, error) {
		return InvocationAuthorityEvidence{Invocation: invocation, EnrollmentActive: true, OrdinaryWriteAllowed: true}, nil
	})
	evidence, err := context.Resolve()
	if err != nil {
		t.Fatal(err)
	}
	if evidence.ExactGrant.Present {
		t.Fatal("ordinary write manufactured exact designation")
	}
	// No function-authority Allowed field exists. Product policy/activation must
	// make a separately reviewed decision; this contract does not grant anything.
}

func TestProposalDedicatedDesignationPolicy(t *testing.T) {
	i := proposalInvocation()
	good := InvocationAuthorityEvidence{Invocation: i, EnrollmentActive: true, EnrollmentRole: "member", OrdinaryWriteAllowed: true, CurrentRootPrincipal: "root", ExactDesignationOwner: "root", ExactGrant: ExactGrantEvidence{Domain: i.RequestedDesignationDomain, Grantee: i.EffectiveAuthority, Granter: "root", Level: 1, Present: true}}
	check := func(e InvocationAuthorityEvidence, boundary int64) bool {
		return proposalBlueObservationProducer(NewInvocationAuthorityContext(e.Invocation, func() (InvocationAuthorityEvidence, error) { return e, nil }), boundary)
	}
	if !check(good, 381372) {
		t.Fatal("explicit exact designation refused")
	}
	cases := map[string]func(*InvocationAuthorityEvidence){
		"ordinary_write_only": func(e *InvocationAuthorityEvidence) { e.ExactGrant.Present = false },
		"admin_recipient":     func(e *InvocationAuthorityEvidence) { e.EnrollmentRole = "admin" },
		"unknown_recipient":   func(e *InvocationAuthorityEvidence) { e.EnrollmentRole = "" },
		"root_recipient": func(e *InvocationAuthorityEvidence) {
			e.Invocation.EffectiveAuthority = "root"
			e.ExactGrant.Grantee = "root"
		},
		"inactive":                    func(e *InvocationAuthorityEvidence) { e.EnrollmentActive = false },
		"no_write":                    func(e *InvocationAuthorityEvidence) { e.OrdinaryWriteAllowed = false },
		"admin_owner":                 func(e *InvocationAuthorityEvidence) { e.ExactDesignationOwner = "admin" },
		"admin_granter":               func(e *InvocationAuthorityEvidence) { e.ExactGrant.Granter = "admin" },
		"write_level_not_membership":  func(e *InvocationAuthorityEvidence) { e.ExactGrant.Level = 2 },
		"modify_level_not_membership": func(e *InvocationAuthorityEvidence) { e.ExactGrant.Level = 3 },
		"expired":                     func(e *InvocationAuthorityEvidence) { e.ExactGrant.ExpiresAt = i.BlockTimeUnix },
		"wrong_target":                func(e *InvocationAuthorityEvidence) { e.Invocation.Domain = "other" },
		"wrong_designation": func(e *InvocationAuthorityEvidence) {
			e.Invocation.RequestedDesignationDomain = "other"
			e.ExactGrant.Domain = "other"
		},
		"historical_height": func(e *InvocationAuthorityEvidence) { e.Invocation.Height = 381371 },
	}
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			e := good
			change(&e)
			if check(e, 381372) {
				t.Fatal("designation bypass")
			}
		})
	}
	for _, boundary := range []int64{0, 381371, 381373} {
		if check(good, boundary) {
			t.Fatal("invalid or future activation accepted")
		}
	}
}

// proposalBlueObservationProducer is an UNWIRED product-policy qualification.
// Heights 381371/381372 describe this synthetic old-chain fixture ONLY.
// They are not a universal production activation minimum: fresh chains can
// activate their governed fork earlier. Production policy belongs downstream.
// The future activation height is deliberately supplied only by tests here;
// production must obtain it from an owner-approved governed fork, never env.
func proposalBlueObservationProducer(c InvocationAuthorityContext, activationHeight int64) bool {
	i := c.Invocation()
	if activationHeight <= 381371 || i.Height < activationHeight || i.Domain != "blue-observation" || i.RequestedDesignationDomain != "blue-observation-producer" {
		return false
	}
	e, err := c.Resolve()
	if err != nil || !e.EnrollmentActive || e.EnrollmentRole != "member" || e.Invocation.EffectiveAuthority == e.CurrentRootPrincipal || !e.OrdinaryWriteAllowed || e.CurrentRootPrincipal == "" || e.ExactDesignationOwner != e.CurrentRootPrincipal {
		return false
	}
	g := e.ExactGrant
	return g.Present && g.Level == 1 && g.Granter == e.CurrentRootPrincipal && (g.ExpiresAt == 0 || g.ExpiresAt > i.BlockTimeUnix)
}
