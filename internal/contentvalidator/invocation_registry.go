package contentvalidator

import (
	"fmt"
	"github.com/l33tdawg/sage/internal/memory"
	"sort"
)

// InvocationValidator receives only copied deterministic evidence. It must not
// retain per-submission evidence or use mutable external state.
type InvocationValidator func(*memory.MemoryRecord, InvocationAuthorityEvidence) error

type invocationRule struct {
	designation string
	version     uint64
	validate    InvocationValidator
}

// InvocationVersionFloor is the last existing compiled rule version when this optional seam
// was introduced. No existing fork is repurposed for invocation authority.
const InvocationVersionFloor uint64 = 30

// RegisterInvocationValidator is boot-only. A matching legacy validator must
// remain registered for historical dispatch. Required version is a future
// allocation request, not an activation or an increase in core support.
func (r *ContentValidatorRegistry) RegisterInvocationValidator(domain, outcomeClass, designationDomain string, requiredVersion uint64, v InvocationValidator) error {
	if r == nil || domain == "" || outcomeClass == "" || designationDomain == "" || requiredVersion <= InvocationVersionFloor || v == nil {
		return fmt.Errorf("invalid invocation validator registration")
	}
	key := validatorKey{domain, outcomeClass}
	if r.m[key] == nil {
		return fmt.Errorf("invocation validator requires legacy validator")
	}
	if r.invocation == nil {
		r.invocation = make(map[validatorKey]invocationRule)
	}
	if _, exists := r.invocation[key]; exists {
		return fmt.Errorf("duplicate invocation validator")
	}
	r.invocation[key] = invocationRule{designationDomain, requiredVersion, v}
	return nil
}

// InvocationRule returns copied routing metadata, never a provider-held app or
// state callback. The executing app independently resolves governed activation.
func (r *ContentValidatorRegistry) InvocationRule(domain, outcomeClass string) (designation string, requiredVersion uint64, ok bool) {
	if r == nil {
		return "", 0, false
	}
	rule, ok := r.invocation[validatorKey{domain, outcomeClass}]
	return rule.designation, rule.version, ok
}

// ValidateWithInvocation is called only after the executing app has established
// activation. Legacy Validate never calls this path. Missing/mismatched facts
// reject deterministically, never fall back to a permissive legacy validator.
func (r *ContentValidatorRegistry) ValidateWithInvocation(domain, outcomeClass string, rec *memory.MemoryRecord, evidence InvocationAuthorityEvidence) (bool, string) {
	if r == nil {
		return false, ""
	}
	rule, ok := r.invocation[validatorKey{domain, outcomeClass}]
	if !ok {
		return r.Validate(domain, outcomeClass, rec)
	}
	i := evidence.Invocation
	if rec == nil || i.Domain != domain || rec.DomainTag != domain || i.Subject != rec.SubmittingAgent || i.RequestedDesignationDomain != rule.designation {
		return true, ErrInvocationAuthorityUnavailable.Error()
	}
	c := NewInvocationAuthorityContext(i, func() (InvocationAuthorityEvidence, error) { return evidence, nil })
	checked, err := c.Resolve()
	if err != nil {
		return true, ErrInvocationAuthorityUnavailable.Error()
	}
	if err := rule.validate(rec, checked); err != nil {
		return true, err.Error()
	}
	return false, ""
}

// InvocationDomainVersions returns sorted copied activation requirements for
// the domain. Unknown classes must still enter legacy closed-domain rejection
// when ANY invocation rule in that domain is active.
func (r *ContentValidatorRegistry) InvocationDomainVersions(domain string) []uint64 {
	if r == nil {
		return nil
	}
	seen := map[uint64]bool{}
	versions := []uint64{}
	for key, rule := range r.invocation {
		if key.domain == domain && !seen[rule.version] {
			seen[rule.version] = true
			versions = append(versions, rule.version)
		}
	}
	sort.Slice(versions, func(i, j int) bool { return versions[i] < versions[j] })
	return versions
}
