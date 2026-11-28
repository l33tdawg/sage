package abci

import (
	"errors"
	"time"

	"github.com/l33tdawg/sage/internal/contentvalidator"
	"github.com/l33tdawg/sage/internal/memory"
	"github.com/l33tdawg/sage/internal/store"
	"github.com/l33tdawg/sage/internal/tx"
)

// invocationVersionActive uses the existing canonical upgrade audit format and
// strict H+1 semantics. compiled is the execution-capability ceiling at the production
// call site, never an operator/provider parameter. A future version still needs
// its separately reviewed fork allocation/implementation and coordinated rollout.
func invocationVersionActive(required, compiled uint64, height int64, freshVersion uint64, lookup func(string) (*store.AppliedUpgradeRecord, error)) (bool, error) {
	if required <= contentvalidator.InvocationVersionFloor || required > compiled || height <= 0 {
		return false, nil
	}
	if freshVersion >= required {
		return true, nil
	}
	name := tx.CanonicalUpgradeName(required)
	rec, err := lookup(name)
	if err != nil {
		return false, contentvalidator.ErrInvocationAuthorityUnavailable
	}
	if rec == nil {
		return false, nil
	}
	if rec.Name != name || rec.TargetAppVersion != required || rec.AppliedHeight <= 0 {
		return false, contentvalidator.ErrInvocationAuthorityUnavailable
	}
	return height > rec.AppliedHeight, nil
}

// invocationAuthorityEvidence is deliberately a method on the EXECUTING app.
// CloneForFinalize's scoped store sees same-block grant/revoke changes. Neither
// boot providers nor the shared immutable registry capture this app or callback.
// ordinaryWriteAllowed is true only after the full official submit authorization
// path has succeeded; it is not the intermediate v23WriteAllowed decision.
func (app *SageApp) invocationAuthorityEvidence(subject, principal, domain, designation string, height int64, blockTime time.Time, ordinaryWriteAllowed bool) (contentvalidator.InvocationAuthorityEvidence, error) {
	i := contentvalidator.AuthorityInvocation{ChainID: app.expectedConsensusChainIDValue(), Height: height, BlockTimeUnix: blockTime.Unix(), Subject: subject, EffectiveAuthority: principal, Domain: domain, RequestedDesignationDomain: designation}
	unavailable := contentvalidator.ErrInvocationAuthorityUnavailable
	if i.ChainID == "" || height <= 0 || i.BlockTimeUnix <= 0 || subject == "" || principal == "" || store.ValidateAppV23DomainName(domain) != nil || store.ValidateAppV23DomainName(designation) != nil || !app.postAppV23Rules(height) {
		return contentvalidator.InvocationAuthorityEvidence{}, unavailable
	}
	root, enrollment, role, err := app.appV23Actor(subject)
	if err != nil || root == nil || enrollment == nil || role == nil {
		return contentvalidator.InvocationAuthorityEvidence{}, unavailable
	}
	normalized, err := app.appV23PrincipalIDForCredential(subject, height)
	if err != nil || normalized != principal {
		return contentvalidator.InvocationAuthorityEvidence{}, unavailable
	}
	owner, err := app.badgerStore.GetDomainOwner(designation)
	if err != nil {
		return contentvalidator.InvocationAuthorityEvidence{}, unavailable
	}
	e := contentvalidator.InvocationAuthorityEvidence{Invocation: i, EnrollmentActive: enrollment.Active, EnrollmentRole: role.Role, OrdinaryWriteAllowed: ordinaryWriteAllowed, CurrentRootPrincipal: root.PrincipalID, ExactDesignationOwner: owner}
	level, expiry, granter, err := app.badgerStore.GetAccessGrant(designation, principal)
	if errors.Is(err, store.ErrAccessGrantNotFound) {
		return e, nil
	}
	if err != nil {
		return contentvalidator.InvocationAuthorityEvidence{}, unavailable
	}
	e.ExactGrant = contentvalidator.ExactGrantEvidence{Domain: designation, Grantee: principal, Granter: granter, Level: level, ExpiresAt: expiry, Present: true}
	return e, nil
}

func (app *SageApp) validateContentInvocation(domain, class string, rec *memory.MemoryRecord, subject, principal string, height int64, blockTime time.Time) (bool, string) {
	designation, version, registered := app.contentValidators.InvocationRule(domain, class)
	if !registered {
		return app.contentValidators.Validate(domain, class, rec)
	}
	active, err := invocationVersionActive(version, maxCompiledAppVersion, height, app.freshGenesisAppVersion, app.badgerStore.GetAppliedUpgrade)
	if err != nil {
		return true, contentvalidator.ErrInvocationAuthorityUnavailable.Error()
	}
	if !active {
		return app.contentValidators.Validate(domain, class, rec)
	}
	evidence, err := app.invocationAuthorityEvidence(subject, principal, domain, designation, height, blockTime, true)
	if err != nil {
		return true, contentvalidator.ErrInvocationAuthorityUnavailable.Error()
	}
	return app.contentValidators.ValidateWithInvocation(domain, class, rec, evidence)
}

// contentValidationActive preserves the legacy v7/v14 window, while permitting
// the separately gated future invocation path on fresh and post-v14 chains.
// A supported gate's unreadable audit record enters dispatch to reject rather
// than silently skipping enforcement. Unsupported future versions remain inert.
func (app *SageApp) contentValidationActive(domain, class string, height int64) bool {
	return app.contentValidationActiveAtCapability(domain, height, maxCompiledAppVersion)
}

// The production call always supplies the compiled constant; a parameter lets
// tests qualify a future capability without allocating it in this binary.
func (app *SageApp) contentValidationActiveAtCapability(domain string, height int64, compiled uint64) bool {
	if app.postAppV7Fork(height) {
		return true
	}
	for _, version := range app.contentValidators.InvocationDomainVersions(domain) {
		active, err := invocationVersionActive(version, compiled, height, app.freshGenesisAppVersion, app.badgerStore.GetAppliedUpgrade)
		if active || err != nil {
			return true
		}
	}
	return false
}
