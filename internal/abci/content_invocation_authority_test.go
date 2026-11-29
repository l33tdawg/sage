package abci

import (
	"errors"
	"testing"
	"time"

	"github.com/l33tdawg/sage/internal/contentvalidator"
	"github.com/l33tdawg/sage/internal/memory"
	"github.com/l33tdawg/sage/internal/store"
	"github.com/stretchr/testify/require"
)

func TestInvocationFutureGateCanonicalStrictBoundary(t *testing.T) {
	app := setupTestApp(t)
	require.NoError(t, app.badgerStore.SetUpgradePlan(&store.UpgradePlanRecord{Name: "app-v31", TargetAppVersion: 31, ActivationHeight: 100}))
	require.NoError(t, app.badgerStore.MarkUpgradeApplied("app-v31", 31, 100))
	// Real existing receipt format, but simulated future compiled capability only.
	for _, row := range []struct {
		compiled uint64
		height   int64
		want     bool
	}{{30, 101, false}, {31, 99, false}, {31, 100, false}, {31, 101, true}} {
		got, err := invocationVersionActive(31, row.compiled, row.height, 0, app.badgerStore.GetAppliedUpgrade)
		require.NoError(t, err)
		require.Equal(t, row.want, got)
	}
	got, err := invocationVersionActive(31, 31, 1, 31, app.badgerStore.GetAppliedUpgrade)
	require.NoError(t, err)
	require.True(t, got, "fresh genesis has no old-chain height floor")
	for _, bad := range []*store.AppliedUpgradeRecord{{Name: "wrong", TargetAppVersion: 31, AppliedHeight: 100}, {Name: "app-v31", TargetAppVersion: 30, AppliedHeight: 100}, {Name: "app-v31", TargetAppVersion: 31, AppliedHeight: 0}} {
		_, err := invocationVersionActive(31, 31, 101, 0, func(string) (*store.AppliedUpgradeRecord, error) { return bad, nil })
		require.Error(t, err)
	}
	_, err = invocationVersionActive(31, 31, 101, 0, func(string) (*store.AppliedUpgradeRecord, error) { return nil, errors.New("private backend") })
	require.Equal(t, contentvalidator.ErrInvocationAuthorityUnavailable, err)
}

func invocationFixture(t *testing.T) (*SageApp, agentKey, agentKey) {
	t.Helper()
	app := setupTestApp(t)
	root, member := newAgentKey(t), newAgentKey(t)
	registerAppV23Agent(t, app, root, store.AppV23RoleAdmin, 1, 0)
	registerAppV23Agent(t, app, member, store.AppV23RoleMember, 2, 0)
	require.NoError(t, app.badgerStore.EnsureAppV23Root("invocation-test", 10))
	app.appV23AppliedHeight = 10
	app.state.Height = 10
	app.expectedConsensusChainID = "invocation-test"
	require.NoError(t, app.badgerStore.RegisterDomain("blue-observation-producer", root.id, "", 10))
	return app, root, member
}

func TestInvocationEvidenceUsesExecutingScopedStore(t *testing.T) {
	app, root, member := invocationFixture(t)
	now := time.Unix(1700000000, 0)
	scoped := app.badgerStore.BeginConsensusTransaction(nil)
	defer scoped.DiscardConsensusTransaction()
	clone := app.cloneForAppV20Finalize(scoped)
	lookup := func(a *SageApp) contentvalidator.InvocationAuthorityEvidence {
		e, err := a.invocationAuthorityEvidence(member.id, member.id, "blue-observation", "blue-observation-producer", 11, now, true)
		require.NoError(t, err)
		return e
	}
	require.False(t, lookup(app).ExactGrant.Present)
	require.NoError(t, scoped.SetAccessGrant("blue-observation-producer", member.id, 1, now.Unix()+1, root.id))
	e := lookup(clone)
	require.True(t, e.ExactGrant.Present)
	require.Equal(t, root.id, e.ExactGrant.Granter)
	require.Equal(t, "member", e.EnrollmentRole)
	require.True(t, e.OrdinaryWriteAllowed)
	require.False(t, lookup(app).ExactGrant.Present, "boot app cannot see speculative grant")
	require.NoError(t, scoped.DeleteAccessGrant("blue-observation-producer", member.id))
	require.False(t, lookup(clone).ExactGrant.Present)
	require.NoError(t, scoped.SetAccessGrant("blue-observation-producer", member.id, 1, now.Unix(), root.id))
	e = lookup(clone)
	require.Equal(t, now.Unix(), e.ExactGrant.ExpiresAt, "exact raw expiry preserved for policy, never wall-clock filtered")
	require.False(t, lookup(app).ExactGrant.Present, "scoped expiry cannot leak to original")
}

func TestInvocationCurrentDispatchRemainsLegacy(t *testing.T) {
	app, _, member := invocationFixture(t)
	reg := contentvalidator.NewContentValidatorRegistry()
	calls := 0
	reg.RegisterContentValidator("blue-observation", "event", func(*memory.MemoryRecord) error { return errors.New("historical Code18 reason") })
	require.NoError(t, reg.RegisterInvocationValidator("blue-observation", "event", "blue-observation-producer", 31, func(*memory.MemoryRecord, contentvalidator.InvocationAuthorityEvidence) error { calls++; return nil }))
	app.contentValidators = reg
	rec := &memory.MemoryRecord{SubmittingAgent: member.id, DomainTag: "blue-observation"}
	rejected, reason := app.validateContentInvocation(rec.DomainTag, "event", rec, member.id, member.id, 381371, time.Unix(1700000000, 0))
	require.True(t, rejected)
	require.Equal(t, "historical Code18 reason", reason)
	require.Zero(t, calls)
	app.freshGenesisAppVersion = 29
	require.False(t, app.contentValidationActive(rec.DomainTag, 11), "fresh current chain never activates future registration")
}

func TestInvocationFutureClosedDomainRejectsUnknownClassOutsideLegacyWindow(t *testing.T) {
	for _, fresh := range []bool{false, true} {
		t.Run(map[bool]string{false: "post-v14", true: "fresh-v23"}[fresh], func(t *testing.T) {
			app, _, member := invocationFixture(t)
			if fresh {
				app.freshGenesisAppVersion = 23
			} else {
				app.appV7AppliedHeight = 1
				app.appV14AppliedHeight = 2
			}
			require.False(t, app.postAppV7Fork(101))
			reg := contentvalidator.NewContentValidatorRegistry()
			reg.RegisterContentValidator("blue-observation", "event", func(*memory.MemoryRecord) error { return nil })
			reg.RegisterClosedDomain("blue-observation")
			require.NoError(t, reg.RegisterInvocationValidator("blue-observation", "event", "blue-observation-producer", 31, func(*memory.MemoryRecord, contentvalidator.InvocationAuthorityEvidence) error { return nil }))
			app.contentValidators = reg
			require.NoError(t, app.badgerStore.MarkUpgradeApplied("app-v31", 31, 100))
			require.True(t, app.contentValidationActiveAtCapability("blue-observation", 101, 31))
			require.False(t, app.contentValidationActiveAtCapability("blue-observation", 100, 31))
			require.True(t, app.contentValidationActiveAtCapability("blue-observation", 101, maxCompiledAppVersion))
			require.False(t, app.contentValidationActiveAtCapability("blue-observation", 101, 30), "pre-v31 capability remains inactive")
			for _, class := range []string{"unknown", ""} {
				rec := &memory.MemoryRecord{SubmittingAgent: member.id, DomainTag: "blue-observation"}
				rejected, reason := app.validateContentInvocation(rec.DomainTag, class, rec, member.id, member.id, 101, time.Unix(1700000000, 0))
				require.True(t, rejected)
				require.Contains(t, reason, "unrecognized outcome_class")
			}
			// Domain activation does not turn unrelated open-domain classes into rejects.
			require.False(t, app.contentValidationActiveAtCapability("open", 101, 31))
			rejected, _ := reg.Validate("open", "unknown", &memory.MemoryRecord{})
			require.False(t, rejected)
		})
	}
}

func TestInvocationV31GovernedBoundarySelectsScopedValidator(t *testing.T) {
	app, _, member := invocationFixture(t)
	reg := contentvalidator.NewContentValidatorRegistry()
	calls := 0
	reg.RegisterContentValidator("blue-observation", "event", func(*memory.MemoryRecord) error { return errors.New("historical Code18 reason") })
	require.NoError(t, reg.RegisterInvocationValidator("blue-observation", "event", "blue-observation-producer", 31, func(_ *memory.MemoryRecord, e contentvalidator.InvocationAuthorityEvidence) error {
		calls++
		require.True(t, e.OrdinaryWriteAllowed)
		require.Equal(t, member.id, e.Invocation.Subject)
		require.Equal(t, int64(11), e.Invocation.Height)
		return nil
	}))
	app.contentValidators = reg
	require.NoError(t, app.badgerStore.MarkUpgradeApplied(appV31UpgradeName, 31, 10))
	rec := &memory.MemoryRecord{SubmittingAgent: member.id, DomainTag: "blue-observation"}
	rejected, reason := app.validateContentInvocation(rec.DomainTag, "event", rec, member.id, member.id, 10, time.Unix(1700000000, 0))
	require.True(t, rejected)
	require.Equal(t, "historical Code18 reason", reason)
	require.Zero(t, calls)
	rejected, reason = app.validateContentInvocation(rec.DomainTag, "event", rec, member.id, member.id, 11, time.Unix(1700000000, 0))
	require.False(t, rejected, reason)
	require.Equal(t, 1, calls)
}
