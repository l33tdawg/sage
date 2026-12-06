package main

import (
	"context"
	"crypto/ed25519"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/l33tdawg/sage/internal/hunch"
	"github.com/l33tdawg/sage/internal/ollamad"
	"github.com/l33tdawg/sage/internal/orgpolicy"
	"github.com/l33tdawg/sage/internal/store"
	"github.com/l33tdawg/sage/internal/voter"
)

func TestOrgPolicyJudgePinHoldsMismatchedLocalJudge(t *testing.T) {
	sq, err := store.NewSQLiteStore(
		context.Background(), filepath.Join(t.TempDir(), "policy.db"),
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, sq.Close()) })
	t.Setenv("SAGE_LOCAL_JUDGE_MODEL", ollamad.JudgeModelTag)

	gate := attachOrgPolicyJudgePin(&voter.Gate{}, sq)
	require.NotNil(t, gate.JudgePinVerifier)
	managed, err := gate.JudgePinVerifier()
	require.NoError(t, err, "non-fleet nodes are unconstrained")
	require.False(t, managed)

	_, key, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	policy := &orgpolicy.Policy{
		OrgID: "org-pin", Scope: "fleet", Revision: 1, KeyEpoch: "epoch-1",
		IssuedAt: 1000, NotBefore: 1000, Expiry: 4102444800,
		Payload: orgpolicy.Payload{
			Judge: orgpolicy.Judge{
				ModelTag:   ollamad.JudgeModelTag,
				GGUFSHA256: ollamad.JudgeGGUFSHA256,
				BlobSHA256: ollamad.JudgeModelBlobSHA256,
			},
			ChecksVersion: hunch.ChecksVersion,
			PeerAllowList: []string{strings.Repeat("a", 64)},
		},
	}
	require.NoError(t, policy.Sign(key))
	policies := orgpolicy.NewStore(sqliteOrgPolicyKV{store: sq})
	require.NoError(t, policies.CommitFirstEnrollment(orgpolicy.NewEnrollmentOutcome(
		"tok-pin", strings.Repeat("b", 64), "org-pin/member/member",
		policy, time.Now().Unix(),
	)))
	managed, err = gate.JudgePinVerifier()
	require.NoError(t, err)
	require.True(t, managed)

	policy.Payload.ChecksVersion = "different-checks-version"
	require.NoError(t, policy.Sign(key))
	policy.Revision = 2
	require.NoError(t, policy.Sign(key))
	_, decision, _, err := policies.ApplyPolicy(policy, key.Public().(ed25519.PublicKey))
	require.NoError(t, err)
	require.Equal(t, orgpolicy.DecisionApplied, decision)
	managed, err = gate.JudgePinVerifier()
	require.True(t, managed)
	require.ErrorContains(t, err, "does not match signed fleet pin")
}
