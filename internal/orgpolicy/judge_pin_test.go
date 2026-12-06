package orgpolicy

import (
	"testing"
)

func TestVerifyFleetJudgePin(t *testing.T) {
	kv := newFakeKV()
	st := NewStore(kv)
	if err := st.VerifyFleetJudgePin(JudgePin{}); err != nil {
		t.Fatalf("non-fleet node must remain unconstrained: %v", err)
	}

	key := fixedKey(t, 1)
	p := signed(t, key, nil)
	out := sampleOutcome(t, p, agentHex(1))
	if err := st.CommitFirstEnrollment(out); err != nil {
		t.Fatal(err)
	}
	actual, err := PinFromPolicy(p)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.VerifyFleetJudgePin(actual); err != nil {
		t.Fatalf("matching pin refused: %v", err)
	}
	mismatch := actual
	mismatch.ChecksVersion = "sage-lasting/2+supported/1"
	if err := st.VerifyFleetJudgePin(mismatch); err == nil {
		t.Fatal("mismatched checks version was accepted")
	}

	second := signed(t, fixedKey(t, 2), func(p *Policy) {
		p.OrgID = "org-second"
		p.Payload.Judge.ModelTag = "sage-memory-judge:v17"
	})
	secondOut := sampleOutcome(t, second, agentHex(2))
	secondOut.TokenID = "token-second"
	if err := st.CommitFirstEnrollment(secondOut); err != nil {
		t.Fatal(err)
	}
	if err := st.VerifyFleetJudgePin(actual); err == nil {
		t.Fatal("conflicting multi-org judge pins were accepted")
	}
}

func TestVerifyRetentionPurgeUsesSignedPolicyFreshness(t *testing.T) {
	kv := newFakeKV()
	st := NewStore(kv)
	if err := st.VerifyRetentionPurge(2500, false); err != nil {
		t.Fatalf("non-fleet node must remain unconstrained: %v", err)
	}
	p := signed(t, fixedKey(t, 1), nil)
	if err := st.CommitFirstEnrollment(sampleOutcome(t, p, agentHex(1))); err != nil {
		t.Fatal(err)
	}
	if err := st.VerifyRetentionPurge(1500, false); err != nil {
		t.Fatalf("current policy refused: %v", err)
	}
	if err := st.VerifyRetentionPurge(2500, false); err == nil {
		t.Fatal("stale policy authorized an automatic destructive purge")
	}
	if err := st.VerifyRetentionPurge(2500, true); err != nil {
		t.Fatalf("present owner did not release stale-policy hold: %v", err)
	}
}
