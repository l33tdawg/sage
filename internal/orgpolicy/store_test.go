package orgpolicy

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"testing"
)

// fakeKV is an in-memory KV that records every atomic batch, so a test can
// assert the "single durable write" property directly (how many transactions,
// which keys) without badger. It mirrors the store contract: absent key → nil.
type fakeKV struct {
	m        map[string][]byte
	writes   [][]KVWrite // one entry per SetStatesAtomic call
	afterGet func(string)
}

func newFakeKV() *fakeKV { return &fakeKV{m: map[string][]byte{}} }

func (f *fakeKV) GetState(key string) ([]byte, error) {
	v, ok := f.m[key]
	if !ok {
		return nil, nil
	}
	cp := make([]byte, len(v))
	copy(cp, v)
	if f.afterGet != nil {
		f.afterGet(key)
	}
	return cp, nil
}

func (f *fakeKV) SetStatesAtomic(w []KVWrite) error {
	batch := make([]KVWrite, len(w))
	copy(batch, w)
	f.writes = append(f.writes, batch)
	for _, e := range w {
		cp := make([]byte, len(e.Value))
		copy(cp, e.Value)
		f.m[e.Key] = cp
	}
	return nil
}

func (f *fakeKV) CompareAndSetStatesAtomic(conditions []KVCondition, writes []KVWrite) (bool, error) {
	for _, c := range conditions {
		current, ok := f.m[c.Key]
		if c.Value == nil {
			if ok {
				return false, nil
			}
			continue
		}
		if !ok || !bytes.Equal(current, c.Value) {
			return false, nil
		}
	}
	return true, f.SetStatesAtomic(writes)
}

// ListStateKeys implements KVLister.
func (f *fakeKV) ListStateKeys(prefix string, limit int) ([]string, error) {
	var keys []string
	for k := range f.m {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	if len(keys) > limit {
		return nil, fmt.Errorf("more than %d keys", limit)
	}
	sort.Strings(keys)
	return keys, nil
}

func (f *fakeKV) batchKeys(i int) map[string]bool {
	out := map[string]bool{}
	for _, e := range f.writes[i] {
		out[e.Key] = true
	}
	return out
}

func sampleOutcome(t *testing.T, p *Policy, enrollee string) EnrollmentOutcome {
	t.Helper()
	return EnrollmentOutcome{
		TokenID:       "tok-123",
		EnrolleePub:   enrollee,
		OrgID:         p.OrgID,
		BoundIdentity: "owner-1/node-west-7/role-member",
		FirstPolicy:   p,
		Accepted:      stateFrom(p),
		ConsumedAt:    1700,
	}
}

func TestCommitFirstEnrollmentIsOneAtomicWrite(t *testing.T) {
	kv := newFakeKV()
	st := NewStore(kv)
	key := fixedKey(t, 1)
	p := signed(t, key, nil)
	enrollee := hex.EncodeToString(pub(fixedKey(t, 9)))
	out := sampleOutcome(t, p, enrollee)

	if err := st.CommitFirstEnrollment(out); err != nil {
		t.Fatalf("commit: %v", err)
	}
	// RFC #443 point 2: consume + accepted in ONE transaction, no two-phase window.
	if len(kv.writes) != 1 {
		t.Fatalf("expected exactly 1 atomic write, got %d", len(kv.writes))
	}
	keys := kv.batchKeys(0)
	if !keys[enrollKey(out.TokenID)] || !keys[acceptedKey(out.OrgID)] || !keys[bodyKey(out.OrgID)] {
		t.Fatalf("single batch missing enroll+accepted+body keys: %v", keys)
	}
	if len(keys) != 3 {
		t.Fatalf("batch wrote unexpected extra keys: %v", keys)
	}
}

func TestEnrollmentReplayIsIdempotent(t *testing.T) {
	kv := newFakeKV()
	st := NewStore(kv)
	p := signed(t, fixedKey(t, 1), nil)
	enrollee := hex.EncodeToString(pub(fixedKey(t, 9)))
	out := sampleOutcome(t, p, enrollee)
	if err := st.CommitFirstEnrollment(out); err != nil {
		t.Fatal(err)
	}

	got, ok, err := st.LoadEnrollment(out.TokenID)
	if err != nil || !ok {
		t.Fatalf("load enrollment: ok=%v err=%v", ok, err)
	}
	// The replayable result is recoverable: same enrollee, same first policy digest,
	// same bound identity — a lost response never strands the node.
	if got.EnrolleePub != enrollee {
		t.Fatalf("enrollee mismatch: %q != %q", got.EnrolleePub, enrollee)
	}
	if got.FirstPolicy == nil || got.FirstPolicy.Digest() != p.Digest() {
		t.Fatal("stored first policy is not the delivered policy")
	}
	if got.BoundIdentity != out.BoundIdentity {
		t.Fatalf("bound identity mismatch: %q", got.BoundIdentity)
	}
	// The accepted high-water mark was set by the same write.
	acc, err := st.LoadAccepted(p.OrgID)
	if err != nil || acc.Revision != p.Revision || acc.Digest != p.Digest() {
		t.Fatalf("accepted not established by enrollment: %+v err=%v", acc, err)
	}
}

func TestCommitFirstEnrollmentIsCompareAndSet(t *testing.T) {
	kv := newFakeKV()
	st := NewStore(kv)
	p := signed(t, fixedKey(t, 1), nil)
	first := sampleOutcome(t, p, hex.EncodeToString(pub(fixedKey(t, 9))))
	requireErr := st.CommitFirstEnrollment(first)
	if requireErr != nil {
		t.Fatal(requireErr)
	}

	second := first
	second.EnrolleePub = hex.EncodeToString(pub(fixedKey(t, 10)))
	if err := st.CommitFirstEnrollment(second); !errors.Is(err, ErrEnrollmentConflict) {
		t.Fatalf("second identity error = %v, want ErrEnrollmentConflict", err)
	}
	got, ok, err := st.LoadEnrollment(first.TokenID)
	if err != nil || !ok || got.EnrolleePub != first.EnrolleePub {
		t.Fatalf("first enrollment was overwritten: ok=%v got=%+v err=%v", ok, got, err)
	}
}

func TestCommitFirstEnrollmentRejectsInconsistent(t *testing.T) {
	kv := newFakeKV()
	st := NewStore(kv)
	p := signed(t, fixedKey(t, 1), nil)
	enrollee := hex.EncodeToString(pub(fixedKey(t, 9)))

	// nil first policy
	bad := sampleOutcome(t, p, enrollee)
	bad.FirstPolicy = nil
	if err := st.CommitFirstEnrollment(bad); err == nil {
		t.Fatal("accepted outcome with no first policy")
	}
	// accepted state disagrees with first policy
	bad2 := sampleOutcome(t, p, enrollee)
	bad2.Accepted.Revision = p.Revision + 1
	if err := st.CommitFirstEnrollment(bad2); err == nil {
		t.Fatal("accepted mismatched high-water mark")
	}
	// org mismatch
	bad3 := sampleOutcome(t, p, enrollee)
	bad3.OrgID = "org-other"
	if err := st.CommitFirstEnrollment(bad3); err == nil {
		t.Fatal("accepted cross-org outcome")
	}
	if len(kv.writes) != 0 {
		t.Fatalf("a rejected commit still wrote state: %d batches", len(kv.writes))
	}
}

func TestApplyPolicyAppliedPersists(t *testing.T) {
	kv := newFakeKV()
	st := NewStore(kv)
	key := fixedKey(t, 1)
	p := signed(t, key, nil) // rev 3
	next, d, notice, err := st.ApplyPolicy(p, pub(key))
	if err != nil || d != DecisionApplied || notice != nil {
		t.Fatalf("first apply: d=%q notice=%v err=%v", d, notice, err)
	}
	if next.Revision != p.Revision {
		t.Fatalf("applied state wrong: %+v", next)
	}
	if len(kv.writes) != 1 {
		t.Fatalf("applied should persist exactly one write, got %d", len(kv.writes))
	}
	// A strictly newer revision is applied and persisted.
	p4 := signed(t, key, func(p *Policy) { p.Revision = 4 })
	if _, d, _, err := st.ApplyPolicy(p4, pub(key)); err != nil || d != DecisionApplied {
		t.Fatalf("newer apply: d=%q err=%v", d, err)
	}
	acc, _ := st.LoadAccepted(p.OrgID)
	if acc.Revision != 4 {
		t.Fatalf("persisted revision not advanced: %d", acc.Revision)
	}
}

func TestApplyPolicyNoOpAndRollbackDoNotWrite(t *testing.T) {
	kv := newFakeKV()
	st := NewStore(kv)
	key := fixedKey(t, 1)
	p := signed(t, key, func(p *Policy) { p.Revision = 5 })
	if _, d, _, err := st.ApplyPolicy(p, pub(key)); err != nil || d != DecisionApplied {
		t.Fatalf("seed apply: d=%q err=%v", d, err)
	}
	writesAfterSeed := len(kv.writes)

	// Same digest re-fetch: no-op, no write (must not extend authority).
	if _, d, _, err := st.ApplyPolicy(p, pub(key)); err != nil || d != DecisionNoOpSameDigest {
		t.Fatalf("noop: d=%q err=%v", d, err)
	}
	// Stale revision: rollback, no write.
	stale := signed(t, key, func(p *Policy) { p.Revision = 4 })
	if _, d, _, err := st.ApplyPolicy(stale, pub(key)); err != nil || d != DecisionRejectedRollback {
		t.Fatalf("rollback: d=%q err=%v", d, err)
	}
	if len(kv.writes) != writesAfterSeed {
		t.Fatalf("no-op/rollback wrote state: %d extra batches", len(kv.writes)-writesAfterSeed)
	}
}

func TestApplyPolicyEquivocationPersistsNoticeNotAccepted(t *testing.T) {
	kv := newFakeKV()
	st := NewStore(kv)
	key := fixedKey(t, 1)
	p0 := signed(t, key, nil) // rev 3, content A
	if _, d, _, err := st.ApplyPolicy(p0, pub(key)); err != nil || d != DecisionApplied {
		t.Fatalf("seed: d=%q err=%v", d, err)
	}
	accBefore, _ := st.LoadAccepted(p0.OrgID)

	// Same revision, different content → equivocation.
	p1 := signed(t, key, func(p *Policy) { p.Payload.ChecksVersion = "sage-lasting/2+supported/1" })
	next, d, notice, err := st.ApplyPolicy(p1, pub(key))
	if err != nil || d != DecisionRejectedEquivocation {
		t.Fatalf("equivocation: d=%q err=%v", d, err)
	}
	if notice == nil || notice.AcceptedDigest != accBefore.Digest || notice.ConflictDigest != p1.Digest() {
		t.Fatalf("notice wrong: %+v", notice)
	}
	// Accepted state is UNCHANGED by equivocation.
	if next != accBefore {
		t.Fatal("equivocation changed the accepted state")
	}
	accAfter, _ := st.LoadAccepted(p0.OrgID)
	if accAfter != accBefore {
		t.Fatal("equivocation overwrote persisted accepted state")
	}
	// The notice is DURABLE for the operator surface.
	stored, ok, err := st.LoadEquivocation(p0.OrgID)
	if err != nil || !ok || stored.ConflictDigest != p1.Digest() {
		t.Fatalf("equivocation notice not persisted: ok=%v stored=%+v err=%v", ok, stored, err)
	}
}

func TestEquivocationAcknowledgementIsExactCASBoundAndDurable(t *testing.T) {
	kv := newFakeKV()
	st := NewStore(kv)
	key := fixedKey(t, 1)
	p0 := signed(t, key, nil)
	if _, d, _, err := st.ApplyPolicy(p0, pub(key)); err != nil || d != DecisionApplied {
		t.Fatalf("seed: d=%q err=%v", d, err)
	}
	p1 := signed(t, key, func(p *Policy) { p.Payload.ChecksVersion = "sage-lasting/2+supported/1" })
	_, d, notice, err := st.ApplyPolicy(p1, pub(key))
	if err != nil || d != DecisionRejectedEquivocation || notice == nil {
		t.Fatalf("equivocation: d=%q notice=%+v err=%v", d, notice, err)
	}

	ack, changed, err := st.AcknowledgeEquivocation(
		p0.OrgID, notice.ConflictDigest, EquivocationAcknowledged,
		"reviewed against the signed revision", "operator-a", 1_800_000_000, 0,
	)
	if err != nil || !changed || ack == nil || ack.RevisionID != 1 {
		t.Fatalf("ack: changed=%v ack=%+v err=%v", changed, ack, err)
	}
	replayed, changed, err := st.AcknowledgeEquivocation(
		p0.OrgID, notice.ConflictDigest, EquivocationAcknowledged,
		"reviewed against the signed revision", "operator-a", 1_800_000_000, 0,
	)
	if err != nil || changed || replayed == nil || replayed.RevisionID != 1 {
		t.Fatalf("replay: changed=%v ack=%+v err=%v", changed, replayed, err)
	}
	if _, _, err := st.AcknowledgeEquivocation(
		p0.OrgID, notice.ConflictDigest, EquivocationDismissed,
		"", "operator-a", 1_800_000_000, 1,
	); err == nil {
		t.Fatal("dismissal without a note was accepted")
	}
	if _, _, err := st.AcknowledgeEquivocation(
		p0.OrgID, strings.Repeat("0", 64), EquivocationAcknowledged,
		"", "operator-a", 1_800_000_000, 1,
	); !errors.Is(err, ErrEquivocationStale) {
		t.Fatalf("stale digest: %v", err)
	}
	if _, _, err := st.AcknowledgeEquivocation(
		p0.OrgID, notice.ConflictDigest, EquivocationDismissed,
		"superseded after review", "operator-a", 1_800_000_001, 0,
	); !errors.Is(err, ErrEquivocationConflict) {
		t.Fatalf("stale ack revision: %v", err)
	}

	restarted := NewStore(kv)
	stored, ok, err := restarted.LoadEquivocationAcknowledgement(p0.OrgID)
	if err != nil || !ok || stored.RevisionID != 1 ||
		stored.ConflictDigest != notice.ConflictDigest ||
		stored.Resolution != EquivocationAcknowledged {
		t.Fatalf("restart ack: ok=%v stored=%+v err=%v", ok, stored, err)
	}
	accepted, err := restarted.LoadAccepted(p0.OrgID)
	if err != nil || accepted.Digest != p0.Digest() {
		t.Fatalf("ack changed accepted policy: accepted=%+v err=%v", accepted, err)
	}
}

func TestAcceptedChainSurvivesRestart(t *testing.T) {
	kv := newFakeKV()
	key := fixedKey(t, 1)
	p := signed(t, key, func(p *Policy) { p.Revision = 7 })
	if _, d, _, err := NewStore(kv).ApplyPolicy(p, pub(key)); err != nil || d != DecisionApplied {
		t.Fatalf("seed: d=%q err=%v", d, err)
	}
	// A fresh Store over the same durable KV = a node restart. Rollback must
	// still be rejected because the accepted high-water mark was persisted.
	restarted := NewStore(kv)
	stale := signed(t, key, func(p *Policy) { p.Revision = 6 })
	if _, d, _, err := restarted.ApplyPolicy(stale, pub(key)); err != nil || d != DecisionRejectedRollback {
		t.Fatalf("after restart rollback not rejected: d=%q err=%v", d, err)
	}
}

func TestApplyPolicyRejectsConcurrentHighWaterMarkChange(t *testing.T) {
	kv := newFakeKV()
	st := NewStore(kv)
	key := fixedKey(t, 1)
	p1 := signed(t, key, nil)
	if _, d, _, err := st.ApplyPolicy(p1, pub(key)); err != nil || d != DecisionApplied {
		t.Fatalf("seed: d=%q err=%v", d, err)
	}

	p2 := signed(t, key, func(p *Policy) { p.Revision = 4 })
	kv.afterGet = func(requested string) {
		if requested != acceptedKey(p1.OrgID) {
			return
		}
		kv.afterGet = nil
		raced := stateFrom(signed(t, key, func(p *Policy) { p.Revision = 9 }))
		raw, _ := json.Marshal(raced)
		_ = kv.SetStatesAtomic([]KVWrite{{Key: acceptedKey(p1.OrgID), Value: raw}})
	}
	if _, _, _, err := st.ApplyPolicy(p2, pub(key)); !errors.Is(err, ErrPolicyStateConflict) {
		t.Fatalf("concurrent accepted-state update error = %v, want ErrPolicyStateConflict", err)
	}
	acc, err := st.LoadAccepted(p1.OrgID)
	if err != nil || acc.Revision != 9 {
		t.Fatalf("concurrent winner was overwritten: %+v err=%v", acc, err)
	}
}
