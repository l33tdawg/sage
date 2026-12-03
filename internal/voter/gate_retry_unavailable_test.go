package voter

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"

	"github.com/l33tdawg/sage/internal/memory"
)

// queued reports whether memoryID is waiting for the background evaluator,
// draining the queue so the test can drive evaluate itself.
func queued(g *Gate, memoryID string) bool {
	found := false
	for {
		select {
		case id := <-g.queue:
			g.mu.Lock()
			delete(g.inflight, id)
			g.mu.Unlock()
			if id == memoryID {
				found = true
			}
		default:
			return found
		}
	}
}

func unavailableHold(t *testing.T, version string) (*fakeGateStore, *memory.MemoryRecord) {
	t.Helper()
	m := gateRec("held", "The depot opens at 07:00 on weekdays.", "notes")
	gs := newFakeGateStore(m)
	require.NoError(t, gs.RecordSemanticVerdict(context.Background(), m.MemoryID, version,
		memory.SemanticVerdict{Verdict: memory.VerdictAbstain, Reason: ReasonJudgeUnavailable}))
	return gs, m
}

func TestGateRetryUnavailable_OffByDefaultKeepsTheHold(t *testing.T) {
	gs, m := unavailableHold(t, "v1")
	g := &Gate{Judges: []LastingJudge{&fakeJudge{p: 0.97}}, Version: "v1"}
	g.init()
	out, d := g.Apply(context.Background(), gs, m, accept, zerolog.Nop())
	require.Equal(t, gateHold, out)
	require.False(t, d.Accept)
	require.False(t, queued(g, m.MemoryID), "without RetryUnavailableAfter a stored unavailable hold is never re-judged")
}

func TestGateRetryUnavailable_PersistedHoldIsRejudgedAfterRestart(t *testing.T) {
	gs, m := unavailableHold(t, "v1")
	// A fresh gate (a node restart) has no failure time for the memory, so the
	// first tick re-asks the judge.
	g := &Gate{Judges: []LastingJudge{&fakeJudge{p: 0.97}}, Version: "v1", RetryUnavailableAfter: time.Hour}
	g.init()
	out, _ := g.Apply(context.Background(), gs, m, accept, zerolog.Nop())
	require.Equal(t, gateHold, out, "still held until a real verdict replaces the hold")
	require.True(t, queued(g, m.MemoryID))
	g.evaluate(context.Background(), gs, m.MemoryID, zerolog.Nop())
	out, d := g.Apply(context.Background(), gs, m, accept, zerolog.Nop())
	require.Equal(t, gateOverride, out)
	require.True(t, d.Accept)
	require.Contains(t, d.Reason, "lasting p=0.97")
}

func TestGateRetryUnavailable_BacksOffThenRecovers(t *testing.T) {
	m := gateRec("blip", "The depot opens at 07:00 on weekdays.", "notes")
	gs := newFakeGateStore(m)
	down := &fakeJudge{err: errors.New("context deadline exceeded")}
	g := &Gate{Judges: []LastingJudge{down}, Version: "v1", RetryUnavailableAfter: time.Hour}
	g.init()
	g.evaluate(context.Background(), gs, m.MemoryID, zerolog.Nop())
	v, ok, err := gs.SemanticVerdict(context.Background(), m.MemoryID, "v1")
	require.NoError(t, err)
	require.True(t, ok, "the hold is still recorded, so the memory stays reviewable")
	require.Equal(t, ReasonJudgeUnavailable, v.Reason)

	out, _ := g.Apply(context.Background(), gs, m, accept, zerolog.Nop())
	require.Equal(t, gateHold, out)
	require.False(t, queued(g, m.MemoryID), "inside the interval the judge is not asked again")

	g.mu.Lock()
	g.failed[m.MemoryID] = time.Now().Add(-time.Hour - time.Second)
	g.mu.Unlock()
	g.Judges = []LastingJudge{&fakeJudge{p: 0.97}} // the judge is back
	out, _ = g.Apply(context.Background(), gs, m, accept, zerolog.Nop())
	require.Equal(t, gateHold, out)
	require.True(t, queued(g, m.MemoryID), "after the interval the hold is re-judged")
	g.evaluate(context.Background(), gs, m.MemoryID, zerolog.Nop())
	out, d := g.Apply(context.Background(), gs, m, accept, zerolog.Nop())
	require.Equal(t, gateOverride, out)
	require.True(t, d.Accept)
	g.mu.Lock()
	_, stillFailed := g.failed[m.MemoryID]
	g.mu.Unlock()
	require.False(t, stillFailed, "a recorded verdict clears the failure time")
}

func TestGateRetryUnavailable_ModelAbstainIsNotRetried(t *testing.T) {
	m := gateRec("unsure", "The depot opens at 07:00 on weekdays.", "notes")
	gs := newFakeGateStore(m)
	j := &fakeJudge{p: 0.7} // between RejectBelow and ActAt: a real abstain
	g := &Gate{Judges: []LastingJudge{j}, Version: "v1", RetryUnavailableAfter: time.Nanosecond}
	g.init()
	g.evaluate(context.Background(), gs, m.MemoryID, zerolog.Nop())
	v, ok, _ := gs.SemanticVerdict(context.Background(), m.MemoryID, "v1")
	require.True(t, ok)
	require.Equal(t, memory.VerdictAbstain, v.Verdict)
	require.NotEqual(t, ReasonJudgeUnavailable, v.Reason)
	out, _ := g.Apply(context.Background(), gs, m, accept, zerolog.Nop())
	require.Equal(t, gateHold, out)
	require.False(t, queued(g, m.MemoryID), "an uncertain answer goes to review; only an unanswered one is retried")
	require.Equal(t, int64(1), j.calls.Load())
}

func TestGateRetryUnavailable_OperatorDecisionStillWins(t *testing.T) {
	gs, m := unavailableHold(t, "v1")
	gs.review[m.MemoryID] = memory.VerdictReject
	g := &Gate{Judges: []LastingJudge{&fakeJudge{p: 0.97}}, Version: "v1", RetryUnavailableAfter: time.Nanosecond}
	g.init()
	out, d := g.Apply(context.Background(), gs, m, accept, zerolog.Nop())
	require.Equal(t, gateOverride, out)
	require.False(t, d.Accept)
	require.False(t, queued(g, m.MemoryID))
}
