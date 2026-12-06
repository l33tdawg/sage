package main

import (
	"context"
	"os"
	"strings"
	"time"

	"github.com/l33tdawg/sage/internal/hunch"
	"github.com/l33tdawg/sage/internal/ollamad"
	"github.com/l33tdawg/sage/internal/orgpolicy"
	"github.com/l33tdawg/sage/internal/store"
	"github.com/l33tdawg/sage/internal/voter"
	"github.com/l33tdawg/sage/web"
)

type sqliteOrgPolicyKV struct {
	store *store.SQLiteStore
}

func (kv sqliteOrgPolicyKV) GetState(key string) ([]byte, error) {
	return kv.store.GetOrgPolicyState(context.Background(), key)
}

func (kv sqliteOrgPolicyKV) SetStatesAtomic(writes []orgpolicy.KVWrite) error {
	converted := make([]store.StateWrite, len(writes))
	for i, write := range writes {
		converted[i] = store.StateWrite{Key: write.Key, Value: write.Value}
	}
	return kv.store.SetOrgPolicyStatesAtomic(context.Background(), converted)
}

func (kv sqliteOrgPolicyKV) CompareAndSetStatesAtomic(
	conditions []orgpolicy.KVCondition,
	writes []orgpolicy.KVWrite,
) (bool, error) {
	convertedConditions := make([]store.StateCondition, len(conditions))
	for i, condition := range conditions {
		convertedConditions[i] = store.StateCondition{Key: condition.Key, Value: condition.Value}
	}
	convertedWrites := make([]store.StateWrite, len(writes))
	for i, write := range writes {
		convertedWrites[i] = store.StateWrite{Key: write.Key, Value: write.Value}
	}
	return kv.store.CompareAndSetOrgPolicyStatesAtomic(
		context.Background(), convertedConditions, convertedWrites,
	)
}

func (kv sqliteOrgPolicyKV) ListStateKeys(prefix string, limit int) ([]string, error) {
	return kv.store.ListOrgPolicyStateKeys(context.Background(), prefix, limit)
}

func configuredFleetJudgePin() orgpolicy.JudgePin {
	model := strings.TrimSpace(os.Getenv("SAGE_LOCAL_JUDGE_MODEL"))
	pin := orgpolicy.JudgePin{
		ModelTag:      model,
		ChecksVersion: hunch.ChecksVersion,
	}
	if model == ollamad.JudgeModelTag {
		pin.GGUFSHA256 = ollamad.JudgeGGUFSHA256
		pin.BlobSHA256 = ollamad.JudgeModelBlobSHA256
	}
	return pin
}

func attachOrgPolicyJudgePin(gate *voter.Gate, projection *store.SQLiteStore) *voter.Gate {
	if projection == nil {
		return gate
	}
	if gate == nil {
		gate = &voter.Gate{Version: "fleet-policy-pin"}
	}
	pin := configuredFleetJudgePin()
	policies := orgpolicy.NewStore(sqliteOrgPolicyKV{store: projection})
	gate.JudgePinVerifier = func() (bool, error) {
		return policies.CheckFleetJudgePin(pin)
	}
	return gate
}

func attachOrgPolicyRetention(dashboard *web.DashboardHandler, projection *store.SQLiteStore) {
	if dashboard == nil || projection == nil {
		return
	}
	policies := orgpolicy.NewStore(sqliteOrgPolicyKV{store: projection})
	dashboard.RetentionPolicyGate = func(_ context.Context, ownerPresent bool) error {
		return policies.VerifyRetentionPurge(time.Now().Unix(), ownerPresent)
	}
}
