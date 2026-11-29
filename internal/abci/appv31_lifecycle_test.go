package abci

import (
	"context"
	"fmt"
	abcitypes "github.com/cometbft/cometbft/abci/types"
	"github.com/l33tdawg/sage/internal/store"
	"github.com/l33tdawg/sage/internal/tx"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
	"testing"
	"time"
)

func TestAppV31StrictBoundaryAndDormantAutoVote(t *testing.T) {
	require.Equal(t, tx.CanonicalUpgradeName(31), appV31UpgradeName)
	require.Equal(t, uint64(31), MaxCompiledAppVersion())
	require.Equal(t, uint64(29), MaxSupportedAppVersion())
	app := setupTestApp(t)
	app.state.Height = 101
	require.NoError(t, app.refreshAppV31Fork())
	require.False(t, app.postAppV31Fork(101))
	app.freshGenesisAppVersion = 30
	require.NoError(t, app.badgerStore.MarkUpgradeApplied(appV31UpgradeName, 31, 100))
	require.NoError(t, app.refreshAppV31Fork())
	require.NoError(t, app.validateAppV31Prerequisite())
	require.False(t, app.postAppV31Fork(100))
	require.True(t, app.postAppV31Fork(101))
	require.Equal(t, uint64(31), app.currentAppVersion())
	scoped := app.badgerStore.BeginConsensusTransaction(nil)
	defer scoped.DiscardConsensusTransaction()
	clone := app.cloneForAppV20Finalize(scoped)
	require.Equal(t, app.appV31AppliedHeight, clone.appV31AppliedHeight)
	clone.appV31AppliedHeight = 102
	app.publishAppV20FinalizeLocked(clone)
	require.Equal(t, int64(102), app.appV31AppliedHeight)
}

func TestAppV31RecoveryRejectsMissingOrUnorderedPredecessor(t *testing.T) {
	for _, height := range []int64{0, 100, 101} {
		t.Run(fmt.Sprint(height), func(t *testing.T) {
			app := setupTestApp(t)
			app.state.Height = 101
			require.NoError(t, app.badgerStore.MarkUpgradeApplied(appV31UpgradeName, 31, 100))
			require.NoError(t, app.refreshAppV31Fork())
			if height > 0 {
				require.NoError(t, app.badgerStore.MarkUpgradeApplied(appV30UpgradeName, 30, height))
				app.appV30AppliedHeight = height
			}
			require.Error(t, app.validateAppV31Prerequisite())
		})
	}
}

func TestAppV31RecoveryRejectsMalformedAndAheadReceipts(t *testing.T) {
	for _, version := range []uint64{30, 31} {
		app := setupTestApp(t)
		app.state.Height = 10
		require.NoError(t, app.badgerStore.MarkUpgradeApplied(appV31UpgradeName, version, 100))
		require.Error(t, app.refreshAppV31Fork())
		require.Zero(t, app.appV31AppliedHeight)
	}
}

func TestAppV31ConstructorRejectsMalformedReceiptRatherThanFallingBack(t *testing.T) {
	app := setupTestApp(t)
	manifest, root, agent := freshGenesisFixture(t, 30, 4, false)
	_, err := app.InitChain(context.Background(), freshGenesisRequest(t, "v31-recovery", manifest, root, agent))
	require.NoError(t, err)
	finalizeAndCommit(t, app, &abcitypes.RequestFinalizeBlock{Height: 1, Time: time.Unix(1, 0).UTC()})
	require.NoError(t, app.stopMemoryTaintMirrorWorker())
	require.NoError(t, app.badgerStore.MarkUpgradeApplied(appV31UpgradeName, 30, 1))
	_, err = NewSageAppWithStores(app.badgerStore, app.offchainStore, zerolog.Nop())
	require.ErrorContains(t, err, "invalid applied app-v31 record")
}

func TestAppV31ScheduledActivationRefusesBeforeV30(t *testing.T) {
	app := setupTestApp(t)
	manifest, root, agent := freshGenesisFixture(t, 29, 4, false)
	_, err := app.InitChain(context.Background(), freshGenesisRequest(t, "v31-no-skip", manifest, root, agent))
	require.NoError(t, err)
	require.NoError(t, app.badgerStore.SetUpgradePlan(&store.UpgradePlanRecord{Name: appV31UpgradeName, TargetAppVersion: 31, ActivationHeight: 1}))
	_, err = app.FinalizeBlock(context.Background(), &abcitypes.RequestFinalizeBlock{Height: 1, Time: time.Unix(1, 0).UTC()})
	require.ErrorContains(t, err, "want 30")
	require.Zero(t, app.appV31AppliedHeight)
}

func TestAppV31ProposalRefusesPredecessorSkip(t *testing.T) {
	app := setupTestApp(t)
	ak := newAgentKey(t)
	proposal := makeUpgradeProposeTx(t, ak, appV31UpgradeName, 31, "", 10)
	response := app.processUpgradePropose(proposal, 100, time.Now())
	require.Equal(t, uint32(47), response.Code)
	require.Contains(t, response.Log, "requires current committed app version 30")
	record, err := app.badgerStore.GetUpgradePlan()
	require.ErrorContains(t, err, "no pending upgrade plan")
	require.Nil(t, record)
}

func TestAppV31AppliedV30PredecessorSequentialActivation(t *testing.T) {
	app := setupTestApp(t)
	publicMemoryTestRecord(t, app.badgerStore, "v31-public")
	stageAppV28Activation(t, app, 60)
	finalizeAndCommit(t, app, &abcitypes.RequestFinalizeBlock{Height: 60, Time: appV23BlockTime()})
	finalizeAndCommit(t, app, &abcitypes.RequestFinalizeBlock{Height: 61, Time: appV23BlockTime()})
	for version := uint64(29); version <= 31; version++ {
		h := int64(62 + (version-29)*2)
		require.NoError(t, app.badgerStore.SetUpgradePlan(&store.UpgradePlanRecord{Name: tx.CanonicalUpgradeName(version), TargetAppVersion: version, ActivationHeight: h, ProposedAt: h - 1}))
		result, err := app.FinalizeBlock(context.Background(), &abcitypes.RequestFinalizeBlock{Height: h, Time: appV23BlockTime()})
		require.NoError(t, err)
		require.Equal(t, version, result.ConsensusParamUpdates.Version.App)
		_, err = app.Commit(context.Background(), &abcitypes.RequestCommit{})
		require.NoError(t, err)
		require.Equal(t, version, app.currentAppVersion())
		if version == 31 {
			require.False(t, app.postAppV31Fork(h))
			require.True(t, app.postAppV31Fork(h+1))
			require.NoError(t, app.validateAppV31Prerequisite())
			record, err := app.badgerStore.GetAppliedUpgrade(appV31UpgradeName)
			require.NoError(t, err)
			require.Equal(t, int64(66), record.AppliedHeight)
		}
		finalizeAndCommit(t, app, &abcitypes.RequestFinalizeBlock{Height: h + 1, Time: appV23BlockTime()})
	}
}

func TestAppV31FreshStateSyncRejectsInvalidGovernedSuccessor(t *testing.T) {
	for _, row := range []struct {
		name           string
		origin, target uint64
		height         int64
		predecessor    bool
		want           string
	}{
		{"malformed", 30, 30, 1, false, "invalid applied app-v31 record"},
		{"ahead", 30, 31, 4, false, "ahead of persisted"},
		{"missing-predecessor", 29, 31, 1, false, "missing active app-v30 predecessor"},
		{"unordered", 29, 31, 1, true, "must be after"},
	} {
		t.Run(row.name, func(t *testing.T) {
			app := setupTestApp(t)
			manifest, root, agent := freshGenesisFixture(t, row.origin, 4, false)
			_, err := app.InitChain(context.Background(), freshGenesisRequest(t, "v31-statesync", manifest, root, agent))
			require.NoError(t, err)
			finalizeAndCommit(t, app, &abcitypes.RequestFinalizeBlock{Height: 1, Time: time.Unix(1, 0).UTC()})
			if row.predecessor {
				require.NoError(t, app.badgerStore.MarkUpgradeApplied(appV30UpgradeName, 30, 1))
			}
			require.NoError(t, app.badgerStore.MarkUpgradeApplied(appV31UpgradeName, row.target, row.height))
			_, _, err = inspectAppV20StateSyncStore(context.Background(), app.badgerStore, "v31 invalid successor")
			require.ErrorContains(t, err, row.want)
		})
	}
}
