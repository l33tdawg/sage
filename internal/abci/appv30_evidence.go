package abci

import (
	"context"
	"encoding/hex"
	"strings"
	"time"
)

func (app *SageApp) pinAppV30TaintEvidence(
	decisionID, targetMemoryID string,
	evidenceDigest []byte,
	height int64,
) {
	if app.taintEvidenceStore == nil {
		return
	}
	state, err := app.memoryDisclosureStateForConsensus(targetMemoryID, height)
	if err != nil || state == nil || strings.TrimSpace(state.Domain) == "" {
		app.logger.Warn().Err(err).Str("decision_id", decisionID).
			Msg("could not resolve the domain for local taint-evidence pinning")
		return
	}
	if err := app.taintEvidenceStore.PinTaintEvidence(
		context.Background(),
		state.Domain,
		decisionID,
		hex.EncodeToString(evidenceDigest),
		time.Now().UTC(),
	); err != nil {
		app.logger.Warn().Err(err).Str("decision_id", decisionID).
			Str("domain", state.Domain).
			Msg("could not pin local taint evidence")
	}
}

func (app *SageApp) queueAppV30TaintEvidenceRelease(decisionID string) {
	app.taintEvidenceReleaseMu.Lock()
	defer app.taintEvidenceReleaseMu.Unlock()
	if app.taintEvidenceRelease == nil {
		app.taintEvidenceRelease = make(map[string]struct{})
	}
	app.taintEvidenceRelease[decisionID] = struct{}{}
}

func (app *SageApp) flushAppV30TaintEvidenceReleases() {
	if app.taintEvidenceStore == nil {
		app.taintEvidenceReleaseMu.Lock()
		app.taintEvidenceRelease = nil
		app.taintEvidenceReleaseMu.Unlock()
		return
	}
	app.taintEvidenceReleaseMu.Lock()
	decisionIDs := make([]string, 0, len(app.taintEvidenceRelease))
	for decisionID := range app.taintEvidenceRelease {
		decisionIDs = append(decisionIDs, decisionID)
	}
	app.taintEvidenceRelease = nil
	app.taintEvidenceReleaseMu.Unlock()
	for _, decisionID := range decisionIDs {
		if _, err := app.taintEvidenceStore.ReleaseTaintEvidence(context.Background(), decisionID); err != nil {
			app.queueAppV30TaintEvidenceRelease(decisionID)
			app.logger.Warn().Err(err).Str("decision_id", decisionID).
				Msg("could not release local taint evidence")
		}
	}
}
