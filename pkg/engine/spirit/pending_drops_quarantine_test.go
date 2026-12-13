package spirit

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/pendingdrops"
)

// Each refusal the restore returns reaches the caller as the engine refusal
// that says the same thing, naming the copy it is about and keeping the
// restore's own error for the logs. Any other error is returned as it is.
func TestRestoreRefusalWrapsEachCauseInItsEngineRefusal(t *testing.T) {
	copied := pendingdrops.Copy{Table: "20261203140509_shop_refunds", DropID: "drop-3e9b0c7d21a4f586", SourceSchema: "shop", SourceTable: "refunds"}
	for _, r := range restoreRefusals {
		cause := fmt.Errorf("restore pending drop: %w", &pendingdrops.RefusedError{Copy: copied, Reason: r.cause})
		err := restoreRefusal(cause)
		var refused *engine.PendingDropRefusedError
		require.ErrorAs(t, err, &refused, r.cause.Error())
		assert.ErrorIs(t, err, r.refusal, r.cause.Error())
		assert.ErrorIs(t, err, r.cause, r.cause.Error())
		assert.Equal(t, "20261203140509_shop_refunds", refused.Copy.Table)
		assert.Equal(t, "refunds", refused.Copy.SourceTable)
		assert.Equal(t, cause.Error(), err.Error())
	}
	other := errors.New("connection reset")
	assert.Same(t, other, restoreRefusal(other))
}

// Each refusal the drop returns reaches the caller as the engine refusal that
// says the same thing, naming the copy it is about and keeping the drop's own
// error for the logs. Any other error is returned as it is.
func TestDropRefusalWrapsEachCauseInItsEngineRefusal(t *testing.T) {
	copied := pendingdrops.Copy{Table: "20261203140509123_refunds", DropID: "drop-3e9b0c7d21a4f586", SourceSchema: "shop", SourceTable: "refunds"}
	for _, r := range dropRefusals {
		cause := fmt.Errorf("drop pending drop: %w", &pendingdrops.RefusedError{Copy: copied, Reason: r.cause})
		err := dropRefusal(cause)
		var refused *engine.PendingDropRefusedError
		require.ErrorAs(t, err, &refused, r.cause.Error())
		assert.ErrorIs(t, err, r.refusal, r.cause.Error())
		assert.ErrorIs(t, err, r.cause, r.cause.Error())
		assert.Equal(t, "20261203140509123_refunds", refused.Copy.Table)
		assert.Equal(t, cause.Error(), err.Error())
	}
	other := errors.New("connection reset")
	assert.Same(t, other, dropRefusal(other))
}

// The deployment's cleanup reaches the drop as the mode that says the same
// thing, and any value the drop does not know drops nothing.
func TestCleanupModeKeepsTheDeploymentsCleanup(t *testing.T) {
	assert.Equal(t, pendingdrops.CleanupDrops, cleanupMode(engine.PendingDropsCleanupDrops))
	assert.Equal(t, pendingdrops.CleanupDryRun, cleanupMode(engine.PendingDropsCleanupDryRun))
	assert.Equal(t, pendingdrops.CleanupOff, cleanupMode(engine.PendingDropsCleanupOff))
	assert.Equal(t, pendingdrops.CleanupUnreported, cleanupMode(engine.PendingDropsCleanupUnreported))
	assert.Equal(t, pendingdrops.CleanupUnreported, cleanupMode(engine.PendingDropsCleanup(99)))
}

// A settle's mode and outcome cross into and out of pendingdrops as the
// values that say the same thing, and a value either side does not know is
// an error rather than a guess.
func TestSettleModeAndOutcomeSayTheSameThing(t *testing.T) {
	for engineMode, want := range map[engine.PendingDropSettleMode]pendingdrops.SettleMode{
		engine.PendingDropSettleResume: pendingdrops.SettleResume,
		engine.PendingDropSettleFinal:  pendingdrops.SettleFinal,
	} {
		got, err := settleMode(engineMode)
		require.NoError(t, err)
		assert.Equal(t, want, got)
	}
	_, err := settleMode(engine.PendingDropSettleMode(0))
	require.Error(t, err)

	for outcome, want := range map[pendingdrops.SettleOutcome]engine.PendingDropSettleOutcome{
		pendingdrops.SettleMoved:      engine.PendingDropSettleMoved,
		pendingdrops.SettleNeverMoved: engine.PendingDropSettleNeverMoved,
		pendingdrops.SettleMissing:    engine.PendingDropSettleMissing,
	} {
		got, err := settleOutcome(outcome)
		require.NoError(t, err)
		assert.Equal(t, want, got)
	}
	_, err = settleOutcome(pendingdrops.SettleOutcome(0))
	require.Error(t, err)
}

// Each record a prune reports reaches the caller with the engine's outcome,
// and a kept record's reason as the engine refusal that says the same thing.
func TestPrunedRecordsSayTheSameThing(t *testing.T) {
	kept := fmt.Errorf("still there: %w", pendingdrops.ErrCopyStillPresent)
	records, err := prunedRecords([]pendingdrops.PrunedRecord{
		{Record: pendingdrops.PruneRecord{Table: "a", DropID: "drop-a"}, Outcome: pendingdrops.PruneDeleted},
		{Record: pendingdrops.PruneRecord{Table: "b", DropID: "drop-b"}, Outcome: pendingdrops.PruneAlreadyGone},
		{Record: pendingdrops.PruneRecord{Table: "c", DropID: "drop-c"}, Outcome: pendingdrops.PruneKept, Reason: kept},
	})
	require.NoError(t, err)
	require.Len(t, records, 3)
	assert.Equal(t, engine.PendingDropRecord{Table: "a", DropID: "drop-a"}, records[0].Record)
	assert.Equal(t, engine.PendingDropPruneDeleted, records[0].Outcome)
	assert.Equal(t, engine.PendingDropPruneAlreadyGone, records[1].Outcome)
	assert.Equal(t, engine.PendingDropPruneKept, records[2].Outcome)
	var refused *engine.PendingDropRefusedError
	require.ErrorAs(t, records[2].Reason, &refused)
	assert.ErrorIs(t, records[2].Reason, engine.ErrPendingDropCopyPresent)

	_, err = prunedRecords([]pendingdrops.PrunedRecord{{Record: pendingdrops.PruneRecord{Table: "d"}}})
	require.ErrorContains(t, err, "unknown prune outcome")
}

// A prune the control plane accepts is one the quarantine accepts too, so the
// two limits on how many records one prune names are the same.
func TestPruneRecordLimitsAgree(t *testing.T) {
	assert.Equal(t, pendingdrops.MaxPruneRecords, engine.MaxPendingDropPruneRecords)
}
