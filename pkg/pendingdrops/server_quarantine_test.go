package pendingdrops

import (
	"errors"
	"fmt"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
)

// Each refusal the restore returns reaches the caller as the engine refusal
// that says the same thing, naming the copy it is about and keeping the
// restore's own error for the logs. Any other error is returned as it is.
func TestRestoreRefusalWrapsEachCauseInItsEngineRefusal(t *testing.T) {
	mysql := NewMySQLServerQuarantine(nil, slog.Default())
	copied := Copy{Table: "20261203140509_shop_refunds", DropID: "drop-3e9b0c7d21a4f586", SourceSchema: "shop", SourceTable: "refunds"}
	for _, r := range restoreRefusals {
		cause := fmt.Errorf("restore pending drop: %w", &RefusedError{Copy: copied, Reason: r.cause})
		err := mysql.refusal(cause, restoreRefusals)
		var refused *engine.PendingDropRefusedError
		require.ErrorAs(t, err, &refused, r.cause.Error())
		assert.ErrorIs(t, err, r.refusal, r.cause.Error())
		assert.ErrorIs(t, err, r.cause, r.cause.Error())
		assert.Equal(t, "20261203140509_shop_refunds", refused.Copy.Table)
		assert.Equal(t, "refunds", refused.Copy.SourceTable)
		assert.Equal(t, cause.Error(), err.Error())
	}
	other := errors.New("connection reset")
	assert.Same(t, other, mysql.refusal(other, restoreRefusals))
}

// Each refusal the drop returns reaches the caller as the engine refusal that
// says the same thing, naming the copy it is about and keeping the drop's own
// error for the logs. Any other error is returned as it is.
func TestDropRefusalWrapsEachCauseInItsEngineRefusal(t *testing.T) {
	mysql := NewMySQLServerQuarantine(nil, slog.Default())
	copied := Copy{Table: "20261203140509123_refunds", DropID: "drop-3e9b0c7d21a4f586", SourceSchema: "shop", SourceTable: "refunds"}
	for _, r := range dropRefusals {
		cause := fmt.Errorf("drop pending drop: %w", &RefusedError{Copy: copied, Reason: r.cause})
		err := mysql.refusal(cause, dropRefusals)
		var refused *engine.PendingDropRefusedError
		require.ErrorAs(t, err, &refused, r.cause.Error())
		assert.ErrorIs(t, err, r.refusal, r.cause.Error())
		assert.ErrorIs(t, err, r.cause, r.cause.Error())
		assert.Equal(t, "20261203140509123_refunds", refused.Copy.Table)
		assert.Equal(t, cause.Error(), err.Error())
	}
	other := errors.New("connection reset")
	assert.Same(t, other, mysql.refusal(other, dropRefusals))
}

// The deployment's cleanup reaches the drop as the mode that says the same
// thing, and any value the drop does not know drops nothing.
func TestCleanupModeKeepsTheDeploymentsCleanup(t *testing.T) {
	assert.Equal(t, CleanupDrops, cleanupMode(engine.PendingDropsCleanupDrops))
	assert.Equal(t, CleanupDryRun, cleanupMode(engine.PendingDropsCleanupDryRun))
	assert.Equal(t, CleanupOff, cleanupMode(engine.PendingDropsCleanupOff))
	assert.Equal(t, CleanupUnreported, cleanupMode(engine.PendingDropsCleanupUnreported))
	assert.Equal(t, CleanupUnreported, cleanupMode(engine.PendingDropsCleanup(99)))
}

// A settle's mode and outcome cross into and out of pendingdrops as the
// values that say the same thing, and a value either side does not know is
// an error rather than a guess.
func TestSettleModeAndOutcomeSayTheSameThing(t *testing.T) {
	for engineMode, want := range map[engine.PendingDropSettleMode]SettleMode{
		engine.PendingDropSettleResume: SettleResume,
		engine.PendingDropSettleFinal:  SettleFinal,
	} {
		got, err := settleMode(engineMode)
		require.NoError(t, err)
		assert.Equal(t, want, got)
	}
	_, err := settleMode(engine.PendingDropSettleMode(0))
	require.Error(t, err)

	for outcome, want := range map[SettleOutcome]engine.PendingDropSettleOutcome{
		SettleMoved:      engine.PendingDropSettleMoved,
		SettleNeverMoved: engine.PendingDropSettleNeverMoved,
		SettleMissing:    engine.PendingDropSettleMissing,
	} {
		got, err := settleOutcome(outcome)
		require.NoError(t, err)
		assert.Equal(t, want, got)
	}
	_, err = settleOutcome(SettleOutcome(0))
	require.Error(t, err)
}

// Each record a prune reports reaches the caller with the engine's outcome,
// and a kept record's reason as the engine refusal that says the same thing.
func TestPrunedRecordsSayTheSameThing(t *testing.T) {
	mysql := NewMySQLServerQuarantine(nil, slog.Default())
	kept := fmt.Errorf("still there: %w", ErrCopyStillPresent)
	records, err := mysql.prunedRecords([]PrunedRecord{
		{Record: PruneRecord{Table: "a", DropID: "drop-a"}, Outcome: PruneDeleted},
		{Record: PruneRecord{Table: "b", DropID: "drop-b"}, Outcome: PruneAlreadyGone},
		{Record: PruneRecord{Table: "c", DropID: "drop-c"}, Outcome: PruneKept, Reason: kept},
	})
	require.NoError(t, err)
	require.Len(t, records, 3)
	assert.Equal(t, engine.PendingDropRecord{QuarantineNamespace: Database, Table: "a", DropID: "drop-a"}, records[0].Record)
	assert.Equal(t, engine.PendingDropPruneDeleted, records[0].Outcome)
	assert.Equal(t, engine.PendingDropPruneAlreadyGone, records[1].Outcome)
	assert.Equal(t, engine.PendingDropPruneKept, records[2].Outcome)
	var refused *engine.PendingDropRefusedError
	require.ErrorAs(t, records[2].Reason, &refused)
	assert.ErrorIs(t, records[2].Reason, engine.ErrPendingDropCopyPresent)

	_, err = mysql.prunedRecords([]PrunedRecord{{Record: PruneRecord{Table: "d"}}})
	require.ErrorContains(t, err, "unknown prune outcome")
}

// The engine's documented prune cap is the one the quarantine enforces.
func TestPruneCapMatchesTheQuarantines(t *testing.T) {
	assert.Equal(t, engine.MaxPrunePendingDropRecords, MaxPruneRecords)
}

// A MySQL copy lives in the server's pending drops database, so the MySQL
// quarantine accepts that namespace, or none from a caller that predates the
// field, and names the copy to its statements by table alone.
func TestMySQLQuarantineSchemaIsThePendingDropsDatabase(t *testing.T) {
	mysql := NewMySQLServerQuarantine(nil, slog.Default())
	for _, namespace := range []string{"", Database} {
		quarantineSchema, err := mysql.dialect.quarantineSchema(namespace)
		require.NoError(t, err)
		assert.Empty(t, quarantineSchema)
	}
	_, err := mysql.dialect.quarantineSchema("_pending_drops_20261203140509123_refunds")
	require.ErrorContains(t, err, "holds no MySQL copy")
	assert.Equal(t, Database, mysql.dialect.namespace(Copy{Table: "20261203140509123_refunds"}))
}

// A PostgreSQL copy lives in a quarantine schema of its own, so the
// PostgreSQL quarantine names each copy by that schema and refuses a request
// that names none, since no other name tells two copies of one table apart.
func TestPostgresQuarantineNamesEachCopyByItsSchema(t *testing.T) {
	postgres := NewPostgresServerQuarantine(nil, slog.Default())
	quarantineSchema, err := postgres.dialect.quarantineSchema("_pending_drops_20261203140509123_refunds")
	require.NoError(t, err)
	assert.Equal(t, "_pending_drops_20261203140509123_refunds", quarantineSchema)
	_, err = postgres.dialect.quarantineSchema("")
	require.ErrorContains(t, err, "a quarantine namespace is required")
	assert.Equal(t, "_pending_drops_20261203140509123_refunds",
		postgres.dialect.namespace(Copy{Schema: "_pending_drops_20261203140509123_refunds", Table: "refunds"}))
	identity, err := postgres.dialect.serverIdentity(t.Context(), nil)
	require.NoError(t, err)
	assert.Empty(t, identity, "a PostgreSQL target reports no server identity")
}
