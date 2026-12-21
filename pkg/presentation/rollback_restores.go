package presentation

import (
	"fmt"
	"strings"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/ui"
)

// RollbackRestores heads the tables a rollback plan restores from quarantine
// (apitypes.PlanResponse.RollbackRestores), so the reader sees the table comes
// back with its rows rather than empty. applyID arrives marked up for the
// surface.
func RollbackRestores(applyID string) string {
	return fmt.Sprintf("Rolling back %s restores these tables from quarantine with their rows, before it runs anything else:", applyID)
}

// StoredRollbackRestores heads the tables a stored rollback plan restores
// from quarantine, where the apply it rolls back is not named.
const StoredRollbackRestores = "This rollback plan restores these tables from quarantine with their rows, before it runs anything else:"

// RollbackRestored heads the tables a rollback restored from quarantine
// before it started (apitypes.ApplyResponse.Restored).
const RollbackRestored = "Restored from quarantine with their rows:"

// RollbackRestoreItem lists one restored table: its name and drop ID, which
// arrive marked up for the surface, then the size the dropped table had and,
// on a plan, how long its copy is kept, each when restore records it.
func RollbackRestoreItem(table, dropID string, restore *apitypes.RollbackRestore) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s (%s)", table, dropID)
	if restore.EstimatedRows != nil {
		fmt.Fprintf(&b, " · %s rows", ui.FormatApproxRows(*restore.EstimatedRows))
	}
	b.WriteString(ui.FormatTableSizeClause(restore.EstimatedBytes))
	if restore.ExpiresAt != nil {
		fmt.Fprintf(&b, " · kept until %s", ui.FormatUTCMinute(*restore.ExpiresAt))
	}
	return b.String()
}

// RollbackRestoredOnly ends a rollback that restored its tables and had
// nothing else to run, so its apply was stored already completed.
const RollbackRestoredOnly = "Rollback complete: restoring these tables was all it had to do."

// RollbackEmptyTables heads the tables a rollback plan creates again without
// their rows (apitypes.PlanResponse.RollbackEmptyTables).
const RollbackEmptyTables = "These dropped tables come back empty, without their rows:"

// rollbackEmptyReasons says, for each apitypes.RollbackEmpty reason, why a
// dropped table comes back without its rows.
var rollbackEmptyReasons = map[string]string{
	apitypes.RollbackEmptyNoCopy:          "no copy of it is recorded for this apply",
	apitypes.RollbackEmptyCopyDropped:     "its copy in quarantine was dropped",
	apitypes.RollbackEmptyCopyMissing:     "its copy is no longer in quarantine, and no restore or drop of it is recorded",
	apitypes.RollbackEmptyCopyRestored:    "its copy was already restored once",
	apitypes.RollbackEmptyCopyNeverMoved:  "it was never moved into quarantine, so no copy of it exists",
	apitypes.RollbackEmptyCopyUnconfirmed: "its copy is not confirmed in quarantine yet, and planning the rollback again once it is restores its rows",
	apitypes.RollbackEmptyNameShared:      "the rollback also changes a table of the same name in another namespace",
}

// RollbackEmptyTableItem lists one table a rollback creates again empty: its
// name, which arrives marked up for the surface, then why.
func RollbackEmptyTableItem(table string, empty *apitypes.RollbackEmptyTable) string {
	reason, ok := rollbackEmptyReasons[empty.Reason]
	if !ok {
		reason = "its copy cannot be restored"
	}
	return table + ": " + reason
}
