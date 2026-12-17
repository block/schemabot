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
