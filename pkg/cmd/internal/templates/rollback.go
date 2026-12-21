package templates

import (
	"fmt"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/glyph"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/ui"
)

// WriteRollbackPlan presents the source apply and the newly planned SQL before
// confirmation. SQL is rendered under the target database's grammar. The
// statements listed are the plan's rendered set, so a change only one shard of
// a divergent keyspace needs is shown rather than hidden behind the one entry
// per table the namespace-level changes keep; the operator is asked to confirm
// what will run, not a summary of it.
func WriteRollbackPlan(plan *apitypes.PlanResponse, sourceApplyID string) {
	fmt.Println("\nRollback Plan")
	WriteBox([]BoxRow{
		{Label: "Database", Value: plan.Database},
		{Label: "Environment", Value: plan.Environment},
		{Label: "Source apply", Value: sourceApplyID},
	}, "", nil)
	fmt.Println("\nThe following changes will be applied to rollback:")
	fmt.Println()
	dialect := schema.DialectForDatabaseType(plan.DatabaseType)
	for _, table := range plan.RenderedTables() {
		// The table name and the DDL come from the schema files, so their
		// control runes are removed: the DDL's after formatting decodes its
		// literals' escapes, and before highlighting adds the CLI's colors.
		fmt.Printf("  %s (%s):\n", ui.TerminalSafeLine(table.TableName), table.ChangeType)
		fmt.Println(IndentSQL(ui.TerminalSafe(ddl.FormatDDLForDialect(dialect, table.DDL)), "    "))
	}
	for _, change := range plan.Changes {
		switch {
		case change.ShowsVSchemaChange():
			fmt.Printf("  %s: VSchema update\n", change.Namespace)
		case plan.FinalizesOnly(change):
			fmt.Printf("  %s: finalized by the engine once every shard's DDL has landed\n", change.Namespace)
		}
	}
}

// WriteRollbackLeavesAlone names the tables the rollback leaves as they are
// because the apply did not change them
// (apitypes.PlanResponse.RollbackLeavesAlone), or prints nothing when there
// are none.
func WriteRollbackLeavesAlone(plan *apitypes.PlanResponse, sourceApplyID string) {
	if len(plan.RollbackLeavesAlone) == 0 {
		return
	}
	fmt.Printf("\n%s  %s\n\n", glyph.Attention, presentation.RollbackLeavesAlone(sourceApplyID))
	for _, table := range plan.RollbackLeavesAlone {
		fmt.Printf("  - %s\n", ui.StripControlText(table.Namespace+"."+table.Name))
	}
}

// WriteRollbackRestores names the tables a rollback plan restores from
// quarantine (apitypes.PlanResponse.RollbackRestores), or prints nothing when
// there are none. The plan has no statement for them, so this is the only
// place the operator sees them before confirming.
func WriteRollbackRestores(plan *apitypes.PlanResponse, sourceApplyID string) {
	if len(plan.RollbackRestores) == 0 {
		return
	}
	fmt.Printf("\n%s\n\n", presentation.RollbackRestores(sourceApplyID))
	writeRollbackRestoreItems(plan.RollbackRestores)
}

// WriteRollbackEmptyTables names the dropped tables a rollback plan creates
// again without their rows (apitypes.PlanResponse.RollbackEmptyTables), and
// why, or prints nothing when there are none.
func WriteRollbackEmptyTables(plan *apitypes.PlanResponse) {
	if len(plan.RollbackEmptyTables) == 0 {
		return
	}
	fmt.Printf("\n%s  %s\n\n", glyph.Attention, presentation.RollbackEmptyTables)
	for _, table := range plan.RollbackEmptyTables {
		fmt.Printf("  - %s\n", presentation.RollbackEmptyTableItem(ui.StripControlText(table.Namespace+"."+table.Table), table))
	}
}

// WriteStoredRollbackRestores lists the tables a stored rollback plan
// restores from quarantine, or prints nothing when there are none. A stored
// plan does not name the apply it rolls back, so the heading names the plan.
func WriteStoredRollbackRestores(plan *apitypes.PlanResponse) {
	if len(plan.RollbackRestores) == 0 {
		return
	}
	fmt.Printf("\n%s\n\n", presentation.StoredRollbackRestores)
	writeRollbackRestoreItems(plan.RollbackRestores)
}

// RestoresOnly reports whether a plan's only work is restoring tables from
// quarantine.
func RestoresOnly(plan *apitypes.PlanResponse) bool {
	if len(plan.RollbackRestores) == 0 {
		return false
	}
	withoutRestores := *plan
	withoutRestores.RollbackRestores = nil
	return !withoutRestores.HasChanges()
}

// WriteRollbackRestored names the tables a rollback restored from quarantine
// before it started (apitypes.ApplyResponse.Restored), or prints nothing when
// there are none.
func WriteRollbackRestored(restored []*apitypes.RollbackRestore) {
	if len(restored) == 0 {
		return
	}
	fmt.Printf("\n%s\n\n", presentation.RollbackRestored)
	writeRollbackRestoreItems(restored)
}

// WriteRollbackRestoredOnly reports a rollback that restored its tables and
// had nothing else to run, so its apply was stored already completed.
func WriteRollbackRestoredOnly(restored []*apitypes.RollbackRestore) {
	WriteRollbackRestored(restored)
	fmt.Printf("\n%s\n", presentation.RollbackRestoredOnly)
}

func writeRollbackRestoreItems(restores []*apitypes.RollbackRestore) {
	for _, table := range restores {
		fmt.Printf("  - %s\n", presentation.RollbackRestoreItem(
			ui.StripControlText(table.Namespace+"."+table.Table), ui.StripControlText(table.DropID), table))
	}
}

// WriteRollbackKeeps names the changes of the apply being rolled back that the
// rollback leaves in place (apitypes.PlanResponse.RollbackKeeps), or prints
// nothing when there are none. Each is named as text, a type or a label on a
// type, never as SQL, so the only SQL the plan shows is what the rollback
// runs.
func WriteRollbackKeeps(plan *apitypes.PlanResponse, sourceApplyID string) {
	if len(plan.RollbackKeeps) == 0 {
		return
	}
	fmt.Printf("\n%s  %s\n\n", glyph.Attention, presentation.RollbackKeeps(sourceApplyID))
	for _, change := range plan.RollbackKeeps {
		typeName := ui.StripControlText(change.Namespace + "." + change.Name)
		if change.Label == "" {
			fmt.Printf("  - %s\n", presentation.RollbackKeptTypeItem(typeName))
			continue
		}
		fmt.Printf("  - %s\n", presentation.RollbackKeptLabelItem(change.Label, typeName))
	}
}

// WriteRejectedRollbackLabels names the enum labels the apply of a rejected
// rollback added, beneath the refusal, or prints nothing when it added none.
// The refusal's fix is a PR that undoes the apply, and no PR can remove a
// label. The apply's other kept changes are left out: whether such a PR
// removes them depends on what it changes.
func WriteRejectedRollbackLabels(plan *apitypes.PlanResponse) {
	var labels []*apitypes.RollbackKeptChange
	for _, change := range plan.RollbackKeeps {
		if change.Label != "" {
			labels = append(labels, change)
		}
	}
	if len(labels) == 0 {
		return
	}
	name := func(change *apitypes.RollbackKeptChange) string {
		return ui.StripControlText(change.Namespace + "." + change.Name)
	}
	if len(labels) == 1 {
		fmt.Printf("%s  %s\n\n", glyph.Attention, presentation.RejectedRollbackKeptLabel(labels[0].Label, name(labels[0])))
		return
	}
	fmt.Printf("%s  %s\n\n", glyph.Attention, presentation.RejectedRollbackKeptLabels)
	for _, change := range labels {
		fmt.Printf("  - %s\n", presentation.RollbackKeptLabel(change.Label, name(change)))
	}
	fmt.Println()
}
