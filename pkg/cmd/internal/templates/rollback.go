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
		fmt.Printf("  - %s\n", presentation.StripControlText(table.Namespace+"."+table.Name))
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
		typeName := presentation.StripControlText(change.Namespace + "." + change.Name)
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
		return presentation.StripControlText(change.Namespace + "." + change.Name)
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
