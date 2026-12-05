package templates

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/schema"
)

const nnIndexDDL = "CREATE INDEX CONCURRENTLY nn_conc2_idx ON public.nn USING btree (id, note);"

// The notice above a plan names the apply, its state, that an apply of the
// plan is refused until it ends, and the command that watches it in the plan's
// own environment. A plan that names no running apply has none.
func TestRunningApplyNoticeText(t *testing.T) {
	assert.Equal(t,
		"⏳ apply-1f64c5fbf68b4792 is running on this database; apply is refused until it finishes. Watch it: schemabot status apply-1f64c5fbf68b4792 -e development",
		RunningApplyNoticeText(&apitypes.RunningApplyResponse{ApplyID: "apply-1f64c5fbf68b4792", State: "running"}, "development"))
	assert.Contains(t,
		RunningApplyNoticeText(&apitypes.RunningApplyResponse{ApplyID: "apply-1", State: "waiting_for_cutover"}, "production"),
		"apply-1 is waiting for cutover on this database")
	assert.Contains(t,
		RunningApplyNoticeText(&apitypes.RunningApplyResponse{ApplyID: "apply-1"}, "production"),
		"apply-1 is in progress on this database")
	assert.Empty(t, RunningApplyNoticeText(nil, "development"))
	assert.Empty(t, RunningApplyNoticeText(&apitypes.RunningApplyResponse{State: "running"}, "development"))
}

// A statement the running apply is already making carries a line beneath its
// SQL naming the apply; a statement it is not making has none.
func TestWriteSQLChangesMarksStatementsBeingApplied(t *testing.T) {
	out := captureStdout(t, func() {
		WriteSQLChanges([]DDLChange{
			{ChangeType: "ALTER", TableName: "nn", DDL: nnIndexDDL, BeingAppliedBy: "apply-1f64c5fbf68b4792"},
			{ChangeType: "ALTER", TableName: "other", DDL: "CREATE INDEX other_idx ON public.other USING btree (id);"},
		}, schema.DialectPostgres)
	})
	plain := ansiEscape.ReplaceAllString(out, "")

	assert.Contains(t, plain, "     ~ nn\n")
	assert.Contains(t, plain, "ON public.nn USING btree (id, note);\n       ⏳ being applied by apply-1f64c5fbf68b4792\n")
	assert.Equal(t, 1, strings.Count(plain, "being applied by"), "the other table's statement is not marked:\n%s", plain)
}

// The summary keeps the counts the PR comment reports (UX-6) and ends in how
// many of the plan's changes are already in flight, naming the apply.
func TestPlanSummaryNamesChangesBeingApplied(t *testing.T) {
	covered := DDLChange{ChangeType: "ALTER", TableName: "nn", DDL: nnIndexDDL, BeingAppliedBy: "apply-1f64c5fbf68b4792"}
	uncovered := DDLChange{ChangeType: "ALTER", TableName: "orders", DDL: "ALTER TABLE `orders` ADD COLUMN `note` text"}

	all := captureStdout(t, func() { WritePlanSummary([]DDLChange{covered}) })
	assert.Equal(t, "📋 Plan: 1 table to alter (1 of 1 table change being applied by apply-1f64c5fbf68b4792)\n\n", all)

	some := captureStdout(t, func() { WritePlanSummary([]DDLChange{covered, uncovered}) })
	assert.Equal(t, "📋 Plan: 2 tables to alter (1 of 2 table changes being applied by apply-1f64c5fbf68b4792)\n\n", some)

	none := captureStdout(t, func() { WritePlanSummary([]DDLChange{uncovered}) })
	assert.Equal(t, "📋 Plan: 1 table to alter\n\n", none)

	withKeyspaces := captureStdout(t, func() {
		WritePlanSummaryWithKeyspaceUpdates([]DDLChange{covered}, []VSchemaChange{{Keyspace: "commerce"}}, 0, 0)
	})
	assert.Equal(t, "📋 Plan: 1 table to alter, 1 VSchema change (1 of 1 table change being applied by apply-1f64c5fbf68b4792)\n\n", withKeyspaces,
		"the clause speaks only about table changes, so it never claims the VSchema change is covered")

	twoCovered := captureStdout(t, func() {
		WritePlanSummaryWithKeyspaceUpdates([]DDLChange{covered, covered}, []VSchemaChange{{Keyspace: "commerce"}}, 1, 0)
	})
	assert.Equal(t, "📋 Plan: 1 table to alter, 1 VSchema change, 1 keyspace to finalize (2 of 2 table changes being applied by apply-1f64c5fbf68b4792)\n\n", twoCovered)
}

// Two namespaces with the same DDL collapse into one section only while their
// marks agree, so a mark never disappears under a collapsed header.
func TestDDLChangesEqualComparesTheApplyBeingMade(t *testing.T) {
	a := []DDLChange{{ChangeType: "ALTER", TableName: "nn", DDL: nnIndexDDL, BeingAppliedBy: "apply-1"}}
	b := []DDLChange{{ChangeType: "ALTER", TableName: "nn", DDL: nnIndexDDL}}
	assert.False(t, ddlChangesEqual(a, b))
	assert.True(t, ddlChangesEqual(a, a))
}

// MySQL ALTERs on one table print combined; the combined statement is marked
// only when every ALTER it combines is being applied by the same apply.
func TestCombinedAlterStatementsKeepTheMarkOnlyWhenEveryClauseHasIt(t *testing.T) {
	marked := func(applyID string) DDLChange {
		return DDLChange{ChangeType: "ALTER", TableName: "orders", DDL: "ALTER TABLE `orders` ADD COLUMN `a` int", BeingAppliedBy: applyID}
	}
	other := DDLChange{ChangeType: "ALTER", TableName: "orders", DDL: "ALTER TABLE `orders` ADD COLUMN `b` int"}

	same := combineAlterStatements([]DDLChange{marked("apply-1"), marked("apply-1")})
	assert.Equal(t, "apply-1", same[0].BeingAppliedBy)

	mixed := combineAlterStatements([]DDLChange{marked("apply-1"), other})
	assert.Empty(t, mixed[0].BeingAppliedBy)

	single := combineAlterStatements([]DDLChange{marked("apply-1")})
	assert.Equal(t, "apply-1", single[0].BeingAppliedBy)
}
