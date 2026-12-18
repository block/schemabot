package templates

import (
	"fmt"
	"strings"
	"testing"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/stretchr/testify/assert"
)

// A rollback of an apply that dropped refunds and added an index lists the
// restore of refunds, with its rows and how long its copy is kept, ahead of
// the statement that drops the index, since the restore runs first.
func TestRenderRollbackPlanComment_ListsRestoresBeforeStatements(t *testing.T) {
	rendered := PreviewCommentRollbackPlanRestores()

	restores := "**Rolling back `apply-8c2f4e1a` restores these tables from quarantine with their rows, before it runs anything else:**\n\n" +
		"- `testapp.refunds` (`drop-7d3e9f`) · ~48.2k rows · ~9.4 MB · kept until 2026-03-22 09:30 UTC\n"
	assert.Contains(t, rendered, restores)
	assert.Less(t, strings.Index(rendered, restores), strings.Index(rendered, "DROP INDEX `idx_email`"))
	assert.Contains(t, rendered, "📋 **Plan**: **1** table to alter")
	assert.Contains(t, rendered, "```\nschemabot rollback-confirm -e staging\n```")
	assert.NotContains(t, rendered, "No schema changes detected")
}

// A rollback whose only work is restoring refunds still asks for confirmation
// and counts the restore, instead of reporting that nothing changed.
func TestRenderRollbackPlanComment_RestoreOnly(t *testing.T) {
	rendered := RenderRollbackPlanComment(PlanCommentData{
		Database:         "testapp",
		Environment:      "staging",
		IsMySQL:          true,
		ApplyID:          "apply-8c2f4e1a",
		RollbackRestores: []*apitypes.RollbackRestore{{Namespace: "testapp", Table: "refunds", DropID: "drop-7d3e9f"}},
	})

	assert.Contains(t, rendered, "- `testapp.refunds` (`drop-7d3e9f`)\n")
	assert.Contains(t, rendered, "📋 **Plan**: **1** table to restore\n")
	assert.Contains(t, rendered, "```\nschemabot rollback-confirm -e staging\n```")
	assert.NotContains(t, rendered, "No schema changes detected")
	assert.NotContains(t, rendered, "```sql")
}

// A rollback of an apply that dropped refunds and audit_log restores refunds,
// whose copy is still quarantined, and warns that audit_log comes back
// without its rows because its copy was dropped. The warning sits between the
// restores and the CREATE TABLE it explains.
func TestRenderRollbackPlanComment_NamesTablesThatComeBackEmpty(t *testing.T) {
	rendered := PreviewCommentRollbackPlanEmptyTables()

	warning := "⚠️ **These dropped tables come back empty, without their rows:**\n\n" +
		"- `testapp.audit_log`: its copy in quarantine was dropped\n"
	assert.Contains(t, rendered, warning)
	assert.Less(t, strings.Index(rendered, "`testapp.refunds` (`drop-7d3e9f`)"), strings.Index(rendered, warning))
	assert.Less(t, strings.Index(rendered, warning), strings.Index(rendered, "CREATE TABLE `audit_log`"))
	assert.NotContains(t, PreviewCommentRollbackPlanRestores(), "come back empty")
}

// A rollback that creates hundreds of dropped tables again empty names the
// first few, counts the rest with the command that lists the rollback plan in
// full, and stays within GitHub's comment size limit.
func TestRenderRollbackPlanComment_CapsTheTablesThatComeBackEmpty(t *testing.T) {
	data := PlanCommentData{
		Database: "testapp", Environment: "staging", IsMySQL: true, ApplyID: "apply-8c2f4e1a", PlanID: "plan-rollback-1",
	}
	var creates []string
	for i := range 400 {
		table := fmt.Sprintf("audit_log_%03d_%s", i, strings.Repeat("x", 40))
		data.RollbackEmptyTables = append(data.RollbackEmptyTables, &apitypes.RollbackEmptyTable{Namespace: "testapp", Table: table, Reason: apitypes.RollbackEmptyNoCopy})
		creates = append(creates, "CREATE TABLE `"+table+"` (`id` bigint NOT NULL)")
	}
	data.Changes = []KeyspaceChangeData{{Keyspace: "testapp", Statements: creates}}

	rendered := RenderRollbackPlanComment(data)

	assert.LessOrEqual(t, len(rendered), commentBodyLimit)
	assert.Equal(t, maxRollbackListed, strings.Count(rendered, ": no copy of it is recorded for this apply\n"))
	assert.Contains(t, rendered, "- and 390 more, listed in the rollback plan: `schemabot list-plans -e staging plan-rollback-1`\n")
}

// A rollback-confirm that restored refunds and still has statements to run
// says the rest of the rollback starts next, and says nothing about the lock,
// which the rollback apply goes on holding.
func TestRenderRollbackRestored_RestThenRuns(t *testing.T) {
	rendered := PreviewCommentRollbackTablesRestored()

	assert.Contains(t, rendered, "## Tables Restored\n\n**Database**: `testapp` | **Environment**: `staging`")
	assert.Contains(t, rendered, "**Restored from quarantine with their rows:**\n\n- `testapp.refunds` (`drop-7d3e9f`) · ~48.2k rows · ~9.4 MB\n")
	assert.Contains(t, rendered, "The rest of the rollback starts next.")
	assert.NotContains(t, rendered, "Lock")
	assert.NotContains(t, rendered, "Rollback complete")
}

// A rollback-confirm whose only work was restoring refunds ends the rollback
// and says the lock was released.
func TestRenderRollbackRestored_OnlyRestoreReleasesLock(t *testing.T) {
	rendered := PreviewCommentRollbackRestoredOnly()

	assert.Contains(t, rendered, "## Rollback Complete")
	assert.Contains(t, rendered, "Rollback complete: restoring these tables was all it had to do. Lock released.")
	assert.NotContains(t, rendered, "schemabot unlock")
}

// When a rollback that only restored cannot release its lock, the comment
// names the owner and gives the tenant-scoped unlock command.
func TestRenderRollbackRestored_LockNotReleased(t *testing.T) {
	rendered := RenderRollbackRestored(RollbackRestoredData{
		Database:     "testapp",
		Environment:  "staging",
		Restored:     []*apitypes.RollbackRestore{{Namespace: "testapp", Table: "refunds", DropID: "drop-7d3e9f"}},
		RestoredOnly: true,
		LockHeldBy:   "octocat",
		Tenant:       "acme",
	})

	assert.Contains(t, rendered, "SchemaBot failed to release the lock held by `octocat`")
	assert.Contains(t, rendered, "```\nschemabot unlock --tenant acme\n```")
	assert.NotContains(t, rendered, "Lock released.")
}

// A rollback-confirm refused for an unsafe change offers the command, with
// --allow-unsafe, that confirms the same plan, so the refusal lists the restore
// of refunds and the empty creation of payouts that the command runs first,
// ahead of the unsafe statement.
func TestRenderRollbackUnsafeChangesBlocked_ListsRestores(t *testing.T) {
	rendered := RenderRollbackUnsafeChangesBlocked(PlanCommentData{
		Database:     "testapp",
		Environment:  "staging",
		IsMySQL:      true,
		DatabaseType: "mysql",
		Changes: []KeyspaceChangeData{{
			Keyspace:   "testapp",
			Statements: []string{"ALTER TABLE `users` DROP COLUMN `nickname`"},
		}},
		HasUnsafeChanges: true,
		UnsafeChanges:    []UnsafeChangeData{{Table: "users", Reason: "drops column nickname", ChangeType: "alter"}},
		RollbackRestores: []*apitypes.RollbackRestore{{Namespace: "testapp", Table: "refunds", DropID: "drop-7d3e9f"}},
		RollbackEmptyTables: []*apitypes.RollbackEmptyTable{
			{Namespace: "testapp", Table: "payouts", Reason: apitypes.RollbackEmptyNoCopy},
		},
	})

	assert.Contains(t, rendered, "`testapp.payouts`")
	assert.Less(t, strings.Index(rendered, "`testapp.payouts`"), strings.Index(rendered, "DROP COLUMN `nickname`"))
	restores := "**This rollback plan restores these tables from quarantine with their rows, before it runs anything else:**\n\n" +
		"- `testapp.refunds` (`drop-7d3e9f`)\n"
	assert.Contains(t, rendered, restores)
	assert.Less(t, strings.Index(rendered, restores), strings.Index(rendered, "DROP COLUMN `nickname`"))
	assert.Contains(t, rendered, "post this command to confirm 1 unsafe change on `users`:\n```\nschemabot rollback-confirm -e staging --allow-unsafe\n```")
}
