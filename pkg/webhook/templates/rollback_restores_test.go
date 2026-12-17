package templates

import (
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
// of refunds that the command runs first, ahead of the unsafe statement.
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
	})

	restores := "**This rollback plan restores these tables from quarantine with their rows, before it runs anything else:**\n\n" +
		"- `testapp.refunds` (`drop-7d3e9f`)\n"
	assert.Contains(t, rendered, restores)
	assert.Less(t, strings.Index(rendered, restores), strings.Index(rendered, "DROP COLUMN `nickname`"))
	assert.Contains(t, rendered, "post this command to confirm 1 unsafe change on `users`:\n```\nschemabot rollback-confirm -e staging --allow-unsafe\n```")
}
