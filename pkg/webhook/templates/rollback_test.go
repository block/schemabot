package templates

import (
	"fmt"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/glyph"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRenderRollbackPlanComment_WithChanges(t *testing.T) {
	data := PlanCommentData{
		Database:    "testapp",
		Environment: "staging",
		RequestedBy: "testuser",
		IsMySQL:     true,
		ApplyID:     "apply_abc123",
		Changes: []KeyspaceChangeData{
			{
				Keyspace: "testapp",
				Statements: []string{
					"ALTER TABLE `users` DROP INDEX `idx_email`",
					"ALTER TABLE `orders` DROP COLUMN `notes`",
				},
			},
		},
	}

	rendered := RenderRollbackPlanComment(data)
	assert.Contains(t, rendered, "## Schema Rollback Plan — Staging")
	assert.Contains(t, rendered, "**Type**: `MySQL`")
	assert.Contains(t, rendered, "@testuser")
	assert.Contains(t, rendered, "`testapp`")
	assert.Contains(t, rendered, "— Staging")
	assert.Contains(t, rendered, "DROP INDEX")
	assert.Contains(t, rendered, "DROP COLUMN")
	assert.Contains(t, rendered, "To confirm this rollback, comment:\n```\nschemabot rollback-confirm -e staging\n```")
	assert.NotContains(t, rendered, "schemabot rollback-confirm -e staging -d")
	assert.NotContains(t, rendered, "--tenant")
	assert.Contains(t, rendered, "```\nschemabot unlock\n```")
	assert.NotContains(t, rendered, "unsafe", "a rollback plan with no unsafe changes carries no unsafe warning")
}

// A rollback plan that drops a table, plus a column drop on only one shard of
// a sharded keyspace, names both unsafe changes — the shard-only one with the
// shard that carries it — and tells the operator that confirming takes
// --allow-unsafe, while keeping the flag out of the pasteable command.
func TestRenderRollbackPlanComment_ListsUnsafeChanges(t *testing.T) {
	data := PlanCommentData{
		Database:     "shop",
		Environment:  "staging",
		RequestedBy:  "testuser",
		DatabaseType: "mysql",
		IsMySQL:      true,
		ApplyID:      "apply_abc123",
		Changes: []KeyspaceChangeData{{
			Keyspace:   "shop",
			Statements: []string{"DROP TABLE `audit_log`"},
		}},
		HasUnsafeChanges: true,
		UnsafeChanges: []UnsafeChangeData{
			{Table: "audit_log", Reason: "DROP TABLE removes all data", DDL: "DROP TABLE `audit_log`", ChangeType: "drop"},
			{Table: "orders", Reason: `Column "legacy" is dropped`, DDL: "ALTER TABLE `orders` DROP COLUMN `legacy`", ChangeType: "alter", Shards: []string{"80-"}, TotalShards: 2},
		},
	}

	rendered := RenderRollbackPlanComment(data)
	assert.Contains(t, rendered, "**Issues**: 2 unsafe changes detected")
	assert.Contains(t, rendered, "1. `audit_log`: DROP TABLE removes all data")
	assert.Contains(t, rendered, "2. `orders` (shard `80-`)")
	assert.Contains(t, rendered, "`legacy`")
	assert.Contains(t, rendered, "To confirm this rollback:\n1. Deploy application code that no longer reads from or writes to the dropped table and column.\n2. Add `--allow-unsafe` to confirm 2 unsafe changes")
	assert.Contains(t, fencedCommands(t, rendered), "schemabot rollback-confirm -e staging")
	assert.NotContains(t, rendered, glyph.Tip+" Before allowing", "the confirm footer carries the drop steps")
}

// rollback-confirm without --allow-unsafe on a rollback plan with unsafe
// changes is refused with the plan, each unsafe change, the rollback-confirm
// command to re-issue with --allow-unsafe, and the unlock that cancels the
// still-pinned rollback.
func TestRenderRollbackUnsafeChangesBlocked(t *testing.T) {
	data := PlanCommentData{
		Database:     "shop",
		Environment:  "staging",
		RequestedBy:  "testuser",
		DatabaseType: "mysql",
		IsMySQL:      true,
		Changes: []KeyspaceChangeData{{
			Keyspace:   "shop",
			Statements: []string{"DROP TABLE `audit_log`"},
		}},
		HasUnsafeChanges: true,
		UnsafeChanges: []UnsafeChangeData{
			{Table: "audit_log", Reason: "DROP TABLE removes all data", DDL: "DROP TABLE `audit_log`", ChangeType: "drop"},
		},
	}

	t.Run("names the change and the re-issue command", func(t *testing.T) {
		rendered := RenderRollbackUnsafeChangesBlocked(data)
		assert.Contains(t, rendered, "## Schema Rollback Plan — Staging")
		assert.Contains(t, rendered, "DROP TABLE `audit_log`")
		assert.Contains(t, rendered, "**⛔ Rollback rejected**: 1 unsafe change detected")
		assert.Contains(t, rendered, "1. `audit_log`: DROP TABLE removes all data")
		assert.Contains(t, rendered, "Post this command to confirm 1 unsafe change on `audit_log`:\n   ```\n   schemabot rollback-confirm -e staging --allow-unsafe\n   ```")
		assert.Contains(t, rendered, "The lock still pins this rollback plan, so the command above confirms the plan shown here.")
		assert.Contains(t, rendered, "```\nschemabot unlock\n```")
		assert.NotContains(t, rendered, "schemabot apply")
	})

	t.Run("tenant deployment carries the tenant on both commands", func(t *testing.T) {
		tenantData := data
		tenantData.Tenant = "acme"
		rendered := RenderRollbackUnsafeChangesBlocked(tenantData)
		assert.Contains(t, fencedCommands(t, rendered), "schemabot rollback-confirm -e staging --tenant acme --allow-unsafe")
		assert.Contains(t, rendered, "```\nschemabot unlock --tenant acme\n```")
	})

	t.Run("a deferred cutover stays deferred in the re-issue command", func(t *testing.T) {
		deferredData := data
		deferredData.DeferCutover = true
		rendered := RenderRollbackUnsafeChangesBlocked(deferredData)
		assert.Contains(t, fencedCommands(t, rendered), "schemabot rollback-confirm -e staging --defer-cutover --allow-unsafe")
	})

	t.Run("discloses direct execution before the re-issue command", func(t *testing.T) {
		directData := data
		directData.DirectChanges = []DirectChangeData{{Table: "users", Reason: "the table has ~1,240 rows"}}
		rendered := RenderRollbackUnsafeChangesBlocked(directData)
		disclosure := strings.Index(rendered, "⚙️ **[Direct execution](https://github.com/block/schemabot/blob/main/docs/direct-execution.md)**: 1 change will run as native MySQL DDL, not through Spirit")
		require.GreaterOrEqual(t, disclosure, 0, "the refusal discloses the direct execution the re-issued command confirms")
		assert.Contains(t, rendered, "`users`: the table has \\~1,240 rows")
		assert.Less(t, disclosure, strings.Index(rendered, "schemabot rollback-confirm -e staging"), "the disclosure comes before the command that confirms it")
		assert.NotContains(t, RenderRollbackUnsafeChangesBlocked(data), "Direct execution", "a refusal with no direct change shows no disclosure")
	})
}

// A rollback plan posted by a tenant deployment must render confirm/cancel
// hints that carry the deployment's tenant — in tenant mode, a pasted command
// without an explicit tenant target is ignored.
func TestRenderRollbackPlanComment_TenantCarriesFlagInHints(t *testing.T) {
	data := PlanCommentData{
		Database:    "testapp",
		Environment: "production",
		RequestedBy: "testuser",
		IsMySQL:     true,
		ApplyID:     "apply_abc123",
		Tenant:      "acme",
		Changes: []KeyspaceChangeData{
			{
				Keyspace:   "testapp",
				Statements: []string{"ALTER TABLE `users` DROP INDEX `idx_email`"},
			},
		},
	}

	rendered := RenderRollbackPlanComment(data)
	assert.Contains(t, rendered, "```\nschemabot rollback-confirm -e production --tenant acme\n```")
	assert.Contains(t, rendered, "```\nschemabot unlock --tenant acme\n```")
	assert.Contains(t, rendered, "**Tenant**: `acme`")
	assert.NotContains(t, rendered, "```\nschemabot rollback-confirm -e production\n```",
		"tenant deployments must not hint the unscoped confirm command")
	assert.NotContains(t, rendered, "```\nschemabot unlock\n```",
		"tenant deployments must not hint the unscoped unlock command")
}

func TestRenderRollbackPlanComment_NoChanges(t *testing.T) {
	data := PlanCommentData{
		Database:    "testapp",
		Environment: "production",
		RequestedBy: "testuser",
		IsMySQL:     true,
		Changes:     nil,
	}

	rendered := RenderRollbackPlanComment(data)
	assert.Contains(t, rendered, "## Schema Rollback Plan")
	assert.Contains(t, rendered, "already matches the original schema")
	assert.NotContains(t, rendered, "schemabot rollback-confirm")
}

func TestRenderRollbackPlanComment_Vitess(t *testing.T) {
	data := PlanCommentData{
		Database:    "myks",
		Environment: "staging",
		RequestedBy: "admin",
		IsMySQL:     false,
		ApplyID:     "apply_abc123",
		Changes: []KeyspaceChangeData{
			{
				Keyspace:   "myks",
				Statements: []string{"ALTER TABLE `t1` DROP INDEX `idx_foo`"},
			},
		},
	}

	rendered := RenderRollbackPlanComment(data)
	assert.Contains(t, rendered, "## Schema Rollback Plan")
	assert.Contains(t, rendered, "**Type**: `Vitess`")
	assert.Contains(t, rendered, "schemabot rollback-confirm -e staging")
	assert.NotContains(t, rendered, "schemabot rollback-confirm -e staging -d")
}

func TestRenderRollbackPlanComment_CustomDatabaseTypeHeader(t *testing.T) {
	data := PlanCommentData{
		Database:     "myks",
		Environment:  "staging",
		RequestedBy:  "admin",
		DatabaseType: "custom-engine",
		ApplyID:      "apply_abc123",
		Changes: []KeyspaceChangeData{
			{
				Keyspace:   "myks",
				Statements: []string{"ALTER TABLE `t1` DROP INDEX `idx_foo`"},
			},
		},
	}

	rendered := RenderRollbackPlanComment(data)
	assert.Contains(t, rendered, "## Schema Rollback Plan")
	assert.Contains(t, rendered, "**Type**: `Custom Engine`")
	assert.Contains(t, rendered, "schemabot rollback-confirm -e staging")
}

func TestRenderRollbackPlanComment_WithLintViolations(t *testing.T) {
	data := PlanCommentData{
		Database:    "testapp",
		Environment: "staging",
		RequestedBy: "testuser",
		IsMySQL:     true,
		ApplyID:     "apply_abc123",
		Changes: []KeyspaceChangeData{
			{
				Keyspace:   "testapp",
				Statements: []string{"ALTER TABLE `users` DROP INDEX `idx_email`"},
			},
		},
		LintViolations: []LintViolationData{
			{Message: "Dropping index may impact queries", Table: "users"},
		},
	}

	rendered := RenderRollbackPlanComment(data)
	assert.Contains(t, rendered, "Lint Warnings")
	assert.Contains(t, rendered, "1. `users`: Dropping index may impact queries")
}

func TestRenderRollbackConfirmNoLock(t *testing.T) {
	rendered := RenderRollbackConfirmNoLock("testapp", "staging", "")
	assert.Contains(t, rendered, "## 🔒 No Lock Found")
	assert.Contains(t, rendered, "`testapp`")
	assert.Contains(t, rendered, "`staging`")
	assert.Contains(t, rendered, "`schemabot rollback <apply-id> -e staging`")
}

func TestRenderRollbackConfirmNoLockWithoutDatabase(t *testing.T) {
	rendered := RenderRollbackConfirmNoLock("", "staging", "")
	assert.Contains(t, rendered, "## 🔒 No Lock Found")
	assert.Contains(t, rendered, "`staging`")
	assert.Contains(t, rendered, "No rollback plan is pending for this PR")
	assert.Contains(t, rendered, "`schemabot unlock`")
	assert.Contains(t, rendered, "`schemabot rollback <apply-id> -e staging`")
	assert.NotContains(t, rendered, "**Database**")
}

// On a tenant deployment, the no-lock hint must suggest a rollback command
// that carries the deployment's tenant so pasting it addresses this deployment.
func TestRenderRollbackConfirmNoLockTenant(t *testing.T) {
	rendered := RenderRollbackConfirmNoLock("testapp", "production", "acme")
	assert.Contains(t, rendered, "`schemabot rollback <apply-id> -e production --tenant acme`")

	withoutDatabase := RenderRollbackConfirmNoLock("", "production", "acme")
	assert.Contains(t, withoutDatabase, "`schemabot rollback <apply-id> -e production --tenant acme`")
	assert.Contains(t, withoutDatabase, "`schemabot unlock --tenant acme`")
}

func TestRenderRollbackMissingApplyID(t *testing.T) {
	rendered := RenderRollbackMissingApplyID("", "", "")
	assert.Contains(t, rendered, "## Missing Apply ID")
	assert.Contains(t, rendered, "`schemabot rollback <apply-id> -e <environment>`")
	assert.Contains(t, rendered, "`schemabot rollback-confirm -e <environment>`")
	assert.Contains(t, rendered, "`schemabot status -e ENVIRONMENT`")
	assert.NotContains(t, rendered, "--tenant")
}

// The status lookup is a CLI command, so it starts with the cli name and
// names the environment the rollback did; the rollback usage lines are
// PR-comment commands and keep the bot's trigger word.
func TestRenderRollbackMissingApplyIDCLIName(t *testing.T) {
	rendered := RenderRollbackMissingApplyID("acme schemabot", "staging", "")
	assert.Contains(t, rendered, "`schemabot rollback <apply-id> -e <environment>`")
	assert.Contains(t, rendered, "`schemabot rollback-confirm -e <environment>`")
	assert.Contains(t, rendered, "`acme schemabot status -e staging`")
	assert.NotContains(t, rendered, "acme schemabot rollback")
}

// On a tenant deployment, the missing-apply-ID rollback usage hints must carry
// the deployment's tenant so pasting them addresses this deployment. The status
// lookup is a CLI command, and the CLI has no --tenant flag, so it must not
// carry one or the pasted command is rejected.
func TestRenderRollbackMissingApplyIDTenant(t *testing.T) {
	rendered := RenderRollbackMissingApplyID("", "", "acme")
	assert.Contains(t, rendered, "`schemabot rollback <apply-id> -e <environment> --tenant acme`")
	assert.Contains(t, rendered, "`schemabot rollback-confirm -e <environment> --tenant acme`")
	assert.Contains(t, rendered, "or by running `schemabot status -e ENVIRONMENT`.")
	assert.NotContains(t, rendered, "status -e ENVIRONMENT --tenant")
}

func TestRenderRollbackApplyNotFound(t *testing.T) {
	rendered := RenderRollbackApplyNotFound("apply-abc123")
	assert.Contains(t, rendered, "## Apply Not Found")
	assert.Contains(t, rendered, "`apply-abc123`")
	assert.Contains(t, rendered, "Check the ID and try again")
}

func TestRenderRollbackRejected(t *testing.T) {
	rendered := RenderRollbackRejected(RollbackRejectedData{
		ApplyID:     "apply-abc123",
		Database:    "testapp",
		Environment: "staging",
		Reason:      "apply apply-abc123 is not the latest completed schema change",
	})
	assert.Contains(t, rendered, "## Rollback Not Allowed")
	assert.Contains(t, rendered, "`apply-abc123`")
	assert.Contains(t, rendered, "`testapp`")
	assert.Contains(t, rendered, "`staging`")
	assert.True(t, strings.HasSuffix(rendered, "\n\nApply apply-abc123 is not the latest completed schema change"),
		"the reason stands alone as the comment's last paragraph:\n%s", rendered)
	assert.NotContains(t, rendered, "Rollback is allowed only", "a refusal with a reason does not add the general rule")
}

// A refusal that carries no reason states the general rule and its remedy.
func TestRenderRollbackRejectedWithoutReason(t *testing.T) {
	rendered := RenderRollbackRejected(RollbackRejectedData{ApplyID: "apply-abc123", Database: "testapp", Environment: "staging"})
	assert.True(t, strings.HasSuffix(rendered, "\n\nRollback is allowed only for the latest completed apply for this database and environment, and only when that apply stored the schema it started from. To undo this change, revert its schema files in a new pull request."),
		"rendered:\n%s", rendered)
}

// The reason renders as prose on one line, keeping the code spans SchemaBot
// wrote into it, and HTML in it is escaped.
func TestRenderRollbackRejectedSanitizesReason(t *testing.T) {
	rendered := RenderRollbackRejected(RollbackRejectedData{
		ApplyID: "apply-abc123",
		Reason:  "first line\nsecond `line` <details>",
	})
	assert.Contains(t, rendered, "First line second `line` &lt;details&gt;")
	assert.NotContains(t, rendered, "first line\nsecond")
}

func TestRenderRollbackBlockedByLock(t *testing.T) {
	t.Run("PR-owned lock renders as link", func(t *testing.T) {
		rendered := RenderRollbackBlockedByLock("testapp", "staging", "block/myapp#42", "block/myapp", 42, "", LockedDatabaseApply{Checked: true})

		assert.Contains(t, rendered, "## Rollback Blocked")
		assert.Contains(t, rendered, "`testapp`")
		assert.Contains(t, rendered, "`staging`")
		assert.Contains(t, rendered, "[block/myapp#42](https://github.com/block/myapp/pull/42)")
		assert.Contains(t, rendered, "The lock is released when that PR is merged or closed, or when `schemabot unlock` is commented on it.")
		assert.NotContains(t, rendered, "to complete")
		assert.NotContains(t, rendered, "--tenant")
		assert.NotContains(t, rendered, "`block/myapp#42`",
			"PR-link variant should not render the owner as a bare backticked string")
	})

	t.Run("PR-owned lock on tenant deployment hints tenant-scoped unlock", func(t *testing.T) {
		rendered := RenderRollbackBlockedByLock("testapp", "production", "block/myapp#42", "block/myapp", 42, "acme", LockedDatabaseApply{Checked: true})
		assert.Contains(t, rendered, "or when `schemabot unlock --tenant acme` is commented on it.")
	})

	t.Run("PR-owned lock with a running apply says to wait for it", func(t *testing.T) {
		rendered := RenderRollbackBlockedByLock("testapp", "staging", "block/myapp#42", "block/myapp", 42, "", LockedDatabaseApply{Checked: true, RunningApplyID: "apply-a1b2", RunningIsLockHolders: true})
		assert.Contains(t, rendered, "That PR's apply `apply-a1b2` is still running. Once it finishes, the lock is released "+
			"when that PR is merged or closed, or when `schemabot unlock` is commented on it.")
	})

	t.Run("non-PR lock renders the owner without its hostname", func(t *testing.T) {
		rendered := RenderRollbackBlockedByLock("testapp", "staging", "cli:alice@laptop", "", 0, "", LockedDatabaseApply{})

		assert.Contains(t, rendered, "## Rollback Blocked")
		assert.Contains(t, rendered, "held by `alice` from the CLI")
		assert.NotContains(t, rendered, "laptop",
			"the lock owner's machine is internal detail and stays out of PR markdown")
		assert.Contains(t, rendered, "ask the lock owner to release it")
		assert.NotContains(t, rendered, "github.com",
			"bare-owner variant should not include any github.com link")
		assert.NotContains(t, rendered, "schemabot unlock",
			"bare-owner variant should not suggest schemabot unlock")
	})

	t.Run("missing repo falls back to bare owner even with PR > 0", func(t *testing.T) {
		rendered := RenderRollbackBlockedByLock("testapp", "staging", "stale-owner", "", 99, "", LockedDatabaseApply{})
		assert.Contains(t, rendered, "`stale-owner`")
		assert.NotContains(t, rendered, "github.com")
	})
}

func TestRenderRollbackNothingToDo(t *testing.T) {
	rendered := RenderRollbackNothingToDo("testapp", "staging", "apply-xyz", "schemabot", RollbackKeptData{})
	assert.Contains(t, rendered, "## Nothing to Rollback")
	assert.Contains(t, rendered, "`testapp`")
	assert.Contains(t, rendered, "`staging`")
	assert.Contains(t, rendered, "before apply `apply-xyz`")
}

func TestRenderRollbackLockNotOwned(t *testing.T) {
	rendered := RenderRollbackLockNotOwned("testapp", "production", "block/other#7")
	assert.Contains(t, rendered, "## Lock Not Owned")
	assert.Contains(t, rendered, "`testapp`")
	assert.Contains(t, rendered, "`production`")
	assert.Contains(t, rendered, "held by `block/other#7`, not this PR")
}

func TestRenderRollbackAlreadyRolledBack(t *testing.T) {
	rendered := RenderRollbackAlreadyRolledBack("testapp", "staging")
	assert.Contains(t, rendered, "## Already Rolled Back")
	assert.Contains(t, rendered, "`testapp`")
	assert.Contains(t, rendered, "`staging`")
	assert.Contains(t, rendered, "Lock released")
}

func TestRenderRollbackAlreadyRolledBackLockHeld(t *testing.T) {
	rendered := RenderRollbackAlreadyRolledBackLockHeld("testapp", "staging", "block/myapp#42", "")
	assert.Contains(t, rendered, "## Already Rolled Back")
	assert.Contains(t, rendered, "`testapp`")
	assert.Contains(t, rendered, "`staging`")
	assert.Contains(t, rendered, "failed to release the lock held by `block/myapp#42`")
	assert.Contains(t, rendered, "Applies on this database will be blocked until the lock is released")
	assert.Contains(t, rendered, "```\nschemabot unlock\n```")
	assert.Contains(t, rendered, "```\nschemabot unlock -d testapp --force\n```")
	assert.NotContains(t, rendered, "--tenant")
	assert.NotContains(t, rendered, "Lock released",
		"a failed release must not claim the lock was released")
}

// On a tenant deployment, the stuck-lock release hints must carry the
// deployment's tenant so pasting them addresses this deployment.
func TestRenderRollbackAlreadyRolledBackLockHeldTenant(t *testing.T) {
	rendered := RenderRollbackAlreadyRolledBackLockHeld("testapp", "production", "block/myapp#42", "acme")
	assert.Contains(t, rendered, "```\nschemabot unlock --tenant acme\n```")
	assert.Contains(t, rendered, "```\nschemabot unlock -d testapp --force --tenant acme\n```")
}

// A rollback plan whose apply is still running is answered with that apply,
// and nothing about starting another rollback.
func TestRenderRollbackAlreadyConfirmedRunning(t *testing.T) {
	rendered := RenderRollbackAlreadyConfirmed(RollbackAlreadyConfirmedData{
		Database: "testapp", Environment: "staging", ApplyID: "apply_rb1", State: "running",
	})
	assert.Contains(t, rendered, "## Rollback Already Running")
	assert.Contains(t, rendered, "**Database**: `testapp` | **Environment**: `staging`")
	assert.Contains(t, rendered, "This rollback plan is already running as apply `apply_rb1`, so nothing new was started. "+
		"Wait for it to finish, or stop it with `schemabot cancel apply_rb1 -e staging`.")
	assert.NotContains(t, rendered, "schemabot rollback")
}

// A stopped rollback can still be resumed, so the answer names start and
// cancel for it rather than a new rollback plan.
func TestRenderRollbackAlreadyConfirmedStopped(t *testing.T) {
	rendered := RenderRollbackAlreadyConfirmed(RollbackAlreadyConfirmedData{
		Database: "testapp", Environment: "staging", ApplyID: "apply_rb1", State: "stopped", Finished: true, Stopped: true, Tenant: "acme",
	})
	assert.Contains(t, rendered, "## Rollback Already Started")
	assert.Contains(t, rendered, "Resume it with `schemabot start apply_rb1 -e staging --tenant acme`, "+
		"or end it with `schemabot cancel apply_rb1 -e staging --tenant acme`.")
	assert.NotContains(t, rendered, "schemabot rollback")
}

// A rollback plan whose apply completed is answered with that apply and no
// next step: the rollback is done.
func TestRenderRollbackAlreadyConfirmedCompleted(t *testing.T) {
	rendered := RenderRollbackAlreadyConfirmed(RollbackAlreadyConfirmedData{
		Database: "testapp", Environment: "staging", ApplyID: "apply_rb1", State: "completed", Finished: true, Completed: true,
	})
	assert.Contains(t, rendered, "## Rollback Already Ran")
	assert.Contains(t, rendered, "**Database**: `testapp` | **Environment**: `staging`")
	assert.Contains(t, rendered, "This rollback plan already ran as apply `apply_rb1` and completed, so nothing new was started.")
	assert.NotContains(t, rendered, "schemabot rollback")
}

// A rollback plan whose apply ended without completing is answered with that
// apply's outcome and the two commands that make and confirm a new rollback
// plan.
func TestRenderRollbackAlreadyConfirmedFinished(t *testing.T) {
	rendered := RenderRollbackAlreadyConfirmed(RollbackAlreadyConfirmedData{
		Database: "testapp", Environment: "staging", ApplyID: "apply_rb1", State: "failed", Finished: true, PartlyRanKnown: true,
	})
	assert.Contains(t, rendered, "## Rollback Already Ran")
	assert.Contains(t, rendered, "**Database**: `testapp` | **Environment**: `staging`")
	assert.Contains(t, rendered, "This rollback plan already ran as apply `apply_rb1`, which ended `failed`, so nothing new was started. "+
		"It changed nothing, so to roll back again, run `schemabot rollback -e staging` followed by the apply ID from the rollback plan comment "+
		"to make a new rollback plan, then confirm it with `schemabot rollback-confirm -e staging`.")
	assert.NotContains(t, rendered, "<apply-id>")
	assert.NotContains(t, rendered, "--tenant")
}

// On a tenant deployment, the new-rollback commands carry the tenant so
// pasting them addresses this deployment.
func TestRenderRollbackAlreadyConfirmedFinishedTenant(t *testing.T) {
	rendered := RenderRollbackAlreadyConfirmed(RollbackAlreadyConfirmedData{
		Database: "testapp", Environment: "production", ApplyID: "apply_rb1", State: "failed", Finished: true, PartlyRanKnown: true, Tenant: "acme",
	})
	assert.Contains(t, rendered, "`schemabot rollback -e production --tenant acme`")
	assert.Contains(t, rendered, "`schemabot rollback-confirm -e production --tenant acme`")
}

func TestRenderRollbackNotAccepted(t *testing.T) {
	rendered := RenderRollbackNotAccepted("testapp", "staging", "plan not found")
	assert.Contains(t, rendered, "## Rollback Not Accepted")
	assert.Contains(t, rendered, "`testapp`")
	assert.Contains(t, rendered, "`staging`")
	assert.Contains(t, rendered, "plan not found")
}

func TestRollbackTemplates_NoStrayWhitespace(t *testing.T) {
	for name, body := range map[string]string{
		"MissingApplyID":            RenderRollbackMissingApplyID("", "", ""),
		"ApplyNotFound":             RenderRollbackApplyNotFound("a"),
		"Rejected":                  RenderRollbackRejected(RollbackRejectedData{ApplyID: "a", Database: "d", Environment: "e", Reason: "r"}),
		"BlockedByLockPR":           RenderRollbackBlockedByLock("d", "e", "o", "r", 1, "", LockedDatabaseApply{}),
		"BlockedByLockOwner":        RenderRollbackBlockedByLock("d", "e", "o", "", 0, "", LockedDatabaseApply{}),
		"NothingToDo":               RenderRollbackNothingToDo("d", "e", "a", "schemabot", RollbackKeptData{}),
		"LockNotOwned":              RenderRollbackLockNotOwned("d", "e", "o"),
		"AlreadyRolledBack":         RenderRollbackAlreadyRolledBack("d", "e"),
		"AlreadyRolledBackLockHeld": RenderRollbackAlreadyRolledBackLockHeld("d", "e", "o", ""),
		"NotAccepted":               RenderRollbackNotAccepted("d", "e", "x"),
		"AlreadyConfirmedRunning":   RenderRollbackAlreadyConfirmed(RollbackAlreadyConfirmedData{Database: "d", Environment: "e", ApplyID: "a", State: "running"}),
		"AlreadyConfirmedCompleted": RenderRollbackAlreadyConfirmed(RollbackAlreadyConfirmedData{Database: "d", Environment: "e", ApplyID: "a", State: "completed", Finished: true, Completed: true}),
		"AlreadyConfirmedFinished":  RenderRollbackAlreadyConfirmed(RollbackAlreadyConfirmedData{Database: "d", Environment: "e", ApplyID: "a", State: "failed", Finished: true}),
		"AlreadyConfirmedStopped":   RenderRollbackAlreadyConfirmed(RollbackAlreadyConfirmedData{Database: "d", Environment: "e", ApplyID: "a", State: "stopped", Finished: true, Stopped: true}),
	} {
		assert.False(t, strings.HasPrefix(body, " ") || strings.HasPrefix(body, "\n"),
			"%s body should not start with whitespace", name)
	}
}

// The rollback-rejection reason can carry raw engine error text with internal
// endpoints and newlines; the rendered comment must redact endpoints and keep
// the reason on one line.
func TestRenderRollbackNotAcceptedSanitizesError(t *testing.T) {
	rendered := RenderRollbackNotAccepted("testapp", "staging",
		"dial tcp db-primary.internal:3306: refused\nsecond line")
	assert.NotContains(t, rendered, "db-primary.internal", "internal endpoints are redacted")
	assert.Contains(t, rendered, "The rollback was not accepted: dial tcp [endpoint redacted]: refused second line")
}

// A rejection reason that sanitizes to nothing renders the short form instead
// of a dangling "not accepted: " suffix, and HTML in the reason is escaped so
// it cannot inject markup into the comment.
func TestRenderRollbackNotAcceptedEmptyAndHTMLError(t *testing.T) {
	rendered := RenderRollbackNotAccepted("testapp", "staging", " \n\t ")
	assert.Contains(t, rendered, "The rollback was not accepted.")
	assert.NotContains(t, rendered, "not accepted: ")

	rendered = RenderRollbackNotAccepted("testapp", "staging", "boom <details> & more")
	assert.Contains(t, rendered, "The rollback was not accepted: boom &lt;details&gt; &amp; more")
}

// Endpoints in the rollback-not-allowed reason are redacted like every other
// rendered error.
func TestRenderRollbackRejectedRedactsEndpoints(t *testing.T) {
	rendered := RenderRollbackRejected(RollbackRejectedData{
		ApplyID: "apply-abc123",
		Reason:  "dial tcp db-primary.internal:3306: connection refused",
	})
	assert.NotContains(t, rendered, "db-primary.internal", "internal endpoints are redacted")
	assert.Contains(t, rendered, "Dial tcp [endpoint redacted]: connection refused")
}

// A rollback of a schema change across multiple targets is refused, and the
// comment says so in one sentence. It then names where schema files
// without the change can be applied from, which depends on the PR: an open PR
// reverts the change and toggles a nonce so its directory is still planned, a
// merged one needs a reverting PR, and a closed one needs a PR that plans the
// default branch's schema files. A PR whose state could not be read gets each
// state's step. The command names the apply's database, so it runs in a PR
// that changes several databases. Targets the environment no longer
// routes to are named, since the apply that undoes the change would not reach
// them.
func TestRenderRollbackOfRolloutUnsupported(t *testing.T) {
	data := RollbackOfRolloutUnsupportedData{
		Environment:    "staging",
		Database:       "payments",
		ApplyID:        "apply-a1b2c3d4e5f6",
		RoutingChecked: true,
		PR:             PRStateOpen,
	}
	assert.Equal(t, "## Rollback Not Supported — Staging\n\n"+
		"Rollback isn't currently supported for schema changes across multiple targets.\n\n"+
		"To undo `apply-a1b2c3d4e5f6`, revert the change in this PR's schema files and add or toggle a `# nonce` comment line in the database's `schemabot.yaml` so the directory is still planned. Push, then run:\n"+
		"```\nschemabot apply -e staging -d payments\n```\n", RenderRollbackOfRolloutUnsupported(data))

	t.Run("merged PR", func(t *testing.T) {
		merged := data
		merged.PR = PRStateMerged
		out := RenderRollbackOfRolloutUnsupported(merged)
		assert.Contains(t, out, "To undo `apply-a1b2c3d4e5f6`, open a PR that reverts the change in the schema files, then run there:\n```\nschemabot apply -e staging -d payments\n```\n")
		assert.NotContains(t, out, "this PR's schema files")
		assert.NotContains(t, out, "nonce")
	})

	t.Run("closed PR", func(t *testing.T) {
		closed := data
		closed.PR = PRStateClosed
		out := RenderRollbackOfRolloutUnsupported(closed)
		assert.Contains(t, out, "To undo `apply-a1b2c3d4e5f6`, open a PR that only adds or toggles a `# nonce` comment line in the database's `schemabot.yaml`. Its plan brings the database back to the default branch's schema files. Then run there:\n")
		assert.NotContains(t, out, "this PR's schema files")
	})

	t.Run("PR state unknown", func(t *testing.T) {
		unknown := data
		unknown.PR = PRStateUnknown
		out := RenderRollbackOfRolloutUnsupported(unknown)
		assert.Contains(t, out, "To undo `apply-a1b2c3d4e5f6`, apply schema files without the change:\n"+
			"- If this PR is open, revert the change here and add or toggle a `# nonce` comment line in the database's `schemabot.yaml` so the directory is still planned.\n"+
			"- If it merged, revert the change in a new PR.\n"+
			"- If it closed without merging, open a PR that only adds or toggles a `# nonce` comment line in the database's `schemabot.yaml`.\n\n"+
			"Then run:\n```\nschemabot apply -e staging -d payments\n```\n")
	})

	t.Run("targets no longer routed", func(t *testing.T) {
		unrouted := data
		unrouted.Unrouted = []string{"default/payments-002", "default/payments-003"}
		out := RenderRollbackOfRolloutUnsupported(unrouted)
		assert.Contains(t, out, "`default/payments-002` and `default/payments-003` are no longer routed in this environment, so an apply would not reach them. Add them back to the server config first.\n\n")

		unrouted.Unrouted = []string{"default/payments-002"}
		assert.Contains(t, RenderRollbackOfRolloutUnsupported(unrouted), "`default/payments-002` is no longer routed in this environment, so an apply would not reach it. Add it back to the server config first.\n\n")
	})

	t.Run("routing not compared", func(t *testing.T) {
		unchecked := data
		unchecked.RoutingChecked = false
		assert.Contains(t, RenderRollbackOfRolloutUnsupported(unchecked), "An apply reaches only the targets this environment routes to now, so add back any target it ran on that is no longer routed.\n\n")
	})

	t.Run("tenant", func(t *testing.T) {
		withTenant := data
		withTenant.Environment = "production"
		withTenant.Tenant = "payments"
		assert.Contains(t, RenderRollbackOfRolloutUnsupported(withTenant), "```\nschemabot apply -e production -d payments --tenant payments\n```\n")
	})
}

// A rollback of an apply that only added enum labels has nothing to undo, but
// the labels stay. The reply names them instead of saying the schema matches
// its state before the apply.
func TestRenderRollbackNothingToDoNamesWhatTheRollbackKeeps(t *testing.T) {
	rendered := RenderRollbackNothingToDo("testapp", "staging", "apply-xyz", "schemabot", RollbackKeptData{
		Changes: []*apitypes.RollbackKeptChange{
			{Namespace: "app", Name: "mood", DDL: "ALTER TYPE app.mood ADD VALUE 'meh' BEFORE 'ok'", Label: "'meh'"},
			{Namespace: "app", Name: "status", DDL: "CREATE TYPE app.status AS ENUM ('new')"},
		},
		PlanID: "plan_source",
	})
	assert.Equal(t, "## Nothing Else to Roll Back\n\n"+
		"**Database**: `testapp` | **Environment**: `staging`\n\n"+
		"⚠️ **Rolling back `apply-xyz` does not undo:**\n\n"+
		"- the label `'meh'` on `app.mood`: PostgreSQL can't remove an enum label\n"+
		"- the type `app.status`: rollback reverses only table changes\n\n"+
		"Nothing else to roll back: every table the apply changed already matches its state before the apply.", rendered)
	assert.NotContains(t, rendered, "already matches the state before apply")
}

// A rollback plan that reverses a table change also names the type changes
// of the same apply that it leaves in place, beneath the statements it runs,
// as text rather than SQL, so the only SQL the comment shows is what the
// rollback runs.
func TestRenderRollbackPlanCommentNamesWhatTheRollbackKeeps(t *testing.T) {
	data := sampleRollbackPlanUnsafeData()
	data.RollbackKeeps = RollbackKeptData{
		Changes: []*apitypes.RollbackKeptChange{{Namespace: "app", Name: "mood", DDL: "CREATE TYPE app.mood AS ENUM ('sad', 'ok')"}},
		PlanID:  "plan_source",
	}
	rendered := RenderRollbackPlanComment(data)
	keeps := "⚠️ **Rolling back `apply-8c2f4e1a` does not undo:**\n\n" +
		"- the type `app.mood`: rollback reverses only table changes\n"
	require.Contains(t, rendered, keeps)
	assert.NotContains(t, rendered, "CREATE TYPE", "a kept change is named, not shown as SQL")
	assert.Less(t, strings.Index(rendered, "DROP TABLE `audit_log`"), strings.Index(rendered, keeps),
		"the kept changes follow the statements the rollback runs")
	assert.NotContains(t, RenderRollbackPlanComment(sampleRollbackPlanUnsafeData()), "does not undo",
		"a rollback that keeps nothing says nothing about it")
}

// A rollback rejected for a statement the engine refuses does not run, so it
// does not list what it would leave in place. Its fix is a PR that undoes the
// apply, and no PR can remove an enum label, so it names the label the apply
// added, after the fix. A type the apply created is not named: whether that
// PR removes it depends on what it changes.
func TestRenderBlockedChangesRollbackRejectedNamesTheLabelNoPRRemoves(t *testing.T) {
	rendered := PreviewCommentRollbackBlockedRejectedKeptLabel()
	label := "\n⚠️ A PR that undoes this apply can't drop the label `'on_hold'` from the existing type `app.order_status`, since PostgreSQL can't remove an enum label.\n"
	require.Contains(t, rendered, label)
	assert.True(t, strings.HasSuffix(rendered, label), "the label follows the fix")
	assert.NotContains(t, rendered, "does not undo", "a rollback that does not run lists nothing it leaves in place")
	assert.NotContains(t, rendered, "ticket_state")

	data := sampleRollbackPlanUnsafeData()
	data.BlockedChanges = previewBlockedChanges(previewBlockedChange("audit_log", "refused"))
	data.RollbackKeeps = RollbackKeptData{
		Changes: []*apitypes.RollbackKeptChange{
			{Namespace: "app", Name: "mood", Label: "'meh'"},
			{Namespace: "app", Name: "mood", Label: "'happy'"},
		},
		LeftAlone: []*apitypes.RollbackLeftTable{{Namespace: "testapp", Name: "orders"}},
	}
	rejected := RenderBlockedChangesRollbackRejected(data)
	assert.Contains(t, rejected, "\n⚠️ A PR that undoes this apply can't drop these labels from their existing types, since PostgreSQL can't remove an enum label:\n\n"+
		"- the label `'meh'` on `app.mood`\n"+
		"- the label `'happy'` on `app.mood`\n")
	assert.NotContains(t, rejected, "testapp.orders", "a rollback that does not run names no tables it leaves alone")
	assert.NotContains(t, RenderBlockedChangesApplyRejected(data), "can't remove",
		"an apply rejection is not a rollback and names no labels")
	assert.NotContains(t, PreviewCommentRollbackBlockedRejected(), "can't remove", "an apply that added no label names none")
}

// A kept type name and label come from the PR's schema files, so a backtick
// run or a line break in either cannot close its code span or start a block
// of its own.
func TestRenderRollbackKeepsQuotesSchemaAuthoredNames(t *testing.T) {
	rendered := RenderRollbackNothingToDo("testapp", "staging", "apply-xyz", "schemabot", RollbackKeptData{
		Changes: []*apitypes.RollbackKeptChange{
			{Namespace: "app", Name: "mo`od\n```\n**bold**", Label: "E'ok\\n```'"},
		},
		PlanID: "plan_source",
	})
	assert.Contains(t, rendered, "- the label ```` E'ok\\n```' ```` on ```` app.mo`od ``` **bold** ````: PostgreSQL can't remove an enum label\n")
	assert.NotContains(t, rendered, "\n```\n")
}

// A list of kept changes longer than the comment names one by one counts the
// rest and names the stored plan the rolled-back apply ran, which holds every
// change.
func TestRenderRollbackKeepsCountsTheRestAndPointsAtTheSourcePlan(t *testing.T) {
	var changes []*apitypes.RollbackKeptChange
	for i := range maxRollbackListed + 3 {
		changes = append(changes, &apitypes.RollbackKeptChange{Namespace: "app", Name: "mood", Label: fmt.Sprintf("'label_%02d'", i)})
	}
	rendered := RenderRollbackNothingToDo("testapp", "staging", "apply-xyz", "schemabot", RollbackKeptData{Changes: changes, PlanID: "plan_source"})
	assert.Equal(t, maxRollbackListed, strings.Count(rendered, "- the label "))
	assert.Contains(t, rendered, "- and 3 more, listed in the plan the apply ran: `schemabot list-plans -e staging plan_source`\n")
}

func TestRenderRollbackBlockedMergedPR(t *testing.T) {
	tests := []struct {
		name       string
		lock       RollbackLockHint
		tenant     string
		wantUnlock string
		wantIntro  string
	}{
		{name: "no lock hint", lock: RollbackLockHintNone},
		{
			name:       "lock held by this PR",
			lock:       RollbackLockHintHeld,
			wantUnlock: "`schemabot unlock` on this PR",
			wantIntro:  "This PR still holds the lock on `orders`, which blocks applies from the new PR. Release it first by commenting `schemabot unlock` on this PR.",
		},
		{
			name:       "lock lookup failed",
			lock:       RollbackLockHintUnknown,
			wantUnlock: "`schemabot unlock` on this PR",
			wantIntro:  "The lock on `orders` could not be checked. If this PR still holds it, release it before applying from the new PR by commenting `schemabot unlock` on this PR.",
		},
		{
			name:       "tenant flag",
			lock:       RollbackLockHintHeld,
			tenant:     "tenant-a",
			wantUnlock: "`schemabot unlock --tenant tenant-a` on this PR",
			wantIntro:  "This PR still holds the lock on `orders`",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rendered := RenderRollbackBlockedMergedPR("staging", "octocat", "orders", tc.tenant, tc.lock)

			assert.Contains(t, rendered, "## "+glyph.Refused+" Rollback Blocked: PR Is Merged — Staging")
			assert.Contains(t, rendered, "@octocat")
			assert.Contains(t, rendered, "so its schema changes are now on the default branch")
			assert.Contains(t, rendered, "open a new PR that reverts it in the schema files, then apply from there")
			if tc.wantUnlock == "" {
				assert.NotContains(t, rendered, "unlock")
				assert.NotContains(t, rendered, "lock on")
			} else {
				assert.Contains(t, rendered, tc.wantUnlock)
				assert.Contains(t, rendered, tc.wantIntro)
			}
			for line := range strings.SplitSeq(rendered, "\n") {
				assert.False(t, strings.HasPrefix(strings.ToLower(line), "schemabot"), "a comment line starting with the bot name is read as a command: %q", line)
			}
		})
	}
}

// Each way to undo an apply fits in the room a rollback refusal keeps for it
// beside its details, so a long list of tables never cuts the next step off.
// An unknown PR state names none, so the server's wording stands.
func TestRollbackUndoRemedyFitsTheRoomTheRefusalKeeps(t *testing.T) {
	const applyID = "apply-8f3c2a1b9d7e4f60a1b2"
	for _, pr := range []PRState{PRStateOpen, PRStateMerged, PRStateClosed} {
		remedy := RollbackUndoRemedy(applyID, pr)
		require.NotEmpty(t, remedy)
		assert.Contains(t, remedy, "To undo "+applyID+",")
		assert.LessOrEqual(t, utf8.RuneCountInString(". "+remedy), presentation.RollbackUndoReserve, remedy)
	}
	assert.Empty(t, RollbackUndoRemedy(applyID, PRStateUnknown))
}

// A rollback refusal that opens with the apply's identifier keeps it as
// written, since a capitalized identifier would name a different apply. A
// reason that opens with a word still starts with a capital.
func TestRenderRollbackRejectedKeepsAnOpeningApplyIdentifier(t *testing.T) {
	idFirst := RenderRollbackRejected(RollbackRejectedData{
		ApplyID: "apply-8c2f4e1a",
		Reason:  "apply-8c2f4e1a can't be rolled back: its plan didn't save the schema it started from",
	})
	assert.Contains(t, idFirst, "apply-8c2f4e1a can&#39;t be rolled back")
	assert.NotContains(t, idFirst, "Apply-8c2f4e1a")

	wordFirst := RenderRollbackRejected(RollbackRejectedData{
		ApplyID: "apply-8c2f4e1a",
		Reason:  "only the latest schema change can be rolled back",
	})
	assert.Contains(t, wordFirst, "Only the latest schema change can be rolled back")
}
