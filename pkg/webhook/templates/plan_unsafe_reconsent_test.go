package templates

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// pausedOnChangedPlanWithUnsafeChanges is the comment of an automatic apply
// that carried --allow-unsafe for a DROP TABLE the PR's plan showed, and paused
// because its plan changed since: the database gained two columns that the
// PR's schema files do not declare, so the plan now also drops them.
func pausedOnChangedPlanWithUnsafeChanges() PlanCommentData {
	dropTable := UnsafeChangeData{Table: "legacy_audit", Reason: "DROP TABLE removes all data", DDL: "DROP TABLE `legacy_audit`", ChangeType: "drop"}
	dropColumns := UnsafeChangeData{
		Table:      "users",
		Reason:     "DROP COLUMN created_by; DROP COLUMN published_by",
		DDL:        "ALTER TABLE `users` DROP COLUMN `created_by`, DROP COLUMN `published_by`",
		ChangeType: "alter",
	}
	return PlanCommentData{
		Database: "testapp", Environment: "staging", IsMySQL: true, DatabaseType: "mysql",
		Changes: []KeyspaceChangeData{{
			Keyspace:   "testapp",
			Statements: []string{dropTable.DDL, dropColumns.DDL},
		}},
		HasUnsafeChanges:          true,
		AllowUnsafe:               true,
		UnsafeChanges:             []UnsafeChangeData{dropTable, dropColumns},
		IsLocked:                  true,
		LockOwner:                 "acme/shop#2",
		LockAcquired:              "2026-09-01 10:00:00 UTC",
		PendingManualConfirmation: true,
		PausedApplyCause: &PausedApplyCauseData{
			Heading: "The database changed since this PR's plan at 2026-09-01 09:00 UTC, so the apply plans different changes",
			Entries: []string{"`users` (alter) is new"},
		},
		UnsafeChangesNotShown: []UnsafeChangeData{dropColumns},
	}
}

// A paused apply whose plan gained unsafe changes since the plan the PR showed
// names them as new, and its copyable apply-confirm leaves --allow-unsafe out:
// the opt-in the apply carried was given before they appeared, so the reader
// types it again after reading them.
func TestRenderPlanComment_PausedApplyAsksForUnsafeConsentAgainWhenThePlanGainedUnsafeChanges(t *testing.T) {
	data := pausedOnChangedPlanWithUnsafeChanges()
	body := RenderPlanComment(data)

	assert.Contains(t, body, "⚠️ **Not in the plan this PR showed**: 2 unsafe changes\n"+
		"1. `users`: DROP COLUMN created_by\n"+
		"2. `users`: DROP COLUMN published_by\n",
		"the comment names each unsafe change the plan this PR showed did not have")
	assert.Contains(t, body, "**Confirmation required** — review the plan above, then confirm manually.\n\n"+
		"The `--allow-unsafe` on this apply was given before the plan gained the unsafe changes listed under **Not in the plan this PR showed**, so the command below leaves it out.\n\n",
		"the footer says why the command leaves the flag out")
	assert.Contains(t, body, "Add `--allow-unsafe` to confirm 3 unsafe changes on `legacy_audit` and `users`:\n"+
		"   ```\n   schemabot apply-confirm -e staging\n   ```\n",
		"the reader adds the flag for every unsafe change it consents to, in the words every apply instruction uses")
	assert.NotContains(t, body, "schemabot apply-confirm -e staging --allow-unsafe", "the copyable apply-confirm never carries the earlier consent")
	assert.Contains(t, body, "🔓 To discard this plan and unlock, comment:\n```\nschemabot unlock\n```\n")

	// The other flags the apply carried stay on the command.
	data.ScopedDatabase = "testapp"
	data.Tenant = "acme"
	data.DeferCutover = true
	scoped := RenderPlanComment(data)
	assert.Contains(t, scoped, "   schemabot apply-confirm -e staging -d testapp --tenant acme --defer-cutover\n")
	assert.NotContains(t, scoped, "--allow-unsafe --defer-cutover")
}

// A paused apply whose unsafe changes were all on the plan the PR showed keeps
// the opt-in the apply carried: its apply-confirm consents to nothing the
// operator has not already consented to.
func TestRenderPlanComment_PausedApplyKeepsUnsafeConsentWhenTheUnsafeChangesAreUnchanged(t *testing.T) {
	data := pausedOnChangedPlanWithUnsafeChanges()
	data.UnsafeChangesNotShown = nil
	body := RenderPlanComment(data)

	assert.Contains(t, body, "**Confirmation required** — review the plan above, then confirm manually:\n```\nschemabot apply-confirm -e staging --allow-unsafe\n```\n")
	assert.NotContains(t, body, "Not in the plan this PR showed")
	assert.NotContains(t, body, "leaves it out")
}
