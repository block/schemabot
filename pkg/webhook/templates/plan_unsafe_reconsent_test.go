package templates

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/glyph"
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
		UnsafeConsentComparedWith: UnsafeConsentGivenOnPRPlan,
		UnsafeChangesNotShown:     []UnsafeChangeData{dropColumns},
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
	assert.Contains(t, body, "1. Deploy application code that no longer reads from or writes to the dropped table and any dropped columns.\n")
	assert.NotContains(t, body, glyph.Tip+" Before allowing a destructive drop", "the drop steps are numbered in the footer, not repeated as tips")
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

// A paused apply that could not compare its plan's unsafe changes with the
// plan its --allow-unsafe was given against fails closed: its apply-confirm
// leaves the flag out, and the footer says why and counts every unsafe change
// the reader consents to by adding it.
func TestRenderPlanComment_PausedApplyLeavesUnsafeConsentOutWhenItCouldNotCompare(t *testing.T) {
	data := pausedOnChangedPlanWithUnsafeChanges()
	data.UnsafeConsentComparedWith = ""
	data.UnsafeChangesNotShown = nil
	body := RenderPlanComment(data)

	assert.NotContains(t, body, "Not in the plan", "nothing was compared, so nothing is named as new")
	assert.Contains(t, body, "**Confirmation required** — review the plan above, then confirm manually.\n\n"+
		"SchemaBot could not check this plan's unsafe changes against the plan the `--allow-unsafe` on this apply was given for, so the command below leaves it out.\n\n"+
		"To confirm after reading them:\n")
	assert.Contains(t, body, "Add `--allow-unsafe` to confirm 3 unsafe changes on `legacy_audit` and `users`:\n"+
		"   ```\n   schemabot apply-confirm -e staging\n   ```\n")
	assert.NotContains(t, body, "--allow-unsafe\n", "the copyable apply-confirm never carries the earlier consent")

	// When the comparison failed because targets had no plan when the flag was
	// given, the footer names them in place of the generic reason.
	unplanned := data
	unplanned.UnsafeConsentUnplannedTargets = []string{"ap", "us"}
	named := RenderPlanComment(unplanned)
	assert.Contains(t, named, "**Confirmation required** — review the plan above, then confirm manually.\n\n"+
		"The `--allow-unsafe` on this apply was given before targets `ap` and `us` were planned, and those targets have unsafe changes, so the command below leaves it out.\n\n")
	assert.NotContains(t, named, "could not check", "the footer says why rather than that the check failed")
	unplanned.UnsafeConsentUnplannedTargets = []string{"us"}
	assert.Contains(t, RenderPlanComment(unplanned),
		"The `--allow-unsafe` on this apply was given before target `us` was planned, and that target has unsafe changes, so the command below leaves it out.\n\n")

	// With no unsafe change to consent to, the flag is left out and the footer
	// is the plain one.
	data.HasUnsafeChanges = false
	data.UnsafeChanges = nil
	plain := RenderPlanComment(data)
	assert.Contains(t, plain, "**Confirmation required** — review the plan above, then confirm manually:\n```\nschemabot apply-confirm -e staging\n```\n")
	assert.NotContains(t, plain, "leaves it out")

	// A comment that is not paused offers no apply-confirm to withhold the
	// flag from, so it names nothing as new.
	running := pausedOnChangedPlanWithUnsafeChanges()
	running.PendingManualConfirmation = false
	assert.NotContains(t, RenderPlanComment(running), "Not in the plan")
	unlocked := pausedOnChangedPlanWithUnsafeChanges()
	unlocked.IsLocked = false
	assert.NotContains(t, RenderPlanComment(unlocked), "Not in the plan")
}

// A stop for confirmation at execution compares the re-plan with the plan the
// apply was started from, and names the section after that plan.
func TestRenderPlanComment_StopForConfirmationNamesThePlanTheConsentWasGivenAgainst(t *testing.T) {
	data := pausedOnChangedPlanWithUnsafeChanges()
	data.UnsafeConsentComparedWith = UnsafeConsentGivenOnStartedPlan
	body := RenderPlanComment(data)
	assert.Contains(t, body, "⚠️ **Not in the plan this apply was started from**: 2 unsafe changes\n")
	assert.Contains(t, body, "listed under **Not in the plan this apply was started from**, so the command below leaves it out.")
	assert.NotContains(t, body, "Not in the plan this PR showed")
}

// A rollout's paused comment, which shows each target's plan under its own
// heading, names the unsafe changes the plan the flag was given against did not
// have ahead of those plans, and leaves the flag out of its apply-confirm.
func TestRenderPlanComment_RolloutPausedApplyNamesUnsafeChangesNotShown(t *testing.T) {
	dropColumn := UnsafeChangeData{Table: "users", Reason: "DROP COLUMN discards the column's data", DDL: "ALTER TABLE `users` DROP COLUMN `legacy_ref`", ChangeType: "alter"}
	data := convergedPrimaryPlanData()
	data.IsLocked = true
	data.LockOwner = "pr:octocat/testapp#7"
	data.AllowUnsafe = true
	data.PendingManualConfirmation = true
	data.DeploymentDrift.Plans[1].Changes = []KeyspaceChangeData{{Keyspace: "testapp", Statements: []string{dropColumn.DDL}}}
	data.DeploymentDrift.Plans[1].UnsafeChanges = []UnsafeChangeData{dropColumn}
	data.UnsafeConsentComparedWith = UnsafeConsentGivenOnPRPlan
	data.UnsafeChangesNotShown = []UnsafeChangeData{dropColumn}

	body := RenderPlanComment(data)
	notShown := strings.Index(body, "⚠️ **Not in the plan this PR showed**: 1 unsafe change\n1. `users`: DROP COLUMN discards the column's data\n")
	require.GreaterOrEqual(t, notShown, 0, "the rollout comment names the unsafe change the PR's plan did not have")
	assert.Less(t, notShown, strings.Index(body, "primary/testapp_2"), "it leads the target plans")
	assert.Contains(t, body, "   schemabot apply-confirm -e production\n")
	assert.NotContains(t, body, "schemabot apply-confirm -e production --allow-unsafe")
}
