//go:build integration

package webhook

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/storage"
)

// A freeze in effect refuses a PR apply before it starts. The comment names
// the freeze, no apply is created, and the command takes no lock, so the next
// apply after the freeze ends finds nothing to clear.
func TestE2EApplyIsRefusedDuringAFreeze(t *testing.T) {
	dbName := "webhook_apply_frozen"
	svc := setupE2ERolloutService(t, dbName, []deploymentSpec{
		{name: "us", liveSchema: usersBaseSchema},
	}, api.PlanIndependent)

	// The freeze covers only this test's database, and is lifted when the
	// test ends, because the storage is shared with the other tests. A
	// fresh identifier lets the test run again against the same storage.
	freezeID := engine.NewFreezeID()
	_, err := svc.Storage().Freezes().Create(t.Context(), &storage.EnvironmentFreeze{
		Identifier:  freezeID,
		Environment: driftEnv,
		Databases:   []string{dbName},
		Kind:        storage.FreezeKindOnDemand,
		Running:     storage.FreezeRunningContinue,
		StartsAt:    time.Now().Add(-time.Hour),
		Reason:      "incident 42",
		CreatedBy:   "alice",
		Source:      storage.FreezeSourceManual,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = svc.Storage().Freezes().Lift(context.WithoutCancel(t.Context()), freezeID, "alice", "test done")
	})

	svc.Config().Freeze.GitHubTeams = []string{"acme/freeze-approvers", "octocat/freeze-approvers"}
	svc.Config().Freeze.OverridePolicy = api.FreezeOverridePolicyApproval
	apply := runRolloutCommand(t, svc, dbName, "schemabot apply -e "+driftEnv)
	refusal := awaitCommentContaining(t, apply, "| `"+freezeID+"` | Database `"+dbName+"` | until lifted | incident 42 |")
	assert.Contains(t, refusal, "## ❄️ Apply Blocked by a Freeze\n")
	assert.Contains(t, refusal, "Database `"+dbName+"` in `"+driftEnv+"` is frozen, so this command did not run.",
		"a freeze of one database names the database, not the whole environment")
	assert.Contains(t, refusal, "Run the same command with `--override")
	assert.Contains(t, refusal, "must approve it: a member of `octocat/freeze-approvers`.")
	assert.NotContains(t, refusal, "acme/", "only the PR organization's approver teams are named")

	requireNoApplies(t, svc, dbName)
	requireNoApplyLock(t, svc, dbName)
}

// apply-confirm reaches the gate holding the pending confirmation's lock. A
// freeze refusal keeps both the lock and the pending confirmation, so the
// pull request keeps its place and confirming again after the freeze runs
// the plan the operator confirmed.
func TestE2EApplyConfirmIsRefusedDuringAFreeze(t *testing.T) {
	dbName := "webhook_confirm_frozen"
	svc := setupE2EService(t, dbName)
	seedCheck(t, svc, dbName, "staging", "action_required")
	seedPendingConfirmation(t, svc, dbName, "plan-pending-"+dbName, "staging")

	freezeID := engine.NewFreezeID()
	_, err := svc.Storage().Freezes().Create(t.Context(), &storage.EnvironmentFreeze{
		Identifier:  freezeID,
		Environment: "staging",
		Databases:   []string{dbName},
		Kind:        storage.FreezeKindOnDemand,
		Running:     storage.FreezeRunningContinue,
		StartsAt:    time.Now().Add(-time.Hour),
		Reason:      "incident 43",
		CreatedBy:   "alice",
		Source:      storage.FreezeSourceManual,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = svc.Storage().Freezes().Lift(context.WithoutCancel(t.Context()), freezeID, "alice", "test done")
	})

	svc.Config().Freeze.GitHubTeams = []string{"octocat/freeze-approvers"}
	svc.Config().Freeze.OverridePolicy = api.FreezeOverridePolicyApproval
	result := sendApplyConfirm(t, svc, dbName, "schemabot apply-confirm -e staging")
	refusal := awaitCommentContaining(t, result, "| `"+freezeID+"` | Database `"+dbName+"` | until lifted | incident 43 |")
	assert.Contains(t, refusal, "Nothing was applied, and the pending confirmation stays.")
	assert.Contains(t, refusal, "Run the same command with `--override")

	requireNoApplies(t, svc, dbName)
	lock, err := svc.Storage().Locks().Get(t.Context(), dbName, "mysql")
	require.NoError(t, err)
	require.NotNil(t, lock, "a refused apply-confirm keeps the PR's lock")
	assert.Equal(t, "plan-pending-"+dbName, lock.PendingPlanID, "the pending confirmation stays pinned")
}

// A freeze never holds a pull request's rollback (AZ-10): a rollback undoes
// a change, so rollback-confirm runs the pinned rollback while the freeze is
// in effect, and no refusal is posted.
func TestE2ERollbackConfirmRunsDuringAFreeze(t *testing.T) {
	dbName := "webhook_rbconfirm_frozen"
	svc := setupE2EService(t, dbName)
	dropApply, result, sendComment := setupSafeRollback(t, svc, dbName)

	sendComment(fmt.Sprintf("schemabot rollback %s -e staging", dropApply.ApplyIdentifier))
	awaitCommentContaining(t, result, "Rollback Plan")

	freezeID := engine.NewFreezeID()
	_, err := svc.Storage().Freezes().Create(t.Context(), &storage.EnvironmentFreeze{
		Identifier:  freezeID,
		Environment: "staging",
		Databases:   []string{dbName},
		Kind:        storage.FreezeKindOnDemand,
		Running:     storage.FreezeRunningContinue,
		StartsAt:    time.Now().Add(-time.Hour),
		Reason:      "incident 44",
		CreatedBy:   "alice",
		Source:      storage.FreezeSourceManual,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = svc.Storage().Freezes().Lift(context.WithoutCancel(t.Context()), freezeID, "alice", "test done")
	})

	svc.Config().Freeze.GitHubTeams = []string{"octocat/freeze-approvers"}
	svc.Config().Freeze.OverridePolicy = api.FreezeOverridePolicyApproval
	sendComment("schemabot rollback-confirm -e staging")
	awaitCapture(t, result.comments, "the rollback to complete", func(body string) bool {
		assert.NotContains(t, body, "Blocked by", "a freeze does not hold a pull request's rollback")
		return strings.Contains(body, "Rollback Complete")
	})
	requireSingleRollbackApply(t, svc, dbName)
}
