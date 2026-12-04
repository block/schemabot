package webhook

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// durableRollbackConfirmLock is the lock a preceding rollback command pinned
// for the PR the durable inbox payload names.
func durableRollbackConfirmLock() *storage.Lock {
	lock := pinnedRollbackLock()
	lock.Owner = "octocat/hello-world#7"
	lock.PullRequest = 7
	return lock
}

// durableRollbackConfirmPlan is the rollback plan durableRollbackConfirmLock
// pins, with one change left to roll back.
func durableRollbackConfirmPlan() *storage.Plan {
	plan := pinnedRollbackPlan()
	plan.PullRequest = 7
	return plan
}

// durableRollbackConfirmEventWrittenAt is a durable rollback-confirm delivery
// whose comment was written at writtenAt.
func durableRollbackConfirmEventWrittenAt(comment string, writtenAt time.Time) *storage.WebhookEvent {
	event := durableIssueCommentEvent(comment)
	event.Payload = fmt.Appendf(nil, `{
		"action": "created",
		"issue": {"number": 7, "pull_request": {"url": "https://api.github.com/repos/octocat/hello-world/pulls/7"}},
		"comment": {"id": 42, "body": %q, "created_at": %q, "user": {"login": "testuser", "type": "User"}},
		"repository": {"full_name": "octocat/hello-world"},
		"installation": {"id": 12345}
	}`, comment, writtenAt.UTC().Format(time.RFC3339))
	return event
}

// A rollback-confirm delivery can run long after its comment was written: a
// backlog, or a replay after its driver lost the completion write. By then
// the first rollback apply may have failed and a newer rollback command
// pinned a different plan. The old comment never saw that plan, so it does
// not confirm it: nothing runs, the --allow-unsafe it carried is not offered
// again, the pending rollback is kept for a fresh confirm, and the delivery
// completes with that answer.
func TestDurableRollbackConfirmDoesNotConfirmAPlanPinnedAfterTheComment(t *testing.T) {
	writtenAt := time.Date(2026, 11, 29, 21, 0, 0, 0, time.UTC)
	store := newScriptedWebhookEventStore(durableRollbackConfirmEventWrittenAt("schemabot rollback-confirm -e staging --allow-unsafe", writtenAt))
	plan := durableRollbackConfirmPlan()
	plan.CreatedAt = writtenAt.Add(10 * time.Minute)
	lockStore := &rollbackConfirmTestLockStore{locks: []*storage.Lock{durableRollbackConfirmLock()}}
	applies := &rollbackConfirmTestApplyStore{}
	st := &durableWebhookTestStorage{
		webhookEvents: store,
		locks:         lockStore,
		applies:       applies,
		plans:         &rollbackConfirmTestPlanStore{plans: map[string]*storage.Plan{plan.PlanIdentifier: plan}},
	}
	h, comments := newDurableDriverHarness(t, st, nil, nil)

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	select {
	case <-store.completed:
	default:
		require.FailNow(t, "expected the refused rollback-confirm to complete its delivery")
	}
	require.Empty(t, store.failed)
	assert.Zero(t, applies.lookups, "the refusal comes before anything looks at or runs the newer plan")
	assert.Zero(t, lockStore.releaseCalls, "the pending rollback is kept for a fresh confirm")
	assert.False(t, h.service.HasPendingObserver("orders", "default", "staging"),
		"no observer may be registered for a rollback that did not start")
	body := requireComment(t, comments, "refused rollback-confirm answer")
	assert.Contains(t, body, "This rollback-confirm was written before the rollback plan now pending in `staging` was created, so it did not confirm that plan and nothing ran.")
	assert.Contains(t, body, "comment `schemabot rollback-confirm -e staging` to run it.")
	assert.NotContains(t, body, "--allow-unsafe", "consent given for an earlier plan is not offered for this one")
	assert.Empty(t, comments, "the refusal must be the only comment")
}

// When the plan pins nothing left to roll back and the lock release fails on
// every attempt, the final durable answer still tells the operator the lock
// is held and how to release it, as the synchronous answer does.
func TestDurableRollbackConfirmFinalAttemptNamesTheHeldLock(t *testing.T) {
	event := durableIssueCommentEvent("schemabot rollback-confirm -e staging")
	event.Attempts = maxDurableWebhookAttempts - 1
	store := newScriptedWebhookEventStore(event)
	plan := durableRollbackConfirmPlan()
	plan.Namespaces = map[string]*storage.NamespacePlanData{"default": {}}
	st := &durableWebhookTestStorage{
		webhookEvents: store,
		locks: &rollbackConfirmTestLockStore{
			locks:      []*storage.Lock{durableRollbackConfirmLock()},
			releaseErr: errors.New("storage write failed"),
		},
		applies: &rollbackConfirmTestApplyStore{},
		plans:   &rollbackConfirmTestPlanStore{plans: map[string]*storage.Plan{plan.PlanIdentifier: plan}},
	}
	h, comments := newDurableDriverHarness(t, st, nil, nil)

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	failure := <-store.failed
	require.Nil(t, failure.retryAfter, "the final attempt is terminal")
	body := requireComment(t, comments, "terminal rollback-confirm lock-held answer")
	assert.Contains(t, body, "## Already Rolled Back")
	assert.Contains(t, body, "SchemaBot failed to release the lock held by")
	assert.Contains(t, body, "schemabot unlock -d orders --force")
	assert.NotContains(t, body, "storage write failed")
	assert.Empty(t, comments, "the final attempt must post only one answer")
}

// A confirmation confirms only a plan that existed when it was written. Both
// times are whole seconds once stored, so a plan from the comment's own second
// counts as newer, and a caller with no comment time is not bounded.
func TestRollbackPlanPostdatesConfirmation(t *testing.T) {
	writtenAt := time.Date(2026, 11, 29, 21, 0, 0, 400_000_000, time.UTC)
	tests := []struct {
		name        string
		planCreated time.Time
		writtenAt   time.Time
		want        bool
	}{
		{name: "plan from the second before the comment", planCreated: writtenAt.Truncate(time.Second).Add(-time.Second), writtenAt: writtenAt, want: false},
		{name: "plan from the comment's own second", planCreated: writtenAt.Truncate(time.Second), writtenAt: writtenAt, want: true},
		{name: "plan pinned after the comment", planCreated: writtenAt.Add(10 * time.Minute), writtenAt: writtenAt, want: true},
		{name: "no comment time", planCreated: writtenAt.Add(10 * time.Minute), writtenAt: time.Time{}, want: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, rollbackPlanPostdatesConfirmation(&storage.Plan{CreatedAt: tc.planCreated}, tc.writtenAt))
		})
	}
}

// A routed rollback-confirm must reach the command core through the driver
// with the payload's environment threaded intact: a PR with no pending
// rollback in staging draws the no-lock answer naming staging, which is the
// command's terminal answer, and the delivery completes.
func TestDurableIssueCommentDriverAnswersRollbackConfirmThroughCore(t *testing.T) {
	store := newScriptedWebhookEventStore(durableIssueCommentEvent("schemabot rollback-confirm -e staging"))
	st := &durableWebhookTestStorage{webhookEvents: store, locks: &rollbackConfirmTestLockStore{}}
	h, comments := newDurableDriverHarness(t, st, nil, nil)

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	select {
	case <-store.completed:
	default:
		require.FailNow(t, "expected the driven rollback-confirm command to complete its delivery")
	}
	require.Empty(t, store.failed)
	body := requireComment(t, comments, "no-lock rollback-confirm answer")
	assert.Contains(t, body, "No Lock Found")
	assert.Contains(t, body, "**Environment**: `staging`")
}

// A storage failure while reading the PR's pending rollback is retryable:
// nothing was confirmed and nothing ran, so the driver re-drives the
// acknowledged command, and the intermediate attempt stays silent.
func TestDurableIssueCommentDriverRetriesRollbackConfirmLockLookupFailure(t *testing.T) {
	store := newScriptedWebhookEventStore(durableIssueCommentEvent("schemabot rollback-confirm -e staging"))
	st := &durableWebhookTestStorage{
		webhookEvents: store,
		locks:         &rollbackConfirmTestLockStore{listErr: errors.New("lock lookup failed")},
	}
	h, comments := newDurableDriverHarness(t, st, nil, nil)

	before := time.Now()
	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	select {
	case failure := <-store.failed:
		require.NotNil(t, failure.retryAfter, "a pending rollback read failure must stay retryable")
		require.True(t, failure.retryAfter.After(before), "retry must be scheduled in the future")
		require.Contains(t, failure.errMsg, "lock lookup failed")
		require.Contains(t, failure.errMsg, "environment staging")
	default:
		require.FailNow(t, "expected the rollback-confirm lock lookup failure to be marked failed")
	}
	require.Empty(t, store.completed)
	require.Empty(t, comments, "an intermediate durable attempt must not post a retry comment")
}

// A driver can lose its lease after a rollback-confirm stored its rollback
// apply, claimed the check and posted the progress comment, but before the
// delivery was marked complete, so the same delivery is driven again. The
// lock still pins the plan, and the re-drive finds the apply that plan already
// produced: it answers with that apply, starts nothing new, and completes the
// delivery.
func TestDurableIssueCommentDriverAnswersRedrivenRollbackConfirmWithTheStoredApply(t *testing.T) {
	store := newScriptedWebhookEventStore(durableIssueCommentEvent("schemabot rollback-confirm -e staging"))
	plan := durableRollbackConfirmPlan()
	prior := priorRollbackApply(state.Apply.Running)
	prior.ID = 31
	prior.PullRequest = 7
	lockStore := &rollbackConfirmTestLockStore{locks: []*storage.Lock{durableRollbackConfirmLock()}}
	applies := &rollbackConfirmTestApplyStore{byPlan: map[int64]*storage.Apply{plan.ID: prior}}
	st := &durableWebhookTestStorage{
		webhookEvents: store,
		locks:         lockStore,
		applies:       applies,
		plans:         &rollbackConfirmTestPlanStore{plans: map[string]*storage.Plan{plan.PlanIdentifier: plan}},
		checks:        &redriveTestCheckStore{stored: &storage.Check{ApplyID: prior.ID, Status: checkStatusInProgress}},
		applyComments: &redriveTestApplyCommentStore{tracked: &storage.ApplyComment{ApplyID: prior.ID, CommentState: state.Comment.Progress, GitHubCommentID: 900}},
	}
	h, comments := newDurableDriverHarness(t, st, nil, nil)

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	select {
	case <-store.completed:
	default:
		require.FailNow(t, "expected the re-driven rollback-confirm to complete its delivery")
	}
	require.Empty(t, store.failed)
	assert.Equal(t, 1, applies.lookups)
	assert.Zero(t, lockStore.releaseCalls, "the running rollback still needs its lock")
	assert.False(t, h.service.HasPendingObserver("orders", "default", "staging"),
		"no observer may be registered for an apply the re-drive did not start")
	body := requireComment(t, comments, "already running rollback-confirm answer")
	assert.Contains(t, body, "## Rollback Already Running")
	assert.Contains(t, body, "This rollback plan is already running as apply `apply_rb1`, so nothing new was started.")
	assert.Empty(t, comments, "the answer must be the only comment: nothing may be dispatched after it")
}

// A deploy's graceful shutdown cancels a rollback-confirm after it stored the
// rollback apply but before it marked the check in_progress or posted the
// progress comment, and releases the delivery's claim, which refunds its
// attempt. The replacement pod claims the delivery as its first attempt. It
// reads that the check row does not name the running rollback and that no
// progress comment is tracked, takes both steps, and still starts nothing new.
func TestDurableIssueCommentDriverRedriveFinishesTheStartOfARunningRollback(t *testing.T) {
	event := durableIssueCommentEvent("schemabot rollback-confirm -e staging")
	event.Attempts = 0 // the released claim was refunded, so FindNext makes this attempt 1
	store := newScriptedWebhookEventStore(event)
	plan := durableRollbackConfirmPlan()
	prior := priorRollbackApply(state.Apply.Running)
	prior.ID = 31
	prior.PullRequest = 7
	checks := &redriveTestCheckStore{}
	applyComments := &redriveTestApplyCommentStore{}
	st := &durableWebhookTestStorage{
		webhookEvents: store,
		locks:         &rollbackConfirmTestLockStore{locks: []*storage.Lock{durableRollbackConfirmLock()}},
		applies:       &redriveTestApplyStore{rollbackConfirmTestApplyStore{byPlan: map[int64]*storage.Apply{plan.ID: prior}}},
		plans:         &rollbackConfirmTestPlanStore{plans: map[string]*storage.Plan{plan.PlanIdentifier: plan}},
		checks:        checks,
		applyComments: applyComments,
	}
	h, comments := newDurableDriverHarness(t, st, nil, nil)

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	select {
	case <-store.completed:
	default:
		require.FailNow(t, "expected the re-driven rollback-confirm to complete its delivery")
	}
	require.Empty(t, store.failed)
	require.Len(t, checks.upserts, 1, "the re-drive marks the check in_progress for the running rollback")
	assert.Equal(t, prior.ID, checks.upserts[0].ApplyID)
	assert.Equal(t, checkStatusInProgress, checks.upserts[0].Status)
	answer := requireComment(t, comments, "already running rollback-confirm answer")
	assert.Contains(t, answer, "## Rollback Already Running")
	requireComment(t, comments, "progress comment for the running rollback")
	assert.Empty(t, comments, "the answer and the progress comment must be the only comments")
	require.Len(t, applyComments.upserts, 1, "the progress comment is tracked so the observer can edit it")
	assert.Equal(t, state.Comment.Progress, applyComments.upserts[0].CommentState)
}
