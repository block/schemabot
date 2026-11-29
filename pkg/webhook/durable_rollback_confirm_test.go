package webhook

import (
	"errors"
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
// apply but before the delivery was marked complete, so the same delivery is
// driven again. The lock still pins the plan, and the re-drive finds the apply
// that plan already produced: it answers with that apply, starts nothing
// new, and completes the delivery.
func TestDurableIssueCommentDriverAnswersRedrivenRollbackConfirmWithTheStoredApply(t *testing.T) {
	store := newScriptedWebhookEventStore(durableIssueCommentEvent("schemabot rollback-confirm -e staging"))
	plan := durableRollbackConfirmPlan()
	prior := priorRollbackApply(state.Apply.Running)
	prior.PullRequest = 7
	lockStore := &rollbackConfirmTestLockStore{locks: []*storage.Lock{durableRollbackConfirmLock()}}
	applies := &rollbackConfirmTestApplyStore{byPlan: map[int64]*storage.Apply{plan.ID: prior}}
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
