//go:build integration

package webhook

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/action"
)

// durableApplyConfirm is one attempt of a durable apply-confirm.
func durableApplyConfirm(t *testing.T, h *Handler) (bool, error) {
	t.Helper()
	return h.applyConfirmCommandCore(t.Context(), "octocat/hello-world", 1, driftEnv, "", 12345, "testuser", CommandResult{
		Action:                action.ApplyConfirm,
		Environment:           driftEnv,
		SuppressRetryComments: true,
	})
}

// An operator confirms a plan in which both targets still needed the column,
// and by the time the confirmation runs eu has converged while us's schema has
// changed, so SchemaBot refuses the confirmation and runs nothing. When GitHub
// fails to take that refusal, the durable delivery stays retryable instead of
// completing with nothing on the PR. The re-drive reaches the same refusal from
// the pinned confirmation and the PR gets it once.
func TestE2EDurableApplyConfirmRefusalGitHubFailedToPostIsPostedOnReDrive(t *testing.T) {
	dbName := "webhook_rollout_confirm_refusal_redrive"
	svc := setupE2ERolloutService(t, dbName, []deploymentSpec{
		{name: "eu", liveSchema: usersBaseSchema},
		{name: "us", liveSchema: usersBaseSchema},
	}, api.PlanIndependent)
	pinRolloutConfirmation(t, svc, dbName, nil)

	eu := openDriftDB(t, driftDSN(t, dbName+"_eu"))
	_, err := eu.ExecContext(t.Context(), "ALTER TABLE `users` ADD COLUMN `email` varchar(255) DEFAULT NULL")
	require.NoError(t, err)
	us := openDriftDB(t, driftDSN(t, dbName+"_us"))
	_, err = us.ExecContext(t.Context(), "ALTER TABLE `users` ADD COLUMN `nickname` varchar(64) DEFAULT NULL")
	require.NoError(t, err)

	refusal := "Target `us` needs this change"
	h, result := newRolloutHandler(t, svc, dbName, map[string]string{"users.sql": usersWithEmailSchema})
	result.FailCommentPostContaining.Store(&refusal)

	retry, err := durableApplyConfirm(t, h)
	require.ErrorIs(t, err, errAnswerNotPosted)
	assert.True(t, retry, "GitHub failed to take the refusal, so the delivery stays retryable")
	awaitCommentContaining(t, result, refusal)
	requireNoApplies(t, svc, dbName)
	requirePendingConfirmationKept(t, svc, dbName)

	result.FailCommentPostContaining.Store(nil)
	retry, err = durableApplyConfirm(t, h)
	require.NoError(t, err)
	assert.False(t, retry, "the refusal landed, so the delivery is done")
	body := awaitCommentContaining(t, result, refusal)
	assert.Contains(t, body, "nothing was applied")
	requireNoApplies(t, svc, dbName)
	requirePendingConfirmationKept(t, svc, dbName)
}

// An operator confirms a plan that disclosed no unfinished copy, and the copy
// appeared on the target since. SchemaBot stops and posts a comment that
// discloses it before anything is destroyed. When GitHub fails to take that
// comment, the durable delivery stays retryable and the confirmation stays
// pinned where it was, with no consent recorded. The re-drive stops at the same
// place and the PR gets the disclosure once.
func TestE2EDurableApplyConfirmDiscardDisclosureGitHubFailedToPostIsPostedOnReDrive(t *testing.T) {
	const dbName = "webhook_copy_discard_redrive"
	f := setupDiscardGate(t, dbName)
	disclosure := "⚠️ **Applying destroys work in progress**"
	f.result.FailCommentPostContaining.Store(&disclosure)

	// The operator is confirming a staging plan that told them nothing about a
	// copy; plan identifiers are unique across the shared test storage.
	noCopyPlanID := "plan-disclosing-no-copy-" + dbName
	require.NoError(t, f.svc.Storage().Locks().Acquire(t.Context(), &storage.Lock{
		DatabaseName:  dbName,
		DatabaseType:  "mysql",
		Repository:    "octocat/hello-world",
		PullRequest:   1,
		Owner:         "octocat/hello-world#1",
		PendingPlanID: noCopyPlanID,
	}))
	seedConfirmationPlan(t, f.svc, dbName, noCopyPlanID, "staging")

	confirm := func() (bool, error) {
		return f.handler.applyConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", "", 12345, "testuser", CommandResult{
			Action:                action.ApplyConfirm,
			Environment:           "staging",
			SuppressRetryComments: true,
		})
	}

	retry, err := confirm()
	require.ErrorIs(t, err, errAnswerNotPosted)
	assert.True(t, retry, "GitHub failed to take the disclosure, so the delivery stays retryable")
	awaitCommentContaining(t, f.result, disclosure)
	lock, err := f.svc.Storage().Locks().Get(t.Context(), dbName, "mysql")
	require.NoError(t, err)
	require.NotNil(t, lock)
	assert.Equal(t, noCopyPlanID, lock.PendingPlanID, "the confirmation stays on the plan the operator was shown")
	assert.False(t, lock.DisclosedCopyDiscard, "a disclosure nobody saw records no consent")
	requireCopyIntact(t, dbName)

	f.result.FailCommentPostContaining.Store(nil)
	retry, err = confirm()
	require.NoError(t, err)
	assert.False(t, retry, "the disclosure landed, so the delivery is done")
	body := awaitCommentContaining(t, f.result, disclosure)
	assert.Contains(t, body, "`events`")
	f.requireLockEventually(t, func(lock *storage.Lock) bool {
		return lock.PendingPlanID != noCopyPlanID
	}, "the confirmation moved onto the re-plan the disclosure shows")
	requireCopyIntact(t, dbName)
}

// An operator's apply-confirm stops to disclose a copy it would discard, and
// GitHub fails to take the disclosure. Before the delivery is re-driven, a
// second apply-confirm posts the same disclosure and moves the pending
// confirmation, with the discard consented to, onto its re-plan. The first
// confirmation's re-drive must not run that plan: its author wrote it before
// the plan existed and never saw the warning, so SchemaBot refuses it, keeps
// the pending confirmation and leaves the copy alone.
func TestE2EDurableApplyConfirmReDriveDoesNotRunAPlanPinnedAfterIt(t *testing.T) {
	const dbName = "webhook_copy_discard_redrive_repinned"
	f := setupDiscardGate(t, dbName)
	disclosure := "⚠️ **Applying destroys work in progress**"
	f.result.FailCommentPostContaining.Store(&disclosure)

	noCopyPlanID := "plan-disclosing-no-copy-" + dbName
	require.NoError(t, f.svc.Storage().Locks().Acquire(t.Context(), &storage.Lock{
		DatabaseName:  dbName,
		DatabaseType:  "mysql",
		Repository:    "octocat/hello-world",
		PullRequest:   1,
		Owner:         "octocat/hello-world#1",
		PendingPlanID: noCopyPlanID,
	}))
	seedConfirmationPlan(t, f.svc, dbName, noCopyPlanID, "staging")

	// Storage rounds a plan's time to the nearest second, so each comment is
	// written two seconds after the plan it confirms.
	confirmWrittenAt := func(requestedAt time.Time) func() (bool, error) {
		return func() (bool, error) {
			return f.handler.applyConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", "", 12345, "testuser", CommandResult{
				Action:                action.ApplyConfirm,
				Environment:           "staging",
				SuppressRetryComments: true,
				RequestedAt:           requestedAt,
			})
		}
	}
	first := confirmWrittenAt(time.Now().Add(2 * time.Second))

	retry, err := first()
	require.ErrorIs(t, err, errAnswerNotPosted)
	assert.True(t, retry, "GitHub failed to take the disclosure, so the delivery stays retryable")
	awaitCommentContaining(t, f.result, disclosure)

	f.result.FailCommentPostContaining.Store(nil)
	// The second confirmation's re-plan has to be created after the first
	// comment was written, two seconds ahead of now, and in a later second.
	time.Sleep(3 * time.Second)
	retry, err = confirmWrittenAt(time.Now().Add(2 * time.Second))()
	require.NoError(t, err)
	assert.False(t, retry)
	awaitCommentContaining(t, f.result, disclosure)
	repinned := f.requireLockEventually(t, func(lock *storage.Lock) bool {
		return lock.PendingPlanID != noCopyPlanID && lock.DisclosedCopyDiscard
	}, "the second confirmation moved the pending confirmation onto its re-plan, with the discard disclosed")

	retry, err = first()
	require.NoError(t, err)
	assert.False(t, retry, "the refusal landed, so the delivery is done")
	body := awaitCommentContaining(t, f.result, "was written before the plan now pending")
	assert.Contains(t, body, "nothing ran")
	lock, err := f.svc.Storage().Locks().Get(t.Context(), dbName, "mysql")
	require.NoError(t, err)
	require.NotNil(t, lock)
	assert.Equal(t, repinned.PendingPlanID, lock.PendingPlanID, "the pending confirmation is kept for a fresh confirmation")
	requireCopyIntact(t, dbName)
}
