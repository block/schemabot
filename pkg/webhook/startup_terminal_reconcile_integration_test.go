//go:build integration

package webhook

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// An apply finishes and its stored check write lands, but the refresh is cut
// before any Check Run write, so the outcome stays owed a publish. A replica
// starting up must not publish it: every replica of a rolling deploy would
// send an aggregate fold at the same row. The stored outcome stays owed, and
// the webhook reconcile pass that follows publishes it.
func TestStartupTerminalReconciliationDoesNotPublishAnOwedOutcome(t *testing.T) {
	f := newTerminalRefreshTimeoutFixture(t, "octocat/startup-outcome-owed", "startup_outcome_owed_db", nil)

	f.refresh(t)
	require.Zero(t, f.publishes.Load(), "the refresh gave up before any Check Run write")
	require.NotEmpty(t, f.storedCheck(t).OutcomePublishToken)

	f.headAnswers.Store(true)
	// A row qualifies for a republish only once the refresh that wrote it has
	// passed its deadline. Wait for that, so the startup pass skips a row the
	// reconcile pass would take, not one that is merely too fresh.
	require.Eventually(t, func() bool {
		owed, err := f.store.Applies().FindTerminalWithUnpublishedCheck(t.Context(), terminalRefreshTestDeadline+time.Second, 0, terminalCheckReconcileBatch)
		if err != nil {
			// The condition runs off the test goroutine, so a read error is
			// retried here and reported by the deadline message.
			return false
		}
		for _, a := range owed {
			if a.ApplyIdentifier == f.apply.ApplyIdentifier {
				return true
			}
		}
		return false
	}, webhookIntegrationPollDeadline, 100*time.Millisecond, "the owed outcome never became eligible for a republish")

	f.handler.ReconcileInterruptedTerminalApplyOutcomes(t.Context())

	assert.Zero(t, f.publishes.Load(), "the startup pass sends no Check Run write for an owed outcome")
	assert.NotEmpty(t, f.storedCheck(t).OutcomePublishToken, "the outcome stays owed until the reconcile pass publishes it")

	f.reconcileUntilPublished(t)
	f.assertOutcomePublishedAndSettled(t)
}

// An apply finishes and its terminal publish never landed, so its stored check
// still reads in progress and the PR shows it as running. The startup pass
// completes the check, which is what an interrupted process leaves behind and
// what a restart exists to repair.
func TestStartupTerminalReconciliationCompletesAnInProgressCheck(t *testing.T) {
	f := newTerminalRefreshTimeoutFixture(t, "octocat/startup-check-in-progress", "startup_check_in_progress_db", nil)
	f.headAnswers.Store(true)
	require.Equal(t, checkStatusInProgress, f.storedCheck(t).Status)

	f.handler.ReconcileInterruptedTerminalApplyOutcomes(t.Context())

	assert.Equal(t, checkStatusCompleted, f.storedCheck(t).Status, "the startup pass completes the stored check")
	f.assertOutcomePublishedAndSettled(t)
}
