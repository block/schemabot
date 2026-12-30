package webhook

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/action"
)

// applyConfirmRefusalCase is one refusal apply-confirm gives about the pending
// confirmation it found, or failed to find, before it dispatches anything: the
// locks and stored plan that lead the command to it, and a line of the comment
// that answers it.
type applyConfirmRefusalCase struct {
	name    string
	locks   []*storage.Lock
	plan    *storage.Plan
	comment string
}

func applyConfirmRefusalCases() []applyConfirmRefusalCase {
	return []applyConfirmRefusalCase{
		{
			name:    "no pending confirmation",
			comment: "No apply lock is held for this database.",
		},
		{
			name:    "a lock that pins this PR's rollback plan",
			locks:   []*storage.Lock{applyConfirmContractLock("octocat/hello-world#1", rollbackPendingPlanPrefix+"plan_rb")},
			comment: "This lock belongs to a rollback plan.",
		},
		{
			name: "a lock another PR holds",
			locks: []*storage.Lock{func() *storage.Lock {
				lock := applyConfirmContractLock("octocat/hello-world#2", "plan_other")
				lock.PullRequest = 2
				return lock
			}()},
			comment: "**Locked by**: [octocat/hello-world#2]",
		},
		{
			name:    "a pending confirmation whose plan cannot be loaded",
			locks:   []*storage.Lock{applyConfirmContractLock("octocat/hello-world#1", "plan_gone")},
			comment: "not backed by a plan SchemaBot can load",
		},
		{
			name:  "a pending confirmation planned for another environment",
			locks: []*storage.Lock{applyConfirmContractLock("octocat/hello-world#1", "plan_confirm123")},
			plan: &storage.Plan{
				PlanIdentifier: "plan_confirm123", Database: "orders", DatabaseType: storage.DatabaseTypeMySQL,
				Environment: "production", HeadSHA: "abc123",
			},
			comment: "The pending confirmation is for `production`, not `staging`.",
		},
	}
}

// applyConfirmRefusalRun is an apply-confirm handler for one refusal case, with
// the stores a test inspects.
type applyConfirmRefusalRun struct {
	h        *Handler
	comments chan string
	events   *answerRecordingEvents
	locks    *actorAuthLockStore
	posts    func() int32
}

// newApplyConfirmRefusalRun serves a PR whose first failures comment posts
// GitHub answers with a 503.
func newApplyConfirmRefusalRun(t *testing.T, tc applyConfirmRefusalCase, failures int) *applyConfirmRefusalRun {
	t.Helper()
	run := &applyConfirmRefusalRun{
		events: &answerRecordingEvents{},
		locks:  &actorAuthLockStore{locks: tc.locks},
	}
	answer := applyAdmissionAnswerCase{
		cfg:   actorAuthTestConfig(false),
		store: &actorAuthStorage{locks: run.locks, plan: tc.plan, events: run.events},
		serve: func(t *testing.T, mux *http.ServeMux) {
			registerApplyDiscoveryEndpoints(t, mux, "orders")
			registerCheckStatusRESTHandlers(mux, nil)
			registerCurrentBaseSchema(t, mux)
		},
	}
	h, comments, posts := failingPostApplyHandler(t, answer, http.StatusServiceUnavailable, failures)
	run.h, run.comments, run.posts = h, comments, posts.Load
	return run
}

func (r *applyConfirmRefusalRun) core(t *testing.T, result CommandResult) (bool, error) {
	t.Helper()
	result.Action = action.ApplyConfirm
	return r.h.applyConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", "", 12345, "hubot", result)
}

// requireLockUntouched asserts the refusal left every lock as it found it.
func (r *applyConfirmRefusalRun) requireLockUntouched(t *testing.T) {
	t.Helper()
	assert.Empty(t, r.locks.acquired)
	assert.Empty(t, r.locks.released)
	assert.Empty(t, r.locks.releasedIfPending)
	assert.Empty(t, r.locks.releasedByID)
	assert.Empty(t, r.locks.cleared)
}

// When GitHub fails to take the refusal an apply-confirm gives about the
// pending confirmation, a durable run records the refusal on the delivery and
// keeps the delivery retryable. The re-drive posts the recorded refusal exactly
// once and does not run the command again, so a lock another command pinned in
// between is never confirmed. The refusal leaves the lock where it was.
func TestApplyConfirmRefusalIsPostedOnReDriveWhenGitHubRefusesIt(t *testing.T) {
	for _, tc := range applyConfirmRefusalCases() {
		t.Run(tc.name, func(t *testing.T) {
			run := newApplyConfirmRefusalRun(t, tc, 1)
			delivery := &storage.WebhookEvent{ID: 7, DeliveryID: "delivery-1", LeaseToken: "token-7"}
			durable := CommandResult{Action: action.ApplyConfirm, SuppressRetryComments: true, DeliveryID: delivery.DeliveryID, Delivery: delivery}

			retry, err := run.core(t, durable)

			require.ErrorIs(t, err, errAnswerNotPosted)
			assert.True(t, retry, "an answer GitHub failed to take must keep the delivery retryable")
			assert.Empty(t, run.comments)
			require.Len(t, run.events.recorded, 1, "the refusal is recorded on the delivery before it is posted")
			assert.Contains(t, run.events.recorded[0], tc.comment)
			run.requireLockUntouched(t)

			ran := false
			core := func(context.Context, *Handler, durableCommand) (bool, error) {
				ran = true
				return false, nil
			}
			retry, err = run.h.runDurableCommandCore(t.Context(), core,
				durableCommand{repo: "octocat/hello-world", pr: 1, installationID: 12345, requestedBy: "hubot", result: durable})

			require.NoError(t, err)
			assert.False(t, retry, "the refusal landed, so the delivery is done")
			assert.False(t, ran, "the re-drive posts the recorded refusal instead of running the command again")
			body := requireComment(t, run.comments, "re-driven apply-confirm refusal")
			assert.Equal(t, run.events.recorded[0], body, "the re-drive posts the refusal the first attempt decided")
			assert.Empty(t, run.comments, "the refusal is posted once")
			assert.EqualValues(t, 2, run.posts())
			run.requireLockUntouched(t)
		})
	}
}

// Nothing re-drives a command run synchronously, so a refusal GitHub fails to
// take is logged and the command still ends, with nothing recorded.
func TestApplyConfirmRefusalPostFailureIsNotRetriedSynchronously(t *testing.T) {
	for _, tc := range applyConfirmRefusalCases() {
		t.Run(tc.name, func(t *testing.T) {
			run := newApplyConfirmRefusalRun(t, tc, 1)

			retry, err := run.core(t, CommandResult{})

			require.NoError(t, err)
			assert.False(t, retry)
			assert.Empty(t, run.comments)
			assert.Empty(t, run.events.recorded)
			assert.EqualValues(t, 1, run.posts())
		})
	}
}

// A durable run whose refusal lands ends the command with the refusal posted
// once, and records it on the delivery.
func TestApplyConfirmRefusalLandsOnADurableRun(t *testing.T) {
	for _, tc := range applyConfirmRefusalCases() {
		t.Run(tc.name, func(t *testing.T) {
			run := newApplyConfirmRefusalRun(t, tc, 0)
			delivery := &storage.WebhookEvent{ID: 7, DeliveryID: "delivery-1", LeaseToken: "token-7"}

			retry, err := run.core(t, CommandResult{SuppressRetryComments: true, DeliveryID: delivery.DeliveryID, Delivery: delivery})

			require.NoError(t, err)
			assert.False(t, retry)
			assert.Contains(t, requireComment(t, run.comments, "apply-confirm refusal"), tc.comment)
			assert.Empty(t, run.comments)
			require.Len(t, run.events.recorded, 1)
			run.requireLockUntouched(t)
		})
	}
}
