package webhook

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/action"
)

// releaseCountingLocks releases every conditional lock release it is asked for
// and counts them.
type releaseCountingLocks struct {
	emptyLockStore
	released *atomic.Int32
}

func (l *releaseCountingLocks) ReleaseIfPendingPlanID(context.Context, string, string, string, string) (bool, error) {
	l.released.Add(1)
	return true, nil
}

// closedPRAnswerStorage serves events as the webhook event store and a lock
// store that counts releases, which is all an apply stopped on a closed PR
// reads from storage.
type closedPRAnswerStorage struct {
	priorEnvAnswerStorage
	locks *releaseCountingLocks
}

func (s *closedPRAnswerStorage) Locks() storage.LockStore { return s.locks }

// newClosedPRAnswerFixture is newApplyGateAnswerFixture with closedPRAnswerStorage,
// and returns the count of lock releases.
func newClosedPRAnswerFixture(t *testing.T, pr gateTestPR, events storage.WebhookEventStore, failures int) (*applyGateAnswerFixture, *atomic.Int32) {
	t.Helper()
	f := newApplyGateAnswerFixture(t, pr, events, failures)
	released := &atomic.Int32{}
	service := api.New(&closedPRAnswerStorage{
		priorEnvAnswerStorage: priorEnvAnswerStorage{events: events},
		locks:                 &releaseCountingLocks{released: released},
	}, &api.ServerConfig{}, nil, testLogger())
	t.Cleanup(func() { utils.CloseAndLog(service) })
	f.h.service = service
	return f, released
}

// closedPRDurableResult is a durable attempt's CommandResult for an apply.
func closedPRDurableResult() CommandResult {
	result := CommandResult{Action: action.Apply, Environment: "staging", SuppressRetryComments: true}
	result.Delivery = &storage.WebhookEvent{ID: 7, DeliveryID: "delivery-1", LeaseToken: "token-7"}
	result.DeliveryID = result.Delivery.DeliveryID
	return result
}

// An apply whose PR closed while it was planned is answered with the refusal
// for the PR's state. The lock the plan pinned is released, so a re-drive
// cannot run the apply again. GitHub answers the refusal comment with a 503 on
// a durable attempt, so the delivery stays retryable instead of completing with
// nothing on the PR. Before the driver re-drives it, the author reopens the PR
// and marks it ready, so a re-drive that read the PR again would find it ready
// and drop the refusal. The re-drive posts the refusal the first attempt
// recorded on the delivery instead, exactly once, and does not run the command
// again.
func TestStopApplyOnClosedPRAnswerIsPostedNotDecidedAgainOnReDrive(t *testing.T) {
	for name, tc := range map[string]struct {
		pr      gateTestPR
		heading string
	}{
		"closed":            {pr: gateTestPR{state: "closed"}, heading: "Apply Blocked: PR Is Closed"},
		"closed draft":      {pr: gateTestPR{state: "closed", draft: true}, heading: "Apply Blocked: PR Is Closed"},
		"reopened as draft": {pr: gateTestPR{draft: true}, heading: "Apply Blocked: PR Is a Draft"},
	} {
		t.Run(name, func(t *testing.T) {
			events := &answerRecordingEvents{}
			f, released := newClosedPRAnswerFixture(t, tc.pr, events, 1)

			core := func(ctx context.Context, h *Handler, c durableCommand) (bool, error) {
				return h.stopApplyOnClosedPR(ctx, f.client, c.repo, c.pr, c.installationID, "orders", storage.DatabaseTypeMySQL, "staging", "plan-1", c.requestedBy, c.result)
			}
			c := durableCommand{repo: "octocat/hello-world", pr: 1, installationID: 12345, requestedBy: "alice", result: closedPRDurableResult()}

			retry, err := f.h.runDurableCommandCore(t.Context(), core, c)
			require.ErrorIs(t, err, errAnswerNotPosted)
			require.True(t, retry, "a refusal GitHub did not take is re-driven")
			require.Len(t, events.recorded, 1, "the refusal is recorded before its first post")
			assert.Contains(t, events.recorded[0], tc.heading)

			f.pr.Store(&gateTestPR{})
			retry, err = f.h.runDurableCommandCore(t.Context(), core, c)

			require.NoError(t, err)
			assert.False(t, retry)
			body := requireComment(t, f.comments, name+" re-driven refusal")
			assert.Equal(t, events.recorded[0], body, "the re-drive posts the refusal the first attempt decided")
			assert.Empty(t, f.comments, "the refusal posts once")
			assert.EqualValues(t, 2, f.posts.Load())
			assert.EqualValues(t, 1, released.Load(), "the re-drive does not run the command again")
		})
	}
}

// A shutdown or lost lease cancels the run just as the apply finds the PR
// closed. The apply still releases its lock, reads the PR and records its
// answer: a re-drive that found no recorded answer would decide again, and
// would apply if the author reopened the PR meanwhile.
func TestStopApplyOnClosedPRRecordsItsAnswerAfterTheRunIsCancelled(t *testing.T) {
	events := &answerRecordingEvents{}
	f, released := newClosedPRAnswerFixture(t, gateTestPR{state: "closed"}, events, 0)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	retry, err := f.h.stopApplyOnClosedPR(ctx, f.client, "octocat/hello-world", 1, 12345, "orders", storage.DatabaseTypeMySQL, "staging", "plan-1", "alice", closedPRDurableResult())

	require.NoError(t, err)
	assert.False(t, retry)
	assert.EqualValues(t, 1, released.Load(), "the lock the plan pinned is released")
	require.Len(t, events.recorded, 1, "the answer is recorded on the delivery")
	assert.Contains(t, events.recorded[0], "Apply Blocked: PR Is Closed")
	assert.Equal(t, events.recorded[0], requireComment(t, f.comments, "closed PR answer"))
}
