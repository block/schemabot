package webhook

import (
	"context"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/action"
)

// applyPRSchemaRefusalRun runs apply and apply-confirm through their real
// admission against a PR whose six databases are over the PR database limit
// of five, with a delivery to record answers on and a planner that counts the
// plans the commands start.
type applyPRSchemaRefusalRun struct {
	f        *schemaCapTestFixture
	planner  *flakyPlanTernClient
	events   *answerRecordingEvents
	delivery *storage.WebhookEvent
}

func newApplyPRSchemaRefusalRun(t *testing.T) *applyPRSchemaRefusalRun {
	t.Helper()
	planner := &flakyPlanTernClient{}
	f := newSchemaCapTestFixture(t, 6, 6, api.PRSchemaCapConfig{Label: schemaCapTestLabel}, planner)
	events := &answerRecordingEvents{}
	f.service.Storage().(*schemaCapTestStore).webhookEvents = events
	return &applyPRSchemaRefusalRun{f: f, planner: planner, events: events,
		delivery: &storage.WebhookEvent{ID: 7, DeliveryID: "delivery-1", LeaseToken: "token-7"}}
}

// pushDuringPublication pushes a commit to the PR as soon as the limit check
// claims the right to publish, so the check's last read of the PR sees a head
// it did not plan.
func (r *applyPRSchemaRefusalRun) pushDuringPublication() {
	r.f.service.Storage().(*schemaCapTestStore).settings = &pushOnPublicationClaim{
		SettingsStore: r.f.settings,
		push:          func() { r.f.head.Store("pushed") },
	}
}

// run is one attempt at the command. A durable attempt goes through
// runDurableCommandCore, as the driver runs it, and carries the delivery the
// answer is recorded on.
func (r *applyPRSchemaRefusalRun) run(t *testing.T, command string, durable bool) (bool, error) {
	t.Helper()
	result := CommandResult{Action: command, Environment: "staging", Database: "db0", SuppressRetryComments: durable}
	if durable {
		result.Delivery, result.DeliveryID = r.delivery, r.delivery.DeliveryID
	}
	core := func(ctx context.Context, h *Handler, c durableCommand) (bool, error) {
		if command == action.ApplyConfirm {
			return h.applyConfirmCommandCore(ctx, c.repo, c.pr, "staging", "db0", c.installationID, c.requestedBy, c.result)
		}
		return h.applyCommandCore(ctx, c.repo, c.pr, "staging", "db0", c.installationID, c.requestedBy, c.result)
	}
	c := durableCommand{repo: schemaCapTestRepo, pr: 1, installationID: 12345, requestedBy: "hubot", result: result}
	if durable {
		return r.f.runDurableCommandCore(t.Context(), core, c)
	}
	return core(t.Context(), r.f.Handler, c)
}

// reDrivePostsTheRecordedAnswer fails the first post, then checks the re-drive
// posts exactly the answer the first attempt recorded, once, and plans nothing.
func (r *applyPRSchemaRefusalRun) reDrivePostsTheRecordedAnswer(t *testing.T, command, wantText string) {
	t.Helper()
	r.f.failPosts.Store(1)

	retry, err := r.run(t, command, true)

	require.ErrorIs(t, err, errAnswerNotPosted)
	assert.True(t, retry, "an answer GitHub failed to take must keep the delivery retryable")
	require.Len(t, r.events.recorded, 1, "the answer is recorded before its first post")
	assert.Contains(t, r.events.recorded[0], wantText)

	// The push is withdrawn and a closed PR is reopened, so a command decided
	// again would no longer see what the first attempt saw.
	r.f.head.Store("head")
	r.f.state.Store("open")
	retry, err = r.run(t, command, true)

	require.NoError(t, err)
	assert.False(t, retry, "the recorded answer landed, so the delivery is done")
	assert.Equal(t, r.events.recorded[0], requireComment(t, r.f.comments, "re-driven answer"), "the re-drive posts the answer the first attempt decided")
	assert.Empty(t, r.f.comments, "the answer is posted once")
	assert.EqualValues(t, 2, r.f.posts.Load())
	assert.Zero(t, r.planner.calls(), "the commands plan nothing")
}

// An apply or apply-confirm stopped because the PR or its database
// registrations changed under the check is answered with the refusal's words,
// "Run the command again.", instead of ending with nothing on the PR. The
// answer is recorded on the delivery before it is posted: GitHub fails the
// first post with a 503, the push is withdrawn before the driver retries, and
// the re-drive posts the recorded refusal without admitting the PR again.
func TestApplyRefusedByAMovedPRIsPostedNotDecidedAgainOnReDrive(t *testing.T) {
	for _, command := range []string{action.Apply, action.ApplyConfirm} {
		t.Run(command, func(t *testing.T) {
			r := newApplyPRSchemaRefusalRun(t)
			r.pushDuringPublication()

			r.reDrivePostsTheRecordedAnswer(t, command, errPRSchemaHeadMoved.Error())
		})
	}
}

// A command run synchronously has no driver to re-drive it, so its answer is
// posted once, best effort, and a failed post is logged while the command still
// ends.
func TestApplyRefusedByAMovedPRIsAnsweredWhenRunSynchronously(t *testing.T) {
	for _, command := range []string{action.Apply, action.ApplyConfirm} {
		for _, failures := range []int32{0, 1} {
			t.Run(fmt.Sprintf("%s with %d refused posts", command, failures), func(t *testing.T) {
				r := newApplyPRSchemaRefusalRun(t)
				r.pushDuringPublication()
				r.f.failPosts.Store(failures)

				retry, err := r.run(t, command, false)

				require.NoError(t, err)
				assert.False(t, retry)
				assert.EqualValues(t, 1, r.f.posts.Load(), "the answer is posted once")
				assert.Empty(t, r.events.recorded, "nothing records an answer for a run with no delivery")
				if failures == 0 {
					assert.Contains(t, requireComment(t, r.f.comments, "synchronous answer"), errPRSchemaHeadMoved.Error())
				}
				assert.Zero(t, r.planner.calls())
			})
		}
	}
}

// A PR held over the limit has the hold published as a check and a comment, and
// that publication is what tells the person the limit stopped their command.
// The command adds no second comment.
func TestApplyHeldByThePublishedHoldAddsNoAnswer(t *testing.T) {
	for _, command := range []string{action.Apply, action.ApplyConfirm} {
		t.Run(command, func(t *testing.T) {
			r := newApplyPRSchemaRefusalRun(t)

			retry, err := r.run(t, command, true)

			require.NoError(t, err)
			assert.False(t, retry)
			assert.Contains(t, requireComment(t, r.f.comments, "published hold"), "Planning is paused")
			assert.Empty(t, r.f.comments)
			assert.EqualValues(t, 1, r.f.posts.Load(), "only the hold is posted")
			assert.Empty(t, r.events.recorded)
			assert.Zero(t, r.planner.calls())
		})
	}
}

// Two holds are published to nobody: one on a PR that is closed, and one on a
// PR whose exception label was removed after the check read it. Each is the
// command's answer, so it is recorded and re-driven like any other refusal.
func TestApplyHeldWithNoPublishedHoldIsAnsweredAndReDriven(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(t *testing.T, r *applyPRSchemaRefusalRun)
	}{
		{
			name:  "a closed PR",
			setup: func(_ *testing.T, r *applyPRSchemaRefusalRun) { r.f.state.Store("closed") },
		},
		{
			name: "an exception label removed after the check read it",
			setup: func(t *testing.T, r *applyPRSchemaRefusalRun) {
				f := r.f
				f.labels.Store(true)
				now := time.Date(2026, 11, 18, 21, 0, 0, 0, time.UTC)
				var removeLabel atomic.Bool
				f.mux.HandleFunc("GET /repos/"+schemaCapTestRepo+"/issues/1/timeline", func(w http.ResponseWriter, _ *http.Request) {
					_, _ = fmt.Fprintf(w, `[{"id":13,"event":"labeled","label":{"name":%q},"actor":{"login":"alice"},"created_at":%q}]`,
						schemaCapTestLabel, now.Format(time.RFC3339))
					if removeLabel.Load() {
						f.labels.Store(false)
					}
				})
				info, err := f.client.FetchPullRequest(t.Context(), schemaCapTestRepo, 1)
				require.NoError(t, err)
				accepted, err := f.recordPRSchemaLabel(t.Context(), f.client, schemaCapTestRepo, 1, info, schemaCapTestLabel,
					schemaCapLabelPayload(now), now.Add(time.Second))
				require.NoError(t, err)
				require.True(t, accepted)
				removeLabel.Store(true)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newApplyPRSchemaRefusalRun(t)
			tc.setup(t, r)

			r.reDrivePostsTheRecordedAnswer(t, action.Apply, errPRSchemaCapHeld.Error())
		})
	}
}
