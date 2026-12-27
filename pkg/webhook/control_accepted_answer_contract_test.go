package webhook

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/action"
)

// acceptedAnswerRun is one run of a control command whose operation the
// service accepts, on a repository whose comment route answers the first
// failures posts with a 503.
type acceptedAnswerRun struct {
	handler  *Handler
	comments chan string
	posts    *atomic.Int32
	events   *answerRecordingEvents
	requests *pendingControlStore
	result   CommandResult
	fixture  controlAcceptanceFixture
	core     func(h *Handler, result CommandResult) (bool, error)
}

func newAcceptedAnswerRun(t *testing.T, command string, durable bool, failures int) *acceptedAnswerRun {
	t.Helper()
	fixture, ok := controlAcceptanceFixtures()[command]
	require.True(t, ok, "no acceptance fixture for %s", command)
	core, ok := controlCommandCores()[command]
	require.True(t, ok, "no core for %s", command)
	result := planControlCommandResult()
	if durable {
		result = durableControlCommandResult()
		result.Delivery = &storage.WebhookEvent{ID: 7, DeliveryID: "delivery-1", LeaseToken: "token-7"}
		result.DeliveryID = result.Delivery.DeliveryID
	}
	result.CommentID = 42
	events := &answerRecordingEvents{}
	st := acceptedCommandStorage(t, fixture, result, events)
	client, mux := setupGitHubServer(t)
	run := &acceptedAnswerRun{
		comments: make(chan string, 2),
		posts:    &atomic.Int32{},
		events:   events,
		requests: st.controls,
		result:   result,
		fixture:  fixture,
	}
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", failingCommentPoster(t, run.comments, run.posts, http.StatusServiceUnavailable, failures))
	run.handler = unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))
	run.handler.service.RegisterTernClient(api.DefaultDeployment, "staging", &controlStubTernClient{})
	run.core = func(h *Handler, result CommandResult) (bool, error) {
		return core(t.Context(), h, "testuser", result)
	}
	return run
}

// An accepted control command's acknowledgement reaches the PR even when
// GitHub fails to take it. The service has already recorded and acted on the
// operator's stop, start, cancel, cutover, release, revert or skip-revert, so
// the delivery must not complete with nothing on the PR (AV-7). A 503 on the
// acknowledgement keeps the durable delivery retryable, and the re-drive posts
// the same acknowledgement once without sending the command to the service
// again.
func TestAcceptedControlAnswerIsReDrivenWhenGitHubRefusesThePost(t *testing.T) {
	for command := range controlCommandCores() {
		t.Run(command, func(t *testing.T) {
			run := newAcceptedAnswerRun(t, command, true, 1)

			retry, err := run.core(run.handler, run.result)

			require.Error(t, err)
			assert.True(t, retry, "an acknowledgement GitHub failed to take must keep the delivery retryable")
			require.ErrorIs(t, err, errAnswerNotPosted)
			assert.True(t, ghclient.IsUnavailableError(err), "the cause must stay in the error chain")
			assert.Empty(t, run.comments)
			require.Len(t, run.events.recorded, 1, "the acknowledgement is recorded on the delivery")
			assert.Contains(t, run.events.recorded[0], run.fixture.heading)
			requestsAfterFirstRun := run.requests.requests.Load()
			require.Positive(t, requestsAfterFirstRun, "the first run reads the control request")

			retry, err = reDrive(t.Context(), run.handler,
				controlAnswerCase{run: func(_ context.Context, h *Handler, result CommandResult) (bool, error) { return run.core(h, result) }},
				run.result)

			require.NoError(t, err)
			assert.False(t, retry, "the acknowledgement landed, so the delivery is done")
			body := requireComment(t, run.comments, command+" re-driven acknowledgement")
			assert.Contains(t, body, run.fixture.heading)
			assert.Equal(t, run.events.recorded[0], body, "the re-drive posts the recorded acknowledgement")
			assert.Empty(t, run.comments, "the acknowledgement is posted once")
			assert.EqualValues(t, 2, run.posts.Load())
			assert.Equal(t, requestsAfterFirstRun, run.requests.requests.Load(),
				"the re-drive must not run the command, which would read and send its control request again")
			assert.Len(t, run.events.recorded, 1)
		})
	}
}

// An acknowledgement that lands is the end of the command: nothing is recorded
// on the delivery, so a re-drive of a run that was cancelled just after the
// post finds the answer already on the PR and posts nothing more.
func TestAcceptedControlAnswerThatLandedIsNotRecordedOnTheDelivery(t *testing.T) {
	for command := range controlCommandCores() {
		t.Run(command, func(t *testing.T) {
			run := newAcceptedAnswerRun(t, command, true, 0)

			retry, err := run.core(run.handler, run.result)

			require.NoError(t, err)
			assert.False(t, retry)
			assert.Contains(t, requireComment(t, run.comments, command+" acknowledgement"), run.fixture.heading)
			assert.Empty(t, run.events.recorded)
		})
	}
}

// When the acknowledgement cannot be recorded on the delivery, the delivery
// stays retryable and carries both causes, so the re-drive still posts an
// answer for the command.
func TestAcceptedControlAnswerThatCannotBeRecordedStaysRetryable(t *testing.T) {
	recordErr := errors.New("webhook event storage is unavailable")
	run := newAcceptedAnswerRun(t, action.Release, true, 1)
	run.events.recordErr = recordErr

	retry, err := run.core(run.handler, run.result)

	require.Error(t, err)
	assert.True(t, retry)
	require.ErrorIs(t, err, errAnswerNotPosted)
	assert.ErrorIs(t, err, recordErr)
	assert.Empty(t, run.events.recorded)
}

// Nothing re-drives a command run synchronously, so a failed acknowledgement
// post is logged and the command still ends.
func TestAcceptedControlAnswerSynchronousPostFailureIsNotRetried(t *testing.T) {
	for command := range controlCommandCores() {
		t.Run(command, func(t *testing.T) {
			run := newAcceptedAnswerRun(t, command, false, 1)

			retry, err := run.core(run.handler, run.result)

			require.NoError(t, err)
			assert.False(t, retry)
			assert.Empty(t, run.comments)
			assert.EqualValues(t, 1, run.posts.Load())
			assert.Empty(t, run.events.recorded)
		})
	}
}
