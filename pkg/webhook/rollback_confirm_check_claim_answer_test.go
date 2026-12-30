package webhook

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// A rollback-confirm that finds its rollback apply running and refuses to claim
// the PR's check for it, because the check still holds the deployment drift
// found at review time, answers with that refusal. When GitHub fails to take
// the refusal, the delivery stays retryable and the refusal is recorded on it.
// By the re-drive the rollback has finished and its lock is released, so
// running the command again would answer that no rollback lock is held. The
// re-drive posts the recorded refusal instead, once, and claims nothing.
func TestRollbackConfirmCheckClaimRefusalIsPostedAsRecordedOnReDrive(t *testing.T) {
	client, mux := setupGitHubServer(t)
	posts := &atomic.Int32{}
	comments := make(chan string, 4)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", failingCommentPoster(t, comments, posts, http.StatusServiceUnavailable, 1))
	st, prior := newRedriveTestStorage(state.Apply.Running)
	st.checks.stored = &storage.Check{BlockingReason: storage.ReviewTimeDeploymentDriftBlockingReason}
	locks, ok := st.locks.(*rollbackConfirmTestLockStore)
	require.True(t, ok)
	events := &answerRecordingEvents{}
	h := unlockTestHandler(t, &recordingRollbackStorage{Storage: st, events: events}, ghclient.NewInstallationClient(client, testLogger()))
	command := durableRollbackConfirmCommand()
	command.Delivery = &storage.WebhookEvent{ID: 7, DeliveryID: "delivery-1", LeaseToken: "token-7"}
	command.DeliveryID = command.Delivery.DeliveryID
	core := func(ctx context.Context, h *Handler, c durableCommand) (bool, error) {
		return h.rollbackConfirmCommandCore(ctx, c.repo, c.pr, "staging", c.installationID, c.requestedBy, c.result)
	}
	run := durableCommand{repo: "octocat/hello-world", pr: 1, installationID: 12345, requestedBy: "testuser", result: command}

	retry, err := h.runDurableCommandCore(t.Context(), core, run)

	require.ErrorIs(t, err, errAnswerNotPosted)
	require.True(t, retry, "a refusal GitHub failed to take keeps the delivery retryable")
	require.Len(t, events.recorded, 1, "the refusal is recorded before its first post")
	assert.Empty(t, comments)

	prior.State = state.Apply.Completed
	locks.locks = nil
	retry, err = h.runDurableCommandCore(t.Context(), core, run)

	require.NoError(t, err)
	assert.False(t, retry, "the refusal landed, so the delivery is done")
	body := requireComment(t, comments, "re-driven check claim refusal")
	assert.Contains(t, body, "still shows the deployment drift found at review time")
	assert.Equal(t, events.recorded[0], body, "the re-drive posts the recorded refusal")
	assert.Empty(t, comments, "the refusal is posted once")
	assert.Empty(t, st.checks.upserts, "the refused claim writes no check row")
	assert.Empty(t, st.applyComment.upserts, "no progress comment follows the refusal")
}
