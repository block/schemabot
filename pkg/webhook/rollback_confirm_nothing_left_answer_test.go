package webhook

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/storage"
)

// A durable rollback-confirm whose pinned rollback plan has nothing left to
// roll back releases the pinned lock and answers that the database is already
// rolled back. When GitHub fails to take that answer, the delivery stays
// retryable and the answer is recorded on it, whether the release dropped the
// lock or found it already released or replaced. Before the re-drive another
// rollback command for the same PR takes a newer lock. Running the command again
// would answer from that lock, so the re-drive posts the recorded answer
// instead, once, and releases nothing, which leaves the newer lock in place
// (AV-7).
func TestRollbackConfirmNothingLeftAnswerIsPostedAsRecordedOnReDrive(t *testing.T) {
	for name, releaseNoOp := range map[string]bool{
		"the release dropped the pinned lock":              false,
		"the pinned lock was already released or replaced": true,
	} {
		t.Run(name, func(t *testing.T) {
			client, mux := setupGitHubServer(t)
			posts := &atomic.Int32{}
			comments := make(chan string, 4)
			mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", failingCommentPoster(t, comments, posts, http.StatusServiceUnavailable, 1))
			lockStore := &rollbackConfirmTestLockStore{locks: []*storage.Lock{pinnedRollbackLock()}, releaseNoOp: releaseNoOp}
			events := &answerRecordingEvents{}
			st := &recordingRollbackStorage{Storage: pinnedRollbackStorage(lockStore, emptyPinnedRollbackPlan()), events: events}
			h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))
			command := durableRollbackConfirmCommand()
			command.Delivery = &storage.WebhookEvent{ID: 7, DeliveryID: "delivery-1", LeaseToken: "token-7"}
			command.DeliveryID = command.Delivery.DeliveryID
			core := func(ctx context.Context, h *Handler, c durableCommand) (bool, error) {
				return h.rollbackConfirmCommandCore(ctx, c.repo, c.pr, "staging", c.installationID, c.requestedBy, c.result)
			}
			run := durableCommand{repo: "octocat/hello-world", pr: 1, installationID: 12345, requestedBy: "testuser", result: command}

			retry, err := h.runDurableCommandCore(t.Context(), core, run)

			require.ErrorIs(t, err, errAnswerNotPosted)
			require.True(t, retry, "an answer GitHub failed to take keeps the delivery retryable")
			require.Len(t, events.recorded, 1, "the answer is recorded before its first post")
			assert.Equal(t, 1, lockStore.releaseCalls)
			assert.Empty(t, comments)

			newerLock := pinnedRollbackLock()
			newerLock.PendingPlanID = "rollback:rbplan-2"
			lockStore.locks = []*storage.Lock{newerLock}
			retry, err = h.runDurableCommandCore(t.Context(), core, run)

			require.NoError(t, err)
			assert.False(t, retry, "the answer landed, so the delivery is done")
			body := requireComment(t, comments, "re-driven nothing-left answer")
			assert.Contains(t, body, "Already Rolled Back")
			assert.Equal(t, events.recorded[0], body, "the re-drive posts the recorded answer")
			assert.Empty(t, comments, "the answer is posted once")
			assert.Equal(t, 1, lockStore.releaseCalls, "the re-drive releases no lock")
			assert.Equal(t, []*storage.Lock{newerLock}, lockStore.locks, "the newer lock survives")
		})
	}
}
