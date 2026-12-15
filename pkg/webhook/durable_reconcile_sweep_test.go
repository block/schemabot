package webhook

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/storage"
)

// stuckIssueCommentEvent is a PR comment command left as a driver that was
// hard-killed on its final attempt leaves it: processing, at the attempt cap,
// with an expired lease.
func stuckIssueCommentEvent(deliveryID, comment string) *storage.WebhookEvent {
	leaseExpired := time.Now().Add(-time.Minute)
	event := durableIssueCommentEvent(comment)
	event.DeliveryID = deliveryID
	event.State = storage.WebhookEventProcessing
	event.Attempts = storage.MaxWebhookEventAttempts
	event.LeaseExpiresAt = &leaseExpired
	return event
}

// prCommentCapture records the comments a reconciler pass posts to the PR and
// answers each with the status chosen for its position, so a test can fail one
// post and let the others land.
type prCommentCapture struct {
	mu       sync.Mutex
	bodies   []string
	attempts int
	// failFirst is how many of the first posts GitHub refuses.
	failFirst int
}

func (c *prCommentCapture) handler(t *testing.T) http.HandlerFunc {
	t.Helper()
	return func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Body string `json:"body"`
		}
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		c.mu.Lock()
		c.attempts++
		refused := c.attempts <= c.failFirst
		if !refused {
			c.bodies = append(c.bodies, body.Body)
		}
		c.mu.Unlock()
		if refused {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusCreated)
		assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"id": 99}))
	}
}

func (c *prCommentCapture) snapshot() (bodies []string, attempts int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.bodies...), c.attempts
}

// A command whose driver is hard-killed on every attempt is swept to failed by
// the reconciler. The PR hears the same answer a command gets when it fails
// through its last attempt, exactly once, and a later sweep that finds nothing
// left to terminate posts nothing more.
func TestWebhookReconcilerAnswersSweptIssueCommentCommandOnce(t *testing.T) {
	store := newRecordingWebhookEventStore()
	_, err := store.Create(t.Context(), stuckIssueCommentEvent("delivery-stuck-apply", "schemabot apply -e staging"))
	require.NoError(t, err)
	h, mux := newReconcileTestHandler(t, store, nil)
	capture := &prCommentCapture{}
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/7/comments", capture.handler(t))

	h.reconcileWebhookInbox(t.Context())
	h.reconcileWebhookInbox(t.Context())

	got, err := store.GetByDeliveryID(t.Context(), storage.ProviderGitHub, "delivery-stuck-apply")
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, storage.WebhookEventFailed, got.State)
	bodies, _ := capture.snapshot()
	require.Len(t, bodies, 1, "the command gets one terminal answer however many sweeps run")
	assert.Contains(t, bodies[0], "Apply Failed")
	assert.Contains(t, bodies[0], unexpectedFailureMessage)
	assert.NotContains(t, bodies[0], errDurableCommandStuck.Error(), "the answer never renders the cause's own text")
}

// An apply command posted its plan comment and recorded it before its driver
// was hard-killed on the final attempt. The sweep terminates the row but posts
// no failure comment, since the PR already shows the command's answer.
func TestWebhookReconcilerDoesNotContradictSweptCommandsPostedAnswer(t *testing.T) {
	store := newRecordingWebhookEventStore()
	event := stuckIssueCommentEvent("delivery-stuck-answered", "schemabot apply -e staging")
	postedAt := time.Now().Add(-2 * time.Minute)
	event.CommandProgress = &storage.WebhookCommandProgress{
		WebhookCommandPlan: storage.WebhookCommandPlan{PlanID: "plan-1", LockOwner: "octocat/hello-world#7"},
		CommentPostingAt:   &postedAt,
		CommentPostedAt:    &postedAt,
		CommentID:          42,
		CommentKind:        storage.WebhookCommandCommentPendingConfirmation,
	}
	_, err := store.Create(t.Context(), event)
	require.NoError(t, err)
	h, mux := newReconcileTestHandler(t, store, nil)
	capture := &prCommentCapture{}
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/7/comments", capture.handler(t))

	h.reconcileWebhookInbox(t.Context())

	got, err := store.GetByDeliveryID(t.Context(), storage.ProviderGitHub, "delivery-stuck-answered")
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, storage.WebhookEventFailed, got.State)
	_, attempts := capture.snapshot()
	assert.Zero(t, attempts, "no failure comment is posted over the answer the PR already shows")
}

// A swept delivery that is not a PR comment command is terminated, logged, and
// counted, and the PR gets no comment.
func TestWebhookReconcilerDoesNotAnswerSweptNonCommandDelivery(t *testing.T) {
	store := newRecordingWebhookEventStore()
	leaseExpired := time.Now().Add(-time.Minute)
	_, err := store.Create(t.Context(), &storage.WebhookEvent{
		Provider:       storage.ProviderGitHub,
		DeliveryID:     "delivery-stuck-pr",
		Event:          "pull_request",
		Action:         "synchronize",
		Repository:     "octocat/hello-world",
		PullRequest:    7,
		HeadSHA:        "head-sha",
		TenantID:       "12345",
		State:          storage.WebhookEventProcessing,
		Attempts:       storage.MaxWebhookEventAttempts,
		LeaseExpiresAt: &leaseExpired,
		Payload:        []byte(`{}`),
	})
	require.NoError(t, err)
	h, mux := newReconcileTestHandler(t, store, nil)
	capture := &prCommentCapture{}
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/7/comments", capture.handler(t))

	h.reconcileWebhookInbox(t.Context())

	got, err := store.GetByDeliveryID(t.Context(), storage.ProviderGitHub, "delivery-stuck-pr")
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, storage.WebhookEventFailed, got.State)
	bodies, attempts := capture.snapshot()
	assert.Empty(t, bodies)
	assert.Zero(t, attempts, "no comment request is made for a delivery that is not a command")
}

// A terminal comment GitHub refuses never puts the swept row back and never
// stops the sweep from answering the rows after it.
func TestWebhookReconcilerSweepSurvivesRefusedTerminalComment(t *testing.T) {
	store := newRecordingWebhookEventStore()
	for _, deliveryID := range []string{"delivery-stuck-1", "delivery-stuck-2"} {
		_, err := store.Create(t.Context(), stuckIssueCommentEvent(deliveryID, "schemabot unlock"))
		require.NoError(t, err)
	}
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	h, mux := newReconcileTestHandlerWithLogger(t, logger, store, nil)
	capture := &prCommentCapture{failFirst: 1}
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/7/comments", capture.handler(t))

	h.reconcileWebhookInbox(t.Context())

	for _, deliveryID := range []string{"delivery-stuck-1", "delivery-stuck-2"} {
		got, err := store.GetByDeliveryID(t.Context(), storage.ProviderGitHub, deliveryID)
		require.NoError(t, err)
		require.NotNil(t, got)
		assert.Equal(t, storage.WebhookEventFailed, got.State, deliveryID)
	}
	bodies, attempts := capture.snapshot()
	assert.Len(t, bodies, 1, "the second row is answered after the first row's comment was refused")
	assert.GreaterOrEqual(t, attempts, 2)
	assert.Contains(t, logs.String(), "failed to post comment")
}
