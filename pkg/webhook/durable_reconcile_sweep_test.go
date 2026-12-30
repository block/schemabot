package webhook

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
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

// A command whose driver is hard-killed on every attempt before it records any
// progress is swept to failed by the reconciler. The command may have finished,
// so the PR is told, exactly once, that its outcome is unknown and where to
// look, and a later sweep that finds nothing left to terminate posts nothing
// more.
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
	assert.Contains(t, bodies[0], "Apply Outcome Unknown")
	assert.Contains(t, bodies[0], sweptCommandOutcomeUnknownMessage)
	assert.NotContains(t, bodies[0], "Failed", "the sweep cannot know the command failed")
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

// sweepPlanStore, sweepLockStore, and sweepApplyStore serve the plan, lock,
// and applies a swept apply command's recorded pin leads to.
type sweepPlanStore struct {
	storage.PlanStore
	plan *storage.Plan
}

func (s *sweepPlanStore) Get(_ context.Context, planIdentifier string) (*storage.Plan, error) {
	if s.plan == nil || s.plan.PlanIdentifier != planIdentifier {
		return nil, nil
	}
	return s.plan, nil
}

type sweepLockStore struct {
	storage.LockStore
	lock *storage.Lock
}

func (s *sweepLockStore) Get(_ context.Context, database, _ string) (*storage.Lock, error) {
	if s.lock == nil || s.lock.DatabaseName != database {
		return nil, nil
	}
	return s.lock, nil
}

type sweepApplyStore struct {
	storage.ApplyStore
	applies map[string][]*storage.Apply
	byPlan  map[int64]*storage.Apply
}

func (s *sweepApplyStore) GetByLockAndPendingPlan(_ context.Context, _ int64, pendingPlanID string) ([]*storage.Apply, error) {
	return s.applies[pendingPlanID], nil
}

func (s *sweepApplyStore) GetByPlan(_ context.Context, planID int64) (*storage.Apply, error) {
	return s.byPlan[planID], nil
}

// sweepPlanRowID is the storage ID of plan-1 in newSweepAnswerHandler.
const sweepPlanRowID = 11

// newSweepAnswerHandler builds a reconciler whose storage holds plan-1 for
// database orders under a lock, the applies given for that pin, and ran as
// the apply stored against plan-1 itself, as a rollback-confirm's is.
func newSweepAnswerHandler(t *testing.T, store storage.WebhookEventStore, applies []*storage.Apply, ran *storage.Apply) (*Handler, *prCommentCapture) {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	ghc, mux := setupGitHubServer(t)
	st := &durableWebhookTestStorage{
		webhookEvents: store,
		settings:      newMemorySettingsStore(),
		plans:         &sweepPlanStore{plan: &storage.Plan{ID: sweepPlanRowID, PlanIdentifier: "plan-1", Database: "orders", DatabaseType: storage.DatabaseTypeMySQL}},
		locks:         &sweepLockStore{lock: &storage.Lock{ID: 5, DatabaseName: "orders", Owner: "octocat/hello-world#7", PendingPlanID: "plan-1"}},
		applies:       &sweepApplyStore{applies: map[string][]*storage.Apply{"plan-1": applies}, byPlan: map[int64]*storage.Apply{sweepPlanRowID: ran}},
	}
	service := api.New(st, &api.ServerConfig{}, nil, logger)
	h := NewHandler(service, &fakeClientFactory{client: ghclient.NewInstallationClient(ghc, logger)}, nil, logger,
		WithDurableWebhookDispatch(), WithWebhookReconciler(), WithInsecureSkipSignatureVerification())
	h.webhookReconcileScanClaim = 0
	capture := &prCommentCapture{}
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/7/comments", capture.handler(t))
	return h, capture
}

// A swept command's recorded progress decides what the PR is told. The sweep
// cannot see what the command did, so it stays silent when the PR already shows
// the command's answer or the apply it started, says nothing ran only when
// storage shows the apply was never created, and otherwise says the outcome is
// unknown rather than claiming a failure.
func TestWebhookReconcilerAnswersSweptCommandByItsRecordedProgress(t *testing.T) {
	at := time.Now().Add(-2 * time.Minute)
	pin := storage.WebhookCommandPlan{PlanID: "plan-1", LockOwner: "octocat/hello-world#7"}
	storedApply := []*storage.Apply{{ApplyIdentifier: "apply-1"}}
	rollback := "schemabot rollback apply_abc123 -e staging"
	tests := []struct {
		name     string
		command  string
		progress *storage.WebhookCommandProgress
		answer   string
		applies  []*storage.Apply
		ran      *storage.Apply
		want     string
		// heading names the command in the answer's heading; empty is Apply.
		heading string
	}{
		// A row an earlier release wrote reads with an unknown kind and no
		// hand-over. The posted comment may be a pending confirmation that is
		// still confirmable, so the sweep does not say nothing ran.
		{
			name:     "an apply plan comment of unknown kind posted on the PR whose apply was never created",
			progress: &storage.WebhookCommandProgress{WebhookCommandPlan: pin, CommentPostingAt: &at, CommentPostedAt: &at, CommentID: 42},
			want:     sweptCommandOutcomeUnknownMessage,
		},
		{
			name:     "a rollback plan comment of unknown kind posted on the PR whose rollback never ran",
			command:  rollback,
			progress: &storage.WebhookCommandProgress{WebhookCommandPlan: pin, CommentPostingAt: &at, CommentPostedAt: &at, CommentID: 42},
			want:     sweptCommandOutcomeUnknownMessage,
			heading:  "Rollback",
		},
		{
			name:     "a rollback plan comment of unknown kind whose rollback-confirm created its apply",
			command:  rollback,
			progress: &storage.WebhookCommandProgress{WebhookCommandPlan: pin, CommentPostingAt: &at},
			ran:      &storage.Apply{ApplyIdentifier: "apply-rollback-1"},
		},
		{
			name:   "an environment-order block recorded before its post",
			answer: "Apply Blocked: staging must finish first",
			want:   "Apply Blocked: staging must finish first",
		},
		{
			name:     "an automatic apply announced on the PR whose apply was never created",
			progress: &storage.WebhookCommandProgress{WebhookCommandPlan: pin, CommentPostingAt: &at, CommentPostedAt: &at, CommentID: 42, CommentKind: storage.WebhookCommandCommentAutomaticApply},
			want:     sweptApplyNeverStartedMessage,
		},
		{
			name:     "an automatic apply announced on the PR whose apply was created",
			progress: &storage.WebhookCommandProgress{WebhookCommandPlan: pin, CommentPostingAt: &at, CommentPostedAt: &at, CommentID: 42, CommentKind: storage.WebhookCommandCommentAutomaticApply, HandedOverAt: &at},
			applies:  storedApply,
		},
		{
			name:     "a hand-over whose announcement post never completed and whose apply was created",
			progress: &storage.WebhookCommandProgress{WebhookCommandPlan: pin, CommentPostingAt: &at, CommentKind: storage.WebhookCommandCommentAutomaticApply, HandedOverAt: &at},
			applies:  storedApply,
		},
		{
			name:     "a hand-over whose apply was never created",
			progress: &storage.WebhookCommandProgress{WebhookCommandPlan: pin, CommentPostingAt: &at, CommentKind: storage.WebhookCommandCommentAutomaticApply, HandedOverAt: &at},
			want:     sweptApplyNeverStartedMessage,
		},
		{
			name:     "a pending confirmation whose post never completed",
			progress: &storage.WebhookCommandProgress{WebhookCommandPlan: pin, CommentPostingAt: &at, CommentKind: storage.WebhookCommandCommentPendingConfirmation},
			want:     sweptCommandOutcomeUnknownMessage,
		},
		{
			name:     "a pending confirmation posted on the PR",
			progress: &storage.WebhookCommandProgress{WebhookCommandPlan: pin, CommentPostingAt: &at, CommentPostedAt: &at, CommentID: 42, CommentKind: storage.WebhookCommandCommentPendingConfirmation},
		},
		{
			name:     "a pending confirmation posted and then handed over whose apply was never created",
			progress: &storage.WebhookCommandProgress{WebhookCommandPlan: pin, CommentPostingAt: &at, CommentPostedAt: &at, CommentID: 42, CommentKind: storage.WebhookCommandCommentPendingConfirmation, HandedOverAt: &at},
			want:     sweptApplyNeverStartedMessage,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := newRecordingWebhookEventStore()
			command := cmp.Or(tt.command, "schemabot apply -e staging")
			event := stuckIssueCommentEvent("delivery-swept", command)
			event.CommandProgress = tt.progress
			event.CommandAnswer = tt.answer
			_, err := store.Create(t.Context(), event)
			require.NoError(t, err)
			h, capture := newSweepAnswerHandler(t, store, tt.applies, tt.ran)

			h.reconcileWebhookInbox(t.Context())

			bodies, attempts := capture.snapshot()
			if tt.want == "" {
				assert.Zero(t, attempts, "the PR already shows the command's answer")
				return
			}
			require.Len(t, bodies, 1)
			assert.Contains(t, bodies[0], tt.want)
			switch tt.want {
			case tt.answer:
				assert.Equal(t, tt.answer, bodies[0], "the recorded answer is posted as it is")
			case sweptApplyNeverStartedMessage:
				assert.Contains(t, bodies[0], "Apply Failed")
			default:
				assert.Contains(t, bodies[0], cmp.Or(tt.heading, "Apply")+" Outcome Unknown")
			}
		})
	}
}

// partialSweepStore fails its sweep part-way: it terminates the stuck rows but
// reports an error alongside them, as a store whose update of a later row
// failed does.
type partialSweepStore struct {
	*recordingWebhookEventStore
}

func (s partialSweepStore) TerminateStuckProcessing(ctx context.Context, reason string) ([]*storage.WebhookEvent, error) {
	terminated, err := s.recordingWebhookEventStore.TerminateStuckProcessing(ctx, reason)
	if err != nil {
		return terminated, err
	}
	return terminated, errors.New("terminate stuck processing webhook event 9: connection reset")
}

// A sweep that fails part-way still answers the rows it already moved: they
// are failed in storage, so no later sweep returns them again.
func TestWebhookReconcilerAnswersRowsMovedBeforeTheSweepFailed(t *testing.T) {
	store := partialSweepStore{newRecordingWebhookEventStore()}
	_, err := store.Create(t.Context(), stuckIssueCommentEvent("delivery-moved", "schemabot unlock"))
	require.NoError(t, err)
	h, mux := newReconcileTestHandler(t, store, nil)
	capture := &prCommentCapture{}
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/7/comments", capture.handler(t))

	h.reconcileWebhookInbox(t.Context())

	bodies, _ := capture.snapshot()
	require.Len(t, bodies, 1, "the row moved before the error is answered")
	assert.Contains(t, bodies[0], sweptCommandOutcomeUnknownMessage)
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
