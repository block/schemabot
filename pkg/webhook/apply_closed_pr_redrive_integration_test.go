//go:build integration

package webhook

import (
	"context"
	"database/sql"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/action"
)

// closedAfterPinStorage serves closedAfterPinLocks as the lock store.
type closedAfterPinStorage struct {
	storage.Storage
	locks *closedAfterPinLocks
}

func (s *closedAfterPinStorage) Locks() storage.LockStore { return s.locks }

// closedAfterPinLocks delegates to the real lock store. afterPin, when set,
// runs once after a command pins its plan on the lock.
type closedAfterPinLocks struct {
	storage.LockStore
	afterPin func()
}

func (s *closedAfterPinLocks) AcquireIfPendingPlanID(ctx context.Context, lock *storage.Lock, observed string) error {
	if err := s.LockStore.AcquireIfPendingPlanID(ctx, lock, observed); err != nil {
		return err
	}
	if hook := s.afterPin; hook != nil {
		s.afterPin = nil
		hook()
	}
	return nil
}

// closedPRRedrive is one durable delivery of "schemabot apply -e staging" on
// a PR that closes once the apply pins its plan. GitHub answers the first
// comment posted after the pin with a 503.
type closedPRRedrive struct {
	*prPlanDriftFixture
	h      *Handler
	events storage.WebhookEventStore
	// refuseNextPost is set while the next comment post is to be refused.
	refuseNextPost *atomic.Bool
}

// newClosedPRRedrive queues the apply on a fresh inbox. When pause is set, the
// PR is planned and the database is changed outside SchemaBot first, so the
// apply pauses for apply-confirm instead of running at once.
func newClosedPRRedrive(t *testing.T, dbName string, pause bool) *closedPRRedrive {
	t.Helper()
	locks := &closedAfterPinLocks{}
	r := &closedPRRedrive{refuseNextPost: &atomic.Bool{}}
	r.prPlanDriftFixture = newPRPlanDriftFixtureWithStorage(t, dbName, func(st storage.Storage) storage.Storage {
		locks.LockStore = st.Locks()
		return &closedAfterPinStorage{Storage: st, locks: locks}
	})
	if pause {
		r.run("schemabot plan -e staging", "the PR's plan comment")
		r.changeTargetOutsideSchemaBot(t)
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		isCommentPost := req.Method == http.MethodPost && req.URL.Path == "/repos/octocat/hello-world/issues/1/comments"
		if isCommentPost && r.refuseNextPost.CompareAndSwap(true, false) {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		r.mux.ServeHTTP(w, req)
	}))
	t.Cleanup(server.Close)
	r.h = newE2EHandler(t, r.svc, newFakeGitHubClient(t, server.URL))
	locks.afterPin = func() {
		r.result.PRState.Store(new("closed"))
		r.refuseNextPost.Store(true)
	}

	// The inbox is shared across this package's tests, so leftover rows
	// would otherwise be claimed ahead of this delivery.
	schemabot, err := sql.Open("block-mysql", e2eSchemabotDSN)
	require.NoError(t, err)
	t.Cleanup(func() { utils.CloseAndLog(schemabot) })
	_, err = schemabot.ExecContext(t.Context(), "DELETE FROM webhook_events")
	require.NoError(t, err)
	r.events = r.svc.Storage().WebhookEvents()
	event := durableIssueCommentEvent("schemabot apply -e staging")
	event.DeliveryID = "closed-pr-redrive-" + dbName
	inserted, err := r.events.Create(t.Context(), event)
	require.NoError(t, err)
	require.True(t, inserted)
	return r
}

func (r *closedPRRedrive) claim(t *testing.T) *storage.WebhookEvent {
	t.Helper()
	claimed, err := r.events.FindNext(t.Context(), "closed-pr-redrive/webhook-driver-0", time.Minute)
	require.NoError(t, err)
	require.NotNil(t, claimed)
	return claimed
}

func (r *closedPRRedrive) attempt(t *testing.T, claimed *storage.WebhookEvent) (bool, error) {
	t.Helper()
	return r.h.runDurableCommandCore(t.Context(), func(ctx context.Context, h *Handler, c durableCommand) (bool, error) {
		return h.applyCommandCore(ctx, c.repo, c.pr, "staging", "", c.installationID, c.requestedBy, c.result)
	}, durableCommand{
		repo: "octocat/hello-world", pr: 1, installationID: 12345, requestedBy: "testuser",
		result: CommandResult{Action: action.Apply, Environment: "staging", CommentID: 42,
			DeliveryID: claimed.DeliveryID, Delivery: claimed, RequestedAt: time.Now(), SuppressRetryComments: true},
	})
}

// An automatic apply passes the ready-to-apply gate and pins its plan, and
// then the PR is closed before the apply stores its check state. The apply
// answers that the PR is closed, and GitHub answers that post with a 503. The
// author reopens the PR before the durable driver retries. The first attempt
// recorded its answer on the delivery, so the retry posts that answer and
// starts no apply: nobody ran the command on the reopened PR (AZ-15, AV-7).
// The apply stops at two places, depending on whether it runs at once or
// pauses for apply-confirm because the database changed since the plan the
// PR showed, and each must record the answer.
func TestE2EApplyStoppedOnAClosedPRDoesNotApplyOnRedrive(t *testing.T) {
	for _, tc := range []struct {
		name   string
		dbName string
		pause  bool
	}{
		{name: "automatic apply", dbName: "closed_pr_redrive_apply"},
		{name: "paused automatic apply", dbName: "closed_pr_redrive_pause", pause: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newClosedPRRedrive(t, tc.dbName, tc.pause)

			first := r.claim(t)
			retry, err := r.attempt(t, first)
			require.ErrorIs(t, err, errAnswerNotPosted)
			require.True(t, retry, "an answer GitHub did not take is re-driven")
			require.False(t, r.refuseNextPost.Load(), "the closed PR's answer was posted and refused")
			lock, err := r.svc.Storage().Locks().Get(t.Context(), tc.dbName, "mysql")
			require.NoError(t, err)
			require.Nil(t, lock, "nothing ran, so the lock the plan pinned is released")

			r.result.PRState.Store(new("open"))
			require.NoError(t, r.events.Release(t.Context(), first.ID, first.LeaseToken))
			second := r.claim(t)
			require.NotEmpty(t, second.CommandAnswer, "the first attempt recorded its answer on the delivery")
			retry, err = r.attempt(t, second)
			require.NoError(t, err)
			assert.False(t, retry)

			assert.Empty(t, appliesForDatabase(t, r.svc, tc.dbName), "the retry of a refused apply started an apply on the reopened PR")
			assert.Equal(t, second.CommandAnswer, awaitCommentContaining(t, r.result, "Apply Blocked: PR Is Closed"),
				"the retry posts the answer the first attempt recorded")
		})
	}
}
