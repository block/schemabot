//go:build integration

// Re-drives of a durable rollback delivery resume from what the earlier
// attempt recorded instead of planning again.

package webhook

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	gh "github.com/google/go-github/v86/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/spirit/pkg/utils"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/action"
)

const rollbackRedriveOwner = "octocat/hello-world#1"

// rollbackRedriveStorage serves rollbackRedriveEvents as the webhook event
// store, so a test can stop or displace an attempt between its writes.
type rollbackRedriveStorage struct {
	storage.Storage
	events *rollbackRedriveEvents
}

func (s *rollbackRedriveStorage) WebhookEvents() storage.WebhookEventStore { return s.events }

// rollbackRedriveEvents delegates to the real inbox store. afterRecordPlan,
// when set, runs once after a plan is recorded. stopAfterPostingMark, when
// set, makes the next posting mark report a lost lease after the mark is
// written, which leaves the row as an attempt that stopped before its post
// leaves it, and keeps that attempt from posting.
type rollbackRedriveEvents struct {
	storage.WebhookEventStore
	afterRecordPlan      func(ctx context.Context)
	stopAfterPostingMark bool
}

func (s *rollbackRedriveEvents) RecordCommandPlan(ctx context.Context, id int64, leaseToken string, plan storage.WebhookCommandPlan) error {
	if err := s.WebhookEventStore.RecordCommandPlan(ctx, id, leaseToken, plan); err != nil {
		return err
	}
	if hook := s.afterRecordPlan; hook != nil {
		s.afterRecordPlan = nil
		hook(ctx)
	}
	return nil
}

func (s *rollbackRedriveEvents) MarkCommandCommentPosting(ctx context.Context, id int64, leaseToken string, kind storage.WebhookCommandCommentKind) error {
	if err := s.WebhookEventStore.MarkCommandCommentPosting(ctx, id, leaseToken, kind); err != nil {
		return err
	}
	if s.stopAfterPostingMark {
		s.stopAfterPostingMark = false
		return storage.ErrWebhookEventLeaseLost
	}
	return nil
}

// rollbackRedriveFixture is a completed apply for PR octocat/hello-world#1
// that a durable rollback delivery rolls back, with the delivery's inbox row
// and the handler that drives it.
type rollbackRedriveFixture struct {
	svc        *api.Service
	h          *Handler
	result     *planFlowResult
	events     *rollbackRedriveEvents
	schemabot  *sql.DB
	dbName     string
	applyID    string
	deliveryID string
}

func newRollbackRedriveFixture(t *testing.T, dbName string) *rollbackRedriveFixture {
	t.Helper()
	f := &rollbackRedriveFixture{dbName: dbName, deliveryID: "delivery-" + dbName, events: &rollbackRedriveEvents{}}
	f.svc = setupE2EServiceWithStorage(t, dbName, func(st storage.Storage) storage.Storage {
		f.events.WebhookEventStore = st.WebhookEvents()
		return &rollbackRedriveStorage{Storage: st, events: f.events}
	})
	sourceApplyID := seedCompletedIndexApply(t, f.svc, dbName)
	source, err := f.svc.Storage().Applies().Get(t.Context(), sourceApplyID)
	require.NoError(t, err)
	require.NotNil(t, source)
	f.applyID = source.ApplyIdentifier

	// The inbox is shared across this package's tests, so leftover rows from
	// earlier tests would otherwise be claimed ahead of this test's delivery.
	f.schemabot, err = sql.Open("block-mysql", e2eSchemabotDSN)
	require.NoError(t, err)
	t.Cleanup(func() { utils.CloseAndLog(f.schemabot) })
	_, err = f.schemabot.ExecContext(t.Context(), "DELETE FROM webhook_events")
	require.NoError(t, err)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")
	f.result = setupFakeGitHubForPlan(t, mux, map[string]string{
		"users.sql": rollbackTestSchemaWithIndex,
	}, fmt.Sprintf("database: %s\ntype: mysql\n", dbName), dbName)
	f.h = newE2EHandler(t, f.svc, client)
	return f
}

// claim stores the rollback delivery and claims it, as the durable driver
// does before its first attempt.
func (f *rollbackRedriveFixture) claim(t *testing.T) *storage.WebhookEvent {
	t.Helper()
	event := durableIssueCommentEvent(fmt.Sprintf("schemabot rollback %s -e staging", f.applyID))
	event.DeliveryID = f.deliveryID
	inserted, err := f.events.Create(t.Context(), event)
	require.NoError(t, err)
	require.True(t, inserted)
	return f.claimNext(t)
}

// redrive hands the delivery back to the inbox and claims it again, as a
// driver does after the attempt holding claimed lost its lease.
func (f *rollbackRedriveFixture) redrive(t *testing.T, claimed *storage.WebhookEvent) *storage.WebhookEvent {
	t.Helper()
	require.NoError(t, f.events.Release(t.Context(), claimed.ID, claimed.LeaseToken))
	return f.claimNext(t)
}

func (f *rollbackRedriveFixture) claimNext(t *testing.T) *storage.WebhookEvent {
	t.Helper()
	claimed, err := f.events.FindNext(t.Context(), "rollback-redrive/webhook-driver-0", time.Minute)
	require.NoError(t, err)
	require.NotNil(t, claimed)
	require.Equal(t, f.deliveryID, claimed.DeliveryID)
	return claimed
}

// rollback runs one attempt of the rollback command from the claimed delivery.
func (f *rollbackRedriveFixture) rollback(t *testing.T, claimed *storage.WebhookEvent) (bool, error) {
	t.Helper()
	return f.h.rollbackCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "testuser", CommandResult{
		Action:                action.Rollback,
		ApplyID:               f.applyID,
		Environment:           "staging",
		SuppressRetryComments: true,
		DeliveryID:            claimed.DeliveryID,
		Delivery:              claimed,
	})
}

// firstAttemptPosts runs a first attempt that pins and posts its plan, and
// returns the delivery as that attempt left it and the posted comment.
func (f *rollbackRedriveFixture) firstAttemptPosts(t *testing.T) (*storage.WebhookEvent, string) {
	t.Helper()
	claimed := f.claim(t)
	retry, err := f.rollback(t, claimed)
	require.NoError(t, err)
	require.False(t, retry)
	return claimed, awaitCommentContaining(t, f.result, "Rollback Plan")
}

// withoutRequestTime drops the line that dates a comment, so two renderings
// of one plan made at different times compare equal.
func withoutRequestTime(body string) string {
	lines := strings.Split(body, "\n")
	kept := lines[:0]
	for _, line := range lines {
		if !strings.HasPrefix(line, "*Requested by ") {
			kept = append(kept, line)
		}
	}
	return strings.Join(kept, "\n")
}

func (f *rollbackRedriveFixture) lock(t *testing.T) *storage.Lock {
	t.Helper()
	lock, err := f.svc.Storage().Locks().Get(t.Context(), f.dbName, "mysql")
	require.NoError(t, err)
	return lock
}

func (f *rollbackRedriveFixture) progress(t *testing.T) *storage.WebhookCommandProgress {
	t.Helper()
	event, err := f.events.GetByDeliveryID(t.Context(), storage.ProviderGitHub, f.deliveryID)
	require.NoError(t, err)
	require.NotNil(t, event)
	return event.CommandProgress
}

func (f *rollbackRedriveFixture) storedPlans(t *testing.T) int {
	t.Helper()
	var n int
	require.NoError(t, f.schemabot.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM plans WHERE database_name = ?", f.dbName).Scan(&n))
	return n
}

// postedPlanComments counts the rollback plan comments GitHub accepted.
func (f *rollbackRedriveFixture) postedPlanComments() int {
	f.result.postedMu.Lock()
	defer f.result.postedMu.Unlock()
	n := 0
	for _, c := range f.result.postedComments {
		if strings.Contains(c.Body, "## Schema Rollback Plan") {
			n++
		}
	}
	return n
}

// A driver loses its lease after the rollback posted its plan comment but
// before the delivery was marked complete. The re-drive finds the plan
// recorded as posted and the lock still pinning it: it plans nothing, posts
// nothing, and completes.
func TestE2ERollbackRedriveAfterThePlanCommentPostedCompletesSilently(t *testing.T) {
	f := newRollbackRedriveFixture(t, "webhook_rb_redrive_posted")
	first, posted := f.firstAttemptPosts(t)
	progress := f.progress(t)
	require.NotNil(t, progress)
	require.NotNil(t, progress.CommentPostedAt, "the first attempt records its post")
	assert.Equal(t, int64(99), progress.CommentID)
	assert.Equal(t, storage.WebhookCommandCommentPendingConfirmation, progress.CommentKind,
		"the post is recorded as a confirmation still to be answered")
	plans := f.storedPlans(t)

	// A re-drive that has to post the plan again renders it from storage,
	// and that rendering reads as the first post did.
	source, err := f.svc.Storage().Applies().GetByApplyIdentifier(t.Context(), f.applyID)
	require.NoError(t, err)
	plan, err := f.svc.Storage().Plans().Get(t.Context(), progress.PlanID)
	require.NoError(t, err)
	rebuilt, err := f.h.storedRollbackPlanComment(t.Context(), source, plan, "testuser")
	require.NoError(t, err)
	assert.Equal(t, withoutRequestTime(posted), withoutRequestTime(f.h.renderPRComment("octocat/hello-world", 1, "", rebuilt)))

	retry, err := f.rollback(t, f.redrive(t, first))
	require.NoError(t, err)
	assert.False(t, retry)

	assert.Equal(t, plans, f.storedPlans(t), "the re-drive stores no second rollback plan")
	assert.Equal(t, 1, f.postedPlanComments(), "the re-drive posts nothing")
	assert.Empty(t, f.result.comments)
	lock := f.lock(t)
	require.NotNil(t, lock)
	assert.Equal(t, rollbackPendingPlanID(progress.PlanID), lock.PendingPlanID, "the re-drive leaves the pin as it is")
}

// The operator unlocks the database after the rollback plan was posted, and
// the delivery is re-driven. The re-drive does not take the lock again: it
// tells the PR the plan is out of date and how to make a fresh one.
func TestE2ERollbackRedriveAfterAnUnlockAnswersOutOfDate(t *testing.T) {
	f := newRollbackRedriveFixture(t, "webhook_rb_redrive_unlocked")
	first, _ := f.firstAttemptPosts(t)
	require.NoError(t, f.svc.Storage().Locks().Release(t.Context(), f.dbName, "mysql", rollbackRedriveOwner))

	retry, err := f.rollback(t, f.redrive(t, first))
	require.NoError(t, err)
	assert.False(t, retry)

	body := awaitCommentContaining(t, f.result, "no longer the pending rollback")
	assert.Contains(t, body, fmt.Sprintf("The rollback plan this command made for `%s` in `staging` is no longer the pending rollback: "+
		"the lock was released or another command pinned another plan. Nothing was changed. "+
		"Comment `schemabot rollback %s -e staging` to make a fresh rollback plan.", f.dbName, f.applyID))
	assert.Nil(t, f.lock(t), "the re-drive must not take the lock the operator released")
	assert.Equal(t, 1, f.postedPlanComments(), "the re-drive posts no plan")
}

// A newer rollback command for the same PR pins its own plan after this
// delivery posted its plan, and this delivery is re-driven. The re-drive
// leaves the newer pin alone and answers that its own plan is out of date.
func TestE2ERollbackRedriveAfterANewerPinAnswersOutOfDate(t *testing.T) {
	f := newRollbackRedriveFixture(t, "webhook_rb_redrive_newer_pin")
	first, _ := f.firstAttemptPosts(t)
	newerPin := rollbackPendingPlanID("plan-newer-rollback")
	require.NoError(t, f.svc.Storage().Locks().Acquire(t.Context(), &storage.Lock{
		DatabaseName: f.dbName, DatabaseType: "mysql", Owner: rollbackRedriveOwner,
		Repository: "octocat/hello-world", PullRequest: 1, PendingPlanID: newerPin,
	}))

	retry, err := f.rollback(t, f.redrive(t, first))
	require.NoError(t, err)
	assert.False(t, retry)

	awaitCommentContaining(t, f.result, "no longer the pending rollback")
	lock := f.lock(t)
	require.NotNil(t, lock)
	assert.Equal(t, newerPin, lock.PendingPlanID, "the newer pin is left as it is")
	assert.Equal(t, 1, f.postedPlanComments(), "the re-drive posts no plan")
}

// rollback-confirm starts the rollback this delivery planned, and then the
// delivery is re-driven. The re-drive leaves the lock and its pin as they
// are, posts nothing, and a later rollback-confirm still finds the rollback
// apply the pin produced instead of starting another.
func TestE2ERollbackRedriveAfterRollbackConfirmLeavesThePinAlone(t *testing.T) {
	f := newRollbackRedriveFixture(t, "webhook_rb_redrive_confirmed")
	first, _ := f.firstAttemptPosts(t)
	confirm := CommandResult{Action: action.RollbackConfirm, Environment: "staging", AllowUnsafe: true}
	retry, err := f.h.rollbackConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", 12345, "testuser", confirm)
	require.NoError(t, err)
	require.False(t, retry)
	rollbackApply := requireSingleRollbackApply(t, f.svc, f.dbName)
	pinBefore := f.lock(t)
	require.NotNil(t, pinBefore)

	retry, err = f.rollback(t, f.redrive(t, first))
	require.NoError(t, err)
	assert.False(t, retry)

	pinAfter := f.lock(t)
	require.NotNil(t, pinAfter)
	assert.Equal(t, pinBefore.PendingPlanID, pinAfter.PendingPlanID, "the re-drive leaves the confirmed pin as it is")
	assert.Equal(t, 1, f.postedPlanComments(), "the re-drive posts no plan")

	retry, err = f.h.rollbackConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", 12345, "testuser", confirm)
	require.NoError(t, err)
	assert.False(t, retry)
	awaitCommentContaining(t, f.result, "## Rollback Already")
	assert.Equal(t, rollbackApply.ID, requireSingleRollbackApply(t, f.svc, f.dbName).ID, "the confirm guard still recognises the running rollback")
}

// An attempt stops after it recorded that it was posting the plan comment and
// before the post reached GitHub, as a crash would leave it. The re-drive
// cannot tell whether the comment landed, so it posts the pinned plan again
// from storage, once, without planning again or changing the pin.
func TestE2ERollbackRedriveAfterAnUnfinishedPostPostsThePinnedPlanOnce(t *testing.T) {
	f := newRollbackRedriveFixture(t, "webhook_rb_redrive_unposted")
	f.events.stopAfterPostingMark = true
	first := f.claim(t)
	retry, err := f.rollback(t, first)
	require.ErrorIs(t, err, storage.ErrWebhookEventLeaseLost)
	assert.True(t, retry)
	assert.Zero(t, f.postedPlanComments(), "the stopped attempt posts nothing")
	progress := f.progress(t)
	require.NotNil(t, progress)
	require.NotNil(t, progress.CommentPostingAt)
	require.Nil(t, progress.CommentPostedAt)
	plans := f.storedPlans(t)

	retry, err = f.rollback(t, f.redrive(t, first))
	require.NoError(t, err)
	assert.False(t, retry)

	body := awaitCommentContaining(t, f.result, "## Schema Rollback Plan")
	assert.Contains(t, body, "DROP INDEX `idx_name`")
	assert.Contains(t, body, "1 unsafe change detected", "the unsafe change the confirm gates on is disclosed")
	assert.Contains(t, body, "schemabot rollback-confirm -e staging")
	assert.Equal(t, 1, f.postedPlanComments(), "the pinned plan is posted once")
	assert.Equal(t, plans, f.storedPlans(t), "the re-drive stores no second rollback plan")
	lock := f.lock(t)
	require.NotNil(t, lock)
	assert.Equal(t, rollbackPendingPlanID(progress.PlanID), lock.PendingPlanID)
	posted := f.progress(t)
	require.NotNil(t, posted)
	assert.NotNil(t, posted.CommentPostedAt, "the re-drive records its post")
}

// A driver is displaced after its attempt pinned and recorded the rollback
// plan: another driver claims the delivery. The displaced attempt finds its
// lease gone when it tries to record the post, so it posts nothing and leaves
// the pin for the attempt that holds the delivery, which posts the pinned plan.
func TestE2ERollbackAttemptWithAStaleLeaseCannotPostThePlan(t *testing.T) {
	f := newRollbackRedriveFixture(t, "webhook_rb_redrive_stale_lease")
	first := f.claim(t)
	var second *storage.WebhookEvent
	f.events.afterRecordPlan = func(context.Context) { second = f.redrive(t, first) }

	retry, err := f.rollback(t, first)
	require.ErrorIs(t, err, storage.ErrWebhookEventLeaseLost)
	assert.True(t, retry)
	assert.Zero(t, f.postedPlanComments(), "an attempt whose lease is gone posts nothing")
	require.NotNil(t, second)
	require.NotNil(t, second.CommandProgress, "the new claim reads the plan the displaced attempt recorded")
	lock := f.lock(t)
	require.NotNil(t, lock)
	assert.Equal(t, rollbackPendingPlanID(second.CommandProgress.PlanID), lock.PendingPlanID, "the displaced attempt leaves its recorded pin")

	retry, err = f.rollback(t, second)
	require.NoError(t, err)
	assert.False(t, retry)
	awaitCommentContaining(t, f.result, "## Schema Rollback Plan")
	assert.Equal(t, 1, f.postedPlanComments())
}
