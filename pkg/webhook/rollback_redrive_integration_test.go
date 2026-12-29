//go:build integration

// Re-drives of a durable rollback delivery resume from what the earlier
// attempt recorded instead of planning again.

package webhook

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/spirit/pkg/utils"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/action"
)

const rollbackRedriveOwner = "octocat/hello-world#1"

// rollbackRedriveStorage serves rollbackRedriveEvents as the webhook event
// store and rollbackRedriveLocks as the lock store, so a test can stop or
// displace an attempt between its writes.
type rollbackRedriveStorage struct {
	storage.Storage
	events *rollbackRedriveEvents
	locks  *rollbackRedriveLocks
}

func (s *rollbackRedriveStorage) WebhookEvents() storage.WebhookEventStore { return s.events }

func (s *rollbackRedriveStorage) Locks() storage.LockStore { return s.locks }

// rollbackRedriveLocks delegates to the real lock store. beforePin, when set,
// runs once before the command pins its plan, after it read the lock. getErr,
// when set, is returned once by Get in place of the read.
type rollbackRedriveLocks struct {
	storage.LockStore
	beforePin func(ctx context.Context)
	getErr    error
}

func (s *rollbackRedriveLocks) Get(ctx context.Context, database, dbType string) (*storage.Lock, error) {
	if err := s.getErr; err != nil {
		s.getErr = nil
		return nil, err
	}
	return s.LockStore.Get(ctx, database, dbType)
}

func (s *rollbackRedriveLocks) AcquireIfPendingPlanID(ctx context.Context, lock *storage.Lock, observed string) error {
	if hook := s.beforePin; hook != nil {
		s.beforePin = nil
		hook(ctx)
	}
	return s.LockStore.AcquireIfPendingPlanID(ctx, lock, observed)
}

// rollbackRedriveEvents delegates to the real inbox store.
//   - afterRecordPlan, when set, runs once after a plan is recorded.
//   - recordPlanErr, when set, is returned once by RecordCommandPlan in place
//     of the write.
//   - recordAckErr, when set, is returned once by RecordCommandPlan after the
//     write commits and afterRecordPlan runs, as a record whose answer was
//     lost.
//   - postingMarkErr, when set, is returned once by the posting mark after the
//     mark is written, which leaves the row as an attempt that stopped before
//     its post leaves it.
//   - afterPostingMark, when set, runs once after a posting mark succeeds.
//   - beforeInjectedErr, when set, runs once just before recordPlanErr or
//     postingMarkErr is returned.
//   - afterHeartbeat, when set, runs once after a heartbeat finds the lease
//     held.
type rollbackRedriveEvents struct {
	storage.WebhookEventStore
	afterRecordPlan   func(ctx context.Context)
	recordPlanErr     error
	recordAckErr      error
	postingMarkErr    error
	afterPostingMark  func(ctx context.Context)
	beforeInjectedErr func(ctx context.Context)
	afterHeartbeat    func(ctx context.Context)
}

func (s *rollbackRedriveEvents) Heartbeat(ctx context.Context, id int64, leaseToken string, leaseDuration time.Duration) error {
	if err := s.WebhookEventStore.Heartbeat(ctx, id, leaseToken, leaseDuration); err != nil {
		return err
	}
	if hook := s.afterHeartbeat; hook != nil {
		s.afterHeartbeat = nil
		hook(ctx)
	}
	return nil
}

func (s *rollbackRedriveEvents) runBeforeInjectedErr(ctx context.Context) {
	if hook := s.beforeInjectedErr; hook != nil {
		s.beforeInjectedErr = nil
		hook(ctx)
	}
}

func (s *rollbackRedriveEvents) RecordCommandPlan(ctx context.Context, id int64, leaseToken string, plan storage.WebhookCommandPlan) error {
	if err := s.recordPlanErr; err != nil {
		s.recordPlanErr = nil
		s.runBeforeInjectedErr(ctx)
		return err
	}
	if err := s.WebhookEventStore.RecordCommandPlan(ctx, id, leaseToken, plan); err != nil {
		return err
	}
	if hook := s.afterRecordPlan; hook != nil {
		s.afterRecordPlan = nil
		hook(ctx)
	}
	if err := s.recordAckErr; err != nil {
		s.recordAckErr = nil
		return err
	}
	return nil
}

func (s *rollbackRedriveEvents) MarkCommandCommentPosting(ctx context.Context, id int64, leaseToken string, kind storage.WebhookCommandCommentKind) error {
	if err := s.WebhookEventStore.MarkCommandCommentPosting(ctx, id, leaseToken, kind); err != nil {
		return err
	}
	if err := s.postingMarkErr; err != nil {
		s.postingMarkErr = nil
		s.runBeforeInjectedErr(ctx)
		return err
	}
	if hook := s.afterPostingMark; hook != nil {
		s.afterPostingMark = nil
		hook(ctx)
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
	locks      *rollbackRedriveLocks
	schemabot  *sql.DB
	dbName     string
	applyID    string
	deliveryID string
}

func newRollbackRedriveFixture(t *testing.T, dbName string) *rollbackRedriveFixture {
	t.Helper()
	f := &rollbackRedriveFixture{dbName: dbName, deliveryID: "delivery-" + dbName, events: &rollbackRedriveEvents{}, locks: &rollbackRedriveLocks{}}
	f.svc = setupE2EServiceWithStorage(t, dbName, func(st storage.Storage) storage.Storage {
		f.events.WebhookEventStore = st.WebhookEvents()
		f.locks.LockStore = st.Locks()
		return &rollbackRedriveStorage{Storage: st, events: f.events, locks: f.locks}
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

	mux, client := newFakeGitHub(t)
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
	comment := fmt.Sprintf("schemabot rollback %s -e staging", f.applyID)
	event := durableIssueCommentEvent(comment)
	event.DeliveryID = f.deliveryID
	event.PullRequest = 1
	event.Payload = durableIssueCommentPayloadOnPR(comment, 1)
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
		"the lock was released, another command pinned another plan, or its plan comment could not be posted. Nothing was changed. "+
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
	f.events.postingMarkErr = storage.ErrWebhookEventLeaseLost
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

// pinNewerRollback pins another rollback plan on the database's lock for the
// same PR, as a second rollback command would.
func (f *rollbackRedriveFixture) pinNewerRollback(t *testing.T, ctx context.Context) string {
	t.Helper()
	newerPin := rollbackPendingPlanID("plan-newer-rollback")
	require.NoError(t, f.svc.Storage().Locks().Acquire(ctx, &storage.Lock{
		DatabaseName: f.dbName, DatabaseType: "mysql", Owner: rollbackRedriveOwner,
		Repository: "octocat/hello-world", PullRequest: 1, PendingPlanID: newerPin,
	}))
	return newerPin
}

// Another rollback command pins its plan while this first attempt is still
// planning. The first attempt's pin replaces only the pin it read, so it pins
// nothing, posts no plan, answers that its plan is out of date, and leaves the
// newer pin in place.
func TestE2ERollbackFirstAttemptAfterANewerPinAnswersOutOfDate(t *testing.T) {
	f := newRollbackRedriveFixture(t, "webhook_rb_first_newer_pin")
	var newerPin string
	f.locks.beforePin = func(ctx context.Context) { newerPin = f.pinNewerRollback(t, ctx) }

	retry, err := f.rollback(t, f.claim(t))
	require.NoError(t, err)
	assert.False(t, retry)

	awaitCommentContaining(t, f.result, "no longer the pending rollback")
	lock := f.lock(t)
	require.NotNil(t, lock)
	assert.Equal(t, newerPin, lock.PendingPlanID, "the newer pin is left as it is")
	assert.Zero(t, f.postedPlanComments(), "no plan is posted")
}

// Recording the pinned plan on the delivery fails. No later attempt could
// find the pin, so it is withdrawn: the lock the command took is released,
// no plan is posted, and the delivery stays retryable.
func TestE2ERollbackFailedPlanRecordWithdrawsThePin(t *testing.T) {
	f := newRollbackRedriveFixture(t, "webhook_rb_record_failed")
	f.events.recordPlanErr = errors.New("storage unavailable")

	retry, err := f.rollback(t, f.claim(t))
	require.Error(t, err)
	assert.True(t, retry)
	assert.Nil(t, f.lock(t), "the pin no attempt could find is withdrawn with the lock the command took")
	assert.Zero(t, f.postedPlanComments())
}

// The attempt's context is cancelled at the posting mark, as the durable
// driver cancels it when a heartbeat finds the lease gone. The plan is
// recorded, so the attempt that holds the delivery resumes from it: this one
// posts nothing and leaves the pin.
func TestE2ERollbackCancelledPostingMarkLeavesThePin(t *testing.T) {
	f := newRollbackRedriveFixture(t, "webhook_rb_mark_cancelled")
	ctx, cancel := context.WithCancel(t.Context())
	f.events.afterRecordPlan = func(context.Context) { cancel() }
	f.events.postingMarkErr = context.Canceled
	claimed := f.claim(t)

	retry, err := f.h.rollbackCommandCore(ctx, "octocat/hello-world", 1, 12345, "testuser", CommandResult{
		Action: action.Rollback, ApplyID: f.applyID, Environment: "staging",
		SuppressRetryComments: true, DeliveryID: claimed.DeliveryID, Delivery: claimed,
	})
	require.ErrorIs(t, err, context.Canceled)
	assert.True(t, retry)
	assert.Zero(t, f.postedPlanComments())
	progress := f.progress(t)
	require.NotNil(t, progress)
	lock := f.lock(t)
	require.NotNil(t, lock)
	assert.Equal(t, rollbackPendingPlanID(progress.PlanID), lock.PendingPlanID, "the recorded pin stays for the attempt that resumes it")
}

// The attempt's context is cancelled just after its posting mark, as the
// durable driver cancels it when a heartbeat finds the lease gone. The
// attempt checks the lock under that context before posting, so it posts
// nothing and leaves the pin for the attempt that resumes it.
func TestE2ERollbackCancelledAfterThePostingMarkPostsNothing(t *testing.T) {
	f := newRollbackRedriveFixture(t, "webhook_rb_cancel_after_mark")
	ctx, cancel := context.WithCancel(t.Context())
	f.events.afterPostingMark = func(context.Context) { cancel() }
	claimed := f.claim(t)

	retry, err := f.h.rollbackCommandCore(ctx, "octocat/hello-world", 1, 12345, "testuser", CommandResult{
		Action: action.Rollback, ApplyID: f.applyID, Environment: "staging",
		SuppressRetryComments: true, DeliveryID: claimed.DeliveryID, Delivery: claimed,
	})
	require.ErrorIs(t, err, context.Canceled)
	assert.True(t, retry)
	assert.Zero(t, f.postedPlanComments(), "a cancelled attempt posts nothing")
	progress := f.progress(t)
	require.NotNil(t, progress)
	lock := f.lock(t)
	require.NotNil(t, lock)
	assert.Equal(t, rollbackPendingPlanID(progress.PlanID), lock.PendingPlanID)
}

// Another rollback command pins its plan after this attempt marked its post
// and before the post. The attempt reads the lock again, finds its plan
// replaced, and answers that the plan is out of date instead of showing a plan
// rollback-confirm would no longer run.
func TestE2ERollbackPinReplacedBeforeThePostAnswersOutOfDate(t *testing.T) {
	f := newRollbackRedriveFixture(t, "webhook_rb_pin_replaced")
	var newerPin string
	f.events.afterPostingMark = func(ctx context.Context) { newerPin = f.pinNewerRollback(t, ctx) }

	retry, err := f.rollback(t, f.claim(t))
	require.NoError(t, err)
	assert.False(t, retry)

	awaitCommentContaining(t, f.result, "no longer the pending rollback")
	assert.Zero(t, f.postedPlanComments(), "the replaced plan is not posted")
	lock := f.lock(t)
	require.NotNil(t, lock)
	assert.Equal(t, newerPin, lock.PendingPlanID)
}

// The plan comment fails to post while the attempt still holds the delivery.
// Nobody was shown the plan, so the pin is withdrawn and the delivery's
// record of it is cleared. The retry then plans the rollback afresh and posts
// the new plan, instead of answering that the withdrawn plan is out of date.
func TestE2ERollbackFailedPostWithTheDeliveryHeldWithdrawsThePin(t *testing.T) {
	f := newRollbackRedriveFixture(t, "webhook_rb_post_failed_held")
	planHeading := "## Schema Rollback Plan"
	f.result.FailCommentPostContaining.Store(&planHeading)
	first := f.claim(t)

	retry, err := f.rollback(t, first)
	require.Error(t, err)
	assert.True(t, retry)
	assert.Nil(t, f.lock(t), "the pin whose comment failed is withdrawn with the lock the command took")
	assert.Nil(t, f.progress(t), "the withdrawn pin's record is cleared")

	f.result.FailCommentPostContaining.Store(nil)
	retry, err = f.rollback(t, f.redrive(t, first))
	require.NoError(t, err)
	assert.False(t, retry)
	awaitCommentContaining(t, f.result, planHeading)
	assert.Equal(t, 1, f.postedPlanComments(), "the retry posts a fresh plan")
	assert.Zero(t, f.postedCommentsContaining("no longer the pending rollback"))
	progress := f.progress(t)
	require.NotNil(t, progress, "the retry records the plan it pinned")
	assert.NotNil(t, progress.CommentPostedAt)
	lock := f.lock(t)
	require.NotNil(t, lock)
	assert.Equal(t, rollbackPendingPlanID(progress.PlanID), lock.PendingPlanID, "the fresh plan is the pending rollback")
}

// The plan comment fails to post after another driver claimed the delivery.
// The attempt holding it resumes from the recorded pin, so the displaced
// attempt leaves the pin, and the holder posts the plan once.
func TestE2ERollbackFailedPostAfterLosingTheDeliveryLeavesThePin(t *testing.T) {
	f := newRollbackRedriveFixture(t, "webhook_rb_post_failed_displaced")
	planHeading := "## Schema Rollback Plan"
	f.result.FailCommentPostContaining.Store(&planHeading)
	first := f.claim(t)
	var second *storage.WebhookEvent
	f.events.afterPostingMark = func(context.Context) { second = f.redrive(t, first) }

	retry, err := f.rollback(t, first)
	require.Error(t, err)
	assert.True(t, retry)
	require.NotNil(t, second)
	lock := f.lock(t)
	require.NotNil(t, lock)
	assert.Equal(t, rollbackPendingPlanID(second.CommandProgress.PlanID), lock.PendingPlanID, "the displaced attempt leaves the recorded pin")

	f.result.FailCommentPostContaining.Store(nil)
	retry, err = f.rollback(t, second)
	require.NoError(t, err)
	assert.False(t, retry)
	awaitCommentContaining(t, f.result, "## Schema Rollback Plan")
	assert.Equal(t, 1, f.postedPlanComments())
}

// The plan comment fails to post while the attempt holds the delivery, and
// another driver claims the delivery after the attempt's heartbeat confirmed
// the lease and before it withdraws. The driver that holds the delivery resumes
// from the recorded pin and may already have posted it, so the displaced
// attempt leaves the pin, and the holder posts the plan once.
func TestE2ERollbackFailedPostWithTheDeliveryClaimedAfterTheHeartbeatLeavesThePin(t *testing.T) {
	f := newRollbackRedriveFixture(t, "webhook_rb_post_failed_claimed")
	planHeading := "## Schema Rollback Plan"
	f.result.FailCommentPostContaining.Store(&planHeading)
	first := f.claim(t)
	var second *storage.WebhookEvent
	f.events.afterHeartbeat = func(context.Context) { second = f.redrive(t, first) }

	retry, err := f.rollback(t, first)
	require.ErrorIs(t, err, storage.ErrWebhookEventLeaseLost)
	assert.True(t, retry)
	require.NotNil(t, second)
	lock := f.lock(t)
	require.NotNil(t, lock, "the displaced attempt leaves the lock the command took")
	assert.Equal(t, rollbackPendingPlanID(second.CommandProgress.PlanID), lock.PendingPlanID, "the displaced attempt leaves the recorded pin")
	progress := f.progress(t)
	require.NotNil(t, progress, "the displaced attempt leaves the record the holder resumes from")
	assert.Equal(t, second.CommandProgress.PlanID, progress.PlanID)

	f.result.FailCommentPostContaining.Store(nil)
	retry, err = f.rollback(t, second)
	require.NoError(t, err)
	assert.False(t, retry)
	awaitCommentContaining(t, f.result, "## Schema Rollback Plan")
	assert.Equal(t, 1, f.postedPlanComments())
}

// Recording the pinned plan commits, but the attempt sees an error. Before it
// withdraws, another driver claims the delivery, resumes from the record and
// posts the plan. The pin is what rollback-confirm runs, so the attempt that
// lost the delivery leaves it.
func TestE2ERollbackLostRecordAckWithTheDeliveryClaimedKeepsThePostedPin(t *testing.T) {
	f := newRollbackRedriveFixture(t, "webhook_rb_record_ack_lost")
	first := f.claim(t)
	f.events.recordAckErr = errors.New("connection reset by peer")
	f.events.afterRecordPlan = func(context.Context) {
		retry, err := f.rollback(t, f.redrive(t, first))
		require.NoError(t, err)
		require.False(t, retry)
		awaitCommentContaining(t, f.result, "## Schema Rollback Plan")
	}

	_, err := f.rollback(t, first)
	require.Error(t, err)
	assert.Equal(t, 1, f.postedPlanComments())
	lock := f.lock(t)
	require.NotNil(t, lock, "the plan is on the PR, so rollback-confirm needs its pin")
	assert.NotEmpty(t, lock.PendingPlanID)
}

// The posting mark fails after another driver claimed the delivery. That
// driver resumes from the recorded pin, so the displaced attempt leaves it.
func TestE2ERollbackFailedPostingMarkWithTheDeliveryClaimedLeavesThePin(t *testing.T) {
	f := newRollbackRedriveFixture(t, "webhook_rb_mark_failed_claimed")
	first := f.claim(t)
	f.events.postingMarkErr = errors.New("connection reset")
	f.events.beforeInjectedErr = func(context.Context) { f.redrive(t, first) }

	_, err := f.rollback(t, first)
	require.ErrorIs(t, err, storage.ErrWebhookEventLeaseLost)
	lock := f.lock(t)
	require.NotNil(t, lock)
	assert.NotEmpty(t, lock.PendingPlanID)
}

// A re-driven attempt, which found the lock already pinned and so only clears
// the pin, fails to post the plan after another driver claimed the delivery.
// It clears the pin only under its lease, so it leaves it.
func TestE2ERollbackRedriveFailedPostWithTheDeliveryClaimedLeavesThePin(t *testing.T) {
	f := newRollbackRedriveFixture(t, "webhook_rb_redrive_post_claimed")
	first := f.claim(t)
	var second *storage.WebhookEvent
	f.events.afterRecordPlan = func(context.Context) { second = f.redrive(t, first) }
	_, err := f.rollback(t, first)
	require.Error(t, err)
	require.NotNil(t, second)

	planHeading := "## Schema Rollback Plan"
	f.result.FailCommentPostContaining.Store(&planHeading)
	f.events.afterHeartbeat = func(context.Context) { f.redrive(t, second) }
	_, err = f.rollback(t, second)
	require.ErrorIs(t, err, storage.ErrWebhookEventLeaseLost)
	lock := f.lock(t)
	require.NotNil(t, lock)
	assert.NotEmpty(t, lock.PendingPlanID, "the re-driven attempt clears only the pin, under its lease")
	progress := f.progress(t)
	require.NotNil(t, progress, "the re-driven attempt leaves the record the holder resumes from")
	assert.Equal(t, rollbackPendingPlanID(progress.PlanID), lock.PendingPlanID)
}

// postedCommentsContaining counts the comments GitHub accepted whose body holds
// want.
func (f *rollbackRedriveFixture) postedCommentsContaining(want string) int {
	f.result.postedMu.Lock()
	defer f.result.postedMu.Unlock()
	n := 0
	for _, c := range f.result.postedComments {
		if strings.Contains(c.Body, want) {
			n++
		}
	}
	return n
}

// An operator confirms the rollback after the attempt marked its plan comment
// as being posted, and the post then fails. Rollback-confirm already stored its
// apply from the pinned plan, so the attempt keeps the pin and the lock the
// apply runs under, tells the PR nothing about a withdrawn plan, and completes
// without a retry: a re-drive would only find the running rollback. Both the
// attempt that planned the rollback and the one that resumes it from the
// recorded plan behave the same, and a later rollback-confirm still finds the
// apply.
func TestE2ERollbackFailedPostAfterRollbackConfirmKeepsThePin(t *testing.T) {
	for _, tc := range []struct {
		name    string
		dbName  string
		resumed bool
	}{
		{name: "the attempt that planned the rollback", dbName: "webhook_rb_post_failed_confirmed", resumed: false},
		{name: "the attempt that resumes the recorded plan", dbName: "webhook_rb_resume_failed_confirmed", resumed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newRollbackRedriveFixture(t, tc.dbName)
			claimed := f.claim(t)
			if tc.resumed {
				f.events.postingMarkErr = storage.ErrWebhookEventLeaseLost
				retry, err := f.rollback(t, claimed)
				require.ErrorIs(t, err, storage.ErrWebhookEventLeaseLost)
				require.True(t, retry)
				claimed = f.redrive(t, claimed)
			}

			planHeading := "## Schema Rollback Plan"
			f.result.FailCommentPostContaining.Store(&planHeading)
			confirm := CommandResult{Action: action.RollbackConfirm, Environment: "staging", AllowUnsafe: true}
			f.events.afterPostingMark = func(context.Context) {
				retry, err := f.h.rollbackConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", 12345, "testuser", confirm)
				assert.NoError(t, err)
				assert.False(t, retry)
			}

			retry, err := f.rollback(t, claimed)
			require.NoError(t, err, "the plan comment's failure is not a failure to retry once the rollback runs")
			assert.False(t, retry)

			rollbackApply := requireSingleRollbackApply(t, f.svc, f.dbName)
			progress := f.progress(t)
			require.NotNil(t, progress)
			lock := f.lock(t)
			require.NotNil(t, lock, "the lock the rollback apply runs under stays held")
			assert.Equal(t, rollbackPendingPlanID(progress.PlanID), lock.PendingPlanID, "the pin the apply ran from stays")
			assert.Zero(t, f.postedPlanComments(), "the plan comment never posted")
			assert.Zero(t, f.postedCommentsContaining("no longer the pending rollback"), "nothing tells the PR the plan was withdrawn")

			f.result.FailCommentPostContaining.Store(nil)
			retry, err = f.rollback(t, f.redrive(t, claimed))
			require.NoError(t, err)
			assert.False(t, retry)
			assert.Zero(t, f.postedPlanComments(), "the re-drive posts no plan over the running rollback")
			assert.Zero(t, f.postedCommentsContaining("no longer the pending rollback"))

			retry, err = f.h.rollbackConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", 12345, "testuser", confirm)
			require.NoError(t, err)
			assert.False(t, retry)
			awaitCommentContaining(t, f.result, "## Rollback Already")
			assert.Equal(t, rollbackApply.ID, requireSingleRollbackApply(t, f.svc, f.dbName).ID, "a later confirm still finds the running rollback")
		})
	}
}

// An operator confirms the rollback while the attempt fails to record its
// plan on the delivery, or fails to mark its plan comment as being posted.
// Either way the comment is never posted, but rollback-confirm already stored
// its apply from the pinned plan, so the attempt keeps the pin and the lock the
// apply runs under, tells the PR nothing about a withdrawn plan, and completes
// without a retry.
func TestE2ERollbackFailedRecordAfterRollbackConfirmKeepsThePin(t *testing.T) {
	for _, tc := range []struct {
		name   string
		dbName string
		inject func(e *rollbackRedriveEvents, err error)
	}{
		{name: "recording the plan fails", dbName: "webhook_rb_record_failed_confirmed",
			inject: func(e *rollbackRedriveEvents, err error) { e.recordPlanErr = err }},
		{name: "marking the comment as posting fails", dbName: "webhook_rb_mark_failed_confirmed",
			inject: func(e *rollbackRedriveEvents, err error) { e.postingMarkErr = err }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newRollbackRedriveFixture(t, tc.dbName)
			tc.inject(f.events, errors.New("storage unavailable"))
			var pinned string
			confirm := CommandResult{Action: action.RollbackConfirm, Environment: "staging", AllowUnsafe: true}
			f.events.beforeInjectedErr = func(context.Context) {
				lock := f.lock(t)
				require.NotNil(t, lock)
				pinned = lock.PendingPlanID
				retry, err := f.h.rollbackConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", 12345, "testuser", confirm)
				assert.NoError(t, err)
				assert.False(t, retry)
			}

			retry, err := f.rollback(t, f.claim(t))
			require.NoError(t, err, "the failed write is not a failure to retry once the rollback runs")
			assert.False(t, retry)

			requireSingleRollbackApply(t, f.svc, f.dbName)
			lock := f.lock(t)
			require.NotNil(t, lock, "the lock the rollback apply runs under stays held")
			assert.NotEmpty(t, pinned)
			assert.Equal(t, pinned, lock.PendingPlanID, "the pin the apply ran from stays")
			assert.Zero(t, f.postedPlanComments(), "the plan comment never posted")
			assert.Zero(t, f.postedCommentsContaining("no longer the pending rollback"), "nothing tells the PR the plan was withdrawn")
		})
	}
}

// The lock changes while the first attempt plans, so it cannot pin its plan,
// and GitHub then fails to take its answer. The re-drive answers from the
// plan the first attempt recorded: it posts the answer, plans nothing, and
// leaves the lock as the change left it instead of pinning over it.
func TestE2ERollbackRedriveOfAFailedUnpinnedAnswerLeavesTheLock(t *testing.T) {
	const otherOwner = "octocat/hello-world#2"
	tests := []struct {
		name string
		// lockedBefore has the PR hold the lock before the command runs, so
		// the command plans against a lock it did not take.
		lockedBefore bool
		// change alters the lock after the first attempt read it.
		change func(t *testing.T, f *rollbackRedriveFixture, ctx context.Context)
		// failedAnswer is a phrase from the first attempt's answer.
		failedAnswer string
		// beforeRedrive runs after the first attempt and before the re-drive.
		beforeRedrive func(t *testing.T, f *rollbackRedriveFixture)
		// wantPin is the lock's pending plan ID after the re-drive, or "" for
		// no lock.
		wantPin func(newerPin string) string
	}{
		{
			name: "newer rollback pin",
			change: func(t *testing.T, f *rollbackRedriveFixture, ctx context.Context) {
				f.pinNewerRollback(t, ctx)
			},
			failedAnswer:  "no longer the pending rollback",
			beforeRedrive: func(*testing.T, *rollbackRedriveFixture) {},
			wantPin:       func(newerPin string) string { return newerPin },
		},
		{
			name: "newer apply pin",
			change: func(t *testing.T, f *rollbackRedriveFixture, ctx context.Context) {
				require.NoError(t, f.svc.Storage().Locks().Acquire(ctx, &storage.Lock{
					DatabaseName: f.dbName, DatabaseType: "mysql", Owner: rollbackRedriveOwner,
					Repository: "octocat/hello-world", PullRequest: 1, PendingPlanID: "plan-newer-apply",
				}))
			},
			failedAnswer:  "no longer the pending rollback",
			beforeRedrive: func(*testing.T, *rollbackRedriveFixture) {},
			wantPin:       func(newerPin string) string { return newerPin },
		},
		{
			name:         "operator unlock",
			lockedBefore: true,
			change: func(t *testing.T, f *rollbackRedriveFixture, ctx context.Context) {
				require.NoError(t, f.svc.Storage().Locks().Release(ctx, f.dbName, "mysql", rollbackRedriveOwner))
			},
			failedAnswer:  "no longer the pending rollback",
			beforeRedrive: func(*testing.T, *rollbackRedriveFixture) {},
			wantPin:       func(string) string { return "" },
		},
		{
			name: "lock held by another PR, released before the re-drive",
			change: func(t *testing.T, f *rollbackRedriveFixture, ctx context.Context) {
				require.NoError(t, f.svc.Storage().Locks().Release(ctx, f.dbName, "mysql", rollbackRedriveOwner))
				require.NoError(t, f.svc.Storage().Locks().Acquire(ctx, &storage.Lock{
					DatabaseName: f.dbName, DatabaseType: "mysql", Owner: otherOwner,
					Repository: "octocat/hello-world", PullRequest: 2,
				}))
			},
			failedAnswer: "Someone else took the lock",
			beforeRedrive: func(t *testing.T, f *rollbackRedriveFixture) {
				require.NoError(t, f.svc.Storage().Locks().Release(t.Context(), f.dbName, "mysql", otherOwner))
			},
			wantPin: func(string) string { return "" },
		},
	}
	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newRollbackRedriveFixture(t, fmt.Sprintf("webhook_rb_unpinned_redrive_%d", i))
			if tt.lockedBefore {
				require.NoError(t, f.svc.Storage().Locks().Acquire(t.Context(), &storage.Lock{
					DatabaseName: f.dbName, DatabaseType: "mysql", Owner: rollbackRedriveOwner,
					Repository: "octocat/hello-world", PullRequest: 1,
				}))
			}
			var newerPin string
			f.locks.beforePin = func(ctx context.Context) {
				tt.change(t, f, ctx)
				if lock, err := f.svc.Storage().Locks().Get(ctx, f.dbName, "mysql"); err == nil && lock != nil {
					newerPin = lock.PendingPlanID
				}
			}
			failedAnswer := tt.failedAnswer
			f.result.FailCommentPostContaining.Store(&failedAnswer)
			first := f.claim(t)

			retry, err := f.rollback(t, first)
			require.ErrorIs(t, err, errAnswerNotPosted)
			assert.True(t, retry, "an answer GitHub failed to take is re-driven")
			plans := f.storedPlans(t)

			f.result.FailCommentPostContaining.Store(nil)
			tt.beforeRedrive(t, f)
			retry, err = f.rollback(t, f.redrive(t, first))
			require.NoError(t, err)
			assert.False(t, retry)

			awaitCommentContaining(t, f.result, "no longer the pending rollback")
			assert.Equal(t, plans, f.storedPlans(t), "the re-drive plans nothing")
			assert.Zero(t, f.postedPlanComments(), "no plan is posted")
			if want := tt.wantPin(newerPin); want == "" {
				assert.Nil(t, f.lock(t), "the re-drive does not take the lock")
			} else {
				lock := f.lock(t)
				require.NotNil(t, lock)
				assert.Equal(t, want, lock.PendingPlanID, "the re-drive leaves the newer pin")
			}
		})
	}
}

// Another rollback command replaces this attempt's pin after it marked its
// post, and GitHub fails to take the out-of-date answer. The answer is
// retried rather than lost: the re-drive posts it once and leaves the newer
// pin.
func TestE2ERollbackFailedOutOfDateAnswerAfterThePinWasReplacedIsRetried(t *testing.T) {
	f := newRollbackRedriveFixture(t, "webhook_rb_replaced_answer_retried")
	var newerPin string
	f.events.afterPostingMark = func(ctx context.Context) { newerPin = f.pinNewerRollback(t, ctx) }
	answer := "no longer the pending rollback"
	f.result.FailCommentPostContaining.Store(&answer)
	first := f.claim(t)

	retry, err := f.rollback(t, first)
	require.ErrorIs(t, err, errAnswerNotPosted)
	assert.True(t, retry)

	f.result.FailCommentPostContaining.Store(nil)
	retry, err = f.rollback(t, f.redrive(t, first))
	require.NoError(t, err)
	assert.False(t, retry)

	awaitCommentContaining(t, f.result, answer)
	assert.Equal(t, 1, f.postedCommentsContaining(answer))
	assert.Zero(t, f.postedPlanComments())
	lock := f.lock(t)
	require.NotNil(t, lock)
	assert.Equal(t, newerPin, lock.PendingPlanID)
}

// firstAttemptStopsBeforeThePost runs a first attempt that pins and records
// its plan and marks the comment as being posted, then stops before the post,
// as a crash would leave it.
func (f *rollbackRedriveFixture) firstAttemptStopsBeforeThePost(t *testing.T) *storage.WebhookEvent {
	t.Helper()
	f.events.postingMarkErr = storage.ErrWebhookEventLeaseLost
	first := f.claim(t)
	retry, err := f.rollback(t, first)
	require.ErrorIs(t, err, storage.ErrWebhookEventLeaseLost)
	require.True(t, retry)
	progress := f.progress(t)
	require.NotNil(t, progress)
	require.Nil(t, progress.CommentPostedAt)
	return first
}

// A re-driven attempt resumes a recorded pin whose comment never posted, and
// its post of the pinned plan fails while it holds the delivery. It withdraws
// the pin and clears the record, so the next retry plans the rollback afresh
// and posts the new plan instead of answering that the old one is out of date.
func TestE2ERollbackRedriveFailedPostWithTheDeliveryHeldPlansAgainOnRetry(t *testing.T) {
	f := newRollbackRedriveFixture(t, "webhook_rb_redrive_post_failed_held")
	first := f.firstAttemptStopsBeforeThePost(t)
	withdrawnPlan := f.progress(t).PlanID
	planHeading := "## Schema Rollback Plan"
	f.result.FailCommentPostContaining.Store(&planHeading)

	second := f.redrive(t, first)
	retry, err := f.rollback(t, second)
	require.Error(t, err)
	assert.True(t, retry)
	lock := f.lock(t)
	require.NotNil(t, lock, "the re-driven attempt keeps the lock and clears only the pin")
	assert.Empty(t, lock.PendingPlanID)
	assert.Nil(t, f.progress(t), "the withdrawn pin's record is cleared")

	f.result.FailCommentPostContaining.Store(nil)
	retry, err = f.rollback(t, f.redrive(t, second))
	require.NoError(t, err)
	assert.False(t, retry)
	awaitCommentContaining(t, f.result, planHeading)
	assert.Equal(t, 1, f.postedPlanComments(), "the retry posts a fresh plan")
	assert.Zero(t, f.postedCommentsContaining("no longer the pending rollback"))
	progress := f.progress(t)
	require.NotNil(t, progress)
	assert.NotEqual(t, withdrawnPlan, progress.PlanID, "the retry made a new plan")
	assert.Equal(t, rollbackPendingPlanID(progress.PlanID), f.lock(t).PendingPlanID)
}

// driveLastAttemptWithTheLockUnreadable runs the delivery's last attempt
// through the durable driver with the lock read failing, so the attempt that
// resumes the recorded plan exits retryably and the delivery runs out of
// attempts. It returns the delivery as the driver left it.
func (f *rollbackRedriveFixture) driveLastAttemptWithTheLockUnreadable(t *testing.T, claimed *storage.WebhookEvent) *storage.WebhookEvent {
	t.Helper()
	require.NoError(t, f.events.Release(t.Context(), claimed.ID, claimed.LeaseToken))
	// The store has no call that sets the attempt count, and driving every
	// attempt would wait out each backoff, so the test writes the row.
	_, err := f.schemabot.ExecContext(t.Context(), "UPDATE webhook_events SET attempts = ?, retry_after = NULL WHERE delivery_id = ?",
		storage.MaxWebhookEventAttempts-1, f.deliveryID)
	require.NoError(t, err)
	last := f.claimNext(t)
	f.locks.getErr = errors.New("lock store unavailable")
	f.h.driveClaimedDurableWebhook(t.Context(), 0, f.events, last)
	require.NoError(t, f.locks.getErr, "the resumed attempt reads the lock")
	event, err := f.events.GetByDeliveryID(t.Context(), storage.ProviderGitHub, f.deliveryID)
	require.NoError(t, err)
	require.NotNil(t, event)
	require.Equal(t, storage.WebhookEventFailed, event.State, "the last attempt marks the delivery failed")
	return event
}

// A rollback attempt stops after marking its plan comment as being posted,
// and the attempt that resumes it fails before posting, until the delivery
// runs out of attempts. Nothing resumes the delivery after that, so the driver
// withdraws the pin whose comment may never have reached the PR and clears the
// record: rollback-confirm cannot run a plan nobody was shown.
func TestE2ERollbackDeliveryOutOfAttemptsBeforeItsCommentPostedWithdrawsThePin(t *testing.T) {
	f := newRollbackRedriveFixture(t, "webhook_rb_exhausted_unposted")
	first := f.firstAttemptStopsBeforeThePost(t)
	require.NotEmpty(t, f.lock(t).PendingPlanID)

	exhausted := f.driveLastAttemptWithTheLockUnreadable(t, first)
	assert.Nil(t, exhausted.CommandProgress, "the withdrawn pin's record is cleared")
	lock := f.lock(t)
	require.NotNil(t, lock, "the lock stays, since the record does not say whether the command took it")
	assert.Empty(t, lock.PendingPlanID, "the pin whose comment never posted is withdrawn")
	assert.Zero(t, f.postedPlanComments())
}

// A rollback delivery posts its plan comment, and a later re-drive of it
// fails on every attempt until the delivery runs out of attempts. The plan is
// on the PR, so the driver keeps both the pin rollback-confirm runs from and
// the record.
func TestE2ERollbackDeliveryOutOfAttemptsAfterItsCommentPostedKeepsThePin(t *testing.T) {
	f := newRollbackRedriveFixture(t, "webhook_rb_exhausted_posted")
	first, _ := f.firstAttemptPosts(t)
	posted := f.progress(t)
	require.NotNil(t, posted)
	require.NotNil(t, posted.CommentPostedAt)

	exhausted := f.driveLastAttemptWithTheLockUnreadable(t, first)
	require.NotNil(t, exhausted.CommandProgress, "the record of the posted plan stays")
	assert.Equal(t, posted.PlanID, exhausted.CommandProgress.PlanID)
	assert.NotNil(t, exhausted.CommandProgress.CommentPostedAt)
	lock := f.lock(t)
	require.NotNil(t, lock)
	assert.Equal(t, rollbackPendingPlanID(posted.PlanID), lock.PendingPlanID, "the pin whose comment posted stays")
}
