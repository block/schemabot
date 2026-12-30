//go:build integration

// Re-drives of a durable apply delivery resume from what the earlier attempt
// recorded instead of planning again: a delivery that stopped for apply-confirm
// resumes its pending confirmation, and an automatic apply that may not have
// started asks for apply-confirm rather than running on its own.

package webhook

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/action"
)

const pendingConfirmationFooter = "**Confirmation required**"

// applyRedriveEvents is rollbackRedriveEvents with hooks on the hand-over of
// an automatic apply: beforeHandOver, when set, runs once before the hand-over
// is recorded, so a test can displace the attempt or change the target at that
// moment; stopAfterHandOver records the hand-over and then reports the lease
// lost, as an attempt that stops before the apply is stored leaves it;
// postedMarkErr, when set, is returned once by the next posted mark in place
// of the write.
type applyRedriveEvents struct {
	*rollbackRedriveEvents
	beforeHandOver    func(ctx context.Context)
	stopAfterHandOver bool
	postedMarkErr     error
}

func (s *applyRedriveEvents) MarkCommandCommentPosted(ctx context.Context, id int64, leaseToken string, commentID int64) error {
	if err := s.postedMarkErr; err != nil {
		s.postedMarkErr = nil
		return err
	}
	return s.rollbackRedriveEvents.MarkCommandCommentPosted(ctx, id, leaseToken, commentID)
}

func (s *applyRedriveEvents) MarkCommandHandedOver(ctx context.Context, id int64, leaseToken string) error {
	if hook := s.beforeHandOver; hook != nil {
		s.beforeHandOver = nil
		hook(ctx)
	}
	if err := s.rollbackRedriveEvents.MarkCommandHandedOver(ctx, id, leaseToken); err != nil {
		return err
	}
	if s.stopAfterHandOver {
		s.stopAfterHandOver = false
		return storage.ErrWebhookEventLeaseLost
	}
	return nil
}

// applyRedrivePlans delegates to the real plan store. getErr, when set, is
// returned once by the next Get in place of the read. beforeCreate, when set,
// runs once in place of the next plan creation and returns its error, so a
// test can end the run while a plan is being stored.
type applyRedrivePlans struct {
	storage.PlanStore
	getErr       error
	beforeCreate func(ctx context.Context) error
}

func (s *applyRedrivePlans) Create(ctx context.Context, plan *storage.Plan) (int64, error) {
	if hook := s.beforeCreate; hook != nil {
		s.beforeCreate = nil
		return 0, hook(ctx)
	}
	return s.PlanStore.Create(ctx, plan)
}

func (s *applyRedrivePlans) Get(ctx context.Context, planID string) (*storage.Plan, error) {
	if err := s.getErr; err != nil {
		s.getErr = nil
		return nil, err
	}
	return s.PlanStore.Get(ctx, planID)
}

// applyRedriveLocks delegates to the real lock store. afterPin, when set, runs
// once after a lock is acquired with its pending plan.
type applyRedriveLocks struct {
	storage.LockStore
	afterPin func()
}

func (s *applyRedriveLocks) AcquireIfPendingPlanID(ctx context.Context, lock *storage.Lock, observed string) error {
	if err := s.LockStore.AcquireIfPendingPlanID(ctx, lock, observed); err != nil {
		return err
	}
	if hook := s.afterPin; hook != nil {
		s.afterPin = nil
		hook()
	}
	return nil
}

// applyRedriveApplies delegates to the real apply store. beforeCreate, when
// set, runs once in place of the next apply creation and returns its error,
// so a test can end the run at the moment the apply would be stored.
// afterCreate, when set, runs once after the next apply is stored, so a test
// can end the run just after the apply was stored.
type applyRedriveApplies struct {
	storage.ApplyStore
	beforeCreate func(ctx context.Context) error
	afterCreate  func()
}

func (s *applyRedriveApplies) CreateWithGroupedOperations(ctx context.Context, apply *storage.Apply, groups []*storage.ApplyOperationWithTasks) (int64, error) {
	if hook := s.beforeCreate; hook != nil {
		s.beforeCreate = nil
		return 0, hook(ctx)
	}
	id, err := s.ApplyStore.CreateWithGroupedOperations(ctx, apply, groups)
	if hook := s.afterCreate; hook != nil && err == nil {
		s.afterCreate = nil
		hook()
	}
	return id, err
}

type applyRedriveStorage struct {
	storage.Storage
	events  *applyRedriveEvents
	plans   *applyRedrivePlans
	locks   *applyRedriveLocks
	applies *applyRedriveApplies
}

func (s *applyRedriveStorage) Applies() storage.ApplyStore { return s.applies }

func (s *applyRedriveStorage) WebhookEvents() storage.WebhookEventStore { return s.events }

func (s *applyRedriveStorage) Plans() storage.PlanStore { return s.plans }

func (s *applyRedriveStorage) Locks() storage.LockStore { return s.locks }

// applyRedriveFixture is a PR whose schema files add an index on `events`,
// with the durable apply delivery that applies it and the handler that drives
// it. pause changes the target outside SchemaBot after the PR's plan, so the
// apply stops for apply-confirm rather than running automatically.
type applyRedriveFixture struct {
	svc        *api.Service
	h          *Handler
	mux        *http.ServeMux
	result     *planFlowResult
	events     *applyRedriveEvents
	plans      *applyRedrivePlans
	locks      *applyRedriveLocks
	applyStore *applyRedriveApplies
	schemabot  *sql.DB
	target     *sql.DB
	dbName     string
	deliveryID string
}

func newApplyRedriveFixture(t *testing.T, dbName string) *applyRedriveFixture {
	t.Helper()
	f := &applyRedriveFixture{dbName: dbName, deliveryID: "delivery-" + dbName,
		events: &applyRedriveEvents{rollbackRedriveEvents: &rollbackRedriveEvents{}}}
	f.svc = setupE2EServiceWithStorage(t, dbName, func(st storage.Storage) storage.Storage {
		f.events.WebhookEventStore = st.WebhookEvents()
		f.plans = &applyRedrivePlans{PlanStore: st.Plans()}
		f.locks = &applyRedriveLocks{LockStore: st.Locks()}
		f.applyStore = &applyRedriveApplies{ApplyStore: st.Applies()}
		return &applyRedriveStorage{Storage: st, events: f.events, plans: f.plans, locks: f.locks, applies: f.applyStore}
	})
	seedPreChangeEvents(t, dbName)
	t.Cleanup(func() {
		_ = f.svc.Storage().Locks().ForceRelease(context.WithoutCancel(t.Context()), dbName, "mysql")
	})

	mux, client := newFakeGitHub(t)
	f.mux = mux
	f.result = setupFakeGitHubForPlan(t, mux, map[string]string{"events.sql": indexAddSchema},
		fmt.Sprintf("database: %s\ntype: mysql\n", dbName), dbName)
	f.h = newE2EHandler(t, f.svc, client)

	var err error
	f.target, err = sql.Open("block-mysql", driftDSN(t, dbName))
	require.NoError(t, err)
	t.Cleanup(func() { utils.CloseAndLog(f.target) })
	require.NoError(t, f.target.PingContext(t.Context()), "connect to target")
	f.schemabot, err = sql.Open("block-mysql", e2eSchemabotDSN)
	require.NoError(t, err)
	t.Cleanup(func() { utils.CloseAndLog(f.schemabot) })
	return f
}

// showPlan posts the PR's plan through the webhook, as an operator's
// `schemabot plan` does, and empties the shared inbox so this test's apply
// delivery is the next one claimed.
func (f *applyRedriveFixture) showPlan(t *testing.T) {
	t.Helper()
	rr := httptest.NewRecorder()
	f.h.ServeHTTP(rr, buildWebhookRequest(t, webhookPayloadOpts{comment: "schemabot plan -e staging", isPR: true}, nil))
	require.Equal(t, http.StatusOK, rr.Code)
	awaitCommentContaining(t, f.result, "idx_actor_id")
	_, err := f.schemabot.ExecContext(t.Context(), "DELETE FROM webhook_events")
	require.NoError(t, err)
}

// pause shows the PR's plan and then changes the target outside SchemaBot, so
// the apply plans a statement the PR never showed and stops for apply-confirm.
func (f *applyRedriveFixture) pause(t *testing.T) {
	t.Helper()
	f.showPlan(t)
	_, err := f.target.ExecContext(t.Context(), "ALTER TABLE `events` MODIFY COLUMN `actor_id` bigint unsigned NOT NULL COMMENT 'who acted'")
	require.NoError(t, err, "change the target outside SchemaBot")
}

func (f *applyRedriveFixture) claim(t *testing.T) *storage.WebhookEvent {
	t.Helper()
	event := durableIssueCommentEvent("schemabot apply -e staging")
	event.DeliveryID = f.deliveryID
	// The delivery names the fixture's PR, so the durable driver runs the
	// command on the same PR the attempts called directly do.
	event.PullRequest = 1
	event.Payload = durableIssueCommentPayloadOnPR("schemabot apply -e staging", 1)
	inserted, err := f.events.Create(t.Context(), event)
	require.NoError(t, err)
	require.True(t, inserted)
	return f.claimNext(t)
}

func (f *applyRedriveFixture) redrive(t *testing.T, claimed *storage.WebhookEvent) *storage.WebhookEvent {
	t.Helper()
	require.NoError(t, f.events.Release(t.Context(), claimed.ID, claimed.LeaseToken))
	return f.claimNext(t)
}

func (f *applyRedriveFixture) claimNext(t *testing.T) *storage.WebhookEvent {
	t.Helper()
	claimed, err := f.events.FindNext(t.Context(), "apply-redrive/webhook-driver-0", time.Minute)
	require.NoError(t, err)
	require.NotNil(t, claimed)
	require.Equal(t, f.deliveryID, claimed.DeliveryID)
	return claimed
}

// apply runs one attempt of the apply command from the claimed delivery.
func (f *applyRedriveFixture) apply(t *testing.T, claimed *storage.WebhookEvent) (bool, error) {
	t.Helper()
	return f.applyIn(t.Context(), claimed)
}

// applyIn runs one attempt of the apply command from the claimed delivery
// under run.
func (f *applyRedriveFixture) applyIn(run context.Context, claimed *storage.WebhookEvent) (bool, error) {
	return f.h.applyCommandCore(run, "octocat/hello-world", 1, "staging", "", 12345, "testuser", CommandResult{
		Action:                action.Apply,
		Environment:           "staging",
		SuppressRetryComments: true,
		DeliveryID:            claimed.DeliveryID,
		Delivery:              claimed,
	})
}

// firstAttemptPauses runs a first attempt that stops for apply-confirm and
// posts the pending confirmation, and returns the delivery as it left it.
func (f *applyRedriveFixture) firstAttemptPauses(t *testing.T) *storage.WebhookEvent {
	t.Helper()
	f.pause(t)
	claimed := f.claim(t)
	retry, err := f.apply(t, claimed)
	require.NoError(t, err)
	require.False(t, retry)
	awaitCommentContaining(t, f.result, pendingConfirmationFooter)
	return claimed
}

func (f *applyRedriveFixture) lock(t *testing.T) *storage.Lock {
	t.Helper()
	lock, err := f.svc.Storage().Locks().Get(t.Context(), f.dbName, "mysql")
	require.NoError(t, err)
	return lock
}

func (f *applyRedriveFixture) progress(t *testing.T) *storage.WebhookCommandProgress {
	t.Helper()
	event, err := f.events.GetByDeliveryID(t.Context(), storage.ProviderGitHub, f.deliveryID)
	require.NoError(t, err)
	require.NotNil(t, event)
	return event.CommandProgress
}

func (f *applyRedriveFixture) storedPlans(t *testing.T) int {
	t.Helper()
	var n int
	require.NoError(t, f.schemabot.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM plans WHERE database_name = ?", f.dbName).Scan(&n))
	return n
}

// pendingConfirmations counts the pending confirmation comments GitHub
// accepted.
func (f *applyRedriveFixture) pendingConfirmations() int {
	f.result.postedMu.Lock()
	defer f.result.postedMu.Unlock()
	n := 0
	for _, c := range f.result.postedComments {
		if strings.Contains(c.Body, pendingConfirmationFooter) {
			n++
		}
	}
	return n
}

func (f *applyRedriveFixture) outOfDateMessage() string {
	return fmt.Sprintf("The plan this apply made for `%s` in `staging` is no longer the pending confirmation: "+
		"the lock was released or another command pinned another plan. This command changed nothing. "+
		"Comment `schemabot apply -e staging` to make a fresh plan.", f.dbName)
}

// A driver loses its lease after the apply posted its pending confirmation
// but before the delivery was marked complete. The re-drive finds the
// confirmation recorded as posted and the lock still pinning its plan: it
// plans nothing, posts nothing, and completes.
func TestE2EApplyRedriveAfterThePendingConfirmationPostedCompletesSilently(t *testing.T) {
	f := newApplyRedriveFixture(t, "webhook_apply_redrive_posted")
	first := f.firstAttemptPauses(t)
	progress := f.progress(t)
	require.NotNil(t, progress, "the paused apply records its pinned plan")
	require.NotNil(t, progress.CommentPostedAt, "the first attempt records its post")
	assert.Equal(t, "octocat/hello-world#1", progress.LockOwner)
	assert.Equal(t, storage.WebhookCommandCommentPendingConfirmation, progress.CommentKind,
		"the post is recorded as a confirmation still to be answered")
	pinned := f.lock(t)
	require.NotNil(t, pinned)
	assert.Equal(t, pinned.PendingPlanID, progress.PlanID, "the record names the plan the lock pins")
	plans := f.storedPlans(t)

	retry, err := f.apply(t, f.redrive(t, first))
	require.NoError(t, err)
	assert.False(t, retry)

	assert.Equal(t, plans, f.storedPlans(t), "the re-drive stores no second plan")
	assert.Equal(t, 1, f.pendingConfirmations(), "the re-drive posts nothing")
	assert.Empty(t, f.result.comments)
	lock := f.lock(t)
	require.NotNil(t, lock)
	assert.Equal(t, progress.PlanID, lock.PendingPlanID, "the re-drive leaves the pin as it is")
}

// The operator unlocks the database after the apply stopped for apply-confirm,
// and the delivery is re-driven. The re-drive does not take the lock again: it
// tells the PR the plan is out of date and to run the apply again.
func TestE2EApplyRedriveAfterAnUnlockAnswersOutOfDate(t *testing.T) {
	f := newApplyRedriveFixture(t, "webhook_apply_redrive_unlocked")
	first := f.firstAttemptPauses(t)
	require.NoError(t, f.svc.Storage().Locks().Release(t.Context(), f.dbName, "mysql", "octocat/hello-world#1"))
	plans := f.storedPlans(t)

	retry, err := f.apply(t, f.redrive(t, first))
	require.NoError(t, err)
	assert.False(t, retry)

	body := awaitCommentContaining(t, f.result, "no longer the pending confirmation")
	assert.Contains(t, body, f.outOfDateMessage())
	assert.Nil(t, f.lock(t), "the re-drive must not take the lock the operator released")
	assert.Equal(t, plans, f.storedPlans(t), "the re-drive plans nothing")
	assert.Equal(t, 1, f.pendingConfirmations(), "the re-drive posts no confirmation")
}

// A newer command on the same PR pins its own plan after this delivery posted
// its pending confirmation, and this delivery is re-driven. The re-drive
// leaves the newer pin alone and answers that its own plan is out of date.
func TestE2EApplyRedriveAfterANewerPinAnswersOutOfDate(t *testing.T) {
	f := newApplyRedriveFixture(t, "webhook_apply_redrive_newer_pin")
	first := f.firstAttemptPauses(t)
	require.NoError(t, f.svc.Storage().Locks().Acquire(t.Context(), &storage.Lock{
		DatabaseName: f.dbName, DatabaseType: "mysql", Owner: "octocat/hello-world#1",
		Repository: "octocat/hello-world", PullRequest: 1, PendingPlanID: "plan-newer-apply",
	}))

	retry, err := f.apply(t, f.redrive(t, first))
	require.NoError(t, err)
	assert.False(t, retry)

	body := awaitCommentContaining(t, f.result, "no longer the pending confirmation")
	assert.Contains(t, body, f.outOfDateMessage())
	lock := f.lock(t)
	require.NotNil(t, lock)
	assert.Equal(t, "plan-newer-apply", lock.PendingPlanID, "the newer pin is left as it is")
	assert.Equal(t, 1, f.pendingConfirmations(), "the re-drive posts no confirmation")
}

// An attempt stops after it recorded that it was posting the pending
// confirmation and before the post reached GitHub, as a crash would leave it.
// The re-drive cannot tell whether the comment landed, so it posts the pinned
// plan's confirmation again from storage, once, without planning again or
// changing the pin.
func TestE2EApplyRedriveAfterAnUnfinishedPostPostsThePendingConfirmationOnce(t *testing.T) {
	f := newApplyRedriveFixture(t, "webhook_apply_redrive_unposted")
	f.pause(t)
	f.events.postingMarkErr = storage.ErrWebhookEventLeaseLost
	first := f.claim(t)
	retry, err := f.apply(t, first)
	require.ErrorIs(t, err, storage.ErrWebhookEventLeaseLost)
	assert.True(t, retry)
	assert.Zero(t, f.pendingConfirmations(), "the stopped attempt posts nothing")
	progress := f.progress(t)
	require.NotNil(t, progress)
	require.NotNil(t, progress.CommentPostingAt)
	require.Nil(t, progress.CommentPostedAt)
	pinned := f.lock(t)
	require.NotNil(t, pinned, "the stopped attempt leaves its pin for the attempt that resumes it")
	assert.Equal(t, progress.PlanID, pinned.PendingPlanID)
	plans := f.storedPlans(t)

	retry, err = f.apply(t, f.redrive(t, first))
	require.NoError(t, err)
	assert.False(t, retry)

	body := awaitCommentContaining(t, f.result, pendingConfirmationFooter)
	assert.Contains(t, body, "MODIFY COLUMN `actor_id`", "the comment shows the statement apply-confirm would run")
	assert.Contains(t, body, "SchemaBot posted this comment again because it could not confirm the first one reached the PR")
	assert.Contains(t, body, "schemabot apply-confirm -e staging")
	assert.Equal(t, 1, f.pendingConfirmations(), "the pending confirmation is posted once")
	assert.Equal(t, plans, f.storedPlans(t), "the re-drive stores no second plan")
	lock := f.lock(t)
	require.NotNil(t, lock)
	assert.Equal(t, progress.PlanID, lock.PendingPlanID)
	posted := f.progress(t)
	require.NotNil(t, posted)
	assert.NotNil(t, posted.CommentPostedAt, "the re-drive records its post")
	stored, err := f.svc.Storage().Plans().Get(t.Context(), progress.PlanID)
	require.NoError(t, err)
	require.NotNil(t, stored)
	assert.NotNil(t, stored.ShownAt, "the re-posted comment records its plan as shown")
}

// A driver is displaced after its attempt pinned and recorded the plan the
// apply stopped on: another driver claims the delivery. The displaced attempt
// finds its lease gone when it tries to record the post, so it posts nothing
// and leaves the pin for the attempt that holds the delivery, which posts the
// pending confirmation.
func TestE2EApplyAttemptWithAStaleLeaseCannotPostThePendingConfirmation(t *testing.T) {
	f := newApplyRedriveFixture(t, "webhook_apply_redrive_stale_lease")
	f.pause(t)
	first := f.claim(t)
	var second *storage.WebhookEvent
	f.events.afterRecordPlan = func(context.Context) { second = f.redrive(t, first) }

	retry, err := f.apply(t, first)
	require.ErrorIs(t, err, storage.ErrWebhookEventLeaseLost)
	assert.True(t, retry)
	assert.Zero(t, f.pendingConfirmations(), "an attempt whose lease is gone posts nothing")
	require.NotNil(t, second)
	require.NotNil(t, second.CommandProgress, "the new claim reads the plan the displaced attempt recorded")
	lock := f.lock(t)
	require.NotNil(t, lock)
	assert.Equal(t, second.CommandProgress.PlanID, lock.PendingPlanID, "the displaced attempt leaves its recorded pin")
	plans := f.storedPlans(t)

	retry, err = f.apply(t, second)
	require.NoError(t, err)
	assert.False(t, retry)
	awaitCommentContaining(t, f.result, pendingConfirmationFooter)
	assert.Equal(t, 1, f.pendingConfirmations())
	assert.Equal(t, plans, f.storedPlans(t), "the attempt that resumes plans nothing")
}

const automaticApplyFooter = "**Applying now**"

// automaticApplyComments counts the comments announcing an automatic apply
// that GitHub accepted.
func (f *applyRedriveFixture) automaticApplyComments() int {
	f.result.postedMu.Lock()
	defer f.result.postedMu.Unlock()
	n := 0
	for _, c := range f.result.postedComments {
		if strings.Contains(c.Body, automaticApplyFooter) {
			n++
		}
	}
	return n
}

// applies returns the applies stored for the fixture's database.
func (f *applyRedriveFixture) applies(t *testing.T) []*storage.Apply {
	t.Helper()
	all, err := f.svc.Storage().Applies().GetByPR(t.Context(), "octocat/hello-world", 1)
	require.NoError(t, err)
	var mine []*storage.Apply
	for _, a := range all {
		if a.Database == f.dbName {
			mine = append(mine, a)
		}
	}
	return mine
}

// interruptedHeading is the heading of the pending confirmation a re-drive
// posts in place of an automatic apply that never started.
const interruptedHeading = "This automatic apply was interrupted before it started and did not run, so it now waits for `schemabot apply-confirm -e staging`"

// firstAutomaticAttemptStopsAfterHandOver runs an automatic apply that
// announces itself and records its hand-over, and then stops before the apply
// is stored, as a restart at that moment leaves it.
func (f *applyRedriveFixture) firstAutomaticAttemptStopsAfterHandOver(t *testing.T) *storage.WebhookEvent {
	t.Helper()
	f.showPlan(t)
	f.events.stopAfterHandOver = true
	first := f.claim(t)
	retry, err := f.apply(t, first)
	require.ErrorIs(t, err, storage.ErrWebhookEventLeaseLost)
	require.True(t, retry)
	require.Equal(t, 1, f.automaticApplyComments(), "the first attempt announces the apply")
	requireNoApplies(t, f.svc, f.dbName)
	progress := f.progress(t)
	require.NotNil(t, progress, "the automatic apply records its pinned plan")
	require.Equal(t, storage.WebhookCommandCommentAutomaticApply, progress.CommentKind)
	require.NotNil(t, progress.CommentPostedAt, "the announcement is recorded as posted")
	require.NotNil(t, progress.HandedOverAt, "the hand-over is recorded")
	return first
}

// requireConvertedConfirmation checks that a re-drive posted the pinned
// plan's pending confirmation in place of the interrupted automatic apply,
// once, ran nothing, and left the pin as it was.
func (f *applyRedriveFixture) requireConvertedConfirmation(t *testing.T, planID string) {
	t.Helper()
	body := awaitCommentContaining(t, f.result, pendingConfirmationFooter)
	assert.Contains(t, body, interruptedHeading)
	assert.Contains(t, body, "idx_actor_id", "the comment shows the statement apply-confirm would run")
	assert.Equal(t, 1, f.pendingConfirmations(), "the pending confirmation is posted once")
	requireNoApplies(t, f.svc, f.dbName)
	lock := f.lock(t)
	require.NotNil(t, lock)
	assert.Equal(t, planID, lock.PendingPlanID, "the re-drive leaves the pin as it is")
	progress := f.progress(t)
	require.NotNil(t, progress)
	assert.Equal(t, storage.WebhookCommandCommentPendingConfirmation, progress.CommentKind, "the re-drive records the confirmation it posted")
	assert.NotNil(t, progress.CommentPostedAt)
}

// An automatic apply announces itself, and its driver is displaced just
// before it records the hand-over to the apply. The displaced attempt runs
// nothing. The attempt that holds the delivery finds no apply stored against
// the pin, so it does not run the apply on its own: it posts the pinned plan
// as a pending confirmation that says the automatic apply never started.
func TestE2EAutomaticApplyDisplacedBeforeHandOverAsksForConfirmation(t *testing.T) {
	f := newApplyRedriveFixture(t, "webhook_apply_redrive_auto_displaced")
	f.showPlan(t)
	first := f.claim(t)
	var second *storage.WebhookEvent
	f.events.beforeHandOver = func(context.Context) { second = f.redrive(t, first) }

	retry, err := f.apply(t, first)
	require.ErrorIs(t, err, storage.ErrWebhookEventLeaseLost)
	assert.True(t, retry)
	requireNoApplies(t, f.svc, f.dbName)
	require.NotNil(t, second)
	require.NotNil(t, second.CommandProgress, "the new claim reads the plan the displaced attempt recorded")
	assert.Equal(t, storage.WebhookCommandCommentAutomaticApply, second.CommandProgress.CommentKind)
	assert.Nil(t, second.CommandProgress.HandedOverAt, "the displaced attempt never handed over")
	pinned := f.lock(t)
	require.NotNil(t, pinned, "the displaced attempt leaves its pin for the attempt that resumes it")
	assert.Equal(t, second.CommandProgress.PlanID, pinned.PendingPlanID)
	plans := f.storedPlans(t)

	retry, err = f.apply(t, second)
	require.NoError(t, err)
	assert.False(t, retry)
	f.requireConvertedConfirmation(t, second.CommandProgress.PlanID)
	assert.Equal(t, plans, f.storedPlans(t), "the re-drive plans nothing")
	assert.Equal(t, 1, f.automaticApplyComments(), "the re-drive does not announce the apply again")
}

// An automatic apply records its hand-over, and the server restarts before
// the apply is stored. The re-drive cannot find an apply against the pin, so
// it posts the pinned plan as a pending confirmation rather than applying
// this late on its own.
func TestE2EAutomaticApplyRestartAfterHandOverAsksForConfirmation(t *testing.T) {
	f := newApplyRedriveFixture(t, "webhook_apply_redrive_auto_handed_over")
	edits := f.serveCommentEdits(http.StatusOK)
	first := f.firstAutomaticAttemptStopsAfterHandOver(t)
	progress := f.progress(t)
	plans := f.storedPlans(t)

	retry, err := f.apply(t, f.redrive(t, first))
	require.NoError(t, err)
	assert.False(t, retry)
	f.requireConvertedConfirmation(t, progress.PlanID)
	assert.Equal(t, plans, f.storedPlans(t), "the re-drive plans nothing")

	edit := f.requireAnnouncementEdited(t, edits, progress.CommentID)
	assert.True(t, strings.HasPrefix(edit.Body, "Automatic apply announcement. The apply was interrupted before it started and did not run"),
		"the announcement no longer reads as a running apply: %s", edit.Body)
	assert.Contains(t, edit.Body, fmt.Sprintf("[a new comment](https://github.com/octocat/hello-world/pull/1#issuecomment-%d)", f.progress(t).CommentID),
		"the announcement points at the pending confirmation")
	assert.Contains(t, edit.Body, "<details>\n<summary>Automatic apply announcement</summary>\n\n", "the announcement is kept, folded")
	assert.Contains(t, edit.Body, automaticApplyFooter, "the folded announcement keeps its original text")
}

// A re-drive of an interrupted automatic apply posts its pending
// confirmation, and GitHub refuses the edit that folds the announcement. The
// edit is best effort: the confirmation still stands and the delivery
// completes.
func TestE2EAutomaticApplyRedriveWhoseAnnouncementEditFailsStillAsksForConfirmation(t *testing.T) {
	f := newApplyRedriveFixture(t, "webhook_apply_redrive_auto_edit_fails")
	edits := f.serveCommentEdits(http.StatusInternalServerError)
	first := f.firstAutomaticAttemptStopsAfterHandOver(t)
	progress := f.progress(t)

	retry, err := f.apply(t, f.redrive(t, first))
	require.NoError(t, err)
	assert.False(t, retry, "a failed edit leaves nothing to retry")
	f.requireAnnouncementEdited(t, edits, progress.CommentID)
	f.requireConvertedConfirmation(t, progress.PlanID)
}

// serveCommentEdits has the fake GitHub answer each posted comment with an ID
// of its own, serve a posted comment's body to a read, and answer an edit with
// status. It returns the edits the fake receives.
func (f *applyRedriveFixture) serveCommentEdits(status int) <-chan gateRefusalEdit {
	edits := recordCommentEdits(f.mux, f.result, status)
	f.mux.HandleFunc("GET /repos/octocat/hello-world/issues/comments/{id}", func(w http.ResponseWriter, r *http.Request) {
		f.result.postedMu.Lock()
		defer f.result.postedMu.Unlock()
		for _, c := range f.result.postedComments {
			if strconv.FormatInt(c.ID, 10) == r.PathValue("id") {
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]any{"id": c.ID, "body": c.Body})
				return
			}
		}
		http.NotFound(w, r)
	})
	return edits
}

// requireAnnouncementEdited returns the one edit the re-drive made, and checks
// that it targets the comment that announced the automatic apply.
func (f *applyRedriveFixture) requireAnnouncementEdited(t *testing.T, edits <-chan gateRefusalEdit, announcementID int64) gateRefusalEdit {
	t.Helper()
	require.NotZero(t, announcementID, "the first attempt recorded its announcement's ID")
	require.Len(t, edits, 1, "the re-drive edits one comment")
	edit := <-edits
	assert.Equal(t, strconv.FormatInt(announcementID, 10), edit.ID, "the re-drive edits the announcement")
	return edit
}

// A re-drive of an interrupted automatic apply fails to post its pending
// confirmation, as a storage error or a GitHub 5xx on the post leaves it. The
// pin and the record stay, so the next attempt resumes them and posts the
// confirmation rather than planning from the top and running the apply with
// nobody asked.
func TestE2EAutomaticApplyRedriveWhoseConfirmationPostFailsAsksAgain(t *testing.T) {
	f := newApplyRedriveFixture(t, "webhook_apply_redrive_auto_post_fails")
	edits := f.serveCommentEdits(http.StatusOK)
	first := f.firstAutomaticAttemptStopsAfterHandOver(t)
	progress := f.progress(t)
	plans := f.storedPlans(t)
	f.events.postingMarkErr = errors.New("transient storage failure")

	second := f.redrive(t, first)
	retry, err := f.apply(t, second)
	require.Error(t, err)
	assert.True(t, retry, "the failed post stays retryable")
	assert.Zero(t, f.pendingConfirmations(), "nothing was posted")
	lock := f.lock(t)
	require.NotNil(t, lock, "the pin stays")
	assert.Equal(t, progress.PlanID, lock.PendingPlanID)
	require.NotNil(t, f.progress(t), "the record stays")

	retry, err = f.apply(t, f.redrive(t, second))
	require.NoError(t, err)
	assert.False(t, retry)
	f.requireConvertedConfirmation(t, progress.PlanID)
	assert.Equal(t, 1, f.automaticApplyComments(), "the apply is not announced again")
	assert.Equal(t, plans, f.storedPlans(t), "no attempt plans again")
	assert.Empty(t, edits, "the failed attempt's posting mark cleared the announcement's ID, so the retry leaves the announcement as it was posted")
}

// A re-drive of an interrupted automatic apply fails to post its pending
// confirmation on every attempt, until the durable driver spends the
// delivery's last attempt and marks it failed. The pin and the record stay for
// `schemabot unlock`, no apply runs, no attempt plans again, and the PR gets the
// command's terminal answer instead of silence.
func TestE2EAutomaticApplyRedriveWhoseConfirmationNeverPostsKeepsThePinOnceRetriesRunOut(t *testing.T) {
	f := newApplyRedriveFixture(t, "webhook_apply_redrive_auto_exhausted")
	first := f.firstAutomaticAttemptStopsAfterHandOver(t)
	progress := f.progress(t)
	plans := f.storedPlans(t)
	comments := f.postedCommentCount()
	// drive runs one attempt through the durable driver. The posting mark's
	// failure is one-shot, so it is set again before each attempt: every
	// attempt makes one posting mark, before the confirmation it would post.
	drive := func(claimed *storage.WebhookEvent) *storage.WebhookEvent {
		t.Helper()
		f.events.postingMarkErr = errors.New("transient storage failure")
		f.h.driveClaimedDurableWebhook(t.Context(), 0, f.events, claimed)
		event, err := f.events.GetByDeliveryID(t.Context(), storage.ProviderGitHub, f.deliveryID)
		require.NoError(t, err)
		require.NotNil(t, event)
		return event
	}

	retrying := drive(f.redrive(t, first))
	assert.Equal(t, storage.WebhookEventFailedRetryable, retrying.State, "an attempt with attempts left is retried")
	assert.Equal(t, comments, f.postedCommentCount(), "a retryable attempt posts nothing")

	// Spend every attempt but the last, and make the delivery claimable now.
	// The store has no call that sets the attempt count, and driving four more
	// attempts would wait out each backoff, so the test writes the row.
	_, err := f.schemabot.ExecContext(t.Context(), "UPDATE webhook_events SET attempts = ?, retry_after = NULL WHERE delivery_id = ?",
		storage.MaxWebhookEventAttempts-1, f.deliveryID)
	require.NoError(t, err)
	exhausted := drive(f.claimNext(t))
	assert.Equal(t, storage.WebhookEventFailed, exhausted.State, "the last attempt marks the delivery failed")

	assert.Zero(t, f.pendingConfirmations(), "no confirmation ever posted")
	requireNoApplies(t, f.svc, f.dbName)
	assert.Equal(t, plans, f.storedPlans(t), "no attempt plans again")
	lock := f.lock(t)
	require.NotNil(t, lock, "the pin stays for unlock")
	assert.Equal(t, progress.PlanID, lock.PendingPlanID)
	require.NotNil(t, f.progress(t), "the record stays")
	assert.Equal(t, progress.PlanID, f.progress(t).PlanID)
	require.Equal(t, comments+1, f.postedCommentCount(), "the exhausted delivery posts the command's terminal answer")
	answer := f.lastPostedComment()
	assert.Contains(t, answer, "Apply Failed", "the answer names the command")
	assert.Contains(t, answer, "`staging`")
	assert.NotContains(t, answer, "transient storage failure", "the answer keeps the storage error out of the PR")
}

// postedCommentCount counts the comments GitHub accepted.
func (f *applyRedriveFixture) postedCommentCount() int {
	f.result.postedMu.Lock()
	defer f.result.postedMu.Unlock()
	return len(f.result.postedComments)
}

// lastPostedComment is the body of the last comment GitHub accepted.
func (f *applyRedriveFixture) lastPostedComment() string {
	f.result.postedMu.Lock()
	defer f.result.postedMu.Unlock()
	return f.result.postedComments[len(f.result.postedComments)-1].Body
}

// The operator confirms the pending confirmation a re-drive posted in place
// of an interrupted automatic apply. The confirm runs the apply exactly once,
// and a later re-drive of the apply delivery leaves it alone.
func TestE2EAutomaticApplyConfirmedAfterTheRedriveRunsOnce(t *testing.T) {
	f := newApplyRedriveFixture(t, "webhook_apply_redrive_auto_confirmed")
	first := f.firstAutomaticAttemptStopsAfterHandOver(t)
	progress := f.progress(t)
	second := f.redrive(t, first)
	retry, err := f.apply(t, second)
	require.NoError(t, err)
	require.False(t, retry)
	f.requireConvertedConfirmation(t, progress.PlanID)

	retry, err = f.h.applyConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", "", 12345, "testuser", CommandResult{
		Action:                action.ApplyConfirm,
		Environment:           "staging",
		SuppressRetryComments: true,
	})
	require.NoError(t, err)
	require.False(t, retry)
	applies := f.applies(t)
	require.Len(t, applies, 1, "apply-confirm runs the apply once")
	awaitApplyState(t, f.svc, applies[0].ID, state.Apply.Completed)

	retry, err = f.apply(t, f.redrive(t, second))
	require.NoError(t, err)
	assert.False(t, retry)
	assert.Len(t, f.applies(t), 1, "the re-drive runs no second apply")
	assert.Equal(t, 1, f.pendingConfirmations(), "the re-drive posts nothing")
}

// applyConfirm runs one attempt of a durable apply-confirm under run.
func (f *applyRedriveFixture) applyConfirm(run context.Context) (bool, error) {
	return f.h.applyConfirmCommandCore(run, "octocat/hello-world", 1, "staging", "", 12345, "testuser", CommandResult{
		Action:                action.ApplyConfirm,
		Environment:           "staging",
		SuppressRetryComments: true,
	})
}

// applyFailedComment is the comment that tells the PR an apply failed to start.
const applyFailedComment = "Failed to execute apply"

// applyFailedComments counts the comments GitHub accepted that say an apply
// failed to start.
func (f *applyRedriveFixture) applyFailedComments() int {
	f.result.postedMu.Lock()
	defer f.result.postedMu.Unlock()
	n := 0
	for _, c := range f.result.postedComments {
		if strings.Contains(c.Body, applyFailedComment) {
			n++
		}
	}
	return n
}

// The operator confirms a pending confirmation, and the durable driver's run
// is cancelled, by shutdown or lease loss, at the moment the apply is being
// stored. The attempt posts no failure comment, reports the delivery
// retryable, and leaves the pin on the lock. The re-drive then runs the
// confirmed apply once, so the PR never reads that the apply failed ahead of
// the apply that runs.
func TestE2EApplyConfirmCancelledWhileDispatchingPostsNoFailureAndTheRedriveRunsIt(t *testing.T) {
	f := newApplyRedriveFixture(t, "webhook_apply_confirm_cancelled_dispatch")
	first := f.firstAutomaticAttemptStopsAfterHandOver(t)
	progress := f.progress(t)
	retry, err := f.apply(t, f.redrive(t, first))
	require.NoError(t, err)
	require.False(t, retry)
	f.requireConvertedConfirmation(t, progress.PlanID)
	pinned := f.lock(t)
	require.NotNil(t, pinned)

	run, cancelRun := context.WithCancel(t.Context())
	defer cancelRun()
	f.applyStore.beforeCreate = func(ctx context.Context) error {
		cancelRun()
		return fmt.Errorf("create apply: %w", ctx.Err())
	}
	retry, err = f.applyConfirm(run)
	require.Error(t, err)
	assert.ErrorIs(t, err, context.Canceled)
	assert.True(t, retry, "a cancelled run is re-driven, and the re-drive gives the command's answer")
	assert.Nil(t, f.applyStore.beforeCreate, "the cancel must land on the apply's creation")
	assert.Empty(t, f.applies(t), "the interrupted dispatch stored no apply")
	assert.Zero(t, f.applyFailedComments(), "no failure comment may precede the re-drive's answer")
	lock := f.lock(t)
	require.NotNil(t, lock, "the pin stays for the re-drive")
	assert.Equal(t, pinned.PendingPlanID, lock.PendingPlanID)

	retry, err = f.applyConfirm(t.Context())
	require.NoError(t, err)
	assert.False(t, retry)
	applies := f.applies(t)
	require.Len(t, applies, 1, "the re-drive runs the confirmed apply once")
	awaitApplyState(t, f.svc, applies[0].ID, state.Apply.Completed)
	assert.Zero(t, f.applyFailedComments(), "the PR never reads that the apply failed")
}

// An automatic apply is handed over, and the durable driver's run is
// cancelled at the moment the apply is being stored. The attempt posts no
// failure comment and reports the delivery retryable, so the driver re-drives
// it rather than completing it with no answer. The re-drive finds no apply
// stored against the pin and posts the pending confirmation.
func TestE2EAutomaticApplyCancelledWhileDispatchingPostsNoFailureAndTheRedriveAsksForConfirm(t *testing.T) {
	f := newApplyRedriveFixture(t, "webhook_apply_auto_cancelled_dispatch")
	f.showPlan(t)
	first := f.claim(t)
	run, cancelRun := context.WithCancel(t.Context())
	defer cancelRun()
	f.applyStore.beforeCreate = func(ctx context.Context) error {
		cancelRun()
		return fmt.Errorf("create apply: %w", ctx.Err())
	}
	retry, err := f.applyIn(run, first)
	require.Error(t, err)
	assert.ErrorIs(t, err, context.Canceled)
	assert.True(t, retry, "a cancelled run is re-driven, and the re-drive gives the command's answer")
	assert.Nil(t, f.applyStore.beforeCreate, "the cancel must land on the apply's creation")
	assert.Empty(t, f.applies(t), "the interrupted dispatch stored no apply")
	assert.Zero(t, f.applyFailedComments(), "no failure comment may precede the re-drive's answer")
	progress := f.progress(t)
	require.NotNil(t, progress)
	require.NotNil(t, progress.HandedOverAt, "the hand-over is recorded before the dispatch")

	retry, err = f.apply(t, f.redrive(t, first))
	require.NoError(t, err)
	assert.False(t, retry)
	f.requireConvertedConfirmation(t, progress.PlanID)
	assert.Zero(t, f.applyFailedComments(), "the PR never reads that the apply failed")
}

// The operator confirms a pending confirmation, and the durable driver's run
// is cancelled while the confirm plans again, before any apply is dispatched.
// The attempt posts nothing, reports the delivery retryable and leaves the pin
// on the lock, and the re-drive runs the confirmed apply once.
func TestE2EApplyConfirmCancelledWhileReplanningPostsNothingAndTheRedriveRunsIt(t *testing.T) {
	f := newApplyRedriveFixture(t, "webhook_apply_confirm_cancelled_replan")
	first := f.firstAutomaticAttemptStopsAfterHandOver(t)
	progress := f.progress(t)
	retry, err := f.apply(t, f.redrive(t, first))
	require.NoError(t, err)
	require.False(t, retry)
	f.requireConvertedConfirmation(t, progress.PlanID)
	pinned := f.lock(t)
	require.NotNil(t, pinned)

	f.result.postedMu.Lock()
	postedBefore := len(f.result.postedComments)
	f.result.postedMu.Unlock()
	run, cancelRun := context.WithCancel(t.Context())
	defer cancelRun()
	f.plans.beforeCreate = func(ctx context.Context) error {
		cancelRun()
		return fmt.Errorf("store plan: %w", ctx.Err())
	}
	retry, err = f.applyConfirm(run)
	require.Error(t, err)
	assert.ErrorIs(t, err, context.Canceled)
	assert.True(t, retry, "a cancelled run is re-driven, and the re-drive gives the command's answer")
	assert.Nil(t, f.plans.beforeCreate, "the cancel must land on the re-plan")
	assert.Empty(t, f.applies(t), "the interrupted confirm stored no apply")
	f.result.postedMu.Lock()
	postedAfter := len(f.result.postedComments)
	f.result.postedMu.Unlock()
	assert.Equal(t, postedBefore, postedAfter, "the interrupted attempt posts nothing ahead of the re-drive's answer")
	lock := f.lock(t)
	require.NotNil(t, lock, "the pin stays for the re-drive")
	assert.Equal(t, pinned.PendingPlanID, lock.PendingPlanID)

	retry, err = f.applyConfirm(t.Context())
	require.NoError(t, err)
	assert.False(t, retry)
	applies := f.applies(t)
	require.Len(t, applies, 1, "the re-drive runs the confirmed apply once")
	awaitApplyState(t, f.svc, applies[0].ID, state.Apply.Completed)
}

// The operator confirms a pending confirmation, and the durable driver's run
// is cancelled just after the apply is stored. The apply has started, so the
// attempt is the command's answer: it reports the delivery complete, and no
// re-drive runs the command again over the running apply.
func TestE2EApplyConfirmCancelledAfterTheApplyIsStoredIsTerminal(t *testing.T) {
	f := newApplyRedriveFixture(t, "webhook_apply_confirm_cancelled_after_store")
	first := f.firstAutomaticAttemptStopsAfterHandOver(t)
	progress := f.progress(t)
	retry, err := f.apply(t, f.redrive(t, first))
	require.NoError(t, err)
	require.False(t, retry)
	f.requireConvertedConfirmation(t, progress.PlanID)

	run, cancelRun := context.WithCancel(t.Context())
	defer cancelRun()
	f.applyStore.afterCreate = cancelRun
	retry, err = f.applyConfirm(run)
	require.NoError(t, err)
	assert.False(t, retry, "an apply that was stored is the command's answer and is not re-driven")
	assert.Nil(t, f.applyStore.afterCreate, "the cancel must land after the apply was stored")
	applies := f.applies(t)
	require.Len(t, applies, 1, "the confirm stored its apply once")
	awaitApplyState(t, f.svc, applies[0].ID, state.Apply.Completed)
	assert.Zero(t, f.applyFailedComments(), "the PR never reads that the apply failed")
}

// An automatic apply runs and its apply is stored, and the delivery is
// re-driven before it was marked complete. The re-drive finds the apply
// stored against the pin and completes silently: the apply's own comments
// answer the PR.
func TestE2EAutomaticApplyRedriveAfterTheApplyIsStoredCompletesSilently(t *testing.T) {
	f := newApplyRedriveFixture(t, "webhook_apply_redrive_auto_stored")
	f.showPlan(t)
	first := f.claim(t)
	retry, err := f.apply(t, first)
	require.NoError(t, err)
	require.False(t, retry)
	applies := f.applies(t)
	require.Len(t, applies, 1)
	awaitApplyState(t, f.svc, applies[0].ID, state.Apply.Completed)
	progress := f.progress(t)
	require.NotNil(t, progress)
	require.NotNil(t, progress.HandedOverAt)
	plans := f.storedPlans(t)

	retry, err = f.apply(t, f.redrive(t, first))
	require.NoError(t, err)
	assert.False(t, retry)
	assert.Len(t, f.applies(t), 1, "the re-drive runs no second apply")
	assert.Zero(t, f.pendingConfirmations(), "the re-drive asks for no confirmation")
	assert.Equal(t, 1, f.automaticApplyComments(), "the re-drive does not announce the apply again")
	assert.Equal(t, plans, f.storedPlans(t), "the re-drive plans nothing")
}

// An automatic apply stops before its apply is stored, and its pending
// confirmation cannot be rebuilt from storage because the pin records a
// disclosure storage does not keep. The re-drive neither runs the apply nor
// plans again: it withdraws its own pin, keeps the PR's lock, since it cannot
// tell whether the PR held it before the command, and tells the PR the plan
// is out of date, so the operator applies again. GitHub refuses that answer the first
// time, and the record outlives the failure, so the next attempt answers out
// of date again rather than planning from the top. The attempt that withdraws
// the pin folds the announcement under a headline that says to apply again,
// and the retry does not fold it a second time.
func TestE2EAutomaticApplyRedriveThatCannotRebuildItsConfirmationAnswersOutOfDate(t *testing.T) {
	f := newApplyRedriveFixture(t, "webhook_apply_redrive_auto_unrebuildable")
	edits := f.serveCommentEdits(http.StatusOK)
	first := f.firstAutomaticAttemptStopsAfterHandOver(t)
	progress := f.progress(t)
	require.NoError(t, f.svc.Storage().Locks().AcquireIfPendingPlanID(t.Context(), &storage.Lock{
		DatabaseName: f.dbName, DatabaseType: "mysql", Owner: "octocat/hello-world#1",
		Repository: "octocat/hello-world", PullRequest: 1, PendingPlanID: progress.PlanID,
		DisclosedCopies: []storage.DisclosedCopy{{Namespace: f.dbName, Tables: []string{"events"}, Statement: "ALTER TABLE `events` ADD INDEX `idx_actor_id` (`actor_id`)"}},
	}, progress.PlanID))
	plans := f.storedPlans(t)
	answer := "no longer the pending confirmation"
	f.result.FailCommentPostContaining.Store(&answer)

	second := f.redrive(t, first)
	retry, err := f.apply(t, second)
	require.Error(t, err)
	assert.True(t, retry, "an answer GitHub may accept later keeps the delivery retryable")
	requireLockKeptWithNoPin(t, f.lock(t), "the re-drive withdraws its own pin and keeps the PR's lock")
	require.NotNil(t, f.progress(t), "the record stays, so the retry does not plan from the top")

	f.result.FailCommentPostContaining.Store(nil)
	retry, err = f.apply(t, f.redrive(t, second))
	require.NoError(t, err)
	assert.False(t, retry)

	body := awaitCommentContaining(t, f.result, answer)
	assert.Contains(t, body, f.outOfDateMessage())
	requireNoApplies(t, f.svc, f.dbName)
	requireLockKeptWithNoPin(t, f.lock(t), "the retry pins nothing")
	assert.Zero(t, f.pendingConfirmations(), "the re-drive posts no confirmation")
	assert.Equal(t, 1, f.automaticApplyComments(), "the re-drive does not announce the apply again")
	assert.Equal(t, plans, f.storedPlans(t), "the re-drive plans nothing")

	edit := f.requireAnnouncementEdited(t, edits, progress.CommentID)
	assert.True(t, strings.HasPrefix(edit.Body, "Automatic apply announcement. The apply was interrupted before it started and did not run, and its plan can no longer be confirmed"),
		"the announcement no longer reads as a running apply: %s", edit.Body)
	assert.NotContains(t, edit.Body, "#issuecomment-", "no confirmation was posted, so the headline links to none")
	assert.Contains(t, edit.Body, automaticApplyFooter, "the folded announcement keeps its original text")
}

// A newer command on the same PR pins its own plan after an automatic apply
// stopped before its apply was stored. The re-drive leaves the newer pin
// alone and answers that its own plan is out of date.
func TestE2EAutomaticApplyRedriveAfterANewerPinAnswersOutOfDate(t *testing.T) {
	f := newApplyRedriveFixture(t, "webhook_apply_redrive_auto_newer_pin")
	first := f.firstAutomaticAttemptStopsAfterHandOver(t)
	require.NoError(t, f.svc.Storage().Locks().Acquire(t.Context(), &storage.Lock{
		DatabaseName: f.dbName, DatabaseType: "mysql", Owner: "octocat/hello-world#1",
		Repository: "octocat/hello-world", PullRequest: 1, PendingPlanID: "plan-newer-apply",
	}))

	retry, err := f.apply(t, f.redrive(t, first))
	require.NoError(t, err)
	assert.False(t, retry)

	body := awaitCommentContaining(t, f.result, "no longer the pending confirmation")
	assert.Contains(t, body, f.outOfDateMessage())
	lock := f.lock(t)
	require.NotNil(t, lock)
	assert.Equal(t, "plan-newer-apply", lock.PendingPlanID, "the newer pin is left as it is")
	assert.Zero(t, f.pendingConfirmations(), "the re-drive posts no confirmation")
	requireNoApplies(t, f.svc, f.dbName)
}

// The operator unlocks after an automatic apply stopped before its apply was
// stored, so the re-drive finds no lock and cannot look an apply up against
// the pin. It answers that the plan is out of date and pins nothing.
func TestE2EAutomaticApplyRedriveAfterAnUnlockAnswersOutOfDate(t *testing.T) {
	f := newApplyRedriveFixture(t, "webhook_apply_redrive_auto_unlocked")
	first := f.firstAutomaticAttemptStopsAfterHandOver(t)
	_, err := f.schemabot.ExecContext(t.Context(), "DELETE FROM locks WHERE database_name = ?", f.dbName)
	require.NoError(t, err)

	retry, err := f.apply(t, f.redrive(t, first))
	require.NoError(t, err)
	assert.False(t, retry)

	body := awaitCommentContaining(t, f.result, "no longer the pending confirmation")
	assert.Contains(t, body, f.outOfDateMessage())
	assert.Nil(t, f.lock(t), "the re-drive pins nothing")
	assert.Zero(t, f.pendingConfirmations(), "the re-drive posts no confirmation")
	requireNoApplies(t, f.svc, f.dbName)
}

// An automatic apply stops on its re-plan, records the re-plan and posts the
// comment asking to confirm it, and the server restarts before the pin moves
// onto the re-plan. The re-drive finds the lock still pinning the plan the
// apply first posted, so it answers that the recorded plan is out of date and
// leaves that pin, posting no second confirmation.
func TestE2EAutomaticApplyRedriveAfterADowngradeThatNeverMovedThePinAnswersOutOfDate(t *testing.T) {
	f := newApplyRedriveFixture(t, "webhook_apply_redrive_auto_downgrade_unpinned")
	f.showPlan(t)
	first := f.claim(t)
	var posted *storage.Lock
	f.events.beforeHandOver = func(ctx context.Context) {
		posted = f.lock(t)
		_, err := f.target.ExecContext(ctx, "ALTER TABLE `events` MODIFY COLUMN `actor_id` bigint unsigned NOT NULL COMMENT 'who acted'")
		require.NoError(t, err, "change the target outside SchemaBot")
	}
	retry, err := f.apply(t, first)
	require.NoError(t, err)
	require.False(t, retry)
	awaitCommentContaining(t, f.result, pendingConfirmationFooter)
	require.NotNil(t, posted, "the automatic apply pinned the plan it posted")
	progress := f.progress(t)
	require.NotNil(t, progress)
	require.NotEqual(t, posted.PendingPlanID, progress.PlanID, "the delivery recorded the re-plan")
	// The restart lands after the re-plan was recorded and its comment posted,
	// and before the pin moved onto it.
	_, err = f.schemabot.ExecContext(t.Context(), "UPDATE locks SET pending_plan_id = ? WHERE database_name = ?", posted.PendingPlanID, f.dbName)
	require.NoError(t, err)

	retry, err = f.apply(t, f.redrive(t, first))
	require.NoError(t, err)
	assert.False(t, retry)

	body := awaitCommentContaining(t, f.result, "no longer the pending confirmation")
	assert.Contains(t, body, f.outOfDateMessage())
	lock := f.lock(t)
	require.NotNil(t, lock)
	assert.Equal(t, posted.PendingPlanID, lock.PendingPlanID, "the re-drive leaves the pin it found")
	assert.Equal(t, 1, f.pendingConfirmations(), "the re-drive posts no second confirmation")
	requireNoApplies(t, f.svc, f.dbName)
}

// An automatic apply stops on its re-plan and cannot record the re-plan on its
// delivery. The PR already shows the comment announcing the apply, and the
// delivery completes after this attempt, so the attempt answers that nothing
// was applied instead of leaving that announcement as the last word.
func TestE2EAutomaticApplyDowngradeWhoseRecordFailsAnswersThatNothingRan(t *testing.T) {
	f := newApplyRedriveFixture(t, "webhook_apply_redrive_auto_downgrade_record_fails")
	f.showPlan(t)
	var posted *storage.Lock
	f.events.beforeHandOver = func(ctx context.Context) {
		posted = f.lock(t)
		_, err := f.target.ExecContext(ctx, "ALTER TABLE `events` MODIFY COLUMN `actor_id` bigint unsigned NOT NULL COMMENT 'who acted'")
		require.NoError(t, err, "change the target outside SchemaBot")
		f.events.recordPlanErr = errors.New("storage unavailable")
	}

	retry, err := f.apply(t, f.claim(t))
	require.NoError(t, err)
	assert.False(t, retry)

	body := awaitCommentContaining(t, f.result, "could not record the new plan")
	assert.Contains(t, body, "Nothing was applied")
	assert.Zero(t, f.pendingConfirmations(), "no confirmation is posted for a re-plan nobody recorded")
	requireNoApplies(t, f.svc, f.dbName)
	require.NotNil(t, posted)
	lock := f.lock(t)
	require.NotNil(t, lock)
	assert.Equal(t, posted.PendingPlanID, lock.PendingPlanID, "the pin stays on the plan the apply posted")
}

// An automatic apply stops on its re-plan and posts the comment asking to
// confirm it, and another driver takes over the delivery before the attempt
// records that post. The displaced attempt leaves the pin where it was, so
// the driver that holds the delivery decides the answer from a pin no stale
// attempt moved under it.
func TestE2EAutomaticApplyDowngradeDisplacedAfterItsPostLeavesThePin(t *testing.T) {
	f := newApplyRedriveFixture(t, "webhook_apply_redrive_auto_downgrade_displaced")
	f.showPlan(t)
	var posted *storage.Lock
	f.events.beforeHandOver = func(ctx context.Context) {
		posted = f.lock(t)
		_, err := f.target.ExecContext(ctx, "ALTER TABLE `events` MODIFY COLUMN `actor_id` bigint unsigned NOT NULL COMMENT 'who acted'")
		require.NoError(t, err, "change the target outside SchemaBot")
		f.events.postedMarkErr = storage.ErrWebhookEventLeaseLost
	}

	retry, err := f.apply(t, f.claim(t))
	require.NoError(t, err)
	assert.False(t, retry)

	awaitCommentContaining(t, f.result, pendingConfirmationFooter)
	requireNoApplies(t, f.svc, f.dbName)
	require.NotNil(t, posted)
	lock := f.lock(t)
	require.NotNil(t, lock)
	assert.Equal(t, posted.PendingPlanID, lock.PendingPlanID, "the displaced attempt does not move the pin")
}

// The target changes after an automatic apply pinned its plan and before the
// apply's re-plan, so the apply stops for apply-confirm on the re-plan and
// moves the pin onto it. A re-drive of the delivery resumes that pending
// confirmation: it was posted, so the re-drive posts nothing and runs nothing.
func TestE2EAutomaticApplyDowngradedOnTheReplanResumesAsAConfirmation(t *testing.T) {
	f := newApplyRedriveFixture(t, "webhook_apply_redrive_auto_downgraded")
	f.showPlan(t)
	first := f.claim(t)
	f.events.beforeHandOver = func(ctx context.Context) {
		_, err := f.target.ExecContext(ctx, "ALTER TABLE `events` MODIFY COLUMN `actor_id` bigint unsigned NOT NULL COMMENT 'who acted'")
		require.NoError(t, err, "change the target outside SchemaBot")
	}

	retry, err := f.apply(t, first)
	require.NoError(t, err)
	require.False(t, retry)
	body := awaitCommentContaining(t, f.result, pendingConfirmationFooter)
	assert.Contains(t, body, "MODIFY COLUMN `actor_id`", "the downgrade comment shows the re-plan")
	requireNoApplies(t, f.svc, f.dbName)
	progress := f.progress(t)
	require.NotNil(t, progress)
	assert.Equal(t, storage.WebhookCommandCommentPendingConfirmation, progress.CommentKind)
	assert.NotNil(t, progress.CommentPostedAt)
	lock := f.lock(t)
	require.NotNil(t, lock)
	assert.Equal(t, progress.PlanID, lock.PendingPlanID, "the pin moved onto the re-plan the delivery recorded")

	retry, err = f.apply(t, f.redrive(t, first))
	require.NoError(t, err)
	assert.False(t, retry)
	assert.Equal(t, 1, f.pendingConfirmations(), "the re-drive posts nothing")
	requireNoApplies(t, f.svc, f.dbName)
	after := f.progress(t)
	require.NotNil(t, after)
	assert.Equal(t, progress.PlanID, after.PlanID, "the re-drive keeps the recorded re-plan")
	lock = f.lock(t)
	require.NotNil(t, lock)
	assert.Equal(t, progress.PlanID, lock.PendingPlanID, "the re-drive leaves the pin as it is")
}

// A delivery recorded by a release that did not record which comment it was
// posting is re-driven. The re-drive cannot tell whether the PR shows a
// confirmation or an announced apply, so it fails closed: with no apply
// stored against the pin, it posts the pinned plan as a pending confirmation
// and runs nothing.
func TestE2EApplyRedriveOfARecordWithNoCommentKindAsksForConfirmation(t *testing.T) {
	f := newApplyRedriveFixture(t, "webhook_apply_redrive_no_kind")
	first := f.firstAttemptPauses(t)
	_, err := f.schemabot.ExecContext(t.Context(), "UPDATE webhook_events SET command_comment_kind = NULL WHERE delivery_id = ?", f.deliveryID)
	require.NoError(t, err)
	progress := f.progress(t)
	require.NotNil(t, progress)
	require.Empty(t, progress.CommentKind)
	require.NotNil(t, progress.CommentPostingAt)

	retry, err := f.apply(t, f.redrive(t, first))
	require.NoError(t, err)
	assert.False(t, retry)

	body := awaitCommentContaining(t, f.result, "could not tell which comment about this plan reached the PR")
	assert.Contains(t, body, pendingConfirmationFooter)
	assert.Equal(t, 2, f.pendingConfirmations(), "the re-drive posts the confirmation again")
	requireNoApplies(t, f.svc, f.dbName)
	lock := f.lock(t)
	require.NotNil(t, lock)
	assert.Equal(t, progress.PlanID, lock.PendingPlanID, "the re-drive leaves the pin as it is")
}

// unknownKindHeading is the heading of the pending confirmation a re-drive
// posts when the record does not say which comment the PR shows.
const unknownKindHeading = "could not tell which comment about this plan reached the PR"

// olderReleaseReplansForConfirmation stands in for a release that does not
// bind a delivery's comment kind and hand-over to their plan, driving the
// fixture's delivery after its automatic apply stopped: the target changes,
// the release plans again, pins the new plan and posts it as a pending
// confirmation, then records that plan and its post on the delivery the way
// it knows, leaving the kind and hand-over the automatic apply wrote. A
// second delivery of the same command makes and posts the plan, since a
// release that plans the same way would, and a statement then writes the
// record as that release does. It returns the new plan's ID.
func (f *applyRedriveFixture) olderReleaseReplansForConfirmation(t *testing.T) string {
	t.Helper()
	ctx := t.Context()
	_, err := f.target.ExecContext(ctx, "ALTER TABLE `events` MODIFY COLUMN `actor_id` bigint unsigned NOT NULL COMMENT 'who acted'")
	require.NoError(t, err, "change the target outside SchemaBot")
	event := durableIssueCommentEvent("schemabot apply -e staging")
	event.DeliveryID = f.deliveryID + "-replan"
	event.PullRequest = 1
	event.Payload = durableIssueCommentPayloadOnPR("schemabot apply -e staging", 1)
	inserted, err := f.events.Create(ctx, event)
	require.NoError(t, err)
	require.True(t, inserted)
	claimed, err := f.events.FindNext(ctx, "older-release/webhook-driver-0", time.Minute)
	require.NoError(t, err)
	require.NotNil(t, claimed)
	require.Equal(t, event.DeliveryID, claimed.DeliveryID)
	retry, err := f.apply(t, claimed)
	require.NoError(t, err)
	require.False(t, retry)
	awaitCommentContaining(t, f.result, pendingConfirmationFooter)
	replanned, err := f.events.GetByDeliveryID(ctx, storage.ProviderGitHub, event.DeliveryID)
	require.NoError(t, err)
	require.NotNil(t, replanned.CommandProgress)
	confirmation := replanned.CommandProgress
	require.NotZero(t, confirmation.CommentID, "the pending confirmation was posted")

	_, err = f.schemabot.ExecContext(ctx, `UPDATE webhook_events
		SET command_plan_id = ?, command_comment_posting_at = NOW(), command_comment_posted_at = NOW(), command_comment_id = ?
		WHERE delivery_id = ?`, confirmation.PlanID, confirmation.CommentID, f.deliveryID)
	require.NoError(t, err)
	return confirmation.PlanID
}

// An automatic apply announces itself, records its hand-over, and stops
// before the apply is stored. A release that does not bind those marks to
// their plan then drives the delivery: it plans again, the new plan needs
// apply-confirm, and it records and posts that plan without clearing the
// automatic apply's kind and hand-over. The re-drive does not read those
// marks as the new plan's. It does not call the new plan an interrupted
// automatic apply or fold the confirmation the PR shows as an announcement.
// It asks for apply-confirm as for a record of unknown kind, and runs
// nothing.
func TestE2EApplyRedriveIgnoresMarksAnOlderReleaseLeftFromAnEarlierPlan(t *testing.T) {
	f := newApplyRedriveFixture(t, "webhook_apply_redrive_stale_marks")
	edits := f.serveCommentEdits(http.StatusOK)
	first := f.firstAutomaticAttemptStopsAfterHandOver(t)
	replanned := f.olderReleaseReplansForConfirmation(t)
	progress := f.progress(t)
	require.NotNil(t, progress)
	require.Equal(t, replanned, progress.PlanID, "the older release recorded its plan")
	assert.Empty(t, progress.CommentKind, "the automatic apply's kind is not the new plan's")
	assert.Nil(t, progress.HandedOverAt, "the automatic apply's hand-over is not the new plan's")
	editsBefore := len(edits)

	retry, err := f.apply(t, f.redrive(t, first))
	require.NoError(t, err)
	assert.False(t, retry)

	body := f.lastPostedComment()
	assert.Contains(t, body, pendingConfirmationFooter)
	assert.Contains(t, body, unknownKindHeading)
	assert.NotContains(t, body, interruptedHeading, "the new plan was never an automatic apply")
	assert.Len(t, edits, editsBefore, "the confirmation the PR shows is not folded as an interrupted announcement")
	requireNoApplies(t, f.svc, f.dbName)
	lock := f.lock(t)
	require.NotNil(t, lock)
	assert.Equal(t, replanned, lock.PendingPlanID, "the re-drive leaves the pin as it is")
}

// A delivery whose kind and hand-over were recorded by a release that did
// not store the plan each was written for is re-driven. The re-drive cannot
// tell that the marks describe the recorded plan rather than one an even
// older release replaced, so it reads neither: it asks for apply-confirm as
// for a record of unknown kind, leaves the announcement as it was posted, and
// runs nothing.
func TestE2EApplyRedriveOfMarksWithNoRecordedPlanAsksForConfirmation(t *testing.T) {
	f := newApplyRedriveFixture(t, "webhook_apply_redrive_unbound_marks")
	edits := f.serveCommentEdits(http.StatusOK)
	first := f.firstAutomaticAttemptStopsAfterHandOver(t)
	_, err := f.schemabot.ExecContext(t.Context(),
		"UPDATE webhook_events SET command_comment_kind_plan_id = NULL, command_handed_over_plan_id = NULL WHERE delivery_id = ?", f.deliveryID)
	require.NoError(t, err)
	progress := f.progress(t)
	require.NotNil(t, progress)
	assert.Empty(t, progress.CommentKind)
	assert.Nil(t, progress.HandedOverAt)
	editsBefore := len(edits)

	retry, err := f.apply(t, f.redrive(t, first))
	require.NoError(t, err)
	assert.False(t, retry)

	body := awaitCommentContaining(t, f.result, pendingConfirmationFooter)
	assert.Contains(t, body, unknownKindHeading)
	assert.NotContains(t, body, interruptedHeading)
	assert.Len(t, edits, editsBefore, "the announcement is left as it was posted")
	requireNoApplies(t, f.svc, f.dbName)
	lock := f.lock(t)
	require.NotNil(t, lock)
	assert.Equal(t, progress.PlanID, lock.PendingPlanID, "the re-drive leaves the pin as it is")
}

// An attempt stops after it marked the post of a pending confirmation whose
// comment disclosed an unfinished copy the apply discards. Storage does not
// keep that disclosure, so the re-drive posts no comment that would omit it:
// it withdraws the pin, keeps the PR's lock, and answers that the plan is out
// of date. The record
// stays, so no later attempt plans from the top and runs the apply
// automatically with nobody asked.
func TestE2EApplyRedriveWithADisclosedCopyWithdrawsThePin(t *testing.T) {
	f := newApplyRedriveFixture(t, "webhook_apply_redrive_copies")
	f.pause(t)
	f.events.postingMarkErr = storage.ErrWebhookEventLeaseLost
	first := f.claim(t)
	retry, err := f.apply(t, first)
	require.ErrorIs(t, err, storage.ErrWebhookEventLeaseLost)
	assert.True(t, retry)
	_, err = f.schemabot.ExecContext(t.Context(),
		"UPDATE locks SET disclosed_copies = ? WHERE database_name = ?", `[{"namespace":"`+f.dbName+`","tables":["events"]}]`, f.dbName)
	require.NoError(t, err)

	retry, err = f.apply(t, f.redrive(t, first))
	require.NoError(t, err)
	assert.False(t, retry)
	body := awaitCommentContaining(t, f.result, "no longer the pending confirmation")
	assert.Contains(t, body, f.outOfDateMessage())
	assert.Zero(t, f.pendingConfirmations(), "no comment is posted that omits the discarded copy")
	requireLockKeptWithNoPin(t, f.lock(t), "the pin is withdrawn rather than left for a confirmation nobody was shown")
	assert.NotNil(t, f.progress(t), "the recorded plan stays, so a later attempt answers out of date rather than planning again")
}

// A release that did not bind the comment kind to its plan posted a pending
// confirmation that disclosed an unfinished copy, recorded the post, and
// stopped before the delivery completed. The re-drive reads the kind as
// unknown and cannot rebuild the comment. The PR already shows the
// confirmation, which the operator can still confirm, so the re-drive keeps
// the pin, posts nothing, and completes, rather than answering that the plan
// is out of date.
func TestE2EApplyRedriveOfAPostedCommentOfUnknownKindKeepsThePin(t *testing.T) {
	f := newApplyRedriveFixture(t, "webhook_apply_redrive_unknown_posted")
	first := f.firstAttemptPauses(t)
	_, err := f.schemabot.ExecContext(t.Context(),
		"UPDATE webhook_events SET command_comment_kind_plan_id = NULL WHERE delivery_id = ?", f.deliveryID)
	require.NoError(t, err)
	_, err = f.schemabot.ExecContext(t.Context(),
		"UPDATE locks SET disclosed_copies = ? WHERE database_name = ?", `[{"namespace":"`+f.dbName+`","tables":["events"]}]`, f.dbName)
	require.NoError(t, err)
	progress := f.progress(t)
	require.NotNil(t, progress)
	require.Empty(t, progress.CommentKind, "the older release's row reads with an unknown kind")
	require.NotNil(t, progress.CommentPostedAt)

	retry, err := f.apply(t, f.redrive(t, first))
	require.NoError(t, err)
	assert.False(t, retry)

	assert.Equal(t, 1, f.pendingConfirmations(), "the re-drive posts nothing")
	assert.Empty(t, f.result.comments, "the PR is not told the plan is out of date")
	lock := f.lock(t)
	require.NotNil(t, lock)
	assert.Equal(t, progress.PlanID, lock.PendingPlanID, "the pin stays for the confirmation the PR shows")
	requireNoApplies(t, f.svc, f.dbName)
}

// An attempt pins a plan for apply-confirm and then fails to record that plan
// on its delivery. No later attempt could find the pin, so the attempt
// releases it and posts nothing, and the delivery stays retryable.
func TestE2EApplyWhoseRecordFailsReleasesThePin(t *testing.T) {
	f := newApplyRedriveFixture(t, "webhook_apply_redrive_record_fails")
	f.pause(t)
	f.events.recordPlanErr = errors.New("storage unavailable")

	retry, err := f.apply(t, f.claim(t))
	require.Error(t, err)
	assert.True(t, retry)
	assert.Nil(t, f.lock(t), "a pin no later attempt could find is released")
	assert.Nil(t, f.progress(t), "nothing is recorded")
	assert.Zero(t, f.pendingConfirmations(), "nothing is posted")
}

// GitHub refuses the pending confirmation's comment. The pin outlives no
// comment, so the attempt releases it and clears its record, and the retry
// plans from the top rather than answering that the plan is out of date.
func TestE2EApplyWhosePendingConfirmationFailsToPostReleasesThePinAndClearsTheRecord(t *testing.T) {
	f := newApplyRedriveFixture(t, "webhook_apply_redrive_post_fails")
	f.pause(t)
	footer := pendingConfirmationFooter
	f.result.FailCommentPostContaining.Store(&footer)

	retry, err := f.apply(t, f.claim(t))
	require.Error(t, err)
	assert.True(t, retry)
	assert.Nil(t, f.lock(t), "the pin is released")
	assert.Nil(t, f.progress(t), "the record is cleared, so the retry plans from the top")
	assert.Zero(t, f.pendingConfirmations())
}

// The automatic apply cannot read back the plan it just made, so it cannot
// compare it with the plan the PR showed. It waits for apply-confirm instead:
// the check record is stored, the plan is pinned and recorded on the
// delivery, and the pending confirmation names why it stopped.
func TestE2EAutomaticApplyWithAnUnreadablePlanWaitsForConfirmation(t *testing.T) {
	f := newApplyRedriveFixture(t, "webhook_apply_redrive_plan_unreadable")
	f.locks.afterPin = func() { f.plans.getErr = errors.New("storage unavailable") }

	retry, err := f.apply(t, f.claim(t))
	require.NoError(t, err)
	assert.False(t, retry)
	body := awaitCommentContaining(t, f.result, pendingConfirmationFooter)
	assert.Contains(t, body, "The plan this apply would be checked against could not be read")
	requireNoApplies(t, f.svc, f.dbName)
	pinned := f.lock(t)
	require.NotNil(t, pinned)
	progress := f.progress(t)
	require.NotNil(t, progress, "the pause is recorded so a re-drive resumes it")
	assert.Equal(t, pinned.PendingPlanID, progress.PlanID)
	var checks int
	require.NoError(t, f.schemabot.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM checks WHERE database_name = ?", f.dbName).Scan(&checks))
	assert.Equal(t, 1, checks, "the check record is stored before the pause is acknowledged")
}

// An attempt loses its delivery at the posting mark while the attempt that
// now holds the delivery has already marked the same plan as posting. The
// displaced attempt writes nothing to the plan, so the holder's mark stays
// and the plan still reads as one whose comment may be on the PR.
func TestE2EApplyAttemptThatLostItsDeliveryLeavesThePlansPostingMark(t *testing.T) {
	f := newApplyRedriveFixture(t, "webhook_apply_redrive_posting_mark")
	f.pause(t)
	var planID string
	f.events.afterRecordPlan = func(ctx context.Context) {
		lock, err := f.svc.Storage().Locks().Get(ctx, f.dbName, "mysql")
		require.NoError(t, err)
		require.NotNil(t, lock)
		planID = lock.PendingPlanID
		require.NoError(t, f.svc.Storage().Plans().MarkPosting(ctx, []string{planID}), "the holder marks the plan as posting")
	}
	f.events.postingMarkErr = storage.ErrWebhookEventLeaseLost

	retry, err := f.apply(t, f.claim(t))
	require.ErrorIs(t, err, storage.ErrWebhookEventLeaseLost)
	assert.True(t, retry)
	require.NotEmpty(t, planID)
	plan, err := f.svc.Storage().Plans().Get(t.Context(), planID)
	require.NoError(t, err)
	require.NotNil(t, plan)
	assert.NotNil(t, plan.PostingAt, "the holder's posting mark is left as it is")
	assert.Zero(t, f.pendingConfirmations(), "the displaced attempt posts nothing")
}

// GitHub refuses the pending confirmation's comment after another driver
// claimed the delivery. That driver resumes from the same recorded plan, so
// the displaced attempt leaves the pin and the record, and the holder posts
// the pending confirmation once.
func TestE2EApplyFailedPostAfterLosingTheDeliveryLeavesThePin(t *testing.T) {
	f := newApplyRedriveFixture(t, "webhook_apply_redrive_post_failed_displaced")
	f.pause(t)
	footer := pendingConfirmationFooter
	f.result.FailCommentPostContaining.Store(&footer)
	first := f.claim(t)
	var second *storage.WebhookEvent
	f.events.afterPostingMark = func(context.Context) { second = f.redrive(t, first) }

	retry, err := f.apply(t, first)
	require.Error(t, err)
	assert.True(t, retry)
	require.NotNil(t, second)
	require.NotNil(t, second.CommandProgress)
	lock := f.lock(t)
	require.NotNil(t, lock, "the displaced attempt leaves the recorded pin")
	assert.Equal(t, second.CommandProgress.PlanID, lock.PendingPlanID)

	f.result.FailCommentPostContaining.Store(nil)
	retry, err = f.apply(t, second)
	require.NoError(t, err)
	assert.False(t, retry)
	awaitCommentContaining(t, f.result, pendingConfirmationFooter)
	assert.Equal(t, 1, f.pendingConfirmations())
}

// Another command on the PR pins a newer plan after this attempt pinned its
// own and before it posted the pending confirmation. The attempt posts no
// confirmation for a plan the lock no longer offers: it answers that its plan
// is out of date and leaves the newer pin.
func TestE2EApplyWhosePinIsReplacedBeforeThePostAnswersOutOfDate(t *testing.T) {
	f := newApplyRedriveFixture(t, "webhook_apply_redrive_repinned_before_post")
	f.pause(t)
	f.events.afterPostingMark = func(ctx context.Context) {
		require.NoError(t, f.svc.Storage().Locks().Acquire(ctx, &storage.Lock{
			DatabaseName: f.dbName, DatabaseType: "mysql", Owner: "octocat/hello-world#1",
			Repository: "octocat/hello-world", PullRequest: 1, PendingPlanID: "plan-newer-apply",
		}))
	}

	retry, err := f.apply(t, f.claim(t))
	require.NoError(t, err)
	assert.False(t, retry)
	body := awaitCommentContaining(t, f.result, "no longer the pending confirmation")
	assert.Contains(t, body, f.outOfDateMessage())
	assert.Zero(t, f.pendingConfirmations(), "no confirmation is posted for a plan the lock no longer offers")
	lock := f.lock(t)
	require.NotNil(t, lock)
	assert.Equal(t, "plan-newer-apply", lock.PendingPlanID, "the newer pin is left as it is")
}

// The pending confirmation's comment may have reached the PR without its post
// being recorded, and an operator who saw it confirmed: an apply now runs
// from the recorded plan under the pinned lock. The re-drive does not ask for
// that confirmation again and keeps the lock the apply runs under.
func TestE2EApplyRedriveAfterAnApplyStartedFromThePlanCompletesSilently(t *testing.T) {
	f := newApplyRedriveFixture(t, "webhook_apply_redrive_apply_started")
	f.pause(t)
	f.events.postingMarkErr = storage.ErrWebhookEventLeaseLost
	first := f.claim(t)
	_, err := f.apply(t, first)
	require.ErrorIs(t, err, storage.ErrWebhookEventLeaseLost)
	progress := f.progress(t)
	require.NotNil(t, progress)
	require.Nil(t, progress.CommentPostedAt)
	lock := f.lock(t)
	require.NotNil(t, lock)
	plan, err := f.svc.Storage().Plans().Get(t.Context(), progress.PlanID)
	require.NoError(t, err)
	require.NotNil(t, plan)
	_, err = f.svc.Storage().Applies().Create(t.Context(), &storage.Apply{
		ApplyIdentifier: "apply_" + f.dbName, LockID: lock.ID, PlanID: plan.ID,
		Database: f.dbName, DatabaseType: "mysql", Repository: "octocat/hello-world", PullRequest: 1,
		Environment: "staging", InstallationID: 12345, Engine: "spirit", State: state.Apply.Running,
	})
	require.NoError(t, err)

	retry, err := f.apply(t, f.redrive(t, first))
	require.NoError(t, err)
	assert.False(t, retry)
	assert.Zero(t, f.pendingConfirmations(), "the re-drive does not ask to confirm a plan that already runs")
	kept := f.lock(t)
	require.NotNil(t, kept, "the lock the apply runs under is kept")
	assert.Equal(t, progress.PlanID, kept.PendingPlanID)
}

// The operator unlocked after the pending confirmation posted, and GitHub
// refuses the re-drive's out-of-date answer. The answer is the command's only
// outcome, so the delivery stays retryable and the next attempt posts it.
func TestE2EApplyRedriveWhoseOutOfDateAnswerFailsStaysRetryable(t *testing.T) {
	f := newApplyRedriveFixture(t, "webhook_apply_redrive_answer_fails")
	first := f.firstAttemptPauses(t)
	require.NoError(t, f.svc.Storage().Locks().Release(t.Context(), f.dbName, "mysql", "octocat/hello-world#1"))
	answer := "no longer the pending confirmation"
	f.result.FailCommentPostContaining.Store(&answer)

	second := f.redrive(t, first)
	retry, err := f.apply(t, second)
	require.Error(t, err)
	assert.True(t, retry, "an answer GitHub may accept later keeps the delivery retryable")

	f.result.FailCommentPostContaining.Store(nil)
	retry, err = f.apply(t, f.redrive(t, second))
	require.NoError(t, err)
	assert.False(t, retry)
	assert.Contains(t, awaitCommentContaining(t, f.result, answer), f.outOfDateMessage())
}

// requireLockKeptWithNoPin asserts that the PR still holds the lock and that
// the lock pins no plan.
func requireLockKeptWithNoPin(t *testing.T, lock *storage.Lock, msg string) {
	t.Helper()
	require.NotNil(t, lock, msg)
	assert.Equal(t, "octocat/hello-world#1", lock.Owner, msg)
	assert.Empty(t, lock.PendingPlanID, msg)
	assert.Empty(t, lock.DisclosedCopies, msg)
}
