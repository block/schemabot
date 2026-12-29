//go:build integration

package webhook

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/storage"
)

// prPlanDriftFixture is a PR whose schema files add an index on `events`,
// served by a fake GitHub, with a connection to the target database.
type prPlanDriftFixture struct {
	svc    *api.Service
	result *planFlowResult
	db     *sql.DB
	dbName string
	mux    *http.ServeMux
	run    func(command, waitingFor string) string
}

func newPRPlanDriftFixture(t *testing.T, dbName string) *prPlanDriftFixture {
	t.Helper()
	return newPRPlanDriftFixtureWithStorage(t, dbName, nil)
}

// newPRPlanDriftFixtureWithStorage is newPRPlanDriftFixture with the service's
// storage wrapped by wrapStorage.
func newPRPlanDriftFixtureWithStorage(t *testing.T, dbName string, wrapStorage func(storage.Storage) storage.Storage) *prPlanDriftFixture {
	t.Helper()
	svc := setupE2EServiceWithStorage(t, dbName, wrapStorage)
	seedPreChangeEvents(t, dbName)
	t.Cleanup(func() {
		_ = svc.Storage().Locks().ForceRelease(context.WithoutCancel(t.Context()), dbName, "mysql")
	})

	mux, client := newFakeGitHub(t)
	result := setupFakeGitHubForPlan(t, mux, map[string]string{"events.sql": indexAddSchema},
		fmt.Sprintf("database: %s\ntype: mysql\n", dbName), dbName)
	handler := newE2EHandler(t, svc, client)

	db, err := sql.Open("block-mysql", driftDSN(t, dbName))
	require.NoError(t, err)
	t.Cleanup(func() { utils.CloseAndLog(db) })
	require.NoError(t, db.PingContext(t.Context()), "connect to target")

	return &prPlanDriftFixture{svc: svc, result: result, db: db, dbName: dbName, mux: mux, run: func(command, waitingFor string) string {
		t.Helper()
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, buildWebhookRequest(t, webhookPayloadOpts{comment: command, isPR: true}, nil))
		require.Equal(t, http.StatusOK, rr.Code)
		select {
		case body := <-result.comments:
			return body
		case <-time.After(webhookIntegrationPollDeadline):
			require.FailNow(t, "timed out waiting for "+waitingFor)
			return ""
		}
	}}
}

// changeTargetOutsideSchemaBot puts a comment on a column of `events`, so the
// same schema files now plan a different statement.
func (f *prPlanDriftFixture) changeTargetOutsideSchemaBot(t *testing.T) {
	t.Helper()
	_, err := f.db.ExecContext(t.Context(), "ALTER TABLE `events` MODIFY COLUMN `actor_id` bigint unsigned NOT NULL COMMENT 'who acted'")
	require.NoError(t, err, "change the target outside SchemaBot")
}

// requirePausedOnChangedPlan checks the apply comment waits for apply-confirm
// against the plan the database now needs, and that nothing ran.
func (f *prPlanDriftFixture) requirePausedOnChangedPlan(t *testing.T, applied string) {
	t.Helper()
	assert.Contains(t, applied, "**The database changed since this PR's plan at ",
		"the comment says the plan differs from the one the PR showed")
	assert.Contains(t, applied, ", so the apply plans different changes**\n- `events` (alter) now runs a different statement\n",
		"the comment names the table whose statement changed")
	f.requirePausedForConfirmation(t, applied)
}

// requirePausedForConfirmation checks the apply comment waits for
// apply-confirm on the plan the database now needs, and that nothing ran.
func (f *prPlanDriftFixture) requirePausedForConfirmation(t *testing.T, applied string) {
	t.Helper()
	assert.Contains(t, applied, "MODIFY COLUMN `actor_id`", "the comment shows the statement the apply would now run")
	assert.Contains(t, applied, "**Confirmation required** — review the plan above, then confirm manually:\n")
	assert.Contains(t, applied, "schemabot apply-confirm -e staging")

	lock, err := f.svc.Storage().Locks().Get(t.Context(), f.dbName, "mysql")
	require.NoError(t, err)
	require.NotNil(t, lock, "the paused apply keeps the database locked for this PR")
	assert.Equal(t, "octocat/hello-world#1", lock.Owner)
	require.NotEmpty(t, lock.PendingPlanID, "the lock pins the plan apply-confirm loads")
	pinned, err := f.svc.Storage().Plans().Get(t.Context(), lock.PendingPlanID)
	require.NoError(t, err)
	require.NotNil(t, pinned)
	ddl := pinned.FlatDDLChanges()
	require.Len(t, ddl, 1)
	assert.Contains(t, ddl[0].DDL, "MODIFY COLUMN `actor_id`", "apply-confirm runs the plan the paused comment shows")

	var columnComment string
	require.NoError(t, f.db.QueryRowContext(t.Context(),
		"SELECT COLUMN_COMMENT FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'events' AND COLUMN_NAME = 'actor_id'",
		f.dbName).Scan(&columnComment))
	assert.Equal(t, "who acted", columnComment, "the change made outside SchemaBot is still on the target")
	var indexes int
	require.NoError(t, f.db.QueryRowContext(t.Context(),
		"SELECT COUNT(*) FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'events' AND INDEX_NAME = 'idx_actor_id'",
		f.dbName).Scan(&indexes))
	assert.Zero(t, indexes, "nothing ran before the operator confirms")
}

// plansOfThisDatabase returns the stored plans of the fixture's database on
// the PR, which other tests share.
func (f *prPlanDriftFixture) plansOfThisDatabase(t *testing.T) []*storage.Plan {
	t.Helper()
	plans, err := f.svc.Storage().Plans().GetByPR(t.Context(), "octocat/hello-world", 1)
	require.NoError(t, err)
	return slices.DeleteFunc(plans, func(plan *storage.Plan) bool { return plan.Database != f.dbName })
}

// A PR plans an index on `events`. Before anyone applies, a comment is put on
// a column of `events` outside SchemaBot, so the same schema files now plan a different
// statement. An automatic apply of that PR does not run the statement nobody
// was shown: it waits for apply-confirm against a comment that names what
// changed since the PR's plan, and the target is left as it was.
func TestE2EAutomaticApplyPausesWhenTheDatabaseChangedSinceThePRPlan(t *testing.T) {
	f := newPRPlanDriftFixture(t, "webhook_apply_pr_plan_drift")

	planned := f.run("schemabot plan -e staging", "the PR's plan comment")
	require.Contains(t, planned, "idx_actor_id", "the PR's plan shows the index it adds")
	require.NotContains(t, planned, "MODIFY COLUMN")
	shown := f.plansOfThisDatabase(t)
	require.Len(t, shown, 1)
	assert.NotNil(t, shown[0].ShownAt, "the PR's plan is recorded as shown once its comment posts")

	f.changeTargetOutsideSchemaBot(t)

	f.requirePausedOnChangedPlan(t, f.run("schemabot apply -e staging", "the paused apply comment"))
}

// The PR shows a plan of its head that adds an index on `events`. A push then
// moves the head without changing any schema file, so the PR keeps showing
// that comment and no plan of the new head. The database then changes outside
// SchemaBot. An automatic apply of the new head compares against the plan
// behind the comment the PR still shows, and waits for apply-confirm rather
// than running a statement nobody was shown.
func TestE2EAutomaticApplyComparesWithThePlanCommentOfAnEarlierHead(t *testing.T) {
	f := newPRPlanDriftFixture(t, "webhook_apply_pr_plan_carried")

	planned := f.run("schemabot plan -e staging", "the PR's plan comment")
	require.Contains(t, planned, "idx_actor_id", "the PR's plan shows the index it adds")
	visible, err := f.svc.Storage().PlanComments().ListUnretiredForSlot(t.Context(), "octocat/hello-world", 1, f.dbName, storage.DatabaseTypeMySQL)
	require.NoError(t, err)
	require.NotEmpty(t, visible, "the plan comment is tracked as the PR's visible plan")
	assert.Equal(t, "abc123", visible[len(visible)-1].HeadSHA, "the visible comment is of the head that was planned")

	f.pushWithoutSchemaChange(t)
	f.changeTargetOutsideSchemaBot(t)

	applied := f.run("schemabot apply -e staging", "the paused apply comment")
	assert.Contains(t, applied, "**This apply plans different changes from the PR's plan at ",
		"the comment says the plan differs from the one shown for an earlier commit")
	assert.Contains(t, applied, ", made for an earlier commit**\n- `events` (alter) now runs a different statement\n",
		"the comment names the table whose statement changed")
	f.requirePausedForConfirmation(t, applied)
	var applyPlans int
	for _, plan := range f.plansOfThisDatabase(t) {
		if plan.HeadSHA == "def789" {
			applyPlans++
		}
	}
	assert.Equal(t, 1, applyPlans, "the apply planned the new head")
}

// pushWithoutSchemaChange moves the PR to a new head that changes no schema
// file, so the PR keeps the plan comment of its earlier head.
func (f *prPlanDriftFixture) pushWithoutSchemaChange(t *testing.T) {
	t.Helper()
	registerFreshBaseComparison(t, f.mux, "def789")
	f.result.MovedHeadSHA.Store(new("def789"))
}

// The PR shows a plan of its head, then a push changes no schema file, and
// the database is left as it was. An automatic apply of the new head plans
// what the PR's comment shows, so it runs without waiting for apply-confirm,
// and the apply records that comment as the one it acted on.
func TestE2EAutomaticApplyRunsWhenThePlanCommentOfAnEarlierHeadStillMatches(t *testing.T) {
	f := newPRPlanDriftFixture(t, "webhook_apply_pr_plan_carried_same")

	planned := f.run("schemabot plan -e staging", "the PR's plan comment")
	require.Contains(t, planned, "idx_actor_id", "the PR's plan shows the index it adds")
	visible, err := f.svc.Storage().PlanComments().ListUnretiredForSlot(t.Context(), "octocat/hello-world", 1, f.dbName, storage.DatabaseTypeMySQL)
	require.NoError(t, err)
	require.NotEmpty(t, visible)
	f.pushWithoutSchemaChange(t)

	applied := f.run("schemabot apply -e staging", "the apply comment")
	assert.Contains(t, applied, "**Applying now**", "the apply runs the plan the PR showed")
	assert.NotContains(t, applied, "Confirmation required")
	awaitApplyOn(t, f.svc, f.result, f.dbName, func(apply *storage.Apply) bool {
		return apply.PlanCommentID == visible[len(visible)-1].ID
	}, "the apply records the plan comment the PR showed")
}

// The database changes after the PR's plan, so the apply waits for
// apply-confirm. The confirmed apply records the plan comment the PR shows,
// the same as an apply that ran straight away.
func TestE2EApplyConfirmRecordsThePlanComment(t *testing.T) {
	f := newPRPlanDriftFixture(t, "webhook_apply_confirm_records")
	f.run("schemabot plan -e staging", "the PR's plan comment")
	visible, err := f.svc.Storage().PlanComments().ListUnretiredForSlot(t.Context(), "octocat/hello-world", 1, f.dbName, storage.DatabaseTypeMySQL)
	require.NoError(t, err)
	require.NotEmpty(t, visible)

	f.changeTargetOutsideSchemaBot(t)
	f.requirePausedForConfirmation(t, f.run("schemabot apply -e staging", "the paused apply comment"))
	f.run("schemabot apply-confirm -e staging", "the apply-confirm comment")

	awaitApplyOn(t, f.svc, f.result, f.dbName, func(apply *storage.Apply) bool {
		return apply.PlanCommentID == visible[len(visible)-1].ID
	}, "apply-confirm records the plan comment the PR shows")
}

// Reading the PR's plan comments fails as the apply is made. The apply still
// runs and records no plan comment, so clean-up judges it by recorded times.
func TestE2EApplyRecordsNoPlanCommentWhenItCannotBeRead(t *testing.T) {
	f, failing := newPlanCommentFailureFixture(t, "webhook_apply_record_unreadable")
	f.run("schemabot plan -e staging", "the PR's plan comment")

	failing.failList.Store(true)
	applied := f.run("schemabot apply -e staging", "the apply comment")
	require.Contains(t, applied, "**Applying now**")
	awaitApplyOn(t, f.svc, f.result, f.dbName, func(apply *storage.Apply) bool {
		return apply.PlanCommentID == 0
	}, "the apply runs and records no plan comment")
}

// planCommentFailureStorage fails recording a posted plan comment while
// failInsert is set, and reading the tracked plan comments while failList is
// set, as a storage outage would.
type planCommentFailureStorage struct {
	storage.Storage
	failInsert, failList *atomic.Bool
}

func (s *planCommentFailureStorage) PlanComments() storage.PlanCommentStore {
	return &planCommentFailurePlanComments{PlanCommentStore: s.Storage.PlanComments(), storage: s}
}

type planCommentFailurePlanComments struct {
	storage.PlanCommentStore
	storage *planCommentFailureStorage
}

func (p *planCommentFailurePlanComments) Insert(ctx context.Context, comment *storage.PlanComment) error {
	if p.storage.failInsert.Load() {
		return errors.New("plan comments store unavailable")
	}
	return p.PlanCommentStore.Insert(ctx, comment)
}

func (p *planCommentFailurePlanComments) ListUnretiredForSlot(ctx context.Context, repo string, pr int, database, databaseType string) ([]*storage.PlanComment, error) {
	if p.storage.failList.Load() {
		return nil, errors.New("plan comments store unavailable")
	}
	return p.PlanCommentStore.ListUnretiredForSlot(ctx, repo, pr, database, databaseType)
}

func newPlanCommentFailureFixture(t *testing.T, dbName string) (*prPlanDriftFixture, *planCommentFailureStorage) {
	t.Helper()
	failing := &planCommentFailureStorage{failInsert: &atomic.Bool{}, failList: &atomic.Bool{}}
	f := newPRPlanDriftFixtureWithStorage(t, dbName, func(inner storage.Storage) storage.Storage {
		failing.Storage = inner
		return failing
	})
	return f, failing
}

// The PR's plan comment posts, but recording it as the PR's tracked plan
// comment fails, so no tracked comment says which plan the PR shows. A push
// then changes no schema file and the database changes outside SchemaBot. An
// automatic apply of the new head does not take the PR as having shown
// nothing: it waits for apply-confirm against a comment that says SchemaBot
// could not confirm which plan the PR showed last.
func TestE2EAutomaticApplyPausesWhenThePlanCommentOfAnEarlierHeadWasNotTracked(t *testing.T) {
	f, failing := newPlanCommentFailureFixture(t, "webhook_apply_pr_plan_untracked")

	failing.failInsert.Store(true)
	planned := f.run("schemabot plan -e staging", "the PR's plan comment")
	require.Contains(t, planned, "idx_actor_id", "the PR's plan comment posts")
	failing.failInsert.Store(false)
	visible, err := f.svc.Storage().PlanComments().ListUnretiredForSlot(t.Context(), "octocat/hello-world", 1, f.dbName, storage.DatabaseTypeMySQL)
	require.NoError(t, err)
	require.Empty(t, visible, "recording the posted comment failed")

	f.pushWithoutSchemaChange(t)
	f.changeTargetOutsideSchemaBot(t)

	applied := f.run("schemabot apply -e staging", "the paused apply comment")
	assert.Contains(t, applied, "**SchemaBot could not confirm which plan this PR showed last**",
		"the comment says why the apply waits")
	f.requirePausedForConfirmation(t, applied)
}

// The PR shows a plan of its head, then a push changes no schema file, and
// reading the PR's tracked plan comments fails when the apply looks for the
// comment the PR still shows. The apply does not run as if the PR had shown
// nothing: it waits for apply-confirm.
func TestE2EAutomaticApplyPausesWhenThePlanCommentsCannotBeRead(t *testing.T) {
	f, failing := newPlanCommentFailureFixture(t, "webhook_apply_pr_plan_unreadable")

	planned := f.run("schemabot plan -e staging", "the PR's plan comment")
	require.Contains(t, planned, "idx_actor_id", "the PR's plan shows the index it adds")
	f.pushWithoutSchemaChange(t)
	f.changeTargetOutsideSchemaBot(t)

	failing.failList.Store(true)
	applied := f.run("schemabot apply -e staging", "the paused apply comment")
	failing.failList.Store(false)
	assert.Contains(t, applied, "**The plan this PR showed before this apply could not be read**",
		"the comment says why the apply waits")
	f.requirePausedForConfirmation(t, applied)
}

// The PR shows a plan that adds an index on `events`. The database then
// changes outside SchemaBot, and a re-plan of the same head is stored but its
// comment fails to post, so the PR still shows only the index. An automatic
// apply compares against the plan the PR showed, not the re-plan nobody saw,
// and waits for apply-confirm.
func TestE2EAutomaticApplyComparesWithThePlanWhoseCommentPosted(t *testing.T) {
	f := newPRPlanDriftFixture(t, "webhook_apply_pr_plan_unposted")

	planned := f.run("schemabot plan -e staging", "the PR's plan comment")
	require.Contains(t, planned, "idx_actor_id", "the PR's plan shows the index it adds")

	f.changeTargetOutsideSchemaBot(t)
	f.result.FailCommentPost.Store(true)
	unposted := f.run("schemabot plan -e staging", "the re-plan's comment, which GitHub rejects")
	require.Contains(t, unposted, "MODIFY COLUMN `actor_id`", "the re-plan plans the statement the database now needs")
	f.result.FailCommentPost.Store(false)

	plans := f.plansOfThisDatabase(t)
	require.Len(t, plans, 2, "both plans are stored")
	for _, plan := range plans {
		ddl := plan.FlatDDLChanges()
		require.Len(t, ddl, 1)
		if strings.Contains(ddl[0].DDL, "MODIFY COLUMN") {
			assert.Nil(t, plan.ShownAt, "the re-plan whose comment failed was never shown")
			assert.Nil(t, plan.PostingAt, "a comment that failed to post leaves no posting record")
		} else {
			assert.NotNil(t, plan.ShownAt, "the PR's plan was shown")
		}
	}

	f.requirePausedOnChangedPlan(t, f.run("schemabot apply -e staging", "the paused apply comment"))
}

// markShownFailureStorage fails every write of a plan's shown record while
// fail is set, as a storage outage right after a comment posts would.
type markShownFailureStorage struct {
	storage.Storage
	fail *atomic.Bool
}

func (s *markShownFailureStorage) Plans() storage.PlanStore {
	return &markShownFailurePlans{PlanStore: s.Storage.Plans(), fail: s.fail}
}

type markShownFailurePlans struct {
	storage.PlanStore
	fail *atomic.Bool
}

func (p *markShownFailurePlans) MarkShown(ctx context.Context, planIdentifiers []string) error {
	if p.fail.Load() {
		return errors.New("plans store unavailable")
	}
	return p.PlanStore.MarkShown(ctx, planIdentifiers)
}

// The PR's plan comment posts, but recording that it was shown fails, so
// storage cannot say which plan the PR shows. The database then changes
// outside SchemaBot. An automatic apply does not take the PR as having shown
// nothing and run the new statement under its own comment: it waits for
// apply-confirm against a comment that says SchemaBot could not confirm which
// plan the PR showed last.
func TestE2EAutomaticApplyPausesWhenThePRPlanPostWasNotRecorded(t *testing.T) {
	failMarkShown := &atomic.Bool{}
	f := newPRPlanDriftFixtureWithStorage(t, "webhook_apply_pr_plan_unrecorded", func(inner storage.Storage) storage.Storage {
		return &markShownFailureStorage{Storage: inner, fail: failMarkShown}
	})

	failMarkShown.Store(true)
	planned := f.run("schemabot plan -e staging", "the PR's plan comment")
	require.Contains(t, planned, "idx_actor_id", "the PR's plan comment posts")
	failMarkShown.Store(false)
	plans := f.plansOfThisDatabase(t)
	require.Len(t, plans, 1)
	assert.NotNil(t, plans[0].PostingAt, "the post is recorded before it is made")
	assert.Nil(t, plans[0].ShownAt, "recording the posted comment failed")

	f.changeTargetOutsideSchemaBot(t)

	applied := f.run("schemabot apply -e staging", "the paused apply comment")
	assert.Contains(t, applied, "**SchemaBot could not confirm which plan this PR showed last**",
		"the comment says why the apply waits")
	f.requirePausedForConfirmation(t, applied)
}
