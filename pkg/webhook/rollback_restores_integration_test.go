//go:build integration

package webhook

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	mysql "github.com/block/mysql"
	gh "github.com/google/go-github/v86/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/checkstate"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// rollbackRestoreRefundsTable is the refunds table the PR's apply drops.
const rollbackRestoreRefundsTable = "CREATE TABLE `refunds` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `amount` int NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci"

// rollbackRestoreTargetDB opens the rollback test's app database on the
// shared MySQL target.
func rollbackRestoreTargetDB(t *testing.T, dbName string) *sql.DB {
	t.Helper()
	cfg, err := mysql.ParseDSN(e2eTargetDSN)
	require.NoError(t, err)
	cfg.DBName = dbName
	db, err := sql.Open("block-mysql", cfg.FormatDSN())
	require.NoError(t, err)
	require.NoError(t, db.PingContext(t.Context()))
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// seedCompletedRefundsDrop creates users and refunds (with three rows) on the
// target, then runs PR octocat/hello-world#1's apply of usersSchema with
// refunds.sql deleted through to completion. The quarantine moves refunds
// aside, and the test waits until its copy is recorded. It returns the
// completed apply.
func seedCompletedRefundsDrop(t *testing.T, svc *api.Service, dbName, usersSchema string) *storage.Apply {
	t.Helper()
	ctx := t.Context()
	createRollbackTestUsersTable(t, dbName)
	db := rollbackRestoreTargetDB(t, dbName)
	_, err := db.ExecContext(ctx, rollbackRestoreRefundsTable)
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, "INSERT INTO `refunds` (`amount`) VALUES (100), (250), (75)")
	require.NoError(t, err)

	prNumber := int32(1)
	planResp, err := svc.ExecutePlan(ctx, api.PlanRequest{
		Database:    dbName,
		Environment: "staging",
		Type:        "mysql",
		Repository:  "octocat/hello-world",
		PullRequest: &prNumber,
		SchemaFiles: map[string]*ternv1.SchemaFiles{
			dbName: {Files: map[string]string{"users.sql": usersSchema}},
		},
	})
	require.NoError(t, err)
	applyResp, applyID, err := svc.ExecuteApply(ctx, api.ApplyRequest{
		PlanID:      planResp.PlanID,
		Environment: "staging",
		Options:     map[string]string{"allow_unsafe": "true"},
	})
	require.NoError(t, err)
	require.True(t, applyResp.Accepted)

	var apply *storage.Apply
	require.Eventually(t, func() bool {
		apply, err = svc.Storage().Applies().Get(ctx, applyID)
		return err == nil && apply != nil && apply.State == "completed"
	}, 30*time.Second, 500*time.Millisecond, "the apply dropping refunds should complete")
	require.Eventually(t, func() bool { return refundsCopyQuarantined(t, svc, applyID) },
		30*time.Second, 200*time.Millisecond, "the apply should record the quarantined copy of refunds")
	return apply
}

// refundsCopyQuarantined reports whether the apply's records hold the copy of
// refunds quarantined.
func refundsCopyQuarantined(t *testing.T, svc *api.Service, applyID int64) bool {
	t.Helper()
	drops, err := svc.Storage().PendingDrops().ListByApply(t.Context(), applyID)
	require.NoError(t, err)
	for _, drop := range drops {
		if drop.TableName != "refunds" {
			continue
		}
		targets, err := svc.Storage().PendingDrops().ListTargets(t.Context(), drop.ID)
		require.NoError(t, err)
		return len(targets) == 1 && targets[0].State == storage.PendingDropTargetQuarantined
	}
	return false
}

// rollbackRestoreFlow is a PR whose apply dropped refunds, with a fake GitHub
// and a handler ready for rollback comments.
type rollbackRestoreFlow struct {
	svc    *api.Service
	h      *Handler
	result *planFlowResult
	db     *sql.DB
	dbName string
	apply  *storage.Apply
}

// newRollbackRestoreFlow runs the PR's apply of usersAfter, which also drops
// refunds, with the PR's check stored as passing.
func newRollbackRestoreFlow(t *testing.T, dbName, usersAfter string) *rollbackRestoreFlow {
	t.Helper()
	svc := setupE2EServiceOpts(t, dbName, e2eServiceOpts{pendingDrops: true})
	seedCheck(t, svc, dbName, "staging", "success")
	apply := seedCompletedRefundsDrop(t, svc, dbName, usersAfter)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")
	result := setupFakeGitHubForPlan(t, mux, map[string]string{"users.sql": usersAfter},
		fmt.Sprintf("database: %s\ntype: mysql\n", dbName), dbName)
	return &rollbackRestoreFlow{
		svc: svc, h: newE2EHandler(t, svc, client), result: result,
		db: rollbackRestoreTargetDB(t, dbName), dbName: dbName, apply: apply,
	}
}

func (f *rollbackRestoreFlow) comment(t *testing.T, body string) {
	t.Helper()
	rr := httptest.NewRecorder()
	f.h.ServeHTTP(rr, buildWebhookRequest(t, webhookPayloadOpts{comment: body, isPR: true}, nil))
	require.Equal(t, http.StatusOK, rr.Code)
}

func (f *rollbackRestoreFlow) requireRefundsRestored(t *testing.T) {
	t.Helper()
	var amounts int
	require.NoError(t, f.db.QueryRowContext(t.Context(), "SELECT SUM(`amount`) FROM `refunds`").Scan(&amounts))
	assert.Equal(t, 425, amounts, "refunds must come back with the rows it had when it was dropped")
}

// requireCheckBlockedByRollback asserts the PR's stored check state blocks
// merge with the reason only a fresh plan finding no diff lifts (MG-7).
func (f *rollbackRestoreFlow) requireCheckBlockedByRollback(t *testing.T) {
	t.Helper()
	check, err := f.svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", f.dbName)
	require.NoError(t, err)
	require.NotNil(t, check)
	assert.Equal(t, "completed", check.Status)
	assert.Equal(t, "action_required", check.Conclusion)
	assert.Equal(t, checkstate.BlockRollbackCompleted, check.BlockingReason)
}

// A PR's apply dropped refunds while the quarantine was on. Rolling it back
// from a PR comment plans a restore of refunds' quarantined copy, and
// rollback-confirm restores it with its rows. Restoring was all the rollback
// had to do, so its rollback apply is stored already completed, with no tasks
// to run: the confirm releases the lock itself, the apply records the merge
// gate request that re-plans the target's other PRs, and the PR's check stays
// blocked by the completed rollback until a fresh plan shows the target.
func TestE2ERollbackConfirmRestoresADroppedTableWithItsRows(t *testing.T) {
	f := newRollbackRestoreFlow(t, "webhook_rbrestore_only", rollbackTestSchemaWithoutIndex)

	f.comment(t, fmt.Sprintf("schemabot rollback %s -e staging", f.apply.ApplyIdentifier))
	plan := awaitCommentContaining(t, f.result, "Rollback Plan")
	assert.Contains(t, plan, "restores these tables from quarantine with their rows, before it runs anything else:")
	assert.Contains(t, plan, fmt.Sprintf("`%s.refunds`", f.dbName))
	assert.Contains(t, plan, "📋 **Plan**: **1** table to restore")
	assert.NotContains(t, plan, "CREATE TABLE")

	f.comment(t, "schemabot rollback-confirm -e staging")
	done := awaitCommentContaining(t, f.result, "## Rollback Complete")
	assert.Contains(t, done, "Restored from quarantine with their rows:")
	assert.Contains(t, done, "Rollback complete: restoring these tables was all it had to do. Lock released.")

	f.requireRefundsRestored(t)
	lock, err := f.svc.Storage().Locks().Get(t.Context(), f.dbName, "mysql")
	require.NoError(t, err)
	assert.Nil(t, lock, "a rollback that only restored releases its lock")
	rollback := f.requireRestoreOnlyRollbackStored(t)
	request, err := f.svc.Storage().MergeGateRequests().GetByApplyID(t.Context(), rollback.ID)
	require.NoError(t, err)
	require.NotNil(t, request, "the completed rollback records the merge gate request")
	assert.Equal(t, f.dbName, request.DatabaseName)
	assert.Equal(t, "staging", request.Environment)
	// The completed rollback's check refresh runs in the background; once it
	// finishes, the check still blocks with the completed rollback's reason.
	drainCtx, cancel := context.WithTimeout(t.Context(), webhookIntegrationPollDeadline)
	defer cancel()
	f.h.DrainInProcessWebhookWork(drainCtx)
	require.NoError(t, drainCtx.Err(), "the completed rollback's check refresh finishes")
	f.requireCheckBlockedByRollback(t)
}

// A restore-only rollback-confirm stored its completed apply but stopped
// before it released the lock, so the lock still pins the rollback plan. The
// next rollback-confirm finishes it: it releases the lock and names refunds as
// restored, rather than answering that the rollback already ran and leaving
// the database locked. It stores no second apply and restores nothing again.
func TestE2ERollbackConfirmFinishesARestoreOnlyRollbackThatKeptItsLock(t *testing.T) {
	f := newRollbackRestoreFlow(t, "webhook_rbrestore_relock", rollbackTestSchemaWithoutIndex)
	f.comment(t, fmt.Sprintf("schemabot rollback %s -e staging", f.apply.ApplyIdentifier))
	awaitCommentContaining(t, f.result, "Rollback Plan")
	pinned, err := f.svc.Storage().Locks().Get(t.Context(), f.dbName, "mysql")
	require.NoError(t, err)
	require.NotNil(t, pinned, "the rollback plan is pinned by the lock")
	f.comment(t, "schemabot rollback-confirm -e staging")
	awaitCommentContaining(t, f.result, "## Rollback Complete")
	require.NoError(t, f.svc.Storage().Locks().Acquire(t.Context(), pinned), "put back the lock the confirm stopped before releasing")

	f.comment(t, "schemabot rollback-confirm -e staging")
	done := awaitCommentContaining(t, f.result, "## Rollback Complete")
	assert.Contains(t, done, fmt.Sprintf("`%s.refunds`", f.dbName))
	assert.Contains(t, done, "Rollback complete: restoring these tables was all it had to do. Lock released.")

	lock, err := f.svc.Storage().Locks().Get(t.Context(), f.dbName, "mysql")
	require.NoError(t, err)
	assert.Nil(t, lock, "the second confirm releases the lock the first one kept")
	f.requireRestoreOnlyRollbackStored(t)
	f.requireRefundsRestored(t)
}

// requireRestoreOnlyRollbackStored returns the one rollback apply stored for
// the target, which is completed and has no tasks.
func (f *rollbackRestoreFlow) requireRestoreOnlyRollbackStored(t *testing.T) *storage.Apply {
	t.Helper()
	applies, err := f.svc.Storage().Applies().GetByDatabase(t.Context(), f.dbName, "mysql", "staging")
	require.NoError(t, err)
	var rollbacks []*storage.Apply
	for _, a := range applies {
		if a.IsRollback() {
			rollbacks = append(rollbacks, a)
		}
	}
	require.Len(t, rollbacks, 1, "a rollback that only restores is stored as one apply")
	rollback := rollbacks[0]
	assert.Equal(t, state.Apply.Completed, rollback.State)
	assert.NotNil(t, rollback.CompletedAt)
	tasks, err := f.svc.Storage().Tasks().GetByApplyID(t.Context(), rollback.ID)
	require.NoError(t, err)
	assert.Empty(t, tasks, "a rollback that only restores has no tasks to run")
	return rollback
}

// A PR's apply dropped refunds and added an index to users. Its rollback
// restores refunds with its rows first, says so on the PR, then runs the rest
// of the rollback as an apply that drops the index. The check stays blocked
// once the rollback completes.
func TestE2ERollbackConfirmRestoresADroppedTableThenRunsTheRest(t *testing.T) {
	f := newRollbackRestoreFlow(t, "webhook_rbrestore_mixed", rollbackTestSchemaWithIndex)

	f.comment(t, fmt.Sprintf("schemabot rollback %s -e staging", f.apply.ApplyIdentifier))
	plan := awaitCommentContaining(t, f.result, "Rollback Plan")
	assert.Contains(t, plan, fmt.Sprintf("`%s.refunds`", f.dbName))
	assert.Contains(t, plan, "DROP INDEX `idx_name`")

	f.comment(t, "schemabot rollback-confirm -e staging --allow-unsafe")
	restored := awaitCommentContaining(t, f.result, "## Tables Restored")
	assert.Contains(t, restored, "The rest of the rollback starts next.")
	f.requireRefundsRestored(t)
	awaitCommentContaining(t, f.result, "Rollback Complete")

	var indexes int
	require.NoError(t, f.db.QueryRowContext(t.Context(),
		"SELECT COUNT(*) FROM information_schema.statistics WHERE table_schema = DATABASE() AND table_name = 'users' AND index_name = 'idx_name'").Scan(&indexes))
	assert.Zero(t, indexes, "the rest of the rollback drops the index the apply added")
	require.Eventually(t, func() bool {
		check, err := f.svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", f.dbName)
		return err == nil && check != nil && check.Status == "completed"
	}, 30*time.Second, 200*time.Millisecond, "the rollback apply should finish with the check")
	f.requireCheckBlockedByRollback(t)
}
