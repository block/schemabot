//go:build integration

package webhook

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	gh "github.com/google/go-github/v93/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/storage/mysqlstore"
)

const (
	closeAfterSettleRepo      = "octocat/close-after-settle"
	closeAfterSettleOrdersDB  = "close_after_settle_orders"
	closeAfterSettleBillingDB = "close_after_settle_billing"
	closeAfterSettleEnv       = "production"
	closeAfterSettleHeadSHA   = "headsha1"
	closeAfterSettleInstall   = 4242
	closeAfterSettleAppSlug   = "schemabot"
)

// closeAfterSettleHandler returns a handler over real storage whose GitHub
// serves pr as closed, merged or not, and accepts aggregate Check Run writes.
// It clears the PR's rows before and after the test.
func closeAfterSettleHandler(t *testing.T, pr int, merged bool) (*Handler, storage.Storage) {
	t.Helper()
	h, st, _ := closeAfterSettleHandlerWith(t, pr, closeAfterSettleGitHub{merged: merged})
	return h, st
}

// closeAfterSettleGitHub is what the fake GitHub serves for the PR.
type closeAfterSettleGitHub struct {
	merged bool
	// state answers each read of the PR with the state GitHub reports. Unset,
	// every read finds the PR closed.
	state func() string
	// fork serves the PR from an untrusted fork whose head moved past the
	// commit the apply started on.
	fork bool
	// failCheckRunWrites, while set, fails every aggregate Check Run write.
	failCheckRunWrites *atomic.Bool
	// wrap, when set, wraps the storage the handler uses.
	wrap func(storage.Storage) storage.Storage
}

// closeAfterSettleHandlerWith is closeAfterSettleHandler for the GitHub that
// gitHub describes. It also returns the handler's log.
func closeAfterSettleHandlerWith(t *testing.T, pr int, gitHub closeAfterSettleGitHub) (*Handler, storage.Storage, *syncBuffer) {
	t.Helper()
	ctx := t.Context()

	db, err := sql.Open("block-mysql", e2eSchemabotDSN)
	require.NoError(t, err)
	require.NoError(t, db.PingContext(ctx))
	t.Cleanup(func() { _ = db.Close() })

	clearPRRows := func(c context.Context) {
		for _, stmt := range []string{
			"DELETE FROM checks WHERE repository = ? AND pull_request = ?",
			"DELETE FROM applies WHERE repository = ? AND pull_request = ?",
			"DELETE FROM locks WHERE repository = ? AND pull_request = ?",
		} {
			_, err := db.ExecContext(c, stmt, closeAfterSettleRepo, pr)
			require.NoError(t, err)
		}
	}
	clearPRRows(ctx)
	t.Cleanup(func() { clearPRRows(context.WithoutCancel(ctx)) })

	state := gitHub.state
	if state == nil {
		state = func() string { return "closed" }
	}
	head := &gh.PullRequestBranch{Ref: new("feature-branch"), SHA: new(closeAfterSettleHeadSHA)}
	association := "MEMBER"
	if gitHub.fork {
		head = &gh.PullRequestBranch{Ref: new("feature-branch"), SHA: new("fork-push-sha"), Repo: &gh.Repository{FullName: new("stranger/close-after-settle")}}
		association = "CONTRIBUTOR"
	}
	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	mux.HandleFunc(fmt.Sprintf("GET /repos/%s/pulls/%d", closeAfterSettleRepo, pr), func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(gh.PullRequest{
			Head:              head,
			Base:              &gh.PullRequestBranch{Ref: new("main"), SHA: new("base456"), Repo: &gh.Repository{DefaultBranch: new("main"), FullName: new(closeAfterSettleRepo)}},
			User:              &gh.User{Login: new("testuser")},
			AuthorAssociation: new(association),
			State:             new(state()),
			Merged:            new(gitHub.merged),
		})
	})
	mux.HandleFunc(fmt.Sprintf("GET /repos/%s/pulls/%d/files", closeAfterSettleRepo, pr), func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode([]any{})
	})
	// The first aggregate write creates Check Run 99, and every later fold
	// finds it by name and updates it.
	mux.HandleFunc("POST /repos/"+closeAfterSettleRepo+"/check-runs", func(w http.ResponseWriter, _ *http.Request) {
		if gitHub.failCheckRunWrites != nil && gitHub.failCheckRunWrites.Load() {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
	})
	mux.HandleFunc("GET /repos/"+closeAfterSettleRepo+"/commits/{sha}/check-runs", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"total_count": 1, "check_runs": []any{
			map[string]any{"id": 99, "name": "SchemaBot", "app": map[string]any{"slug": closeAfterSettleAppSlug}},
		}})
	})
	mux.HandleFunc("PATCH /repos/"+closeAfterSettleRepo+"/check-runs/99", func(w http.ResponseWriter, _ *http.Request) {
		if gitHub.failCheckRunWrites != nil && gitHub.failCheckRunWrites.Load() {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
	})

	var st storage.Storage = mysqlstore.New(db)
	if gitHub.wrap != nil {
		st = gitHub.wrap(st)
	}
	logs := &syncBuffer{}
	t.Cleanup(func() {
		if t.Failed() {
			t.Log(logs.String())
		}
	})
	logger := slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelInfo}))
	svc := api.New(st, &api.ServerConfig{}, nil, logger)
	ghc := newGitHubClient(t, gh.WithURLs(new(server.URL+"/"), nil))
	factory := &fakeClientFactory{client: ghclient.NewInstallationClientWithSlug(ghc, logger, closeAfterSettleAppSlug)}
	h := NewHandler(svc, factory, nil, logger, WithInsecureSkipSignatureVerification())
	drainWebhookWorkOnCleanup(t, h)
	return h, st, logs
}

// closeCleanupFaultStorage lets a test act inside close cleanup. It fails the
// next failDeletes deletes of listed check rows, which cleanup runs after it
// releases the PR's locks, and calls onWriteCutoff, when set, each time
// cleanup takes its write cutoff just before its live read of the PR.
type closeCleanupFaultStorage struct {
	storage.Storage
	failDeletes   *atomic.Int32
	onWriteCutoff func()
}

func (s closeCleanupFaultStorage) Checks() storage.CheckStore {
	return failingDeleteChecks{CheckStore: s.Storage.Checks(), failDeletes: s.failDeletes}
}

func (s closeCleanupFaultStorage) WriteCutoff(ctx context.Context) (time.Time, error) {
	if s.onWriteCutoff != nil {
		s.onWriteCutoff()
	}
	return s.Storage.WriteCutoff(ctx)
}

type failingDeleteChecks struct {
	storage.CheckStore
	failDeletes *atomic.Int32
}

func (c failingDeleteChecks) DeleteListedIfUnchanged(ctx context.Context, listed []*storage.Check) ([]*storage.Check, error) {
	if c.failDeletes.Add(-1) >= 0 {
		return nil, errors.New("storage unavailable")
	}
	return c.CheckStore.DeleteListedIfUnchanged(ctx, listed)
}

// seedRunningApplyWithPlanOnlyRow stores what a PR holds while its apply on
// the orders database runs: the lock, the running apply, the apply's stored
// check row, and a plan-only row for the billing database.
func seedRunningApplyWithPlanOnlyRow(t *testing.T, st storage.Storage, pr int) *storage.Apply {
	t.Helper()
	apply := seedCloseAfterSettleApply(t, st, pr, closeAfterSettleOrdersDB)
	require.NoError(t, st.Checks().Upsert(t.Context(), &storage.Check{
		Repository:   closeAfterSettleRepo,
		PullRequest:  pr,
		HeadSHA:      closeAfterSettleHeadSHA,
		Environment:  closeAfterSettleEnv,
		DatabaseType: storage.DatabaseTypeMySQL,
		DatabaseName: closeAfterSettleBillingDB,
		HasChanges:   true,
		Status:       checkStatusCompleted,
		Conclusion:   checkConclusionActionRequired,
	}))
	return apply
}

// seedCloseAfterSettleApply stores what a PR holds while its apply on database runs:
// the lock, the running apply, and the apply's stored check row.
func seedCloseAfterSettleApply(t *testing.T, st storage.Storage, pr int, database string) *storage.Apply {
	t.Helper()
	ctx := t.Context()

	require.NoError(t, st.Locks().Acquire(ctx, &storage.Lock{
		DatabaseName: database,
		DatabaseType: storage.DatabaseTypeMySQL,
		Repository:   closeAfterSettleRepo,
		PullRequest:  pr,
		Owner:        fmt.Sprintf("%s#%d", closeAfterSettleRepo, pr),
	}))
	lock, err := st.Locks().Get(ctx, database, storage.DatabaseTypeMySQL)
	require.NoError(t, err)
	require.NotNil(t, lock)

	apply := &storage.Apply{
		ApplyIdentifier: "apply-close-after-settle-" + database,
		LockID:          lock.ID,
		Database:        database,
		DatabaseType:    storage.DatabaseTypeMySQL,
		Repository:      closeAfterSettleRepo,
		PullRequest:     pr,
		Environment:     closeAfterSettleEnv,
		Engine:          storage.EngineSpirit,
		InstallationID:  closeAfterSettleInstall,
		State:           state.Apply.Running,
	}
	apply.ID, err = st.Applies().Create(ctx, apply)
	require.NoError(t, err)

	require.NoError(t, st.Checks().Upsert(ctx, &storage.Check{
		Repository:   closeAfterSettleRepo,
		PullRequest:  pr,
		HeadSHA:      closeAfterSettleHeadSHA,
		Environment:  closeAfterSettleEnv,
		DatabaseType: storage.DatabaseTypeMySQL,
		DatabaseName: database,
		ApplyID:      apply.ID,
		HasChanges:   true,
		Status:       checkStatusInProgress,
	}))
	return apply
}

// storedCloseAfterSettleCheck reads the PR's stored check row for database.
func storedCloseAfterSettleCheck(t *testing.T, st storage.Storage, pr int, database string) *storage.Check {
	t.Helper()
	row, err := st.Checks().Get(t.Context(), closeAfterSettleRepo, pr, closeAfterSettleEnv, storage.DatabaseTypeMySQL, database)
	require.NoError(t, err)
	return row
}

// closeAfterSettleLockHeld reports whether database's lock is still held.
func closeAfterSettleLockHeld(t *testing.T, st storage.Storage, database string) bool {
	t.Helper()
	lock, err := st.Locks().Get(t.Context(), database, storage.DatabaseTypeMySQL)
	require.NoError(t, err)
	return lock != nil
}

// settleCloseAfterSettleApply stores apply as completed and runs the terminal
// observer path for it.
func settleCloseAfterSettleApply(t *testing.T, h *Handler, st storage.Storage, apply *storage.Apply) {
	t.Helper()
	apply.State = state.Apply.Completed
	require.NoError(t, st.Applies().Update(t.Context(), apply))
	h.refreshChecksForTerminalApply(t.Context(), apply, "test close cleanup after apply settles")
}

// closeCleanupWhileApplyRuns runs the close delivery's cleanup while the PR's
// applies run, which keeps everything for them.
func closeCleanupWhileApplyRuns(t *testing.T, h *Handler, pr int, merged bool) {
	t.Helper()
	ran, err := h.runPRCloseCleanup(t.Context(), closeAfterSettleRepo, pr, closeAfterSettleInstall, merged)
	require.NoError(t, err)
	require.True(t, ran, "the close delivery completes while the apply runs")
}

// A PR closes while applies on `orders` and `billing` both run. When the
// `orders` apply settles first, its lock is released, since nothing else holds
// `orders`, and both stored check rows stay while `billing` still runs. When
// `billing` settles, its lock is released too.
func TestPRClosedCleanupReleasesEachLockAsItsApplySettles(t *testing.T) {
	const pr = 33
	h, st := closeAfterSettleHandler(t, pr, false)
	orders := seedCloseAfterSettleApply(t, st, pr, closeAfterSettleOrdersDB)
	billing := seedCloseAfterSettleApply(t, st, pr, closeAfterSettleBillingDB)
	closeCleanupWhileApplyRuns(t, h, pr, false)

	settleCloseAfterSettleApply(t, h, st, orders)
	assert.False(t, closeAfterSettleLockHeld(t, st, closeAfterSettleOrdersDB), "the settled apply's lock is released")
	assert.True(t, closeAfterSettleLockHeld(t, st, closeAfterSettleBillingDB), "the running apply keeps its lock")
	assert.NotNil(t, storedCloseAfterSettleCheck(t, st, pr, closeAfterSettleOrdersDB), "check rows stay while an apply runs")
	assert.NotNil(t, storedCloseAfterSettleCheck(t, st, pr, closeAfterSettleBillingDB), "check rows stay while an apply runs")

	settleCloseAfterSettleApply(t, h, st, billing)
	assert.False(t, closeAfterSettleLockHeld(t, st, closeAfterSettleBillingDB), "the last apply's lock is released")
}

// The cleanup that runs when the apply settles fails after it released the
// lock and before it deleted the plan-only row. The apply's outcome stays owed
// a publish, so the next reconciliation publish runs the cleanup again and it
// finishes.
func TestPRClosedCleanupThatFailsRunsAgainWithTheNextOutcomePublish(t *testing.T) {
	const pr = 34
	failDeletes := &atomic.Int32{}
	h, st, logs := closeAfterSettleHandlerWith(t, pr, closeAfterSettleGitHub{wrap: func(st storage.Storage) storage.Storage {
		return closeCleanupFaultStorage{Storage: st, failDeletes: failDeletes}
	}})
	apply := seedRunningApplyWithPlanOnlyRow(t, st, pr)
	closeCleanupWhileApplyRuns(t, h, pr, false)

	failDeletes.Store(1)
	settleCloseAfterSettleApply(t, h, st, apply)
	assert.False(t, closeAfterSettleLockHeld(t, st, closeAfterSettleOrdersDB), "the cleanup released the lock before it failed")
	assert.NotNil(t, storedCloseAfterSettleCheck(t, st, pr, closeAfterSettleBillingDB), "the failed delete left the plan-only row")
	owed := storedCloseAfterSettleCheck(t, st, pr, closeAfterSettleOrdersDB)
	require.NotNil(t, owed)
	assert.NotEmpty(t, owed.OutcomePublishToken, "the outcome stays owed a publish, so reconciliation finds the apply")
	assert.Contains(t, logs.String(), "some of the PR's locks and stored check state may remain")

	h.republishTerminalApplyOutcome(t.Context(), apply, "unpublished terminal check reconciliation")
	assert.Nil(t, storedCloseAfterSettleCheck(t, st, pr, closeAfterSettleBillingDB), "the cleanup runs again and deletes the plan-only row")
	published := storedCloseAfterSettleCheck(t, st, pr, closeAfterSettleOrdersDB)
	require.NotNil(t, published, "an unmerged close keeps the settled apply's own row")
	assert.Empty(t, published.OutcomePublishToken, "a cleanup that finished records the outcome as published")
}

// A merged PR's apply settles while GitHub refuses the Check Run write, so the
// Check Run does not show the outcome yet. A merged close deletes the apply's
// row, and with it the record that the outcome is owed, so the cleanup waits.
// The next reconciliation publish shows the outcome and then runs the cleanup.
func TestPRClosedCleanupWaitsUntilTheCheckRunShowsTheOutcome(t *testing.T) {
	const pr = 37
	failWrites := &atomic.Bool{}
	h, st, _ := closeAfterSettleHandlerWith(t, pr, closeAfterSettleGitHub{merged: true, failCheckRunWrites: failWrites})
	apply := seedRunningApplyWithPlanOnlyRow(t, st, pr)
	closeCleanupWhileApplyRuns(t, h, pr, true)

	failWrites.Store(true)
	settleCloseAfterSettleApply(t, h, st, apply)
	owed := storedCloseAfterSettleCheck(t, st, pr, closeAfterSettleOrdersDB)
	require.NotNil(t, owed, "the apply's row stays while its outcome is owed a publish")
	assert.NotEmpty(t, owed.OutcomePublishToken)
	assert.True(t, closeAfterSettleLockHeld(t, st, closeAfterSettleOrdersDB), "the cleanup has not run")

	failWrites.Store(false)
	h.republishTerminalApplyOutcome(t.Context(), apply, "unpublished terminal check reconciliation")
	assert.False(t, closeAfterSettleLockHeld(t, st, closeAfterSettleOrdersDB), "the cleanup runs once the outcome is shown")
	assert.Nil(t, storedCloseAfterSettleCheck(t, st, pr, closeAfterSettleOrdersDB), "a merged close deletes the settled apply's passing row")
}

// The PR reopens between the terminal refresh's head read and the cleanup's
// live read. The cleanup skips, so the lock and every stored row stay for the
// reopened PR.
func TestPRClosedCleanupSkipsWhenThePRReopensBeforeItsLiveRead(t *testing.T) {
	const pr = 35
	armed, reopened := &atomic.Bool{}, &atomic.Bool{}
	h, st, logs := closeAfterSettleHandlerWith(t, pr, closeAfterSettleGitHub{
		state: func() string {
			if reopened.Load() {
				return "open"
			}
			return "closed"
		},
		wrap: func(st storage.Storage) storage.Storage {
			return closeCleanupFaultStorage{Storage: st, failDeletes: &atomic.Int32{}, onWriteCutoff: func() {
				if armed.Load() {
					reopened.Store(true)
				}
			}}
		},
	})
	apply := seedRunningApplyWithPlanOnlyRow(t, st, pr)
	closeCleanupWhileApplyRuns(t, h, pr, false)

	armed.Store(true)
	settleCloseAfterSettleApply(t, h, st, apply)
	assert.Contains(t, logs.String(), "close cleanup after the PR's apply settled skipped because the PR is open again")
	assert.True(t, closeAfterSettleLockHeld(t, st, closeAfterSettleOrdersDB), "the reopened PR keeps its lock")
	assert.NotNil(t, storedCloseAfterSettleCheck(t, st, pr, closeAfterSettleBillingDB), "the reopened PR keeps its stored rows")
}

// An apply settles on an open PR from an untrusted fork whose head moved. The
// terminal refresh considers a re-plan, which the fork gate declines, and
// never runs the close cleanup.
func TestTerminalApplyOnAnOpenPRConsidersAReplanNotACleanup(t *testing.T) {
	const pr = 36
	h, st, logs := closeAfterSettleHandlerWith(t, pr, closeAfterSettleGitHub{state: func() string { return "open" }, fork: true})
	apply := seedRunningApplyWithPlanOnlyRow(t, st, pr)

	settleCloseAfterSettleApply(t, h, st, apply)
	assert.Contains(t, logs.String(), "no re-plan after terminal apply: the PR comes from a fork", "the open PR goes to the re-plan check")
	assert.NotContains(t, logs.String(), "close cleanup after the PR's apply settled", "an open PR gets no close cleanup")
	assert.True(t, closeAfterSettleLockHeld(t, st, closeAfterSettleOrdersDB), "the open PR keeps its lock")
}

// A PR closes while an apply on `orders` is running. Close cleanup keeps the
// `orders` lock and every stored check row for the PR, and its delivery
// completes. When the apply then settles, the terminal observer path reads the
// PR, finds it closed, and runs the same close cleanup the close delivery ran:
// the lock is released so other PRs can use `orders`, and the plan-only row for
// `billing` is deleted. A merged PR also loses the settled apply's passing row,
// while an unmerged close keeps every apply-owned row.
func TestPRClosedCleanupRunsWhenTheLastApplySettles(t *testing.T) {
	tests := []struct {
		name   string
		merged bool
		pr     int
		// wantApplyRowKept reports whether the settled apply's own stored row
		// survives the cleanup.
		wantApplyRowKept bool
	}{
		{name: "closed without merge", merged: false, pr: 31, wantApplyRowKept: true},
		{name: "merged", merged: true, pr: 32, wantApplyRowKept: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			h, st := closeAfterSettleHandler(t, tc.pr, tc.merged)
			apply := seedRunningApplyWithPlanOnlyRow(t, st, tc.pr)

			// The close arrives while the apply runs: everything is retained.
			ran, err := h.runPRCloseCleanup(ctx, closeAfterSettleRepo, tc.pr, closeAfterSettleInstall, tc.merged)
			require.NoError(t, err)
			require.True(t, ran, "the close delivery completes while the apply runs")
			lock, err := st.Locks().Get(ctx, closeAfterSettleOrdersDB, storage.DatabaseTypeMySQL)
			require.NoError(t, err)
			require.NotNil(t, lock, "the lock stays held while the apply runs")
			require.NotNil(t, storedCloseAfterSettleCheck(t, st, tc.pr, closeAfterSettleOrdersDB), "the apply's row stays while it runs")
			require.NotNil(t, storedCloseAfterSettleCheck(t, st, tc.pr, closeAfterSettleBillingDB), "the plan-only row stays while an apply runs")

			// The apply settles and the terminal observer path runs.
			apply.State = state.Apply.Completed
			require.NoError(t, st.Applies().Update(ctx, apply))
			h.refreshChecksForTerminalApply(ctx, apply, "test close cleanup after apply settles")

			lock, err = st.Locks().Get(ctx, closeAfterSettleOrdersDB, storage.DatabaseTypeMySQL)
			require.NoError(t, err)
			assert.Nil(t, lock, "the settled apply's lock is released once the PR's last apply ends")
			assert.Nil(t, storedCloseAfterSettleCheck(t, st, tc.pr, closeAfterSettleBillingDB),
				"the plan-only row is deleted as a close with no apply deletes it")

			orders := storedCloseAfterSettleCheck(t, st, tc.pr, closeAfterSettleOrdersDB)
			if tc.wantApplyRowKept {
				require.NotNil(t, orders, "an unmerged close keeps the settled apply's own row")
				assert.Equal(t, checkConclusionSuccess, orders.Conclusion)
			} else {
				assert.Nil(t, orders, "a merged close deletes the settled apply's passing row")
			}
		})
	}
}
