//go:build integration

package webhook

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"testing"

	gh "github.com/google/go-github/v86/github"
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
)

// closeAfterSettleHandler returns a handler over real storage whose GitHub
// serves pr as closed, merged or not, and accepts aggregate Check Run writes.
// It clears the PR's rows before and after the test.
func closeAfterSettleHandler(t *testing.T, pr int, merged bool) (*Handler, storage.Storage) {
	t.Helper()
	ctx := t.Context()

	db, err := sql.Open("block-mysql", e2eSchemabotDSN)
	require.NoError(t, err)
	require.NoError(t, db.PingContext(ctx))
	t.Cleanup(func() { _ = db.Close() })

	clear := func(c context.Context) {
		for _, stmt := range []string{
			"DELETE FROM checks WHERE repository = ? AND pull_request = ?",
			"DELETE FROM applies WHERE repository = ? AND pull_request = ?",
			"DELETE FROM locks WHERE repository = ? AND pull_request = ?",
		} {
			_, err := db.ExecContext(c, stmt, closeAfterSettleRepo, pr)
			require.NoError(t, err)
		}
	}
	clear(ctx)
	t.Cleanup(func() { clear(context.WithoutCancel(ctx)) })

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	mux.HandleFunc(fmt.Sprintf("GET /repos/%s/pulls/%d", closeAfterSettleRepo, pr), func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(gh.PullRequest{
			Head:   &gh.PullRequestBranch{Ref: new("feature-branch"), SHA: new(closeAfterSettleHeadSHA)},
			Base:   &gh.PullRequestBranch{Ref: new("main"), SHA: new("base456"), Repo: &gh.Repository{DefaultBranch: new("main")}},
			User:   &gh.User{Login: new("testuser")},
			State:  new("closed"),
			Merged: new(merged),
		})
	})
	mux.HandleFunc("POST /repos/"+closeAfterSettleRepo+"/check-runs", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
	})

	st := mysqlstore.New(db)
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	svc := api.New(st, &api.ServerConfig{}, nil, logger)
	ghc := gh.NewClient(nil)
	ghc.BaseURL, err = url.Parse(server.URL + "/")
	require.NoError(t, err)
	factory := &fakeClientFactory{client: ghclient.NewInstallationClient(ghc, logger)}
	h := NewHandler(svc, factory, nil, logger, WithInsecureSkipSignatureVerification())
	drainWebhookWorkOnCleanup(t, h)
	return h, st
}

// seedRunningApplyWithPlanOnlyRow stores what a PR holds while its apply on
// the orders database runs: the lock, the running apply, the apply's stored
// check row, and a plan-only row for the billing database.
func seedRunningApplyWithPlanOnlyRow(t *testing.T, st storage.Storage, pr int) *storage.Apply {
	t.Helper()
	ctx := t.Context()

	require.NoError(t, st.Locks().Acquire(ctx, &storage.Lock{
		DatabaseName: closeAfterSettleOrdersDB,
		DatabaseType: storage.DatabaseTypeMySQL,
		Repository:   closeAfterSettleRepo,
		PullRequest:  pr,
		Owner:        fmt.Sprintf("%s#%d", closeAfterSettleRepo, pr),
	}))
	lock, err := st.Locks().Get(ctx, closeAfterSettleOrdersDB, storage.DatabaseTypeMySQL)
	require.NoError(t, err)
	require.NotNil(t, lock)

	apply := &storage.Apply{
		ApplyIdentifier: "apply-close-after-settle",
		LockID:          lock.ID,
		Database:        closeAfterSettleOrdersDB,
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
		DatabaseName: closeAfterSettleOrdersDB,
		ApplyID:      apply.ID,
		HasChanges:   true,
		Status:       checkStatusInProgress,
	}))
	require.NoError(t, st.Checks().Upsert(ctx, &storage.Check{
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

// storedCloseAfterSettleCheck reads the PR's stored check row for database.
func storedCloseAfterSettleCheck(t *testing.T, st storage.Storage, pr int, database string) *storage.Check {
	t.Helper()
	row, err := st.Checks().Get(t.Context(), closeAfterSettleRepo, pr, closeAfterSettleEnv, storage.DatabaseTypeMySQL, database)
	require.NoError(t, err)
	return row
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
