//go:build integration

package webhook

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"html"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	gh "github.com/google/go-github/v86/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/spirit/pkg/utils"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// An apply command starts an automatic apply. The apply comment says who
// requested it and when they posted the command, and that time stays the
// comment's own: planning and lock acquisition happen after it, so the
// request time never reads later than the lock time.
func TestE2EApplyWithChanges(t *testing.T) {
	dbName := "webhook_apply_changes"
	svc := setupE2EService(t, dbName)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	schemaFiles := map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}

	result := setupFakeGitHubForPlan(t, mux, schemaFiles, schemabotConfig, dbName)

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	installClient := ghclient.NewInstallationClient(client, logger)
	factory := &fakeClientFactory{client: installClient}

	h := NewHandler(svc, factory, nil, logger, WithInsecureSkipSignatureVerification())

	postedAt := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)
	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment:   "schemabot apply -e staging",
		isPR:      true,
		createdAt: postedAt,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "apply started")

	// The apply handler runs as a goroutine — wait for the automatic apply plan comment.
	select {
	case body := <-result.comments:
		assert.Contains(t, body, "## Schema Change Apply")
		assert.Contains(t, body, "*Requested by @testuser at "+postedAt.Format("2006-01-02 15:04:05 UTC"))
		assert.Contains(t, body, "CREATE TABLE")
		assert.Contains(t, body, dbName)
		assert.Contains(t, body, "Lock acquired by")
		assert.Contains(t, body, "Applying now")
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out waiting for apply plan comment")
	}

	// Clean up the lock so it doesn't leak to other tests sharing the same PR
	t.Cleanup(func() {
		_ = svc.Storage().Locks().ForceRelease(context.WithoutCancel(t.Context()), dbName, "mysql")
	})

	// Verify check run was created with action_required
	select {
	case cr := <-result.checkRuns:
		assert.Contains(t, cr.Name, "SchemaBot")
		assert.Equal(t, "completed", cr.Status)
		assert.Equal(t, "action_required", cr.Conclusion)
	case <-time.After(10 * time.Second):
		require.FailNow(t, "timed out waiting for check run")
	}
}

// TestE2EApplyRejectedOnClosedPR verifies the closed-PR apply gate: an apply
// command on a closed PR must be rejected with an explicit comment before any
// plan, lock, or execution work happens. A closed PR's schema changes have no
// path to the base branch, and its close-time lock cleanup has already run, so
// an apply from it would push unmergeable schema and orphan the database lock.
func TestE2EApplyRejectedOnClosedPR(t *testing.T) {
	dbName := "webhook_apply_closed_pr"
	svc := setupE2EService(t, dbName)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	schemaFiles := map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}

	result := setupFakeGitHubForPlan(t, mux, schemaFiles, schemabotConfig, dbName)
	closedState := "closed"
	result.PRState.Store(&closedState)

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	installClient := ghclient.NewInstallationClient(client, logger)
	factory := &fakeClientFactory{client: installClient}

	h := NewHandler(svc, factory, nil, logger, WithInsecureSkipSignatureVerification())

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot apply -e staging",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	select {
	case body := <-result.comments:
		assert.Contains(t, body, "PR Is Closed")
		assert.Contains(t, body, "open PRs")
		assert.NotContains(t, body, "Applying now")
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out waiting for closed-PR rejection comment")
	}

	// The rejected apply must not have acquired the database lock.
	lock, err := svc.Storage().Locks().Get(t.Context(), dbName, "mysql")
	require.NoError(t, err)
	assert.Nil(t, lock)
}

// TestE2EApplyConfirmRejectedOnClosedPR verifies the closed-PR gate also
// covers the manual confirmation path: apply-confirm on a closed PR is
// rejected before any lock or freshness handling, so a confirmation comment
// cannot execute a pending apply after the PR closes.
func TestE2EApplyConfirmRejectedOnClosedPR(t *testing.T) {
	dbName := "webhook_applyconfirm_closed_pr"
	svc := setupE2EService(t, dbName)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	schemaFiles := map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}

	result := setupFakeGitHubForPlan(t, mux, schemaFiles, schemabotConfig, dbName)
	closedState := "closed"
	result.PRState.Store(&closedState)

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	installClient := ghclient.NewInstallationClient(client, logger)
	factory := &fakeClientFactory{client: installClient}

	h := NewHandler(svc, factory, nil, logger, WithInsecureSkipSignatureVerification())

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot apply-confirm -e staging",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	select {
	case body := <-result.comments:
		assert.Contains(t, body, "PR Is Closed")
		assert.Contains(t, body, "open PRs")
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out waiting for closed-PR rejection comment")
	}

	lock, err := svc.Storage().Locks().Get(t.Context(), dbName, "mysql")
	require.NoError(t, err)
	assert.Nil(t, lock)
}

// TestE2EApplyRejectedOnMergedPR verifies the closed-PR gate's merged flavor:
// GitHub reports a merged PR as closed, so the gate still blocks the apply,
// but the rejection copy must not tell the operator to reopen the PR (a
// merged PR cannot be reopened) or claim its changes can never merge (they
// did). The operator instead gets pointed at opening a new PR.
func TestE2EApplyRejectedOnMergedPR(t *testing.T) {
	dbName := "webhook_apply_merged_pr"
	svc := setupE2EService(t, dbName)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	schemaFiles := map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}

	result := setupFakeGitHubForPlan(t, mux, schemaFiles, schemabotConfig, dbName)
	closedState := "closed"
	result.PRState.Store(&closedState)
	result.PRMerged.Store(true)

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	installClient := ghclient.NewInstallationClient(client, logger)
	factory := &fakeClientFactory{client: installClient}

	h := NewHandler(svc, factory, nil, logger, WithInsecureSkipSignatureVerification())

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot apply -e staging",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	select {
	case body := <-result.comments:
		assert.Contains(t, body, "PR Is Merged")
		assert.Contains(t, body, "open PRs")
		assert.NotContains(t, body, "Reopen this PR")
		assert.NotContains(t, body, "can never merge")
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out waiting for merged-PR rejection comment")
	}

	lock, err := svc.Storage().Locks().Get(t.Context(), dbName, "mysql")
	require.NoError(t, err)
	assert.Nil(t, lock)
}

func TestE2EApplyNoChanges(t *testing.T) {
	dbName := "webhook_apply_nochanges"
	svc := setupE2EService(t, dbName)

	// Pre-create the table so there are no changes
	seedTargetTable(t, dbName,
		"CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci")

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	schemaFiles := map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}

	result := setupFakeGitHubForPlan(t, mux, schemaFiles, schemabotConfig, dbName)

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	installClient := ghclient.NewInstallationClient(client, logger)
	factory := &fakeClientFactory{client: installClient}

	h := NewHandler(svc, factory, nil, logger, WithInsecureSkipSignatureVerification())

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot apply -e staging",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)

	// No changes → should post regular plan comment (not apply plan), no lock acquired
	select {
	case body := <-result.comments:
		assert.Contains(t, body, "No schema changes detected")
		assert.NotContains(t, body, "Lock acquired")
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out waiting for comment")
	}

	// Verify no lock was acquired
	lock, err := svc.Storage().Locks().Get(t.Context(), dbName, "mysql")
	require.NoError(t, err)
	assert.Nil(t, lock, "expected no lock when there are no changes")
}

// TestE2EApplyNoOpPreservesApplyOwnedInProgressCheck proves that when the apply
// command's no-changes branch records its passing check through
// storePlanCheckRecord, an in_progress row owned by a live apply must survive
// untouched — the started apply remains authoritative for the row's terminal
// outcome.
//
// The state is reachable: the active-apply gate only inspects applies while
// this PR holds the lock, so a concurrent apply can claim the row between the
// gate and the no-changes write. The test also pins the call-site choice —
// swapping storePlanCheckRecord for the manual plan path would run
// RecoverApplyOwnedCheckWithNoOpPlan, which releases same-head apply-owned
// rows on exactly this write (completed/success/no-changes), and the ApplyID
// assertion below would fail.
func TestE2EApplyNoOpPreservesApplyOwnedInProgressCheck(t *testing.T) {
	dbName := "webhook_noop_preserves_apply_owned"
	svc := setupE2EService(t, dbName)
	ctx := t.Context()

	// Pre-create the table so the apply command's plan finds no changes.
	seedTargetTable(t, dbName,
		"CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci")

	// A live apply owns the stored check row. The apply must be non-terminal so
	// the pre-plan stale-check reconciliation leaves the row alone, and no lock
	// is seeded so the command skips the active-apply gate and reaches the
	// no-changes branch — the post-gate claim window this test materializes.
	apply := &storage.Apply{
		ApplyIdentifier: "apply-noop-preserve",
		Database:        dbName,
		DatabaseType:    "mysql",
		Environment:     "staging",
		Repository:      "octocat/hello-world",
		PullRequest:     1,
		State:           state.Apply.Running,
		Engine:          "spirit",
	}
	applyID, err := svc.Storage().Applies().Create(ctx, apply)
	require.NoError(t, err)

	// Same head SHA as the fake GitHub PR: the manual plan path's no-op
	// recovery only releases same-head rows, so an old-SHA row would not
	// discriminate the call-site swap this test guards against.
	require.NoError(t, svc.Storage().Checks().Upsert(ctx, &storage.Check{
		Repository:   "octocat/hello-world",
		PullRequest:  1,
		HeadSHA:      "abc123",
		Environment:  "staging",
		DatabaseType: "mysql",
		DatabaseName: dbName,
		CheckRunID:   100,
		ApplyID:      applyID,
		HasChanges:   true,
		Status:       checkStatusInProgress,
	}))

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	schemaFiles := map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}

	result := setupFakeGitHubForPlan(t, mux, schemaFiles, schemabotConfig, dbName)
	h := newE2EHandler(t, svc, client)

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot apply -e staging",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	// The no-changes branch must be the path taken: a regular plan comment,
	// not a blocked-apply comment.
	select {
	case body := <-result.comments:
		assert.Contains(t, body, "No schema changes detected")
		assert.NotContains(t, body, "Apply Blocked")
	case <-time.After(webhookIntegrationPollDeadline):
		require.FailNow(t, "timed out waiting for no-op plan comment")
	}

	// The apply-owned in_progress row survived the no-changes check write
	// untouched: still in_progress, still owned by the live apply, plan facts
	// unchanged. The running apply's terminal update remains the only writer
	// that may complete this row.
	check, err := svc.Storage().Checks().Get(ctx, "octocat/hello-world", 1, "staging", "mysql", dbName)
	require.NoError(t, err)
	require.NotNil(t, check)
	assert.Equal(t, checkStatusInProgress, check.Status,
		"no-op apply plan must not complete a check owned by a live apply")
	assert.Equal(t, applyID, check.ApplyID,
		"no-op apply plan must not release a live apply's ownership claim")
	assert.Equal(t, "abc123", check.HeadSHA)
	assert.True(t, check.HasChanges,
		"no-op apply plan must not rewrite the plan facts on an apply-owned row")
	assert.Empty(t, check.Conclusion)
}

// An apply blocked by another PR's lock tells the requester how that lock is
// released. While the holding PR's apply is still running neither closing it
// nor an unlock can release the lock, so the comment says to wait for it
// first rather than sending the requester to an action that will be refused.
func TestE2EApplyLockConflictDifferentPR(t *testing.T) {
	cases := []struct {
		name         string
		dbName       string
		holderApply  string
		applyPR      int
		wantRelease  string
		notInComment string
	}{
		{
			name:         "holder apply finished",
			dbName:       "webhook_apply_conflict",
			holderApply:  state.Apply.Completed,
			wantRelease:  "\nThe lock is released when that PR is merged or closed, or when `schemabot unlock` is commented on it.\n",
			notInComment: "still running",
		},
		{
			name:        "holder apply running",
			dbName:      "webhook_apply_conflict_running",
			holderApply: state.Apply.Running,
			wantRelease: "\nThat PR's apply `apply-webhook_apply_conflict_running` is still running. Once it finishes, the lock is released " +
				"when that PR is merged or closed, or when `schemabot unlock` is commented on it.\n",
		},
		{
			// A running apply left by a different PR is named without being
			// attributed to the lock holder, whose own apply finished.
			name:        "another PR's apply running",
			dbName:      "webhook_apply_conflict_orphan",
			holderApply: state.Apply.Running,
			applyPR:     7,
			wantRelease: "\nApply `apply-webhook_apply_conflict_orphan` is still running on this database. Once it finishes, the lock is released " +
				"when that PR is merged or closed, or when `schemabot unlock` is commented on it.\n",
			notInComment: "That PR's apply",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dbName := tc.dbName
			svc := setupE2EService(t, dbName)

			// Pre-acquire a lock from a different PR, with that PR's apply
			// recorded on the database.
			err := svc.Storage().Locks().Acquire(t.Context(), &storage.Lock{
				DatabaseName: dbName,
				DatabaseType: "mysql",
				Repository:   "other-org/other-repo",
				PullRequest:  42,
				Owner:        "other-org/other-repo#42",
			})
			require.NoError(t, err)
			t.Cleanup(func() {
				_ = svc.Storage().Locks().ForceRelease(context.WithoutCancel(t.Context()), dbName, "mysql")
			})
			applyPR := 42
			if tc.applyPR != 0 {
				applyPR = tc.applyPR
			}
			_, err = svc.Storage().Applies().Create(t.Context(), &storage.Apply{
				ApplyIdentifier: "apply-" + dbName,
				Database:        dbName,
				DatabaseType:    "mysql",
				Repository:      "other-org/other-repo",
				PullRequest:     applyPR,
				Environment:     "staging",
				Engine:          storage.EngineSpirit,
				State:           tc.holderApply,
			})
			require.NoError(t, err)

			mux := http.NewServeMux()
			server := httptest.NewServer(mux)
			t.Cleanup(server.Close)

			client := gh.NewClient(nil)
			client.BaseURL, _ = url.Parse(server.URL + "/")

			schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
			schemaFiles := map[string]string{
				"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
			}

			result := setupFakeGitHubForPlan(t, mux, schemaFiles, schemabotConfig, dbName)

			logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
			installClient := ghclient.NewInstallationClient(client, logger)
			factory := &fakeClientFactory{client: installClient}

			h := NewHandler(svc, factory, nil, logger, WithInsecureSkipSignatureVerification())

			req := buildWebhookRequest(t, webhookPayloadOpts{
				comment: "schemabot apply -e staging",
				isPR:    true,
			}, nil)

			rr := httptest.NewRecorder()
			h.ServeHTTP(rr, req)

			require.Equal(t, http.StatusOK, rr.Code)

			select {
			case body := <-result.comments:
				assert.Contains(t, body, "Apply Blocked")
				assert.Contains(t, body, "https://github.com/other-org/other-repo/pull/42")
				assert.Contains(t, body, tc.wantRelease)
				if tc.notInComment != "" {
					assert.NotContains(t, body, tc.notInComment)
				}
			case <-time.After(webhookIntegrationPollDeadline):
				require.FailNow(t, "timed out waiting for blocked comment")
			}
		})
	}
}

func TestE2EApplyConfirmNoLock(t *testing.T) {
	dbName := "webhook_confirm_nolock"
	svc := setupE2EService(t, dbName)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	schemaFiles := map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}

	result := setupFakeGitHubForPlan(t, mux, schemaFiles, schemabotConfig, dbName)

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	installClient := ghclient.NewInstallationClient(client, logger)
	factory := &fakeClientFactory{client: installClient}

	h := NewHandler(svc, factory, nil, logger, WithInsecureSkipSignatureVerification())

	// apply-confirm without a prior apply (no lock)
	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot apply-confirm -e staging",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)

	// Should post "no lock found" comment
	select {
	case body := <-result.comments:
		assert.Contains(t, body, "No Lock Found")
		assert.Contains(t, body, "schemabot apply -e staging")
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out waiting for no-lock comment")
	}
}

// acquireSettledLock seeds a lock that was acquired well before any command a
// test is about to send. The lock timestamps have second precision, and unlock
// never releases a lock acquired or touched in the same second the command was
// received, so a lock acquired in the same instant as the command would read
// as newer than it. A lock an operator unlocks was acquired long before the
// comment; backdating the row reproduces that ordering.
func acquireSettledLock(t *testing.T, svc *api.Service, lock *storage.Lock) {
	t.Helper()
	ctx := t.Context()
	require.NoError(t, svc.Storage().Locks().Acquire(ctx, lock))

	schemabotDB, err := sql.Open("block-mysql", e2eSchemabotDSN)
	require.NoError(t, err)
	defer utils.CloseAndLog(schemabotDB)
	require.NoError(t, schemabotDB.PingContext(ctx))

	// Acquire canonicalized the key in place, so it matches the stored row.
	result, err := schemabotDB.ExecContext(ctx, `
		UPDATE locks
		SET created_at = created_at - INTERVAL 1 HOUR, updated_at = updated_at - INTERVAL 1 HOUR
		WHERE database_name = ? AND database_type = ?
	`, lock.DatabaseName, lock.DatabaseType)
	require.NoError(t, err)
	affected, err := result.RowsAffected()
	require.NoError(t, err)
	require.EqualValues(t, 1, affected, "expected to backdate exactly the seeded lock row")
}

func TestE2EUnlock(t *testing.T) {
	dbName := "webhook_unlock"
	svc := setupE2EService(t, dbName)

	// Acquire a lock from this PR
	acquireSettledLock(t, svc, &storage.Lock{
		DatabaseName: dbName,
		DatabaseType: "mysql",
		Repository:   "octocat/hello-world",
		PullRequest:  1,
		Owner:        "octocat/hello-world#1",
	})

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	comments := make(chan string, 10)
	reactions := make(chan string, 10)

	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Body string `json:"body"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		comments <- body.Body
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
	})
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/comments/42/reactions", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Content string `json:"content"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		reactions <- body.Content
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
	})

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	installClient := ghclient.NewInstallationClient(client, logger)
	factory := &fakeClientFactory{client: installClient}

	h := NewHandler(svc, factory, nil, logger, WithInsecureSkipSignatureVerification())

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot unlock",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "unlock started")

	// Should post "lock released" comment
	select {
	case body := <-comments:
		assert.Contains(t, body, "Lock Released")
		assert.Contains(t, body, dbName)
		assert.Contains(t, body, "@testuser")
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out waiting for unlock comment")
	}

	// Verify lock was released
	lock, err := svc.Storage().Locks().Get(t.Context(), dbName, "mysql")
	require.NoError(t, err)
	assert.Nil(t, lock, "expected lock to be released")
}

func TestE2EUnlockForceInfersDatabaseForCLILock(t *testing.T) {
	dbName := "webhook_unlock_cli"
	svc := setupE2EService(t, dbName)

	// Seed the production symptom: a local CLI session owns the database lock, so
	// the normal PR-scoped unlock lookup cannot find it by repository/PR.
	acquireSettledLock(t, svc, &storage.Lock{
		DatabaseName: dbName,
		DatabaseType: "mysql",
		Owner:        "cli:testuser@example.local",
	})

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(gh.PullRequest{
			Head: &gh.PullRequestBranch{
				Ref: new("feature-branch"),
				SHA: new("abc123"),
			},
			Base: &gh.PullRequestBranch{
				Ref:  new("main"),
				SHA:  new("def456"),
				Repo: &gh.Repository{DefaultBranch: new("main")},
			},
			User: &gh.User{Login: new("testuser")},
		})
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1/files", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode([]map[string]string{{
			"filename": "schemabot.yaml",
			"status":   "modified",
		}})
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/contents/schemabot.yaml", func(w http.ResponseWriter, _ *http.Request) {
		content := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
		_ = json.NewEncoder(w).Encode(map[string]string{
			"type":     "file",
			"encoding": "base64",
			"content":  base64.StdEncoding.EncodeToString([]byte(content)),
		})
	})

	comments := make(chan string, 10)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Body string `json:"body"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		comments <- body.Body
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
	})
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/comments/42/reactions", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
	})

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	installClient := ghclient.NewInstallationClient(client, logger)
	factory := &fakeClientFactory{client: installClient}
	h := NewHandler(svc, factory, nil, logger, WithInsecureSkipSignatureVerification())

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot unlock --force",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "unlock started")

	select {
	case body := <-comments:
		assert.Contains(t, body, "Lock Released")
		assert.Contains(t, body, dbName)
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out waiting for unlock comment")
	}

	lock, err := svc.Storage().Locks().Get(t.Context(), dbName, "mysql")
	require.NoError(t, err)
	assert.Nil(t, lock, "expected CLI-owned lock to be force released")
}

// TestE2EUnlockDoesNotPassAggregateWithPendingChanges verifies that releasing
// a PR lock does not make the aggregate SchemaBot check pass while the PR still
// has unapplied schema changes.
func TestE2EUnlockDoesNotPassAggregateWithPendingChanges(t *testing.T) {
	dbName := "webhook_unlock_pending"
	svc := setupE2EService(t, dbName)
	ctx := t.Context()

	// Seed the state after `schemabot apply` has planned work and acquired the
	// PR-owned lock, but before those changes have been applied.
	acquireSettledLock(t, svc, &storage.Lock{
		DatabaseName: dbName,
		DatabaseType: "mysql",
		Repository:   "octocat/hello-world",
		PullRequest:  1,
		Owner:        "octocat/hello-world#1",
	})

	// Both the per-database stored check state and the visible aggregate check
	// are action_required because schema changes are still waiting for apply.
	require.NoError(t, svc.Storage().Checks().Upsert(ctx, &storage.Check{
		Repository:   "octocat/hello-world",
		PullRequest:  1,
		HeadSHA:      "abc123",
		Environment:  "staging",
		DatabaseType: "mysql",
		DatabaseName: dbName,
		CheckRunID:   42,
		HasChanges:   true,
		Status:       checkStatusCompleted,
		Conclusion:   checkConclusionActionRequired,
	}))
	require.NoError(t, svc.Storage().Checks().Upsert(ctx, &storage.Check{
		Repository:   "octocat/hello-world",
		PullRequest:  1,
		HeadSHA:      "abc123",
		Environment:  aggregateSentinel,
		DatabaseType: aggregateSentinel,
		DatabaseName: aggregateSentinel,
		CheckRunID:   43,
		HasChanges:   true,
		Status:       checkStatusCompleted,
		Conclusion:   checkConclusionActionRequired,
	}))

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	comments := make(chan string, 10)
	checkRuns := make(chan checkRunCapture, 10)

	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Body string `json:"body"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		comments <- body.Body
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
	})
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/comments/42/reactions", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
	})
	mux.HandleFunc("POST /repos/octocat/hello-world/check-runs", func(w http.ResponseWriter, r *http.Request) {
		var body checkRunCapture
		_ = json.NewDecoder(r.Body).Decode(&body)
		checkRuns <- body
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
	})

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	installClient := ghclient.NewInstallationClient(client, logger)
	factory := &fakeClientFactory{client: installClient}
	h := NewHandler(svc, factory, nil, logger, WithInsecureSkipSignatureVerification())

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot unlock",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)

	select {
	case body := <-comments:
		assert.Contains(t, body, "Lock Released")
	case <-time.After(webhookIntegrationPollDeadline):
		require.FailNow(t, "timed out waiting for unlock comment")
	}

	lock, err := svc.Storage().Locks().Get(ctx, dbName, "mysql")
	require.NoError(t, err)
	assert.Nil(t, lock)

	// Unlock never writes Check Runs: check state must keep reflecting stored
	// apply outcomes only. The "Lock Released" comment is the final action in
	// the release flow, so an empty channel here proves no check-run write
	// happened.
	select {
	case cr := <-checkRuns:
		require.FailNow(t, fmt.Sprintf("unlock unexpectedly wrote a check run: %+v", cr))
	default:
	}

	check, err := svc.Storage().Checks().Get(ctx, "octocat/hello-world", 1, "staging", "mysql", dbName)
	require.NoError(t, err)
	require.NotNil(t, check)
	assert.Equal(t, checkConclusionActionRequired, check.Conclusion)

	aggregate, err := svc.Storage().Checks().Get(ctx, "octocat/hello-world", 1, aggregateSentinel, aggregateSentinel, aggregateSentinel)
	require.NoError(t, err)
	require.NotNil(t, aggregate)
	assert.Equal(t, checkConclusionActionRequired, aggregate.Conclusion)
}

func TestE2EApplyConfirmExecutesApply(t *testing.T) {
	dbName := "webhook_confirm_apply"
	svc := setupE2EService(t, dbName)

	// Seed a check record (simulating a prior plan that created the check run)
	seedCheck(t, svc, dbName, "staging", "action_required")

	// The prior `apply` left the lock pinned to the staging plan it posted;
	// apply-confirm verifies the environment against that plan. Plan
	// identifiers are unique across the shared test storage.
	seedPendingConfirmation(t, svc, dbName, "plan-pending-"+dbName, "staging")

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	schemaFiles := map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}

	result := setupFakeGitHubForPlan(t, mux, schemaFiles, schemabotConfig, dbName)

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	installClient := ghclient.NewInstallationClient(client, logger)
	factory := &fakeClientFactory{client: installClient}

	h := NewHandler(svc, factory, nil, logger, WithInsecureSkipSignatureVerification())

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot apply-confirm -e staging",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "apply-confirm started")

	// The apply may complete synchronously (instant DDL) or asynchronously.
	// For a CREATE TABLE, it completes fast — the sync handler catches it and
	// posts the summary directly without an "In Progress" comment.
	//
	// Wait for either "Schema Change Status" or "Schema Change Applied/Failed"
	// as the first comment.
	select {
	case body := <-result.comments:
		hasProgress := strings.Contains(body, "Schema Change Status")
		hasApplied := strings.Contains(body, "Schema Change Applied")
		hasFailed := strings.Contains(body, "Schema Change Failed")
		assert.True(t, hasProgress || hasApplied || hasFailed,
			"expected progress or summary comment, got: %s", body[:min(len(body), 200)])

		// If we got a progress comment, wait for the summary too
		if hasProgress {
			select {
			case summary := <-result.comments:
				assert.True(t,
					strings.Contains(summary, "Schema Change Applied") || strings.Contains(summary, "Schema Change Failed"),
					"expected summary comment")
			case <-time.After(60 * time.Second):
				require.FailNow(t, "timed out waiting for summary comment")
			}
		}
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out waiting for any apply comment")
	}

	// Verify apply was created in storage
	applies, err := svc.Storage().Applies().GetByPR(t.Context(), "octocat/hello-world", 1)
	require.NoError(t, err)
	var ourApply *storage.Apply
	for _, a := range applies {
		if a.Database == dbName {
			ourApply = a
			break
		}
	}
	require.NotNil(t, ourApply, "expected an apply record for database %s", dbName)
	assert.Equal(t, dbName, ourApply.Database)
	assert.Equal(t, "mysql", ourApply.DatabaseType)
	assert.Equal(t, "staging", ourApply.Environment)
	assert.Contains(t, ourApply.Caller, "github:testuser@octocat/hello-world#1")

	// After terminal state, the check run should be updated in storage.
	require.Eventually(t, func() bool {
		check, err := svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", dbName)
		if err != nil || check == nil {
			return false
		}
		return check.Conclusion == "success"
	}, 30*time.Second, 200*time.Millisecond,
		"expected check to transition to success after apply completion")
}

func TestE2EUnlockNoLocks(t *testing.T) {
	dbName := "webhook_unlock_none"
	svc := setupE2EService(t, dbName)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	comments := make(chan string, 10)
	reactions := make(chan string, 10)

	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Body string `json:"body"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		comments <- body.Body
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
	})
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/comments/42/reactions", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Content string `json:"content"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		reactions <- body.Content
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
	})

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	installClient := ghclient.NewInstallationClient(client, logger)
	factory := &fakeClientFactory{client: installClient}

	h := NewHandler(svc, factory, nil, logger, WithInsecureSkipSignatureVerification())

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot unlock",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)

	select {
	case body := <-comments:
		assert.Contains(t, body, "No Locks Found")
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out waiting for no-locks comment")
	}
}

// An operator comments an apply with --allow-unsafe while this PR's own apply,
// planned from an earlier commit, is still running. SchemaBot answers that the
// apply is in progress and offers the apply to run once it finishes, without
// --allow-unsafe: that apply plans again, so its unsafe changes are confirmed
// by typing the flag, not by pasting it from the earlier command.
func TestE2EApplySamePRActiveApply(t *testing.T) {
	body := commentApplyWhileThisPRApplies(t, "webhook_apply_active", "earlier-commit")
	assert.Contains(t, body, "Apply Already In Progress")
	assert.Contains(t, body, "This PR's apply `apply-active-test-001` is still running (state: `running`)")
	assert.Contains(t, body, "Once it finishes, apply again with `--allow-unsafe` to confirm unsafe changes:\n```\nschemabot apply -e staging\n```\n")
	assert.NotContains(t, body, "schemabot apply -e staging --allow-unsafe")
}

// An operator comments an apply again while this PR's apply of its latest
// commit is still running, as when the first comment seemed slow to answer.
// The running apply is already applying that change, so SchemaBot points at
// its progress comment for the outcome rather than offering an apply that
// would plan nothing once it finishes.
func TestE2EApplyWhileThisPRAppliesItsLatestCommit(t *testing.T) {
	body := commentApplyWhileThisPRApplies(t, "webhook_apply_active_latest", "abc123")
	assert.Contains(t, body, "This PR's apply `apply-active-test-001` is still running (state: `running`), so a second apply cannot start.")
	assert.Contains(t, body, "It is already applying this PR's latest commit. Follow its progress comment for the outcome and next steps.\n")
	assert.NotContains(t, body, "schemabot apply", "no apply is offered, since it would plan nothing")
}

// This PR's apply of its latest commit was planned for one target of the
// staging rollout, so the rest of the environment still needs the change. A
// second apply is refused, and the comment keeps offering the apply for once
// the narrowed one ends.
func TestE2EApplyWhileThisPRAppliesOneTargetOfItsLatestCommit(t *testing.T) {
	body := commentApplyWhileThisPRApplies(t, "webhook_apply_active_narrowed", "abc123", func(p *storage.Plan, _ *storage.Apply) {
		p.NarrowedTo = "staging/us"
	})
	assert.Contains(t, body, "This PR's apply `apply-active-test-001` is still running (state: `running`), so a second apply cannot start.")
	assert.Contains(t, body, "schemabot apply -e staging", "the other targets still need an apply")
	assert.NotContains(t, body, "already applying this PR's latest commit")
}

// commentApplyWhileThisPRApplies comments `schemabot apply -e staging
// --allow-unsafe` while this PR holds the lock and its apply, planned from
// planHeadSHA, is running, and returns the comment SchemaBot answers with. The
// PR's latest commit is abc123.
func commentApplyWhileThisPRApplies(t *testing.T, dbName, planHeadSHA string, shape ...func(*storage.Plan, *storage.Apply)) string {
	t.Helper()
	svc := setupE2EService(t, dbName)

	err := svc.Storage().Locks().Acquire(t.Context(), &storage.Lock{
		DatabaseName: dbName,
		DatabaseType: "mysql",
		Repository:   "octocat/hello-world",
		PullRequest:  1,
		Owner:        "octocat/hello-world#1",
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = svc.Storage().Locks().ForceRelease(context.WithoutCancel(t.Context()), dbName, "mysql")
	})
	lock, err := svc.Storage().Locks().Get(t.Context(), dbName, "mysql")
	require.NoError(t, err)

	plan := &storage.Plan{
		PlanIdentifier: "plan-active-" + dbName,
		Database:       dbName,
		DatabaseType:   "mysql",
		Repository:     "octocat/hello-world",
		PullRequest:    1,
		Environment:    "staging",
		HeadSHA:        planHeadSHA,
		CreatedAt:      time.Now(),
	}
	apply := &storage.Apply{
		ApplyIdentifier: "apply-active-test-001",
		LockID:          lock.ID,
		Database:        dbName,
		DatabaseType:    "mysql",
		Repository:      "octocat/hello-world",
		PullRequest:     1,
		Environment:     "staging",
		Engine:          "spirit",
		State:           "running",
	}
	for _, f := range shape {
		f(plan, apply)
	}
	planID, err := svc.Storage().Plans().Create(t.Context(), plan)
	require.NoError(t, err)
	apply.PlanID = planID
	_, err = svc.Storage().Applies().Create(t.Context(), apply)
	require.NoError(t, err)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	schemaFiles := map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}

	result := setupFakeGitHubForPlan(t, mux, schemaFiles, schemabotConfig, dbName)

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	installClient := ghclient.NewInstallationClient(client, logger)
	factory := &fakeClientFactory{client: installClient}

	h := NewHandler(svc, factory, nil, logger, WithInsecureSkipSignatureVerification())

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot apply -e staging --allow-unsafe",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	select {
	case body := <-result.comments:
		return body
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out waiting for active-apply comment")
		return ""
	}
}

func TestE2EApplyConfirmLockConflict(t *testing.T) {
	dbName := "webhook_confirm_conflict"
	svc := setupE2EService(t, dbName)

	// Acquire a lock from a different PR
	err := svc.Storage().Locks().Acquire(t.Context(), &storage.Lock{
		DatabaseName: dbName,
		DatabaseType: "mysql",
		Repository:   "other-org/other-repo",
		PullRequest:  42,
		Owner:        "other-org/other-repo#42",
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = svc.Storage().Locks().ForceRelease(context.WithoutCancel(t.Context()), dbName, "mysql")
	})

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	schemaFiles := map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}

	result := setupFakeGitHubForPlan(t, mux, schemaFiles, schemabotConfig, dbName)

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	installClient := ghclient.NewInstallationClient(client, logger)
	factory := &fakeClientFactory{client: installClient}

	h := NewHandler(svc, factory, nil, logger, WithInsecureSkipSignatureVerification())

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot apply-confirm -e staging",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)

	select {
	case body := <-result.comments:
		assert.Contains(t, body, "Apply Blocked")
		assert.Contains(t, body, "other-org/other-repo#42")
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out waiting for blocked comment")
	}
}

func TestE2EApplyConfirmNoChanges(t *testing.T) {
	dbName := "webhook_confirm_nochange"
	svc := setupE2EService(t, dbName)

	// Pre-create the table so there are no changes when re-planning
	seedTargetTable(t, dbName,
		"CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci")

	// The prior `apply` left the lock pinned to the staging plan it posted;
	// apply-confirm verifies the environment against that plan. Plan
	// identifiers are unique across the shared test storage.
	seedPendingConfirmation(t, svc, dbName, "plan-pending-"+dbName, "staging")

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	schemaFiles := map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}

	result := setupFakeGitHubForPlan(t, mux, schemaFiles, schemabotConfig, dbName)

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	installClient := ghclient.NewInstallationClient(client, logger)
	factory := &fakeClientFactory{client: installClient}

	h := NewHandler(svc, factory, nil, logger, WithInsecureSkipSignatureVerification())

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot apply-confirm -e staging",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)

	// Should post "no changes" and release lock
	select {
	case body := <-result.comments:
		assert.Contains(t, body, "No Changes Detected")
		assert.Contains(t, body, "already up to date")
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out waiting for no-changes comment")
	}

	// Lock release happens asynchronously after the comment is posted —
	// poll until the goroutine completes the ForceRelease call.
	require.Eventually(t, func() bool {
		lock, err := svc.Storage().Locks().Get(t.Context(), dbName, "mysql")
		return err == nil && lock == nil
	}, 5*time.Second, 100*time.Millisecond, "expected lock to be released after no-changes confirm")

	// A no-changes apply must set the schema check to passing here — the operator
	// should not have to re-run plan just to clear it.
	require.Eventually(t, func() bool {
		check, err := svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", dbName)
		return err == nil && check != nil && check.Conclusion == checkConclusionSuccess && !check.HasChanges
	}, 5*time.Second, 100*time.Millisecond, "no-changes apply must record a passing per-database check")

	// Poll the aggregate too: publishing it includes a GitHub check-run call that
	// can lag the per-database upsert.
	require.Eventually(t, func() bool {
		aggregate, err := svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, aggregateSentinel, aggregateSentinel, aggregateSentinel)
		return err == nil && aggregate != nil && aggregate.Conclusion == checkConclusionSuccess
	}, 5*time.Second, 100*time.Millisecond, "no-changes apply must pass the aggregate schema check")
}

func TestE2EUnlockBlockedByActiveApply(t *testing.T) {
	dbName := "webhook_unlock_blocked"
	svc := setupE2EService(t, dbName)

	// Acquire a lock from this PR
	acquireSettledLock(t, svc, &storage.Lock{
		DatabaseName: dbName,
		DatabaseType: "mysql",
		Repository:   "octocat/hello-world",
		PullRequest:  1,
		Owner:        "octocat/hello-world#1",
	})
	t.Cleanup(func() {
		_ = svc.Storage().Locks().ForceRelease(context.WithoutCancel(t.Context()), dbName, "mysql")
	})

	// Get the lock to obtain its ID
	lock, err := svc.Storage().Locks().Get(t.Context(), dbName, "mysql")
	require.NoError(t, err)

	// Create a non-terminal apply record
	_, err = svc.Storage().Applies().Create(t.Context(), &storage.Apply{
		ApplyIdentifier: "apply-blocked-unlock-001",
		LockID:          lock.ID,
		PlanID:          0,
		Database:        dbName,
		DatabaseType:    "mysql",
		Repository:      "octocat/hello-world",
		PullRequest:     1,
		Environment:     "staging",
		Engine:          "spirit",
		State:           "running",
	})
	require.NoError(t, err)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	comments := make(chan string, 10)
	reactions := make(chan string, 10)

	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Body string `json:"body"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		comments <- body.Body
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
	})
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/comments/42/reactions", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Content string `json:"content"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		reactions <- body.Content
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
	})

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	installClient := ghclient.NewInstallationClient(client, logger)
	factory := &fakeClientFactory{client: installClient}

	h := NewHandler(svc, factory, nil, logger, WithInsecureSkipSignatureVerification())

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot unlock",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)

	select {
	case body := <-comments:
		assert.Contains(t, body, "Cannot Unlock")
		assert.Contains(t, body, "apply-blocked-unlock-001")
		assert.Contains(t, body, "running")
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out waiting for cannot-unlock comment")
	}

	// Lock should still be held
	existingLock, err := svc.Storage().Locks().Get(t.Context(), dbName, "mysql")
	require.NoError(t, err)
	assert.NotNil(t, existingLock, "expected lock to still be held")
}

func TestE2EApplyStaleLockReacquire(t *testing.T) {
	dbName := "webhook_apply_stale"
	svc := setupE2EService(t, dbName)

	// Acquire a stale lock from the same PR (no active applies)
	err := svc.Storage().Locks().Acquire(t.Context(), &storage.Lock{
		DatabaseName: dbName,
		DatabaseType: "mysql",
		Repository:   "octocat/hello-world",
		PullRequest:  1,
		Owner:        "octocat/hello-world#1",
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = svc.Storage().Locks().ForceRelease(context.WithoutCancel(t.Context()), dbName, "mysql")
	})

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	schemaFiles := map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}

	result := setupFakeGitHubForPlan(t, mux, schemaFiles, schemabotConfig, dbName)

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	installClient := ghclient.NewInstallationClient(client, logger)
	factory := &fakeClientFactory{client: installClient}

	h := NewHandler(svc, factory, nil, logger, WithInsecureSkipSignatureVerification())

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot apply -e staging",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)

	// Should succeed: release stale lock, re-plan, acquire a new lock, and apply automatically.
	select {
	case body := <-result.comments:
		assert.Contains(t, body, "## Schema Change Apply")
		assert.Contains(t, body, "Lock acquired by")
		assert.Contains(t, body, "Applying now")
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out waiting for apply plan comment")
	}
}

// TestE2EApplyProductionBlockedByStagingFirst verifies that production apply is
// blocked when staging has unapplied changes.
func TestE2EApplyProductionBlockedByStagingFirst(t *testing.T) {
	dbName := "webhook_staging_first"
	svc := setupE2EService(t, dbName)
	configureE2EServiceEnvironments(t, svc, dbName, "production")

	// Seed a staging check that is NOT success (action_required — unapplied changes)
	seedCheck(t, svc, dbName, "staging", "action_required")

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	// Server config owns both environment availability and promotion order.
	// Production must be gated by staging.
	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	schemaFiles := map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}

	result := setupFakeGitHubForPlan(t, mux, schemaFiles, schemabotConfig, dbName)

	h := newE2EHandler(t, svc, client)

	// Try to apply production — should be blocked
	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot apply -e production",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)

	select {
	case body := <-result.comments:
		assert.Contains(t, body, "Apply Blocked")
		assert.Contains(t, body, "Staging")
		assert.Contains(t, body, "schemabot apply -e staging")
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out waiting for blocked comment")
	}
}

// TestE2EApplyUsesCustomServerEnvironmentOrder verifies that environment_order
// in server config controls promotion order. This server config makes
// production the prior environment.
func TestE2EApplyUsesCustomServerEnvironmentOrder(t *testing.T) {
	dbName := "webhook_custom_env_order"
	svc := setupE2EService(t, dbName)
	configureE2EServiceEnvironments(t, svc, dbName, "production")
	svc.Config().EnvironmentOrder = []string{"production", "staging"}

	seedCheck(t, svc, dbName, "production", "action_required")

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	schemaFiles := map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}

	result := setupFakeGitHubForPlan(t, mux, schemaFiles, schemabotConfig, dbName)
	h := newE2EHandler(t, svc, client)

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot apply -e staging",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)

	select {
	case body := <-result.comments:
		assert.Contains(t, body, "Apply Blocked")
		assert.Contains(t, body, "**Production database with pending schema changes**: `"+dbName+"`")
		assert.Contains(t, body, "schemabot apply -e production -d "+dbName+"\n")
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out waiting for custom-order blocked comment")
	}
}

// TestE2EApplyProductionAllowedWhenStagingSuccess verifies that production apply
// is allowed when staging check is success.
func TestE2EApplyProductionAllowedWhenStagingSuccess(t *testing.T) {
	dbName := "webhook_staging_ok"
	svc := setupE2EService(t, dbName)
	configureE2EServiceEnvironments(t, svc, dbName, "production")

	// Seed a staging check that IS success
	seedCheck(t, svc, dbName, "staging", "success")

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	schemaFiles := map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}

	result := setupFakeGitHubForPlan(t, mux, schemaFiles, schemabotConfig, dbName)

	h := newE2EHandler(t, svc, client)

	// Try to apply production — should be allowed (staging is success)
	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot apply -e production",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "apply started")

	// Should NOT get a "blocked" message — the staging-first check passed.
	// The apply may fail for other reasons (e.g., no production deployment in test)
	// but the point is it wasn't blocked by staging-first enforcement.
	select {
	case body := <-result.comments:
		assert.NotContains(t, body, "Apply Blocked",
			"production apply should not be blocked when staging is success")
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out waiting for comment")
	}

	// Clean up lock
	t.Cleanup(func() {
		_ = svc.Storage().Locks().ForceRelease(context.WithoutCancel(t.Context()), dbName, "mysql")
	})
}

// TestE2EApplyProductionBlockedWhenStagingSuccessIsForEarlierCommit covers a
// production apply sent right after a push: staging's stored check state still
// records a success from the PR's previous commit, and the staging plan for
// the new head has not landed. The staging success says nothing about the new
// commit, so production must be blocked with guidance to re-check staging on
// the latest commit, and no apply may start.
func TestE2EApplyProductionBlockedWhenStagingSuccessIsForEarlierCommit(t *testing.T) {
	dbName := "webhook_staging_ok_earlier_commit"
	svc := setupE2EService(t, dbName)
	configureE2EServiceEnvironments(t, svc, dbName, "production")

	require.NoError(t, svc.Storage().Checks().Upsert(t.Context(), &storage.Check{
		Repository:   "octocat/hello-world",
		PullRequest:  1,
		HeadSHA:      "fedcba9876543210",
		Environment:  "staging",
		DatabaseType: "mysql",
		DatabaseName: dbName,
		CheckRunID:   1,
		Status:       "completed",
		Conclusion:   "success",
	}))

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	schemaFiles := map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  `email` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}

	result := setupFakeGitHubForPlan(t, mux, schemaFiles, schemabotConfig, dbName)

	h := newE2EHandler(t, svc, client)
	h.priorEnvCheckMaxAttempts = 1

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot apply -e production",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)

	select {
	case body := <-result.comments:
		assert.Contains(t, body, "Apply Blocked")
		assert.Contains(t, body, "The `staging` check for this PR was recorded on commit `fedcba9`, but this apply read the schema at commit `abc123`.")
		assert.Contains(t, body, "schemabot plan -e staging")
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out waiting for earlier-commit blocked comment")
	}

	applies, err := svc.Storage().Applies().GetByPR(t.Context(), "octocat/hello-world", 1)
	require.NoError(t, err)
	for _, a := range applies {
		assert.NotEqual(t, dbName, a.Database, "no production apply may start on a staging success from an earlier commit")
	}
}

// TestE2EApplyNoOpUnblocksPriorEnvironmentGate verifies that a no-op apply
// repairs a stale prior-environment check: production is blocked while
// staging's stored check says pending changes, a no-op `apply -e staging`
// records the passing staging check, and production unblocks.
func TestE2EApplyNoOpUnblocksPriorEnvironmentGate(t *testing.T) {
	dbName := "webhook_noop_unblocks_prior_env"
	svc := setupE2EService(t, dbName)
	configureE2EServiceEnvironments(t, svc, dbName, "production")

	// The target already has the table (reconciled out-of-band), but the
	// stored staging check still says pending changes.
	seedTargetTable(t, dbName,
		"CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci")
	seedCheck(t, svc, dbName, "staging", "action_required")

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	schemaFiles := map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}

	result := setupFakeGitHubForPlan(t, mux, schemaFiles, schemabotConfig, dbName)
	h := newE2EHandler(t, svc, client)

	// Production is blocked by the stale staging check.
	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot apply -e production",
		isPR:    true,
	}, nil)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	select {
	case body := <-result.comments:
		assert.Contains(t, body, "Apply Blocked")
		assert.Contains(t, body, "Staging")
	case <-time.After(webhookIntegrationPollDeadline):
		require.FailNow(t, "timed out waiting for blocked production comment")
	}

	// A staging apply finds no changes and records the passing staging check.
	req = buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot apply -e staging",
		isPR:    true,
	}, nil)
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	select {
	case body := <-result.comments:
		assert.Contains(t, body, "No schema changes detected")
	case <-time.After(webhookIntegrationPollDeadline):
		require.FailNow(t, "timed out waiting for no-op staging plan comment")
	}

	check, err := svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", dbName)
	require.NoError(t, err)
	require.NotNil(t, check)
	assert.Equal(t, "completed", check.Status)
	assert.Equal(t, "success", check.Conclusion)
	assert.False(t, check.HasChanges)

	// Production unblocks. Its target is the same test database, so this
	// apply is also a no-op plan comment rather than a locked apply.
	req = buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot apply -e production",
		isPR:    true,
	}, nil)
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	select {
	case body := <-result.comments:
		assert.NotContains(t, body, "Apply Blocked",
			"production apply should not be blocked after the staging no-op apply recorded the passing check")
		assert.Contains(t, body, "No schema changes detected")
	case <-time.After(webhookIntegrationPollDeadline):
		require.FailNow(t, "timed out waiting for production comment")
	}
}

// TestE2EApplyExecutesAutomatically verifies that `schemabot apply -e staging`
// plans, acquires a lock, and executes the apply after safety rechecks.
func TestE2EApplyExecutesAutomatically(t *testing.T) {
	dbName := "webhook_auto_confirm"
	svc := setupE2EService(t, dbName)

	// Seed a check record with the correct HEAD SHA so the SHA verification passes
	seedCheck(t, svc, dbName, "staging", checkConclusionActionRequired)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	schemaFiles := map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}

	result := setupFakeGitHubForPlan(t, mux, schemaFiles, schemabotConfig, dbName)
	h := newE2EHandler(t, svc, client)

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot apply -e staging",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	// First comment: plan with "Applying now"
	select {
	case body := <-result.comments:
		assert.Contains(t, body, "## Schema Change Apply")
		assert.Contains(t, body, "Applying now")
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out waiting for auto-confirm plan comment")
	}

	// Wait for summary comment (skip progress comment posted by observer)
	require.Eventually(t, func() bool {
		select {
		case body := <-result.comments:
			return strings.Contains(body, "Schema Change Applied") || strings.Contains(body, "Schema Change Failed")
		default:
			return false
		}
	}, 30*time.Second, 200*time.Millisecond,
		"expected apply summary comment")
}

// TestE2EApplyAutoConfirmRejectsWhenHEADAdvanced verifies that `apply`
// rejects (does NOT apply, releases the lock) when the PR HEAD advances
// between discovery (cached FetchPullRequest) and the fresh
// FetchPullRequestNoCache fetch inside the auto-confirm branch. The user
// must re-run the command so discovery picks up the new HEAD.
func TestE2EApplyAutoConfirmRejectsWhenHEADAdvanced(t *testing.T) {
	dbName := "webhook_auto_confirm_stale"
	svc := setupE2EService(t, dbName)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	schemaFiles := map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}

	result := setupFakeGitHubForPlan(t, mux, schemaFiles, schemabotConfig, dbName)
	// Discovery (cached FetchPullRequest) sees abc123; the NoCache fetch
	// inside the auto-confirm branch sees a new commit at newsha456.
	// The eligibility read and discovery see the same commit; it advances afterward.
	result.HeadSHAs = []string{"abc123", "abc123", "newsha456"}
	h := newE2EHandler(t, svc, client)

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot apply -e staging",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	// Drain all comments posted during the delivery: we expect at least one
	// rejection comment and zero "Applying now" comments.
	deadline := time.After(30 * time.Second)
	var rejection string
	for {
		select {
		case body := <-result.comments:
			if strings.Contains(body, "Rejected") && strings.Contains(body, "new commits since discovery") {
				rejection = body
			}
		case <-deadline:
			require.FailNow(t, "timed out waiting for rejection comment")
		}
		if rejection != "" {
			break
		}
	}

	assert.Contains(t, rejection, "abc123", "rejection must show discovery SHA")
	assert.Contains(t, rejection, "newsha456", "rejection must show current SHA")
	assert.Contains(t, rejection, "schemabot apply -e staging", "retry hint must reference the env")

	// Lock acquired earlier in handleApplyCommand must be released so the user
	// can re-run `schemabot apply` cleanly. The release runs in the handler
	// goroutine after postComment returns, so poll briefly.
	require.Eventually(t, func() bool {
		lock, err := svc.Storage().Locks().Get(t.Context(), dbName, "mysql")
		return err == nil && lock == nil
	}, 5*time.Second, 50*time.Millisecond, "lock must be released after stale-schema rejection")

	// No apply record should exist — executeApply must not have been reached.
	applies, err := svc.Storage().Applies().GetByPR(t.Context(), "octocat/hello-world", 1)
	require.NoError(t, err)
	for _, a := range applies {
		assert.NotEqual(t, dbName, a.Database, "no apply for %s should have been started", dbName)
	}
}

// A PR whose managed schema directory changed on the base branch after it
// diverged is rejected before any plan is generated or lock acquired.
// Unrelated base-branch commits are excluded by the directory tree comparison.
// The fake models real GitHub semantics: the PR object's base SHA is a
// creation-time snapshot equal to the merge base, so the gate only sees the
// newer base commits by resolving the base ref to its current tip.
func TestE2EApplyAutoConfirmRejectsStaleBaseSchema(t *testing.T) {
	dbName := "webhook_auto_confirm_stale_base"
	svc := setupE2EService(t, dbName)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	schemaFiles := map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}
	result := setupFakeGitHubForPlan(t, mux, schemaFiles, schemabotConfig, dbName)
	registerStaleBaseSchemaComparison(t, mux, result)

	h := newE2EHandler(t, svc, client)
	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot apply -e staging",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	select {
	case body := <-result.comments:
		assert.Contains(t, body, "Apply rejected — base schema is newer")
		assert.Contains(t, body, "`schema`")
		assert.Contains(t, body, "Merge or rebase")
		assert.NotContains(t, body, "Applying now")
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out waiting for base-schema rejection")
	}

	require.Eventually(t, func() bool {
		lock, err := svc.Storage().Locks().Get(t.Context(), dbName, "mysql")
		return err == nil && lock == nil
	}, 5*time.Second, 50*time.Millisecond, "lock must be released after base-schema rejection")

	applies, err := svc.Storage().Applies().GetByPR(t.Context(), "octocat/hello-world", 1)
	require.NoError(t, err)
	for _, apply := range applies {
		assert.NotEqual(t, dbName, apply.Database, "base-stale schema must not start an apply")
	}
}

// The schema directory holds a namespace symlink, shared_ns, to the directory
// shared/orders. After the PR diverged, the base branch edited shared/orders
// and nothing under schema itself. The apply is refused as stale, and the
// rejection names shared/orders, where the files to merge are, along with the
// schema directory that reads them through the symlink.
func TestE2EApplyRejectionNamesTheChangedSymlinkTarget(t *testing.T) {
	dbName := "webhook_stale_base_link_target"
	svc := setupE2EService(t, dbName)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	result := setupFakeGitHubForPlan(t, mux, map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}, schemabotConfig, dbName)
	registerStaleSymlinkTargetComparison(t, mux, result)

	h := newE2EHandler(t, svc, client)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, buildWebhookRequest(t, webhookPayloadOpts{comment: "schemabot apply -e staging", isPR: true}, nil))
	require.Equal(t, http.StatusOK, rr.Code)

	select {
	case body := <-result.comments:
		body = html.UnescapeString(body)
		assert.Contains(t, body, "Apply rejected — base schema is newer")
		assert.Contains(t, body, "The base branch contains newer changes to `shared/orders` that are not included in this PR. The schema directory `schema` reads those files through a symlink, so applying this branch could revert those changes.")
		assert.Contains(t, body, "Merge or rebase")
	case <-time.After(webhookIntegrationPollDeadline):
		require.FailNow(t, "timed out waiting for base-schema rejection")
	}
}

// registerStaleSymlinkTargetComparison serves a base branch that moved past
// the PR's merge base by editing only shared/orders, which the schema
// directory reads through its namespace symlink shared_ns. The schema tree is
// the same object at the merge base and the base tip, so only following the
// symlink finds the change.
func registerStaleSymlinkTargetComparison(t *testing.T, mux *http.ServeMux, result *planFlowResult) {
	t.Helper()
	tip := func() string { return "base-tip-sha" }
	result.BaseTip.Store(&tip)
	mux.HandleFunc("GET /repos/octocat/hello-world/compare/base-tip-sha...abc123", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(gh.CommitsComparison{
			MergeBaseCommit: &gh.RepositoryCommit{SHA: new("def456")},
		}))
	})
	serveLevel := func(entries ...*gh.TreeEntry) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) {
			require.NoError(t, json.NewEncoder(w).Encode(gh.Tree{Entries: entries}))
		}
	}
	dir := func(name, sha string) *gh.TreeEntry {
		return &gh.TreeEntry{Path: new(name), Type: new("tree"), SHA: new(sha)}
	}
	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/def456", serveLevel(dir("schema", "schema-with-link"), dir("shared", "shared-old")))
	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/base-tip-sha", serveLevel(dir("schema", "schema-with-link"), dir("shared", "shared-new")))
	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/schema-with-link", serveLevel(
		&gh.TreeEntry{Path: new("users.sql"), Type: new("blob"), Mode: new("100644"), SHA: new("users-blob")},
		&gh.TreeEntry{Path: new("shared_ns"), Type: new("blob"), Mode: new("120000"), SHA: new("shared-ns-link")},
	))
	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/shared-old", serveLevel(dir("orders", "orders-old")))
	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/shared-new", serveLevel(dir("orders", "orders-new")))
	mux.HandleFunc("GET /repos/octocat/hello-world/git/blobs/shared-ns-link", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(gh.Blob{Content: new("../shared/orders"), Encoding: new("utf-8")}))
	})
}

// A stale branch outranks the unsafe-change prompt. The base branch gained a
// schema column after this PR diverged, and the live target already has it —
// so a plan from the stale snapshot would emit a destructive DROP COLUMN that
// only exists because the branch is missing the newer base schema. The apply
// must answer with the base-schema freshness rejection, never coach the user
// toward `--allow-unsafe`, and must not lock or start an apply.
func TestE2EApplyStaleBaseSchemaOutranksUnsafePrompt(t *testing.T) {
	dbName := "webhook_stale_base_unsafe"
	svc := setupE2EService(t, dbName)

	// The live target already carries the column the newer base commit added.
	targetDB, err := sql.Open("block-mysql", e2eTargetDSN+"&multiStatements=true")
	require.NoError(t, err)
	defer utils.CloseAndLog(targetDB)
	_, err = targetDB.ExecContext(t.Context(),
		"CREATE TABLE `"+dbName+"`.`users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `email` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci")
	require.NoError(t, err)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	// The stale PR snapshot omits the email column the base branch added.
	result := setupFakeGitHubForPlan(t, mux, map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}, schemabotConfig, dbName)
	registerStaleBaseSchemaComparison(t, mux, result)

	h := newE2EHandler(t, svc, client)
	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot apply -e staging",
		isPR:    true,
	}, nil)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	select {
	case body := <-result.comments:
		assert.Contains(t, body, "Apply rejected — base schema is newer")
		assert.Contains(t, body, "Merge or rebase")
		assert.NotContains(t, body, "allow-unsafe", "stale branch must not be coached toward --allow-unsafe")
		assert.NotContains(t, body, "unsafe change", "unsafe prompt must not outrank the freshness rejection")
		assert.NotContains(t, body, "DROP COLUMN", "no stale-plan DDL may be rendered")
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out waiting for base-schema rejection")
	}

	lock, err := svc.Storage().Locks().Get(t.Context(), dbName, "mysql")
	require.NoError(t, err)
	assert.Nil(t, lock, "freshness rejection must not leave a lock behind")

	applies, err := svc.Storage().Applies().GetByPR(t.Context(), "octocat/hello-world", 1)
	require.NoError(t, err)
	for _, apply := range applies {
		assert.NotEqual(t, dbName, apply.Database, "base-stale schema must not start an apply")
	}
}

// The final revalidation inside apply execution also outranks the unsafe
// prompt. Here the base branch advances only while the confirm's re-plan is
// running: the handler-level gate resolves the base ref to a tip whose schema
// tree matches the merge base's, then the re-plan produces a destructive diff
// (the target already has the column the stale snapshot omits) and the base
// ref has moved to a newer tip by the time the final gate resolves it. The
// user must get the freshness rejection — with the lock released — not an
// `--allow-unsafe` prompt for revert DDL.
func TestE2EApplyConfirmStaleBaseSchemaAtFinalGateOutranksUnsafePrompt(t *testing.T) {
	dbName := "webhook_confirm_final_stale_base"
	svc := setupE2EService(t, dbName)

	const pendingPlanID = "plan-pending-confirmation"
	require.NoError(t, svc.Storage().Locks().Acquire(t.Context(), &storage.Lock{
		DatabaseName:  dbName,
		DatabaseType:  "mysql",
		Repository:    "octocat/hello-world",
		PullRequest:   1,
		Owner:         "octocat/hello-world#1",
		PendingPlanID: pendingPlanID,
	}))
	t.Cleanup(func() {
		_ = svc.Storage().Locks().ForceRelease(t.Context(), dbName, "mysql")
	})

	// The confirmation plan the user reviewed, rendered at the current HEAD so
	// the cross-delivery plan check passes and execution reaches the re-plan.
	planID, err := svc.Storage().Plans().Create(t.Context(), &storage.Plan{
		PlanIdentifier: pendingPlanID,
		Database:       dbName,
		DatabaseType:   "mysql",
		Deployment:     dbName,
		Target:         dbName,
		Repository:     "octocat/hello-world",
		PullRequest:    1,
		Environment:    "staging",
		HeadSHA:        "abc123",
		CreatedAt:      time.Now(),
	})
	require.NoError(t, err)
	require.NotZero(t, planID)

	// The live target already carries the column the newer base commit added,
	// so the re-plan from the stale snapshot emits a destructive DROP COLUMN.
	targetDB, err := sql.Open("block-mysql", e2eTargetDSN+"&multiStatements=true")
	require.NoError(t, err)
	defer utils.CloseAndLog(targetDB)
	_, err = targetDB.ExecContext(t.Context(),
		"CREATE TABLE `"+dbName+"`.`users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `email` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci")
	require.NoError(t, err)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	result := setupFakeGitHubForPlan(t, mux, map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}, schemabotConfig, dbName)

	// The base branch advances to a new tip commit while the re-plan runs:
	// the handler-level gate resolves the ref to a tip whose schema tree
	// still matches the merge base's, and the final gate — resolving the ref
	// again — observes the newer tip whose schema tree differs. Each commit's
	// tree is immutable; only the ref moves, so the gate detects the advance
	// only if it re-resolves the ref rather than reusing an earlier tip.
	var refReads atomic.Int32
	tip := func() string {
		if refReads.Add(1) > 1 {
			return "base-tip-2"
		}
		return "base-tip-1"
	}
	result.BaseTip.Store(&tip)
	for _, tipSHA := range []string{"base-tip-1", "base-tip-2"} {
		mux.HandleFunc("GET /repos/octocat/hello-world/compare/"+tipSHA+"...abc123", func(w http.ResponseWriter, _ *http.Request) {
			require.NoError(t, json.NewEncoder(w).Encode(gh.CommitsComparison{
				MergeBaseCommit: &gh.RepositoryCommit{SHA: new("def456")},
			}))
		})
	}
	for path, treeSHA := range map[string]string{
		"def456":     "schema-tree-old",
		"base-tip-1": "schema-tree-old",
		"base-tip-2": "schema-tree-new",
	} {
		mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/"+path, func(w http.ResponseWriter, _ *http.Request) {
			require.NoError(t, json.NewEncoder(w).Encode(gh.Tree{Entries: []*gh.TreeEntry{
				{Path: new("schema"), Type: new("tree"), SHA: new(treeSHA)},
			}}))
		})
	}

	h := newE2EHandler(t, svc, client)
	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot apply-confirm -e staging",
		isPR:    true,
	}, nil)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	select {
	case body := <-result.comments:
		assert.Contains(t, body, "Apply rejected — base schema is newer")
		assert.NotContains(t, body, "allow-unsafe", "stale branch must not be coached toward --allow-unsafe")
		assert.NotContains(t, body, "unsafe change", "unsafe prompt must not outrank the freshness rejection")
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out waiting for final-gate base-schema rejection")
	}

	require.Eventually(t, func() bool {
		lock, err := svc.Storage().Locks().Get(t.Context(), dbName, "mysql")
		return err == nil && lock == nil
	}, 5*time.Second, 50*time.Millisecond, "lock must be released after final-gate base-schema rejection")

	applies, err := svc.Storage().Applies().GetByPR(t.Context(), "octocat/hello-world", 1)
	require.NoError(t, err)
	for _, apply := range applies {
		assert.NotEqual(t, dbName, apply.Database, "base-stale confirmation must not start an apply")
	}
}

// A manual confirmation repeats the base-schema freshness gate and releases
// only the apply-confirm lock when the branch is stale.
func TestE2EApplyConfirmRejectsStaleBaseSchema(t *testing.T) {
	dbName := "webhook_confirm_stale_base"
	svc := setupE2EService(t, dbName)
	require.NoError(t, svc.Storage().Locks().Acquire(t.Context(), &storage.Lock{
		DatabaseName:  dbName,
		DatabaseType:  "mysql",
		Repository:    "octocat/hello-world",
		PullRequest:   1,
		Owner:         "octocat/hello-world#1",
		PendingPlanID: "plan-pending-confirmation",
	}))

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	result := setupFakeGitHubForPlan(t, mux, map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}, schemabotConfig, dbName)
	registerStaleBaseSchemaComparison(t, mux, result)

	h := newE2EHandler(t, svc, client)
	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot apply-confirm -e staging",
		isPR:    true,
	}, nil)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	select {
	case body := <-result.comments:
		assert.Contains(t, body, "Apply rejected — base schema is newer")
		assert.Contains(t, body, "Merge or rebase")
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out waiting for apply-confirm base-schema rejection")
	}

	require.Eventually(t, func() bool {
		lock, err := svc.Storage().Locks().Get(t.Context(), dbName, "mysql")
		return err == nil && lock == nil
	}, 5*time.Second, 50*time.Millisecond, "apply-confirm lock must be released after base-schema rejection")

	applies, err := svc.Storage().Applies().GetByPR(t.Context(), "octocat/hello-world", 1)
	require.NoError(t, err)
	for _, apply := range applies {
		assert.NotEqual(t, dbName, apply.Database, "base-stale confirmation must not start an apply")
	}
}

// apply-confirm validates lock intent before running freshness checks. A
// rollback lock owned by the same PR must never be released by the apply path.
func TestE2EApplyConfirmPreservesRollbackLock(t *testing.T) {
	dbName := "webhook_confirm_rollback_lock"
	svc := setupE2EService(t, dbName)
	require.NoError(t, svc.Storage().Locks().Acquire(t.Context(), &storage.Lock{
		DatabaseName:  dbName,
		DatabaseType:  "mysql",
		Repository:    "octocat/hello-world",
		PullRequest:   1,
		Owner:         "octocat/hello-world#1",
		PendingPlanID: rollbackPendingPlanPrefix + "apply-original",
	}))

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	result := setupFakeGitHubForPlan(t, mux, map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}, schemabotConfig, dbName)

	h := newE2EHandler(t, svc, client)
	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot apply-confirm -e staging",
		isPR:    true,
	}, nil)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	select {
	case body := <-result.comments:
		assert.Contains(t, body, "This lock belongs to a rollback plan")
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out waiting for rollback-lock rejection")
	}

	lock, err := svc.Storage().Locks().Get(t.Context(), dbName, "mysql")
	require.NoError(t, err)
	require.NotNil(t, lock)
	assert.Equal(t, rollbackPendingPlanPrefix+"apply-original", lock.PendingPlanID)
}

// A same-PR rollback can replace the pending apply intent while apply-confirm
// is waiting on GitHub. Freshness rejection must conditionally release the
// apply intent it observed, not delete the newer rollback lock by owner alone.
func TestE2EApplyConfirmFreshnessRacePreservesReplacementRollbackLock(t *testing.T) {
	dbName := "webhook_confirm_rollback_race"
	svc := setupE2EService(t, dbName)
	require.NoError(t, svc.Storage().Locks().Acquire(t.Context(), &storage.Lock{
		DatabaseName:  dbName,
		DatabaseType:  "mysql",
		Repository:    "octocat/hello-world",
		PullRequest:   1,
		Owner:         "octocat/hello-world#1",
		PendingPlanID: "plan-pending-confirmation",
	}))

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	result := setupFakeGitHubForPlan(t, mux, map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}, schemabotConfig, dbName)
	registerStaleBaseSchemaComparisonWithHook(t, mux, result, func() {
		require.NoError(t, svc.Storage().Locks().Acquire(t.Context(), &storage.Lock{
			DatabaseName:  dbName,
			DatabaseType:  "mysql",
			Repository:    "octocat/hello-world",
			PullRequest:   1,
			Owner:         "octocat/hello-world#1",
			PendingPlanID: rollbackPendingPlanPrefix + "replacement",
		}))
	})

	h := newE2EHandler(t, svc, client)
	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot apply-confirm -e staging",
		isPR:    true,
	}, nil)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	select {
	case body := <-result.comments:
		assert.Contains(t, body, "Apply rejected — base schema is newer")
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out waiting for apply-confirm base-schema rejection")
	}

	lock, err := svc.Storage().Locks().Get(t.Context(), dbName, "mysql")
	require.NoError(t, err)
	require.NotNil(t, lock)
	assert.Equal(t, rollbackPendingPlanPrefix+"replacement", lock.PendingPlanID)
}

func registerStaleBaseSchemaComparison(t *testing.T, mux *http.ServeMux, result *planFlowResult) {
	t.Helper()
	registerStaleBaseSchemaComparisonWithHook(t, mux, result, nil)
}

// registerStaleBaseSchemaComparisonWithHook wires the fake GitHub endpoints
// the base-schema freshness gate reads when the base branch gained schema
// commits after the PR diverged. It mirrors real GitHub semantics: the PR
// object's base SHA ("def456") is a creation-time snapshot equal to the merge
// base, so only resolving the base ref reveals the advanced tip, whose schema
// tree differs from the merge base's. The optional hook runs when the
// merge-base comparison is fetched, mid-way through the gate's reads.
func registerStaleBaseSchemaComparisonWithHook(t *testing.T, mux *http.ServeMux, result *planFlowResult, hook func()) {
	t.Helper()
	tip := func() string { return "base-tip-sha" }
	result.BaseTip.Store(&tip)
	mux.HandleFunc("GET /repos/octocat/hello-world/compare/base-tip-sha...abc123", func(w http.ResponseWriter, _ *http.Request) {
		if hook != nil {
			hook()
		}
		require.NoError(t, json.NewEncoder(w).Encode(gh.CommitsComparison{
			MergeBaseCommit: &gh.RepositoryCommit{SHA: new("def456")},
		}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/def456", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(gh.Tree{Entries: []*gh.TreeEntry{
			{Path: new("schema"), Type: new("tree"), SHA: new("schema-tree-old")},
		}}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/base-tip-sha", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(gh.Tree{Entries: []*gh.TreeEntry{
			{Path: new("schema"), Type: new("tree"), SHA: new("schema-tree-new")},
		}}))
	})
}

// TestE2EApplyConfirmRejectsWhenHEADAdvanced verifies that `apply-confirm`
// rejects (does NOT apply, releases the lock) when the PR HEAD advances
// between discovery (cached FetchPullRequest) and the fresh
// FetchPullRequestNoCache fetch used by the checks gate.
func TestE2EApplyConfirmRejectsWhenHEADAdvanced(t *testing.T) {
	dbName := "webhook_confirm_stale"
	svc := setupE2EService(t, dbName)

	// apply-confirm requires a pre-existing lock from a prior `apply`.
	require.NoError(t, svc.Storage().Locks().Acquire(t.Context(), &storage.Lock{
		DatabaseName: dbName,
		DatabaseType: "mysql",
		Repository:   "octocat/hello-world",
		PullRequest:  1,
		Owner:        "octocat/hello-world#1",
	}))
	t.Cleanup(func() {
		_ = svc.Storage().Locks().ForceRelease(context.WithoutCancel(t.Context()), dbName, "mysql")
	})

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	schemaFiles := map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}

	result := setupFakeGitHubForPlan(t, mux, schemaFiles, schemabotConfig, dbName)
	// The eligibility read and discovery see the same commit; it advances afterward.
	result.HeadSHAs = []string{"abc123", "abc123", "newsha456"}
	h := newE2EHandler(t, svc, client)

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot apply-confirm -e staging",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	select {
	case body := <-result.comments:
		assert.Contains(t, body, "Rejected")
		assert.Contains(t, body, "new commits since discovery")
		assert.Contains(t, body, "abc123", "must show discovery SHA")
		assert.Contains(t, body, "newsha456", "must show current SHA")
		assert.Contains(t, body, "schemabot apply-confirm -e staging", "retry hint must show full retry command")
		assert.NotContains(t, body, "Schema Change Status", "apply must not have started")
		assert.NotContains(t, body, "Schema Change Applied", "apply must not have completed")
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out waiting for rejection comment")
	}

	// Lock must be released after rejection so the user can re-run `apply`.
	// The release runs in the handler goroutine after postComment returns,
	// so poll briefly.
	require.Eventually(t, func() bool {
		lock, err := svc.Storage().Locks().Get(t.Context(), dbName, "mysql")
		return err == nil && lock == nil
	}, 5*time.Second, 50*time.Millisecond, "lock must be released after stale-schema rejection")

	applies, err := svc.Storage().Applies().GetByPR(t.Context(), "octocat/hello-world", 1)
	require.NoError(t, err)
	for _, a := range applies {
		assert.NotEqual(t, dbName, a.Database, "no apply for %s should have been started", dbName)
	}
}

// TestE2EApplyDefaultAutoConfirmRejectsWhenHEADAdvanced verifies that the default
// apply flow rejects and releases the lock when the PR HEAD advances between
// discovery and the freshness check.
func TestE2EApplyDefaultAutoConfirmRejectsWhenHEADAdvanced(t *testing.T) {
	dbName := "webhook_manual_apply_stale"
	svc := setupE2EService(t, dbName)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	schemaFiles := map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}

	result := setupFakeGitHubForPlan(t, mux, schemaFiles, schemabotConfig, dbName)
	// Discovery (cached FetchPullRequest) sees abc123; the NoCache fetch
	// just before execution sees a new commit at newsha456.
	// The eligibility read and discovery see the same commit; it advances afterward.
	result.HeadSHAs = []string{"abc123", "abc123", "newsha456"}
	h := newE2EHandler(t, svc, client)

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot apply -e staging",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	// Drain comments looking for the rejection.
	deadline := time.After(30 * time.Second)
	var rejection string
	for rejection == "" {
		select {
		case body := <-result.comments:
			if strings.Contains(body, "Rejected") && strings.Contains(body, "new commits since discovery") {
				rejection = body
			}
		case <-deadline:
			require.FailNow(t, "timed out waiting for rejection comment")
		}
	}

	assert.Contains(t, rejection, "abc123", "rejection must show discovery SHA")
	assert.Contains(t, rejection, "newsha456", "rejection must show current SHA")
	assert.Contains(t, rejection, "schemabot apply -e staging", "retry hint must reference the env")

	// Lock acquired earlier in handleApplyCommand must be released so the
	// user can re-run cleanly. Release runs after postComment; poll briefly.
	require.Eventually(t, func() bool {
		lock, err := svc.Storage().Locks().Get(t.Context(), dbName, "mysql")
		return err == nil && lock == nil
	}, 5*time.Second, 50*time.Millisecond, "lock must be released after stale-schema rejection")
}

// TestE2EApplyConfirmStaleSchemaPreservesOtherPRLock verifies that when
// `apply-confirm` runs on PR #1 and the schema-freshness check rejects, the
// per-target lock held by a different PR (#999) is NOT released. Using
// owner-scoped Release rather than ForceRelease ensures stale-schema
// rejections cannot inadvertently clear an unrelated PR's lock.
func TestE2EApplyConfirmStaleSchemaPreservesOtherPRLock(t *testing.T) {
	dbName := "webhook_confirm_stale_otherlock"
	svc := setupE2EService(t, dbName)

	// Pre-seed a lock owned by a different PR (#999).
	otherOwner := "octocat/hello-world#999"
	require.NoError(t, svc.Storage().Locks().Acquire(t.Context(), &storage.Lock{
		DatabaseName: dbName,
		DatabaseType: "mysql",
		Repository:   "octocat/hello-world",
		PullRequest:  999,
		Owner:        otherOwner,
	}))
	t.Cleanup(func() {
		_ = svc.Storage().Locks().ForceRelease(context.WithoutCancel(t.Context()), dbName, "mysql")
	})

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	schemaFiles := map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}

	result := setupFakeGitHubForPlan(t, mux, schemaFiles, schemabotConfig, dbName)
	// HEAD advances between cached discovery and NoCache fetch, triggering
	// the stale-schema rejection on PR #1.
	// The eligibility read and discovery see the same commit; it advances afterward.
	result.HeadSHAs = []string{"abc123", "abc123", "newsha456"}
	h := newE2EHandler(t, svc, client)

	// Webhook delivery for PR #1 — but the lock is held by PR #999.
	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot apply-confirm -e staging",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	select {
	case body := <-result.comments:
		assert.Contains(t, body, "Rejected", "stale-schema rejection must still post the rejection comment")
		assert.Contains(t, body, "new commits since discovery")
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out waiting for rejection comment")
	}

	// The other PR's lock must remain intact for the full polling window —
	// long enough for the handler's owner-scoped Release attempt to land
	// (and silently no-op as ErrLockNotOwned) before t.Cleanup tears down
	// the containers. require.Never both asserts the lock is preserved and
	// synchronises with the async handler so we don't race shutdown.
	require.Never(t, func() bool {
		lock, err := svc.Storage().Locks().Get(t.Context(), dbName, "mysql")
		return err != nil || lock == nil || lock.Owner != otherOwner
	}, 1*time.Second, 50*time.Millisecond, "other PR's lock must remain intact after stale-schema rejection on PR #1")
}

// TestE2EPlanRejectsWhenHEADAdvanced verifies that `schemabot plan` rejects
// (does NOT post a plan comment rendered against stale schema files) when
// the PR HEAD advances between discovery and the freshness check.
func TestE2EPlanRejectsWhenHEADAdvanced(t *testing.T) {
	dbName := "webhook_plan_stale"
	svc := setupE2EService(t, dbName)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	schemaFiles := map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}

	result := setupFakeGitHubForPlan(t, mux, schemaFiles, schemabotConfig, dbName)
	result.HeadSHAs = []string{"abc123", "newsha456"}
	h := newE2EHandler(t, svc, client)

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot plan -e staging",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	select {
	case body := <-result.comments:
		assert.Contains(t, body, "Rejected")
		assert.Contains(t, body, "new commits since discovery")
		assert.Contains(t, body, "abc123")
		assert.Contains(t, body, "newsha456")
		assert.Contains(t, body, "schemabot plan -e staging")
		assert.NotContains(t, body, "Schema Change Plan", "stale plan comment must not be posted")
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out waiting for rejection comment")
	}
}

// TestE2EApplyConfirmRejectsWhenPlanSHAStale verifies the cross-delivery
// freshness guard: apply-confirm rejects (no apply, lock released) when the
// stored plan was rendered against an older commit than the current PR HEAD.
//
// This is the window assertSchemaStillCurrent cannot see: HEAD advances
// between the confirmation plan being posted and the user clicking
// apply-confirm. At confirm time the within-delivery comparison
// (confirm-time discovery vs fresh fetch) sees the same new SHA on both
// sides and passes — but the plan the user actually reviewed was rendered
// for the old commit. The guard catches this by comparing the stored plan's
// HeadSHA against the fresh PR HEAD.
//
// Scenario:
//  1. A prior `apply` was already issued; it stored a plan rendered at
//     "abc123" (seeded directly), posted the confirmation comment, and left
//     an action_required check + an owned lock behind.
//  2. The PR HEAD has since advanced to "newsha456" (all fake-GitHub calls
//     in this test return "newsha456", so the within-delivery check passes).
//  3. The user comments `schemabot apply-confirm -e staging`.
//
// Expected: rejection comment naming both SHAs, lock released, no apply
// started, metric incremented.
func TestE2EApplyConfirmRejectsWhenPlanSHAStale(t *testing.T) {
	dbName := "webhook_confirm_stale_plan"
	svc := setupE2EService(t, dbName)

	// Seed a check record matching what storeApplyCheckRecord would have
	// created when the original `apply` posted the confirmation comment.
	seedCheck(t, svc, dbName, "staging", "action_required")

	// Seed the lock owned by this PR (from the prior `apply`). PendingPlanID
	// matches the stale plan_identifier seeded just below — apply-confirm
	// loads the confirmation plan via this field, not by "newest plan for
	// target", so plain `schemabot plan` rows cannot defeat the check.
	const stalePlanID = "plan_stale_abc123"
	require.NoError(t, svc.Storage().Locks().Acquire(t.Context(), &storage.Lock{
		DatabaseName:  dbName,
		DatabaseType:  "mysql",
		Repository:    "octocat/hello-world",
		PullRequest:   1,
		Owner:         "octocat/hello-world#1",
		PendingPlanID: stalePlanID,
	}))
	t.Cleanup(func() {
		_ = svc.Storage().Locks().ForceRelease(context.WithoutCancel(t.Context()), dbName, "mysql")
	})

	// Seed the stored plan rendered at the OLD HEAD ("abc123"). This is the
	// plan the user reviewed; the cross-delivery guard must reject when the
	// fresh HEAD no longer matches.
	planID, err := svc.Storage().Plans().Create(t.Context(), &storage.Plan{
		PlanIdentifier: stalePlanID,
		Database:       dbName,
		DatabaseType:   "mysql",
		Deployment:     dbName,
		Target:         dbName,
		Repository:     "octocat/hello-world",
		PullRequest:    1,
		Environment:    "staging",
		HeadSHA:        "abc123",
		CreatedAt:      time.Now(),
	})
	require.NoError(t, err)
	require.NotZero(t, planID)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	schemaFiles := map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}

	result := setupFakeGitHubForPlan(t, mux, schemaFiles, schemabotConfig, dbName)
	// Every FetchPullRequest in this delivery returns "newsha456" — the
	// within-delivery check (assertSchemaStillCurrent) therefore passes. The
	// cross-delivery guard must still reject because the stored plan's
	// HeadSHA ("abc123") doesn't match.
	result.HeadSHAs = []string{"newsha456"}
	registerFreshBaseComparison(t, mux, "newsha456")
	h := newE2EHandler(t, svc, client)

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot apply-confirm -e staging",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	select {
	case body := <-result.comments:
		assert.Contains(t, body, "Rejected")
		assert.Contains(t, body, "the plan you confirmed is stale",
			"comment must explain that the stored plan, not just discovery, is stale")
		assert.Contains(t, body, "abc123", "must show the stored plan's SHA")
		assert.Contains(t, body, "newsha456", "must show the current PR HEAD")
		assert.Contains(t, body, "schemabot apply -e staging",
			"retry hint must point at `apply` (a fresh plan is needed), not `apply-confirm`")
		assert.NotContains(t, body, "Schema Change Status", "apply must not have started")
		assert.NotContains(t, body, "Schema Change Applied", "apply must not have completed")
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out waiting for rejection comment")
	}

	// Lock owned by this PR must be released so the user can re-issue `apply`.
	require.Eventually(t, func() bool {
		lock, err := svc.Storage().Locks().Get(t.Context(), dbName, "mysql")
		return err == nil && lock == nil
	}, 5*time.Second, 50*time.Millisecond, "lock must be released after stale-plan rejection")

	// No apply record must have been created — executeApply must not have run.
	applies, err := svc.Storage().Applies().GetByPR(t.Context(), "octocat/hello-world", 1)
	require.NoError(t, err)
	for _, a := range applies {
		assert.NotEqual(t, dbName, a.Database, "no apply for %s should have been started", dbName)
	}
}

func TestE2EApplyConfirmRejectsRollbackLock(t *testing.T) {
	dbName := "webhook_confirm_rollback_lock"
	svc := setupE2EService(t, dbName)

	require.NoError(t, svc.Storage().Locks().Acquire(t.Context(), &storage.Lock{
		DatabaseName:  dbName,
		DatabaseType:  "mysql",
		Repository:    "octocat/hello-world",
		PullRequest:   1,
		Owner:         "octocat/hello-world#1",
		PendingPlanID: rollbackPendingPlanID("plan_rollback_abc123"),
	}))
	t.Cleanup(func() {
		_ = svc.Storage().Locks().ForceRelease(context.WithoutCancel(t.Context()), dbName, "mysql")
	})

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	result := setupFakeGitHubForPlan(t, mux, map[string]string{
		"users.sql": "CREATE TABLE `users` (`id` bigint unsigned NOT NULL, PRIMARY KEY (`id`)) ENGINE=InnoDB;",
	}, schemabotConfig, dbName)
	h := newE2EHandler(t, svc, client)

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot apply-confirm -e staging",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	select {
	case body := <-result.comments:
		assert.Contains(t, body, "rollback plan")
		assert.Contains(t, body, "schemabot rollback-confirm")
		assert.NotContains(t, body, "Schema Change Status")
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out waiting for rollback-lock rejection comment")
	}

	applies, err := svc.Storage().Applies().GetByPR(t.Context(), "octocat/hello-world", 1)
	require.NoError(t, err)
	for _, a := range applies {
		assert.NotEqual(t, dbName, a.Database, "apply-confirm must not create an apply for a rollback lock")
	}
}

// TestE2EApplyConfirmStalePlanPreservesOtherPRLock is the cross-delivery
// sibling of TestE2EApplyConfirmStaleSchemaPreservesOtherPRLock: it locks in
// the lock-release semantics on the cross-delivery path.
//
// Today the cross-delivery guard releases via ForceRelease because the
// release fires only AFTER the lock-ownership check has verified that this
// PR holds the lock. This test pins that invariant: pre-seed a lock owned
// by a different PR (#999), trigger a stale-plan condition on PR #1, and
// assert PR #999's lock is preserved. If a future refactor moves the
// cross-delivery check above the ownership gate (e.g. to "fail fast" before
// loading the lock), this test will fail and force the author to either
// keep the ordering or switch to owner-scoped Release at the same time.
func TestE2EApplyConfirmStalePlanPreservesOtherPRLock(t *testing.T) {
	dbName := "webhook_confirm_stale_plan_otherlock"
	svc := setupE2EService(t, dbName)

	seedCheck(t, svc, dbName, "staging", "action_required")

	// Lock held by a different PR.
	otherOwner := "octocat/hello-world#999"
	require.NoError(t, svc.Storage().Locks().Acquire(t.Context(), &storage.Lock{
		DatabaseName: dbName,
		DatabaseType: "mysql",
		Repository:   "octocat/hello-world",
		PullRequest:  999,
		Owner:        otherOwner,
	}))
	t.Cleanup(func() {
		_ = svc.Storage().Locks().ForceRelease(context.WithoutCancel(t.Context()), dbName, "mysql")
	})

	// Stored plan for PR #1 rendered at the OLD HEAD.
	_, err := svc.Storage().Plans().Create(t.Context(), &storage.Plan{
		PlanIdentifier: "plan_stale_pr1_abc123",
		Database:       dbName,
		DatabaseType:   "mysql",
		Deployment:     dbName,
		Target:         dbName,
		Repository:     "octocat/hello-world",
		PullRequest:    1,
		Environment:    "staging",
		HeadSHA:        "abc123",
		CreatedAt:      time.Now(),
	})
	require.NoError(t, err)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	schemaFiles := map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}

	result := setupFakeGitHubForPlan(t, mux, schemaFiles, schemabotConfig, dbName)
	result.HeadSHAs = []string{"newsha456"}
	h := newE2EHandler(t, svc, client)

	// PR #1 attempts apply-confirm; the lock is held by PR #999 so the
	// ownership check rejects first (before the cross-delivery plan check
	// even runs). The lock-conflict comment is posted, but PR #999's lock
	// must remain untouched.
	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot apply-confirm -e staging",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	// Drain whatever comment the handler posts (lock-conflict or stale-plan,
	// depending on guard ordering); the assertion that matters is that the
	// other PR's lock survives.
	select {
	case <-result.comments:
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out waiting for any comment")
	}

	require.Never(t, func() bool {
		lock, err := svc.Storage().Locks().Get(t.Context(), dbName, "mysql")
		return err != nil || lock == nil || lock.Owner != otherOwner
	}, 1*time.Second, 50*time.Millisecond, "other PR's lock must remain intact after stale-plan handling on PR #1")
}

// TestE2EApplyConfirmRejectsWhenPlainPlanSupersedesApplyPlan covers the
// cross-delivery race that the per-target "newest plan" lookup cannot see:
//
//  1. `schemabot apply -e staging` posts a confirmation plan at PR HEAD abc123
//     and acquires the lock with PendingPlanID pointing at that plan.
//  2. A new commit pushes the PR HEAD to newsha456.
//  3. A plain `schemabot plan -e staging` runs at newsha456; its plan row
//     lands in the same `plans` table.
//  4. A reviewer scrolls back to the abc123 confirmation comment and clicks
//     apply-confirm.
//
// The lock-pinned plan_identifier ensures apply-confirm loads the plan the
// human actually reviewed (abc123). A "latest plan for repo+pr+env+database"
// lookup would pick up the newer plain plan at newsha456 and let the stale
// confirmation comment proceed — exactly the gap reported by Codex on #143.
func TestE2EApplyConfirmRejectsWhenPlainPlanSupersedesApplyPlan(t *testing.T) {
	dbName := "webhook_confirm_plain_supersedes_apply"
	svc := setupE2EService(t, dbName)

	seedCheck(t, svc, dbName, "staging", "action_required")

	const applyPlanID = "plan_apply_abc123"
	const plainPlanID = "plan_plain_newsha456"

	// Lock acquired by `schemabot apply`, pinned to the confirmation plan.
	require.NoError(t, svc.Storage().Locks().Acquire(t.Context(), &storage.Lock{
		DatabaseName:  dbName,
		DatabaseType:  "mysql",
		Repository:    "octocat/hello-world",
		PullRequest:   1,
		Owner:         "octocat/hello-world#1",
		PendingPlanID: applyPlanID,
	}))
	t.Cleanup(func() {
		_ = svc.Storage().Locks().ForceRelease(context.WithoutCancel(t.Context()), dbName, "mysql")
	})

	// Confirmation plan the user actually reviewed (older commit).
	_, err := svc.Storage().Plans().Create(t.Context(), &storage.Plan{
		PlanIdentifier: applyPlanID,
		Database:       dbName,
		DatabaseType:   "mysql",
		Deployment:     dbName,
		Target:         dbName,
		Repository:     "octocat/hello-world",
		PullRequest:    1,
		Environment:    "staging",
		HeadSHA:        "abc123",
		CreatedAt:      time.Now().Add(-time.Minute),
	})
	require.NoError(t, err)

	// Plain `schemabot plan` written AFTER the new commit. With a "latest plan
	// for target" lookup, this would defeat the cross-delivery guard. With
	// the lock-pinned PendingPlanID, this row is ignored at confirm time.
	_, err = svc.Storage().Plans().Create(t.Context(), &storage.Plan{
		PlanIdentifier: plainPlanID,
		Database:       dbName,
		DatabaseType:   "mysql",
		Deployment:     dbName,
		Target:         dbName,
		Repository:     "octocat/hello-world",
		PullRequest:    1,
		Environment:    "staging",
		HeadSHA:        "newsha456",
		CreatedAt:      time.Now(),
	})
	require.NoError(t, err)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	schemaFiles := map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}

	result := setupFakeGitHubForPlan(t, mux, schemaFiles, schemabotConfig, dbName)
	// Current HEAD seen by every PR fetch in this delivery — matches the
	// later plain plan, not the confirmation plan.
	result.HeadSHAs = []string{"newsha456"}
	registerFreshBaseComparison(t, mux, "newsha456")
	h := newE2EHandler(t, svc, client)

	confirmReq := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot apply-confirm -e staging",
		isPR:    true,
	}, nil)
	confirmRR := httptest.NewRecorder()
	h.ServeHTTP(confirmRR, confirmReq)
	require.Equal(t, http.StatusOK, confirmRR.Code)

	select {
	case body := <-result.comments:
		assert.Contains(t, body, "Rejected", "must reject the stale confirmation")
		assert.Contains(t, body, "the plan you confirmed is stale")
		assert.Contains(t, body, "abc123", "must name the plan SHA the user reviewed")
		assert.Contains(t, body, "newsha456", "must name the current HEAD")
		assert.NotContains(t, body, "Schema Change Status", "apply must not start")
		assert.NotContains(t, body, "Schema Change Applied", "apply must not complete")
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out waiting for apply-confirm rejection")
	}

	applies, err := svc.Storage().Applies().GetByPR(t.Context(), "octocat/hello-world", 1)
	require.NoError(t, err)
	for _, a := range applies {
		assert.NotEqual(t, dbName, a.Database,
			"a stale confirmation plan must never start an apply, even when a newer plain plan exists")
	}
}

// TestE2EApplyAutoConfirmReGatesAgainstFreshHEADBeforeApply verifies that the
// `apply -y` auto-confirm branch re-evaluates the PR checks gate against the
// fresh HEAD immediately before executeApply, even when the HEAD has not
// moved (so the schema-freshness check passes). This catches the case where
// a required check transitioned to failing on the same SHA — e.g. CI re-ran
// red, or a new required check was added — between the discovery-time early
// gate and the apply itself.
func TestE2EApplyAutoConfirmReGatesAgainstFreshHEADBeforeApply(t *testing.T) {
	dbName := "webhook_auto_confirm_regate"
	svc := setupE2EService(t, dbName)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	schemaFiles := map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}

	result := setupFakeGitHubForPlan(t, mux, schemaFiles, schemabotConfig, dbName)
	// HEAD does not advance — both /pulls/1 calls return abc123 (default).
	// The schema-freshness check therefore passes; the re-gate is the only
	// thing that can still block the apply.

	// Check-status handler: PASS on the early gate read, FAIL on the fresh-HEAD
	// re-gate read. Without the re-gate, this transition would be invisible to
	// `apply -y` and the apply would proceed against red CI.
	var checkStatusReads atomic.Int64
	provider := func() []checkStatusNode {
		if checkStatusReads.Add(1) <= 2 {
			return nil
		}
		return []checkStatusNode{{
			Typename:   "CheckRun",
			Name:       "ci/lint",
			Status:     "completed",
			Conclusion: "failure",
			AppSlug:    "ci-bot",
		}}
	}
	result.CheckStatusNodes.Store(&provider)

	h := newE2EHandler(t, svc, client)

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot apply -e staging",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	// Expect a "Apply Blocked … checks failing" comment from the re-gate.
	// Drain comments looking for the blocking message; fail if anything
	// indicates the apply started.
	deadline := time.After(30 * time.Second)
	var blocked string
	for blocked == "" {
		select {
		case body := <-result.comments:
			assert.NotContains(t, body, "Schema Change Status", "apply must not have started")
			assert.NotContains(t, body, "Schema Change Applied", "apply must not have completed")
			if strings.Contains(body, "Apply Blocked") && strings.Contains(body, "ci/lint") {
				blocked = body
			}
		case <-deadline:
			require.FailNow(t, "timed out waiting for fresh-HEAD checks-gate block comment")
		}
	}

	assert.Contains(t, blocked, "failure", "block comment must show the failing conclusion")
	assert.Contains(t, blocked, "staging", "retry hint must reference the env")

	// Re-gate must have actually happened. Each gate reads commit statuses and
	// check runs, and singleflight does not memoise across sequential calls, so
	// the fresh-HEAD re-gate hits the mock again.
	assert.GreaterOrEqual(t, checkStatusReads.Load(), int64(4),
		"expected early gate + fresh-HEAD re-gate check-status reads")

	// Lock must be released so the user can re-run `apply -y` once checks recover.
	require.Eventually(t, func() bool {
		lock, err := svc.Storage().Locks().Get(t.Context(), dbName, "mysql")
		return err == nil && lock == nil
	}, 5*time.Second, 50*time.Millisecond, "lock must be released after fresh-HEAD checks-gate block")

	// No apply record — executeApply must not have been reached.
	applies, err := svc.Storage().Applies().GetByPR(t.Context(), "octocat/hello-world", 1)
	require.NoError(t, err)
	for _, a := range applies {
		assert.NotEqual(t, dbName, a.Database, "no apply for %s should have been started", dbName)
	}
}

// TestE2EApplyAutoConfirmFreshHEADBlockPreservesOtherPRLock verifies that when
// the fresh-HEAD checks gate blocks `apply -y` and the per-target lock has
// changed owner to a different PR between acquisition and the block, the
// owner-scoped Release leaves the other PR's lock intact. ForceRelease here
// would inadvertently clear that lock and remove the concurrency safety gate.
func TestE2EApplyAutoConfirmFreshHEADBlockPreservesOtherPRLock(t *testing.T) {
	dbName := "webhook_auto_confirm_regate_otherlock"
	svc := setupE2EService(t, dbName)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	schemaFiles := map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}

	result := setupFakeGitHubForPlan(t, mux, schemaFiles, schemabotConfig, dbName)
	// HEAD does not advance — schema-freshness check passes; the re-gate is
	// the only thing that can still block.

	otherOwner := "octocat/hello-world#999"
	t.Cleanup(func() {
		_ = svc.Storage().Locks().ForceRelease(context.WithoutCancel(t.Context()), dbName, "mysql")
	})

	// Check-status handler: PASS on the early gate read; on the re-gate read,
	// FIRST swap the lock owner to a different PR (#999), THEN return FAILURE.
	// The swap simulates an unrelated `schemabot unlock` + another PR
	// acquiring the lock in the window between our acquire and our re-gate.
	var checkStatusReads atomic.Int64
	provider := func() []checkStatusNode {
		if checkStatusReads.Add(1) <= 2 {
			return nil
		}
		// Re-gate read: swap the lock to PR #999 before responding FAILURE.
		// ForceRelease then re-Acquire is the closest analogue to "another
		// caller cleared and reacquired" within a single test process.
		_ = svc.Storage().Locks().ForceRelease(t.Context(), dbName, "mysql")
		_ = svc.Storage().Locks().Acquire(t.Context(), &storage.Lock{
			DatabaseName: dbName,
			DatabaseType: "mysql",
			Repository:   "octocat/hello-world",
			PullRequest:  999,
			Owner:        otherOwner,
		})
		return []checkStatusNode{{
			Typename:   "CheckRun",
			Name:       "ci/lint",
			Status:     "completed",
			Conclusion: "failure",
			AppSlug:    "ci-bot",
		}}
	}
	result.CheckStatusNodes.Store(&provider)

	h := newE2EHandler(t, svc, client)

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot apply -e staging",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	// Drain comments until the blocking message lands; fail if the apply started.
	deadline := time.After(30 * time.Second)
	var blocked string
	for blocked == "" {
		select {
		case body := <-result.comments:
			assert.NotContains(t, body, "Schema Change Status", "apply must not have started")
			assert.NotContains(t, body, "Schema Change Applied", "apply must not have completed")
			if strings.Contains(body, "Apply Blocked") && strings.Contains(body, "ci/lint") {
				blocked = body
			}
		case <-deadline:
			require.FailNow(t, "timed out waiting for fresh-HEAD checks-gate block comment")
		}
	}

	// The other PR's lock must remain intact through the full polling window —
	// long enough for the gate-block path's owner-scoped Release attempt to
	// land (and silently no-op as ErrLockNotOwned) before t.Cleanup tears
	// down. require.Never both asserts the lock is preserved and synchronises
	// with the async handler so we don't race shutdown.
	require.Never(t, func() bool {
		lock, err := svc.Storage().Locks().Get(t.Context(), dbName, "mysql")
		return err != nil || lock == nil || lock.Owner != otherOwner
	}, 1*time.Second, 50*time.Millisecond, "other PR's lock must remain intact after fresh-HEAD gate block on PR #1")
}

// TestE2EApplyThreeEnvEnforcement verifies that checkPriorEnvironments checks ALL
// prior environments, not just the immediately previous one. Uses 3 environments
// (sandbox → staging → production) and calls checkPriorEnvironments directly
// (bypassing config validation which currently restricts to staging/production).
func TestE2EApplyThreeEnvEnforcement(t *testing.T) {
	dbName := "webhook_three_env"
	svc := setupE2EService(t, dbName)
	svc.Config().EnvironmentOrder = []string{"sandbox", "staging", "production"}

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	// Capture comments
	comments := make(chan string, 10)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Body string `json:"body"`
		}
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		comments <- body.Body
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
	})

	h := newE2EHandler(t, svc, client)
	envs := []string{"sandbox", "staging", "production"}

	// Case 1: production blocked when sandbox is action_required
	seedCheck(t, svc, dbName, "sandbox", "action_required")

	blocked, err := h.checkPriorEnvironments(t.Context(), "octocat/hello-world", 1, "abc123",
		dbName, "mysql", "production", envs, 1, false, testApplyRetry)
	require.NoError(t, err)
	assert.True(t, blocked, "production should be blocked when sandbox is action_required")

	select {
	case body := <-comments:
		assert.Contains(t, body, "sandbox")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "timed out waiting for blocked comment (case 1)")
	}

	// Case 2: production blocked when sandbox is success but staging is action_required
	seedCheck(t, svc, dbName, "sandbox", "success")
	seedCheck(t, svc, dbName, "staging", "action_required")

	blocked, err = h.checkPriorEnvironments(t.Context(), "octocat/hello-world", 1, "abc123",
		dbName, "mysql", "production", envs, 1, false, testApplyRetry)
	require.NoError(t, err)
	assert.True(t, blocked, "production should be blocked when staging is action_required")

	select {
	case body := <-comments:
		assert.Contains(t, body, "staging")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "timed out waiting for blocked comment (case 2)")
	}

	// Case 3: production allowed when both sandbox and staging are success
	seedCheck(t, svc, dbName, "staging", "success")

	blocked, err = h.checkPriorEnvironments(t.Context(), "octocat/hello-world", 1, "abc123",
		dbName, "mysql", "production", envs, 1, false, testApplyRetry)
	require.NoError(t, err)
	assert.False(t, blocked, "production should not be blocked when all prior envs are success")

	// Case 4: staging only requires sandbox (not production)
	seedCheck(t, svc, dbName, "sandbox", "action_required")

	blocked, err = h.checkPriorEnvironments(t.Context(), "octocat/hello-world", 1, "abc123",
		dbName, "mysql", "staging", envs, 1, false, testApplyRetry)
	require.NoError(t, err)
	assert.True(t, blocked, "staging should be blocked when sandbox is action_required")

	// Case 5: sandbox (first env) is never blocked
	blocked, err = h.checkPriorEnvironments(t.Context(), "octocat/hello-world", 1, "abc123",
		dbName, "mysql", "sandbox", envs, 1, false, testApplyRetry)
	require.NoError(t, err)
	assert.False(t, blocked, "sandbox (first env) should never be blocked")
}

// TestE2EApplyStoresServerSideTarget verifies that the apply handler stores the
// target resolved from server config on the generated plan.
func TestE2EApplyStoresServerSideTarget(t *testing.T) {
	dbName := "webhook_apply_target"
	svc := setupE2EService(t, dbName)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	schemaFiles := map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}

	result := setupFakeGitHubForPlan(t, mux, schemaFiles, schemabotConfig, dbName)

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	installClient := ghclient.NewInstallationClient(client, logger)
	factory := &fakeClientFactory{client: installClient}

	h := NewHandler(svc, factory, nil, logger, WithInsecureSkipSignatureVerification())

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot apply -e staging",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "apply started")

	// Wait for the apply plan confirmation comment.
	select {
	case body := <-result.comments:
		assert.Contains(t, body, "## Schema Change Apply")
		assert.Contains(t, body, "CREATE TABLE")
		assert.Contains(t, body, dbName)
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out waiting for apply plan comment")
	}

	// Verify the stored plan has the server-side target.
	plans, err := svc.Storage().Plans().GetByPR(t.Context(), "octocat/hello-world", 1)
	require.NoError(t, err)
	require.NotEmpty(t, plans, "expected at least one stored plan")

	// The plan stored during the apply re-plan should reference our database
	var found bool
	for _, plan := range plans {
		if plan.Database == dbName {
			assert.Equal(t, dbName, plan.Target)
			assert.Equal(t, dbName, plan.Deployment)
			found = true
			break
		}
	}
	assert.True(t, found, "expected a stored plan for database %s", dbName)

	// Clean up lock
	t.Cleanup(func() {
		_ = svc.Storage().Locks().ForceRelease(context.WithoutCancel(t.Context()), dbName, "mysql")
	})
}

// seedTargetTable creates a table in the target database.
func seedTargetTable(t *testing.T, dbName, ddl string) {
	t.Helper()

	appDSN := strings.Replace(e2eTargetDSN, "/target_test", "/"+dbName, 1) + "&multiStatements=true"
	db, err := sql.Open("block-mysql", appDSN)
	require.NoError(t, err)
	defer utils.CloseAndLog(db)

	_, err = db.ExecContext(t.Context(), ddl)
	require.NoError(t, err)
}
