//go:build integration

// A rollback pinned a plan and took the database lock while its PR was open,
// and the PR merged before the rollback was confirmed. The refusal names
// unlock, and unlock on the merged PR frees the database for the PR that
// reverts the change.

package webhook

import (
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/action"
)

// The merged PR's rollback-confirm is refused and the refusal tells the
// operator to comment unlock on the merged PR. Following that instruction
// releases the pinned lock, and the PR that reverts the change can then take
// the database lock, which it could not while the merged PR held it.
func TestE2EMergedPRRollbackConfirmRefusalLockIsReleasedByUnlockForTheRevertPR(t *testing.T) {
	const (
		dbName = "webhook_merged_rollback_lock"
		planID = "rbplan-merged-pr"
	)
	ctx := t.Context()
	svc := setupE2EServiceOpts(t, dbName, e2eServiceOpts{skipOperator: true})
	_, err := svc.Storage().Plans().Create(ctx, &storage.Plan{
		PlanIdentifier: planID,
		Database:       dbName,
		DatabaseType:   storage.DatabaseTypeMySQL,
		Deployment:     dbName,
		Target:         dbName,
		Repository:     "octocat/hello-world",
		PullRequest:    1,
		Environment:    "staging",
		HeadSHA:        "abc123",
		CreatedAt:      time.Now(),
		Namespaces: map[string]*storage.NamespacePlanData{
			"default": {Tables: []storage.TableChange{{
				Table:     "users",
				DDL:       "ALTER TABLE `users` DROP COLUMN `email`",
				Operation: "alter",
			}}},
		},
	})
	require.NoError(t, err)
	require.NoError(t, svc.Storage().Locks().Acquire(ctx, &storage.Lock{
		DatabaseName:  dbName,
		DatabaseType:  storage.DatabaseTypeMySQL,
		Repository:    "octocat/hello-world",
		PullRequest:   1,
		Owner:         "octocat/hello-world#1",
		PendingPlanID: rollbackPendingPlanID(planID),
	}))

	client, mux := setupGitHubServer(t)
	comments := recordComments(t, mux)
	serveRollbackGatePullRequest(mux, "closed", true)
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	h := NewHandler(svc, &fakeClientFactory{client: ghclient.NewInstallationClient(client, logger)}, nil, logger)
	drainWebhookWorkOnCleanup(t, h)

	retry, err := h.rollbackConfirmCommandCore(ctx, "octocat/hello-world", 1, "staging", 12345, "testuser", CommandResult{Action: action.RollbackConfirm, Environment: "staging"})
	require.NoError(t, err)
	assert.False(t, retry)
	refusal := requireComment(t, comments, "merged PR rollback-confirm refusal")
	assert.Contains(t, refusal, "Rollback Blocked: PR Is Merged")
	assert.Contains(t, refusal, "This PR still holds the lock on `"+dbName+"`")
	assert.Contains(t, refusal, "`schemabot unlock` on this PR")

	held, err := svc.Storage().Locks().Get(ctx, dbName, storage.DatabaseTypeMySQL)
	require.NoError(t, err)
	require.NotNil(t, held, "the refusal leaves the lock for unlock to release")
	revertPRLock := &storage.Lock{
		DatabaseName: dbName,
		DatabaseType: storage.DatabaseTypeMySQL,
		Repository:   "octocat/hello-world",
		PullRequest:  2,
		Owner:        "octocat/hello-world#2",
	}
	require.Error(t, svc.Storage().Locks().Acquire(ctx, revertPRLock), "the merged PR's lock blocks the revert PR until it is released")

	// The command is received after the lock was acquired, so the receipt
	// bound covers it.
	retry, err = h.unlockCommandCore(ctx, time.Now().Add(2*time.Second), "octocat/hello-world", 1, 12345, "testuser", CommandResult{Action: action.Unlock})
	require.NoError(t, err)
	assert.False(t, retry)
	_ = requireComment(t, comments, "unlock answer")

	released, err := svc.Storage().Locks().Get(ctx, dbName, storage.DatabaseTypeMySQL)
	require.NoError(t, err)
	assert.Nil(t, released, "unlock on the merged PR releases the lock the rollback pinned")
	require.NoError(t, svc.Storage().Locks().Acquire(ctx, revertPRLock), "the revert PR can take the database lock once the merged PR's lock is released")
}
