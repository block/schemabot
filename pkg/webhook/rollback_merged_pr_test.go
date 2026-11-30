package webhook

import (
	"encoding/json"
	"errors"
	"net/http"
	"testing"

	gh "github.com/google/go-github/v86/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/storage"
)

// serveRollbackGatePullRequest serves PR #1 in the given GitHub state to the
// rollback commands' merged-PR gate; a merged PR is reported as closed with
// merged set.
func serveRollbackGatePullRequest(mux *http.ServeMux, prState string, merged bool) {
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(gh.PullRequest{State: &prState, Merged: &merged})
	})
}

// serveRollbackGatePullRequestFailure fails the PR read, so the gate cannot
// verify the PR state.
func serveRollbackGatePullRequestFailure(mux *http.ServeMux) {
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	})
}

// A rollback comment on a merged PR is refused with the remedy: the merge put
// the change on the base branch, so the next plan would propose it again, and
// a new PR that reverts the change is what undoes it. The refusal is the
// command's answer, and the database lock is never touched.
func TestRollbackCommandCoreRefusesAMergedPR(t *testing.T) {
	client, mux := setupGitHubServer(t)
	comments := recordComments(t, mux)
	serveRollbackGatePullRequest(mux, "closed", true)
	lockStore := &rollbackTestLockStore{}
	h := unlockTestHandler(t, validRollbackStorage(lockStore), ghclient.NewInstallationClient(client, testLogger()))

	retry, err := h.rollbackCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "testuser", rollbackCommand())

	require.NoError(t, err)
	assert.False(t, retry, "a verified merged PR is the command's answer; re-driving would refuse again")
	assert.Zero(t, lockStore.acquireCalls, "a refused rollback must not take the database lock")
	assert.Zero(t, lockStore.releaseCalls)
	body := requireComment(t, comments, "merged PR rollback refusal")
	assert.Contains(t, body, "## ⛔ Rollback Blocked: PR Is Merged — Staging")
	assert.Contains(t, body, "@testuser")
	assert.Contains(t, body, "open a new PR that reverts it in the schema files, then apply from there")
	assert.NotContains(t, body, "Rollback Failed")
}

// A PR closed without merging keeps rollback: it is the recovery path for the
// apply an abandoned PR ran, so the command goes on to take the lock.
func TestRollbackCommandCoreAllowsAClosedUnmergedPR(t *testing.T) {
	client, mux := setupGitHubServer(t)
	_ = recordComments(t, mux)
	serveRollbackGatePullRequest(mux, "closed", false)
	lockStore := &rollbackTestLockStore{}
	h := unlockTestHandler(t, validRollbackStorage(lockStore), ghclient.NewInstallationClient(client, testLogger()))

	_, _ = h.rollbackCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "testuser", rollbackCommand())

	assert.Positive(t, lockStore.acquireCalls, "a PR closed without merging still rolls back, so the command takes the lock")
}

// A PR state that cannot be read stops the rollback before any lock is taken:
// the gate fails closed, the PR gets the sanitized retryable error, and a
// durable driver re-drives the command.
func TestRollbackCommandCoreFailsClosedWhenThePRStateIsUnreadable(t *testing.T) {
	for _, tc := range []struct {
		name         string
		suppress     bool
		wantComments int
	}{
		{name: "synchronous handling posts the retryable error", wantComments: 1},
		{name: "the durable driver withholds it and posts the terminal answer itself", suppress: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, mux := setupGitHubServer(t)
			comments := recordComments(t, mux)
			serveRollbackGatePullRequestFailure(mux)
			lockStore := &rollbackTestLockStore{}
			h := unlockTestHandler(t, validRollbackStorage(lockStore), ghclient.NewInstallationClient(client, testLogger()))
			command := rollbackCommand()
			command.SuppressRetryComments = tc.suppress

			retry, err := h.rollbackCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "testuser", command)

			require.Error(t, err)
			assert.True(t, retry, "an unverified PR state is transient, so a durable driver re-drives")
			assert.Zero(t, lockStore.acquireCalls, "an unverified PR state must not let the rollback take the lock")
			assert.Len(t, comments, tc.wantComments)
			if tc.wantComments > 0 {
				body := requireComment(t, comments, "unverified PR state comment")
				assert.Contains(t, body, "Could not verify the pull request state, so the command was blocked. Retry, and see server logs if it persists.")
				assert.NotContains(t, body, "boom", "the raw read failure stays in the server logs")
				assert.NotContains(t, body, "127.0.0.1")
			}
		})
	}
}

// The authorization gate runs first, so an actor who may not roll back learns
// nothing about the PR from the refusal.
func TestRollbackCommandCoreAuthorizesBeforeTheMergedPRRefusal(t *testing.T) {
	client, mux := setupGitHubServer(t)
	comments := recordComments(t, mux)
	serveRollbackGatePullRequest(mux, "closed", true)
	lockStore := &rollbackTestLockStore{}
	cfg := actorAuthTestConfig(true, func(cfg *api.ServerConfig) {
		cfg.PRCommandAuthorization.AdminUsers = []string{"hubot"}
	})
	h := actorAuthStorageTestHandler(cfg, validRollbackStorage(lockStore), ghclient.NewInstallationClient(client, testLogger()))

	retry, err := h.rollbackCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "mona", rollbackCommand())

	require.NoError(t, err)
	assert.False(t, retry)
	body := requireComment(t, comments, "authorization denial")
	assert.Contains(t, body, "SchemaBot Command Not Authorized")
	assert.NotContains(t, body, "PR Is Merged")
}

// A rollback-confirm comment on a merged PR is refused the same way as the
// rollback that pinned the plan: nothing is released and nothing runs.
func TestRollbackConfirmCommandCoreRefusesAMergedPR(t *testing.T) {
	client, mux := setupGitHubServer(t)
	comments := recordComments(t, mux)
	serveRollbackGatePullRequest(mux, "closed", true)
	lockStore := &rollbackConfirmTestLockStore{locks: []*storage.Lock{pinnedRollbackLock()}}
	h := unlockTestHandler(t, pinnedRollbackStorage(lockStore, emptyPinnedRollbackPlan()), ghclient.NewInstallationClient(client, testLogger()))

	retry, err := h.rollbackConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", 12345, "testuser", rollbackConfirmCommand())

	require.NoError(t, err)
	assert.False(t, retry, "a verified merged PR is the command's answer; re-driving would refuse again")
	assert.Zero(t, lockStore.releaseCalls, "a refused confirmation must leave the pinned lock alone")
	body := requireComment(t, comments, "merged PR rollback-confirm refusal")
	assert.Contains(t, body, "## ⛔ Rollback Blocked: PR Is Merged — Staging")
	assert.Contains(t, body, "open a new PR that reverts it in the schema files, then apply from there")
	assert.NotContains(t, body, "Already Rolled Back")
}

// A PR closed without merging still confirms its pinned rollback.
func TestRollbackConfirmCommandCoreAllowsAClosedUnmergedPR(t *testing.T) {
	client, mux := setupGitHubServer(t)
	comments := recordComments(t, mux)
	serveRollbackGatePullRequest(mux, "closed", false)
	lockStore := &rollbackConfirmTestLockStore{locks: []*storage.Lock{pinnedRollbackLock()}}
	h := unlockTestHandler(t, pinnedRollbackStorage(lockStore, emptyPinnedRollbackPlan()), ghclient.NewInstallationClient(client, testLogger()))

	retry, err := h.rollbackConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", 12345, "testuser", rollbackConfirmCommand())

	require.NoError(t, err)
	assert.False(t, retry)
	assert.Equal(t, 1, lockStore.releaseCalls, "a PR closed without merging confirms its rollback, which here has nothing left to run")
	assert.Contains(t, requireComment(t, comments, "already rolled back comment"), "Already Rolled Back")
}

// An unreadable PR state stops rollback-confirm before it releases the lock or
// runs anything, and is retryable.
func TestRollbackConfirmCommandCoreFailsClosedWhenThePRStateIsUnreadable(t *testing.T) {
	client, mux := setupGitHubServer(t)
	comments := recordComments(t, mux)
	serveRollbackGatePullRequestFailure(mux)
	lockStore := &rollbackConfirmTestLockStore{locks: []*storage.Lock{pinnedRollbackLock()}}
	h := unlockTestHandler(t, pinnedRollbackStorage(lockStore, emptyPinnedRollbackPlan()), ghclient.NewInstallationClient(client, testLogger()))

	retry, err := h.rollbackConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", 12345, "testuser", rollbackConfirmCommand())

	require.Error(t, err)
	assert.True(t, retry, "an unverified PR state is transient, so a durable driver re-drives")
	assert.Zero(t, lockStore.releaseCalls, "an unverified PR state must not release the pinned lock")
	body := requireComment(t, comments, "unverified PR state comment")
	assert.Contains(t, body, "Could not verify the pull request state, so the command was blocked. Retry, and see server logs if it persists.")
}

// A rollback can pin a plan and take the database lock while its PR is open,
// and the PR can merge before the rollback is confirmed. The refusal then names
// unlock, which works on a merged PR, so the lock this PR still holds does not
// block applies from the PR that reverts the change. A database with no lock,
// or one locked by another owner, gets no unlock line; a lock that cannot be
// read gets the conditional line. The refusal is terminal in every case.
func TestRollbackCommandCoreMergedPRRefusalNamesUnlockOnlyForALockThePRHolds(t *testing.T) {
	prLock := &storage.Lock{DatabaseName: "orders", DatabaseType: storage.DatabaseTypeMySQL, Owner: "octocat/hello-world#1", Repository: "octocat/hello-world", PullRequest: 1}
	otherLock := &storage.Lock{DatabaseName: "orders", DatabaseType: storage.DatabaseTypeMySQL, Owner: "octocat/hello-world#2", Repository: "octocat/hello-world", PullRequest: 2}
	tests := []struct {
		name       string
		lock       *storage.Lock
		getErr     error
		wantUnlock string
	}{
		{name: "lock held by this PR", lock: prLock, wantUnlock: "This PR still holds the lock on `orders`"},
		{name: "no lock", lock: nil},
		{name: "lock held by another PR", lock: otherLock},
		{name: "lock lookup fails", getErr: errors.New("storage unavailable"), wantUnlock: "If this PR still holds it, release it"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			client, mux := setupGitHubServer(t)
			comments := recordComments(t, mux)
			serveRollbackGatePullRequest(mux, "closed", true)
			lockStore := &rollbackTestLockStore{lock: tc.lock, getErr: tc.getErr}
			h := unlockTestHandler(t, validRollbackStorage(lockStore), ghclient.NewInstallationClient(client, testLogger()))

			retry, err := h.rollbackCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "testuser", rollbackCommand())

			require.NoError(t, err)
			assert.False(t, retry, "the merged-PR refusal is terminal even when the lock cannot be read")
			assert.Zero(t, lockStore.acquireCalls)
			assert.Zero(t, lockStore.releaseCalls, "the refusal points at unlock and never releases the lock itself")
			body := requireComment(t, comments, "merged PR rollback refusal")
			assert.Contains(t, body, "Rollback Blocked: PR Is Merged")
			if tc.wantUnlock == "" {
				assert.NotContains(t, body, "unlock")
				return
			}
			assert.Contains(t, body, tc.wantUnlock)
			assert.Contains(t, body, "`schemabot unlock` on this PR")
			assert.NotContains(t, body, "storage unavailable", "the raw lookup failure stays in the server logs")
		})
	}
}

// The rollback-confirm refusal carries the same unlock line, which matters most
// here: the confirmation is the command whose pinned plan the lock holds. A PR
// with no lock of its own never reaches the merged-PR gate, because
// rollback-confirm answers "No Lock Found" first.
func TestRollbackConfirmCommandCoreMergedPRRefusalNamesUnlockOnlyForALockThePRHolds(t *testing.T) {
	tests := []struct {
		name       string
		locks      []*storage.Lock
		getErr     error
		wantUnlock string
	}{
		{name: "lock held by this PR", locks: []*storage.Lock{pinnedRollbackLock()}, wantUnlock: "This PR still holds the lock on `orders`"},
		{name: "lock lookup fails", locks: []*storage.Lock{pinnedRollbackLock()}, getErr: errors.New("storage unavailable"), wantUnlock: "If this PR still holds it, release it"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			client, mux := setupGitHubServer(t)
			comments := recordComments(t, mux)
			serveRollbackGatePullRequest(mux, "closed", true)
			lockStore := &rollbackConfirmTestLockStore{locks: tc.locks, getErr: tc.getErr}
			h := unlockTestHandler(t, pinnedRollbackStorage(lockStore, emptyPinnedRollbackPlan()), ghclient.NewInstallationClient(client, testLogger()))

			retry, err := h.rollbackConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", 12345, "testuser", rollbackConfirmCommand())

			require.NoError(t, err)
			assert.False(t, retry)
			assert.Zero(t, lockStore.releaseCalls, "the refusal points at unlock and never releases the pinned lock itself")
			body := requireComment(t, comments, "merged PR rollback-confirm refusal")
			assert.Contains(t, body, "Rollback Blocked: PR Is Merged")
			if tc.wantUnlock == "" {
				assert.NotContains(t, body, "unlock")
				return
			}
			assert.Contains(t, body, tc.wantUnlock)
			assert.Contains(t, body, "`schemabot unlock` on this PR")
			assert.NotContains(t, body, "storage unavailable")
		})
	}
}
