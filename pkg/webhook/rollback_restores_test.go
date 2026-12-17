package webhook

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// rollbackRestoreTestStorage serves the pinned rollback plan and lock, plus
// the PR's stored check state and applies the restore gate reads.
type rollbackRestoreTestStorage struct {
	*rollbackConfirmTestStorage
	checks  *rollbackRestoreTestCheckStore
	applies *rollbackRestoreTestApplyStore
}

func (s *rollbackRestoreTestStorage) Checks() storage.CheckStore  { return s.checks }
func (s *rollbackRestoreTestStorage) Applies() storage.ApplyStore { return s.applies }

// rollbackRestoreTestCheckStore serves one stored check state, or a read
// failure, and answers the conditional action_required write with marked.
type rollbackRestoreTestCheckStore struct {
	storage.CheckStore
	check  *storage.Check
	getErr error
	marked bool

	markCalls int
}

func (s *rollbackRestoreTestCheckStore) Get(context.Context, string, int, string, string, string) (*storage.Check, error) {
	return s.check, s.getErr
}

func (s *rollbackRestoreTestCheckStore) MarkActionRequiredBeforeRollbackRestore(context.Context, *storage.Check, *storage.Apply) (bool, error) {
	s.markCalls++
	return s.marked, nil
}

// rollbackRestoreTestApplyStore lists the applies on the rollback's database.
type rollbackRestoreTestApplyStore struct {
	emptyApplyStore
	applies []*storage.Apply
}

func (s *rollbackRestoreTestApplyStore) GetByDatabase(context.Context, string, string, string) ([]*storage.Apply, error) {
	return s.applies, nil
}

func (s *rollbackRestoreTestApplyStore) GetByPlan(context.Context, int64) (*storage.Apply, error) {
	return nil, nil
}

// pinnedRestoringRollbackPlan is a pinned rollback plan that restores the
// refunds table its apply dropped, and has no statement to run.
func pinnedRestoringRollbackPlan() *storage.Plan {
	plan := pinnedRollbackPlan()
	plan.Namespaces = map[string]*storage.NamespacePlanData{"default": {
		Restores: []storage.PlanRestore{{Table: "refunds", DropID: "drop-7d3e9f", SourceApply: "apply-dropper"}},
	}}
	return plan
}

func rollbackRestoreTestHandler(t *testing.T, checks *rollbackRestoreTestCheckStore, applies []*storage.Apply) (*Handler, *rollbackConfirmTestLockStore, <-chan string) {
	t.Helper()
	h, lockStore, comments, _ := rollbackRestoreTestHandlerWithGitHub(t, checks, applies)
	return h, lockStore, comments
}

// rollbackRestoreTestHandlerWithGitHub is rollbackRestoreTestHandler that also
// returns the fake GitHub's mux, for tests that serve the PR.
func rollbackRestoreTestHandlerWithGitHub(t *testing.T, checks *rollbackRestoreTestCheckStore, applies []*storage.Apply) (*Handler, *rollbackConfirmTestLockStore, <-chan string, *http.ServeMux) {
	t.Helper()
	client, mux := setupGitHubServer(t)
	comments := recordComments(t, mux)
	lockStore := &rollbackConfirmTestLockStore{locks: []*storage.Lock{pinnedRollbackLock()}}
	st := &rollbackRestoreTestStorage{
		rollbackConfirmTestStorage: pinnedRollbackStorage(lockStore, pinnedRestoringRollbackPlan()),
		checks:                     checks,
		applies:                    &rollbackRestoreTestApplyStore{applies: applies},
	}
	return unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger())), lockStore, comments, mux
}

// servePRStateForRestore serves PR #1 in the given state to every read.
func servePRStateForRestore(mux *http.ServeMux, status int, body string) {
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	})
}

// dropperApplies is the PR's apply that dropped refunds, the one the block
// before the restores is conditioned on.
func dropperApplies() []*storage.Apply {
	return []*storage.Apply{{ID: 7, ApplyIdentifier: "apply-dropper", Repository: "octocat/hello-world", PullRequest: 1}}
}

// A rollback-confirm that would restore a dropped table first blocks the PR's
// check. When the stored check state cannot be read, the check cannot be
// blocked, so nothing is restored and the delivery is retried.
func TestRollbackConfirmRestoreGateRetriesWhenCheckUnreadable(t *testing.T) {
	checks := &rollbackRestoreTestCheckStore{getErr: errors.New("connection reset")}
	h, lockStore, comments := rollbackRestoreTestHandler(t, checks, nil)

	retry, err := h.rollbackConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", 12345, "testuser", rollbackConfirmCommand())

	require.ErrorContains(t, err, "look up stored check state: connection reset")
	assert.True(t, retry, "a storage read failure may clear on the next delivery")
	assert.Zero(t, checks.markCalls)
	assert.Zero(t, lockStore.releaseCalls, "the pinned rollback must survive for the retried delivery")
	body := requireComment(t, comments, "retryable rollback-confirm comment")
	assert.Contains(t, body, "check before restoring its dropped tables, so the rollback did not start")
	assert.NotContains(t, body, "connection reset", "raw storage errors stay in the server log")
}

// When a newer apply of the PR has taken its stored check state since the
// rollback was planned, the conditional write refuses, so the rollback does
// not start, nothing is restored, and the operator is told to plan again.
func TestRollbackConfirmRestoreGateRefusesWhenNewerApplyHoldsCheck(t *testing.T) {
	checks := &rollbackRestoreTestCheckStore{check: &storage.Check{Repository: "octocat/hello-world", PullRequest: 1}}
	applies := []*storage.Apply{
		{ID: 7, ApplyIdentifier: "apply-dropper", Repository: "octocat/hello-world", PullRequest: 1},
		{ID: 3, ApplyIdentifier: "apply-other-pr", Repository: "octocat/hello-world", PullRequest: 2},
	}
	h, lockStore, comments := rollbackRestoreTestHandler(t, checks, applies)

	retry, err := h.rollbackConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", 12345, "testuser", rollbackConfirmCommand())

	require.NoError(t, err)
	assert.False(t, retry, "a newer apply holds the check on every re-drive")
	assert.Equal(t, 1, checks.markCalls)
	assert.Zero(t, lockStore.releaseCalls)
	body := requireComment(t, comments, "superseded rollback-confirm comment")
	assert.Contains(t, body, "A newer apply of this pull request started in `staging` after this rollback was planned, so the rollback did not start and nothing was restored.")
	assert.Contains(t, body, "Run the rollback command again")
}

// The PR's newest apply on the database is the one the action_required write
// is conditioned on; applies of other PRs are not considered.
func TestLatestPRApplyOnTargetPicksTheNewestApplyOfThePR(t *testing.T) {
	applies := []*storage.Apply{
		{ID: 4, ApplyIdentifier: "apply-old", Repository: "octocat/hello-world", PullRequest: 1},
		{ID: 9, ApplyIdentifier: "apply-other-pr", Repository: "octocat/hello-world", PullRequest: 2},
		{ID: 7, ApplyIdentifier: "apply-new", Repository: "octocat/hello-world", PullRequest: 1},
	}
	h, _, _ := rollbackRestoreTestHandler(t, &rollbackRestoreTestCheckStore{}, applies)

	latest, err := h.latestPRApplyOnTarget(t.Context(), rollbackConfirmRequest{repo: "octocat/hello-world", pr: 1, environment: "staging", plan: pinnedRestoringRollbackPlan()})
	require.NoError(t, err)
	assert.Equal(t, "apply-new", latest.ApplyIdentifier)

	_, err = h.latestPRApplyOnTarget(t.Context(), rollbackConfirmRequest{repo: "octocat/hello-world", pr: 5, environment: "staging", plan: pinnedRestoringRollbackPlan()})
	require.ErrorContains(t, err, "no apply of octocat/hello-world#5 found on database orders")
}

// An open PR in a repository whose checks gate merge has no stored check
// state for the database. The rollback cannot block a check that is not
// there, so it does not start, nothing is restored, and the operator is told
// to plan the PR again before confirming.
func TestRollbackConfirmRestoreGateRefusesAnOpenPRWithNoCheck(t *testing.T) {
	checks := &rollbackRestoreTestCheckStore{}
	h, lockStore, comments, mux := rollbackRestoreTestHandlerWithGitHub(t, checks, dropperApplies())
	servePRStateForRestore(mux, http.StatusOK, `{"number":1,"state":"open","merged":false}`)

	retry, err := h.rollbackConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", 12345, "testuser", rollbackConfirmCommand())

	require.NoError(t, err)
	assert.False(t, retry, "the check stays missing on every re-drive until the PR is planned")
	assert.Zero(t, checks.markCalls)
	assert.Zero(t, lockStore.releaseCalls, "the pinned rollback stays for the confirm after the plan")
	body := requireComment(t, comments, "missing-check rollback-confirm comment")
	assert.Contains(t, body, "This pull request has no check recorded for `orders` in `staging`, so the rollback could not block it before restoring tables.")
	assert.Contains(t, body, "Plan this pull request again to record its check, then confirm the rollback again.")
}

// A PR that is no longer open gates no merge, so its missing stored check
// state does not hold back the restores.
func TestRollbackRestoreGatePassesAClosedPRWithNoCheck(t *testing.T) {
	for name, body := range map[string]string{
		"merged": `{"number":1,"state":"closed","merged":true}`,
		"closed": `{"number":1,"state":"closed","merged":false}`,
	} {
		t.Run(name, func(t *testing.T) {
			h, _, _, mux := rollbackRestoreTestHandlerWithGitHub(t, &rollbackRestoreTestCheckStore{}, dropperApplies())
			servePRStateForRestore(mux, http.StatusOK, body)

			err := h.blockCheckBeforeRollbackRestores(t.Context(), rollbackConfirmRequest{
				repo: "octocat/hello-world", pr: 1, installationID: 12345, environment: "staging", plan: pinnedRestoringRollbackPlan(),
			})
			assert.NoError(t, err)
		})
	}
}

// The stored check state is blocked, but after the merged-PR gate's read the
// PR head cannot be read to publish the block on the Check Run. A restore must not start while the PR
// may still show a passing check, so nothing is restored and the delivery is
// retried.
func TestRollbackConfirmRestoreGateRetriesWhenTheBlockIsNotShown(t *testing.T) {
	checks := &rollbackRestoreTestCheckStore{check: &storage.Check{Repository: "octocat/hello-world", PullRequest: 1}, marked: true}
	h, lockStore, comments, mux := rollbackRestoreTestHandlerWithGitHub(t, checks, dropperApplies())
	var reads atomic.Int32
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if reads.Add(1) == 1 {
			_, _ = w.Write([]byte(`{"number":1,"state":"open","merged":false}`))
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"message":"unavailable"}`))
	})

	retry, err := h.rollbackConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", 12345, "testuser", rollbackConfirmCommand())

	require.ErrorContains(t, err, "read the pull request head to publish the blocked check")
	assert.True(t, retry, "a GitHub read failure may clear on the next delivery")
	assert.Equal(t, 1, checks.markCalls)
	assert.Zero(t, lockStore.releaseCalls, "the pinned rollback must survive for the retried delivery")
	body := requireComment(t, comments, "retryable rollback-confirm comment")
	assert.Contains(t, body, "check before restoring its dropped tables, so the rollback did not start")
}

// A rollback that restored refunds and then failed before its apply was
// stored leaves refunds restored. The PR comment names refunds as restored
// and never says nothing was applied, whether the lock stopped pinning the
// plan meanwhile or storing the apply failed.
func TestRollbackExecutionErrorMessageNamesTablesRestoredBeforeTheFailure(t *testing.T) {
	restoredNote := " The rollback already restored `shop.refunds` from quarantine. It stays restored, and planning the rollback again plans only the rest."
	for _, tc := range []struct {
		name  string
		cause error
		want  string
	}{
		{
			name:  "the lock stopped pinning the plan",
			cause: fmt.Errorf("store rollback apply: %w", storage.ErrLockIntentChanged),
			want:  msgRollbackLockIntentChangedAfterRestores + restoredNote,
		},
		{
			name:  "storing the apply failed",
			cause: errors.New("connection reset by peer"),
			want:  "Failed to execute rollback. See SchemaBot server logs for details." + restoredNote,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := &api.RollbackRestoresKeptError{Tables: []string{"shop.refunds"}, Err: tc.cause}

			message := rollbackExecutionErrorMessage("staging", "", err)

			assert.Equal(t, tc.want, message)
			assert.NotContains(t, message, "nothing was applied")
		})
	}
}

// A rollback that failed before restoring anything keeps its answer: the lock
// change says nothing was applied, and no table is named.
func TestRollbackExecutionErrorMessageWithoutRestoresNamesNoTable(t *testing.T) {
	message := rollbackExecutionErrorMessage("staging", "", fmt.Errorf("store rollback apply: %w", storage.ErrLockIntentChanged))

	assert.Equal(t, msgRollbackLockIntentChanged, message)
}
