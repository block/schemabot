package webhook

import (
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	gh "github.com/google/go-github/v93/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// rollbackConfirmAnswerHandler is a rollback-confirm handler over st whose
// first failures comment posts are answered with status. posts counts every
// post.
func rollbackConfirmAnswerHandler(t *testing.T, st storage.Storage, status, failures int) (h *Handler, comments chan string, posts *atomic.Int32) {
	t.Helper()
	client, mux := setupGitHubServer(t)
	posts = &atomic.Int32{}
	comments = make(chan string, 4)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", failingCommentPoster(t, comments, posts, status, failures))
	return unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger())), comments, posts
}

// rollbackConfirmAnswerCase is a rollback-confirm whose answer ends the command
// before any lock is released or any rollback apply is stored.
type rollbackConfirmAnswerCase struct {
	// build returns the storage the command runs over and the lock store that
	// proves the pin was left alone.
	build   func() (storage.Storage, *rollbackConfirmTestLockStore)
	command func() CommandResult
	answer  string
}

func pinnedRollbackLockStore() *rollbackConfirmTestLockStore {
	return &rollbackConfirmTestLockStore{locks: []*storage.Lock{pinnedRollbackLock()}}
}

func rollbackConfirmAnswerPlan(changes ...storage.TableChange) *storage.Plan {
	plan := pinnedRollbackPlan()
	plan.Namespaces = map[string]*storage.NamespacePlanData{"default": {Tables: changes}}
	return plan
}

// durableRollbackConfirm is the command a durable delivery runs, after mutate
// has set the flags or time the case needs.
func durableRollbackConfirm(mutate func(*CommandResult)) func() CommandResult {
	return func() CommandResult {
		command := rollbackConfirmCommand()
		command.SuppressRetryComments = true
		if mutate != nil {
			mutate(&command)
		}
		return command
	}
}

// pinnedPlanBuild builds storage whose lock pins plan.
func pinnedPlanBuild(plan *storage.Plan) func() (storage.Storage, *rollbackConfirmTestLockStore) {
	return func() (storage.Storage, *rollbackConfirmTestLockStore) {
		locks := pinnedRollbackLockStore()
		return pinnedRollbackStorage(locks, plan), locks
	}
}

// rollbackAlreadyRanBuild builds storage where the pinned plan already
// produced a completed rollback apply.
func rollbackAlreadyRanBuild() (storage.Storage, *rollbackConfirmTestLockStore) {
	locks := pinnedRollbackLockStore()
	st := pinnedRollbackStorage(locks, pinnedRollbackPlan())
	st.applies = &rollbackConfirmTestApplyStore{byPlan: map[int64]*storage.Apply{20: priorRollbackApply(state.Apply.Completed)}}
	return st, locks
}

// rollbackSupersededCheckBuild builds storage where the plan restores a
// table and a newer apply of the PR holds the check the restores would block.
func rollbackSupersededCheckBuild() (storage.Storage, *rollbackConfirmTestLockStore) {
	locks := pinnedRollbackLockStore()
	return &rollbackRestoreTestStorage{
		rollbackConfirmTestStorage: pinnedRollbackStorage(locks, pinnedRestoringRollbackPlan()),
		checks:                     &rollbackRestoreTestCheckStore{check: &storage.Check{Repository: "octocat/hello-world", PullRequest: 1}},
		applies:                    &rollbackRestoreTestApplyStore{applies: dropperApplies()},
	}, locks
}

func rollbackConfirmAnswerCases() map[string]rollbackConfirmAnswerCase {
	dropTable := storage.TableChange{Table: "audit_log", DDL: "DROP TABLE `audit_log`", Operation: "drop"}
	directAlter := storage.TableChange{Table: "users", DDL: "ALTER TABLE `users` DROP PRIMARY KEY, ADD PRIMARY KEY (`id`)",
		Operation: "alter", ExecutionMode: engine.ExecutionModeDirect}
	foreignOwner := pinnedRollbackLock()
	foreignOwner.Owner = "octocat/hello-world#9"
	newerPlan := pinnedRollbackPlan()
	newerPlan.CreatedAt = time.Now()
	return map[string]rollbackConfirmAnswerCase{
		"no pending rollback": {
			build: func() (storage.Storage, *rollbackConfirmTestLockStore) {
				locks := &rollbackConfirmTestLockStore{}
				return &rollbackConfirmTestStorage{locks: locks}, locks
			},
			command: durableRollbackConfirm(nil),
			answer:  "No rollback lock is held by this PR.",
		},
		"a pinned plan another owner holds": {
			build: func() (storage.Storage, *rollbackConfirmTestLockStore) {
				locks := &rollbackConfirmTestLockStore{locks: []*storage.Lock{foreignOwner}}
				return pinnedRollbackStorage(locks, pinnedRollbackPlan()), locks
			},
			command: durableRollbackConfirm(nil),
			answer:  "belongs to octocat/hello-world#9",
		},
		"a plan pinned after the confirmation was written": {
			build:   pinnedPlanBuild(newerPlan),
			command: durableRollbackConfirm(func(c *CommandResult) { c.RequestedAt = time.Now().Add(-time.Hour) }),
			answer:  "was written before the rollback plan now pending",
		},
		"unsafe changes without --allow-unsafe": {
			build:   pinnedPlanBuild(rollbackConfirmAnswerPlan(dropTable)),
			command: durableRollbackConfirm(nil),
			answer:  "unsafe change detected",
		},
		"--defer-cutover on a plan that runs directly": {
			build:   pinnedPlanBuild(rollbackConfirmAnswerPlan(directAlter)),
			command: durableRollbackConfirm(func(c *CommandResult) { c.DeferCutover = true }),
			answer:  "`--defer-cutover` has no effect on this rollback",
		},
		"a plan that already ran": {
			build:   rollbackAlreadyRanBuild,
			command: durableRollbackConfirm(nil),
			answer:  "This rollback plan already ran as apply `apply_rb1` and completed",
		},
		"a newer apply holds the check the restores would block": {
			build:   rollbackSupersededCheckBuild,
			command: durableRollbackConfirm(nil),
			answer:  "A newer apply of this pull request started in `staging`",
		},
	}
}

// When GitHub fails to take a rollback-confirm answer that ends the command
// before the rollback runs, the durable core keeps the delivery retryable.
// Running the command again reaches the same answer, posts it once, and leaves
// the pinned rollback lock as the first run found it.
func TestRollbackConfirmCommandCoreReDrivesAnAnswerGitHubRefused(t *testing.T) {
	for name, tc := range rollbackConfirmAnswerCases() {
		t.Run(name, func(t *testing.T) {
			st, locks := tc.build()
			h, comments, posts := rollbackConfirmAnswerHandler(t, st, http.StatusServiceUnavailable, 1)

			retry, err := h.rollbackConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", 12345, "testuser", tc.command())

			require.Error(t, err)
			assert.True(t, retry, "an answer GitHub failed to take must keep the delivery retryable")
			require.ErrorIs(t, err, errAnswerNotPosted)
			assert.True(t, ghclient.IsUnavailableError(err), "the cause must stay in the error chain")
			assert.Empty(t, comments)

			retry, err = h.rollbackConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", 12345, "testuser", tc.command())

			require.NoError(t, err)
			assert.False(t, retry, "the answer landed, so the delivery is done")
			assert.Contains(t, requireComment(t, comments, "re-driven rollback-confirm answer"), tc.answer)
			assert.Empty(t, comments, "the answer is posted once")
			assert.EqualValues(t, 2, posts.Load())
			assert.Zero(t, locks.releaseCalls, "the answer leaves the pinned rollback lock alone")
		})
	}
}

// Nothing re-drives a rollback-confirm run synchronously, so a failed answer
// post is logged and the command still ends.
func TestRollbackConfirmCommandCoreSynchronousAnswerPostFailureIsNotRetried(t *testing.T) {
	for name, tc := range rollbackConfirmAnswerCases() {
		t.Run(name, func(t *testing.T) {
			st, _ := tc.build()
			h, comments, posts := rollbackConfirmAnswerHandler(t, st, http.StatusServiceUnavailable, 1)
			command := tc.command()
			command.SuppressRetryComments = false

			retry, err := h.rollbackConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", 12345, "testuser", command)

			require.NoError(t, err)
			assert.False(t, retry)
			assert.Empty(t, comments)
			assert.EqualValues(t, 1, posts.Load())
		})
	}
}

// A listen-only repository is never written to, so the answer SchemaBot may
// not post is not a failure to retry.
func TestRollbackConfirmCommandCoreListenOnlyAnswerIsTerminal(t *testing.T) {
	client := newGitHubClient(t, gh.WithTransport(refusingTransport{
		err: fmt.Errorf("POST create_issue_comment for octocat/hello-world: %w", ghclient.ErrListenOnlyRepository),
	}))
	st := &rollbackConfirmTestStorage{locks: &rollbackConfirmTestLockStore{}}
	h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))
	command := rollbackConfirmCommand()
	command.SuppressRetryComments = true

	retry, err := h.rollbackConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", 12345, "testuser", command)

	require.NoError(t, err)
	assert.False(t, retry)
}
