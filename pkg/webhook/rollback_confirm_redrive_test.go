package webhook

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// redriveTestCheckStore records the check rows a rollback-confirm writes, or
// fails every write.
type redriveTestCheckStore struct {
	emptyCheckStore
	upsertErr error

	upserts []*storage.Check
}

func (s *redriveTestCheckStore) Upsert(_ context.Context, check *storage.Check) error {
	if s.upsertErr != nil {
		return s.upsertErr
	}
	stored := *check
	s.upserts = append(s.upserts, &stored)
	return nil
}

// redriveTestApplyCommentStore serves the progress comment tracked for the
// rollback apply, if any, and records the comments a rollback-confirm tracks.
type redriveTestApplyCommentStore struct {
	storage.ApplyCommentStore
	tracked *storage.ApplyComment
	getErr  error

	upserts []*storage.ApplyComment
}

func (s *redriveTestApplyCommentStore) Get(context.Context, int64, string) (*storage.ApplyComment, error) {
	return s.tracked, s.getErr
}

func (s *redriveTestApplyCommentStore) Upsert(_ context.Context, comment *storage.ApplyComment) error {
	s.upserts = append(s.upserts, comment)
	return nil
}

// redriveTestApplyStore answers the already-ran lookup with one stored
// rollback apply and serves that apply by its row ID, as the check claim and
// the progress comment reload it.
type redriveTestApplyStore struct {
	rollbackConfirmTestApplyStore
}

func (s *redriveTestApplyStore) Get(_ context.Context, id int64) (*storage.Apply, error) {
	for _, apply := range s.byPlan {
		if apply.ID == id {
			return apply, nil
		}
	}
	return nil, nil
}

// redriveTestStorage is rollback-confirm storage that also holds the PR's
// check rows and the rollback apply's tracked comments.
type redriveTestStorage struct {
	rollbackConfirmTestStorage
	checks       *redriveTestCheckStore
	applyComment *redriveTestApplyCommentStore
}

func (s *redriveTestStorage) Checks() storage.CheckStore               { return s.checks }
func (s *redriveTestStorage) ApplyComments() storage.ApplyCommentStore { return s.applyComment }

// newRedriveTestStorage resolves the pinned rollback plan for the requesting
// PR, and finds that the plan already produced a rollback apply in the given
// state.
func newRedriveTestStorage(applyState string) (*redriveTestStorage, *storage.Apply) {
	prior := priorRollbackApply(applyState)
	prior.ID = 31
	st := &redriveTestStorage{
		rollbackConfirmTestStorage: *pinnedRollbackStorage(&rollbackConfirmTestLockStore{locks: []*storage.Lock{pinnedRollbackLock()}}, pinnedRollbackPlan()),
		checks:                     &redriveTestCheckStore{},
		applyComment:               &redriveTestApplyCommentStore{},
	}
	st.applies = &redriveTestApplyStore{rollbackConfirmTestApplyStore{byPlan: map[int64]*storage.Apply{prior.PlanID: prior}}}
	return st, prior
}

// redrivenRollbackConfirmCommand is a rollback-confirm the durable driver runs
// again after an earlier attempt of the same delivery.
func redrivenRollbackConfirmCommand() CommandResult {
	command := rollbackConfirmCommand()
	command.SuppressRetryComments = true
	command.Redrive = true
	return command
}

// A rollback-confirm stores its rollback apply and only then marks the PR's
// check in_progress and posts the progress comment. When the durable driver's
// run is cancelled in between, the re-drive finds the stored apply still
// running. It answers with that apply, starts nothing new, and takes the two
// steps the earlier attempt did not reach, so the check stops showing the
// outcome of the apply being rolled back and the PR gets a progress comment
// for the observer to edit.
func TestRedrivenRollbackConfirmFinishesTheStartOfARunningRollback(t *testing.T) {
	client, mux := setupGitHubServer(t)
	comments := recordComments(t, mux)
	st, prior := newRedriveTestStorage(state.Apply.Running)
	h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))

	retry, err := h.rollbackConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", 12345, "testuser", redrivenRollbackConfirmCommand())

	require.NoError(t, err)
	assert.False(t, retry, "the re-drive's answer is terminal")
	require.Len(t, st.checks.upserts, 1, "the re-drive marks the check in_progress for the running rollback")
	claimed := st.checks.upserts[0]
	assert.Equal(t, prior.ID, claimed.ApplyID)
	assert.Equal(t, checkStatusInProgress, claimed.Status)
	assert.Equal(t, "orders", claimed.DatabaseName)
	assert.Equal(t, "staging", claimed.Environment)
	assert.False(t, h.service.HasPendingObserver("orders", "default", "staging"),
		"no observer may be registered for an apply the re-drive did not start")

	answer := requireComment(t, comments, "already running answer")
	assert.Contains(t, answer, "## Rollback Already Running")
	progress := requireComment(t, comments, "progress comment for the running rollback")
	assert.Contains(t, progress, formatProgressComment(prior, nil, nil, "", freshProgressCommentCadence()))
	assert.Empty(t, comments, "the answer and the progress comment must be the only comments")
	require.Len(t, st.applyComment.upserts, 1, "the progress comment is tracked so the observer can edit it")
	assert.Equal(t, prior.ID, st.applyComment.upserts[0].ApplyID)
	assert.Equal(t, state.Comment.Progress, st.applyComment.upserts[0].CommentState)
}

// When the earlier attempt already posted the progress comment, the re-drive
// leaves it to the observer: posting another would leave one of the two frozen
// at its starting state.
func TestRedrivenRollbackConfirmKeepsATrackedProgressComment(t *testing.T) {
	client, mux := setupGitHubServer(t)
	comments := recordComments(t, mux)
	st, prior := newRedriveTestStorage(state.Apply.Running)
	st.applyComment.tracked = &storage.ApplyComment{ApplyID: prior.ID, CommentState: state.Comment.Progress, GitHubCommentID: 900}
	h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))

	retry, err := h.rollbackConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", 12345, "testuser", redrivenRollbackConfirmCommand())

	require.NoError(t, err)
	assert.False(t, retry)
	require.Len(t, st.checks.upserts, 1, "the check claim is the same write the earlier attempt made, so it is made again")
	answer := requireComment(t, comments, "already running answer")
	assert.Contains(t, answer, "## Rollback Already Running")
	assert.Empty(t, comments, "a tracked progress comment must not get a second one")
	assert.Empty(t, st.applyComment.upserts)
}

// The repair belongs to a re-drive. A first attempt that finds the apply is a
// second rollback-confirm, and the confirm that stored the apply takes those
// steps itself; a rollback apply that finished already has its terminal check
// and summary.
func TestRollbackConfirmRepairsOnlyARedriveOfARunningRollback(t *testing.T) {
	t.Run("first attempt only answers", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		comments := recordComments(t, mux)
		st, _ := newRedriveTestStorage(state.Apply.Running)
		h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))
		command := redrivenRollbackConfirmCommand()
		command.Redrive = false

		retry, err := h.rollbackConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", 12345, "testuser", command)

		require.NoError(t, err)
		assert.False(t, retry)
		assert.Empty(t, st.checks.upserts, "a second confirm must not write the check the first confirm owns")
		answer := requireComment(t, comments, "already running answer")
		assert.Contains(t, answer, "## Rollback Already Running")
		assert.Empty(t, comments, "a second confirm posts only its answer")
	})

	t.Run("re-drive of a finished rollback only answers", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		comments := recordComments(t, mux)
		st, _ := newRedriveTestStorage(state.Apply.Completed)
		h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))

		retry, err := h.rollbackConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", 12345, "testuser", redrivenRollbackConfirmCommand())

		require.NoError(t, err)
		assert.False(t, retry)
		assert.Empty(t, st.checks.upserts, "a finished rollback's check is written by its terminal update")
		answer := requireComment(t, comments, "already ran answer")
		assert.Contains(t, answer, "## Rollback Already Ran")
		assert.Empty(t, comments, "a finished rollback gets no progress comment")
	})
}

// A check claim that fails on the re-drive gets the same answer as one that
// fails on the first attempt: the rollback is running, and the check does not
// show it yet. The failure never reaches the PR as raw text.
func TestRedrivenRollbackConfirmCheckClaimFailureNamesTheCheck(t *testing.T) {
	client, mux := setupGitHubServer(t)
	comments := recordComments(t, mux)
	st, _ := newRedriveTestStorage(state.Apply.Running)
	st.checks.upsertErr = errors.New("storage write failed")
	h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))

	retry, err := h.rollbackConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", 12345, "testuser", redrivenRollbackConfirmCommand())

	require.NoError(t, err)
	assert.False(t, retry, "the check failure is the command's answer, as on the first attempt")
	body := requireComment(t, comments, "check claim failure answer")
	assert.Contains(t, body, "The rollback for `orders` in `staging` was accepted, but SchemaBot could not update the required status check")
	assert.NotContains(t, body, "storage write failed")
	assert.Empty(t, comments, "the check failure replaces the answer, and no progress comment follows it")
}

// cancelOnSecondGetPlanStore cancels the run on its second read: the first
// resolves the pinned plan, the second is the apply dispatch loading it.
type cancelOnSecondGetPlanStore struct {
	rollbackConfirmTestPlanStore
	cancel context.CancelFunc

	gets int
}

func (s *cancelOnSecondGetPlanStore) Get(ctx context.Context, planIdentifier string) (*storage.Plan, error) {
	s.gets++
	if s.gets == 2 {
		s.cancel()
	}
	return s.rollbackConfirmTestPlanStore.Get(ctx, planIdentifier)
}

// When the durable driver's run is cancelled while the rollback apply is
// being dispatched, the dispatch error says nothing about the command: the
// apply may or may not have been stored. The core posts no failure comment and
// stays retryable, so the PR is not told the rollback failed before the
// re-drive answers with the apply the dispatch stored.
func TestRollbackConfirmDispatchCancelledByTheRunStaysRetryable(t *testing.T) {
	client, mux := setupGitHubServer(t)
	comments := recordComments(t, mux)
	run, cancel := context.WithCancel(t.Context())
	defer cancel()
	plan := pinnedRollbackPlan()
	lockStore := &rollbackConfirmTestLockStore{locks: []*storage.Lock{pinnedRollbackLock()}}
	st := &rollbackConfirmTestStorage{
		locks: lockStore,
		plans: &cancelOnSecondGetPlanStore{
			rollbackConfirmTestPlanStore: rollbackConfirmTestPlanStore{plans: map[string]*storage.Plan{plan.PlanIdentifier: plan}},
			cancel:                       cancel,
		},
	}
	h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))
	command := rollbackConfirmCommand()
	command.SuppressRetryComments = true

	retry, err := h.rollbackConfirmCommandCore(run, "octocat/hello-world", 1, "staging", 12345, "testuser", command)

	require.Error(t, err)
	assert.ErrorIs(t, err, context.Canceled)
	assert.Contains(t, err.Error(), "dispatch rollback plan rbplan-1")
	assert.True(t, retry, "a cancelled run is re-driven; the re-drive answers with any apply the dispatch stored")
	assert.Zero(t, lockStore.releaseCalls, "the pinned lock must survive for the re-drive")
	assert.False(t, h.service.HasPendingObserver("orders", "default", "staging"),
		"the cancelled dispatch must withdraw the observer it registered")
	assert.Empty(t, comments, "no failure comment may precede the re-drive's answer")
}
