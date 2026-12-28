package webhook

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/templates"
)

// redriveTestCheckStore serves the PR's stored check row, if any, and records
// the check rows a rollback-confirm writes, or fails every read or write.
type redriveTestCheckStore struct {
	emptyCheckStore
	stored    *storage.Check
	getErr    error
	upsertErr error

	upserts []*storage.Check
}

// GetByPR serves the stored row as the PR's only check, which the aggregate
// Check Run is recomputed from.
func (s *redriveTestCheckStore) GetByPR(context.Context, string, int) ([]*storage.Check, error) {
	if s.stored == nil {
		return nil, nil
	}
	return []*storage.Check{s.stored}, nil
}

func (s *redriveTestCheckStore) Get(context.Context, string, int, string, string, string) (*storage.Check, error) {
	return s.stored, s.getErr
}

func (s *redriveTestCheckStore) Upsert(_ context.Context, check *storage.Check) error {
	if s.upsertErr != nil {
		return s.upsertErr
	}
	stored := *check
	s.upserts = append(s.upserts, &stored)
	return nil
}

// redriveTestApplyCommentStore serves the progress and summary comments
// tracked for the rollback apply, if any, and records the comments a
// rollback-confirm tracks.
type redriveTestApplyCommentStore struct {
	storage.ApplyCommentStore
	tracked *storage.ApplyComment
	summary *storage.ApplyComment
	getErr  error

	upserts []*storage.ApplyComment
}

func (s *redriveTestApplyCommentStore) Get(_ context.Context, _ int64, commentState string) (*storage.ApplyComment, error) {
	if commentState == state.Comment.Summary {
		return s.summary, s.getErr
	}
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

// durableRollbackConfirmCommand is a rollback-confirm the durable driver runs,
// which withholds retryable failure comments for its own terminal answer.
func durableRollbackConfirmCommand() CommandResult {
	command := rollbackConfirmCommand()
	command.SuppressRetryComments = true
	return command
}

// A rollback-confirm stores its rollback apply and only then marks the PR's
// check in_progress and posts the progress comment. When the run stops in
// between, the next confirm of the plan finds the stored apply still running,
// whether it is the driver's re-drive of the same delivery or a new comment.
// It answers with that apply, starts nothing new, and takes the two steps the
// stored state shows are missing, so the check stops showing the outcome of
// the apply being rolled back and the PR gets a progress comment for the
// observer to edit.
func TestRollbackConfirmFinishesTheStartOfARunningRollback(t *testing.T) {
	client, mux := setupGitHubServer(t)
	comments := recordComments(t, mux)
	st, prior := newRedriveTestStorage(state.Apply.Running)
	h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))

	retry, err := h.rollbackConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", 12345, "testuser", durableRollbackConfirmCommand())

	require.NoError(t, err)
	assert.False(t, retry, "the answer is terminal")
	require.Len(t, st.checks.upserts, 1, "the confirm marks the check in_progress for the running rollback")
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
	// The comment stamps the time it renders, so the two renders compare with
	// their timestamps collapsed.
	assert.Contains(t, templates.CommentContentKey(progress),
		templates.CommentContentKey(formatProgressComment(prior, nil, nil, "", freshProgressCommentCadence())))
	assert.Empty(t, comments, "the answer and the progress comment must be the only comments")
	require.Len(t, st.applyComment.upserts, 1, "the progress comment is tracked so the observer can edit it")
	assert.Equal(t, prior.ID, st.applyComment.upserts[0].ApplyID)
	assert.Equal(t, state.Comment.Progress, st.applyComment.upserts[0].CommentState)
}

// A confirm that finds its rollback apply with no progress comment posts the
// answer first and the progress comment after it. When GitHub refuses the
// answer, the attempt posts and tracks nothing more and stays retryable, so the
// PR never shows a progress comment above a missing answer. The re-drive posts
// the answer, then exactly one tracked progress comment, also when the apply
// finished in between and its summary is not on the PR yet (AV-7).
func TestRollbackConfirmAnswerGitHubRefusedStillPrecedesTheProgressComment(t *testing.T) {
	for name, tc := range map[string]struct {
		stateAtReDrive string
		answer         string
	}{
		"still running at the re-drive": {stateAtReDrive: state.Apply.Running, answer: "## Rollback Already Running"},
		"finished before the re-drive":  {stateAtReDrive: state.Apply.Completed, answer: "## Rollback Already Ran"},
	} {
		t.Run(name, func(t *testing.T) {
			client, mux := setupGitHubServer(t)
			posts := &atomic.Int32{}
			comments := make(chan string, 4)
			mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", failingCommentPoster(t, comments, posts, http.StatusServiceUnavailable, 1))
			st, prior := newRedriveTestStorage(state.Apply.Running)
			h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))

			retry, err := h.rollbackConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", 12345, "testuser", durableRollbackConfirmCommand())

			require.ErrorIs(t, err, errAnswerNotPosted)
			assert.True(t, retry, "an answer GitHub failed to take keeps the delivery retryable")
			assert.Empty(t, comments)
			assert.Empty(t, st.applyComment.upserts, "no progress comment goes out before the answer")

			prior.State = tc.stateAtReDrive
			retry, err = h.rollbackConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", 12345, "testuser", durableRollbackConfirmCommand())

			require.NoError(t, err)
			assert.False(t, retry)
			assert.Contains(t, requireComment(t, comments, "re-driven answer"), tc.answer)
			assert.NotContains(t, requireComment(t, comments, "progress comment"), "## Rollback Already", "the progress comment comes after the answer")
			assert.Empty(t, comments, "the answer and one progress comment are the only comments")
			require.Len(t, st.applyComment.upserts, 1, "the progress comment is tracked once")
			assert.Equal(t, state.Comment.Progress, st.applyComment.upserts[0].CommentState)
		})
	}
}

// When the earlier confirm already posted the progress comment but did not
// claim the check, the confirm claims the check and leaves the comment to the
// observer: posting another would leave one of the two frozen at its starting
// state.
func TestRollbackConfirmKeepsATrackedProgressComment(t *testing.T) {
	client, mux := setupGitHubServer(t)
	comments := recordComments(t, mux)
	st, prior := newRedriveTestStorage(state.Apply.Running)
	st.applyComment.tracked = &storage.ApplyComment{ApplyID: prior.ID, CommentState: state.Comment.Progress, GitHubCommentID: 900}
	h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))

	retry, err := h.rollbackConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", 12345, "testuser", durableRollbackConfirmCommand())

	require.NoError(t, err)
	assert.False(t, retry)
	require.Len(t, st.checks.upserts, 1, "the stored check row does not name the running rollback, so the confirm claims it")
	assert.Equal(t, prior.ID, st.checks.upserts[0].ApplyID)
	answer := requireComment(t, comments, "already running answer")
	assert.Contains(t, answer, "## Rollback Already Running")
	assert.Empty(t, comments, "a tracked progress comment must not get a second one")
	assert.Empty(t, st.applyComment.upserts)
}

// A confirm repairs only what stored state shows is missing. Once the check
// row names the running rollback and its progress comment is tracked, a
// repeated confirm only answers; a rollback apply that finished already has
// its terminal check and summary.
func TestRollbackConfirmOnlyAnswersWhenTheRollbackStartIsComplete(t *testing.T) {
	t.Run("running rollback with its check claimed and progress comment tracked", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		comments := recordComments(t, mux)
		mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"number":1,"state":"open","merged":false,"head":{"sha":"abc123"}}`))
		})
		var published []string
		mux.HandleFunc("POST /repos/octocat/hello-world/check-runs", func(w http.ResponseWriter, r *http.Request) {
			var body struct {
				Status string `json:"status"`
			}
			assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
			published = append(published, body.Status)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":1}`))
		})
		st, prior := newRedriveTestStorage(state.Apply.Running)
		st.checks.stored = &storage.Check{ApplyID: prior.ID, Status: checkStatusInProgress, HeadSHA: "abc123", HasChanges: true,
			Environment: "staging", DatabaseType: "mysql", DatabaseName: "orders"}
		st.applyComment.tracked = &storage.ApplyComment{ApplyID: prior.ID, CommentState: state.Comment.Progress, GitHubCommentID: 900}
		h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))

		retry, err := h.rollbackConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", 12345, "testuser", durableRollbackConfirmCommand())

		require.NoError(t, err)
		assert.False(t, retry)
		for _, written := range st.checks.upserts {
			assert.NotEqual(t, "staging", written.Environment,
				"a check row that already names the rollback is not claimed again; only the aggregate's own row is written")
		}
		assert.Equal(t, []string{checkStatusInProgress}, published,
			"the aggregate Check Run is published from the stored row, so a run that stopped after writing the row still shows the rollback in progress")
		answer := requireComment(t, comments, "already running answer")
		assert.Contains(t, answer, "## Rollback Already Running")
		assert.Empty(t, comments, "a repeated confirm posts only its answer")
		assert.Empty(t, st.applyComment.upserts)
	})

	t.Run("finished rollback", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		comments := recordComments(t, mux)
		st, prior := newRedriveTestStorage(state.Apply.Completed)
		st.applyComment.summary = &storage.ApplyComment{ApplyID: prior.ID, CommentState: state.Comment.Summary, GitHubCommentID: 901}
		h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))

		retry, err := h.rollbackConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", 12345, "testuser", durableRollbackConfirmCommand())

		require.NoError(t, err)
		assert.False(t, retry)
		assert.Empty(t, st.checks.upserts, "a finished rollback's check is written by its terminal update")
		answer := requireComment(t, comments, "already ran answer")
		assert.Contains(t, answer, "## Rollback Already Ran")
		assert.Empty(t, comments, "a finished rollback whose summary is on the PR gets no progress comment")
		assert.Empty(t, st.applyComment.upserts)
	})
}

// A storage failure while claiming the check leaves the check showing the
// outcome of the apply being rolled back, so the confirm stays retryable and
// posts nothing: the driver's next attempt claims the check, and the PR gets
// one answer. A review-time block that refuses the claim is the same on every
// attempt, so it is the command's answer and names the block. Neither reaches
// the PR as raw text.
func TestRollbackConfirmCheckClaimFailure(t *testing.T) {
	t.Run("storage failure stays retryable with nothing posted", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		comments := recordComments(t, mux)
		st, _ := newRedriveTestStorage(state.Apply.Running)
		st.checks.upsertErr = errors.New("storage write failed")
		h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))

		retry, err := h.rollbackConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", 12345, "testuser", durableRollbackConfirmCommand())

		require.Error(t, err)
		assert.Contains(t, err.Error(), "claim check for running rollback apply apply_rb1")
		assert.True(t, retry, "a failed claim is retried, so the check is claimed for the running rollback")
		assert.Empty(t, comments, "nothing may be posted before the attempt that claims the check")
		assert.Empty(t, st.applyComment.upserts)
	})

	t.Run("review-time drift block is the answer", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		comments := recordComments(t, mux)
		st, _ := newRedriveTestStorage(state.Apply.Running)
		st.checks.stored = &storage.Check{BlockingReason: storage.ReviewTimeDeploymentDriftBlockingReason}
		h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))

		retry, err := h.rollbackConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", 12345, "testuser", durableRollbackConfirmCommand())

		require.NoError(t, err)
		assert.False(t, retry, "a stored block refuses every attempt the same way")
		assert.Empty(t, st.checks.upserts)
		body := requireComment(t, comments, "check claim refusal answer")
		assert.Contains(t, body, "The rollback for `orders` in `staging` was accepted, but the required status check still shows the deployment drift found at review time")
		assert.Empty(t, comments, "the refusal replaces the answer, and no progress comment follows it")
	})
}

// The confirm reads the check row and the tracked progress comment before it
// posts anything, so a failed read leaves the command retryable with nothing
// on the PR, and the next attempt still finds what is missing.
func TestRollbackConfirmStartStateReadFailureStaysRetryable(t *testing.T) {
	for name, fail := range map[string]func(*redriveTestStorage){
		"check row":                func(st *redriveTestStorage) { st.checks.getErr = errors.New("storage read failed") },
		"tracked progress comment": func(st *redriveTestStorage) { st.applyComment.getErr = errors.New("storage read failed") },
	} {
		t.Run(name, func(t *testing.T) {
			client, mux := setupGitHubServer(t)
			comments := recordComments(t, mux)
			st, _ := newRedriveTestStorage(state.Apply.Running)
			fail(st)
			h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))

			retry, err := h.rollbackConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", 12345, "testuser", durableRollbackConfirmCommand())

			require.Error(t, err)
			assert.Contains(t, err.Error(), "read start state of running rollback apply apply_rb1")
			assert.True(t, retry)
			assert.Empty(t, st.checks.upserts, "nothing is claimed on a failed read")
			assert.Empty(t, comments, "nothing may be posted before the read succeeds")
		})
	}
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
	plans := &cancelOnSecondGetPlanStore{
		rollbackConfirmTestPlanStore: rollbackConfirmTestPlanStore{plans: map[string]*storage.Plan{plan.PlanIdentifier: plan}},
		cancel:                       cancel,
	}
	st := &rollbackConfirmTestStorage{locks: lockStore, plans: plans}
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
	assert.Equal(t, 2, plans.gets,
		"the cancel must land on the dispatch's plan read; another plan read before it would move the cancel off the dispatch")
}
