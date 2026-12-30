package webhook

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/checkstate"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/storage"
)

// testMergeGroupRef is the head_ref of the merge group GitHub builds for queued
// pull request 7.
const testMergeGroupRef = "refs/heads/gh-readonly-queue/main/pr-7-0a1b2c3d"

// queuedPRHead is the commit the queued pull request's stored rows were
// recorded for.
const queuedPRHead = "prhead7"

// mergeGroupCheckStore serves one pull request's stored check rows and records
// which pull requests the merge group handler asked about.
type mergeGroupCheckStore struct {
	storage.CheckStore
	rows    []*storage.Check
	err     error
	queried []int
}

func (s *mergeGroupCheckStore) GetByPR(_ context.Context, _ string, pr int) ([]*storage.Check, error) {
	s.queried = append(s.queried, pr)
	return s.rows, s.err
}

func storedAggregate(environment, status, conclusion string) *storage.Check {
	return &storage.Check{
		Repository: "octocat/hello-world", PullRequest: 7, HeadSHA: queuedPRHead, Environment: environment,
		DatabaseType: aggregateSentinel, DatabaseName: aggregateSentinel, Status: status, Conclusion: conclusion,
	}
}

func storedDatabaseRow(environment, status, conclusion string) *storage.Check {
	return &storage.Check{
		Repository: "octocat/hello-world", PullRequest: 7, HeadSHA: queuedPRHead, Environment: environment,
		DatabaseType: "mysql", DatabaseName: "orders", Status: status, Conclusion: conclusion, HasChanges: true,
	}
}

// passingStoredAggregates is the stored state of a queued pull request whose
// SchemaBot check passes in every environment the tests gate.
func passingStoredAggregates() []*storage.Check {
	var rows []*storage.Check
	for _, environment := range []string{aggregateSentinel, "staging", "production"} {
		rows = append(rows, storedAggregate(environment, checkStatusCompleted, checkConclusionSuccess))
	}
	return rows
}

// postMergeGroupCheck delivers a checks_requested merge_group event for a group
// built for the given head_ref and returns the single Check Run SchemaBot
// published on the merge group's head.
func postMergeGroupCheck(t *testing.T, h *Handler, created chan checkRunCapture, headRef string) checkRunCapture {
	t.Helper()
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, buildMergeGroupWebhookRequestForRef(t, headRef))
	require.Equal(t, http.StatusOK, rr.Code)
	select {
	case c := <-created:
		assert.Equal(t, "mergesha123", c.HeadSHA)
		assert.Equal(t, checkStatusCompleted, c.Status)
		return c
	case <-time.After(2 * time.Second):
		require.FailNow(t, "timed out waiting for the merge group check run")
	}
	return checkRunCapture{}
}

// A merge group's check reports the stored check state of the pull request the
// group was built for, folded as the pull request's own SchemaBot check folds
// it. Merge queue entries only pass the check posted here, so a queued pull
// request whose stored state has since turned blocking (another pull request's
// apply moved the live schema, an apply started and is still running, a result
// needs action) must not read as passing, while a pull request whose state
// still passes keeps its queue moving.
func TestMergeGroupCheckFollowsQueuedPullRequestStoredState(t *testing.T) {
	replanFailed := storedDatabaseRow("production", checkStatusCompleted, checkConclusionActionRequired)
	replanFailed.BlockingReason = checkstate.BlockSchemaChangedReplanFailed
	applying := storedDatabaseRow("production", checkStatusInProgress, "")
	applying.ApplyID = 9
	olderCommit := storedDatabaseRow("production", checkStatusCompleted, checkConclusionSuccess)
	olderCommit.HeadSHA = "older-commit"
	guardBlocked := storedAggregate("production", checkStatusCompleted, checkConclusionFailure)
	guardBlocked.BlockingReason = checkstate.BlockSchemaChangedReplanFailed

	for name, tc := range map[string]struct {
		rows           []*storage.Check
		wantConclusion string
		wantSummary    string
	}{
		"stored state passes": {
			rows: []*storage.Check{
				storedAggregate("production", checkStatusCompleted, checkConclusionSuccess),
				storedDatabaseRow("production", checkStatusCompleted, checkConclusionSuccess),
			},
			wantConclusion: checkConclusionSuccess,
			wantSummary:    "pull request #7 passes",
		},
		"a database row the merge gate blocked after the pull request was queued": {
			rows:           []*storage.Check{storedAggregate("production", checkStatusCompleted, checkConclusionSuccess), replanFailed},
			wantConclusion: checkConclusionFailure,
			wantSummary:    replanNeededCheckText,
		},
		"a started apply that is still running": {
			rows:           []*storage.Check{storedAggregate("production", checkStatusCompleted, checkConclusionSuccess), applying},
			wantConclusion: checkConclusionFailure,
			wantSummary:    "Apply in progress",
		},
		"a database row that needs action": {
			rows: []*storage.Check{
				storedAggregate("production", checkStatusCompleted, checkConclusionSuccess),
				storedDatabaseRow("production", checkStatusCompleted, checkConclusionActionRequired),
			},
			wantConclusion: checkConclusionFailure,
			wantSummary:    "apply pending",
		},
		"a database row recorded for another commit": {
			rows:           []*storage.Check{storedAggregate("production", checkStatusCompleted, checkConclusionSuccess), olderCommit},
			wantConclusion: checkConclusionFailure,
			wantSummary:    awaitingCurrentCommitTitle,
		},
		"a guard block on the aggregate": {
			rows:           []*storage.Check{guardBlocked, storedDatabaseRow("production", checkStatusCompleted, checkConclusionSuccess)},
			wantConclusion: checkConclusionFailure,
			wantSummary:    "Then add the pull request to the merge queue again.",
		},
		"an aggregate that is not passing": {
			rows: []*storage.Check{
				storedAggregate("production", checkStatusCompleted, checkConclusionFailure),
				storedDatabaseRow("production", checkStatusCompleted, checkConclusionSuccess),
			},
			wantConclusion: checkConclusionFailure,
			wantSummary:    "Open SchemaBot's check on [pull request #7](https://github.com/octocat/hello-world/pull/7/checks)",
		},
		"no stored state at all": {
			wantConclusion: checkConclusionFailure,
			wantSummary:    "Push a commit to the pull request so SchemaBot records its check state",
		},
	} {
		t.Run(name, func(t *testing.T) {
			store := &mergeGroupCheckStore{rows: tc.rows}
			h, created, _ := mergeGroupTestHandlerWithStore(t, []string{"production"},
				map[string]api.RepoConfig{"octocat/hello-world": {}}, store)

			c := postMergeGroupCheck(t, h, created, testMergeGroupRef)

			assert.Equal(t, "SchemaBot (production)", c.Name)
			assert.Equal(t, tc.wantConclusion, c.Conclusion)
			require.NotNil(t, c.Output)
			assert.Contains(t, c.Output.Summary, tc.wantSummary)
			assert.Equal(t, []int{7}, store.queried, "the stored state read is the pull request the group's head_ref names")
		})
	}
}

// Without environment scoping, one aggregate covers every database row, so a
// blocked row in any environment holds the merge group.
func TestMergeGroupCheckFoldsEveryEnvironmentWithoutEnvironmentScoping(t *testing.T) {
	store := &mergeGroupCheckStore{rows: []*storage.Check{
		storedAggregate(aggregateSentinel, checkStatusCompleted, checkConclusionSuccess),
		storedDatabaseRow("staging", checkStatusCompleted, checkConclusionSuccess),
		storedDatabaseRow("production", checkStatusCompleted, checkConclusionActionRequired),
	}}
	h, created, _ := mergeGroupTestHandlerWithStore(t, nil, map[string]api.RepoConfig{"octocat/hello-world": {}}, store)

	c := postMergeGroupCheck(t, h, created, testMergeGroupRef)

	assert.Equal(t, "SchemaBot", c.Name)
	assert.Equal(t, checkConclusionFailure, c.Conclusion)
}

// A later environment's check waits on the earlier environments it depends on,
// as the pull request's own check does. Here the staging row needs action
// after a re-plan, while every stored aggregate still says success because
// none was folded again. The production check fails on the staging
// prerequisite even though production's own row and aggregate pass.
func TestMergeGroupCheckWaitsOnAnEarlierEnvironmentsRows(t *testing.T) {
	store := &mergeGroupCheckStore{rows: []*storage.Check{
		storedAggregate("staging", checkStatusCompleted, checkConclusionSuccess),
		storedAggregate("production", checkStatusCompleted, checkConclusionSuccess),
		storedDatabaseRow("staging", checkStatusCompleted, checkConclusionActionRequired),
		storedDatabaseRow("production", checkStatusCompleted, checkConclusionSuccess),
	}}
	h, created, _ := mergeGroupTestHandlerWithStore(t, []string{"staging", "production"},
		map[string]api.RepoConfig{"octocat/hello-world": {}}, store)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, buildMergeGroupWebhookRequestForRef(t, testMergeGroupRef))
	require.Equal(t, http.StatusOK, rr.Code)
	got := map[string]checkRunCapture{}
	for range 2 {
		select {
		case c := <-created:
			got[c.Name] = c
		case <-time.After(2 * time.Second):
			require.FailNow(t, "timed out waiting for the merge group check runs")
		}
	}

	production, ok := got["SchemaBot (production)"]
	require.True(t, ok, "the production check is published")
	assert.Equal(t, checkConclusionFailure, production.Conclusion, "a staging row that needs action holds production")
	require.NotNil(t, production.Output)
	assert.Contains(t, production.Output.Summary, "Waiting for prerequisite environments")
	assert.Equal(t, checkConclusionFailure, got["SchemaBot (staging)"].Conclusion)
}

// A merge group whose head_ref names no pull request fails closed without
// reading any stored state, and the summary says what to do about it.
func TestMergeGroupCheckFailsClosedWhenTheRefNamesNoPullRequest(t *testing.T) {
	for _, ref := range []string{"", "refs/heads/feature/pr-7-0a1b2c3d", "refs/heads/gh-readonly-queue/main/group-7"} {
		store := &mergeGroupCheckStore{rows: passingStoredAggregates()}
		h, created, _ := mergeGroupTestHandlerWithStore(t, []string{"production"},
			map[string]api.RepoConfig{"octocat/hello-world": {}}, store)

		c := postMergeGroupCheck(t, h, created, ref)

		assert.Equal(t, checkConclusionFailure, c.Conclusion, ref)
		require.NotNil(t, c.Output, ref)
		assert.Contains(t, c.Output.Summary, "cannot tell which pull request this merge group was built for", ref)
		assert.Contains(t, c.Output.Summary, "Remove the pull request from the merge queue and add it again", ref)
		assert.Empty(t, store.queried, ref)
	}
}

// A stored-state read that fails publishes nothing and fails the delivery, so
// GitHub's delivery log shows it for redelivery. The merge group check stays
// absent rather than passing on state SchemaBot could not read.
func TestMergeGroupCheckPublishesNothingWhenStoredStateCannotBeRead(t *testing.T) {
	store := &mergeGroupCheckStore{err: errors.New("storage unavailable")}
	h, created, _ := mergeGroupTestHandlerWithStore(t, []string{"production"},
		map[string]api.RepoConfig{"octocat/hello-world": {}}, store)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, buildMergeGroupWebhookRequest(t, "checks_requested", "mergesha123", nil))

	require.Equal(t, http.StatusInternalServerError, rr.Code)
	assertCreatedCheckRuns(t, created)
}

func newDurableMergeGroupHandler(t *testing.T, st *durableWebhookTestStorage, config *api.ServerConfig, factory *fakeClientFactory) *Handler {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	service := api.New(st, config, nil, logger)
	return NewHandler(service, factory, nil, logger, WithDurableWebhookDispatch(), WithInsecureSkipSignatureVerification())
}

// The durable driver reads the same stored state: a queued pull request whose
// rows block gets a failing merge group check, and the delivery completes
// because the failing check is the answer, not an error to retry.
func TestDurableMergeGroupDriverPostsFailingCheckForBlockedPullRequest(t *testing.T) {
	client, mux := setupGitHubServer(t)
	created := make(chan checkRunCapture, 10)
	mux.HandleFunc("POST /repos/octocat/hello-world/check-runs", func(w http.ResponseWriter, r *http.Request) {
		var c checkRunCapture
		require.NoError(t, json.NewDecoder(r.Body).Decode(&c))
		created <- c
		w.WriteHeader(http.StatusCreated)
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"id": 555}))
	})
	store := newScriptedWebhookEventStore(durableMergeGroupEvent())
	config := &api.ServerConfig{
		AllowedEnvironments: []string{"production"},
		Repos:               map[string]api.RepoConfig{"octocat/hello-world": {}},
	}
	checks := &mergeGroupCheckStore{rows: []*storage.Check{
		storedAggregate("production", checkStatusCompleted, checkConclusionSuccess),
		storedDatabaseRow("production", checkStatusInProgress, ""),
	}}
	h := newDurableMergeGroupHandler(t, &durableWebhookTestStorage{webhookEvents: store, checks: checks}, config,
		&fakeClientFactory{client: ghclient.NewInstallationClient(client, testLogger())})

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	select {
	case c := <-created:
		assert.Equal(t, "SchemaBot (production)", c.Name)
		assert.Equal(t, "mergesha123", c.HeadSHA)
		assert.Equal(t, checkConclusionFailure, c.Conclusion)
	case <-time.After(durableWebhookTestDeadline):
		require.FailNow(t, "expected the driver to post a merge group check")
	}
	select {
	case <-store.completed:
	case <-time.After(durableWebhookTestDeadline):
		require.FailNow(t, "expected the delivery to be marked completed")
	}
	require.Empty(t, store.failed)
	assert.Equal(t, []int{7}, checks.queried)
}

// backfillGroupHead is the merge group head the merge queue lists for queued
// pull request 7.
var backfillGroupHead = ghclient.MergeQueueHead{
	Ref: "gh-readonly-queue/main/pr-7-0a1b2c3d", BaseRef: "main", PR: 7, HeadSHA: "group-412",
}

// backfillQueuedGroup backfills the merge queue check of the group built for
// queued pull request 7.
func backfillQueuedGroup(t *testing.T, h *Handler, scope api.MergeQueueCheckScope) (string, error) {
	t.Helper()
	return h.BackfillMergeQueueCheck(t.Context(), "octocat/hello-world", 12345, backfillGroupHead, scope)
}

// collectCreatedCheckRuns waits for count Check Runs the backfill created and
// returns them by name.
func collectCreatedCheckRuns(t *testing.T, created chan checkRunCapture, count int) map[string]checkRunCapture {
	t.Helper()
	got := map[string]checkRunCapture{}
	for range count {
		select {
		case c := <-created:
			assert.Equal(t, "group-412", c.HeadSHA)
			assert.Equal(t, checkStatusCompleted, c.Status)
			got[c.Name] = c
		case <-time.After(2 * time.Second):
			require.FailNow(t, "timed out waiting for the backfilled merge queue check run")
		}
	}
	return got
}

// A checks backfill posts on a merge group head what the merge_group delivery
// would post now: the outcome of the queued pull request's stored check state.
// An operator backfills a group whose delivery was lost, and the pull request
// may have turned blocking since it was queued (a re-plan, a started apply, a
// result that needs action). That group must not read as passing, or the pull
// request would merge, while a pull request whose state still passes keeps its
// queue moving. The pull request comes from the branch name the merge queue
// listing gave the head.
func TestBackfillMergeQueueCheckFollowsQueuedPullRequestStoredState(t *testing.T) {
	applying := storedDatabaseRow("production", checkStatusInProgress, "")
	applying.ApplyID = 9
	for name, tc := range map[string]struct {
		rows           []*storage.Check
		wantOutcome    string
		wantConclusion string
		wantSummary    string
	}{
		"stored state passes": {
			rows: []*storage.Check{
				storedAggregate("production", checkStatusCompleted, checkConclusionSuccess),
				storedDatabaseRow("production", checkStatusCompleted, checkConclusionSuccess),
			},
			wantOutcome:    mergeQueuePostedPassing,
			wantConclusion: checkConclusionSuccess,
			wantSummary:    "pull request #7 passes",
		},
		"a database row that needs action": {
			rows: []*storage.Check{
				storedAggregate("production", checkStatusCompleted, checkConclusionSuccess),
				storedDatabaseRow("production", checkStatusCompleted, checkConclusionActionRequired),
			},
			wantOutcome:    mergeQueuePostedFailing,
			wantConclusion: checkConclusionFailure,
			wantSummary:    "apply pending",
		},
		"a started apply that is still running": {
			rows:           []*storage.Check{storedAggregate("production", checkStatusCompleted, checkConclusionSuccess), applying},
			wantOutcome:    mergeQueuePostedFailing,
			wantConclusion: checkConclusionFailure,
			wantSummary:    "Apply in progress",
		},
		"no stored state at all": {
			wantOutcome:    mergeQueuePostedFailing,
			wantConclusion: checkConclusionFailure,
			wantSummary:    "Push a commit to the pull request so SchemaBot records its check state",
		},
	} {
		t.Run(name, func(t *testing.T) {
			store := &mergeGroupCheckStore{rows: tc.rows}
			h, created, mux := mergeGroupTestHandlerWithStore(t, []string{"production"},
				map[string]api.RepoConfig{"octocat/hello-world": {}}, store)
			serveTrustedCheckRuns(t, mux, "octocat/hello-world", "group-412")

			outcome, err := backfillQueuedGroup(t, h, api.MergeQueueCheckScope{})
			require.NoError(t, err)
			assert.Equal(t, tc.wantOutcome, outcome)

			c := collectCreatedCheckRuns(t, created, 1)["SchemaBot (production)"]
			assert.Equal(t, tc.wantConclusion, c.Conclusion)
			require.NotNil(t, c.Output)
			assert.Contains(t, c.Output.Summary, tc.wantSummary)
			assert.Equal(t, []int{7}, store.queried, "the stored state read is the pull request the head's branch names")
		})
	}
}

// Each environment's check is decided on its own stored aggregate, so a pull
// request whose staging check passes and whose production check does not gets
// one passing and one failing check, and the outcome says both were posted.
func TestBackfillMergeQueueCheckDecidesEachEnvironmentSeparately(t *testing.T) {
	store := &mergeGroupCheckStore{rows: []*storage.Check{
		storedAggregate("staging", checkStatusCompleted, checkConclusionSuccess),
		storedAggregate("production", checkStatusCompleted, checkConclusionFailure),
		storedDatabaseRow("staging", checkStatusCompleted, checkConclusionSuccess),
		storedDatabaseRow("production", checkStatusCompleted, checkConclusionSuccess),
	}}
	h, created, mux := mergeGroupTestHandlerWithStore(t, []string{"staging", "production"},
		map[string]api.RepoConfig{"octocat/hello-world": {}}, store)
	serveTrustedCheckRuns(t, mux, "octocat/hello-world", "group-412")

	outcome, err := backfillQueuedGroup(t, h, api.MergeQueueCheckScope{})
	require.NoError(t, err)
	assert.Equal(t, mergeQueuePostedMixed, outcome)

	got := collectCreatedCheckRuns(t, created, 2)
	assert.Equal(t, checkConclusionSuccess, got["SchemaBot (staging)"].Conclusion)
	assert.Equal(t, checkConclusionFailure, got["SchemaBot (production)"].Conclusion)
}

// A head whose branch names no pull request fails closed, as a merge_group
// delivery whose head_ref names none does: the check fails without reading any
// stored state, and its summary says to queue the pull request again.
func TestBackfillMergeQueueCheckFailsClosedWhenTheBranchNamesNoPullRequest(t *testing.T) {
	for _, head := range []ghclient.MergeQueueHead{
		{Ref: "gh-readonly-queue/main/group-7", BaseRef: "main", HeadSHA: "group-412"},
		{HeadSHA: "group-412"},
	} {
		store := &mergeGroupCheckStore{rows: passingStoredAggregates()}
		h, created, mux := mergeGroupTestHandlerWithStore(t, []string{"production"},
			map[string]api.RepoConfig{"octocat/hello-world": {}}, store)
		serveTrustedCheckRuns(t, mux, "octocat/hello-world", "group-412")

		outcome, err := h.BackfillMergeQueueCheck(t.Context(), "octocat/hello-world", 12345, head, api.MergeQueueCheckScope{})
		require.NoError(t, err, head.Ref)
		assert.Equal(t, mergeQueuePostedFailing, outcome, head.Ref)

		c := collectCreatedCheckRuns(t, created, 1)["SchemaBot (production)"]
		assert.Equal(t, checkConclusionFailure, c.Conclusion, head.Ref)
		require.NotNil(t, c.Output, head.Ref)
		assert.Contains(t, c.Output.Summary, "cannot tell which pull request this merge group was built for", head.Ref)
		assert.Empty(t, store.queried, head.Ref)
	}
}

// A stored-state read that fails posts nothing and fails the head, so the
// merge group check stays absent rather than passing on state SchemaBot could
// not read (MG-1).
func TestBackfillMergeQueueCheckPostsNothingWhenStoredStateCannotBeRead(t *testing.T) {
	store := &mergeGroupCheckStore{err: errors.New("storage unavailable")}
	h, created, mux := mergeGroupTestHandlerWithStore(t, []string{"production"},
		map[string]api.RepoConfig{"octocat/hello-world": {}}, store)
	serveTrustedCheckRuns(t, mux, "octocat/hello-world", "group-412")

	_, err := backfillQueuedGroup(t, h, api.MergeQueueCheckScope{})
	require.ErrorContains(t, err, "read stored check state of queued octocat/hello-world#7")
	assertCreatedCheckRuns(t, created)
}

// A check already on the head is left as it is even when the queued pull
// request is blocking, and the backfill reads no stored state for it.
func TestBackfillMergeQueueCheckLeavesAnExistingCheckWhenTheQueuedPullRequestBlocks(t *testing.T) {
	store := &mergeGroupCheckStore{rows: []*storage.Check{
		storedAggregate("production", checkStatusCompleted, checkConclusionSuccess),
		storedDatabaseRow("production", checkStatusCompleted, checkConclusionActionRequired),
	}}
	h, created, mux := mergeGroupTestHandlerWithStore(t, []string{"production"},
		map[string]api.RepoConfig{"octocat/hello-world": {}}, store)
	serveTrustedCheckRuns(t, mux, "octocat/hello-world", "group-412", ghclient.CheckRunResult{
		ID: 701, Name: "SchemaBot (production)", Status: "completed", Conclusion: "success",
	})

	outcome, err := backfillQueuedGroup(t, h, api.MergeQueueCheckScope{})
	require.NoError(t, err)
	assert.Equal(t, mergeQueueChecksAlreadyPresent, outcome)
	assertCreatedCheckRuns(t, created)
	assert.Empty(t, store.queried)
}

// skipUnrequiredMergeGroupHandler is a merge group handler with
// skip_unrequired_branches on and no stored check state, on which pullRequest
// answers the read of queued pull request 7. No branch other than the
// default, main, requires SchemaBot's check.
func skipUnrequiredMergeGroupHandler(t *testing.T, pullRequest http.HandlerFunc) (*Handler, chan checkRunCapture, *mergeGroupCheckStore) {
	t.Helper()
	store := &mergeGroupCheckStore{}
	h, created, mux := mergeGroupTestHandlerWithStore(t, []string{"production"},
		map[string]api.RepoConfig{"octocat/hello-world": {}}, store)
	h.service.Config().SkipUnrequiredBranches = true
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/7", pullRequest)
	serveUnrequiredTarget(t, mux)
	serveTrustedCheckRuns(t, mux, "octocat/hello-world", "group-412")
	return h, created, store
}

// queuedPullRequestInto answers the read of queued pull request 7 with a pull
// request into base, in a repository whose default branch is main.
func queuedPullRequestInto(t *testing.T, base string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"head":  map[string]string{"sha": queuedPRHead, "ref": "topic"},
			"base":  map[string]any{"ref": base, "repo": map[string]string{"default_branch": "main"}},
			"state": "open",
		}))
	}
}

// failingPullRequestRead answers the read of queued pull request 7 with a 500.
func failingPullRequestRead(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusInternalServerError)
}

// With skip_unrequired_branches on, a merge queue on a branch that does not
// require SchemaBot's check gets no SchemaBot check, as the pull request
// itself gets none. SchemaBot records no check state for such a pull request,
// so a check here could only fail and tell the reader to push a commit, which
// cannot clear it. A queued pull request into the default branch still gets a
// failing check when it has no stored state, and a pull request SchemaBot
// cannot read gets no check and fails the delivery, so it is retried.
func TestMergeGroupCheckSkipsQueuedPullRequestsIntoExcludedBranches(t *testing.T) {
	t.Run("target excluded", func(t *testing.T) {
		h, created, store := skipUnrequiredMergeGroupHandler(t, queuedPullRequestInto(t, "release"))
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, buildMergeGroupWebhookRequestForRef(t, testMergeGroupRef))
		require.Equal(t, http.StatusOK, rr.Code)
		assertCreatedCheckRuns(t, created)
		assert.Empty(t, store.queried, "no stored state is read for an excluded target")
	})
	t.Run("target served", func(t *testing.T) {
		h, created, _ := skipUnrequiredMergeGroupHandler(t, queuedPullRequestInto(t, "main"))
		c := postMergeGroupCheck(t, h, created, testMergeGroupRef)
		assert.Equal(t, checkConclusionFailure, c.Conclusion)
		require.NotNil(t, c.Output)
		assert.Contains(t, c.Output.Summary, "SchemaBot has no stored check state for pull request #7")
	})
	t.Run("pull request cannot be read", func(t *testing.T) {
		h, created, store := skipUnrequiredMergeGroupHandler(t, failingPullRequestRead)
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, buildMergeGroupWebhookRequestForRef(t, testMergeGroupRef))
		require.Equal(t, http.StatusInternalServerError, rr.Code)
		assertCreatedCheckRuns(t, created)
		assert.Empty(t, store.queried)
	})
}

// A checks backfill posts no check on a merge group whose queued pull request
// targets an excluded branch, and says why, rather than reporting the checks
// as already present.
func TestBackfillMergeQueueCheckSkipsQueuedPullRequestsIntoExcludedBranches(t *testing.T) {
	h, created, store := skipUnrequiredMergeGroupHandler(t, queuedPullRequestInto(t, "release"))

	outcome, err := backfillQueuedGroup(t, h, api.MergeQueueCheckScope{})

	require.NoError(t, err)
	assert.Equal(t, mergeQueueTargetExcluded, outcome)
	assertCreatedCheckRuns(t, created)
	assert.Empty(t, store.queried)
}
