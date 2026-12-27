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
