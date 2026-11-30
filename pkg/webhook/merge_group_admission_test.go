package webhook

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/checkstate"
	"github.com/block/schemabot/pkg/storage"
)

const queuedPRHead = "pr-head-1"

// storedAggregate is the stored aggregate row for PR 1 in environment.
func storedAggregate(environment, status, conclusion, blockingReason string) *storage.Check {
	return &storage.Check{
		Repository:     "octocat/hello-world",
		PullRequest:    1,
		HeadSHA:        queuedPRHead,
		Environment:    environment,
		DatabaseType:   aggregateSentinel,
		DatabaseName:   aggregateSentinel,
		Status:         status,
		Conclusion:     conclusion,
		BlockingReason: blockingReason,
	}
}

// storedDatabaseRow is a per-database stored row for PR 1.
func storedDatabaseRow(environment, database, headSHA, status, conclusion string) *storage.Check {
	return &storage.Check{
		Repository:   "octocat/hello-world",
		PullRequest:  1,
		HeadSHA:      headSHA,
		Environment:  environment,
		DatabaseType: storage.DatabaseTypeMySQL,
		DatabaseName: database,
		Status:       status,
		Conclusion:   conclusion,
	}
}

// A merge queue commit passes only while the queued pull request's stored
// check state for that environment would still fold to a pass. Each case is a
// state the PR can reach after it entered the queue, and the decision is made
// per environment, so a block in production leaves staging's check alone.
func TestMergeGroupAdmissionDecide(t *testing.T) {
	t.Parallel()

	passing := func(env string) *storage.Check {
		return storedAggregate(env, checkStatusCompleted, checkConclusionSuccess, "")
	}
	for name, tc := range map[string]struct {
		pr        int
		checks    []*storage.Check
		blocks    bool
		databases []string
	}{
		"no stored state passes, as the PR-head check did": {
			pr: 1,
		},
		"rows that fold to success pass": {
			pr: 1,
			checks: []*storage.Check{
				passing("production"),
				storedDatabaseRow("production", "orders", queuedPRHead, checkStatusCompleted, checkConclusionSuccess),
			},
		},
		"a branch that names no pull request blocks": {
			pr:     0,
			blocks: true,
		},
		"a blocking reason on the aggregate blocks": {
			pr: 1,
			checks: []*storage.Check{
				storedAggregate("production", checkStatusCompleted, checkConclusionSuccess, checkstate.BlockApplyCancelled),
				storedDatabaseRow("production", "orders", queuedPRHead, checkStatusCompleted, checkConclusionSuccess),
			},
			blocks: true,
		},
		"a failed aggregate blocks": {
			pr: 1,
			checks: []*storage.Check{
				storedAggregate("production", checkStatusCompleted, checkConclusionFailure, ""),
			},
			blocks: true,
		},
		"a failed plan on one database blocks and names it": {
			pr: 1,
			checks: []*storage.Check{
				passing("production"),
				storedDatabaseRow("production", "orders", queuedPRHead, checkStatusCompleted, checkConclusionSuccess),
				storedDatabaseRow("production", "payments", queuedPRHead, checkStatusCompleted, checkConclusionFailure),
			},
			blocks:    true,
			databases: []string{"payments"},
		},
		"a row from an older commit passes, as the PR-head check judged it": {
			pr: 1,
			checks: []*storage.Check{
				passing("production"),
				storedDatabaseRow("production", "orders", "older-head", checkStatusCompleted, checkConclusionSuccess),
			},
		},
		"a row failed closed after the aggregate published blocks and names it": {
			pr: 1,
			checks: []*storage.Check{
				passing("production"),
				storedDatabaseRow("production", "orders", "older-head", checkStatusCompleted, checkConclusionFailure),
			},
			blocks:    true,
			databases: []string{"orders"},
		},
		"a plan in progress blocks": {
			pr: 1,
			checks: []*storage.Check{
				passing("production"),
				storedDatabaseRow("production", "orders", queuedPRHead, checkStatusInProgress, ""),
			},
			blocks:    true,
			databases: []string{"orders"},
		},
		"passing rows without a stored aggregate block": {
			pr: 1,
			checks: []*storage.Check{
				storedDatabaseRow("production", "orders", queuedPRHead, checkStatusCompleted, checkConclusionSuccess),
			},
			blocks:    true,
			databases: []string{"orders"},
		},
		"stored state for another environment only blocks": {
			pr: 1,
			checks: []*storage.Check{
				passing("staging"),
				storedDatabaseRow("staging", "orders", queuedPRHead, checkStatusCompleted, checkConclusionSuccess),
			},
			blocks:    true,
			databases: []string{"orders"},
		},
		"a failing row without a stored aggregate blocks": {
			pr: 1,
			checks: []*storage.Check{
				storedDatabaseRow("production", "orders", queuedPRHead, checkStatusCompleted, checkConclusionFailure),
			},
			blocks:    true,
			databases: []string{"orders"},
		},
		"a block in staging leaves production passing": {
			pr: 1,
			checks: []*storage.Check{
				storedAggregate("staging", checkStatusCompleted, checkConclusionFailure, ""),
				passing("production"),
				storedDatabaseRow("production", "orders", queuedPRHead, checkStatusCompleted, checkConclusionSuccess),
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := decideHandler(&api.ServerConfig{AllowedEnvironments: []string{"staging", "production"}})
			admission := mergeGroupAdmission{repo: "octocat/hello-world", headSHA: "mergesha123", pr: tc.pr, checks: tc.checks}
			block := h.decide(admission, "production")
			assert.Equal(t, tc.blocks, block.blocks(), "block reason: %q", block.reason)
			assert.Equal(t, tc.databases, block.databases)
		})
	}
}

// decideHandler is a handler that can decide merge queue checks under cfg.
func decideHandler(cfg *api.ServerConfig) *Handler {
	return &Handler{service: api.New(&foldStorage{}, cfg, nil, testLogger()), logger: testLogger()}
}

// The production check on a merge queue commit waits on the earlier
// environments production waits on, as the PR-head check does: a sandbox plan
// that stopped passing after the PR entered the queue blocks the production
// check too, and names the database, whether or not production has database
// rows of its own. A sandbox row that passed on an older commit was already
// judged by the PR-head check, so it does not block.
func TestMergeGroupAdmissionDecideWaitsOnEarlierEnvironments(t *testing.T) {
	t.Parallel()

	production := func() *storage.Check {
		return storedDatabaseRow("production", "orders", queuedPRHead, checkStatusCompleted, checkConclusionSuccess)
	}
	for name, tc := range map[string]struct {
		sandbox      *storage.Check
		noProduction bool
		blocks       bool
		databases    []string
	}{
		"a passing sandbox row passes": {
			sandbox: storedDatabaseRow("sandbox", "orders", queuedPRHead, checkStatusCompleted, checkConclusionSuccess),
		},
		"a sandbox row that passed on an older commit passes": {
			sandbox: storedDatabaseRow("sandbox", "orders", "older-head", checkStatusCompleted, checkConclusionSuccess),
		},
		"a failed sandbox row blocks and names its database": {
			sandbox:   storedDatabaseRow("sandbox", "orders", queuedPRHead, checkStatusCompleted, checkConclusionFailure),
			blocks:    true,
			databases: []string{"orders"},
		},
		"a sandbox apply in progress blocks": {
			sandbox:   storedDatabaseRow("sandbox", "orders", queuedPRHead, checkStatusInProgress, ""),
			blocks:    true,
			databases: []string{"orders"},
		},
		"a sandbox row that is missing blocks": {
			blocks:    true,
			databases: []string{"orders"},
		},
		"a failed sandbox row blocks when production has no database rows": {
			sandbox:      storedDatabaseRow("sandbox", "orders", queuedPRHead, checkStatusCompleted, checkConclusionFailure),
			noProduction: true,
			blocks:       true,
			databases:    []string{"orders"},
		},
		"a sandbox row that passed on an older commit passes when production has no database rows": {
			sandbox:      storedDatabaseRow("sandbox", "orders", "older-head", checkStatusCompleted, checkConclusionSuccess),
			noProduction: true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			checks := []*storage.Check{storedAggregate("production", checkStatusCompleted, checkConclusionSuccess, "")}
			if !tc.noProduction {
				checks = append(checks, production())
			}
			if tc.sandbox != nil {
				checks = append(checks, tc.sandbox)
			}
			h := decideHandler(prerequisiteConfig())
			admission := mergeGroupAdmission{repo: "octocat/hello-world", headSHA: "mergesha123", pr: 1, checks: checks}
			block := h.decide(admission, "production")
			assert.Equal(t, tc.blocks, block.blocks(), "block reason: %q", block.reason)
			assert.Equal(t, tc.databases, block.databases)
		})
	}
}

// A deployment that does not gate environments publishes one aggregate that
// folds every database row. A PR whose rows were recorded for an older commit,
// and whose passing aggregate was published on its current head, still
// passes: its PR-head check passed on exactly those rows.
func TestMergeGroupAdmissionDecideWithoutEnvironmentGating(t *testing.T) {
	t.Parallel()

	h := decideHandler(&api.ServerConfig{})
	admission := mergeGroupAdmission{repo: "octocat/hello-world", headSHA: "mergesha123", pr: 1, checks: []*storage.Check{
		storedAggregate(aggregateSentinel, checkStatusCompleted, checkConclusionSuccess, ""),
		storedDatabaseRow("staging", "orders", "older-head", checkStatusCompleted, checkConclusionSuccess),
		storedDatabaseRow("production", "orders", "older-head", checkStatusCompleted, checkConclusionSuccess),
	}}
	block := h.decide(admission, aggregateSentinel)
	assert.False(t, block.blocks(), "block reason: %q", block.reason)

	admission.checks = append(admission.checks,
		storedDatabaseRow("production", "payments", queuedPRHead, checkStatusCompleted, checkConclusionFailure))
	block = h.decide(admission, aggregateSentinel)
	assert.True(t, block.blocks())
	assert.Equal(t, []string{"payments"}, block.databases)
}

// A queued pull request whose stored check state stopped passing after it
// entered the queue gets a failing check on the merge group commit, which
// removes it from the queue. The summary names the database that blocks it.
func TestWebhookMergeGroupBlocksWhenStoredStateNoLongerPasses(t *testing.T) {
	store := &foldCheckStore{byPR: []*storage.Check{
		storedAggregate("production", checkStatusCompleted, checkConclusionSuccess, ""),
		storedDatabaseRow("production", "orders", queuedPRHead, checkStatusCompleted, checkConclusionFailure),
	}}
	h, created, _ := mergeGroupTestHandlerWithChecks(t, []string{"production"},
		map[string]api.RepoConfig{"octocat/hello-world": {}}, store)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, buildMergeGroupWebhookRequest(t, "checks_requested", "mergesha123", nil))
	require.Equal(t, http.StatusOK, rr.Code)

	c := receiveCheckRun(t, created)
	assert.Equal(t, "SchemaBot (production)", c.Name)
	assert.Equal(t, "mergesha123", c.HeadSHA)
	assert.Equal(t, "completed", c.Status)
	assert.Equal(t, "failure", c.Conclusion)
	require.NotNil(t, c.Output)
	assert.Equal(t, "Schema checks no longer pass", c.Output.Title)
	assert.Contains(t, c.Output.Summary, "#1 stopped passing after it entered the merge queue")
	assert.Contains(t, c.Output.Summary, "Blocking: `orders`.")
}

// When the stored check state cannot be read, the delivery fails with a 500
// so GitHub records it for redelivery, and no check is posted: a check that
// could not be decided must not pass the merge group (MG-1).
func TestWebhookMergeGroupRetriesWhenStoredStateCannotBeRead(t *testing.T) {
	store := &foldCheckStore{byPRErr: errors.New("connection refused")}
	h, created, _ := mergeGroupTestHandlerWithChecks(t, []string{"production"},
		map[string]api.RepoConfig{"octocat/hello-world": {}}, store)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, buildMergeGroupWebhookRequest(t, "checks_requested", "mergesha123", nil))
	assert.Equal(t, http.StatusInternalServerError, rr.Code)

	select {
	case c := <-created:
		require.FailNow(t, "posted a check it could not decide", "check %q conclusion %q", c.Name, c.Conclusion)
	case <-time.After(100 * time.Millisecond):
	}
}

// A merge group whose branch names no pull request blocks: SchemaBot cannot
// find the stored check state it would pass on, and redelivery would read the
// same branch, so the delivery succeeds with a failing check.
func TestWebhookMergeGroupBlocksWhenTheBranchNamesNoPullRequest(t *testing.T) {
	h, created, _ := mergeGroupTestHandlerWithChecks(t, []string{"production"},
		map[string]api.RepoConfig{"octocat/hello-world": {}}, &foldCheckStore{})

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, buildMergeGroupWebhookRequestForRef(t, "checks_requested", "mergesha123",
		"refs/heads/gh-readonly-queue/main/group-7", nil))
	require.Equal(t, http.StatusOK, rr.Code)

	c := receiveCheckRun(t, created)
	assert.Equal(t, "failure", c.Conclusion)
	require.NotNil(t, c.Output)
	assert.Equal(t, "Schema checks could not be read", c.Output.Title)
}

// A backfill decides the check the same way the webhook does. A head whose
// pull request the queue listing could not name gets a blocking check, and the
// outcome says so.
func TestBackfillMergeQueueCheckBlocksWithoutAPullRequest(t *testing.T) {
	h, created, mux := mergeGroupTestHandlerWithChecks(t, []string{"production"},
		map[string]api.RepoConfig{"octocat/hello-world": {}}, &foldCheckStore{})
	serveTrustedCheckRuns(t, mux, "octocat/hello-world", "group-412")

	outcome, err := h.BackfillMergeQueueCheck(t.Context(), "octocat/hello-world", 12345, "group-412", api.MergeQueueCheckScope{})
	require.NoError(t, err)
	assert.Equal(t, "posted blocking merge queue check", outcome)

	c := receiveCheckRun(t, created)
	assert.Equal(t, "SchemaBot (production)", c.Name)
	assert.Equal(t, "group-412", c.HeadSHA)
	assert.Equal(t, "failure", c.Conclusion)
}

// A backfill that cannot read the stored check state returns the error and
// posts nothing, so the head stays reported as missing its check.
func TestBackfillMergeQueueCheckPostsNothingWhenStoredStateCannotBeRead(t *testing.T) {
	store := &foldCheckStore{byPRErr: errors.New("connection refused")}
	h, created, mux := mergeGroupTestHandlerWithChecks(t, []string{"production"},
		map[string]api.RepoConfig{"octocat/hello-world": {}}, store)
	serveTrustedCheckRuns(t, mux, "octocat/hello-world", "group-412")

	_, err := h.BackfillMergeQueueCheck(t.Context(), "octocat/hello-world", 12345, "group-412", api.MergeQueueCheckScope{PR: 1})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "read stored check state for merge group octocat/hello-world@group-412 (PR 1)")
	assertCreatedCheckRuns(t, created)
}

// SchemaBot posts no Check Run on a listen-only repository, so neither the
// merge_group delivery nor the backfill reads the queued pull request's
// stored check state there. A storage outage therefore cannot fail them.
func TestMergeQueueCheckSkipsStoredStateOnListenOnlyRepository(t *testing.T) {
	store := &foldCheckStore{byPRErr: errors.New("connection refused")}
	h, created, mux := mergeGroupTestHandlerWithChecks(t, []string{"production"},
		map[string]api.RepoConfig{"octocat/hello-world": {ListenOnly: true}}, store)
	serveTrustedCheckRuns(t, mux, "octocat/hello-world", "group-412")

	outcome, err := h.BackfillMergeQueueCheck(t.Context(), "octocat/hello-world", 12345, "group-412", api.MergeQueueCheckScope{PR: 1})
	require.NoError(t, err)
	assert.Equal(t, "skipped: listen-only repository", outcome)

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, buildMergeGroupWebhookRequest(t, "checks_requested", "group-412", nil))
	assert.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	assertCreatedCheckRuns(t, created)
}

// receiveCheckRun waits for one created Check Run.
func receiveCheckRun(t *testing.T, created chan checkRunCapture) checkRunCapture {
	t.Helper()
	select {
	case c := <-created:
		return c
	case <-time.After(2 * time.Second):
		require.FailNow(t, "timed out waiting for the merge queue check run")
		return checkRunCapture{}
	}
}
