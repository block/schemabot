//go:build integration

package webhook

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	gh "github.com/google/go-github/v93/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/storage/mysqlstore"
)

// An apply finishes while GitHub accepts the request for the PR head and never
// answers. The terminal refresh runs on the apply's drive path with no deadline
// from its caller, so it must give up on its own rather than hold that path.
// The stored check write comes first and lands, so the stored check is
// complete, and it stays marked as an outcome no Check Run has shown. Nothing
// is published on a head the refresh never read, so the PR keeps showing the
// apply as running and merge stays blocked, and the log says so.
func TestRefreshChecksForTerminalApplyGivesUpWhenGitHubNeverAnswers(t *testing.T) {
	f := newTerminalRefreshTimeoutFixture(t, "octocat/terminal-refresh-timeout", "terminal_refresh_timeout_db", nil)

	f.refresh(t)

	assert.Positive(t, f.headReads.Load(), "the refresh got as far as the request that never answers and gave up there")
	assert.Zero(t, f.publishes.Load(), "no Check Run is published on a PR head that was never read")

	stored := f.storedCheck(t)
	assert.Equal(t, checkStatusCompleted, stored.Status, "the stored check write lands before GitHub is asked for the head")
	assert.Equal(t, checkConclusionSuccess, stored.Conclusion)
	assert.NotEmpty(t, stored.OutcomePublishToken, "the stored outcome is still owed a publish")

	warnings := logRecordsContaining(t, f.logs, terminalCheckRefreshCutAfterStoredCheck)
	require.Len(t, warnings, 1, "one line says the refresh reached its deadline and what the PR is left showing")
	assert.Equal(t, f.apply.ApplyIdentifier, warnings[0]["apply_id"])
	assert.Equal(t, true, warnings[0]["stored_check_completed"])
	assert.Equal(t, float64(terminalRefreshTestDeadline), warnings[0]["deadline"],
		"the refresh ran under the deadline the handler was given")
}

// An apply finishes while the storage call that completes its stored check
// never returns. The refresh gives up on its own here too, before it reaches
// GitHub. The stored check stays in progress, which keeps merge blocked, and the
// apply is still one terminal check reconciliation finds and retries.
func TestRefreshChecksForTerminalApplyGivesUpWhenStorageNeverAnswers(t *testing.T) {
	f := newTerminalRefreshTimeoutFixture(t, "octocat/terminal-refresh-storage-timeout", "terminal_refresh_storage_timeout_db",
		func(st storage.Storage) storage.Storage { return &stalledCheckCompletionStorage{Storage: st} })

	f.refresh(t)

	assert.Zero(t, f.headReads.Load(), "the refresh gives up before it asks GitHub for the PR head")
	assert.Zero(t, f.publishes.Load(), "no Check Run is published for a stored check that was never completed")

	stored := f.storedCheck(t)
	assert.Equal(t, checkStatusInProgress, stored.Status, "the stored check stays in progress, so merge stays blocked")

	stranded, err := f.store.Applies().FindTerminalWithInProgressCheck(t.Context(), terminalCheckReconcileBatch)
	require.NoError(t, err)
	var strandedIDs []string
	for _, a := range stranded {
		strandedIDs = append(strandedIDs, a.ApplyIdentifier)
	}
	assert.Contains(t, strandedIDs, f.apply.ApplyIdentifier, "terminal check reconciliation still finds the apply and retries it")

	warnings := logRecordsContaining(t, f.logs, terminalCheckRefreshCutBeforeStoredCheck)
	require.Len(t, warnings, 1, "one line says the refresh reached its deadline and what retries it")
	assert.Equal(t, f.apply.ApplyIdentifier, warnings[0]["apply_id"])
	assert.Equal(t, false, warnings[0]["stored_check_completed"])
}

// An apply finishes while GitHub never answers the read of the PR head, so the
// terminal refresh gives up after its stored check write landed and before any
// aggregate fold ran. The deployment is neither an aggregate leader nor scoped
// to environments, and nothing else happens on the PR. Once GitHub answers
// again, a later terminal check reconciliation pass publishes the stored
// outcome, so the PR stops showing the finished apply as running, and the pass
// after that sends GitHub nothing.
func TestTerminalCheckReconciliationPublishesAnOutcomeCutBeforeTheFold(t *testing.T) {
	f := newTerminalRefreshTimeoutFixture(t, "octocat/terminal-outcome-cut-before-fold", "terminal_outcome_cut_before_fold_db", nil)

	f.refresh(t)
	require.Zero(t, f.publishes.Load(), "the refresh gave up before any Check Run write")
	require.NotEmpty(t, f.storedCheck(t).OutcomePublishToken)

	f.headAnswers.Store(true)
	f.reconcileUntilPublished(t)
	f.assertOutcomePublishedAndSettled(t)
}

// An apply finishes and its stored check write lands, but GitHub rejects the
// aggregate Check Run write. The bounded re-fold that failure arms lives in
// the pod's memory, so it is held off here the way a restart would lose it. A
// later terminal check reconciliation pass publishes the stored outcome
// through the same aggregate fold, and the pass after that sends GitHub
// nothing.
func TestTerminalCheckReconciliationPublishesAnOutcomeWhoseCheckRunWriteFailed(t *testing.T) {
	f := newTerminalRefreshTimeoutFixture(t, "octocat/terminal-outcome-write-failed", "terminal_outcome_write_failed_db", nil)
	f.handler.participantRefoldDelayOverride = time.Hour
	f.headAnswers.Store(true)
	f.checkRunWritesFail.Store(true)

	f.refresh(t)
	require.Positive(t, f.publishes.Load(), "the refresh reached the Check Run write")
	require.Zero(t, f.published.Load(), "GitHub accepted no Check Run write")
	stored := f.storedCheck(t)
	require.Equal(t, checkStatusCompleted, stored.Status)
	require.NotEmpty(t, stored.OutcomePublishToken, "a failed Check Run write leaves the outcome owed a publish")

	f.checkRunWritesFail.Store(false)
	f.reconcileUntilPublished(t)
	f.assertOutcomePublishedAndSettled(t)
}

// An apply finishes and its terminal refresh publishes the outcome on the
// first try. Terminal check reconciliation has nothing to publish again, so
// its pass sends GitHub nothing.
func TestTerminalCheckRefreshThatPublishesLeavesNothingToReconcile(t *testing.T) {
	f := newTerminalRefreshTimeoutFixture(t, "octocat/terminal-outcome-published", "terminal_outcome_published_db", nil)
	f.headAnswers.Store(true)

	f.refresh(t)
	require.Equal(t, int64(1), f.published.Load(), "the refresh published the outcome")
	f.assertOutcomePublishedAndSettled(t)
}

// An apply finishes and its terminal refresh publishes the outcome, but the
// storage write that records the publish fails. The stored outcome stays owed
// a publish, so terminal check reconciliation finds it again, and the log
// names the check whose record failed.
func TestTerminalCheckRefreshKeepsTheOutcomeOwedWhenRecordingThePublishFails(t *testing.T) {
	f := newTerminalRefreshTimeoutFixture(t, "octocat/terminal-outcome-clear-failed", "terminal_outcome_clear_failed_db",
		func(s storage.Storage) storage.Storage { return &failingOutcomeClearStorage{Storage: s} })
	f.headAnswers.Store(true)

	f.refresh(t)
	require.Equal(t, int64(1), f.published.Load(), "the refresh published the outcome")

	stored := f.storedCheck(t)
	assert.NotEmpty(t, stored.OutcomePublishToken, "the outcome stays owed a publish while its record failed")
	warnings := logRecordsContaining(t, f.logs, "aggregate Check Run published but the stored outcome is still marked unpublished")
	require.Len(t, warnings, 1)
	assert.Equal(t, float64(stored.ID), warnings[0]["check_id"])
	assert.Equal(t, f.apply.ApplyIdentifier, warnings[0]["apply_id"])
	assert.Contains(t, warnings[0]["error"], errOutcomeClearFailed.Error())

	owed, err := f.store.Applies().FindTerminalWithUnpublishedCheck(t.Context(), 0, 0, terminalCheckReconcileBatch)
	require.NoError(t, err)
	var owedIDs []string
	for _, a := range owed {
		owedIDs = append(owedIDs, a.ApplyIdentifier)
	}
	assert.Contains(t, owedIDs, f.apply.ApplyIdentifier, "terminal check reconciliation publishes it again")
}

var errOutcomeClearFailed = errors.New("outcome publish token clear failed")

// failingOutcomeClearStorage fails every write that records a published
// outcome, the way a storage connection that drops after the publish does.
type failingOutcomeClearStorage struct {
	storage.Storage
}

func (s *failingOutcomeClearStorage) Checks() storage.CheckStore {
	return &failingOutcomeClearStore{CheckStore: s.Storage.Checks()}
}

type failingOutcomeClearStore struct {
	storage.CheckStore
}

func (s *failingOutcomeClearStore) ClearOutcomePublishToken(context.Context, *storage.Check, string) (bool, error) {
	return false, errOutcomeClearFailed
}

// reconcileUntilPublished runs terminal check reconciliation until a Check
// Run is published. A pass publishes only a row that has settled past the
// refresh deadline, so the first passes may find nothing yet.
func (f *terminalRefreshTimeoutFixture) reconcileUntilPublished(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(webhookIntegrationPollDeadline)
	for f.published.Load() == 0 {
		require.True(t, time.Now().Before(deadline), "terminal check reconciliation never published the stored outcome")
		f.handler.ReconcileTerminalApplyOutcomes(t.Context())
		if f.published.Load() == 0 {
			time.Sleep(200 * time.Millisecond)
		}
	}
}

// assertOutcomePublishedAndSettled checks that exactly one Check Run carrying
// the apply's success was published, that the stored outcome is no longer
// owed a publish, and that a reconciliation pass then sends GitHub nothing.
func (f *terminalRefreshTimeoutFixture) assertOutcomePublishedAndSettled(t *testing.T) {
	t.Helper()
	assert.Equal(t, int64(1), f.published.Load(), "the outcome is published once")
	got := f.lastPublished.Load()
	require.NotNil(t, got)
	assert.Equal(t, terminalRefreshTimeoutHeadSHA, got.HeadSHA)
	assert.Equal(t, checkStatusCompleted, got.Status)
	assert.Equal(t, checkConclusionSuccess, got.Conclusion, "the Check Run shows the apply's stored success")

	stored := f.storedCheck(t)
	assert.Empty(t, stored.OutcomePublishToken, "a published outcome is not owed again")
	owed, err := f.store.Applies().FindTerminalWithUnpublishedCheck(t.Context(), 0, 0, terminalCheckReconcileBatch)
	require.NoError(t, err)
	for _, a := range owed {
		assert.NotEqual(t, f.apply.ApplyIdentifier, a.ApplyIdentifier, "reconciliation does not find a published outcome")
	}

	before := f.requests.Load()
	f.handler.ReconcileTerminalApplyOutcomes(t.Context())
	assert.Equal(t, before, f.requests.Load(), "a reconciliation pass sends GitHub nothing for a published outcome")
}

// stalledCheckCompletionStorage holds the write that completes a stored check
// until its context ends, the way a storage connection that stops answering
// does.
type stalledCheckCompletionStorage struct {
	storage.Storage
}

func (s *stalledCheckCompletionStorage) Checks() storage.CheckStore {
	return &stalledCheckCompletionStore{CheckStore: s.Storage.Checks()}
}

type stalledCheckCompletionStore struct {
	storage.CheckStore
}

func (s *stalledCheckCompletionStore) CompleteForApply(ctx context.Context, _ *storage.Check, _ *storage.Apply) (bool, error) {
	<-ctx.Done()
	return false, ctx.Err()
}

// terminalRefreshTestDeadline is the refresh deadline the fixture's handler
// runs under. It is far below the guard that fails a refresh that never gives
// up, and long enough for the stored check write that comes before the GitHub
// request to finish on a busy database, so the refresh is cut at the call each
// test stalls and not before it.
const terminalRefreshTestDeadline = time.Second

// terminalRefreshTimeoutFixture is a completed apply that still owns an
// in-progress stored check, on a PR whose head GitHub never answers for until
// headAnswers is set.
type terminalRefreshTimeoutFixture struct {
	handler *Handler
	// store is the real storage, without the wrapper the handler runs on.
	store     storage.Storage
	apply     *storage.Apply
	headReads atomic.Int64
	// publishes counts Check Run writes GitHub was sent, published the ones
	// it accepted, and requests every request it was sent.
	publishes atomic.Int64
	published atomic.Int64
	requests  atomic.Int64
	// headAnswers makes GitHub answer the read of the PR head, and
	// checkRunWritesFail makes it reject Check Run writes.
	headAnswers        atomic.Bool
	checkRunWritesFail atomic.Bool
	lastPublished      atomic.Pointer[checkRunCapture]
	logs               *syncBuffer
}

const (
	terminalRefreshTimeoutPR  = 24
	terminalRefreshTimeoutEnv = "production"
	// terminalRefreshTimeoutHeadSHA is both the commit the apply started on
	// and the PR head, so a publish owes no re-plan.
	terminalRefreshTimeoutHeadSHA = "applysha1"
)

// newTerminalRefreshTimeoutFixture builds the fixture for repo and database.
// wrap, when set, replaces the storage the handler runs on.
func newTerminalRefreshTimeoutFixture(t *testing.T, repo, database string, wrap func(storage.Storage) storage.Storage) *terminalRefreshTimeoutFixture {
	t.Helper()
	ctx := t.Context()

	db, err := sql.Open("block-mysql", e2eSchemabotDSN)
	require.NoError(t, err)
	require.NoError(t, db.PingContext(ctx))
	t.Cleanup(func() { _ = db.Close() })

	clear := func(c context.Context) {
		_, err := db.ExecContext(c, "DELETE FROM checks WHERE repository = ? AND pull_request = ?", repo, terminalRefreshTimeoutPR)
		require.NoError(t, err)
		_, err = db.ExecContext(c, "DELETE FROM applies WHERE repository = ? AND pull_request = ?", repo, terminalRefreshTimeoutPR)
		require.NoError(t, err)
	}
	clear(ctx)
	t.Cleanup(func() { clear(context.WithoutCancel(ctx)) })

	f := &terminalRefreshTimeoutFixture{logs: &syncBuffer{}}
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("handler logs:\n%s", f.logs.String())
		}
	})

	mux := http.NewServeMux()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Reconciliation scans every repository's rows, so only this fixture's
		// repository is counted.
		if strings.HasPrefix(r.URL.Path, "/repos/"+repo+"/") {
			f.requests.Add(1)
		}
		mux.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)

	mux.HandleFunc(fmt.Sprintf("GET /repos/%s/pulls/%d", repo, terminalRefreshTimeoutPR), func(w http.ResponseWriter, r *http.Request) {
		f.headReads.Add(1)
		if !f.headAnswers.Load() {
			<-r.Context().Done()
			return
		}
		_ = json.NewEncoder(w).Encode(gh.PullRequest{
			AuthorAssociation: new("MEMBER"),
			Head:              &gh.PullRequestBranch{Ref: new("feature-branch"), SHA: new(terminalRefreshTimeoutHeadSHA)},
			Base:              &gh.PullRequestBranch{Ref: new("main"), SHA: new("base456"), Repo: &gh.Repository{DefaultBranch: new("main")}},
			User:              &gh.User{Login: new("testuser")},
			State:             new("open"),
		})
	})
	// A fold about to pass first lists the PR's files to confirm no expected
	// result is missing; the PR changes none.
	mux.HandleFunc(fmt.Sprintf("GET /repos/%s/pulls/%d/files", repo, terminalRefreshTimeoutPR), func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode([]any{})
	})
	mux.HandleFunc("POST /repos/"+repo+"/check-runs", func(w http.ResponseWriter, r *http.Request) {
		f.publishes.Add(1)
		if f.checkRunWritesFail.Load() {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		var got checkRunCapture
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		f.lastPublished.Store(&got)
		f.published.Add(1)
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 9001})
	})

	f.store = mysqlstore.New(db)
	handlerStore := f.store
	if wrap != nil {
		handlerStore = wrap(f.store)
	}
	logger := slog.New(slog.NewJSONHandler(f.logs, &slog.HandlerOptions{Level: slog.LevelWarn}))
	svc := api.New(handlerStore, &api.ServerConfig{}, nil, logger)

	ghc := newFakeGitHubClient(t, server.URL)
	factory := &fakeClientFactory{client: ghclient.NewInstallationClient(ghc, logger)}
	f.handler = NewHandler(svc, factory, nil, logger, WithInsecureSkipSignatureVerification())
	f.handler.terminalCheckRefreshTimeoutOverride = terminalRefreshTestDeadline

	f.apply = &storage.Apply{
		ApplyIdentifier: "apply-" + database,
		Database:        database,
		DatabaseType:    "mysql",
		Repository:      repo,
		PullRequest:     terminalRefreshTimeoutPR,
		Environment:     terminalRefreshTimeoutEnv,
		Engine:          storage.EngineSpirit,
		InstallationID:  4242,
		State:           state.Apply.Completed,
	}
	applyID, err := f.store.Applies().Create(ctx, f.apply)
	require.NoError(t, err)
	f.apply.ID = applyID

	require.NoError(t, f.store.Checks().Upsert(ctx, &storage.Check{
		Repository:   repo,
		PullRequest:  terminalRefreshTimeoutPR,
		HeadSHA:      terminalRefreshTimeoutHeadSHA,
		Environment:  terminalRefreshTimeoutEnv,
		DatabaseType: "mysql",
		DatabaseName: database,
		ApplyID:      applyID,
		HasChanges:   true,
		Status:       checkStatusInProgress,
	}))
	return f
}

// refresh runs the terminal refresh for the fixture's apply and fails the test
// if the refresh has not given up well past its deadline.
func (f *terminalRefreshTimeoutFixture) refresh(t *testing.T) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		// The drive-path hooks hand the refresh a context with no deadline. The
		// test's context has none either, and it ends when the test does, so a
		// refresh that never gives up is released before the server closes.
		f.handler.refreshChecksForTerminalApply(t.Context(), f.apply, "test terminal refresh timeout")
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		require.FailNow(t, "terminal refresh did not give up on a call that never answers")
	}
}

// storedCheck reads the apply's stored check from the real storage.
func (f *terminalRefreshTimeoutFixture) storedCheck(t *testing.T) *storage.Check {
	t.Helper()
	stored, err := f.store.Checks().Get(t.Context(), f.apply.Repository, f.apply.PullRequest, f.apply.Environment, f.apply.DatabaseType, f.apply.Database)
	require.NoError(t, err)
	require.NotNil(t, stored, "the fixture's stored check")
	return stored
}
