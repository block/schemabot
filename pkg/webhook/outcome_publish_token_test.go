package webhook

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	gh "github.com/google/go-github/v93/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// outcomeTokenCheckStore holds one apply's completed per-database row, which
// still owes its outcome a publish, and optionally the PR's stored aggregate.
// It records every token the handler clears.
type outcomeTokenCheckStore struct {
	storage.CheckStore
	row       *storage.Check
	aggregate *storage.Check
	cleared   []string
}

func (s *outcomeTokenCheckStore) Get(_ context.Context, _ string, _ int, _, dbType, _ string) (*storage.Check, error) {
	if dbType == aggregateSentinel {
		return s.aggregate, nil
	}
	return s.row, nil
}

func (s *outcomeTokenCheckStore) GetByPR(context.Context, string, int) ([]*storage.Check, error) {
	checks := []*storage.Check{s.row}
	if s.aggregate != nil {
		checks = append(checks, s.aggregate)
	}
	return checks, nil
}

func (s *outcomeTokenCheckStore) Upsert(context.Context, *storage.Check) error {
	return nil
}

func (s *outcomeTokenCheckStore) ClearOutcomePublishToken(_ context.Context, _ *storage.Check, token string) (bool, error) {
	s.cleared = append(s.cleared, token)
	return true, nil
}

const outcomeTokenTestToken = "outcome-token-1"

// newOutcomeTokenFixture returns a handler on cfg whose storage holds a
// completed apply's row in environment, still owing its outcome a publish,
// and counts the Check Run writes GitHub is sent.
func newOutcomeTokenFixture(t *testing.T, cfg *api.ServerConfig, environment string) (*Handler, *http.ServeMux, *outcomeTokenCheckStore, *storage.Apply, *atomic.Int64) {
	t.Helper()
	apply := &storage.Apply{
		ID: 7, ApplyIdentifier: "apply-outcome-token", Database: "orders", DatabaseType: storage.DatabaseTypeMySQL,
		Repository: "octocat/hello-world", PullRequest: 1, Environment: environment,
		InstallationID: 1, State: state.Apply.Completed,
	}
	store := &outcomeTokenCheckStore{row: &storage.Check{
		ID: 11, Repository: apply.Repository, PullRequest: apply.PullRequest, HeadSHA: "abc123",
		Environment: environment, DatabaseType: apply.DatabaseType, DatabaseName: apply.Database,
		ApplyID: apply.ID, Status: checkStatusCompleted, Conclusion: checkConclusionSuccess,
		OutcomePublishToken: outcomeTokenTestToken,
	}}
	h, mux, _ := newFoldHandler(t, cfg, store)
	writes := &atomic.Int64{}
	mux.HandleFunc("POST /repos/octocat/hello-world/check-runs", func(w http.ResponseWriter, _ *http.Request) {
		writes.Add(1)
		w.WriteHeader(http.StatusCreated)
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"id": 555}))
	})
	return h, mux, store, apply, writes
}

func (h *Handler) publishOutcomeForTest(t *testing.T, a *storage.Apply) {
	t.Helper()
	_, _, published, _, _ := h.publishApplyAggregate(t.Context(), a, applyCheckLogFields(a, "test outcome publish token"), false)
	require.True(t, published, "the fold ran")
}

// A completed apply's stored outcome stays owed a publish until the aggregate
// Check Run that gates its environment is written, or until SchemaBot is known
// to gate nothing on the PR. A fold that writes nothing for it, because a
// stored guard block holds the aggregate or the PR head moved while it ran,
// leaves the outcome owed, so terminal check reconciliation publishes it
// again.
func TestApplyOutcomePublishTokenClearsOnlyWhenTheCheckRunShowsIt(t *testing.T) {
	t.Run("a fold that writes the aggregate clears the token", func(t *testing.T) {
		h, mux, store, apply, writes := newOutcomeTokenFixture(t, nonAggregateConfig(), "staging")
		serveHeadSHA(t, mux, "abc123")
		servePRWithoutSchemaFiles(t, mux)

		h.publishOutcomeForTest(t, apply)

		assert.Equal(t, int64(1), writes.Load(), "the aggregate Check Run is written")
		assert.Equal(t, []string{outcomeTokenTestToken}, store.cleared)
	})

	t.Run("a stored guard block keeps the token", func(t *testing.T) {
		h, mux, store, apply, writes := newOutcomeTokenFixture(t, nonAggregateConfig(), "staging")
		serveHeadSHA(t, mux, "abc123")
		store.aggregate = &storage.Check{
			ID: 12, Repository: apply.Repository, PullRequest: apply.PullRequest, HeadSHA: "abc123",
			Environment: aggregateSentinel, DatabaseType: aggregateSentinel, DatabaseName: aggregateSentinel,
			CheckRunID: 99, Status: checkStatusCompleted, Conclusion: checkConclusionFailure,
			BlockingReason: "config_discovery_failed",
		}

		h.publishOutcomeForTest(t, apply)

		assert.Zero(t, writes.Load(), "the guard block holds the aggregate Check Run")
		assert.Empty(t, store.cleared, "the outcome is still owed a publish")
	})

	t.Run("a fold stopped on a moved head keeps the token", func(t *testing.T) {
		cfg := &api.ServerConfig{SkipUnrequiredBranches: true, AllowedEnvironments: []string{"sandbox"}, Repos: map[string]api.RepoConfig{"octocat/hello-world": {}}}
		h, mux, store, apply, writes := newOutcomeTokenFixture(t, cfg, "sandbox")
		logs := &syncBuffer{}
		h.logger = slog.New(slog.NewJSONHandler(logs, nil))
		// The re-fold the stop arms is held off past the end of the test.
		h.participantRefoldDelayOverride = time.Hour
		var reads atomic.Int64
		mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
			head := "abc123"
			if reads.Add(1) >= 2 {
				head = "newsha"
			}
			require.NoError(t, json.NewEncoder(w).Encode(gh.PullRequest{
				AuthorAssociation: new("MEMBER"),
				Head:              &gh.PullRequestBranch{SHA: new(head)},
				Base:              &gh.PullRequestBranch{Ref: new("main"), SHA: new("def456"), Repo: &gh.Repository{DefaultBranch: new("main")}},
				State:             new("open"),
			}))
		})
		serveAggregateScopeInputs(t, mux, []string{"README.md"}, "")
		serveUnrequiredTarget(t, mux)

		h.publishOutcomeForTest(t, apply)

		assert.Zero(t, writes.Load(), "nothing is published on a head that is no longer current")
		assert.Empty(t, store.cleared, "the outcome is still owed a publish")
		assert.Contains(t, logs.String(), "aggregate fold stopped because the PR head moved during discovery", "the fold stopped with no error and asked for a re-fold")
	})

	t.Run("checks off for the repository clears the token", func(t *testing.T) {
		checksOff := false
		cfg := &api.ServerConfig{Repos: map[string]api.RepoConfig{"octocat/hello-world": {EnableChecks: &checksOff}}}
		h, mux, store, apply, writes := newOutcomeTokenFixture(t, cfg, "staging")
		serveHeadSHA(t, mux, "abc123")

		h.publishOutcomeForTest(t, apply)

		assert.Zero(t, writes.Load())
		assert.Equal(t, []string{outcomeTokenTestToken}, store.cleared, "no fold will ever publish on a repository that gates nothing")
	})
}

// pagedApplyStore serves owed outcomes in apply ID order after the cursor it
// is given, like the real store, and records the cursor of every call.
type pagedApplyStore struct {
	emptyApplyStore
	owed    []*storage.Apply
	cursors []int64
}

func (s *pagedApplyStore) FindTerminalWithUnpublishedCheck(_ context.Context, _ time.Duration, afterApplyID int64, limit int) ([]*storage.Apply, error) {
	s.cursors = append(s.cursors, afterApplyID)
	var page []*storage.Apply
	for _, a := range s.owed {
		if a.ID > afterApplyID && len(page) < limit {
			page = append(page, a)
		}
	}
	return page, nil
}

type pagedStorage struct {
	emptyStorage
	applies *pagedApplyStore
}

func (s *pagedStorage) Applies() storage.ApplyStore {
	return s.applies
}

// More outcomes are owed than one pass publishes, and every publish fails, so
// nothing about the rows changes between passes. Each pass still takes the
// page after the one before it, and after a short page the next pass starts
// from the first, so every owed outcome gets its turn.
func TestUnpublishedTerminalCheckReconciliationRotatesThroughOwedOutcomes(t *testing.T) {
	applies := &pagedApplyStore{}
	for id := int64(1); id <= terminalCheckReconcileBatch+1; id++ {
		applies.owed = append(applies.owed, &storage.Apply{
			ID: id, ApplyIdentifier: "apply-owed", Repository: "octocat/hello-world", PullRequest: 1,
			Environment: "staging", DatabaseType: storage.DatabaseTypeMySQL, Database: "orders",
			InstallationID: 1, State: state.Apply.Completed,
		})
	}
	// With no GitHub client the publish fails before any request.
	logger := slog.New(slog.DiscardHandler)
	h := &Handler{
		service: api.New(&pagedStorage{applies: applies}, nonAggregateConfig(), nil, logger),
		logger:  logger,
	}

	for range 3 {
		h.reconcileUnpublishedTerminalApplyChecks(t.Context())
	}

	assert.Equal(t, []int64{0, terminalCheckReconcileBatch, 0}, applies.cursors,
		"the second pass reads past the first full page, and the third starts over after the short page")
}
