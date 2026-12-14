package webhook

import (
	"context"
	"encoding/json"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// streakTestDeadline is the refresh deadline the streak tests run under. A row
// whose GitHub read never answers waits this long, and a row that does answer
// finishes well inside it.
const streakTestDeadline = 250 * time.Millisecond

// perPRCheckStore holds one completed stored check per pull request number and
// records the pull requests whose owed outcome was cleared.
type perPRCheckStore struct {
	storage.CheckStore
	rows    map[int]*storage.Check
	mu      sync.Mutex
	cleared []int
}

func (s *perPRCheckStore) Get(_ context.Context, _ string, pr int, _, _, _ string) (*storage.Check, error) {
	return s.rows[pr], nil
}

func (s *perPRCheckStore) GetByPR(_ context.Context, _ string, pr int) ([]*storage.Check, error) {
	return []*storage.Check{s.rows[pr]}, nil
}

func (s *perPRCheckStore) Upsert(context.Context, *storage.Check) error {
	return nil
}

func (s *perPRCheckStore) ClearOutcomePublishToken(_ context.Context, check *storage.Check, _ string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cleared = append(s.cleared, check.PullRequest)
	return true, nil
}

// streakOutcomeStorage serves the owed applies in pages and the stored checks
// from perPRCheckStore.
type streakOutcomeStorage struct {
	pagedStorage
	checks storage.CheckStore
}

func (s *streakOutcomeStorage) Checks() storage.CheckStore {
	return s.checks
}

// streakFixture is a handler with one owed outcome per entry of hangs, applied
// to pull request 1, 2, and so on. GitHub never answers the read of the head
// of a pull request whose entry is true, and answers every other one.
type streakFixture struct {
	handler *Handler
	applies *pagedApplyStore
	checks  *perPRCheckStore

	mu   sync.Mutex
	seen map[int]bool
}

func newStreakFixture(t *testing.T, hangs []bool) *streakFixture {
	t.Helper()
	f := &streakFixture{
		applies: &pagedApplyStore{},
		checks:  &perPRCheckStore{rows: map[int]*storage.Check{}},
		seen:    map[int]bool{},
	}
	for i := range hangs {
		pr := i + 1
		apply := &storage.Apply{
			ID: int64(pr), ApplyIdentifier: "apply-streak-" + strconv.Itoa(pr), Database: "orders",
			DatabaseType: storage.DatabaseTypeMySQL, Repository: "octocat/hello-world", PullRequest: pr,
			Environment: "staging", InstallationID: 1, State: state.Apply.Completed,
		}
		f.applies.owed = append(f.applies.owed, apply)
		f.checks.rows[pr] = &storage.Check{
			ID: int64(100 + pr), Repository: apply.Repository, PullRequest: pr, HeadSHA: "abc123",
			Environment: apply.Environment, DatabaseType: apply.DatabaseType, DatabaseName: apply.Database,
			ApplyID: apply.ID, Status: checkStatusCompleted, Conclusion: checkConclusionSuccess,
			OutcomePublishToken: outcomeTokenTestToken,
		}
	}

	h, mux, _ := newFoldHandler(t, nonAggregateConfig(), f.checks)
	h.service = api.New(&streakOutcomeStorage{pagedStorage: pagedStorage{applies: f.applies}, checks: f.checks}, nonAggregateConfig(), nil, testLogger())
	h.terminalCheckRefreshTimeoutOverride = streakTestDeadline
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/{pr}", func(w http.ResponseWriter, r *http.Request) {
		pr, err := strconv.Atoi(r.PathValue("pr"))
		require.NoError(t, err)
		f.mu.Lock()
		f.seen[pr] = true
		f.mu.Unlock()
		if hangs[pr-1] {
			<-r.Context().Done()
			return
		}
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"head": map[string]any{"sha": "abc123", "ref": "feature-branch"},
			"base": map[string]any{"sha": "def456", "ref": "main", "repo": map[string]any{"default_branch": "main"}},
			"user": map[string]any{"login": "testuser"},
		}))
	})
	mux.HandleFunc("POST /repos/octocat/hello-world/check-runs", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusCreated)
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"id": 555}))
	})
	f.handler = h
	return f
}

// pass runs one unpublished-outcome pass and returns the pull requests it asked
// GitHub about, in order.
func (f *streakFixture) pass(t *testing.T) []int {
	t.Helper()
	f.mu.Lock()
	f.seen = map[int]bool{}
	f.mu.Unlock()
	f.handler.reconcileUnpublishedTerminalApplyChecks(t.Context())
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Sorted(maps.Keys(f.seen))
}

// GitHub accepts the request for each owed outcome's pull request head and
// never answers, and more outcomes are owed than the streak limit. A pass
// publishes only the streak limit's worth of rows before it stops, so the inbox
// sweeps behind it are not held for a deadline per row. The next pass starts at
// the first row the previous one left out, and once it has been through the
// last row the pass after that starts over.
func TestUnpublishedOutcomePassStopsWhenGitHubNeverAnswers(t *testing.T) {
	f := newStreakFixture(t, []bool{true, true, true, true, true})

	assert.Equal(t, []int{1, 2, 3}, f.pass(t), "the pass stops after the streak limit's worth of rows")
	assert.Equal(t, []int{4, 5}, f.pass(t), "the next pass starts at the first row the last one left out")
	assert.Equal(t, []int{1, 2, 3}, f.pass(t), "after the last row the pass starts over")
	assert.Equal(t, []int64{0, 3, 0}, f.applies.cursors)
	assert.Empty(t, f.checks.cleared, "no outcome was published, so every one stays owed")
}

// A row that GitHub answers between two rows that it does not answer ends the
// run of rows that reached their deadline, so the pass goes on past it. The
// stop comes only after the streak limit's worth of such rows in a row.
func TestUnpublishedOutcomePassStreakResetsWhenARowPublishes(t *testing.T) {
	f := newStreakFixture(t, []bool{true, true, false, true, true, true, true})

	assert.Equal(t, []int{1, 2, 3, 4, 5, 6}, f.pass(t), "the published row resets the streak, so the pass stops only after row 6")
	assert.Equal(t, []int{3}, f.checks.cleared, "the row GitHub answered is no longer owed")
	assert.Equal(t, []int{7}, f.pass(t), "the next pass starts at the row after the last one attempted")
	assert.Equal(t, []int64{0, 6}, f.applies.cursors)
}

// Two installations owe outcomes in one page. GitHub never answers for the
// first and answers for the second. Once the first installation's rows reach
// the streak limit the pass skips its remaining row and still publishes the
// second installation's rows behind it. The next pass starts at the row it
// skipped.
func TestUnpublishedOutcomePassSkipsOnlyTheInstallationThatStopsAnswering(t *testing.T) {
	f := newStreakFixture(t, []bool{true, true, true, false, true, false})
	for i, installationID := range []int64{1, 1, 1, 2, 1, 2} {
		f.applies.owed[i].InstallationID = installationID
	}

	assert.Equal(t, []int{1, 2, 3, 4, 6}, f.pass(t), "the pass skips installation 1's row 5 and publishes installation 2's row 6 behind it")
	assert.Equal(t, []int{4, 6}, f.checks.cleared, "installation 2's rows are published in the same pass")
	assert.Equal(t, []int{5, 6}, f.pass(t), "the next pass starts at the row the last one skipped")
	assert.Equal(t, []int64{0, 4}, f.applies.cursors)
}
