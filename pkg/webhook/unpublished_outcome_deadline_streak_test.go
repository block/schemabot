package webhook

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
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
// whose GitHub read never answers waits this long. A row that answers, or fails
// fast, goes only to the local test server and must finish well inside it, or
// it would count as a row that reached the deadline.
const streakTestDeadline = 250 * time.Millisecond

// noHangTestDeadline is the refresh deadline of a streak test in which no
// read hangs. A row that waits out the client's retries on a 5xx can then
// never be mistaken for one that reached the deadline, however slow the
// machine running the test is.
const noHangTestDeadline = 10 * time.Second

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

func (s *perPRCheckStore) CompleteForApply(context.Context, *storage.Check, *storage.Apply) (bool, error) {
	return true, nil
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

// inProgressApplyStore also serves the owed applies as terminal applies whose
// stored check state is still in progress.
type inProgressApplyStore struct {
	*pagedApplyStore
}

func (s inProgressApplyStore) FindTerminalWithInProgressCheck(_ context.Context, limit int) ([]*storage.Apply, error) {
	return s.owed[:min(limit, len(s.owed))], nil
}

func (s *streakOutcomeStorage) Applies() storage.ApplyStore {
	return inProgressApplyStore{s.applies}
}

// streakRow is how GitHub treats the read of one owed outcome's pull request.
type streakRow int

const (
	// rowHangs is a read GitHub accepts and never answers.
	rowHangs streakRow = iota
	// rowAnswers is a read GitHub answers, so the outcome publishes.
	rowAnswers
	// rowFails is a read GitHub refuses at once, so the publish fails well
	// before the deadline.
	rowFails
	// rowRateLimited is a read GitHub refuses under the installation's primary
	// rate limit. The reset it names has passed, so the client still sends the
	// next request and the test sees which rows the pass asked about.
	rowRateLimited
	// rowServerError is a read GitHub answers with a 5xx on every attempt, so
	// the publish fails as GitHub unavailable once the client's retries run
	// out, well before the deadline.
	rowServerError
)

// streakFixture is a handler with one owed outcome per entry of rows, applied
// to pull request 1, 2, and so on, with GitHub treating each read as its entry
// says.
type streakFixture struct {
	handler *Handler
	applies *pagedApplyStore
	checks  *perPRCheckStore

	mu   sync.Mutex
	seen map[int]bool
}

func newStreakFixture(t *testing.T, rows []streakRow) *streakFixture {
	t.Helper()
	f := &streakFixture{
		applies: &pagedApplyStore{},
		checks:  &perPRCheckStore{rows: map[int]*storage.Check{}},
		seen:    map[int]bool{},
	}
	for i := range rows {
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
		switch rows[pr-1] {
		case rowHangs:
			<-r.Context().Done()
			return
		case rowFails:
			w.WriteHeader(http.StatusNotFound)
			return
		case rowRateLimited:
			w.Header().Set("X-RateLimit-Remaining", "0")
			w.Header().Set("X-RateLimit-Reset", "1")
			w.WriteHeader(http.StatusForbidden)
			return
		case rowServerError:
			w.WriteHeader(http.StatusBadGateway)
			return
		case rowAnswers:
		}
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"head": map[string]any{"sha": "abc123", "ref": "feature-branch"},
			"base": map[string]any{"sha": "def456", "ref": "main", "repo": map[string]any{"default_branch": "main"}},
			"user": map[string]any{"login": "testuser"},
		}))
	})
	// The fold reads the changed files of a row whose head it read before it
	// publishes; a PR that changes no files expects no result beyond its row.
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/{pr}/files", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode([]map[string]string{}))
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
	return f.passWith(t, t.Context())
}

func (f *streakFixture) passWith(t *testing.T, ctx context.Context) []int {
	t.Helper()
	return f.run(func() { f.handler.reconcileUnpublishedTerminalApplyChecks(ctx) })
}

// inProgressPass runs one in-progress terminal check pass and returns the pull
// requests it asked GitHub about, in order.
func (f *streakFixture) inProgressPass(t *testing.T) []int {
	t.Helper()
	return f.run(func() { f.handler.reconcileTerminalApplyChecksInProgress(t.Context()) })
}

// run runs one pass of a stage and returns the pull requests it asked GitHub
// about, in order.
func (f *streakFixture) run(stage func()) []int {
	f.mu.Lock()
	f.seen = map[int]bool{}
	f.mu.Unlock()
	stage()
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Sorted(maps.Keys(f.seen))
}

// leftOutWarnings sends the handler's logs to a buffer and returns a function
// that reads back the warnings a pass logged for an installation whose rows it
// left out, one line each.
func (f *streakFixture) leftOutWarnings() func() []string {
	var buf bytes.Buffer
	f.handler.logger = slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn}))
	return func() []string {
		var lines []string
		for line := range strings.Lines(buf.String()) {
			if strings.Contains(line, "left out an installation's remaining") {
				lines = append(lines, line)
			}
		}
		return lines
	}
}

// GitHub accepts the request for each owed outcome's pull request head and
// never answers, and more outcomes are owed than the streak limit. A pass
// publishes only the streak limit's worth of rows before it stops, so the inbox
// sweeps behind it are not held for a deadline per row. The next pass starts at
// the first row the previous one left out, and once it has been through the
// last row the pass after that starts over.
func TestUnpublishedOutcomePassStopsWhenGitHubNeverAnswers(t *testing.T) {
	f := newStreakFixture(t, []streakRow{rowHangs, rowHangs, rowHangs, rowHangs, rowHangs})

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
	f := newStreakFixture(t, []streakRow{rowHangs, rowHangs, rowAnswers, rowHangs, rowHangs, rowHangs, rowHangs})

	assert.Equal(t, []int{1, 2, 3, 4, 5, 6}, f.pass(t), "the published row resets the streak, so the pass stops only after row 6")
	assert.Equal(t, []int{3}, f.checks.cleared, "the row GitHub answered is no longer owed")
	assert.Equal(t, []int{7}, f.pass(t), "the next pass starts at the row after the last one attempted")
	assert.Equal(t, []int64{0, 6}, f.applies.cursors)
}

// Two installations owe outcomes in one page. GitHub never answers for the
// first and answers for the second. Once the first installation's rows reach
// the streak limit the pass skips its remaining row and still publishes the
// second installation's rows behind it. The pass warns once for the first
// installation, counting the rows it left out, and the next pass starts at the
// first of them.
func TestUnpublishedOutcomePassSkipsOnlyTheInstallationThatStopsAnswering(t *testing.T) {
	f := newStreakFixture(t, []streakRow{rowHangs, rowHangs, rowHangs, rowAnswers, rowHangs, rowAnswers, rowHangs})
	for i, installationID := range []int64{1, 1, 1, 2, 1, 2, 1} {
		f.applies.owed[i].InstallationID = installationID
	}
	leftOut := f.leftOutWarnings()

	assert.Equal(t, []int{1, 2, 3, 4, 6}, f.pass(t), "the pass skips installation 1's rows 5 and 7 and publishes installation 2's row 6 between them")
	assert.Equal(t, []int{4, 6}, f.checks.cleared, "installation 2's rows are published in the same pass")
	warns := leftOut()
	require.Len(t, warns, 1, "one warning for the one installation left out")
	assert.Contains(t, warns[0], "apply_id=apply-streak-5", "the warning names the first row left out")
	assert.Contains(t, warns[0], "installation_id=1")
	assert.Contains(t, warns[0], "skipped=2")
	assert.Equal(t, []int{5, 6, 7}, f.pass(t), "the next pass starts at the first row the last one skipped")
	assert.Equal(t, []int64{0, 4}, f.applies.cursors)
}

// A row that fails fast, rather than reaching its deadline, also ends the run
// of rows that reached it. The failed row stays owed, and the pass stops only
// after the streak limit's worth of deadline rows in a row.
func TestUnpublishedOutcomePassStreakResetsWhenARowFailsFast(t *testing.T) {
	f := newStreakFixture(t, []streakRow{rowHangs, rowHangs, rowFails, rowHangs, rowHangs, rowHangs, rowHangs})

	assert.Equal(t, []int{1, 2, 3, 4, 5, 6}, f.pass(t), "the failed row resets the streak, so the pass stops only after row 6")
	assert.Empty(t, f.checks.cleared, "the failed row stays owed like the rows that reached the deadline")
	assert.Equal(t, []int64{0}, f.applies.cursors)
}

// The streak limit's worth of deadline rows ends on the last row of a short
// page. The pass has nothing left to stop before, so it ends as any short page
// does, warns about no rows left out, and the next pass starts over from the
// first row.
func TestUnpublishedOutcomePassStreakOnTheLastRowEndsThePassNormally(t *testing.T) {
	f := newStreakFixture(t, []streakRow{rowHangs, rowHangs, rowHangs})
	leftOut := f.leftOutWarnings()

	assert.Equal(t, []int{1, 2, 3}, f.pass(t))
	assert.Empty(t, leftOut(), "no row was left out, so the pass reports none")
	assert.Equal(t, []int{1, 2, 3}, f.pass(t), "a short page resets the cursor, so the next pass starts over")
	assert.Equal(t, []int64{0, 0}, f.applies.cursors)
	assert.Empty(t, f.checks.cleared)
}

// installations gives the owed outcomes, in order, to the installations named.
func (f *streakFixture) installations(ids ...int64) {
	for i, id := range ids {
		f.applies.owed[i].InstallationID = id
	}
}

// GitHub refuses installation 1's first publish under its primary rate limit.
// Every further request for that installation this pass would be refused the
// same way, so the pass asks GitHub nothing more for it and still publishes
// installation 2's rows. It warns once, naming the rate limit, and the next
// pass starts at the first row it left out.
func TestUnpublishedOutcomePassSkipsAnInstallationGitHubRateLimits(t *testing.T) {
	f := newStreakFixture(t, []streakRow{rowRateLimited, rowAnswers, rowRateLimited, rowAnswers, rowRateLimited})
	f.installations(1, 2, 1, 2, 1)
	f.handler.terminalCheckRefreshTimeoutOverride = noHangTestDeadline
	leftOut := f.leftOutWarnings()

	assert.Equal(t, []int{1, 2, 4}, f.pass(t), "after the rate limit on row 1 the pass skips installation 1's rows 3 and 5")
	assert.Equal(t, []int{2, 4}, f.checks.cleared, "installation 2's rows are published in the same pass")
	warns := leftOut()
	require.Len(t, warns, 1, "one warning for the one installation left out")
	assert.Contains(t, warns[0], "reason=rate_limited")
	assert.Contains(t, warns[0], "consecutive_failures=1")
	assert.Contains(t, warns[0], "apply_id=apply-streak-3", "the warning names the first row left out")
	assert.Contains(t, warns[0], "skipped=2")
	assert.Equal(t, int64(2), f.handler.unpublishedOutcomeCursor.Load(), "the cursor sits just before the first row left out")
	assert.Equal(t, []int{3, 4}, f.pass(t), "the next pass starts at row 3, and its rate limit skips row 5 again")
	assert.Equal(t, []int64{0, 2}, f.applies.cursors)
}

// GitHub answers installation 1's reads with a 5xx. Each one fails only after
// the client's retries, so once the streak limit's worth fail in a row the
// pass skips the installation's remaining rows and still publishes
// installation 2's row behind them.
func TestUnpublishedOutcomePassSkipsAnInstallationAfterConsecutiveServerErrors(t *testing.T) {
	f := newStreakFixture(t, []streakRow{rowServerError, rowServerError, rowServerError, rowServerError, rowServerError, rowAnswers})
	f.installations(1, 1, 1, 1, 1, 2)
	f.handler.terminalCheckRefreshTimeoutOverride = noHangTestDeadline
	leftOut := f.leftOutWarnings()

	assert.Equal(t, []int{1, 2, 3, 6}, f.pass(t), "the pass skips installation 1's rows 4 and 5 after three server errors")
	assert.Equal(t, []int{6}, f.checks.cleared)
	warns := leftOut()
	require.Len(t, warns, 1)
	assert.Contains(t, warns[0], "reason=github_unavailable")
	assert.Contains(t, warns[0], "consecutive_failures=3")
	assert.Contains(t, warns[0], "apply_id=apply-streak-4")
	assert.Contains(t, warns[0], "skipped=2")
	assert.Equal(t, int64(3), f.handler.unpublishedOutcomeCursor.Load(), "the cursor sits just before the first row left out")
}

// A row GitHub answers between server errors ends their run, so the pass goes
// on past it and stops only after the streak limit's worth in a row.
func TestUnpublishedOutcomePassServerErrorStreakResetsWhenARowPublishes(t *testing.T) {
	f := newStreakFixture(t, []streakRow{rowServerError, rowServerError, rowAnswers, rowServerError, rowServerError, rowServerError, rowServerError})
	f.handler.terminalCheckRefreshTimeoutOverride = noHangTestDeadline
	leftOut := f.leftOutWarnings()

	assert.Equal(t, []int{1, 2, 3, 4, 5, 6}, f.pass(t), "the published row resets the streak, so the pass stops only after row 6")
	assert.Equal(t, []int{3}, f.checks.cleared)
	warns := leftOut()
	require.Len(t, warns, 1)
	assert.Contains(t, warns[0], "apply_id=apply-streak-7")
	assert.Contains(t, warns[0], "skipped=1")
}

// The in-progress stage stops on a rate limit the same way: it completes the
// stored check state of installation 1's remaining row without asking GitHub,
// and still refreshes installation 2's row.
func TestInProgressCheckPassSkipsAnInstallationGitHubRateLimits(t *testing.T) {
	f := newStreakFixture(t, []streakRow{rowRateLimited, rowAnswers, rowRateLimited})
	f.installations(1, 2, 1)
	f.handler.terminalCheckRefreshTimeoutOverride = noHangTestDeadline
	w := newInProgressWorld(f, nil)
	leftOut := f.leftOutWarnings()

	assert.Equal(t, []int{1, 2}, f.inProgressPass(t), "the pass asks GitHub nothing for installation 1's row 3")
	assert.True(t, w.done[3], "the row whose publish was left out still has its stored check state completed")
	warns := leftOut()
	require.Len(t, warns, 1)
	assert.Contains(t, warns[0], "reason=rate_limited")
	assert.Contains(t, warns[0], "apply_id=apply-streak-3")
}

// Terminal applies of two installations still hold their stored check state
// in progress. GitHub never answers for the first installation and refuses the
// second's reads at once. Once the first installation's refreshes reach the
// streak limit, the in-progress stage leaves out the publish of its remaining
// rows and still refreshes the second installation's rows behind them, warning
// once for the installation it left out. It still completes the stored check
// state of the rows it left out, so in storage that drops a completed row from
// the in-progress read, the next pass has no row left to read.
func TestInProgressCheckPassSkipsOnlyTheInstallationThatStopsAnswering(t *testing.T) {
	f := newStreakFixture(t, []streakRow{rowHangs, rowHangs, rowHangs, rowHangs, rowFails, rowHangs, rowFails})
	for i, installationID := range []int64{1, 1, 1, 1, 2, 1, 2} {
		f.applies.owed[i].InstallationID = installationID
	}
	w := newInProgressWorld(f, nil)
	leftOut := f.leftOutWarnings()

	assert.Equal(t, []int{1, 2, 3, 5, 7}, f.inProgressPass(t), "the pass asks GitHub nothing for installation 1's rows 4 and 6 and refreshes installation 2's rows 5 and 7")
	assert.True(t, w.done[4] && w.done[6], "the rows whose publish was left out still have their stored check state completed")
	warns := leftOut()
	require.Len(t, warns, 1, "one warning for the one installation left out")
	assert.Contains(t, warns[0], "remaining Check Run publishes")
	assert.Contains(t, warns[0], "apply_id=apply-streak-4", "the warning names the first row left out")
	assert.Contains(t, warns[0], "installation_id=1")
	assert.Contains(t, warns[0], "skipped=2")
	assert.Empty(t, f.inProgressPass(t), "every row's stored check state was completed, so the next pass reads none")
}

// Three rows' stored check writes never land and each waits out the refresh
// deadline on every pass, so their installation reaches the streak limit every
// pass. The fourth row's write is healthy. The stage still writes the stored
// check state of the row whose publish it leaves out, so that row converges
// (MG-10) rather than waiting behind the three that never do.
func TestInProgressCheckPassStoredWriteHangDoesNotStarveLaterRows(t *testing.T) {
	f := newStreakFixture(t, []streakRow{rowFails, rowFails, rowFails, rowFails})
	w := newInProgressWorld(f, map[int]bool{1: true, 2: true, 3: true})
	for range 3 {
		f.inProgressPass(t)
	}
	assert.True(t, w.done[4], "row 4's stored check write is healthy and must land")
}

// One installation that stops answering owns the 150 newest rows, more than
// one batch holds, and a second installation owns the row behind them. Rows
// whose publish the stage leaves out still leave the in-progress read once
// their stored check state is written, so the second installation's row is
// reached on the next pass.
func TestInProgressCheckPassReachesAnotherInstallationBehindTheBatch(t *testing.T) {
	rows := make([]streakRow, 151)
	rows[150] = rowFails
	f := newStreakFixture(t, rows)
	f.applies.owed[150].InstallationID = 2
	w := newInProgressWorld(f, nil)
	passes := 0
	for !w.done[151] && passes < 40 {
		f.inProgressPass(t)
		passes++
	}
	assert.Equal(t, 2, passes, "passes before the second installation's row is completed")
}

// inProgressWorld models real storage: a row leaves the in-progress read once
// its stored check write lands. Writes for the pull requests in hangWrite never
// land and return only when the write's context ends.
type inProgressWorld struct {
	*perPRCheckStore
	applies   *pagedApplyStore
	hangWrite map[int]bool
	wmu       sync.Mutex
	done      map[int]bool
}

func (w *inProgressWorld) CompleteForApply(ctx context.Context, c *storage.Check, _ *storage.Apply) (bool, error) {
	if w.hangWrite[c.PullRequest] {
		<-ctx.Done()
		return false, ctx.Err()
	}
	w.wmu.Lock()
	defer w.wmu.Unlock()
	w.done[c.PullRequest] = true
	return true, nil
}

// inProgressWorldApplies reads the in-progress rows whose stored check write
// has not landed, as the real query's status filter does.
type inProgressWorldApplies struct {
	*pagedApplyStore
	w *inProgressWorld
}

func (p inProgressWorldApplies) FindTerminalWithInProgressCheck(_ context.Context, limit int) ([]*storage.Apply, error) {
	p.w.wmu.Lock()
	defer p.w.wmu.Unlock()
	var out []*storage.Apply
	for _, a := range p.owed {
		if !p.w.done[a.PullRequest] && len(out) < limit {
			out = append(out, a)
		}
	}
	return out, nil
}

type inProgressWorldStorage struct {
	*streakOutcomeStorage
	w *inProgressWorld
}

func (s inProgressWorldStorage) Applies() storage.ApplyStore {
	return inProgressWorldApplies{s.applies, s.w}
}

func (s inProgressWorldStorage) Checks() storage.CheckStore { return s.w }

func newInProgressWorld(f *streakFixture, hangWrite map[int]bool) *inProgressWorld {
	w := &inProgressWorld{perPRCheckStore: f.checks, applies: f.applies, hangWrite: hangWrite, done: map[int]bool{}}
	base := &streakOutcomeStorage{pagedStorage: pagedStorage{applies: f.applies}, checks: f.checks}
	f.handler.service = api.New(inProgressWorldStorage{base, w}, nonAggregateConfig(), nil, testLogger())
	return w
}

// The caller ends the pass, as a shutdown does. Each row's publish ends
// because of the caller rather than the refresh deadline, so none counts
// toward the streak: the pass does not park the cursor as if GitHub had
// stopped answering, and every row stays owed.
func TestUnpublishedOutcomePassCancelledByTheCallerIsNotAStreak(t *testing.T) {
	f := newStreakFixture(t, []streakRow{rowHangs, rowHangs, rowHangs, rowHangs})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	f.passWith(t, ctx)
	assert.Equal(t, []int64{0}, f.applies.cursors)
	assert.Zero(t, f.handler.unpublishedOutcomeCursor.Load(), "the short page resets the cursor; a stop would have parked it at row 3")
	assert.Empty(t, f.checks.cleared)
}
