//go:build integration

package webhook

import (
	"cmp"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	gh "github.com/google/go-github/v86/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/storage"
)

// gitHubRequestLog records every request the fake GitHub serves, so a test
// can price a code path in requests.
type gitHubRequestLog struct {
	mu    sync.Mutex
	paths []string
}

func (l *gitHubRequestLog) wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		l.mu.Lock()
		l.paths = append(l.paths, r.Method+" "+r.URL.Path)
		l.mu.Unlock()
		next.ServeHTTP(w, r)
	})
}

// take returns the requests recorded since the last call and forgets them.
func (l *gitHubRequestLog) take() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	taken := l.paths
	l.paths = nil
	return taken
}

// pullRequestsTouched counts the requests each PR number's endpoints received.
func pullRequestsTouched(paths []string) map[int]int {
	const prefix = "/repos/octocat/hello-world/pulls/"
	touched := map[int]int{}
	for _, p := range paths {
		_, path, _ := strings.Cut(p, " ")
		rest, ok := strings.CutPrefix(path, prefix)
		if !ok {
			continue
		}
		number, _, _ := strings.Cut(rest, "/")
		n, err := strconv.Atoi(number)
		if err != nil {
			continue
		}
		touched[n]++
	}
	return touched
}

// servePullRequestsAsPR1 answers every PR number's reads with PR 1's fixture,
// so a test can seed many sibling PRs without a fixture for each.
func servePullRequestsAsPR1(mux *http.ServeMux) {
	rewrite := func(suffix string) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			r2 := r.Clone(r.Context())
			r2.URL.Path = "/repos/octocat/hello-world/pulls/1" + suffix
			mux.ServeHTTP(w, r2)
		}
	}
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/{n}", rewrite(""))
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/{n}/files", rewrite("/files"))
}

// TestE2EMergeGateGitHubRequestsDoNotGrowWithAppliesTimesSiblings prices the
// merge gate fan-out in GitHub requests on a database with more open PRs than
// one apply re-plans. Twenty-two sibling PRs hold passing checks and three
// hold checks that already block (pending schema changes). Triage reads each
// sibling's files once per PR head to confirm it changes the database, so a
// PR that leaves the database alone keeps its state, then every apply
// re-plans at most ten siblings. The first apply re-plans the ten most
// recently updated passing siblings and blocks the other fifteen. Each of the
// three already blocking ones costs its triage plus one Check Run update,
// since a blocking row in storage does not prove the Check Run blocks. A
// later apply raises a deferred sibling's block in storage alone. The default
// branch does not move between applies, so
// every later apply answers each unchanged head from the cache after one
// lookup of the branch tip, gives its slots to the ten most recently updated
// siblings, and sends nothing for a deferred sibling left without a slot. The
// fan-out's cost therefore stays bounded per apply, never applies times open
// PRs.
func TestE2EMergeGateGitHubRequestsDoNotGrowWithAppliesTimesSiblings(t *testing.T) {
	clearMergeGateRequests(t)
	dbName := "webhook_mergegate_cost"
	svc := setupE2EService(t, dbName)

	requests := &gitHubRequestLog{}
	mux := http.NewServeMux()
	server := httptest.NewServer(requests.wrap(mux))
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	schemaFiles := map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}
	fake := setupFakeGitHubForPlan(t, mux, schemaFiles, schemabotConfig, dbName)
	servePullRequestsAsPR1(mux)
	// The fake GitHub reports each Check Run write on a small buffered
	// channel. This test counts requests instead, so it discards those
	// reports to keep the writes from blocking.
	go func() {
		for {
			select {
			case <-fake.checkRuns:
			case <-t.Context().Done():
				return
			}
		}
	}()

	h := newE2EHandler(t, svc, client)

	// Seeded oldest first: rows tie on updated_at within a second and then
	// order by id, so the last seeded is the most recently active.
	blockingPRs := []int{101, 102, 103}
	for _, pr := range blockingPRs {
		seedRefreshTargetCheck(t, svc, pr, "staging", dbName,
			checkStatusCompleted, checkConclusionActionRequired, "1 table created")
	}
	var passingPRs []int
	for pr := 1; pr <= 22; pr++ {
		seedRefreshTargetCheck(t, svc, pr, "staging", dbName,
			checkStatusCompleted, checkConclusionSuccess, "no changes")
		passingPRs = append(passingPRs, pr)
	}
	allPRs := append(append([]int{}, blockingPRs...), passingPRs...)
	requests.take()

	drain := func(applyID int64) []string {
		t.Helper()
		identifier := fmt.Sprintf("apply_mergegate_cost_%d_%d", applyID, time.Now().UnixNano())
		recordRefreshRequest(t, svc, &storage.MergeGateRequest{
			ApplyID:         applyID,
			ApplyIdentifier: identifier,
			Environment:     "staging",
			DatabaseType:    "mysql",
			DatabaseName:    dbName,
			RequestedBy:     "cli:tester@host",
		})
		h.drainMergeGateRequests(t.Context(), mergeGateTestLeaseOwner)
		finished, err := svc.Storage().MergeGateRequests().GetByApplyID(t.Context(), applyID)
		require.NoError(t, err)
		require.NotNil(t, finished)
		require.Equal(t, storage.MergeGateCompleted, finished.State)
		return requests.take()
	}
	// filesListed counts, per PR, how often a drain listed the PR's files.
	// Triage lists a sibling's files once per PR head, and a re-plan lists
	// them again as part of building its plan.
	filesListed := func(paths []string) map[int]int {
		listed := map[int]int{}
		for _, p := range paths {
			_, path, _ := strings.Cut(p, " ")
			rest, ok := strings.CutPrefix(path, "/repos/octocat/hello-world/pulls/")
			if !ok {
				continue
			}
			number, ok := strings.CutSuffix(rest, "/files")
			if !ok {
				continue
			}
			n, err := strconv.Atoi(number)
			require.NoError(t, err)
			listed[n]++
		}
		return listed
	}
	// listedAtLeast names the PRs whose files a drain listed at least min times.
	listedAtLeast := func(listed map[int]int, min int) map[int]bool {
		prs := map[int]bool{}
		for pr, n := range listed {
			if n >= min {
				prs[pr] = true
			}
		}
		return prs
	}
	// mostRecent names the cap's worth of siblings with the latest stored
	// activity, newer rows first on a tie: the PRs the next apply re-plans.
	mostRecent := func() map[int]bool {
		t.Helper()
		var checks []*storage.Check
		for _, pr := range allPRs {
			check, err := svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", pr, "staging", "mysql", dbName)
			require.NoError(t, err)
			require.NotNil(t, check)
			checks = append(checks, check)
		}
		slices.SortFunc(checks, func(a, b *storage.Check) int {
			if c := b.UpdatedAt.Compare(a.UpdatedAt); c != 0 {
				return c
			}
			return cmp.Compare(b.ID, a.ID)
		})
		recent := map[int]bool{}
		for _, check := range checks[:mergeGateReplanCap] {
			recent[check.PullRequest] = true
		}
		return recent
	}
	deferredNow := func() map[int]bool {
		t.Helper()
		deferred := map[int]bool{}
		for _, pr := range allPRs {
			check, err := svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", pr, "staging", "mysql", dbName)
			require.NoError(t, err)
			require.NotNil(t, check)
			if check.BlockingReason != schemaChangedReplanDeferredBlock.blockingReason {
				continue
			}
			assert.Equal(t, schemaChangedReplanDeferredBlock.message, check.ErrorMessage)
			assert.Equal(t, checkConclusionActionRequired, check.Conclusion)
			assert.Contains(t, check.ChangeSummary, "re-run this check to re-plan")
			deferred[pr] = true
		}
		return deferred
	}

	// The first apply sees every head for the first time, so triage lists
	// each sibling's files once, and each re-plan lists them again.
	first := drain(91000101)
	firstListed := filesListed(first)
	for _, pr := range allPRs {
		assert.NotZero(t, firstListed[pr], "PR %d is seen for the first time, so triage lists its files", pr)
	}
	firstReplanned := listedAtLeast(firstListed, 2)
	assert.Len(t, firstReplanned, mergeGateReplanCap, "one apply re-plans at most the cap")
	for _, pr := range passingPRs[len(passingPRs)-mergeGateReplanCap:] {
		assert.True(t, firstReplanned[pr], "PR %d is among the ten most recently updated and re-plans", pr)
	}
	firstTouched := pullRequestsTouched(first)
	for _, pr := range blockingPRs {
		assert.Equal(t, 1, firstListed[pr], "PR %d already blocks and gets no slot, so only triage lists its files", pr)
		assert.Equal(t, 4, firstTouched[pr], "PR %d costs its triage and one Check Run update, each of which reads the PR", pr)
	}
	assert.Len(t, deferredNow(), len(allPRs)-mergeGateReplanCap, "every sibling past the cap is blocked")
	drains := [][]string{first}

	// No head and no default branch tip moves between applies, so every later
	// triage is answered from the cache: the only file listings left are the
	// re-plans' own. Each later apply re-plans the most recently updated
	// siblings, and for a deferred sibling it has no slot for it raises the
	// block's position in storage and sends GitHub nothing.
	for _, applyID := range []int64{91000102, 91000103} {
		deferredBefore := deferredNow()
		expected := mostRecent()
		drained := drain(applyID)
		drains = append(drains, drained)
		listed := filesListed(drained)
		assert.Equal(t, expected, listedAtLeast(listed, 1), "apply %d re-plans the ten most recently updated siblings", applyID)
		for pr, n := range listed {
			assert.Equal(t, 1, n, "apply %d: PR %d's head is unchanged, so only its re-plan lists its files", applyID, pr)
		}
		touched := pullRequestsTouched(drained)
		for pr := range deferredBefore {
			if expected[pr] {
				continue
			}
			assert.Zero(t, touched[pr], "apply %d: PR %d is already blocked and got no slot, so the apply sends nothing for it", applyID, pr)
			check, err := svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", pr, "staging", "mysql", dbName)
			require.NoError(t, err)
			require.NotNil(t, check)
			finished, err := svc.Storage().MergeGateRequests().GetByApplyID(t.Context(), applyID)
			require.NoError(t, err)
			require.NotNil(t, finished)
			assert.Equal(t, finished.ID, check.PlannedThroughRequestID, "apply %d: PR %d's block now covers this apply", applyID, pr)
		}
		assert.Len(t, deferredNow(), len(allPRs)-mergeGateReplanCap, "apply %d: every sibling past the cap is blocked", applyID)
	}

	t.Logf("GitHub requests: first apply %d, second apply %d, third apply %d", len(drains[0]), len(drains[1]), len(drains[2]))
	for i, drained := range drains {
		byRoute := map[string]int{}
		for _, p := range drained {
			byRoute[p]++
		}
		for route, n := range byRoute {
			t.Logf("apply %d: %3d %s", i+1, n, route)
		}
	}
}
