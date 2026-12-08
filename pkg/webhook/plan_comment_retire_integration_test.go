//go:build integration

package webhook

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	gh "github.com/google/go-github/v86/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/storage/mysqlstore"
	"github.com/block/schemabot/pkg/tern"
)

// planCommentFakeGitHub captures comment creates (returning REST id and
// GraphQL node id), comment deletes, and minimizeComment mutations, with
// per-comment failure injection for the retry scenarios. It also serves the
// PR fetch with a configurable current head so sweeps can verify head
// freshness.
type planCommentFakeGitHub struct {
	mu            sync.Mutex
	nextID        int64
	created       []int64
	minimized     []string
	deleted       []int64
	failNodes     map[string]bool
	failDeleteIDs map[int64]bool
	headSHA       string
	baseRef       string
	prFetches     int
}

func (f *planCommentFakeGitHub) createComment() (int64, string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nextID++
	id := f.nextID
	f.created = append(f.created, id)
	return id, fmt.Sprintf("IC_node%d", id)
}

func (f *planCommentFakeGitHub) minimize(nodeID string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failNodes[nodeID] {
		return false
	}
	f.minimized = append(f.minimized, nodeID)
	return true
}

func (f *planCommentFakeGitHub) deleteComment(commentID int64) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failDeleteIDs[commentID] {
		return false
	}
	f.deleted = append(f.deleted, commentID)
	return true
}

func (f *planCommentFakeGitHub) setMinimizeFails(nodeID string, fails bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failNodes == nil {
		f.failNodes = map[string]bool{}
	}
	f.failNodes[nodeID] = fails
}

func (f *planCommentFakeGitHub) setDeleteFails(commentID int64, fails bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failDeleteIDs == nil {
		f.failDeleteIDs = map[int64]bool{}
	}
	f.failDeleteIDs[commentID] = fails
}

func (f *planCommentFakeGitHub) minimizedNodes() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.minimized...)
}

func (f *planCommentFakeGitHub) deletedCommentIDs() []int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]int64(nil), f.deleted...)
}

func (f *planCommentFakeGitHub) createCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.created)
}

func (f *planCommentFakeGitHub) setCurrentHead(sha string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.headSHA = sha
}

func (f *planCommentFakeGitHub) currentHead() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.prFetches++
	return f.headSHA
}

// setCurrentBase sets the base branch the PR fetch serves; empty serves main.
func (f *planCommentFakeGitHub) setCurrentBase(ref string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.baseRef = ref
}

func (f *planCommentFakeGitHub) currentBase() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.baseRef == "" {
		return "main"
	}
	return f.baseRef
}

func (f *planCommentFakeGitHub) prFetchCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.prFetches
}

// setupFakeGitHubForPlanComments serves the comment create and delete REST
// endpoints and the GraphQL minimizeComment mutation against any repo/PR.
func setupFakeGitHubForPlanComments(t *testing.T) (*ghclient.InstallationClient, *planCommentFakeGitHub) {
	t.Helper()

	fake := &planCommentFakeGitHub{nextID: 1000}
	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	mux.HandleFunc("POST /repos/", func(w http.ResponseWriter, _ *http.Request) {
		id, nodeID := fake.createComment()
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": id, "node_id": nodeID})
	})

	mux.HandleFunc("DELETE /repos/", func(w http.ResponseWriter, r *http.Request) {
		segments := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
		commentID, err := strconv.ParseInt(segments[len(segments)-1], 10, 64)
		require.NoError(t, err, "comment delete path must end in the comment id")
		if !fake.deleteComment(commentID) {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})

	// PR fetch: serves the fake's configured current head so sweeps that
	// verify head freshness see the branch state the test laid out.
	mux.HandleFunc("GET /repos/", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(gh.PullRequest{
			State: new("open"),
			Head: &gh.PullRequestBranch{
				Ref: new("feature-branch"),
				SHA: new(fake.currentHead()),
			},
			Base: &gh.PullRequestBranch{
				Ref:  new(fake.currentBase()),
				SHA:  new("basesha"),
				Repo: &gh.Repository{DefaultBranch: new("main")},
			},
			User: &gh.User{Login: new("testuser")},
		})
	})

	mux.HandleFunc("POST /graphql", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Variables map[string]string `json:"variables"`
		}
		require.NoError(t, json.NewDecoder(r.Body).Decode(&req))
		if !fake.minimize(req.Variables["id"]) {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"errors": []map[string]any{{"message": "injected minimize failure"}},
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{
				"minimizeComment": map[string]any{
					"minimizedComment": map[string]any{"isMinimized": true},
				},
			},
		})
	})

	client := gh.NewClient(nil)
	var err error
	client.BaseURL, err = url.Parse(server.URL + "/")
	require.NoError(t, err)
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	return ghclient.NewInstallationClient(client, logger), fake
}

// setupPlanCommentHandler builds a webhook handler over real SchemaBot storage
// and the plan-comment fake GitHub, clearing prior rows for the given repo.
// deleteUnactioned selects the default delete-based retirement policy; false
// opts the server out to the minimize-based policy.
func setupPlanCommentHandler(t *testing.T, repo string, deleteUnactioned bool) (*Handler, storage.Storage, *planCommentFakeGitHub) {
	t.Helper()
	ctx := t.Context()

	schemabotDB, err := sql.Open("block-mysql", e2eSchemabotDSN)
	require.NoError(t, err)
	// Redundant close for early-exit leak safety: svc.Close below owns the
	// handle (the store is built over it), so this close is expected to see an
	// already-closed DB and must discard the error.
	t.Cleanup(func() { _ = schemabotDB.Close() })
	st := mysqlstore.New(schemabotDB)

	for _, stmt := range []string{
		"DELETE FROM plan_comments WHERE repository = ?",
		"DELETE FROM applies WHERE repository = ?",
		"DELETE FROM plans WHERE repository = ?",
		"DELETE FROM locks WHERE repository = ?",
	} {
		_, err := schemabotDB.ExecContext(ctx, stmt, repo)
		require.NoError(t, err)
	}

	installClient, fake := setupFakeGitHubForPlanComments(t)
	factory := &fakeClientFactory{client: installClient}
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))

	cfg := &api.ServerConfig{DeleteUnactionedPlanComments: &deleteUnactioned}
	svc := api.New(st, cfg, map[string]tern.Client{}, logger)
	t.Cleanup(func() { _ = svc.Close() })

	return NewHandler(svc, factory, nil, logger, WithInsecureSkipSignatureVerification()), st, fake
}

// createRunningApplyForHead records a plan and a running apply for the given
// head, making any plan comment rendered at that head apply-owned.
func createRunningApplyForHead(t *testing.T, st storage.Storage, repo string, pr int, database, environment, headSHA string) {
	t.Helper()
	ctx := t.Context()

	planID, err := st.Plans().Create(ctx, &storage.Plan{
		PlanIdentifier: fmt.Sprintf("plan_%s_%s", database, headSHA),
		Database:       database,
		DatabaseType:   "mysql",
		Repository:     repo,
		PullRequest:    pr,
		Environment:    environment,
		HeadSHA:        headSHA,
		CreatedAt:      time.Now(),
	})
	require.NoError(t, err)
	lock := &storage.Lock{
		DatabaseName: database,
		DatabaseType: "mysql",
		Repository:   repo,
		PullRequest:  pr,
		Owner:        fmt.Sprintf("%s#%d", repo, pr),
	}
	require.NoError(t, st.Locks().Acquire(ctx, lock))
	lock, err = st.Locks().Get(ctx, database, "mysql")
	require.NoError(t, err)
	_, err = st.Applies().Create(ctx, &storage.Apply{
		ApplyIdentifier: fmt.Sprintf("apply_%s_%s", database, headSHA),
		LockID:          lock.ID,
		PlanID:          planID,
		Database:        database,
		DatabaseType:    "mysql",
		Repository:      repo,
		PullRequest:     pr,
		Environment:     environment,
		Engine:          "spirit",
		State:           state.Apply.Running,
	})
	require.NoError(t, err)
}

func unretiredHeads(t *testing.T, st storage.Storage, repo string, pr int, database, databaseType string) []string {
	t.Helper()
	comments, err := st.PlanComments().ListUnretiredForSlot(t.Context(), repo, pr, database, databaseType)
	require.NoError(t, err)
	heads := make([]string, len(comments))
	for i, c := range comments {
		heads[i] = c.HeadSHA
	}
	return heads
}

// TestPlanCommentSupersedeDeletesUnactionedPriorComments exercises the
// noise-reduction UX on a frequently updated PR: each newly posted plan
// comment deletes the prior plan comments it supersedes (older head, or a
// refresh of the same head and environment scope) when no apply ever acted on
// them — an unactioned plan's DDL never ran, so its comment is pure timeline
// noise. A same-head comment for different environments and comments for
// other databases stay expanded, and every retired comment's storage row
// survives with its identifiers.
func TestPlanCommentSupersedeDeletesUnactionedPriorComments(t *testing.T) {
	const repo = "org/plan-retire-lifecycle"
	h, st, fake := setupPlanCommentHandler(t, repo, true)

	slot := planCommentSlot{
		Database:     "orders",
		DatabaseType: "mysql",
		Environments: []string{"staging", "production"},
		HeadSHA:      "sha1",
	}

	fake.setCurrentHead("sha1")

	// A comment for another database on the same PR must never be touched.
	otherSlot := slot
	otherSlot.Database = "billing"
	h.postTrackedPlanComment(repo, 42, 12345, otherSlot, "billing plan")

	// First comment in the orders slot: nothing to supersede.
	h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at sha1")
	assert.Empty(t, fake.deletedCommentIDs())
	assert.Equal(t, []string{"sha1"}, unretiredHeads(t, st, repo, 42, "orders", "mysql"))

	// A new head supersedes the sha1 comment; no apply acted on it.
	slot.HeadSHA = "sha2"
	fake.setCurrentHead("sha2")
	h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at sha2")
	assert.Equal(t, []int64{1002}, fake.deletedCommentIDs(), "the unactioned sha1 comment is deleted from GitHub")
	assert.Empty(t, fake.minimizedNodes(), "an unactioned comment is deleted, never minimized")
	assert.Equal(t, []string{"sha2"}, unretiredHeads(t, st, repo, 42, "orders", "mysql"))

	// A manual single-environment plan on the same head covers a narrower
	// scope: it does not supersede the combined comment, and the combined
	// comment does not retroactively retire it.
	stagingSlot := slot
	stagingSlot.Environments = []string{"staging"}
	h.postTrackedPlanComment(repo, 42, 12345, stagingSlot, "staging-only plan at sha2")
	assert.Len(t, fake.deletedCommentIDs(), 1, "different scope on the same head retires nothing")
	assert.Equal(t, []string{"sha2", "sha2"}, unretiredHeads(t, st, repo, 42, "orders", "mysql"))

	// Re-running the staging-only plan on the same head refreshes it: the
	// older staging-only comment is deleted, the combined comment stays.
	h.postTrackedPlanComment(repo, 42, 12345, stagingSlot, "staging-only plan at sha2, again")
	assert.Equal(t, []int64{1002, 1004}, fake.deletedCommentIDs())
	comments, err := st.PlanComments().ListUnretiredForSlot(t.Context(), repo, 42, "orders", "mysql")
	require.NoError(t, err)
	require.Len(t, comments, 2)
	assert.Equal(t, "production,staging", comments[0].EnvironmentScope)
	assert.Equal(t, "staging", comments[1].EnvironmentScope)

	// The billing slot was never touched.
	assert.Equal(t, []string{"sha1"}, unretiredHeads(t, st, repo, 42, "billing", "mysql"))
	assert.Equal(t, 5, fake.createCount(), "every post reached GitHub exactly once")
}

// TestPlanCommentWithoutSlotIdentityPostsUntracked covers the error-only
// comment a plan posts when every environment failed before a database or
// head resolved: with no slot identity to key tracking, the comment still
// posts (visibility first) but is not tracked, so no empty-identity row can
// make error-only comments for different databases supersede each other.
func TestPlanCommentWithoutSlotIdentityPostsUntracked(t *testing.T) {
	const repo = "org/plan-retire-untracked"
	h, st, fake := setupPlanCommentHandler(t, repo, true)

	h.postTrackedPlanComment(repo, 42, 12345, planCommentSlot{}, "plan failed in every environment")

	assert.Equal(t, 1, fake.createCount(), "the error-only comment still posts")
	assert.Empty(t, fake.deletedCommentIDs())
	assert.Empty(t, fake.minimizedNodes())
	comments, err := st.PlanComments().ListUnretiredForSlot(t.Context(), repo, 42, "", "")
	require.NoError(t, err)
	assert.Empty(t, comments, "no row is tracked under an empty slot identity")
}

// TestPlanCommentApplyOwnedHeadIsMinimizedNotDeleted covers the safety hold:
// once an apply exists for the head a plan comment was rendered at, that
// comment is the operational record of what ran. When a newer plan comment
// supersedes it, the comment is minimized — collapsed in the timeline but
// still expandable — never deleted.
func TestPlanCommentApplyOwnedHeadIsMinimizedNotDeleted(t *testing.T) {
	const repo = "org/plan-retire-apply-owned"
	h, st, fake := setupPlanCommentHandler(t, repo, true)

	slot := planCommentSlot{
		Database:     "orders",
		DatabaseType: "mysql",
		Environments: []string{"staging"},
		HeadSHA:      "shaA",
	}
	fake.setCurrentHead("shaA")
	h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaA")

	// The shaA plan becomes an apply before the next push.
	createRunningApplyForHead(t, st, repo, 42, "orders", "staging", "shaA")

	slot.HeadSHA = "shaB"
	fake.setCurrentHead("shaB")
	h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaB")

	assert.Equal(t, []string{"IC_node1001"}, fake.minimizedNodes(),
		"the apply-owned shaA comment is minimized, keeping it expandable")
	assert.Empty(t, fake.deletedCommentIDs(), "an apply-owned comment must never be deleted")
	assert.Equal(t, []string{"shaB"}, unretiredHeads(t, st, repo, 42, "orders", "mysql"))
}

// backdatePlanComments moves every recorded plan comment of the repository
// back in time, so an apply the test makes next is recorded as made after
// those comments posted, rather than in the same second.
func backdatePlanComments(t *testing.T, repo string) {
	t.Helper()
	db, err := sql.Open("block-mysql", e2eSchemabotDSN)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	_, err = db.ExecContext(t.Context(),
		"UPDATE plan_comments SET created_at = created_at - INTERVAL 1 MINUTE WHERE repository = ?", storage.CanonicalKey(repo))
	require.NoError(t, err)
}

// A plan comment posts for shaA. The author pushes shaB without touching a
// schema file, so the shaA comment stays as the PR's plan, and an apply runs
// at shaB on the strength of it. A later push to shaC changes the schema and
// its plan comment supersedes the shaA comment. The shaA comment is what the
// author approved before that apply, so it is minimized and stays expandable
// on the PR instead of being deleted.
func TestPlanCommentAnApplyAtALaterHeadReliedOnIsMinimizedNotDeleted(t *testing.T) {
	const repo = "org/plan-retire-carried-comment"
	h, st, fake := setupPlanCommentHandler(t, repo, true)

	slot := planCommentSlot{Database: "carried_orders", DatabaseType: "mysql", Environments: []string{"staging"}, HeadSHA: "shaA"}
	fake.setCurrentHead("shaA")
	h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaA")

	slot.HeadSHA = "shaB"
	fake.setCurrentHead("shaB")
	require.False(t, replacementDecision(t, h, repo, slot, true),
		"a push that leaves the schema inputs unchanged keeps the shaA comment as the PR's plan")
	assert.Equal(t, []string{"shaA"}, unretiredHeads(t, st, repo, 42, "carried_orders", "mysql"))

	backdatePlanComments(t, repo)
	createRunningApplyForHead(t, st, repo, 42, "carried_orders", "staging", "shaB")

	slot.HeadSHA = "shaC"
	fake.setCurrentHead("shaC")
	h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaC")

	assert.Equal(t, []string{"IC_node1001"}, fake.minimizedNodes(),
		"the shaA comment the shaB apply relied on is minimized, keeping it expandable")
	assert.Empty(t, fake.deletedCommentIDs(), "a comment an apply relied on must never be deleted")
	assert.Equal(t, []string{"shaC"}, unretiredHeads(t, st, repo, 42, "carried_orders", "mysql"))
}

// An apply relies only on the plan the PR showed for its own environment at
// the time it was made. A staging-only comment from shaA is still deleted when
// the later apply ran in production, which it never covered. A shaA comment
// whose delete failed after the shaB comment replaced it is still deleted
// too: the shaB comment was the plan the PR showed when the shaB apply was
// made, so that apply relied on the shaB comment, which is minimized instead.
func TestPlanCommentAnApplyDidNotRelyOnIsStillDeleted(t *testing.T) {
	t.Run("apply in an environment the comment does not cover", func(t *testing.T) {
		const repo = "org/plan-retire-other-environment"
		h, st, fake := setupPlanCommentHandler(t, repo, true)

		slot := planCommentSlot{Database: "production_orders", DatabaseType: "mysql", Environments: []string{"staging"}, HeadSHA: "shaA"}
		fake.setCurrentHead("shaA")
		h.postTrackedPlanComment(repo, 42, 12345, slot, "staging plan at shaA")

		fake.setCurrentHead("shaB")
		backdatePlanComments(t, repo)
		createRunningApplyForHead(t, st, repo, 42, "production_orders", "production", "shaB")

		slot.HeadSHA = "shaC"
		fake.setCurrentHead("shaC")
		h.postTrackedPlanComment(repo, 42, 12345, slot, "staging plan at shaC")

		assert.Equal(t, []int64{1001}, fake.deletedCommentIDs(), "the production apply did not rely on the staging-only comment")
		assert.Empty(t, fake.minimizedNodes())
	})

	t.Run("a newer comment was the plan the PR showed", func(t *testing.T) {
		const repo = "org/plan-retire-newer-comment-shown"
		h, st, fake := setupPlanCommentHandler(t, repo, true)

		slot := planCommentSlot{Database: "replaced_orders", DatabaseType: "mysql", Environments: []string{"staging"}, HeadSHA: "shaA"}
		fake.setCurrentHead("shaA")
		h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaA")

		fake.setDeleteFails(1001, true)
		slot.HeadSHA = "shaB"
		fake.setCurrentHead("shaB")
		h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaB")
		require.Equal(t, []string{"shaA", "shaB"}, unretiredHeads(t, st, repo, 42, "replaced_orders", "mysql"),
			"the injected failure leaves the shaA comment on the PR")

		backdatePlanComments(t, repo)
		createRunningApplyForHead(t, st, repo, 42, "replaced_orders", "staging", "shaB")

		fake.setDeleteFails(1001, false)
		slot.HeadSHA = "shaC"
		fake.setCurrentHead("shaC")
		h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaC")

		assert.Equal(t, []int64{1001}, fake.deletedCommentIDs(), "the shaB apply relied on the shaB comment, not on shaA's")
		assert.Equal(t, []string{"IC_node1002"}, fake.minimizedNodes(), "the shaB comment the apply relied on is minimized")
		assert.Equal(t, []string{"shaC"}, unretiredHeads(t, st, repo, 42, "replaced_orders", "mysql"))
	})
}

// TestPlanCommentDeleteFailureRetriesOnNextSupersede covers the retry
// semantics: a failed GitHub delete call leaves the row unretired, so the
// next plan comment in the slot picks the comment up again. The failure mode
// is only extra noise on the PR — a comment is never recorded as deleted
// unless GitHub confirmed it.
func TestPlanCommentDeleteFailureRetriesOnNextSupersede(t *testing.T) {
	const repo = "org/plan-retire-retry"
	h, st, fake := setupPlanCommentHandler(t, repo, true)

	slot := planCommentSlot{
		Database:     "orders",
		DatabaseType: "mysql",
		Environments: []string{"staging"},
		HeadSHA:      "shaA",
	}
	fake.setCurrentHead("shaA")
	h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaA")
	fake.setDeleteFails(1001, true)

	slot.HeadSHA = "shaB"
	fake.setCurrentHead("shaB")
	h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaB")
	assert.Empty(t, fake.deletedCommentIDs(), "the injected failure leaves the shaA comment on the PR")
	assert.Equal(t, []string{"shaA", "shaB"}, unretiredHeads(t, st, repo, 42, "orders", "mysql"),
		"a failed delete must not be recorded as deleted")

	// GitHub recovers; the next supersede retires both stale comments.
	fake.setDeleteFails(1001, false)
	slot.HeadSHA = "shaC"
	fake.setCurrentHead("shaC")
	h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaC")
	assert.ElementsMatch(t, []int64{1001, 1002}, fake.deletedCommentIDs())
	assert.Equal(t, []string{"shaC"}, unretiredHeads(t, st, repo, 42, "orders", "mysql"))
}

// insertPlanCommentRow records an already-posted plan comment directly in
// storage, so a test can lay out a slot's history without the supersede pass
// that posting through the handler would run.
func insertPlanCommentRow(t *testing.T, st storage.Storage, repo string, pr int, database, scope, headSHA string, commentID int64, nodeID string) {
	t.Helper()
	insertPlanCommentRowWithOutcome(t, st, repo, pr, database, scope, headSHA, commentID, nodeID, false)
}

// insertPlanCommentRowWithOutcome is insertPlanCommentRow for a comment whose
// recorded outcome matters to the test: upToDate marks a comment that showed
// nothing to act on.
func insertPlanCommentRowWithOutcome(t *testing.T, st storage.Storage, repo string, pr int, database, scope, headSHA string, commentID int64, nodeID string, upToDate bool) {
	t.Helper()
	require.NoError(t, st.PlanComments().Insert(t.Context(), &storage.PlanComment{
		Repository:       repo,
		PullRequest:      pr,
		DatabaseName:     database,
		DatabaseType:     "mysql",
		EnvironmentScope: scope,
		HeadSHA:          headSHA,
		GitHubCommentID:  commentID,
		GitHubNodeID:     nodeID,
		UpToDate:         upToDate,
	}))
}

// TestPRWideStalePlanCommentSweep covers the PR whose new head resolves no
// schema config at all — the author dropped the schema change, or the commit
// only ever touched unrelated files. There is no database left to key a slot
// with, so the slot sweep cannot run, yet earlier heads' plan comments are
// exactly what such a push leaves behind: still advertising that head's DDL and
// its apply prompt while only the check run moves on. Every database's
// unactioned stale comment is deleted, the current head's stays expanded, and
// no comment is posted.
func TestPRWideStalePlanCommentSweep(t *testing.T) {
	const repo = "org/plan-retire-pr-wide-sweep"
	h, st, fake := setupPlanCommentHandler(t, repo, true)

	insertPlanCommentRow(t, st, repo, 42, "orders", "production,staging", "shaA", 9001, "IC_orders_shaA")
	insertPlanCommentRow(t, st, repo, 42, "billing", "staging", "shaA", 9002, "IC_billing_shaA")
	insertPlanCommentRow(t, st, repo, 42, "orders", "staging", "shaB", 9003, "IC_orders_shaB")
	// A different PR in the same repo proves the sweep is scoped to one PR.
	insertPlanCommentRow(t, st, repo, 77, "orders", "staging", "shaA", 9004, "IC_other_pr_shaA")
	fake.setCurrentHead("shaB")

	client, err := h.clientForRepo(repo, 12345)
	require.NoError(t, err)
	h.retireStalePlanCommentsForPR(t.Context(), client, repo, 42, "shaB")

	assert.ElementsMatch(t, []int64{9001, 9002}, fake.deletedCommentIDs(),
		"every database's prior-head comment is deleted, not just one slot's")
	assert.Empty(t, fake.minimizedNodes())
	assert.Equal(t, []string{"shaB"}, unretiredHeads(t, st, repo, 42, "orders", "mysql"),
		"the current-head comment stays expanded")
	assert.Empty(t, unretiredHeads(t, st, repo, 42, "billing", "mysql"))
	assert.Equal(t, []string{"shaA"}, unretiredHeads(t, st, repo, 77, "orders", "mysql"),
		"another PR's comments are untouched")
	assert.Equal(t, 0, fake.createCount(), "the sweep posts no comment")
}

// TestPRWideStalePlanCommentSweepSkipsWhenHeadMoved covers the same
// concurrent-push safety as the slot sweep, for the sweep that has no database
// to key on: a delivery for a head the branch has already moved past must leave
// every comment expanded, because nothing would replace what it retired.
func TestPRWideStalePlanCommentSweepSkipsWhenHeadMoved(t *testing.T) {
	const repo = "org/plan-retire-pr-wide-head-moved"
	h, st, fake := setupPlanCommentHandler(t, repo, true)

	insertPlanCommentRow(t, st, repo, 42, "orders", "staging", "shaA", 9001, "IC_old_shaA")
	insertPlanCommentRow(t, st, repo, 42, "orders", "staging", "shaC", 9002, "IC_live_shaC")
	fake.setCurrentHead("shaC")

	client, err := h.clientForRepo(repo, 12345)
	require.NoError(t, err)
	h.retireStalePlanCommentsForPR(t.Context(), client, repo, 42, "shaB")

	assert.Empty(t, fake.deletedCommentIDs(),
		"a sweep for a superseded head must not touch the PR")
	assert.Empty(t, fake.minimizedNodes())
	assert.ElementsMatch(t, []string{"shaA", "shaC"}, unretiredHeads(t, st, repo, 42, "orders", "mysql"))
}

// discoverySnapshot is the PR as discovery read it at headSHA, targeting main.
func discoverySnapshot(headSHA string) *ghclient.PullRequestInfo {
	return &ghclient.PullRequestInfo{HeadRef: "feature-branch", HeadSHA: headSHA, BaseRef: "main", DefaultBranch: "main", State: "open"}
}

// plannedDatabaseKeys returns the keys of the MySQL databases a head plans.
func plannedDatabaseKeys(databases ...string) map[checkDatabaseKey]bool {
	keys := make(map[checkDatabaseKey]bool, len(databases))
	for _, database := range databases {
		keys[newCheckDatabaseKey(database, "mysql")] = true
	}
	return keys
}

// TestRemovedDatabasePlanCommentSweep covers a PR that planned orders and
// billing at head A, then dropped billing at head B. Head B posts a fresh plan
// comment for orders, which retires orders' own earlier comment, but nothing is
// posted for billing. Billing's head-A comment is deleted, so the PR no longer
// shows DDL and an apply prompt for a database it does not change. Orders'
// comments are left to its own plan, and no comment is posted.
func TestRemovedDatabasePlanCommentSweep(t *testing.T) {
	const repo = "org/plan-retire-removed-database"
	h, st, fake := setupPlanCommentHandler(t, repo, true)

	insertPlanCommentRow(t, st, repo, 42, "orders", "staging", "shaA", 9001, "IC_orders_shaA")
	insertPlanCommentRow(t, st, repo, 42, "billing", "staging", "shaA", 9002, "IC_billing_shaA")
	insertPlanCommentRow(t, st, repo, 42, "orders", "staging", "shaB", 9003, "IC_orders_shaB")
	// A different PR in the same repo proves the sweep is scoped to one PR.
	insertPlanCommentRow(t, st, repo, 77, "billing", "staging", "shaA", 9004, "IC_other_pr_shaA")
	fake.setCurrentHead("shaB")

	client, err := h.clientForRepo(repo, 12345)
	require.NoError(t, err)
	h.retirePlanCommentsForRemovedDatabases(t.Context(), client, repo, 42, "shaB", discoverySnapshot("shaB"), plannedDatabaseKeys("orders"))

	assert.Equal(t, []int64{9002}, fake.deletedCommentIDs(),
		"only the removed database's earlier-head comment is deleted")
	assert.Empty(t, fake.minimizedNodes())
	assert.Empty(t, unretiredHeads(t, st, repo, 42, "billing", "mysql"))
	assert.ElementsMatch(t, []string{"shaA", "shaB"}, unretiredHeads(t, st, repo, 42, "orders", "mysql"),
		"a database the head still plans is left to its own plan's sweep")
	assert.Equal(t, []string{"shaA"}, unretiredHeads(t, st, repo, 77, "billing", "mysql"),
		"another PR's comments are untouched")
	assert.Equal(t, 0, fake.createCount(), "the sweep posts no comment")
}

// TestRemovedDatabasePlanCommentSweepSkipsGitHubWhenNothingToRetire covers the
// common push, where every database with a plan comment is still planned: the
// sweep reads storage only and sends GitHub no request at all.
func TestRemovedDatabasePlanCommentSweepSkipsGitHubWhenNothingToRetire(t *testing.T) {
	const repo = "org/plan-retire-removed-database-noop"
	h, st, fake := setupPlanCommentHandler(t, repo, true)

	insertPlanCommentRow(t, st, repo, 42, "orders", "staging", "shaA", 9001, "IC_orders_shaA")
	// A removed database whose only comment already renders the current head.
	insertPlanCommentRow(t, st, repo, 42, "billing", "staging", "shaB", 9002, "IC_billing_shaB")
	fake.setCurrentHead("shaB")

	client, err := h.clientForRepo(repo, 12345)
	require.NoError(t, err)
	h.retirePlanCommentsForRemovedDatabases(t.Context(), client, repo, 42, "shaB", discoverySnapshot("shaB"), plannedDatabaseKeys("orders"))

	assert.Equal(t, 0, fake.prFetchCount(), "nothing to retire means no PR fetch")
	assert.Empty(t, fake.deletedCommentIDs())
	assert.Empty(t, fake.minimizedNodes())
	assert.Equal(t, []string{"shaB"}, unretiredHeads(t, st, repo, 42, "billing", "mysql"),
		"a comment that renders the current head stays expanded")
}

// TestRemovedDatabasePlanCommentSweepSkipsWhenHeadMoved covers a delivery for a
// head the branch has already moved past: nothing is retired, because the newer
// head may plan the database again and its comment is the live one.
func TestRemovedDatabasePlanCommentSweepSkipsWhenHeadMoved(t *testing.T) {
	const repo = "org/plan-retire-removed-database-head-moved"
	h, st, fake := setupPlanCommentHandler(t, repo, true)

	insertPlanCommentRow(t, st, repo, 42, "billing", "staging", "shaA", 9001, "IC_billing_shaA")
	fake.setCurrentHead("shaC")

	client, err := h.clientForRepo(repo, 12345)
	require.NoError(t, err)
	h.retirePlanCommentsForRemovedDatabases(t.Context(), client, repo, 42, "shaB", discoverySnapshot("shaB"), plannedDatabaseKeys("orders"))

	assert.Empty(t, fake.deletedCommentIDs(), "a sweep for a superseded head must not touch the PR")
	assert.Empty(t, fake.minimizedNodes())
	assert.Equal(t, []string{"shaA"}, unretiredHeads(t, st, repo, 42, "billing", "mysql"))
}

// TestRemovedDatabasePlanCommentSweepSkipsWhenRetargeted covers a PR retargeted
// while it was being planned, with its head unchanged. Discovery read the old
// base, so the set of databases it planned may no longer be what the PR
// changes, and billing may be back in it. Nothing is retired; the retarget
// plans the PR again and sweeps with what it finds.
func TestRemovedDatabasePlanCommentSweepSkipsWhenRetargeted(t *testing.T) {
	const repo = "org/plan-retire-removed-database-retargeted"
	h, st, fake := setupPlanCommentHandler(t, repo, true)

	insertPlanCommentRow(t, st, repo, 42, "billing", "staging", "shaA", 9001, "IC_billing_shaA")
	fake.setCurrentHead("shaB")
	fake.setCurrentBase("release")

	client, err := h.clientForRepo(repo, 12345)
	require.NoError(t, err)
	h.retirePlanCommentsForRemovedDatabases(t.Context(), client, repo, 42, "shaB", discoverySnapshot("shaB"), plannedDatabaseKeys("orders"))

	assert.Equal(t, 1, fake.prFetchCount(), "the sweep re-reads the PR before retiring")
	assert.Empty(t, fake.deletedCommentIDs(), "a sweep built from the old target must not touch the PR")
	assert.Empty(t, fake.minimizedNodes())
	assert.Equal(t, []string{"shaA"}, unretiredHeads(t, st, repo, 42, "billing", "mysql"))
}

// TestRemovedDatabasePlanCommentSweepKeepsApplyOwnedUnderMinimizePolicy covers
// a removed database whose earlier head an apply ran, on a server that opts out
// of deletion. The apply makes that comment the record of what ran, so it stays
// fully expanded, while an unactioned comment for another removed database is
// minimized.
func TestRemovedDatabasePlanCommentSweepKeepsApplyOwnedUnderMinimizePolicy(t *testing.T) {
	const repo = "org/plan-retire-removed-database-apply-owned"
	h, st, fake := setupPlanCommentHandler(t, repo, false)

	insertPlanCommentRow(t, st, repo, 42, "billing", "staging", "shaA", 9001, "IC_billing_shaA")
	insertPlanCommentRow(t, st, repo, 42, "ledger", "staging", "shaA", 9002, "IC_ledger_shaA")
	createRunningApplyForHead(t, st, repo, 42, "billing", "staging", "shaA")
	fake.setCurrentHead("shaB")

	client, err := h.clientForRepo(repo, 12345)
	require.NoError(t, err)
	h.retirePlanCommentsForRemovedDatabases(t.Context(), client, repo, 42, "shaB", discoverySnapshot("shaB"), plannedDatabaseKeys("orders"))

	assert.Equal(t, []string{"IC_ledger_shaA"}, fake.minimizedNodes(),
		"the unactioned comment is minimized")
	assert.Empty(t, fake.deletedCommentIDs(), "the minimize policy never deletes")
	assert.Equal(t, []string{"shaA"}, unretiredHeads(t, st, repo, 42, "billing", "mysql"),
		"the apply-owned comment stays expanded")
	assert.Empty(t, unretiredHeads(t, st, repo, 42, "ledger", "mysql"))
}

// TestRemovedDatabasePlanCommentSweepRetiresDatabaseUnderOldType covers a
// database whose type changes while the PR is open: orders is planned as mysql
// at head A and as strata at head B. Head B's strata plan retires only strata
// comments, so the sweep deletes the head-A mysql comment, which would
// otherwise keep showing mysql DDL and its apply prompt. The strata comment is
// left to the strata plan's own sweep.
func TestRemovedDatabasePlanCommentSweepRetiresDatabaseUnderOldType(t *testing.T) {
	const repo = "org/plan-retire-removed-database-new-type"
	h, st, fake := setupPlanCommentHandler(t, repo, true)

	insertPlanCommentRow(t, st, repo, 42, "orders", "staging", "shaA", 9001, "IC_orders_mysql_shaA")
	require.NoError(t, st.PlanComments().Insert(t.Context(), &storage.PlanComment{
		Repository:       repo,
		PullRequest:      42,
		DatabaseName:     "orders",
		DatabaseType:     "strata",
		EnvironmentScope: "staging",
		HeadSHA:          "shaA",
		GitHubCommentID:  9002,
		GitHubNodeID:     "IC_orders_strata_shaA",
	}))
	fake.setCurrentHead("shaB")

	client, err := h.clientForRepo(repo, 12345)
	require.NoError(t, err)
	planned := map[checkDatabaseKey]bool{newCheckDatabaseKey("Orders", "Strata"): true}
	h.retirePlanCommentsForRemovedDatabases(t.Context(), client, repo, 42, "shaB", discoverySnapshot("shaB"), planned)

	assert.Equal(t, []int64{9001}, fake.deletedCommentIDs(),
		"only the comment under the database's old type is deleted")
	assert.Empty(t, fake.minimizedNodes())
	assert.Empty(t, unretiredHeads(t, st, repo, 42, "orders", "mysql"))
	assert.Equal(t, []string{"shaA"}, unretiredHeads(t, st, repo, 42, "orders", "strata"),
		"the comment under the planned type is left to its own plan's sweep")
	assert.Equal(t, 0, fake.createCount(), "the sweep posts no comment")
}

// TestPlanCommentSupersedeMinimizePolicyMinimizes covers the minimize-based
// retirement policy, for a server that opts out of deletion with
// delete_unactioned_plan_comments: false: a superseded plan comment no apply
// acted on is minimized —
// collapsed in the timeline but still expandable — and a superseded comment
// whose head an apply owns stays fully expanded as the operational record of
// what ran. Nothing is ever deleted.
func TestPlanCommentSupersedeMinimizePolicyMinimizes(t *testing.T) {
	const repo = "org/plan-retire-minimize-policy"
	h, st, fake := setupPlanCommentHandler(t, repo, false)

	slot := planCommentSlot{
		Database:     "payments",
		DatabaseType: "mysql",
		Environments: []string{"staging"},
		HeadSHA:      "sha1",
	}
	fake.setCurrentHead("sha1")
	h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at sha1")

	// No apply acted on sha1; the next head minimizes its comment.
	slot.HeadSHA = "sha2"
	fake.setCurrentHead("sha2")
	h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at sha2")
	assert.Equal(t, []string{"IC_node1001"}, fake.minimizedNodes(),
		"the unactioned sha1 comment is minimized, not deleted")
	assert.Empty(t, fake.deletedCommentIDs(), "the minimize policy never deletes")
	assert.Equal(t, []string{"sha2"}, unretiredHeads(t, st, repo, 42, "payments", "mysql"))

	// An apply now owns sha2; the next head leaves its comment fully expanded.
	createRunningApplyForHead(t, st, repo, 42, "payments", "staging", "sha2")
	slot.HeadSHA = "sha3"
	fake.setCurrentHead("sha3")
	h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at sha3")
	assert.Equal(t, []string{"IC_node1001"}, fake.minimizedNodes(),
		"the apply-owned sha2 comment stays fully expanded")
	assert.Empty(t, fake.deletedCommentIDs())
	assert.ElementsMatch(t, []string{"sha2", "sha3"}, unretiredHeads(t, st, repo, 42, "payments", "mysql"),
		"an apply-owned comment stays unretired under the minimize policy")
}

// TestPlanCommentMinimizeFailureRetriesOnNextSupersede covers the retry
// semantics of the minimize call: a failed GitHub minimize leaves the row
// unretired, so the next plan comment in the slot picks the comment up again.
// The failure mode is only extra noise on the PR — a comment is never recorded
// as minimized unless GitHub confirmed it.
func TestPlanCommentMinimizeFailureRetriesOnNextSupersede(t *testing.T) {
	const repo = "org/plan-retire-minimize-retry"
	h, st, fake := setupPlanCommentHandler(t, repo, false)

	slot := planCommentSlot{
		Database:     "orders",
		DatabaseType: "mysql",
		Environments: []string{"staging"},
		HeadSHA:      "shaA",
	}
	fake.setCurrentHead("shaA")
	h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaA")
	fake.setMinimizeFails("IC_node1001", true)

	slot.HeadSHA = "shaB"
	fake.setCurrentHead("shaB")
	h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaB")
	assert.Empty(t, fake.minimizedNodes(), "the injected failure leaves the shaA comment expanded")
	assert.Equal(t, []string{"shaA", "shaB"}, unretiredHeads(t, st, repo, 42, "orders", "mysql"),
		"a failed minimize must not be recorded as minimized")

	// GitHub recovers; the next supersede retires both stale comments.
	fake.setMinimizeFails("IC_node1001", false)
	slot.HeadSHA = "shaC"
	fake.setCurrentHead("shaC")
	h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaC")
	assert.ElementsMatch(t, []string{"IC_node1001", "IC_node1002"}, fake.minimizedNodes())
	assert.Equal(t, []string{"shaC"}, unretiredHeads(t, st, repo, 42, "orders", "mysql"))
}

// A plan for an older head is suppressed before posting. Existing comments
// remain available until the current head's own plan outcome supersedes them.
func TestStalePlanCommentPreservesExistingComments(t *testing.T) {
	const repo = "org/plan-retire-stale-post"
	h, st, fake := setupPlanCommentHandler(t, repo, true)

	insertPlanCommentRow(t, st, repo, 42, "orders", "staging", "sha1", 9001, "IC_prior_sha1")
	fake.setCurrentHead("sha2")

	h.postTrackedPlanComment(repo, 42, 12345, planCommentSlot{
		Database:     "orders",
		DatabaseType: "mysql",
		Environments: []string{"staging"},
		HeadSHA:      "shaOld",
	}, "plan at shaOld, posted after the branch moved to sha2")

	assert.Empty(t, fake.deletedCommentIDs(), "a stale-head post must not retire other comments")
	assert.Empty(t, fake.minimizedNodes())
	assert.Equal(t, 0, fake.createCount(), "a stale plan is not posted")
	assert.Equal(t, []string{"sha1"}, unretiredHeads(t, st, repo, 42, "orders", "mysql"),
		"the existing comment stays expanded until the current head's own plan")
}

// TestPlanCommentSweepSkipsRowsPostedAfterAnchor covers the ordering guard on
// the post-path sweep: a row inserted after the sweep's own comment belongs to
// a concurrently posted plan comment, and only that comment's own sweep may
// decide between the two. Without the guard, two concurrent posts would each
// see the other as superseded and take both down, leaving the PR with no
// visible plan comment.
func TestPlanCommentSweepSkipsRowsPostedAfterAnchor(t *testing.T) {
	const repo = "org/plan-retire-anchor-order"
	h, st, fake := setupPlanCommentHandler(t, repo, true)

	fake.setCurrentHead("sha2")
	h.postTrackedPlanComment(repo, 42, 12345, planCommentSlot{
		Database:     "orders",
		DatabaseType: "mysql",
		Environments: []string{"staging"},
		HeadSHA:      "sha2",
	}, "plan at sha2")

	// A concurrent post for a newer head lands in storage after the sha2
	// comment's row but before its sweep lists the slot.
	insertPlanCommentRow(t, st, repo, 42, "orders", "staging", "sha3", 9100, "IC_concurrent_sha3")

	comments, err := st.PlanComments().ListUnretiredForSlot(t.Context(), repo, 42, "orders", "mysql")
	require.NoError(t, err)
	require.Len(t, comments, 2)
	anchor := comments[0]
	if anchor.HeadSHA != "sha2" {
		anchor = comments[1]
	}
	require.Equal(t, "sha2", anchor.HeadSHA)

	client, err := h.clientForRepo(repo, 12345)
	require.NoError(t, err)
	h.retireSupersededPlanComments(t.Context(), client, anchor)

	assert.Empty(t, fake.deletedCommentIDs(), "the concurrently posted newer comment must not be retired")
	assert.Empty(t, fake.minimizedNodes())
	assert.ElementsMatch(t, []string{"sha2", "sha3"}, unretiredHeads(t, st, repo, 42, "orders", "mysql"))
}

// replacementDecision asks the handler whether an auto-plan that would
// otherwise post nothing must post a plan comment for slot to replace the
// slot's visible answer.
func replacementDecision(t *testing.T, h *Handler, repo string, slot planCommentSlot, keepMatchingOutcome bool) bool {
	t.Helper()
	client, err := h.clientForRepo(repo, 12345)
	require.NoError(t, err)
	return h.priorHeadPlanCommentNeedsReplacing(t.Context(), client, repo, 42, slot, keepMatchingOutcome)
}

// Two pushes land close together. The newer head's plan shows DDL and posts
// first; the older head's slow auto-plan then finishes and resolves to no
// changes. Its comment would be stale on arrival and would sit below the
// current answer contradicting it, so it does not post — on a schema-neutral
// push or a schema-changing one.
func TestPlanCommentReplacementSkipsAHeadThePRMovedPast(t *testing.T) {
	const repo = "org/plan-replace-stale-head"
	h, st, fake := setupPlanCommentHandler(t, repo, true)
	insertPlanCommentRowWithOutcome(t, st, repo, 42, "orders", "staging", "shaB", 9001, "IC_current_ddl", false)
	fake.setCurrentHead("shaB")

	stale := planCommentSlot{Database: "orders", DatabaseType: "mysql", Environments: []string{"staging"}, HeadSHA: "shaA", UpToDate: true}
	assert.False(t, replacementDecision(t, h, repo, stale, false), "a plan for a head the PR moved past must not post")
	assert.False(t, replacementDecision(t, h, repo, stale, true), "a plan for a head the PR moved past must not post")

	current := stale
	current.HeadSHA = "shaB"
	assert.True(t, replacementDecision(t, h, repo, current, true),
		"the same outcome on the current head does replace the comment showing DDL")
}

// Every environment's schema request failed, so the plan resolved no head.
// Its error-only comment cannot be told apart from the visible answer by
// head, and posting it untracked would repeat on every push for as long as
// the failure lasts; the failing check run reports the failure instead.
func TestPlanCommentReplacementSkipsAPlanWithNoResolvedHead(t *testing.T) {
	const repo = "org/plan-replace-no-head"
	h, st, fake := setupPlanCommentHandler(t, repo, true)
	insertPlanCommentRowWithOutcome(t, st, repo, 42, "orders", "staging", "shaA", 9001, "IC_no_changes", true)
	fake.setCurrentHead("shaB")

	assert.False(t, replacementDecision(t, h, repo, planCommentSlot{DatabaseType: "mysql"}, true))
}

// Under the minimize-based policy, an apply ran the DDL from shaA's plan
// comment, so that comment stays expanded as the record of what ran. shaB's
// auto-plan resolves to no changes and posts its no-changes comment, which is
// now the PR's answer. Later schema-neutral pushes keep resolving to no
// changes; the answer still matches, so none of them posts again, even though
// shaA's apply-owned comment showing DDL stays visible.
func TestPlanCommentReplacementIgnoresApplyOwnedHistoryUnderMinimizePolicy(t *testing.T) {
	const repo = "org/plan-replace-minimize-history"
	h, st, fake := setupPlanCommentHandler(t, repo, false)

	slot := planCommentSlot{Database: "ledger", DatabaseType: "mysql", Environments: []string{"staging"}, HeadSHA: "shaA"}
	fake.setCurrentHead("shaA")
	h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaA with DDL")
	createRunningApplyForHead(t, st, repo, 42, "ledger", "staging", "shaA")

	slot.HeadSHA, slot.UpToDate = "shaB", true
	fake.setCurrentHead("shaB")
	require.True(t, replacementDecision(t, h, repo, slot, false), "the no-changes plan replaces shaA's answer")
	h.postTrackedPlanComment(repo, 42, 12345, slot, "no changes at shaB")
	require.ElementsMatch(t, []string{"shaA", "shaB"}, unretiredHeads(t, st, repo, 42, "ledger", "mysql"),
		"the apply-owned shaA comment stays expanded under the minimize policy")

	for _, head := range []string{"shaC", "shaD"} {
		slot.HeadSHA = head
		fake.setCurrentHead(head)
		assert.False(t, replacementDecision(t, h, repo, slot, true),
			"schema-neutral push to %s keeps shaB's matching answer", head)
	}
	assert.Equal(t, 2, fake.createCount(), "no comment beyond shaA's and shaB's")
}

// After an apply settles, the plan re-runs for the head it last answered
// (shaB): its visible comment still shows DDL, but the DDL has now run and
// the plan resolves to no changes. The comment no longer matches its own
// head's plan, so the no-changes comment replaces it; a same-head comment
// whose outcome still matches stays.
func TestPlanCommentReplacementComparesTheOutcomeOnTheSameHead(t *testing.T) {
	const repo = "org/plan-replace-same-head"
	h, st, fake := setupPlanCommentHandler(t, repo, true)
	insertPlanCommentRowWithOutcome(t, st, repo, 42, "orders", "staging", "shaB", 9001, "IC_shows_ddl", false)
	fake.setCurrentHead("shaB")

	slot := planCommentSlot{Database: "orders", DatabaseType: "mysql", Environments: []string{"staging"}, HeadSHA: "shaB", UpToDate: true}
	assert.True(t, replacementDecision(t, h, repo, slot, true))
	assert.True(t, replacementDecision(t, h, repo, slot, false))

	slot.UpToDate = false
	assert.False(t, replacementDecision(t, h, repo, slot, true))
	assert.False(t, replacementDecision(t, h, repo, slot, false))
}

// At shaA the plan for every environment showed DDL. The change was then
// applied outside the PR, and a staging-only plan command posted a newer
// no-changes reply. A schema-neutral push to shaB plans every environment
// and finds no changes. The staging-only reply says nothing about
// production, so it must not stand in for the answer: the comment covering
// every environment still offers the DDL, and this head's plan replaces it.
func TestPlanCommentReplacementReadsTheAnswerForItsOwnEnvironments(t *testing.T) {
	const repo = "org/plan-replace-mixed-scope"
	h, st, fake := setupPlanCommentHandler(t, repo, true)
	insertPlanCommentRowWithOutcome(t, st, repo, 42, "orders", "production,staging", "shaA", 9001, "IC_every_env_ddl", false)
	insertPlanCommentRowWithOutcome(t, st, repo, 42, "orders", "staging", "shaA", 9002, "IC_staging_no_changes", true)
	fake.setCurrentHead("shaB")

	slot := planCommentSlot{Database: "orders", DatabaseType: "mysql", Environments: []string{"staging", "production"}, HeadSHA: "shaB", UpToDate: true}
	assert.True(t, replacementDecision(t, h, repo, slot, true),
		"the outdated comment for every environment is replaced despite the newer staging-only reply")
}

// The only visible comment is a staging-only plan reply rendered at shaA. A
// push to shaB plans every environment and finds no changes. No comment
// covers those environments, and the reply renders a prior head, so this
// head's plan posts and supersedes it. Once that comment is the answer for
// every environment, later schema-neutral pushes keep it even while the
// staging-only reply stays visible, as an apply-owned comment does under the
// minimize-based policy.
func TestPlanCommentReplacementSupersedesANarrowerReplyFromAPriorHead(t *testing.T) {
	const repo = "org/plan-replace-narrower-reply"
	h, st, fake := setupPlanCommentHandler(t, repo, true)
	insertPlanCommentRowWithOutcome(t, st, repo, 42, "orders", "staging", "shaA", 9001, "IC_staging_reply", true)
	fake.setCurrentHead("shaB")

	slot := planCommentSlot{Database: "orders", DatabaseType: "mysql", Environments: []string{"staging", "production"}, HeadSHA: "shaB", UpToDate: true}
	assert.True(t, replacementDecision(t, h, repo, slot, true))
	assert.True(t, replacementDecision(t, h, repo, slot, false))

	insertPlanCommentRowWithOutcome(t, st, repo, 42, "orders", "production,staging", "shaB", 9002, "IC_every_env_no_changes", true)
	slot.HeadSHA = "shaC"
	fake.setCurrentHead("shaC")
	assert.False(t, replacementDecision(t, h, repo, slot, true),
		"the answer for every environment still matches, so the visible staging-only reply forces no post")
}

// A staging-only plan reply rendered at the current head is the only visible
// comment. Planning every environment at that head adds nothing to replace:
// the reply is not from a prior head, so no comment posts.
func TestPlanCommentReplacementLeavesANarrowerReplyFromThisHead(t *testing.T) {
	const repo = "org/plan-replace-narrower-same-head"
	h, st, fake := setupPlanCommentHandler(t, repo, true)
	insertPlanCommentRowWithOutcome(t, st, repo, 42, "orders", "staging", "shaB", 9001, "IC_staging_reply", true)
	fake.setCurrentHead("shaB")

	slot := planCommentSlot{Database: "orders", DatabaseType: "mysql", Environments: []string{"staging", "production"}, HeadSHA: "shaB", UpToDate: true}
	assert.False(t, replacementDecision(t, h, repo, slot, false))
}
