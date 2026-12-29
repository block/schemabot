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
	"os"
	"strconv"
	"strings"
	"sync"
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
	"github.com/block/schemabot/pkg/storage/storagetest"
	"github.com/block/schemabot/pkg/tern"
	"github.com/block/spirit/pkg/utils"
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
	// onDelete, when set before any request, runs as each comment delete
	// arrives, before the fake records it.
	onDelete func()
	// beforeFirstCreate, when set before any request, runs once as the first
	// comment create arrives, before the fake assigns its ID, so a test can
	// post another comment while the first one is still in flight.
	beforeFirstCreate func()
}

// takeBeforeFirstCreate returns the beforeFirstCreate hook and clears it, so
// it runs for one create only.
func (f *planCommentFakeGitHub) takeBeforeFirstCreate() func() {
	f.mu.Lock()
	defer f.mu.Unlock()
	hook := f.beforeFirstCreate
	f.beforeFirstCreate = nil
	return hook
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
		if hook := fake.takeBeforeFirstCreate(); hook != nil {
			hook()
		}
		id, nodeID := fake.createComment()
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": id, "node_id": nodeID})
	})

	mux.HandleFunc("DELETE /repos/", func(w http.ResponseWriter, r *http.Request) {
		segments := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
		commentID, err := strconv.ParseInt(segments[len(segments)-1], 10, 64)
		require.NoError(t, err, "comment delete path must end in the comment id")
		if fake.onDelete != nil {
			fake.onDelete()
		}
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
			AuthorAssociation: new("MEMBER"),
			State:             new("open"),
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

	client := newGitHubClient(t, gh.WithURLs(new(server.URL+"/"), nil))
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	return ghclient.NewInstallationClient(client, logger), fake
}

// setupPlanCommentHandler builds a webhook handler over real SchemaBot storage
// and the plan-comment fake GitHub, clearing prior rows for the given repo.
// deleteUnactioned selects the default delete-based retirement policy; false
// opts the server out to the minimize-based policy.
func setupPlanCommentHandler(t *testing.T, repo string, deleteUnactioned bool) (*Handler, storage.Storage, *planCommentFakeGitHub) {
	t.Helper()
	return setupPlanCommentHandlerOver(t, repo, deleteUnactioned, func(st storage.Storage) storage.Storage { return st })
}

// setupPlanCommentHandlerOver is setupPlanCommentHandler with the handler's
// storage wrapped by wrap, so a test can make some of its reads fail. The
// storage it returns is the unwrapped one.
func setupPlanCommentHandlerOver(t *testing.T, repo string, deleteUnactioned bool, wrap func(storage.Storage) storage.Storage) (*Handler, storage.Storage, *planCommentFakeGitHub) {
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
	svc := api.New(wrap(st), cfg, map[string]tern.Client{}, logger)
	t.Cleanup(func() { _ = svc.Close() })

	return NewHandler(svc, factory, nil, logger, WithInsecureSkipSignatureVerification()), st, fake
}

// createRunningApplyForHead records a plan and a running apply for the given
// head, making any plan comment rendered at that head apply-owned.
func createRunningApplyForHead(t *testing.T, st storage.Storage, repo string, pr int, database, environment, headSHA string) {
	t.Helper()
	createRunningApplyOfType(t, st, repo, pr, database, "mysql", environment, headSHA)
}

// createRunningApplyOfType is createRunningApplyForHead for a database of
// databaseType.
func createRunningApplyOfType(t *testing.T, st storage.Storage, repo string, pr int, database, databaseType, environment, headSHA string) {
	t.Helper()
	createRunningApply(t, st, &storage.Apply{
		Repository: repo, PullRequest: pr, Database: database, DatabaseType: databaseType, Environment: environment,
	}, headSHA)
}

// createRunningApply records a plan for headSHA and stores apply as a running
// apply of it, keeping the PR, database, environment and recorded plan
// comment the caller set on apply.
func createRunningApply(t *testing.T, st storage.Storage, apply *storage.Apply, headSHA string) {
	t.Helper()
	ctx := t.Context()

	planID, err := st.Plans().Create(ctx, &storage.Plan{
		PlanIdentifier: fmt.Sprintf("plan_%s_%s", apply.Database, headSHA),
		Database:       apply.Database,
		DatabaseType:   apply.DatabaseType,
		Repository:     apply.Repository,
		PullRequest:    apply.PullRequest,
		Environment:    apply.Environment,
		HeadSHA:        headSHA,
		CreatedAt:      time.Now(),
	})
	require.NoError(t, err)
	lock := &storage.Lock{
		DatabaseName: apply.Database,
		DatabaseType: apply.DatabaseType,
		Repository:   apply.Repository,
		PullRequest:  apply.PullRequest,
		Owner:        fmt.Sprintf("%s#%d", apply.Repository, apply.PullRequest),
	}
	require.NoError(t, st.Locks().Acquire(ctx, lock))
	lock, err = st.Locks().Get(ctx, apply.Database, apply.DatabaseType)
	require.NoError(t, err)
	apply.ApplyIdentifier = fmt.Sprintf("apply_%s_%s", apply.Database, headSHA)
	apply.LockID = lock.ID
	apply.PlanID = planID
	apply.Engine = "spirit"
	apply.State = state.Apply.Running
	_, err = st.Applies().Create(ctx, apply)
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
	shiftRecordedTimes(t, repo, "UPDATE plan_comments SET created_at = created_at - INTERVAL 1 MINUTE WHERE repository = ?")
}

// shiftRecordedTimes runs update, an UPDATE that moves recorded times of the
// repository's rows, so a test can order events that happen within one
// second of each other. update takes the canonical repository as its only
// parameter.
func shiftRecordedTimes(t *testing.T, repo, update string) {
	t.Helper()
	db, err := sql.Open("block-mysql", e2eSchemabotDSN)
	require.NoError(t, err)
	defer utils.CloseAndLog(db)
	_, err = db.ExecContext(t.Context(), update, storage.CanonicalKey(repo))
	require.NoError(t, err)
}

// planCommentEvidenceFailingStorage fails the reads that decide whether an
// apply at a later head relied on a superseded plan comment: the PR's
// applies, its plans, and the full list of the database's plan comments.
// Every other read and write passes through.
type planCommentEvidenceFailingStorage struct {
	storage.Storage
	failApplies, failPlans, failComments bool
}

func (s *planCommentEvidenceFailingStorage) Applies() storage.ApplyStore {
	return &evidenceFailingApplyStore{ApplyStore: s.Storage.Applies(), fail: s.failApplies}
}

func (s *planCommentEvidenceFailingStorage) Plans() storage.PlanStore {
	return &evidenceFailingPlanStore{PlanStore: s.Storage.Plans(), fail: s.failPlans}
}

func (s *planCommentEvidenceFailingStorage) PlanComments() storage.PlanCommentStore {
	return &evidenceFailingPlanCommentStore{PlanCommentStore: s.Storage.PlanComments(), fail: s.failComments}
}

type evidenceFailingApplyStore struct {
	storage.ApplyStore
	fail bool
}

func (s *evidenceFailingApplyStore) GetByPR(ctx context.Context, repo string, pr int) ([]*storage.Apply, error) {
	if s.fail {
		return nil, errors.New("list applies of the PR: injected failure")
	}
	return s.ApplyStore.GetByPR(ctx, repo, pr)
}

type evidenceFailingPlanStore struct {
	storage.PlanStore
	fail bool
}

func (s *evidenceFailingPlanStore) GetByPR(ctx context.Context, repo string, pr int) ([]*storage.Plan, error) {
	if s.fail {
		return nil, errors.New("list plans of the PR: injected failure")
	}
	return s.PlanStore.GetByPR(ctx, repo, pr)
}

type evidenceFailingPlanCommentStore struct {
	storage.PlanCommentStore
	fail bool
}

func (s *evidenceFailingPlanCommentStore) ListForSlot(ctx context.Context, repo string, pr int, database, databaseType string) ([]*storage.PlanComment, error) {
	if s.fail {
		return nil, errors.New("list plan comments of the slot: injected failure")
	}
	return s.PlanCommentStore.ListForSlot(ctx, repo, pr, database, databaseType)
}

// SchemaBot cannot tell whether an apply relied on a superseded plan comment
// when a storage read that decides it fails. The comment then stays on the PR
// exactly as it is, neither deleted nor minimized, and its row stays
// unretired so a later sweep decides again. Each read is failed on its own,
// in a scenario where the read succeeding would retire the comment.
func TestPlanCommentUnreadableApplyRecordLeavesTheSupersededComment(t *testing.T) {
	// An apply at shaB ran while the shaA comment was the PR's plan, so
	// reading the applies or the comments would minimize it.
	reliedOnAtLaterHead := func(t *testing.T, repo, database string, failing *planCommentEvidenceFailingStorage) {
		h, st, fake := setupPlanCommentHandlerOver(t, repo, true, func(st storage.Storage) storage.Storage {
			failing.Storage = st
			return failing
		})
		slot := planCommentSlot{Database: database, DatabaseType: "mysql", Environments: []string{"staging"}, HeadSHA: "shaA"}
		fake.setCurrentHead("shaA")
		h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaA")

		fake.setCurrentHead("shaB")
		backdatePlanComments(t, repo)
		createRunningApplyForHead(t, st, repo, 42, database, "staging", "shaB")

		slot.HeadSHA = "shaC"
		fake.setCurrentHead("shaC")
		h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaC")

		assert.Empty(t, fake.deletedCommentIDs(), "a comment whose apply record could not be read must not be deleted")
		assert.Empty(t, fake.minimizedNodes(), "a comment whose apply record could not be read is left as it is")
		assert.Equal(t, []string{"shaA", "shaC"}, unretiredHeads(t, st, repo, 42, database, "mysql"))
	}

	t.Run("the PR's applies", func(t *testing.T) {
		reliedOnAtLaterHead(t, "org/plan-retire-unreadable-applies", "unreadable_apply_orders", &planCommentEvidenceFailingStorage{failApplies: true})
	})

	t.Run("the database's plan comments", func(t *testing.T) {
		reliedOnAtLaterHead(t, "org/plan-retire-unreadable-comments", "unreadable_comment_orders", &planCommentEvidenceFailingStorage{failComments: true})
	})

	t.Run("the PR's plans", func(t *testing.T) {
		// The apply was recorded before the shaA comment's row, so only the
		// plans can say whether the comment was already on the PR.
		const repo = "org/plan-retire-unreadable-plans"
		failing := &planCommentEvidenceFailingStorage{failPlans: true}
		h, st, fake := setupPlanCommentHandlerOver(t, repo, true, func(st storage.Storage) storage.Storage {
			failing.Storage = st
			return failing
		})
		createRunningApplyForHead(t, st, repo, 42, "unreadable_plan_orders", "staging", "shaX")
		shiftRecordedTimes(t, repo, "UPDATE applies SET created_at = created_at - INTERVAL 1 MINUTE WHERE repository = ?")

		slot := planCommentSlot{Database: "unreadable_plan_orders", DatabaseType: "mysql", Environments: []string{"staging"}, HeadSHA: "shaA"}
		fake.setCurrentHead("shaA")
		h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaA")

		slot.HeadSHA = "shaC"
		fake.setCurrentHead("shaC")
		h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaC")

		assert.Empty(t, fake.deletedCommentIDs(), "a comment whose posting time could not be bounded must not be deleted")
		assert.Empty(t, fake.minimizedNodes())
		assert.Equal(t, []string{"shaA", "shaC"}, unretiredHeads(t, st, repo, 42, "unreadable_plan_orders", "mysql"))
	})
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

// The shaA comment is the plan an apply at a later head relied on, but the
// record of it is uncertain or easy to misread: its row was recorded only
// after the apply started, its environment is configured in mixed case, a
// newer comment covers only other environments, an older comment whose delete
// failed is still on the PR, or a newer comment was deleted before the apply.
// Each time the comment the apply relied on is minimized, never deleted.
func TestPlanCommentAnApplyReliedOnIsMinimizedWhateverTheRecordShows(t *testing.T) {
	t.Run("its row was recorded after the apply started", func(t *testing.T) {
		const repo = "org/plan-retire-delayed-tracking"
		h, st, fake := setupPlanCommentHandler(t, repo, true)

		_, err := st.Plans().Create(t.Context(), &storage.Plan{
			PlanIdentifier: "plan_delayed_shaA", Database: "delayed_orders", DatabaseType: "mysql",
			Repository: repo, PullRequest: 42, Environment: "staging", HeadSHA: "shaA", CreatedAt: time.Now(),
		})
		require.NoError(t, err)
		slot := planCommentSlot{Database: "delayed_orders", DatabaseType: "mysql", Environments: []string{"staging"}, HeadSHA: "shaA",
			PlanIDs: []string{"plan_delayed_shaA"}}
		fake.setCurrentHead("shaA")
		h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaA")
		shiftRecordedTimes(t, repo, "UPDATE plans SET posting_at = posting_at - INTERVAL 1 MINUTE, shown_at = shown_at - INTERVAL 1 MINUTE WHERE repository = ?")

		fake.setCurrentHead("shaB")
		createRunningApplyForHead(t, st, repo, 42, "delayed_orders", "staging", "shaB")
		// The comment was on the PR before the apply, but its row landed after.
		shiftRecordedTimes(t, repo, "UPDATE plan_comments SET created_at = created_at + INTERVAL 1 MINUTE WHERE repository = ?")

		slot.HeadSHA, slot.PlanIDs = "shaC", nil
		fake.setCurrentHead("shaC")
		h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaC")

		assert.Equal(t, []string{"IC_node1001"}, fake.minimizedNodes(),
			"the shaA comment began posting before the apply, so the apply relied on it")
		assert.Empty(t, fake.deletedCommentIDs())
	})

	t.Run("an environment configured in mixed case", func(t *testing.T) {
		const repo = "org/plan-retire-mixed-case-environment"
		h, st, fake := setupPlanCommentHandler(t, repo, true)

		slot := planCommentSlot{Database: "mixed_case_orders", DatabaseType: "mysql", Environments: []string{"Staging"}, HeadSHA: "shaA"}
		fake.setCurrentHead("shaA")
		h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaA")

		fake.setCurrentHead("shaB")
		backdatePlanComments(t, repo)
		createRunningApplyForHead(t, st, repo, 42, "mixed_case_orders", "Staging", "shaB")

		slot.HeadSHA = "shaC"
		fake.setCurrentHead("shaC")
		h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaC")

		assert.Equal(t, []string{"IC_node1001"}, fake.minimizedNodes(),
			"the apply's environment matches the comment's whatever the casing")
		assert.Empty(t, fake.deletedCommentIDs())
	})

	t.Run("a newer comment covers only other environments", func(t *testing.T) {
		const repo = "org/plan-retire-newer-other-environment"
		h, st, fake := setupPlanCommentHandler(t, repo, true)

		slot := planCommentSlot{Database: "split_orders", DatabaseType: "mysql", Environments: []string{"production", "staging"}, HeadSHA: "shaA"}
		fake.setCurrentHead("shaA")
		h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaA")

		fake.setDeleteFails(1001, true)
		productionOnly := planCommentSlot{Database: "split_orders", DatabaseType: "mysql", Environments: []string{"production"}, HeadSHA: "shaB"}
		fake.setCurrentHead("shaB")
		h.postTrackedPlanComment(repo, 42, 12345, productionOnly, "production plan at shaB")
		require.Equal(t, []string{"shaA", "shaB"}, unretiredHeads(t, st, repo, 42, "split_orders", "mysql"))

		backdatePlanComments(t, repo)
		createRunningApplyForHead(t, st, repo, 42, "split_orders", "staging", "shaB")

		fake.setDeleteFails(1001, false)
		slot.HeadSHA = "shaC"
		fake.setCurrentHead("shaC")
		h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaC")

		assert.Equal(t, []string{"IC_node1001", "IC_node1002"}, fake.minimizedNodes(),
			"the staging apply relied on the shaA comment, the newest covering staging; the shaB comment renders the apply's head")
		assert.Empty(t, fake.deletedCommentIDs())
	})

	t.Run("an older comment is still on the PR", func(t *testing.T) {
		const repo = "org/plan-retire-older-comment-visible"
		h, st, fake := setupPlanCommentHandler(t, repo, true)

		slot := planCommentSlot{Database: "layered_orders", DatabaseType: "mysql", Environments: []string{"staging"}, HeadSHA: "shaA"}
		fake.setCurrentHead("shaA")
		h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaA")

		fake.setDeleteFails(1001, true)
		slot.HeadSHA = "shaB"
		fake.setCurrentHead("shaB")
		h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaB")
		require.Equal(t, []string{"shaA", "shaB"}, unretiredHeads(t, st, repo, 42, "layered_orders", "mysql"))

		fake.setCurrentHead("shaB2")
		backdatePlanComments(t, repo)
		createRunningApplyForHead(t, st, repo, 42, "layered_orders", "staging", "shaB2")

		fake.setDeleteFails(1001, false)
		slot.HeadSHA = "shaC"
		fake.setCurrentHead("shaC")
		h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaC")

		assert.Equal(t, []string{"IC_node1002"}, fake.minimizedNodes(), "the shaB2 apply relied on the shaB comment")
		assert.Equal(t, []int64{1001}, fake.deletedCommentIDs(), "the shaB comment replaced shaA's before the apply")
	})

	t.Run("a newer comment was deleted before the apply", func(t *testing.T) {
		const repo = "org/plan-retire-newer-deleted-before-apply"
		h, st, fake := setupPlanCommentHandler(t, repo, true)

		slot := planCommentSlot{Database: "outlasting_orders", DatabaseType: "mysql", Environments: []string{"staging"}, HeadSHA: "shaA"}
		fake.setCurrentHead("shaA")
		h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaA")

		fake.setDeleteFails(1001, true)
		slot.HeadSHA = "shaB"
		fake.setCurrentHead("shaB")
		h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaB")

		// A production-only plan at shaC deletes the shaB comment, which no
		// apply acted on, and leaves the shaA comment as the newest covering
		// staging.
		productionOnly := planCommentSlot{Database: "outlasting_orders", DatabaseType: "mysql", Environments: []string{"production"}, HeadSHA: "shaC"}
		fake.setCurrentHead("shaC")
		h.postTrackedPlanComment(repo, 42, 12345, productionOnly, "production plan at shaC")
		require.Equal(t, []int64{1002}, fake.deletedCommentIDs())
		require.Equal(t, []string{"shaA", "shaC"}, unretiredHeads(t, st, repo, 42, "outlasting_orders", "mysql"))

		backdatePlanComments(t, repo)
		createRunningApplyForHead(t, st, repo, 42, "outlasting_orders", "staging", "shaC")

		fake.setDeleteFails(1001, false)
		slot.HeadSHA, slot.Environments = "shaD", []string{"production", "staging"}
		fake.setCurrentHead("shaD")
		h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaD")

		assert.Equal(t, []string{"IC_node1001", "IC_node1003"}, fake.minimizedNodes(),
			"the staging apply relied on the shaA comment once the shaB comment was gone; the shaC comment renders the apply's head")
		assert.Equal(t, []int64{1002}, fake.deletedCommentIDs())
	})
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

	t.Run("the apply was made before the comment posted", func(t *testing.T) {
		const repo = "org/plan-retire-apply-before-comment"
		h, st, fake := setupPlanCommentHandler(t, repo, true)

		createRunningApplyForHead(t, st, repo, 42, "earlier_orders", "staging", "shaX")
		shiftRecordedTimes(t, repo, "UPDATE applies SET created_at = created_at - INTERVAL 1 MINUTE WHERE repository = ?")

		slot := planCommentSlot{Database: "earlier_orders", DatabaseType: "mysql", Environments: []string{"staging"}, HeadSHA: "shaA"}
		fake.setCurrentHead("shaA")
		h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaA")

		slot.HeadSHA = "shaC"
		fake.setCurrentHead("shaC")
		h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaC")

		assert.Equal(t, []int64{1001}, fake.deletedCommentIDs(), "an apply made before the shaA comment posted cannot have relied on it")
		assert.Empty(t, fake.minimizedNodes())
	})

	t.Run("the apply is to a database of another type", func(t *testing.T) {
		const repo = "org/plan-retire-other-database-type"
		h, st, fake := setupPlanCommentHandler(t, repo, true)

		slot := planCommentSlot{Database: "typed_orders", DatabaseType: "mysql", Environments: []string{"staging"}, HeadSHA: "shaA"}
		fake.setCurrentHead("shaA")
		h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaA")

		fake.setCurrentHead("shaB")
		backdatePlanComments(t, repo)
		createRunningApplyOfType(t, st, repo, 42, "typed_orders", "vitess", "staging", "shaB")

		slot.HeadSHA = "shaC"
		fake.setCurrentHead("shaC")
		h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaC")

		assert.Equal(t, []int64{1001}, fake.deletedCommentIDs(), "an apply to the Vitess database did not rely on the MySQL database's comment")
		assert.Empty(t, fake.minimizedNodes())
	})

	t.Run("the newer comment the apply relied on was minimized since", func(t *testing.T) {
		const repo = "org/plan-retire-relied-on-comment-retired"
		h, st, fake := setupPlanCommentHandler(t, repo, true)

		slot := planCommentSlot{Database: "retired_orders", DatabaseType: "mysql", Environments: []string{"staging"}, HeadSHA: "shaA"}
		fake.setCurrentHead("shaA")
		h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaA")

		fake.setDeleteFails(1001, true)
		slot.HeadSHA = "shaB"
		fake.setCurrentHead("shaB")
		h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaB")

		// The shaB2 apply runs while the shaB comment is the plan the PR shows.
		backdatePlanComments(t, repo)
		fake.setCurrentHead("shaB2")
		createRunningApplyForHead(t, st, repo, 42, "retired_orders", "staging", "shaB2")
		shiftRecordedTimes(t, repo, "UPDATE applies SET created_at = created_at - INTERVAL 30 SECOND WHERE repository = ?")

		slot.HeadSHA = "shaC"
		fake.setCurrentHead("shaC")
		h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaC")
		require.Equal(t, []string{"IC_node1002"}, fake.minimizedNodes(), "the shaB comment the apply relied on is minimized")
		require.Equal(t, []string{"shaA", "shaC"}, unretiredHeads(t, st, repo, 42, "retired_orders", "mysql"),
			"the injected failure still leaves the shaA comment on the PR")

		fake.setDeleteFails(1001, false)
		slot.HeadSHA = "shaD"
		fake.setCurrentHead("shaD")
		h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaD")

		assert.Equal(t, []int64{1001, 1003}, fake.deletedCommentIDs(),
			"the apply relied on the shaB comment, minimized since, so the shaA comment is still deleted")
		assert.Equal(t, []string{"IC_node1002"}, fake.minimizedNodes())
		assert.Equal(t, []string{"shaD"}, unretiredHeads(t, st, repo, 42, "retired_orders", "mysql"))
	})
}

// twoVisiblePlanComments is a PR whose database shows two staging plan
// comments: one at shaA, and one at shaB whose sweep failed to delete the
// shaA comment, so both stay on the PR.
type twoVisiblePlanComments struct {
	h            *Handler
	st           storage.Storage
	fake         *planCommentFakeGitHub
	shaA, shaB   int64
	databaseSlot planCommentDatabase
}

// postTwoVisiblePlanComments posts the two comments of a
// twoVisiblePlanComments on a fresh handler and records their storage IDs.
func postTwoVisiblePlanComments(t *testing.T, repo, database string) *twoVisiblePlanComments {
	t.Helper()
	h, st, fake := setupPlanCommentHandler(t, repo, true)
	slot := planCommentSlot{Database: database, DatabaseType: "mysql", Environments: []string{"staging"}, HeadSHA: "shaA"}
	fake.setCurrentHead("shaA")
	h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaA")
	fake.setDeleteFails(1001, true)
	slot.HeadSHA = "shaB"
	fake.setCurrentHead("shaB")
	h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaB")
	fake.setDeleteFails(1001, false)

	comments, err := st.PlanComments().ListUnretiredForSlot(t.Context(), repo, 42, database, "mysql")
	require.NoError(t, err)
	require.Len(t, comments, 2, "the injected failure leaves the shaA comment on the PR")
	return &twoVisiblePlanComments{
		h: h, st: st, fake: fake,
		shaA: comments[0].ID, shaB: comments[1].ID,
		databaseSlot: planCommentDatabase{planCommentPR: planCommentPR{repo: repo, pr: 42}, database: database, databaseType: "mysql"},
	}
}

// createStagingApply stores a running staging apply at shaB2 that recorded
// planCommentID, zero for none.
func (p *twoVisiblePlanComments) createStagingApply(t *testing.T, planCommentID int64) {
	t.Helper()
	createRunningApply(t, p.st, &storage.Apply{
		Repository: p.databaseSlot.repo, PullRequest: 42, Database: p.databaseSlot.database, DatabaseType: "mysql", Environment: "staging",
		PlanCommentID: planCommentID,
	}, "shaB2")
}

// postAtShaC posts the staging plan comment at shaC that supersedes both.
func (p *twoVisiblePlanComments) postAtShaC() {
	p.fake.setCurrentHead("shaC")
	p.h.postTrackedPlanComment(p.databaseSlot.repo, 42, 12345, planCommentSlot{
		Database: p.databaseSlot.database, DatabaseType: "mysql", Environments: []string{"staging"}, HeadSHA: "shaC",
	}, "plan at shaC")
}

// An apply records the plan comment the PR showed when it was made, and
// clean-up follows that record even where recorded times point at another
// comment. Comments at shaA and shaB are both on the PR, and an apply at
// shaB2 runs before a comment at shaC supersedes them both. An apply that
// recorded no comment, as an older release made, is still judged by recorded
// times.
func TestPlanCommentCleanupFollowsThePlanCommentTheApplyRecorded(t *testing.T) {
	t.Run("the apply recorded the older comment though the newer one was recorded first", func(t *testing.T) {
		// The apply read the PR's comments before the shaB comment was
		// recorded, so it acted on the shaA comment, but recorded times put
		// the shaB comment on the PR first.
		const repo = "org/plan-retire-recorded-older-comment"
		p := postTwoVisiblePlanComments(t, repo, "recorded_orders")
		backdatePlanComments(t, repo)
		p.createStagingApply(t, p.shaA)

		p.postAtShaC()

		assert.Equal(t, []string{"IC_node1001"}, p.fake.minimizedNodes(), "the shaA comment the apply recorded is minimized")
		assert.Equal(t, []int64{1002}, p.fake.deletedCommentIDs(), "the apply did not act on the shaB comment")
	})

	t.Run("the apply recorded the newer comment though recorded times put it after the apply", func(t *testing.T) {
		const repo = "org/plan-retire-recorded-newer-comment"
		p := postTwoVisiblePlanComments(t, repo, "recorded_late_orders")
		p.fake.setCurrentHead("shaB2")
		recorded := p.h.planCommentAppliedFrom(t.Context(), p.databaseSlot, "staging")
		require.Equal(t, p.shaB, recorded, "an apply acts on the newest comment covering its environment")
		p.createStagingApply(t, recorded)
		backdatePlanComments(t, repo)
		shiftRecordedTimes(t, repo, "UPDATE plan_comments SET created_at = created_at + INTERVAL 2 MINUTE WHERE repository = ? AND github_comment_id = 1002")

		p.postAtShaC()

		assert.Equal(t, []string{"IC_node1002"}, p.fake.minimizedNodes(), "the shaB comment the apply recorded is minimized")
		assert.Equal(t, []int64{1001}, p.fake.deletedCommentIDs(), "the apply did not act on the shaA comment")
	})

	t.Run("an apply that recorded no comment is judged by recorded times", func(t *testing.T) {
		const repo = "org/plan-retire-unrecorded-comment"
		p := postTwoVisiblePlanComments(t, repo, "unrecorded_orders")
		backdatePlanComments(t, repo)
		p.createStagingApply(t, 0)

		p.postAtShaC()

		assert.Equal(t, []string{"IC_node1002"}, p.fake.minimizedNodes(),
			"recorded times put the shaB comment on the PR before the apply, so the apply relied on it")
		assert.Equal(t, []int64{1001}, p.fake.deletedCommentIDs())
	})

	t.Run("an apply made while the PR shows no comment for its environment records none", func(t *testing.T) {
		p := postTwoVisiblePlanComments(t, "org/plan-retire-no-comment-to-record", "uncovered_orders")

		recorded := p.h.planCommentAppliedFrom(t.Context(), p.databaseSlot, "production")
		assert.Zero(t, recorded, "no comment on the PR covers production")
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

// planCommentApplyReadHookStorage runs afterRead once each read of the PR's
// applies has returned its rows, numbering the reads from one. The read still
// returns the rows it read, so afterRead can store an apply that the read
// already missed, or fail the read, at an exact point in a sweep. Every other
// read and write passes through, except that markErr and unmarkErr, when set,
// are returned by MarkDeleted and UnmarkDeleted in place of the write.
type planCommentApplyReadHookStorage struct {
	storage.Storage
	afterRead func(read int) error
	reads     int
	markErr   error
	unmarkErr error
}

func (s *planCommentApplyReadHookStorage) Applies() storage.ApplyStore {
	return &applyReadHookStore{ApplyStore: s.Storage.Applies(), owner: s}
}

func (s *planCommentApplyReadHookStorage) PlanComments() storage.PlanCommentStore {
	return &planCommentMarkHookStore{PlanCommentStore: s.Storage.PlanComments(), owner: s}
}

type planCommentMarkHookStore struct {
	storage.PlanCommentStore
	owner *planCommentApplyReadHookStorage
}

func (s *planCommentMarkHookStore) MarkDeleted(ctx context.Context, id int64) (bool, error) {
	if s.owner.markErr != nil {
		return false, s.owner.markErr
	}
	return s.PlanCommentStore.MarkDeleted(ctx, id)
}

func (s *planCommentMarkHookStore) UnmarkDeleted(ctx context.Context, id int64) error {
	if s.owner.unmarkErr != nil {
		return s.owner.unmarkErr
	}
	return s.PlanCommentStore.UnmarkDeleted(ctx, id)
}

type applyReadHookStore struct {
	storage.ApplyStore
	owner *planCommentApplyReadHookStorage
}

func (s *applyReadHookStore) GetByPR(ctx context.Context, repo string, pr int) ([]*storage.Apply, error) {
	applies, err := s.ApplyStore.GetByPR(ctx, repo, pr)
	if err != nil {
		return nil, err
	}
	s.owner.reads++
	if s.owner.afterRead != nil {
		if hookErr := s.owner.afterRead(s.owner.reads); hookErr != nil {
			return nil, hookErr
		}
	}
	return applies, nil
}

// setupSupersededSweepOverApplyReads posts a staging plan comment at shaA, then
// returns the slot of a shaB comment covering only production, which supersedes
// the shaA comment by being for another head without being the plan the PR
// shows for staging. Posting the shaB comment sweeps the shaA comment, and the
// returned hook storage lets the test act between the sweep's reads.
func setupSupersededSweepOverApplyReads(t *testing.T, repo, database string) (*Handler, storage.Storage, *planCommentFakeGitHub, *planCommentApplyReadHookStorage, planCommentSlot) {
	t.Helper()
	hooked := &planCommentApplyReadHookStorage{}
	h, st, fake := setupPlanCommentHandlerOver(t, repo, true, func(st storage.Storage) storage.Storage {
		hooked.Storage = st
		return hooked
	})
	slot := planCommentSlot{Database: database, DatabaseType: "mysql", Environments: []string{"staging"}, HeadSHA: "shaA"}
	fake.setCurrentHead("shaA")
	h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaA")
	require.Equal(t, 0, hooked.reads, "the first comment has nothing to supersede, so nothing has read the applies yet")

	slot.HeadSHA = "shaB"
	slot.Environments = []string{"production"}
	fake.setCurrentHead("shaB")
	return h, st, fake, hooked, slot
}

// A sweep reads the PR's applies once and then retires each superseded
// comment, and an apply can be stored after that read. The apply is made while
// the staging plan comment is still the plan the PR shows for staging, so it
// relied on that comment. Marking the comment deleted and reading the applies
// again finds the apply, so the comment is minimized and stays expandable
// instead of being deleted.
func TestPlanCommentAnApplyStoredAfterTheSweepReadTheAppliesIsNotDeleted(t *testing.T) {
	const repo = "org/plan-retire-apply-after-read"
	const database = "apply_after_read_orders"
	h, st, fake, hooked, slot := setupSupersededSweepOverApplyReads(t, repo, database)
	hooked.afterRead = func(read int) error {
		if read == 1 {
			createRunningApplyForHead(t, st, repo, 42, database, "staging", "shaX")
		}
		return nil
	}

	h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaB")

	assert.Equal(t, 2, hooked.reads, "the sweep reads the applies again after marking the comment deleted")
	assert.Empty(t, fake.deletedCommentIDs(), "a comment an apply relied on must never be deleted")
	assert.Equal(t, []string{"IC_node1001"}, fake.minimizedNodes(), "the comment the apply relied on is minimized")
	comments, err := st.PlanComments().ListForSlot(t.Context(), repo, 42, database, "mysql")
	require.NoError(t, err)
	require.Len(t, comments, 2)
	assert.Equal(t, int64(1001), comments[0].GitHubCommentID)
	assert.Nil(t, comments[0].DeletedAt, "the comment is still on the PR, so its row is not left marked deleted")
	assert.NotNil(t, comments[0].MinimizedAt)
}

// The row is marked deleted before GitHub is asked to delete the comment, so
// anything that lists the slot's unretired comments while the delete is in
// flight, as the apply path does to find the plan the PR showed, no longer sees
// it.
func TestPlanCommentIsRetiredInStorageBeforeGitHubDeletesIt(t *testing.T) {
	const repo = "org/plan-retire-mark-before-delete"
	const database = "mark_before_delete_orders"
	h, st, fake, _, slot := setupSupersededSweepOverApplyReads(t, repo, database)
	var shownDuringDelete []string
	fake.onDelete = func() {
		comments, err := st.PlanComments().ListUnretiredForSlot(t.Context(), repo, 42, database, "mysql")
		assert.NoError(t, err)
		for _, c := range comments {
			shownDuringDelete = append(shownDuringDelete, c.HeadSHA)
		}
	}

	h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaB")

	assert.Equal(t, []int64{1001}, fake.deletedCommentIDs())
	assert.Equal(t, []string{"shaB"}, shownDuringDelete, "the comment being deleted is already retired in storage")
}

// When the second read of the applies fails, SchemaBot cannot tell whether an
// apply relied on the comment. It leaves the comment on the PR, unmarked so a
// later sweep decides again, and deletes nothing.
func TestPlanCommentUnreadableSecondApplyReadLeavesTheCommentAndItsRow(t *testing.T) {
	const repo = "org/plan-retire-second-read-fails"
	const database = "second_read_fails_orders"
	h, st, fake, hooked, slot := setupSupersededSweepOverApplyReads(t, repo, database)
	hooked.afterRead = func(read int) error {
		if read == 2 {
			return errors.New("list applies of the PR: injected failure")
		}
		return nil
	}

	h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaB")

	assert.Empty(t, fake.deletedCommentIDs(), "a comment whose apply record could not be read must not be deleted")
	assert.Empty(t, fake.minimizedNodes())
	assert.Equal(t, []string{"shaA", "shaB"}, unretiredHeads(t, st, repo, 42, database, "mysql"),
		"the comment's row is unmarked, so the next sweep decides again")
}

// The second read of the applies fails and the deleted mark cannot be cleared
// either. No later sweep lists a marked comment, so SchemaBot minimizes it
// rather than leave a superseded plan expanded on the PR, and deletes nothing.
func TestPlanCommentWhoseMarkCannotBeClearedIsMinimized(t *testing.T) {
	const repo = "org/plan-retire-unmark-fails"
	const database = "unmark_fails_orders"
	h, _, fake, hooked, slot := setupSupersededSweepOverApplyReads(t, repo, database)
	hooked.unmarkErr = errors.New("clear the deleted mark: injected failure")
	hooked.afterRead = func(read int) error {
		if read == 2 {
			return errors.New("list applies of the PR: injected failure")
		}
		return nil
	}

	h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaB")

	assert.Empty(t, fake.deletedCommentIDs())
	assert.Equal(t, []string{"IC_node1001"}, fake.minimizedNodes())
}

// An apply relied on the comment, so it is minimized, and clearing its
// deleted mark fails. The comment is still minimized: the minimize does not
// depend on the mark being cleared.
func TestPlanCommentAnApplyReliedOnIsMinimizedWhenItsMarkCannotBeCleared(t *testing.T) {
	const repo = "org/plan-retire-actioned-unmark-fails"
	const database = "actioned_unmark_fails_orders"
	h, st, fake, hooked, slot := setupSupersededSweepOverApplyReads(t, repo, database)
	hooked.unmarkErr = errors.New("clear the deleted mark: injected failure")
	hooked.afterRead = func(read int) error {
		if read == 1 {
			createRunningApplyForHead(t, st, repo, 42, database, "staging", "shaX")
		}
		return nil
	}

	h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaB")

	assert.Empty(t, fake.deletedCommentIDs(), "a comment an apply relied on must never be deleted")
	assert.Equal(t, []string{"IC_node1001"}, fake.minimizedNodes())
}

// Recording the deletion fails, and the mark may have committed anyway, in
// which case no later sweep lists the comment. SchemaBot deletes nothing and
// minimizes the comment, so it does not stay expanded on the PR.
func TestPlanCommentWhoseDeleteMarkFailsIsMinimizedNotDeleted(t *testing.T) {
	const repo = "org/plan-retire-mark-fails"
	const database = "mark_fails_orders"
	h, _, fake, hooked, slot := setupSupersededSweepOverApplyReads(t, repo, database)
	hooked.markErr = errors.New("mark the comment deleted: injected failure")

	h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaB")

	assert.Empty(t, fake.deletedCommentIDs(), "nothing is deleted without its storage mark")
	assert.Equal(t, []string{"IC_node1001"}, fake.minimizedNodes())
	assert.Equal(t, 1, hooked.reads, "the sweep does not re-check a comment it never marked")
}

// Two sweeps of the slot list the same superseded comment, and the other one
// marks it deleted first. This sweep's mark stamps nothing, so it leaves the
// comment to the sweep that owns the mark: it deletes nothing, minimizes
// nothing, and does not clear that sweep's mark.
func TestPlanCommentMarkedByAnotherSweepIsLeftToThatSweep(t *testing.T) {
	const repo = "org/plan-retire-other-sweep"
	const database = "other_sweep_orders"
	h, st, fake, hooked, slot := setupSupersededSweepOverApplyReads(t, repo, database)
	hooked.afterRead = func(read int) error {
		if read == 1 {
			comments, err := st.PlanComments().ListUnretiredForSlot(t.Context(), repo, 42, database, "mysql")
			require.NoError(t, err)
			require.Len(t, comments, 2)
			require.Equal(t, "shaA", comments[0].HeadSHA)
			require.True(t, storagetest.MarkPlanCommentDeleted(t, st, comments[0].ID), "the other sweep owns the mark")
		}
		return nil
	}

	h.postTrackedPlanComment(repo, 42, 12345, slot, "plan at shaB")

	assert.Empty(t, fake.deletedCommentIDs())
	assert.Empty(t, fake.minimizedNodes())
	assert.Equal(t, 1, hooked.reads, "the sweep does not re-check a comment another sweep owns")
	comments, err := st.PlanComments().ListForSlot(t.Context(), repo, 42, database, "mysql")
	require.NoError(t, err)
	require.Len(t, comments, 2)
	assert.NotNil(t, comments[0].DeletedAt, "the other sweep's mark stays")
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

// Two plans of one head and environment begin posting one after the other.
// The older plan's GitHub request is still in flight when the newer plan posts,
// records its row and sweeps, so the older comment's row is written last and
// gets the higher ID. Retirement follows when each comment began posting, not
// row IDs: the older comment retires itself, and the newer plan's comment
// stays the PR's answer, as the posting stamps an automatic apply reads say.
func TestPlanCommentThatBeganPostingFirstNeverRetiresANewerOne(t *testing.T) {
	const repo = "org/plan-retire-posting-order"
	h, st, fake := setupPlanCommentHandler(t, repo, true)
	for _, id := range []string{"plan_older", "plan_newer"} {
		_, err := st.Plans().Create(t.Context(), &storage.Plan{
			PlanIdentifier: id, Database: "orders", DatabaseType: "mysql",
			Repository: repo, PullRequest: 42, Environment: "staging", HeadSHA: "sha2", CreatedAt: time.Now(),
		})
		require.NoError(t, err)
	}
	slot := func(planID string) planCommentSlot {
		return planCommentSlot{Database: "orders", DatabaseType: "mysql", Environments: []string{"staging"}, HeadSHA: "sha2",
			PlanIDs: []string{planID}}
	}
	fake.setCurrentHead("sha2")
	fake.beforeFirstCreate = func() {
		h.postTrackedPlanComment(repo, 42, 12345, slot("plan_newer"), "newer plan at sha2")
	}

	h.postTrackedPlanComment(repo, 42, 12345, slot("plan_older"), "older plan at sha2")

	older, err := st.Plans().Get(t.Context(), "plan_older")
	require.NoError(t, err)
	newer, err := st.Plans().Get(t.Context(), "plan_newer")
	require.NoError(t, err)
	require.NotNil(t, older.PostingAt)
	require.NotNil(t, newer.PostingAt)
	require.True(t, newer.PostingAt.After(*older.PostingAt), "the newer plan began posting second")
	assert.Equal(t, []int64{1002}, fake.deletedCommentIDs(),
		"the older comment, whose request returned last, is the one retired")
	assert.Empty(t, fake.minimizedNodes())
	comments, err := st.PlanComments().ListUnretiredForSlot(t.Context(), repo, 42, "orders", "mysql")
	require.NoError(t, err)
	require.Len(t, comments, 1)
	assert.Equal(t, int64(1001), comments[0].GitHubCommentID, "the newer plan's comment stays the PR's answer")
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
