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
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/spirit/pkg/utils"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/clock"
	"github.com/block/schemabot/pkg/engine"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/storage/mysqlstore"
	"github.com/block/schemabot/pkg/tern"
	"github.com/block/schemabot/pkg/webhook/templates"
)

// commentCapture records all GitHub comment API calls (creates and edits) and
// remembers the latest body per comment ID so GET reads return what was written.
type commentCapture struct {
	creates chan commentCreate
	edits   chan commentEdit
	nextID  atomic.Int64

	mu     sync.Mutex
	bodies map[int64]string
	// createdAt, when set, is returned as every edited comment's created_at,
	// the way GitHub reports when the comment was first posted.
	createdAt time.Time
	// failEdits makes every PATCH fail with a server error.
	failEdits bool
	// editFailures makes PATCHes of one comment fail with the given status,
	// while edits of every other comment land.
	editFailures map[int64]int
}

func (c *commentCapture) setCreatedAt(at time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.createdAt = at
}

func (c *commentCapture) setFailEdits(fail bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.failEdits = fail
}

// failEditsOf makes every edit of commentID fail with status until
// clearEditFailure is called; edits of other comments are unaffected.
func (c *commentCapture) failEditsOf(commentID int64, status int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.editFailures == nil {
		c.editFailures = make(map[int64]int)
	}
	c.editFailures[commentID] = status
}

func (c *commentCapture) clearEditFailure(commentID int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.editFailures, commentID)
}

// editBehavior returns the created_at to report and the status an edit of
// commentID fails with, 0 when it succeeds.
func (c *commentCapture) editBehavior(commentID int64) (time.Time, int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.failEdits {
		return c.createdAt, http.StatusInternalServerError
	}
	return c.createdAt, c.editFailures[commentID]
}

func (c *commentCapture) setBody(commentID int64, body string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.bodies[commentID] = body
}

// deleteComment removes a comment, so GitHub reads and edits of it return
// 404 the way they do after a person deletes it.
func (c *commentCapture) deleteComment(commentID int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.bodies, commentID)
}

// bufferedEdits drains and returns the edits captured so far, in order. The
// observer edits synchronously, so after OnProgress returns this is every
// edit that tick made.
func bufferedEdits(capture *commentCapture) []commentEdit {
	var edits []commentEdit
	for range len(capture.edits) {
		edits = append(edits, <-capture.edits)
	}
	return edits
}

func (c *commentCapture) body(commentID int64) (string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	body, ok := c.bodies[commentID]
	return body, ok
}

type commentCreate struct {
	Body string
	ID   int64
}

type commentEdit struct {
	CommentID int64
	Body      string
}

// setupFakeGitHubForComments creates a mock GitHub server that captures comment creates and edits.
// It handles any repo/PR combination via wildcard routing.
func setupFakeGitHubForComments(t *testing.T) (*ghclient.InstallationClient, *commentCapture) {
	t.Helper()

	capture := &commentCapture{
		creates: make(chan commentCreate, 20),
		edits:   make(chan commentEdit, 20),
		bodies:  make(map[int64]string),
	}
	capture.nextID.Store(1000)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	// Create comment — match any repo/PR via prefix
	mux.HandleFunc("POST /repos/", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Body string `json:"body"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		id := capture.nextID.Add(1) - 1
		capture.setBody(id, body.Body)
		capture.creates <- commentCreate{Body: body.Body, ID: id}
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": id})
	})

	// Read comment — the observer loads a superseded comment's body before
	// freezing it into a collapsed details block.
	mux.HandleFunc("GET /repos/", func(w http.ResponseWriter, r *http.Request) {
		var commentID int64
		parts := splitPath(r.URL.Path)
		if len(parts) >= 6 {
			_, _ = fmt.Sscanf(parts[5], "%d", &commentID)
		}
		body, ok := capture.body(commentID)
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": commentID, "body": body})
	})

	// Edit comment — match any repo/comment ID via prefix
	mux.HandleFunc("PATCH /repos/", func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.Path
		var commentID int64
		// Try to extract comment ID from paths like /repos/{owner}/{repo}/issues/comments/{id}
		parts := splitPath(path)
		if len(parts) >= 6 {
			_, _ = fmt.Sscanf(parts[5], "%d", &commentID)
		}

		var body struct {
			Body string `json:"body"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		createdAt, failStatus := capture.editBehavior(commentID)
		if failStatus != 0 {
			w.WriteHeader(failStatus)
			return
		}
		capture.setBody(commentID, body.Body)
		capture.edits <- commentEdit{CommentID: commentID, Body: body.Body}
		w.WriteHeader(http.StatusOK)
		resp := map[string]any{"id": commentID}
		if !createdAt.IsZero() {
			resp["created_at"] = createdAt.UTC().Format(time.RFC3339)
		}
		_ = json.NewEncoder(w).Encode(resp)
	})

	client := newFakeGitHubClient(t, server.URL)
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	installClient := ghclient.NewInstallationClient(client, logger)

	return installClient, capture
}

// splitPath splits a URL path into segments, filtering empty strings.
func splitPath(path string) []string {
	var parts []string
	for p := range strings.SplitSeq(path, "/") {
		if p != "" {
			parts = append(parts, p)
		}
	}
	return parts
}

// TestE2EApplyCommentLifecycle tests the full comment lifecycle:
// 1. Post progress comment
// 2. Edit progress comment on state change
// 3. Edit progress comment to final state
// 4. Post summary comment
func TestE2EApplyCommentLifecycle(t *testing.T) {
	ctx := t.Context()

	// Set up SchemaBot storage
	schemabotDB, err := sql.Open("block-mysql", e2eSchemabotDSN)
	require.NoError(t, err)
	t.Cleanup(func() { utils.CloseAndLog(schemabotDB) })

	st := mysqlstore.New(schemabotDB)

	// Clean up stale data
	_, _ = schemabotDB.ExecContext(ctx, "DELETE FROM apply_comments")
	_, _ = schemabotDB.ExecContext(ctx, "DELETE FROM tasks WHERE repository = 'org/repo'")
	_, _ = schemabotDB.ExecContext(ctx, "DELETE FROM applies WHERE repository = 'org/repo'")
	_, _ = schemabotDB.ExecContext(ctx, "DELETE FROM locks WHERE repository = 'org/repo'")

	// Create lock, apply, and tasks in storage
	lock := &storage.Lock{
		DatabaseName: "e2e_comment_db",
		DatabaseType: "mysql",
		Repository:   "org/repo",
		PullRequest:  42,
		Owner:        "org/repo#42",
	}
	require.NoError(t, st.Locks().Acquire(ctx, lock))
	lock, err = st.Locks().Get(ctx, "e2e_comment_db", "mysql")
	require.NoError(t, err)

	apply := &storage.Apply{
		ApplyIdentifier: fmt.Sprintf("apply_e2e_comment_%d", time.Now().UnixNano()),
		LockID:          lock.ID,
		PlanID:          1,
		Database:        "e2e_comment_db",
		DatabaseType:    "mysql",
		Repository:      "org/repo",
		PullRequest:     42,
		Environment:     "staging",
		InstallationID:  12345,
		Engine:          "spirit",
		State:           state.Apply.Pending,
	}
	applyID, err := st.Applies().Create(ctx, apply)
	require.NoError(t, err)
	apply.ID = applyID
	apply.LeaseOwner = "comment-test-driver"
	apply.LeaseToken = "comment-test-token"
	leaseAcquiredAt := time.Now()
	apply.LeaseAcquiredAt = &leaseAcquiredAt
	_, err = schemabotDB.ExecContext(ctx, `
		UPDATE applies
		SET lease_owner = ?, lease_token = ?, lease_acquired_at = ?
		WHERE id = ?
	`, apply.LeaseOwner, apply.LeaseToken, leaseAcquiredAt, applyID)
	require.NoError(t, err)

	// Create tasks for the apply
	now := time.Now()
	task1 := &storage.Task{
		TaskIdentifier: fmt.Sprintf("task_e2e_1_%d", now.UnixNano()),
		ApplyID:        applyID,
		PlanID:         1,
		Database:       "e2e_comment_db",
		DatabaseType:   "mysql",
		Engine:         "spirit",
		Repository:     "org/repo",
		PullRequest:    42,
		Environment:    "staging",
		State:          state.Task.Pending,
		TableName:      "users",
		DDL:            "ALTER TABLE users ADD COLUMN email VARCHAR(255)",
		DDLAction:      "alter",
		CreatedAt:      now,
		UpdatedAt:      now,
	}
	_, err = st.Tasks().Create(ctx, task1)
	require.NoError(t, err)

	// Set up fake GitHub and handler
	installClient, capture := setupFakeGitHubForComments(t)
	factory := &fakeClientFactory{client: installClient}
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))

	serverConfig := &api.ServerConfig{}
	svc := api.New(st, serverConfig, map[string]tern.Client{}, logger)
	t.Cleanup(func() { _ = svc.Close() })

	h := NewHandler(svc, factory, nil, logger, WithInsecureSkipSignatureVerification())

	// Step 1: Post initial progress comment
	h.postAndTrackComment(ctx, "org/repo", 42, 12345, apply, state.Comment.Progress, "Initial progress")

	// Verify create was captured
	var progressCommentID int64
	select {
	case created := <-capture.creates:
		assert.Equal(t, "Initial progress", created.Body)
		progressCommentID = created.ID
	case <-time.After(5 * time.Second):
		require.FailNow(t, "timed out waiting for progress comment create")
	}

	// Verify it was stored in apply_comments
	comment, err := st.ApplyComments().Get(ctx, applyID, state.Comment.Progress)
	require.NoError(t, err)
	require.NotNil(t, comment)
	assert.Equal(t, progressCommentID, comment.GitHubCommentID)

	// Step 2: Edit the progress comment via observer
	obs := NewCommentObserver(CommentObserverConfig{
		GHClient:       factory,
		Storage:        st,
		Repo:           "org/repo",
		PR:             42,
		InstallationID: 12345,
		ApplyID:        applyID,
		Logger:         logger,
	})
	obs.editTrackedComment(apply, state.Comment.Progress, "Updated progress: running 45%")

	select {
	case edited := <-capture.edits:
		assert.Equal(t, progressCommentID, edited.CommentID)
		assert.Equal(t, "Updated progress: running 45%", edited.Body)
	case <-time.After(5 * time.Second):
		require.FailNow(t, "timed out waiting for progress comment edit")
	}

	// Step 3: Verify active comment resolves to progress (no cutover yet)
	active, err := st.ApplyComments().Get(ctx, applyID, state.Comment.Cutover)
	require.NoError(t, err)
	if active == nil {
		active, err = st.ApplyComments().Get(ctx, applyID, state.Comment.Progress)
		require.NoError(t, err)
	}
	require.NotNil(t, active)
	assert.Equal(t, state.Comment.Progress, active.CommentState)
	assert.Equal(t, progressCommentID, active.GitHubCommentID)

	// Step 4: Post cutover comment (simulating defer_cutover)
	h.postAndTrackComment(ctx, "org/repo", 42, 12345, apply, state.Comment.Cutover, "Cutover ready")

	var cutoverCommentID int64
	select {
	case created := <-capture.creates:
		assert.Equal(t, "Cutover ready", created.Body)
		cutoverCommentID = created.ID
	case <-time.After(5 * time.Second):
		require.FailNow(t, "timed out waiting for cutover comment create")
	}

	// Step 5: Verify active comment now resolves to cutover
	active, err = st.ApplyComments().Get(ctx, applyID, state.Comment.Cutover)
	require.NoError(t, err)
	require.NotNil(t, active)
	assert.Equal(t, state.Comment.Cutover, active.CommentState)
	assert.Equal(t, cutoverCommentID, active.GitHubCommentID)

	// Step 6: Edit cutover comment via observer
	obs.editTrackedComment(apply, state.Comment.Cutover, "Cutover in progress")

	select {
	case edited := <-capture.edits:
		assert.Equal(t, cutoverCommentID, edited.CommentID)
		assert.Equal(t, "Cutover in progress", edited.Body)
	case <-time.After(5 * time.Second):
		require.FailNow(t, "timed out waiting for cutover comment edit")
	}

	// Step 7: Post summary comment (terminal state)
	h.postAndTrackComment(ctx, "org/repo", 42, 12345, apply, state.Comment.Summary, "Schema change completed")

	var summaryCommentID int64
	select {
	case created := <-capture.creates:
		assert.Equal(t, "Schema change completed", created.Body)
		summaryCommentID = created.ID
	case <-time.After(5 * time.Second):
		require.FailNow(t, "timed out waiting for summary comment create")
	}

	// Step 8: Verify all three comments are stored
	allComments, err := st.ApplyComments().ListByApply(ctx, applyID)
	require.NoError(t, err)
	require.Len(t, allComments, 3)

	commentStates := make(map[string]int64)
	for _, c := range allComments {
		commentStates[c.CommentState] = c.GitHubCommentID
	}
	assert.Equal(t, progressCommentID, commentStates[state.Comment.Progress])
	assert.Equal(t, cutoverCommentID, commentStates[state.Comment.Cutover])
	assert.Equal(t, summaryCommentID, commentStates[state.Comment.Summary])
}

// When a stopped apply resumes, the observer posts a fresh progress comment and
// tracks that as the live one, rather than re-editing the comment frozen at
// "Stopped". The prior progress comment is folded into a collapsed details
// block pointing at its successor — keeping the pre-stop record on the PR
// without looking live — the stopped summary marker is consumed, and later
// progress edits land on the new comment.
func TestE2EResumeRotatesProgressComment(t *testing.T) {
	ctx := t.Context()

	// The apply has just been started again after a stop: the data plane accepted
	// the start, so the apply is in the Resuming window (it may still report stopped
	// briefly) before it transitions to Running. The task is copying again after
	// resume.
	f := setupApplyCommentFixture(t, applyCommentFixtureParams{
		repo:       "org/repo-rotate",
		pr:         142,
		database:   "e2e_rotate_db",
		applyState: state.Apply.Resuming,
	})
	st, apply, task, capture, h := f.st, f.apply, f.task, f.capture, f.handler

	// Seed the pre-resume comments left by the stop: the progress comment frozen at
	// "Stopped" and the stopped summary marker that signals a resume is in progress.
	h.postAndTrackComment(ctx, "org/repo-rotate", 142, 12345, apply, state.Comment.Progress, "Stopped at 21%")
	stoppedProgressID := requireCommentCreate(t, capture)
	h.postAndTrackComment(ctx, "org/repo-rotate", 142, 12345, apply, state.Comment.Summary, "Schema Change Stopped")
	requireCommentCreate(t, capture)

	fake := clock.NewFake(task.CreatedAt)
	obs := f.newObserver(st, fake)

	// First progress tick after resume rotates the progress comment. While the
	// apply is in the Resuming window the comment keeps the stable in-progress
	// title and renders state-only: the row-copy percent is indeterminate
	// (continuation vs fresh copy), so no bar is shown.
	obs.OnProgress(apply, []*storage.Task{task})

	var newProgressID int64
	select {
	case created := <-capture.creates:
		newProgressID = created.ID
		assert.Contains(t, created.Body, "Schema Change Status — Staging")
		assert.Contains(t, created.Body, "**Status**: Resuming")
		assert.Contains(t, created.Body, "Resuming…")
		assert.NotContains(t, created.Body, "Stopped")
		assert.NotContains(t, created.Body, "50%", "the indeterminate resume window must not show a stale percent")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected a new progress comment to be posted on resume")
	}
	assert.NotEqual(t, stoppedProgressID, newProgressID, "resume must post a new comment, not reuse the stopped one")

	// The prior comment is frozen into a collapsed details block pointing at
	// its successor, with the pre-stop body preserved inside the fold.
	select {
	case edited := <-capture.edits:
		assert.Equal(t, stoppedProgressID, edited.CommentID, "the freeze edit lands on the superseded comment")
		assert.Contains(t, edited.Body, "Progress before the stop — the schema change resumed in")
		assert.Contains(t, edited.Body, fmt.Sprintf("#issuecomment-%d", newProgressID), "the frozen comment links to its successor")
		assert.Contains(t, edited.Body, "<details>")
		assert.Contains(t, edited.Body, "Stopped at 21%", "the pre-stop body is preserved inside the fold")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the superseded progress comment to be frozen")
	}

	// The progress row now tracks the new comment with no freeze left owing;
	// the stopped-summary marker is consumed by being superseded — the row and
	// its GitHub comment are kept, not deleted.
	prog, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Progress)
	require.NoError(t, err)
	require.NotNil(t, prog)
	assert.Equal(t, newProgressID, prog.GitHubCommentID)
	assert.Nil(t, prog.FreezeCommentID)
	assert.Nil(t, prog.FrozenBody, "the stored frozen body is cleared with the marker")
	summary, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Summary)
	require.NoError(t, err)
	require.NotNil(t, summary, "the stopped-summary row is retired, not deleted")
	assert.NotNil(t, summary.SupersededAt, "the stopped-summary marker is superseded after rotation")

	// Once the data plane leaves stopped the apply is Running: a later tick edits
	// the new comment in place (it does not rotate again) and now shows the bar.
	apply.State = state.Apply.Running
	fake.Advance(activeInterval + time.Second)
	task.RowsCopied = 700
	task.ProgressPercent = 70
	obs.OnProgress(apply, []*storage.Task{task})

	select {
	case edited := <-capture.edits:
		assert.Equal(t, newProgressID, edited.CommentID, "later edits land on the new comment")
		assert.Contains(t, edited.Body, "70.00%", "once running, the new comment shows real row-copy progress")
	case created := <-capture.creates:
		require.FailNow(t, fmt.Sprintf("resume must rotate exactly once; got another new comment %d", created.ID))
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected an in-place edit of the new progress comment on the next tick")
	}
}

// An operator stopped a two-target rollout while region-a copied and region-b
// waited its turn, then started it again. The start posts one fresh progress
// comment at the bottom of the PR and freezes the stopped one. The rollout then
// hands off from region-a to region-b, reading pending while region-b waits for
// its claim; that is not a stop, so the observer edits the fresh comment in
// place through the handoff and into region-b's copy, rotating nothing and
// posting no summary.
func TestE2ERolloutStartRotatesOnceAcrossTheTargetHandoff(t *testing.T) {
	ctx := t.Context()

	f := setupApplyCommentFixture(t, applyCommentFixtureParams{
		repo:       "org/repo-rollout-start",
		pr:         171,
		database:   "e2e_rollout_start_db",
		applyState: state.Apply.Resuming,
	})
	st, apply, taskA, capture, h := f.st, f.apply, f.task, f.capture, f.handler

	insertTarget := func(target, opState string) int64 {
		t.Helper()
		id, err := st.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
			ApplyID: apply.ID, Deployment: "default", Target: target, OperationKey: target, State: opState,
			CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt,
		})
		require.NoError(t, err)
		return id
	}
	regionA := insertTarget("region-a", state.ApplyOperation.Resuming)
	regionB := insertTarget("region-b", state.ApplyOperation.Pending)
	taskA.ApplyOperationID = &regionA
	require.NoError(t, st.Tasks().Update(ctx, taskA))
	taskB := *taskA
	taskB.TaskIdentifier = taskA.TaskIdentifier + "_b"
	taskB.ApplyOperationID = &regionB
	taskB.State = state.Task.Pending
	taskB.RowsCopied = 0
	taskB.ProgressPercent = 0
	_, err := st.Tasks().Create(ctx, &taskB)
	require.NoError(t, err)
	setTargets := func(applyState, regionAState, regionBState string) {
		t.Helper()
		apply.State = applyState
		require.NoError(t, st.ApplyOperations().UpdateState(ctx, regionA, regionAState))
		require.NoError(t, st.ApplyOperations().UpdateState(ctx, regionB, regionBState))
	}

	h.postAndTrackComment(ctx, "org/repo-rollout-start", 171, 12345, apply, state.Comment.Progress, "Stopped at 21%")
	stoppedProgressID := requireCommentCreate(t, capture)
	h.postAndTrackComment(ctx, "org/repo-rollout-start", 171, 12345, apply, state.Comment.Summary, "Schema Change Stopped")
	requireCommentCreate(t, capture)

	fake := clock.NewFake(taskA.CreatedAt)
	obs := f.newObserver(st, fake)

	// The start's first tick posts the fresh comment and freezes the stopped one.
	obs.OnProgress(apply, []*storage.Task{taskA, &taskB})
	var freshID int64
	select {
	case created := <-capture.creates:
		freshID = created.ID
		assert.NotContains(t, created.Body, "Stopped")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the start to post a fresh progress comment")
	}
	select {
	case edited := <-capture.edits:
		assert.Equal(t, stoppedProgressID, edited.CommentID, "the freeze edit lands on the stopped comment")
		assert.Contains(t, edited.Body, fmt.Sprintf("#issuecomment-%d", freshID))
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the stopped progress comment to be frozen")
	}

	// requireInPlaceEdit advances past the edit interval, ticks, and requires
	// the tick to edit the fresh comment rather than post another one.
	requireInPlaceEdit := func(msg string, tasks ...*storage.Task) string {
		t.Helper()
		fake.Advance(activeInterval + time.Second)
		obs.OnProgress(apply, tasks)
		select {
		case edited := <-capture.edits:
			assert.Equal(t, freshID, edited.CommentID, msg)
			return edited.Body
		case created := <-capture.creates:
			require.FailNow(t, fmt.Sprintf("%s: a start rotates once; got another new comment %d:\n%s", msg, created.ID, created.Body))
		case <-time.After(5 * time.Second):
			require.FailNow(t, fmt.Sprintf("%s: expected an in-place edit of the fresh comment", msg))
		}
		return ""
	}

	setTargets(state.Apply.Running, state.ApplyOperation.Running, state.ApplyOperation.Pending)
	taskA.RowsCopied, taskA.ProgressPercent = 700, 70
	requireInPlaceEdit("region-a copying", taskA, &taskB)

	// The handoff: region-a is done and region-b is queued for its claim.
	setTargets(state.Apply.Pending, state.ApplyOperation.Completed, state.ApplyOperation.Pending)
	taskA.State, taskA.RowsCopied, taskA.ProgressPercent = state.Task.Completed, 1000, 100
	handoff := requireInPlaceEdit("the handoff", taskA, &taskB)
	assert.NotContains(t, handoff, "Stopped", "a rollout between targets is not stopped")
	assert.Contains(t, handoff, "Rolling out: 1 of 2 targets done, 1 queued")
	assert.Contains(t, handoff, "`region-b`: queued")

	setTargets(state.Apply.Running, state.ApplyOperation.Completed, state.ApplyOperation.Running)
	taskB.State, taskB.RowsCopied, taskB.ProgressPercent = state.Task.Running, 300, 30
	requireInPlaceEdit("region-b copying", taskA, &taskB)

	select {
	case created := <-capture.creates:
		require.FailNow(t, fmt.Sprintf("no summary posts while the rollout is under way; got comment %d:\n%s", created.ID, created.Body))
	default:
	}
	summary, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Summary)
	require.NoError(t, err)
	require.NotNil(t, summary)
	assert.NotNil(t, summary.SupersededAt, "the stop's summary is the one the start rotated on, and no other summary replaced it")
}

// A resume rotation whose fresh comment lands but whose summary-marker
// consumption fails must not leave the marker active for the rest of the
// drive: the marker is the durable signal that the next terminal summary needs
// posting fresh, and a rotated-away marker still recorded as active would cost
// the apply its eventual terminal summary. Later ticks retry only the
// supersede — never a second rotation — and once storage heals the marker is
// consumed.
func TestE2EResumeSummaryMarkerSupersedeRetriedUntilItLands(t *testing.T) {
	ctx := t.Context()

	f := setupApplyCommentFixture(t, applyCommentFixtureParams{
		repo:       "org/repo-resume-marker-retry",
		pr:         156,
		database:   "e2e_resume_marker_retry_db",
		applyState: state.Apply.Resuming,
	})
	st, apply, task, capture, h := f.st, f.apply, f.task, f.capture, f.handler

	// Seed the pre-resume comments left by the stop: the progress comment frozen
	// at "Stopped" and the stopped summary marker that signals a resume rotation
	// is owed.
	h.postAndTrackComment(ctx, "org/repo-resume-marker-retry", 156, 12345, apply, state.Comment.Progress, "Stopped at 21%")
	stoppedProgressID := requireCommentCreate(t, capture)
	h.postAndTrackComment(ctx, "org/repo-resume-marker-retry", 156, 12345, apply, state.Comment.Summary, "Schema Change Stopped")
	requireCommentCreate(t, capture)

	failingStorage := &failingCommentSupersedeStorage{Storage: st}
	fake := clock.NewFake(task.CreatedAt)
	obs := f.newObserver(failingStorage, fake)

	// The first tick rotates: the fresh comment posts and the stopped one is
	// frozen, but consuming the summary marker fails at storage.
	obs.OnProgress(apply, []*storage.Task{task})

	var newProgressID int64
	select {
	case created := <-capture.creates:
		newProgressID = created.ID
		assert.Contains(t, created.Body, "**Status**: Resuming")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the resume rotation to post a fresh progress comment")
	}
	select {
	case edited := <-capture.edits:
		assert.Equal(t, stoppedProgressID, edited.CommentID, "the freeze edit lands on the superseded comment")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the superseded progress comment to be frozen")
	}
	summary, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Summary)
	require.NoError(t, err)
	require.NotNil(t, summary)
	assert.Nil(t, summary.SupersededAt, "the storage outage leaves the marker recorded as active")

	// While the outage lasts, later ticks retry only the supersede: progress
	// edits land in place on the fresh comment and no duplicate rotation posts.
	apply.State = state.Apply.Running
	fake.Advance(activeInterval + time.Second)
	task.RowsCopied = 700
	task.ProgressPercent = 70
	obs.OnProgress(apply, []*storage.Task{task})

	select {
	case edited := <-capture.edits:
		assert.Equal(t, newProgressID, edited.CommentID, "ticks during the outage keep editing the rotated comment")
	case created := <-capture.creates:
		require.FailNow(t, fmt.Sprintf("the supersede retry must not rotate again; got another new comment %d", created.ID))
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected an in-place edit of the rotated comment during the outage")
	}
	summary, err = st.ApplyComments().Get(ctx, apply.ID, state.Comment.Summary)
	require.NoError(t, err)
	require.NotNil(t, summary)
	assert.Nil(t, summary.SupersededAt, "the marker stays active until the supersede lands")

	// Storage heals: the next tick's retry consumes the marker without touching
	// the rotated comment beyond its normal in-place edit.
	failingStorage.heal()
	fake.Advance(activeInterval + time.Second)
	task.RowsCopied = 800
	task.ProgressPercent = 80
	obs.OnProgress(apply, []*storage.Task{task})

	select {
	case edited := <-capture.edits:
		assert.Equal(t, newProgressID, edited.CommentID, "the healed tick still edits the rotated comment in place")
	case created := <-capture.creates:
		require.FailNow(t, fmt.Sprintf("the healed retry must not rotate again; got another new comment %d", created.ID))
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected an in-place edit of the rotated comment after storage heals")
	}
	summary, err = st.ApplyComments().Get(ctx, apply.ID, state.Comment.Summary)
	require.NoError(t, err)
	require.NotNil(t, summary)
	assert.NotNil(t, summary.SupersededAt, "the retried supersede consumes the marker once storage heals")
}

// While a terminal-summary publish is in flight — the summary marker exists
// only as a claim sentinel that has not yet recorded its posted comment — a
// resumed apply's ticks must not rotate: superseding the sentinel mid-publish
// would transfer the claim and let a later writer post a duplicate summary.
// The rotation waits until the marker records its posted comment, then rotates
// on the next tick.
func TestE2EResumeRotationWaitsForSummaryClaimSentinel(t *testing.T) {
	ctx := t.Context()

	f := setupApplyCommentFixture(t, applyCommentFixtureParams{
		repo:       "org/repo-resume-sentinel",
		pr:         157,
		database:   "e2e_resume_sentinel_db",
		applyState: state.Apply.Resuming,
	})
	st, apply, task, capture, h := f.st, f.apply, f.task, f.capture, f.handler

	h.postAndTrackComment(ctx, "org/repo-resume-sentinel", 157, 12345, apply, state.Comment.Progress, "Stopped at 21%")
	stoppedProgressID := requireCommentCreate(t, capture)

	// A stop-side publisher has claimed the summary but not yet posted it: the
	// marker row is a claim sentinel with no comment ID.
	won, err := st.ApplyComments().ClaimSummaryComment(ctx, apply.ID, state.Apply.Stopped)
	require.NoError(t, err)
	require.True(t, won, "the claim sentinel is created for the in-flight publish")

	fake := clock.NewFake(task.CreatedAt)
	obs := f.newObserver(st, fake)

	// Ticks while the sentinel is live edit the tracked comment in place and do
	// not rotate.
	obs.OnProgress(apply, []*storage.Task{task})
	select {
	case created := <-capture.creates:
		require.FailNow(t, fmt.Sprintf("rotation must wait for the in-flight summary publish; got new comment %d: %s", created.ID, created.Body))
	case edited := <-capture.edits:
		assert.Equal(t, stoppedProgressID, edited.CommentID, "ticks keep editing the tracked comment while the publish is in flight")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected an in-place edit of the tracked comment while the sentinel is live")
	}

	// The publisher finishes: the marker records its posted summary comment.
	// The next tick sees an active posted marker and rotates.
	require.NoError(t, st.ApplyComments().Upsert(ctx, &storage.ApplyComment{
		ApplyID:         apply.ID,
		CommentState:    state.Comment.Summary,
		GitHubCommentID: 70001,
	}))
	fake.Advance(activeInterval + time.Second)
	obs.OnProgress(apply, []*storage.Task{task})

	select {
	case created := <-capture.creates:
		assert.Contains(t, created.Body, "**Status**: Resuming")
		assert.NotEqual(t, stoppedProgressID, created.ID, "the rotation posts a new comment, not a reuse of the stopped one")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the rotation once the summary marker records its posted comment")
	}
	summary, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Summary)
	require.NoError(t, err)
	require.NotNil(t, summary)
	assert.NotNil(t, summary.SupersededAt, "the rotation consumes the posted marker")
}

// An apply that is stopped, resumed, and then driven to completion must still
// get its terminal summary comment: the stop posts a summary, the resume
// rotation consumes (supersedes) that summary marker, and completion claims
// the summary again — the superseded marker converts back into a claim
// sentinel instead of blocking the claim — so the operator sees the final
// result at the bottom of the PR rather than the apply ending silently.
func TestE2EStopResumeCompleteStillPostsTerminalSummary(t *testing.T) {
	ctx := t.Context()

	f := setupApplyCommentFixture(t, applyCommentFixtureParams{
		repo:       "org/repo-stop-resume",
		pr:         143,
		database:   "e2e_stop_resume_db",
		applyState: state.Apply.Resuming,
	})
	st, apply, task, capture := f.st, f.apply, f.task, f.capture

	// Seed the comments the stop left behind: the progress comment frozen at
	// "Stopped" and the stopped summary marker.
	f.handler.postAndTrackComment(ctx, apply.Repository, apply.PullRequest, 12345, apply, state.Comment.Progress, "Stopped at 50%")
	requireCommentCreate(t, capture)
	f.handler.postAndTrackComment(ctx, apply.Repository, apply.PullRequest, 12345, apply, state.Comment.Summary, "Schema Change Stopped")
	stoppedSummaryID := requireCommentCreate(t, capture)

	fake := clock.NewFake(task.CreatedAt)
	obs := f.newObserver(st, fake)

	// The first progress tick after resume rotates the progress comment and
	// consumes the stopped summary marker by superseding it.
	obs.OnProgress(apply, []*storage.Task{task})
	requireCommentCreate(t, capture)
	select {
	case <-capture.edits: // freeze of the superseded progress comment
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the superseded progress comment to be frozen")
	}
	summary, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Summary)
	require.NoError(t, err)
	require.NotNil(t, summary)
	require.NotNil(t, summary.SupersededAt, "resume rotation must supersede the stopped summary marker")

	// The resumed copy finishes and the apply completes.
	apply.State = state.Apply.Completed
	task.State = state.Task.Completed
	task.RowsCopied = 1000
	task.ProgressPercent = 100
	obs.OnTerminal(apply, []*storage.Task{task})

	// The terminal publish edits the progress comment to its final rendering
	// and posts a fresh terminal summary comment.
	select {
	case <-capture.edits:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the progress comment to be edited to its final rendering")
	}
	var terminalSummaryID int64
	select {
	case created := <-capture.creates:
		terminalSummaryID = created.ID
		assert.Contains(t, created.Body, "Schema Change Applied")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected a terminal summary comment for the completed apply")
	}
	assert.NotEqual(t, stoppedSummaryID, terminalSummaryID, "the terminal summary is a fresh comment, not the stop's")

	// The summary marker now records the terminal summary and is active again.
	summary, err = st.ApplyComments().Get(ctx, apply.ID, state.Comment.Summary)
	require.NoError(t, err)
	require.NotNil(t, summary)
	assert.Equal(t, terminalSummaryID, summary.GitHubCommentID)
	assert.Nil(t, summary.SupersededAt)
}

// A started apply that reaches its next terminal state before any progress
// tick rotated its comment still gets the summary of that state: the stop's
// summary is still recorded when the apply completes, and it describes the
// stop, not the completion, so the completion's publish claims the marker and
// posts the result at the bottom of the PR.
func TestE2EStartedApplyCompletingBeforeRotationPostsItsSummary(t *testing.T) {
	ctx := t.Context()

	f := setupApplyCommentFixture(t, applyCommentFixtureParams{
		repo:       "org/repo-complete-before-rotation",
		pr:         159,
		database:   "e2e_complete_before_rotation_db",
		applyState: state.Apply.Resuming,
	})
	st, apply, task, capture := f.st, f.apply, f.task, f.capture

	f.handler.postAndTrackComment(ctx, apply.Repository, apply.PullRequest, 12345, apply, state.Comment.Progress, "Stopped at 50%")
	requireCommentCreate(t, capture)
	stoppedSummaryID := seedStoppedSummary(t, f)

	// The started copy finishes before the first progress tick: the observer's
	// first callback is the terminal one.
	obs := f.newObserver(st, clock.NewFake(task.CreatedAt))
	setStoredApplyState(t, f, state.Apply.Completed)
	apply.State = state.Apply.Completed
	task.State = state.Task.Completed
	task.RowsCopied = 1000
	task.ProgressPercent = 100
	obs.OnTerminal(apply, []*storage.Task{task})

	var completionSummaryID int64
	select {
	case created := <-capture.creates:
		completionSummaryID = created.ID
		assert.Contains(t, created.Body, "Schema Change Applied")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the completion summary while the stop's summary is still recorded")
	}
	assert.NotEqual(t, stoppedSummaryID, completionSummaryID)

	summary, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Summary)
	require.NoError(t, err)
	require.NotNil(t, summary)
	assert.Equal(t, completionSummaryID, summary.GitHubCommentID)
	require.NotNil(t, summary.SummarizedState)
	assert.Equal(t, state.Apply.Completed, *summary.SummarizedState)
	assert.Nil(t, summary.SupersededAt)
}

// An operator can stop a started apply again while the first progress tick
// after the start is still rotating its comment. The second stop's publish
// finds the first stop's summary still recorded and loses its claim to it. The
// rotation must not consume that summary, because it is what the next start
// rotates on; it marks it rotated past instead. Reconciliation then posts the
// second stop's summary, and the next start still posts a fresh progress
// comment at the bottom of the PR.
func TestE2EStopDuringResumeRotationKeepsStopSummaryAndNextRotation(t *testing.T) {
	ctx := t.Context()

	f := setupApplyCommentFixture(t, applyCommentFixtureParams{
		repo:       "org/repo-stop-during-rotation",
		pr:         158,
		database:   "e2e_stop_during_rotation_db",
		applyState: state.Apply.Resuming,
	})
	st, apply, task, capture, h := f.st, f.apply, f.task, f.capture, f.handler

	h.postAndTrackComment(ctx, apply.Repository, apply.PullRequest, 12345, apply, state.Comment.Progress, "Stopped at 21%")
	requireCommentCreate(t, capture)
	firstStopSummaryID := seedStoppedSummary(t, f)

	// The second stop lands while the rotation posts its fresh comment: by
	// the time the rotation consumes the summary marker, the apply is stopped
	// again and the stop's terminal publish has already run.
	fake := clock.NewFake(task.CreatedAt)
	secondStop := *apply
	secondStop.State = state.Apply.Stopped
	stoppedTask := *task
	stoppedTask.State = state.Task.Stopped
	stopObserver := f.newObserver(st, fake)
	racing := &summaryConsumeHookStorage{Storage: st, beforeConsume: func() {
		setStoredApplyState(t, f, state.Apply.Stopped)
		stopObserver.OnTerminal(&secondStop, []*storage.Task{&stoppedTask})
	}}
	obs := f.newObserver(racing, fake)
	obs.OnProgress(apply, []*storage.Task{task})

	var firstRotationID int64
	select {
	case created := <-capture.creates:
		firstRotationID = created.ID
		assert.Contains(t, created.Body, "**Status**: Resuming")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the first start's rotation to post a fresh progress comment")
	}
	select {
	case created := <-capture.creates:
		require.FailNow(t, fmt.Sprintf("the second stop's publish must lose its claim to the recorded summary; got comment %d: %s", created.ID, created.Body))
	default:
	}

	summary, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Summary)
	require.NoError(t, err)
	require.NotNil(t, summary)
	assert.Equal(t, firstStopSummaryID, summary.GitHubCommentID)
	assert.Nil(t, summary.SupersededAt, "the summary stays active for the next start's rotation")
	require.NotNil(t, summary.SummarizedState)
	assert.Equal(t, storage.SummaryRotatedPast, *summary.SummarizedState)

	// Reconciliation finds the second stop owed its summary once the stop has
	// settled, and posts it.
	db, err := sql.Open("block-mysql", e2eSchemabotDSN)
	require.NoError(t, err)
	t.Cleanup(func() { utils.CloseAndLog(db) })
	require.NoError(t, db.PingContext(ctx))
	_, err = db.ExecContext(ctx, "UPDATE applies SET updated_at = NOW() - INTERVAL ? SECOND WHERE id = ?",
		int(storage.SummaryClaimStaleAfter.Seconds())+60, apply.ID)
	require.NoError(t, err)
	h.ReconcileMissingSummaryComments(ctx)

	var secondStopSummaryID int64
	select {
	case created := <-capture.creates:
		secondStopSummaryID = created.ID
		assert.Contains(t, created.Body, "Schema Change Stopped")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected reconciliation to post the second stop's summary")
	}
	summary, err = st.ApplyComments().Get(ctx, apply.ID, state.Comment.Summary)
	require.NoError(t, err)
	require.NotNil(t, summary)
	assert.Equal(t, secondStopSummaryID, summary.GitHubCommentID)
	require.NotNil(t, summary.SummarizedState)
	assert.Equal(t, state.Apply.Stopped, *summary.SummarizedState)

	// The second start: a fresh drive's observer rotates on the second stop's
	// summary and consumes it.
	setStoredApplyState(t, f, state.Apply.Resuming)
	nextStart := f.newObserver(st, fake)
	nextStart.OnProgress(apply, []*storage.Task{task})

	select {
	case created := <-capture.creates:
		assert.Contains(t, created.Body, "**Status**: Resuming")
		assert.NotEqual(t, firstRotationID, created.ID)
		tracked, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Progress)
		require.NoError(t, err)
		require.NotNil(t, tracked)
		assert.Equal(t, created.ID, tracked.GitHubCommentID, "the second start's comment is the tracked progress comment")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the second start to post a fresh progress comment")
	}
	summary, err = st.ApplyComments().Get(ctx, apply.ID, state.Comment.Summary)
	require.NoError(t, err)
	require.NotNil(t, summary)
	assert.NotNil(t, summary.SupersededAt, "the second start's rotation consumes the second stop's summary")
}

// A start's rotation can post its fresh progress comment and then fail to
// settle the stop's summary, and the apply can be stopped again before any
// later tick retries. The terminal publish settles the owed summary first, so
// the second stop's summary claim is not blocked by the summary the rotation
// already rotated away, and the second stop's summary posts at the bottom of
// the PR.
func TestE2EResumeSummarySettleFlushedAtTerminalPublish(t *testing.T) {
	ctx := t.Context()

	f := setupApplyCommentFixture(t, applyCommentFixtureParams{
		repo:       "org/repo-resume-settle-flush",
		pr:         160,
		database:   "e2e_resume_settle_flush_db",
		applyState: state.Apply.Resuming,
	})
	st, apply, task, capture, h := f.st, f.apply, f.task, f.capture, f.handler

	h.postAndTrackComment(ctx, apply.Repository, apply.PullRequest, 12345, apply, state.Comment.Progress, "Stopped at 21%")
	requireCommentCreate(t, capture)
	firstStopSummaryID := seedStoppedSummary(t, f)

	// The rotation posts its fresh comment, but settling the stop's summary
	// fails at storage.
	failingStorage := &failingCommentSupersedeStorage{Storage: st}
	obs := f.newObserver(failingStorage, clock.NewFake(task.CreatedAt))
	obs.OnProgress(apply, []*storage.Task{task})

	select {
	case created := <-capture.creates:
		assert.Contains(t, created.Body, "**Status**: Resuming")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the start's rotation to post a fresh progress comment")
	}
	summary, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Summary)
	require.NoError(t, err)
	require.NotNil(t, summary)
	assert.Nil(t, summary.SupersededAt, "the failed settle leaves the stop's summary active")
	require.NotNil(t, summary.SummarizedState)
	assert.Equal(t, state.Apply.Stopped, *summary.SummarizedState, "the failed settle leaves the stop's summary unchanged")

	// The apply is stopped again before the next tick, and storage heals.
	setStoredApplyState(t, f, state.Apply.Stopped)
	failingStorage.heal()
	apply.State = state.Apply.Stopped
	task.State = state.Task.Stopped
	obs.OnTerminal(apply, []*storage.Task{task})

	var secondStopSummaryID int64
	select {
	case created := <-capture.creates:
		secondStopSummaryID = created.ID
		assert.Contains(t, created.Body, "Schema Change Stopped")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the second stop's summary once the terminal publish settles the owed summary")
	}
	assert.NotEqual(t, firstStopSummaryID, secondStopSummaryID)

	summary, err = st.ApplyComments().Get(ctx, apply.ID, state.Comment.Summary)
	require.NoError(t, err)
	require.NotNil(t, summary)
	assert.Equal(t, secondStopSummaryID, summary.GitHubCommentID, "the second stop's summary is the recorded summary")
	require.NotNil(t, summary.SummarizedState)
	assert.Equal(t, state.Apply.Stopped, *summary.SummarizedState)
	assert.Nil(t, summary.SupersededAt, "the second stop's summary stays active for the next start's rotation")
}

// setStoredApplyState writes applyState to the fixture apply's stored row
// only, the way a driver's terminal write lands before its observer publishes.
func setStoredApplyState(t *testing.T, f *applyCommentFixture, applyState string) {
	t.Helper()
	db, err := sql.Open("block-mysql", e2eSchemabotDSN)
	require.NoError(t, err)
	defer utils.CloseAndLog(db)
	require.NoError(t, db.PingContext(t.Context()))
	_, err = db.ExecContext(t.Context(), "UPDATE applies SET state = ? WHERE id = ?", applyState, f.apply.ID)
	require.NoError(t, err)
}

// seedStoppedSummary posts the summary a stop leaves behind and records it as
// the summary of the stopped state. Returns the posted comment ID.
func seedStoppedSummary(t *testing.T, f *applyCommentFixture) int64 {
	t.Helper()
	ctx := t.Context()
	f.handler.postAndTrackComment(ctx, f.apply.Repository, f.apply.PullRequest, 12345, f.apply, state.Comment.Summary, "Schema Change Stopped")
	summaryID := requireCommentCreate(t, f.capture)
	stopped := state.Apply.Stopped
	require.NoError(t, f.st.ApplyComments().Upsert(ctx, &storage.ApplyComment{
		ApplyID:         f.apply.ID,
		CommentState:    state.Comment.Summary,
		GitHubCommentID: summaryID,
		SummarizedState: &stopped,
	}))
	return summaryID
}

// Across repeated stop/start iterations, each resume folds the progress
// comment it supersedes, so the PR timeline keeps exactly one live progress
// comment. A resume rotation also reconciles a freeze that a prior drive owed
// but never landed: the first tick after the second resume freezes both the
// leftover comment and the one this resume supersedes, each pointing at its
// successor. The owed fold uses the generic superseded rendering — the marker
// records which comment is owed, not which rotation superseded it — while the
// fold this resume performs itself carries the resume headline.
func TestE2EResumeRotationFreezesAcrossIterations(t *testing.T) {
	ctx := t.Context()

	f := setupApplyCommentFixture(t, applyCommentFixtureParams{
		repo:       "org/repo-rotate-iterations",
		pr:         146,
		database:   "e2e_rotate_iterations_db",
		applyState: state.Apply.Resuming,
	})
	st, apply, task, capture, h := f.st, f.apply, f.task, f.capture, f.handler

	// Seed the comments left by a first stop/start cycle whose drive died
	// before its freeze edit landed: the first cycle's progress comment (still
	// unfolded), the fresh comment that resume rotated to — now frozen at
	// "Stopped" by a second stop — and the second stop's summary marker.
	h.postAndTrackComment(ctx, "org/repo-rotate-iterations", 146, 12345, apply, state.Comment.Progress, "Stopped at 21%")
	firstProgressID := requireCommentCreate(t, capture)
	h.postAndTrackComment(ctx, "org/repo-rotate-iterations", 146, 12345, apply, state.Comment.Progress, "Stopped at 63%")
	secondProgressID := requireCommentCreate(t, capture)
	require.NoError(t, st.ApplyComments().Upsert(ctx, &storage.ApplyComment{
		ApplyID:         apply.ID,
		CommentState:    state.Comment.Progress,
		GitHubCommentID: secondProgressID,
		FreezeCommentID: &firstProgressID,
	}))
	h.postAndTrackComment(ctx, "org/repo-rotate-iterations", 146, 12345, apply, state.Comment.Summary, "Schema Change Stopped")
	requireCommentCreate(t, capture)

	fake := clock.NewFake(task.CreatedAt)
	obs := f.newObserver(st, fake)

	// The first tick after the second resume reconciles the owed freeze before
	// rotating: the first cycle's comment folds pointing at the comment that
	// superseded it.
	obs.OnProgress(apply, []*storage.Task{task})

	select {
	case edited := <-capture.edits:
		assert.Equal(t, firstProgressID, edited.CommentID, "the reconciled freeze lands on the first cycle's comment")
		assert.Contains(t, edited.Body, "Progress comment superseded",
			"the owed fold uses the generic rendering since the superseding rotation is not recorded")
		assert.Contains(t, edited.Body, fmt.Sprintf("#issuecomment-%d", secondProgressID), "the frozen comment links to its successor")
		assert.Contains(t, edited.Body, "Stopped at 21%", "the superseded body is preserved inside the fold")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the owed freeze from the prior drive to be reconciled")
	}

	// The same tick rotates for the second resume: a fresh progress comment is
	// posted and the second cycle's comment folds pointing at it.
	var thirdProgressID int64
	select {
	case created := <-capture.creates:
		thirdProgressID = created.ID
		assert.Contains(t, created.Body, "Schema Change Status — Staging")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected a new progress comment on the second resume")
	}
	select {
	case edited := <-capture.edits:
		assert.Equal(t, secondProgressID, edited.CommentID, "the freeze edit lands on the second cycle's comment")
		assert.Contains(t, edited.Body, "Progress before the stop — the schema change resumed in")
		assert.Contains(t, edited.Body, fmt.Sprintf("#issuecomment-%d", thirdProgressID), "the frozen comment links to its successor")
		assert.Contains(t, edited.Body, "Stopped at 63%", "the superseded body is preserved inside the fold")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the second cycle's progress comment to be frozen")
	}

	// The tracked row points at the live comment with no freeze left owing, and
	// the stopped-summary marker is consumed.
	prog, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Progress)
	require.NoError(t, err)
	require.NotNil(t, prog)
	assert.Equal(t, thirdProgressID, prog.GitHubCommentID)
	assert.Nil(t, prog.FreezeCommentID)
	assert.Nil(t, prog.FrozenBody, "the stored frozen body is cleared with the marker")
	summary, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Summary)
	require.NoError(t, err)
	require.NotNil(t, summary)
	assert.NotNil(t, summary.SupersededAt, "the stopped-summary marker is superseded after rotation")
}

// requireCommentCreate returns the next captured comment-create id, failing if
// none arrives.
func requireCommentCreate(t *testing.T, capture *commentCapture) int64 {
	t.Helper()
	select {
	case created := <-capture.creates:
		return created.ID
	case <-time.After(5 * time.Second):
		require.FailNow(t, "timed out waiting for comment create")
		return 0
	}
}

// applyCommentFixtureParams names the per-test identity of a comment-rotation
// fixture. An unset deferCutover seeds the apply without options.
type applyCommentFixtureParams struct {
	repo         string
	pr           int
	database     string
	applyState   string
	deferCutover bool
}

// applyCommentFixture bundles the storage seeding and fake-GitHub plumbing the
// comment-rotation tests share: a leased apply mid-copy with one running task,
// and a webhook handler wired to a capturing fake GitHub.
type applyCommentFixture struct {
	st      storage.Storage
	apply   *storage.Apply
	task    *storage.Task
	capture *commentCapture
	factory *fakeClientFactory
	logger  *slog.Logger
	handler *Handler
}

// setupApplyCommentFixture cleans up any prior rows for the fixture's repo,
// seeds a lock, a leased apply, and a running copy task at 50%, and returns
// the handler and fake-GitHub capture the test drives comments through.
func setupApplyCommentFixture(t *testing.T, p applyCommentFixtureParams) *applyCommentFixture {
	t.Helper()
	ctx := t.Context()

	schemabotDB, err := sql.Open("block-mysql", e2eSchemabotDSN)
	require.NoError(t, err)
	// svc.Close below owns closing the store's DB; this early-failure safety
	// close is redundant once svc exists, so discard its guaranteed
	// already-closed error.
	t.Cleanup(func() { _ = schemabotDB.Close() })

	st := mysqlstore.New(schemabotDB)

	_, err = schemabotDB.ExecContext(ctx, "DELETE FROM apply_comments")
	require.NoError(t, err)
	for _, table := range []string{"tasks", "applies", "locks"} {
		_, err = schemabotDB.ExecContext(ctx, "DELETE FROM `"+table+"` WHERE repository = ?", p.repo)
		require.NoError(t, err)
	}

	lock := &storage.Lock{
		DatabaseName: p.database,
		DatabaseType: "mysql",
		Repository:   p.repo,
		PullRequest:  p.pr,
		Owner:        fmt.Sprintf("%s#%d", p.repo, p.pr),
	}
	require.NoError(t, st.Locks().Acquire(ctx, lock))
	lock, err = st.Locks().Get(ctx, p.database, "mysql")
	require.NoError(t, err)

	apply := &storage.Apply{
		ApplyIdentifier: fmt.Sprintf("apply_%s_%d", p.database, time.Now().UnixNano()),
		LockID:          lock.ID,
		PlanID:          1,
		Database:        p.database,
		DatabaseType:    "mysql",
		Repository:      p.repo,
		PullRequest:     p.pr,
		Environment:     "staging",
		InstallationID:  12345,
		Engine:          "spirit",
		State:           p.applyState,
	}
	if p.deferCutover {
		apply.SetOptions(storage.ApplyOptions{DeferCutover: p.deferCutover})
	}
	applyID, err := st.Applies().Create(ctx, apply)
	require.NoError(t, err)
	apply.ID = applyID
	apply.LeaseOwner = p.database + "-test-driver"
	apply.LeaseToken = p.database + "-test-token"
	leaseAcquiredAt := time.Now()
	apply.LeaseAcquiredAt = &leaseAcquiredAt
	_, err = schemabotDB.ExecContext(ctx, `
		UPDATE applies
		SET lease_owner = ?, lease_token = ?, lease_acquired_at = ?, state = ?
		WHERE id = ?
	`, apply.LeaseOwner, apply.LeaseToken, leaseAcquiredAt, p.applyState, applyID)
	require.NoError(t, err)

	now := time.Now()
	task := &storage.Task{
		TaskIdentifier:  fmt.Sprintf("task_%s_%d", p.database, now.UnixNano()),
		ApplyID:         applyID,
		PlanID:          1,
		Database:        p.database,
		DatabaseType:    "mysql",
		Engine:          "spirit",
		Repository:      p.repo,
		PullRequest:     p.pr,
		Environment:     "staging",
		State:           state.Task.Running,
		TableName:       "users",
		DDL:             "ALTER TABLE users ADD INDEX idx_email (email)",
		DDLAction:       "alter",
		RowsCopied:      500,
		RowsTotal:       1000,
		ProgressPercent: 50,
		CreatedAt:       now,
		UpdatedAt:       now,
	}
	_, err = st.Tasks().Create(ctx, task)
	require.NoError(t, err)

	installClient, capture := setupFakeGitHubForComments(t)
	factory := &fakeClientFactory{client: installClient}
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	svc := api.New(st, &api.ServerConfig{}, map[string]tern.Client{}, logger)
	t.Cleanup(func() { _ = svc.Close() })

	return &applyCommentFixture{
		st:      st,
		apply:   apply,
		task:    task,
		capture: capture,
		factory: factory,
		logger:  logger,
		handler: NewHandler(svc, factory, nil, logger, WithInsecureSkipSignatureVerification()),
	}
}

// newObserver builds a comment observer over the fixture's apply. Tests pass
// the fixture's real storage, or a wrapper injecting failures, and their fake
// clock.
func (f *applyCommentFixture) newObserver(stor storage.Storage, clk clock.Clock) *CommentObserver {
	return NewCommentObserver(CommentObserverConfig{
		GHClient:       f.factory,
		Storage:        stor,
		Repo:           f.apply.Repository,
		PR:             f.apply.PullRequest,
		InstallationID: f.apply.InstallationID,
		ApplyID:        f.apply.ID,
		Logger:         f.logger,
		Clock:          clk,
	})
}

// When an operator's revert takes effect on an apply in its revert window, the
// observer posts a fresh progress comment tracking the revert — a new comment
// at the bottom of the PR timeline is where the operator looks for the effect
// of the command they just issued. The prior progress comment is frozen at its
// pre-revert rendering inside a collapsed details block pointing at its
// successor, later progress edits land on the new comment, and neither a later
// tick nor a fresh observer on a later drive claim rotates again: the fresh
// comment durably records that it was posted while the apply was reverting.
func TestE2ERevertRotatesProgressComment(t *testing.T) {
	ctx := t.Context()

	// The apply completed its copy and is holding its revert window open when
	// the operator issues the revert.
	f := setupApplyCommentFixture(t, applyCommentFixtureParams{
		repo:       "org/repo-revert",
		pr:         144,
		database:   "e2e_revert_db",
		applyState: state.Apply.RevertWindow,
	})
	st, apply, task, capture, h := f.st, f.apply, f.task, f.capture, f.handler

	// Seed the tracked progress comment as it stood during the revert window;
	// posted before the revert, it records that the apply was not yet reverting.
	h.postAndTrackComment(ctx, "org/repo-revert", 144, 12345, apply, state.Comment.Progress, "Revert window open — closes in 25m")
	preRevertID := requireCommentCreate(t, capture)

	fake := clock.NewFake(task.CreatedAt)
	obs := f.newObserver(st, fake)

	// The revert command was accepted and the driver is unwinding the change.
	// The first progress tick while reverting rotates the progress comment.
	apply.State = state.Apply.Reverting
	obs.OnProgress(apply, []*storage.Task{task})

	var newProgressID int64
	select {
	case created := <-capture.creates:
		newProgressID = created.ID
		assert.Contains(t, created.Body, "Schema Change Status — Staging")
		assert.Contains(t, created.Body, "**Status**: Reverting")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected a new progress comment to be posted when the revert takes effect")
	}
	assert.NotEqual(t, preRevertID, newProgressID, "the revert must post a new comment, not reuse the pre-revert one")

	// The prior comment is frozen into a collapsed details block pointing at
	// its successor, with the pre-revert body preserved inside the fold.
	select {
	case edited := <-capture.edits:
		assert.Equal(t, preRevertID, edited.CommentID, "the freeze edit lands on the superseded comment")
		assert.Contains(t, edited.Body, "Progress before the revert — the revert is tracked in")
		assert.Contains(t, edited.Body, fmt.Sprintf("#issuecomment-%d", newProgressID), "the frozen comment links to its successor")
		assert.Contains(t, edited.Body, "<details>")
		assert.Contains(t, edited.Body, "Revert window open", "the pre-revert body is preserved inside the fold")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the superseded progress comment to be frozen")
	}

	// The progress row tracks the new comment with no freeze left owing, and
	// records that the comment was posted while the apply was reverting.
	prog, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Progress)
	require.NoError(t, err)
	require.NotNil(t, prog)
	assert.Equal(t, newProgressID, prog.GitHubCommentID)
	assert.Nil(t, prog.FreezeCommentID)
	assert.Nil(t, prog.FrozenBody, "the stored frozen body is cleared with the marker")
	require.NotNil(t, prog.PostedPhase)
	assert.Equal(t, "reverting", *prog.PostedPhase, "the fresh comment records the reverting phase")

	// A later tick while still reverting edits the new comment in place — the
	// revert rotates exactly once.
	task.RowsCopied = 300
	task.ProgressPercent = 30
	fake.Advance(activeInterval + time.Second)
	obs.OnProgress(apply, []*storage.Task{task})
	select {
	case edited := <-capture.edits:
		assert.Equal(t, newProgressID, edited.CommentID, "later edits land on the new comment")
	case created := <-capture.creates:
		require.FailNow(t, fmt.Sprintf("a revert must rotate exactly once; got another new comment %d", created.ID))
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected an in-place edit of the new progress comment on the next tick")
	}

	// A fresh observer — a later drive claim after a restart — sees the durable
	// record that the tracked comment already postdates the revert and edits it
	// in place instead of rotating again.
	obs2 := f.newObserver(st, fake)
	task.RowsCopied = 100
	task.ProgressPercent = 10
	fake.Advance(activeInterval + time.Second)
	obs2.OnProgress(apply, []*storage.Task{task})
	select {
	case edited := <-capture.edits:
		assert.Equal(t, newProgressID, edited.CommentID, "a fresh observer edits the tracked comment in place")
	case created := <-capture.creates:
		require.FailNow(t, fmt.Sprintf("a fresh observer must not rotate for a revert already tracked; got new comment %d", created.ID))
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the fresh observer to edit the tracked progress comment")
	}
}

// When an operator's skip-revert takes effect on an apply in its revert
// window, the observer posts a fresh progress comment tracking the finalizing
// schema change — the operator looks at the bottom of the PR timeline for the
// effect of the command they just issued. The operator origin is read from the
// durable skip-revert control request, so the rotation happens for commands
// and not for revert windows that close on their own. The prior progress
// comment is frozen at its revert-window rendering inside a collapsed details
// block pointing at its successor, and neither a later tick nor a fresh
// observer on a later drive claim rotates again: the fresh comment durably
// records the skipping-revert phase.
func TestE2ESkipRevertRotatesProgressComment(t *testing.T) {
	ctx := t.Context()

	// The apply completed its copy and is holding its revert window open when
	// the operator issues the skip-revert.
	f := setupApplyCommentFixture(t, applyCommentFixtureParams{
		repo:       "org/repo-skip-revert",
		pr:         145,
		database:   "e2e_skip_revert_db",
		applyState: state.Apply.RevertWindow,
	})
	st, apply, task, capture, h := f.st, f.apply, f.task, f.capture, f.handler

	// Seed the tracked progress comment as it stood during the revert window;
	// posted before the skip-revert, it records the revert-window phase.
	h.postAndTrackComment(ctx, "org/repo-skip-revert", 145, 12345, apply, state.Comment.Progress, "Revert window open — closes in 25m")
	preSkipID := requireCommentCreate(t, capture)

	// The operator's skip-revert command was recorded durably before it was
	// acknowledged — the signal that the phase is operator-issued.
	_, _, err := st.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
		ApplyID:     apply.ID,
		Operation:   storage.ControlOperationSkipRevert,
		RequestedBy: "operator",
	})
	require.NoError(t, err)

	fake := clock.NewFake(task.CreatedAt)
	obs := f.newObserver(st, fake)

	// The skip-revert command was accepted and the driver is finalizing the
	// change. The first progress tick while skipping rotates the comment.
	apply.State = state.Apply.SkippingRevert
	obs.OnProgress(apply, []*storage.Task{task})

	var newProgressID int64
	select {
	case created := <-capture.creates:
		newProgressID = created.ID
		assert.Contains(t, created.Body, "Schema Change Status — Staging")
		assert.Contains(t, created.Body, "**Status**: Skipping revert")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected a new progress comment to be posted when the skip-revert takes effect")
	}
	assert.NotEqual(t, preSkipID, newProgressID, "the skip-revert must post a new comment, not reuse the revert-window one")

	// The prior comment is frozen into a collapsed details block pointing at
	// its successor, with the revert-window body preserved inside the fold.
	select {
	case edited := <-capture.edits:
		assert.Equal(t, preSkipID, edited.CommentID, "the freeze edit lands on the superseded comment")
		assert.Contains(t, edited.Body, "Progress before the revert was skipped — the schema change is finalizing in")
		assert.Contains(t, edited.Body, fmt.Sprintf("#issuecomment-%d", newProgressID), "the frozen comment links to its successor")
		assert.Contains(t, edited.Body, "<details>")
		assert.Contains(t, edited.Body, "Revert window open", "the revert-window body is preserved inside the fold")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the superseded progress comment to be frozen")
	}

	// The progress row tracks the new comment with no freeze left owing, and
	// records the skipping-revert phase.
	prog, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Progress)
	require.NoError(t, err)
	require.NotNil(t, prog)
	assert.Equal(t, newProgressID, prog.GitHubCommentID)
	assert.Nil(t, prog.FreezeCommentID)
	assert.Nil(t, prog.FrozenBody, "the stored frozen body is cleared with the marker")
	require.NotNil(t, prog.PostedPhase)
	assert.Equal(t, "skipping_revert", *prog.PostedPhase, "the fresh comment records the skipping-revert phase")

	// A fresh observer — a later drive claim after a restart — sees the durable
	// record that the tracked comment already postdates the skip-revert and
	// edits it in place instead of rotating again.
	obs2 := f.newObserver(st, fake)
	task.RowsCopied = 700
	task.ProgressPercent = 70
	fake.Advance(activeInterval + time.Second)
	obs2.OnProgress(apply, []*storage.Task{task})
	select {
	case edited := <-capture.edits:
		assert.Equal(t, newProgressID, edited.CommentID, "a fresh observer edits the tracked comment in place")
	case created := <-capture.creates:
		require.FailNow(t, fmt.Sprintf("a fresh observer must not rotate for a skip-revert already tracked; got new comment %d", created.ID))
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the fresh observer to edit the tracked progress comment")
	}
}

// A revert window that closes on its own — the default end of every apply
// holding one — moves the apply through skipping-revert with no operator
// command involved. There is no durable skip-revert control request, so the
// observer does not rotate: the progress comment transitions in place instead
// of burying the timeline in a third comment for a routine apply. The same
// holds for a fresh observer on a later drive claim.
func TestE2ESkipRevertWithoutOperatorCommandEditsProgressCommentInPlace(t *testing.T) {
	ctx := t.Context()

	// The apply held its revert window open until the window expired.
	f := setupApplyCommentFixture(t, applyCommentFixtureParams{
		repo:       "org/repo-skip-expiry",
		pr:         149,
		database:   "e2e_skip_expiry_db",
		applyState: state.Apply.RevertWindow,
	})
	st, apply, task, capture, h := f.st, f.apply, f.task, f.capture, f.handler

	// Seed the tracked progress comment as it stood during the revert window.
	// The handler stamps the posting-time phase on the tracked row — the
	// durable record control-phase rotation compares against.
	h.postAndTrackComment(ctx, "org/repo-skip-expiry", 149, 12345, apply, state.Comment.Progress, "Revert window open — closes in 25m")
	windowID := requireCommentCreate(t, capture)
	seeded, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Progress)
	require.NoError(t, err)
	require.NotNil(t, seeded)
	require.NotNil(t, seeded.PostedPhase)
	assert.Equal(t, "revert_window", *seeded.PostedPhase, "the handler records the phase the comment was posted in")

	fake := clock.NewFake(task.CreatedAt)
	obs := f.newObserver(st, fake)

	// The window expired and the driver is finalizing the change. No skip-revert
	// control request exists — nobody issued a command.
	apply.State = state.Apply.SkippingRevert
	obs.OnProgress(apply, []*storage.Task{task})

	select {
	case edited := <-capture.edits:
		assert.Equal(t, windowID, edited.CommentID, "the progress comment transitions in place")
		assert.Contains(t, edited.Body, "Skipping revert")
	case created := <-capture.creates:
		require.FailNow(t, fmt.Sprintf("a window expiry must not rotate the progress comment; got new comment %d", created.ID))
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected an in-place edit of the tracked progress comment")
	}

	// A fresh observer — a later drive claim after a restart — re-checks the
	// durable record, finds no operator command, and also edits in place.
	obs2 := f.newObserver(st, fake)
	task.RowsCopied = 900
	task.ProgressPercent = 90
	fake.Advance(activeInterval + time.Second)
	obs2.OnProgress(apply, []*storage.Task{task})
	select {
	case edited := <-capture.edits:
		assert.Equal(t, windowID, edited.CommentID, "a fresh observer edits the tracked comment in place")
	case created := <-capture.creates:
		require.FailNow(t, fmt.Sprintf("a fresh observer must not rotate for a window expiry; got new comment %d", created.ID))
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the fresh observer to edit the tracked progress comment")
	}
}

// A control-phase rotation that tracked its fresh comment but died before the
// freeze edit landed leaves the pending-freeze marker on the tracked row. A
// later drive's observer — with no in-memory state from the rotation — finds
// the tracked comment already recording the phase, so no new rotation follows;
// it still reconciles the owed freeze: the superseded comment is frozen
// pointing at its successor and the marker is cleared, without posting
// anything new.
func TestE2EControlPhaseRotationReconcilesPendingFreezeFromPriorDrive(t *testing.T) {
	ctx := t.Context()

	f := setupApplyCommentFixture(t, applyCommentFixtureParams{
		repo:       "org/repo-revert-freeze",
		pr:         150,
		database:   "e2e_revert_freeze_db",
		applyState: state.Apply.Reverting,
	})
	st, apply, task, capture, h := f.st, f.apply, f.task, f.capture, f.handler

	// Seed the two comments the prior drive left on the PR: the superseded
	// revert-window comment still showing its live rendering, and the fresh
	// comment the revert rotated to.
	h.postAndTrackComment(ctx, "org/repo-revert-freeze", 150, 12345, apply, state.Comment.Progress, "Revert window open — closes in 25m")
	supersededID := requireCommentCreate(t, capture)
	h.postAndTrackComment(ctx, "org/repo-revert-freeze", 150, 12345, apply, state.Comment.Progress, "Reverting schema change")
	freshID := requireCommentCreate(t, capture)

	// The prior drive recorded the freeze it owed in the same write that
	// tracked the fresh comment, then died before the freeze edit landed.
	postedPhase := "reverting"
	require.NoError(t, st.ApplyComments().Upsert(ctx, &storage.ApplyComment{
		ApplyID:         apply.ID,
		CommentState:    state.Comment.Progress,
		GitHubCommentID: freshID,
		PostedPhase:     &postedPhase,
		FreezeCommentID: &supersededID,
	}))

	fake := clock.NewFake(task.CreatedAt)
	obs := f.newObserver(st, fake)

	// The new drive's first tick reconciles the owed freeze even though the
	// tracked comment already records the phase — no rotation, no new comment.
	fake.Advance(activeInterval + time.Second)
	obs.OnProgress(apply, []*storage.Task{task})

	select {
	case edited := <-capture.edits:
		assert.Equal(t, supersededID, edited.CommentID, "the reconciled freeze lands on the superseded comment")
		assert.Contains(t, edited.Body, "Progress comment superseded",
			"the owed fold uses the generic rendering since the superseding rotation is not recorded")
		assert.Contains(t, edited.Body, fmt.Sprintf("#issuecomment-%d", freshID), "the frozen comment links to its successor")
		assert.Contains(t, edited.Body, "Revert window open", "the superseded body is preserved inside the fold")
	case created := <-capture.creates:
		require.FailNow(t, fmt.Sprintf("reconciling a pending freeze must not post a new comment; got %d", created.ID))
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the pending freeze to be reconciled on the first tick")
	}

	// The marker is cleared once the freeze lands; the row still tracks the
	// fresh comment and its phase.
	prog, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Progress)
	require.NoError(t, err)
	require.NotNil(t, prog)
	assert.Nil(t, prog.FreezeCommentID)
	assert.Nil(t, prog.FrozenBody, "the stored frozen body is cleared with the marker")
	assert.Equal(t, freshID, prog.GitHubCommentID)
	require.NotNil(t, prog.PostedPhase)
	assert.Equal(t, "reverting", *prog.PostedPhase)

	// The same tick's progress edit lands on the tracked fresh comment.
	select {
	case edited := <-capture.edits:
		assert.Equal(t, freshID, edited.CommentID, "the tick's progress edit lands on the tracked comment")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the tick's progress edit on the tracked comment")
	}
}

// A prior drive stored the revert fold's body, its edit landed on GitHub, and
// then it died before clearing the freeze marker. The new drive's first tick
// sends the stored body again, unchanged, and clears the marker: the comment
// keeps its revert headline instead of being folded a second time or
// re-rendered with the generic fold, and nothing new is posted.
func TestE2EFreezeRetrySendsStoredFrozenBody(t *testing.T) {
	ctx := t.Context()

	f := setupApplyCommentFixture(t, applyCommentFixtureParams{
		repo:       "org/repo-freeze-stored",
		pr:         151,
		database:   "e2e_freeze_stored_db",
		applyState: state.Apply.Reverting,
	})
	st, apply, task, capture, h := f.st, f.apply, f.task, f.capture, f.handler

	h.postAndTrackComment(ctx, "org/repo-freeze-stored", 151, 12345, apply, state.Comment.Progress, "Revert window open — closes in 25m")
	supersededID := requireCommentCreate(t, capture)
	h.postAndTrackComment(ctx, "org/repo-freeze-stored", 151, 12345, apply, state.Comment.Progress, "Reverting schema change")
	freshID := requireCommentCreate(t, capture)

	postedPhase := "reverting"
	require.NoError(t, st.ApplyComments().Upsert(ctx, &storage.ApplyComment{
		ApplyID:         apply.ID,
		CommentState:    state.Comment.Progress,
		GitHubCommentID: freshID,
		PostedPhase:     &postedPhase,
		FreezeCommentID: &supersededID,
	}))
	stored := templates.RenderRevertSupersededProgressComment(templates.SupersededProgressData{
		Repo: "org/repo-freeze-stored", PR: 151, NewCommentID: freshID,
		PreviousBody: "Revert window open — closes in 25m",
	})
	recorded, err := st.ApplyComments().RecordFrozenBody(ctx, apply.ID, state.Comment.Progress, supersededID, stored)
	require.NoError(t, err)
	require.True(t, recorded)
	// The prior drive's edit landed: GitHub already shows the frozen body.
	capture.setBody(supersededID, stored)

	fake := clock.NewFake(task.CreatedAt)
	obs := f.newObserver(st, fake)
	fake.Advance(activeInterval + time.Second)
	obs.OnProgress(apply, []*storage.Task{task})

	select {
	case edited := <-capture.edits:
		assert.Equal(t, supersededID, edited.CommentID, "the retry lands on the superseded comment")
		assert.Equal(t, stored, edited.Body, "the retry sends the stored body unchanged")
	case created := <-capture.creates:
		require.FailNow(t, fmt.Sprintf("retrying a freeze must not post a new comment; got %d", created.ID))
	case <-time.After(webhookIntegrationPollDeadline):
		require.FailNow(t, "expected the stored freeze to be retried on the first tick")
	}
	body, ok := capture.body(supersededID)
	require.True(t, ok)
	assert.Equal(t, 1, strings.Count(body, "<details>"), "the comment is folded once, not twice")

	prog, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Progress)
	require.NoError(t, err)
	require.NotNil(t, prog)
	assert.Nil(t, prog.FreezeCommentID)
	assert.Nil(t, prog.FrozenBody)
	assert.Equal(t, freshID, prog.GitHubCommentID)
}

// An earlier release recorded only the superseded comment's ID, froze the
// comment, and died before clearing its marker. The current release finishing
// that marker sees the earlier release's frozen headline, leaves the comment
// as it is, and clears the marker.
func TestE2EFinishesEarlierReleaseFreezeWithoutRefolding(t *testing.T) {
	ctx := t.Context()

	f := setupApplyCommentFixture(t, applyCommentFixtureParams{
		repo:       "org/repo-freeze-earlier",
		pr:         152,
		database:   "e2e_freeze_earlier_db",
		applyState: state.Apply.Reverting,
	})
	st, apply, task, capture, h := f.st, f.apply, f.task, f.capture, f.handler

	h.postAndTrackComment(ctx, "org/repo-freeze-earlier", 152, 12345, apply, state.Comment.Progress, "Revert window open — closes in 25m")
	supersededID := requireCommentCreate(t, capture)
	h.postAndTrackComment(ctx, "org/repo-freeze-earlier", 152, 12345, apply, state.Comment.Progress, "Reverting schema change")
	freshID := requireCommentCreate(t, capture)

	postedPhase := "reverting"
	require.NoError(t, st.ApplyComments().Upsert(ctx, &storage.ApplyComment{
		ApplyID:                apply.ID,
		CommentState:           state.Comment.Progress,
		GitHubCommentID:        freshID,
		PostedPhase:            &postedPhase,
		PendingFreezeCommentID: &supersededID,
	}))
	earlierFrozen := fmt.Sprintf("Schema change reverting — the revert is tracked in [a new progress comment](https://github.com/org/repo-freeze-earlier/pull/152#issuecomment-%d).\n\n"+
		"<details>\n<summary>Progress before the revert</summary>\n\nRevert window open — closes in 25m\n\n</details>\n", freshID)
	capture.setBody(supersededID, earlierFrozen)

	fake := clock.NewFake(task.CreatedAt)
	obs := f.newObserver(st, fake)
	fake.Advance(activeInterval + time.Second)
	obs.OnProgress(apply, []*storage.Task{task})

	for {
		select {
		case edited := <-capture.edits:
			require.NotEqual(t, supersededID, edited.CommentID, "a comment an earlier release froze is not edited again")
			continue
		case created := <-capture.creates:
			require.FailNow(t, fmt.Sprintf("finishing a freeze must not post a new comment; got %d", created.ID))
		default:
		}
		break
	}
	body, ok := capture.body(supersededID)
	require.True(t, ok)
	assert.Equal(t, earlierFrozen, body, "the earlier release's frozen body is left as it was")

	prog, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Progress)
	require.NoError(t, err)
	require.NotNil(t, prog)
	assert.Nil(t, prog.PendingFreezeCommentID, "the earlier release's marker is cleared")
	assert.Equal(t, freshID, prog.GitHubCommentID)
}

// A revert rotation posts its fresh comment while GitHub refuses every edit,
// so the superseded comment's freeze fails. The same observer retries the
// freeze on its next tick, with no rotation and no new comment to prompt it,
// and sends the body it stored before the failed edit.
func TestE2EFailedFreezeRetriesOnTheNextTick(t *testing.T) {
	ctx := t.Context()

	f := setupApplyCommentFixture(t, applyCommentFixtureParams{
		repo:       "org/repo-freeze-retry",
		pr:         153,
		database:   "e2e_freeze_retry_db",
		applyState: state.Apply.RevertWindow,
	})
	st, apply, task, capture, h := f.st, f.apply, f.task, f.capture, f.handler

	h.postAndTrackComment(ctx, "org/repo-freeze-retry", 153, 12345, apply, state.Comment.Progress, "Revert window open — closes in 25m")
	preRevertID := requireCommentCreate(t, capture)

	fake := clock.NewFake(task.CreatedAt)
	obs := f.newObserver(st, fake)

	capture.setFailEdits(true)
	apply.State = state.Apply.Reverting
	obs.OnProgress(apply, []*storage.Task{task})
	freshID := requireCommentCreate(t, capture)
	assert.Empty(t, bufferedEdits(capture), "GitHub refused every edit")

	prog, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Progress)
	require.NoError(t, err)
	require.NotNil(t, prog)
	assert.Equal(t, freshID, prog.GitHubCommentID)
	require.NotNil(t, prog.FreezeCommentID, "the failed freeze stays owed")
	assert.Equal(t, preRevertID, *prog.FreezeCommentID)
	require.NotNil(t, prog.FrozenBody, "the frozen body is stored before the edit")
	stored := *prog.FrozenBody
	assert.Contains(t, stored, "Progress before the revert — the revert is tracked in")

	capture.setFailEdits(false)
	task.RowsCopied = 300
	task.ProgressPercent = 30
	fake.Advance(activeInterval + time.Second)
	obs.OnProgress(apply, []*storage.Task{task})

	edits := bufferedEdits(capture)
	require.Len(t, edits, 2, "the tick freezes the superseded comment, then edits the tracked one")
	assert.Equal(t, preRevertID, edits[0].CommentID, "the retried freeze lands on the superseded comment")
	assert.Equal(t, stored, edits[0].Body, "the retry sends the stored body")
	assert.Equal(t, freshID, edits[1].CommentID, "the tick's progress edit lands on the tracked comment")
	assert.Empty(t, capture.creates, "a freeze retry posts no comment")

	prog, err = st.ApplyComments().Get(ctx, apply.ID, state.Comment.Progress)
	require.NoError(t, err)
	require.NotNil(t, prog)
	assert.Nil(t, prog.FreezeCommentID)
	assert.Nil(t, prog.FrozenBody)
}

// A person deleted the superseded comment before its owed freeze landed.
// The observer finds the comment gone, clears the marker without editing
// anything, and carries on editing the tracked comment, so the missing
// comment cannot hold back a later rotation.
func TestE2EOwedFreezeOfADeletedCommentIsCleared(t *testing.T) {
	ctx := t.Context()

	f := setupApplyCommentFixture(t, applyCommentFixtureParams{
		repo:       "org/repo-freeze-gone",
		pr:         154,
		database:   "e2e_freeze_gone_db",
		applyState: state.Apply.Reverting,
	})
	st, apply, task, capture, h := f.st, f.apply, f.task, f.capture, f.handler

	h.postAndTrackComment(ctx, "org/repo-freeze-gone", 154, 12345, apply, state.Comment.Progress, "Revert window open — closes in 25m")
	supersededID := requireCommentCreate(t, capture)
	h.postAndTrackComment(ctx, "org/repo-freeze-gone", 154, 12345, apply, state.Comment.Progress, "Reverting schema change")
	freshID := requireCommentCreate(t, capture)

	postedPhase := "reverting"
	require.NoError(t, st.ApplyComments().Upsert(ctx, &storage.ApplyComment{
		ApplyID:         apply.ID,
		CommentState:    state.Comment.Progress,
		GitHubCommentID: freshID,
		PostedPhase:     &postedPhase,
		FreezeCommentID: &supersededID,
	}))
	capture.deleteComment(supersededID)

	fake := clock.NewFake(task.CreatedAt)
	obs := f.newObserver(st, fake)
	fake.Advance(activeInterval + time.Second)
	obs.OnProgress(apply, []*storage.Task{task})

	edits := bufferedEdits(capture)
	require.Len(t, edits, 1, "only the tracked comment is edited")
	assert.Equal(t, freshID, edits[0].CommentID)
	assert.Empty(t, capture.creates)

	prog, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Progress)
	require.NoError(t, err)
	require.NotNil(t, prog)
	assert.Nil(t, prog.FreezeCommentID, "the deleted comment's freeze is no longer owed")
	assert.Nil(t, prog.FrozenBody)
	assert.Equal(t, freshID, prog.GitHubCommentID)
}

// An earlier rotation's freeze is still owed when the operator's revert takes
// effect. The revert's rotation would record its own superseded comment in
// the same marker and leave the older comment unfolded for good, so it waits.
// While it waits, the pre-revert comment is not edited, even though a progress
// edit is due: it is the comment the rotation will fold, and it must keep the
// state its own period ended in. Once the older fold lands, one tick folds the
// older comment, then rotates for the revert and folds the pre-revert comment
// with its revert-window content.
func TestE2ERotationWaitsForAnOwedFreeze(t *testing.T) {
	ctx := t.Context()

	f := setupApplyCommentFixture(t, applyCommentFixtureParams{
		repo:       "org/repo-freeze-defer",
		pr:         155,
		database:   "e2e_freeze_defer_db",
		applyState: state.Apply.RevertWindow,
	})
	st, apply, task, capture, h := f.st, f.apply, f.task, f.capture, f.handler

	h.postAndTrackComment(ctx, "org/repo-freeze-defer", 155, 12345, apply, state.Comment.Progress, "Running — 60% copied")
	olderID := requireCommentCreate(t, capture)
	h.postAndTrackComment(ctx, "org/repo-freeze-defer", 155, 12345, apply, state.Comment.Progress, "Revert window open — closes in 25m")
	preRevertID := requireCommentCreate(t, capture)

	prog, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Progress)
	require.NoError(t, err)
	require.NotNil(t, prog)
	prog.FreezeCommentID = &olderID
	require.NoError(t, st.ApplyComments().Upsert(ctx, prog))

	fake := clock.NewFake(task.CreatedAt)
	obs := f.newObserver(st, fake)

	capture.failEditsOf(olderID, http.StatusBadGateway)
	apply.State = state.Apply.Reverting
	fake.Advance(activeInterval + time.Second)
	obs.OnProgress(apply, []*storage.Task{task})
	assert.Empty(t, capture.creates, "the revert does not rotate while an earlier freeze is owed")
	assert.Empty(t, bufferedEdits(capture), "the pre-revert comment is not edited while its rotation waits")

	prog, err = st.ApplyComments().Get(ctx, apply.ID, state.Comment.Progress)
	require.NoError(t, err)
	require.NotNil(t, prog)
	assert.Equal(t, preRevertID, prog.GitHubCommentID)
	require.NotNil(t, prog.FreezeCommentID)
	assert.Equal(t, olderID, *prog.FreezeCommentID, "the earlier freeze's marker is not overwritten")

	capture.clearEditFailure(olderID)
	fake.Advance(activeInterval + time.Second)
	obs.OnProgress(apply, []*storage.Task{task})

	freshID := requireCommentCreate(t, capture)
	edits := bufferedEdits(capture)
	require.Len(t, edits, 2, "fold the older comment, then fold the pre-revert comment")
	assert.Equal(t, olderID, edits[0].CommentID, "the owed freeze lands first")
	assert.Contains(t, edits[0].Body, fmt.Sprintf("#issuecomment-%d", preRevertID), "the older comment links to the comment that replaced it")
	assert.Equal(t, preRevertID, edits[1].CommentID, "the revert's freeze lands on the comment it superseded")
	assert.Contains(t, edits[1].Body, "Progress before the revert — the revert is tracked in")
	assert.Contains(t, edits[1].Body, fmt.Sprintf("#issuecomment-%d", freshID))
	assert.Contains(t, edits[1].Body, "Revert window open — closes in 25m", "the folded comment keeps its pre-revert content")

	prog, err = st.ApplyComments().Get(ctx, apply.ID, state.Comment.Progress)
	require.NoError(t, err)
	require.NotNil(t, prog)
	assert.Equal(t, freshID, prog.GitHubCommentID)
	assert.Nil(t, prog.FreezeCommentID)
	assert.Nil(t, prog.FrozenBody)
}

// GitHub rejects the fold of an earlier rotation's comment outright, for
// example because the folded body is one it refuses. Retrying the same edit
// cannot land, so the observer clears the marker and leaves that comment as
// it is. The operator's revert then rotates in the same tick instead of
// waiting on a fold that will never succeed.
func TestE2ERejectedFreezeDoesNotHoldBackRotation(t *testing.T) {
	ctx := t.Context()

	f := setupApplyCommentFixture(t, applyCommentFixtureParams{
		repo:       "org/repo-freeze-rejected",
		pr:         157,
		database:   "e2e_freeze_rejected_db",
		applyState: state.Apply.RevertWindow,
	})
	st, apply, task, capture, h := f.st, f.apply, f.task, f.capture, f.handler

	h.postAndTrackComment(ctx, "org/repo-freeze-rejected", 157, 12345, apply, state.Comment.Progress, "Running — 60% copied")
	olderID := requireCommentCreate(t, capture)
	h.postAndTrackComment(ctx, "org/repo-freeze-rejected", 157, 12345, apply, state.Comment.Progress, "Revert window open — closes in 25m")
	preRevertID := requireCommentCreate(t, capture)

	prog, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Progress)
	require.NoError(t, err)
	require.NotNil(t, prog)
	prog.FreezeCommentID = &olderID
	require.NoError(t, st.ApplyComments().Upsert(ctx, prog))

	olderBody, ok := capture.body(olderID)
	require.True(t, ok)
	capture.failEditsOf(olderID, http.StatusUnprocessableEntity)

	fake := clock.NewFake(task.CreatedAt)
	obs := f.newObserver(st, fake)
	apply.State = state.Apply.Reverting
	obs.OnProgress(apply, []*storage.Task{task})

	freshID := requireCommentCreate(t, capture)
	edits := bufferedEdits(capture)
	require.Len(t, edits, 1, "only the pre-revert comment is folded")
	assert.Equal(t, preRevertID, edits[0].CommentID)
	assert.Contains(t, edits[0].Body, "Progress before the revert — the revert is tracked in")
	assert.Contains(t, edits[0].Body, fmt.Sprintf("#issuecomment-%d", freshID))

	body, ok := capture.body(olderID)
	require.True(t, ok)
	assert.Equal(t, olderBody, body, "the rejected comment is left as it was")

	prog, err = st.ApplyComments().Get(ctx, apply.ID, state.Comment.Progress)
	require.NoError(t, err)
	require.NotNil(t, prog)
	assert.Equal(t, freshID, prog.GitHubCommentID)
	assert.Nil(t, prog.FreezeCommentID, "neither freeze is owed")
	assert.Nil(t, prog.FrozenBody)
}

// A revert rotation's tracking write commits, but the observer sees an error,
// so it keeps the fresh comment as pending. A later drive reads the marker the
// write left and folds the superseded comment. When the first observer next
// adopts its pending comment, it finds the row already tracking it and does
// not write it again, so the folded comment is not folded a second time.
func TestE2EAdoptingAnAlreadyTrackedRotationDoesNotRefold(t *testing.T) {
	ctx := t.Context()

	f := setupApplyCommentFixture(t, applyCommentFixtureParams{
		repo:       "org/repo-freeze-adopt",
		pr:         156,
		database:   "e2e_freeze_adopt_db",
		applyState: state.Apply.RevertWindow,
	})
	st, apply, task, capture, h := f.st, f.apply, f.task, f.capture, f.handler

	h.postAndTrackComment(ctx, "org/repo-freeze-adopt", 156, 12345, apply, state.Comment.Progress, "Revert window open — closes in 25m")
	preRevertID := requireCommentCreate(t, capture)

	ambiguous := &committedUpsertErrorStorage{Storage: st}
	fake := clock.NewFake(task.CreatedAt)
	obs := f.newObserver(ambiguous, fake)

	apply.State = state.Apply.Reverting
	obs.OnProgress(apply, []*storage.Task{task})
	freshID := requireCommentCreate(t, capture)
	for _, edited := range bufferedEdits(capture) {
		assert.NotEqual(t, preRevertID, edited.CommentID, "an untracked rotation does not fold its predecessor")
	}

	later := f.newObserver(st, fake)
	fake.Advance(activeInterval + time.Second)
	later.OnProgress(apply, []*storage.Task{task})
	edits := bufferedEdits(capture)
	require.NotEmpty(t, edits)
	assert.Equal(t, preRevertID, edits[0].CommentID, "the later drive folds the superseded comment")

	ambiguous.heal()
	fake.Advance(activeInterval + time.Second)
	obs.OnProgress(apply, []*storage.Task{task})
	for _, edited := range bufferedEdits(capture) {
		assert.NotEqual(t, preRevertID, edited.CommentID, "adoption does not fold the comment again")
	}
	assert.Empty(t, capture.creates)

	body, ok := capture.body(preRevertID)
	require.True(t, ok)
	assert.Equal(t, 1, strings.Count(body, "<details>"), "the comment is folded once")

	prog, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Progress)
	require.NoError(t, err)
	require.NotNil(t, prog)
	assert.Equal(t, freshID, prog.GitHubCommentID)
	assert.Nil(t, prog.FreezeCommentID)
	assert.Nil(t, prog.FrozenBody)
}

// When a deferred cutover completes into a still-active apply (the revert
// window), the observer unmutes and posts a fresh progress comment tracking
// the post-cutover phase — the operator issued the cutover command, so its
// effect belongs at the bottom of the PR timeline. The spent cutover prompt is
// frozen into a collapsed details block pointing at the fresh comment, its
// stored row is superseded so no later observer treats it as the live comment,
// and later progress edits land on the fresh comment.
func TestE2EDeferredCutoverRotatesProgressComment(t *testing.T) {
	ctx := t.Context()

	// The apply copied all rows and paused at the deferred-cutover gate: the
	// progress comment froze and the cutover prompt was posted.
	f := setupApplyCommentFixture(t, applyCommentFixtureParams{
		repo:       "org/repo-cutover-rotate",
		pr:         146,
		database:   "e2e_cutover_rotate_db",
		applyState: state.Apply.WaitingForCutover,
	})
	st, apply, task, capture, h := f.st, f.apply, f.task, f.capture, f.handler

	h.postAndTrackComment(ctx, "org/repo-cutover-rotate", 146, 12345, apply, state.Comment.Progress, "Copy complete — waiting for cutover")
	preCutoverProgressID := requireCommentCreate(t, capture)
	h.postAndTrackComment(ctx, "org/repo-cutover-rotate", 146, 12345, apply, state.Comment.Cutover, "Ready for cutover — run `schemabot cutover` to proceed")
	cutoverPromptID := requireCommentCreate(t, capture)

	fake := clock.NewFake(task.CreatedAt)
	obs := f.newObserver(st, fake)

	// The operator ran the cutover and it completed into the revert window.
	// The first progress tick past the gate rotates: fresh comment in, prompt
	// folded.
	apply.State = state.Apply.RevertWindow
	task.State = state.Task.RevertWindow
	obs.OnProgress(apply, []*storage.Task{task})

	var newProgressID int64
	select {
	case created := <-capture.creates:
		newProgressID = created.ID
		assert.Contains(t, created.Body, "Schema Change Status — Staging")
		assert.Contains(t, created.Body, "**Status**: Revert Window")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected a new progress comment to be posted when the deferred cutover completes")
	}
	assert.NotEqual(t, cutoverPromptID, newProgressID, "the rotation must post a new comment, not reuse the cutover prompt")
	assert.NotEqual(t, preCutoverProgressID, newProgressID, "the rotation must post a new comment, not reuse the frozen progress comment")

	// The spent cutover prompt is frozen into a collapsed details block
	// pointing at its successor, with the prompt preserved inside the fold.
	select {
	case edited := <-capture.edits:
		assert.Equal(t, cutoverPromptID, edited.CommentID, "the freeze edit lands on the cutover prompt")
		assert.Contains(t, edited.Body, "Cutover prompt — the cutover completed")
		assert.Contains(t, edited.Body, fmt.Sprintf("#issuecomment-%d", newProgressID), "the frozen prompt links to its successor")
		assert.Contains(t, edited.Body, "<details>")
		assert.Contains(t, edited.Body, "Ready for cutover", "the prompt body is preserved inside the fold")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the cutover prompt to be frozen")
	}

	// The progress row tracks the new comment with no freeze left owing and
	// records the post-cutover phase; the cutover row is consumed so no later
	// observer treats the folded prompt as the live comment.
	prog, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Progress)
	require.NoError(t, err)
	require.NotNil(t, prog)
	assert.Equal(t, newProgressID, prog.GitHubCommentID)
	assert.Nil(t, prog.FreezeCommentID)
	assert.Nil(t, prog.FrozenBody, "the stored frozen body is cleared with the marker")
	require.NotNil(t, prog.PostedPhase)
	assert.Equal(t, "revert_window", *prog.PostedPhase, "the fresh comment records the post-cutover phase")
	cutoverRow, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Cutover)
	require.NoError(t, err)
	require.NotNil(t, cutoverRow)
	assert.NotNil(t, cutoverRow.SupersededAt, "the cutover row is superseded once its prompt is folded")

	// A later tick edits the fresh comment in place — the observer is unmuted
	// and the rotation happened exactly once.
	fake.Advance(activeInterval + time.Second)
	obs.OnProgress(apply, []*storage.Task{task})
	select {
	case edited := <-capture.edits:
		assert.Equal(t, newProgressID, edited.CommentID, "later edits land on the fresh comment")
	case created := <-capture.creates:
		require.FailNow(t, fmt.Sprintf("a deferred cutover must rotate exactly once; got another new comment %d", created.ID))
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected an in-place edit of the fresh progress comment on the next tick")
	}

	// A fresh observer — a later drive claim after a restart — finds the
	// superseded cutover row and the recorded post-cutover phase, stays
	// unmuted, and edits the tracked comment in place.
	obs2 := f.newObserver(st, fake)
	task.RowsCopied = 900
	task.ProgressPercent = 90
	fake.Advance(activeInterval + time.Second)
	obs2.OnProgress(apply, []*storage.Task{task})
	select {
	case edited := <-capture.edits:
		assert.Equal(t, newProgressID, edited.CommentID, "a fresh observer edits the tracked comment in place")
	case created := <-capture.creates:
		require.FailNow(t, fmt.Sprintf("a fresh observer must not rotate for a cutover already tracked; got new comment %d", created.ID))
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the fresh observer to edit the tracked progress comment")
	}
}

// A post-cutover rotation whose fresh comment lands but whose cutover-row
// supersede write fails must not re-mute the observer: the rotation already
// happened, so the still-live row is stale. Later ticks keep editing the
// fresh comment while retrying the supersede, and once storage heals the row
// is consumed so later observers neither re-mute on the folded prompt nor
// complete it on terminal.
func TestE2EDeferredCutoverSupersedeRetriedUntilItLands(t *testing.T) {
	ctx := t.Context()

	f := setupApplyCommentFixture(t, applyCommentFixtureParams{
		repo:       "org/repo-cutover-supersede-retry",
		pr:         149,
		database:   "e2e_cutover_supersede_retry_db",
		applyState: state.Apply.WaitingForCutover,
	})
	st, apply, task, capture, h := f.st, f.apply, f.task, f.capture, f.handler

	h.postAndTrackComment(ctx, "org/repo-cutover-supersede-retry", 149, 12345, apply, state.Comment.Progress, "Copy complete — waiting for cutover")
	requireCommentCreate(t, capture)
	h.postAndTrackComment(ctx, "org/repo-cutover-supersede-retry", 149, 12345, apply, state.Comment.Cutover, "Ready for cutover")
	cutoverPromptID := requireCommentCreate(t, capture)

	failingStorage := &failingCommentSupersedeStorage{Storage: st}
	fake := clock.NewFake(task.CreatedAt)
	obs := f.newObserver(failingStorage, fake)

	// The cutover completes into the revert window. The rotation posts the
	// fresh comment and folds the prompt, but consuming the cutover row fails.
	apply.State = state.Apply.RevertWindow
	task.State = state.Task.RevertWindow
	obs.OnProgress(apply, []*storage.Task{task})

	var freshProgressID int64
	select {
	case created := <-capture.creates:
		freshProgressID = created.ID
		assert.Contains(t, created.Body, "**Status**: Revert Window")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the rotation to post a fresh progress comment")
	}
	select {
	case edited := <-capture.edits:
		assert.Equal(t, cutoverPromptID, edited.CommentID, "the freeze edit lands on the cutover prompt")
		assert.Contains(t, edited.Body, "Cutover prompt — the cutover completed")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the cutover prompt to be frozen")
	}
	cutoverRow, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Cutover)
	require.NoError(t, err)
	require.NotNil(t, cutoverRow)
	require.Nil(t, cutoverRow.SupersededAt, "the injected outage keeps the cutover row live")

	// While the outage lasts, later ticks keep editing the fresh comment — the
	// still-live cutover row is known-stale to this observer — and never post
	// a duplicate rotation.
	task.RowsCopied = 700
	task.ProgressPercent = 70
	fake.Advance(activeInterval + time.Second)
	obs.OnProgress(apply, []*storage.Task{task})
	select {
	case edited := <-capture.edits:
		assert.Equal(t, freshProgressID, edited.CommentID, "progress edits land on the fresh comment while the supersede is owed")
	case created := <-capture.creates:
		require.FailNow(t, fmt.Sprintf("a deferred cutover must rotate exactly once; got another new comment %d", created.ID))
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected an in-place edit of the fresh progress comment during the outage")
	}

	// Once storage heals, the next tick's retry consumes the cutover row while
	// the tick still edits the fresh comment in place.
	failingStorage.heal()
	task.RowsCopied = 800
	task.ProgressPercent = 80
	fake.Advance(activeInterval + time.Second)
	obs.OnProgress(apply, []*storage.Task{task})
	select {
	case edited := <-capture.edits:
		assert.Equal(t, freshProgressID, edited.CommentID)
	case created := <-capture.creates:
		require.FailNow(t, fmt.Sprintf("the supersede retry must not post a comment; got %d", created.ID))
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected an in-place edit of the fresh progress comment after healing")
	}
	cutoverRow, err = st.ApplyComments().Get(ctx, apply.ID, state.Comment.Cutover)
	require.NoError(t, err)
	require.NotNil(t, cutoverRow)
	assert.NotNil(t, cutoverRow.SupersededAt, "the retried supersede consumes the cutover row once storage heals")
}

// While the cutover prompt is live and unanswered, states that do not follow
// from a completed cutover — a restart recovery re-copying the parked apply, a
// retryable failure at the gate, the gate state itself — keep the observer
// muted: no fresh progress comment is posted and the prompt is never folded
// under a false record of a completed cutover. Only a post-cutover phase (revert
// window, reverting, skipping revert) proves the operator's cutover happened
// and unmutes.
func TestE2EDeferredCutoverPromptStaysMutedWithoutCutover(t *testing.T) {
	ctx := t.Context()

	f := setupApplyCommentFixture(t, applyCommentFixtureParams{
		repo:       "org/repo-cutover-muted",
		pr:         151,
		database:   "e2e_cutover_muted_db",
		applyState: state.Apply.WaitingForCutover,
	})
	st, apply, task, capture, h := f.st, f.apply, f.task, f.capture, f.handler

	h.postAndTrackComment(ctx, "org/repo-cutover-muted", 151, 12345, apply, state.Comment.Progress, "Copy complete — waiting for cutover")
	preCutoverProgressID := requireCommentCreate(t, capture)
	h.postAndTrackComment(ctx, "org/repo-cutover-muted", 151, 12345, apply, state.Comment.Cutover, "Ready for cutover")
	requireCommentCreate(t, capture)

	fake := clock.NewFake(task.CreatedAt)

	// Each state is observed by a fresh observer — a restart recovery hands
	// the apply to a new drive claim, which must rediscover the live prompt
	// and stay muted rather than mistake its own arrival for a cutover.
	for _, applyState := range []string{state.Apply.Running, state.Apply.FailedRetryable, state.Apply.WaitingForCutover} {
		obs := f.newObserver(st, fake)
		apply.State = applyState
		fake.Advance(activeInterval + time.Second)
		obs.OnProgress(apply, []*storage.Task{task})
		select {
		case created := <-capture.creates:
			require.FailNow(t, fmt.Sprintf("state %q must not rotate while the prompt is unanswered; got new comment %d: %s", applyState, created.ID, created.Body))
		case edited := <-capture.edits:
			require.FailNow(t, fmt.Sprintf("state %q must not edit while the prompt is unanswered; got an edit of %d: %s", applyState, edited.CommentID, edited.Body))
		case <-time.After(100 * time.Millisecond):
		}
	}

	// The prompt row stays live — the gate is still waiting for its answer —
	// and the tracked progress comment is untouched, recording no post-cutover
	// phase.
	cutoverRow, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Cutover)
	require.NoError(t, err)
	require.NotNil(t, cutoverRow)
	assert.Nil(t, cutoverRow.SupersededAt, "the prompt row stays live while no cutover happened")
	prog, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Progress)
	require.NoError(t, err)
	require.NotNil(t, prog)
	assert.Equal(t, preCutoverProgressID, prog.GitHubCommentID, "the tracked progress comment is unchanged")
	assert.False(t, postCutoverPhase(trackedPhase(prog)), "no post-cutover phase is recorded without a cutover")
}

// A deferred-cutover apply that parks at the gate while a freeze of its
// database is in effect cannot run its cutover without an override. The
// progress comment says a freeze holds the cutover, and the command in its
// footer carries the --override placeholder, so the pasted command is the one
// the freeze lets through.
func TestE2EDeferredCutoverHeldByAFreezeOffersTheOverride(t *testing.T) {
	ctx := t.Context()

	f := setupApplyCommentFixture(t, applyCommentFixtureParams{
		repo:         "org/repo-cutover-frozen",
		pr:           157,
		database:     "e2e_cutover_frozen_db",
		applyState:   state.Apply.Checksumming,
		deferCutover: true,
	})
	st, apply, task, capture, h := f.st, f.apply, f.task, f.capture, f.handler

	freezeID := engine.NewFreezeID()
	_, err := st.Freezes().Create(ctx, &storage.EnvironmentFreeze{
		Identifier:  freezeID,
		Environment: apply.Environment,
		Databases:   []string{apply.Database},
		Kind:        storage.FreezeKindOnDemand,
		Running:     storage.FreezeRunningContinue,
		StartsAt:    time.Now().Add(-time.Hour),
		Reason:      "incident 45",
		CreatedBy:   "alice",
		Source:      storage.FreezeSourceManual,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = st.Freezes().Lift(context.WithoutCancel(t.Context()), freezeID, "alice", "test done")
	})

	h.postAndTrackComment(ctx, "org/repo-cutover-frozen", 157, 12345, apply, state.Comment.Progress, "Checksumming to verify data")
	progressID := requireCommentCreate(t, capture)

	cfg := h.commentObserverConfig(f.factory, apply.Repository, apply.PullRequest, apply.InstallationID)
	cfg.ApplyID = apply.ID
	fake := clock.NewFake(task.CreatedAt)
	cfg.Clock = fake
	obs := NewCommentObserver(cfg)

	apply.State = state.Apply.WaitingForCutover
	task.State = state.Task.WaitingForCutover
	task.RowsCopied = 1000
	task.ProgressPercent = 100
	obs.OnProgress(apply, []*storage.Task{task})

	select {
	case edited := <-capture.edits:
		assert.Equal(t, progressID, edited.CommentID, "the gate edits the tracked progress comment")
		assert.Contains(t, edited.Body, "A freeze holds this cutover. Wait for the freeze to end, or if the cutover can't wait, run it with your reason:\n"+
			fmt.Sprintf("```\nschemabot cutover %s -e staging --override \"<why it can't wait>\"\n```\n", apply.ApplyIdentifier))
		assert.NotContains(t, edited.Body, "To proceed with cutover:")
	case created := <-capture.creates:
		require.FailNow(t, fmt.Sprintf("reaching the gate must not post a comment; got %d: %s", created.ID, created.Body))
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the progress comment to move to waiting for cutover")
	}

	// A freeze approver approves carol's override of this cutover from the
	// pull request. The gate now lets carol's cutover through, so the next
	// render offers her the plain command.
	request, err := st.FreezeOverrides().Create(ctx, &storage.FreezeOverrideRequest{
		Identifier:  engine.NewFreezeOverrideID(),
		Environment: apply.Environment,
		Action:      storage.FreezeOverrideActionCutover,
		TargetID:    apply.ApplyIdentifier,
		Database:    apply.Database,
		Repository:  apply.Repository,
		PullRequest: apply.PullRequest,
		PRAuthor:    storage.GitHubIdentity("testuser"),
		Blockers:    []string{"freeze " + freezeID},
		Reason:      "fix the index",
		RequestedBy: storage.GitHubIdentity("carol"),
		ExpiresAt:   time.Now().Add(time.Hour),
	})
	require.NoError(t, err)
	schemabotDB := openDriftDB(t, e2eSchemabotDSN)
	t.Cleanup(func() {
		_, err := schemabotDB.ExecContext(context.WithoutCancel(t.Context()), "DELETE FROM `freeze_override_requests` WHERE `override_identifier` = ?", request.Identifier)
		assert.NoError(t, err)
	})
	_, err = st.FreezeOverrides().Approve(ctx, request.Identifier, storage.GitHubIdentity("dave"))
	require.NoError(t, err)

	fake.Advance(activeInterval + time.Second)
	obs.OnProgress(apply, []*storage.Task{task})
	select {
	case edited := <-capture.edits:
		assert.Contains(t, edited.Body, "A freeze holds this cutover. Its override is approved, so @carol can run the cutover now:\n"+
			fmt.Sprintf("```\nschemabot cutover %s -e staging\n```\n", apply.ApplyIdentifier))
	case created := <-capture.creates:
		require.FailNow(t, fmt.Sprintf("an approval must not post a comment; got %d: %s", created.ID, created.Body))
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the progress comment to offer the approved cutover")
	}
}

// A deferred-cutover apply that finishes its checksum parks at the gate in
// waiting_for_cutover until the operator's cutover command arrives. Reaching
// the gate is not a command taking effect, so the tracked progress comment
// moves from checksumming to waiting for cutover in place, carrying the
// pasteable cutover command in its footer, and no other comment is posted —
// not by a later tick at the gate, and not by a fresh observer after a
// restart.
func TestE2EDeferredCutoverParkedGateEditsProgressInPlace(t *testing.T) {
	ctx := t.Context()

	f := setupApplyCommentFixture(t, applyCommentFixtureParams{
		repo:         "org/repo-cutover-parked",
		pr:           154,
		database:     "e2e_cutover_parked_db",
		applyState:   state.Apply.Checksumming,
		deferCutover: true,
	})
	st, apply, task, capture, h := f.st, f.apply, f.task, f.capture, f.handler

	h.postAndTrackComment(ctx, "org/repo-cutover-parked", 154, 12345, apply, state.Comment.Progress, "Checksumming to verify data")
	progressID := requireCommentCreate(t, capture)

	fake := clock.NewFake(task.CreatedAt)
	obs := f.newObserver(st, fake)

	// The checksum passed and the apply parked at the gate.
	apply.State = state.Apply.WaitingForCutover
	task.State = state.Task.WaitingForCutover
	task.RowsCopied = 1000
	task.ProgressPercent = 100
	obs.OnProgress(apply, []*storage.Task{task})

	select {
	case edited := <-capture.edits:
		assert.Equal(t, progressID, edited.CommentID, "the gate edits the tracked progress comment")
		assert.Contains(t, edited.Body, "**Status**: Waiting for Cutover")
		assert.Contains(t, edited.Body, fmt.Sprintf("To proceed with cutover:\n```\nschemabot cutover %s -e staging\n```\n", apply.ApplyIdentifier))
	case created := <-capture.creates:
		require.FailNow(t, fmt.Sprintf("reaching the gate must not post a comment; got %d: %s", created.ID, created.Body))
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the progress comment to move to waiting for cutover")
	}

	cutoverRow, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Cutover)
	require.NoError(t, err)
	assert.Nil(t, cutoverRow, "no cutover prompt comment is tracked")
	prog, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Progress)
	require.NoError(t, err)
	require.NotNil(t, prog)
	assert.Equal(t, progressID, prog.GitHubCommentID, "the progress comment stays the tracked one")

	// A later tick at the gate, and a fresh observer on a restart, keep the
	// same comment: neither posts.
	for _, o := range []*CommentObserver{obs, f.newObserver(st, fake)} {
		fake.Advance(stagnantInterval + time.Second)
		o.OnProgress(apply, []*storage.Task{task})
		select {
		case created := <-capture.creates:
			require.FailNow(t, fmt.Sprintf("a tick at the gate must not post a comment; got %d: %s", created.ID, created.Body))
		case edited := <-capture.edits:
			assert.Equal(t, progressID, edited.CommentID, "an edit at the gate lands on the tracked progress comment")
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// When the operator's cutover takes effect on a deferred apply that is still
// active, the effect is tracked in a fresh progress comment at the bottom of
// the PR and the comment that waited for cutover is folded into a details
// block pointing at it. The durable cutover control request is what marks
// the cutover as the operator's. The rotation happens once, whichever cutover
// phase the first tick past the gate finds — cutting over, or the revert
// window when cutting over passed between ticks — and later phases of the same
// cutover, later ticks, and a fresh observer all edit the fresh comment in
// place.
func TestE2EDeferredCutoverCommandRotatesProgressComment(t *testing.T) {
	for name, firstPhase := range map[string]string{
		"cutting over":  state.Apply.CuttingOver,
		"revert window": state.Apply.RevertWindow,
	} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			repo := "org/repo-cutover-command-" + strings.ReplaceAll(name, " ", "-")
			f := setupApplyCommentFixture(t, applyCommentFixtureParams{
				repo:         repo,
				pr:           156,
				database:     "e2e_cutover_cmd_" + strings.Fields(name)[0],
				applyState:   state.Apply.WaitingForCutover,
				deferCutover: true,
			})
			st, apply, task, capture, h := f.st, f.apply, f.task, f.capture, f.handler

			h.postAndTrackComment(ctx, repo, 156, 12345, apply, state.Comment.Progress, "Waiting for Cutover — run `schemabot cutover` to proceed")
			gateProgressID := requireCommentCreate(t, capture)

			// The operator's cutover command was recorded durably before it
			// was acknowledged.
			_, _, err := st.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
				ApplyID:     apply.ID,
				Operation:   storage.ControlOperationCutover,
				RequestedBy: "operator",
			})
			require.NoError(t, err)

			fake := clock.NewFake(task.CreatedAt)
			obs := f.newObserver(st, fake)

			apply.State = firstPhase
			task.State = state.Task.CuttingOver
			obs.OnProgress(apply, []*storage.Task{task})

			var freshID int64
			select {
			case created := <-capture.creates:
				freshID = created.ID
				assert.Contains(t, created.Body, "Schema Change Status — Staging")
			case <-time.After(5 * time.Second):
				require.FailNow(t, "expected a fresh progress comment when the cutover takes effect")
			}

			select {
			case edited := <-capture.edits:
				assert.Equal(t, gateProgressID, edited.CommentID, "the fold lands on the comment that waited for cutover")
				assert.True(t, strings.HasPrefix(edited.Body, fmt.Sprintf(
					"Progress before the cutover — the cutover is tracked in [a new progress comment](https://github.com/%s/pull/156#issuecomment-%d).", repo, freshID)), edited.Body)
				assert.Contains(t, edited.Body, "<summary>Progress before the cutover</summary>")
				assert.Contains(t, edited.Body, "Waiting for Cutover — run `schemabot cutover` to proceed", "the waiting rendering is kept inside the fold")
			case <-time.After(5 * time.Second):
				require.FailNow(t, "expected the comment that waited for cutover to be folded")
			}

			prog, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Progress)
			require.NoError(t, err)
			require.NotNil(t, prog)
			assert.Equal(t, freshID, prog.GitHubCommentID)
			assert.Nil(t, prog.FreezeCommentID, "the fold landed, so none is owed")
			require.NotNil(t, prog.PostedPhase)
			assert.Equal(t, controlPhase(firstPhase), *prog.PostedPhase)

			// The cutover moves on into the revert window, a later tick runs,
			// and a fresh observer takes over: each edits the fresh comment.
			apply.State = state.Apply.RevertWindow
			task.State = state.Task.RevertWindow
			for _, o := range []*CommentObserver{obs, obs, f.newObserver(st, fake)} {
				fake.Advance(activeInterval + time.Second)
				o.OnProgress(apply, []*storage.Task{task})
				select {
				case created := <-capture.creates:
					require.FailNow(t, fmt.Sprintf("a cutover rotates once; got another comment %d: %s", created.ID, created.Body))
				case edited := <-capture.edits:
					assert.Equal(t, freshID, edited.CommentID, "later edits land on the fresh comment")
				case <-time.After(100 * time.Millisecond):
				}
			}
		})
	}
}

// A deferred apply submitted with skip-revert chosen upfront passes from the
// cutover straight into skipping revert, so the first tick past the gate can
// find it there with only the operator's cutover request on record. That tick
// still owes the cutover command's rotation: a fresh progress comment at the
// bottom of the PR, with the comment that waited for cutover folded under the
// cutover's headline. Later ticks and a fresh observer edit the fresh comment.
func TestE2EDeferredCutoverFirstObservedSkippingRevertRotates(t *testing.T) {
	ctx := t.Context()
	const repo = "org/repo-cutover-skip-revert"
	f := setupApplyCommentFixture(t, applyCommentFixtureParams{
		repo:         repo,
		pr:           158,
		database:     "e2e_cutover_skip_revert_db",
		applyState:   state.Apply.WaitingForCutover,
		deferCutover: true,
	})
	st, apply, task, capture, h := f.st, f.apply, f.task, f.capture, f.handler

	h.postAndTrackComment(ctx, repo, 158, 12345, apply, state.Comment.Progress, "Waiting for Cutover — run `schemabot cutover` to proceed")
	gateProgressID := requireCommentCreate(t, capture)

	_, _, err := st.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
		ApplyID:     apply.ID,
		Operation:   storage.ControlOperationCutover,
		RequestedBy: "operator",
	})
	require.NoError(t, err)

	fake := clock.NewFake(task.CreatedAt)
	obs := f.newObserver(st, fake)

	apply.State = state.Apply.SkippingRevert
	task.State = state.Task.RevertWindow
	obs.OnProgress(apply, []*storage.Task{task})

	freshID := requireCommentCreate(t, capture)
	select {
	case edited := <-capture.edits:
		assert.Equal(t, gateProgressID, edited.CommentID, "the fold lands on the comment that waited for cutover")
		assert.True(t, strings.HasPrefix(edited.Body, fmt.Sprintf(
			"Progress before the cutover — the cutover is tracked in [a new progress comment](https://github.com/%s/pull/158#issuecomment-%d).", repo, freshID)), edited.Body)
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the comment that waited for cutover to be folded")
	}

	prog, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Progress)
	require.NoError(t, err)
	require.NotNil(t, prog)
	assert.Equal(t, freshID, prog.GitHubCommentID)
	require.NotNil(t, prog.PostedPhase)
	assert.Equal(t, phaseSkippingRevert, *prog.PostedPhase)

	for _, o := range []*CommentObserver{obs, f.newObserver(st, fake)} {
		fake.Advance(activeInterval + time.Second)
		o.OnProgress(apply, []*storage.Task{task})
		select {
		case created := <-capture.creates:
			require.FailNow(t, fmt.Sprintf("the cutover rotates once; got another comment %d: %s", created.ID, created.Body))
		case edited := <-capture.edits:
			assert.Equal(t, freshID, edited.CommentID, "later edits land on the fresh comment")
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// In an ordered deferred rollout across several deployments, each member waits
// at the gate for its own cutover command, and the one apply-level cutover
// request is re-bound to each member in turn. Every member's cutover is an
// operator command taking effect, so each one rotates a fresh progress comment
// in and folds the comment that tracked the previous member's cutover — the
// second member's cutover does not edit the first member's comment because
// both recorded the same phase. This holds for the observer that rotated the
// first member and for a fresh observer after a restart.
func TestE2EOrderedDeferredCutoverRotatesForEachMember(t *testing.T) {
	const firstMember, secondMember = int64(9101), int64(9102)
	for name, freshObserverForSecond := range map[string]bool{
		"same observer":  false,
		"fresh observer": true,
	} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			repo := "org/repo-ordered-cutover-" + strings.ReplaceAll(name, " ", "-")
			f := setupApplyCommentFixture(t, applyCommentFixtureParams{
				repo:         repo,
				pr:           159,
				database:     "e2e_ordered_cutover_" + strings.Fields(name)[0],
				applyState:   state.Apply.WaitingForCutover,
				deferCutover: true,
			})
			st, apply, task, capture, h := f.st, f.apply, f.task, f.capture, f.handler

			h.postAndTrackComment(ctx, repo, 159, 12345, apply, state.Comment.Progress, "Waiting for Cutover — run `schemabot cutover` to proceed")
			gateProgressID := requireCommentCreate(t, capture)

			fake := clock.NewFake(task.CreatedAt)
			obs := f.newObserver(st, fake)

			// cutOverMember records the operator's cutover bound to the member,
			// moves the apply through the cutover, and returns the fresh
			// progress comment the rotation posted after checking it folded
			// the comment tracking the previous cutover.
			cutOverMember := func(o *CommentObserver, member, supersededID int64) int64 {
				t.Helper()
				_, _, err := st.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
					ApplyID:     apply.ID,
					Operation:   storage.ControlOperationCutover,
					RequestedBy: "operator",
					Metadata:    storage.CutoverRequestMetadata(member),
				})
				require.NoError(t, err)

				apply.State = state.Apply.CuttingOver
				task.State = state.Task.CuttingOver
				fake.Advance(activeInterval + time.Second)
				o.OnProgress(apply, []*storage.Task{task})

				freshID := requireCommentCreate(t, capture)
				select {
				case edited := <-capture.edits:
					assert.Equal(t, supersededID, edited.CommentID, "the fold lands on the comment tracking the previous cutover")
					assert.True(t, strings.HasPrefix(edited.Body, fmt.Sprintf(
						"Progress before the cutover — the cutover is tracked in [a new progress comment](https://github.com/%s/pull/159#issuecomment-%d).", repo, freshID)), edited.Body)
				case <-time.After(5 * time.Second):
					require.FailNow(t, "expected the comment tracking the previous cutover to be folded")
				}

				prog, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Progress)
				require.NoError(t, err)
				require.NotNil(t, prog)
				assert.Equal(t, freshID, prog.GitHubCommentID)
				require.NotNil(t, prog.PostedPhase)
				assert.Equal(t, phaseCuttingOver, *prog.PostedPhase)
				require.NotNil(t, prog.PostedCutoverOperationID)
				assert.Equal(t, member, *prog.PostedCutoverOperationID)
				return freshID
			}

			firstID := cutOverMember(obs, firstMember, gateProgressID)

			// The first member finished; the driver consumed its request and
			// the second member is parked at the gate. The tick edits the
			// first member's comment in place.
			require.NoError(t, st.ControlRequests().CompletePending(ctx, apply.ID, storage.ControlOperationCutover))
			apply.State = state.Apply.WaitingForCutover
			task.State = state.Task.WaitingForCutover
			fake.Advance(activeInterval + time.Second)
			obs.OnProgress(apply, []*storage.Task{task})
			select {
			case created := <-capture.creates:
				require.FailNow(t, fmt.Sprintf("parking the next member at the gate must not rotate; got %d: %s", created.ID, created.Body))
			case edited := <-capture.edits:
				assert.Equal(t, firstID, edited.CommentID, "the gate edits the first member's comment in place")
			case <-time.After(5 * time.Second):
				require.FailNow(t, "expected the gate to edit the first member's comment")
			}

			second := obs
			if freshObserverForSecond {
				second = f.newObserver(st, fake)
			}
			secondID := cutOverMember(second, secondMember, firstID)

			// The second member's cutover moves into its revert window: later
			// ticks and a fresh observer edit its comment.
			apply.State = state.Apply.RevertWindow
			task.State = state.Task.RevertWindow
			for _, o := range []*CommentObserver{second, f.newObserver(st, fake)} {
				fake.Advance(activeInterval + time.Second)
				o.OnProgress(apply, []*storage.Task{task})
				select {
				case created := <-capture.creates:
					require.FailNow(t, fmt.Sprintf("a member's cutover rotates once; got another comment %d: %s", created.ID, created.Body))
				case edited := <-capture.edits:
					assert.Equal(t, secondID, edited.CommentID, "later edits land on the second member's comment")
				case <-time.After(100 * time.Millisecond):
				}
			}
		})
	}
}

// A progress comment that records no rollout member — the handler's own
// post, such as the fresh comment of a resume, or one an older build posted —
// cannot say whose cutover it tracks. When the next member of an ordered
// rollout is cut over after such a comment was posted past the gate, the
// operator's command still lands in a fresh comment at the bottom of the PR
// rather than editing that comment in place.
func TestE2EOrderedDeferredCutoverRotatesPastCommentWithoutMember(t *testing.T) {
	ctx := t.Context()
	const repo = "org/repo-ordered-cutover-no-member"
	const nextMember = int64(9202)
	f := setupApplyCommentFixture(t, applyCommentFixtureParams{
		repo:         repo,
		pr:           160,
		database:     "e2e_ordered_cutover_no_member",
		applyState:   state.Apply.RevertWindow,
		deferCutover: true,
	})
	st, apply, task, capture, h := f.st, f.apply, f.task, f.capture, f.handler

	// The tracked comment was posted in the previous member's revert window
	// and records no member.
	h.postAndTrackComment(ctx, repo, 160, 12345, apply, state.Comment.Progress, "Revert window — previous member")
	pastID := requireCommentCreate(t, capture)
	prog, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Progress)
	require.NoError(t, err)
	require.NotNil(t, prog)
	require.NotNil(t, prog.PostedPhase)
	require.Equal(t, phaseRevertWindow, *prog.PostedPhase)
	require.Nil(t, prog.PostedCutoverOperationID, "the handler's post records no member")

	_, _, err = st.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
		ApplyID:     apply.ID,
		Operation:   storage.ControlOperationCutover,
		RequestedBy: "operator",
		Metadata:    storage.CutoverRequestMetadata(nextMember),
	})
	require.NoError(t, err)

	obs := f.newObserver(st, clock.NewFake(task.CreatedAt))
	apply.State = state.Apply.CuttingOver
	task.State = state.Task.CuttingOver
	obs.OnProgress(apply, []*storage.Task{task})

	freshID := requireCommentCreate(t, capture)
	select {
	case edited := <-capture.edits:
		assert.Equal(t, pastID, edited.CommentID, "the fold lands on the comment that recorded no member")
		assert.True(t, strings.HasPrefix(edited.Body, fmt.Sprintf(
			"Progress before the cutover — the cutover is tracked in [a new progress comment](https://github.com/%s/pull/160#issuecomment-%d).", repo, freshID)), edited.Body)
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the comment that recorded no member to be folded")
	}
	prog, err = st.ApplyComments().Get(ctx, apply.ID, state.Comment.Progress)
	require.NoError(t, err)
	require.NotNil(t, prog)
	assert.Equal(t, freshID, prog.GitHubCommentID)
	require.NotNil(t, prog.PostedCutoverOperationID)
	assert.Equal(t, nextMember, *prog.PostedCutoverOperationID)
}

// A cutover that is not the effect of an operator's command transitions the
// progress comment in place: an apply that never deferred its cutover cuts
// over on its own, and a deferred apply with no recorded cutover request has
// no command whose effect anyone is waiting to see.
func TestE2ECutoverWithoutOperatorCommandEditsInPlace(t *testing.T) {
	for name, deferCutover := range map[string]bool{
		"automatic cutover":                false,
		"deferred with no cutover request": true,
	} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			repo := "org/repo-cutover-in-place-" + strings.ReplaceAll(name, " ", "-")
			f := setupApplyCommentFixture(t, applyCommentFixtureParams{
				repo:         repo,
				pr:           157,
				database:     "e2e_cutover_inplace_" + strings.Fields(name)[0],
				applyState:   state.Apply.WaitingForCutover,
				deferCutover: deferCutover,
			})
			st, apply, task, capture, h := f.st, f.apply, f.task, f.capture, f.handler

			h.postAndTrackComment(ctx, repo, 157, 12345, apply, state.Comment.Progress, "Waiting for Cutover")
			progressID := requireCommentCreate(t, capture)

			fake := clock.NewFake(task.CreatedAt)
			obs := f.newObserver(st, fake)
			for _, applyState := range []string{state.Apply.CuttingOver, state.Apply.RevertWindow} {
				apply.State = applyState
				fake.Advance(activeInterval + time.Second)
				obs.OnProgress(apply, []*storage.Task{task})
				select {
				case created := <-capture.creates:
					require.FailNow(t, fmt.Sprintf("state %q must not rotate without an operator's cutover; got %d: %s", applyState, created.ID, created.Body))
				case edited := <-capture.edits:
					assert.Equal(t, progressID, edited.CommentID, "state %q edits the tracked comment in place", applyState)
				case <-time.After(5 * time.Second):
					require.FailNow(t, fmt.Sprintf("expected state %q to edit the tracked comment", applyState))
				}
			}
		})
	}
}

// When the operator's cutover on a deferred-cutover apply parked behind a
// separate cutover prompt comment resolves directly to a terminal state, the
// cutover prompt is the completion comment:
// the terminal edit turns it into the applied summary and the summary marker
// records it as the terminal publish. The tracked progress comment — still
// rendering the cutover gate and its pasteable cutover command — also
// receives its final per-operation status freeze, so no comment on the
// timeline keeps advertising the spent gate as live.
func TestE2EDeferredCutoverFastTerminalFinalizesProgressComment(t *testing.T) {
	ctx := t.Context()

	f := setupApplyCommentFixture(t, applyCommentFixtureParams{
		repo:         "org/repo-cutover-fast-terminal",
		pr:           155,
		database:     "e2e_cutover_fast_terminal_db",
		applyState:   state.Apply.WaitingForCutover,
		deferCutover: true,
	})
	st, apply, task, capture, h := f.st, f.apply, f.task, f.capture, f.handler

	h.postAndTrackComment(ctx, "org/repo-cutover-fast-terminal", 155, 12345, apply, state.Comment.Progress, "Copy complete — waiting for cutover")
	progressID := requireCommentCreate(t, capture)

	// The apply parked behind a separate cutover prompt comment.
	h.postAndTrackComment(ctx, "org/repo-cutover-fast-terminal", 155, 12345, apply, state.Comment.Cutover, "Ready for cutover — run `schemabot cutover` to proceed")
	promptID := requireCommentCreate(t, capture)

	obs := f.newObserver(st, clock.NewFake(task.CreatedAt))

	// The operator's cutover completes the apply before another progress tick
	// lands.
	apply.State = state.Apply.Completed
	task.State = state.Task.Completed
	task.RowsCopied = 1000
	task.ProgressPercent = 100
	obs.OnTerminal(apply, []*storage.Task{task})

	// The prompt is edited into the terminal summary — it is the completion
	// comment.
	select {
	case edited := <-capture.edits:
		assert.Equal(t, promptID, edited.CommentID, "the terminal summary lands on the cutover prompt")
		assert.Contains(t, edited.Body, "✅ Schema Change Applied")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the cutover prompt to be edited into the terminal summary")
	}

	// The tracked progress comment receives its final status freeze: the
	// completed rendering, with no live cutover instruction left behind.
	select {
	case edited := <-capture.edits:
		assert.Equal(t, progressID, edited.CommentID, "the status freeze lands on the tracked progress comment")
		assert.Contains(t, edited.Body, "**Status**: Applied")
		assert.NotContains(t, edited.Body, "To proceed with cutover:", "the frozen progress comment must not advertise the spent gate")
		assert.NotContains(t, edited.Body, "schemabot cutover", "the frozen progress comment must not carry a live cutover command")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the tracked progress comment to be frozen at its final status")
	}

	// No extra comment is posted — the prompt already sits at the bottom of
	// the PR as the summary.
	select {
	case created := <-capture.creates:
		require.FailNow(t, fmt.Sprintf("a cutover apply's terminal publish edits the prompt, it must not post a new comment; got %d: %s", created.ID, created.Body))
	case <-time.After(100 * time.Millisecond):
	}

	// The summary marker records the prompt as the terminal publish, and the
	// progress row — never superseded — still tracks its own comment.
	marker, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Summary)
	require.NoError(t, err)
	require.NotNil(t, marker)
	assert.Equal(t, promptID, marker.GitHubCommentID, "the summary marker records the completed prompt")
	prog, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Progress)
	require.NoError(t, err)
	require.NotNil(t, prog)
	assert.Equal(t, progressID, prog.GitHubCommentID)
	assert.Nil(t, prog.SupersededAt, "the frozen progress comment stays tracked, not superseded")
}

// An apply stopped at the deferred-cutover gate completes the prompt itself:
// the terminal edit turns the prompt into the stop record and consumes its
// row, so the prompt is never folded under a false record of a completed cutover.
// When the operator resumes, the consumed row no longer mutes the fresh
// observer, and the summary marker triggers the resume rotation: the resumed
// apply is tracked in a fresh progress comment at the bottom of the PR while
// the stop record stays intact on the timeline.
func TestE2EStopAtCutoverGateThenResumeRotatesFreshComment(t *testing.T) {
	ctx := t.Context()

	f := setupApplyCommentFixture(t, applyCommentFixtureParams{
		repo:       "org/repo-cutover-stop-resume",
		pr:         152,
		database:   "e2e_cutover_stop_resume_db",
		applyState: state.Apply.WaitingForCutover,
	})
	st, apply, task, capture, h := f.st, f.apply, f.task, f.capture, f.handler

	h.postAndTrackComment(ctx, "org/repo-cutover-stop-resume", 152, 12345, apply, state.Comment.Progress, "Copy complete — waiting for cutover")
	preStopProgressID := requireCommentCreate(t, capture)
	h.postAndTrackComment(ctx, "org/repo-cutover-stop-resume", 152, 12345, apply, state.Comment.Cutover, "Ready for cutover")
	cutoverPromptID := requireCommentCreate(t, capture)

	fake := clock.NewFake(task.CreatedAt)
	obs := f.newObserver(st, fake)

	// The operator stops the apply at the gate. The prompt is the active
	// comment, so the terminal edit lands there as the stop record.
	apply.State = state.Apply.Stopped
	task.State = state.Task.Stopped
	obs.OnTerminal(apply, []*storage.Task{task})

	select {
	case edited := <-capture.edits:
		assert.Equal(t, cutoverPromptID, edited.CommentID, "the stop record lands on the prompt")
		assert.Contains(t, edited.Body, "Schema Change Stopped")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the cutover prompt to be edited into the stop record")
	}
	// The tracked progress comment is frozen at the stopped rendering too, so
	// it stops advertising the gate's cutover command.
	select {
	case edited := <-capture.edits:
		assert.Equal(t, preStopProgressID, edited.CommentID, "the status freeze lands on the pre-stop progress comment")
		assert.Contains(t, edited.Body, "**Status**: Stopped")
		assert.NotContains(t, edited.Body, "schemabot cutover", "the frozen progress comment must not carry a live cutover command")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the tracked progress comment to be frozen at the stopped rendering")
	}
	select {
	case created := <-capture.creates:
		require.FailNow(t, fmt.Sprintf("a stop at the gate completes the prompt itself; got a new comment %d: %s", created.ID, created.Body))
	case <-time.After(100 * time.Millisecond):
	}

	// The stop consumes the prompt row — its call to action is void — and the
	// summary marker records the stop record as the terminal publish.
	cutoverRow, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Cutover)
	require.NoError(t, err)
	require.NotNil(t, cutoverRow)
	assert.NotNil(t, cutoverRow.SupersededAt, "the stop consumes the prompt row")
	marker, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Summary)
	require.NoError(t, err)
	require.NotNil(t, marker)
	assert.Equal(t, cutoverPromptID, marker.GitHubCommentID, "the summary marker records the stop record")

	// The operator starts the apply again and a later drive claims it. The
	// fresh observer finds the consumed prompt row — no mute — and the live
	// summary marker triggers the resume rotation.
	apply.State = state.Apply.Resuming
	task.State = state.Task.Running
	obs2 := f.newObserver(st, fake)
	fake.Advance(activeInterval + time.Second)
	obs2.OnProgress(apply, []*storage.Task{task})

	var resumedProgressID int64
	select {
	case created := <-capture.creates:
		resumedProgressID = created.ID
		assert.Contains(t, created.Body, "Schema Change Status — Staging")
		assert.Contains(t, created.Body, "**Status**: Resuming")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the resume to post a fresh progress comment")
	}
	assert.NotEqual(t, cutoverPromptID, resumedProgressID, "the resumed apply gets its own comment; the stop record is not reused")

	// The pre-stop progress comment — not the stop record — is folded pointing
	// at the fresh comment.
	select {
	case edited := <-capture.edits:
		assert.Equal(t, preStopProgressID, edited.CommentID, "the freeze edit lands on the pre-stop progress comment")
		assert.Contains(t, edited.Body, fmt.Sprintf("#issuecomment-%d", resumedProgressID), "the frozen comment links to its successor")
		assert.NotContains(t, edited.Body, "the cutover completed", "nothing renders a cutover that never happened")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the pre-stop progress comment to be frozen")
	}

	// The summary marker is consumed and later ticks edit the fresh comment —
	// the stop record is never touched again.
	marker, err = st.ApplyComments().Get(ctx, apply.ID, state.Comment.Summary)
	require.NoError(t, err)
	require.NotNil(t, marker)
	assert.NotNil(t, marker.SupersededAt, "the resume consumes the summary marker")

	apply.State = state.Apply.Running
	task.RowsCopied = 700
	task.ProgressPercent = 70
	fake.Advance(activeInterval + time.Second)
	obs2.OnProgress(apply, []*storage.Task{task})
	select {
	case edited := <-capture.edits:
		assert.Equal(t, resumedProgressID, edited.CommentID, "later edits land on the fresh comment")
	case created := <-capture.creates:
		require.FailNow(t, fmt.Sprintf("a resume rotates exactly once; got another new comment %d", created.ID))
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected an in-place edit of the fresh progress comment")
	}
}

// A post-cutover rotation whose fresh comment posts to the PR but fails to be
// recorded as the tracked comment must not fold the prompt or consume the
// cutover row: the row is the durable marker that the rotation is owed, and
// the fold marker rides the tracking write. While the outage lasts, later
// ticks retry only the tracking write (adoption) — never another post — so
// duplicates stay bounded at one. Once storage heals, the next tick adopts the
// already-live fresh comment: the tracked row records it with the post-cutover
// phase, the prompt is folded pointing at it, the cutover row is consumed, and
// progress edits move to the adopted comment.
func TestE2EDeferredCutoverUntrackedFreshCommentAdoptedWhenStorageHeals(t *testing.T) {
	ctx := t.Context()

	f := setupApplyCommentFixture(t, applyCommentFixtureParams{
		repo:       "org/repo-cutover-untracked",
		pr:         153,
		database:   "e2e_cutover_untracked_db",
		applyState: state.Apply.WaitingForCutover,
	})
	st, apply, task, capture, h := f.st, f.apply, f.task, f.capture, f.handler

	h.postAndTrackComment(ctx, "org/repo-cutover-untracked", 153, 12345, apply, state.Comment.Progress, "Copy complete — waiting for cutover")
	preCutoverProgressID := requireCommentCreate(t, capture)
	h.postAndTrackComment(ctx, "org/repo-cutover-untracked", 153, 12345, apply, state.Comment.Cutover, "Ready for cutover")
	cutoverPromptID := requireCommentCreate(t, capture)

	failingStorage := &failingCommentUpsertStorage{Storage: st}
	fake := clock.NewFake(task.CreatedAt)
	obs := f.newObserver(failingStorage, fake)

	// The cutover completes into the revert window. The fresh comment posts,
	// but recording it as the tracked comment fails — the prompt must not be
	// folded and the cutover row must stay live.
	apply.State = state.Apply.RevertWindow
	task.State = state.Task.RevertWindow
	obs.OnProgress(apply, []*storage.Task{task})

	var freshProgressID int64
	select {
	case created := <-capture.creates:
		freshProgressID = created.ID
		assert.Contains(t, created.Body, "**Status**: Revert Window")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the rotation to post a fresh progress comment")
	}
	select {
	case edited := <-capture.edits:
		require.FailNow(t, fmt.Sprintf("no comment may be edited when the fresh comment was not tracked; got an edit of %d: %s", edited.CommentID, edited.Body))
	case <-time.After(100 * time.Millisecond):
	}
	cutoverRow, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Cutover)
	require.NoError(t, err)
	require.NotNil(t, cutoverRow)
	assert.Nil(t, cutoverRow.SupersededAt, "the cutover row stays live while the rotation is untracked")
	prog, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Progress)
	require.NoError(t, err)
	require.NotNil(t, prog)
	assert.Equal(t, preCutoverProgressID, prog.GitHubCommentID, "the tracked row still points at the pre-cutover comment")

	// While the outage lasts, a later tick retries only the tracking write —
	// no duplicate post, no fold, no progress edit past the still-live prompt.
	fake.Advance(activeInterval + time.Second)
	obs.OnProgress(apply, []*storage.Task{task})
	select {
	case created := <-capture.creates:
		require.FailNow(t, fmt.Sprintf("an untracked rotation must not repost; got another new comment %d", created.ID))
	case edited := <-capture.edits:
		require.FailNow(t, fmt.Sprintf("no comment may be edited while adoption is owed; got an edit of %d: %s", edited.CommentID, edited.Body))
	case <-time.After(100 * time.Millisecond):
	}

	// Once storage heals, the next tick adopts the already-live fresh comment:
	// the prompt is folded pointing at it and the cutover row is consumed.
	failingStorage.heal()
	fake.Advance(activeInterval + time.Second)
	obs.OnProgress(apply, []*storage.Task{task})

	select {
	case edited := <-capture.edits:
		assert.Equal(t, cutoverPromptID, edited.CommentID, "the freeze edit lands on the cutover prompt")
		assert.Contains(t, edited.Body, "Cutover prompt — the cutover completed")
		assert.Contains(t, edited.Body, fmt.Sprintf("#issuecomment-%d", freshProgressID), "the frozen prompt links to its adopted successor")
	case created := <-capture.creates:
		require.FailNow(t, fmt.Sprintf("adoption must not post another comment; got %d", created.ID))
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the cutover prompt to be frozen after adoption")
	}
	prog, err = st.ApplyComments().Get(ctx, apply.ID, state.Comment.Progress)
	require.NoError(t, err)
	require.NotNil(t, prog)
	assert.Equal(t, freshProgressID, prog.GitHubCommentID, "the tracked row records the adopted comment")
	require.NotNil(t, prog.PostedPhase)
	assert.Equal(t, "revert_window", *prog.PostedPhase, "adoption records the post-cutover phase durably")
	assert.Nil(t, prog.FreezeCommentID)
	assert.Nil(t, prog.FrozenBody, "the stored frozen body is cleared with the marker")
	cutoverRow, err = st.ApplyComments().Get(ctx, apply.ID, state.Comment.Cutover)
	require.NoError(t, err)
	require.NotNil(t, cutoverRow)
	assert.NotNil(t, cutoverRow.SupersededAt, "the cutover row is consumed once the rotation is tracked")

	// Later ticks edit the adopted comment in place.
	task.RowsCopied = 900
	task.ProgressPercent = 90
	fake.Advance(activeInterval + time.Second)
	obs.OnProgress(apply, []*storage.Task{task})
	select {
	case edited := <-capture.edits:
		assert.Equal(t, freshProgressID, edited.CommentID, "progress edits move to the adopted comment")
	case created := <-capture.creates:
		require.FailNow(t, fmt.Sprintf("no further rotation is owed; got new comment %d", created.ID))
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected an in-place edit of the adopted comment")
	}
}

// When the apply reaches a terminal state while the cutover row still reads
// live but the tracked progress comment records a post-cutover phase, the row
// is a spent prompt whose supersede write never landed: the rotation already
// happened and the fresh progress comment is the active one. The terminal
// publish completes the fresh comment and posts the summary — it must not
// overwrite the folded prompt — and consumes the stale row.
func TestE2EDeferredCutoverStaleCutoverRowRoutesTerminalToFreshComment(t *testing.T) {
	ctx := t.Context()

	f := setupApplyCommentFixture(t, applyCommentFixtureParams{
		repo:       "org/repo-cutover-stale-terminal",
		pr:         154,
		database:   "e2e_cutover_stale_terminal_db",
		applyState: state.Apply.WaitingForCutover,
	})
	st, apply, task, capture, h := f.st, f.apply, f.task, f.capture, f.handler

	h.postAndTrackComment(ctx, "org/repo-cutover-stale-terminal", 154, 12345, apply, state.Comment.Progress, "Copy complete — waiting for cutover")
	requireCommentCreate(t, capture)
	h.postAndTrackComment(ctx, "org/repo-cutover-stale-terminal", 154, 12345, apply, state.Comment.Cutover, "Ready for cutover")
	cutoverPromptID := requireCommentCreate(t, capture)

	// The cutover completes into the revert window and the rotation lands —
	// fresh comment tracked, prompt folded — but consuming the cutover row
	// fails, leaving it live.
	failingStorage := &failingCommentSupersedeStorage{Storage: st}
	fake := clock.NewFake(task.CreatedAt)
	obs := f.newObserver(failingStorage, fake)
	apply.State = state.Apply.RevertWindow
	task.State = state.Task.RevertWindow
	obs.OnProgress(apply, []*storage.Task{task})

	var freshProgressID int64
	select {
	case created := <-capture.creates:
		freshProgressID = created.ID
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the rotation to post a fresh progress comment")
	}
	select {
	case edited := <-capture.edits:
		assert.Equal(t, cutoverPromptID, edited.CommentID, "the freeze edit lands on the cutover prompt")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the cutover prompt to be frozen")
	}

	// The revert window expires and the apply completes. A fresh observer —
	// only its terminal callback runs — reads the stale live row, sees the
	// tracked comment's post-cutover phase, and routes the terminal publish to
	// the fresh comment.
	apply.State = state.Apply.Completed
	task.State = state.Task.Completed
	obs2 := f.newObserver(st, fake)
	obs2.OnTerminal(apply, []*storage.Task{task})

	select {
	case edited := <-capture.edits:
		assert.Equal(t, freshProgressID, edited.CommentID, "the terminal freeze lands on the fresh progress comment, not the folded prompt")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the fresh progress comment to be edited to its final rendering")
	}
	select {
	case created := <-capture.creates:
		assert.Contains(t, created.Body, "Schema Change Applied")
		assert.Contains(t, created.Body, apply.ApplyIdentifier)
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected a summary comment for the completed apply")
	}
	select {
	case edited := <-capture.edits:
		require.FailNow(t, fmt.Sprintf("the folded prompt must not be overwritten on terminal; got an edit of %d: %s", edited.CommentID, edited.Body))
	case <-time.After(100 * time.Millisecond):
	}

	// The stale row is consumed on the way through.
	cutoverRow, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Cutover)
	require.NoError(t, err)
	require.NotNil(t, cutoverRow)
	assert.NotNil(t, cutoverRow.SupersededAt, "the terminal publish consumes the stale cutover row")
}

// A fresh observer on a later drive claim that finds the cutover row still
// live but the tracked progress comment recording a post-cutover phase treats
// the row as a spent prompt whose supersede write never landed: it consumes
// the row without rotating again — the recorded phase is the durable proof the
// rotation already happened — and progress edits continue on the fresh
// comment.
func TestE2EDeferredCutoverFreshObserverConsumesStaleCutoverRow(t *testing.T) {
	ctx := t.Context()

	f := setupApplyCommentFixture(t, applyCommentFixtureParams{
		repo:       "org/repo-cutover-stale-row",
		pr:         155,
		database:   "e2e_cutover_stale_row_db",
		applyState: state.Apply.WaitingForCutover,
	})
	st, apply, task, capture, h := f.st, f.apply, f.task, f.capture, f.handler

	h.postAndTrackComment(ctx, "org/repo-cutover-stale-row", 155, 12345, apply, state.Comment.Progress, "Copy complete — waiting for cutover")
	requireCommentCreate(t, capture)
	h.postAndTrackComment(ctx, "org/repo-cutover-stale-row", 155, 12345, apply, state.Comment.Cutover, "Ready for cutover")
	cutoverPromptID := requireCommentCreate(t, capture)

	// The cutover completes into the revert window and the rotation lands —
	// fresh comment tracked, prompt folded — but consuming the cutover row
	// fails, leaving it live for the next drive claim to find.
	failingStorage := &failingCommentSupersedeStorage{Storage: st}
	fake := clock.NewFake(task.CreatedAt)
	obs := f.newObserver(failingStorage, fake)
	apply.State = state.Apply.RevertWindow
	task.State = state.Task.RevertWindow
	obs.OnProgress(apply, []*storage.Task{task})

	var freshProgressID int64
	select {
	case created := <-capture.creates:
		freshProgressID = created.ID
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the rotation to post a fresh progress comment")
	}
	select {
	case edited := <-capture.edits:
		assert.Equal(t, cutoverPromptID, edited.CommentID, "the freeze edit lands on the cutover prompt")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the cutover prompt to be frozen")
	}

	// A fresh observer claims the drive. Its first tick reads the live row,
	// sees the tracked comment's recorded post-cutover phase, and consumes the
	// row instead of rotating again — no duplicate comment, no second fold.
	obs2 := f.newObserver(st, fake)
	fake.Advance(activeInterval + time.Second)
	obs2.OnProgress(apply, []*storage.Task{task})
	select {
	case created := <-capture.creates:
		require.FailNow(t, fmt.Sprintf("a fresh observer must not rotate for a cutover already tracked; got new comment %d", created.ID))
	case edited := <-capture.edits:
		require.FailNow(t, fmt.Sprintf("a fresh observer must not re-fold; got an edit of %d: %s", edited.CommentID, edited.Body))
	case <-time.After(100 * time.Millisecond):
	}
	cutoverRow, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Cutover)
	require.NoError(t, err)
	require.NotNil(t, cutoverRow)
	assert.NotNil(t, cutoverRow.SupersededAt, "the fresh observer consumes the stale cutover row")

	// The next tick edits the fresh comment in place — the observer is unmuted.
	task.RowsCopied = 900
	task.ProgressPercent = 90
	fake.Advance(activeInterval + time.Second)
	obs2.OnProgress(apply, []*storage.Task{task})
	select {
	case edited := <-capture.edits:
		assert.Equal(t, freshProgressID, edited.CommentID, "progress edits continue on the fresh comment")
	case created := <-capture.creates:
		require.FailNow(t, fmt.Sprintf("no further rotation is owed; got new comment %d", created.ID))
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected an in-place edit of the fresh progress comment")
	}
}

// A control-phase rotation whose fresh comment posts to the PR but fails to
// be recorded as the tracked comment must not freeze the prior comment: the
// tracked row still points at it, so later progress edits land there. While
// the outage lasts, later ticks retry only the tracking write (adoption) —
// never another post — so duplicates stay bounded at one. Once storage heals,
// the next tick adopts the already-live fresh comment: the tracked row records
// it with the control phase, the prior comment is frozen pointing at its
// successor, and progress edits move to the adopted comment — including for a
// fresh observer on a later drive claim.
func TestE2ERevertRotationUntrackedFreshCommentAdoptedWhenStorageHeals(t *testing.T) {
	ctx := t.Context()

	f := setupApplyCommentFixture(t, applyCommentFixtureParams{
		repo:       "org/repo-revert-untracked",
		pr:         148,
		database:   "e2e_revert_untracked_db",
		applyState: state.Apply.RevertWindow,
	})
	st, apply, task, capture, h := f.st, f.apply, f.task, f.capture, f.handler

	h.postAndTrackComment(ctx, "org/repo-revert-untracked", 148, 12345, apply, state.Comment.Progress, "Revert window open — closes in 25m")
	preRevertID := requireCommentCreate(t, capture)

	failingStorage := &failingCommentUpsertStorage{Storage: st}
	fake := clock.NewFake(task.CreatedAt)
	obs := f.newObserver(failingStorage, fake)

	// The revert takes effect: the fresh comment posts, but recording it as
	// the tracked comment fails — the prior comment must not be frozen.
	apply.State = state.Apply.Reverting
	obs.OnProgress(apply, []*storage.Task{task})

	var freshProgressID int64
	select {
	case created := <-capture.creates:
		freshProgressID = created.ID
		assert.Contains(t, created.Body, "**Status**: Reverting")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the revert to post a fresh progress comment")
	}
	select {
	case edited := <-capture.edits:
		require.FailNow(t, fmt.Sprintf("no comment may be edited when the fresh comment was not tracked; got an edit of %d: %s", edited.CommentID, edited.Body))
	case <-time.After(100 * time.Millisecond):
	}

	// While the outage lasts, a later tick retries only the tracking write —
	// no duplicate post — and its progress edit lands on the prior comment,
	// still the tracked one.
	task.RowsCopied = 300
	task.ProgressPercent = 30
	fake.Advance(activeInterval + time.Second)
	obs.OnProgress(apply, []*storage.Task{task})
	select {
	case edited := <-capture.edits:
		assert.Equal(t, preRevertID, edited.CommentID, "progress edits continue on the prior tracked comment")
	case created := <-capture.creates:
		require.FailNow(t, fmt.Sprintf("an untracked rotation must not repost for the same phase; got another new comment %d", created.ID))
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected an in-place edit of the prior tracked comment")
	}

	// Once storage heals, the next tick adopts the already-live fresh comment
	// instead of posting another: the prior comment is frozen pointing at its
	// successor and the tick's progress edit lands on the adopted comment.
	failingStorage.heal()
	task.RowsCopied = 200
	task.ProgressPercent = 20
	fake.Advance(activeInterval + time.Second)
	obs.OnProgress(apply, []*storage.Task{task})

	select {
	case edited := <-capture.edits:
		assert.Equal(t, preRevertID, edited.CommentID, "the freeze edit lands on the superseded comment")
		assert.Contains(t, edited.Body, "Progress before the revert — the revert is tracked in")
		assert.Contains(t, edited.Body, fmt.Sprintf("#issuecomment-%d", freshProgressID), "the frozen comment links to its adopted successor")
	case created := <-capture.creates:
		require.FailNow(t, fmt.Sprintf("adoption must not post another comment; got %d", created.ID))
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the superseded progress comment to be frozen after adoption")
	}
	select {
	case edited := <-capture.edits:
		assert.Equal(t, freshProgressID, edited.CommentID, "progress edits move to the adopted comment")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected a progress edit on the adopted comment")
	}

	// The tracked row records the adopted comment with the reverting phase and
	// no freeze left owing, so no observer — this one or a fresh one on a later
	// drive claim — rotates again.
	prog, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Progress)
	require.NoError(t, err)
	require.NotNil(t, prog)
	assert.Equal(t, freshProgressID, prog.GitHubCommentID)
	require.NotNil(t, prog.PostedPhase)
	assert.Equal(t, "reverting", *prog.PostedPhase, "adoption records the control phase durably")
	assert.Nil(t, prog.FreezeCommentID)
	assert.Nil(t, prog.FrozenBody, "the stored frozen body is cleared with the marker")

	obs2 := f.newObserver(st, fake)
	task.RowsCopied = 100
	task.ProgressPercent = 10
	fake.Advance(activeInterval + time.Second)
	obs2.OnProgress(apply, []*storage.Task{task})
	select {
	case edited := <-capture.edits:
		assert.Equal(t, freshProgressID, edited.CommentID, "a fresh observer edits the adopted comment in place")
	case created := <-capture.creates:
		require.FailNow(t, fmt.Sprintf("a fresh observer must not rotate for a revert already tracked; got new comment %d", created.ID))
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the fresh observer to edit the adopted comment")
	}
}

// A rotation's fresh comment that is still untracked when the apply reaches a
// terminal state gets one last adoption attempt from the terminal publish: the
// tracked row is pointed at the fresh comment, the superseded comment is
// frozen pointing at its successor, and the terminal rendering lands on the
// fresh comment — the newest one on the PR — instead of leaving it live-looking
// at a stale progress rendering above the summary.
func TestE2ERevertRotationUntrackedFreshCommentAdoptedAtTerminal(t *testing.T) {
	ctx := t.Context()

	f := setupApplyCommentFixture(t, applyCommentFixtureParams{
		repo:       "org/repo-revert-terminal-adopt",
		pr:         151,
		database:   "e2e_revert_terminal_adopt_db",
		applyState: state.Apply.RevertWindow,
	})
	st, apply, task, capture, h := f.st, f.apply, f.task, f.capture, f.handler

	h.postAndTrackComment(ctx, "org/repo-revert-terminal-adopt", 151, 12345, apply, state.Comment.Progress, "Revert window open — closes in 25m")
	preRevertID := requireCommentCreate(t, capture)

	failingStorage := &failingCommentUpsertStorage{Storage: st}
	fake := clock.NewFake(task.CreatedAt)
	obs := f.newObserver(failingStorage, fake)

	// The revert takes effect: the fresh comment posts, but recording it as
	// the tracked comment fails.
	apply.State = state.Apply.Reverting
	obs.OnProgress(apply, []*storage.Task{task})

	var freshProgressID int64
	select {
	case created := <-capture.creates:
		freshProgressID = created.ID
		assert.Contains(t, created.Body, "**Status**: Reverting")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the revert to post a fresh progress comment")
	}

	// Storage heals, but the revert finishes before another progress tick —
	// the terminal publish is the only remaining chance to adopt.
	failingStorage.heal()
	apply.State = state.Apply.Reverted
	task.State = state.Task.Reverted
	obs.OnTerminal(apply, []*storage.Task{task})

	// The adoption freezes the superseded comment pointing at the adopted
	// successor.
	select {
	case edited := <-capture.edits:
		assert.Equal(t, preRevertID, edited.CommentID, "the freeze edit lands on the superseded comment")
		assert.Contains(t, edited.Body, fmt.Sprintf("#issuecomment-%d", freshProgressID), "the frozen comment links to its adopted successor")
		assert.Contains(t, edited.Body, "Revert window open", "the pre-revert body is preserved inside the fold")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the superseded progress comment to be frozen during the terminal publish")
	}

	// The terminal rendering lands on the adopted fresh comment.
	select {
	case edited := <-capture.edits:
		assert.Equal(t, freshProgressID, edited.CommentID, "the terminal rendering lands on the adopted comment")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the terminal rendering on the adopted comment")
	}

	// The terminal summary still posts as its own fresh comment.
	select {
	case created := <-capture.creates:
		assert.Contains(t, created.Body, apply.ApplyIdentifier)
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the terminal summary comment")
	}

	// The tracked row records the adopted comment with no freeze left owing.
	prog, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Progress)
	require.NoError(t, err)
	require.NotNil(t, prog)
	assert.Equal(t, freshProgressID, prog.GitHubCommentID)
	assert.Nil(t, prog.FreezeCommentID)
	assert.Nil(t, prog.FrozenBody, "the stored frozen body is cleared with the marker")
}

// A cancel resolves the apply directly to a terminal state, so its effect
// surfaces through the terminal flow rather than a progress-comment rotation:
// the tracked progress comment is frozen at its final rendering in place, and
// a brand-new summary comment lands at the bottom of the PR timeline — which
// is where the operator looks for the effect of the command they just issued.
// Exactly one new comment is posted; rotating as well would duplicate it.
func TestE2ECancelSurfacesThroughTerminalSummaryComment(t *testing.T) {
	ctx := t.Context()

	f := setupApplyCommentFixture(t, applyCommentFixtureParams{
		repo:       "org/repo-cancel",
		pr:         147,
		database:   "e2e_cancel_db",
		applyState: state.Apply.Running,
	})
	st, apply, task, capture, h := f.st, f.apply, f.task, f.capture, f.handler

	// The apply is mid-copy with a tracked progress comment when the operator
	// issues the cancel.
	h.postAndTrackComment(ctx, "org/repo-cancel", 147, 12345, apply, state.Comment.Progress, "Copying rows — 50%")
	progressID := requireCommentCreate(t, capture)

	fake := clock.NewFake(task.CreatedAt)
	obs := f.newObserver(st, fake)

	apply.State = state.Apply.Cancelled
	task.State = state.Task.Cancelled
	obs.OnTerminal(apply, []*storage.Task{task})

	// The tracked progress comment is frozen at its final rendering in place —
	// no rotation.
	select {
	case edited := <-capture.edits:
		assert.Equal(t, progressID, edited.CommentID, "the terminal freeze lands on the tracked progress comment")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the progress comment to be edited to its final rendering")
	}

	// The cancel's operator-visible effect is a fresh summary comment at the
	// bottom of the PR.
	var summaryID int64
	select {
	case created := <-capture.creates:
		summaryID = created.ID
		assert.Contains(t, created.Body, "🚫 Schema Change Cancelled")
		assert.Contains(t, created.Body, apply.ApplyIdentifier)
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected a new summary comment to be posted for the cancel")
	}
	assert.NotEqual(t, progressID, summaryID, "the summary is a new comment, not an edit of the progress comment")

	// Exactly one new comment: the summary. A rotation on top of it would
	// post a duplicate.
	select {
	case duplicate := <-capture.creates:
		require.FailNow(t, fmt.Sprintf("a cancel must surface through exactly one new comment; got another: %q", duplicate.Body))
	default:
	}

	// The summary marker records the posted comment so reconciliation and
	// later observers know the terminal publish happened.
	marker, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Summary)
	require.NoError(t, err)
	require.NotNil(t, marker)
	assert.Equal(t, summaryID, marker.GitHubCommentID)
}

// failingCommentUpsertStore wraps an ApplyCommentStore so every Upsert fails
// until the outage is healed, modeling a storage outage between posting a
// comment and recording its ID. Reads and every other write pass through.
type failingCommentUpsertStore struct {
	storage.ApplyCommentStore
	healed *atomic.Bool
}

func (s *failingCommentUpsertStore) Upsert(ctx context.Context, comment *storage.ApplyComment) error {
	if s.healed.Load() {
		return s.ApplyCommentStore.Upsert(ctx, comment)
	}
	return errors.New("injected comment upsert failure")
}

// committedUpsertErrorStore wraps an ApplyCommentStore so every upsert
// commits but reports an error until healed, modeling a write whose response
// was lost. Reads and every other write pass through.
type committedUpsertErrorStore struct {
	storage.ApplyCommentStore
	healed *atomic.Bool
}

func (s *committedUpsertErrorStore) Upsert(ctx context.Context, comment *storage.ApplyComment) error {
	if err := s.ApplyCommentStore.Upsert(ctx, comment); err != nil {
		return fmt.Errorf("upsert apply comment: %w", err)
	}
	if s.healed.Load() {
		return nil
	}
	return errors.New("injected lost upsert response: the write committed")
}

// committedUpsertErrorStorage serves committedUpsertErrorStore while passing
// every other store through to the real storage.
type committedUpsertErrorStorage struct {
	storage.Storage
	healed atomic.Bool
}

func (s *committedUpsertErrorStorage) ApplyComments() storage.ApplyCommentStore {
	return &committedUpsertErrorStore{ApplyCommentStore: s.Storage.ApplyComments(), healed: &s.healed}
}

func (s *committedUpsertErrorStorage) heal() { s.healed.Store(true) }

// failingCommentUpsertStorage serves the failing comment store while passing
// every other store through to the real storage. heal ends the outage so
// later Upserts land.
type failingCommentUpsertStorage struct {
	storage.Storage
	healed atomic.Bool
}

func (s *failingCommentUpsertStorage) ApplyComments() storage.ApplyCommentStore {
	return &failingCommentUpsertStore{ApplyCommentStore: s.Storage.ApplyComments(), healed: &s.healed}
}

func (s *failingCommentUpsertStorage) heal() { s.healed.Store(true) }

// failingCommentSupersedeStore wraps an ApplyCommentStore so every supersede
// fails until the outage is healed, modeling a storage outage between posting
// a rotation comment and consuming the row it rotated away: the cutover row
// after a post-cutover rotation, or the summary marker after a resume
// rotation. Reads and every other write pass through.
type failingCommentSupersedeStore struct {
	storage.ApplyCommentStore
	healed *atomic.Bool
}

func (s *failingCommentSupersedeStore) Supersede(ctx context.Context, applyID int64, commentState string) error {
	if s.healed.Load() {
		return s.ApplyCommentStore.Supersede(ctx, applyID, commentState)
	}
	return errors.New("injected comment supersede failure")
}

func (s *failingCommentSupersedeStore) SettleSummaryForResume(ctx context.Context, applyID int64, githubCommentID int64) (storage.ResumeSummarySettlement, error) {
	if s.healed.Load() {
		return s.ApplyCommentStore.SettleSummaryForResume(ctx, applyID, githubCommentID)
	}
	return storage.ResumeSummaryLeftInPlace, errors.New("injected summary settle failure")
}

// summaryConsumeHookStorage runs beforeConsume once, just before the first
// resume rotation consumes its summary marker, modeling a control operation
// that lands while the rotation is posting its fresh comment. Every store
// passes through to the real storage.
type summaryConsumeHookStorage struct {
	storage.Storage
	beforeConsume func()
	once          sync.Once
}

func (s *summaryConsumeHookStorage) ApplyComments() storage.ApplyCommentStore {
	return &summaryConsumeHookStore{ApplyCommentStore: s.Storage.ApplyComments(), hook: s}
}

type summaryConsumeHookStore struct {
	storage.ApplyCommentStore
	hook *summaryConsumeHookStorage
}

func (s *summaryConsumeHookStore) SettleSummaryForResume(ctx context.Context, applyID int64, githubCommentID int64) (storage.ResumeSummarySettlement, error) {
	s.hook.once.Do(s.hook.beforeConsume)
	return s.ApplyCommentStore.SettleSummaryForResume(ctx, applyID, githubCommentID)
}

// failingCommentSupersedeStorage serves the failing comment store while
// passing every other store through to the real storage. heal ends the outage
// so later Supersedes land.
type failingCommentSupersedeStorage struct {
	storage.Storage
	healed atomic.Bool
}

func (s *failingCommentSupersedeStorage) ApplyComments() storage.ApplyCommentStore {
	return &failingCommentSupersedeStore{ApplyCommentStore: s.Storage.ApplyComments(), healed: &s.healed}
}

func (s *failingCommentSupersedeStorage) heal() { s.healed.Store(true) }

func TestE2EReconcileMissingSummaryCommentsPostsSummary(t *testing.T) {
	ctx := t.Context()

	schemabotDB, err := sql.Open("block-mysql", e2eSchemabotDSN)
	require.NoError(t, err)
	t.Cleanup(func() { utils.CloseAndLog(schemabotDB) })

	st := mysqlstore.New(schemabotDB)

	// The storage database is shared by this integration package. Clear the
	// rows this scenario owns so the missing-summary query only sees this apply.
	_, err = schemabotDB.ExecContext(ctx, "DELETE FROM apply_comments")
	require.NoError(t, err)
	_, err = schemabotDB.ExecContext(ctx, "DELETE FROM tasks WHERE repository = 'org/reconcile-summary'")
	require.NoError(t, err)
	_, err = schemabotDB.ExecContext(ctx, "DELETE FROM applies WHERE repository = 'org/reconcile-summary'")
	require.NoError(t, err)
	_, err = schemabotDB.ExecContext(ctx, "DELETE FROM locks WHERE repository = 'org/reconcile-summary'")
	require.NoError(t, err)

	lock := &storage.Lock{
		DatabaseName: "e2e_reconcile_summary_db",
		DatabaseType: storage.DatabaseTypeMySQL,
		Repository:   "org/reconcile-summary",
		PullRequest:  44,
		Owner:        "org/reconcile-summary#44",
	}
	require.NoError(t, st.Locks().Acquire(ctx, lock))
	lock, err = st.Locks().Get(ctx, "e2e_reconcile_summary_db", storage.DatabaseTypeMySQL)
	require.NoError(t, err)

	// Startup reconciliation only posts summaries for GitHub-backed applies.
	// CLI applies normally do not create apply_comments rows, and any candidate
	// row still needs repository, pull request number, and installation ID so
	// the reconciler knows where to post.
	now := time.Now()
	startedAt := now.Add(-time.Minute)
	applyIdentifier := fmt.Sprintf("apply_reconcile_summary_%d", now.UnixNano())
	apply := &storage.Apply{
		ApplyIdentifier: applyIdentifier,
		LockID:          lock.ID,
		PlanID:          1,
		Database:        "e2e_reconcile_summary_db",
		DatabaseType:    storage.DatabaseTypeMySQL,
		Repository:      "org/reconcile-summary",
		PullRequest:     44,
		Environment:     "staging",
		Caller:          "org/reconcile-summary#44",
		InstallationID:  12345,
		Engine:          storage.EngineSpirit,
		State:           state.Apply.Completed,
	}
	applyID, err := st.Applies().Create(ctx, apply)
	require.NoError(t, err)
	apply.ID = applyID
	apply.StartedAt = &startedAt
	apply.CompletedAt = &now
	require.NoError(t, st.Applies().Update(ctx, apply))

	// The reconciler reloads tasks from storage to render the summary comment,
	// so seed the task state that should appear in the posted body.
	task := &storage.Task{
		TaskIdentifier: fmt.Sprintf("task_reconcile_summary_%d", now.UnixNano()),
		ApplyID:        applyID,
		PlanID:         1,
		Database:       "e2e_reconcile_summary_db",
		DatabaseType:   storage.DatabaseTypeMySQL,
		Engine:         storage.EngineSpirit,
		Repository:     "org/reconcile-summary",
		PullRequest:    44,
		Environment:    "staging",
		State:          state.Task.Completed,
		TableName:      "reconcile_users",
		DDL:            "ALTER TABLE reconcile_users ADD COLUMN email VARCHAR(255)",
		DDLAction:      "alter",
		RowsCopied:     10,
		RowsTotal:      10,
		CreatedAt:      startedAt,
		UpdatedAt:      now,
		StartedAt:      &startedAt,
		CompletedAt:    &now,
	}
	_, err = st.Tasks().Create(ctx, task)
	require.NoError(t, err)

	// A progress marker without a summary marker represents a process restart
	// between progress comment posting and terminal summary comment posting.
	require.NoError(t, st.ApplyComments().Upsert(ctx, &storage.ApplyComment{
		ApplyID:         applyID,
		CommentState:    state.Comment.Progress,
		GitHubCommentID: 9001,
	}))
	settleReconcileScenario(t, schemabotDB, apply)

	installClient, capture := setupFakeGitHubForComments(t)
	factory := &fakeClientFactory{client: installClient}
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))

	svc := api.New(st, &api.ServerConfig{}, map[string]tern.Client{}, logger)
	t.Cleanup(func() { utils.CloseAndLog(svc) })

	h := NewHandler(svc, factory, nil, logger, WithInsecureSkipSignatureVerification())
	// Run startup reconciliation directly; the fake GitHub server captures the
	// summary comment that would be posted during server startup.
	h.ReconcileMissingSummaryComments(ctx)

	var created commentCreate
	select {
	case created = <-capture.creates:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "timed out waiting for missing summary comment")
	}
	assert.Contains(t, created.Body, "Schema Change Applied")
	assert.Contains(t, created.Body, "reconcile_users")
	assert.Contains(t, created.Body, applyIdentifier)

	// Recording the summary marker keeps future startup reconciliation passes
	// from posting a duplicate terminal summary comment.
	summaryComment, err := st.ApplyComments().Get(ctx, applyID, state.Comment.Summary)
	require.NoError(t, err)
	require.NotNil(t, summaryComment)
	assert.Equal(t, created.ID, summaryComment.GitHubCommentID)
}

// seedReconcileScenario clears the shared storage rows for a repo, then seeds a
// GitHub-backed apply in the given state with one task and a tracked progress
// comment but no summary marker — a restart that lost the terminal summary.
// Stopped applies keep completed_at NULL (a stop is resumable), matching how
// stop reconciliation leaves them.
func seedReconcileScenario(t *testing.T, st storage.Storage, schemabotDB *sql.DB, repo, database, applyState, taskState string) *storage.Apply {
	t.Helper()
	ctx := t.Context()

	for _, stmt := range []string{
		"DELETE FROM apply_comments",
		"DELETE FROM tasks WHERE repository = ?",
		"DELETE FROM applies WHERE repository = ?",
		"DELETE FROM locks WHERE repository = ?",
	} {
		args := []any{repo}
		if stmt == "DELETE FROM apply_comments" {
			args = nil
		}
		_, err := schemabotDB.ExecContext(ctx, stmt, args...)
		require.NoError(t, err)
	}

	lock := &storage.Lock{
		DatabaseName: database,
		DatabaseType: storage.DatabaseTypeMySQL,
		Repository:   repo,
		PullRequest:  44,
		Owner:        repo + "#44",
	}
	require.NoError(t, st.Locks().Acquire(ctx, lock))
	lock, err := st.Locks().Get(ctx, database, storage.DatabaseTypeMySQL)
	require.NoError(t, err)

	now := time.Now()
	startedAt := now.Add(-time.Minute)
	apply := &storage.Apply{
		ApplyIdentifier: fmt.Sprintf("apply_reconcile_%s_%d", applyState, now.UnixNano()),
		LockID:          lock.ID,
		PlanID:          1,
		Database:        database,
		DatabaseType:    storage.DatabaseTypeMySQL,
		Repository:      repo,
		PullRequest:     44,
		Environment:     "staging",
		Caller:          repo + "#44",
		InstallationID:  12345,
		Engine:          storage.EngineSpirit,
		State:           applyState,
	}
	applyID, err := st.Applies().Create(ctx, apply)
	require.NoError(t, err)
	apply.ID = applyID
	apply.StartedAt = &startedAt
	if applyState != state.Apply.Stopped {
		apply.CompletedAt = &now
	}
	require.NoError(t, st.Applies().Update(ctx, apply))

	task := &storage.Task{
		TaskIdentifier: fmt.Sprintf("task_reconcile_%s_%d", applyState, now.UnixNano()),
		ApplyID:        applyID,
		PlanID:         1,
		Database:       database,
		DatabaseType:   storage.DatabaseTypeMySQL,
		Engine:         storage.EngineSpirit,
		Repository:     repo,
		PullRequest:    44,
		Environment:    "staging",
		State:          taskState,
		TableName:      "reconcile_users",
		DDL:            "ALTER TABLE reconcile_users ADD COLUMN email VARCHAR(255)",
		DDLAction:      "alter",
		RowsCopied:     5,
		RowsTotal:      10,
		CreatedAt:      startedAt,
		UpdatedAt:      now,
		StartedAt:      &startedAt,
	}
	_, err = st.Tasks().Create(ctx, task)
	require.NoError(t, err)

	require.NoError(t, st.ApplyComments().Upsert(ctx, &storage.ApplyComment{
		ApplyID:         applyID,
		CommentState:    state.Comment.Progress,
		GitHubCommentID: 9001,
	}))
	settleReconcileScenario(t, schemabotDB, apply)
	return apply
}

// settleReconcileScenario ages apply past the settle floor summary
// reconciliation leaves to a live publisher, so the scenario reads as an apply
// whose publisher has had its chance and failed.
func settleReconcileScenario(t *testing.T, schemabotDB *sql.DB, apply *storage.Apply) {
	t.Helper()
	_, err := schemabotDB.ExecContext(t.Context(),
		"UPDATE applies SET completed_at = completed_at - INTERVAL 10 MINUTE, updated_at = NOW() - INTERVAL 10 MINUTE WHERE id = ?", apply.ID)
	require.NoError(t, err)
	if apply.CompletedAt != nil {
		settled := apply.CompletedAt.Add(-10 * time.Minute)
		apply.CompletedAt = &settled
	}
}

// TestE2EReconcileMissingSummaryCommentsRepairsStoppedApply verifies startup
// reconciliation repairs a stopped apply that lost its terminal summary — the
// operator stopped the apply (stop reconciliation, driver crash) and no
// publisher posted the "⏹️ Stopped" summary before the restart. The PR must
// still get exactly one stopped summary, and the recorded marker must prevent
// a repeat on the next startup.
func TestE2EReconcileMissingSummaryCommentsRepairsStoppedApply(t *testing.T) {
	ctx := t.Context()

	schemabotDB, err := sql.Open("block-mysql", e2eSchemabotDSN)
	require.NoError(t, err)
	// Redundant early-exit closer: svc owns the storage (and this handle) and
	// closes it below, so discard the guaranteed already-closed error.
	t.Cleanup(func() { _ = schemabotDB.Close() })
	st := mysqlstore.New(schemabotDB)

	apply := seedReconcileScenario(t, st, schemabotDB, "org/reconcile-stopped", "e2e_reconcile_stopped_db", state.Apply.Stopped, state.Task.Stopped)

	installClient, capture := setupFakeGitHubForComments(t)
	factory := &fakeClientFactory{client: installClient}
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))

	svc := api.New(st, &api.ServerConfig{}, map[string]tern.Client{}, logger)
	t.Cleanup(func() { utils.CloseAndLog(svc) })

	h := NewHandler(svc, factory, nil, logger, WithInsecureSkipSignatureVerification())
	h.ReconcileMissingSummaryComments(ctx)

	var created commentCreate
	select {
	case created = <-capture.creates:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "timed out waiting for stopped summary comment")
	}
	assert.Contains(t, created.Body, "Schema Change Stopped")
	assert.Contains(t, created.Body, "reconcile_users")
	assert.Contains(t, created.Body, apply.ApplyIdentifier)

	summaryComment, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Summary)
	require.NoError(t, err)
	require.NotNil(t, summaryComment)
	assert.Equal(t, created.ID, summaryComment.GitHubCommentID)
}

// TestE2EReconcileMissingSummaryCommentsRespectsFreshClaim verifies the
// reconciler defers to an in-flight publisher: an apply whose summary marker is
// a fresh claim sentinel is being posted right now by another writer, so the
// reconciler must not post a duplicate and must leave the claim untouched.
func TestE2EReconcileMissingSummaryCommentsRespectsFreshClaim(t *testing.T) {
	ctx := t.Context()

	schemabotDB, err := sql.Open("block-mysql", e2eSchemabotDSN)
	require.NoError(t, err)
	// Redundant early-exit closer: svc owns the storage (and this handle) and
	// closes it below, so discard the guaranteed already-closed error.
	t.Cleanup(func() { _ = schemabotDB.Close() })
	st := mysqlstore.New(schemabotDB)

	apply := seedReconcileScenario(t, st, schemabotDB, "org/reconcile-claimed", "e2e_reconcile_claimed_db", state.Apply.Completed, state.Task.Completed)

	won, err := st.ApplyComments().ClaimSummaryComment(ctx, apply.ID, state.Apply.Completed)
	require.NoError(t, err)
	require.True(t, won)

	installClient, capture := setupFakeGitHubForComments(t)
	factory := &fakeClientFactory{client: installClient}
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))

	svc := api.New(st, &api.ServerConfig{}, map[string]tern.Client{}, logger)
	t.Cleanup(func() { utils.CloseAndLog(svc) })

	h := NewHandler(svc, factory, nil, logger, WithInsecureSkipSignatureVerification())
	h.ReconcileMissingSummaryComments(ctx)

	select {
	case created := <-capture.creates:
		require.FailNow(t, fmt.Sprintf("reconciler must not post while a fresh claim is held, posted: %q", created.Body))
	default:
	}

	marker, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Summary)
	require.NoError(t, err)
	require.NotNil(t, marker)
	assert.Equal(t, int64(0), marker.GitHubCommentID, "the in-flight claim sentinel must survive reconciliation")
}

// TestE2EAggregateTerminalObserverClaimsSummaryExactlyOnce verifies the
// summary-marker claim makes concurrent terminal publishers exactly-once: when
// two aggregate CAS-winner observers (for example stop reconciliation's
// publisher racing a still-live driver observer) both reach the terminal
// summary step for the same apply, exactly one summary comment lands on the PR
// and the marker records its comment ID.
func TestE2EAggregateTerminalObserverClaimsSummaryExactlyOnce(t *testing.T) {
	ctx := t.Context()

	schemabotDB, err := sql.Open("block-mysql", e2eSchemabotDSN)
	require.NoError(t, err)
	t.Cleanup(func() { utils.CloseAndLog(schemabotDB) })
	st := mysqlstore.New(schemabotDB)

	apply := seedReconcileScenario(t, st, schemabotDB, "org/claim-once", "e2e_claim_once_db", state.Apply.Stopped, state.Task.Stopped)
	tasks, err := st.Tasks().GetByApplyID(ctx, apply.ID)
	require.NoError(t, err)

	installClient, capture := setupFakeGitHubForComments(t)
	factory := &fakeClientFactory{client: installClient}
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))

	newObserver := func() *CommentObserver {
		return NewAggregateTerminalCommentObserver(CommentObserverConfig{
			GHClient:       factory,
			Storage:        st,
			Repo:           apply.Repository,
			PR:             apply.PullRequest,
			InstallationID: apply.InstallationID,
			ApplyID:        apply.ID,
			Logger:         logger,
		})
	}

	newObserver().OnTerminal(apply, tasks)
	newObserver().OnTerminal(apply, tasks)

	var created commentCreate
	select {
	case created = <-capture.creates:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "timed out waiting for the claimed summary comment")
	}
	assert.Contains(t, created.Body, "Schema Change Stopped")
	assert.Contains(t, created.Body, apply.ApplyIdentifier)

	select {
	case duplicate := <-capture.creates:
		require.FailNow(t, fmt.Sprintf("the second publisher must lose the claim and skip, posted duplicate: %q", duplicate.Body))
	default:
	}

	marker, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Summary)
	require.NoError(t, err)
	require.NotNil(t, marker)
	assert.Equal(t, created.ID, marker.GitHubCommentID)
}

// TestE2EApplyCommentUpsertOnResume tests that Start/resume replaces old comment IDs.
func TestE2EApplyCommentUpsertOnResume(t *testing.T) {
	ctx := t.Context()

	schemabotDB, err := sql.Open("block-mysql", e2eSchemabotDSN)
	require.NoError(t, err)
	t.Cleanup(func() { _ = schemabotDB.Close() })

	st := mysqlstore.New(schemabotDB)

	// Clean up
	_, _ = schemabotDB.ExecContext(ctx, "DELETE FROM apply_comments")
	_, _ = schemabotDB.ExecContext(ctx, "DELETE FROM applies WHERE repository = 'org/repo-resume'")
	_, _ = schemabotDB.ExecContext(ctx, "DELETE FROM locks WHERE repository = 'org/repo-resume'")

	// Create lock and apply
	lock := &storage.Lock{
		DatabaseName: "e2e_resume_db",
		DatabaseType: "mysql",
		Repository:   "org/repo-resume",
		PullRequest:  43,
		Owner:        "org/repo-resume#43",
	}
	require.NoError(t, st.Locks().Acquire(ctx, lock))
	lock, err = st.Locks().Get(ctx, "e2e_resume_db", "mysql")
	require.NoError(t, err)

	apply := &storage.Apply{
		ApplyIdentifier: fmt.Sprintf("apply_e2e_resume_%d", time.Now().UnixNano()),
		LockID:          lock.ID,
		PlanID:          1,
		Database:        "e2e_resume_db",
		DatabaseType:    "mysql",
		Repository:      "org/repo-resume",
		PullRequest:     43,
		Environment:     "staging",
		InstallationID:  12345,
		Engine:          "spirit",
		State:           state.Apply.Stopped,
	}
	applyID, err := st.Applies().Create(ctx, apply)
	require.NoError(t, err)
	apply.ID = applyID

	// Simulate old comment IDs from previous run
	require.NoError(t, st.ApplyComments().Upsert(ctx, &storage.ApplyComment{
		ApplyID: applyID, CommentState: state.Comment.Progress, GitHubCommentID: 111,
	}))
	require.NoError(t, st.ApplyComments().Upsert(ctx, &storage.ApplyComment{
		ApplyID: applyID, CommentState: state.Comment.Summary, GitHubCommentID: 222,
	}))

	// Set up fake GitHub
	installClient, capture := setupFakeGitHubForComments(t)
	factory := &fakeClientFactory{client: installClient}
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))

	serverConfig := &api.ServerConfig{}
	svc := api.New(st, serverConfig, map[string]tern.Client{}, logger)
	t.Cleanup(func() { _ = svc.Close() })

	h := NewHandler(svc, factory, nil, logger, WithInsecureSkipSignatureVerification())

	// Resume: post new progress comment (upsert should replace old ID)
	h.postAndTrackComment(ctx, "org/repo-resume", 43, 12345, apply, state.Comment.Progress, "Resumed progress")

	var newProgressID int64
	select {
	case created := <-capture.creates:
		assert.Equal(t, "Resumed progress", created.Body)
		newProgressID = created.ID
	case <-time.After(5 * time.Second):
		require.FailNow(t, "timed out waiting for resumed progress comment")
	}

	// Verify the old comment ID was replaced
	comment, err := st.ApplyComments().Get(ctx, applyID, state.Comment.Progress)
	require.NoError(t, err)
	require.NotNil(t, comment)
	assert.Equal(t, newProgressID, comment.GitHubCommentID)
	assert.NotEqual(t, int64(111), comment.GitHubCommentID, "old comment ID should be replaced")

	// Post new summary (upsert replaces old ID)
	h.postAndTrackComment(ctx, "org/repo-resume", 43, 12345, apply, state.Comment.Summary, "Resumed summary")

	var newSummaryID int64
	select {
	case created := <-capture.creates:
		assert.Equal(t, "Resumed summary", created.Body)
		newSummaryID = created.ID
	case <-time.After(5 * time.Second):
		require.FailNow(t, "timed out waiting for resumed summary comment")
	}

	comment, err = st.ApplyComments().Get(ctx, applyID, state.Comment.Summary)
	require.NoError(t, err)
	require.NotNil(t, comment)
	assert.Equal(t, newSummaryID, comment.GitHubCommentID)

	// Verify total comment count is still 2 (upsert, not insert)
	allComments, err := st.ApplyComments().ListByApply(ctx, applyID)
	require.NoError(t, err)
	assert.Len(t, allComments, 2, "upsert should not create duplicate entries")
}

// This scenario covers a recovered PR observer whose operator driver has lost
// ownership before it reaches terminal notification. The stale observer must not
// edit progress, post a summary, mark summary state, or run terminal hooks.
func TestE2ECommentObserverSkipsTerminalSideEffectsAfterLeaseLoss(t *testing.T) {
	ctx := t.Context()

	schemabotDB, err := sql.Open("block-mysql", e2eSchemabotDSN)
	require.NoError(t, err)
	t.Cleanup(func() { utils.CloseAndLog(schemabotDB) })

	st := mysqlstore.New(schemabotDB)

	_, err = schemabotDB.ExecContext(ctx, "DELETE FROM apply_comments")
	require.NoError(t, err)
	_, err = schemabotDB.ExecContext(ctx, "DELETE FROM tasks WHERE repository = 'org/stale-lease'")
	require.NoError(t, err)
	_, err = schemabotDB.ExecContext(ctx, "DELETE FROM applies WHERE repository = 'org/stale-lease'")
	require.NoError(t, err)
	_, err = schemabotDB.ExecContext(ctx, "DELETE FROM locks WHERE repository = 'org/stale-lease'")
	require.NoError(t, err)

	lock := &storage.Lock{
		DatabaseName: "e2e_stale_lease_db",
		DatabaseType: storage.DatabaseTypeMySQL,
		Repository:   "org/stale-lease",
		PullRequest:  45,
		Owner:        "org/stale-lease#45",
	}
	require.NoError(t, st.Locks().Acquire(ctx, lock))
	lock, err = st.Locks().Get(ctx, "e2e_stale_lease_db", storage.DatabaseTypeMySQL)
	require.NoError(t, err)
	require.NotNil(t, lock)

	now := time.Now()
	apply := &storage.Apply{
		ApplyIdentifier: fmt.Sprintf("apply_stale_lease_%d", now.UnixNano()),
		LockID:          lock.ID,
		PlanID:          1,
		Database:        "e2e_stale_lease_db",
		DatabaseType:    storage.DatabaseTypeMySQL,
		Repository:      "org/stale-lease",
		PullRequest:     45,
		Environment:     "staging",
		Caller:          "org/stale-lease#45",
		InstallationID:  12345,
		Engine:          storage.EngineSpirit,
		State:           state.Apply.Pending,
		CreatedAt:       now,
		UpdatedAt:       now,
	}
	applyID, err := st.Applies().Create(ctx, apply)
	require.NoError(t, err)
	apply.ID = applyID

	task := &storage.Task{
		TaskIdentifier:  fmt.Sprintf("task_stale_lease_%d", now.UnixNano()),
		ApplyID:         applyID,
		PlanID:          apply.PlanID,
		Database:        apply.Database,
		DatabaseType:    apply.DatabaseType,
		Engine:          storage.EngineSpirit,
		Repository:      apply.Repository,
		PullRequest:     apply.PullRequest,
		Environment:     apply.Environment,
		State:           state.Task.Completed,
		TableName:       "users",
		DDL:             "ALTER TABLE `users` ADD COLUMN `stale_lease_note` varchar(255)",
		DDLAction:       "alter",
		Options:         []byte("{}"),
		ProgressPercent: 100,
		CreatedAt:       now,
		UpdatedAt:       now,
	}
	taskID, err := st.Tasks().Create(ctx, task)
	require.NoError(t, err)
	task.ID = taskID

	_, err = schemabotDB.ExecContext(ctx, `
		UPDATE applies
		SET lease_owner = ?, lease_token = ?, lease_acquired_at = NOW()
		WHERE id = ?
	`, "current-driver", "current-token", applyID)
	require.NoError(t, err)

	progressCommentID := int64(4242)
	require.NoError(t, st.ApplyComments().Upsert(ctx, &storage.ApplyComment{
		ApplyID:         applyID,
		CommentState:    state.Comment.Progress,
		GitHubCommentID: progressCommentID,
	}))

	installClient, capture := setupFakeGitHubForComments(t)
	factory := &fakeClientFactory{client: installClient}
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	terminalHookCalled := atomic.Bool{}
	observer := NewCommentObserver(CommentObserverConfig{
		GHClient:       factory,
		Storage:        st,
		Repo:           "org/stale-lease",
		PR:             45,
		InstallationID: 12345,
		ApplyID:        applyID,
		ApplyLease: storage.ApplyLease{
			ApplyID: applyID,
			Owner:   "stale-driver",
			Token:   "stale-token",
		},
		Logger: logger,
		OnTerminalHook: func(*storage.Apply) {
			terminalHookCalled.Store(true)
		},
	})

	terminalApply := *apply
	terminalApply.State = state.Apply.Failed
	terminalApply.ErrorMessage = "stale driver terminal state"
	terminalApply.CompletedAt = &now
	observer.OnTerminal(&terminalApply, []*storage.Task{task})

	select {
	case edited := <-capture.edits:
		require.FailNow(t, fmt.Sprintf("expected no edit call after lease loss, got comment %d: %s", edited.CommentID, edited.Body))
	case created := <-capture.creates:
		require.FailNow(t, fmt.Sprintf("expected no create call after lease loss, got comment %d: %s", created.ID, created.Body))
	case <-time.After(500 * time.Millisecond):
		// expected: no GitHub side effects
	}
	assert.False(t, terminalHookCalled.Load())

	summary, err := st.ApplyComments().Get(ctx, applyID, state.Comment.Summary)
	require.NoError(t, err)
	assert.Nil(t, summary)
	progress, err := st.ApplyComments().Get(ctx, applyID, state.Comment.Progress)
	require.NoError(t, err)
	require.NotNil(t, progress)
	assert.Equal(t, progressCommentID, progress.GitHubCommentID)
}

// TestE2EEditTrackedCommentNotFound tests that editing a non-existent comment is handled gracefully.
func TestE2EEditTrackedCommentNotFound(t *testing.T) {
	schemabotDB, err := sql.Open("block-mysql", e2eSchemabotDSN)
	require.NoError(t, err)
	t.Cleanup(func() { _ = schemabotDB.Close() })

	st := mysqlstore.New(schemabotDB)

	installClient, capture := setupFakeGitHubForComments(t)
	factory := &fakeClientFactory{client: installClient}
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))

	serverConfig := &api.ServerConfig{}
	svc := api.New(st, serverConfig, map[string]tern.Client{}, logger)
	t.Cleanup(func() { _ = svc.Close() })

	_ = NewHandler(svc, factory, nil, logger, WithInsecureSkipSignatureVerification())

	// Try to edit a comment for a non-existent apply via observer — should be a no-op
	obs := NewCommentObserver(CommentObserverConfig{
		GHClient:       factory,
		Storage:        st,
		Repo:           "org/repo",
		PR:             42,
		InstallationID: 12345,
		ApplyID:        99999, // non-existent
		Logger:         logger,
	})
	obs.OnProgress(
		&storage.Apply{ID: 99999, State: state.Apply.Running},
		[]*storage.Task{{RowsCopied: 100}},
	)

	// No GitHub API call should be made
	select {
	case <-capture.edits:
		require.FailNow(t, "expected no edit call for non-existent tracked comment")
	case <-time.After(500 * time.Millisecond):
		// expected: no edit
	}
}

// An apply can reach a terminal state before its initial progress comment is
// posted — a metadata-only DDL finishes faster than the handler's post, so the
// driver's observer has already found nothing to edit at terminal. The handler
// re-checks the apply after posting and finalizes the comment in place, so the
// PR never shows a progress comment frozen at "Queued" after the success
// summary. An apply that is still active is left to the observer to edit.
func TestE2EInitialProgressCommentFinalizedForFastApply(t *testing.T) {
	ctx := t.Context()

	schemabotDB, err := sql.Open("block-mysql", e2eSchemabotDSN)
	require.NoError(t, err)
	t.Cleanup(func() { utils.CloseAndLog(schemabotDB) })
	st := mysqlstore.New(schemabotDB)

	_, _ = schemabotDB.ExecContext(ctx, "DELETE FROM apply_comments WHERE apply_id IN (SELECT id FROM applies WHERE repository = 'org/fastapply-repo')")
	_, _ = schemabotDB.ExecContext(ctx, "DELETE FROM applies WHERE repository = 'org/fastapply-repo'")

	newApply := func(t *testing.T, applyState string) *storage.Apply {
		t.Helper()
		apply := &storage.Apply{
			ApplyIdentifier: fmt.Sprintf("apply_e2e_fast_%d", time.Now().UnixNano()),
			PlanID:          1,
			Database:        "e2e_fast_db",
			DatabaseType:    "mysql",
			Repository:      "org/fastapply-repo",
			PullRequest:     7,
			Environment:     "staging",
			InstallationID:  12345,
			Engine:          "spirit",
			State:           applyState,
		}
		applyID, err := st.Applies().Create(ctx, apply)
		require.NoError(t, err)
		apply.ID = applyID
		return apply
	}

	newHandler := func(t *testing.T) (*Handler, *commentCapture) {
		t.Helper()
		installClient, capture := setupFakeGitHubForComments(t)
		logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
		svc := api.New(st, &api.ServerConfig{}, nil, logger)
		h := NewHandler(svc, &fakeClientFactory{client: installClient}, nil, logger, WithInsecureSkipSignatureVerification())
		return h, capture
	}

	t.Run("already-terminal apply finalizes the comment in place", func(t *testing.T) {
		apply := newApply(t, state.Apply.Completed)
		h, capture := newHandler(t)

		pending := *apply
		pending.State = state.Apply.Pending
		h.postInitialProgressComment(ctx, apply.Repository, apply.PullRequest, apply.InstallationID, apply,
			formatProgressComment(&pending, nil, nil, "", 0))

		var created commentCreate
		select {
		case created = <-capture.creates:
			assert.Contains(t, created.Body, "**Status**: Queued")
		case <-time.After(webhookIntegrationCheckRunDeadline):
			require.FailNow(t, "timed out waiting for the initial progress comment")
		}

		select {
		case edited := <-capture.edits:
			assert.Equal(t, created.ID, edited.CommentID, "the finalize edits the just-posted comment")
			assert.Contains(t, edited.Body, "**Status**: Applied")
			assert.NotContains(t, edited.Body, "**Status**: Queued")
		case <-time.After(webhookIntegrationCheckRunDeadline):
			require.FailNow(t, "timed out waiting for the terminal finalize edit")
		}

		comment, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Progress)
		require.NoError(t, err)
		require.NotNil(t, comment)
		assert.Equal(t, 1, comment.EditCount)
	})

	t.Run("observer-edited comment is not overwritten by the finalize", func(t *testing.T) {
		apply := newApply(t, state.Apply.Completed)
		h, capture := newHandler(t)

		// The observer already found and edited the tracked comment; its
		// terminal edit carries the full per-operation rendering, so the
		// handler's no-operations fallback must not overwrite it.
		require.NoError(t, st.ApplyComments().Upsert(ctx, &storage.ApplyComment{
			ApplyID: apply.ID, CommentState: state.Comment.Progress, GitHubCommentID: 424242,
		}))
		require.NoError(t, st.ApplyComments().IncrementEditCount(ctx, apply.ID, state.Comment.Progress))

		h.postInitialProgressComment(ctx, apply.Repository, apply.PullRequest, apply.InstallationID, apply,
			formatProgressComment(apply, nil, nil, "", 0))

		select {
		case <-capture.creates:
		case <-time.After(webhookIntegrationCheckRunDeadline):
			require.FailNow(t, "timed out waiting for the initial progress comment")
		}

		select {
		case edited := <-capture.edits:
			require.FailNow(t, fmt.Sprintf("an observer-edited comment must not be finalized by the handler, got edit: %q", edited.Body))
		case <-time.After(500 * time.Millisecond):
			// expected: the observer's terminal edit owns the final body
		}
	})

	t.Run("apply whose summary is already on the PR gets no progress comment", func(t *testing.T) {
		// A fast rollback can settle and post its summary before the handler
		// posts the first status comment. The summary stays the last word on
		// the PR instead of a bare status comment landing below it.
		apply := newApply(t, state.Apply.Completed)
		h, capture := newHandler(t)
		require.NoError(t, st.ApplyComments().Upsert(ctx, &storage.ApplyComment{
			ApplyID: apply.ID, CommentState: state.Comment.Summary, GitHubCommentID: 515151,
		}))

		pending := *apply
		pending.State = state.Apply.Pending
		h.postInitialProgressComment(ctx, apply.Repository, apply.PullRequest, apply.InstallationID, apply,
			formatProgressComment(&pending, nil, nil, "", 0))

		select {
		case created := <-capture.creates:
			require.FailNow(t, fmt.Sprintf("a progress comment must not post below the summary, got: %q", created.Body))
		case <-time.After(500 * time.Millisecond):
			// expected: the summary is the last comment for this apply
		}
		comment, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Progress)
		require.NoError(t, err)
		assert.Nil(t, comment, "no progress comment is tracked")
	})

	t.Run("active apply is left to the observer", func(t *testing.T) {
		apply := newApply(t, state.Apply.Running)
		h, capture := newHandler(t)

		h.postInitialProgressComment(ctx, apply.Repository, apply.PullRequest, apply.InstallationID, apply,
			formatProgressComment(apply, nil, nil, "", 0))

		select {
		case <-capture.creates:
		case <-time.After(webhookIntegrationCheckRunDeadline):
			require.FailNow(t, "timed out waiting for the initial progress comment")
		}

		select {
		case edited := <-capture.edits:
			require.FailNow(t, fmt.Sprintf("active apply must not be finalized by the handler, got edit: %q", edited.Body))
		case <-time.After(500 * time.Millisecond):
			// expected: the observer owns all further edits
		}
	})
}

// A stagnant apply must not keep re-editing its progress comment forever, but
// the requester actively watching a young comment must never see it freeze.
// Renders of an unchanged status differ only in their stamped timestamps
// ("Last updated" footer, attribution line), so once the comment ages past its
// grace window, re-PATCHing spends GitHub write budget without showing the
// reader anything new — a long-running apply parked at a barrier would
// otherwise re-edit an identical comment forever. Inside the grace window the
// observer keeps refreshing the footer even when nothing changed (an early
// stall must not read as SchemaBot going silent); past it, unchanged renders
// skip GitHub entirely and editing resumes the moment real progress changes
// the render.
func TestE2EStagnantApplySkipsIdenticalProgressEdits(t *testing.T) {
	ctx := t.Context()

	f := setupApplyCommentFixture(t, applyCommentFixtureParams{
		repo:       "org/repo-dedupe",
		pr:         143,
		database:   "e2e_dedupe_db",
		applyState: state.Apply.Running,
	})
	st, apply, task, capture, h := f.st, f.apply, f.task, f.capture, f.handler

	// The handler posts the initial progress comment; the observer edits it
	// from then on.
	h.postAndTrackComment(ctx, "org/repo-dedupe", 143, 12345, apply, state.Comment.Progress, "initial progress")
	progressID := requireCommentCreate(t, capture)

	fake := clock.NewFake(task.CreatedAt)
	obs := f.newObserver(st, fake)

	// The first tick edits: the observer has never written this comment, so it
	// cannot know the content is already current.
	obs.OnProgress(apply, []*storage.Task{task})
	select {
	case edited := <-capture.edits:
		assert.Equal(t, progressID, edited.CommentID)
		assert.Contains(t, edited.Body, "50.00%")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the first tick to edit the progress comment")
	}

	// A stagnant tick while the comment is young still refreshes it: the
	// requester is watching, and the footer must keep proving liveness.
	fake.Advance(stagnantInterval + time.Second)
	obs.OnProgress(apply, []*storage.Task{task})
	select {
	case edited := <-capture.edits:
		assert.Equal(t, progressID, edited.CommentID)
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected an unchanged tick inside the grace window to refresh the comment")
	}

	// Age the comment past its grace window. This crossing tick also exceeds
	// the heartbeat since the last write, so it refreshes once more and
	// re-anchors the heartbeat.
	fake.Advance(unchangedCommentGraceWindow + time.Second)
	obs.OnProgress(apply, []*storage.Task{task})
	select {
	case edited := <-capture.edits:
		assert.Equal(t, progressID, edited.CommentID)
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the grace-crossing tick to refresh the comment")
	}

	// Ticks past every cadence window with unchanged tasks render identical
	// content; now that the comment is aged, none of them reaches GitHub.
	for range 4 {
		fake.Advance(stagnantInterval + time.Second)
		obs.OnProgress(apply, []*storage.Task{task})
	}
	select {
	case edited := <-capture.edits:
		require.FailNowf(t, "aged stagnant ticks with unchanged content must not edit", "got edit on comment %d: %q", edited.CommentID, edited.Body)
	default:
		// expected: identical renders are skipped once the grace window passed
	}

	// Real row-copy progress changes the content, so the next tick edits again.
	task.RowsCopied = 700
	task.ProgressPercent = 70
	fake.Advance(stagnantInterval + time.Second)
	obs.OnProgress(apply, []*storage.Task{task})
	select {
	case edited := <-capture.edits:
		assert.Equal(t, progressID, edited.CommentID)
		assert.Contains(t, edited.Body, "70.00%")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the tick after real progress to edit the comment")
	}

	// Four edits reached GitHub: the first render, the young refresh, the
	// grace-crossing refresh, and the progress change. Skipped ticks do not
	// count as edits.
	prog, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Progress)
	require.NoError(t, err)
	require.NotNil(t, prog)
	assert.Equal(t, 4, prog.EditCount)
}

// The "Last updated" footer doubles as a liveness signal, so skipping
// content-identical edits must not freeze a stalled apply's comment forever:
// once the heartbeat interval elapses without a write, the next tick refreshes
// the comment even though nothing visible changed, and skipping resumes from
// that fresh write.
func TestE2EStagnantApplyHeartbeatRefreshesComment(t *testing.T) {
	ctx := t.Context()

	f := setupApplyCommentFixture(t, applyCommentFixtureParams{
		repo:       "org/repo-heartbeat",
		pr:         144,
		database:   "e2e_heartbeat_db",
		applyState: state.Apply.Running,
	})
	st, apply, task, capture, h := f.st, f.apply, f.task, f.capture, f.handler

	h.postAndTrackComment(ctx, "org/repo-heartbeat", 144, 12345, apply, state.Comment.Progress, "initial progress")
	progressID := requireCommentCreate(t, capture)

	fake := clock.NewFake(task.CreatedAt)
	obs := f.newObserver(st, fake)

	// The first tick edits and anchors the heartbeat.
	obs.OnProgress(apply, []*storage.Task{task})
	select {
	case edited := <-capture.edits:
		assert.Equal(t, progressID, edited.CommentID)
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected the first tick to edit the progress comment")
	}

	// Once the heartbeat elapses, an unchanged render is written anyway so the
	// "Last updated" footer proves the observer is still watching.
	fake.Advance(unchangedCommentHeartbeat + time.Second)
	obs.OnProgress(apply, []*storage.Task{task})
	select {
	case edited := <-capture.edits:
		assert.Equal(t, progressID, edited.CommentID)
		assert.Contains(t, edited.Body, "50.00%")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "expected an unchanged render to refresh the comment after the heartbeat elapsed")
	}

	// The refresh re-anchors the heartbeat: the next unchanged tick is skipped
	// again.
	fake.Advance(stagnantInterval + time.Second)
	obs.OnProgress(apply, []*storage.Task{task})
	select {
	case edited := <-capture.edits:
		require.FailNowf(t, "unchanged tick inside the heartbeat window must not edit", "got %q", edited.Body)
	default:
		// expected: skipping resumes from the refreshed write
	}

	prog, err := st.ApplyComments().Get(ctx, apply.ID, state.Comment.Progress)
	require.NoError(t, err)
	require.NotNil(t, prog)
	assert.Equal(t, 2, prog.EditCount)
}

// A rollout's operations run on several clients that each hold the same
// observer, and each delivers the settled apply's terminal state to it. The
// observer publishes each terminal state once: the first delivery of the stop
// edits the progress comment and posts the stop's summary, and the repeated
// deliveries, concurrent or not, leave the PR untouched. Once the rollout is
// started again and the observer sees it in flight, stopping it a second time
// publishes the second stop.
func TestE2EObserverPublishesEachTerminalOnceAcrossDeliveries(t *testing.T) {
	f := setupApplyCommentFixture(t, applyCommentFixtureParams{
		repo:       "org/repo-terminal-once",
		pr:         147,
		database:   "e2e_terminal_once_db",
		applyState: state.Apply.Running,
	})
	apply, task, capture := f.apply, f.task, f.capture
	f.handler.postAndTrackComment(t.Context(), apply.Repository, apply.PullRequest, 12345, apply, state.Comment.Progress, "Running at 50%")
	requireCommentCreate(t, capture)
	obs := f.newObserver(f.st, clock.NewFake(task.CreatedAt))

	apply.State = state.Apply.Stopped
	task.State = state.Task.Stopped
	obs.OnTerminal(apply, []*storage.Task{task})
	assert.Equal(t, 1, drainSummaryCreates(capture, "Schema Change Stopped"),
		"the first delivery of the stop posts its summary")
	drainCommentEdits(capture)

	var wg sync.WaitGroup
	for range 3 {
		wg.Go(func() { obs.OnTerminal(apply, []*storage.Task{task}) })
	}
	wg.Wait()
	assert.Zero(t, len(capture.creates), "a repeated delivery of the stop posts no comment")
	assert.Zero(t, len(capture.edits), "a repeated delivery of the stop edits no comment")

	apply.State = state.Apply.Running
	task.State = state.Task.Running
	obs.OnProgress(apply, []*storage.Task{task})

	drainSummaryCreates(capture, "")
	drainCommentEdits(capture)

	apply.State = state.Apply.Stopped
	task.State = state.Task.Stopped
	obs.OnTerminal(apply, []*storage.Task{task})
	assert.Equal(t, 1, drainSummaryCreates(capture, "Schema Change Stopped"),
		"the second stop of the resumed rollout posts its own summary")
}

// drainSummaryCreates empties the captured comment creates and counts those
// whose body contains headline.
func drainSummaryCreates(capture *commentCapture, headline string) int {
	var count int
	for range len(capture.creates) {
		if created := <-capture.creates; strings.Contains(created.Body, headline) {
			count++
		}
	}
	return count
}

// drainCommentEdits empties the captured comment edits.
func drainCommentEdits(capture *commentCapture) {
	for range len(capture.edits) {
		<-capture.edits
	}
}

// requireProgressEdit waits for the observer's next edit and returns it.
func requireProgressEdit(t *testing.T, capture *commentCapture, why string) commentEdit {
	t.Helper()
	select {
	case edited := <-capture.edits:
		return edited
	case <-time.After(5 * time.Second):
		require.FailNow(t, why)
		return commentEdit{}
	}
}

// requireNoProgressEdit asserts the last tick left the comment untouched.
func requireNoProgressEdit(t *testing.T, capture *commentCapture, why string) {
	t.Helper()
	select {
	case edited := <-capture.edits:
		require.FailNowf(t, why, "got %q", edited.Body)
	default:
	}
}

// A progress comment that has been live for hours no longer needs
// second-resolution updates: nobody watches a PR comment continuously for a
// day, every edit spends the installation's shared GitHub write budget, and
// the CLI is the high-resolution progress surface. The edit spacing therefore
// grows with the comment's age, and the footer tells the reader the longest a
// change waits before it shows. A state change always publishes at once,
// whatever the comment's age.
func TestE2EProgressEditCadenceDecaysWithCommentAge(t *testing.T) {
	f := setupApplyCommentFixture(t, applyCommentFixtureParams{
		repo:       "org/repo-decay",
		pr:         148,
		database:   "e2e_decay_db",
		applyState: state.Apply.Running,
	})
	st, apply, task, capture, h := f.st, f.apply, f.task, f.capture, f.handler

	h.postAndTrackComment(t.Context(), "org/repo-decay", 148, 12345, apply, state.Comment.Progress, "initial progress")
	progressID := requireCommentCreate(t, capture)

	fake := clock.NewFake(task.CreatedAt)
	capture.setCreatedAt(fake.Now())
	obs := f.newObserver(st, fake)

	obs.OnProgress(apply, []*storage.Task{task})
	edited := requireProgressEdit(t, capture, "expected the first tick to edit the progress comment")
	assert.Equal(t, progressID, edited.CommentID)
	assert.Contains(t, edited.Body, "changes show within ~5s")

	// Over an hour in, row progress no longer reaches GitHub every few
	// seconds, and the footer names the wider spacing.
	fake.Advance(61 * time.Minute)
	task.RowsCopied, task.ProgressPercent = 600, 60
	obs.OnProgress(apply, []*storage.Task{task})
	edited = requireProgressEdit(t, capture, "expected an edit after a long-overdue interval")
	assert.Contains(t, edited.Body, "60.00%")
	assert.Contains(t, edited.Body, "changes show within ~1m")

	fake.Advance(31 * time.Second)
	task.RowsCopied, task.ProgressPercent = 650, 65
	obs.OnProgress(apply, []*storage.Task{task})
	requireNoProgressEdit(t, capture, "an hour-old comment must not edit again after 31s")

	fake.Advance(time.Minute)
	task.RowsCopied, task.ProgressPercent = 700, 70
	obs.OnProgress(apply, []*storage.Task{task})
	edited = requireProgressEdit(t, capture, "expected an edit once the decayed interval elapsed")
	assert.Contains(t, edited.Body, "70.00%")

	// Hours deeper in, the spacing grows again.
	fake.Advance(4 * time.Hour)
	task.RowsCopied, task.ProgressPercent = 750, 75
	obs.OnProgress(apply, []*storage.Task{task})
	edited = requireProgressEdit(t, capture, "expected an edit after hours without one")
	assert.Contains(t, edited.Body, "75.00%")
	assert.Contains(t, edited.Body, "changes show within ~5m")

	fake.Advance(2 * time.Minute)
	task.RowsCopied, task.ProgressPercent = 800, 80
	obs.OnProgress(apply, []*storage.Task{task})
	requireNoProgressEdit(t, capture, "a comment hours old must space edits further apart than minutes")

	fake.Advance(5 * time.Minute)
	task.RowsCopied, task.ProgressPercent = 850, 85
	obs.OnProgress(apply, []*storage.Task{task})
	edited = requireProgressEdit(t, capture, "expected an edit once the deeper interval elapsed")
	assert.Contains(t, edited.Body, "85.00%")

	// A table's state change publishes one second after the previous edit,
	// even though the apply's own state has not moved.
	fake.Advance(time.Second)
	task.State = state.Task.CatchingUp
	obs.OnProgress(apply, []*storage.Task{task})
	edited = requireProgressEdit(t, capture, "expected a table state change to edit at once")
	assert.Equal(t, progressID, edited.CommentID)

	// So does the apply's.
	fake.Advance(time.Second)
	apply.State = state.Apply.WaitingForCutover
	obs.OnProgress(apply, []*storage.Task{task})
	edited = requireProgressEdit(t, capture, "expected an apply state change to edit at once")
	assert.Contains(t, edited.Body, "Waiting for Cutover")
}

// A pod restart or lease handover builds a fresh observer, but the comment it
// takes over is as old as GitHub says it is: the first edit learns the
// comment's real age from GitHub, the next tick publishes that age's spacing in
// the footer, and the observer resumes at that spacing rather than at the
// fastest one.
func TestE2EProgressCadenceResumesAtCommentAgeAfterRestart(t *testing.T) {
	f := setupApplyCommentFixture(t, applyCommentFixtureParams{
		repo:       "org/repo-decay-restart",
		pr:         149,
		database:   "e2e_decay_restart_db",
		applyState: state.Apply.Running,
	})
	st, apply, task, capture, h := f.st, f.apply, f.task, f.capture, f.handler

	h.postAndTrackComment(t.Context(), "org/repo-decay-restart", 149, 12345, apply, state.Comment.Progress, "initial progress")
	requireCommentCreate(t, capture)

	fake := clock.NewFake(task.CreatedAt.Add(3 * time.Hour))
	capture.setCreatedAt(task.CreatedAt)
	obs := f.newObserver(st, fake)

	obs.OnProgress(apply, []*storage.Task{task})
	edited := requireProgressEdit(t, capture, "expected the first tick after a restart to edit")
	assert.Contains(t, edited.Body, "changes show within ~5s", "the first edit has not learned the comment's age yet")

	// That edit learned the comment is three hours old. The next tick
	// publishes the longer spacing before applying it, even though nothing
	// moved, so the footer never promises a shorter wait than a change gets.
	fake.Advance(time.Second)
	obs.OnProgress(apply, []*storage.Task{task})
	edited = requireProgressEdit(t, capture, "expected the learned spacing to be published at once")
	assert.Contains(t, edited.Body, "changes show within ~2m")

	fake.Advance(31 * time.Second)
	task.RowsCopied, task.ProgressPercent = 600, 60
	obs.OnProgress(apply, []*storage.Task{task})
	requireNoProgressEdit(t, capture, "a three-hour-old comment must keep its slow spacing after a restart")

	fake.Advance(2 * time.Minute)
	task.RowsCopied, task.ProgressPercent = 650, 65
	obs.OnProgress(apply, []*storage.Task{task})
	edited = requireProgressEdit(t, capture, "expected an edit once the comment's spacing elapsed")
	assert.Contains(t, edited.Body, "65.00%")
	assert.Contains(t, edited.Body, "changes show within ~2m")
}

// A rotation posts a fresh progress comment because someone just acted on the
// apply (a start after a stop, a volume change) and is watching the PR again,
// so the fresh comment starts back at the fastest spacing even when the apply
// itself has been running for hours. The follow-up tick moves only row
// figures, so it proves the fast spacing rather than the state-change bypass.
func TestE2EProgressRotationRestoresFastCadence(t *testing.T) {
	ctx := t.Context()

	f := setupApplyCommentFixture(t, applyCommentFixtureParams{
		repo:       "org/repo-decay-rotate",
		pr:         150,
		database:   "e2e_decay_rotate_db",
		applyState: state.Apply.Resuming,
	})
	st, apply, task, capture, h := f.st, f.apply, f.task, f.capture, f.handler

	// Seed the comments the stop left: the progress comment frozen at
	// "Stopped" and the stopped summary marker.
	h.postAndTrackComment(ctx, "org/repo-decay-rotate", 150, 12345, apply, state.Comment.Progress, "Stopped at 21%")
	requireCommentCreate(t, capture)
	h.postAndTrackComment(ctx, "org/repo-decay-rotate", 150, 12345, apply, state.Comment.Summary, "Schema Change Stopped")
	requireCommentCreate(t, capture)

	fake := clock.NewFake(task.CreatedAt)
	obs := f.newObserver(st, fake)

	// The old comment has been live long enough for the spacing to decay fully.
	obs.progressCommentCreatedAt = task.CreatedAt
	fake.Advance(7 * time.Hour)

	// The start tick rotates: a fresh progress comment is posted and the old
	// one is frozen.
	obs.OnProgress(apply, []*storage.Task{task})
	newProgressID := requireCommentCreate(t, capture)
	requireProgressEdit(t, capture, "expected the superseded progress comment to be frozen")

	// The state moves to running: rendered at once on the fresh comment.
	apply.State = state.Apply.Running
	fake.Advance(time.Second)
	obs.OnProgress(apply, []*storage.Task{task})
	edited := requireProgressEdit(t, capture, "expected the running state to edit the fresh comment")
	assert.Equal(t, newProgressID, edited.CommentID)
	assert.Contains(t, edited.Body, "changes show within ~5s",
		"the fresh comment names the fastest spacing again")

	// Six seconds later, row progress alone publishes at the fastest spacing:
	// the pre-rotation age no longer applies.
	fake.Advance(6 * time.Second)
	task.RowsCopied, task.ProgressPercent = 700, 70
	obs.OnProgress(apply, []*storage.Task{task})
	edited = requireProgressEdit(t, capture, "expected row progress on the fresh comment at the fastest spacing")
	assert.Equal(t, newProgressID, edited.CommentID)
	assert.Contains(t, edited.Body, "70.00%")
}

// An edit GitHub rejects does not count as rendered. A state change whose edit
// failed is still pending on the next tick, without waiting out the comment's
// decayed spacing, and the retry is held back by the fastest spacing so a
// GitHub outage does not turn every tick into a request.
func TestE2EFailedProgressEditRetriesPendingStateChange(t *testing.T) {
	f := setupApplyCommentFixture(t, applyCommentFixtureParams{
		repo:       "org/repo-decay-retry",
		pr:         151,
		database:   "e2e_decay_retry_db",
		applyState: state.Apply.Running,
	})
	st, apply, task, capture, h := f.st, f.apply, f.task, f.capture, f.handler

	h.postAndTrackComment(t.Context(), "org/repo-decay-retry", 151, 12345, apply, state.Comment.Progress, "initial progress")
	requireCommentCreate(t, capture)

	fake := clock.NewFake(task.CreatedAt.Add(3 * time.Hour))
	capture.setCreatedAt(task.CreatedAt)
	obs := f.newObserver(st, fake)

	obs.OnProgress(apply, []*storage.Task{task})
	requireProgressEdit(t, capture, "expected the first tick to edit")

	// The apply reaches its cutover while GitHub rejects edits.
	capture.setFailEdits(true)
	fake.Advance(time.Second)
	apply.State = state.Apply.WaitingForCutover
	obs.OnProgress(apply, []*storage.Task{task})
	requireNoProgressEdit(t, capture, "a rejected edit must not reach the comment")

	// GitHub recovers. A tick inside the retry hold-back does not edit.
	capture.setFailEdits(false)
	fake.Advance(2 * time.Second)
	obs.OnProgress(apply, []*storage.Task{task})
	requireNoProgressEdit(t, capture, "a retry inside the hold-back must wait")

	// Once the hold-back passes, the pending state change publishes, well
	// inside the three-hour-old comment's spacing.
	fake.Advance(4 * time.Second)
	obs.OnProgress(apply, []*storage.Task{task})
	edited := requireProgressEdit(t, capture, "expected the pending state change to publish after the hold-back")
	assert.Contains(t, edited.Body, "Waiting for Cutover")
}

// A rollout target finishes while GitHub rejects every edit of the progress
// comment, as it does once the comment is deleted. The Check Run refresh for
// the finished target is offered anyway: it does not wait on a different
// comment's edit landing.
func TestE2EFinishedTargetReportedWhenProgressEditFails(t *testing.T) {
	f := setupApplyCommentFixture(t, applyCommentFixtureParams{
		repo:       "org/repo-decay-target-report",
		pr:         152,
		database:   "e2e_decay_target_report_db",
		applyState: state.Apply.Running,
	})
	st, apply, task, capture, h := f.st, f.apply, f.task, f.capture, f.handler
	ctx := t.Context()

	insertTarget := func(target, opState string) {
		t.Helper()
		_, err := st.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
			ApplyID: apply.ID, Deployment: "default", Target: target, OperationKey: target, State: opState,
			CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt,
		})
		require.NoError(t, err)
	}
	insertTarget("region-a", state.ApplyOperation.Completed)
	insertTarget("region-b", state.ApplyOperation.Running)

	h.postAndTrackComment(ctx, "org/repo-decay-target-report", 152, 12345, apply, state.Comment.Progress, "initial progress")
	requireCommentCreate(t, capture)
	capture.setFailEdits(true)

	var offered atomic.Int32
	obs := NewCommentObserver(CommentObserverConfig{
		GHClient:       f.factory,
		Storage:        st,
		Repo:           apply.Repository,
		PR:             apply.PullRequest,
		InstallationID: apply.InstallationID,
		ApplyID:        apply.ID,
		Logger:         f.logger,
		Clock:          clock.NewFake(task.CreatedAt),
		OnTargetsFinishedHook: func(*storage.Apply) bool {
			offered.Add(1)
			return true
		},
	})

	obs.OnProgress(apply, []*storage.Task{task})
	requireNoProgressEdit(t, capture, "a rejected edit must not reach the comment")
	assert.Equal(t, int32(1), offered.Load(), "the finished target must be offered to the Check Run even though the comment edit failed")
}
