package webhook

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/engine"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/action"
	"github.com/block/schemabot/pkg/webhook/templates"
)

// The rollback comment names a finding's rule only in its lint fold, so it
// shows warning-severity findings and withholds error-severity ones. It links a
// guide only for what it shows: an operator reading "Related guidance" with nothing above it naming
// the rule has no way to tell what the link is about.
func TestRollbackPlanCommentRelatedGuidance(t *testing.T) {
	for _, severity := range []string{"warning", "error"} {
		t.Run(severity, func(t *testing.T) {
			resp := &apitypes.PlanResponse{
				Changes: []*apitypes.SchemaChangeResponse{{Namespace: "app", TableChanges: []*apitypes.TableChangeResponse{{TableName: "customers", DDL: "ALTER TABLE `customers` DROP INDEX `idx_created_at`;"}}}},
				LintResults: []*apitypes.LintViolationResponse{
					{Table: "customers", Linter: "primary_key", Severity: severity, Message: `Primary key column "id" has type "varchar"`},
					{Table: "orders", Linter: "primary_key", Severity: severity, Message: `Primary key column "id" has type "varchar"`},
				},
			}
			h, _, _ := newTestHandler(t)
			data := h.rollbackCommentData("app", "mysql", "staging", "apply_abc123", resp, "")
			if severity == "warning" {
				require.Len(t, data.LintViolations, 2)
				assert.Equal(t, "primary_key", data.LintViolations[0].LinterName)
			} else {
				assert.Empty(t, data.LintViolations)
			}
			out := templates.RenderRollbackPlanComment(data)
			if severity == "warning" {
				assert.Equal(t, 1, strings.Count(out, "docs/mysql.md#choosing-a-primary-key"),
					"two findings on one rule link the guide once")
				assert.Contains(t, out, "📖 **Related guidance:**\n\n- [Choosing a primary key]")
			} else {
				assert.NotContains(t, out, "docs/mysql.md#choosing-a-primary-key")
				assert.NotContains(t, out, "📖 **Related guidance:**")
			}
		})
	}
}

// A rollback plan comment that never reached the PR completes the command only
// when the pin was kept for an apply rollback-confirm already started. Every
// other outcome stays retryable and carries the comment's failure, joined with
// a withdrawal that failed so the error never claims a withdrawal that did not
// happen.
func TestRollbackPlanNotShownOutcome(t *testing.T) {
	cause := errors.New("post plan comment: 502")
	withdrawFailed := errors.New("withdraw pin: storage unavailable")
	for _, tc := range []struct {
		name        string
		withdrawErr error
		wantRetry   bool
		wantErrs    []error
	}{
		{name: "pin withdrawn", withdrawErr: nil, wantRetry: true, wantErrs: []error{cause}},
		{name: "withdrawal failed", withdrawErr: withdrawFailed, wantRetry: true, wantErrs: []error{cause, withdrawFailed}},
		{name: "pin kept for a running rollback", withdrawErr: fmt.Errorf("withdraw pin: %w", storage.ErrRollbackPlanAlreadyApplied), wantRetry: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			retry, err := rollbackPlanNotShownOutcome(cause, tc.withdrawErr)
			assert.Equal(t, tc.wantRetry, retry)
			if len(tc.wantErrs) == 0 {
				assert.NoError(t, err)
				return
			}
			for _, want := range tc.wantErrs {
				assert.ErrorIs(t, err, want)
			}
		})
	}
}

func TestWebhookRollbackDispatch(t *testing.T) {
	h, _, _ := newTestHandler(t)

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot rollback apply_abc123 -e staging",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "rollback started")
}

func TestWebhookRollbackMissingEnv(t *testing.T) {
	h, comments, _ := newTestHandler(t)

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot rollback apply_abc123",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "missing environment flag")

	select {
	case body := <-comments:
		assert.Contains(t, body, "Missing Environment")
		assert.Contains(t, body, "-e")
	case <-time.After(2 * time.Second):
		require.FailNow(t, "timed out waiting for comment")
	}
}

func TestWebhookRollbackConfirmDispatch(t *testing.T) {
	h, _, _ := newTestHandler(t)

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot rollback-confirm -e staging",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "rollback-confirm started")
}

func TestWebhookRollbackConfirmIgnoresApplyID(t *testing.T) {
	h, _, _ := newTestHandler(t)

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot rollback-confirm apply_abc123 -e staging",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "rollback-confirm started")
}

func TestWebhookRollbackConfirmMissingEnv(t *testing.T) {
	h, comments, _ := newTestHandler(t)

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot rollback-confirm",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "missing environment flag")

	select {
	case body := <-comments:
		assert.Contains(t, body, "Missing Environment")
		assert.Contains(t, body, "-e")
	case <-time.After(2 * time.Second):
		require.FailNow(t, "timed out waiting for comment")
	}
}

func TestWebhookRollbackRejectsDatabaseFlag(t *testing.T) {
	h, comments, _ := newTestHandler(t)

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot rollback apply_abc123 -e staging -d users_db",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "unsupported flag")

	select {
	case body := <-comments:
		assert.Contains(t, body, "`-d` flag is not supported")
	case <-time.After(2 * time.Second):
		require.FailNow(t, "timed out waiting for comment")
	}
}

func TestWebhookRollbackConfirmRejectsDatabaseFlag(t *testing.T) {
	h, comments, _ := newTestHandler(t)

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot rollback-confirm -e staging -d users_db",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "unsupported flag")

	select {
	case body := <-comments:
		assert.Contains(t, body, "`-d` flag is not supported")
	case <-time.After(2 * time.Second):
		require.FailNow(t, "timed out waiting for comment")
	}
}

func TestWebhookRejectsDatabaseFlagForAnyCommandThatDoesNotSupportIt(t *testing.T) {
	h, comments, _ := newTestHandler(t)

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot stop apply_abc123 -e staging -d users_db",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "unsupported flag")

	select {
	case body := <-comments:
		assert.Contains(t, body, "`-d` flag is not supported")
		assert.Contains(t, body, "`stop`")
	case <-time.After(2 * time.Second):
		require.FailNow(t, "timed out waiting for comment")
	}
}

func TestWebhookRollbackMissingApplyID(t *testing.T) {
	h, comments, _ := newTestHandler(t)

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot rollback -e staging",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)

	select {
	case body := <-comments:
		assert.Contains(t, body, "Missing Apply ID")
		assert.Contains(t, body, "schemabot rollback <apply-id> -e <environment>")
	case <-time.After(2 * time.Second):
		require.FailNow(t, "timed out waiting for comment")
	}
}

func TestWebhookRollbackMissingApplyIDAndEnv(t *testing.T) {
	h, comments, _ := newTestHandler(t)

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot rollback",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "missing rollback arguments")

	select {
	case body := <-comments:
		assert.Contains(t, body, "Missing Arguments")
		assert.Contains(t, body, "schemabot rollback <apply-id> -e <environment>")
	case <-time.After(2 * time.Second):
		require.FailNow(t, "timed out waiting for comment")
	}
}

func TestHandleRollbackCommandStorageUnavailablePostsError(t *testing.T) {
	client, mux := setupGitHubServer(t)
	comments := make(chan string, 1)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", commentRecorder(t, comments))

	installClient := ghclient.NewInstallationClient(client, testLogger())
	h := &Handler{
		insecureSkipSignatureVerification: true,
		service:                           api.New(nil, &api.ServerConfig{}, nil, testLogger()),
		ghClients:                         ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{client: installClient}),
		logger:                            testLogger(),
	}

	_, _ = h.rollbackCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "hubot", CommandResult{
		Action:      action.Rollback,
		ApplyID:     "apply_abc123",
		Environment: "staging",
	})

	body := requireComment(t, comments, "storage-unavailable rollback comment")
	assert.Contains(t, body, "Storage is not available")
}

func TestWebhookRollbackRejectsDeferCutoverOnPlanningCommand(t *testing.T) {
	h, comments, _ := newTestHandler(t)

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot rollback apply_abc123 -e staging --defer-cutover",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "unsupported flag")

	select {
	case body := <-comments:
		assert.Contains(t, body, "--defer-cutover")
		assert.Contains(t, body, "rollback-confirm")
	case <-time.After(2 * time.Second):
		require.FailNow(t, "timed out waiting for comment")
	}
}

// newRollbackConfirmNoopHandler builds a handler whose rollback-confirm
// pinned rollback plan has no remaining changes, backed by the supplied lock
// store and logger, plus a channel that captures posted PR comments.
func newRollbackConfirmNoopHandler(t *testing.T, locks *actorAuthLockStore, logger *slog.Logger) (*Handler, chan string) {
	t.Helper()
	return newRollbackConfirmHandler(t, locks, logger, nil, nil)
}

// newRollbackConfirmHandler builds a handler whose rollback-confirm resolves
// the pinned rollback plan "rollback-plan-noop" for orders in staging,
// carrying the given namespace-level and per-shard changes, backed by the
// supplied lock store and logger, plus a channel that captures posted PR
// comments.
func newRollbackConfirmHandler(t *testing.T, locks *actorAuthLockStore, logger *slog.Logger, tables []storage.TableChange, shards []storage.ShardPlan) (*Handler, chan string) {
	t.Helper()
	client, mux := setupGitHubServer(t)
	comments := make(chan string, 2)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", commentRecorder(t, comments))

	cfg := actorAuthTestConfig(true, func(cfg *api.ServerConfig) {
		cfg.PRCommandAuthorization.AdminUsers = []string{"hubot"}
	})
	installClient := ghclient.NewInstallationClient(client, logger)
	plan := &storage.Plan{
		PlanIdentifier: "rollback-plan-noop",
		Database:       "orders",
		DatabaseType:   storage.DatabaseTypeMySQL,
		Repository:     "octocat/hello-world",
		PullRequest:    1,
		Environment:    "staging",
		Deployment:     "orders",
		Shards:         shards,
	}
	if len(tables) > 0 {
		plan.Namespaces = map[string]*storage.NamespacePlanData{"orders": {Tables: tables}}
	}
	svc := api.New(&actorAuthStorage{locks: locks, plan: plan}, cfg, nil, logger)
	return &Handler{
		service:   svc,
		ghClients: ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{client: installClient}),
		logger:    logger,
	}, comments
}

// assertRollbackLockPinKept checks that a refused rollback-confirm left the
// lock exactly as it found it, still pinning the rollback plan, so re-issuing
// the command with --allow-unsafe confirms the same plan.
func assertRollbackLockPinKept(t *testing.T, locks *actorAuthLockStore) {
	t.Helper()
	assert.Empty(t, locks.released, "refused rollback-confirm must not release the lock")
	assert.Empty(t, locks.releasedIfPending, "refused rollback-confirm must not release the pinned rollback lock")
	assert.Empty(t, locks.releasedByID, "refused rollback-confirm must not release the lock")
	assert.Empty(t, locks.acquired, "refused rollback-confirm must not re-pin the lock")
	require.Len(t, locks.locks, 1)
	assert.Equal(t, rollbackPendingPlanID("rollback-plan-noop"), locks.locks[0].PendingPlanID)
}

// A rollback whose plan drops a table is refused when rollback-confirm is
// given without --allow-unsafe: the refusal names the dropped table and the
// rollback-confirm command to re-issue with --allow-unsafe, no rollback apply
// is created (the fake apply store cannot create one), and the lock keeps
// pinning the rollback plan so the re-issued command confirms it.
func TestHandleRollbackConfirmBlocksUnsafeChangesWithoutAllowUnsafe(t *testing.T) {
	locks := &actorAuthLockStore{locks: []*storage.Lock{prOwnedRollbackLock()}}
	h, comments := newRollbackConfirmHandler(t, locks, testLogger(), []storage.TableChange{{
		Table:     "audit_log",
		DDL:       "DROP TABLE `audit_log`",
		Operation: "drop",
	}}, nil)

	retry, err := h.rollbackConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", 12345, "hubot",
		CommandResult{Action: action.RollbackConfirm, Environment: "staging"})
	require.NoError(t, err)
	assert.False(t, retry, "an unsafe-changes refusal is the command's answer, not a retryable failure")

	body := requireComment(t, comments, "rollback unsafe-changes refusal")
	assert.Contains(t, body, "**⛔ Rollback rejected**: 1 unsafe change detected")
	assert.Contains(t, body, "1. `audit_log`: DROP TABLE removes all data")
	assert.Contains(t, body, "DROP TABLE `audit_log`")
	assertPasteableCommand(t, body, "schemabot rollback-confirm -e staging --allow-unsafe")
	assert.NotContains(t, body, "schemabot apply")
	assertRollbackLockPinKept(t, locks)
}

// An operator who asked for a deferred cutover and is refused for unsafe
// changes is told to re-issue a command that still defers the cutover, so
// adding the consent does not also switch the rollback to automatic cutover.
func TestHandleRollbackConfirmBlockKeepsDeferCutoverInTheRetry(t *testing.T) {
	locks := &actorAuthLockStore{locks: []*storage.Lock{prOwnedRollbackLock()}}
	h, comments := newRollbackConfirmHandler(t, locks, testLogger(), []storage.TableChange{{
		Table:     "audit_log",
		DDL:       "DROP TABLE `audit_log`",
		Operation: "drop",
	}}, nil)

	retry, err := h.rollbackConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", 12345, "hubot",
		CommandResult{Action: action.RollbackConfirm, Environment: "staging", DeferCutover: true})
	require.NoError(t, err)
	assert.False(t, retry)

	body := requireComment(t, comments, "rollback unsafe-changes refusal")
	assertPasteableCommand(t, body, "schemabot rollback-confirm -e staging --defer-cutover --allow-unsafe")
	assertRollbackLockPinKept(t, locks)
}

// A rollback whose every change runs as direct execution has no cutover to
// defer, so rollback-confirm with --defer-cutover is refused with the command
// to re-issue without the flag, and the lock keeps pinning the rollback plan so
// that command confirms it.
func TestHandleRollbackConfirmRejectsDeferCutoverOnAllDirectPlan(t *testing.T) {
	locks := &actorAuthLockStore{locks: []*storage.Lock{prOwnedRollbackLock()}}
	h, comments := newRollbackConfirmHandler(t, locks, testLogger(), []storage.TableChange{{
		Table:         "users",
		DDL:           "ALTER TABLE `users` DROP PRIMARY KEY, ADD PRIMARY KEY (`id`)",
		Operation:     "alter",
		ExecutionMode: engine.ExecutionModeDirect,
	}}, nil)

	retry, err := h.rollbackConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", 12345, "hubot",
		CommandResult{Action: action.RollbackConfirm, Environment: "staging", DeferCutover: true})
	require.NoError(t, err)
	assert.False(t, retry, "the refusal is the command's answer, not a retryable failure")

	body := requireComment(t, comments, "rollback-confirm --defer-cutover refusal")
	assert.Contains(t, body, "`--defer-cutover` has no effect on this rollback: every change runs directly as native DDL")
	assert.Contains(t, body, "Re-run `schemabot rollback-confirm -e staging`, without `--defer-cutover`.")
	assertRollbackLockPinKept(t, locks)
}

// An all-direct rollback with an unsafe change, confirmed with --defer-cutover
// and no consent, is refused for the unsafe change first. Its retry command
// leaves out --defer-cutover, which rollback-confirm would refuse on this
// plan, so following it confirms the rollback in one more step.
func TestHandleRollbackConfirmUnsafeRetryDropsDeferCutoverOnAllDirectPlan(t *testing.T) {
	locks := &actorAuthLockStore{locks: []*storage.Lock{prOwnedRollbackLock()}}
	h, comments := newRollbackConfirmHandler(t, locks, testLogger(), []storage.TableChange{{
		Table:         "users",
		DDL:           "ALTER TABLE `users` DROP COLUMN `legacy`",
		Operation:     "alter",
		IsUnsafe:      true,
		UnsafeReason:  `Column "legacy" is dropped`,
		ExecutionMode: engine.ExecutionModeDirect,
	}}, nil)

	retry, err := h.rollbackConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", 12345, "hubot",
		CommandResult{Action: action.RollbackConfirm, Environment: "staging", DeferCutover: true})
	require.NoError(t, err)
	assert.False(t, retry)

	body := requireComment(t, comments, "rollback unsafe-changes refusal")
	assert.Contains(t, body, "**⛔ Rollback rejected**: 1 unsafe change detected")
	assertPasteableCommand(t, body, "schemabot rollback-confirm -e staging --allow-unsafe")
	assert.NotContains(t, body, "--defer-cutover")
	assertRollbackLockPinKept(t, locks)
}

// The same plan confirmed with --allow-unsafe and --defer-cutover passes the
// unsafe gate and is refused for the flag that has nothing to defer. The
// offered command keeps --allow-unsafe, so it confirms the rollback rather
// than hitting the unsafe refusal.
func TestHandleRollbackConfirmDeferCutoverRefusalKeepsUnsafeConsent(t *testing.T) {
	locks := &actorAuthLockStore{locks: []*storage.Lock{prOwnedRollbackLock()}}
	h, comments := newRollbackConfirmHandler(t, locks, testLogger(), []storage.TableChange{{
		Table:         "users",
		DDL:           "ALTER TABLE `users` DROP COLUMN `legacy`",
		Operation:     "alter",
		IsUnsafe:      true,
		UnsafeReason:  `Column "legacy" is dropped`,
		ExecutionMode: engine.ExecutionModeDirect,
	}}, nil)

	retry, err := h.rollbackConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", 12345, "hubot",
		CommandResult{Action: action.RollbackConfirm, Environment: "staging", AllowUnsafe: true, DeferCutover: true})
	require.NoError(t, err)
	assert.False(t, retry)

	body := requireComment(t, comments, "rollback-confirm --defer-cutover refusal")
	assert.Contains(t, body, "Re-run `schemabot rollback-confirm -e staging --allow-unsafe`, without `--defer-cutover`.")
	assertRollbackLockPinKept(t, locks)
}

// A rollback of a sharded keyspace whose shards diverge carries a column drop
// only one shard needs. The namespace-level view shows only the safe column
// add, so the refusal must read the per-shard changes: it names the drop with
// the shard that carries it before any consent is asked for.
func TestHandleRollbackConfirmBlocksShardOnlyUnsafeChange(t *testing.T) {
	addNote := storage.TableChange{Namespace: "orders", Table: "orders", DDL: "ALTER TABLE `orders` ADD COLUMN `note` varchar(255)", Operation: "alter"}
	dropLegacy := storage.TableChange{Namespace: "orders", Table: "orders", DDL: "ALTER TABLE `orders` DROP COLUMN `legacy`", Operation: "alter",
		IsUnsafe: true, UnsafeReason: `Column "legacy" is dropped`}
	locks := &actorAuthLockStore{locks: []*storage.Lock{prOwnedRollbackLock()}}
	h, comments := newRollbackConfirmHandler(t, locks, testLogger(), []storage.TableChange{addNote}, []storage.ShardPlan{
		{Namespace: "orders", Shard: "-80", Changes: []storage.TableChange{addNote}},
		{Namespace: "orders", Shard: "80-", Changes: []storage.TableChange{dropLegacy}},
	})

	retry, err := h.rollbackConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", 12345, "hubot",
		CommandResult{Action: action.RollbackConfirm, Environment: "staging"})
	require.NoError(t, err)
	assert.False(t, retry)

	body := requireComment(t, comments, "rollback shard-only unsafe-changes refusal")
	assert.Contains(t, body, "**⛔ Rollback rejected**: 1 unsafe change detected")
	assert.Contains(t, body, "1. `orders` (shard `80-`)")
	assert.Contains(t, body, "`legacy`")
	assertPasteableCommand(t, body, "schemabot rollback-confirm -e staging --allow-unsafe")
	assertRollbackLockPinKept(t, locks)
}

// The rollback plan comment names each unsafe change the rollback carries —
// a divergent shard's included — and states that confirming it takes
// --allow-unsafe. A rollback with no unsafe changes carries no warning.
func TestRollbackPlanCommentData_ListsUnsafeChanges(t *testing.T) {
	apply := &storage.Apply{ApplyIdentifier: "apply_5d2e8a", Database: "orders", Environment: "staging", DatabaseType: "mysql"}
	addNote := &apitypes.TableChangeResponse{TableName: "orders", Namespace: "orders", DDL: "ALTER TABLE `orders` ADD COLUMN `note` varchar(255)", ChangeType: "alter"}
	dropLegacy := &apitypes.TableChangeResponse{TableName: "orders", Namespace: "orders", DDL: "ALTER TABLE `orders` DROP COLUMN `legacy`", ChangeType: "alter",
		IsUnsafe: true, UnsafeReason: `Column "legacy" is dropped`}
	planResp := &apitypes.PlanResponse{
		PlanID:  "plan_rb_7c41f9",
		Changes: []*apitypes.SchemaChangeResponse{{Namespace: "orders", TableChanges: []*apitypes.TableChangeResponse{addNote}}},
		Shards: []*apitypes.ShardPlanResponse{
			{Namespace: "orders", Shard: "-80", Changes: []*apitypes.TableChangeResponse{addNote}},
			{Namespace: "orders", Shard: "80-", Changes: []*apitypes.TableChangeResponse{dropLegacy}},
		},
	}

	data := (&Handler{}).rollbackPlanCommentData(apply, planResp, "testuser")
	require.True(t, data.HasUnsafeChanges)
	require.Len(t, data.UnsafeChanges, 1)
	assert.Equal(t, "orders", data.UnsafeChanges[0].Table)
	assert.Equal(t, []string{"80-"}, data.UnsafeChanges[0].Shards)

	body := templates.RenderRollbackPlanComment(data)
	assert.Contains(t, body, "**Issues**: 1 unsafe change detected")
	assert.Contains(t, body, "1. `orders` (shard `80-`)")
	assert.Contains(t, body, "Add `--allow-unsafe` to confirm 1 unsafe change")

	// A plan mixing a shard-only drop in one namespace with a drop in an
	// unsharded namespace lists both: the shard view stands in for its own
	// namespace only.
	dropAudit := &apitypes.TableChangeResponse{TableName: "audit_log", Namespace: "audit", DDL: "DROP TABLE `audit_log`", ChangeType: "drop",
		IsUnsafe: true, UnsafeReason: "DROP TABLE removes all data"}
	mixed := *planResp
	mixed.Changes = append([]*apitypes.SchemaChangeResponse{{Namespace: "audit", TableChanges: []*apitypes.TableChangeResponse{dropAudit}}}, planResp.Changes...)
	mixedData := (&Handler{}).rollbackPlanCommentData(apply, &mixed, "testuser")
	require.Len(t, mixedData.UnsafeChanges, 2)
	assert.Equal(t, "orders", mixedData.UnsafeChanges[0].Table)
	assert.Equal(t, []string{"80-"}, mixedData.UnsafeChanges[0].Shards)
	assert.Equal(t, "audit_log", mixedData.UnsafeChanges[1].Table)
	assert.Empty(t, mixedData.UnsafeChanges[1].Shards)

	safe := (&Handler{}).rollbackPlanCommentData(apply, &apitypes.PlanResponse{
		PlanID:  "plan_rb_safe",
		Changes: []*apitypes.SchemaChangeResponse{{Namespace: "orders", TableChanges: []*apitypes.TableChangeResponse{addNote}}},
	}, "testuser")
	assert.False(t, safe.HasUnsafeChanges)
	assert.NotContains(t, templates.RenderRollbackPlanComment(safe), "unsafe")
}

// A rollback plan whose reverse statement runs as direct execution names the
// table and the planner's reason on the rollback plan comment, as the apply
// plan comment does, so rollback-confirm consents to a plan that showed it.
func TestRollbackPlanCommentData_DisclosesDirectExecution(t *testing.T) {
	apply := &storage.Apply{ApplyIdentifier: "apply_5d2e8a", Database: "orders", Environment: "staging", DatabaseType: "mysql"}
	restoreKey := &apitypes.TableChangeResponse{TableName: "users", Namespace: "orders", ChangeType: "alter",
		DDL:           "ALTER TABLE `users` DROP PRIMARY KEY, ADD PRIMARY KEY (`id`)",
		ExecutionMode: engine.ExecutionModeDirect, ModeReason: "the table has ~1,240 rows"}
	addNote := &apitypes.TableChangeResponse{TableName: "orders", Namespace: "orders", ChangeType: "alter",
		DDL: "ALTER TABLE `orders` ADD COLUMN `note` varchar(255)"}
	planResp := &apitypes.PlanResponse{
		PlanID:  "plan_rb_direct",
		Changes: []*apitypes.SchemaChangeResponse{{Namespace: "orders", TableChanges: []*apitypes.TableChangeResponse{restoreKey, addNote}}},
	}

	data := (&Handler{}).rollbackPlanCommentData(apply, planResp, "testuser")
	require.Len(t, data.DirectChanges, 1)
	assert.Equal(t, "users", data.DirectChanges[0].Table)
	assert.Equal(t, "the table has ~1,240 rows", data.DirectChanges[0].Reason)

	body := templates.RenderRollbackPlanComment(data)
	assert.Contains(t, body, "⚙️ **[Direct execution](https://github.com/block/schemabot/blob/main/docs/direct-execution.md)**: 1 change will run as native MySQL DDL, not through Spirit")
	assert.Contains(t, body, "- `users`: the table has \\~1,240 rows")
}

// A rollback that drops a column on every shard carries the drop both on the
// namespace-level view and on each shard row. The comment lists it once, from
// the shard rows, rather than counting the collapsed duplicate as a second
// unsafe change.
func TestPlanUnsafeChangesListsAUniformShardDropOnce(t *testing.T) {
	dropLegacy := &apitypes.TableChangeResponse{TableName: "orders", Namespace: "orders", DDL: "ALTER TABLE `orders` DROP COLUMN `legacy`", ChangeType: "alter",
		IsUnsafe: true, UnsafeReason: `Column "legacy" is dropped`}
	planResp := &apitypes.PlanResponse{
		PlanID:  "plan_rb_uniform",
		Changes: []*apitypes.SchemaChangeResponse{{Namespace: "orders", TableChanges: []*apitypes.TableChangeResponse{dropLegacy}}},
		Shards: []*apitypes.ShardPlanResponse{
			{Namespace: "orders", Shard: "-80", Changes: []*apitypes.TableChangeResponse{dropLegacy}},
			{Namespace: "orders", Shard: "80-", Changes: []*apitypes.TableChangeResponse{dropLegacy}},
		},
	}

	unsafe := planUnsafeChanges(planResp)
	require.Len(t, unsafe, 1)
	assert.Equal(t, "orders", unsafe[0].Table)
	assert.Equal(t, []string{"-80", "80-"}, unsafe[0].Shards)
}

// A rollback plan with a direct change on one shard of a sharded namespace and
// a direct change in an unsharded namespace discloses both, so the operator
// sees every table whose writes will block before confirming.
func TestPlanDirectChangesListsEveryNamespaceOfAMixedPlan(t *testing.T) {
	events := &apitypes.TableChangeResponse{TableName: "events", Namespace: "commerce", ChangeType: "alter",
		ExecutionMode: "direct", ModeReason: "the table has ~1,240 rows"}
	codes := &apitypes.TableChangeResponse{TableName: "codes", Namespace: "lookup", ChangeType: "alter",
		ExecutionMode: "direct", ModeReason: "the table has ~300 rows"}
	planResp := &apitypes.PlanResponse{
		PlanID: "plan_rb_mixed_direct",
		Changes: []*apitypes.SchemaChangeResponse{
			{Namespace: "commerce", TableChanges: []*apitypes.TableChangeResponse{events}},
			{Namespace: "lookup", TableChanges: []*apitypes.TableChangeResponse{codes}},
		},
		Shards: []*apitypes.ShardPlanResponse{
			{Namespace: "commerce", Shard: "-80", Changes: []*apitypes.TableChangeResponse{events}},
			{Namespace: "commerce", Shard: "80-"},
		},
	}

	direct := planDirectChanges(planResp)
	require.Len(t, direct, 2)
	assert.Equal(t, "events", direct[0].Table)
	assert.Equal(t, []string{"commerce"}, direct[0].Namespaces, "a plan with direct changes in two namespaces names each one's")
	assert.Equal(t, []string{"-80"}, direct[0].Shards)
	assert.Equal(t, 2, direct[0].TotalShards)
	assert.Equal(t, "codes", direct[1].Table)
	assert.Equal(t, []string{"lookup"}, direct[1].Namespaces)
	assert.Equal(t, "the table has ~300 rows", direct[1].Reason)
	assert.Empty(t, direct[1].Shards)
}

// Two keyspaces each run `users` directly: commerce on one of its two shards,
// customer on all four of its own. The two reach different shares of their
// shards, so each keyspace's change is listed apart, named with its keyspace,
// and counted against that keyspace's shards, so customer's reads as every
// shard rather than four of six.
func TestPlanDirectChangesCountEachKeyspacesOwnShards(t *testing.T) {
	users := func(namespace string) *apitypes.TableChangeResponse {
		return &apitypes.TableChangeResponse{TableName: "users", Namespace: namespace, ChangeType: "alter",
			ExecutionMode: "direct", ModeReason: "the table has ~500 rows"}
	}
	shard := func(namespace, name string, changed bool) *apitypes.ShardPlanResponse {
		sp := &apitypes.ShardPlanResponse{Namespace: namespace, Shard: name}
		if changed {
			sp.Changes = []*apitypes.TableChangeResponse{users(namespace)}
		}
		return sp
	}
	planResp := &apitypes.PlanResponse{
		Shards: []*apitypes.ShardPlanResponse{
			shard("commerce", "-80", true), shard("commerce", "80-", false),
			shard("customer", "-40", true), shard("customer", "40-80", true), shard("customer", "80-c0", true), shard("customer", "c0-", true),
		},
	}

	direct := planDirectChanges(planResp)
	require.Len(t, direct, 2)
	assert.Equal(t, templates.DirectChangeData{Namespace: "commerce", Table: "users", Reason: "the table has ~500 rows", Shards: []string{"-80"}, TotalShards: 2,
		Namespaces: []string{"commerce"}, TotalNamespaces: 2, NamespaceNoun: presentation.KeyspaceNoun}, direct[0])
	assert.Equal(t, templates.DirectChangeData{Namespace: "customer", Table: "users", Reason: "the table has ~500 rows", Shards: []string{"-40", "40-80", "80-c0", "c0-"}, TotalShards: 4,
		Namespaces: []string{"customer"}, TotalNamespaces: 2, NamespaceNoun: presentation.KeyspaceNoun}, direct[1])
}

// The same table runs directly, for the same reason, in three of a plan's
// four schemas. The comment lists it once and names the three, rather than
// repeating the line per schema.
func TestPlanDirectChangesFoldATableAcrossSchemas(t *testing.T) {
	change := func(namespace, table string) *apitypes.SchemaChangeResponse {
		return &apitypes.SchemaChangeResponse{Namespace: namespace, TableChanges: []*apitypes.TableChangeResponse{{
			TableName: table, Namespace: namespace, ChangeType: "alter", ExecutionMode: "direct", ModeReason: "the table has ~40 rows"}}}
	}
	planResp := &apitypes.PlanResponse{
		DatabaseType: storage.DatabaseTypeMySQL,
		Changes:      []*apitypes.SchemaChangeResponse{change("app_1", "flags"), change("app_2", "flags"), change("app_3", "flags"), change("app_4", "audits")},
	}

	assert.Equal(t, []templates.DirectChangeData{
		{Namespace: "app_1", Table: "flags", Reason: "the table has ~40 rows", Namespaces: []string{"app_1", "app_2", "app_3"}, TotalNamespaces: 4, NamespaceNoun: presentation.SchemaNoun},
		{Namespace: "app_4", Table: "audits", Reason: "the table has ~40 rows", Namespaces: []string{"app_4"}, TotalNamespaces: 4, NamespaceNoun: presentation.SchemaNoun},
	}, planDirectChanges(planResp))
}

// A rollback whose stored plan removes a vindex is refused without
// --allow-unsafe: the refusal names the VSchema change the stored plan's own
// unsafe gate reports, once, under its namespace.
func TestRollbackPlanUnsafeChangesNamesVSchemaRemoval(t *testing.T) {
	plan := &storage.Plan{
		PlanIdentifier: "rollback-plan-vschema",
		Database:       "payments",
		DatabaseType:   storage.DatabaseTypeVitess,
		Namespaces: map[string]*storage.NamespacePlanData{
			"payments": {
				Artifacts: map[string]string{storage.VSchemaArtifactName: `{"sharded": true}`},
				Metadata: map[string]string{
					storage.PlanMetadataVSchemaChanged:   "true",
					storage.PlanMetadataVSchemaDeletions: `[{"kind":"vindex","name":"email_idx","reason":"removing vindex email_idx changes query routing"}]`,
				},
			},
		},
	}

	unsafe := rollbackPlanUnsafeChanges(plan)
	require.Len(t, unsafe, 1)
	assert.Equal(t, "payments/vschema.json", unsafe[0].Table)
	assert.Equal(t, "payments", unsafe[0].VSchemaNamespace)
	assert.Equal(t, "removing vindex email_idx changes query routing", unsafe[0].Reason)
}

// prOwnedRollbackLock returns a lock held by the PR that issues the
// rollback-confirm command in these tests.
func prOwnedRollbackLock() *storage.Lock {
	return &storage.Lock{
		DatabaseName:  "orders",
		DatabaseType:  storage.DatabaseTypeMySQL,
		Owner:         "octocat/hello-world#1",
		Repository:    "octocat/hello-world",
		PullRequest:   1,
		PendingPlanID: rollbackPendingPlanID("rollback-plan-noop"),
	}
}

// TestHandleRollbackConfirmAlreadyRolledBackReleasesLock verifies the
// rollback-confirm no-op path: when the database already matches the original
// schema, the PR's database lock is released and the comment tells the
// operator the lock is gone.
func TestHandleRollbackConfirmAlreadyRolledBackReleasesLock(t *testing.T) {
	locks := &actorAuthLockStore{locks: []*storage.Lock{prOwnedRollbackLock()}}
	h, comments := newRollbackConfirmNoopHandler(t, locks, testLogger())

	_, _ = h.rollbackConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", 12345, "hubot", CommandResult{Action: action.RollbackConfirm})

	body := requireComment(t, comments, "already-rolled-back comment")
	assert.Contains(t, body, "Already Rolled Back")
	assert.Contains(t, body, "`orders`")
	assert.Contains(t, body, "Lock released")
	assert.NotContains(t, body, "failed to release")
	assert.Equal(t, []string{rollbackPendingPlanID("rollback-plan-noop")}, locks.releasedIfPending,
		"the release must be conditioned on the pinned rollback plan so a superseding same-owner intent stays intact")
}

// TestHandleRollbackConfirmAlreadyRolledBackLockReleaseFails verifies that
// when the rollback-confirm no-op path cannot release the database lock, the
// failure is logged with triage identifiers and the comment tells the
// operator the lock is still held and how to clear it, instead of claiming
// the lock was released.
func TestHandleRollbackConfirmAlreadyRolledBackLockReleaseFails(t *testing.T) {
	locks := &actorAuthLockStore{
		locks:      []*storage.Lock{prOwnedRollbackLock()},
		releaseErr: errors.New("storage unavailable"),
	}
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, nil))
	h, comments := newRollbackConfirmNoopHandler(t, locks, logger)

	_, _ = h.rollbackConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", 12345, "hubot", CommandResult{Action: action.RollbackConfirm})

	body := requireComment(t, comments, "already-rolled-back lock-held comment")
	assert.Contains(t, body, "Already Rolled Back")
	assert.Contains(t, body, "failed to release the lock held by `octocat/hello-world#1`")
	assert.Contains(t, body, "Applies on this database will be blocked until the lock is released")
	assert.Contains(t, body, "schemabot unlock")
	assert.Contains(t, body, "schemabot unlock -d orders --force")
	assert.NotContains(t, body, "Lock released")
	assert.Empty(t, locks.releasedIfPending, "failed release must not be recorded as released")

	logs := logBuf.String()
	assert.Contains(t, logs, "failed to release the database lock")
	assert.Contains(t, logs, "octocat/hello-world")
	assert.Contains(t, logs, "database=orders")
	assert.Contains(t, logs, "environment=staging")
	assert.Contains(t, logs, "lock_owner=octocat/hello-world#1")
	assert.Contains(t, logs, "storage unavailable")
}

func TestWebhookApplyDispatch(t *testing.T) {
	h, _, _ := newTestHandler(t)

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot apply -e staging",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "apply started")
}

// A rollback plan comment carries the stored rollback plan's identifier, so
// reversal DDL cut to fit the comment names the command that prints the
// rollback plan in full rather than the schema files, which hold the desired
// schema and not the statements that reverse it.
func TestRollbackPlanCommentData_CarriesPlanID(t *testing.T) {
	apply := &storage.Apply{
		ApplyIdentifier: "apply_5d2e8a",
		Database:        "orders",
		Environment:     "production",
		DatabaseType:    "mysql",
	}
	columns := make([]string, 4000)
	for i := range columns {
		columns[i] = "DROP COLUMN `note_" + strings.Repeat("x", 8) + "`"
	}
	planResp := &apitypes.PlanResponse{
		PlanID: "plan_rb_7c41f9",
		Changes: []*apitypes.SchemaChangeResponse{{
			Namespace: "orders",
			TableChanges: []*apitypes.TableChangeResponse{{
				TableName:  "orders",
				DDL:        "ALTER TABLE `orders` " + strings.Join(columns, ", "),
				ChangeType: "alter",
			}},
		}},
	}

	data := (&Handler{}).rollbackPlanCommentData(apply, planResp, "testuser")
	assert.Equal(t, "plan_rb_7c41f9", data.PlanID)

	// The body holds the whole cut statement, so the markers are checked by
	// presence rather than dumped on failure.
	body := templates.RenderRollbackPlanComment(data)
	assert.True(t, strings.Contains(body, "the full plan is available from the CLI with `schemabot list-plans -e production plan_rb_7c41f9`."),
		"cut rollback DDL names the stored rollback plan")
	assert.False(t, strings.Contains(body, "the desired schema is in this PR's schema files"),
		"cut rollback DDL does not point at the schema files")
}
