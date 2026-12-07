package webhook

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"

	gh "github.com/google/go-github/v86/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	grpccodes "google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
	"github.com/block/schemabot/pkg/webhook/action"
)

// rollbackCommandCore returns a durability disposition (retry, err) that a
// future durable issue_comment driver consumes. The synchronous goSafe wrapper
// discards it, so these tests pin the contract directly on the core.

// rollbackTestStorage serves the stores the rollback command core touches:
// applies for the source lookup, plans and tasks for the source-apply
// guardrails, and locks for acquisition.
type rollbackTestStorage struct {
	emptyStorage
	applies storage.ApplyStore
	plans   storage.PlanStore
	tasks   storage.TaskStore
	locks   storage.LockStore
	// operations are the source apply's operation rows.
	operations []*storage.ApplyOperation
}

func (s *rollbackTestStorage) Applies() storage.ApplyStore { return s.applies }
func (s *rollbackTestStorage) Plans() storage.PlanStore    { return s.plans }
func (s *rollbackTestStorage) Tasks() storage.TaskStore    { return s.tasks }
func (s *rollbackTestStorage) Locks() storage.LockStore    { return s.locks }

// ApplyOperations serves the source apply's operation rows; with none set, it
// is an apply that rolls back on the one target its plan was made against.
func (s *rollbackTestStorage) ApplyOperations() storage.ApplyOperationStore {
	return rollbackTestOperationStore{operations: s.operations}
}

type rollbackTestOperationStore struct {
	storage.ApplyOperationStore
	operations []*storage.ApplyOperation
}

func (s rollbackTestOperationStore) ListByApply(context.Context, int64) ([]*storage.ApplyOperation, error) {
	return s.operations, nil
}

type rollbackTestApplyStore struct {
	storage.ApplyStore
	apply *storage.Apply
	err   error
}

func (s *rollbackTestApplyStore) GetByApplyIdentifier(_ context.Context, _ string) (*storage.Apply, error) {
	return s.apply, s.err
}

// GetByDatabase serves the lock-conflict comment's running-apply lookup with
// the one apply this store holds.
func (s *rollbackTestApplyStore) GetByDatabase(_ context.Context, _, _, _ string) ([]*storage.Apply, error) {
	if s.err != nil {
		return nil, s.err
	}
	if s.apply == nil {
		return nil, nil
	}
	return []*storage.Apply{s.apply}, nil
}

type rollbackTestPlanStore struct {
	storage.PlanStore
	plan *storage.Plan
	err  error
}

func (s *rollbackTestPlanStore) GetByID(_ context.Context, _ int64) (*storage.Plan, error) {
	return s.plan, s.err
}

// List answers the lookup of the source plan's review round. The source apply
// ran one plan on its one target, so its round stored no member plans.
func (s *rollbackTestPlanStore) List(context.Context, storage.ListPlansOptions) ([]*storage.Plan, error) {
	return nil, nil
}

type rollbackTestTaskStore struct {
	storage.TaskStore
	tasks []*storage.Task
	err   error
}

func (s *rollbackTestTaskStore) GetByDatabase(_ context.Context, _ string) ([]*storage.Task, error) {
	return s.tasks, s.err
}

// rollbackVanishingApplyStore serves the apply on the first lookup and nil on
// every later one, modeling an apply deleted between the command's own lookup
// and the source-apply validation's re-read.
type rollbackVanishingApplyStore struct {
	storage.ApplyStore
	apply *storage.Apply
	calls int
}

func (s *rollbackVanishingApplyStore) GetByApplyIdentifier(_ context.Context, _ string) (*storage.Apply, error) {
	s.calls++
	if s.calls == 1 {
		return s.apply, nil
	}
	return nil, nil
}

// rollbackFlakyPlanStore serves the plan for the first failAfter reads and
// fails afterwards, reaching the validation sites that re-read the plan later
// in the command.
type rollbackFlakyPlanStore struct {
	storage.PlanStore
	plan      *storage.Plan
	failAfter int
	calls     int
}

func (s *rollbackFlakyPlanStore) GetByID(_ context.Context, _ int64) (*storage.Plan, error) {
	s.calls++
	if s.calls > s.failAfter {
		return nil, errors.New("storage read failed")
	}
	return s.plan, nil
}

// rollbackCancelingPlanStore serves the plan on the first read and cancels the
// command's parent context before failing later reads, modeling a command
// whose own context has already expired by the time a post-lock failure needs
// the acquired lock released.
type rollbackCancelingPlanStore struct {
	storage.PlanStore
	plan   *storage.Plan
	cancel context.CancelFunc
	calls  int
}

func (s *rollbackCancelingPlanStore) GetByID(_ context.Context, _ int64) (*storage.Plan, error) {
	s.calls++
	if s.calls == 1 {
		return s.plan, nil
	}
	s.cancel()
	return nil, errors.New("storage read failed")
}

// rollbackShrinkingTaskStore serves the tasks on the first read and an empty
// set afterwards, modeling a concurrent apply changing which schema change the
// rollback planner would select between validation and revalidation.
type rollbackShrinkingTaskStore struct {
	storage.TaskStore
	tasks []*storage.Task
	calls int
}

func (s *rollbackShrinkingTaskStore) GetByDatabase(_ context.Context, _ string) ([]*storage.Task, error) {
	s.calls++
	if s.calls == 1 {
		return s.tasks, nil
	}
	return nil, nil
}

type rollbackTestLockStore struct {
	storage.LockStore
	lock       *storage.Lock
	getErr     error
	acquireErr error
	releaseErr error

	acquireCalls int
	releaseCalls int
	// released is set by ReleaseIfPendingPlanID and read from the fake GitHub server's
	// goroutine, which checks whether the lock was released before a GitHub
	// read.
	released atomic.Bool
	// releaseCtxErr snapshots the release context's cancellation state at
	// call time, proving the release ran detached from an already-cancelled
	// command context.
	releaseCtxErr error
}

func (s *rollbackTestLockStore) Get(_ context.Context, _, _ string) (*storage.Lock, error) {
	return s.lock, s.getErr
}

func (s *rollbackTestLockStore) Acquire(_ context.Context, _ *storage.Lock) error {
	s.acquireCalls++
	return s.acquireErr
}

func (s *rollbackTestLockStore) AcquireIfPendingPlanID(_ context.Context, _ *storage.Lock, _ string) error {
	s.acquireCalls++
	return s.acquireErr
}

func (s *rollbackTestLockStore) ReleaseIfPendingPlanID(ctx context.Context, _, _, _, _ string) (bool, error) {
	s.releaseCalls++
	s.released.Store(true)
	s.releaseCtxErr = ctx.Err()
	return s.releaseErr == nil, s.releaseErr
}

// completedSourceApply is a rollback source apply that passes every guardrail:
// completed, in the requested environment, and scoped to the requesting PR.
func completedSourceApply() *storage.Apply {
	return &storage.Apply{
		ID:              7,
		ApplyIdentifier: "apply-123",
		PlanID:          10,
		Database:        "orders",
		DatabaseType:    storage.DatabaseTypeMySQL,
		Environment:     "staging",
		Repository:      "octocat/hello-world",
		PullRequest:     1,
		State:           state.Apply.Completed,
	}
}

// capturedSourcePlan is the source apply's plan with an original-files capture,
// the artifact a rollback plan is generated from.
func capturedSourcePlan() *storage.Plan {
	return &storage.Plan{
		ID:             10,
		PlanIdentifier: "plan-source",
		Namespaces: map[string]*storage.NamespacePlanData{
			"default": {
				OriginalFilesCaptured: true,
				Tables: []storage.TableChange{{
					Namespace: "default", Table: "users", Operation: "alter",
					DDL: "ALTER TABLE `users` ADD INDEX `idx_email` (`email`)",
				}},
			},
		},
	}
}

// latestCompletedSourceTask makes the source apply the schema change the
// rollback planner would select for its database and environment.
func latestCompletedSourceTask() *storage.Task {
	return &storage.Task{
		ApplyID:      7,
		PlanID:       10,
		DatabaseType: storage.DatabaseTypeMySQL,
		Environment:  "staging",
		State:        state.Task.Completed,
	}
}

// validRollbackStorage returns storage where every source-apply guardrail
// passes and no lock is held, positioned just before plan generation.
func validRollbackStorage(locks storage.LockStore) *rollbackTestStorage {
	return &rollbackTestStorage{
		applies: &rollbackTestApplyStore{apply: completedSourceApply()},
		plans:   &rollbackTestPlanStore{plan: capturedSourcePlan()},
		tasks:   &rollbackTestTaskStore{tasks: []*storage.Task{latestCompletedSourceTask()}},
		locks:   locks,
	}
}

func rollbackCommand() CommandResult {
	return CommandResult{Action: action.Rollback, ApplyID: "apply-123", Environment: "staging"}
}

// rollbackPlanTernClient is a Tern client whose Plan call fails, standing in
// for the remote engine's answer during rollback plan generation.
type rollbackPlanTernClient struct {
	tern.Client
	planErr  error
	planResp *ternv1.PlanResponse
}

func (c *rollbackPlanTernClient) Plan(context.Context, *ternv1.PlanRequest) (*ternv1.PlanResponse, error) {
	return c.planResp, c.planErr
}

// PlanDiff answers the rollback's diff with the same changes as its plan, as
// an engine plans one request the same way through either call.
func (c *rollbackPlanTernClient) PlanDiff(context.Context, *ternv1.PlanRequest) (*ternv1.PlanDiffResponse, error) {
	if c.planErr != nil {
		return nil, c.planErr
	}
	return &ternv1.PlanDiffResponse{Changes: c.planResp.GetChanges(), Shards: c.planResp.GetShards()}, nil
}

func (c *rollbackPlanTernClient) IsRemote() bool { return true }

func (c *rollbackPlanTernClient) Endpoint() string { return "test-endpoint" }

// remotePlanRollbackStorage returns storage where every guardrail passes and
// the stored plan carries the routing metadata needed to reach the remote
// Plan RPC, positioned exactly at the engine's answer.
func remotePlanRollbackStorage(locks storage.LockStore) *rollbackTestStorage {
	apply := completedSourceApply()
	apply.Deployment = "tenant-a"
	plan := capturedSourcePlan()
	plan.Database = apply.Database
	plan.DatabaseType = apply.DatabaseType
	plan.Environment = apply.Environment
	plan.Target = "orders-staging"
	return &rollbackTestStorage{
		applies: &rollbackTestApplyStore{apply: apply},
		plans:   &rollbackTestPlanStore{plan: plan},
		tasks:   &rollbackTestTaskStore{tasks: []*storage.Task{latestCompletedSourceTask()}},
		locks:   locks,
	}
}

// A GitHub App resolution failure is deterministic per deployment config —
// the same repo resolves to the same missing App on every attempt — so the
// core must report it as terminal rather than re-driving a delivery that can
// only fail until an operator fixes the config. No PR comment could be posted
// without a client, so the core also returns the error: the delivery is
// recorded as failed (its only triage trail) rather than completed.
func TestRollbackCommandCoreAppResolutionFailureIsTerminal(t *testing.T) {
	st := &rollbackTestStorage{applies: &rollbackTestApplyStore{apply: completedSourceApply()}}
	h := actorAuthClientSetTestHandler(t, st, ghclient.NewSingleClientSet("unrelated-app", &fakeClientFactory{}))

	retry, err := h.rollbackCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "testuser", rollbackCommand())

	require.Error(t, err)
	assert.ErrorIs(t, err, errGitHubAppResolution)
	assert.False(t, retry, "a deterministic GitHub App resolution failure must not be re-driven; recovery is fixing the deployment config")
}

// The authorization client is created per delivery, so a transient
// client-creation failure (an installation token fetch, for example) may
// clear on a later attempt: the core must report it as retryable with a
// non-nil error.
func TestRollbackCommandCoreAuthorizationClientTransientFailureIsRetryable(t *testing.T) {
	st := &rollbackTestStorage{applies: &rollbackTestApplyStore{apply: completedSourceApply()}}
	h := actorAuthClientSetTestHandler(t, st, ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{
		forInstallationErr: errors.New("installation token unavailable"),
	}))

	retry, err := h.rollbackCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "testuser", rollbackCommand())

	require.Error(t, err)
	assert.NotErrorIs(t, err, errGitHubAppResolution)
	assert.True(t, retry, "a transient authorization client-creation failure must stay retryable for a durable driver")
}

// Transient infrastructure failures — the source-apply lookup, a storage read
// inside the source guardrails, the lock status read, lock acquisition, or an
// unevaluable authorization gate — are failures the same delivery could clear
// on a later attempt, so the core must report them as retryable with a non-nil
// error.
func TestRollbackCommandCoreTransientFailuresAreRetryable(t *testing.T) {
	t.Run("apply lookup failure is retryable", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		comments := recordComments(t, mux)
		st := &rollbackTestStorage{
			applies: &rollbackTestApplyStore{err: errors.New("storage read failed")},
		}
		h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))

		retry, err := h.rollbackCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "testuser", rollbackCommand())

		require.Error(t, err)
		assert.True(t, retry, "a transient apply lookup failure must stay retryable for a durable driver")
		body := requireComment(t, comments, "apply lookup failure comment")
		assert.Contains(t, body, "SchemaBot could not look up the apply to roll back, so the rollback did not start. "+rollbackRetryAdvice)
		assert.NotContains(t, body, "storage read failed")
	})

	// The source-apply guardrails read the plan from storage; a failed read is
	// not a verdict on the rollback, so the delivery stays retryable.
	t.Run("source plan read failure is retryable", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		comments := recordComments(t, mux)
		st := &rollbackTestStorage{
			applies: &rollbackTestApplyStore{apply: completedSourceApply()},
			plans:   &rollbackTestPlanStore{err: errors.New("storage read failed")},
			tasks:   &rollbackTestTaskStore{},
		}
		h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))

		retry, err := h.rollbackCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "testuser", rollbackCommand())

		require.Error(t, err)
		assert.True(t, retry, "an internal source validation failure must stay retryable, not become the command's answer")
		body := requireComment(t, comments, "source validation failure comment")
		assert.Contains(t, body, "SchemaBot could not check that the apply can be rolled back, so the rollback did not start.")
		assert.NotContains(t, body, "load source plan")
		assert.NotContains(t, body, "storage read failed")
	})

	t.Run("rollback plan source read failure is retryable", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		comments := recordComments(t, mux)
		lockStore := &rollbackTestLockStore{}
		st := &rollbackTestStorage{
			applies: &rollbackTestApplyStore{apply: completedSourceApply()},
			plans:   &rollbackFlakyPlanStore{plan: capturedSourcePlan(), failAfter: 2},
			tasks:   &rollbackTestTaskStore{tasks: []*storage.Task{latestCompletedSourceTask()}},
			locks:   lockStore,
		}
		h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))

		retry, err := h.rollbackCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "testuser", rollbackCommand())

		require.Error(t, err)
		assert.True(t, retry, "a failed plan storage read must stay retryable")
		assert.Equal(t, 1, lockStore.releaseCalls)
		body := requireComment(t, comments, "rollback plan read failure comment")
		assert.Contains(t, body, "SchemaBot could not create the rollback plan for `orders` in `staging`, so the rollback did not start. "+rollbackRetryAdvice)
		assert.NotContains(t, body, "get rollback source plan")
		assert.NotContains(t, body, "storage read failed")
	})

	// The source apply is revalidated after lock acquisition; an internal
	// failure there is not a verdict on the rollback either, so the lock is
	// released and the delivery stays retryable.
	t.Run("internal revalidation failure after lock acquisition is retryable", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		comments := recordComments(t, mux)
		lockStore := &rollbackTestLockStore{}
		st := &rollbackTestStorage{
			applies: &rollbackTestApplyStore{apply: completedSourceApply()},
			plans:   &rollbackFlakyPlanStore{plan: capturedSourcePlan(), failAfter: 1},
			tasks:   &rollbackTestTaskStore{tasks: []*storage.Task{latestCompletedSourceTask()}},
			locks:   lockStore,
		}
		h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))

		retry, err := h.rollbackCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "testuser", rollbackCommand())

		require.Error(t, err)
		assert.True(t, retry, "an internal revalidation failure must stay retryable, not become the command's answer")
		assert.Equal(t, 1, lockStore.releaseCalls, "the command-acquired lock must be released so a re-drive can start over")
		body := requireComment(t, comments, "revalidation failure comment")
		assert.Contains(t, body, "SchemaBot could not check that the apply can be rolled back, so the rollback did not start. "+rollbackRetryAdvice)
		assert.NotContains(t, body, "load source plan")
		assert.NotContains(t, body, "storage read failed")
	})

	// The lock release after a post-lock failure must run even when the
	// command's own context has already been cancelled — the common retryable
	// case is an expired deadline — so a re-drive is not blocked by a lock the
	// failed attempt could not release.
	t.Run("lock release after a post-lock failure survives command cancellation", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		recordComments(t, mux)
		parent, cancel := context.WithCancel(t.Context())
		defer cancel()
		lockStore := &rollbackTestLockStore{}
		st := &rollbackTestStorage{
			applies: &rollbackTestApplyStore{apply: completedSourceApply()},
			plans:   &rollbackCancelingPlanStore{plan: capturedSourcePlan(), cancel: cancel},
			tasks:   &rollbackTestTaskStore{tasks: []*storage.Task{latestCompletedSourceTask()}},
			locks:   lockStore,
		}
		h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))

		retry, err := h.rollbackCommandCore(parent, "octocat/hello-world", 1, 12345, "testuser", rollbackCommand())

		require.Error(t, err)
		assert.True(t, retry, "an internal revalidation failure must stay retryable")
		require.Equal(t, 1, lockStore.releaseCalls, "the command-acquired lock must be released so a re-drive can start over")
		assert.NoError(t, lockStore.releaseCtxErr, "the release must run detached from the cancelled command context")
	})

	// A release that did not happen must not be asserted by the retryable
	// disposition: the failure joins the returned error so the durable
	// driver's record shows the database is still locked.
	t.Run("failed lock release joins the retryable revalidation error", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		recordComments(t, mux)
		lockStore := &rollbackTestLockStore{releaseErr: errors.New("storage write failed")}
		st := &rollbackTestStorage{
			applies: &rollbackTestApplyStore{apply: completedSourceApply()},
			plans:   &rollbackFlakyPlanStore{plan: capturedSourcePlan(), failAfter: 1},
			tasks:   &rollbackTestTaskStore{tasks: []*storage.Task{latestCompletedSourceTask()}},
			locks:   lockStore,
		}
		h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))

		retry, err := h.rollbackCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "testuser", rollbackCommand())

		require.Error(t, err)
		assert.True(t, retry, "a failed release must not change the retryable disposition")
		assert.Contains(t, err.Error(), "release rollback lock", "the failed release must be visible in the returned error")
	})

	t.Run("lock status read failure is retryable", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		comments := recordComments(t, mux)
		lockStore := &rollbackTestLockStore{getErr: errors.New("storage read failed")}
		st := validRollbackStorage(lockStore)
		h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))

		retry, err := h.rollbackCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "testuser", rollbackCommand())

		require.Error(t, err)
		assert.True(t, retry, "an unknown lock state must be retried, not treated as the command's answer")
		assert.Zero(t, lockStore.acquireCalls, "no lock may be acquired while lock state is unknown")
		body := requireComment(t, comments, "lock read failure comment")
		assert.Contains(t, body, "SchemaBot could not check the lock for `orders`, so the rollback did not start. "+rollbackRetryAdvice)
		assert.NotContains(t, body, "storage read failed")
	})

	t.Run("lock acquire failure is retryable", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		comments := recordComments(t, mux)
		lockStore := &rollbackTestLockStore{acquireErr: errors.New("storage write failed")}
		st := validRollbackStorage(lockStore)
		h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))

		retry, err := h.rollbackCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "testuser", rollbackCommand())

		require.Error(t, err)
		assert.True(t, retry, "a failed lock acquisition must stay retryable so a re-drive can acquire it")
		body := requireComment(t, comments, "lock acquire failure comment")
		assert.Contains(t, body, "SchemaBot could not take the lock for `orders`, so the rollback did not start. "+rollbackRetryAdvice)
		assert.NotContains(t, body, "storage write failed")
	})

	// A gate that could not evaluate its inputs fails closed for this delivery
	// but is not the command's answer: the same delivery may authorize cleanly
	// once the membership read succeeds.
	t.Run("authorization evaluation failure is retryable", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		comments := recordComments(t, mux)
		handleTeamMembers(t, mux, "octocat", "schema-admins", http.StatusForbidden)
		lockStore := &rollbackTestLockStore{}
		st := validRollbackStorage(lockStore)
		cfg := actorAuthTestConfig(true, func(cfg *api.ServerConfig) {
			cfg.PRCommandAuthorization.AdminTeams = []string{"octocat/schema-admins"}
		})
		h := actorAuthStorageTestHandler(cfg, st, ghclient.NewInstallationClient(client, testLogger()))

		retry, err := h.rollbackCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "mona", rollbackCommand())

		require.Error(t, err)
		assert.True(t, retry, "an unevaluable authorization gate fails closed for this delivery but stays retryable")
		assert.Zero(t, lockStore.acquireCalls, "no lock may be acquired while authorization is unknown")
		body := requireComment(t, comments, "authorization failure comment")
		assert.Contains(t, body, "SchemaBot Authorization Check Failed")
	})

	// An unreachable remote deployment is a transport condition, not the
	// engine's answer: the same rollback plan request is safe to re-send once
	// the deployment is reachable, so the delivery stays retryable.
	t.Run("remote plan unavailability is retryable", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		comments := recordComments(t, mux)
		lockStore := &rollbackTestLockStore{}
		st := remotePlanRollbackStorage(lockStore)
		h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))
		h.service.RegisterTernClient("tenant-a", "staging",
			&rollbackPlanTernClient{planErr: grpcstatus.Error(grpccodes.Unavailable, "connection refused")})

		retry, err := h.rollbackCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "testuser", rollbackCommand())

		require.Error(t, err)
		assert.True(t, retry, "remote unavailability during plan generation must stay retryable")
		assert.Equal(t, 1, lockStore.releaseCalls, "the command-acquired lock must be released so a re-drive can start over")
		body := requireComment(t, comments, "plan unavailability comment")
		assert.Contains(t, body, "SchemaBot could not reach the remote deployment `tenant-a` for target `orders-staging`, so the rollback did not start. "+
			"Run the command again once that deployment is healthy; if it fails again, the SchemaBot server logs have the cause.")
		assert.NotContains(t, body, "connection refused")
		assert.NotContains(t, body, "Raw error")
	})
}

// Under the durable driver a retryable exit posts nothing: the driver re-drives
// the command and posts the one terminal answer itself if every attempt fails,
// so a comment from each attempt would repeat on the PR. Every retryable site
// that posts a comment under synchronous handling is covered here.
func TestRollbackCommandCoreWithholdsRetryableCommentsUnderDurableDriver(t *testing.T) {
	sourceApply := func() *rollbackTestApplyStore { return &rollbackTestApplyStore{apply: completedSourceApply()} }
	sourceTasks := func() *rollbackTestTaskStore {
		return &rollbackTestTaskStore{tasks: []*storage.Task{latestCompletedSourceTask()}}
	}
	unavailable := func() tern.Client {
		return &rollbackPlanTernClient{planErr: grpcstatus.Error(grpccodes.Unavailable, "connection refused")}
	}
	tests := []struct {
		name    string
		storage func() storage.Storage
		// tern serves the source apply's remote deployment; nil keeps the
		// plan local.
		tern func() tern.Client
	}{
		{name: "storage not configured", storage: func() storage.Storage { return nil }},
		{name: "apply store not configured", storage: func() storage.Storage { return &rollbackTestStorage{} }},
		{name: "apply lookup failure", storage: func() storage.Storage {
			return &rollbackTestStorage{applies: &rollbackTestApplyStore{err: errors.New("storage read failed")}}
		}},
		{name: "source plan read failure", storage: func() storage.Storage {
			return &rollbackTestStorage{applies: sourceApply(), plans: &rollbackTestPlanStore{err: errors.New("storage read failed")}, tasks: &rollbackTestTaskStore{}}
		}},
		{name: "lock store not configured", storage: func() storage.Storage { return validRollbackStorage(nil) }},
		{name: "revalidation failure after lock acquisition", storage: func() storage.Storage {
			return &rollbackTestStorage{applies: sourceApply(), plans: &rollbackFlakyPlanStore{plan: capturedSourcePlan(), failAfter: 1}, tasks: sourceTasks(), locks: &rollbackTestLockStore{}}
		}},
		{name: "rollback plan source read failure", storage: func() storage.Storage {
			return &rollbackTestStorage{applies: sourceApply(), plans: &rollbackFlakyPlanStore{plan: capturedSourcePlan(), failAfter: 2}, tasks: sourceTasks(), locks: &rollbackTestLockStore{}}
		}},
		{name: "lock status read failure", storage: func() storage.Storage {
			return validRollbackStorage(&rollbackTestLockStore{getErr: errors.New("storage read failed")})
		}},
		{name: "lock acquire failure", storage: func() storage.Storage {
			return validRollbackStorage(&rollbackTestLockStore{acquireErr: errors.New("storage write failed")})
		}},
		{name: "remote plan unavailability", tern: unavailable, storage: func() storage.Storage {
			return remotePlanRollbackStorage(&rollbackTestLockStore{})
		}},
		{name: "plan pin failure", tern: rollbackPlanWithOneChange, storage: func() storage.Storage {
			st := remotePlanRollbackStorage(&pinFailsLockStore{rollbackTestLockStore: &rollbackTestLockStore{}})
			st.plans = &planStoringPlanStore{rollbackTestPlanStore: st.plans.(*rollbackTestPlanStore)}
			return st
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, mux := setupGitHubServer(t)
			comments := recordComments(t, mux)
			h := unlockTestHandler(t, tt.storage(), ghclient.NewInstallationClient(client, testLogger()))
			if tt.tern != nil {
				h.service.RegisterTernClient("tenant-a", "staging", tt.tern())
			}
			command := rollbackCommand()
			command.SuppressRetryComments = true

			retry, err := h.rollbackCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "testuser", command)

			require.Error(t, err)
			assert.True(t, retry, "the exit must stay retryable for the durable driver")
			assert.Empty(t, comments, "a retryable exit under the durable driver must not post a comment")
		})
	}
}

// pinFailsLockStore takes the command's lock and fails the conditional
// acquire that pins the rollback plan with a transient storage error.
type pinFailsLockStore struct {
	*rollbackTestLockStore
}

func (s *pinFailsLockStore) AcquireIfPendingPlanID(ctx context.Context, lock *storage.Lock, observed string) error {
	if err := s.rollbackTestLockStore.AcquireIfPendingPlanID(ctx, lock, observed); err != nil {
		return err
	}
	return errors.New("storage write failed")
}

// rollbackPlanWithOneChange is a remote deployment that returns a rollback
// plan dropping one index, so the command reaches the pin.
func rollbackPlanWithOneChange() tern.Client {
	return &rollbackPlanTernClient{planResp: &ternv1.PlanResponse{
		PlanId: "plan-rollback",
		Changes: []*ternv1.SchemaChange{{
			Namespace: "default",
			TableChanges: []*ternv1.TableChange{{
				Namespace:  "default",
				TableName:  "users",
				Ddl:        "ALTER TABLE `users` DROP INDEX `idx_email`",
				ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER,
			}},
		}},
	}}
}

// Terminal outcomes are the command's answer — a missing apply ID, an apply
// that does not exist, an environment another instance owns, a deterministic
// guardrail rejection, a lock held by another PR, or an authorization block on
// the merits — so the core reports them as (retry=false, err=nil): a durable
// driver must not re-drive them.
func TestRollbackCommandCoreTerminalDispositions(t *testing.T) {
	// No apply ID can never resolve on a re-drive: the posted usage hint is
	// the command's answer.
	t.Run("missing apply ID is terminal", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		comments := recordComments(t, mux)
		st := &rollbackTestStorage{}
		h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))

		retry, err := h.rollbackCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "testuser",
			CommandResult{Action: action.Rollback, Environment: "staging"})

		require.NoError(t, err)
		assert.False(t, retry, "a missing apply ID is a deterministic usage error the same delivery always reproduces")
		body := requireComment(t, comments, "missing apply ID comment")
		assert.Contains(t, body, "Missing Apply ID")
	})

	t.Run("apply not found is terminal", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		comments := recordComments(t, mux)
		st := &rollbackTestStorage{applies: &rollbackTestApplyStore{}}
		h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))

		retry, err := h.rollbackCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "testuser", rollbackCommand())

		require.NoError(t, err)
		assert.False(t, retry, "an apply that does not exist is the command's answer; a re-drive cannot conjure it")
		body := requireComment(t, comments, "apply not found comment")
		assert.Contains(t, body, "Apply Not Found")
		assert.Contains(t, body, "apply-123")
	})

	// The source-apply validation re-reads the apply; one that vanished between
	// the command's own lookup and the validation gets the same not-found
	// answer on every re-drive.
	t.Run("apply vanished before validation is terminal", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		comments := recordComments(t, mux)
		st := &rollbackTestStorage{
			applies: &rollbackVanishingApplyStore{apply: completedSourceApply()},
			plans:   &rollbackTestPlanStore{plan: capturedSourcePlan()},
			tasks:   &rollbackTestTaskStore{tasks: []*storage.Task{latestCompletedSourceTask()}},
		}
		h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))

		retry, err := h.rollbackCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "testuser", rollbackCommand())

		require.NoError(t, err)
		assert.False(t, retry, "a not-found validation answer is the command's answer; a re-drive cannot conjure the apply")
		body := requireComment(t, comments, "apply not found comment")
		assert.Contains(t, body, "Apply Not Found")
		assert.Contains(t, body, "apply-123")
	})

	// On an aggregate repo an unscoped rollback fans out to every deployment,
	// but the apply lives in exactly one tenant's storage; a deployment that
	// doesn't have it stays silent so only the owning deployment answers — a
	// deliberate silent no-op, not a failure.
	t.Run("unowned unscoped fan-out is terminal and silent", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		comments := recordComments(t, mux)
		st := &rollbackTestStorage{applies: &rollbackTestApplyStore{}}
		h := actorAuthStorageTestHandler(aggregateLeaderConfig(), st, ghclient.NewInstallationClient(client, testLogger()))

		retry, err := h.rollbackCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "testuser", rollbackCommand())

		require.NoError(t, err)
		assert.False(t, retry, "a non-owning fan-out skip is the command's terminal answer, not a retryable failure")
		assert.Empty(t, comments, "the terminal skip must stay silent")
	})

	// Another instance owns the apply's environment; that instance answers, so
	// this one must stay silent and never re-drive.
	t.Run("non-allowed environment is terminal and silent", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		comments := recordComments(t, mux)
		st := &rollbackTestStorage{applies: &rollbackTestApplyStore{apply: completedSourceApply()}}
		cfg := &api.ServerConfig{AllowedEnvironments: []string{"production"}}
		h := actorAuthStorageTestHandler(cfg, st, ghclient.NewInstallationClient(client, testLogger()))

		retry, err := h.rollbackCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "testuser", rollbackCommand())

		require.NoError(t, err)
		assert.False(t, retry, "an environment another instance owns is terminal here; the owning instance answers")
		assert.Empty(t, comments, "a non-owning instance must stay silent")
	})

	// A source apply that is not completed deterministically fails the
	// guardrails on every re-drive: the posted rejection is the command's
	// answer.
	t.Run("guardrail rejection of an incomplete source apply is terminal", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		comments := recordComments(t, mux)
		runningApply := completedSourceApply()
		runningApply.State = state.Apply.Running
		st := &rollbackTestStorage{
			applies: &rollbackTestApplyStore{apply: runningApply},
			plans:   &rollbackTestPlanStore{},
			tasks:   &rollbackTestTaskStore{},
		}
		h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))

		retry, err := h.rollbackCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "testuser", rollbackCommand())

		require.NoError(t, err)
		assert.False(t, retry, "a deterministic guardrail rejection is the command's answer; re-driving would re-reject")
		body := requireComment(t, comments, "guardrail rejection comment")
		assert.Contains(t, body, "Rollback Not Allowed")
		assert.Contains(t, body, "rollback requires a completed apply")
	})

	t.Run("missing source plan invariant is terminal", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		comments := recordComments(t, mux)
		st := &rollbackTestStorage{
			applies: &rollbackTestApplyStore{apply: completedSourceApply()},
			plans:   &rollbackTestPlanStore{},
			tasks:   &rollbackTestTaskStore{},
		}
		h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))

		retry, err := h.rollbackCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "testuser", rollbackCommand())

		require.NoError(t, err)
		assert.False(t, retry, "missing required stored data cannot be repaired by re-driving")
		body := requireComment(t, comments, "missing source plan comment")
		assert.Contains(t, body, "source plan 10 not found")
		assert.NotContains(t, body, "Rollback Not Allowed")
	})

	// A concurrent apply can change which schema change the rollback planner
	// would select between validation and the post-lock revalidation. The
	// revalidation's guardrail rejection is deterministic for the re-driven
	// command, so the lock is released and the posted rejection is the answer.
	t.Run("guardrail rejection at post-lock revalidation is terminal", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		comments := recordComments(t, mux)
		serveRollbackGatePullRequest(mux, "open", false)
		lockStore := &rollbackTestLockStore{}
		st := &rollbackTestStorage{
			applies: &rollbackTestApplyStore{apply: completedSourceApply()},
			plans:   &rollbackTestPlanStore{plan: capturedSourcePlan()},
			tasks:   &rollbackShrinkingTaskStore{tasks: []*storage.Task{latestCompletedSourceTask()}},
			locks:   lockStore,
		}
		h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))

		retry, err := h.rollbackCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "testuser", rollbackCommand())

		require.NoError(t, err)
		assert.False(t, retry, "a deterministic revalidation rejection is the command's answer; re-driving would re-reject")
		assert.Equal(t, 1, lockStore.releaseCalls, "the command-acquired lock must be released after the rejection")
		body := requireComment(t, comments, "revalidation rejection comment")
		assert.Contains(t, body, "Rollback Not Allowed")
		assert.Contains(t, body, "No completed schema change task found")
		assert.Contains(t, body, "To undo apply-123, revert the change in the schema files of this PR", "the refusal names the next step for this open PR")
		assert.NotContains(t, body, "if it merged", "the comment names only the open PR's way to undo the apply")
	})

	// When the PR's state cannot be read for the remedy, the rejection keeps
	// the server's wording, which names the way to undo the apply for every
	// PR state. The lock is released before that read.
	t.Run("guardrail rejection keeps every remedy when the PR state is unreadable", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		comments := recordComments(t, mux)
		lockStore := &rollbackTestLockStore{}
		servePullRequestAfterGate(t, mux, func() bool { return lockStore.releaseCalls > 0 }, func(w http.ResponseWriter) {
			w.WriteHeader(http.StatusInternalServerError)
		})
		st := &rollbackTestStorage{
			applies: &rollbackTestApplyStore{apply: completedSourceApply()},
			plans:   &rollbackTestPlanStore{plan: capturedSourcePlan()},
			tasks:   &rollbackShrinkingTaskStore{tasks: []*storage.Task{latestCompletedSourceTask()}},
			locks:   lockStore,
		}
		h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))

		retry, err := h.rollbackCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "testuser", rollbackCommand())

		require.NoError(t, err)
		assert.False(t, retry)
		body := requireComment(t, comments, "revalidation rejection comment")
		assert.Contains(t, body, "To undo apply-123, apply schema files without its change: revert it in its open PR, or in a new PR if it merged")
	})

	// A failed release does not turn a deterministic rejection into a
	// retryable delivery: a re-drive would re-reject under the same lock owner
	// and skip the release anyway, so the rejection stays the answer and the
	// stuck lock is an operator unlock, surfaced through the error log.
	t.Run("failed lock release keeps a terminal rejection terminal", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		comments := recordComments(t, mux)
		lockStore := &rollbackTestLockStore{releaseErr: errors.New("storage write failed")}
		st := &rollbackTestStorage{
			applies: &rollbackTestApplyStore{apply: completedSourceApply()},
			plans:   &rollbackTestPlanStore{plan: capturedSourcePlan()},
			tasks:   &rollbackShrinkingTaskStore{tasks: []*storage.Task{latestCompletedSourceTask()}},
			locks:   lockStore,
		}
		h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))

		retry, err := h.rollbackCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "testuser", rollbackCommand())

		require.NoError(t, err)
		assert.False(t, retry, "a deterministic rejection stays the command's answer even when the release failed")
		assert.Equal(t, 1, lockStore.releaseCalls, "the release must still be attempted")
		body := requireComment(t, comments, "revalidation rejection comment")
		assert.Contains(t, body, "Rollback Not Allowed")
	})

	// A rollback plan cannot be generated for a source plan that predates
	// stored routing metadata; the posted error is the command's answer, and a
	// re-drive against the same stored plan would only re-post it.
	t.Run("deterministic plan-generation failure is terminal", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		comments := recordComments(t, mux)
		lockStore := &rollbackTestLockStore{}
		apply := completedSourceApply()
		apply.Deployment = "tenant-a"
		plan := capturedSourcePlan()
		plan.Database = apply.Database
		plan.DatabaseType = apply.DatabaseType
		plan.Environment = apply.Environment
		st := &rollbackTestStorage{
			applies: &rollbackTestApplyStore{apply: apply},
			plans:   &rollbackTestPlanStore{plan: plan},
			tasks:   &rollbackTestTaskStore{tasks: []*storage.Task{latestCompletedSourceTask()}},
			locks:   lockStore,
		}
		h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))

		retry, err := h.rollbackCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "testuser", rollbackCommand())

		require.NoError(t, err)
		assert.False(t, retry, "a deterministic plan-generation failure is the command's answer; re-driving would re-post the same error")
		assert.Equal(t, 1, lockStore.releaseCalls, "the command-acquired lock must be released after the failed plan")
		body := requireComment(t, comments, "plan-generation failure comment")
		assert.Contains(t, body, "missing server-side routing metadata")
	})

	// A stored plan whose identity fields do not match the apply it is being
	// rolled back for is corrupt cross-reference data a re-drive re-reads
	// unchanged; the posted error is the command's answer.
	t.Run("mismatched source plan is terminal", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		comments := recordComments(t, mux)
		lockStore := &rollbackTestLockStore{}
		st := validRollbackStorage(lockStore)
		h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))

		retry, err := h.rollbackCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "testuser", rollbackCommand())

		require.NoError(t, err)
		assert.False(t, retry, "a source plan that belongs to another database is a data invariant violation a re-drive re-reads unchanged")
		assert.Equal(t, 1, lockStore.releaseCalls, "the command-acquired lock must be released after the failed plan")
		body := requireComment(t, comments, "plan mismatch comment")
		assert.Contains(t, body, "belongs to")
	})

	// An apply that predates stored deployment metadata cannot be routed to
	// its engine; the stored record does not change between re-drives.
	t.Run("missing stored deployment is terminal", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		comments := recordComments(t, mux)
		lockStore := &rollbackTestLockStore{}
		apply := completedSourceApply()
		plan := capturedSourcePlan()
		plan.Database = apply.Database
		plan.DatabaseType = apply.DatabaseType
		plan.Environment = apply.Environment
		st := &rollbackTestStorage{
			applies: &rollbackTestApplyStore{apply: apply},
			plans:   &rollbackTestPlanStore{plan: plan},
			tasks:   &rollbackTestTaskStore{tasks: []*storage.Task{latestCompletedSourceTask()}},
			locks:   lockStore,
		}
		h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))

		retry, err := h.rollbackCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "testuser", rollbackCommand())

		require.NoError(t, err)
		assert.False(t, retry, "an apply without stored deployment metadata cannot be routed on any attempt")
		assert.Equal(t, 1, lockStore.releaseCalls, "the command-acquired lock must be released after the failed plan")
		body := requireComment(t, comments, "missing deployment comment")
		assert.Contains(t, body, "rollback source apply is invalid")
		assert.Contains(t, body, "missing stored deployment metadata")
	})

	// The engine's rejection of the rollback plan request is deterministic for
	// the same stored plan: re-driving would re-send the same doomed RPC, so
	// the posted error is the command's answer.
	t.Run("deterministic remote plan rejection is terminal", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		comments := recordComments(t, mux)
		lockStore := &rollbackTestLockStore{}
		st := remotePlanRollbackStorage(lockStore)
		h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))
		h.service.RegisterTernClient("tenant-a", "staging",
			&rollbackPlanTernClient{planErr: grpcstatus.Error(grpccodes.InvalidArgument, "rollback DDL rejected by engine")})

		retry, err := h.rollbackCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "testuser", rollbackCommand())

		require.NoError(t, err)
		assert.False(t, retry, "a deterministic engine rejection is the command's answer; re-driving would re-send the same doomed RPC")
		assert.Equal(t, 1, lockStore.releaseCalls, "the command-acquired lock must be released after the failed plan")
		body := requireComment(t, comments, "engine rejection comment")
		assert.Contains(t, body, "SchemaBot could not create the rollback plan for `orders` in `staging`, so the rollback did not start. "+
			"Running the command again fails the same way until the cause is fixed; the SchemaBot server logs have the cause.")
		assert.NotContains(t, body, "Run the command again")
		assert.NotContains(t, body, "rollback DDL rejected by engine")
	})

	// The apply ran across multiple targets, and rollback is not currently supported
	// for multiple targets. The refusal is the
	// command's answer, and in a PR it names the remedy the PR already holds:
	// revert its schema files and apply again.
	// The remedy is an apply of schema files without the change, and where
	// those files can be applied from depends on the PR, so the comment reads
	// its state: an open PR reverts the change itself, a merged one needs a
	// reverting PR, a closed one a PR that plans the default branch's schema
	// files. A state that cannot be read gets each state's step. The lock is
	// released before the PR state is read, so a slow GitHub read never holds
	// it for a rollback that was already refused.
	for _, tc := range []struct {
		name     string
		serve    func(mux *http.ServeMux, lockReleased func() bool, t *testing.T)
		wantText string
	}{
		{
			name: "open PR",
			serve: func(mux *http.ServeMux, released func() bool, t *testing.T) {
				servePullRequestState(t, mux, "open", false, released)
			},
			wantText: "To undo `apply-123`, revert the change in this PR's schema files and add or toggle a `# nonce` comment line",
		},
		{
			name: "merged PR",
			serve: func(mux *http.ServeMux, released func() bool, t *testing.T) {
				servePullRequestState(t, mux, "closed", true, released)
			},
			wantText: "To undo `apply-123`, open a PR that reverts the change in the schema files, then run there:",
		},
		{
			name: "closed PR",
			serve: func(mux *http.ServeMux, released func() bool, t *testing.T) {
				servePullRequestState(t, mux, "closed", false, released)
			},
			wantText: "To undo `apply-123`, open a PR that only adds or toggles a `# nonce` comment line",
		},
		{
			name: "PR state unreadable",
			serve: func(mux *http.ServeMux, released func() bool, t *testing.T) {
				servePullRequestUnreadableAfterGate(t, mux, released)
			},
			wantText: "- If it closed without merging, open a PR that only adds or toggles a `# nonce` comment line",
		},
	} {
		t.Run("rollback of an apply across multiple targets is refused with the remedy, "+tc.name, func(t *testing.T) {
			client, mux := setupGitHubServer(t)
			comments := recordComments(t, mux)
			lockStore := &rollbackTestLockStore{}
			tc.serve(mux, lockStore.released.Load, t)
			st := remotePlanRollbackStorage(lockStore)
			for i, target := range []string{"orders-staging", "orders-staging-b", "orders-staging-c", "orders-staging-d"} {
				st.operations = append(st.operations, &storage.ApplyOperation{
					ID: int64(i + 1), ApplyID: 7, Deployment: "tenant-a", Target: target,
					OperationKey: storage.TargetOperationKey(target, ""), OperationKind: storage.ApplyOperationKindWork,
				})
			}
			h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))

			retry, err := h.rollbackCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "testuser", rollbackCommand())

			require.NoError(t, err)
			assert.False(t, retry, "the refusal is deterministic for this apply; re-driving would refuse again")
			assert.Equal(t, 1, lockStore.releaseCalls, "the command-acquired lock must be released after the refusal")
			body := requireComment(t, comments, "rollout rollback refusal comment")
			assert.Contains(t, body, "## Rollback Not Supported — Staging")
			assert.Contains(t, body, "Rollback isn't currently supported for schema changes across multiple targets.\n\n")
			assert.Contains(t, body, tc.wantText)
			assert.Contains(t, body, "```\nschemabot apply -e staging -d orders\n```")
			assert.NotContains(t, body, "Rollback Failed")
			assert.NotContains(t, body, "by applying schema files without the change", "the PR comment names the remedy in its own terms, not the API's message")
		})
	}

	t.Run("lock held by another PR is terminal", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		comments := recordComments(t, mux)
		lockStore := &rollbackTestLockStore{lock: &storage.Lock{
			DatabaseName: "orders",
			DatabaseType: storage.DatabaseTypeMySQL,
			Repository:   "octocat/other-repo",
			PullRequest:  7,
			Owner:        "octocat/other-repo#7",
		}}
		st := validRollbackStorage(lockStore)
		h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))

		retry, err := h.rollbackCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "testuser", rollbackCommand())

		require.NoError(t, err)
		assert.False(t, retry, "another PR's lock ownership is a deterministic rejection the same input always reproduces")
		assert.Zero(t, lockStore.acquireCalls, "another PR's lock must not be overwritten")
		body := requireComment(t, comments, "blocked-by-lock comment")
		assert.Contains(t, body, "Rollback Blocked")
		assert.Contains(t, body, "octocat/other-repo#7")
	})

	// An actor the gate evaluated and denied gets the same denial on every
	// re-drive: the posted rejection is the command's answer.
	t.Run("authorization block on the merits is terminal", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		comments := recordComments(t, mux)
		lockStore := &rollbackTestLockStore{}
		st := validRollbackStorage(lockStore)
		cfg := actorAuthTestConfig(true, func(cfg *api.ServerConfig) {
			cfg.PRCommandAuthorization.AdminUsers = []string{"hubot"}
		})
		h := actorAuthStorageTestHandler(cfg, st, ghclient.NewInstallationClient(client, testLogger()))

		retry, err := h.rollbackCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "mona", rollbackCommand())

		require.NoError(t, err)
		assert.False(t, retry, "an evaluated denial is the command's answer; re-driving would re-deny")
		assert.Zero(t, lockStore.acquireCalls, "a denied rollback must not acquire any lock")
		body := requireComment(t, comments, "authorization denial comment")
		assert.Contains(t, body, "SchemaBot Command Not Authorized")
	})
}

// servePullRequestState serves PR #1 to the rollback command's two reads. The
// first is the merged-PR gate, which runs before any lock is taken and sees an
// open PR. The second is the remedy read, which runs after the lock release and
// sees the given state; a merged PR is reported as closed with merged set.
func servePullRequestState(t *testing.T, mux *http.ServeMux, prState string, merged bool, lockReleased func() bool) {
	servePullRequestAfterGate(t, mux, lockReleased, func(w http.ResponseWriter) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(gh.PullRequest{State: &prState, Merged: &merged})
	})
}

// servePullRequestUnreadableAfterGate serves an open PR to the merged-PR gate
// and fails the remedy read that follows the lock release.
func servePullRequestUnreadableAfterGate(t *testing.T, mux *http.ServeMux, lockReleased func() bool) {
	servePullRequestAfterGate(t, mux, lockReleased, func(w http.ResponseWriter) {
		w.WriteHeader(http.StatusInternalServerError)
	})
}

func servePullRequestAfterGate(t *testing.T, mux *http.ServeMux, lockReleased func() bool, remedyRead func(w http.ResponseWriter)) {
	var reads atomic.Int32
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
		if reads.Add(1) == 1 {
			assert.False(t, lockReleased(), "the merged-PR gate must read the PR before the command takes any lock")
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"number":1,"state":"open","merged":false}`))
			return
		}
		assert.True(t, lockReleased(), "the lock must be released before the PR state is read for the remedy")
		remedyRead(w)
	})
}
