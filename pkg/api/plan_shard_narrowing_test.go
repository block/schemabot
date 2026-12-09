package api

import (
	"log/slog"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/routing"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
)

// canaryShardedPlan is a plan adding a column to users on each of three
// shards of namespace commerce, with a VSchema change the namespace's
// finalizer applies once every shard has the column.
func canaryShardedPlan() *storage.Plan {
	plan := executeApplyTestPlan()
	plan.DatabaseType = storage.DatabaseTypeStrata
	plan.Target = "commerce-target"
	usersChange := storage.TableChange{Namespace: "commerce", Table: "users", DDL: "ALTER TABLE `users` ADD COLUMN `email` varchar(255)", Operation: "alter"}
	plan.Namespaces = map[string]*storage.NamespacePlanData{
		"commerce": {
			Artifacts: map[string]string{storage.VSchemaArtifactName: "{\"sharded\":true}"},
			Metadata:  map[string]string{storage.PlanMetadataVSchemaChanged: "true"},
			Tables:    []storage.TableChange{usersChange},
		},
	}
	plan.Shards = []storage.ShardPlan{
		{Namespace: "commerce", Shard: "-40", Changes: []storage.TableChange{usersChange}},
		{Namespace: "commerce", Shard: "40-80", Changes: []storage.TableChange{usersChange}},
		{Namespace: "commerce", Shard: "80-", Changes: []storage.TableChange{usersChange}},
	}
	return plan
}

func canaryShardedService(plan *storage.Plan, applies *capturingApplyStore, tasks *capturingTaskStore) *Service {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	cfg := testServerConfig()
	cfg.Databases = map[string]DatabaseConfig{
		"testdb": {
			Type: storage.DatabaseTypeStrata,
			Environments: map[string]EnvironmentConfig{
				"staging": {Target: "commerce-target", Deployment: DefaultDeployment},
			},
		},
	}
	return New(&mockStorageWithApplyStores{
		plans:     &staticPlanStore{plan: plan},
		applies:   applies,
		tasks:     tasks,
		locks:     &emptyLockStore{},
		applyLogs: &noopApplyLogStore{},
		controls:  &memoryControlRequestStore{},
	}, cfg, map[string]tern.Client{}, logger)
}

// An operator canaries a column on shard -40 before the other two shards. The
// apply of the plan narrowed to -40 changes that shard alone, and holds the
// namespace's finalizer, which must wait until every shard has the column. It
// records the shard, so its success is never read as the whole target having
// the change.
func TestCreateStoredApplyNarrowedToShardsRunsThoseShardsAndHoldsTheFinalizer(t *testing.T) {
	applies := &capturingApplyStore{}
	tasks := &capturingTaskStore{}
	applies.taskStore = tasks
	plan := canaryShardedPlan()
	plan.NarrowedToShards = []string{"-40"}
	svc := canaryShardedService(plan, applies, tasks)

	apply, _, err := svc.createStoredApply(t.Context(), plan, ApplyRequest{Environment: "staging"}, nil, "apply-canary-shard")

	require.NoError(t, err)
	require.NotNil(t, apply)
	require.Len(t, applies.operations, 1, "only shard -40's work, and no finalizer")
	assert.Equal(t, "commerce/-40/users", applies.operations[0].OperationKey)
	assert.Equal(t, storage.ApplyOperationKindWork, applies.operations[0].OperationKind)
	require.Len(t, tasks.tasks, 1)
	assert.Equal(t, "-40", tasks.tasks[0].Shard)
	assert.Equal(t, "users", tasks.tasks[0].TableName)
	assert.Equal(t, []string{"-40"}, storage.ParseApplyOptions(applies.apply.Options).NarrowedToShards)
}

// The apply that finishes the rollout runs from a plan of every shard, which
// gets each changing shard's work and the namespace's finalizer.
func TestCreateStoredApplyOfEveryShardRunsTheFinalizer(t *testing.T) {
	applies := &capturingApplyStore{}
	tasks := &capturingTaskStore{}
	applies.taskStore = tasks
	plan := canaryShardedPlan()
	svc := canaryShardedService(plan, applies, tasks)

	_, _, err := svc.createStoredApply(t.Context(), plan, ApplyRequest{Environment: "staging"}, nil, "apply-every-shard")

	require.NoError(t, err)
	require.Len(t, applies.operations, 4)
	assert.Equal(t, "commerce/group_finalizer", applies.operations[3].OperationKey)
	assert.Equal(t, storage.ApplyOperationKindGroupFinalizer, applies.operations[3].OperationKind)
	assert.Empty(t, storage.ParseApplyOptions(applies.apply.Options).NarrowedToShards)
}

// A plan narrowed to shards is applied only in the per-shard shape: built any
// other way, the apply would run on every shard.
func TestCreateStoredApplyRefusesShardNarrowingOfAPlanWithoutShards(t *testing.T) {
	applies := &capturingApplyStore{}
	tasks := &capturingTaskStore{}
	applies.taskStore = tasks
	plan := canaryShardedPlan()
	plan.Shards = nil
	plan.NarrowedToShards = []string{"-40"}
	svc := canaryShardedService(plan, applies, tasks)

	_, _, err := svc.createStoredApply(t.Context(), plan, ApplyRequest{Environment: "staging"}, nil, "apply-canary-unsharded")

	var refusal *ShardNarrowingError
	require.ErrorAs(t, err, &refusal)
	assert.Equal(t, "Plan `plan-1` is narrowed to shard `-40`, but an apply of it would not run shard by shard, so it cannot run on those shards alone. Plan it again.", refusal.Reason)
	assert.Empty(t, applies.operations, "nothing is stored for a refused apply")
}

func TestRefuseShardNarrowedApplyOfRollout(t *testing.T) {
	plan := &storage.Plan{PlanIdentifier: "plan-canary", NarrowedToShards: []string{"-80"}}
	one := []routing.ExecutionTarget{{Deployment: "eu", Target: "commerce-001"}}
	two := []routing.ExecutionTarget{{Deployment: "eu", Target: "commerce-001"}, {Deployment: "us", Target: "commerce-002"}}

	require.NoError(t, refuseShardNarrowedApplyOfRollout(plan, one, ""))
	require.NoError(t, refuseShardNarrowedApplyOfRollout(&storage.Plan{}, two, ""), "a plan of every shard is not held to one target")

	err := refuseShardNarrowedApplyOfRollout(plan, two, "")
	var refusal *ShardNarrowingError
	require.ErrorAs(t, err, &refusal)
	assert.Equal(t, "Plan `plan-canary` is narrowed to shard `-80`, so it can be applied only to the one target it was planned for, but this apply would run on 2 targets. Plan it again.", refusal.Reason)

	require.ErrorAs(t, refuseShardNarrowedApplyOfRollout(plan, one, "eu/commerce-001"), &refusal,
		"a shard narrowing is never combined with a target narrowing")
}

// A shard narrowing names shards of one target, so a database whose
// environment has several rollout members, or a plan already narrowed to one
// of them, is refused before anything is planned.
func TestRefuseShardNarrowingOfRollout(t *testing.T) {
	one := []routing.ExecutionTarget{{Deployment: "eu", Target: "commerce-001"}}
	two := []routing.ExecutionTarget{{Deployment: "eu", Target: "commerce-001"}, {Deployment: "us", Target: "commerce-002"}}
	req := PlanRequest{Database: "commerce", Environment: "production", Shards: []string{"-80"}}

	require.NoError(t, refuseShardNarrowingOfRollout(req, one, ""))
	require.NoError(t, refuseShardNarrowingOfRollout(PlanRequest{Database: "commerce"}, two, "us/commerce-002"))

	var refusal *ShardNarrowingError
	require.ErrorAs(t, refuseShardNarrowingOfRollout(req, two, ""), &refusal)
	assert.Equal(t, "Database `commerce` has 2 targets in `production`, so a plan of it cannot be narrowed to shards. Shards can be named only for a database with one target.", refusal.Reason)

	require.ErrorAs(t, refuseShardNarrowingOfRollout(req, two, "us/commerce-002"), &refusal)
	assert.Equal(t, "A plan narrowed to target `us/commerce-002` cannot also be narrowed to shards. Narrow it to one or the other.", refusal.Reason)
}

// A plan narrowed to shards is stored only when an apply could run it on those
// shards alone: the engine says it applies some shards first, the plan fans
// out per shard, every named shard is one the plan changes, and at least one
// changing shard is left for later.
func TestRefuseUnrunnableShardNarrowing(t *testing.T) {
	applies := &ternv1.PlanResponse{AppliesShardSubsets: true}
	cases := map[string]struct {
		shards []string
		resp   *ternv1.PlanResponse
		plan   func() *storage.Plan
		want   string
	}{
		"a canary of one shard": {
			shards: []string{"-40"}, resp: applies, plan: canaryShardedPlan,
		},
		"a canary of two shards, named in any order": {
			shards: []string{"80-", "-40"}, resp: applies, plan: canaryShardedPlan,
		},
		"an engine that applies every shard together": {
			shards: []string{"-40"}, resp: &ternv1.PlanResponse{}, plan: canaryShardedPlan,
			want: "The engine that plans `testdb` in `staging` applies a schema change to every shard together, so the plan cannot be narrowed to shard `-40`.",
		},
		"a plan that does not fan out per shard": {
			shards: []string{"-40"}, resp: applies,
			plan: func() *storage.Plan {
				plan := canaryShardedPlan()
				plan.Shards = nil
				return plan
			},
			want: "This plan of `testdb` changes a namespace that is not split into shards, so it cannot be narrowed to shard `-40`.",
		},
		"a shard the plan does not change": {
			shards: []string{"-40", "c0-"}, resp: applies, plan: canaryShardedPlan,
			want: "This plan of `testdb` does not change shard `c0-`. Name only shards the plan changes.",
		},
		"every shard the plan changes": {
			shards: []string{"-40", "40-80", "80-"}, resp: applies, plan: canaryShardedPlan,
			want: "This plan of `testdb` changes only shards `-40`, `40-80`, `80-`, so narrowing it to them leaves no shard for later. Plan it without naming shards.",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			req := PlanRequest{Database: "testdb", Environment: "staging", Shards: tc.shards}
			err := refuseUnrunnableShardNarrowing(req, tc.resp, tc.plan())
			if tc.want == "" {
				require.NoError(t, err)
				return
			}
			var refusal *ShardNarrowingError
			require.ErrorAs(t, err, &refusal)
			assert.Equal(t, tc.want, refusal.Reason)
		})
	}
}

// A stored plan narrowed to shards reads back narrowed, so every surface that
// renders or records a stored plan treats it as speaking for those shards
// alone.
func TestPlanContentFromStorageCarriesTheShardNarrowing(t *testing.T) {
	plan := canaryShardedPlan()
	plan.NarrowedToShards = []string{"-40"}

	resp := PlanContentFromStorage(plan)

	assert.Equal(t, []string{"-40"}, resp.NarrowedToShards)
	assert.Empty(t, PlanContentFromStorage(canaryShardedPlan()).NarrowedToShards)
}
