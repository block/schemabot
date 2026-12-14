package storage

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
)

// TestApplyOptionsFromMapRoundTrip verifies that user-facing apply options can
// be decoded from API-style strings and encoded back without losing fields.
func TestApplyOptionsFromMapRoundTrip(t *testing.T) {
	options := ApplyOptionsFromMap(map[string]string{
		"allow_unsafe":  "true",
		"branch":        "schema-change-branch",
		"defer_cutover": "true",
		"defer_deploy":  "true",
		"skip_revert":   "true",
	})

	assert.Equal(t, ApplyOptions{
		AllowUnsafe:  true,
		Branch:       "schema-change-branch",
		DeferCutover: true,
		DeferDeploy:  true,
		SkipRevert:   true,
	}, options)

	assert.Equal(t, map[string]string{
		"allow_unsafe":  "true",
		"branch":        "schema-change-branch",
		"defer_cutover": "true",
		"defer_deploy":  "true",
		"skip_revert":   "true",
	}, options.Map())
}

// The mark a control plane sets reaches a data plane in the apply's options,
// and an older control plane, which never sends the key, reads as unset.
func TestApplyOptionsCarryTheMarkPendingDropCopiesDecision(t *testing.T) {
	marked := ApplyOptions{MarkPendingDropCopies: true}
	assert.Equal(t, map[string]string{MarkPendingDropCopiesOption: "true"}, marked.Map())
	assert.True(t, ApplyOptionsFromMap(marked.Map()).MarkPendingDropCopies)

	assert.Empty(t, ApplyOptions{}.Map(), "an unset mark is not sent")
	assert.False(t, ApplyOptionsFromMap(map[string]string{"allow_unsafe": "true"}).MarkPendingDropCopies)
}

// Only the plane that admitted an apply writes the drops of the copies its
// tasks record, so the admission flag stays in that plane's stored options
// and is never sent to a data plane.
// The admitting plane's decision to record preserved copies reaches a data
// plane in the apply's options, and an older control plane, which never sends
// the key, reads as unset.
func TestApplyOptionsCarryTheMarkPreservedCopiesDecision(t *testing.T) {
	marked := ApplyOptions{MarkPreservedCopies: true}
	assert.Equal(t, map[string]string{MarkPreservedCopiesOption: "true"}, marked.Map())
	assert.True(t, ApplyOptionsFromMap(marked.Map()).MarkPreservedCopies)
	assert.False(t, ApplyOptionsFromMap(map[string]string{MarkPendingDropCopiesOption: "true"}).MarkPreservedCopies)
}

func TestApplyOptionsKeepTheAdmissionFlagOnTheAdmittingPlane(t *testing.T) {
	admitted := ApplyOptions{RecordsPendingDrops: true}
	assert.Empty(t, admitted.Map(), "the admission flag is not sent")
	assert.True(t, ParseApplyOptions(MarshalApplyOptions(admitted)).RecordsPendingDrops, "the admitting plane stores it")
}

func TestPlanUnsafeDDLChanges(t *testing.T) {
	plan := &Plan{Namespaces: map[string]*NamespacePlanData{
		"testdb": {Tables: []TableChange{
			{Namespace: "testdb", Table: "users", Operation: "alter", IsUnsafe: true, UnsafeReason: "DROP COLUMN removes data"},
			{Namespace: "testdb", Table: "orders", Operation: "drop"},
			{Namespace: "testdb", Table: "products", Operation: "alter"},
		}},
	}, Shards: []ShardPlan{{
		Namespace: "testdb",
		Shard:     "-80",
		Changes:   []TableChange{{Table: "accounts", Operation: "alter", IsUnsafe: true, UnsafeReason: "DROP PRIMARY KEY rebuilds the table"}},
	}}}

	changes := plan.UnsafeDDLChanges()

	require.Len(t, changes, 3)
	assert.Equal(t, "users", changes[0].Table)
	assert.Equal(t, "DROP COLUMN removes data", changes[0].UnsafeOptInReason())
	assert.Equal(t, "orders", changes[1].Table)
	assert.Equal(t, "DROP TABLE removes all data", changes[1].UnsafeOptInReason())
	assert.Equal(t, "accounts", changes[2].Table)
	assert.Equal(t, "testdb", changes[2].Namespace)
	assert.Equal(t, "DROP PRIMARY KEY rebuilds the table", changes[2].UnsafeOptInReason())
}

// TestPlanBlockedChanges verifies blocked-verdict extraction across
// namespace-level and per-shard changes, including shard namespace backfill,
// so apply gates see every change that guarantees a failed apply.
func TestPlanBlockedChanges(t *testing.T) {
	plan := &Plan{Namespaces: map[string]*NamespacePlanData{
		"testdb": {Tables: []TableChange{
			{Namespace: "testdb", Table: "users", Operation: "alter", ExecutionMode: "blocked", ModeReason: "requires copy-and-swap"},
			{Namespace: "testdb", Table: "orders", Operation: "alter"},
			{Namespace: "testdb", Table: "products", Operation: "alter", ExecutionMode: "direct"},
		}},
	}, Shards: []ShardPlan{{
		Namespace: "testdb",
		Shard:     "-80",
		Changes:   []TableChange{{Table: "accounts", Operation: "alter", ExecutionMode: "BLOCKED"}},
	}}}

	changes := plan.BlockedChanges()

	require.Len(t, changes, 2)
	assert.Equal(t, "users", changes[0].Table)
	assert.Equal(t, "requires copy-and-swap", changes[0].ModeReason)
	assert.Equal(t, "accounts", changes[1].Table)
	assert.Equal(t, "testdb", changes[1].Namespace)
}

// TestPlanAllChangesDirect verifies that a plan is all-direct only when every
// table and per-shard change runs as direct execution and at least one exists,
// so --defer-cutover is refused only where it has nothing to defer.
func TestPlanAllChangesDirect(t *testing.T) {
	direct := TableChange{Table: "users", Operation: "alter", ExecutionMode: "direct"}
	engine := TableChange{Table: "orders", Operation: "alter"}
	tests := []struct {
		name string
		plan *Plan
		want bool
	}{
		{name: "nil plan", plan: nil, want: false},
		{name: "no changes", plan: &Plan{Namespaces: map[string]*NamespacePlanData{"testdb": {}}}, want: false},
		{name: "every table change direct", plan: &Plan{Namespaces: map[string]*NamespacePlanData{
			"testdb": {Tables: []TableChange{direct, direct}},
		}}, want: true},
		{name: "one table change through the engine", plan: &Plan{Namespaces: map[string]*NamespacePlanData{
			"testdb": {Tables: []TableChange{direct, engine}},
		}}, want: false},
		{name: "a shard change through the engine", plan: &Plan{
			Namespaces: map[string]*NamespacePlanData{"testdb": {Tables: []TableChange{direct}}},
			Shards:     []ShardPlan{{Namespace: "testdb", Shard: "-80", Changes: []TableChange{engine}}},
		}, want: false},
		{name: "direct shard changes under an engine-driven collapsed row", plan: &Plan{
			Namespaces: map[string]*NamespacePlanData{"testdb": {Tables: []TableChange{engine}}},
			Shards: []ShardPlan{
				{Namespace: "testdb", Shard: "-80", Changes: []TableChange{direct}},
				{Namespace: "testdb", Shard: "80-", Changes: []TableChange{direct}},
			},
		}, want: true},
		{name: "an engine-driven namespace no shard carries", plan: &Plan{
			Namespaces: map[string]*NamespacePlanData{
				"testdb":  {Tables: []TableChange{direct}},
				"lookups": {Tables: []TableChange{engine}},
			},
			Shards: []ShardPlan{{Namespace: "testdb", Shard: "-80", Changes: []TableChange{direct}}},
		}, want: false},
		{name: "direct shard changes only", plan: &Plan{
			Shards: []ShardPlan{{Namespace: "testdb", Shard: "-80", Changes: []TableChange{direct}}},
		}, want: true},
		{name: "a namespace to finalize", plan: &Plan{Namespaces: map[string]*NamespacePlanData{
			"testdb": {Tables: []TableChange{direct}, Finalize: true},
		}}, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, tt.plan.AllChangesDirect())
		})
	}
}

// TestPlanBlockedApplyError verifies the refusal every admission path returns
// for a plan with a blocked step: it names the first blocked table and its
// reason (the first, when several are blocked, since the remedy text tells the
// operator what to fix first), falls back to a fixed reason when the engine recorded none, and is
// nil for a plan whose every step is executable.
func TestPlanBlockedApplyError(t *testing.T) {
	blocked := &Plan{PlanIdentifier: "plan-blocked", Namespaces: map[string]*NamespacePlanData{
		"public": {Tables: []TableChange{
			{Table: "orders", Operation: "alter"},
			{Table: "users", Operation: "alter", ExecutionMode: "blocked", ModeReason: "requires privileges unavailable to the engine"},
			{Table: "accounts", Operation: "alter", ExecutionMode: "blocked", ModeReason: "table exceeds the native-safe size ceiling"},
		}},
	}}
	require.EqualError(t, blocked.BlockedApplyError(), `stored plan plan-blocked contains a blocked change for table "users": requires privileges unavailable to the engine`)

	noReason := &Plan{PlanIdentifier: "plan-no-reason", Namespaces: map[string]*NamespacePlanData{
		"public": {Tables: []TableChange{{Table: "users", Operation: "alter", ExecutionMode: "blocked"}}},
	}}
	require.EqualError(t, noReason.BlockedApplyError(), `stored plan plan-no-reason contains a blocked change for table "users": the engine refuses this statement`)

	twoCauses := &Plan{PlanIdentifier: "plan-two-causes", Namespaces: map[string]*NamespacePlanData{
		"public": {Tables: []TableChange{{Table: "users", Operation: "alter", ExecutionMode: "blocked", ModeReason: engine.JoinBlockedCauses([]string{
			"requires privileges unavailable to the engine",
			"table exceeds the native-safe size ceiling",
		})}}},
	}}
	require.EqualError(t, twoCauses.BlockedApplyError(), "stored plan plan-two-causes contains a blocked change for table \"users\":\n- requires privileges unavailable to the engine\n- table exceeds the native-safe size ceiling")

	clean := &Plan{PlanIdentifier: "plan-clean", Namespaces: map[string]*NamespacePlanData{
		"public": {Tables: []TableChange{{Table: "users", Operation: "alter", ExecutionMode: "direct"}}},
	}}
	require.NoError(t, clean.BlockedApplyError())
}

func TestTaskEngineBlocked(t *testing.T) {
	assert.True(t, (Task{ExecutionMode: "BLOCKED"}).EngineBlocked())
	assert.False(t, (Task{ExecutionMode: "direct"}).EngineBlocked())
	assert.False(t, (Task{}).EngineBlocked())
}

// TestReleasesPausedRollout verifies the one-way release latch semantics: a
// pending or completed release request releases a paused rollout, while a
// failed release, any non-release operation, and a nil request do not (the
// rollout stays paused — fail-closed).
func TestReleasesPausedRollout(t *testing.T) {
	tests := []struct {
		name string
		req  *ApplyControlRequest
		want bool
	}{
		{name: "nil request", req: nil, want: false},
		{
			name: "pending release latches",
			req:  &ApplyControlRequest{Operation: ControlOperationRelease, Status: ControlRequestPending},
			want: true,
		},
		{
			name: "completed release latches",
			req:  &ApplyControlRequest{Operation: ControlOperationRelease, Status: ControlRequestCompleted},
			want: true,
		},
		{
			name: "failed release does not latch",
			req:  &ApplyControlRequest{Operation: ControlOperationRelease, Status: ControlRequestFailed},
			want: false,
		},
		{
			name: "pending start is not a release",
			req:  &ApplyControlRequest{Operation: ControlOperationStart, Status: ControlRequestPending},
			want: false,
		},
		{
			name: "completed stop is not a release",
			req:  &ApplyControlRequest{Operation: ControlOperationStop, Status: ControlRequestCompleted},
			want: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, tt.req.ReleasesPausedRollout())
		})
	}
}

// EngineForType must route each database type to its engine, with Postgres
// mapping to the Postgres engine and unknown types defaulting to Spirit.
func TestEngineForType(t *testing.T) {
	tests := []struct {
		name   string
		dbType string
		want   string
	}{
		{name: "mysql", dbType: DatabaseTypeMySQL, want: EngineSpirit},
		{name: "vitess", dbType: DatabaseTypeVitess, want: EnginePlanetScale},
		{name: "strata", dbType: DatabaseTypeStrata, want: EngineStrata},
		{name: "postgres", dbType: DatabaseTypePostgres, want: EnginePostgres},
		{name: "empty defaults to spirit", dbType: "", want: EngineSpirit},
		{name: "unknown defaults to spirit", dbType: "unknown", want: EngineSpirit},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, EngineForType(tc.dbType))
		})
	}
}

// The dispatch decision for a task-less claim rests entirely on these four
// predicates: a whole-deployment work operation for a VSchema-only plan is the
// one shape that legitimately resolves no tasks and may be dispatched, and every
// other task-less work operation must fail closed as an invalid or stale claim.
// Their boundaries — nil receivers, a nil plan, an absent versus empty artifact,
// a per-table operation key — are what separate the two outcomes.
func TestVSchemaPredicates(t *testing.T) {
	vschemaNamespace := func() *NamespacePlanData {
		return &NamespacePlanData{Artifacts: map[string]string{VSchemaArtifactName: `{"tables":{}}`}}
	}

	t.Run("ChangesVSchema", func(t *testing.T) {
		tests := []struct {
			name string
			ns   *NamespacePlanData
			want bool
		}{
			{"nil receiver", nil, false},
			{"no artifacts at all", &NamespacePlanData{}, false},
			{"nil artifact map", &NamespacePlanData{Artifacts: nil}, false},
			{"artifact absent", &NamespacePlanData{Artifacts: map[string]string{"other.json": "{}"}}, false},
			{"artifact present but empty", &NamespacePlanData{Artifacts: map[string]string{VSchemaArtifactName: ""}}, false},
			{"artifact present", vschemaNamespace(), true},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				assert.Equal(t, tt.want, tt.ns.ChangesVSchema())
			})
		}
	})

	t.Run("VSchemaNamespaces", func(t *testing.T) {
		assert.Nil(t, (*Plan)(nil).VSchemaNamespaces(), "a nil plan carries no namespaces")
		assert.Nil(t, (&Plan{}).VSchemaNamespaces(), "a plan with no namespaces carries none")

		plan := &Plan{Namespaces: map[string]*NamespacePlanData{
			"zeta":       vschemaNamespace(),
			"alpha":      vschemaNamespace(),
			"tables":     {Tables: []TableChange{{Table: "orders"}}},
			"nil_entry":  nil,
			"empty_vsch": {Artifacts: map[string]string{VSchemaArtifactName: ""}},
		}}
		assert.Equal(t, []string{"alpha", "zeta"}, plan.VSchemaNamespaces(),
			"only namespaces carrying a VSchema artifact, in sorted order so dispatch is deterministic")
	})

	t.Run("IsVSchemaOnly", func(t *testing.T) {
		tests := []struct {
			name string
			plan *Plan
			want bool
		}{
			{"nil plan", nil, false},
			{"empty plan", &Plan{}, false},
			{
				name: "DDL only",
				plan: &Plan{Namespaces: map[string]*NamespacePlanData{
					"app": {Tables: []TableChange{{Table: "orders"}}},
				}},
				want: false,
			},
			{
				name: "VSchema only",
				plan: &Plan{Namespaces: map[string]*NamespacePlanData{"app": vschemaNamespace()}},
				want: true,
			},
			{
				name: "VSchema alongside DDL is not VSchema-only",
				plan: &Plan{Namespaces: map[string]*NamespacePlanData{
					"app":   vschemaNamespace(),
					"other": {Tables: []TableChange{{Table: "orders"}}},
				}},
				want: false,
			},
			{
				name: "DDL in the same namespace as the VSchema change",
				plan: &Plan{Namespaces: map[string]*NamespacePlanData{
					"app": {
						Tables:    []TableChange{{Table: "orders"}},
						Artifacts: map[string]string{VSchemaArtifactName: `{"tables":{}}`},
					},
				}},
				want: false,
			},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				assert.Equal(t, tt.want, tt.plan.IsVSchemaOnly())
			})
		}
	})

	t.Run("IsTasklessVSchemaOnlyWork", func(t *testing.T) {
		vschemaOnlyPlan := &Plan{Namespaces: map[string]*NamespacePlanData{"app": vschemaNamespace()}}
		ddlPlan := &Plan{Namespaces: map[string]*NamespacePlanData{
			"app": {Tables: []TableChange{{Table: "orders"}}},
		}}

		tests := []struct {
			name string
			op   *ApplyOperation
			plan *Plan
			want bool
		}{
			{"nil operation", nil, vschemaOnlyPlan, false},
			{"nil plan", &ApplyOperation{OperationKind: ApplyOperationKindWork}, nil, false},
			{
				name: "whole-deployment work on a VSchema-only plan",
				op:   &ApplyOperation{OperationKind: ApplyOperationKindWork},
				plan: vschemaOnlyPlan,
				want: true,
			},
			{
				name: "a keyed operation covers one table, so it is never the VSchema shape",
				op:   &ApplyOperation{OperationKind: ApplyOperationKindWork, OperationKey: "app.orders"},
				plan: vschemaOnlyPlan,
			},
			{
				name: "a finalizer is not work",
				op:   &ApplyOperation{OperationKind: ApplyOperationKindGroupFinalizer},
				plan: vschemaOnlyPlan,
			},
			{
				name: "work on a plan carrying DDL must fail closed rather than dispatch",
				op:   &ApplyOperation{OperationKind: ApplyOperationKindWork},
				plan: ddlPlan,
			},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				assert.Equal(t, tt.want, tt.op.IsTasklessVSchemaOnlyWork(tt.plan))
			})
		}
	})
}

// The generation manifest is the completion authority for a deployment-keyed
// apply: an operation key outside it must never attach, and the apply must not
// complete while a declared key has no attached row. An apply without a
// manifest keeps the attached-rows-only semantics.
func TestApplyGenerationManifestHelpers(t *testing.T) {
	t.Run("AllowsOperationKey", func(t *testing.T) {
		var noApply *Apply
		assert.True(t, noApply.AllowsOperationKey("commerce/-80/users"),
			"a missing apply row cannot refuse; the caller's own guards decide")

		noManifest := &Apply{}
		assert.True(t, noManifest.AllowsOperationKey("commerce/-80/users"),
			"an apply without a manifest accepts any key")

		apply := &Apply{ExpectedOperationKeys: []string{"commerce/-80/users", "commerce/80-/users"}}
		assert.True(t, apply.AllowsOperationKey("commerce/80-/users"))
		assert.False(t, apply.AllowsOperationKey("commerce/c0-/users"),
			"a key the completion gate never waits for must be refused")
	})

	t.Run("MissingExpectedOperationKeys", func(t *testing.T) {
		attached := func(keys ...string) []*ApplyOperation {
			ops := make([]*ApplyOperation, 0, len(keys))
			for _, key := range keys {
				ops = append(ops, &ApplyOperation{OperationKey: key})
			}
			return ops
		}

		noManifest := &Apply{}
		assert.Nil(t, noManifest.MissingExpectedOperationKeys(attached("commerce/-80/users")),
			"no manifest means nothing can be missing")

		apply := &Apply{ExpectedOperationKeys: []string{
			"commerce/-80/users", "commerce/80-/users", "commerce/group_finalizer",
		}}
		assert.Equal(t, []string{"commerce/80-/users", "commerce/group_finalizer"},
			apply.MissingExpectedOperationKeys(attached("commerce/-80/users")),
			"every declared key without an attached row is missing, finalizers included")
		assert.Nil(t,
			apply.MissingExpectedOperationKeys(attached(
				"commerce/-80/users", "commerce/80-/users", "commerce/group_finalizer")),
			"a fully attached manifest has no missing keys")
	})
}

// The grouping an apply runs under is read twice — once by the drive choosing
// how to execute, once by the engine predicting what that execution does to a
// copy already on the target — and the two are only consistent because they ask
// the same question here. Vitess covers a whole change in one deploy request;
// MySQL groups only when the caller asked to defer cutover so every table can
// swap together, and otherwise drives a table at a time.
func TestGroupsEngineExecution(t *testing.T) {
	cases := []struct {
		name         string
		databaseType string
		deferCutover bool
		grouped      bool
	}{
		{"vitess groups whether or not cutover is deferred", DatabaseTypeVitess, false, true},
		{"vitess groups with a deferred cutover too", DatabaseTypeVitess, true, true},
		{"mysql groups when the cutover is deferred", DatabaseTypeMySQL, true, true},
		{"mysql drives a table at a time by default", DatabaseTypeMySQL, false, false},
		{"postgres never groups", DatabaseTypePostgres, true, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.grouped, GroupsEngineExecution(tc.databaseType, tc.deferCutover))
		})
	}
}

// TestApplyOperationParseProgressMetadata pins the read side of persisted
// progress metadata: rows that never persisted any, or persisted a JSON null,
// decode to an empty map a caller can overlay into, while a row that cannot be
// decoded is reported rather than silently emptied.
func TestApplyOperationParseProgressMetadata(t *testing.T) {
	tests := []struct {
		name   string
		stored string
		want   map[string]string
	}{
		{name: "never persisted", stored: "", want: map[string]string{}},
		{name: "json null", stored: "null", want: map[string]string{}},
		{name: "empty object", stored: "{}", want: map[string]string{}},
		{name: "position fields", stored: `{"phase":"copying","step":"2","steps_total":"3"}`, want: map[string]string{"phase": "copying", "step": "2", "steps_total": "3"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			op := &ApplyOperation{ProgressMetadata: tc.stored}
			got, err := op.ParseProgressMetadata()
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}

	t.Run("malformed json", func(t *testing.T) {
		op := &ApplyOperation{ProgressMetadata: `{"phase":`}
		got, err := op.ParseProgressMetadata()
		require.Error(t, err)
		assert.Nil(t, got)
	})
}

// TestTargetOperationKey covers the operation keys an apply that addresses
// several targets stamps on its members: one key per target for whole-target
// work, and a target-led composition when a target's work is further divided by
// shard so no two members of the same apply can collide on a key.
func TestTargetOperationKey(t *testing.T) {
	cases := []struct {
		name      string
		target    string
		scopedKey string
		want      string
	}{
		{"whole-target work keys on the target alone", "orders-002", "", "orders-002"},
		{"shard work hangs off its target", "orders-002", ShardOperationKey("main", "-80", "customers"), "orders-002/main/-80/customers"},
		{"the same shard on another target is a distinct key", "orders-003", ShardOperationKey("main", "-80", "customers"), "orders-003/main/-80/customers"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, TargetOperationKey(tc.target, tc.scopedKey))
		})
	}
}

// TestApplyOperationKeyedByTarget covers which operation rows carry the key a
// member target's whole-target work is stored under, the shape an attach may
// not mix with any other within one deployment of an apply.
func TestApplyOperationKeyedByTarget(t *testing.T) {
	cases := []struct {
		name string
		op   *ApplyOperation
		want bool
	}{
		{"whole-target member work", &ApplyOperation{OperationKey: "orders-002", Target: "orders-002", OperationKind: ApplyOperationKindWork}, true},
		{"unset kind is work", &ApplyOperation{OperationKey: "orders-002", Target: "orders-002"}, true},
		{"whole-deployment work of a target", &ApplyOperation{OperationKey: "", Target: "orders-002"}, false},
		{"shard work of a target", &ApplyOperation{OperationKey: ShardOperationKey("main", "-80", "customers"), Target: "orders-002"}, false},
		{"work with no target", &ApplyOperation{OperationKey: ""}, false},
		{"finalizer whose key matches its target", &ApplyOperation{OperationKey: "group_finalizer", Target: "group_finalizer", OperationKind: ApplyOperationKindGroupFinalizer}, false},
		{"nil operation", nil, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, tc.op.KeyedByTarget())
		})
	}
}

// TestPlanIDForOperation covers which plan a member executes: members planned
// together share their apply's plan, a member planned against its own live
// schema carries its own, and a member with neither is not executable and must
// error rather than resolve to a plan ID no row can have.
func TestPlanIDForOperation(t *testing.T) {
	apply := &Apply{ApplyIdentifier: "apply-1", PlanID: 7}

	t.Run("member without its own plan executes the apply's", func(t *testing.T) {
		planID, err := PlanIDForOperation(apply, &ApplyOperation{ID: 1})
		require.NoError(t, err)
		assert.Equal(t, int64(7), planID)
	})

	t.Run("member with its own plan executes that one", func(t *testing.T) {
		planID, err := PlanIDForOperation(apply, &ApplyOperation{ID: 2, PlanID: 42})
		require.NoError(t, err)
		assert.Equal(t, int64(42), planID)
	})

	t.Run("an unloaded apply cannot supply the fallback", func(t *testing.T) {
		_, err := PlanIDForOperation(nil, &ApplyOperation{ID: 3})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "was not loaded")
	})

	t.Run("an unloaded apply is irrelevant once the member has its own plan", func(t *testing.T) {
		planID, err := PlanIDForOperation(nil, &ApplyOperation{ID: 4, PlanID: 42})
		require.NoError(t, err)
		assert.Equal(t, int64(42), planID)
	})

	t.Run("no plan on either row is an error", func(t *testing.T) {
		_, err := PlanIDForOperation(&Apply{ApplyIdentifier: "apply-2"}, &ApplyOperation{ID: 5})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "apply-2")
	})

	t.Run("no operation is an error", func(t *testing.T) {
		_, err := PlanIDForOperation(apply, nil)
		require.Error(t, err)
	})
}

func TestPlanRecordIgnoreTables(t *testing.T) {
	(*Plan)(nil).RecordIgnoreTables([]string{"flyway_schema_history"})

	plan := &Plan{Namespaces: map[string]*NamespacePlanData{
		"app":       {Tables: []TableChange{{Table: "users"}}},
		"billing":   {Tables: []TableChange{{Table: "invoices"}}},
		"nil_entry": nil,
	}}
	plan.RecordIgnoreTables([]string{"legacy_audit_log", "flyway_schema_history", "legacy_audit_log"})

	// Every namespace carries the whole list, sorted and deduplicated: the
	// exclusions are the plan's, and plan_data has no plan-level slot.
	want := []string{"flyway_schema_history", "legacy_audit_log"}
	assert.Equal(t, want, plan.Namespaces["app"].IgnoreTables)
	assert.Equal(t, want, plan.Namespaces["billing"].IgnoreTables)
	assert.Equal(t, want, plan.IgnoreTables())

	// A plan planned under no ignore_tables config records nothing rather than
	// an empty list a reader could mistake for an exclusion of nothing.
	clean := &Plan{Namespaces: map[string]*NamespacePlanData{"app": {}}}
	clean.RecordIgnoreTables(nil)
	assert.Nil(t, clean.Namespaces["app"].IgnoreTables)
}

func TestPlanRecordDropTables(t *testing.T) {
	(*Plan)(nil).RecordDropTables([]string{"_users_old"})
	assert.Nil(t, (*Plan)(nil).DropTables(), "a nil plan dropped nothing")

	plan := &Plan{Namespaces: map[string]*NamespacePlanData{
		"app":       {Tables: []TableChange{{Table: "users"}}},
		"billing":   {Tables: []TableChange{{Table: "invoices"}}},
		"nil_entry": nil,
	}}
	plan.RecordDropTables([]string{"_users_old", "_invoices_old", "_users_old"})

	// Every namespace carries the whole list, sorted and deduplicated, and a
	// re-plan reads back their union.
	want := []string{"_invoices_old", "_users_old"}
	assert.Equal(t, want, plan.Namespaces["app"].DropTables)
	assert.Equal(t, want, plan.Namespaces["billing"].DropTables)
	assert.Equal(t, want, plan.DropTables())

	clean := &Plan{Namespaces: map[string]*NamespacePlanData{"app": {}}}
	clean.RecordDropTables(nil)
	assert.Nil(t, clean.Namespaces["app"].DropTables)
	assert.Nil(t, clean.DropTables())
}

func TestPlanIgnoreTables(t *testing.T) {
	assert.Nil(t, (*Plan)(nil).IgnoreTables(), "a nil plan excluded nothing")
	assert.Nil(t, (&Plan{}).IgnoreTables(), "a plan with no namespaces excluded nothing")

	// ignore_tables applies to the whole plan, so every stored namespace
	// carries the same list and the union is what a re-plan must withhold
	// even when it rebuilds only some of the plan's namespaces.
	plan := &Plan{Namespaces: map[string]*NamespacePlanData{
		"billing":   {IgnoreTables: []string{"legacy_audit_log", "flyway_schema_history"}},
		"app":       {IgnoreTables: []string{"flyway_schema_history"}},
		"nil_entry": nil,
		"tables":    {Tables: []TableChange{{Table: "orders"}}},
	}}
	assert.Equal(t, []string{"flyway_schema_history", "legacy_audit_log"}, plan.IgnoreTables(),
		"the union, sorted and deduplicated, so a re-plan withholds each table once")
}

// An apply records the direct execution policy its dispatch was admitted
// under, and hands the drive the engine metadata keys that carry it — the
// drive can be a later one, on another pod, so the policy has to survive
// storage rather than be re-derived.
func TestApplyOptionsCarryTheAdmittedDirectExecutionPolicy(t *testing.T) {
	admitted := ApplyOptions{DirectExecution: &DirectExecutionPolicy{
		Enabled:                       true,
		MaxTableRows:                  10000,
		MaxTableBytes:                 100 << 20,
		LockAcquisitionTimeoutSeconds: 5,
	}}

	options := admitted.Map()
	assert.Equal(t, "true", options[engine.MetadataDirectExecution])
	assert.Equal(t, "10000", options[engine.MetadataDirectExecutionMaxTableRows])
	assert.Equal(t, "104857600", options[engine.MetadataDirectExecutionMaxTableBytes])
	assert.Equal(t, "5", options[engine.MetadataDirectExecutionLockAcquisitionTimeoutSeconds])
	assert.Equal(t, admitted.DirectExecution, ApplyOptionsFromMap(options).DirectExecution)

	// A disabled policy still states itself, so a drive can tell an apply
	// admitted with direct execution turned off from one whose caller said
	// nothing about it.
	disabled := ApplyOptions{DirectExecution: &DirectExecutionPolicy{Enabled: false}}
	disabledOptions := disabled.Map()
	assert.Equal(t, "false", disabledOptions[engine.MetadataDirectExecution])
	assert.NotContains(t, disabledOptions, engine.MetadataDirectExecutionMaxTableRows)
	assert.NotContains(t, disabledOptions, engine.MetadataDirectExecutionMaxTableBytes)
	assert.Equal(t, disabled.DirectExecution, ApplyOptionsFromMap(disabledOptions).DirectExecution)

	// Saying nothing is its own state: the executing server's configuration
	// decides, and nothing in the options map claims otherwise.
	silent := ApplyOptions{DeferCutover: true}.Map()
	assert.NotContains(t, silent, engine.MetadataDirectExecution)
	assert.Nil(t, ApplyOptionsFromMap(silent).DirectExecution)
}

// The policy renders to metadata through one path, so an apply's durable
// record and a server's configured policy cannot spell the keys differently.
func TestDirectExecutionPolicyEngineMetadata(t *testing.T) {
	assert.Nil(t, (*DirectExecutionPolicy)(nil).EngineMetadata(),
		"no policy at all renders nothing, leaving the executing server's configuration in force")
	assert.Equal(t, map[string]string{engine.MetadataDirectExecution: "false"},
		(&DirectExecutionPolicy{Enabled: false, MaxTableRows: 10000}).EngineMetadata(),
		"a disabled policy states its opt-out, so a surface reading it back cannot mistake it for an unstated one and overlay a grant")
	assert.Equal(t, map[string]string{
		engine.MetadataDirectExecution:             "true",
		engine.MetadataDirectExecutionMaxTableRows: "10000",
	}, (&DirectExecutionPolicy{Enabled: true, MaxTableRows: 10000}).EngineMetadata(),
		"an unset lock bound leaves the engine's own default in effect, and an unset byte bound states none")
	assert.Equal(t, map[string]string{
		engine.MetadataDirectExecution:              "true",
		engine.MetadataDirectExecutionMaxTableRows:  "10000",
		engine.MetadataDirectExecutionMaxTableBytes: "104857600",
	}, (&DirectExecutionPolicy{Enabled: true, MaxTableRows: 10000, MaxTableBytes: 100 << 20}).EngineMetadata())
	assert.Equal(t, map[string]string{
		engine.MetadataDirectExecution:              "true",
		engine.MetadataDirectExecutionMaxTableBytes: "104857600",
	}, (&DirectExecutionPolicy{Enabled: true, MaxTableBytes: 100 << 20}).EngineMetadata(),
		"a byte bound alone is a complete policy, and an unset row bound states none")
	assert.Equal(t, map[string]string{engine.MetadataDirectExecution: "true"},
		(&DirectExecutionPolicy{Enabled: true}).EngineMetadata(),
		"an enabled policy with no bound renders no bound, which the engine refuses")
}

// A stored size bound that cannot be read back never disappears from the
// policy. Both bounds are optional, so reading a garbled one as zero would
// silently run the apply under a different policy from the one it was
// admitted with. It reads as -1 instead, which renders back onto the engine
// metadata for the engine to refuse, so the apply blocks.
func TestApplyOptionsFromMapKeepsAnUnreadableSizeBound(t *testing.T) {
	bounds := map[string]struct {
		key   string
		other string
		read  func(*DirectExecutionPolicy) int64
	}{
		"row bound": {
			key:   engine.MetadataDirectExecutionMaxTableRows,
			other: engine.MetadataDirectExecutionMaxTableBytes,
			read:  func(p *DirectExecutionPolicy) int64 { return p.MaxTableRows },
		},
		"byte bound": {
			key:   engine.MetadataDirectExecutionMaxTableBytes,
			other: engine.MetadataDirectExecutionMaxTableRows,
			read:  func(p *DirectExecutionPolicy) int64 { return p.MaxTableBytes },
		},
	}
	for boundName, bound := range bounds {
		for name, raw := range map[string]string{
			"not a number": "100MiB",
			"zero":         "0",
			"negative":     "-5",
			"empty":        "",
		} {
			t.Run(boundName+"/"+name, func(t *testing.T) {
				policy := ApplyOptionsFromMap(map[string]string{
					engine.MetadataDirectExecution: "true",
					bound.other:                    "10000",
					bound.key:                      raw,
				}).DirectExecution
				require.NotNil(t, policy)
				assert.Equal(t, int64(-1), bound.read(policy))
				assert.Equal(t, "-1", policy.EngineMetadata()[bound.key])
			})
		}
		t.Run(boundName+"/absent", func(t *testing.T) {
			policy := ApplyOptionsFromMap(map[string]string{
				engine.MetadataDirectExecution: "true",
				bound.other:                    "10000",
			}).DirectExecution
			require.NotNil(t, policy)
			assert.Zero(t, bound.read(policy), "an apply admitted without this bound reads back without one")
			assert.NotContains(t, policy.EngineMetadata(), bound.key)
		})
	}
}

// Component state is recognised by its key namespace alone, so a repository
// name that happens to contain the prefix text is not mistaken for it and an
// operator key that merely resembles the prefix is not hidden.
func TestIsComponentStateSettingKey(t *testing.T) {
	assert.True(t, IsComponentStateSettingKey(WebhookReconcileScanCursorSettingKeyPrefix+"octo/payments"))
	assert.True(t, IsComponentStateSettingKey(WebhookReconcileScanCursorSettingKeyPrefix),
		"a cursor row with an empty repository is still the reconciler's row, not an operator's")
	assert.False(t, IsComponentStateSettingKey("webhook_reconcile_scan_cursor"),
		"without the separator the key is an operator's, whatever it is named")
	assert.False(t, IsComponentStateSettingKey("spirit_debug_logs"))
	assert.True(t, IsComponentStateSettingKey(MergeGateSweepFloorSettingKey))
	assert.True(t, IsComponentStateSettingKey("MERGE_GATE_SWEEP_FLOOR"),
		"the floor key is refused in any letter case, like the scan cursor prefix")
	assert.False(t, IsComponentStateSettingKey(MergeGateSweepFloorSettingKey+"_note"),
		"the floor key matches exactly, not as a prefix")
	assert.False(t, IsComponentStateSettingKey("octo/"+WebhookReconcileScanCursorSettingKeyPrefix+"repo"),
		"the namespace is a prefix, not a substring")
	assert.True(t, IsComponentStateSettingKey("WEBHOOK_RECONCILE_SCAN_CURSOR:octo/payments"),
		"storage that ignores letter case keeps this key in the reconciler's row")
	assert.True(t, IsComponentStateSettingKey("Webhook_Reconcile_Scan_Cursor:Octo/Payments"))
	assert.False(t, IsComponentStateSettingKey("WEBHOOK_RECONCILE_SCAN_CURSOR"),
		"without the separator the key is an operator's in any letter case")
}

// A setting key is safe to compare in Go only while it stays within printable
// ASCII: every character from space to tilde, and nothing else.
func TestIsPrintableASCIISettingKey(t *testing.T) {
	assert.True(t, IsPrintableASCIISettingKey("spirit_debug_logs"))
	assert.True(t, IsPrintableASCIISettingKey(WebhookReconcileScanCursorSettingKeyPrefix+"octo/payments"))
	assert.True(t, IsPrintableASCIISettingKey(" ~"), "space and tilde are the first and last printable characters")
	assert.True(t, IsPrintableASCIISettingKey(""), "an empty key has no character outside the range")

	notPrintableASCII := map[string]string{
		"an accented letter":             "spirit_débug_logs",
		"a full-width letter":            "ｓpirit_debug_logs",
		"a soft hyphen":                  "spirit\u00ad_debug_logs",
		"a tab":                          "spirit\tdebug_logs",
		"a NUL byte":                     "spirit\x00debug_logs",
		"the delete character":           "spirit\x7fdebug_logs",
		"a byte that is not valid UTF-8": "spirit\xffdebug_logs",
	}
	for name, key := range notPrintableASCII {
		assert.False(t, IsPrintableASCIISettingKey(key), name)
	}
}

// A task spanning the whole table carries the plan's estimate, copied so the
// task does not alias the plan's value. A task scoped to one shard carries
// none, since the plan's figure covers every shard of the table.
func TestTableChangeTaskEstimatedBytes(t *testing.T) {
	bytes := int64(23_400_000_000)
	change := TableChange{Table: "orders", EstimatedBytes: &bytes}

	whole := change.TaskEstimatedBytes("")
	require.NotNil(t, whole)
	assert.Equal(t, bytes, *whole)
	*whole = 1
	assert.Equal(t, int64(23_400_000_000), *change.EstimatedBytes, "the task gets its own copy of the estimate")

	assert.Nil(t, change.TaskEstimatedBytes("-80"), "a shard-scoped task carries no whole-table estimate")
	assert.Nil(t, TableChange{Table: "users"}.TaskEstimatedBytes(""), "no estimate at plan time means none on the task")
}

// A task carries the plan's row estimate under the same whole-table rule as
// its size: its own copy when it spans the table, none when scoped to a shard.
// Only a change that works through the rows carries one: an ALTER, or a
// CREATE INDEX that reads every row to build the index. A DROP of a sized
// table carries none.
func TestTableChangeTaskEstimatedRows(t *testing.T) {
	rows := int64(48_200_000)
	change := TableChange{Table: "orders", Operation: "alter", EstimatedRows: &rows}

	whole := change.TaskEstimatedRows("")
	require.NotNil(t, whole)
	assert.Equal(t, rows, *whole)
	*whole = 1
	assert.Equal(t, int64(48_200_000), *change.EstimatedRows, "the task gets its own copy of the estimate")

	assert.Nil(t, change.TaskEstimatedRows("-80"), "a shard-scoped task carries no whole-table estimate")
	assert.Nil(t, TableChange{Table: "users", Operation: "alter"}.TaskEstimatedRows(""), "no estimate at plan time means none on the task")

	createIndex := TableChange{Table: "orders", Operation: "create_index", EstimatedRows: &rows}
	assert.Equal(t, &rows, createIndex.TaskEstimatedRows(""), "an index build reads every row, so its task carries the estimate")

	drop := TableChange{Table: "orders", Operation: "drop", EstimatedRows: &rows}
	assert.Nil(t, drop.TaskEstimatedRows(""), "a drop copies no rows, so its task carries no row estimate")
}

// A shard's copy estimate is the rows the plan read for that shard's own
// ALTER. A shard that creates the table copies no rows, and a negative
// estimate is a statistics sentinel rather than a count, so both have none.
func TestShardCopyEstimatedRows(t *testing.T) {
	rows := func(n int64) *int64 { return &n }
	plan := &Plan{Namespaces: map[string]*NamespacePlanData{
		"shop_sharded": {Shards: []ShardPlan{
			{Shard: "-80", Changes: []TableChange{{Table: "orders", Operation: "alter", EstimatedRows: rows(1000)}}},
			{Shard: "80-", Changes: []TableChange{
				{Table: "orders", Operation: "alter", EstimatedRows: rows(-1)},
				{Table: "widgets", Operation: "create", EstimatedRows: rows(5)},
			}},
		}},
	}}

	if got := plan.ShardCopyEstimatedRows("shop_sharded", "-80", "orders"); assert.NotNil(t, got) {
		assert.Equal(t, int64(1000), *got)
	}
	assert.Nil(t, plan.ShardCopyEstimatedRows("shop_sharded", "80-", "orders"), "a negative estimate is no estimate")
	assert.Nil(t, plan.ShardCopyEstimatedRows("shop_sharded", "80-", "widgets"), "a CREATE copies no rows")
	assert.Nil(t, plan.ShardCopyEstimatedRows("shop_sharded", "c0-", "orders"), "a shard the plan does not change")
	assert.Nil(t, plan.ShardCopyEstimatedRows("shop", "-80", "orders"), "a namespace the plan does not change")
}
