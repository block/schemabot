package tern

import (
	"testing"

	"github.com/block/schemabot/pkg/engine"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// shardSubsetEngine is an exemptTablesEngine that declares it can apply a
// plan to some of a namespace's shards before the rest.
type shardSubsetEngine struct {
	exemptTablesEngine
	applies bool
}

func (e shardSubsetEngine) AppliesShardSubsets() bool { return e.applies }

// The control plane refuses to narrow a plan to some of its shards unless the
// engine that planned it says it can apply one that way, so every plan
// response states the engine's answer: on a plan with changes, which is the
// one a narrowing applies to, and on a clean plan alike. A diff states it too,
// since a rollout member's or a rollback's plan is built from one.
func TestPlanStatesWhetherTheEngineAppliesShardSubsets(t *testing.T) {
	cases := map[string]struct {
		engine func(changes []engine.SchemaChange) engine.Engine
		want   bool
	}{
		"engine declares it": {
			engine: func(changes []engine.SchemaChange) engine.Engine {
				return shardSubsetEngine{exemptTablesEngine: exemptTablesEngine{changes: changes}, applies: true}
			},
			want: true,
		},
		"engine declares it does not": {
			engine: func(changes []engine.SchemaChange) engine.Engine {
				return shardSubsetEngine{exemptTablesEngine: exemptTablesEngine{changes: changes}}
			},
		},
		"engine without the capability": {
			engine: func(changes []engine.SchemaChange) engine.Engine {
				return exemptTablesEngine{changes: changes}
			},
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			for _, withChanges := range []bool{false, true} {
				store := &fakePlanStore{createErr: assert.AnError}
				var changes []engine.SchemaChange
				if withChanges {
					store = &fakePlanStore{getFn: func(string) (*storage.Plan, error) { return nil, nil }, createID: 3}
					changes = []engine.SchemaChange{{Namespace: "app", TableChanges: alterUsersEmail()}}
				}
				client := exemptTablesClient(store, exemptTablesEngine{})
				client.postgresEngine = tc.engine(changes)

				resp, err := client.Plan(t.Context(), &ternv1.PlanRequest{SchemaFiles: appSchemaFiles()})
				require.NoError(t, err)
				assert.Equal(t, withChanges, store.created != nil, "only a plan with changes is stored")
				assert.Equal(t, tc.want, resp.GetAppliesShardSubsets(), "plan with changes: %t", withChanges)

				diff, err := client.PlanDiff(t.Context(), &ternv1.PlanRequest{SchemaFiles: appSchemaFiles()})
				require.NoError(t, err)
				assert.Equal(t, tc.want, diff.GetAppliesShardSubsets(), "a diff states the capability as Plan does, with changes: %t", withChanges)
			}
		})
	}
}

// A data plane whose engine applies every shard together refuses a plan
// narrowed to some shards before planning, so the refusal names the engine's
// limit rather than a plan that would run on every shard.
func TestPlanNarrowedToShardsIsRefusedByAnEngineThatAppliesEveryShardTogether(t *testing.T) {
	store := &fakePlanStore{createErr: assert.AnError}
	client := exemptTablesClient(store, exemptTablesEngine{changes: []engine.SchemaChange{{Namespace: "app", TableChanges: alterUsersEmail()}}})

	_, err := client.Plan(t.Context(), &ternv1.PlanRequest{SchemaFiles: appSchemaFiles(), NarrowToShards: []string{"-80"}})
	require.Error(t, err)
	assert.True(t, engine.IsPlanRefused(err), "the narrowing is refused as a plan refusal: %v", err)
	assert.Contains(t, err.Error(), "the postgres engine cannot apply a schema change to shards -80 before the rest of the shards")
	assert.Nil(t, store.created, "a refused plan is not stored")
}

// The data plane stores the plan before the control plane does, so the row it
// stores records the narrowing the control plane asked for, sorted and without
// repeats; the control plane then finds the same narrowing on the row.
func TestPlanNarrowedToShardsRecordsTheNarrowingOnTheStoredPlan(t *testing.T) {
	store := &fakePlanStore{getFn: func(string) (*storage.Plan, error) { return nil, nil }, createID: 4}
	client := exemptTablesClient(store, exemptTablesEngine{})
	client.postgresEngine = shardSubsetEngine{
		exemptTablesEngine: exemptTablesEngine{changes: shardedAlterUsersEmail("-80", "80-c0", "c0-")},
		applies:            true,
	}

	resp, err := client.Plan(t.Context(), &ternv1.PlanRequest{SchemaFiles: appSchemaFiles(), NarrowToShards: []string{"c0-", "-80", "c0-"}})
	require.NoError(t, err)
	assert.True(t, resp.GetAppliesShardSubsets())
	require.NotNil(t, store.created)
	assert.Equal(t, []string{"-80", "c0-"}, store.created.NarrowedToShards)
}

// shardedAlterUsersEmail is the users email column added on each named shard
// of namespace app.
func shardedAlterUsersEmail(shards ...string) []engine.SchemaChange {
	changes := make([]engine.SchemaChange, 0, len(shards))
	for _, shard := range shards {
		changes = append(changes, engine.SchemaChange{Namespace: "app", Shard: engine.Shard{Name: shard}, TableChanges: alterUsersEmail()})
	}
	return changes
}

// A data plane that shares the control plane's storage judges the narrowing
// against the shards the plan changes before it stores the row, so a plan the
// control plane would refuse never leaves a row an apply could find.
func TestPlanNarrowedOutsideTheChangingShardsIsRefusedBeforeItIsStored(t *testing.T) {
	cases := map[string]struct {
		narrowTo []string
		want     string
	}{
		"a shard the plan does not change": {
			narrowTo: []string{"-80", "c0-"},
			want:     "this plan does not change shards c0-. Name only shards the plan changes",
		},
		"every shard the plan changes": {
			narrowTo: []string{"80-c0", "-80"},
			want:     "this plan changes only shards -80, 80-c0, so narrowing it to them leaves no shard for later. Plan it without naming shards",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			store := &fakePlanStore{getFn: func(string) (*storage.Plan, error) { return nil, nil }, createID: 5}
			client := exemptTablesClient(store, exemptTablesEngine{})
			client.postgresEngine = shardSubsetEngine{
				exemptTablesEngine: exemptTablesEngine{changes: shardedAlterUsersEmail("-80", "80-c0")},
				applies:            true,
			}

			_, err := client.Plan(t.Context(), &ternv1.PlanRequest{SchemaFiles: appSchemaFiles(), NarrowToShards: tc.narrowTo})
			require.Error(t, err)
			assert.True(t, engine.IsPlanRefused(err), "the narrowing is refused as a plan refusal: %v", err)
			assert.Contains(t, err.Error(), tc.want)
			assert.Nil(t, store.created, "a refused plan is not stored")
		})
	}
}

// A plan narrowed to some shards is dispatched one named shard at a time. A
// dispatch of any other shard, of the whole target, or of the namespace
// finalizer would run work the narrowing leaves for later, so the data plane
// refuses it whatever the control plane sent.
func TestRefuseDispatchOutsideShardNarrowing(t *testing.T) {
	plan := &storage.Plan{PlanIdentifier: "plan-canary", NarrowedToShards: []string{"-80"}}
	cases := map[string]struct {
		scope dispatchScope
		want  string
	}{
		"a named shard":    {scope: dispatchScope{shard: "-80"}},
		"another shard":    {scope: dispatchScope{shard: "80-"}, want: "plan plan-canary is narrowed to shards -80, not shard 80-, so SchemaBot will not run a shard the plan leaves for later"},
		"the whole target": {scope: dispatchScope{}, want: "plan plan-canary is narrowed to shards -80, so it runs one shard at a time, and SchemaBot will not dispatch work that would run the whole target"},
		"the finalizer":    {scope: dispatchScope{finalizer: true, finalizerNamespace: "app"}, want: "plan plan-canary is narrowed to shards -80, so its namespace finalizer waits until every shard has the change, and SchemaBot will not dispatch the finalizer"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			err := refuseDispatchOutsideShardNarrowing(plan, tc.scope)
			if tc.want == "" {
				assert.NoError(t, err)
				return
			}
			assert.EqualError(t, err, tc.want)
		})
	}
	assert.NoError(t, refuseDispatchOutsideShardNarrowing(&storage.Plan{PlanIdentifier: "plan-every-shard"}, dispatchScope{}), "a plan of every shard runs any dispatch")
}
