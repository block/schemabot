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
