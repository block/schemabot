package api

import (
	"context"
	"maps"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/engine"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
)

// scopedRollbackClient answers a rollback re-plan the way an engine does:
// the full plan until the request withholds the drifted table, then the plan
// without it, through either the storing Plan call or the PlanDiff call that
// stores nothing. It records every request and which call it came through.
// A rollback never asks for the storing call: it stores the diff it checked.
type scopedRollbackClient struct {
	mockTernClient
	withheld string
	full     *ternv1.PlanResponse
	scoped   *ternv1.PlanResponse
	requests []*ternv1.PlanRequest
	calls    []string
}

func (c *scopedRollbackClient) answer(req *ternv1.PlanRequest) *ternv1.PlanResponse {
	c.requests = append(c.requests, req)
	if slices.Contains(req.GetIgnoreTables(), c.withheld) {
		return c.scoped
	}
	return c.full
}

func (c *scopedRollbackClient) Plan(_ context.Context, req *ternv1.PlanRequest) (*ternv1.PlanResponse, error) {
	c.calls = append(c.calls, "plan")
	return c.answer(req), nil
}

func (c *scopedRollbackClient) PlanDiff(_ context.Context, req *ternv1.PlanRequest) (*ternv1.PlanDiffResponse, error) {
	c.calls = append(c.calls, "diff")
	resp := c.answer(req)
	return &ternv1.PlanDiffResponse{Changes: resp.GetChanges(), Shards: resp.GetShards(), ExemptTables: resp.GetExemptTables()}, nil
}

func rollbackUsersChange() *ternv1.TableChange {
	return &ternv1.TableChange{
		TableName: "users", ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER,
		Ddl: "ALTER TABLE `users` DROP COLUMN `note`",
	}
}

// An apply added a column to users. Since then a column was added to orders
// outside SchemaBot, so the captured originals differ from orders too. The
// rollback re-plans with orders withheld, runs only the users change, and
// names orders as a table it leaves as it is, instead of dropping the column
// nobody asked it to.
func TestExecuteRollbackPlanLeavesAloneTheTablesTheApplyDidNotChange(t *testing.T) {
	plans := &rollbackSourcePlanStore{source: rollbackSourcePlan()}
	client := &scopedRollbackClient{
		withheld: "orders",
		full: &ternv1.PlanResponse{
			PlanId: "plan_rollback_full",
			Changes: []*ternv1.SchemaChange{{
				Namespace: "payments",
				TableChanges: []*ternv1.TableChange{
					{TableName: "orders", ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER, Ddl: "ALTER TABLE `orders` DROP COLUMN `rush`"},
					rollbackUsersChange(),
				},
			}},
		},
		scoped: &ternv1.PlanResponse{
			PlanId: "plan_rollback",
			Changes: []*ternv1.SchemaChange{{
				Namespace:    "payments",
				TableChanges: []*ternv1.TableChange{rollbackUsersChange()},
			}},
			ExemptTables: []*ternv1.ExemptTables{{
				Namespace: "payments",
				Tables:    []string{"flyway_schema_history", "orders"},
				Reason:    engine.ExemptReasonIgnoreTables,
			}},
		},
	}
	svc, apply := newRollbackExemptServiceWithClient(plans, client)

	resp, err := svc.ExecuteRollbackPlanForApply(t.Context(), apply)
	require.NoError(t, err)

	assert.Equal(t, []string{"diff", "diff"}, client.calls,
		"the rollback stores the diff it checked and never asks the data plane to store a plan")
	require.Len(t, client.requests, 2)
	assert.Equal(t, []string{"flyway_schema_history"}, client.requests[0].GetIgnoreTables())
	for _, req := range client.requests[1:] {
		assert.Equal(t, []string{"flyway_schema_history", "orders"}, req.GetIgnoreTables(),
			"the re-plan withholds the drifted table on top of the recorded entries")
	}

	require.NotEmpty(t, resp.PlanID)
	assert.NotEqual(t, "plan_rollback", resp.PlanID, "the plan identifier is minted for the checked diff")
	require.Len(t, resp.Changes, 1)
	require.Len(t, resp.Changes[0].TableChanges, 1)
	assert.Equal(t, "ALTER TABLE `users` DROP COLUMN `note`", resp.Changes[0].TableChanges[0].DDL)
	assert.Equal(t, []*apitypes.RollbackLeftTable{{Namespace: "payments", Name: "orders"}}, resp.RollbackLeavesAlone)
	require.Len(t, resp.ExemptTables, 1)
	assert.Equal(t, []string{"flyway_schema_history"}, resp.ExemptTables[0].Tables,
		"a table withheld only to scope the rollback is not reported as withheld by ignore_tables")

	require.NotNil(t, plans.created)
	assert.Equal(t, resp.PlanID, plans.created.PlanIdentifier)
	changes := plans.created.FlatDDLChanges()
	require.Len(t, changes, 1)
	assert.Equal(t, "users", changes[0].Table)
	assert.Equal(t, []string{"flyway_schema_history", "orders"}, plans.created.IgnoreTables(),
		"the rollback's stored plan withholds the drifted table, so a re-plan of it plans the same statements")
}

// When withholding the drifted tables changes what the rollback plans for
// the tables the apply did change, the rollback is refused rather than run
// with a reversal nobody saw.
func TestExecuteRollbackPlanRefusesWhenScopingChangesTheReversal(t *testing.T) {
	plans := &rollbackSourcePlanStore{source: rollbackSourcePlan()}
	orders := &ternv1.TableChange{TableName: "orders", ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER, Ddl: "ALTER TABLE `orders` DROP COLUMN `rush`"}
	tests := []struct {
		name   string
		scoped []*ternv1.TableChange
	}{
		{
			name: "the apply's table is planned differently",
			scoped: []*ternv1.TableChange{{
				TableName: "users", ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER,
				Ddl: "ALTER TABLE `users` DROP COLUMN `note`, DROP INDEX `users_note`",
			}},
		},
		{
			name:   "the drifted table is still planned",
			scoped: []*ternv1.TableChange{orders, rollbackUsersChange()},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			client := &scopedRollbackClient{
				withheld: "orders",
				full: &ternv1.PlanResponse{PlanId: "plan_rollback_full", Changes: []*ternv1.SchemaChange{{
					Namespace: "payments", TableChanges: []*ternv1.TableChange{orders, rollbackUsersChange()},
				}}},
				scoped: &ternv1.PlanResponse{PlanId: "plan_rollback", Changes: []*ternv1.SchemaChange{{
					Namespace: "payments", TableChanges: tc.scoped,
				}}},
			}
			svc, apply := newRollbackExemptServiceWithClient(plans, client)

			_, err := svc.ExecuteRollbackPlanForApply(t.Context(), apply)

			assert.NotContains(t, client.calls, "plan", "a rollback that could not be scoped plans nothing that is stored")
			require.Error(t, err)
			assert.Equal(t, `rollback plan for database "payments" (staging): leaving out the tables apply apply_rollback did not change (payments.orders) also changed the plan for the tables it did, `+
				"so SchemaBot can't roll back only this apply. To undo it, revert its schema files in a new pull request", err.Error())
			assert.True(t, IsTerminalControlError(err))
			assert.Nil(t, plans.created, "a rollback that could not be scoped is not stored")
		})
	}
}

// A scoped rollback's schema files no longer declare the tables it leaves
// alone, in any namespace, since an ignore_tables entry withholds its name in
// every namespace. A PostgreSQL file on such a table is left out whole, its
// index, row security, policy and policy comment included. A MySQL file keeps
// the statements on its other tables. Every other file is passed through as
// it was captured.
// On a sharded keyspace the full rollback runs the users change on shard -80.
// Withholding the drifted table moves the same statement to shard 80-. The
// SQL is the same, but it runs on a different shard than the plan the
// rollback was scoped from, so the scoped plan is refused.
func TestRollbackScopeRefusesTheSameStatementOnAnotherShard(t *testing.T) {
	source := rollbackSourcePlan()
	onShard := func(shard string) *ternv1.PlanDiffResponse {
		return &ternv1.PlanDiffResponse{Shards: []*ternv1.ShardPlan{{
			Shard: shard, Namespace: "payments", Changes: []*ternv1.TableChange{rollbackUsersChange()},
		}}}
	}

	err := rollbackScopeKeptSourceChanges(onShard("-80"), onShard("80-"), source, nil)
	require.Error(t, err)
	assert.Equal(t, "the scoped plan changes table payments.users differently", err.Error())

	require.NoError(t, rollbackScopeKeptSourceChanges(onShard("-80"), onShard("-80"), source, nil),
		"the same statement on the same shard is the same plan")
}

func TestWithoutRollbackLeftTablesStripsOnlyTheLeftTables(t *testing.T) {
	tests := []struct {
		name         string
		databaseType string
		files        map[string]map[string]string
		want         map[string]map[string]string
	}{
		{
			name:         "mysql",
			databaseType: "mysql",
			files: map[string]map[string]string{
				"payments": {
					"orders.sql": "CREATE TABLE `orders` (`id` bigint NOT NULL, PRIMARY KEY (`id`));\n",
					"shop.sql": "CREATE TABLE `orders` (`id` bigint NOT NULL, PRIMARY KEY (`id`));\n" +
						"CREATE TABLE `users` (`id` bigint NOT NULL, PRIMARY KEY (`id`));\n",
					"vschema.json": `{"sharded": false}`,
				},
				"ledger": {
					"orders.sql":  "CREATE TABLE `orders` (`id` bigint NOT NULL, PRIMARY KEY (`id`));\n",
					"entries.sql": "CREATE TABLE `entries` (`id` bigint NOT NULL, PRIMARY KEY (`id`));\n",
				},
				"audit": {
					"events.sql": "CREATE TABLE `events` (`id` bigint NOT NULL, PRIMARY KEY (`id`));\n",
				},
			},
			want: map[string]map[string]string{
				"payments": {
					"shop.sql":     "CREATE TABLE `users` (`id` bigint NOT NULL, PRIMARY KEY (`id`));\n",
					"vschema.json": `{"sharded": false}`,
				},
				"ledger": {
					"entries.sql": "CREATE TABLE `entries` (`id` bigint NOT NULL, PRIMARY KEY (`id`));\n",
				},
				"audit": {
					"events.sql": "CREATE TABLE `events` (`id` bigint NOT NULL, PRIMARY KEY (`id`));\n",
				},
			},
		},
		{
			name:         "postgres",
			databaseType: "postgres",
			files: map[string]map[string]string{
				"payments": {
					"mood.sql": "CREATE TYPE mood AS ENUM ('ok');\n",
					"orders.sql": "CREATE TABLE orders (id bigint PRIMARY KEY);\n" +
						"CREATE INDEX orders_id_idx ON orders (id);\n" +
						"ALTER TABLE orders ENABLE ROW LEVEL SECURITY;\n" +
						"CREATE POLICY readers ON orders FOR SELECT USING (true);\n" +
						"COMMENT ON POLICY readers ON orders IS 'Everyone reads';\n",
					"users.sql": "CREATE TABLE users (id bigint PRIMARY KEY, feeling mood);\n",
				},
				"ledger": {
					"orders.sql": "CREATE TABLE orders (id bigint PRIMARY KEY);\n",
				},
			},
			want: map[string]map[string]string{
				"payments": {
					"mood.sql":  "CREATE TYPE mood AS ENUM ('ok');\n",
					"users.sql": "CREATE TABLE users (id bigint PRIMARY KEY, feeling mood);\n",
				},
				"ledger": {},
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			files := make(map[string]*ternv1.SchemaFiles, len(tc.files))
			captured := make(map[string]map[string]string, len(tc.files))
			for ns, nsFiles := range tc.files {
				files[ns] = &ternv1.SchemaFiles{Files: nsFiles}
				captured[ns] = maps.Clone(nsFiles)
			}
			scoped, err := withoutRollbackLeftTables(tc.databaseType, files, []string{"orders"})
			require.NoError(t, err)
			got := make(map[string]map[string]string, len(scoped))
			for ns, nsFiles := range scoped {
				got[ns] = nsFiles.GetFiles()
				if got[ns] == nil {
					got[ns] = map[string]string{}
				}
			}
			assert.Equal(t, tc.want, got)
			for ns, nsFiles := range files {
				assert.Equal(t, captured[ns], nsFiles.GetFiles(), "the captured files of %s are not modified", ns)
			}
		})
	}

	_, err := withoutRollbackLeftTables("postgres", map[string]*ternv1.SchemaFiles{
		"payments": {Files: map[string]string{"orders.sql": "CREATE VIEW recent AS SELECT 1;\n"}},
	}, []string{"orders"})
	require.Error(t, err, "a file the engine would refuse is not passed through unattributed")
	assert.Contains(t, err.Error(), `namespace "payments" file "orders.sql"`)
}
