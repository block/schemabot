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
// without it. It records every request.
type scopedRollbackClient struct {
	mockTernClient
	withheld string
	full     *ternv1.PlanResponse
	scoped   *ternv1.PlanResponse
	requests []*ternv1.PlanRequest
}

func (c *scopedRollbackClient) Plan(_ context.Context, req *ternv1.PlanRequest) (*ternv1.PlanResponse, error) {
	c.requests = append(c.requests, req)
	if slices.Contains(req.GetIgnoreTables(), c.withheld) {
		return c.scoped, nil
	}
	return c.full, nil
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

	require.Len(t, client.requests, 2)
	assert.Equal(t, []string{"flyway_schema_history"}, client.requests[0].GetIgnoreTables())
	assert.Equal(t, []string{"flyway_schema_history", "orders"}, client.requests[1].GetIgnoreTables(),
		"the re-plan withholds the drifted table on top of the recorded entries")

	assert.Equal(t, "plan_rollback", resp.PlanID)
	require.Len(t, resp.Changes, 1)
	require.Len(t, resp.Changes[0].TableChanges, 1)
	assert.Equal(t, "ALTER TABLE `users` DROP COLUMN `note`", resp.Changes[0].TableChanges[0].DDL)
	assert.Equal(t, []*apitypes.RollbackLeftTable{{Namespace: "payments", Name: "orders"}}, resp.RollbackLeavesAlone)
	require.Len(t, resp.ExemptTables, 1)
	assert.Equal(t, []string{"flyway_schema_history"}, resp.ExemptTables[0].Tables,
		"a table withheld only to scope the rollback is not reported as withheld by ignore_tables")

	require.NotNil(t, plans.created)
	assert.Equal(t, "plan_rollback", plans.created.PlanIdentifier)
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

			require.Error(t, err)
			assert.Equal(t, `rollback plan for database "payments" (staging): leaving out the tables apply apply_rollback did not change (payments.orders) also changed the plan for the tables it did, `+
				"so SchemaBot can't roll back only this apply. To undo it, revert its schema files in a new pull request", err.Error())
			assert.True(t, IsTerminalControlError(err))
			assert.Nil(t, plans.created, "a rollback that could not be scoped is not stored")
		})
	}
}

// A scoped rollback's schema files no longer declare the tables it leaves
// alone: a file on only such a table is left out, a file that also declares
// another table keeps that table's statements, and every other file is passed
// through as it was captured.
func TestWithoutRollbackLeftTablesStripsOnlyTheLeftTables(t *testing.T) {
	left := []*apitypes.RollbackLeftTable{{Namespace: "payments", Name: "orders"}}
	tests := []struct {
		name         string
		databaseType string
		files        map[string]string
		want         map[string]string
	}{
		{
			name:         "mysql",
			databaseType: "mysql",
			files: map[string]string{
				"orders.sql":   "CREATE TABLE `orders` (`id` bigint NOT NULL, PRIMARY KEY (`id`));\n",
				"users.sql":    "CREATE TABLE `users` (`id` bigint NOT NULL, PRIMARY KEY (`id`));\n",
				"vschema.json": `{"sharded": false}`,
			},
			want: map[string]string{
				"users.sql":    "CREATE TABLE `users` (`id` bigint NOT NULL, PRIMARY KEY (`id`));\n",
				"vschema.json": `{"sharded": false}`,
			},
		},
		{
			name:         "postgres",
			databaseType: "postgres",
			files: map[string]string{
				"schema.sql": "CREATE TYPE mood AS ENUM ('ok');\n" +
					"CREATE TABLE orders (id bigint PRIMARY KEY);\n" +
					"CREATE INDEX orders_id_idx ON orders (id);\n" +
					"ALTER TABLE orders ADD CONSTRAINT orders_id_positive CHECK (id > 0);\n" +
					"CREATE TABLE users (id bigint PRIMARY KEY, feeling mood);\n",
				"users_idx.sql": "CREATE INDEX users_id_idx ON users (id);\n",
			},
			want: map[string]string{
				"schema.sql":    "CREATE TYPE mood AS ENUM ('ok');\n\nCREATE TABLE users (id bigint PRIMARY KEY, feeling mood);\n",
				"users_idx.sql": "CREATE INDEX users_id_idx ON users (id);\n",
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			captured := maps.Clone(tc.files)
			files := map[string]*ternv1.SchemaFiles{
				"payments": {Files: tc.files},
				"ledger":   {Files: map[string]string{"orders.sql": "CREATE TABLE orders (id bigint PRIMARY KEY);\n"}},
			}
			scoped, err := withoutRollbackLeftTables(tc.databaseType, files, left)
			require.NoError(t, err)
			assert.Equal(t, tc.want, scoped["payments"].GetFiles())
			assert.Equal(t, files["ledger"].GetFiles(), scoped["ledger"].GetFiles(),
				"a table of the same name in another namespace stays declared")
			assert.Equal(t, captured, files["payments"].GetFiles(), "the captured files are not modified")
		})
	}

	_, err := withoutRollbackLeftTables("mysql", map[string]*ternv1.SchemaFiles{"ledger": {}}, left)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "[payments]")
}
