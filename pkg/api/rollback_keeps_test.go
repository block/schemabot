package api

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/storage"
)

// An apply created an enum type, added a label to another, and added a
// column. Its rollback drops the column again, and the rollback plan lists
// the type changes it leaves in place, so the operator is not told the
// database is back where it was.
func TestExecuteRollbackPlanListsTheTypeChangesItKeeps(t *testing.T) {
	source := rollbackSourcePlan()
	source.Namespaces["payments"].Tables = []storage.TableChange{
		{Table: "mood", Operation: "create_type", DDL: "CREATE TYPE payments.mood AS ENUM ('sad', 'ok')"},
		{Table: "status", Operation: "alter_type", DDL: "ALTER TYPE payments.status ADD VALUE 'held'"},
		{Table: "users", Operation: "alter", DDL: "ALTER TABLE payments.users ADD COLUMN note text"},
	}
	svc, apply := newRollbackExemptService(&rollbackSourcePlanStore{source: source}, &ternv1.PlanResponse{
		PlanId: "plan_rollback",
		Changes: []*ternv1.SchemaChange{{
			Namespace: "payments",
			TableChanges: []*ternv1.TableChange{{
				TableName: "users", ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER,
				Ddl: "ALTER TABLE payments.users DROP COLUMN note",
			}},
		}},
	})

	resp, err := svc.ExecuteRollbackPlanForApply(t.Context(), apply)
	require.NoError(t, err)
	assert.Equal(t, []*apitypes.RollbackKeptChange{
		{Namespace: "payments", Name: "mood", DDL: "CREATE TYPE payments.mood AS ENUM ('sad', 'ok')"},
		{Namespace: "payments", Name: "status", DDL: "ALTER TYPE payments.status ADD VALUE 'held'", Label: "'held'"},
	}, resp.RollbackKeeps)
	assert.Equal(t, "plan_source", resp.RollbackKeepsPlanID, "the kept changes name the stored plan that holds them")
}

// A rollback of an apply that changed only tables keeps nothing.
func TestExecuteRollbackPlanKeepsNothingAfterTableChangesOnly(t *testing.T) {
	source := rollbackSourcePlan()
	source.Namespaces["payments"].Tables = []storage.TableChange{
		{Table: "users", Operation: "alter", DDL: "ALTER TABLE payments.users ADD COLUMN note text"},
	}
	svc, apply := newRollbackExemptService(&rollbackSourcePlanStore{source: source}, &ternv1.PlanResponse{PlanId: "plan_rollback"})

	resp, err := svc.ExecuteRollbackPlanForApply(t.Context(), apply)
	require.NoError(t, err)
	assert.Empty(t, resp.RollbackKeeps)
	assert.Empty(t, resp.RollbackKeepsPlanID)
}

// A source plan holding a set of new objects that cannot be read refuses the
// rollback before its plan is stored, so no stored rollback plan is left
// behind without a plan ID returned to the caller.
func TestExecuteRollbackPlanRefusesAnUnreadableSetBeforeStoringThePlan(t *testing.T) {
	source := rollbackSourcePlan()
	source.DatabaseType = storage.DatabaseTypePostgres
	source.Namespaces["payments"].Tables = []storage.TableChange{{
		Table: "orders", Operation: "create",
		DDL: "CREATE TYPE payments.order_status AS ENUM ('new'); CREATE TABLE billing.orders (id bigint PRIMARY KEY);",
	}}
	plans := &rollbackSourcePlanStore{source: source}
	svc, apply := newRollbackExemptService(plans, &ternv1.PlanResponse{PlanId: "plan_rollback"})
	apply.DatabaseType = storage.DatabaseTypePostgres
	database := svc.config.Databases["payments"]
	database.Type = storage.DatabaseTypePostgres
	svc.config.Databases["payments"] = database

	_, err := svc.ExecuteRollbackPlanForApply(t.Context(), apply)
	require.ErrorContains(t, err, "list the changes a rollback of apply apply_rollback keeps")
	assert.Nil(t, plans.created, "a refused rollback stores no plan")
}
