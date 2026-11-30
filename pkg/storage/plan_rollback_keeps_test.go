package storage

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// A plan's type changes are the ones a rollback leaves in place, in the order
// an apply runs them, each naming its namespace. Table changes, which the
// rollback restores, are not among them.
func TestPlanRollbackKeptChanges(t *testing.T) {
	plan := &Plan{Namespaces: map[string]*NamespacePlanData{
		"billing": {Tables: []TableChange{
			{Table: "invoices", Operation: "drop", DDL: "DROP TABLE billing.invoices"},
			{Table: "state", Operation: "alter_type", DDL: "ALTER TYPE billing.state ADD VALUE 'void'"},
		}},
		"app": {Tables: []TableChange{
			{Table: "mood", Operation: "create_type", DDL: "CREATE TYPE app.mood AS ENUM ('sad', 'ok')"},
			{Table: "users", Operation: "create", DDL: "CREATE TABLE app.users (id bigint PRIMARY KEY)"},
		}},
	}}

	assert.Equal(t, []TableChange{
		{Namespace: "app", Table: "mood", Operation: "create_type", DDL: "CREATE TYPE app.mood AS ENUM ('sad', 'ok')"},
		{Namespace: "billing", Table: "state", Operation: "alter_type", DDL: "ALTER TYPE billing.state ADD VALUE 'void'"},
	}, plan.RollbackKeptChanges())
	assert.Empty(t, (&Plan{}).RollbackKeptChanges())
}
