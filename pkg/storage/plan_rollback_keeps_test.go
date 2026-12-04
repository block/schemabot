package storage

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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

	kept, err := plan.RollbackKeptChanges()
	require.NoError(t, err)
	assert.Equal(t, []TableChange{
		{Namespace: "app", Table: "mood", Operation: "create_type", DDL: "CREATE TYPE app.mood AS ENUM ('sad', 'ok')"},
		{Namespace: "billing", Table: "state", Operation: "alter_type", DDL: "ALTER TYPE billing.state ADD VALUE 'void'"},
	}, kept)
	kept, err = (&Plan{}).RollbackKeptChanges()
	require.NoError(t, err)
	assert.Empty(t, kept)
}

// A PostgreSQL plan creates an enum type together with the new tables that
// use it, as one change stored under its first table. A rollback drops the
// tables and keeps the type, so the type is returned as a kept change of its
// own. A table created on its own keeps nothing.
func TestPlanRollbackKeptChangesFindsTypesCreatedWithTables(t *testing.T) {
	plan := &Plan{DatabaseType: DatabaseTypePostgres, Namespaces: map[string]*NamespacePlanData{
		"public": {Tables: []TableChange{
			{Table: "orders", Operation: "create", DDL: "CREATE TYPE public.order_status AS ENUM ('new');\n" +
				"CREATE TABLE public.orders (id bigint PRIMARY KEY, status public.order_status);\n" +
				"CREATE TABLE public.refunds (id bigint PRIMARY KEY, status public.order_status)"},
			{Table: "notes", Operation: "create", DDL: "CREATE TABLE public.notes (id bigint PRIMARY KEY);\nCREATE INDEX notes_id_idx ON public.notes (id)"},
		}},
	}}

	kept, err := plan.RollbackKeptChanges()
	require.NoError(t, err)
	assert.Equal(t, []TableChange{
		{Namespace: "public", Table: "order_status", Operation: "create_type", DDL: "CREATE TYPE public.order_status AS ENUM ('new')"},
	}, kept)
}

// A set that creates an enum type and only adds a column of it to an existing
// table creates no table, so it is stored as an alter of that table. A
// rollback restores the table and keeps the type, so the type is still
// returned as a kept change. A plain alter keeps nothing.
func TestPlanRollbackKeptChangesFindsTypesCreatedWithAlteredTables(t *testing.T) {
	plan := &Plan{DatabaseType: DatabaseTypePostgres, Namespaces: map[string]*NamespacePlanData{
		"public": {Tables: []TableChange{
			{Table: "orders", Operation: "alter", DDL: "CREATE TYPE public.order_status AS ENUM ('new');\n" +
				"ALTER TABLE public.orders ADD COLUMN status public.order_status"},
			{Table: "notes", Operation: "alter", DDL: "ALTER TABLE public.notes ADD COLUMN body text"},
		}},
	}}

	kept, err := plan.RollbackKeptChanges()
	require.NoError(t, err)
	assert.Equal(t, []TableChange{
		{Namespace: "public", Table: "order_status", Operation: "create_type", DDL: "CREATE TYPE public.order_status AS ENUM ('new')"},
	}, kept)
}
