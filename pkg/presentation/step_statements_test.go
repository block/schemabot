package presentation

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/storage"
)

// A set of new objects reads as one row per statement, named after the object
// each creates, with the step's progress and error on the row for the step's
// own table. Every other step keeps its single row.
func TestStepStatementsReadsASetAsOneRowPerObject(t *testing.T) {
	t.Run("a type, its table and an index", func(t *testing.T) {
		stmts, err := StepStatements(storage.DatabaseTypePostgres, "orders",
			"CREATE TYPE app.order_kind AS ENUM ('x', 'y'); CREATE TABLE app.orders (id bigint PRIMARY KEY, kind app.order_kind NOT NULL); CREATE INDEX orders_kind_idx ON app.orders (kind);")
		require.NoError(t, err)
		require.Len(t, stmts, 3)
		assert.Equal(t, "order_kind", stmts[0].Object)
		assert.Contains(t, stmts[0].DDL, "CREATE TYPE app.order_kind")
		assert.Equal(t, "create_type", stmts[0].ChangeType)
		assert.Equal(t, "orders", stmts[1].Object)
		assert.True(t, stmts[1].CarriesStep, "the step's own table carries its progress and error")
		assert.Equal(t, "orders_kind_idx", stmts[2].Object)
		assert.False(t, stmts[0].CarriesStep)
		assert.False(t, stmts[2].CarriesStep)
	})

	t.Run("tables a foreign key connects", func(t *testing.T) {
		stmts, err := StepStatements(storage.DatabaseTypePostgres, "owners",
			"CREATE TABLE app.owners (id bigint PRIMARY KEY); CREATE TABLE app.items (id bigint PRIMARY KEY, owner_id bigint NOT NULL REFERENCES app.owners (id));")
		require.NoError(t, err)
		require.Len(t, stmts, 2)
		assert.Equal(t, []string{"owners", "items"}, []string{stmts[0].Object, stmts[1].Object})
		assert.True(t, stmts[0].CarriesStep)
		assert.False(t, stmts[1].CarriesStep)
	})

	for _, tc := range []struct{ name, databaseType, table, ddl string }{
		{"one statement", storage.DatabaseTypePostgres, "orders", "ALTER TABLE app.orders ADD COLUMN note text;"},
		{"a table created with its indexes", storage.DatabaseTypePostgres, "orders", "CREATE TABLE app.orders (id bigint PRIMARY KEY, note text); CREATE INDEX orders_note_idx ON app.orders (note);"},
		{"a MySQL step", storage.DatabaseTypeMySQL, "orders", "CREATE TABLE orders (id bigint PRIMARY KEY); CREATE TABLE items (id bigint PRIMARY KEY);"},
	} {
		t.Run(tc.name+" keeps its single row", func(t *testing.T) {
			stmts, err := StepStatements(tc.databaseType, tc.table, tc.ddl)
			require.NoError(t, err)
			assert.Nil(t, stmts)
		})
	}

	t.Run("a set that does not touch the step's table", func(t *testing.T) {
		_, err := StepStatements(storage.DatabaseTypePostgres, "invoices",
			"CREATE TABLE app.owners (id bigint PRIMARY KEY); CREATE TABLE app.items (id bigint PRIMARY KEY, owner_id bigint NOT NULL REFERENCES app.owners (id));")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "invoices")
	})
}
