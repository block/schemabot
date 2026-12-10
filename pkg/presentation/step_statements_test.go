package presentation

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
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

// The progress rows that JSON and log output print read a set of new objects
// as one row per statement. The row on the step's own table keeps the step's
// progress detail; the other rows carry its identity, state, percent complete
// and times, and a step that is not a set keeps its row as it came.
func TestProgressRowsPerStatementSplitsASetIntoRows(t *testing.T) {
	set := &apitypes.TableProgressResponse{
		TaskID: "task-001", TableName: "orders", Keyspace: "app", Status: "completed", ChangeType: "create",
		StartedAt: "2026-12-04T10:00:00Z", CompletedAt: "2026-12-04T10:00:02Z", ProgressDetail: "created", PercentComplete: 100,
		DDL: "CREATE TYPE app.order_kind AS ENUM ('x', 'y'); CREATE TABLE app.orders (id bigint PRIMARY KEY, kind app.order_kind NOT NULL); CREATE INDEX orders_kind_idx ON app.orders (kind);",
	}
	plain := &apitypes.TableProgressResponse{TaskID: "task-002", TableName: "notes", Status: "completed", DDL: "ALTER TABLE app.notes ADD COLUMN body text"}

	rows := ProgressRowsPerStatement(storage.DatabaseTypePostgres, "apply-set", []*apitypes.TableProgressResponse{set, plain})
	require.Len(t, rows, 4)
	assert.Equal(t, []string{"order_kind", "orders", "orders_kind_idx", "notes"}, []string{rows[0].TableName, rows[1].TableName, rows[2].TableName, rows[3].TableName})
	assert.Equal(t, []string{"create_type", "create", "create_index"}, []string{rows[0].ChangeType, rows[1].ChangeType, rows[2].ChangeType})
	assert.Equal(t, "created", rows[1].ProgressDetail, "the step's own table carries its progress")
	for _, row := range rows[:3] {
		assert.Equal(t, "task-001", row.TaskID)
		assert.Equal(t, "completed", row.Status)
		assert.Equal(t, "app", row.Keyspace)
		assert.Equal(t, "2026-12-04T10:00:02Z", row.CompletedAt)
		assert.Equal(t, int32(100), row.PercentComplete, "a statement of a completed set is complete")
	}
	assert.Empty(t, rows[0].ProgressDetail)
	assert.Contains(t, rows[0].DDL, "CREATE TYPE app.order_kind")
	assert.Same(t, plain, rows[3], "a step that is not a set keeps its row")
}

// A set stopped part-way reports its percent on the step's own table only. The
// statements commit together, so the type and index rows have no progress of
// their own until the step completes, and the log output prints none for them.
func TestProgressRowsPerStatementKeepsAnUnfinishedSetsPercentOnItsOwnRow(t *testing.T) {
	set := &apitypes.TableProgressResponse{
		TaskID: "task-001", TableName: "orders", Keyspace: "app", Status: "stopped", ChangeType: "create", PercentComplete: 40,
		DDL: "CREATE TYPE app.order_kind AS ENUM ('x', 'y'); CREATE TABLE app.orders (id bigint PRIMARY KEY, kind app.order_kind NOT NULL); CREATE INDEX orders_kind_idx ON app.orders (kind);",
	}

	rows := ProgressRowsPerStatement(storage.DatabaseTypePostgres, "apply-set", []*apitypes.TableProgressResponse{set})
	require.Len(t, rows, 3)
	assert.Equal(t, []string{"order_kind", "orders", "orders_kind_idx"}, []string{rows[0].TableName, rows[1].TableName, rows[2].TableName})
	assert.Equal(t, []int32{0, 40, 0}, []int32{rows[0].PercentComplete, rows[1].PercentComplete, rows[2].PercentComplete})
	for _, row := range rows {
		assert.Equal(t, "stopped", row.Status)
	}
}
