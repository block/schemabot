package ddl

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A table created with its row security plans as one script: the CREATE
// TABLE, then the statements that enable row security and declare its
// policies. The reader names the table, so a summary counts it as a table to
// create.
func TestCreatedTableWithRowSecurityNamesTheTable(t *testing.T) {
	p := postgresStatementParser{}
	table, ok, err := CreatedTableWithRowSecurity(p, `CREATE TABLE app.notes (id bigint PRIMARY KEY, owner text NOT NULL);
CREATE INDEX notes_owner_idx ON app.notes (owner);
ALTER TABLE "app"."notes" ENABLE ROW LEVEL SECURITY;
ALTER TABLE "app"."notes" NO FORCE ROW LEVEL SECURITY;
CREATE POLICY "notes_owner" ON "app"."notes" AS PERMISSIVE FOR ALL TO PUBLIC USING ((owner = CURRENT_USER));`)
	require.NoError(t, err)
	assert.True(t, ok)
	assert.Equal(t, "notes", table)
}

// Any other script is not a create with row security, and the reader says so
// without an error. That includes a script whose row security or index
// targets a table of the same name in another schema, or another table.
func TestCreatedTableWithRowSecurityRefusesOtherScripts(t *testing.T) {
	p := postgresStatementParser{}
	for _, script := range []string{
		"CREATE TABLE app.notes (id bigint PRIMARY KEY)",
		"CREATE TABLE app.notes (id bigint PRIMARY KEY);\nCREATE INDEX notes_id_idx ON app.notes (id);",
		"ALTER TABLE \"app\".\"notes\" ENABLE ROW LEVEL SECURITY;\nCREATE POLICY \"p\" ON \"app\".\"notes\" AS PERMISSIVE FOR ALL TO PUBLIC USING (true);",
		"CREATE TABLE app.notes (id bigint PRIMARY KEY);\nALTER TABLE \"app\".\"other\" ENABLE ROW LEVEL SECURITY;",
		"CREATE TABLE app.notes (id bigint PRIMARY KEY);\nALTER TABLE app.notes ADD COLUMN body text;",
		"CREATE TABLE app.notes (id bigint PRIMARY KEY);\nALTER TABLE \"other\".\"notes\" ENABLE ROW LEVEL SECURITY;",
		"CREATE TABLE app.notes (id bigint PRIMARY KEY);\nCREATE INDEX other_idx ON app.other (id);\nALTER TABLE \"app\".\"notes\" ENABLE ROW LEVEL SECURITY;",
		"CREATE TABLE app.notes (id bigint PRIMARY KEY);\nCREATE INDEX notes_id_idx ON other.notes (id);\nALTER TABLE \"app\".\"notes\" ENABLE ROW LEVEL SECURITY;",
	} {
		_, ok, err := CreatedTableWithRowSecurity(p, script)
		require.NoError(t, err, script)
		assert.False(t, ok, script)
	}
}
