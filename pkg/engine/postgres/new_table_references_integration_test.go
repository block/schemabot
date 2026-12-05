//go:build integration

package postgres

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/schema"
)

// linkedNewTableFiles declares two new tables, one file each, where posts has
// a foreign key to categories, and a new table no key connects to them.
var linkedNewTableFiles = map[string]string{
	"categories.sql": `CREATE TABLE categories (id bigint PRIMARY KEY, name text NOT NULL);`,
	"posts.sql": `CREATE TABLE posts (
    id bigint PRIMARY KEY,
    category_id bigint NOT NULL REFERENCES categories (id)
);
CREATE INDEX posts_category_id_idx ON posts (category_id);`,
	"notes.sql": `CREATE TABLE notes (id bigint PRIMARY KEY, body text);`,
}

// A change adds two new tables in their own files, one with a foreign key to
// the other. The plan holds them as one change, the referenced table first,
// and the apply creates both in one transaction; a fresh plan is then empty.
// A new table no key connects to them stays a change of its own.
func TestEngineCreatesNewTablesThatReferenceEachOtherInOneChange(t *testing.T) {
	const database = "new_tables_fk_set_test"
	dsn, db, eng, plan, err := planSetAgainst(t, database, "", linkedNewTableFiles)
	require.NoError(t, err)

	parser, err := ddl.ParserForDialect(schema.DialectPostgres)
	require.NoError(t, err)
	require.Len(t, plan.Changes, 1)
	var tables []string
	var set *ddl.NewObjectSet
	for _, tc := range plan.Changes[0].TableChanges {
		tables = append(tables, tc.Table)
		if parsed, isSet, err := ddl.ReadNewObjectSet(parser, tc.DDL); err == nil && isSet {
			set = &parsed
		}
	}
	assert.Equal(t, []string{"categories", "notes"}, tables, "posts travels inside the change named after categories")
	require.NotNil(t, set, "one change creates the linked tables together")
	assert.Empty(t, set.Types)
	assert.Equal(t, []string{"categories", "posts"}, set.Tables)
	require.Len(t, set.Statements, 3)
	assert.Contains(t, set.Statements[2], "posts_category_id_idx")

	outcomes := applyPlannedSteps(t, eng, dsn, plan)
	require.Len(t, outcomes, 2)
	for _, outcome := range outcomes {
		assert.Equal(t, engine.StateCompleted, outcome.State, outcome.ErrorMessage)
	}
	for _, name := range []string{"categories", "posts", "posts_category_id_idx", "notes"} {
		assert.True(t, relationExists(t, db, name), "%s exists", name)
	}
	_, err = db.ExecContext(t.Context(), `INSERT INTO public.posts (id, category_id) VALUES (1, 7)`)
	require.Error(t, err, "the foreign key binds posts to categories")

	replan, err := eng.Plan(t.Context(), &engine.PlanRequest{
		Database:    database,
		SchemaFiles: schema.SchemaFiles{"public": {Files: linkedNewTableFiles}},
		Credentials: &engine.Credentials{DSN: dsn},
	})
	require.NoError(t, err)
	assert.Empty(t, replan.Changes)
}

// Two new tables whose foreign keys reference each other have no order to be
// created in. Each is blocked under Cannot apply with its file, naming both
// tables and the way out, not as a key to a table the target lacks, and a new
// table outside the cycle still plans its create.
func TestEnginePlanBlocksNewTablesInAForeignKeyCycle(t *testing.T) {
	files := map[string]string{
		"teams.sql": `CREATE TABLE teams (
    id bigint PRIMARY KEY,
    owner_id bigint REFERENCES users (id)
);`,
		"users.sql": `CREATE TABLE users (
    id bigint PRIMARY KEY,
    team_id bigint REFERENCES teams (id)
);`,
		"tags.sql": `CREATE TABLE tags (id bigint PRIMARY KEY);`,
	}
	_, _, _, plan, err := planSetAgainst(t, "new_tables_fk_cycle_test", "", files)
	require.NoError(t, err)
	cycle := "These new tables form a foreign key cycle: `teams` references `users` and `users` references `teams`."
	blocked := blockedReasons(t, plan)
	require.Len(t, blocked, 2, "each table of the cycle is blocked: %v", blocked)
	assert.True(t, strings.HasPrefix(blocked["teams"], "public/teams.sql: "+cycle), blocked["teams"])
	assert.True(t, strings.HasPrefix(blocked["users"], "public/users.sql: "+cycle), blocked["users"])
	for _, reason := range blocked {
		assert.NotContains(t, reason, "does not exist")
	}
	assert.Equal(t, []string{"CREATE TABLE public.tags (id bigint PRIMARY KEY)"}, plannedStatements(plan))
}

// An existing accounts table gains a foreign key to new teams, and teams and
// users reference each other. accounts is not part of the cycle, but its
// change can't plan until the cycle is gone, so it is blocked under Cannot
// apply beside the cycle's tables and is never proposed for a drop.
func TestEnginePlanBlocksAnExistingTableThatReferencesANewCycle(t *testing.T) {
	files := map[string]string{
		"accounts.sql": `CREATE TABLE accounts (
    id bigint PRIMARY KEY,
    team_id bigint REFERENCES teams (id)
);`,
		"teams.sql": `CREATE TABLE teams (
    id bigint PRIMARY KEY,
    owner_id bigint REFERENCES users (id)
);`,
		"users.sql": `CREATE TABLE users (
    id bigint PRIMARY KEY,
    team_id bigint REFERENCES teams (id)
);`,
	}
	_, _, _, plan, err := planSetAgainst(t, "existing_table_refs_fk_cycle_test",
		`CREATE TABLE public.accounts (id bigint PRIMARY KEY)`, files)
	require.NoError(t, err)
	blocked := blockedReasons(t, plan)
	require.Len(t, blocked, 3, "accounts is blocked with the cycle's tables: %v", blocked)
	assert.Equal(t, "public/accounts.sql: `accounts` references new tables that form a foreign key cycle: `teams` references `users` and `users` references `teams`. "+
		"SchemaBot can't plan `accounts` until the cycle is gone. Leave one of the cycle's keys out, apply, then add that key in a later change.", blocked["accounts"])
	assert.True(t, strings.HasPrefix(blocked["teams"], "public/teams.sql: These new tables form a foreign key cycle"), blocked["teams"])
	for _, statement := range plannedStatements(plan) {
		assert.NotContains(t, statement, "DROP TABLE", "a blocked table is never dropped")
	}
}

// An existing table gains a foreign key to a table the same change creates,
// as a Rails add_reference does. The new table is created first, so the
// change that adds the key finds it, and both apply in one plan.
func TestEngineAddsAKeyFromAnExistingTableToANewOne(t *testing.T) {
	files := map[string]string{
		"accounts.sql": `CREATE TABLE accounts (
    id bigint PRIMARY KEY,
    team_id bigint REFERENCES zteams (id)
);`,
		"zteams.sql": `CREATE TABLE zteams (id bigint PRIMARY KEY);`,
	}
	dsn, db, eng, plan, err := planSetAgainst(t, "existing_table_fk_to_new_test",
		`CREATE TABLE public.accounts (id bigint PRIMARY KEY)`, files)
	require.NoError(t, err)
	require.Len(t, plan.Changes, 1)
	require.NotEmpty(t, plan.Changes[0].TableChanges)
	first := plan.Changes[0].TableChanges[0]
	assert.Equal(t, "zteams", first.Table, "the new table is created before the change that references it")
	assert.Equal(t, ddl.StatementCreateTable, first.Operation)

	outcomes := applyPlannedSteps(t, eng, dsn, plan)
	for _, outcome := range outcomes {
		assert.Equal(t, engine.StateCompleted, outcome.State, outcome.ErrorMessage)
	}
	assert.True(t, relationExists(t, db, "zteams"))
	var keys int
	require.NoError(t, db.QueryRowContext(t.Context(),
		`SELECT count(*) FROM pg_constraint WHERE conrelid = 'public.accounts'::regclass AND contype = 'f' AND confrelid = 'public.zteams'::regclass`).Scan(&keys))
	assert.Equal(t, 1, keys)
}

// Row security keeps a foreign key and the new table it references out of one
// change. A file that declares row security is planned against the tables the
// target already holds, so a key from it to a new table blocks that file's
// table under Cannot apply, naming the table to apply first, while the new
// table plans its create. A new table that references a new table with row
// security is blocked the same way, since that table is created in a change
// of its own.
func TestEnginePlanBlocksAKeyRowSecurityKeepsFromItsNewTable(t *testing.T) {
	t.Run("referring file declares row security", func(t *testing.T) {
		files := map[string]string{
			"documents.sql": "CREATE TABLE documents (id bigint PRIMARY KEY, folder_id bigint REFERENCES folders (id));\n" +
				"ALTER TABLE documents ENABLE ROW LEVEL SECURITY;\n" +
				"CREATE POLICY readers ON documents FOR SELECT USING (id = 1);\n",
			"notes.sql": "CREATE TABLE notes (id bigint PRIMARY KEY, folder_id bigint REFERENCES folders (id));\n" +
				"ALTER TABLE notes ENABLE ROW LEVEL SECURITY;\n" +
				"CREATE POLICY readers ON notes FOR SELECT USING (id = 1);\n",
			"folders.sql": "CREATE TABLE folders (id bigint PRIMARY KEY);",
		}
		_, _, _, plan, err := planSetAgainst(t, "rls_referrer_new_table_test", `
  CREATE TABLE public.documents (id bigint PRIMARY KEY);
  ALTER TABLE public.documents ENABLE ROW LEVEL SECURITY;
  CREATE POLICY readers ON public.documents FOR SELECT USING (id = 1);
  CREATE TABLE public.notes (id bigint PRIMARY KEY);
  ALTER TABLE public.notes ENABLE ROW LEVEL SECURITY;
  CREATE POLICY readers ON public.notes FOR SELECT USING (id = 1);`, files)
		require.NoError(t, err)
		assert.Equal(t, map[string]string{
			"documents": "public/documents.sql: `documents` declares row security and references `folders`, which this change creates. Apply `folders` first, then `documents`.",
			"notes":     "public/notes.sql: `notes` declares row security and references `folders`, which this change creates. Apply `folders` first, then `notes`.",
		}, blockedReasons(t, plan))
		assert.Equal(t, []string{"CREATE TABLE public.folders (id bigint PRIMARY KEY)"}, plannedStatements(plan),
			"the new table plans, and neither existing table is dropped")
	})

	t.Run("referenced table declares row security", func(t *testing.T) {
		files := map[string]string{
			"folders.sql": "CREATE TABLE folders (id bigint PRIMARY KEY);\n" +
				"ALTER TABLE folders ENABLE ROW LEVEL SECURITY;\n" +
				"CREATE POLICY readers ON folders FOR SELECT USING (id = 1);\n",
			"documents.sql": "CREATE TABLE documents (id bigint PRIMARY KEY, folder_id bigint REFERENCES folders (id));",
		}
		_, _, _, plan, err := planSetAgainst(t, "new_table_refs_rls_table_test", "", files)
		require.NoError(t, err)
		assert.Equal(t, map[string]string{
			"documents": "public/documents.sql: `documents` references `folders`, which this change creates with row security in a change of its own. Apply `folders` first, then `documents`.",
		}, blockedReasons(t, plan))
		planned := plannedStatements(plan)
		require.NotEmpty(t, planned)
		assert.Contains(t, planned[0], "CREATE TABLE public.folders", "the table with row security plans its create")
	})
}
