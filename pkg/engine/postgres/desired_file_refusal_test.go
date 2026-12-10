package postgres

import (
	"errors"
	"testing"

	"github.com/block/pg-sprite/pkg/schemadiff"
	pgstatement "github.com/block/pg-sprite/pkg/statement"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/schema"
)

// refusedSchemaFiles parses files the way a plan does and returns its refusal.
func refusedSchemaFiles(t *testing.T, files schema.SchemaFiles) *engine.PlanRefusedError {
	t.Helper()
	_, err := parseSchemaFiles(&engine.PlanRequest{SchemaFiles: files})
	var refused *engine.PlanRefusedError
	require.ErrorAs(t, err, &refused)
	return refused
}

// Schema files that hold statements SchemaBot cannot plan, spread over two
// files and two schemas, are refused together: every refused statement is
// listed at its file and line with what to change, so the author fixes them
// all in one edit instead of finding them one plan at a time.
func TestPlanRefusesEveryRefusedStatementInEveryFile(t *testing.T) {
	refused := refusedSchemaFiles(t, schema.SchemaFiles{
		"public": {Files: map[string]string{
			"f1_a.sql": "CREATE TABLE f1_a (id bigint PRIMARY KEY);\n" +
				"COMMENT ON TABLE f1_a IS 'audit';\n" +
				"CREATE TRIGGER f1_a_touch BEFORE UPDATE ON f1_a FOR EACH ROW EXECUTE FUNCTION touch();\n",
			"f1_b.sql": "CREATE TABLE f1_b (id bigint PRIMARY KEY);\n" +
				"\n" +
				"CREATE VIEW f1_b_ids AS SELECT id FROM f1_b;\n",
		}},
		"billing": {Files: map[string]string{
			"invoices.sql": "CREATE TABLE invoices (id bigint PRIMARY KEY);\n" +
				"CREATE INDEX CONCURRENTLY invoices_id_idx ON invoices (id);\n",
		}},
	})

	type located struct {
		File    string
		Line    int
		Message string
	}
	var got []located
	for _, problem := range refused.Problems {
		got = append(got, located{problem.File, problem.Line, problem.Message})
	}
	assert.Equal(t, []located{
		{"billing/invoices.sql", 2, "SchemaBot chooses how to build each index. Remove CONCURRENTLY from the statement."},
		{"public/f1_a.sql", 2, "SchemaBot doesn't manage this comment. Remove the statement from the file, and manage the comment outside SchemaBot."},
		{"public/f1_a.sql", 3, "SchemaBot doesn't manage this trigger. Remove the statement from the file, and manage the trigger outside SchemaBot."},
		{"public/f1_b.sql", 3, "SchemaBot doesn't manage this view. Remove the statement from the file, and manage the view outside SchemaBot."},
	}, got)
	assert.Equal(t, "COMMENT ON TABLE f1_a IS 'audit'", refused.Problems[1].Statement)
	assert.Equal(t, "CREATE VIEW f1_b_ids AS SELECT id FROM f1_b", refused.Problems[3].Statement)

	text := refused.Error()
	assert.Contains(t, text, "SchemaBot can't plan the schema files. Fix these 4 problems, then plan again:")
	assert.Contains(t, text, "\n- public/f1_a.sql, line 3: SchemaBot doesn't manage this trigger.")
	assert.Contains(t, text, "\n- public/f1_b.sql, line 3: ")
}

// A syntax error and a file-level refusal are listed beside the refused
// statements of other files, not instead of them.
func TestPlanListsSyntaxErrorsAndFileRefusalsTogether(t *testing.T) {
	refused := refusedSchemaFiles(t, schema.SchemaFiles{
		"public": {Files: map[string]string{
			"broken.sql":  "CREATE TABLE broken (id bigint PRIMARY KEY",
			"indexes.sql": "CREATE INDEX users_email_idx ON users (email);\n",
			"users.sql":   "CREATE TABLE users (id bigint PRIMARY KEY, email text);\nGRANT SELECT ON users TO reporting;\n",
		}},
	})
	require.Len(t, refused.Problems, 3)

	assert.Equal(t, "public/broken.sql", refused.Problems[0].File)
	assert.Equal(t, 1, refused.Problems[0].Line)
	assert.Contains(t, refused.Problems[0].Message, "The parser stopped at column")

	assert.Equal(t, engine.PlanProblem{
		File:    "public/indexes.sql",
		Message: "The file declares no table. Add the table's CREATE TABLE, or move these statements to the file of the table they belong to.",
	}, refused.Problems[1])

	assert.Equal(t, "public/users.sql", refused.Problems[2].File)
	assert.Equal(t, 2, refused.Problems[2].Line)
	assert.Equal(t, "SchemaBot doesn't manage privileges. Remove this statement from the file, and grant privileges outside SchemaBot.", refused.Problems[2].Message)
}

// A file that declares no table and also holds a refused statement lists
// both, the missing table first and then the refused statement at its line,
// so a bounded listing keeps the file's own problem and its author adds the
// table and fixes the statement in one edit.
func TestDesiredFileProblemsListAMissingTableBesideARefusedStatement(t *testing.T) {
	content := "CREATE INDEX orders_placed_at ON orders (placed_at);\nCREATE INDEX CONCURRENTLY orders_note ON orders (note);\n"
	err := errors.Join(&pgstatement.RefusedStatementsError{Refusals: []pgstatement.Refusal{{
		Statement: 2,
		Line:      2,
		Column:    1,
		Err:       pgstatement.ErrConcurrentIndex,
	}}}, pgstatement.ErrNoCreateTable)

	assert.Equal(t, []engine.PlanProblem{
		{
			File:    "public/orders.sql",
			Message: "The file declares no table. Add the table's CREATE TABLE, or move these statements to the file of the table they belong to.",
		},
		{
			File:      "public/orders.sql",
			Line:      2,
			Message:   "SchemaBot chooses how to build each index. Remove CONCURRENTLY from the statement.",
			Statement: "CREATE INDEX CONCURRENTLY orders_note ON orders (note)",
		},
	}, desiredFileProblems("public/orders.sql", content, err))
}

// Every object a schema file can declare but may not hold gets wording of
// its own that says where the statement goes instead, so a new kind of
// object pg-sprite learns to name cannot fall through to the generic text
// unnoticed.
func TestEveryDisallowedObjectSaysWhereItGoes(t *testing.T) {
	generic := disallowedStatementMessage(pgstatement.DeclaredOther)
	for _, object := range pgstatement.DeclaredObjects() {
		if object == pgstatement.DeclaredOther {
			continue
		}
		t.Run(object.String(), func(t *testing.T) {
			message := disallowedStatementMessage(object)
			assert.NotEqual(t, generic, message, "%s has no wording of its own", object)
			assert.True(t, len(message) > 0 && message[len(message)-1] == '.', "%q ends without a period", message)
		})
	}
}

// A file that installs an extension or creates a schema is refused with the
// step SchemaBot leaves to the operator: install or create it on the database
// outside SchemaBot, then drop the statement from the file. A table can still
// use an extension's types once the extension is installed.
func TestPlanSaysToInstallExtensionsAndCreateSchemasOutsideSchemaBot(t *testing.T) {
	refused := refusedSchemaFiles(t, schema.SchemaFiles{
		"public": {Files: map[string]string{
			"users.sql": "CREATE EXTENSION IF NOT EXISTS citext;\n" +
				"CREATE SCHEMA billing;\n" +
				"CREATE TABLE users (id bigint PRIMARY KEY, email citext);\n",
		}},
	})
	require.Len(t, refused.Problems, 2)
	assert.Equal(t, 1, refused.Problems[0].Line)
	assert.Equal(t, "SchemaBot doesn't install extensions. Install this extension on the database outside SchemaBot, in public or a schema on the database's search_path, and remove the statement from the file. Tables can then use its types.", refused.Problems[0].Message)
	assert.Equal(t, 2, refused.Problems[1].Line)
	assert.Equal(t, "SchemaBot doesn't create schemas. Create this schema on the database outside SchemaBot, and remove the statement from the file.", refused.Problems[1].Message)
}

// A foreign key declared as a separate ALTER TABLE, the way a generated
// change script declares it, is refused with where it goes instead: the
// referencing table's CREATE TABLE.
func TestPlanSaysWhereAnAlterTableBelongs(t *testing.T) {
	refused := refusedSchemaFiles(t, schema.SchemaFiles{
		"public": {Files: map[string]string{
			"posts.sql": "CREATE TABLE posts (id bigint PRIMARY KEY, author_id bigint);\n" +
				"ALTER TABLE posts ADD CONSTRAINT posts_author_fk FOREIGN KEY (author_id) REFERENCES users (id);\n",
		}},
	})
	require.Len(t, refused.Problems, 1)
	assert.Equal(t, 2, refused.Problems[0].Line)
	assert.Equal(t, "A schema file declares each table as it should end up, not the steps that change it. Declare this column or constraint in the table's CREATE TABLE, in that table's file, and remove the ALTER TABLE.", refused.Problems[0].Message)
}

// A file that holds only comments is refused with the way to keep the
// namespace with no tables, so emptying a namespace does not end in deleting
// its last file.
func TestRefusedFileMessageForACommentOnlyFileNamesTheEmptyNamespaceMarker(t *testing.T) {
	message := refusedFileMessage(pgstatement.ErrEmptyDesired)

	assert.Contains(t, message, "The file holds no statements. Declare a table or an enum type in it, or delete the file.")
	assert.Contains(t, message, "To keep the namespace with no tables, make the file hold only the line `-- This namespace is empty. Add CREATE TABLE declarations here.`")
}

// A file that widens a serial key gets the whole path at once: the column's
// retype rewrites the table, which SchemaBot does not run, and never retypes
// the sequence, so both changes are made outside SchemaBot. A sequence that
// alone differs from the file, or one the file narrows, keeps pg-sprite's
// wording, which already names the one change that converges it. The live
// column's type can differ from its sequence's, so the wording names only the
// sequence's: a bigint column holding a smallint sequence, declared serial,
// reads as a smallint sequence, never as a smallserial column. A file that
// declares the sequence with a type of its own names both types, since no
// serial shorthand does.
func TestSerialWideningMessage(t *testing.T) {
	widened := &schemadiff.SerialSequenceType{Column: "id", Sequence: "public.accounts_id_seq", Live: "integer", Desired: "bigint", DesiredColumn: "bigint", DesiredSerial: "bigserial", Widens: true, ColumnRetyped: true}
	message, ok := serialWideningMessage(widened)
	require.True(t, ok)
	assert.Equal(t, `unsupported schema change: column "id" owns a sequence of type integer, and the file declares it bigserial. Changing the column's type rewrites the table, which SchemaBot's PostgreSQL support does not run yet, and it never retypes the column's sequence. Make both changes outside SchemaBot through a separately reviewed process: change the column to bigint, and run ALTER SEQUENCE public.accounts_id_seq AS bigint. Then plan again`, message)

	mismatched := &schemadiff.SerialSequenceType{Column: "id", Sequence: "public.accounts_id_seq", Live: "smallint", Desired: "integer", DesiredColumn: "integer", DesiredSerial: "serial", Widens: true, ColumnRetyped: true}
	message, ok = serialWideningMessage(mismatched)
	require.True(t, ok)
	assert.Contains(t, message, `column "id" owns a sequence of type smallint, and the file declares it serial.`)
	assert.Contains(t, message, "change the column to integer, and run ALTER SEQUENCE public.accounts_id_seq AS integer")
	assert.NotContains(t, message, "smallserial")

	ownSequenceType := &schemadiff.SerialSequenceType{Column: "id", Sequence: "public.accounts_id_seq", Live: "smallint", Desired: "bigint", DesiredColumn: "integer", Widens: true, ColumnRetyped: true}
	message, ok = serialWideningMessage(ownSequenceType)
	require.True(t, ok)
	assert.Contains(t, message, `column "id" owns a sequence of type smallint, and the file declares it integer with a sequence of type bigint.`)
	assert.Contains(t, message, "change the column to integer, and run ALTER SEQUENCE public.accounts_id_seq AS bigint")

	for name, serial := range map[string]*schemadiff.SerialSequenceType{
		"no serial detail":               nil,
		"a column widened outside first": {Column: "id", Sequence: "public.accounts_id_seq", Live: "integer", Desired: "bigint", DesiredColumn: "bigint", DesiredSerial: "bigserial", Widens: true},
		"a narrowed serial":              {Column: "id", Sequence: "public.accounts_id_seq", Live: "bigint", Desired: "integer", DesiredColumn: "integer", DesiredSerial: "serial", ColumnRetyped: true},
	} {
		t.Run(name, func(t *testing.T) {
			_, ok := serialWideningMessage(serial)
			assert.False(t, ok)
		})
	}
}
