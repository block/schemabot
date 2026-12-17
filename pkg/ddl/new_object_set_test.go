package ddl

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/schema"
)

// A set of new objects runs its enum types first, then each table followed by
// its own indexes, all qualified with one schema.
func TestParseNewObjectSet(t *testing.T) {
	parser, err := ParserForDialect(schema.DialectPostgres)
	require.NoError(t, err)

	set, err := ParseNewObjectSet(parser, `
		CREATE TYPE app.order_status AS ENUM ('new', 'paid');
		CREATE TABLE app.orders (
			id bigint PRIMARY KEY,
			status app.order_status NOT NULL
		);
		CREATE INDEX orders_status_idx ON app.orders (status);
		CREATE TABLE app.refunds (
			id bigint PRIMARY KEY,
			status app.order_status NOT NULL
		);`)
	require.NoError(t, err)

	assert.Equal(t, []string{"order_status"}, set.Types)
	assert.Equal(t, []string{"orders", "refunds"}, set.Tables)
	assert.Equal(t, "app", set.Schema)
	require.Len(t, set.Statements, 4)
	assert.Equal(t, StatementCreateType, set.StatementType(0))
	assert.Equal(t, StatementCreateTable, set.StatementType(1))
	assert.Equal(t, StatementCreateIndex, set.StatementType(2))
	assert.Equal(t, StatementCreateTable, set.StatementType(3))
}

// A set adds columns of its enum types to live tables after it creates its
// types and tables, and ReadNewObjectSet reads a type with only such changes
// as a set.
func TestParseNewObjectSetAltersLiveTablesLast(t *testing.T) {
	parser, err := ParserForDialect(schema.DialectPostgres)
	require.NoError(t, err)

	set, err := ParseNewObjectSet(parser, `
		CREATE TYPE app.order_status AS ENUM ('new', 'paid');
		CREATE TABLE app.refunds (
			id bigint PRIMARY KEY,
			status app.order_status NOT NULL
		);
		ALTER TABLE app.orders ADD COLUMN status app.order_status;
		ALTER TABLE app.customers ADD COLUMN last_status app.order_status;`)
	require.NoError(t, err)
	assert.Equal(t, []string{"order_status"}, set.Types)
	assert.Equal(t, []string{"refunds"}, set.Tables)
	assert.Equal(t, []string{"orders", "customers"}, set.Alters)
	require.Len(t, set.Statements, 4)
	assert.Equal(t, StatementAlterTable, set.StatementType(2))
	assert.Equal(t, StatementAlterTable, set.StatementType(3))
	assert.Equal(t, []string{"CREATE TABLE app.refunds (\n\t\t\tid bigint PRIMARY KEY,\n\t\t\tstatus app.order_status NOT NULL\n\t\t)"}, set.TableStatements("refunds"))

	set, isSet, err := ReadNewObjectSet(parser, `
		CREATE TYPE app.order_status AS ENUM ('new', 'paid');
		ALTER TABLE app.orders ADD COLUMN status app.order_status;`)
	require.NoError(t, err)
	require.True(t, isSet)
	assert.Empty(t, set.Tables)
	assert.Equal(t, []string{"orders"}, set.Alters)
}

// New tables whose foreign keys reference each other are a set with no enum
// type, and ReadNewObjectSet reads them as one; a single table with its index
// stays a create set.
func TestReadNewObjectSetReadsTablesWithNoType(t *testing.T) {
	parser, err := ParserForDialect(schema.DialectPostgres)
	require.NoError(t, err)

	set, isSet, err := ReadNewObjectSet(parser, `
		CREATE TABLE app.categories (id bigint PRIMARY KEY);
		CREATE TABLE app.posts (
			id bigint PRIMARY KEY,
			category_id bigint REFERENCES app.categories (id)
		);
		CREATE INDEX posts_category_id_idx ON app.posts (category_id);`)
	require.NoError(t, err)
	require.True(t, isSet)
	assert.Empty(t, set.Types)
	assert.Equal(t, []string{"categories", "posts"}, set.Tables)
	assert.Equal(t, []string{"CREATE INDEX posts_category_id_idx ON app.posts (category_id)"}, set.TableStatements("posts")[1:])

	_, isSet, err = ReadNewObjectSet(parser, "CREATE TABLE app.t (id bigint); CREATE INDEX t_id_idx ON app.t (id);")
	require.NoError(t, err)
	assert.False(t, isSet)
}

// A script is refused as a set of new objects when it is not one: the shape a
// set has, one schema written the same way, and a name created once.
func TestParseNewObjectSetRefuses(t *testing.T) {
	postgres, err := ParserForDialect(schema.DialectPostgres)
	require.NoError(t, err)
	mysql, err := ParserForDialect(schema.DialectMySQL)
	require.NoError(t, err)

	for _, tc := range []struct {
		name    string
		parser  StatementParser
		script  string
		wantErr string
	}{
		{
			name:    "one statement",
			parser:  postgres,
			script:  "CREATE TABLE app.t (id bigint);",
			wantErr: "at least two statements, got 1",
		},
		{
			name:    "one table and its index is a create set",
			parser:  postgres,
			script:  "CREATE TABLE app.t (id bigint); CREATE INDEX t_id_idx ON app.t (id);",
			wantErr: "one table and its indexes is a create set",
		},
		{
			name:    "types with no table",
			parser:  postgres,
			script:  "CREATE TYPE app.a AS ENUM ('x'); CREATE TYPE app.b AS ENUM ('y');",
			wantErr: "creates at least one table or alters a live table",
		},
		{
			name:    "a type after a table",
			parser:  postgres,
			script:  "CREATE TABLE app.t (id bigint); CREATE TYPE app.a AS ENUM ('x');",
			wantErr: `statement 2 creates type "app"."a" after a table`,
		},
		{
			name:    "an index on an earlier table",
			parser:  postgres,
			script:  "CREATE TYPE app.a AS ENUM ('x'); CREATE TABLE app.t (id bigint); CREATE TABLE app.u (id bigint); CREATE INDEX t_id_idx ON app.t (id);",
			wantErr: `statement 4 creates an index on "app"."t", not on "app"."u"`,
		},
		{
			name:    "two schemas",
			parser:  postgres,
			script:  "CREATE TYPE app.a AS ENUM ('x'); CREATE TABLE billing.t (id bigint);",
			wantErr: `statement 2 names schema "billing" while statement 1 names "app"`,
		},
		{
			name:    "a qualified type and an unqualified table",
			parser:  postgres,
			script:  "CREATE TYPE app.a AS ENUM ('x'); CREATE TABLE t (id bigint);",
			wantErr: `statement 2 names schema "" while statement 1 names "app"`,
		},
		{
			name:    "a type named after a table",
			parser:  postgres,
			script:  "CREATE TYPE app.t AS ENUM ('x'); CREATE TABLE app.t (id bigint);",
			wantErr: `statement 2 creates "app"."t", a name the set already creates`,
		},
		{
			name:    "another statement kind",
			parser:  postgres,
			script:  "CREATE TYPE app.a AS ENUM ('x'); DROP TABLE app.t;",
			wantErr: "holds only CREATE TYPE, CREATE TABLE, CREATE INDEX and ALTER TABLE statements",
		},
		{
			name:    "a create after an alter",
			parser:  postgres,
			script:  "CREATE TYPE app.a AS ENUM ('x'); ALTER TABLE app.t ADD COLUMN v app.a; CREATE TABLE app.u (id bigint);",
			wantErr: "statement 3 is CREATE TABLE after an ALTER TABLE; a set of new objects alters live tables last",
		},
		{
			name:    "an alter of a table the set creates",
			parser:  postgres,
			script:  "CREATE TYPE app.a AS ENUM ('x'); CREATE TABLE app.t (id bigint); ALTER TABLE app.t ADD COLUMN v app.a;",
			wantErr: `statement 3 alters "app"."t", which the set creates`,
		},
		{
			name:    "an alter with no type",
			parser:  postgres,
			script:  "CREATE TABLE app.t (id bigint); CREATE TABLE app.u (id bigint); ALTER TABLE app.v ADD COLUMN w text;",
			wantErr: "alters a live table only to add a column of an enum type it creates, and this creates no type",
		},
		{
			name:    "an alter in another schema",
			parser:  postgres,
			script:  "CREATE TYPE app.a AS ENUM ('x'); ALTER TABLE billing.t ADD COLUMN v app.a;",
			wantErr: `statement 2 names schema "billing" while statement 1 names "app"`,
		},
		{
			name:    "a parser without schema qualifiers",
			parser:  mysql,
			script:  "CREATE TABLE t (id bigint); CREATE TABLE u (id bigint);",
			wantErr: "needs a parser that reads schema qualifiers",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseNewObjectSet(tc.parser, tc.script)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.wantErr)
		})
	}

	// ParseCreateSet keeps refusing a script that starts with a type, so the
	// single-table create path never runs a set of new objects.
	_, err = ParseCreateSet(postgres, "CREATE TYPE app.a AS ENUM ('x'); CREATE TABLE app.t (id bigint);")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "must start with CREATE TABLE")
}
