package postgres

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/schema"
)

// a and b each create the index x_idx, so both are refused; the tables keyed
// to them are left to refusedReferrers. c creates a table of its own and
// plans. f and g create y_idx inside one set of new objects, which pg-sprite
// refuses with the set, so they are left to it.
func TestRefuseRelationNamesClaimedTwice(t *testing.T) {
	parser, err := ddl.ParserForDialect(schema.DialectPostgres)
	require.NoError(t, err)
	change := func(table, sql string) []engine.TableChange {
		return []engine.TableChange{{Table: table, DDL: sql}}
	}
	planned := []plannedTableChanges{
		{table: "a", changes: change("a", "CREATE TABLE public.a (id bigint PRIMARY KEY); CREATE INDEX x_idx ON public.a (id)")},
		{table: "b", changes: change("b", "CREATE INDEX CONCURRENTLY x_idx ON public.b USING btree (id)")},
		{table: "c", changes: change("c", "CREATE TABLE public.c (id bigint PRIMARY KEY); CREATE INDEX z_idx ON public.c (id)")},
		{table: "f", set: "f", changes: change("f", "CREATE TABLE public.f (id bigint PRIMARY KEY); CREATE INDEX y_idx ON public.f (id)")},
		{table: "g", set: "f", changes: change("g", "CREATE TABLE public.g (id bigint PRIMARY KEY); CREATE INDEX y_idx ON public.g (id)")},
	}
	refusals, refused, err := refuseRelationNamesClaimedTwice("public", parser, planned)
	require.NoError(t, err)
	assert.Equal(t, map[string]bool{"a": true, "b": true}, refused)
	assert.Equal(t, []error{&relationNameClaimError{name: "x_idx", tables: []string{"a", "b"}}}, refusals)
}

// A table named "set f" plans on its own and the set of new objects named
// after f plans apart from it, so a name both create collides. Their keys
// are distinct, so the check refuses them rather than read them as one unit.
func TestRefuseRelationNamesClaimedTwiceKeepsATableApartFromASet(t *testing.T) {
	parser, err := ddl.ParserForDialect(schema.DialectPostgres)
	require.NoError(t, err)
	planned := []plannedTableChanges{
		{table: "set f", changes: []engine.TableChange{{Table: "set f", DDL: `CREATE INDEX w_idx ON public."set f" (id)`}}},
		{table: "f", set: "f", changes: []engine.TableChange{{Table: "f", DDL: "CREATE TABLE public.f (id bigint PRIMARY KEY); CREATE INDEX w_idx ON public.f (id)"}}},
	}

	refusals, refused, err := refuseRelationNamesClaimedTwice("public", parser, planned)
	require.NoError(t, err)
	assert.Equal(t, map[string]bool{"f": true, "set f": true}, refused)
	assert.Equal(t, []error{&relationNameClaimError{name: "w_idx", tables: []string{"f", "set f"}}}, refusals)
}
