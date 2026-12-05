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
