package tern

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/schema"
)

// A new enum type created together with the new tables that use it keys the
// same in any spelling of the same statements, and keys apart when a table
// of the set differs.
func TestCanonicalDDLForDrift_NewObjectSet(t *testing.T) {
	parser, err := ddl.ParserForDialect(schema.DialectPostgres)
	require.NoError(t, err)

	planned, err := canonicalDDLForDrift(parser, `CREATE TYPE public.order_status AS ENUM ('new');
CREATE TABLE public.orders (id bigint, status public.order_status);
CREATE TABLE public.refunds (id bigint, status public.order_status)`)
	require.NoError(t, err)
	assert.Contains(t, planned, "CREATE TYPE")
	assert.Contains(t, planned, "orders")
	assert.Contains(t, planned, "refunds")

	respelled, err := canonicalDDLForDrift(parser, `create type public.order_status as enum ('new');
create table public.orders (id bigint, status public.order_status);
create table public.refunds (id bigint, status public.order_status)`)
	require.NoError(t, err)
	assert.Equal(t, planned, respelled)

	otherTable, err := canonicalDDLForDrift(parser, `CREATE TYPE public.order_status AS ENUM ('new');
CREATE TABLE public.orders (id bigint, status public.order_status);
CREATE TABLE public.returns (id bigint, status public.order_status)`)
	require.NoError(t, err)
	assert.NotEqual(t, planned, otherTable)
}
