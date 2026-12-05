//go:build integration

package postgres

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// relationNameSeed is a target holding one table, orders, with no indexes
// beyond its primary key.
const relationNameSeed = `CREATE TABLE public.orders (id bigint PRIMARY KEY, placed_at timestamptz NOT NULL DEFAULT now())`

// A new table and an existing table each add an index named dup_idx. Each
// table's plan is sound alone, but the second index would fail after the
// first was built, so the plan blocks both tables under Cannot apply, each
// with its file and the rename that fixes it, and still plans the unrelated
// notes table.
func TestEnginePlanBlocksTablesThatCreateTheSameRelationName(t *testing.T) {
	files := map[string]string{
		"orders.sql": `CREATE TABLE orders (id bigint PRIMARY KEY, placed_at timestamptz NOT NULL DEFAULT now());
CREATE INDEX dup_idx ON orders (placed_at);`,
		"tiered.sql": `CREATE TABLE tiered (id bigint PRIMARY KEY, tier text NOT NULL);
CREATE INDEX dup_idx ON tiered (tier);`,
		"notes.sql": `CREATE TABLE notes (id bigint PRIMARY KEY, body text);`,
	}
	_, _, _, plan, err := planSetAgainst(t, "plan_relation_name_claims_test", relationNameSeed, files)
	require.NoError(t, err)
	blocked := blockedReasons(t, plan)
	require.Len(t, blocked, 2, "both tables that create dup_idx are blocked: %v", blocked)
	for _, table := range []string{"orders", "tiered"} {
		assert.Equal(t, "public/"+table+".sql: `orders` and `tiered` each create the relation `dup_idx`, and a schema holds one relation of a name, so the second would fail after the first applied. Rename it in all but one of their files, then plan again.",
			blocked[table])
	}
	planned := plannedStatements(plan)
	require.Len(t, planned, 1, "only notes is planned: %v", planned)
	assert.True(t, strings.HasPrefix(planned[0], "CREATE TABLE public.notes"), planned[0])
}

// A new table's primary key index takes the name tiered_pkey, which an index
// the existing orders table adds also states. The implicit name collides as
// an explicit one does, so both tables are blocked.
func TestEnginePlanBlocksAnIndexNamedLikeANewTablesKey(t *testing.T) {
	files := map[string]string{
		"orders.sql": `CREATE TABLE orders (id bigint PRIMARY KEY, placed_at timestamptz NOT NULL DEFAULT now());
CREATE INDEX tiered_pkey ON orders (placed_at);`,
		"tiered.sql": `CREATE TABLE tiered (id bigint PRIMARY KEY);`,
	}
	_, _, _, plan, err := planSetAgainst(t, "plan_relation_name_key_test", relationNameSeed, files)
	require.NoError(t, err)
	blocked := blockedReasons(t, plan)
	require.Len(t, blocked, 2, "%v", blocked)
	assert.Contains(t, blocked["orders"], "`orders` and `tiered` each create the relation `tiered_pkey`")
	assert.Contains(t, blocked["tiered"], "`orders` and `tiered` each create the relation `tiered_pkey`")
	assert.Empty(t, plannedStatements(plan))
}

// The existing customers table adds a foreign key to the new tiered table,
// which is blocked for an index name it shares with orders. tiered is not
// created, so customers' key would reference nothing: customers is blocked
// too, naming the table whose entry to follow, rather than planned alone.
func TestEnginePlanBlocksATableThatReferencesATableBlockedByAName(t *testing.T) {
	files := map[string]string{
		"orders.sql": `CREATE TABLE orders (id bigint PRIMARY KEY, placed_at timestamptz NOT NULL DEFAULT now());
CREATE INDEX dup_idx ON orders (placed_at);`,
		"tiered.sql": `CREATE TABLE tiered (id bigint PRIMARY KEY, tier text NOT NULL);
CREATE INDEX dup_idx ON tiered (tier);`,
		"customers.sql": `CREATE TABLE customers (id bigint PRIMARY KEY, tiered_id bigint REFERENCES tiered (id));`,
	}
	_, _, _, plan, err := planSetAgainst(t, "plan_relation_name_referrer_test",
		relationNameSeed+`; CREATE TABLE public.customers (id bigint PRIMARY KEY)`, files)
	require.NoError(t, err)
	blocked := blockedReasons(t, plan)
	require.Len(t, blocked, 3, "%v", blocked)
	assert.Equal(t, "public/customers.sql: `customers` has a foreign key to `tiered`, which can't apply in this change, so it waits. Do what the entry for `tiered` says, then plan again.",
		blocked["customers"])
	assert.Empty(t, plannedStatements(plan))
}
