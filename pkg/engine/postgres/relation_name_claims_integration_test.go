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
		assert.Equal(t, "public/"+table+".sql: `orders` and `tiered` each give a relation the name `dup_idx`, and a schema can hold only one relation with a given name, so the second would fail after the first applied. Rename it in all but one of their files, then plan again.",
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
	assert.Contains(t, blocked["orders"], "`orders` and `tiered` each give a relation the name `tiered_pkey`")
	assert.Contains(t, blocked["tiered"], "`orders` and `tiered` each give a relation the name `tiered_pkey`")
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

// The existing accounts table renames its index on email to dup_idx, and the
// existing ledgers table renames its index on amount to dup_idx too. Each
// rename is sound alone, but the second would fail after the first ran, so
// both tables are blocked, naming dup_idx.
func TestEnginePlanBlocksTwoTablesThatRenameAnIndexToOneName(t *testing.T) {
	files := map[string]string{
		"accounts.sql": `CREATE TABLE accounts (id bigint PRIMARY KEY, email text NOT NULL);
CREATE INDEX dup_idx ON accounts (email);`,
		"ledgers.sql": `CREATE TABLE ledgers (id bigint PRIMARY KEY, amount bigint NOT NULL);
CREATE INDEX dup_idx ON ledgers (amount);`,
	}
	_, _, _, plan, err := planSetAgainst(t, "plan_relation_name_renames_test", `
		CREATE TABLE public.accounts (id bigint PRIMARY KEY, email text NOT NULL);
		CREATE INDEX accounts_email_idx ON public.accounts (email);
		CREATE TABLE public.ledgers (id bigint PRIMARY KEY, amount bigint NOT NULL);
		CREATE INDEX ledgers_amount_idx ON public.ledgers (amount)`, files)
	require.NoError(t, err)
	blocked := blockedReasons(t, plan)
	require.Len(t, blocked, 2, "%v", blocked)
	assert.Contains(t, blocked["accounts"], "`accounts` and `ledgers` each give a relation the name `dup_idx`")
	assert.Contains(t, blocked["ledgers"], "`accounts` and `ledgers` each give a relation the name `dup_idx`")
	assert.Empty(t, plannedStatements(plan))
}

// The existing accounts table renames its index on email to dup_idx, and the
// new tiered table creates an index named dup_idx. The rename takes the name
// as a create does, so both tables are blocked, and the unrelated notes
// table still plans.
func TestEnginePlanBlocksARenameAndACreateOfOneName(t *testing.T) {
	files := map[string]string{
		"accounts.sql": `CREATE TABLE accounts (id bigint PRIMARY KEY, email text NOT NULL);
CREATE INDEX dup_idx ON accounts (email);`,
		"tiered.sql": `CREATE TABLE tiered (id bigint PRIMARY KEY, tier text NOT NULL);
CREATE INDEX dup_idx ON tiered (tier);`,
		"notes.sql": `CREATE TABLE notes (id bigint PRIMARY KEY, body text);`,
	}
	_, _, _, plan, err := planSetAgainst(t, "plan_relation_name_rename_create_test", `
		CREATE TABLE public.accounts (id bigint PRIMARY KEY, email text NOT NULL);
		CREATE INDEX accounts_email_idx ON public.accounts (email)`, files)
	require.NoError(t, err)
	blocked := blockedReasons(t, plan)
	require.Len(t, blocked, 2, "%v", blocked)
	assert.Contains(t, blocked["accounts"], "`accounts` and `tiered` each give a relation the name `dup_idx`")
	assert.Contains(t, blocked["tiered"], "`accounts` and `tiered` each give a relation the name `dup_idx`")
	planned := plannedStatements(plan)
	require.Len(t, planned, 1, "%v", planned)
	assert.True(t, strings.HasPrefix(planned[0], "CREATE TABLE public.notes"), planned[0])
}

// a uses the new type a_kind and b the new type b_kind, and bridge uses
// both, so the three plan as one set of new objects. a and b each create
// dup_idx, which pg-sprite's set check would refuse with the set. bridge also
// creates bridge_idx, which the separate notes table creates too, so bridge
// and notes are blocked. Without bridge, a and b plan as two sets that run
// apart, and their dup_idx collides across them: they are blocked too, and
// no planned statement creates dup_idx.
func TestEnginePlanBlocksTablesWhoseSetSplitsWhenAMemberIsBlocked(t *testing.T) {
	files := map[string]string{
		"a_kind.sql": `CREATE TYPE a_kind AS ENUM ('x', 'y');`,
		"b_kind.sql": `CREATE TYPE b_kind AS ENUM ('x', 'y');`,
		"a.sql": `CREATE TABLE a (id bigint PRIMARY KEY, kind a_kind NOT NULL);
CREATE INDEX dup_idx ON a (kind);`,
		"b.sql": `CREATE TABLE b (id bigint PRIMARY KEY, kind b_kind NOT NULL);
CREATE INDEX dup_idx ON b (kind);`,
		"bridge.sql": `CREATE TABLE bridge (id bigint PRIMARY KEY, a a_kind NOT NULL, b b_kind NOT NULL);
CREATE INDEX bridge_idx ON bridge (a);`,
		"notes.sql": `CREATE TABLE notes (id bigint PRIMARY KEY, body text);
CREATE INDEX bridge_idx ON notes (body);`,
	}
	_, _, _, plan, err := planSetAgainst(t, "plan_relation_name_split_set_test", "", files)
	require.NoError(t, err)
	blocked := blockedReasons(t, plan)
	require.Len(t, blocked, 4, "bridge, notes, a and b are blocked, and nothing else: %v", blocked)
	assert.Contains(t, blocked["bridge"], "`bridge` and `notes` each give a relation the name `bridge_idx`")
	assert.Contains(t, blocked["notes"], "`bridge` and `notes` each give a relation the name `bridge_idx`")
	assert.Contains(t, blocked["a"], "`a` and `b` each give a relation the name `dup_idx`")
	assert.Contains(t, blocked["b"], "`a` and `b` each give a relation the name `dup_idx`")
	for _, statement := range plannedStatements(plan) {
		assert.NotContains(t, statement, "dup_idx", "no planned statement creates the name a and b both claim")
		assert.NotContains(t, statement, "bridge_idx", "no planned statement creates the name bridge and notes both claim")
	}
}

// a uses the new type a_kind and b the new type b_kind, and the existing
// accounts table adds a NOT NULL column of each with no default, which would
// join all three in one set of new objects. pg-sprite would not run that
// column with the types' creates, so accounts is refused before any set is
// formed, and a and b then plan as two sets that run apart. Each creates
// dup_idx, so both are blocked as well, and no planned statement creates
// dup_idx twice.
func TestEnginePlanBlocksTablesWhoseSetSplitsWhenAMemberIsRefusedForItsTypes(t *testing.T) {
	files := map[string]string{
		"a_kind.sql": `CREATE TYPE a_kind AS ENUM ('x', 'y');`,
		"b_kind.sql": `CREATE TYPE b_kind AS ENUM ('x', 'y');`,
		"a.sql": `CREATE TABLE a (id bigint PRIMARY KEY, kind a_kind NOT NULL);
CREATE INDEX dup_idx ON a (kind);`,
		"b.sql": `CREATE TABLE b (id bigint PRIMARY KEY, kind b_kind NOT NULL);
CREATE INDEX dup_idx ON b (kind);`,
		"accounts.sql": `CREATE TABLE accounts (
    id bigint PRIMARY KEY,
    a_state a_kind NOT NULL,
    b_state b_kind NOT NULL
);`,
	}
	_, _, _, plan, err := planSetAgainst(t, "plan_relation_name_admission_split_test",
		`CREATE TABLE public.accounts (id bigint PRIMARY KEY)`, files)
	require.NoError(t, err)
	blocked := blockedReasons(t, plan)
	require.Len(t, blocked, 3, "accounts, a and b are blocked, and nothing else: %v", blocked)
	assert.Contains(t, blocked["accounts"], "`accounts` uses the enums")
	assert.Contains(t, blocked["a"], "`a` and `b` each give a relation the name `dup_idx`")
	assert.Contains(t, blocked["b"], "`a` and `b` each give a relation the name `dup_idx`")
	planned := plannedStatements(plan)
	for _, statement := range planned {
		assert.NotContains(t, statement, "dup_idx", "no planned statement creates the name a and b both claim")
	}
	assert.Equal(t, []string{
		"CREATE TYPE public.a_kind AS ENUM ('x', 'y')",
		"CREATE TYPE public.b_kind AS ENUM ('x', 'y')",
	}, planned, "the types still plan, so the plan shows the step that unblocks accounts")
}
