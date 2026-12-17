//go:build integration

package postgres

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// documents references folders, a new table whose file declares row
// security, so documents is refused. comments references documents and
// replies references comments: neither key would have a table to reference,
// so both are blocked under Cannot apply with their files, naming the table
// to fix, and folders still plans its create.
func TestEnginePlanBlocksTheReferrersOfARefusedNewTable(t *testing.T) {
	files := map[string]string{
		"folders.sql": "CREATE TABLE folders (id bigint PRIMARY KEY);\n" +
			"ALTER TABLE folders ENABLE ROW LEVEL SECURITY;\n" +
			"CREATE POLICY readers ON folders FOR SELECT USING (id = 1);\n",
		"documents.sql": "CREATE TABLE documents (id bigint PRIMARY KEY, folder_id bigint REFERENCES folders (id));",
		"comments.sql":  "CREATE TABLE comments (id bigint PRIMARY KEY, document_id bigint REFERENCES documents (id));",
		"replies.sql":   "CREATE TABLE replies (id bigint PRIMARY KEY, comment_id bigint REFERENCES comments (id));",
	}
	_, _, _, plan, err := planSetAgainst(t, "refused_referrers_new_test", "", files)
	require.NoError(t, err)
	assert.Equal(t, map[string]string{
		"documents": "public/documents.sql: `documents` references `folders`, which this change creates with row security in a change of its own. Apply `folders` first, then `documents`.",
		"comments":  "public/comments.sql: `comments` has a foreign key to `documents`, which can't apply in this change, so it waits. Do what the entry for `documents` says, then plan again.",
		"replies":   "public/replies.sql: `replies` has a foreign key to `comments`, which waits on `documents`, so it waits too. Do what the entry for `documents` says, then plan again.",
	}, blockedReasons(t, plan))
	planned := plannedStatements(plan)
	for _, statement := range planned {
		assert.NotContains(t, statement, "comments", "no planned statement creates a blocked referrer")
		assert.NotContains(t, statement, "replies", "no planned statement creates a blocked referrer")
	}
	require.NotEmpty(t, planned)
	assert.Contains(t, planned[0], "CREATE TABLE public.folders", "the table with row security plans its create")
}

// The existing accounts table adds a foreign key to orders, a new table
// whose file PostgreSQL rejects as written. orders is not created, so
// accounts' change is blocked under Cannot apply too, naming orders, rather
// than planned as a key to a table the change never creates.
func TestEnginePlanBlocksAnExistingTableKeyedToARefusedNewTable(t *testing.T) {
	files := map[string]string{
		"accounts.sql": `CREATE TABLE accounts (
    id bigint PRIMARY KEY,
    last_order_id bigint REFERENCES orders (id)
);`,
		"orders.sql": `CREATE TABLE orders (id bigint PRIMARY KEY, placed_at timestamptz);
CREATE INDEX orders_shipped_idx ON orders (shipped_at);`,
		"customers.sql": `CREATE TABLE customers (id bigint PRIMARY KEY);`,
	}
	_, _, _, plan, err := planSetAgainst(t, "refused_referrers_existing_test",
		`CREATE TABLE public.accounts (id bigint PRIMARY KEY)`, files)
	require.NoError(t, err)
	blocked := blockedReasons(t, plan)
	require.Len(t, blocked, 2, "the existing referrer is blocked with the table it references: %v", blocked)
	assert.Contains(t, blocked["orders"], "shipped_at")
	assert.Equal(t, "public/accounts.sql: `accounts` has a foreign key to `orders`, which can't apply in this change, so it waits. Do what the entry for `orders` says, then plan again.", blocked["accounts"])
	assert.Equal(t, []string{"CREATE TABLE public.customers (id bigint PRIMARY KEY)"}, plannedStatements(plan),
		"the unrelated new table still plans")
}
