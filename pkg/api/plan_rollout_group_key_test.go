package api

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
)

// plannedPostgresMember is one PostgreSQL rollout member whose plan adds the
// `email` column to `orders` in DDL that names the member's own schema.
func plannedPostgresMember(t *testing.T, target, schemaName string, catalogOnly bool) DeploymentRollupEntry {
	t.Helper()
	change := &ternv1.TableChange{
		TableName:   "orders",
		Namespace:   schemaName,
		Ddl:         "ALTER TABLE " + schemaName + ".orders ADD COLUMN email text",
		ChangeType:  ternv1.ChangeType_CHANGE_TYPE_ALTER,
		CatalogOnly: catalogOnly,
	}
	e := DeploymentRollupEntry{DatabaseType: storage.DatabaseTypePostgres, Deployment: "shop", Target: target}
	cs := tern.ChangeSet{Changes: []*ternv1.SchemaChange{{Namespace: schemaName, TableChanges: []*ternv1.TableChange{change}}}}
	require.True(t, recordMemberPlan(&e, schema.DialectPostgres, cs), "member plan is keyed: %v", e.Err)
	return e
}

// PostgreSQL targets whose DDL names each target's own schema key the same
// when they run the same work with the same labels, so a catalog-only label
// does not split them by the schema their text names. A label one of them
// does not carry still splits them.
func TestChangeLabelsKey_SchemaQualifiedDDLKeysByTheWork(t *testing.T) {
	first := plannedPostgresMember(t, "shop-001", "shop_1", true)
	second := plannedPostgresMember(t, "shop-002", "shop_2", true)
	unlabeled := plannedPostgresMember(t, "shop-003", "shop_3", false)

	assert.Equal(t, first.WorkFingerprint, second.WorkFingerprint)
	assert.Equal(t, ChangeLabelsKey(first), ChangeLabelsKey(second))
	assert.NotEqual(t, ChangeLabelsKey(first), ChangeLabelsKey(unlabeled))
}

// A member read in its group's words names the first member's schema and
// writes each statement as the first member writes it, so a merge keyed by
// namespace and statement matches the two. The member itself is not changed.
func TestInGroupOf_WritesStatementsAsTheFirstMember(t *testing.T) {
	first := plannedPostgresMember(t, "shop-001", "shop_1", false)
	second := plannedPostgresMember(t, "shop-002", "shop_2", false)

	read := second.InGroupOf(first)
	require.Len(t, read.ChangeSet.Changes, 1)
	assert.Equal(t, "shop_1", read.ChangeSet.Changes[0].GetNamespace())
	tc := read.ChangeSet.Changes[0].GetTableChanges()[0]
	assert.Equal(t, "shop_1", tc.GetNamespace())
	assert.Equal(t, "ALTER TABLE shop_1.orders ADD COLUMN email text", tc.GetDdl())
	assert.Equal(t, "shop_1", read.WorkNamespace)
	assert.Equal(t, ChangeLabelsKey(first), ChangeLabelsKey(read))

	assert.Equal(t, "ALTER TABLE shop_2.orders ADD COLUMN email text", second.ChangeSet.Changes[0].GetTableChanges()[0].GetDdl())
	assert.Equal(t, "shop_2", second.WorkNamespace)
}
