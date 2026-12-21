package webhook

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
)

// A target drops a column on every shard of two keyspaces. Each keyspace's
// entry counts its shards against that keyspace's two, so the drop listed
// once for both keyspaces reads as every shard, not as two of four.
func TestMemberUnsafeChanges_CountsEachKeyspacesShardsOnItsOwn(t *testing.T) {
	const dropCol = "ALTER TABLE `users` DROP COLUMN `nickname`"
	const reason = "DROP COLUMN `nickname` discards the column's data"
	shard := func(namespace, name string) *ternv1.ShardPlan {
		return &ternv1.ShardPlan{Namespace: namespace, Shard: name, Changes: []*ternv1.TableChange{{
			TableName: "users", Ddl: dropCol, ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER, IsUnsafe: true, UnsafeReason: reason,
		}}}
	}
	cs := tern.ChangeSet{Shards: []*ternv1.ShardPlan{
		shard("commerce", "-80"), shard("commerce", "80-"),
		shard("customers", "-80"), shard("customers", "80-"),
	}}

	unsafe := memberUnsafeChanges(cs, storage.DatabaseTypeVitess)
	require.Len(t, unsafe, 1, "the same drop in both keyspaces is listed once")
	assert.Equal(t, []string{"commerce", "customers"}, unsafe[0].Namespaces)
	assert.Equal(t, []string{"-80", "80-"}, unsafe[0].Shards)
	assert.Equal(t, 2, unsafe[0].TotalShards, "each keyspace counts its own two shards")

	shardPlans := []*apitypes.ShardPlanResponse{}
	for _, sp := range cs.Shards {
		shardPlans = append(shardPlans, &apitypes.ShardPlanResponse{Namespace: sp.GetNamespace(), Shard: sp.GetShard(), Changes: []*apitypes.TableChangeResponse{{
			TableName: "users", DDL: dropCol, ChangeType: "alter", IsUnsafe: true, UnsafeReason: reason,
		}}})
	}
	for _, c := range shardedUnsafeChanges(shardPlans) {
		assert.Equal(t, 2, c.TotalShards, "the primary plan's %s entry counts its own shards", c.Namespace)
	}
}
