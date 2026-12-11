package tern

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/schema"
)

// An engine reports where each shard's copy runs, and both the stored plan and
// the plan response carry it per shard, so the apply built from either one can
// schedule one copy per host. A shard the engine placed nowhere carries none.
func TestShardPlacementTravelsWithThePlan(t *testing.T) {
	client := planNamespacesTestClient()
	const alterOrders = "ALTER TABLE `orders` ADD COLUMN `note` text"
	alter := engine.TableChange{Table: "orders", DDL: alterOrders, Operation: ddl.StatementAlterTable}
	changes := []engine.SchemaChange{
		{Namespace: "commerce", Shard: engine.Shard{Name: "-80", Placement: " host-a:3306 "}, TableChanges: []engine.TableChange{alter}},
		{Namespace: "commerce", Shard: engine.Shard{Name: "80-"}, TableChanges: []engine.TableChange{alter}},
	}

	_, stored := client.namespacesFromEngineChanges(changes, schema.SchemaFiles{"commerce": {Files: map[string]string{"orders.sql": alterOrders}}})
	storedPlacements := map[string]string{}
	for _, shard := range stored {
		storedPlacements[shard.Shard] = shard.Placement
	}
	assert.Equal(t, map[string]string{"-80": "host-a:3306", "80-": ""}, storedPlacements)

	_, _, shards := client.planResultToProtoChanges(&engine.PlanResult{Changes: changes})
	require.Len(t, shards, 2)
	respondedPlacements := map[string]string{}
	for _, shard := range shards {
		respondedPlacements[shard.GetShard()] = shard.GetPlacement()
	}
	assert.Equal(t, map[string]string{"-80": "host-a:3306", "80-": ""}, respondedPlacements)
}
