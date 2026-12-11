package api

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/routing"
	"github.com/block/schemabot/pkg/storage"
)

const pershardNamespace = "cdb_resolute_sharded"

func pershardTargets() []routing.ExecutionTarget {
	return []routing.ExecutionTarget{{DatabaseType: storage.DatabaseTypeStrata, Deployment: "cdb-resolute", Target: "cdb-resolute"}}
}

// pershardMembers is the single rollout member these tests build operations
// for, paired with the plan its work comes from.
func pershardMembers(plan *storage.Plan) []applyMember {
	members := make([]applyMember, 0, 1)
	for _, target := range pershardTargets() {
		members = append(members, applyMember{Target: target, Plan: plan})
	}
	return members
}

func pershardTestTime() time.Time { return time.Unix(1700000000, 0).UTC() }

// operationKeys returns each group's operation key paired with its tasks' DDLs,
// so a test can assert exactly which (shard, table) operations were built and
// what DDL each carries.
func operationDDLByKey(groups []*storage.ApplyOperationWithTasks) map[string][]string {
	out := make(map[string][]string, len(groups))
	for _, g := range groups {
		ddls := make([]string, 0, len(g.Tasks))
		for _, task := range g.Tasks {
			ddls = append(ddls, task.DDL)
		}
		out[g.Operation.OperationKey] = ddls
	}
	return out
}

// Each shard is driven from its own changes, so a keyspace whose shards diverge
// fans out into the per-shard operations that shard actually needs — not a
// uniform cross-product.
func TestBuildShardedApplyOperationGroupsUsesPerShardDDL(t *testing.T) {
	mutesDDL := "ALTER TABLE `mutes` ADD INDEX (`created_at`)"
	logsDDL := "ALTER TABLE `logs` ADD INDEX (`created_at`)"

	plan := &storage.Plan{
		Database: "cdb-resolute",
		Shards: []storage.ShardPlan{
			{Namespace: pershardNamespace, Shard: "-80", Changes: []storage.TableChange{
				{Namespace: pershardNamespace, Table: "mutes", DDL: mutesDDL, Operation: "alter"},
			}},
			// 80- has drifted further: it needs both tables.
			{Namespace: pershardNamespace, Shard: "80-", Changes: []storage.TableChange{
				{Namespace: pershardNamespace, Table: "mutes", DDL: mutesDDL, Operation: "alter"},
				{Namespace: pershardNamespace, Table: "logs", DDL: logsDDL, Operation: "alter"},
			}},
		},
	}

	groups, err := buildShardedApplyOperationGroups(plan, pershardMembers(plan), newMemberOperationKeys(pershardMembers(plan)), "production", storage.ApplyOptions{}, "", "", pershardTestTime())
	require.NoError(t, err)

	got := operationDDLByKey(groups)
	assert.Equal(t, map[string][]string{
		pershardNamespace + "/-80/mutes": {mutesDDL},
		pershardNamespace + "/80-/mutes": {mutesDDL},
		pershardNamespace + "/80-/logs":  {logsDDL},
	}, got, "-80 needs only mutes; 80- needs mutes and logs")

	for _, g := range groups {
		require.Len(t, g.Tasks, 1)
		assert.NotEmpty(t, g.Tasks[0].Shard, "every task is shard-tagged")
	}
}

// A shard with no changes is not a changing shard, so it produces no operations
// (membership is implied by changes, not a separate flag).
func TestBuildShardedApplyOperationGroupsSkipsShardsWithoutChanges(t *testing.T) {
	mutesDDL := "ALTER TABLE `mutes` ADD INDEX (`created_at`)"
	plan := &storage.Plan{
		Database: "cdb-resolute",
		Shards: []storage.ShardPlan{
			{Namespace: pershardNamespace, Shard: "-80", Changes: []storage.TableChange{
				{Namespace: pershardNamespace, Table: "mutes", DDL: mutesDDL, Operation: "alter"},
			}},
			{Namespace: pershardNamespace, Shard: "80-"}, // unchanged: no changes
		},
	}

	groups, err := buildShardedApplyOperationGroups(plan, pershardMembers(plan), newMemberOperationKeys(pershardMembers(plan)), "production", storage.ApplyOptions{}, "", "", pershardTestTime())
	require.NoError(t, err)

	assert.Equal(t, map[string][]string{
		pershardNamespace + "/-80/mutes": {mutesDDL},
	}, operationDDLByKey(groups), "only the shard with changes fans out; the unchanged shard stays out")
}

// Per-shard change data is remote/untrusted (it crosses the gRPC boundary), so a
// malformed change fails closed rather than persisting corrupt plan_data.
func TestProtoShardPlansToStorageFailsClosedOnMalformedChange(t *testing.T) {
	shardWith := func(ch *ternv1.TableChange) []*ternv1.ShardPlan {
		return []*ternv1.ShardPlan{{Namespace: pershardNamespace, Shard: "-80", Changes: []*ternv1.TableChange{ch}}}
	}
	cases := []struct {
		name string
		ch   *ternv1.TableChange
		want string
	}{
		{"nil change", nil, "is null"},
		{"empty table", &ternv1.TableChange{Ddl: "ALTER TABLE `mutes` ADD INDEX (`x`)", ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER}, "empty table or DDL"},
		{"empty ddl", &ternv1.TableChange{TableName: "mutes", ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER}, "empty table or DDL"},
		{"unsupported type", &ternv1.TableChange{TableName: "mutes", Ddl: "x", ChangeType: ternv1.ChangeType_CHANGE_TYPE_VSCHEMA}, "unsupported change type"},
		{"namespace mismatch", &ternv1.TableChange{TableName: "mutes", Ddl: "x", ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER, Namespace: "other"}, "disagrees with shard namespace"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := protoShardPlansToStorage(shardWith(tc.ch))
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.want)
		})
	}
}

// A malformed per-shard change in the stored plan fails closed before building an
// operation key or engine request from empty/mismatched fields.
func TestBuildShardedApplyOperationGroupsFailsClosedOnMalformedChange(t *testing.T) {
	plan := &storage.Plan{
		Database: "cdb-resolute",
		Shards: []storage.ShardPlan{{
			Namespace: pershardNamespace, Shard: "-80",
			Changes: []storage.TableChange{{Namespace: pershardNamespace, Table: "", DDL: "ALTER TABLE `mutes` ADD INDEX (`x`)", Operation: "alter"}},
		}},
	}
	_, err := buildShardedApplyOperationGroups(plan, pershardMembers(plan), newMemberOperationKeys(pershardMembers(plan)), "production", storage.ApplyOptions{}, "", "", pershardTestTime())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "empty table")
}

// Per-shard changes survive the proto boundary so the control plane rebuilds the
// fan-out from each shard's own DDL.
func TestProtoShardPlansToStorageCarriesPerShardChanges(t *testing.T) {
	got, err := protoShardPlansToStorage([]*ternv1.ShardPlan{{
		Namespace: pershardNamespace,
		Shard:     "-80",
		Changes: []*ternv1.TableChange{{
			Namespace:  pershardNamespace,
			TableName:  "mutes",
			Ddl:        "ALTER TABLE `mutes` ADD INDEX (`created_at`)",
			ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER,
		}},
	}})

	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Len(t, got[0].Changes, 1)
	assert.Equal(t, "mutes", got[0].Changes[0].Table)
	assert.Equal(t, pershardNamespace, got[0].Changes[0].Namespace)
	assert.Equal(t, "ALTER TABLE `mutes` ADD INDEX (`created_at`)", got[0].Changes[0].DDL)
	assert.Equal(t, "alter", got[0].Changes[0].Operation)
}

// Every operation of a shard carries the placement its plan reports, so the
// claim can copy one shard per host at a time. A shard with two changed tables
// gives both of its operations the same placement, and a shard placed nowhere
// leaves its operations unlimited.
func TestBuildShardedApplyOperationGroupsStampsEachShardsPlacement(t *testing.T) {
	mutesDDL := "ALTER TABLE `mutes` ADD INDEX (`created_at`)"
	logsDDL := "ALTER TABLE `logs` ADD INDEX (`created_at`)"
	plan := &storage.Plan{
		Database: "cdb-resolute",
		Shards: []storage.ShardPlan{
			{Namespace: pershardNamespace, Shard: "-80", Placement: "host-a:3306", Changes: []storage.TableChange{
				{Namespace: pershardNamespace, Table: "mutes", DDL: mutesDDL, Operation: "alter"},
				{Namespace: pershardNamespace, Table: "logs", DDL: logsDDL, Operation: "alter"},
			}},
			{Namespace: pershardNamespace, Shard: "80-", Changes: []storage.TableChange{
				{Namespace: pershardNamespace, Table: "mutes", DDL: mutesDDL, Operation: "alter"},
			}},
		},
	}

	groups, err := buildShardedApplyOperationGroups(plan, pershardMembers(plan), newMemberOperationKeys(pershardMembers(plan)), "production", storage.ApplyOptions{}, "", "", pershardTestTime())
	require.NoError(t, err)

	placements := map[string]string{}
	for _, g := range groups {
		if g.Operation.OperationKind == storage.ApplyOperationKindWork {
			placements[g.Operation.OperationKey] = g.Operation.Placement
		}
	}
	assert.Equal(t, map[string]string{
		pershardNamespace + "/-80/mutes": "host-a:3306",
		pershardNamespace + "/-80/logs":  "host-a:3306",
		pershardNamespace + "/80-/mutes": "",
	}, placements)
}

// A placement wider than the column that stores it fails the apply before any
// operation is written, rather than being cut short into a different placement.
func TestBuildShardedApplyOperationGroupsRefusesAnOverlongPlacement(t *testing.T) {
	plan := &storage.Plan{
		Database: "cdb-resolute",
		Shards: []storage.ShardPlan{
			{Namespace: pershardNamespace, Shard: "-80", Placement: strings.Repeat("h", storage.PlacementMaxLen+1), Changes: []storage.TableChange{
				{Namespace: pershardNamespace, Table: "mutes", DDL: "ALTER TABLE `mutes` ADD INDEX (`created_at`)", Operation: "alter"},
			}},
		},
	}

	_, err := buildShardedApplyOperationGroups(plan, pershardMembers(plan), newMemberOperationKeys(pershardMembers(plan)), "production", storage.ApplyOptions{}, "", "", pershardTestTime())
	require.Error(t, err)
	assert.Contains(t, err.Error(), `placement for namespace "cdb_resolute_sharded" shard "-80" exceeds 255 characters`)
}

// A data plane's placement crosses the gRPC hop onto the control plane's
// stored plan, trimmed of surrounding whitespace.
func TestProtoShardPlansToStorageCarriesPlacement(t *testing.T) {
	got, err := protoShardPlansToStorage([]*ternv1.ShardPlan{{
		Namespace: pershardNamespace,
		Shard:     "-80",
		Placement: " host-a:3306 ",
		Changes: []*ternv1.TableChange{{
			Namespace:  pershardNamespace,
			TableName:  "mutes",
			Ddl:        "ALTER TABLE `mutes` ADD INDEX (`created_at`)",
			ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER,
		}},
	}})

	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, "host-a:3306", got[0].Placement)
}

// A VSchema-only plan carries no table DDL, so it is shaped as one
// deployment-scoped task-less group_finalizer — never a work operation with no
// tasks, which would have nothing to drive.
func TestBuildApplyOperationGroupsVSchemaOnlyPlanBuildsFinalizer(t *testing.T) {
	plan := &storage.Plan{
		Database: "cdb-resolute",
		Namespaces: map[string]*storage.NamespacePlanData{
			"cdb_resolute_001": {Artifacts: map[string]string{storage.VSchemaArtifactName: `{"tables": {}}`}},
		},
	}

	groups, shardedFanout, err := buildApplyOperationGroups(plan, nil, pershardMembers(plan), "production", storage.ApplyOptions{}, "", "", pershardTestTime())
	require.NoError(t, err)
	assert.False(t, shardedFanout)
	require.Len(t, groups, 1)
	assert.Equal(t, storage.ApplyOperationKindGroupFinalizer, groups[0].Operation.OperationKind)
	assert.Equal(t, "group_finalizer", groups[0].Operation.OperationKey)
	assert.Empty(t, groups[0].Tasks)
}

// A VSchema-only plan changing several namespaces still gets a single
// deployment-scoped finalizer whose drive applies every namespace's VSchema in
// one engine apply: a branch-based engine stands up one branch covering the
// whole deployment and validates every keyspace in it, so per-namespace
// operations would each validate keyspaces whose VSchema they never applied.
func TestBuildApplyOperationGroupsVSchemaOnlyPlanMultiNamespaceSingleFinalizer(t *testing.T) {
	plan := &storage.Plan{
		Database: "cdb-resolute",
		Namespaces: map[string]*storage.NamespacePlanData{
			pershardNamespace:  {Artifacts: map[string]string{storage.VSchemaArtifactName: `{"sharded": true}`}},
			"cdb_resolute_001": {Artifacts: map[string]string{storage.VSchemaArtifactName: `{"tables": {}}`}},
		},
	}

	groups, shardedFanout, err := buildApplyOperationGroups(plan, nil, pershardMembers(plan), "production", storage.ApplyOptions{}, "", "", pershardTestTime())
	require.NoError(t, err)
	assert.False(t, shardedFanout)
	require.Len(t, groups, 1)
	assert.Equal(t, storage.ApplyOperationKindGroupFinalizer, groups[0].Operation.OperationKind)
	assert.Equal(t, "group_finalizer", groups[0].Operation.OperationKey)
	assert.Empty(t, groups[0].Tasks)
}

// A plan with table DDL and no per-shard changes keeps the whole-deployment
// work shape: one operation per target carrying the plan's tasks.
func TestBuildApplyOperationGroupsTableDDLKeepsWorkShape(t *testing.T) {
	mutesDDL := "ALTER TABLE `mutes` ADD INDEX (`created_at`)"
	plan := &storage.Plan{
		Database: "cdb-resolute",
		Namespaces: map[string]*storage.NamespacePlanData{
			pershardNamespace: {
				Tables:    []storage.TableChange{{Namespace: pershardNamespace, Table: "mutes", DDL: mutesDDL, Operation: "alter"}},
				Artifacts: map[string]string{storage.VSchemaArtifactName: `{"sharded": true}`},
			},
		},
	}
	taskChanges := plan.FlatDDLChanges()
	require.Len(t, taskChanges, 1)

	groups, shardedFanout, err := buildApplyOperationGroups(plan, taskChanges, pershardMembers(plan), "production", storage.ApplyOptions{}, "", "", pershardTestTime())
	require.NoError(t, err)
	assert.False(t, shardedFanout)
	require.Len(t, groups, 1)
	assert.Equal(t, storage.ApplyOperationKindWork, groups[0].Operation.OperationKind)
	require.Len(t, groups[0].Tasks, 1)
	assert.Equal(t, mutesDDL, groups[0].Tasks[0].DDL)
}

// A plan whose only work is a finalize the engine asked for — no table DDL and
// no VSchema document — is shaped like a VSchema-only plan: one
// deployment-scoped task-less group_finalizer. Without it the apply would have
// no operation to drive and the finalize would never run.
func TestBuildApplyOperationGroupsFinalizeOnlyPlanBuildsFinalizer(t *testing.T) {
	plan := &storage.Plan{
		Database: "commerce",
		Namespaces: map[string]*storage.NamespacePlanData{
			"commerce": {Finalize: true},
		},
	}

	groups, shardedFanout, err := buildApplyOperationGroups(plan, nil, pershardMembers(plan), "production", storage.ApplyOptions{}, "", "", pershardTestTime())
	require.NoError(t, err)
	assert.False(t, shardedFanout)
	require.Len(t, groups, 1)
	assert.Equal(t, storage.ApplyOperationKindGroupFinalizer, groups[0].Operation.OperationKind)
	assert.Equal(t, "group_finalizer", groups[0].Operation.OperationKey)
	assert.Empty(t, groups[0].Tasks)
}

// A sharded plan adds a table to a keyspace whose VSchema document is
// unchanged, and the engine asks to finalize that keyspace once the table
// exists. The shard work is followed by the keyspace's group_finalizer, the
// same shape a VSchema change produces, so the finalize runs after the DDL.
func TestBuildApplyOperationGroupsShardedPlanSchedulesRequestedFinalize(t *testing.T) {
	createDDL := "CREATE TABLE `refunds` (`id` bigint NOT NULL, PRIMARY KEY (`id`))"
	plan := &storage.Plan{
		Database: "commerce",
		Namespaces: map[string]*storage.NamespacePlanData{
			"commerce": {
				Tables:   []storage.TableChange{{Namespace: "commerce", Table: "refunds", DDL: createDDL, Operation: "create"}},
				Finalize: true,
			},
		},
		Shards: []storage.ShardPlan{{Namespace: "commerce", Shard: "-", Changes: []storage.TableChange{
			{Namespace: "commerce", Table: "refunds", DDL: createDDL, Operation: "create"},
		}}},
	}

	groups, shardedFanout, err := buildApplyOperationGroups(plan, plan.FlatDDLChanges(), pershardMembers(plan), "production", storage.ApplyOptions{}, "", "", pershardTestTime())
	require.NoError(t, err)
	assert.True(t, shardedFanout)
	assert.Equal(t, map[string][]string{
		"commerce/-/refunds":       {createDDL},
		"commerce/group_finalizer": {},
	}, operationDDLByKey(groups))
	for _, g := range groups {
		if g.Operation.OperationKey == "commerce/group_finalizer" {
			assert.Equal(t, storage.ApplyOperationKindGroupFinalizer, g.Operation.OperationKind)
		}
	}
}

// A plan with table DDL but no per-shard plan runs as one work operation per
// target, a shape with nowhere to run a finalize. If its engine asked to
// finalize a namespace, the apply is refused rather than created without the
// finalize.
func TestBuildApplyOperationGroupsRefusesFinalizeWithoutShardPlan(t *testing.T) {
	plan := &storage.Plan{
		PlanIdentifier: "plan-finalize-unsharded",
		Database:       "commerce",
		Namespaces: map[string]*storage.NamespacePlanData{
			"commerce": {
				Tables:   []storage.TableChange{{Namespace: "commerce", Table: "refunds", DDL: "ALTER TABLE `refunds` ADD COLUMN `note` text", Operation: "alter"}},
				Finalize: true,
			},
		},
	}

	_, _, err := buildApplyOperationGroups(plan, plan.FlatDDLChanges(), pershardMembers(plan), "production", storage.ApplyOptions{}, "", "", pershardTestTime())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "plan plan-finalize-unsharded asks to finalize namespaces [commerce]")
}

// A sharded namespace keeps only the first change it saw per table, while each
// shard keeps its own. Shard -80 needs only the second of two drops of the same
// constraint, with its own engine record, and shard 80- needs both. Each task
// is numbered within its shard's changes to its table, the list the drive
// reads the task's engine record from, so -80's task runs its shard's change 1
// (the second drop) and never the namespace's first copy.
func TestBuildShardedApplyOperationGroupsNumbersTasksWithinTheirShard(t *testing.T) {
	const drop = "ALTER TABLE notes DROP CONSTRAINT notes_body_not_null"
	first := storage.TableChange{Namespace: pershardNamespace, Table: "notes", DDL: drop, Operation: "alter", Metadata: map[string]string{"helper": "leftover"}}
	second := storage.TableChange{Namespace: pershardNamespace, Table: "notes", DDL: drop, Operation: "alter", Metadata: map[string]string{"helper": "new"}}
	plan := &storage.Plan{
		Database:   "cdb-resolute",
		Namespaces: map[string]*storage.NamespacePlanData{pershardNamespace: {Tables: []storage.TableChange{first}}},
		Shards: []storage.ShardPlan{
			{Namespace: pershardNamespace, Shard: "-80", Changes: []storage.TableChange{second}},
			{Namespace: pershardNamespace, Shard: "80-", Changes: []storage.TableChange{first, second}},
		},
	}

	groups, err := buildShardedApplyOperationGroups(plan, pershardMembers(plan), newMemberOperationKeys(pershardMembers(plan)), "production", storage.ApplyOptions{}, "", "", pershardTestTime())
	require.NoError(t, err)

	ordinals := map[string][]int{}
	for _, g := range groups {
		for _, task := range g.Tasks {
			ordinals[g.Operation.OperationKey] = append(ordinals[g.Operation.OperationKey], task.PlanChangeOrdinal)
		}
	}
	assert.Equal(t, map[string][]int{
		pershardNamespace + "/-80/notes": {1},
		pershardNamespace + "/80-/notes": {1, 2},
	}, ordinals)
	byShard := storage.PlanShardChangesByTable(plan)
	minus80 := byShard[storage.PlanShardChangeTableKey(pershardNamespace, "-80", "notes")]
	assert.Equal(t, map[string]string{"helper": "new"}, minus80[0].Metadata, "-80's change 1 is the second drop's record")
}
