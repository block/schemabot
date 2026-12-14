package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
)

const shardedTestDDL = "ALTER TABLE `orders` ADD INDEX `idx_created_at`(`created_at`)"

// shardedProgress serves the progress of a running apply made of the given
// operation rows and tasks, with the given stored plan and generation
// manifest, and decodes it.
func shardedProgress(t *testing.T, ops []*storage.ApplyOperation, tasks []*storage.Task, plans *staticPlanStore, manifest ...string) apitypes.ProgressResponse {
	t.Helper()
	return serveShardedProgress(t, shardedProgressService(t, ops, tasks, plans, manifest...))
}

// shardedProgressService is the service shardedProgress serves from, for a
// test that adjusts it before the request.
func shardedProgressService(t *testing.T, ops []*storage.ApplyOperation, tasks []*storage.Task, plans *staticPlanStore, manifest ...string) *Service {
	t.Helper()
	apply := activeTestApply("apply-sharded")
	apply.PlanID = 7
	apply.ExternalID = "remote-apply"
	apply.ExpectedOperationKeys = manifest
	for _, op := range ops {
		op.ApplyID = apply.ID
		op.Deployment = "data-plane"
		if _, ok := state.NamespaceFinalizerKey(op.OperationKey); ok {
			op.OperationKind = storage.ApplyOperationKindGroupFinalizer
		} else {
			op.OperationKind = storage.ApplyOperationKindWork
		}
	}
	for _, task := range tasks {
		task.ApplyID = apply.ID
	}
	svc := New(&mockStorageWithApplyStores{
		plans:      plans,
		applies:    &staticApplyStore{apply: apply},
		tasks:      &capturingTaskStore{tasks: tasks},
		controls:   &memoryControlRequestStore{},
		operations: &staticApplyOperationStore{operations: ops},
	}, testServerConfig(), map[string]tern.Client{"default/staging": &mockTernClient{isRemote: true}},
		slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError})))
	return svc
}

// serveShardedProgress serves and decodes the progress of the apply
// shardedProgressService stored.
func serveShardedProgress(t *testing.T, svc *Service) apitypes.ProgressResponse {
	t.Helper()
	mux := http.NewServeMux()
	svc.ConfigureRoutes(mux)

	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/progress/apply/apply-sharded", nil))
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var resp apitypes.ProgressResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	return resp
}

// A table copying on two shards, one of them throttled, reports the throttle
// on that shard alone, so the CLI can name the shard whose host is under load
// rather than one reason for the whole table.
func TestProgressByApplyIDReportsEachShardsThrottle(t *testing.T) {
	ops := []*storage.ApplyOperation{
		shardOp(1, "shop_001/-80/orders", state.ApplyOperation.Running),
		shardOp(2, "shop_001/80-/orders", state.ApplyOperation.Running),
	}
	throttled := shardTask(1, state.Task.Running, 300, 1000)
	throttled.Throttled, throttled.ThrottleReason = true, "replica lag 12s >= 10s"

	resp := shardedProgress(t, ops, []*storage.Task{throttled, shardTask(2, state.Task.Running, 700, 1000)}, &staticPlanStore{})

	require.Len(t, resp.Tables, 1)
	shards := resp.Tables[0].Shards
	require.Len(t, shards, 2)
	assert.Equal(t, "-80", shards[0].Shard)
	assert.True(t, shards[0].Throttled)
	assert.Equal(t, "replica lag 12s >= 10s", shards[0].ThrottleReason)
	assert.Equal(t, "80-", shards[1].Shard)
	assert.False(t, shards[1].Throttled)
	assert.Empty(t, shards[1].ThrottleReason)
}

// A sharded apply on a data plane that runs 16 of an apply's operations at
// once reports 16 at a time, not the control plane's own cap, so the CLI's
// header names the limit the shards are actually queued behind.
func TestProgressByApplyIDStatesTheDataPlanesOperationLimit(t *testing.T) {
	ops := make([]*storage.ApplyOperation, 0, 40)
	for i := range 40 {
		ops = append(ops, shardOp(int64(i+1), fmt.Sprintf("shop_001/%02x-/orders", i), state.ApplyOperation.Pending))
	}
	svc := shardedProgressService(t, ops, nil, &staticPlanStore{})
	svc.config.MaxDriversPerApply = 32
	svc.storeDataPlaneDriverCap(deploymentCapKey{deployment: "data-plane", environment: "staging"}, 16)

	resp := serveShardedProgress(t, svc)

	assert.Equal(t, 16, resp.MaxOperationsAtOnce, "the data plane's lower cap is the one the response states")
}

func shardOp(id int64, key, opState string) *storage.ApplyOperation {
	return &storage.ApplyOperation{ID: id, OperationKey: key, State: opState}
}

func shardTask(opID int64, taskState string, copied, total int64) *storage.Task {
	return &storage.Task{
		ApplyOperationID: &opID, TaskIdentifier: fmt.Sprintf("task-%d", opID),
		Namespace: "shop_001", TableName: "orders", DDLAction: "alter", DDL: shardedTestDDL,
		State: taskState, RowsCopied: copied, RowsTotal: total,
	}
}

// A table copying across a keyspace's shards reads as one table with each
// shard listed under it, as the PR comment shows it: a shard whose wave has
// not started, and so has no task yet, lists as queued, the table's rows
// cover only the shard that reported, and its planned size covers every shard. The finalizer's VSchema change joins the
// VSchema display metadata with the diff the stored plan carries, and every
// operation row is still listed.
func TestProgressByApplyIDRollsAShardedApplyUpByTable(t *testing.T) {
	ops := []*storage.ApplyOperation{
		shardOp(1, "shop_001/-80/orders", state.ApplyOperation.Running),
		shardOp(2, "shop_001/80-/orders", state.ApplyOperation.Pending),
		shardOp(3, "shop_001/group_finalizer", state.ApplyOperation.Pending),
	}
	plan := &storage.Plan{Namespaces: map[string]*storage.NamespacePlanData{"shop_001": {
		Tables:    []storage.TableChange{{Table: "orders", EstimatedBytes: new(int64(23_400_000_000)), ShardCount: 2}},
		Finalize:  true,
		Artifacts: map[string]string{storage.VSchemaArtifactName: `{"tables":{"orders":{}}}`},
		Metadata:  map[string]string{storage.PlanMetadataVSchemaDiff: "+ orders"},
	}}}

	resp := shardedProgress(t, ops, []*storage.Task{shardTask(1, state.Task.Running, 620, 1000)}, &staticPlanStore{plan: plan})

	assert.True(t, resp.Sharded)
	assert.Equal(t, storage.DefaultMaxDriversPerApply, resp.MaxOperationsAtOnce,
		"the response says how many of the apply's operations the server runs at once, its default when unset")
	assert.Len(t, resp.Operations, 3, "every shard and finalizer row is still listed")
	require.Len(t, resp.Tables, 1, "the table reads once across its shards")
	table := resp.Tables[0]
	assert.Equal(t, "orders", table.TableName)
	assert.Equal(t, "shop_001", table.Keyspace)
	assert.Equal(t, shardedTestDDL, table.DDL)
	assert.Equal(t, state.Task.Running, table.Status)
	assert.Equal(t, int64(620), table.RowsCopied)
	assert.Equal(t, int64(1000), table.RowsTotal)
	assert.Equal(t, int32(62), table.PercentComplete)
	require.NotNil(t, table.EstimatedBytes, "the table carries its planned size")
	assert.Equal(t, int64(23_400_000_000), *table.EstimatedBytes)
	assert.Equal(t, int32(2), table.PlannedShards)
	require.Len(t, table.Shards, 2)
	assert.Equal(t, apitypes.ShardProgressResponse{Shard: "-80", Status: state.Task.Running, RowsCopied: 620, RowsTotal: 1000}, *table.Shards[0])
	assert.Equal(t, apitypes.ShardProgressResponse{Shard: "80-", Status: state.ApplyOperation.Pending}, *table.Shards[1])

	changes, err := apitypes.ParseVSchemaChanges(resp.Metadata)
	require.NoError(t, err)
	assert.Equal(t, []apitypes.VSchemaChange{{Namespace: "shop_001", Status: "", Diff: "+ orders"}}, changes)
}

// A table copying on one shard while the next waits its turn counts the
// plan's estimate for the waiting shard in its total, so its percent is of
// the whole table and the total reads as approximate. The estimate is each
// shard's own, never the keyspace's figure for every shard.
func TestProgressByApplyIDCountsThePlannedRowsOfShardsStillToCopy(t *testing.T) {
	ops := []*storage.ApplyOperation{
		shardOp(1, "shop_001/-80/orders", state.ApplyOperation.Running),
		shardOp(2, "shop_001/80-/orders", state.ApplyOperation.Pending),
	}
	shardChange := func(rows int64) []storage.TableChange {
		return []storage.TableChange{{Table: "orders", Operation: "alter", DDL: shardedTestDDL, EstimatedRows: new(rows)}}
	}
	plan := &storage.Plan{Namespaces: map[string]*storage.NamespacePlanData{"shop_001": {
		Tables: []storage.TableChange{{Table: "orders", Operation: "alter", EstimatedRows: new(int64(2_000)), ShardCount: 2}},
		Shards: []storage.ShardPlan{
			{Shard: "-80", Namespace: "shop_001", Changes: shardChange(1_000)},
			{Shard: "80-", Namespace: "shop_001", Changes: shardChange(1_200)},
		},
	}}}

	resp := shardedProgress(t, ops, []*storage.Task{shardTask(1, state.Task.Running, 620, 1000)}, &staticPlanStore{plan: plan})

	require.Len(t, resp.Tables, 1)
	table := resp.Tables[0]
	assert.Equal(t, int64(620), table.RowsCopied)
	assert.Equal(t, int64(2_200), table.RowsTotal, "the reported shard's total plus the waiting shard's estimate")
	assert.True(t, table.RowsTotalPlanned)
	assert.Equal(t, int32(28), table.PercentComplete)
}

// The plan's shard count decides whether its estimates can stand in for the
// shards still to copy. A plan that recorded no shard count, or one that
// spans more shards than have operations attached so far, leaves the total
// at what the reporting shard says, never marked planned.
func TestProgressByApplyIDCountsNoPlannedRowsUnlessEveryPlannedShardIsListed(t *testing.T) {
	shardChange := func(rows int64) []storage.TableChange {
		return []storage.TableChange{{Table: "orders", Operation: "alter", DDL: shardedTestDDL, EstimatedRows: new(rows)}}
	}
	for _, tc := range []struct {
		name       string
		shardCount int
	}{
		{name: "no shard count", shardCount: 0},
		{name: "more planned shards than operations", shardCount: 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ops := []*storage.ApplyOperation{
				shardOp(1, "shop_001/-80/orders", state.ApplyOperation.Running),
				shardOp(2, "shop_001/80-/orders", state.ApplyOperation.Pending),
			}
			plan := &storage.Plan{Namespaces: map[string]*storage.NamespacePlanData{"shop_001": {
				Tables: []storage.TableChange{{Table: "orders", Operation: "alter", EstimatedRows: new(int64(2_000)), ShardCount: tc.shardCount}},
				Shards: []storage.ShardPlan{
					{Shard: "-80", Namespace: "shop_001", Changes: shardChange(1_000)},
					{Shard: "80-", Namespace: "shop_001", Changes: shardChange(1_200)},
				},
			}}}

			resp := shardedProgress(t, ops, []*storage.Task{shardTask(1, state.Task.Running, 620, 1000)}, &staticPlanStore{plan: plan})

			require.Len(t, resp.Tables, 1)
			table := resp.Tables[0]
			assert.Equal(t, int64(620), table.RowsCopied)
			assert.Equal(t, int64(1000), table.RowsTotal, "only the reported shard's total")
			assert.False(t, table.RowsTotalPlanned)
		})
	}
}

// A table copying on -80 while 80- has no copy ahead of it keeps the
// reported shard's exact total: 80- adds no estimate when its change copies no
// rows, when its estimate is negative, or when it failed before reporting a
// total, so the total is never marked planned.
func TestProgressByApplyIDCountsNoPlannedRowsForAShardWithNoCopyAhead(t *testing.T) {
	shardChange := func(rows int64) []storage.TableChange {
		return []storage.TableChange{{Table: "orders", Operation: "alter", DDL: shardedTestDDL, EstimatedRows: new(rows)}}
	}
	planWith := func(secondShardRows int64) *storage.Plan {
		return &storage.Plan{Namespaces: map[string]*storage.NamespacePlanData{"shop_001": {
			Tables: []storage.TableChange{{Table: "orders", Operation: "alter", ShardCount: 2}},
			Shards: []storage.ShardPlan{
				{Shard: "-80", Namespace: "shop_001", Changes: shardChange(1_000)},
				{Shard: "80-", Namespace: "shop_001", Changes: shardChange(secondShardRows)},
			},
		}}}
	}
	instant := shardTask(2, state.Task.Pending, 0, 0)
	instant.TaskIdentifier = "task-2"
	instant.IsInstant = true

	for _, tc := range []struct {
		name        string
		secondState string
		secondTasks []*storage.Task
		secondRows  int64
	}{
		{name: "copies no rows", secondState: state.ApplyOperation.Pending, secondTasks: []*storage.Task{instant}, secondRows: 1_200},
		{name: "negative estimate", secondState: state.ApplyOperation.Pending, secondRows: -1},
		{name: "failed before reporting", secondState: state.ApplyOperation.Failed, secondRows: 1_200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ops := []*storage.ApplyOperation{
				shardOp(1, "shop_001/-80/orders", state.ApplyOperation.Running),
				shardOp(2, "shop_001/80-/orders", tc.secondState),
			}
			tasks := append([]*storage.Task{shardTask(1, state.Task.Running, 620, 1000)}, tc.secondTasks...)

			resp := shardedProgress(t, ops, tasks, &staticPlanStore{plan: planWith(tc.secondRows)})

			require.Len(t, resp.Tables, 1)
			table := resp.Tables[0]
			assert.Equal(t, int64(620), table.RowsCopied)
			assert.Equal(t, int64(1000), table.RowsTotal, "only the reported shard's total")
			assert.False(t, table.RowsTotalPlanned)
			assert.Equal(t, int32(62), table.PercentComplete)
		})
	}
}

// Each shard says whether its own change copies rows, from its own tasks, so
// a shard running an instant ALTER reads as applying while a sibling running a
// table copy does not. The table reads as a table copy whenever any of its
// shards runs one, whichever shard is listed first.
func TestProgressByApplyIDSaysWhichShardsCopyNoRows(t *testing.T) {
	ops := []*storage.ApplyOperation{
		shardOp(1, "shop_001/-80/orders", state.ApplyOperation.Running),
		shardOp(2, "shop_001/80-/orders", state.ApplyOperation.Running),
	}
	instant := shardTask(1, state.Task.Running, 0, 0)
	instant.IsInstant = true
	copying := shardTask(2, state.Task.Running, 400, 1000)
	copying.TaskIdentifier = "task-2"

	resp := shardedProgress(t, ops, []*storage.Task{instant, copying}, &staticPlanStore{})

	require.Len(t, resp.Tables, 1)
	table := resp.Tables[0]
	require.Len(t, table.Shards, 2)
	assert.True(t, table.Shards[0].CopiesNoRows, "-80 runs an instant ALTER")
	assert.False(t, table.Shards[1].CopiesNoRows, "80- runs a table copy")
	assert.Equal(t, "alter", table.ChangeType)
	assert.False(t, table.IsInstant, "a table with a shard copying rows is not instant")
}

// A table whose first listed shard has no tasks yet reads from the shards
// that have reported, not from the plan's stand-in for the first shard, which
// carries no instant flag. -80 is still pending and 80- runs an instant ALTER,
// so the table names the instant ALTER and the CLI reads it as applying, as
// the PR comment does.
func TestProgressByApplyIDReadsAShardedTableFromItsReportedShards(t *testing.T) {
	ops := []*storage.ApplyOperation{
		shardOp(1, "shop_001/-80/orders", state.ApplyOperation.Pending),
		shardOp(2, "shop_001/80-/orders", state.ApplyOperation.Running),
	}
	instant := shardTask(2, state.Task.Running, 0, 0)
	instant.IsInstant = true
	plan := &storage.Plan{Namespaces: map[string]*storage.NamespacePlanData{"shop_001": {
		Tables: []storage.TableChange{{Table: "orders", Operation: "alter", DDL: shardedTestDDL}},
	}}}

	resp := shardedProgress(t, ops, []*storage.Task{instant}, &staticPlanStore{plan: plan})

	require.Len(t, resp.Tables, 1)
	table := resp.Tables[0]
	assert.Equal(t, "alter", table.ChangeType)
	assert.True(t, table.IsInstant, "the one shard that reported runs an instant ALTER")
	assert.False(t, presentation.ChangeCopiesRows(table.ChangeType, table.IsInstant))
}

// While a sharded apply's operations attach one dispatch at a time, it reads
// as every operation its manifest declares: with only its first shard
// attached, the apply is still served as the rollout, the declared shard still
// to attach lists as pending under the table and among the operations, and the
// declared finalizer's VSchema change shows. A table none of whose shards has
// attached still names the change the plan reviewed for it, so a queued drop
// reads as a drop: each shard's own statement where the plan recorded one, the
// keyspace's otherwise.
func TestProgressByApplyIDReadsAShardedApplyAsItsDeclaredOperations(t *testing.T) {
	const dropRefunds = "DROP TABLE `refunds`"
	ops := []*storage.ApplyOperation{shardOp(1, "shop_001/-80/orders", state.ApplyOperation.Running)}
	plan := &storage.Plan{Namespaces: map[string]*storage.NamespacePlanData{"shop_001": {
		Tables: []storage.TableChange{
			{Table: "orders", ShardCount: 2},
			{Table: "refunds", DDL: "DROP TABLE `refunds` /* keyspace */", Operation: "drop"},
		},
		Shards:   []storage.ShardPlan{{Shard: "-80", Changes: []storage.TableChange{{Table: "refunds", DDL: dropRefunds, Operation: "drop"}}}},
		Finalize: true,
		Metadata: map[string]string{storage.PlanMetadataVSchemaDiff: "+ orders"},
	}}}

	resp := shardedProgress(t, ops, []*storage.Task{shardTask(1, state.Task.Running, 620, 1000)}, &staticPlanStore{plan: plan},
		"shop_001/-80/orders", "shop_001/80-/orders", "shop_001/-80/refunds", "shop_001/80-/refunds", "shop_001/group_finalizer")

	assert.Equal(t, state.Apply.Running, resp.State, "the stored apply state, not one operation's remote view")
	assert.True(t, resp.Sharded)
	require.Len(t, resp.Operations, 5)
	assert.Equal(t, "shop_001/80-/orders", resp.Operations[1].OperationKey)
	assert.Equal(t, state.ApplyOperation.Pending, resp.Operations[1].State)
	assert.Equal(t, storage.ApplyOperationKindWork, resp.Operations[1].OperationKind)
	assert.Equal(t, "shop_001/group_finalizer", resp.Operations[4].OperationKey)
	assert.Equal(t, storage.ApplyOperationKindGroupFinalizer, resp.Operations[4].OperationKind)
	require.Len(t, resp.Tables, 2)
	assert.Equal(t, int32(2), resp.Tables[0].PlannedShards, "the plan's shard count holds without a size estimate")
	assert.Nil(t, resp.Tables[0].EstimatedBytes)
	refunds := resp.Tables[1]
	assert.Equal(t, "refunds", refunds.TableName)
	assert.Equal(t, "drop", refunds.ChangeType)
	assert.Equal(t, dropRefunds+"\nDROP TABLE `refunds` /* keyspace */", refunds.DDL)
	assert.Equal(t, state.ApplyOperation.Pending, refunds.Status)
	require.Len(t, resp.Tables[0].Shards, 2)
	assert.Equal(t, apitypes.ShardProgressResponse{Shard: "-80", Status: state.Task.Running, RowsCopied: 620, RowsTotal: 1000}, *resp.Tables[0].Shards[0])
	assert.Equal(t, apitypes.ShardProgressResponse{Shard: "80-", Status: state.ApplyOperation.Pending}, *resp.Tables[0].Shards[1])

	changes, err := apitypes.ParseVSchemaChanges(resp.Metadata)
	require.NoError(t, err)
	assert.Equal(t, []apitypes.VSchemaChange{{Namespace: "shop_001", Status: "", Diff: "+ orders"}}, changes)
}

// When the operation rows cannot be listed, an apply whose manifest declares
// several operations is still served from storage, with its stored state and
// task rows, rather than as one operation's remote view.
func TestProgressByApplyIDServesADeclaredRolloutFromStorageWhenItsOperationsCannotBeListed(t *testing.T) {
	apply := activeTestApply("apply-sharded")
	apply.ExternalID = "remote-apply"
	apply.ExpectedOperationKeys = []string{"shop_001/-80/orders", "shop_001/80-/orders"}
	opID := int64(1)
	tasks := []*storage.Task{{ApplyID: apply.ID, ApplyOperationID: &opID, TaskIdentifier: "task-1", TableName: "orders", State: state.Task.Running}}
	client := &mockTernClient{isRemote: true}
	svc := New(&mockStorageWithApplyStores{
		plans:      &staticPlanStore{},
		applies:    &staticApplyStore{apply: apply},
		tasks:      &capturingTaskStore{tasks: tasks},
		controls:   &memoryControlRequestStore{},
		operations: &staticApplyOperationStore{err: errors.New("storage unavailable")},
	}, testServerConfig(), map[string]tern.Client{"default/staging": client},
		slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError})))
	mux := http.NewServeMux()
	svc.ConfigureRoutes(mux)

	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/progress/apply/apply-sharded", nil))
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var resp apitypes.ProgressResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))

	assert.Nil(t, client.progressReq, "the data plane is not asked for one operation's view")
	assert.Equal(t, state.Apply.Running, resp.State)
	require.Len(t, resp.Tables, 1)
	assert.Equal(t, "task-1", resp.Tables[0].TaskID)
}

// A table on its keyspace's only shard keeps its task row as it is, with no
// shard to name, and a finalizer that only finalizes the keyspace adds no
// VSchema change.
func TestProgressByApplyIDKeepsAnOnlyShardTablesRow(t *testing.T) {
	ops := []*storage.ApplyOperation{
		shardOp(1, "shop_001/-/orders", state.ApplyOperation.Completed),
		shardOp(2, "shop_001/group_finalizer", state.ApplyOperation.Completed),
	}
	plan := &storage.Plan{Namespaces: map[string]*storage.NamespacePlanData{"shop_001": {Finalize: true}}}

	resp := shardedProgress(t, ops, []*storage.Task{shardTask(1, state.Task.Completed, 80, 80)}, &staticPlanStore{plan: plan})

	assert.True(t, resp.Sharded)
	require.Len(t, resp.Tables, 1)
	assert.Equal(t, "task-1", resp.Tables[0].TaskID, "the task row keeps its identity")
	assert.Empty(t, resp.Tables[0].Shards)
	assert.NotContains(t, resp.Metadata, apitypes.VSchemaChangesMetadataKey)
}

// A finalizer shows a VSchema change only with the diff the stored plan
// carries for its keyspace, so a plan that cannot be read, or carries no diff,
// shows none.
func TestProgressByApplyIDShowsAFinalizerOnlyWithItsVSchemaDiff(t *testing.T) {
	for name, plans := range map[string]*staticPlanStore{
		"a plan read error":           {err: errors.New("storage unavailable")},
		"a missing stored plan":       {},
		"a plan without the keyspace": {plan: &storage.Plan{Namespaces: map[string]*storage.NamespacePlanData{}}},
		"a plan without a diff":       {plan: &storage.Plan{Namespaces: map[string]*storage.NamespacePlanData{"shop_001": {Finalize: true}}}},
	} {
		t.Run(name, func(t *testing.T) {
			ops := []*storage.ApplyOperation{
				shardOp(1, "shop_001/-80/orders", state.ApplyOperation.Completed),
				shardOp(2, "shop_001/80-/orders", state.ApplyOperation.Completed),
				shardOp(3, "shop_001/group_finalizer", state.ApplyOperation.Running),
			}

			resp := shardedProgress(t, ops, nil, plans)

			assert.True(t, resp.Sharded)
			assert.NotContains(t, resp.Metadata, apitypes.VSchemaChangesMetadataKey)
		})
	}
}

// An apply whose operations are not one change's shards keeps its table rows
// and is not marked sharded.
func TestProgressByApplyIDLeavesAnUnshardedApplysRows(t *testing.T) {
	ops := []*storage.ApplyOperation{
		{ID: 1, Deployment: "us-east", State: state.ApplyOperation.Running},
		{ID: 2, Deployment: "us-west", State: state.ApplyOperation.Pending},
	}
	apply := activeTestApply("apply-sharded")
	opID := int64(1)
	tasks := []*storage.Task{{ApplyID: apply.ID, ApplyOperationID: &opID, TaskIdentifier: "task-1", TableName: "orders", State: state.Task.Running}}
	svc := New(&mockStorageWithApplyStores{
		plans:      &staticPlanStore{},
		applies:    &staticApplyStore{apply: apply},
		tasks:      &capturingTaskStore{tasks: tasks},
		controls:   &memoryControlRequestStore{},
		operations: &staticApplyOperationStore{operations: ops},
	}, testServerConfig(), map[string]tern.Client{"default/staging": &mockTernClient{isRemote: true}},
		slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError})))
	mux := http.NewServeMux()
	svc.ConfigureRoutes(mux)

	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/progress/apply/apply-sharded", nil))
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var resp apitypes.ProgressResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))

	assert.False(t, resp.Sharded)
	require.Len(t, resp.Tables, 1)
	assert.Equal(t, "task-1", resp.Tables[0].TaskID)
}
