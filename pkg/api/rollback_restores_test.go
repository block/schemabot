package api

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// applyDropRecords is a pending drops store holding the drops an apply recorded
// and the copy each target kept of them.
type applyDropRecords struct {
	storage.PendingDropStore
	drops   []*storage.PendingDrop
	targets map[int64][]*storage.PendingDropTarget
}

func (d *applyDropRecords) ListByApply(_ context.Context, applyID int64) ([]*storage.PendingDrop, error) {
	var out []*storage.PendingDrop
	for _, drop := range d.drops {
		if drop.ApplyID == applyID {
			out = append(out, drop)
		}
	}
	return out, nil
}

func (d *applyDropRecords) ListTargets(_ context.Context, pendingDropID int64) ([]*storage.PendingDropTarget, error) {
	return d.targets[pendingDropID], nil
}

// rollbackDropStorage serves a rollback's source plan and the pending drops
// its apply recorded.
type rollbackDropStorage struct {
	mockStorageWithPlanLookup
	drops *applyDropRecords
}

func (s *rollbackDropStorage) PendingDrops() storage.PendingDropStore { return s.drops }

const ordersDropID = "drop_orders_20261208"

var ordersQuarantinedAt = time.Date(2026, 12, 8, 14, 30, 22, 0, time.UTC)

// ordersDrop is the pending drop apply_rollback recorded for payments.orders,
// with one copy on the environment's target in state.
func ordersDrop(state storage.PendingDropTargetState) *applyDropRecords {
	return &applyDropRecords{
		drops: []*storage.PendingDrop{{
			ID: 5, DropIdentifier: ordersDropID, ApplyID: 1,
			Database: "payments", DatabaseType: storage.DatabaseTypeMySQL, Environment: "staging",
			SchemaName: "payments", TableName: "orders",
		}},
		targets: map[int64][]*storage.PendingDropTarget{5: {{
			PendingDropID: 5, Deployment: DefaultDeployment, Target: "payments-staging-target",
			QuarantineTable: "20261208143022000_orders", QuarantinedAt: &ordersQuarantinedAt,
			RetentionSeconds: int64((72 * time.Hour).Seconds()), State: state,
		}}},
	}
}

// shardedOrdersDrop is ordersDrop with one copy on each of two shards, in
// the given states.
func shardedOrdersDrop(first, second storage.PendingDropTargetState) *applyDropRecords {
	drop := ordersDrop(first)
	copied := *drop.targets[5][0]
	copied.Target, copied.State = "payments-staging-target-2", second
	drop.targets[5] = append(drop.targets[5], &copied)
	return drop
}

// ordersDropSourcePlan is a source plan of a dbType database whose apply
// dropped orders and added a column to users.
func ordersDropSourcePlan(dbType string) *storage.Plan {
	plan := rollbackSourcePlan()
	plan.DatabaseType = dbType
	rows := int64(1200)
	ns := plan.Namespaces["payments"]
	ns.Tables = append(ns.Tables, storage.TableChange{
		Namespace: "payments", Table: "orders", Operation: "drop", DDL: "DROP TABLE `orders`", EstimatedRows: &rows,
	})
	ns.OriginalFiles["orders.sql"] = "CREATE TABLE orders (id bigint primary key)"
	if dbType == storage.DatabaseTypePostgres {
		for i := range ns.Tables {
			ns.Tables[i].DDL = strings.ReplaceAll(ns.Tables[i].DDL, "`", "")
		}
	}
	return plan
}

func createOrdersChange() *ternv1.TableChange {
	return &ternv1.TableChange{
		TableName: "orders", ChangeType: ternv1.ChangeType_CHANGE_TYPE_CREATE,
		Ddl: "CREATE TABLE `orders` (`id` bigint NOT NULL, PRIMARY KEY (`id`))",
	}
}

// ordersRollbackClient answers the full rollback diff with a CREATE of orders
// beside the users reversal, and the diff that withholds orders with the users
// reversal alone.
func ordersRollbackClient() *scopedRollbackClient {
	return &scopedRollbackClient{
		withheld: "orders",
		full: &ternv1.PlanResponse{Changes: []*ternv1.SchemaChange{{
			Namespace:    "payments",
			TableChanges: []*ternv1.TableChange{createOrdersChange(), rollbackUsersChange()},
		}}},
		scoped: &ternv1.PlanResponse{
			Changes: []*ternv1.SchemaChange{{
				Namespace:    "payments",
				TableChanges: []*ternv1.TableChange{rollbackUsersChange()},
			}},
			ExemptTables: []*ternv1.ExemptTables{{
				Namespace: "payments",
				Tables:    []string{"flyway_schema_history", "orders"},
				Reason:    apitypes.ExemptReasonIgnoreTables,
			}},
		},
	}
}

// An apply dropped orders, whose copy is still in quarantine, and added a
// column to users. The rollback restores orders from its copy, rows
// included, instead of creating it empty, and reverses the users change. The
// plan withholds orders from the engine, so nothing creates it, and the
// stored plan records the restore an apply of it runs first. MySQL and
// PostgreSQL decide this the same way.
func TestExecuteRollbackPlanRestoresAQuarantinedDropAndRevertsTheRest(t *testing.T) {
	for _, dbType := range []string{storage.DatabaseTypeMySQL, storage.DatabaseTypePostgres} {
		t.Run(dbType, func(t *testing.T) {
			testRollbackRestoresAQuarantinedDrop(t, dbType)
		})
	}
}

func testRollbackRestoresAQuarantinedDrop(t *testing.T, dbType string) {
	plans := &rollbackSourcePlanStore{source: ordersDropSourcePlan(dbType)}
	client := ordersRollbackClient()
	svc, apply := newRollbackServiceWithStorage(&rollbackDropStorage{
		mockStorageWithPlanLookup: mockStorageWithPlanLookup{plans: plans},
		drops:                     ordersDrop(storage.PendingDropTargetQuarantined),
	}, client, dbType)

	resp, err := svc.ExecuteRollbackPlanRestoringDrops(t.Context(), apply)
	require.NoError(t, err)

	require.Len(t, client.requests, 2)
	assert.Equal(t, []string{"flyway_schema_history", "orders"}, client.requests[1].GetIgnoreTables(),
		"the rollback withholds the restored table from the engine")

	rows := int64(1200)
	expires := ordersQuarantinedAt.Add(72 * time.Hour)
	assert.Equal(t, []*apitypes.RollbackRestore{{
		Namespace: "payments", Table: "orders", DropID: ordersDropID, EstimatedRows: &rows, ExpiresAt: &expires,
	}}, resp.RollbackRestores)
	assert.Empty(t, resp.RollbackEmptyTables, "a restored table does not come back empty")
	assert.True(t, resp.HasChanges())
	require.Len(t, resp.Changes, 1)
	require.Len(t, resp.Changes[0].TableChanges, 1)
	assert.Equal(t, "ALTER TABLE `users` DROP COLUMN `note`", resp.Changes[0].TableChanges[0].DDL)
	assert.Empty(t, resp.RollbackLeavesAlone, "a restored table is not a table the rollback leaves alone")
	require.Len(t, resp.ExemptTables, 1)
	assert.Equal(t, []string{"flyway_schema_history"}, resp.ExemptTables[0].Tables,
		"a table withheld because the rollback restores it is not reported as withheld by ignore_tables")

	require.NotNil(t, plans.created)
	assert.Equal(t, map[string][]storage.PlanRestore{"payments": {{
		Table: "orders", DropID: ordersDropID, SourceApply: "apply_rollback", EstimatedRows: &rows, ExpiresAt: &expires,
	}}}, plans.created.Restores())
	changes := plans.created.FlatDDLChanges()
	require.Len(t, changes, 1)
	assert.Equal(t, "users", changes[0].Table)
	assert.Equal(t, []string{"flyway_schema_history", "orders"}, plans.created.IgnoreTables(),
		"a re-plan of the rollback withholds the restored table, which is back on the target by then")
}

// A rollback plan restores a dropped table from quarantine only for a client
// that says it shows restores. Any other client, such as a CLI released before
// restores, gets the CREATE TABLE it can show: a plan whose only work is a
// restore would look empty to it, and the table would stay dropped.
func TestRollbackPlanRestoresOnlyForAClientThatShowsThem(t *testing.T) {
	for _, tt := range []struct {
		name          string
		showsRestores bool
	}{
		{name: "client shows restores", showsRestores: true},
		{name: "client does not show restores", showsRestores: false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			plans := &rollbackSourcePlanStore{source: ordersDropSourcePlan(storage.DatabaseTypeMySQL)}
			client := ordersRollbackClient()
			svc, apply := newRollbackServiceWithStorage(&rollbackDropStorage{
				mockStorageWithPlanLookup: mockStorageWithPlanLookup{plans: plans},
				drops:                     ordersDrop(storage.PendingDropTargetQuarantined),
			}, client, storage.DatabaseTypeMySQL)

			resp, err := svc.rollbackPlanFor(t.Context(), apply, tt.showsRestores)
			require.NoError(t, err)

			if tt.showsRestores {
				require.Len(t, resp.RollbackRestores, 1)
				assert.Equal(t, "orders", resp.RollbackRestores[0].Table)
				return
			}
			assertRollbackCreatesOrders(t, client, plans, resp)
		})
	}
}

// The rollback plan request declares that the client shows restores in its
// query, so a server that predates the flag ignores it instead of refusing
// the strictly decoded body.
func TestRollbackPlanShowsRestoresReadsTheQuery(t *testing.T) {
	assert.True(t, rollbackPlanShowsRestores(httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/rollback/plan?shows_restores=true", nil)))
	assert.False(t, rollbackPlanShowsRestores(httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/rollback/plan", nil)))
	assert.False(t, rollbackPlanShowsRestores(httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/rollback/plan?shows_restores=false", nil)))
}

// An apply dropped payments.orders, whose copy is still in quarantine, and
// added a column to archive.orders. The rollback withholds a restored table by
// its name alone, which would also withhold the archive.orders reversal, so it
// keeps the CREATE of payments.orders, plans no restore, and names it as
// coming back empty for that reason. Both tables are rolled back,
// payments.orders without its rows. When the copy was already dropped, the
// plan names that instead, since no copy is left that sharing the name holds
// back. When the copy is not yet confirmed in quarantine, the plan names the
// shared name, since planning again once it is confirmed would still create
// the table empty.
func TestExecuteRollbackPlanCreatesADropWhoseNameChangesInAnotherNamespace(t *testing.T) {
	for _, tc := range []struct {
		name   string
		copy   storage.PendingDropTargetState
		reason string
	}{
		{name: "copy quarantined", copy: storage.PendingDropTargetQuarantined, reason: apitypes.RollbackEmptyNameShared},
		{name: "copy dropped", copy: storage.PendingDropTargetDropped, reason: apitypes.RollbackEmptyCopyDropped},
		{name: "copy not yet quarantined", copy: storage.PendingDropTargetExpected, reason: apitypes.RollbackEmptyNameShared},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := ordersDropSourcePlan(storage.DatabaseTypeMySQL)
			source.Namespaces["archive"] = &storage.NamespacePlanData{
				Tables: []storage.TableChange{
					{Namespace: "archive", Table: "orders", Operation: "alter", DDL: "ALTER TABLE `orders` ADD COLUMN `note` text"},
				},
				OriginalFiles:         map[string]string{"orders.sql": "CREATE TABLE orders (id bigint primary key)"},
				OriginalFilesCaptured: true,
			}
			plans := &rollbackSourcePlanStore{source: source}
			client := ordersRollbackClient()
			client.full.Changes = append(client.full.Changes, &ternv1.SchemaChange{
				Namespace: "archive",
				TableChanges: []*ternv1.TableChange{{
					TableName: "orders", ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER,
					Ddl: "ALTER TABLE `orders` DROP COLUMN `note`",
				}},
			})
			svc, apply := newRollbackServiceWithStorage(&rollbackDropStorage{
				mockStorageWithPlanLookup: mockStorageWithPlanLookup{plans: plans},
				drops:                     ordersDrop(tc.copy),
			}, client, storage.DatabaseTypeMySQL)

			resp, err := svc.ExecuteRollbackPlanRestoringDrops(t.Context(), apply)
			require.NoError(t, err)

			require.Len(t, client.requests, 1, "nothing is withheld, so the full diff is the plan")
			assert.Empty(t, resp.RollbackRestores)
			require.NotNil(t, plans.created)
			assert.Empty(t, plans.created.Restores())
			var tables []string
			for _, change := range plans.created.FlatDDLChanges() {
				tables = append(tables, change.Namespace+"."+change.Table+":"+change.Operation)
			}
			assert.ElementsMatch(t, []string{"payments.orders:create", "payments.users:alter", "archive.orders:alter"}, tables)
			assert.Equal(t, []*apitypes.RollbackEmptyTable{{Namespace: "payments", Table: "orders", Reason: tc.reason}}, resp.RollbackEmptyTables,
				"the plan names payments.orders as coming back empty, and why")
		})
	}
}

// A dropped table comes back empty when its copy cannot be restored: the
// copy was dropped for good, the table was dropped with no copy kept, or the
// apply recorded no copy at all. When one shard's copy is gone and another's
// is not yet confirmed, the plan names the copy that is gone, since waiting
// for the other one restores nothing. The rollback keeps the CREATE TABLE, plans no
// restore, and names the table as coming back empty with the reason, on MySQL
// and PostgreSQL alike. The stored plan records it too, so a comment rebuilt
// from storage after a restart still says the rows are lost.
func TestExecuteRollbackPlanCreatesADropWhoseCopyIsGone(t *testing.T) {
	tests := []struct {
		name   string
		drops  *applyDropRecords
		reason string
	}{
		{name: "copy dropped for good", drops: ordersDrop(storage.PendingDropTargetDropped), reason: apitypes.RollbackEmptyCopyDropped},
		{name: "copy missing", drops: ordersDrop(storage.PendingDropTargetMissing), reason: apitypes.RollbackEmptyCopyMissing},
		{name: "copy never moved", drops: ordersDrop(storage.PendingDropTargetNeverMoved), reason: apitypes.RollbackEmptyCopyNeverMoved},
		{name: "copy not yet quarantined", drops: ordersDrop(storage.PendingDropTargetExpected), reason: apitypes.RollbackEmptyCopyUnconfirmed},
		{name: "copy already restored", drops: ordersDrop(storage.PendingDropTargetRestored), reason: apitypes.RollbackEmptyCopyRestored},
		{name: "one copy not yet quarantined and another never moved", drops: shardedOrdersDrop(storage.PendingDropTargetExpected, storage.PendingDropTargetNeverMoved), reason: apitypes.RollbackEmptyCopyNeverMoved},
		{name: "no copy recorded", drops: &applyDropRecords{drops: ordersDrop(storage.PendingDropTargetQuarantined).drops}, reason: apitypes.RollbackEmptyNoCopy},
		{name: "no drop recorded", drops: &applyDropRecords{}, reason: apitypes.RollbackEmptyNoCopy},
	}
	for _, dbType := range []string{storage.DatabaseTypeMySQL, storage.DatabaseTypePostgres} {
		for _, tt := range tests {
			t.Run(dbType+"/"+tt.name, func(t *testing.T) {
				plans := &rollbackSourcePlanStore{source: ordersDropSourcePlan(dbType)}
				client := ordersRollbackClient()
				svc, apply := newRollbackServiceWithStorage(&rollbackDropStorage{
					mockStorageWithPlanLookup: mockStorageWithPlanLookup{plans: plans},
					drops:                     tt.drops,
				}, client, dbType)

				resp, err := svc.ExecuteRollbackPlanRestoringDrops(t.Context(), apply)
				require.NoError(t, err)

				assertRollbackCreatesOrders(t, client, plans, resp)
				want := []*apitypes.RollbackEmptyTable{{Namespace: "payments", Table: "orders", Reason: tt.reason}}
				assert.Equal(t, want, resp.RollbackEmptyTables)
				assert.Equal(t, map[string][]storage.PlanEmptyTable{"payments": {{Table: "orders", Reason: tt.reason}}}, plans.created.EmptyTables(),
					"the stored plan records the table as coming back empty")
				assert.Equal(t, want, PlanContentFromStorage(plans.created).RollbackEmptyTables,
					"the stored plan reads back the table as coming back empty")
			})
		}
	}
}

// A rollback for a client that does not show restores plans none: a
// quarantined copy of a dropped table is left where it is and the table is
// created empty.
func TestExecuteRollbackPlanForApplyCreatesEveryDrop(t *testing.T) {
	plans := &rollbackSourcePlanStore{source: ordersDropSourcePlan(storage.DatabaseTypeMySQL)}
	client := ordersRollbackClient()
	svc, apply := newRollbackServiceWithStorage(&rollbackDropStorage{
		mockStorageWithPlanLookup: mockStorageWithPlanLookup{plans: plans},
		drops:                     ordersDrop(storage.PendingDropTargetQuarantined),
	}, client, storage.DatabaseTypeMySQL)

	resp, err := svc.ExecuteRollbackPlanForApply(t.Context(), apply)
	require.NoError(t, err)

	assertRollbackCreatesOrders(t, client, plans, resp)
}

// assertRollbackCreatesOrders checks that a rollback planned the CREATE of
// orders beside the users reversal, from the one full diff, and recorded no
// restore.
func assertRollbackCreatesOrders(t *testing.T, client *scopedRollbackClient, plans *rollbackSourcePlanStore, resp *apitypes.PlanResponse) {
	t.Helper()
	require.Len(t, client.requests, 1, "nothing is withheld, so the full diff is the plan")
	assert.Empty(t, resp.RollbackRestores)
	require.NotNil(t, plans.created)
	assert.Empty(t, plans.created.Restores())
	var tables []string
	for _, change := range plans.created.FlatDDLChanges() {
		tables = append(tables, change.Table+":"+change.Operation)
	}
	assert.ElementsMatch(t, []string{"orders:create", "users:alter"}, tables)
}

// refundsRollbackPlan is a rollback of apply-drop, which dropped refunds from
// shop. It restores refunds from quarantine and, when alsoReverts is set, also
// reverts a column apply-drop added to users.
func refundsRollbackPlan(alsoReverts bool) *storage.Plan {
	plan := &storage.Plan{
		ID: 1, PlanIdentifier: "plan-rollback", Database: "shop", DatabaseType: storage.DatabaseTypeMySQL,
		Deployment: "dataplane", Target: "shop-001", Environment: "staging",
		Namespaces: map[string]*storage.NamespacePlanData{"shop": {}},
	}
	if alsoReverts {
		plan.Namespaces["shop"].Tables = []storage.TableChange{
			{Namespace: "shop", Table: "users", Operation: "alter", DDL: "ALTER TABLE `users` DROP COLUMN `note`"},
		}
	}
	plan.RecordRestores(map[string][]storage.PlanRestore{"shop": {{Table: "refunds", DropID: restoreDropID, SourceApply: "apply-drop"}}})
	return plan
}

// rollbackApplyStorage is the storage of a service that both restores a
// rollback's tables and queues its apply.
type rollbackApplyStorage struct {
	svc       *Service
	applies   *restoreApplyStore
	created   *capturingApplyStore
	client    *restoreTernClient
	mergeGate *capturingMergeGateStore
}

// newRollbackApplyService serves plan, with shop on the one target a
// rollback runs on, and quarantines refunds' copy there.
func newRollbackApplyService(t *testing.T, plan *storage.Plan) rollbackApplyStorage {
	t.Helper()
	tasks := &capturingTaskStore{}
	created := &capturingApplyStore{taskStore: tasks}
	applies := &restoreApplyStore{ApplyStore: created, applies: []*storage.Apply{completedDropApply()}}
	client := &restoreTernClient{targets: map[string]*restoreTarget{
		"shop-001": {server: "uuid-1", copies: []*ternv1.PendingDropCopy{refundsCopy("20261208143022123_refunds", "shop", "apply-drop")}},
	}}
	mergeGate := &capturingMergeGateStore{}
	svc := newRestoreServiceWithStorage(t, &mockStorageWithApplyStores{
		plans:      &staticPlanStore{plan: plan},
		applies:    applies,
		tasks:      tasks,
		locks:      &emptyLockStore{},
		applyLogs:  &noopApplyLogStore{},
		operations: &restoreOperationStore{},
		mergeGate:  mergeGate,
	}, client, "shop-001")
	return rollbackApplyStorage{svc: svc, applies: applies, created: created, client: client, mergeGate: mergeGate}
}

// A rollback that restores refunds and reverts a users change renames
// refunds' copy back first, under the held apply target, and
// then queues the apply that reverts users. The response names what was
// restored.
func TestExecuteApplyRestoresARollbacksTablesBeforeQueuingIt(t *testing.T) {
	env := newRollbackApplyService(t, refundsRollbackPlan(true))

	resp, applyID, err := env.svc.ExecuteApply(t.Context(), ApplyRequest{PlanID: "plan-rollback", Environment: "staging"})
	require.NoError(t, err)

	assert.Equal(t, []string{"shop-001:20261208143022123_refunds"}, env.client.renames())
	assert.Equal(t, []string{"shop/mysql/staging"}, env.applies.held)
	assert.Equal(t, []*apitypes.RollbackRestore{{Namespace: "shop", Table: "refunds", DropID: restoreDropID}}, resp.Restored)
	assert.True(t, resp.Accepted)
	assert.NotZero(t, applyID)
	require.NotNil(t, env.created.apply, "the users reversal is queued after the restore")
}

// A rollback whose only work is restoring refunds restores it, then stores
// itself as a completed rollback apply with no tasks to run. Like a rollback a
// drive completes, it records the merge gate request that re-plans the
// target's other PRs and hands the apply to the PR check refresh, which blocks
// the PR's check.
func TestExecuteApplyStoresARestoreOnlyRollbackAsACompletedApply(t *testing.T) {
	env := newRollbackApplyService(t, refundsRollbackPlan(false))
	woken := 0
	env.svc.OnMergeGateRecorded = func() { woken++ }
	var refreshed *storage.Apply
	env.svc.OnRestoreOnlyRollbackStored = func(apply *storage.Apply) { refreshed = apply }

	resp, applyID, err := env.svc.ExecuteApply(t.Context(), ApplyRequest{PlanID: "plan-rollback", Environment: "staging"})
	require.NoError(t, err)

	assert.Equal(t, []string{"shop-001:20261208143022123_refunds"}, env.client.renames())
	require.NotNil(t, env.created.apply, "the restore-only rollback is stored as an apply")
	stored := env.created.apply
	assert.Equal(t, &apitypes.ApplyResponse{
		Accepted:     true,
		ApplyID:      stored.ApplyIdentifier,
		Restored:     []*apitypes.RollbackRestore{{Namespace: "shop", Table: "refunds", DropID: restoreDropID}},
		RestoredOnly: true,
	}, resp)
	assert.Equal(t, int64(123), applyID)
	assert.Equal(t, state.Apply.Completed, stored.State)
	assert.True(t, stored.IsRollback())
	require.NotNil(t, stored.StartedAt)
	require.NotNil(t, stored.CompletedAt)
	assert.Equal(t, "shop", stored.Database)
	assert.Equal(t, "staging", stored.Environment)
	assert.Empty(t, env.created.taskStore.tasks, "a restore-only rollback has no tasks for a drive to run")

	require.Len(t, env.mergeGate.recorded, 1)
	assert.Equal(t, int64(123), env.mergeGate.recorded[0].ApplyID)
	assert.Equal(t, stored.ApplyIdentifier, env.mergeGate.recorded[0].ApplyIdentifier)
	assert.Equal(t, "shop", env.mergeGate.recorded[0].DatabaseName)
	assert.Equal(t, 1, woken)
	require.NotNil(t, refreshed)
	assert.Equal(t, int64(123), refreshed.ID)
	assert.Equal(t, stored.ApplyIdentifier, refreshed.ApplyIdentifier)
}

// When the restore-only rollback cannot be stored, the refusal names refunds,
// which stays restored, and nothing records a merge gate request or refreshes
// the PR check for an apply that does not exist.
func TestExecuteApplyNamesTheRestoresWhenARestoreOnlyRollbackIsNotStored(t *testing.T) {
	env := newRollbackApplyService(t, refundsRollbackPlan(false))
	env.created.err = errors.New("storage unavailable")
	env.svc.OnMergeGateRecorded = func() {}
	refreshed := false
	env.svc.OnRestoreOnlyRollbackStored = func(*storage.Apply) { refreshed = true }

	_, _, err := env.svc.ExecuteApply(t.Context(), ApplyRequest{PlanID: "plan-rollback", Environment: "staging"})
	require.Error(t, err)

	assert.Equal(t, []string{"shop-001:20261208143022123_refunds"}, env.client.renames())
	kept, ok := errors.AsType[*RollbackRestoresKeptError](err)
	require.True(t, ok, "the refusal names the restored tables: %v", err)
	assert.Equal(t, []string{"shop.refunds"}, kept.Tables)
	assert.Empty(t, env.mergeGate.recorded)
	assert.False(t, refreshed)
}

// A rollback never creates empty a table it planned to restore. When the
// restore cannot finish, the apply is refused and nothing is queued: a
// copy was dropped after the plan, an apply is running on the target, the
// rename stopped part-way, an earlier restore already renamed the copy back,
// or the data plane predates restores. Each refusal says to plan the rollback
// again, since confirming the same plan again would refuse the same way.
func TestExecuteApplyRefusesARollbackWhoseRestoreDoesNotFinish(t *testing.T) {
	tests := []struct {
		name         string
		breakRestore func(env rollbackApplyStorage)
		want         string
		// dataPlaneOutdated marks a refusal that answers 501 with
		// data_plane_outdated and renames nothing.
		dataPlaneOutdated bool
	}{
		{
			name:         "copy gone",
			breakRestore: func(env rollbackApplyStorage) { env.client.targets["shop-001"].copies = nil },
			want:         restoreDropID,
		},
		{
			name: "apply running on the target",
			breakRestore: func(env rollbackApplyStorage) {
				env.applies.applies = append(env.applies.applies, &storage.Apply{
					ApplyIdentifier: "apply-busy", Database: "shop", DatabaseType: storage.DatabaseTypeMySQL, Environment: "staging", State: state.Apply.Running,
				})
			},
			want: "apply-busy",
		},
		{
			name:         "rename stops part-way",
			breakRestore: func(env rollbackApplyStorage) { env.client.targets["shop-001"].incomplete = true },
			want:         "Run 'schemabot pending-drops -d shop -e staging' to see where each copy is, then plan the rollback again.",
		},
		{
			name:         "an earlier restore already renamed it back",
			breakRestore: func(env rollbackApplyStorage) { env.client.targets["shop-001"].restoredEarlier = true },
			want:         "An earlier restore already brought shop.refunds back",
		},
		{
			name:              "the data plane predates listing pending drops",
			breakRestore:      func(env rollbackApplyStorage) { env.client.targets["shop-001"].outdated = true },
			want:              "cannot restore pending drops, so shop.refunds was not restored and the rollback stopped. Upgrade it, then plan the rollback again.",
			dataPlaneOutdated: true,
		},
		{
			name:              "the data plane lists pending drops but predates restoring them",
			breakRestore:      func(env rollbackApplyStorage) { env.client.targets["shop-001"].restoreOutdated = true },
			want:              "cannot restore pending drops, so shop.refunds was not restored and the rollback stopped. Upgrade it, then plan the rollback again.",
			dataPlaneOutdated: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := newRollbackApplyService(t, refundsRollbackPlan(true))
			tt.breakRestore(env)

			_, applyID, err := env.svc.ExecuteApply(t.Context(), ApplyRequest{PlanID: "plan-rollback", Environment: "staging"})

			refusal, ok := errors.AsType[*pendingDropRestoreRefusal](err)
			require.True(t, ok, "want a restore refusal, got %v", err)
			assert.Contains(t, refusal.message, tt.want)
			assert.Zero(t, applyID)
			assert.Nil(t, env.created.apply, "nothing is queued when the restore does not finish")
			if tt.dataPlaneOutdated {
				assert.Equal(t, http.StatusNotImplemented, refusal.status)
				assert.Equal(t, apitypes.ErrCodeDataPlaneOutdated, refusal.code)
				assert.Empty(t, env.client.renames(), "an outdated data plane renames nothing")
			}
		})
	}
}

// A plan that restores tables is applied only through the SchemaBot API,
// which restores them first. A host that queues an authorized apply directly
// is refused, so the rollback never runs without its restores.
func TestEnqueueAuthorizedApplyRefusesAPlanThatRestores(t *testing.T) {
	env := newRollbackApplyService(t, refundsRollbackPlan(true))

	_, _, err := env.svc.EnqueueAuthorizedApply(t.Context(), ApplyRequest{PlanID: "plan-rollback", Environment: "staging"})

	require.EqualError(t, err, "plan plan-rollback restores tables from quarantine, so it can only be applied through the SchemaBot API")
	assert.Empty(t, env.client.renames())
	assert.Nil(t, env.created.apply)
}

// Every other check runs before the restore, so an apply refused for any
// other reason leaves refunds' copy where it is. Here the users reversal is
// unsafe and the request did not opt in.
func TestExecuteApplyRefusesARollbackBeforeRestoringItsTables(t *testing.T) {
	plan := refundsRollbackPlan(true)
	plan.Namespaces["shop"].Tables[0].IsUnsafe = true
	env := newRollbackApplyService(t, plan)

	_, applyID, err := env.svc.ExecuteApply(t.Context(), ApplyRequest{PlanID: "plan-rollback", Environment: "staging"})

	_, ok := errors.AsType[*unsafeOptInRequiredError](err)
	require.True(t, ok, "want the unsafe opt-in refusal, got %v", err)
	assert.Empty(t, env.client.renames(), "nothing is restored for a refused apply")
	assert.Zero(t, applyID)
	assert.Nil(t, env.created.apply)
}

// A pinned rollback whose lock no longer pins it is refused before anything
// is restored, though storage would refuse the apply anyway: the restore
// would otherwise run for a confirmation the lock has moved on from.
func TestExecuteApplyRefusesAPinnedRollbackTheLockNoLongerPinsBeforeRestoring(t *testing.T) {
	env := newRollbackApplyService(t, refundsRollbackPlan(true))

	_, applyID, err := env.svc.ExecuteApply(t.Context(), ApplyRequest{
		PlanID: "plan-rollback", Environment: "staging",
		ExpectedLockOwner: "org/repo#7", ExpectedPendingPlanID: storage.RollbackPendingPlanPrefix + "plan-rollback",
	})

	require.ErrorIs(t, err, storage.ErrLockIntentChanged)
	assert.Empty(t, env.client.renames())
	assert.Zero(t, applyID)
	assert.Nil(t, env.created.apply)
}

// An HTTP client that does not say it shows a rollback's restores is refused
// before anything is renamed, so a client that predates restores never
// confirms renames it did not show. A client that says so gets the restore.
func TestExecuteApplyRefusesRestoresTheHTTPClientDoesNotShow(t *testing.T) {
	env := newRollbackApplyService(t, refundsRollbackPlan(false))

	_, applyID, err := env.svc.ExecuteApply(t.Context(), ApplyRequest{PlanID: "plan-rollback", Environment: "staging", viaHTTP: true})

	refusal, ok := errors.AsType[*pendingDropRestoreRefusal](err)
	require.True(t, ok, "want a restore refusal, got %v", err)
	assert.Equal(t, http.StatusBadRequest, refusal.status)
	assert.Equal(t, apitypes.ErrCodeInvalidRequest, refusal.code)
	assert.Contains(t, refusal.message, "Upgrade the schemabot CLI")
	assert.Empty(t, env.client.renames(), "nothing is restored for a client that did not show the restores")
	assert.Zero(t, applyID)

	resp, _, err := env.svc.ExecuteApply(t.Context(), ApplyRequest{PlanID: "plan-rollback", Environment: "staging", viaHTTP: true, ShowsRestores: true})
	require.NoError(t, err)
	assert.Len(t, resp.Restored, 1)
	assert.Equal(t, []string{"shop-001:20261208143022123_refunds"}, env.client.renames())
}

// When a rollback restores refunds and storing its apply then fails, the
// restore is not undone. The refusal keeps its own cause and status and names
// refunds, so the operator knows the table is back without looking it up,
// whether storage failed outright or the lock was released meanwhile.
func TestExecuteApplyNamesRestoredTablesWhenStoringTheApplyFails(t *testing.T) {
	for _, tc := range []struct {
		name     string
		storeErr error
		message  func(error) string
		cause    func(error) bool
	}{
		{
			name:     "storage fails",
			storeErr: errors.New("connection reset by peer"),
			message:  func(error) string { return applyStorageFailedMessage("plan-rollback") },
			cause: func(err error) bool {
				_, ok := errors.AsType[*applyStorageError](err)
				return ok
			},
		},
		{
			name:     "the lock is released",
			storeErr: storage.ErrLockNotFound,
			message:  func(err error) string { return rejectionMessage("apply", apitypes.ErrCodeLockChanged, err) },
			cause: func(err error) bool {
				_, ok := errors.AsType[*applyLockReleasedError](err)
				return ok
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newRollbackApplyService(t, refundsRollbackPlan(true))
			env.created.err = tc.storeErr

			_, applyID, err := env.svc.ExecuteApply(t.Context(), ApplyRequest{PlanID: "plan-rollback", Environment: "staging"})

			require.Error(t, err)
			assert.True(t, tc.cause(err), "the refusal keeps its cause, got %v", err)
			assert.Equal(t, []string{"shop-001:20261208143022123_refunds"}, env.client.renames(), "refunds stays restored")
			assert.Zero(t, applyID)
			answer := WithRestoredTables(tc.message(err), err)
			assert.True(t, strings.HasPrefix(answer, endSentence(tc.message(err))+" "), "the cause leads the answer: %s", answer)
			assert.Contains(t, answer, "The rollback already restored `shop.refunds` from quarantine. It stays restored, and planning the rollback again plans only the rest.")
		})
	}
}

// A rollback that restores refunds and then returns stops when the copy of
// returns is gone. refunds was renamed back first and is not undone, so the
// refusal keeps its words and status and names refunds as restored, and
// nothing is queued.
func TestExecuteApplyNamesTheTablesRestoredBeforeALaterTableIsRefused(t *testing.T) {
	plan := refundsRollbackPlan(true)
	plan.RecordRestores(map[string][]storage.PlanRestore{"shop": {
		{Table: "refunds", DropID: restoreDropID, SourceApply: "apply-drop"},
		{Table: "returns", DropID: "drop-5a1c9e0b7d24f318", SourceApply: "apply-drop"},
	}})
	env := newRollbackApplyService(t, plan)

	_, applyID, err := env.svc.ExecuteApply(t.Context(), ApplyRequest{PlanID: "plan-rollback", Environment: "staging"})

	refusal, ok := errors.AsType[*pendingDropRestoreRefusal](err)
	require.True(t, ok, "want a restore refusal, got %v", err)
	assert.Contains(t, refusal.message, "drop-5a1c9e0b7d24f318")
	kept, ok := errors.AsType[*RollbackRestoresKeptError](err)
	require.True(t, ok, "the refusal names the tables restored before it")
	assert.Equal(t, []string{"shop.refunds"}, kept.Tables)
	assert.Equal(t, []string{"shop-001:20261208143022123_refunds"}, env.client.renames(), "refunds stays restored")
	assert.Zero(t, applyID)
	assert.Nil(t, env.created.apply, "nothing is queued when a restore is refused")
	assert.Equal(t, endSentence(refusal.message)+" The rollback already restored `shop.refunds` from quarantine. It stays restored, and planning the rollback again plans only the rest.",
		WithRestoredTables(refusal.message, err))
}

// A refusal of the first table follows no restore, so it reads as it always
// does.
func TestExecuteApplyRefusalOfTheFirstTableNamesNoRestore(t *testing.T) {
	env := newRollbackApplyService(t, refundsRollbackPlan(true))
	env.client.targets["shop-001"].copies = nil

	_, _, err := env.svc.ExecuteApply(t.Context(), ApplyRequest{PlanID: "plan-rollback", Environment: "staging"})

	refusal, ok := errors.AsType[*pendingDropRestoreRefusal](err)
	require.True(t, ok, "want a restore refusal, got %v", err)
	_, kept := errors.AsType[*RollbackRestoresKeptError](err)
	assert.False(t, kept, "nothing was restored before the refusal")
	assert.Equal(t, refusal.message, WithRestoredTables(refusal.message, err))
}

// An apply refusal that follows no restore reads as it always does.
func TestWithRestoredTablesLeavesOtherRefusalsAlone(t *testing.T) {
	err := &applyStorageError{Operation: "store apply and tasks", Plan: &storage.Plan{}, Err: errors.New("connection reset by peer")}

	assert.Equal(t, applyStorageFailedMessage("plan-1"), WithRestoredTables(applyStorageFailedMessage("plan-1"), err))
}

// A restore-only rollback checks its target selector against the plan as an
// apply does, so a selector naming a member the environment does not have
// restores nothing.
func TestExecuteApplyRefusesARestoreOnlyRollbackForAnUnknownTarget(t *testing.T) {
	env := newRollbackApplyService(t, refundsRollbackPlan(false))

	_, applyID, err := env.svc.ExecuteApply(t.Context(), ApplyRequest{PlanID: "plan-rollback", Environment: "staging", Target: "shop-404"})

	require.Error(t, err)
	assert.Contains(t, err.Error(), "shop-404")
	assert.Empty(t, env.client.renames(), "nothing is restored for a selector the plan does not cover")
	assert.Zero(t, applyID)
}

// A stored rollback plan shows its restores, and its summary counts them, so
// a plan whose only work is restoring tables does not read as having no
// changes.
func TestStoredRollbackPlanShowsItsRestores(t *testing.T) {
	plan := refundsRollbackPlan(false)

	resp := PlanContentFromStorage(plan)
	summary := planSummaryFromStorage(plan)

	assert.Equal(t, []*apitypes.RollbackRestore{{Namespace: "shop", Table: "refunds", DropID: restoreDropID}}, resp.RollbackRestores)
	assert.True(t, resp.HasChanges())
	assert.Equal(t, 1, summary.RestoreCount)
}
