package tern

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/engine"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/storage"
)

// alterUsersEmailShardPlan is the recomputed plan for a sharded engine: the same
// reviewed ALTER on a single named shard, used by the shard-scoped drift tests.
func alterUsersEmailShardPlan(shard string) *engine.PlanResult {
	return &engine.PlanResult{
		Changes: []engine.SchemaChange{{
			Namespace: "testapp",
			Shard:     engine.Shard{Name: shard},
			TableChanges: []engine.TableChange{{
				Table:     "users",
				Operation: ddl.StatementAlterTable,
				DDL:       "ALTER TABLE `users` ADD COLUMN `email` varchar(255)",
			}},
		}},
	}
}

// A non-primary deployment whose recomputed local plan exactly matches the
// reviewed DDL materializes the plan: there is no drift to block.
func TestDriftGuard_MatchMaterializes(t *testing.T) {
	store := &fakePlanStore{getFn: func(string) (*storage.Plan, error) { return nil, nil }, createID: 5}
	c := newPlanMaterializeClientWithPlan(store, alterUsersEmailPlan())

	got, _, err := c.planForApplyRequest(t.Context(), &ternv1.ApplyRequest{
		PlanId: "plan_ok",
		DdlChanges: []*ternv1.TableChange{
			{TableName: "users", Ddl: "ALTER TABLE `users` ADD COLUMN `email` varchar(255)", ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER, Namespace: "testapp"},
		},
	})

	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, int64(5), got.ID)
}

// bookkeepingTable is a live table no schema file declares, the shape
// ignore_tables exists for.
const bookkeepingTable = "flyway_schema_history"

// replanWithoutWithheldTable is a re-plan against a deployment whose live schema
// holds an undeclared bookkeeping table beside the reviewed ALTER. Naming that
// table in the request withholds it from the planner; leaving it out is the
// difference between a re-plan that reproduces the reviewed DDL and one that
// also proposes dropping the table.
func replanWithoutWithheldTable(ignore []string) *engine.PlanResult {
	result := alterUsersEmailPlan()
	if slices.Contains(ignore, bookkeepingTable) {
		return result
	}
	result.Changes[0].TableChanges = append(result.Changes[0].TableChanges, engine.TableChange{
		Table:     bookkeepingTable,
		Operation: ddl.StatementDropTable,
		DDL:       "DROP TABLE `" + bookkeepingTable + "`",
	})
	return result
}

// newBookkeepingTableDriftClient returns a materialize client whose re-plan sees
// that undeclared live table and records the exclusions it was shown.
func newBookkeepingTableDriftClient(store storage.PlanStore, shown *[]string) *LocalClient {
	c := newPlanMaterializeClient(store)
	c.config.TargetDSN = "user:pass@tcp(127.0.0.1:3306)/testapp"
	c.spiritEngine = fakePlanEngine{
		planFn: func(_ context.Context, req *engine.PlanRequest) (*engine.PlanResult, error) {
			*shown = req.IgnoreTables
			return replanWithoutWithheldTable(req.IgnoreTables), nil
		},
	}
	return c
}

// A plan that withheld a live table from the planner records what it withheld,
// and the dispatch carries that record. The drift guard's re-plan has to be
// shown the same exclusions: the withheld table has no declaring schema file, so
// a re-plan that sees it proposes dropping it — a change the reviewed DDL cannot
// contain — and the guard would refuse every apply of such a plan on a
// deployment that never planned locally.
func TestDriftGuard_WithheldTablesTravelToTheReplan(t *testing.T) {
	store := &fakePlanStore{getFn: func(string) (*storage.Plan, error) { return nil, nil }, createID: 9}
	var shown []string
	c := newBookkeepingTableDriftClient(store, &shown)

	got, _, err := c.planForApplyRequest(t.Context(), &ternv1.ApplyRequest{
		PlanId:       "plan_withheld",
		IgnoreTables: []string{bookkeepingTable},
		DdlChanges: []*ternv1.TableChange{
			{TableName: "users", Ddl: "ALTER TABLE `users` ADD COLUMN `email` varchar(255)", ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER, Namespace: "testapp"},
		},
	})

	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, int64(9), got.ID)
	assert.Equal(t, []string{bookkeepingTable}, shown,
		"the re-plan is shown the plan's own record of what it withheld")
}

// The materialized row has to carry the exclusions too, not just the drift
// check that let it through. A rollback or resume on this deployment reads what
// was withheld back off the stored plan, and a plan that forgot it re-plans the
// withheld tables as drops.
func TestDriftGuard_MaterializedPlanRecordsIgnoreTables(t *testing.T) {
	store := &fakePlanStore{getFn: func(string) (*storage.Plan, error) { return nil, nil }, createID: 11}
	var shown []string
	c := newBookkeepingTableDriftClient(store, &shown)

	_, _, err := c.planForApplyRequest(t.Context(), &ternv1.ApplyRequest{
		PlanId:       "plan_withheld",
		IgnoreTables: []string{bookkeepingTable},
		DdlChanges: []*ternv1.TableChange{
			{TableName: "users", Ddl: "ALTER TABLE `users` ADD COLUMN `email` varchar(255)", ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER, Namespace: "testapp"},
		},
	})

	require.NoError(t, err)
	require.NotNil(t, store.created)
	assert.Equal(t, []string{bookkeepingTable}, store.created.IgnoreTables(),
		"a later re-plan on this deployment withholds what the reviewed plan withheld")
}

// A plan that dropped a table its drop_tables named was reviewed with that
// DROP TABLE, and the drift guard's re-plan has to be asked to drop the same
// table to reproduce it: the table is one the engine skips by its name, so a
// re-plan without the list leaves the drop out and the guard would refuse the
// apply as drift. The materialized row records the list too, so a later
// rollback or resume on this deployment re-plans the same drop.
func TestDriftGuard_DropTablesTravelToTheReplanAndTheMaterializedPlan(t *testing.T) {
	const leftover = "_users_old"
	store := &fakePlanStore{getFn: func(string) (*storage.Plan, error) { return nil, nil }, createID: 12}
	c := newPlanMaterializeClient(store)
	c.config.TargetDSN = "user:pass@tcp(127.0.0.1:3306)/testapp"
	var shown []string
	c.spiritEngine = fakePlanEngine{
		planFn: func(_ context.Context, req *engine.PlanRequest) (*engine.PlanResult, error) {
			shown = req.DropTables
			result := alterUsersEmailPlan()
			if slices.Contains(req.DropTables, leftover) {
				result.Changes[0].TableChanges = append(result.Changes[0].TableChanges, engine.TableChange{
					Table:     leftover,
					Operation: ddl.StatementDropTable,
					DDL:       "DROP TABLE `" + leftover + "`",
				})
			}
			return result, nil
		},
	}

	got, _, err := c.planForApplyRequest(t.Context(), &ternv1.ApplyRequest{
		PlanId:     "plan_drops",
		DropTables: []string{leftover},
		DdlChanges: []*ternv1.TableChange{
			{TableName: "users", Ddl: "ALTER TABLE `users` ADD COLUMN `email` varchar(255)", ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER, Namespace: "testapp"},
			{TableName: leftover, Ddl: "DROP TABLE `" + leftover + "`", ChangeType: ternv1.ChangeType_CHANGE_TYPE_DROP, Namespace: "testapp"},
		},
	})

	require.NoError(t, err, "the re-plan proposes the reviewed drop, so there is no drift")
	require.NotNil(t, got)
	assert.Equal(t, int64(12), got.ID)
	assert.Equal(t, []string{leftover}, shown, "the re-plan is shown the plan's own drop list")
	require.NotNil(t, store.created)
	assert.Equal(t, []string{leftover}, store.created.DropTables(),
		"a later re-plan on this deployment drops what the reviewed plan dropped")
}

// The exclusion comes from the dispatched plan's record and from nowhere else: a
// dispatch that withheld nothing gets a re-plan that sees the whole live schema,
// so the drop the reviewed DDL does not carry is drift and fails closed.
func TestDriftGuard_NoWithheldRecordStillSeesTheWholeSchema(t *testing.T) {
	store := &fakePlanStore{getFn: func(string) (*storage.Plan, error) { return nil, nil }, createID: 10}
	var shown []string
	c := newBookkeepingTableDriftClient(store, &shown)

	_, _, err := c.planForApplyRequest(t.Context(), &ternv1.ApplyRequest{
		PlanId: "plan_exposed",
		DdlChanges: []*ternv1.TableChange{
			{TableName: "users", Ddl: "ALTER TABLE `users` ADD COLUMN `email` varchar(255)", ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER, Namespace: "testapp"},
		},
	})

	require.Error(t, err)
	assert.Contains(t, err.Error(), "local schema has drifted from the reviewed plan")
	assert.False(t, engine.IsRetryable(err), "a redispatch carries the same reviewed DDL against the same drifted schema")
	assert.Contains(t, err.Error(), bookkeepingTable)
	assert.Empty(t, shown, "nothing was withheld, so the re-plan is shown no exclusions")
}

// Whitespace and quoting differences between the recomputed DDL and the reviewed
// DDL are normalized away by canonicalization, so they are not drift.
func TestDriftGuard_CanonicalizationTolerant(t *testing.T) {
	recomputed := &engine.PlanResult{Changes: []engine.SchemaChange{{
		Namespace: "testapp",
		TableChanges: []engine.TableChange{{
			Table:     "users",
			Operation: ddl.StatementAlterTable,
			DDL:       "ALTER TABLE users ADD COLUMN email varchar(255)",
		}},
	}}}
	store := &fakePlanStore{getFn: func(string) (*storage.Plan, error) { return nil, nil }, createID: 6}
	c := newPlanMaterializeClientWithPlan(store, recomputed)

	_, _, err := c.planForApplyRequest(t.Context(), &ternv1.ApplyRequest{
		PlanId: "plan_canon",
		DdlChanges: []*ternv1.TableChange{
			{TableName: "users", Ddl: "ALTER TABLE `users` ADD COLUMN `email` varchar(255)", ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER, Namespace: "testapp"},
		},
	})

	require.NoError(t, err)
}

// A reviewed change this deployment would not plan (local schema already has the
// column) fails closed rather than replaying unreviewed DDL.
func TestDriftGuard_MissingReviewedChangeFailsClosed(t *testing.T) {
	store := &fakePlanStore{getFn: func(string) (*storage.Plan, error) { return nil, nil }}
	c := newPlanMaterializeClientWithPlan(store, &engine.PlanResult{}) // recomputes no changes

	_, _, err := c.planForApplyRequest(t.Context(), &ternv1.ApplyRequest{
		PlanId: "plan_drift",
		DdlChanges: []*ternv1.TableChange{
			{TableName: "users", Ddl: "ALTER TABLE `users` ADD COLUMN `email` varchar(255)", ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER, Namespace: "testapp"},
		},
	})

	require.Error(t, err)
	assert.Contains(t, err.Error(), "drifted")
	assert.False(t, engine.IsRetryable(err), "a redispatch carries the same reviewed DDL against the same drifted schema")
	assert.Contains(t, err.Error(), "Plan again against the current live schema", "the error must tell a blocked operator how to recover")
	assert.Nil(t, store.created, "must not materialize a drifted plan")
}

// A change this deployment would plan that was never reviewed (local schema is
// behind the desired files in a way the primary did not see) fails closed.
func TestDriftGuard_UnexpectedLocalChangeFailsClosed(t *testing.T) {
	store := &fakePlanStore{getFn: func(string) (*storage.Plan, error) { return nil, nil }}
	c := newPlanMaterializeClientWithPlan(store, alterUsersEmailPlan())

	_, _, err := c.planForApplyRequest(t.Context(), &ternv1.ApplyRequest{
		PlanId: "plan_extra",
		DdlChanges: []*ternv1.TableChange{
			{TableName: "orders", Ddl: "CREATE TABLE `orders` (`id` bigint)", ChangeType: ternv1.ChangeType_CHANGE_TYPE_CREATE, Namespace: "testapp"},
		},
	})

	require.Error(t, err)
	assert.Contains(t, err.Error(), "drifted")
	assert.False(t, engine.IsRetryable(err), "a redispatch carries the same reviewed DDL against the same drifted schema")
}

// Different DDL for the same table/operation is drift even though the
// namespace/table/action triple matches.
func TestDriftGuard_DifferentDDLSameTableFailsClosed(t *testing.T) {
	store := &fakePlanStore{getFn: func(string) (*storage.Plan, error) { return nil, nil }}
	c := newPlanMaterializeClientWithPlan(store, alterUsersEmailPlan())

	_, _, err := c.planForApplyRequest(t.Context(), &ternv1.ApplyRequest{
		PlanId: "plan_diff_ddl",
		DdlChanges: []*ternv1.TableChange{
			{TableName: "users", Ddl: "ALTER TABLE `users` ADD COLUMN `phone` varchar(255)", ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER, Namespace: "testapp"},
		},
	})

	require.Error(t, err)
	assert.Contains(t, err.Error(), "drifted")
	assert.False(t, engine.IsRetryable(err), "a redispatch carries the same reviewed DDL against the same drifted schema")
}

// A shard-scoped apply is drift-checked against this deployment's re-plan
// restricted to the dispatch's shard. When the reviewed DDL matches that shard's
// recomputed change, the plan materializes.
func TestDriftGuard_ShardScopedMatchMaterializes(t *testing.T) {
	store := &fakePlanStore{getFn: func(string) (*storage.Plan, error) { return nil, nil }, createID: 8}
	c := newPlanMaterializeClientWithPlan(store, alterUsersEmailShardPlan("-80"))

	got, _, err := c.planForApplyRequest(t.Context(), alterUsersEmailDispatch("plan_shard_ok", "-80"))

	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, int64(8), got.ID)
}

// A shard dispatch for a plan this deployment has not stored, and that carries
// no schema files, is refused before anything is re-planned or stored: there
// is no reviewed schema to judge the shard's change against. The refusal is
// permanent and names the next step.
func TestDriftGuard_ShardScopedWithoutSchemaFilesIsRefusedWhenItMaterializesThePlan(t *testing.T) {
	var replans atomic.Int32
	store := &fakePlanStore{getFn: func(string) (*storage.Plan, error) { return nil, nil }, createID: 8}
	c := newPlanMaterializeClientWithPlan(store, alterUsersEmailShardPlan("-80"))
	c.spiritEngine = fakePlanEngine{planFn: func(context.Context, *engine.PlanRequest) (*engine.PlanResult, error) {
		replans.Add(1)
		return alterUsersEmailShardPlan("-80"), nil
	}}
	req := alterUsersEmailDispatch("plan_not_stored", "-80")
	req.SchemaFiles = nil

	got, _, err := c.planForApplyRequest(t.Context(), req)

	require.Error(t, err, "a shard dispatch with no schema files has nothing to be re-planned against")
	assert.Contains(t, err.Error(), "carries no schema files")
	assert.Contains(t, err.Error(), missingSchemaFilesRecoveryHint)
	assert.False(t, engine.IsRetryable(err))
	assert.Nil(t, got)
	assert.Zero(t, replans.Load(), "the refusal comes before the re-plan")
	assert.Nil(t, store.created, "nothing is stored for a refused dispatch")
}

// A namespace declared empty (every table in it dropped) is still a reviewed
// schema to re-plan against, so a shard dispatch carrying one passes the
// schema files gate and reaches the re-plan, on both the stored-plan path and
// the path that materializes the plan.
func TestShardDispatchWithADeclaredEmptyNamespaceIsReplanned(t *testing.T) {
	declaredEmpty := map[string]*ternv1.SchemaFiles{"testapp": {Files: map[string]string{}}}

	t.Run("stored plan", func(t *testing.T) {
		var replans atomic.Int32
		c := newPlanMaterializeClientWithPlan(&fakePlanStore{}, alterUsersEmailShardPlan("-80"))
		c.spiritEngine = fakePlanEngine{planFn: func(context.Context, *engine.PlanRequest) (*engine.PlanResult, error) {
			replans.Add(1)
			return alterUsersEmailShardPlan("-80"), nil
		}}
		req := alterUsersEmailDispatch("plan_declared_empty", "-80")
		req.SchemaFiles = declaredEmpty
		plan := &storage.Plan{ID: 35, PlanIdentifier: "plan_declared_empty", Namespaces: map[string]*storage.NamespacePlanData{"testapp": {Tables: []storage.TableChange{
			{Namespace: "testapp", Table: "users", Operation: "alter", DDL: "ALTER TABLE `users` ADD COLUMN `email` varchar(255)"},
		}}}}
		scope, err := c.dispatchScopeForApply(plan, req)
		require.NoError(t, err)

		require.NoError(t, c.verifyShardDispatchAgainstLiveSchema(t.Context(), req, &scope))
		assert.Equal(t, int32(1), replans.Load())
	})

	t.Run("materialized plan", func(t *testing.T) {
		store := &fakePlanStore{getFn: func(string) (*storage.Plan, error) { return nil, nil }, createID: 9}
		c := newPlanMaterializeClientWithPlan(store, alterUsersEmailShardPlan("-80"))
		req := alterUsersEmailDispatch("plan_declared_empty_materialized", "-80")
		req.SchemaFiles = declaredEmpty

		got, _, err := c.planForApplyRequest(t.Context(), req)

		require.NoError(t, err)
		require.NotNil(t, got)
		assert.Equal(t, int64(9), got.ID)
	})
}

// A shard dispatch's drift re-plan asks the engine for the dispatch's shard
// alone, on the path that materializes the plan and on the path that attaches
// to a stored one. A sharded database fans one apply out into a dispatch per
// shard, so a whole-database re-plan on each would read every shard once per
// shard while the apply attaches. A whole-deployment dispatch still plans
// every shard.
func TestDriftGuard_ShardDispatchReplansOnlyItsShard(t *testing.T) {
	capturing := func(result *engine.PlanResult, asked *[][]string) fakePlanEngine {
		return fakePlanEngine{planFn: func(_ context.Context, req *engine.PlanRequest) (*engine.PlanResult, error) {
			*asked = append(*asked, req.Shards)
			return result, nil
		}}
	}

	t.Run("materialized plan", func(t *testing.T) {
		var asked [][]string
		store := &fakePlanStore{getFn: func(string) (*storage.Plan, error) { return nil, nil }, createID: 8}
		c := newPlanMaterializeClientWithPlan(store, nil)
		c.config.Type = storage.DatabaseTypeVitess
		c.planetscaleEngine = capturing(alterUsersEmailShardPlan("-80"), &asked)

		_, _, err := c.planForApplyRequest(t.Context(), alterUsersEmailDispatch("plan_shard_scope", "-80"))

		require.NoError(t, err)
		assert.Equal(t, [][]string{{"-80"}}, asked)
	})

	t.Run("stored plan", func(t *testing.T) {
		var asked [][]string
		c := newPlanMaterializeClientWithPlan(&fakePlanStore{}, nil)
		c.config.Type = storage.DatabaseTypeVitess
		c.planetscaleEngine = capturing(alterUsersEmailShardPlan("80-"), &asked)
		req := alterUsersEmailDispatch("plan_shard_scope_stored", "80-")
		plan := &storage.Plan{ID: 36, PlanIdentifier: "plan_shard_scope_stored", Namespaces: map[string]*storage.NamespacePlanData{"testapp": {Tables: []storage.TableChange{
			{Namespace: "testapp", Table: "users", Operation: "alter", DDL: "ALTER TABLE `users` ADD COLUMN `email` varchar(255)"},
		}}}}
		scope, err := c.dispatchScopeForApply(plan, req)
		require.NoError(t, err)

		require.NoError(t, c.verifyShardDispatchAgainstLiveSchema(t.Context(), req, &scope))
		assert.Equal(t, [][]string{{"80-"}}, asked)
	})

	t.Run("whole deployment", func(t *testing.T) {
		var asked [][]string
		store := &fakePlanStore{getFn: func(string) (*storage.Plan, error) { return nil, nil }, createID: 5}
		c := newPlanMaterializeClientWithPlan(store, nil)
		c.config.Type = storage.DatabaseTypeVitess
		c.planetscaleEngine = capturing(alterUsersEmailPlan(), &asked)

		_, _, err := c.planForApplyRequest(t.Context(), alterUsersEmailDispatch("plan_whole_deployment"))

		require.NoError(t, err)
		require.Len(t, asked, 1)
		assert.Empty(t, asked[0], "a whole-deployment dispatch plans every shard")
	})
}

// A shard dispatch is judged by its own shard even when the engine ignores the
// shard scope and returns every shard: the comparison still selects the
// dispatch's shard, so another shard's change neither satisfies nor fails it.
func TestDriftGuard_ShardScopeIgnoredByTheEngineStillComparesTheShard(t *testing.T) {
	store := &fakePlanStore{getFn: func(string) (*storage.Plan, error) { return nil, nil }, createID: 8}
	allShards := alterUsersEmailShardPlan("-80")
	allShards.Changes = append(allShards.Changes, alterUsersEmailShardPlan("80-").Changes...)
	c := newPlanMaterializeClientWithPlan(store, allShards)

	got, _, err := c.planForApplyRequest(t.Context(), alterUsersEmailDispatch("plan_shard_scope_ignored", "-80"))

	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, int64(8), got.ID)
}

// A shard-scoped apply whose reviewed DDL targets one shard but whose live
// re-plan only needs the change on a different shard fails closed: the targeted
// shard has drifted from the reviewed plan.
func TestDriftGuard_ShardScopedWrongShardFailsClosed(t *testing.T) {
	store := &fakePlanStore{getFn: func(string) (*storage.Plan, error) { return nil, nil }}
	c := newPlanMaterializeClientWithPlan(store, alterUsersEmailShardPlan("80-"))

	_, _, err := c.planForApplyRequest(t.Context(), alterUsersEmailDispatch("plan_shard_drift", "-80"))

	require.Error(t, err)
	assert.Contains(t, err.Error(), "drifted")
	assert.False(t, engine.IsRetryable(err), "a redispatch carries the same reviewed DDL against the same drifted schema")
	assert.Nil(t, store.created, "must not materialize a drifted shard plan")
}

// twoTableShardPlan is a shard's re-plan holding changes to two tables, the
// reviewed ALTER on users and a change to orders.
func twoTableShardPlan(shard, usersDDL string) *engine.PlanResult {
	result := alterUsersEmailShardPlan(shard)
	result.Changes[0].TableChanges[0].DDL = usersDDL
	result.Changes[0].TableChanges = append(result.Changes[0].TableChanges, engine.TableChange{
		Table:     "orders",
		Operation: ddl.StatementAlterTable,
		DDL:       "ALTER TABLE `orders` ADD COLUMN `note` varchar(255)",
	})
	return result
}

// firstUsersShardDispatch is the first dispatch of a sharded plan: one shard,
// carrying only the users change, with no stored plan row to attach to.
func firstUsersShardDispatch(planID string) *ternv1.ApplyRequest {
	return alterUsersEmailDispatch(planID, "-80")
}

// A shard dispatch carries one table's change, while this deployment's re-plan
// of the shard lists every table the shard still needs. The first dispatch of a
// sharded plan with two changed tables on one shard therefore materializes: the
// shard's other table is another operation's work, not drift in this one.
func TestDriftGuard_ShardScopedIgnoresOtherTablesOnTheShard(t *testing.T) {
	store := &fakePlanStore{getFn: func(string) (*storage.Plan, error) { return nil, nil }, createID: 8}
	c := newPlanMaterializeClientWithPlan(store, twoTableShardPlan("-80", "ALTER TABLE `users` ADD COLUMN `email` varchar(255)"))

	got, _, err := c.planForApplyRequest(t.Context(), firstUsersShardDispatch("plan_shard_two_tables"))

	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, int64(8), got.ID)
}

// The table a shard dispatch carries is still held to the reviewed DDL when the
// shard has other tables to change: this shard would add email as varchar(100),
// so the reviewed varchar(255) has drifted and the dispatch is refused.
func TestDriftGuard_ShardScopedDispatchedTableDriftFailsClosed(t *testing.T) {
	store := &fakePlanStore{getFn: func(string) (*storage.Plan, error) { return nil, nil }}
	c := newPlanMaterializeClientWithPlan(store, twoTableShardPlan("-80", "ALTER TABLE `users` ADD COLUMN `email` varchar(100)"))

	_, _, err := c.planForApplyRequest(t.Context(), firstUsersShardDispatch("plan_shard_two_tables_drift"))

	require.Error(t, err)
	assert.Contains(t, err.Error(), "drifted")
	assert.False(t, engine.IsRetryable(err), "a redispatch carries the same reviewed DDL against the same drifted shard")
	assert.Nil(t, store.created, "must not materialize a drifted shard plan")
}

// A shard whose re-plan still has work, but none of it on the table the
// dispatch carries, has drifted on that table: this shard would change orders
// only, so the reviewed users change is refused rather than waved through with
// the shard's other work.
func TestDriftGuard_ShardScopedDispatchedTableAbsentFromReplanFailsClosed(t *testing.T) {
	store := &fakePlanStore{getFn: func(string) (*storage.Plan, error) { return nil, nil }}
	result := twoTableShardPlan("-80", "ALTER TABLE `users` ADD COLUMN `email` varchar(255)")
	result.Changes[0].TableChanges = result.Changes[0].TableChanges[1:]
	c := newPlanMaterializeClientWithPlan(store, result)

	_, _, err := c.planForApplyRequest(t.Context(), firstUsersShardDispatch("plan_shard_users_absent"))

	require.Error(t, err)
	assert.Contains(t, err.Error(), "drifted")
	assert.Contains(t, err.Error(), "testapp[-80].users/alter", "the refusal names the dispatched table this shard would not change")
	assert.False(t, engine.IsRetryable(err), "a redispatch carries the same reviewed DDL against the same drifted shard")
	assert.Nil(t, store.created, "must not materialize a drifted shard plan")
}

// More than one target shard is a malformed dispatch (the per-shard fan-out
// emits one shard per operation), so the guard fails closed.
func TestDriftGuard_MultipleTargetShardsFailsClosed(t *testing.T) {
	store := &fakePlanStore{getFn: func(string) (*storage.Plan, error) { return nil, nil }}
	c := newPlanMaterializeClientWithPlan(store, alterUsersEmailShardPlan("-80"))

	_, _, err := c.planForApplyRequest(t.Context(), &ternv1.ApplyRequest{
		PlanId:       "plan_shard_multi",
		TargetShards: []string{"-80", "80-"},
		DdlChanges: []*ternv1.TableChange{
			{TableName: "users", Ddl: "ALTER TABLE `users` ADD COLUMN `email` varchar(255)", ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER, Namespace: "testapp"},
		},
	})

	require.Error(t, err)
	assert.Contains(t, err.Error(), "shard")
}

// A vschema change the reviewed plan carries but this deployment would not plan
// is drift, even when the table DDL matches exactly.
func TestDriftGuard_VSchemaParityFailsClosed(t *testing.T) {
	store := &fakePlanStore{getFn: func(string) (*storage.Plan, error) { return nil, nil }}
	// Recomputed plan has the table change but no vschema change.
	c := newPlanMaterializeClientWithPlan(store, alterUsersEmailPlan())

	_, _, err := c.planForApplyRequest(t.Context(), &ternv1.ApplyRequest{
		PlanId: "plan_vschema",
		DdlChanges: []*ternv1.TableChange{
			{TableName: "users", Ddl: "ALTER TABLE `users` ADD COLUMN `email` varchar(255)", ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER, Namespace: "testapp"},
			{TableName: "VSchema: testapp", ChangeType: ternv1.ChangeType_CHANGE_TYPE_VSCHEMA, Namespace: "testapp"},
		},
	})

	require.Error(t, err)
	assert.Contains(t, err.Error(), "vschema")
}

// A matching vschema change on both sides is not drift.
func TestDriftGuard_VSchemaParityMatches(t *testing.T) {
	recomputed := &engine.PlanResult{Changes: []engine.SchemaChange{{
		Namespace: "testapp",
		Metadata:  map[string]string{"vschema_changed": "true"},
	}}}
	store := &fakePlanStore{getFn: func(string) (*storage.Plan, error) { return nil, nil }, createID: 9}
	c := newPlanMaterializeClientWithPlan(store, recomputed)

	_, _, err := c.planForApplyRequest(t.Context(), &ternv1.ApplyRequest{
		PlanId: "plan_vschema_ok",
		DdlChanges: []*ternv1.TableChange{
			{TableName: "VSchema: testapp", ChangeType: ternv1.ChangeType_CHANGE_TYPE_VSCHEMA, Namespace: "testapp"},
		},
		SchemaFiles: map[string]*ternv1.SchemaFiles{
			"testapp": {Files: map[string]string{storage.VSchemaArtifactName: `{"sharded":true}`}},
		},
	})

	require.NoError(t, err)
}

// An engine failure during recompute surfaces as an error: the guard never
// fails open when it cannot recompute.
func TestDriftGuard_RecomputeErrorFailsClosed(t *testing.T) {
	store := &fakePlanStore{getFn: func(string) (*storage.Plan, error) { return nil, nil }}
	c := newPlanMaterializeClient(store)
	c.config.TargetDSN = "user:pass@tcp(127.0.0.1:3306)/testapp"
	c.spiritEngine = fakePlanEngine{
		planFn: func(ctx context.Context, _ *engine.PlanRequest) (*engine.PlanResult, error) {
			return nil, errors.New("engine boom")
		},
	}

	_, _, err := c.planForApplyRequest(t.Context(), &ternv1.ApplyRequest{
		PlanId: "plan_engine_err",
		DdlChanges: []*ternv1.TableChange{
			{TableName: "users", Ddl: "ALTER TABLE `users` ADD COLUMN `email` varchar(255)", ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER, Namespace: "testapp"},
		},
	})

	require.Error(t, err)
	assert.Contains(t, err.Error(), "recompute local plan")
}

// driftParserForDialect resolves the statement parser drift tests classify and
// canonicalize DDL with, failing the test if the dialect is unregistered.
func driftParserForDialect(t *testing.T, dialect schema.Dialect) ddl.StatementParser {
	t.Helper()
	parser, err := ddl.ParserForDialect(dialect)
	require.NoError(t, err)
	return parser
}

// canonicalDDLForDrift must fail closed on DDL it cannot parse: the parser's
// Canonicalize returns its input unchanged on a parse failure, so without this
// guard an unparseable statement would silently compare by raw text and could
// mask drift.
func TestCanonicalDDLForDrift_FailsClosed(t *testing.T) {
	parser := driftParserForDialect(t, schema.DialectMySQL)

	t.Run("unparseable DDL is rejected", func(t *testing.T) {
		_, err := canonicalDDLForDrift(parser, "this is not valid sql")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "DDL rejected by the statement parser")
	})

	t.Run("empty DDL is rejected", func(t *testing.T) {
		_, err := canonicalDDLForDrift(parser, "   ")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "empty DDL")
	})

	t.Run("multi-statement DDL is rejected", func(t *testing.T) {
		// The only multi-statement shape drift admits is a greenfield create
		// set, so a script of two ALTERs is refused at its first statement: a
		// destructive trailing statement cannot hide behind the classification
		// of the first one and mask drift. It must fail closed instead.
		_, err := canonicalDDLForDrift(parser, "ALTER TABLE `users` ADD COLUMN `email` varchar(255); ALTER TABLE `users` ADD COLUMN `phone` varchar(255)")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "statement 1 is ALTER TABLE. A multi-statement DDL script must start with CREATE TABLE")
	})

	t.Run("destructive statement after CREATE TABLE is rejected", func(t *testing.T) {
		// The first statement is a CREATE TABLE that would classify on its own,
		// so the refusal has to come from the create set's shape rule: the
		// trailing DROP TABLE is named as the statement that breaks it.
		_, err := canonicalDDLForDrift(parser, "CREATE TABLE `users` (`id` bigint NOT NULL, PRIMARY KEY (`id`)); DROP TABLE `orders`")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "statement 2 is DROP TABLE. A multi-statement DDL script must be a CREATE TABLE followed only by CREATE INDEX statements on that table")
	})

	t.Run("DML is rejected", func(t *testing.T) {
		// DML has no place in a schema change drift comparison. It must fail
		// closed instead of canonicalizing it as if it were DDL, and the error
		// names the remedy's cause: the statement should not be in the change.
		_, err := canonicalDDLForDrift(parser, "INSERT INTO `users` (`id`) VALUES (1)")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "expected a DDL statement")
	})

	t.Run("a statement outside the shared vocabulary is rejected", func(t *testing.T) {
		// A statement that parses cleanly but classifies to no shared
		// StatementType is unverifiable rather than malformed, so the error
		// distinguishes it from the DML rejection.
		_, err := canonicalDDLForDrift(parser, "SELECT 1")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "outside the shared DDL vocabulary")
	})

	t.Run("parseable DDL is canonicalized", func(t *testing.T) {
		// Whitespace and unquoted identifiers normalize to the same canonical form
		// regardless of incidental formatting, so equivalent DDL compares equal.
		spaced, err := canonicalDDLForDrift(parser, "ALTER TABLE   users   ADD COLUMN email varchar(255)")
		require.NoError(t, err)
		quoted, err := canonicalDDLForDrift(parser, "ALTER TABLE `users` ADD COLUMN `email` varchar(255)")
		require.NoError(t, err)
		assert.Equal(t, quoted, spaced)
		assert.NotEmpty(t, spaced)
	})
}

// PostgreSQL DDL must be classified and canonicalized with the PostgreSQL
// grammar: constructs like uuid/timestamptz columns, IDENTITY, and CREATE
// INDEX CONCURRENTLY are not MySQL and would fail the MySQL parser, blocking
// every PostgreSQL apply behind a false drift error.
func TestCanonicalDDLForDrift_PostgresDialect(t *testing.T) {
	parser := driftParserForDialect(t, schema.DialectPostgres)

	t.Run("CREATE TABLE with PostgreSQL types is canonicalized", func(t *testing.T) {
		spaced, err := canonicalDDLForDrift(parser, `CREATE TABLE  users (
			id uuid PRIMARY KEY,
			seq bigint GENERATED ALWAYS AS IDENTITY,
			created_at timestamptz NOT NULL DEFAULT now()
		)`)
		require.NoError(t, err)
		compact, err := canonicalDDLForDrift(parser, "CREATE TABLE users (id uuid PRIMARY KEY, seq bigint GENERATED ALWAYS AS IDENTITY, created_at timestamptz NOT NULL DEFAULT now())")
		require.NoError(t, err)
		assert.Equal(t, compact, spaced, "formatting-only differences canonicalize to the same form")
	})

	t.Run("greenfield create set is canonicalized statement by statement", func(t *testing.T) {
		spaced, err := canonicalDDLForDrift(parser, `CREATE TABLE  users (id bigint, email text);
			CREATE INDEX users_email_idx ON users (email);
			CREATE UNIQUE INDEX users_id_idx ON users (id);`)
		require.NoError(t, err)
		compact, err := canonicalDDLForDrift(parser, "create table users(id bigint,email text); create index users_email_idx on users using btree(email); create unique index users_id_idx on users using btree(id)")
		require.NoError(t, err)

		assert.Equal(t, compact, spaced)
		assert.Equal(t, strings.Join([]string{
			parser.Canonicalize("CREATE TABLE users (id bigint, email text)"),
			parser.Canonicalize("CREATE INDEX users_email_idx ON users (email)"),
			parser.Canonicalize("CREATE UNIQUE INDEX users_id_idx ON users (id)"),
		}, ";\n"), spaced)
	})

	t.Run("greenfield create set rejects ALTER TABLE", func(t *testing.T) {
		_, err := canonicalDDLForDrift(parser, "CREATE TABLE users (id bigint); ALTER TABLE users ADD COLUMN email text")
		require.Error(t, err)
		assert.ErrorContains(t, err, "statement 2 is ALTER TABLE")
	})

	t.Run("CREATE INDEX CONCURRENTLY is canonicalized", func(t *testing.T) {
		// Two spellings that differ only in keyword case and the implicit
		// btree access method canonicalize to the same form, proving the
		// statement round-trips through the parser rather than passing
		// through as raw text.
		implicit, err := canonicalDDLForDrift(parser, "CREATE INDEX CONCURRENTLY idx_users_email ON users (email)")
		require.NoError(t, err)
		explicit, err := canonicalDDLForDrift(parser, "create index concurrently idx_users_email on users using btree (email)")
		require.NoError(t, err)
		assert.Equal(t, explicit, implicit)
		assert.Contains(t, implicit, "CONCURRENTLY")
	})

	t.Run("ALTER TABLE is canonicalized", func(t *testing.T) {
		spaced, err := canonicalDDLForDrift(parser, "ALTER TABLE   users   ADD COLUMN email varchar(255)")
		require.NoError(t, err)
		quoted, err := canonicalDDLForDrift(parser, `ALTER TABLE "users" ADD COLUMN "email" varchar(255)`)
		require.NoError(t, err)
		assert.Equal(t, quoted, spaced)
	})

	t.Run("MySQL-quoted DDL is rejected by the PostgreSQL grammar", func(t *testing.T) {
		_, err := canonicalDDLForDrift(parser, "ALTER TABLE `users` ADD COLUMN `email` varchar(255)")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "DDL rejected by the statement parser")
	})

	t.Run("DML is rejected", func(t *testing.T) {
		_, err := canonicalDDLForDrift(parser, "INSERT INTO users (id) VALUES (1)")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "expected a DDL statement")
	})

	t.Run("a statement outside the shared vocabulary is rejected", func(t *testing.T) {
		// PostgreSQL classifies statement kinds the shared vocabulary has no
		// name for (SELECT among them) as unknown; those are unverifiable
		// rather than malformed, and the error says so.
		_, err := canonicalDDLForDrift(parser, "SELECT 1")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "outside the shared DDL vocabulary")
	})
}

// A deployment whose database type maps to no registered dialect has no grammar
// to classify its DDL with, so the drift guard must fail closed rather than
// judge it by another family's parser.
func TestStatementParser_UnregisteredDialectFailsClosed(t *testing.T) {
	c := &LocalClient{config: LocalConfig{Type: "oracle"}}
	_, err := c.statementParser()
	require.Error(t, err)
	assert.Contains(t, err.Error(), `database type "oracle"`)
}

// The drift guard selects its grammar from the client's configured database
// type: a PostgreSQL deployment's plan is judged by the PostgreSQL parser and
// a MySQL deployment's by the MySQL parser. The same statement proves the
// selection both ways — CREATE INDEX CONCURRENTLY is valid PostgreSQL that the
// MySQL grammar cannot parse.
func TestDriftMultisetFromPlanResult_SelectsParserByDatabaseType(t *testing.T) {
	planResult := func() *engine.PlanResult {
		return &engine.PlanResult{Changes: []engine.SchemaChange{{
			Namespace: "public",
			TableChanges: []engine.TableChange{{
				Table:     "users",
				Operation: ddl.StatementCreateIndex,
				DDL:       "CREATE INDEX CONCURRENTLY idx_users_email ON users (email)",
			}},
		}}}
	}

	pg := &LocalClient{config: LocalConfig{Type: storage.DatabaseTypePostgres}}
	ms, _, err := pg.driftMultisetFromPlanResult(planResult(), false, "")
	require.NoError(t, err)
	require.Len(t, ms, 1)
	for key := range ms {
		assert.Equal(t, "public", key.namespace)
		assert.Equal(t, "users", key.table)
		assert.Contains(t, key.ddl, "CONCURRENTLY")
	}

	my := &LocalClient{config: LocalConfig{Type: storage.DatabaseTypeMySQL}}
	_, _, err = my.driftMultisetFromPlanResult(planResult(), false, "")
	require.Error(t, err, "PostgreSQL-only DDL must not parse under a MySQL-typed client")
	assert.Contains(t, err.Error(), "DDL rejected by the statement parser")
}

func TestCanonicalDDLForDrift_RowSecurity(t *testing.T) {
	parser := driftParserForDialect(t, schema.DialectPostgres)
	reviewed := `
 DROP POLICY readers ON staging.documents;
 CREATE POLICY readers ON staging.documents FOR SELECT TO PUBLIC USING (owner_id = auth.uid());
 `
	canonical, err := canonicalDDLForDrift(parser, reviewed)
	require.NoError(t, err)
	same, err := canonicalDDLForDrift(parser, `
 drop policy "readers" on "staging"."documents";
 create policy "readers" on "staging"."documents" for select to public using (owner_id=auth.uid());
 `)
	require.NoError(t, err)
	assert.Equal(t, canonical, same)
	mapped, err := canonicalDDLForDrift(parser, `
 DROP POLICY readers ON production.documents;
 CREATE POLICY readers ON production.documents FOR SELECT TO PUBLIC USING (owner_id = auth.uid());
 `)
	require.NoError(t, err)
	assert.NotEqual(t, canonical, mapped, "RLS review retains its physical target; a different schema needs a fresh review")
	for _, tt := range []struct{ name, sql string }{
		{"order", `
 CREATE POLICY readers ON staging.documents FOR SELECT TO PUBLIC USING (owner_id = auth.uid());
 DROP POLICY readers ON staging.documents;
 `},
		{"predicate", `
 DROP POLICY readers ON staging.documents;
 CREATE POLICY readers ON staging.documents FOR SELECT TO PUBLIC USING (true);
 `},
		{"helper schema", `
 DROP POLICY readers ON staging.documents;
 CREATE POLICY readers ON staging.documents FOR SELECT TO PUBLIC USING (owner_id = other_auth.uid());
 `},
		{"duplicate", `
 DROP POLICY readers ON staging.documents;
 DROP POLICY readers ON staging.documents;
 CREATE POLICY readers ON staging.documents FOR SELECT TO PUBLIC USING (owner_id = auth.uid());
 `},
	} {
		t.Run(tt.name, func(t *testing.T) {
			changed, err := canonicalDDLForDrift(parser, tt.sql)
			require.NoError(t, err)
			assert.NotEqual(t, canonical, changed)
		})
	}
	t.Run("mixed structural operation refuses", func(t *testing.T) {
		_, err := canonicalDDLForDrift(parser, `
 DROP POLICY readers ON staging.documents;
 ALTER TABLE staging.documents ADD COLUMN title text;
 `)
		require.Error(t, err)
	})
	t.Run("MySQL does not admit PostgreSQL policies", func(t *testing.T) {
		_, err := canonicalDDLForDrift(driftParserForDialect(t, schema.DialectMySQL), reviewed)
		require.Error(t, err)
	})
}

// A deployment whose re-plan now refuses a schema file as written refuses the
// dispatch with the file's reason and how to recover, as a re-plan that fails
// does, rather than failing to compare a change that carries no statement.
func TestDriftMultisetFromPlanResult_RefusedSchemaFileRefusesTheDispatch(t *testing.T) {
	const reason = "public/accounts.sql: unsupported schema change: run ALTER SEQUENCE public.accounts_id_seq AS bigint on the target first"
	c := &LocalClient{config: LocalConfig{Type: storage.DatabaseTypePostgres, Database: "orders"}}
	_, _, err := c.driftMultisetFromPlanResult(&engine.PlanResult{Changes: []engine.SchemaChange{{
		Namespace: "public",
		TableChanges: []engine.TableChange{
			{Table: "posts", Operation: ddl.StatementAlterTable, DDL: "ALTER TABLE public.posts ADD COLUMN title text"},
			{Table: "accounts", ExecutionMode: engine.ExecutionModeBlocked, ModeReason: reason},
		},
	}}}, false, "")
	require.Error(t, err)
	_, permanent := errors.AsType[*engine.PermanentError](err)
	assert.True(t, permanent, "planning again against the same schema gets the same refusal: %v", err)
	assert.Contains(t, err.Error(), `table "accounts"`)
	assert.Contains(t, err.Error(), reason)
	assert.Contains(t, err.Error(), driftRecoveryHint)
}
