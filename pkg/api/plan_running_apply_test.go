package api

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

const (
	ordersIndexDDL   = "ALTER TABLE `orders` ADD INDEX `idx_status` (`status`)"
	ordersColumnDDL  = "ALTER TABLE `orders` ADD COLUMN `note` varchar(255)"
	invoicesIndexDDL = "ALTER TABLE `invoices` ADD INDEX `idx_status` (`status`)"
)

// runningApplyChanges is what the running apply's stored plan holds: one index
// added to orders in the payments namespace.
func runningApplyChanges() []storage.TableChange {
	return []storage.TableChange{
		{Namespace: "payments", Table: "orders", Operation: "alter", DDL: ordersIndexDDL},
	}
}

// runningApplyMember is the rollout member the running apply's operation runs
// on: the one member of the test service's staging environment.
const runningApplyMember = DefaultDeployment + "/payments-staging-target"

// coveredOn lists statements as the running apply makes them on member, in the
// namespace-level view.
func coveredOn(member string, changes []storage.TableChange) []coveredChange {
	covered := make([]coveredChange, len(changes))
	for i, change := range changes {
		covered[i] = coveredChange{member: member, namespace: change.Namespace, table: change.Table, ddl: change.DDL}
	}
	return covered
}

func plannedChange(namespace, table, ddl string) *apitypes.SchemaChangeResponse {
	return &apitypes.SchemaChangeResponse{
		Namespace:    namespace,
		TableChanges: []*apitypes.TableChangeResponse{{TableName: table, DDL: ddl, ChangeType: "ALTER"}},
	}
}

// A planned statement is covered only by the running apply's change to the same
// namespace's table with the same statement. A different statement on a table
// the apply changes, the same statement on another table or in another
// namespace, and a statement with no text are never covered, so a plan never
// tells its reader a change is in flight when it is not.
func TestMarkChangesBeingApplied(t *testing.T) {
	tests := []struct {
		name        string
		changes     []*apitypes.SchemaChangeResponse
		wantMarked  int
		wantApplier string
	}{
		{
			name:        "the same statement is covered",
			changes:     []*apitypes.SchemaChangeResponse{plannedChange("payments", "orders", ordersIndexDDL)},
			wantMarked:  1,
			wantApplier: "apply-running",
		},
		{
			name:        "the same statement formatted differently is covered",
			changes:     []*apitypes.SchemaChangeResponse{plannedChange("payments", "orders", "alter table orders\n  add index idx_status (status)")},
			wantMarked:  1,
			wantApplier: "apply-running",
		},
		{
			name:    "a different statement on the same table is not covered",
			changes: []*apitypes.SchemaChangeResponse{plannedChange("payments", "orders", ordersColumnDDL)},
		},
		{
			name:    "the same statement text on another table is not covered",
			changes: []*apitypes.SchemaChangeResponse{plannedChange("payments", "invoices", ordersIndexDDL)},
		},
		{
			name:    "another table's own statement is not covered",
			changes: []*apitypes.SchemaChangeResponse{plannedChange("payments", "invoices", invoicesIndexDDL)},
		},
		{
			name:    "the same change in another namespace is not covered",
			changes: []*apitypes.SchemaChangeResponse{plannedChange("ledger", "orders", ordersIndexDDL)},
		},
		{
			name:    "a statement the parser cannot read is covered only by an identical one",
			changes: []*apitypes.SchemaChangeResponse{plannedChange("payments", "orders", "ALTER TABLE `orders` ADD INDEX (")},
		},
		{
			name:    "a change with no statement is not covered",
			changes: []*apitypes.SchemaChangeResponse{plannedChange("payments", "orders", "")},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			marked := markChangesBeingApplied(storage.DatabaseTypeMySQL, coveredOn(runningApplyMember, runningApplyChanges()), "apply-running", []string{runningApplyMember}, tc.changes, nil)

			assert.Equal(t, tc.wantMarked, marked)
			for _, sc := range tc.changes {
				for _, change := range sc.TableChanges {
					assert.Equal(t, tc.wantApplier, change.BeingAppliedBy)
				}
			}
		})
	}
}

// A change reaches the response by its namespace entry or, for a sharded
// namespace, by each shard's own statements, and both are marked; the same
// statement on a table the apply does not change is left alone in the same plan.
func TestMarkChangesBeingAppliedMarksNamespaceAndShardChanges(t *testing.T) {
	changes := []*apitypes.SchemaChangeResponse{
		plannedChange("payments", "orders", ordersIndexDDL),
		plannedChange("payments", "invoices", invoicesIndexDDL),
	}
	shards := []*apitypes.ShardPlanResponse{
		{Namespace: "payments", Shard: "-80", Changes: []*apitypes.TableChangeResponse{{TableName: "orders", DDL: ordersIndexDDL}}},
		{Namespace: "payments", Shard: "80-", Changes: []*apitypes.TableChangeResponse{{TableName: "invoices", DDL: invoicesIndexDDL}}},
	}

	running := []coveredChange{
		{member: runningApplyMember, namespace: "payments", shard: "-80", table: "orders", ddl: ordersIndexDDL},
		{member: runningApplyMember, namespace: "payments", shard: "80-", table: "orders", ddl: ordersIndexDDL},
	}

	marked := markChangesBeingApplied(storage.DatabaseTypeMySQL, running, "apply-running", []string{runningApplyMember}, changes, shards)

	assert.Equal(t, 2, marked)
	assert.Equal(t, "apply-running", changes[0].TableChanges[0].BeingAppliedBy)
	assert.Empty(t, changes[1].TableChanges[0].BeingAppliedBy)
	assert.Equal(t, "apply-running", shards[0].Changes[0].BeingAppliedBy)
	assert.Empty(t, shards[1].Changes[0].BeingAppliedBy)
}

// PostgreSQL statements are compared with the PostgreSQL parser, so an index
// build that differs only in layout is the same change.
func TestMarkChangesBeingAppliedComparesPostgresStatements(t *testing.T) {
	running := coveredOn(runningApplyMember, []storage.TableChange{{
		Namespace: "public", Table: "nn", Operation: "alter",
		DDL: "CREATE INDEX CONCURRENTLY nn_conc2_idx ON public.nn USING btree (id, note);",
	}})
	changes := []*apitypes.SchemaChangeResponse{
		plannedChange("public", "nn", "CREATE INDEX CONCURRENTLY nn_conc2_idx ON public.nn USING btree (id, note)"),
		plannedChange("public", "nn", "CREATE INDEX CONCURRENTLY nn_other_idx ON public.nn USING btree (note)"),
	}

	marked := markChangesBeingApplied(storage.DatabaseTypePostgres, running, "apply-running", []string{runningApplyMember}, changes, nil)

	assert.Equal(t, 1, marked)
	assert.Equal(t, "apply-running", changes[0].TableChanges[0].BeingAppliedBy)
	assert.Empty(t, changes[1].TableChanges[0].BeingAppliedBy)
}

// planByIDStore serves stored plans by row id, the lookup the running apply's
// plan is read through.
type planByIDStore struct {
	capturingPlanStore
	byID map[int64]*storage.Plan
	err  error
}

func (s *planByIDStore) GetByID(_ context.Context, id int64) (*storage.Plan, error) {
	if s.err != nil {
		return nil, s.err
	}
	return s.byID[id], nil
}

func runningApplyPlan() *storage.Plan {
	return &storage.Plan{
		ID: 7, PlanIdentifier: "plan-running", Database: "payments", DatabaseType: storage.DatabaseTypeMySQL,
		Deployment: DefaultDeployment, Target: "payments-staging-target",
		Namespaces: map[string]*storage.NamespacePlanData{"payments": {Tables: runningApplyChanges()}},
	}
}

func runningApply(applyState string) *storage.Apply {
	return &storage.Apply{
		ID: 3, ApplyIdentifier: "apply-running", PlanID: 7, Database: "payments", DatabaseType: storage.DatabaseTypeMySQL,
		Environment: "staging", Deployment: DefaultDeployment, State: applyState,
	}
}

func planRunningApplyFixture(plans *planByIDStore, applies *recentApplyStore) (*Service, PlanRequest, *apitypes.PlanResponse) {
	svc := dropTablesService(plans, applies, nil, &mockTernClient{})
	req := PlanRequest{Database: "payments", Environment: "staging", Type: storage.DatabaseTypeMySQL}
	resp := &apitypes.PlanResponse{
		PlanID:     "plan-new",
		Deployment: DefaultDeployment,
		Target:     "payments-staging-target",
		Changes: []*apitypes.SchemaChangeResponse{
			plannedChange("payments", "orders", ordersIndexDDL),
			plannedChange("payments", "invoices", invoicesIndexDDL),
		},
	}
	return svc, req, resp
}

// While an apply holds the database, the plan names it with its state, marks
// the statement the apply is already making, and leaves the statement the apply
// does not make unmarked. The holder is read as the status list reads active
// applies, so a plan of the whole rollout asks about the database and
// environment, and a plan narrowed to one member asks about that member's
// deployment.
func TestPlanRunningApplyNamesTheHolderAndMarksWhatItCovers(t *testing.T) {
	plans := &planByIDStore{byID: map[int64]*storage.Plan{7: runningApplyPlan()}}
	applies := &recentApplyStore{applies: []*storage.Apply{runningApply(state.Apply.Running)}}
	svc, req, resp := planRunningApplyFixture(plans, applies)

	running := svc.planRunningApply(t.Context(), req, resp)

	require.NotNil(t, running)
	assert.Equal(t, "apply-running", running.ApplyID)
	assert.Equal(t, state.Apply.Running, running.State)
	assert.Equal(t, "apply-running", resp.Changes[0].TableChanges[0].BeingAppliedBy)
	assert.Empty(t, resp.Changes[1].TableChanges[0].BeingAppliedBy)
	require.Len(t, applies.filters, 1)
	assert.True(t, applies.filters[0].ActiveOnly, "only an apply that has not ended holds the database")
	assert.Equal(t, "payments", applies.filters[0].Database)
	assert.Equal(t, "staging", applies.filters[0].Environment)
	assert.Empty(t, applies.filters[0].Deployment, "a plan of the whole rollout asks about the whole database")

	resp.NarrowedTo = DefaultDeployment + "/payments-staging-target"
	require.NotNil(t, svc.planRunningApply(t.Context(), req, resp))
	require.Len(t, applies.filters, 2)
	assert.Equal(t, DefaultDeployment, applies.filters[1].Deployment, "a narrowed plan asks about its member's deployment")
}

// A database no apply holds has nothing to name, and an apply on another
// database type is not the holder.
func TestPlanRunningApplyNamesNothingWhenNoApplyHoldsTheDatabase(t *testing.T) {
	otherType := runningApply(state.Apply.Running)
	otherType.DatabaseType = storage.DatabaseTypePostgres
	tests := map[string][]*storage.Apply{
		"no active apply":                     nil,
		"an active apply of another database": {otherType},
	}
	for name, held := range tests {
		t.Run(name, func(t *testing.T) {
			plans := &planByIDStore{byID: map[int64]*storage.Plan{7: runningApplyPlan()}}
			svc, req, resp := planRunningApplyFixture(plans, &recentApplyStore{applies: held})

			assert.Nil(t, svc.planRunningApply(t.Context(), req, resp))
			assert.Empty(t, resp.Changes[0].TableChanges[0].BeingAppliedBy)
		})
	}
}

// A read that fails leaves the plan without the notice instead of failing it:
// an apply of the plan is refused whatever the plan says.
func TestPlanRunningApplyOmitsTheNoticeWhenTheApplyReadFails(t *testing.T) {
	plans := &planByIDStore{byID: map[int64]*storage.Plan{7: runningApplyPlan()}}
	svc, req, resp := planRunningApplyFixture(plans, &recentApplyStore{err: errors.New("connection refused")})

	assert.Nil(t, svc.planRunningApply(t.Context(), req, resp))
	assert.Empty(t, resp.Changes[0].TableChanges[0].BeingAppliedBy)
}

// A holder whose stored plan cannot be read is still named, since an apply is
// refused for it, and no statement is marked, since nothing shows it covers one.
func TestPlanRunningApplyNamesTheHolderWhenItsPlanCannotBeRead(t *testing.T) {
	noPlan := runningApply(state.Apply.Running)
	noPlan.PlanID = 0
	tests := map[string]struct {
		plans *planByIDStore
		apply *storage.Apply
	}{
		"the plan read fails":   {plans: &planByIDStore{err: errors.New("connection refused")}, apply: runningApply(state.Apply.Running)},
		"the plan is gone":      {plans: &planByIDStore{}, apply: runningApply(state.Apply.Running)},
		"the apply has no plan": {plans: &planByIDStore{byID: map[int64]*storage.Plan{7: runningApplyPlan()}}, apply: noPlan},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			svc, req, resp := planRunningApplyFixture(tc.plans, &recentApplyStore{applies: []*storage.Apply{tc.apply}})

			running := svc.planRunningApply(t.Context(), req, resp)

			require.NotNil(t, running)
			assert.Equal(t, "apply-running", running.ApplyID)
			assert.Empty(t, resp.Changes[0].TableChanges[0].BeingAppliedBy)
		})
	}
}

// A statement the running apply already makes loses its invalid-index rebuild
// note, because the running apply owns that rebuild, while an invalid index the
// running apply does not cover keeps the note and any other note stays with its
// statement.
func TestMarkChangesBeingAppliedWithholdsRebuildNoteFromCoveredStatements(t *testing.T) {
	const (
		coveredDDL   = "CREATE INDEX CONCURRENTLY dq_w_idx ON public.dq USING btree (w)"
		uncoveredDDL = "CREATE INDEX CONCURRENTLY dq_v_idx ON public.dq USING btree (v)"
	)
	rebuildNote := func(index string) string {
		return engine.InvalidIndexRebuildNotePrefix + "`public." + index + "`:\nOnce no build is running on it, the apply drops the invalid copy and builds it again."
	}
	const otherNote = "Builds the index without blocking writes."
	running := coveredOn(runningApplyMember, []storage.TableChange{{Namespace: "public", Table: "dq", Operation: "alter", DDL: coveredDDL}})
	covered := &apitypes.TableChangeResponse{TableName: "dq", DDL: coveredDDL, Notes: []string{rebuildNote("dq_w_idx"), otherNote}}
	uncovered := &apitypes.TableChangeResponse{TableName: "dq", DDL: uncoveredDDL, Notes: []string{rebuildNote("dq_v_idx")}}
	changes := []*apitypes.SchemaChangeResponse{{Namespace: "public", TableChanges: []*apitypes.TableChangeResponse{covered, uncovered}}}

	marked := markChangesBeingApplied(storage.DatabaseTypePostgres, running, "apply-running", []string{runningApplyMember}, changes, nil)

	assert.Equal(t, 1, marked)
	assert.Equal(t, "apply-running", covered.BeingAppliedBy)
	assert.Equal(t, []string{otherNote}, covered.Notes, "the covered index loses only the rebuild note")
	assert.Empty(t, uncovered.BeingAppliedBy)
	assert.Equal(t, []string{rebuildNote("dq_v_idx")}, uncovered.Notes, "an invalid index the running apply does not cover keeps its rebuild note")
}
