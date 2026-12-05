package api

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
)

// countingPlanStore serves stored plans by row id and records each read.
type countingPlanStore struct {
	planByIDStore
	reads []int64
}

func (s *countingPlanStore) GetByID(ctx context.Context, id int64) (*storage.Plan, error) {
	s.reads = append(s.reads, id)
	return s.planByIDStore.GetByID(ctx, id)
}

// countingOperationStore lists a fixed set of operations and counts the reads.
type countingOperationStore struct {
	staticApplyOperationStore
	lists int
}

func (s *countingOperationStore) ListByApply(ctx context.Context, applyID int64) ([]*storage.ApplyOperation, error) {
	s.lists++
	return s.staticApplyOperationStore.ListByApply(ctx, applyID)
}

// rolloutRunningApplyService is a service whose staging environment is a
// rollout of two members, east and west, on one target name, so a deployment
// and a target together name a member (RV-9).
func rolloutRunningApplyService(plans storage.PlanStore, ops storage.ApplyOperationStore, applies *recentApplyStore) *Service {
	cfg := &ServerConfig{
		Databases: map[string]DatabaseConfig{
			"payments": {
				Type: storage.DatabaseTypeMySQL,
				Environments: map[string]EnvironmentConfig{"staging": {
					Deployments:     map[string]DeploymentTarget{"east": {Target: "shared"}, "west": {Target: "shared"}},
					DeploymentOrder: []string{"east", "west"},
				}},
			},
		},
		TernDeployments: TernConfig{"east": {"staging": "localhost:9090"}, "west": {"staging": "localhost:9091"}},
	}
	return New(&dropTablesStorage{
		mockStorageWithPlanLookup: mockStorageWithPlanLookup{plans: plans, operations: ops},
		applies:                   applies,
	}, cfg, map[string]tern.Client{"east/staging": &mockTernClient{}, "west/staging": &mockTernClient{}},
		slog.New(slog.NewTextHandler(io.Discard, nil)))
}

// storedMemberPlan is a stored plan of one index change on orders, made for member.
func storedMemberPlan(id int64, deployment string, ddls ...string) *storage.Plan {
	tables := make([]storage.TableChange, len(ddls))
	for i, ddl := range ddls {
		tables[i] = storage.TableChange{Namespace: "payments", Table: "orders", Operation: "alter", DDL: ddl}
	}
	return &storage.Plan{
		ID: id, PlanIdentifier: "plan-member", Database: "payments", DatabaseType: storage.DatabaseTypeMySQL,
		Deployment: deployment, Target: "shared",
		Namespaces: map[string]*storage.NamespacePlanData{"payments": {Tables: tables}},
	}
}

func memberOperation(id int64, deployment string, planID int64) *storage.ApplyOperation {
	return &storage.ApplyOperation{
		ID: id, ApplyID: 3, Deployment: deployment, Target: "shared", PlanID: planID,
		OperationKind: storage.ApplyOperationKindWork, State: state.ApplyOperation.Running,
	}
}

func rolloutApply(planID int64, deployment string) *storage.Apply {
	apply := runningApply(state.Apply.Running)
	apply.PlanID = planID
	apply.Deployment = deployment
	return apply
}

const (
	indexOnOrders  = "ALTER TABLE `orders` ADD INDEX `idx_status` (`status`)"
	columnOnOrders = "ALTER TABLE `orders` ADD COLUMN `note` varchar(255)"
)

func ordersPlanResponse(narrowedTo, deployment string, ddls ...string) *apitypes.PlanResponse {
	resp := &apitypes.PlanResponse{PlanID: "plan-new", Deployment: deployment, Target: "shared", NarrowedTo: narrowedTo}
	for _, ddl := range ddls {
		resp.Changes = append(resp.Changes, plannedChange("payments", "orders", ddl))
	}
	return resp
}

func planRequestForPayments() PlanRequest {
	return PlanRequest{Database: "payments", Environment: "staging", Type: storage.DatabaseTypeMySQL}
}

func beingAppliedBy(resp *apitypes.PlanResponse) []string {
	var ids []string
	for _, sc := range resp.Changes {
		for _, change := range sc.TableChanges {
			ids = append(ids, change.BeingAppliedBy)
		}
	}
	return ids
}

// An apply narrowed to one rollout member marks the statements of a plan made
// for that member and no other's, even when the other member's plan proposes
// the same SQL: a member's plan never stands in for another's (RV-9). The
// plan of the whole rollout, which runs on every member, is marked only once
// the apply runs it on every member.
func TestPlanRunningApplyMarksOnlyTheMembersTheApplyRunsOn(t *testing.T) {
	westOnly := &countingOperationStore{staticApplyOperationStore: staticApplyOperationStore{
		operations: []*storage.ApplyOperation{memberOperation(1, "west", 0)},
	}}
	plans := &planByIDStore{byID: map[int64]*storage.Plan{7: storedMemberPlan(7, "west", indexOnOrders)}}
	applies := &recentApplyStore{applies: []*storage.Apply{rolloutApply(7, "west")}}
	svc := rolloutRunningApplyService(plans, westOnly, applies)

	tests := []struct {
		name      string
		resp      *apitypes.PlanResponse
		wantNamed bool
		want      string
	}{
		{"a plan narrowed to the member the apply runs on", ordersPlanResponse("west/shared", "west", indexOnOrders), true, "apply-running"},
		{"a plan narrowed to another member with the same SQL", ordersPlanResponse("east/shared", "east", indexOnOrders), false, ""},
		{"a plan of the whole rollout the apply runs on one member of", ordersPlanResponse("", "east", indexOnOrders), true, ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			svc.AnnotatePlanRunningApply(t.Context(), planRequestForPayments(), tc.resp)

			assert.Equal(t, tc.wantNamed, tc.resp.RunningApply != nil)
			assert.Equal(t, []string{tc.want}, beingAppliedBy(tc.resp))
		})
	}

	bothMembers := &countingOperationStore{staticApplyOperationStore: staticApplyOperationStore{
		operations: []*storage.ApplyOperation{memberOperation(1, "east", 0), memberOperation(2, "west", 0)},
	}}
	svc = rolloutRunningApplyService(&planByIDStore{byID: map[int64]*storage.Plan{7: storedMemberPlan(7, "east", indexOnOrders)}}, bothMembers,
		&recentApplyStore{applies: []*storage.Apply{rolloutApply(7, "east")}})
	resp := ordersPlanResponse("", "east", indexOnOrders)

	svc.AnnotatePlanRunningApply(t.Context(), planRequestForPayments(), resp)

	assert.Equal(t, []string{"apply-running"}, beingAppliedBy(resp), "an apply of the whole rollout covers the plan of the whole rollout")
}

// A rollout whose groups were planned apart is marked group by group: a group
// of several members is marked only when the apply makes the statement on all of
// them, and a group is never marked for a statement only its sibling's plan holds.
func TestPlanRunningApplyMarksRolloutGroupsByTheirMembers(t *testing.T) {
	westOnly := &countingOperationStore{staticApplyOperationStore: staticApplyOperationStore{
		operations: []*storage.ApplyOperation{memberOperation(1, "west", 0)},
	}}
	plans := &planByIDStore{byID: map[int64]*storage.Plan{7: storedMemberPlan(7, "west", indexOnOrders)}}
	svc := rolloutRunningApplyService(plans, westOnly, &recentApplyStore{applies: []*storage.Apply{rolloutApply(7, "west")}})
	resp := ordersPlanResponse("", "east", indexOnOrders)
	eastGroup := &apitypes.PlanMemberGroupResponse{Members: []string{"east"}, Primary: true, Changes: resp.Changes}
	westGroup := &apitypes.PlanMemberGroupResponse{Members: []string{"west"}, Changes: []*apitypes.SchemaChangeResponse{plannedChange("payments", "orders", indexOnOrders)}}
	resp.Rollout = &apitypes.PlanRolloutResponse{Members: 2, Independent: true, Groups: []*apitypes.PlanMemberGroupResponse{eastGroup, westGroup}}

	svc.AnnotatePlanRunningApply(t.Context(), planRequestForPayments(), resp)

	assert.Equal(t, "apply-running", westGroup.Changes[0].TableChanges[0].BeingAppliedBy, "the group the apply runs on")
	assert.Empty(t, eastGroup.Changes[0].TableChanges[0].BeingAppliedBy, "the group of another member with the same SQL")

	resp = ordersPlanResponse("", "east", indexOnOrders)
	mirrored := &apitypes.PlanMemberGroupResponse{Members: []string{"east", "west"}, Primary: true, Changes: resp.Changes}
	resp.Rollout = &apitypes.PlanRolloutResponse{Members: 2, Groups: []*apitypes.PlanMemberGroupResponse{mirrored}}

	svc.AnnotatePlanRunningApply(t.Context(), planRequestForPayments(), resp)

	assert.Empty(t, mirrored.Changes[0].TableChanges[0].BeingAppliedBy, "a group that mixes a covered member with an uncovered one stays unmarked")
}

// Members planned independently each carry their own operation plan, and each
// group is marked by the plan of its own member's operation, not the parent
// apply's. The apply is read once, with one read per distinct plan. An
// operation whose plan cannot be read leaves its member unmarked, and the other
// member is still marked.
func TestPlanRunningApplyReadsEachOperationsOwnPlan(t *testing.T) {
	ops := func() *countingOperationStore {
		return &countingOperationStore{staticApplyOperationStore: staticApplyOperationStore{
			operations: []*storage.ApplyOperation{memberOperation(1, "east", 11), memberOperation(2, "west", 12)},
		}}
	}
	newResp := func() (*apitypes.PlanResponse, *apitypes.PlanMemberGroupResponse, *apitypes.PlanMemberGroupResponse) {
		resp := ordersPlanResponse("", "east", indexOnOrders, columnOnOrders)
		east := &apitypes.PlanMemberGroupResponse{Members: []string{"east"}, Primary: true, Changes: resp.Changes}
		west := &apitypes.PlanMemberGroupResponse{Members: []string{"west"}, Changes: []*apitypes.SchemaChangeResponse{
			plannedChange("payments", "orders", indexOnOrders), plannedChange("payments", "orders", columnOnOrders),
		}}
		resp.Rollout = &apitypes.PlanRolloutResponse{Members: 2, Independent: true, Groups: []*apitypes.PlanMemberGroupResponse{east, west}}
		return resp, east, west
	}
	parent := storedMemberPlan(7, "east", indexOnOrders, columnOnOrders)
	eastPlan := storedMemberPlan(11, "east", indexOnOrders)
	westPlan := storedMemberPlan(12, "west", columnOnOrders)

	t.Run("each member is marked by its own plan", func(t *testing.T) {
		plans := &countingPlanStore{planByIDStore: planByIDStore{byID: map[int64]*storage.Plan{7: parent, 11: eastPlan, 12: westPlan}}}
		operations := ops()
		svc := rolloutRunningApplyService(plans, operations, &recentApplyStore{applies: []*storage.Apply{rolloutApply(7, "east")}})
		resp, east, west := newResp()

		svc.AnnotatePlanRunningApply(t.Context(), planRequestForPayments(), resp)

		assert.Equal(t, []string{"apply-running", ""}, beingAppliedBy(&apitypes.PlanResponse{Changes: east.Changes}), "east makes the index its own plan holds")
		assert.Equal(t, []string{"", "apply-running"}, beingAppliedBy(&apitypes.PlanResponse{Changes: west.Changes}), "west makes the column its own plan holds")
		assert.Equal(t, 1, operations.lists, "the apply's operations are read once")
		assert.ElementsMatch(t, []int64{11, 12}, plans.reads, "one read per operation's plan, and none of the parent's")
	})

	t.Run("an operation whose plan cannot be read marks nothing for its member", func(t *testing.T) {
		plans := &countingPlanStore{planByIDStore: planByIDStore{byID: map[int64]*storage.Plan{7: parent, 11: eastPlan}}}
		svc := rolloutRunningApplyService(plans, ops(), &recentApplyStore{applies: []*storage.Apply{rolloutApply(7, "east")}})
		resp, east, west := newResp()

		svc.AnnotatePlanRunningApply(t.Context(), planRequestForPayments(), resp)

		require.NotNil(t, resp.RunningApply, "the apply is still named")
		assert.Equal(t, []string{"apply-running", ""}, beingAppliedBy(&apitypes.PlanResponse{Changes: east.Changes}))
		assert.Equal(t, []string{"", ""}, beingAppliedBy(&apitypes.PlanResponse{Changes: west.Changes}))
	})

	t.Run("the operations cannot be listed", func(t *testing.T) {
		operations := ops()
		operations.err = errors.New("connection refused")
		svc := rolloutRunningApplyService(&countingPlanStore{planByIDStore: planByIDStore{byID: map[int64]*storage.Plan{7: parent}}}, operations, &recentApplyStore{applies: []*storage.Apply{rolloutApply(7, "east")}})
		resp, east, _ := newResp()

		svc.AnnotatePlanRunningApply(t.Context(), planRequestForPayments(), resp)

		require.NotNil(t, resp.RunningApply)
		assert.Equal(t, []string{"", ""}, beingAppliedBy(&apitypes.PlanResponse{Changes: east.Changes}))
	})
}

// A running apply that adds an index only on one shard marks that shard's change
// and not the identical SQL proposed for another shard, and the namespace-level
// view of the change, which runs on every shard, is marked only when every shard
// it runs on is covered.
func TestMarkChangesBeingAppliedKeepsTheShard(t *testing.T) {
	running := []coveredChange{{member: runningApplyMember, namespace: "payments", shard: "-80", table: "orders", ddl: ordersIndexDDL}}
	newPlan := func() ([]*apitypes.SchemaChangeResponse, []*apitypes.ShardPlanResponse) {
		return []*apitypes.SchemaChangeResponse{plannedChange("payments", "orders", ordersIndexDDL)},
			[]*apitypes.ShardPlanResponse{
				{Namespace: "payments", Shard: "-80", Changes: []*apitypes.TableChangeResponse{{TableName: "orders", DDL: ordersIndexDDL}}},
				{Namespace: "payments", Shard: "80-", Changes: []*apitypes.TableChangeResponse{{TableName: "orders", DDL: ordersIndexDDL}}},
			}
	}

	changes, shards := newPlan()
	marked := markChangesBeingApplied(storage.DatabaseTypeMySQL, running, "apply-running", []string{runningApplyMember}, changes, shards)

	assert.Equal(t, 1, marked)
	assert.Equal(t, "apply-running", shards[0].Changes[0].BeingAppliedBy, "the shard the apply adds the index on")
	assert.Empty(t, shards[1].Changes[0].BeingAppliedBy, "the identical statement on the other shard")
	assert.Empty(t, changes[0].TableChanges[0].BeingAppliedBy, "the namespace-level change runs on a shard the apply does not cover")

	running = append(running, coveredChange{member: runningApplyMember, namespace: "payments", shard: "80-", table: "orders", ddl: ordersIndexDDL})
	changes, shards = newPlan()
	marked = markChangesBeingApplied(storage.DatabaseTypeMySQL, running, "apply-running", []string{runningApplyMember}, changes, shards)

	assert.Equal(t, 3, marked)
	assert.Equal(t, "apply-running", changes[0].TableChanges[0].BeingAppliedBy, "every shard it runs on is covered")
}

// The shard a stored plan holds a change on survives the read of the running
// apply's plan, so a plan is marked per shard from storage as well.
func TestPlanRunningApplyReadsTheShardsOfTheStoredPlan(t *testing.T) {
	stored := runningApplyPlan()
	stored.Namespaces = nil
	stored.Shards = []storage.ShardPlan{{
		Namespace: "payments", Shard: "-80",
		Changes: []storage.TableChange{{Table: "orders", Operation: "alter", DDL: ordersIndexDDL}},
	}}
	plans := &planByIDStore{byID: map[int64]*storage.Plan{7: stored}}
	svc, req, resp := planRunningApplyFixture(plans, &recentApplyStore{applies: []*storage.Apply{runningApply(state.Apply.Running)}})
	resp.Changes = nil
	resp.Shards = []*apitypes.ShardPlanResponse{
		{Namespace: "payments", Shard: "-80", Changes: []*apitypes.TableChangeResponse{{TableName: "orders", DDL: ordersIndexDDL}}},
		{Namespace: "payments", Shard: "80-", Changes: []*apitypes.TableChangeResponse{{TableName: "orders", DDL: ordersIndexDDL}}},
	}

	svc.AnnotatePlanRunningApply(t.Context(), req, resp)

	assert.Equal(t, "apply-running", resp.Shards[0].Changes[0].BeingAppliedBy)
	assert.Empty(t, resp.Shards[1].Changes[0].BeingAppliedBy)
}
