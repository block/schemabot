package api

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/routing"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

func TestHiddenTableDropsAcrossMirroredTargets(t *testing.T) {
	plans := &recordingPlanStore{}
	primary := &mockTernClient{planDiffResp: &ternv1.PlanDiffResponse{
		UnmatchedDropTables: []string{"_old", "_typo"},
	}}
	member := &mockTernClient{planDiffResp: &ternv1.PlanDiffResponse{
		Changes:             dropsPlan("testapp", "_old"),
		UnmatchedDropTables: []string{"_typo"},
	}}
	svc := mirroredService(t, primary, member, plans)
	svc.storage = &mockStorageWithApplyStores{plans: plans, applies: &unsettledApplyStore{}}
	req := planDiffReq(t)
	req.DropHiddenTables = []string{"_typo", "_old", "_old"}
	req.DropTables = []string{"_configured"}

	proto, resp, err := svc.ExecutePlanProto(t.Context(), req)
	require.NoError(t, err)
	rollout, err := svc.planRollout(t.Context(), req, proto, resp)
	require.NoError(t, err)
	require.NotNil(t, rollout)
	assert.Empty(t, rollout.Attention)
	assert.Empty(t, rollout.Refused)
	assert.Equal(t, []apitypes.HiddenTableDrop{
		{Table: "_old", Namespace: "testapp", Matches: []string{"us/testapp"}, Absent: []string{"eu/testapp"}},
		{Table: "_typo", Absent: []string{"eu/testapp", "us/testapp"}},
	}, resp.HiddenTableDrops)

	require.Len(t, plans.created, 2)
	for _, plan := range plans.created {
		assert.Equal(t, []string{"_old", "_typo"}, plan.HiddenTableDrops())
		assert.Equal(t, []string{"_configured", "_old", "_typo"}, plan.DropTables())
	}
	targets, err := svc.config.ResolveDatabaseTargets(req.Database, req.Environment)
	require.NoError(t, err)
	members, err := svc.resolveApplyMembers(t.Context(), plans.created[0], req.Environment, targets)
	require.NoError(t, err)
	assert.ErrorContains(t, validateHiddenDropApply(plans.created[0], members, true), "_typo")
}

func TestHiddenTableDropFailsClosedWithoutPositivePlannerResult(t *testing.T) {
	plans := &recordingPlanStore{}
	svc := mirroredService(t, &mockTernClient{planDiffResp: &ternv1.PlanDiffResponse{}}, &mockTernClient{}, plans)
	svc.storage = &mockStorageWithApplyStores{plans: plans, applies: &unsettledApplyStore{}}
	req := planDiffReq(t)
	req.DropHiddenTables = []string{"_old"}

	_, _, err := svc.ExecutePlanProto(t.Context(), req)
	require.ErrorContains(t, err, "planner for target")
	assert.ErrorContains(t, err, "did not verify --drop-hidden-tables")
	assert.Empty(t, plans.created)
}

func TestHiddenTableDropRejectsAmbiguousNamespaces(t *testing.T) {
	_, err := hiddenTableDropReport([]string{"_old"}, []DeploymentPlanDiff{
		{Deployment: "east", Changes: dropsPlan("commerce", "_old")},
		{Deployment: "west", Changes: dropsPlan("orders", "_old")},
	}, nil)

	require.ErrorContains(t, err, `"commerce", "orders"`)
}

func TestHiddenTableDropAllowsAMatchingMemberWhenPrimaryIsAbsent(t *testing.T) {
	primary := &storage.Plan{Namespaces: map[string]*storage.NamespacePlanData{
		"commerce": {DropHiddenTables: []string{"_old"}},
	}}
	member := &storage.Plan{Namespaces: map[string]*storage.NamespacePlanData{
		"commerce": {
			DropHiddenTables: []string{"_old"},
			Tables:           []storage.TableChange{{Table: "_old", Operation: "drop"}},
		},
	}}
	scope := []applyMember{
		{Target: routing.ExecutionTarget{Deployment: "east"}, Plan: primary},
		{Target: routing.ExecutionTarget{Deployment: "west"}, Plan: member},
	}

	require.ErrorContains(t, validateHiddenDropApply(primary, scope, false), "--allow-unsafe")
	require.NoError(t, validateHiddenDropApply(primary, scope, true))
}

func TestHiddenDropIncludesSchemaWorkAcrossOperations(t *testing.T) {
	cleanup := &storage.ApplyOperationWithTasks{
		Operation: &storage.ApplyOperation{},
		Tasks:     []*storage.Task{{TableName: "_old", DDLAction: "drop"}},
	}
	member := &storage.ApplyOperationWithTasks{
		Operation: &storage.ApplyOperation{},
		Tasks:     []*storage.Task{{TableName: "users", DDLAction: "alter"}},
	}

	assert.False(t, hiddenDropIncludesSchemaWork([]*storage.ApplyOperationWithTasks{cleanup}, []string{"_old"}, nil))
	assert.True(t, hiddenDropIncludesSchemaWork([]*storage.ApplyOperationWithTasks{cleanup, member}, []string{"_old"}, nil))
	assert.True(t, hiddenDropIncludesSchemaWork([]*storage.ApplyOperationWithTasks{cleanup}, []string{"_old"}, []string{"_old"}))
}

func TestExecuteHiddenDropApplyRefusesCopyOfStoppedApply(t *testing.T) {
	svc, created, _ := applyServiceWithAStoppedApplyOnUsers()
	plan := hiddenDropApplyTestPlan()
	svc.storage.(*mockStorageWithApplyStores).plans.(*staticPlanStore).plan = plan

	_, applyID, err := svc.ExecuteApply(t.Context(), ApplyRequest{
		PlanID:      plan.PlanIdentifier,
		Environment: plan.Environment,
		Options:     map[string]string{"allow_unsafe": "true"},
	})

	var refusal *DropTablesInUseError
	require.ErrorAs(t, err, &refusal)
	assert.Equal(t, &DropTablesInUseError{
		Entry: "_users_new", ApplyID: "apply-7f3a", ApplyState: state.Apply.Stopped, Table: "users",
	}, refusal)
	assert.Zero(t, applyID)
	assert.Nil(t, created.apply)
}

func TestExecuteHiddenDropApplyRefusesNarrowingWholeRolloutPlan(t *testing.T) {
	plan := hiddenDropApplyTestPlan()
	created := &capturingApplyStore{}
	svc, _ := newQueueApplyTestService(plan, &mockTernClient{}, &unsettledApplyStore{ApplyStore: created})
	svc.config.Databases[plan.Database].Environments[plan.Environment] = EnvironmentConfig{
		Deployment: plan.Deployment,
		Targets:    targetNames(plan.Target, "second-target"),
	}

	_, applyID, err := svc.ExecuteApply(t.Context(), ApplyRequest{
		PlanID:      plan.PlanIdentifier,
		Environment: plan.Environment,
		Target:      plan.Target,
		Options:     map[string]string{"allow_unsafe": "true"},
	})

	require.ErrorContains(t, err, "requires a plan covering exactly the selected targets")
	assert.Zero(t, applyID)
	assert.Nil(t, created.apply)
}

func hiddenDropApplyTestPlan() *storage.Plan {
	plan := executeApplyTestPlan()
	plan.Namespaces[plan.Database].Tables = []storage.TableChange{{
		Table: "_users_new", Namespace: plan.Database, Operation: "drop",
		DDL: "DROP TABLE `_users_new`", IsUnsafe: true,
	}}
	plan.RecordDropTables([]string{"_users_new"})
	plan.RecordHiddenTableDrops([]string{"_users_new"})
	return plan
}
