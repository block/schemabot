package api

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
)

// An apply request carries the plan's schema files and its changes, and a
// remote data plane refuses a request over its message size limit every time
// it is sent. A plan whose apply would be refused that way is refused while it
// is under review, with the request's size, the limit and what to do, and is
// never stored, so nobody approves an apply that cannot start. A plan whose
// request fits, even with no byte to spare, is stored as usual, and a plan from
// a local data plane, whose apply never crosses gRPC, is not held to the limit.
func TestExecutePlan_RefusesPlanWhoseApplyRequestIsOverTheLimit(t *testing.T) {
	const ddl = "ALTER TABLE `orders` ADD COLUMN `notes` varchar(255)"
	request := PlanRequest{
		Database:    "orders",
		Environment: "production",
		Type:        storage.DatabaseTypeMySQL,
		SchemaFiles: map[string]*ternv1.SchemaFiles{"app": {Files: map[string]string{
			"orders.sql": "CREATE TABLE `orders` (`id` bigint NOT NULL, `notes` varchar(255), PRIMARY KEY (`id`))",
		}}},
	}
	plan := func(t *testing.T, remote bool, limit int) (*capturingPlanStore, error) {
		t.Helper()
		client := &mockTernClient{isRemote: remote, planResp: &ternv1.PlanResponse{
			PlanId: "plan-orders",
			Changes: []*ternv1.SchemaChange{{Namespace: "app", TableChanges: []*ternv1.TableChange{
				{TableName: "orders", Ddl: ddl, ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER},
			}}},
		}}
		plans := &capturingPlanStore{}
		svc := namespaceSelectionServiceWith(t, client, plans, []TargetEntry{{Target: "orders-001"}})
		svc.maxApplyRequestBytes = limit
		_, err := svc.ExecutePlan(t.Context(), request)
		return plans, err
	}

	// The size the stored plan's apply request comes to, measured the way the
	// check measures it, so each case sits exactly on one side of the limit.
	calibration, err := plan(t, true, 0)
	require.NoError(t, err, "the plan is far below the default limit")
	require.NotNil(t, calibration.created)
	size := tern.ApplyRequestSize(calibration.created)
	require.Greater(t, size, len(ddl)+len(request.SchemaFiles["app"].Files["orders.sql"]), "the request carries the schema files and the change")
	fits := size + tern.ApplyDispatchReserveBytes

	t.Run("one byte over the limit", func(t *testing.T) {
		plans, err := plan(t, true, fits-1)
		require.Error(t, err)
		assert.True(t, engine.IsPlanRefused(err), "the refusal is a plan refusal, so every surface renders and logs it like one")
		assert.True(t, isPlanRefusal(err), "a refused plan is logged as a warning, not an error")
		text, quotesRepository, ok := AuthoredTextOf(err)
		require.True(t, ok, "the pull request shows the refusal's own text")
		assert.False(t, quotesRepository, "SchemaBot wrote the refusal")
		assert.Equal(t, fmt.Sprintf(
			"An apply of this plan would be refused: its schema files and changes come to %d bytes, and the data plane accepts at most %d bytes per apply request, %d of them kept for what the apply adds when it is sent. "+
				"This release of SchemaBot has no setting that raises the limit, so these schema changes cannot be applied until a release raises it. "+
				"Open an issue on SchemaBot saying this database has outgrown the limit. "+
				"Every apply carries the schema files of every namespace it plans, not only the ones that changed.",
			size, fits-1, tern.ApplyDispatchReserveBytes), text, "the refusal ends in the remedy")
		refusal, refused := schemaRefusalText(err)
		require.True(t, refused, "the API answers it as a refused schema")
		assert.Equal(t, text, refusal)
		assert.Nil(t, plans.created, "a refused plan is never stored")
	})

	t.Run("exactly at the limit", func(t *testing.T) {
		plans, err := plan(t, true, fits)
		require.NoError(t, err)
		require.NotNil(t, plans.created, "a plan whose apply request fits is stored")
		assert.Equal(t, "plan-orders", plans.created.PlanIdentifier)
	})

	t.Run("local data plane", func(t *testing.T) {
		plans, err := plan(t, false, fits-1)
		require.NoError(t, err, "a local apply is never sent over gRPC")
		require.NotNil(t, plans.created)
	})
}

// A rollout member's diff becomes the plan its own apply is dispatched with, to
// its own data plane, so a member whose apply request would be over the limit
// is refused while the plan is under review, the same way the primary is. The
// member is errored with the refusal's text, so the rollup blocks and the
// member is never stored. A member whose request fits exactly is planned as
// usual, and a member on a local data plane is not held to the limit.
func TestPlanDeploymentDiffs_RefusesMemberWhoseApplyRequestIsOverTheLimit(t *testing.T) {
	const ddl = "ALTER TABLE `users` ADD COLUMN `email` varchar(255)"
	primaryPlan := &ternv1.PlanResponse{PlanId: "plan_eu", Engine: ternv1.Engine_ENGINE_SPIRIT, Changes: alterUsersDiff(ddl).Changes}
	diff := func(t *testing.T, remote bool, limit int) DeploymentPlanDiff {
		t.Helper()
		us := &mockTernClient{isRemote: remote, planDiffResp: alterUsersDiff(ddl)}
		svc := twoDeploymentService(t, &mockTernClient{isRemote: true}, us)
		svc.maxApplyRequestBytes = limit
		results, err := svc.PlanDeploymentDiffs(t.Context(), planDiffReq(t), primaryPlan, productionMember("eu"), productionTargets(t, svc))
		require.NoError(t, err, "a refused member does not abort the rollup")
		require.Len(t, results, 2)
		require.NoError(t, results[0].Err, "the primary's plan is not measured here")
		assert.Equal(t, "us", results[1].Deployment)
		return results[1]
	}

	// The member's request size, read from a refusal at a limit nothing fits,
	// so each case sits exactly on one side of the limit.
	calibration := diff(t, true, tern.ApplyDispatchReserveBytes+1)
	require.Error(t, calibration.Err)
	var size int
	_, err := fmt.Sscanf(calibration.Err.Error(), "An apply of this plan would be refused: its schema files and changes come to %d bytes", &size)
	require.NoError(t, err, "the refusal states the request's size: %v", calibration.Err)
	require.Greater(t, size, len(ddl)+len(planDiffReq(t).SchemaFiles["testapp"].Files["users.sql"]), "the request carries the member's schema files and its change")
	fits := size + tern.ApplyDispatchReserveBytes

	t.Run("one byte over the limit", func(t *testing.T) {
		member := diff(t, true, fits-1)
		require.Error(t, member.Err)
		assert.True(t, engine.IsPlanRefused(member.Err))
		detail, ok := MemberRefusalDetail(member.Err)
		require.True(t, ok, "the CLI and the PR show the member as refused, with the refusal's text")
		// The detail is clamped to one line, so only its opening is pinned.
		assert.True(t, strings.HasPrefix(detail, fmt.Sprintf(
			"refused: An apply of this plan would be refused: its schema files and changes come to %d bytes, and the data plane accepts at most %d bytes per apply request",
			size, fits-1)), detail)
		assert.Nil(t, member.Changes, "a refused member carries no changes to stage")
	})

	t.Run("exactly at the limit", func(t *testing.T) {
		member := diff(t, true, fits)
		require.NoError(t, member.Err)
		require.Len(t, member.Changes, 1)
	})

	t.Run("local data plane", func(t *testing.T) {
		member := diff(t, false, fits-1)
		require.NoError(t, member.Err, "a local apply is never sent over gRPC")
		require.Len(t, member.Changes, 1)
	})
}

// At the real limit, the detail the CLI and the pull request show for a
// member refused for size is clamped to one line, and it still ends with what
// to do about it.
func TestPlanDeploymentDiffs_MemberSizeRefusalDetailKeepsItsNextStep(t *testing.T) {
	const ddl = "ALTER TABLE `users` ADD COLUMN `email` varchar(255)"
	us := &mockTernClient{isRemote: true, planDiffResp: alterUsersDiff(ddl)}
	svc := twoDeploymentService(t, &mockTernClient{isRemote: true}, us)
	req := planDiffReq(t)
	req.SchemaFiles["testapp"].Files["big.sql"] = strings.Repeat(" ", tern.DefaultMaxRecvMsgBytes)
	primaryPlan := &ternv1.PlanResponse{PlanId: "plan_eu", Engine: ternv1.Engine_ENGINE_SPIRIT, Changes: alterUsersDiff(ddl).Changes}

	results, err := svc.PlanDeploymentDiffs(t.Context(), req, primaryPlan, productionMember("eu"), productionTargets(t, svc))
	require.NoError(t, err)
	require.Error(t, results[1].Err)
	detail, ok := MemberRefusalDetail(results[1].Err)
	require.True(t, ok)
	assert.Contains(t, detail, "Open an issue on SchemaBot saying this database has outgrown the limit.")
}

// A member whose live schema already matches the desired one has no change to
// dispatch, so its apply is settled without an apply request and the size of
// its schema files is not a reason to refuse it.
func TestPlanDeploymentDiffs_MemberWithNothingToRunIsNotMeasured(t *testing.T) {
	us := &mockTernClient{isRemote: true, planDiffResp: &ternv1.PlanDiffResponse{Engine: ternv1.Engine_ENGINE_SPIRIT}}
	svc := twoDeploymentService(t, &mockTernClient{isRemote: true}, us)
	svc.maxApplyRequestBytes = tern.ApplyDispatchReserveBytes + 1
	primaryPlan := &ternv1.PlanResponse{PlanId: "plan_eu", Engine: ternv1.Engine_ENGINE_SPIRIT, Changes: alterUsersDiff("ALTER TABLE `users` ADD COLUMN `email` varchar(255)").Changes}

	results, err := svc.PlanDeploymentDiffs(t.Context(), planDiffReq(t), primaryPlan, productionMember("eu"), productionTargets(t, svc))
	require.NoError(t, err)
	require.NoError(t, results[1].Err, "a member with nothing to run dispatches no apply request")
}

type memberPlanCaptureStore struct {
	mockPlanStore
	created []*storage.Plan
}

func (c *memberPlanCaptureStore) Create(_ context.Context, p *storage.Plan) (int64, error) {
	c.created = append(c.created, p)
	return 1, nil
}

type memberPlanCaptureStorage struct {
	mockStorage
	plans *memberPlanCaptureStore
}

func (c *memberPlanCaptureStorage) Plans() storage.PlanStore { return c.plans }

// A member is refused exactly when the plan persistMemberPlans stores for it
// would produce an apply request over the limit: one byte under the stored
// plan's request size plus the reserve refuses, the size itself does not.
func TestPlanDeploymentDiffs_MemberLimitIsTheStoredPlansRequestSize(t *testing.T) {
	const ddl = "ALTER TABLE `users` ADD COLUMN `email` varchar(255)"
	us := &mockTernClient{isRemote: true, planDiffResp: alterUsersDiff(ddl)}
	svc := twoDeploymentService(t, &mockTernClient{isRemote: true}, us)
	captured := &memberPlanCaptureStorage{plans: &memberPlanCaptureStore{}}
	svc.storage = captured
	req := planDiffReq(t)
	targets := productionTargets(t, svc)
	primaryPlan := &ternv1.PlanResponse{PlanId: "plan_eu", Engine: ternv1.Engine_ENGINE_SPIRIT, Changes: alterUsersDiff(ddl).Changes}

	diffs, err := svc.PlanDeploymentDiffs(t.Context(), req, primaryPlan, productionMember("eu"), targets)
	require.NoError(t, err)
	require.NoError(t, diffs[1].Err)
	rollup, err := RollupDeploymentDiffs(diffs, targets, PlanIndependent)
	require.NoError(t, err)
	require.NoError(t, svc.persistMemberPlans(t.Context(), req, PlanIndependent, "plan_eu", diffs, &rollup))
	require.Len(t, captured.plans.created, 1)
	stored := tern.ApplyRequestSize(captured.plans.created[0])

	for limit, wantRefused := range map[int]bool{
		stored + tern.ApplyDispatchReserveBytes - 1: true,
		stored + tern.ApplyDispatchReserveBytes:     false,
	} {
		svc.maxApplyRequestBytes = limit
		got, err := svc.PlanDeploymentDiffs(t.Context(), req, primaryPlan, productionMember("eu"), targets)
		require.NoError(t, err)
		assert.Equal(t, wantRefused, got[1].Err != nil, "limit %d, stored request %d bytes", limit, stored)
	}
}
