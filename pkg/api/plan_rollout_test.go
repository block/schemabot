package api

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	grpccodes "google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/presentation"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
)

// reviewedPlanStore holds the primary plan of testapp/production the way its
// planner stored it for the eu target named, so the rollout can pair each
// member with the plan an apply of it would run.
func reviewedPlanStore(t *testing.T, reviewed *ternv1.PlanResponse, target string) *recordingPlanStore {
	t.Helper()
	namespaces, err := protoChangesToNamespaces(reviewed.Changes, nil)
	require.NoError(t, err)
	return &recordingPlanStore{mockPlanLookupStore: mockPlanLookupStore{plan: &storage.Plan{
		PlanIdentifier: reviewed.PlanId,
		Database:       "testapp",
		DatabaseType:   storage.DatabaseTypeMySQL,
		Environment:    "production",
		Deployment:     "eu",
		Target:         target,
		Namespaces:     namespaces,
	}}}
}

// A plan requested through the API for an environment whose targets each hold
// their own schema says what an apply would run on every target, one group per
// distinct plan with the primary's first, and stores the plan each non-primary
// target runs so an apply created from the response has one for every member.
func TestPlanRollout_IndependentTargetsGroupByPlan(t *testing.T) {
	reviewed := reviewedUsersPlan("ALTER TABLE `users` ADD COLUMN `email` varchar(255)")
	plans := reviewedPlanStore(t, reviewed, "testapp-001")
	svc := multiTargetService(t, &mockTernClient{planDiffResp: alterUsersDiff("ALTER TABLE `users` ADD COLUMN `phone` varchar(32)")}, plans)

	rollout, err := svc.planRollout(t.Context(), planDiffReq(t), reviewed,
		&apitypes.PlanResponse{Deployment: "eu", Target: "testapp-001"})
	require.NoError(t, err)
	require.NotNil(t, rollout)

	assert.Equal(t, 2, rollout.Members)
	assert.True(t, rollout.Independent)
	assert.Empty(t, rollout.Attention)
	assert.Empty(t, rollout.Refused, "a rollout-wide apply runs each target's own safe ALTER")
	require.Len(t, rollout.Groups, 2, "the two targets plan different DDL")

	primary := rollout.Groups[0]
	assert.True(t, primary.Primary)
	assert.Equal(t, []string{"eu/testapp-001"}, primary.Members)
	require.Len(t, primary.Changes, 1)
	require.Len(t, primary.Changes[0].TableChanges, 1)
	assert.Equal(t, "users", primary.Changes[0].TableChanges[0].TableName)
	assert.Contains(t, primary.Changes[0].TableChanges[0].DDL, "ADD COLUMN `email`")

	other := rollout.Groups[1]
	assert.False(t, other.Primary)
	assert.Equal(t, []string{"eu/testapp-002"}, other.Members)
	require.Len(t, other.Changes, 1)
	require.Len(t, other.Changes[0].TableChanges, 1)
	assert.Contains(t, other.Changes[0].TableChanges[0].DDL, "ADD COLUMN `phone`")

	require.Len(t, plans.created, 1, "the non-primary target's plan is stored for the apply")
	assert.Equal(t, "testapp-002", plans.created[0].Target)
	assert.Equal(t, reviewed.PlanId, plans.created[0].PrimaryPlanIdentifier)
}

// Targets that would run the same work share one group.
func TestPlanRollout_MatchingTargetsShareAGroup(t *testing.T) {
	ddl := "ALTER TABLE `users` ADD COLUMN `email` varchar(255)"
	svc := multiTargetService(t, &mockTernClient{planDiffResp: alterUsersDiff(ddl)}, reviewedPlanStore(t, reviewedUsersPlan(ddl), "testapp-001"))

	rollout, err := svc.planRollout(t.Context(), planDiffReq(t), reviewedUsersPlan(ddl),
		&apitypes.PlanResponse{Deployment: "eu", Target: "testapp-001"})
	require.NoError(t, err)
	require.NotNil(t, rollout)
	require.Len(t, rollout.Groups, 1)
	assert.True(t, rollout.Groups[0].Primary)
	assert.Equal(t, []string{"eu/testapp-001", "eu/testapp-002"}, rollout.Groups[0].Members)
}

// Targets that plan the same DDL but run it under different execution verdicts
// are separate groups: the direct execution policy judges each target's own
// table, and a group's changes carry one verdict for every member it names, so
// a target whose change runs as write-blocking native DDL is never shown under
// a target whose change runs through the engine.
func TestPlanRollout_SameDDLUnderDifferentExecutionModesSplitsGroups(t *testing.T) {
	ddl := "ALTER TABLE `users` ADD COLUMN `email` varchar(255)"
	direct := alterUsersDiff(ddl)
	direct.Changes[0].TableChanges[0].ExecutionMode = "direct"
	direct.Changes[0].TableChanges[0].ModeReason = "table is 12 MiB, within the direct execution bound"
	svc := multiTargetService(t, &mockTernClient{planDiffResp: direct}, reviewedPlanStore(t, reviewedUsersPlan(ddl), "testapp-001"))

	rollout, err := svc.planRollout(t.Context(), planDiffReq(t), reviewedUsersPlan(ddl),
		&apitypes.PlanResponse{Deployment: "eu", Target: "testapp-001"})
	require.NoError(t, err)
	require.NotNil(t, rollout)
	require.Len(t, rollout.Groups, 2, "the same DDL under different verdicts is two groups")

	assert.Equal(t, []string{"eu/testapp-001"}, rollout.Groups[0].Members)
	require.Len(t, rollout.Groups[0].Changes, 1)
	require.Len(t, rollout.Groups[0].Changes[0].TableChanges, 1)
	assert.Empty(t, rollout.Groups[0].Changes[0].TableChanges[0].ExecutionMode)

	assert.Equal(t, []string{"eu/testapp-002"}, rollout.Groups[1].Members)
	require.Len(t, rollout.Groups[1].Changes, 1)
	require.Len(t, rollout.Groups[1].Changes[0].TableChanges, 1)
	tc := rollout.Groups[1].Changes[0].TableChanges[0]
	assert.Equal(t, "direct", tc.ExecutionMode)
	assert.Equal(t, "table is 12 MiB, within the direct execution bound", tc.ModeReason)

	// Only a pull request comment discloses testapp-002's direct change under
	// it, so a rollout-wide apply through the API refuses it, and the rollout
	// names the target selector that applies testapp-002 on its own.
	require.Len(t, rollout.Refused, 1)
	assert.Equal(t, &apitypes.PlanMemberRefusalResponse{
		Member: "eu/testapp-002",
		Target: "testapp-002",
		Reason: apitypes.PlanMemberNeedsTarget,
		Detail: `runs table "users" as direct-execution DDL, which a rollout-wide apply runs only from the pull request comment that discloses it under this target`,
	}, rollout.Refused[0])
}

// Each target proves a change catalog-only against its own catalog, so targets
// that run the same DDL can differ in which statements carry the label. A
// group's changes carry its first member's labels, so testapp-002's proven
// change is its own group rather than shown under testapp-001's.
func TestPlanRollout_SameDDLUnderDifferentCatalogOnlyLabelsSplitsGroups(t *testing.T) {
	ddl := "ALTER TABLE `users` ADD COLUMN `email` varchar(255)"
	proven := alterUsersDiff(ddl)
	proven.Changes[0].TableChanges[0].CatalogOnly = true
	svc := multiTargetService(t, &mockTernClient{planDiffResp: proven}, reviewedPlanStore(t, reviewedUsersPlan(ddl), "testapp-001"))

	rollout, err := svc.planRollout(t.Context(), planDiffReq(t), reviewedUsersPlan(ddl),
		&apitypes.PlanResponse{Deployment: "eu", Target: "testapp-001"})
	require.NoError(t, err)
	require.NotNil(t, rollout)
	require.Len(t, rollout.Groups, 2, "the same DDL under different catalog-only labels is two groups")

	assert.Equal(t, []string{"eu/testapp-001"}, rollout.Groups[0].Members)
	require.Len(t, rollout.Groups[0].Changes, 1)
	require.Len(t, rollout.Groups[0].Changes[0].TableChanges, 1)
	assert.False(t, rollout.Groups[0].Changes[0].TableChanges[0].LabeledCatalogOnly())

	assert.Equal(t, []string{"eu/testapp-002"}, rollout.Groups[1].Members)
	require.Len(t, rollout.Groups[1].Changes, 1)
	require.Len(t, rollout.Groups[1].Changes[0].TableChanges, 1)
	assert.True(t, rollout.Groups[1].Changes[0].TableChanges[0].LabeledCatalogOnly())
}

// Targets that run the same DDL directly are still separate groups when the
// reasons for their verdicts differ: the reason carries the target's own table
// size, and a group's changes carry one reason for every member it names. So
// testapp-001's 12 MiB table and testapp-002's 40 MiB one are each shown with
// their own size rather than both under the primary's.
func TestPlanRollout_SameDirectDDLUnderDifferentReasonsSplitsGroups(t *testing.T) {
	ddl := "ALTER TABLE `users` ADD COLUMN `email` varchar(255)"
	const primaryReason = "table is 12 MiB, within the direct execution bound"
	const memberReason = "table is 40 MiB, within the direct execution bound"
	reviewed := reviewedUsersPlan(ddl)
	reviewed.Changes[0].TableChanges[0].ExecutionMode = "direct"
	reviewed.Changes[0].TableChanges[0].ModeReason = primaryReason
	member := alterUsersDiff(ddl)
	member.Changes[0].TableChanges[0].ExecutionMode = "direct"
	member.Changes[0].TableChanges[0].ModeReason = memberReason
	svc := multiTargetService(t, &mockTernClient{planDiffResp: member}, reviewedPlanStore(t, reviewed, "testapp-001"))

	rollout, err := svc.planRollout(t.Context(), planDiffReq(t), reviewed,
		&apitypes.PlanResponse{Deployment: "eu", Target: "testapp-001"})
	require.NoError(t, err)
	require.NotNil(t, rollout)
	require.Len(t, rollout.Groups, 2, "the same direct DDL under different reasons is two groups")

	for i, want := range []struct {
		member string
		reason string
	}{{"eu/testapp-001", primaryReason}, {"eu/testapp-002", memberReason}} {
		group := rollout.Groups[i]
		assert.Equal(t, []string{want.member}, group.Members)
		require.Len(t, group.Changes, 1)
		require.Len(t, group.Changes[0].TableChanges, 1)
		assert.Equal(t, "direct", group.Changes[0].TableChanges[0].ExecutionMode)
		assert.Equal(t, want.reason, group.Changes[0].TableChanges[0].ModeReason, "%s is shown with its own reason", want.member)
	}
}

// Every target is planned with the same drop_tables list, so the rollout
// reports an entry as naming no table only when no target, the primary
// included, has the table. Here the primary has neither listed table, and the
// other target still has legacy_orders: only legacy_jobs is reported. Beside a
// target that could not be planned nothing is reported, since what that
// target holds is unknown.
func TestPlanRollout_UnmatchedDropTablesListsOnlyEntriesNoTargetMatched(t *testing.T) {
	ddl := "ALTER TABLE `users` ADD COLUMN `email` varchar(255)"
	reviewed := func() *ternv1.PlanResponse {
		plan := reviewedUsersPlan(ddl)
		plan.UnmatchedDropTables = []string{"legacy_orders", "legacy_jobs"}
		return plan
	}
	memberDiff := alterUsersDiff(ddl)
	memberDiff.UnmatchedDropTables = []string{"legacy_jobs"}

	cases := map[string]struct {
		client *mockTernClient
		want   []string
	}{
		"other target has one table": {client: &mockTernClient{planDiffResp: memberDiff}, want: []string{"legacy_jobs"}},
		"other target not planned":   {client: &mockTernClient{planDiffErr: errors.New("dial target")}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			svc := multiTargetService(t, tc.client, reviewedPlanStore(t, reviewed(), "testapp-001"))

			rollout, err := svc.planRollout(t.Context(), planDiffReq(t), reviewed(),
				&apitypes.PlanResponse{Deployment: "eu", Target: "testapp-001"})
			require.NoError(t, err)
			require.NotNil(t, rollout)
			assert.Equal(t, tc.want, rollout.UnmatchedDropTables)
		})
	}
}

// The rollout lists a namespace ignore_namespaces kept out on any target,
// primary included, so an entry for a namespace retired only on another
// target is not reported as excluding nothing. A target that could not be
// planned adds nothing, since what it holds is unknown.
func TestPlanRollout_IgnoredManagedNamespacesListsEveryTargets(t *testing.T) {
	ddl := "ALTER TABLE `users` ADD COLUMN `email` varchar(255)"
	reviewed := func() *ternv1.PlanResponse {
		plan := reviewedUsersPlan(ddl)
		plan.IgnoredManagedNamespaces = []string{"ns85"}
		return plan
	}
	memberDiff := alterUsersDiff(ddl)
	memberDiff.IgnoredManagedNamespaces = []string{"ns58"}

	cases := map[string]struct {
		client *mockTernClient
		want   []string
	}{
		"other target retired another namespace": {client: &mockTernClient{planDiffResp: memberDiff}, want: []string{"ns58", "ns85"}},
		"other target not planned":               {client: &mockTernClient{planDiffErr: errors.New("dial target")}, want: []string{"ns85"}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			svc := multiTargetService(t, tc.client, reviewedPlanStore(t, reviewed(), "testapp-001"))

			rollout, err := svc.planRollout(t.Context(), planDiffReq(t), reviewed(),
				&apitypes.PlanResponse{Deployment: "eu", Target: "testapp-001"})
			require.NoError(t, err)
			require.NotNil(t, rollout)
			assert.Equal(t, tc.want, rollout.IgnoredManagedNamespaces)
		})
	}
}

// A target that could not be planned joins no group: it is listed for
// attention with a fixed detail, because the raw error can carry hostnames and
// dial failures that do not belong in a response.
func TestPlanRollout_UnplannedTargetNeedsAttention(t *testing.T) {
	svc := multiTargetService(t, &mockTernClient{planDiffErr: errors.New("dial tcp 10.0.0.7:3306: connection refused")}, &recordingPlanStore{})

	rollout, err := svc.planRollout(t.Context(), planDiffReq(t), reviewedUsersPlan("ALTER TABLE `users` ADD COLUMN `email` varchar(255)"),
		&apitypes.PlanResponse{Deployment: "eu", Target: "testapp-001"})
	require.NoError(t, err)
	require.NotNil(t, rollout)
	require.Len(t, rollout.Groups, 1)
	assert.Equal(t, []string{"eu/testapp-001"}, rollout.Groups[0].Members)
	require.Len(t, rollout.Attention, 1)
	assert.Equal(t, "eu/testapp-002", rollout.Attention[0].Member)
	assert.Equal(t, apitypes.PlanMemberUnplanned, rollout.Attention[0].Reason)
	assert.Equal(t, unplannedMemberDetail, rollout.Attention[0].Detail)
	assert.NotContains(t, rollout.Attention[0].Detail, "10.0.0.7")
}

// A target the engine refused for the declared schema is listed for attention
// with the refusal's own text, since that text says what to change; a fixed
// "see server logs" line would send the operator to logs they may not read.
func TestPlanRollout_RefusedTargetNeedsAttentionWithTheRefusal(t *testing.T) {
	refusal := `column "code" collation change is not supported; declare the column's current collation`
	svc := multiTargetService(t, &mockTernClient{planDiffErr: grpcstatus.Error(grpccodes.FailedPrecondition, refusal)}, &recordingPlanStore{})

	rollout, err := svc.planRollout(t.Context(), planDiffReq(t), reviewedUsersPlan("ALTER TABLE `users` ADD COLUMN `email` varchar(255)"),
		&apitypes.PlanResponse{Deployment: "eu", Target: "testapp-001"})
	require.NoError(t, err)
	require.NotNil(t, rollout)
	require.Len(t, rollout.Attention, 1)
	assert.Equal(t, "eu/testapp-002", rollout.Attention[0].Member)
	assert.Equal(t, apitypes.PlanMemberUnplanned, rollout.Attention[0].Reason)
	assert.Equal(t, "refused: "+refusal, rollout.Attention[0].Detail)
}

// A remote member's refusal reaches the rollup wrapped in the context its
// caller added, which can name the address the member was dialed at. The
// attention detail carries the refusal's own text, which says what to change,
// and none of the wrap. A member that failed for any other reason, such as an
// internal error on its data plane, keeps the fixed detail.
func TestPlanRollout_RemoteMemberRefusalDetailLeavesTheWrapOut(t *testing.T) {
	const refusal = `drop_tables entry "orders_old" is also declared by a schema file in namespace "orders". Remove the entry or the schema file`
	tests := []struct {
		name       string
		err        error
		wantDetail string
	}{
		{
			name:       "refused",
			err:        fmt.Errorf("plan member eu: dial tcp 10.0.0.5:9090: %w", grpcstatus.Error(grpccodes.FailedPrecondition, refusal)),
			wantDetail: "refused: " + refusal,
		},
		{
			name:       "internal",
			err:        fmt.Errorf("plan member eu: dial tcp 10.0.0.5:9090: %w", grpcstatus.Error(grpccodes.Internal, "storage unavailable")),
			wantDetail: unplannedMemberDetail,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			svc := multiTargetService(t, &mockTernClient{planDiffErr: tt.err}, &recordingPlanStore{})

			rollout, err := svc.planRollout(t.Context(), planDiffReq(t), reviewedUsersPlan("ALTER TABLE `users` ADD COLUMN `email` varchar(255)"),
				&apitypes.PlanResponse{Deployment: "eu", Target: "testapp-001"})
			require.NoError(t, err)
			require.NotNil(t, rollout)
			require.Len(t, rollout.Attention, 1)
			assert.Equal(t, "eu/testapp-002", rollout.Attention[0].Member)
			assert.Equal(t, apitypes.PlanMemberUnplanned, rollout.Attention[0].Reason)
			assert.Equal(t, tt.wantDetail, rollout.Attention[0].Detail)
			assert.NotContains(t, rollout.Attention[0].Detail, "10.0.0.5")
			assert.NotContains(t, rollout.Attention[0].Detail, "rpc error")
		})
	}
}

// Deployments that mirror the primary run its plan, so one whose live schema
// would plan something else is listed for attention rather than grouped: the
// primary's plan does not describe it.
func TestPlanRollout_DivergedMirroredDeploymentNeedsAttention(t *testing.T) {
	svc := mirroredService(t, &mockTernClient{},
		&mockTernClient{planDiffResp: alterUsersDiff("ALTER TABLE `users` ADD COLUMN `phone` varchar(32)")}, &recordingPlanStore{})

	rollout, err := svc.planRollout(t.Context(), planDiffReq(t), reviewedUsersPlan("ALTER TABLE `users` ADD COLUMN `email` varchar(255)"),
		&apitypes.PlanResponse{Deployment: "eu", Target: "testapp"})
	require.NoError(t, err)
	require.NotNil(t, rollout)
	assert.False(t, rollout.Independent)
	require.Len(t, rollout.Groups, 1)
	assert.Equal(t, []string{"eu"}, rollout.Groups[0].Members)
	require.Len(t, rollout.Attention, 1)
	assert.Equal(t, "us", rollout.Attention[0].Member)
	assert.Equal(t, apitypes.PlanMemberDiverged, rollout.Attention[0].Reason)
}

// recordLogs points the service's logger at a buffer, so a test can read what
// an operator would see in the server logs.
func recordLogs(svc *Service) *bytes.Buffer {
	var logs bytes.Buffer
	svc.logger = slog.New(slog.NewTextHandler(&logs, nil))
	return &logs
}

// After an apply narrowed to the primary eu lands, eu is at the desired schema
// while us, which mirrors it, still lacks the email column. us diverges from
// the primary, and a rollout-wide apply is refused while it does, so planning
// again alone never changes the answer: its detail names the narrowed apply
// that brings it in line, with the selector --target accepts for it. The
// server log names what us would run that the primary does not, and says
// that the refusal is the CLI's, since the server pairs a mirrored member
// with the primary's plan.
func TestPlanRollout_MirroredMemberBehindAConvergedPrimaryNamesTheNarrowedApply(t *testing.T) {
	svc := mirroredService(t, &mockTernClient{},
		&mockTernClient{planDiffResp: alterUsersDiff("ALTER TABLE `users` ADD COLUMN `email` varchar(255)")}, &recordingPlanStore{})
	logs := recordLogs(svc)
	converged := &ternv1.PlanResponse{PlanId: "plan_eu", Engine: ternv1.Engine_ENGINE_SPIRIT}

	rollout, err := svc.planRollout(t.Context(), planDiffReq(t), converged,
		&apitypes.PlanResponse{Deployment: "eu", Target: "testapp"})
	require.NoError(t, err)
	require.NotNil(t, rollout)
	require.Len(t, rollout.Attention, 1)
	assert.Equal(t, "us", rollout.Attention[0].Member)
	assert.Equal(t, apitypes.PlanMemberDiverged, rollout.Attention[0].Reason)
	assert.Contains(t, rollout.Attention[0].Detail, "Apply each target on its own with --target until they match (this one is --target us/testapp)")

	out := logs.String()
	assert.Contains(t, out, `msg="rollout member diverged from the primary it mirrors; the plan lists it as needing attention, and the CLI refuses a rollout-wide apply until it matches"`)
	assert.Contains(t, out, "deployment=us")
	assert.Contains(t, out, "testapp.users")
}

// What becomes of a rollout-wide apply beside a member that could not be
// planned depends on how the environment plans its members, and the warning
// says which: a target planned against its own schema has no stored plan, so
// apply creation refuses the apply; a mirrored deployment would be paired with
// the primary's plan, so the CLI refuses it on the attention entry.
func TestPlanRollout_UnplannedMemberLogSaysWhoRefusesTheApply(t *testing.T) {
	dialErr := errors.New("dial tcp 10.0.0.7:3306: connection refused")
	reviewed := reviewedUsersPlan("ALTER TABLE `users` ADD COLUMN `email` varchar(255)")

	independent := multiTargetService(t, &mockTernClient{planDiffErr: dialErr}, &recordingPlanStore{})
	independentLogs := recordLogs(independent)
	_, err := independent.planRollout(t.Context(), planDiffReq(t), reviewed, &apitypes.PlanResponse{Deployment: "eu", Target: "testapp-001"})
	require.NoError(t, err)
	assert.Contains(t, independentLogs.String(), `msg="rollout member could not be planned; apply creation refuses a rollout-wide apply of this plan, which stores no plan for it"`)

	mirrored := mirroredService(t, &mockTernClient{}, &mockTernClient{planDiffErr: dialErr}, &recordingPlanStore{})
	mirroredLogs := recordLogs(mirrored)
	_, err = mirrored.planRollout(t.Context(), planDiffReq(t), reviewed, &apitypes.PlanResponse{Deployment: "eu", Target: "testapp"})
	require.NoError(t, err)
	assert.Contains(t, mirroredLogs.String(), `msg="rollout member could not be planned; the plan lists it as needing attention, and the CLI refuses a rollout-wide apply until it is planned"`)
}

// The primary plan that reported errors already fails the plan, so no other
// member is planned beside it. The rollout still says so, listing each other
// member as not planned, so an operator reading the primary's errors can tell
// the other targets were never looked at rather than found fine.
func TestPlanRollout_ListsTheOtherMembersAsNotPlannedBesideAPrimaryPlanWithErrors(t *testing.T) {
	client := &mockTernClient{planDiffResp: alterUsersDiff("ALTER TABLE `users` ADD COLUMN `phone` varchar(32)")}
	svc := multiTargetService(t, client, &recordingPlanStore{})
	reviewed := reviewedUsersPlan("ALTER TABLE `users` ADD COLUMN `email` varchar(255)")
	reviewed.Errors = []string{"users.sql: syntax error"}

	rollout, err := svc.planRollout(t.Context(), planDiffReq(t), reviewed,
		&apitypes.PlanResponse{Deployment: "eu", Target: "testapp-001"})
	require.NoError(t, err)
	assert.Nil(t, client.planDiffReq, "no member is diffed beside a failed primary plan")
	require.NotNil(t, rollout, "the rollout says the other members were not planned")
	assert.Equal(t, 2, rollout.Members)
	assert.True(t, rollout.Independent)
	assert.Empty(t, rollout.Groups, "no member ran a plan to group")
	assert.Empty(t, rollout.Refused)
	assert.Equal(t, []*apitypes.PlanMemberAttentionResponse{{
		Member: "eu/testapp-002", Reason: apitypes.PlanMemberUnplanned,
		Detail: "not planned, because the primary's plan reported errors. Fix them, then plan again",
	}}, rollout.Attention)
}

// Once every member is planned, the plan reads its stored rows back to list
// what a rollout-wide apply refuses. A failure there fails the plan rather
// than returning an empty refusal list, and its error says that planning
// succeeded and the read-back is what failed.
func TestPlanRollout_RefusalCheckFailureFailsThePlanAndSaysWhatFailed(t *testing.T) {
	svc := multiTargetService(t, &mockTernClient{planDiffResp: alterUsersDiff("ALTER TABLE `users` ADD COLUMN `phone` varchar(32)")}, &recordingPlanStore{})

	_, err := svc.planRollout(t.Context(), planDiffReq(t), reviewedUsersPlan("ALTER TABLE `users` ADD COLUMN `email` varchar(255)"),
		&apitypes.PlanResponse{Deployment: "eu", Target: "testapp-001"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "every rollout member of plan plan_eu was planned, but the members a rollout-wide apply of it refuses could not be listed")
	assert.Contains(t, err.Error(), "plan plan_eu was stored, but no row carries its identifier")
}

// Each target planned against its own live schema raises its own advisory
// findings. The rollout lists every finding once: one both targets raised
// names no targets, one only the second raised names it, and error-severity
// findings, which are reported among the plan's errors, are left out.
func TestPlanRollout_IndependentTargetsMergeTheirLint(t *testing.T) {
	ddl := "ALTER TABLE `users` ADD COLUMN `email` varchar(255)"
	shared := &ternv1.LintViolation{Table: "users", Message: "Column `email` has no index", Linter: "missing_index", Severity: "warning", Suggestion: "Add an index on users.email"}
	reviewed := reviewedUsersPlan(ddl)
	reviewed.LintViolations = []*ternv1.LintViolation{shared}
	member := alterUsersDiff(ddl)
	member.LintViolations = []*ternv1.LintViolation{
		{Table: "accounts", Message: "Column `note` uses collation `utf8mb4_general_ci`", Linter: "type_pedantic", Severity: "warning"},
		shared,
		{Table: "users", Message: "Dropping a column loses data", Linter: "unsafe", Severity: "error"},
	}
	svc := multiTargetService(t, &mockTernClient{planDiffResp: member}, reviewedPlanStore(t, reviewed, "testapp-001"))

	rollout, err := svc.planRollout(t.Context(), planDiffReq(t), reviewed,
		&apitypes.PlanResponse{Deployment: "eu", Target: "testapp-001"})
	require.NoError(t, err)
	require.NotNil(t, rollout)
	require.True(t, rollout.Independent)

	assert.Equal(t, []*apitypes.LintViolationResponse{
		{Table: "accounts", Message: "Column `note` uses collation `utf8mb4_general_ci`", Linter: "type_pedantic", Severity: "warning", Targets: []string{"eu/testapp-002"}},
		{Table: "users", Message: "Column `email` has no index", Linter: "missing_index", Severity: "warning", Suggestion: "Add an index on users.email"},
	}, rollout.LintResults)
}

// Two targets are already at the desired schema, and only the second holds an
// invalid index no schema file declares. Every target's plan checks its live
// schema for one, with work or without, so the CLI names the second target as
// the PR comment does. A finding about a planned change on a rollout where
// only one target has work is checked against that target alone.
func TestRolloutLintMergeNamesTheTargetsWhoseLiveSchemaRaisedAFinding(t *testing.T) {
	invalid := &ternv1.LintViolation{Table: "events", Message: "Invalid index `public.events_name_key` is not in any schema file, so this plan leaves it in place.",
		Linter: presentation.LinterInvalidIndexUndeclared, Severity: "warning", Namespace: "public"}
	var unchanged rolloutLintMerge
	unchanged.add("eu/app-001", DeploymentRollupEntry{}, DeploymentRollupEntry{})
	invalidOnly := DeploymentRollupEntry{LintViolations: []*ternv1.LintViolation{invalid}}
	unchanged.add("eu/app-002", invalidOnly, invalidOnly)

	results := unchanged.results()
	require.Len(t, results, 1)
	assert.Equal(t, []string{"eu/app-002"}, results[0].Targets, "only the target whose live schema holds the index raised it")

	withWork := tern.ChangeSet{Changes: []*ternv1.SchemaChange{{Namespace: "public", TableChanges: []*ternv1.TableChange{{TableName: "users", Ddl: "ALTER TABLE users ADD COLUMN email text"}}}}}
	planned := &ternv1.LintViolation{Table: "users", Message: "Column `email` has no index", Linter: "missing_index", Severity: "warning", Namespace: "public"}
	var mixed rolloutLintMerge
	both := DeploymentRollupEntry{ChangeSet: withWork, LintViolations: []*ternv1.LintViolation{planned, invalid}}
	mixed.add("eu/app-001", both, both)
	mixed.add("eu/app-002", DeploymentRollupEntry{}, DeploymentRollupEntry{})

	results = mixed.results()
	require.Len(t, results, 2)
	assert.Equal(t, invalid.GetMessage(), results[0].Message)
	assert.Equal(t, []string{"eu/app-001"}, results[0].Targets, "a target with no work still checks its live schema, so the index is the first target's alone")
	assert.Equal(t, planned.GetMessage(), results[1].Message)
	assert.Empty(t, results[1].Targets, "the only target with work raised the finding about its change")
}

// Two targets raise the same finding, each in a schema of its own, so the
// merged finding names both schemas and both targets without saying which
// target raised it where. Only a target that raised findings in two schemas
// sets the flag that tells each finding's line to name its schemas.
func TestRolloutLintMergeReportsATargetThatRaisedFindingsInTwoNamespaces(t *testing.T) {
	inSchema := func(namespace, table string) *ternv1.LintViolation {
		return &ternv1.LintViolation{Table: table, Message: "Column `user_agent` uses utf8mb3", Linter: "type_pedantic", Severity: "warning", Namespace: namespace}
	}
	raised := func(findings ...*ternv1.LintViolation) DeploymentRollupEntry {
		return DeploymentRollupEntry{LintViolations: findings}
	}

	var apart rolloutLintMerge
	apart.add("eu/app-001", raised(inSchema("ledger_a", "audit")), raised(inSchema("ledger_a", "audit")))
	apart.add("eu/app-002", raised(inSchema("ledger_b", "audit")), raised(inSchema("ledger_b", "audit")))
	results := apart.results()
	require.Len(t, results, 1)
	assert.Equal(t, []string{"ledger_a", "ledger_b"}, results[0].Namespaces)
	assert.False(t, apart.oneMemberRaisedSeveralNamespaces(), "each target raised its finding in one schema")

	var together rolloutLintMerge
	both := raised(inSchema("ledger_a", "audit"), inSchema("ledger_b", "events"))
	together.add("eu/app-001", both, both)
	together.add("eu/app-002", both, both)
	assert.True(t, together.oneMemberRaisedSeveralNamespaces(), "each target raised findings in two schemas")
}
