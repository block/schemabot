//go:build integration

package webhook

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	gh "github.com/google/go-github/v93/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
)

// The real planner verifies the PR schema. This fixture supplies a cleanup
// result for one table so these PR tests need not wait for MySQL's write quiet
// period. The engine's own integration tests exercise that period.
type hiddenTableDropFixturePlanner struct {
	tern.Client
}

func (c hiddenTableDropFixturePlanner) PlanDiff(ctx context.Context, req *ternv1.PlanRequest) (*ternv1.PlanDiffResponse, error) {
	resp, err := c.Client.PlanDiff(ctx, req)
	if err != nil || !slices.Contains(req.DropTables, "_users_old") {
		return resp, err
	}
	resp = proto.CloneOf(resp)
	resp.UnmatchedDropTables = slices.DeleteFunc(resp.UnmatchedDropTables, func(name string) bool { return name == "_users_old" })
	drop := &ternv1.TableChange{
		TableName:  "_users_old",
		Ddl:        "DROP TABLE `_users_old`",
		ChangeType: ternv1.ChangeType_CHANGE_TYPE_DROP,
		IsUnsafe:   true,
	}
	if len(resp.Changes) == 0 {
		resp.Changes = []*ternv1.SchemaChange{{Namespace: req.Database}}
	}
	resp.Changes[0].TableChanges = append(resp.Changes[0].TableChanges, drop)
	return resp, nil
}

func hiddenTableDropPRService(t *testing.T, dbName string) *api.Service {
	t.Helper()
	svc := setupE2ERolloutService(t, dbName, []deploymentSpec{{name: "eu", liveSchema: usersBaseSchema}}, api.PlanMirrored)
	client, err := svc.TernClient("eu", driftEnv)
	require.NoError(t, err)
	return api.New(svc.Storage(), svc.Config(), map[string]tern.Client{
		"eu/" + driftEnv: hiddenTableDropFixturePlanner{client},
	}, slog.Default())
}

func runHiddenDropRolloutCommand(t *testing.T, svc *api.Service, dbName, command string) *planFlowResult {
	t.Helper()
	client, mux := setupGitHubServer(t)
	result := setupFakeGitHubForPlan(t, mux, map[string]string{"users.sql": usersWithEmailSchema},
		fmt.Sprintf("database: %s\ntype: mysql", dbName), dbName)
	h := newE2EHandler(t, svc, client)
	drainWebhookWorkOnCleanup(t, h)
	response := httptest.NewRecorder()
	h.ServeHTTP(response, buildWebhookRequest(t, webhookPayloadOpts{comment: command, isPR: true}, nil))
	require.Equal(t, http.StatusOK, response.Code)
	return result
}

func TestHiddenTableDropPRApplyMatchesItsPreviewAfterDeclarativePlan(t *testing.T) {
	dbName := "webhook_hidden_drop_preview"
	svc := hiddenTableDropPRService(t, dbName)

	preview := runHiddenDropRolloutCommand(t, svc, dbName, fmt.Sprintf("schemabot plan -d %s -e %s --drop-hidden-tables _users_old", dbName, driftEnv))
	comment := awaitCommentContaining(t, preview, "DROP TABLE `_users_old`")
	assert.Contains(t, comment, "ADD COLUMN `email`")
	assert.Contains(t, comment, "--drop-hidden-tables _users_old")
	check, err := svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, driftEnv, "mysql", dbName)
	require.NoError(t, err)
	assert.Nil(t, check, "a cleanup preview does not create a required check record")
	require.Eventually(t, func() bool {
		plans, err := svc.Storage().Plans().GetByPR(t.Context(), "octocat/hello-world", 1)
		return err == nil && slices.ContainsFunc(plans, func(plan *storage.Plan) bool {
			return len(plan.HiddenTableDrops()) > 0 && plan.ShownAt != nil
		})
	}, webhookIntegrationPollDeadline, 50*time.Millisecond)

	normal := runHiddenDropRolloutCommand(t, svc, dbName, fmt.Sprintf("schemabot plan -d %s -e %s", dbName, driftEnv))
	assert.NotContains(t, awaitCommentContaining(t, normal, "ADD COLUMN `email`"), "_users_old")

	apply := runHiddenDropRolloutCommand(t, svc, dbName, fmt.Sprintf("schemabot apply -d %s -e %s --drop-hidden-tables _users_old --allow-unsafe", dbName, driftEnv))
	created := awaitRolloutApply(t, svc, dbName, apply)
	assert.True(t, created.GetOptions().HiddenTableCleanup)
	require.True(t, created.GetOptions().HiddenTableCleanupOwnsCheck)
	check = rolloutCheck(t, svc, dbName)
	require.Equal(t, created.ID, check.ApplyID)
	require.Equal(t, checkStatusInProgress, check.Status)

	noOp := *check
	noOp.HasChanges, noOp.Status, noOp.Conclusion = false, checkStatusCompleted, checkConclusionSuccess
	recovered, err := svc.Storage().Checks().RecoverApplyOwnedCheckWithNoOpPlan(t.Context(), &noOp, storage.UnorderedPlan)
	require.NoError(t, err)
	assert.False(t, recovered, "a manual no-op plan cannot release a mixed apply while it runs")

	check.BlockingReason = schemaRemovedAfterApplyBlock.blockingReason
	blocked, err := svc.Storage().Checks().BlockStaleStartedApply(t.Context(), check, "next-head")
	require.NoError(t, err)
	require.True(t, blocked)
	assert.Equal(t, checkStatusInProgress, rolloutCheck(t, svc, dbName).Status)
	requireTaskDDLByDeployment(t, svc, created, map[string][]string{
		"eu": {"ADD COLUMN `email`", "DROP TABLE `_users_old`"},
	})
}

func TestHiddenTableDropMixedApplyBlocksBeforeConfirmation(t *testing.T) {
	dbName := "webhook_mixed_drop_pending_confirmation"
	svc := hiddenTableDropPRService(t, dbName)
	require.NoError(t, svc.Storage().Checks().Upsert(t.Context(), &storage.Check{
		Repository: "octocat/hello-world", PullRequest: 1, HeadSHA: "abc123",
		Environment: driftEnv, DatabaseType: "mysql", DatabaseName: dbName,
		Status: checkStatusCompleted, Conclusion: checkConclusionSuccess,
	}))

	command := fmt.Sprintf("schemabot apply -d %s -e %s --drop-hidden-tables _users_old --allow-unsafe", dbName, driftEnv)
	result := runHiddenDropRolloutCommand(t, svc, dbName, command)
	comment := awaitCommentContaining(t, result, "Confirmation required")
	assert.Contains(t, comment, "ADD COLUMN `email`")
	requireNoApplies(t, svc, dbName)
	check := rolloutCheck(t, svc, dbName)
	assert.Equal(t, checkConclusionActionRequired, check.Conclusion)
	assert.Zero(t, check.ApplyID)
	assert.NotContains(t, check.ChangeSummary, "dropped")
}

func TestHiddenTableDropPRConfirmationReadsThePinnedList(t *testing.T) {
	dbName := "webhook_hidden_drop_confirm"
	svc := hiddenTableDropPRService(t, dbName)
	args := fmt.Sprintf("-d %s -e %s", dbName, driftEnv)

	apply := runCleanupOnlyPRCommand(t, svc, dbName, "schemabot apply "+args+" --drop-hidden-tables _users_old --allow-unsafe")
	comment := awaitCommentContaining(t, apply, "Confirmation required")
	assert.Contains(t, comment, "DROP TABLE `_users_old`")
	assert.Contains(t, comment, "schemabot apply-confirm")
	requireNoApplies(t, svc, dbName)

	normal := runCleanupOnlyPRCommand(t, svc, dbName, "schemabot plan "+args)
	assert.NotContains(t, awaitCommentContaining(t, normal, "No schema changes detected"), "_users_old")

	confirm := runCleanupOnlyPRCommand(t, svc, dbName, "schemabot apply-confirm "+args+" --allow-unsafe")
	created := awaitRolloutApply(t, svc, dbName, confirm)
	assert.False(t, created.GetOptions().HiddenTableCleanupOwnsCheck)
	plan, err := svc.Storage().Plans().GetByID(t.Context(), created.PlanID)
	require.NoError(t, err)
	require.NotNil(t, plan)
	assert.Equal(t, []string{"_users_old"}, plan.HiddenTableDrops())
}

func runCleanupOnlyPRCommand(t *testing.T, svc *api.Service, dbName, command string) *planFlowResult {
	t.Helper()
	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	client := newFakeGitHubClient(t, server.URL+"/")

	config := map[string]string{"schema/schemabot.yaml": fmt.Sprintf("database: %s\ntype: mysql\n", dbName)}
	result := setupFakeGitHubForPlanInRepository(t, mux, map[string]string{"users.sql": usersBaseSchema}, config, dbName, []*gh.CommitFile{
		{Filename: new("README.md"), Status: new("modified")},
	}, []string{"README.md"})
	result.baseHolds("schema/schemabot.yaml", "schema/"+dbName+"/users.sql")
	logger := slog.Default()
	h := NewHandler(svc, &fakeClientFactory{client: ghclient.NewInstallationClient(client, logger)}, nil, logger, WithInsecureSkipSignatureVerification())
	response := httptest.NewRecorder()
	h.ServeHTTP(response, buildWebhookRequest(t, webhookPayloadOpts{comment: command, isPR: true}, nil))
	require.Equal(t, http.StatusOK, response.Code)
	return result
}

func TestHiddenTableDropPRRefusesUnmatchedNameWithOtherDDL(t *testing.T) {
	dbName := "webhook_hidden_drop_unmatched"
	svc := hiddenTableDropPRService(t, dbName)
	args := fmt.Sprintf("-d %s -e %s --drop-hidden-tables _missing,_users_old", dbName, driftEnv)
	plan := runHiddenDropRolloutCommand(t, svc, dbName, "schemabot plan "+args)
	comment := awaitCommentContaining(t, plan, "absent across the selected scope")
	assert.Contains(t, comment, "`_missing`")
	assert.Contains(t, comment, "ADD COLUMN `email`")
	assert.NotContains(t, comment, "**To apply**")

	apply := runHiddenDropRolloutCommand(t, svc, dbName, "schemabot apply "+args+" --allow-unsafe")
	assert.Contains(t, awaitCommentContaining(t, apply, "absent across the selected scope"), "_missing")
	requireNoApplies(t, svc, dbName)
	requireNoApplyLock(t, svc, dbName)
}

func TestHiddenTableDropMixedApplyVerifiesLiveSchemaBeforePassing(t *testing.T) {
	for _, tc := range []struct {
		name, dbName, liveSchema, conclusion string
	}{
		{"matches", "webhook_mixed_drop_matches", usersWithEmailSchema, checkConclusionSuccess},
		{"has remaining schema work", "webhook_mixed_drop_pending", usersBaseSchema, checkConclusionActionRequired},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc := setupE2ERolloutService(t, tc.dbName, []deploymentSpec{{name: "eu", liveSchema: tc.liveSchema}}, api.PlanMirrored)
			client, mux := setupGitHubServer(t)
			setupFakeGitHubForPlan(t, mux, map[string]string{"users.sql": usersWithEmailSchema},
				fmt.Sprintf("database: %s\ntype: mysql", tc.dbName), tc.dbName)
			h := newE2EHandler(t, svc, client)
			drainWebhookWorkOnCleanup(t, h)

			apply := &storage.Apply{
				ApplyIdentifier: fmt.Sprintf("apply_mixed_drop_%d", time.Now().UnixNano()),
				Database:        tc.dbName, DatabaseType: "mysql", Engine: "spirit", Environment: driftEnv,
				Repository: "octocat/hello-world", PullRequest: 1, InstallationID: 12345,
				State: state.Apply.Completed, CheckClaimHeadSHA: "abc123",
				Options: storage.MarshalApplyOptions(storage.ApplyOptions{
					HiddenTableCleanup: true, HiddenTableCleanupOwnsCheck: true,
				}),
			}
			groups := []*storage.ApplyOperationWithTasks{{
				Operation: &storage.ApplyOperation{Deployment: "eu", State: state.ApplyOperation.Completed},
			}}
			id, err := svc.Storage().Applies().CreateWithGroupedOperations(t.Context(), apply, groups)
			require.NoError(t, err)
			apply.ID = id

			updated, err := h.updateCheckRecordForApplyResult(t.Context(), apply.Repository, apply.PullRequest, apply)
			require.NoError(t, err)
			require.False(t, updated, "completion alone cannot publish a passing check")
			require.NoError(t, h.publishOriginatingApplyOutcome(t.Context(), &storage.MergeGateRequest{
				ApplyID: apply.ID, ApplyIdentifier: apply.ApplyIdentifier,
				Environment: apply.Environment, DatabaseType: apply.DatabaseType, DatabaseName: apply.Database,
				Repository: apply.Repository, ChangeKey: "1",
			}))

			check := rolloutCheck(t, svc, tc.dbName)
			assert.Equal(t, checkStatusCompleted, check.Status)
			assert.Equal(t, tc.conclusion, check.Conclusion)
		})
	}
}

func TestHiddenTableDropManualPlanRecoversCompletedMixedApply(t *testing.T) {
	dbName := "webhook_mixed_drop_manual_recovery"
	svc := setupE2ERolloutService(t, dbName, []deploymentSpec{{name: "eu", liveSchema: usersWithEmailSchema}}, api.PlanMirrored)
	store := svc.Storage()
	apply := &storage.Apply{
		ApplyIdentifier: "apply_mixed_drop_manual_recovery",
		Database:        dbName, DatabaseType: "mysql", Engine: "spirit", Environment: driftEnv,
		Repository: "octocat/hello-world", PullRequest: 1,
		State: state.Apply.Completed, CheckClaimHeadSHA: "abc123",
		Options: storage.MarshalApplyOptions(storage.ApplyOptions{
			HiddenTableCleanup: true, HiddenTableCleanupOwnsCheck: true,
		}),
	}
	id, err := store.Applies().CreateWithGroupedOperations(t.Context(), apply, []*storage.ApplyOperationWithTasks{{
		Operation: &storage.ApplyOperation{Deployment: "eu", State: state.ApplyOperation.Completed},
	}})
	require.NoError(t, err)
	request := &storage.MergeGateRequest{
		ApplyID: id, ApplyIdentifier: apply.ApplyIdentifier, Repository: apply.Repository, ChangeKey: "1",
		Environment: apply.Environment, DatabaseType: apply.DatabaseType, DatabaseName: apply.Database,
	}
	recorded, err := store.MergeGateRequests().Record(t.Context(), request)
	require.NoError(t, err)
	require.True(t, recorded)

	passing := *rolloutCheck(t, svc, dbName)
	passing.HasChanges, passing.Status, passing.Conclusion = false, checkStatusCompleted, checkConclusionSuccess
	for _, planOrder := range []storage.PlanOrder{storage.UnorderedPlan, storage.OrderedPlan(request.ID - 1)} {
		recovered, err := store.Checks().RecoverApplyOwnedCheckWithNoOpPlan(t.Context(), &passing, planOrder)
		require.NoError(t, err)
		assert.False(t, recovered, "a plan without evidence of completion must not settle the check")
	}

	plan := runHiddenDropRolloutCommand(t, svc, dbName, fmt.Sprintf("schemabot plan -d %s -e %s", dbName, driftEnv))
	awaitCommentContaining(t, plan, "No schema changes detected")
	check := rolloutCheck(t, svc, dbName)
	assert.Equal(t, checkConclusionSuccess, check.Conclusion)
	assert.Zero(t, check.ApplyID)
	assert.Equal(t, request.ID, check.PlannedThroughRequestID)
}
