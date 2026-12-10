//go:build integration

package webhook

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"testing"
	"time"

	gh "github.com/google/go-github/v86/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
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

func TestHiddenTableDropPRApplyMatchesItsPreviewAfterDeclarativePlan(t *testing.T) {
	dbName := "webhook_hidden_drop_preview"
	svc := hiddenTableDropPRService(t, dbName)

	preview := runRolloutCommand(t, svc, dbName, fmt.Sprintf("schemabot plan -d %s -e %s --drop-hidden-tables _users_old", dbName, driftEnv))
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

	normal := runRolloutCommand(t, svc, dbName, fmt.Sprintf("schemabot plan -d %s -e %s", dbName, driftEnv))
	assert.NotContains(t, awaitCommentContaining(t, normal, "ADD COLUMN `email`"), "_users_old")

	apply := runRolloutCommand(t, svc, dbName, fmt.Sprintf("schemabot apply -d %s -e %s --drop-hidden-tables _users_old --allow-unsafe", dbName, driftEnv))
	created := awaitRolloutApply(t, svc, dbName, apply)
	assert.True(t, created.GetOptions().HiddenTableCleanup)
	assert.Equal(t, "action_required", rolloutCheck(t, svc, dbName).Conclusion,
		"the queued cleanup does not claim the declarative check")
	requireTaskDDLByDeployment(t, svc, created, map[string][]string{
		"eu": {"ADD COLUMN `email`", "DROP TABLE `_users_old`"},
	})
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
	client := gh.NewClient(nil)
	baseURL, err := url.Parse(server.URL + "/")
	require.NoError(t, err)
	client.BaseURL = baseURL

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
	plan := runRolloutCommand(t, svc, dbName, "schemabot plan "+args)
	comment := awaitCommentContaining(t, plan, "absent across the selected scope")
	assert.Contains(t, comment, "`_missing`")
	assert.Contains(t, comment, "ADD COLUMN `email`")
	assert.NotContains(t, comment, "**To apply**")

	apply := runRolloutCommand(t, svc, dbName, "schemabot apply "+args+" --allow-unsafe")
	assert.Contains(t, awaitCommentContaining(t, apply, "absent across the selected scope"), "_missing")
	requireNoApplies(t, svc, dbName)
	requireNoApplyLock(t, svc, dbName)
}
