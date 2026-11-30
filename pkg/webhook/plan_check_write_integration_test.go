//go:build integration

package webhook

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	gh "github.com/google/go-github/v86/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// A plan result that lands while an apply runs on the PR is refused, so the
// apply stays authoritative for its stored check state. The write reports the
// refusal, which is how the merge gate fan-out tells a refused re-plan from a
// stored one. Once no apply owns the row, the same write is stored.
func TestE2EPlanCheckWriteReportsApplyOwnedRefusal(t *testing.T) {
	dbName := "webhook_plan_check_write_refused"
	svc := setupE2EService(t, dbName)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")
	setupFakeGitHubHeadAndCheckRuns(t, mux, "headsha333")

	h := newE2EHandler(t, svc, client)
	installClient := ghclient.NewInstallationClient(client, h.logger)
	schema := &ghclient.SchemaRequestResult{
		Repository:  "octocat/hello-world",
		PullRequest: 1,
		Database:    dbName,
		Type:        "mysql",
		HeadSHA:     "headsha333",
	}
	ctx := t.Context()
	applyID, err := svc.Storage().Applies().Create(ctx, &storage.Apply{
		ApplyIdentifier: "apply-running-" + t.Name(),
		Database:        dbName,
		DatabaseType:    "mysql",
		Repository:      "octocat/hello-world",
		PullRequest:     1,
		Environment:     "staging",
		Engine:          storage.EngineSpirit,
		State:           state.Apply.Running,
	})
	require.NoError(t, err)
	inFlight := &storage.Check{
		Repository:    "octocat/hello-world",
		PullRequest:   1,
		HeadSHA:       "headsha333",
		Environment:   "staging",
		DatabaseType:  "mysql",
		DatabaseName:  dbName,
		ApplyID:       applyID,
		HasChanges:    true,
		Status:        checkStatusInProgress,
		ChangeSummary: "applying",
	}
	require.NoError(t, svc.Storage().Checks().Upsert(ctx, inFlight))

	_, _, write, err := h.upsertPlanCheckRecord(ctx, installClient, "octocat/hello-world", 1, schema,
		&apitypes.PlanResponse{PlanID: "plan-during-apply"}, "staging", reviewDriftOutcome{}, "")
	require.NoError(t, err)
	assert.Equal(t, planCheckRefusedApplyOwned, write)
	stored, err := svc.Storage().Checks().Get(ctx, "octocat/hello-world", 1, "staging", "mysql", dbName)
	require.NoError(t, err)
	require.NotNil(t, stored)
	assert.Equal(t, checkStatusInProgress, stored.Status, "the apply keeps its stored check state")
	assert.Equal(t, applyID, stored.ApplyID)
	assert.Equal(t, "applying", stored.ChangeSummary)

	inFlight.ApplyID = 0
	inFlight.Status = checkStatusCompleted
	inFlight.Conclusion = checkConclusionSuccess
	require.NoError(t, svc.Storage().Checks().Upsert(ctx, inFlight))
	_, _, write, err = h.upsertPlanCheckRecord(ctx, installClient, "octocat/hello-world", 1, schema,
		&apitypes.PlanResponse{PlanID: "plan-after-apply"}, "staging", reviewDriftOutcome{}, "")
	require.NoError(t, err)
	assert.Equal(t, planCheckStored, write)
}
