//go:build integration

package webhook

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/storage"
)

// An operator runs `schemabot plan` on a PR that is already closed. The plan
// comment still posts, so the operator sees the plan they asked for. Close
// cleanup already removed the PR's check state and does not run again, so
// the plan stores no check state and posts no aggregate Check Run: anything
// written now would be left behind on a PR nobody will plan again.
func TestE2EPlanOnClosedPRPostsCommentWithoutCheckState(t *testing.T) {
	for _, tc := range []struct {
		name    string
		dbName  string
		command string
	}{
		{name: "one environment", dbName: "webhook_closed_pr_plan_one_env", command: "schemabot plan -e staging"},
		{name: "every environment", dbName: "webhook_closed_pr_plan_all_envs", command: "schemabot plan"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc := setupE2EServiceMultiEnv(t, tc.dbName)
			h, result := newPlanHandler(t, svc, tc.dbName)
			result.PRState.Store(new("closed"))

			runPlanCommand(t, h, result, tc.command)
			ctx, cancel := context.WithTimeout(t.Context(), webhookIntegrationPollDeadline)
			defer cancel()
			h.DrainInProcessWebhookWork(ctx)
			require.NoError(t, ctx.Err(), "the plan was still running at the deadline")

			assert.Empty(t, result.checkRuns, "a closed PR gets no Check Run from a plan")
			requireNoStoredCheck(t, svc, "staging", storage.DatabaseTypeMySQL, tc.dbName)
			requireNoStoredCheck(t, svc, "production", storage.DatabaseTypeMySQL, tc.dbName)
		})
	}
}

// An operator runs `schemabot plan` on a PR that is already closed, and the
// plan fails. A failed plan stores a failing check row and folds the aggregate
// on an open PR, but on a closed PR it does neither: close cleanup will not run
// again, so the failure gets its plan comment and nothing else, whether one
// environment failed to plan or every environment did.
func TestE2EFailingPlanOnClosedPRStoresNoCheckState(t *testing.T) {
	table := "CREATE TABLE `orders` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;"
	for _, tc := range []struct {
		name    string
		command string
		harness func(t *testing.T) *namespacePlacementHarness
	}{
		{
			name:    "production fails to plan",
			command: "schemabot plan -e production",
			harness: func(t *testing.T) *namespacePlacementHarness {
				return newMultiEnvPlanHarness(t, []api.TargetEntry{
					{Target: "orders-001", Namespaces: []string{"ns_0"}},
					{Target: "orders-002", Namespaces: []string{"ns_1"}},
				}, &planFailingTernClient{failPlans: 1}, nil)
			},
		},
		{
			// The config ignores every namespace, so neither environment
			// has schema files to plan.
			name:    "every environment fails to plan",
			command: "schemabot plan",
			harness: func(t *testing.T) *namespacePlacementHarness {
				return newMultiEnvPlanHarnessWithRepo(t, []api.TargetEntry{
					{Target: "orders-001", Namespaces: []string{"ns_production"}},
				}, &namespaceSelectingTernClient{}, nil, map[string]string{
					"ns_{env}/orders.sql": table,
				}, "ignore_namespaces:\n  - ns_staging\n  - ns_production\n")
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := tc.harness(t)
			p.github.PRState.Store(new("closed"))

			assert.NotEmpty(t, p.comment(t, tc.command))
			ctx, cancel := context.WithTimeout(t.Context(), webhookIntegrationPollDeadline)
			defer cancel()
			p.handler.DrainInProcessWebhookWork(ctx)
			require.NoError(t, ctx.Err(), "the plan was still running at the deadline")

			assert.Nil(t, p.lastAggregate(), "a closed PR gets no Check Run from a failed plan")
			assert.Empty(t, p.checksByEnv(t), "a closed PR gets no stored check state from a failed plan")
		})
	}
}

// An apply's outcome publishes even when the PR merges while it is being
// published. The outcome reads the PR open and starts publishing, and the PR
// merges before the Check Run write. A publication that started on an open PR
// is otherwise dropped once the PR closes, but the Check Run must not be left
// showing an older result for what the apply did to the database (MG-11).
func TestApplyOutcomePublishesWhenPRMergesDuringPublication(t *testing.T) {
	const repo = "octocat/apply-outcome-merged"
	f := newStoppedApplyCheckFixture(t, repo, 44, "headsha1", "headsha1")
	f.openReadsLeft.Store(1)
	f.mergeArmed.Store(true)

	_, prInfo, published, _, _ := f.handler.publishApplyAggregate(t.Context(), f.apply, applyCheckLogFields(f.apply, "merged during publication"), false)

	require.True(t, published)
	require.NotNil(t, prInfo)
	assert.False(t, prInfo.IsClosed(), "the outcome's own read finds the PR open")
	got := f.requirePublished(t, "the apply's outcome after the merge")
	assert.Equal(t, "headsha1", got.HeadSHA)
	assert.Equal(t, "1 apply stopped", got.Output.Title)
}
