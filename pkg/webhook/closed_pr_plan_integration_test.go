//go:build integration

package webhook

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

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
