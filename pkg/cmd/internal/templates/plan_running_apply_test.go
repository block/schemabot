package templates

import (
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	webhooktemplates "github.com/block/schemabot/pkg/webhook/templates"
)

// The notice below a plan names the apply, the pull request it came from, its
// state, that the plan is made again once it finishes, and the command
// that watches it in the plan's own environment. A repository that is not an
// owner/name is left out, a plan that shows several environments names the
// one the notice is for, and a plan that names no running apply has no notice.
func TestRunningApplyNoticeText(t *testing.T) {
	const waiting = " on this database. Once it finishes, plan again. Watch it: schemabot progress apply-1f64c5fbf68b4792 -e development"
	running := func(state, repo string, pr int) *apitypes.RunningApplyResponse {
		return &apitypes.RunningApplyResponse{ApplyID: "apply-1f64c5fbf68b4792", State: state, Repository: repo, PullRequest: pr}
	}

	assert.Equal(t, "🚧 Waiting on apply-1f64c5fbf68b4792 from block/x#482, which is still running"+waiting,
		RunningApplyNoticeText(running("running", "block/x", 482), "development", false))
	assert.Equal(t, "🚧 Waiting on apply-1f64c5fbf68b4792, which is still waiting for cutover"+waiting,
		RunningApplyNoticeText(running("STATE_WAITING_FOR_CUTOVER", "", 0), "development", false))
	assert.Equal(t, "🚧 Waiting on apply-1f64c5fbf68b4792, which is still in progress"+waiting,
		RunningApplyNoticeText(running("", "block/x\x1b[2J", 9), "development", false))
	assert.Equal(t, "🚧 Waiting on apply-1f64c5fbf68b4792, which is still in progress on this database in development. Once it finishes, plan again. Watch it: schemabot progress apply-1f64c5fbf68b4792 -e development",
		RunningApplyNoticeText(running("  ", "", 0), "development", true))
	assert.Empty(t, RunningApplyNoticeText(nil, "development", false))
	assert.Empty(t, RunningApplyNoticeText(&apitypes.RunningApplyResponse{State: "running"}, "development", false))
}

// The CLI plan and the PR plan comment describe the running apply in the same
// words for the same plan: the apply, the pull request, its state and, when
// several environments show, the environment. Only the markup differs.
func TestRunningApplyNoticeReadsTheSameOnTheCommentAndTheCLI(t *testing.T) {
	markdownLink := regexp.MustCompile(`\[([^\]]*)\]\([^)]*\)`)
	commentClause := func(comment string) string {
		_, after, found := strings.Cut(comment, "**Waiting on** ")
		require.True(t, found, comment)
		clause, _, found := strings.Cut(after, ".\nOnce it finishes")
		require.True(t, found, comment)
		clause = markdownLink.ReplaceAllString(clause, "$1")
		return strings.NewReplacer("`", "", "**", "").Replace(clause)
	}
	cliClause := func(running *apitypes.RunningApplyResponse, namesEnvironment bool) string {
		line := RunningApplyNoticeText(running, "staging", namesEnvironment)
		_, after, found := strings.Cut(line, "Waiting on ")
		require.True(t, found, line)
		clause, _, found := strings.Cut(after, ". Once it finishes")
		require.True(t, found, line)
		return clause
	}
	plan := func(notice webhooktemplates.RunningApplyNotice) webhooktemplates.PlanCommentData {
		return webhooktemplates.PlanCommentData{
			Database: "testapp", Environment: "staging", Repository: "octo/payments",
			IsMySQL: true, DatabaseType: "mysql",
			RunningApply: &notice,
			Changes: []webhooktemplates.KeyspaceChangeData{{
				Keyspace: "testapp", Statements: []string{"ALTER TABLE `orders` ADD INDEX `idx_status` (`status`)"},
			}},
		}
	}

	for _, state := range []string{"running", "STATE_WAITING_FOR_CUTOVER", "", "   "} {
		running := &apitypes.RunningApplyResponse{ApplyID: "apply-1f64c5fbf68b4792", State: state, Repository: "block/x", PullRequest: 482}
		notice := webhooktemplates.RunningApplyNotice{ApplyID: running.ApplyID, State: state, Repository: running.Repository, PullRequest: running.PullRequest}

		single := plan(notice)
		assert.Equal(t, cliClause(running, false), commentClause(webhooktemplates.RenderPlanComment(single)), "state %q, one environment", state)

		production := plan(notice)
		production.Environment = "production"
		multi := webhooktemplates.RenderMultiEnvPlanComment(webhooktemplates.MultiEnvPlanCommentData{
			Database:     "testapp",
			Environments: []string{"staging", "production"},
			Plans:        map[string]*webhooktemplates.PlanCommentData{"staging": &single, "production": &production},
		})
		assert.Equal(t, cliClause(running, true), commentClause(multi), "state %q, several environments", state)
	}
}
