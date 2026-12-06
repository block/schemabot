package templates

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const runningApplyID = "apply-9f2c41d7a3b8e605"

// runningApplyPlan is a plan in env with one change, while the notice's apply
// holds the database.
func runningApplyPlan(env string, notice RunningApplyNotice) PlanCommentData {
	plan := baseSchemaPlan(env, nil)
	plan.Repository = "octo/payments"
	plan.RunningApply = &notice
	return plan
}

// A plan made while an apply holds the database says so below the plan summary,
// once: which apply, the pull request it came from, that applying this plan is
// refused until it finishes, and the command to run once it has. The pull
// request reads as a link for another PR, as "this PR" for the one the comment
// is on, and is left out for an apply started from the CLI or one whose stored
// repository is not an owner/name.
func TestRenderPlanCommentNamesTheRunningApplyBelowThePlan(t *testing.T) {
	tests := []struct {
		name   string
		notice RunningApplyNotice
		want   string
	}{
		{
			name:   "another PR in this repository",
			notice: RunningApplyNotice{ApplyID: runningApplyID, State: "running", Repository: "octo/payments", PullRequest: 482},
			want:   "⏳ `" + runningApplyID + "` from [#482](https://github.com/octo/payments/pull/482) is still running on this database.",
		},
		{
			name:   "a PR in another repository",
			notice: RunningApplyNotice{ApplyID: runningApplyID, State: "running", Repository: "octo/ledger", PullRequest: 7},
			want:   "⏳ `" + runningApplyID + "` from [octo/ledger#7](https://github.com/octo/ledger/pull/7) is still running on this database.",
		},
		{
			name:   "this PR",
			notice: RunningApplyNotice{ApplyID: runningApplyID, State: "running", Repository: "octo/payments", PullRequest: 12, FromThisPR: true},
			want:   "⏳ `" + runningApplyID + "` from this PR is still running on this database.",
		},
		{
			name:   "no PR",
			notice: RunningApplyNotice{ApplyID: runningApplyID, State: "STATE_WAITING_FOR_CUTOVER"},
			want:   "⏳ `" + runningApplyID + "` is still waiting for cutover on this database.",
		},
		{
			name:   "a stored repository that is not owner/name",
			notice: RunningApplyNotice{ApplyID: runningApplyID, State: "running", Repository: "octo/pay](http://evil)", PullRequest: 3},
			want:   "⏳ `" + runningApplyID + "` is still running on this database.",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			out := RenderPlanComment(runningApplyPlan("staging", tc.notice))

			line := tc.want + " Applying this plan is refused until it finishes. Once it ends, run `schemabot plan -e staging` again."
			require.Equal(t, 1, strings.Count(out, line))
			assert.Greater(t, strings.Index(out, line), strings.Index(out, "📋 **Plan**"), "the notice follows the plan summary")
			assert.NotContains(t, out, "evil")
		})
	}
}

// The notice is for a plan with work and an apply, and its command keeps the
// scope the plan was made under.
func TestRenderPlanCommentRunningApplyNoticeNeedsWorkAndKeepsScope(t *testing.T) {
	noWork := PlanCommentData{Database: "testapp", Environment: "staging", IsMySQL: true, RunningApply: &RunningApplyNotice{ApplyID: "apply-1", State: "running"}}
	assert.NotContains(t, RenderPlanComment(noWork), "is still running")

	noApply := runningApplyPlan("staging", RunningApplyNotice{})
	noApply.RunningApply = nil
	assert.NotContains(t, RenderPlanComment(noApply), "is still")

	scoped := runningApplyPlan("staging", RunningApplyNotice{ApplyID: runningApplyID, State: "running"})
	scoped.ScopedDatabase = "testapp"
	scoped.Tenant = "acme"
	assert.Contains(t, RenderPlanComment(scoped), "run `schemabot plan -e staging -d testapp --tenant acme` again.")
}
