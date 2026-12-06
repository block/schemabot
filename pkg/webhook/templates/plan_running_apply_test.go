package templates

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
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

// A plan made while an apply holds the database ends in a notice in place of
// the apply instruction: which apply, the pull request it came from, its state,
// and the command to run once it has finished. The pull request reads as a link
// for another PR, as "this PR" for the one the comment is on, and is left out
// for an apply started from the CLI or one whose stored repository is not an
// owner/name.
func TestRenderPlanCommentEndsInTheRunningApplyNotice(t *testing.T) {
	tests := []struct {
		name   string
		notice RunningApplyNotice
		want   string
	}{
		{
			name:   "another PR in this repository",
			notice: RunningApplyNotice{ApplyID: runningApplyID, State: "running", Repository: "octo/payments", PullRequest: 482},
			want:   "🚧 **Waiting on** `" + runningApplyID + "` from [#482](https://github.com/octo/payments/pull/482), which is still running on this database.",
		},
		{
			name:   "this PR",
			notice: RunningApplyNotice{ApplyID: runningApplyID, State: "running", Repository: "octo/payments", PullRequest: 12, FromThisPR: true},
			want:   "🚧 **Waiting on** `" + runningApplyID + "` from this PR, which is still running on this database.",
		},
		{
			name:   "no PR",
			notice: RunningApplyNotice{ApplyID: runningApplyID, State: "STATE_WAITING_FOR_CUTOVER"},
			want:   "🚧 **Waiting on** `" + runningApplyID + "`, which is still waiting for cutover on this database.",
		},
		{
			name:   "a stored repository that is not owner/name",
			notice: RunningApplyNotice{ApplyID: runningApplyID, State: "", Repository: "octo/pay](http://evil)", PullRequest: 3},
			want:   "🚧 **Waiting on** `" + runningApplyID + "`, which is still in progress on this database.",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			out := RenderPlanComment(runningApplyPlan("staging", tc.notice))

			footer := out[strings.LastIndex(out, "\n---\n"):]
			assert.Equal(t, "\n---\n\n"+tc.want+"\nOnce it finishes, comment:\n```\nschemabot plan -e staging\n```\n", footer)
			assert.NotContains(t, out, "To apply")
			assert.NotContains(t, out, "evil")
		})
	}
}

// The notice replaces the apply instruction only for a plan that names a
// running apply, and its command keeps the scope the plan was made under.
func TestRenderPlanCommentRunningApplyNoticeNeedsWorkAndKeepsScope(t *testing.T) {
	noApply := runningApplyPlan("staging", RunningApplyNotice{})
	noApply.RunningApply = nil
	out := RenderPlanComment(noApply)
	assert.Contains(t, out, "▶️ **To apply**")
	assert.NotContains(t, out, "Waiting on")

	scoped := runningApplyPlan("staging", RunningApplyNotice{ApplyID: runningApplyID, State: "running"})
	scoped.ScopedDatabase = "testapp"
	scoped.Tenant = "acme"
	assert.Contains(t, RenderPlanComment(scoped), "schemabot plan -e staging -d testapp --tenant acme\n```")
}

// In a comment for several environments, an environment whose database an apply
// holds gets the notice, naming it, in place of its apply, and the
// environments after it are offered no apply, since theirs is refused until it
// has been applied. An environment ahead of it keeps its apply instruction.
func TestRenderMultiEnvPlanCommentEndsInTheNoticeOfTheEnvironmentWaiting(t *testing.T) {
	render := func(stagingHeld bool) string {
		staging := baseSchemaPlan("staging", nil)
		production := baseSchemaPlan("production", nil)
		held := &staging
		if !stagingHeld {
			held = &production
		}
		held.RunningApply = &RunningApplyNotice{ApplyID: runningApplyID, State: "running"}
		return RenderMultiEnvPlanComment(MultiEnvPlanCommentData{
			Database:     "testapp",
			Environments: []string{"staging", "production"},
			Plans:        map[string]*PlanCommentData{"staging": &staging, "production": &production},
		})
	}

	stagingHeld := render(true)
	assert.Contains(t, stagingHeld, "🚧 **Waiting on** `"+runningApplyID+"`, which is still running on this database in staging.\nOnce it finishes, comment:\n```\nschemabot plan -e staging\n```")
	assert.NotContains(t, stagingHeld, "To apply")

	productionHeld := render(false)
	assert.Contains(t, productionHeld, "▶️ **To apply** these changes, comment:\n```\nschemabot apply -e staging\n```")
	assert.Contains(t, productionHeld, "which is still running on this database in production.\nOnce it finishes, comment:\n```\nschemabot plan -e production\n```")
}
