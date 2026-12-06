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

// A plan that waits on a running apply offers no apply command, so nothing in
// the comment points at one: a freeze notice that sends the author to "the
// command below" is left off, the steps that make a destructive drop safe stay
// as tips beneath the unsafe warning instead of waiting on a footer that no
// longer numbers them, and the line about who can run `schemabot apply` is not
// shown.
func TestRenderPlanCommentWaitingOnRunningApplyPromisesNoApplyCommand(t *testing.T) {
	plan := previewUnsafePlanData()
	plan.RunningApply = &RunningApplyNotice{ApplyID: runningApplyID, State: "running"}
	plan.Freezes = &PlanFreezeNotice{
		InEffect:         []RefusingFreeze{{ID: "freeze-3f9a1c2e7b4d8a06", Reason: "Holiday code freeze"}},
		OverrideOnReason: true,
	}
	plan.ApplyAuthorization = &ApplyAuthorizationData{OperatorPrincipals: []string{"acme/orders-operators"}}

	out := RenderPlanComment(plan)

	assert.True(t, plan.waitingOnRunningApply())
	assert.False(t, plan.OffersApply())
	assert.NotContains(t, out, "as the command below does")
	assert.NotContains(t, out, "is frozen")
	assert.NotContains(t, out, "🔐")
	assert.NotContains(t, out, "--allow-unsafe")
	assert.Contains(t, out, "💡 Before allowing a destructive drop, deploy application code that no longer reads from or writes to the dropped column.\n")
	footer := out[strings.LastIndex(out, "\n---\n"):]
	assert.Contains(t, footer, "🚧 **Waiting on** `"+runningApplyID+"`, which is still running on this database.\nOnce it finishes, comment:\n```\nschemabot plan -e staging\n```\n")
}

// In a comment for several environments, the environments with work after the
// one a running apply holds get a line saying they apply only after it, as an
// environment behind a refused one does, and none of them offers an apply
// command, a freeze notice that points at one, or its drop steps in a footer
// that does not print them. An environment ahead of the held one keeps its
// apply, its freeze notice and who can run it.
func TestRenderMultiEnvPlanCommentEnvironmentsBehindTheRunningApplyWaitToo(t *testing.T) {
	frozen := &PlanFreezeNotice{
		InEffect:         []RefusingFreeze{{ID: "freeze-3f9a1c2e7b4d8a06", Reason: "Holiday code freeze"}},
		OverrideOnReason: true,
	}
	plan := func(env string, held bool) *PlanCommentData {
		p := previewUnsafePlanData()
		p.Environment = env
		p.Freezes = frozen
		if held {
			p.RunningApply = &RunningApplyNotice{ApplyID: runningApplyID, State: "running"}
		}
		return &p
	}
	render := func(environments []string, held string) string {
		plans := map[string]*PlanCommentData{}
		for _, env := range environments {
			plans[env] = plan(env, env == held)
		}
		return RenderMultiEnvPlanComment(MultiEnvPlanCommentData{
			Database: "testapp", DatabaseType: "mysql", IsMySQL: true,
			Environments:       environments,
			Plans:              plans,
			ApplyAuthorization: &ApplyAuthorizationData{OperatorPrincipals: []string{"acme/orders-operators"}},
		})
	}

	t.Run("staging held", func(t *testing.T) {
		out := render([]string{"staging", "production"}, "staging")

		footer := out[strings.LastIndex(out, "\n---\n"):]
		assert.Equal(t, "\n---\n\n"+
			"🚧 **Waiting on** `"+runningApplyID+"`, which is still running on this database in staging.\nOnce it finishes, comment:\n```\nschemabot plan -e staging\n```\n"+
			"\n⚠️ **Production** applies only after staging, and staging is waiting on a running apply (see above).\n", footer)
		assert.NotContains(t, out, "🔐")
		assert.NotContains(t, out, "as the command below does")
		assert.NotContains(t, out, "is frozen")
		assert.Equal(t, 2, strings.Count(out, "💡 Before allowing a destructive drop"), "each environment keeps its drop steps beside its warning")
	})

	t.Run("production held", func(t *testing.T) {
		out := render([]string{"staging", "production"}, "production")

		assert.Contains(t, out, "🔐 Only this team can run `schemabot apply`")
		assert.Contains(t, out, "▶️ **To apply**")
		assert.Contains(t, out, "schemabot apply -e staging --override")
		assert.Contains(t, out, "which is still running on this database in production.")
		assert.NotContains(t, out, "applies only after")
		assert.Equal(t, 1, strings.Count(out, "is frozen"), "only the environment that offers its apply shows the freeze")
	})
}
