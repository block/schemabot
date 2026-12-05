package templates

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	runningApplyOrdersCreate = "CREATE TABLE `orders` (`id` bigint NOT NULL, PRIMARY KEY (`id`))"
	runningApplyAddIndex     = "ALTER TABLE `orders` ADD INDEX `idx_total` (`total`)"
)

// runningApplyPlan is a plan of two changes in env, with an apply holding the
// database that is already making the first of them.
func runningApplyPlan(env string) PlanCommentData {
	plan := baseSchemaPlan(env, nil)
	plan.Changes[0].Statements = []string{runningApplyOrdersCreate, runningApplyAddIndex}
	plan.Changes[0].BeingAppliedBy = map[string]string{runningApplyOrdersCreate: "apply-9f2c41d7a3b8e605"}
	plan.RunningApply = &RunningApplyNotice{ApplyID: "apply-9f2c41d7a3b8e605", State: "running"}
	return plan
}

// A plan made while an apply holds the database names that apply and its state
// before the DDL, says applying the plan is refused until it ends, and gives
// the command to run once it has. The statement the apply is already making is
// marked beneath its SQL, and the other is not.
func TestRenderPlanCommentNamesTheRunningApplyAndMarksItsStatements(t *testing.T) {
	out := RenderPlanComment(runningApplyPlan("staging"))

	notice := "⏳ **`apply-9f2c41d7a3b8e605` is running on this database.** Applying this plan is refused until it finishes. Once it ends, run `schemabot plan -e staging` again."
	require.Contains(t, out, notice)
	assert.Less(t, strings.Index(out, notice), strings.Index(out, "CREATE TABLE"), "the notice leads the DDL")
	mark := "⏳ Being applied by `apply-9f2c41d7a3b8e605`"
	require.Equal(t, 1, strings.Count(out, mark), "only the covered statement is marked")
	assert.Greater(t, strings.Index(out, mark), strings.Index(out, "CREATE TABLE"), "the mark follows the SQL it is about")
	assert.Less(t, strings.Index(out, mark), strings.Index(out, "ALTER TABLE"), "the mark sits with its own statement, not the next one")
}

// The state reads as the registry's label, and a state the registry does not
// know reads as itself, with its markup defused, since the server supplies it.
func TestRenderPlanCommentRunningApplyStateText(t *testing.T) {
	tests := []struct {
		state string
		want  string
	}{
		{"running", "is running on this database"},
		{"STATE_WAITING_FOR_CUTOVER", "is waiting for cutover on this database"},
		{"", "is in progress on this database"},
		{"<b>odd</b>", `is \<b>odd\</b> on this database`},
	}
	for _, tc := range tests {
		t.Run(tc.state, func(t *testing.T) {
			plan := runningApplyPlan("staging")
			plan.RunningApply.State = tc.state

			out := RenderPlanComment(plan)

			assert.Contains(t, out, tc.want)
		})
	}
}

// The notice is for a plan with work. A plan with nothing to change shows none,
// and neither does a plan that names no running apply.
func TestRenderPlanCommentRunningApplyNoticeNeedsWorkAndAnApply(t *testing.T) {
	noWork := PlanCommentData{Database: "testapp", Environment: "staging", IsMySQL: true, RunningApply: &RunningApplyNotice{ApplyID: "apply-1", State: "running"}}
	assert.NotContains(t, RenderPlanComment(noWork), "is running on this database")

	noApply := runningApplyPlan("staging")
	noApply.RunningApply = nil
	assert.NotContains(t, RenderPlanComment(noApply), "is running on this database")

	empty := runningApplyPlan("staging")
	empty.RunningApply = &RunningApplyNotice{}
	assert.NotContains(t, RenderPlanComment(empty), "is running on this database")
}

// The re-plan command keeps the scope the comment's other commands carry.
func TestRenderPlanCommentRunningApplyCommandKeepsTheScope(t *testing.T) {
	plan := runningApplyPlan("staging")
	plan.ScopedDatabase = "testapp"
	plan.Tenant = "acme"

	out := RenderPlanComment(plan)

	assert.Contains(t, out, "run `schemabot plan -e staging -d testapp --tenant acme` again.")
}

// In a comment for several environments the notice and the mark render in the
// environment whose database the apply holds, and that environment is never
// merged with one that has no running apply.
func TestRenderMultiEnvPlanCommentScopesRunningApplyToItsEnvironment(t *testing.T) {
	staging := runningApplyPlan("staging")
	production := baseSchemaPlan("production", nil)
	production.Changes[0].Statements = staging.Changes[0].Statements
	require.False(t, plansIdentical(&staging, &production), "an environment with a running apply must not dedupe with one that has none")

	out := RenderMultiEnvPlanComment(MultiEnvPlanCommentData{
		Database:     "testapp",
		Environments: []string{"staging", "production"},
		Plans:        map[string]*PlanCommentData{"staging": &staging, "production": &production},
	})

	assert.Equal(t, 1, strings.Count(out, "is running on this database"))
	assert.Equal(t, 1, strings.Count(out, "Being applied by"))
	assert.Contains(t, out, "run `schemabot plan -e staging` again.")
	assert.NotContains(t, out, "run `schemabot plan -e production` again.")
	productionAt := strings.Index(out, "Production")
	require.NotEqual(t, -1, productionAt)
	assert.Greater(t, productionAt, strings.Index(out, "is running on this database"), "the notice renders in the staging section, ahead of production's")
}

// Shards that need the same statements share one section, and shards a running
// apply is making a statement on do not merge with shards it is not, so a
// divergent keyspace marks the statement only where the apply is making it.
func TestRenderPlanCommentMarksStatementsPerShardGroup(t *testing.T) {
	const stmt = "ALTER TABLE `orders` ADD COLUMN `note` varchar(64)"
	plan := PlanCommentData{
		Database: "testapp", Environment: "staging", IsMySQL: false, DatabaseType: "vitess",
		RunningApply: &RunningApplyNotice{ApplyID: "apply-9f2c41d7a3b8e605", State: "running"},
		Changes: []KeyspaceChangeData{{
			Keyspace:   "commerce",
			Statements: []string{stmt},
			Shards: []KeyspaceShardChange{
				{Shard: "-80", Statements: []string{stmt}, BeingAppliedBy: map[string]string{stmt: "apply-9f2c41d7a3b8e605"}},
				{Shard: "80-", Statements: []string{stmt}},
			},
		}},
	}

	out := RenderPlanComment(plan)

	assert.Equal(t, 1, strings.Count(out, "Being applied by `apply-9f2c41d7a3b8e605`"), "the shard the apply is not making the statement on is not marked")
	assert.Equal(t, 2, strings.Count(out, "ADD COLUMN"), "the two shards render as separate groups")
}
