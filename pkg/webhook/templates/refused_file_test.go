package templates

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const refusedAccountsReason = "public/accounts.sql: unsupported schema change: run ALTER SEQUENCE public.accounts_id_seq AS bigint on the target first"

// A rollout whose primary target adds a column while another target refuses
// a schema file only renders both targets' plans: the refusing target runs
// nothing, yet its file and fix are named under its own heading.
func TestRenderPlanComment_TargetThatOnlyRefusesAFileIsShown(t *testing.T) {
	const alter = "ALTER TABLE public.posts ADD COLUMN title text"
	const shown = "ALTER TABLE public.posts\n    ADD COLUMN title text"
	out := RenderPlanComment(PlanCommentData{
		Database: "orders", Environment: "staging", DatabaseType: "postgres",
		Changes: []KeyspaceChangeData{{Keyspace: "public", Statements: []string{alter}}},
		DeploymentDrift: &DeploymentDriftData{
			Computed: true, Clean: true, Independent: true,
			Deployments: []DeploymentDriftEntry{{Deployment: "orders-001"}, {Deployment: "orders-002"}},
			Plans: []DeploymentPlanGroup{
				{Members: []string{"orders-001"}, Primary: true, Changes: []KeyspaceChangeData{{Keyspace: "public", Statements: []string{alter}}}},
				{Members: []string{"orders-002"}, BlockedChanges: []BlockedChangeData{{Table: "accounts", Reason: refusedAccountsReason}}},
			},
		},
	})

	assert.Contains(t, out, "orders-002", out)
	assert.Contains(t, out, "⛔ **Cannot apply**: 1 change the engine refuses to execute\n- `accounts`: "+refusedAccountsReason+"\n", out)
	assert.Contains(t, out, shown, out)
}

// Two environments whose plans only refuse schema files each name their
// refusal, and neither reads as having no schema changes. One that adds a
// column beside another that only refuses renders both sections.
func TestRenderMultiEnvPlanComment_RefusedOnlyEnvironmentsAreShown(t *testing.T) {
	refused := func(env string) *PlanCommentData {
		return &PlanCommentData{Environment: env, DatabaseType: "postgres", BlockedChanges: []BlockedChangeData{{Table: "accounts", Reason: refusedAccountsReason}}}
	}
	both := RenderMultiEnvPlanComment(MultiEnvPlanCommentData{
		Database: "orders", DatabaseType: "postgres",
		Environments: []string{"staging", "production"},
		Plans:        map[string]*PlanCommentData{"staging": refused("staging"), "production": refused("production")},
	})
	assert.NotContains(t, both, "No schema changes detected", both)
	assert.Equal(t, 2, strings.Count(both, "- `accounts`: "+refusedAccountsReason+"\n"), both)

	const alter = "ALTER TABLE public.posts ADD COLUMN title text"
	const shown = "ALTER TABLE public.posts\n    ADD COLUMN title text"
	staging := &PlanCommentData{Environment: "staging", DatabaseType: "postgres", Changes: []KeyspaceChangeData{{Keyspace: "public", Statements: []string{alter}}}}
	mixed := RenderMultiEnvPlanComment(MultiEnvPlanCommentData{
		Database: "orders", DatabaseType: "postgres",
		Environments: []string{"staging", "production"},
		Plans:        map[string]*PlanCommentData{"staging": staging, "production": refused("production")},
	})
	assert.Contains(t, mixed, shown, mixed)
	assert.Contains(t, mixed, "⛔ **Cannot apply**: 1 change the engine refuses to execute\n- `accounts`: "+refusedAccountsReason+"\n", mixed)
	assert.NotContains(t, mixed, "No schema changes detected", mixed)
}

// A plan with hundreds of refused files lists the first of them and counts
// the rest, so the comment keeps its SQL and stays inside GitHub's limit.
func TestRenderPlanComment_ManyRefusalsAreBounded(t *testing.T) {
	const alter = "ALTER TABLE public.posts ADD COLUMN title text"
	const shown = "ALTER TABLE public.posts\n    ADD COLUMN title text"
	var blocked []BlockedChangeData
	for i := range 300 {
		table := fmt.Sprintf("t%03d", i)
		blocked = append(blocked, BlockedChangeData{Table: table, Reason: fmt.Sprintf("public/%s.sql: unsupported schema change: run ALTER SEQUENCE public.%s_id_seq AS bigint on the target first", table, table)})
	}
	out := RenderPlanComment(PlanCommentData{
		Database: "orders", Environment: "staging", DatabaseType: "postgres",
		Changes:        []KeyspaceChangeData{{Keyspace: "public", Statements: []string{alter}}},
		BlockedChanges: blocked,
	})

	assert.Contains(t, out, "⛔ **Cannot apply**: 300 changes the engine refuses to execute\n", out)
	assert.Equal(t, maxRenderedBlockedChanges, strings.Count(out, ": unsupported schema change: run ALTER SEQUENCE"))
	assert.Contains(t, out, "- …and 275 more refusals, listed by `plan` on the command line\n")
	assert.Contains(t, out, shown)
	require.Less(t, len(out), maxBlockedChangesBytes*2)
}
