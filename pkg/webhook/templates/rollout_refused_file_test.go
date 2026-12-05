package templates

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// In a rollout, the primary target orders_a alters posts while orders_b
// refuses public/accounts.sql, a schema file it could not plan, with no
// statement. The rollout summary counts that refusal, as the CLI's rollout
// summary does, so the two surfaces agree (UX-6).
func TestRenderPlanComment_RolloutSummaryCountsAnotherTargetsRefusedFile(t *testing.T) {
	posts := []KeyspaceChangeData{{Keyspace: "public", Statements: []string{"ALTER TABLE public.posts ADD COLUMN title text"}}}
	refusedFile := BlockedChangeData{Namespace: "public", Table: "accounts", Reason: "public/accounts.sql: the engine could not plan this file", WithoutStatement: 1}
	data := PlanCommentData{
		Database: "orders", Environment: "staging", DatabaseType: "postgres",
		Changes: posts,
		DeploymentDrift: &DeploymentDriftData{
			Computed: true, Clean: true, Independent: true,
			Deployments: []DeploymentDriftEntry{
				{Deployment: "shop", Target: "orders_a", Primary: true, Class: "planned"},
				{Deployment: "shop", Target: "orders_b", Class: "planned"},
			},
			Plans: []DeploymentPlanGroup{
				{Members: []string{"shop/orders_a"}, Primary: true, Changes: posts},
				{Members: []string{"shop/orders_b"}, Changes: posts, BlockedChanges: []BlockedChangeData{refusedFile}},
			},
		},
	}

	body := RenderPlanComment(data)

	assert.Contains(t, body, "📋 **Plan**: **1** table to alter, **1** change refused", body)
}

// In a rollout, the primary target orders_a refuses a volatile default added
// to accounts, and orders_b refuses public/accounts.sql, a schema file it
// could not plan. They are two refusals of one table, a statement and a file,
// so the summary counts both, as the CLI's rollout summary does (UX-6).
func TestRenderPlanComment_RolloutSummaryCountsAFileRefusedBesideAStatement(t *testing.T) {
	refusedDefault := "ALTER TABLE public.accounts ADD COLUMN ref uuid DEFAULT gen_random_uuid()"
	accounts := []KeyspaceChangeData{{
		Keyspace:   "public",
		Statements: []string{"ALTER TABLE public.posts ADD COLUMN title text", refusedDefault},
		Refused:    map[string]bool{refusedDefault: true},
	}}
	refusedStatement := BlockedChangeData{Namespace: "public", Table: "accounts", Reason: "the default is volatile, so adding the column rewrites the table"}
	refusedFile := BlockedChangeData{Namespace: "public", Table: "accounts", Reason: "public/accounts.sql: the engine could not plan this file", WithoutStatement: 1}
	data := PlanCommentData{
		Database: "orders", Environment: "staging", DatabaseType: "postgres",
		Changes:        accounts,
		BlockedChanges: []BlockedChangeData{refusedStatement},
		DeploymentDrift: &DeploymentDriftData{
			Computed: true, Clean: true, Independent: true,
			Deployments: []DeploymentDriftEntry{
				{Deployment: "shop", Target: "orders_a", Primary: true, Class: "planned"},
				{Deployment: "shop", Target: "orders_b", Class: "planned"},
			},
			Plans: []DeploymentPlanGroup{
				{Members: []string{"shop/orders_a"}, Primary: true, Changes: accounts, BlockedChanges: []BlockedChangeData{refusedStatement}},
				{Members: []string{"shop/orders_b"}, Changes: accounts, BlockedChanges: []BlockedChangeData{refusedFile}},
			},
		},
	}

	body := RenderPlanComment(data)

	assert.Contains(t, body, "**2** changes refused", body)
}
