package webhook

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/engine"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/webhook/templates"
)

// A schema file the engine could not plan as written is a blocked change with
// no statement. The plan comment lists it under Cannot apply, shows the other
// tables' statements without an empty block for it, and its summary counts
// the file as a refused change, as Cannot apply does. A plan made only of
// such files reads as refused, never as up to date, and has no summary.
func TestPlanCommentListsARefusedSchemaFileUnderCannotApply(t *testing.T) {
	const reason = "public/accounts.sql: unsupported schema change: run ALTER SEQUENCE public.accounts_id_seq AS bigint on the target first"
	schema := &ghclient.SchemaRequestResult{Database: "orders", Type: "postgres"}
	plan := func(withOther bool) *apitypes.PlanResponse {
		tables := []*apitypes.TableChangeResponse{{TableName: "accounts", ExecutionMode: engine.ExecutionModeBlocked, ModeReason: reason}}
		if withOther {
			tables = append([]*apitypes.TableChangeResponse{{TableName: "posts", DDL: "ALTER TABLE public.posts ADD COLUMN title text", ChangeType: "alter"}}, tables...)
		}
		return &apitypes.PlanResponse{PlanID: "plan_1", Engine: "postgres", Changes: []*apitypes.SchemaChangeResponse{{Namespace: "public", TableChanges: tables}}}
	}

	mixed := templates.RenderPlanComment(buildPlanCommentData(schema, plan(true), "staging", "", "octocat", "", "schemabot"))
	assert.Contains(t, mixed, "```sql\nALTER TABLE public.posts\n    ADD COLUMN title text;\n```\n", mixed)
	assert.NotContains(t, mixed, "```sql\n;\n```", "the refused file has no statement to show")
	assert.Contains(t, mixed, "⛔ **Cannot apply**: 1 change the engine refuses to execute\n- `accounts`: "+reason+"\n", mixed)
	assert.Contains(t, mixed, "📋 **Plan**: **1** table to alter, **1** change refused\n", mixed)

	only := templates.RenderPlanComment(buildPlanCommentData(schema, plan(false), "staging", "", "octocat", "", "schemabot"))
	assert.Contains(t, only, "⛔ **Cannot apply**: 1 change the engine refuses to execute\n- `accounts`: "+reason+"\n", only)
	assert.NotContains(t, only, "No schema changes detected", "a refused file is not a plan with nothing to do")
	assert.NotContains(t, only, "📋 **Plan**", "there is no statement to count")
	assert.NotContains(t, only, "```sql", "there is no statement to show")
}
