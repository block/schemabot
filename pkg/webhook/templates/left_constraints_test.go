package templates

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/apitypes"
)

// A cancelled schema change's PR summary names the helper it left on the
// table, what it rejects, that SchemaBot was retrying the drop when the
// summary was posted, and the drop to run if it is still there.
func TestRenderLeftConstraints(t *testing.T) {
	got := RenderLeftConstraints([]apitypes.LeftConstraint{{
		Deployment:    "us-west",
		Table:         "public.users",
		Name:          "users_name_not_null_check",
		Effect:        "rejects writes that break CHECK (name IS NOT NULL)",
		Removal:       `ALTER TABLE "public"."users" DROP CONSTRAINT "users_name_not_null_check"`,
		Retrying:      true,
		NextAttemptAt: "2026-11-29T14:05:00Z",
	}}, false)
	assert.Equal(t, "\n> ⚠️ Constraint `users_name_not_null_check` was left on `public.users` and rejects writes that break CHECK (name IS NOT NULL). The cancelled schema change added it.\n"+
		"> When this was posted, SchemaBot was retrying the drop, next at 14:05 UTC. If it is still there and you cannot wait, drop it with:\n\n"+
		"```sql\nALTER TABLE \"public\".\"users\" DROP CONSTRAINT \"users_name_not_null_check\"\n```\n", got)
	assert.Empty(t, RenderLeftConstraints(nil, false))
}

// The constraint's effect is engine output that quotes the table's own SQL,
// so markdown in it renders as literal text, and a multi-deployment apply
// names each constraint's deployment.
func TestRenderLeftConstraintsEscapesTheEffect(t *testing.T) {
	got := RenderLeftConstraints([]apitypes.LeftConstraint{{
		Deployment: "eu-west",
		Table:      "public.notes",
		Name:       "notes_body_check",
		Effect:     "rejects writes that break CHECK (body <> '[click](https://example.com) *now*')",
		Removal:    `ALTER TABLE "public"."notes" DROP CONSTRAINT "notes_body_check"`,
	}}, true)
	assert.Contains(t, got, "was left on `public.notes` on deployment `eu-west` and rejects writes that break CHECK (body <> '\\[click\\](https://example.com) \\*now\\*').")
	assert.NotContains(t, got, "[click](")
}

// A constraint's effect quotes the table's own SQL, so a mention in it
// renders as inline code and never notifies anyone.
func TestRenderLeftConstraintsNeutralizesMentions(t *testing.T) {
	got := RenderLeftConstraints([]apitypes.LeftConstraint{{
		Deployment: "us-west",
		Table:      "public.notes",
		Name:       "notes_owner_check",
		Effect:     "rejects writes that break CHECK (owner <> '@octocat')",
		Removal:    `ALTER TABLE "public"."notes" DROP CONSTRAINT "notes_owner_check"`,
	}}, false)
	assert.Contains(t, got, "`@octocat`")
	assert.NotContains(t, strings.ReplaceAll(got, "`@octocat`", ""), "@octocat")
}
