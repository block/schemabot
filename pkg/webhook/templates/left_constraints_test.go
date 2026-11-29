package templates

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/apitypes"
)

// A cancelled schema change's PR summary names the helper it left on the
// table, what it rejects, that SchemaBot retries the drop, and the drop to
// run now.
func TestRenderLeftConstraints(t *testing.T) {
	got := RenderLeftConstraints([]apitypes.LeftConstraint{{
		Deployment:    "us-west",
		Table:         "public.users",
		Name:          "users_name_not_null_check",
		Effect:        "rejects writes that break CHECK (name IS NOT NULL)",
		Removal:       `ALTER TABLE "public"."users" DROP CONSTRAINT "users_name_not_null_check"`,
		Retrying:      true,
		NextAttemptAt: "2026-11-29T14:05:00Z",
	}})
	assert.Equal(t, "\n> ⚠️ Constraint `users_name_not_null_check` is still on `public.users` and rejects writes that break CHECK (name IS NOT NULL). The cancelled schema change added it.\n"+
		"> SchemaBot retries dropping it until the drop succeeds, next at 14:05 UTC. To drop it now:\n\n"+
		"```sql\nALTER TABLE \"public\".\"users\" DROP CONSTRAINT \"users_name_not_null_check\"\n```\n", got)
	assert.Empty(t, RenderLeftConstraints(nil))
}
