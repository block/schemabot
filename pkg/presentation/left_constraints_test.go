package presentation

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/apitypes"
)

func backticks(s string) string { return "`" + s + "`" }

var leftHelper = apitypes.LeftConstraint{
	Deployment: "us-west",
	Table:      "public.users",
	Name:       "users_name_not_null_check",
	Effect:     "rejects writes that break CHECK (name IS NOT NULL)",
	Removal:    `ALTER TABLE "public"."users" DROP CONSTRAINT "users_name_not_null_check"`,
}

// While SchemaBot retries the drop, each surface names the constraint, what
// it rejects, when the next retry runs, and the drop to run now. An apply on
// one deployment does not name it.
func TestReadLeftConstraintsWhileRetrying(t *testing.T) {
	retrying := leftHelper
	retrying.Retrying = true
	retrying.NextAttemptAt = "2026-11-29T14:05:00Z"
	assert.Equal(t, []LeftConstraintNotice{{
		Headline:    "Constraint `users_name_not_null_check` is still on `public.users` and rejects writes that break CHECK (name IS NOT NULL). The cancelled schema change added it.",
		Status:      "SchemaBot retries dropping it until the drop succeeds, next at 14:05 UTC.",
		ActionLabel: "To drop it now:",
		Removal:     leftHelper.Removal,
	}}, ReadLeftConstraints([]apitypes.LeftConstraint{retrying}, backticks))
}

// Once SchemaBot stopped retrying, the notice says why and the drop is the
// operator's.
func TestReadLeftConstraintsOnceRetryingStopped(t *testing.T) {
	stopped := leftHelper
	stopped.StoppedBecause = "apply-2 was created on the same target, and it was planned against the table with the constraint on it"
	notices := ReadLeftConstraints([]apitypes.LeftConstraint{stopped}, backticks)
	assert.Len(t, notices, 1)
	assert.Equal(t, "SchemaBot stopped retrying the drop because apply-2 was created on the same target, and it was planned against the table with the constraint on it.", notices[0].Status)
	assert.Equal(t, "Drop it with:", notices[0].ActionLabel)
	assert.Empty(t, ReadLeftConstraints(nil, backticks), "an apply that left nothing says nothing")
}

// An apply that left constraints on more than one deployment names the
// deployment in each headline, each with its own retry state.
func TestReadLeftConstraintsAcrossDeployments(t *testing.T) {
	retrying := leftHelper
	retrying.Retrying = true
	stopped := leftHelper
	stopped.Deployment = "eu-west"
	notices := ReadLeftConstraints([]apitypes.LeftConstraint{retrying, stopped}, backticks)
	assert.Len(t, notices, 2)
	assert.Equal(t, "Constraint `users_name_not_null_check` is still on `public.users` on deployment `us-west` and rejects writes that break CHECK (name IS NOT NULL). The cancelled schema change added it.", notices[0].Headline)
	assert.Equal(t, "SchemaBot retries dropping it until the drop succeeds.", notices[0].Status)
	assert.Equal(t, "Constraint `users_name_not_null_check` is still on `public.users` on deployment `eu-west` and rejects writes that break CHECK (name IS NOT NULL). The cancelled schema change added it.", notices[1].Headline)
	assert.Equal(t, "SchemaBot stopped retrying the drop.", notices[1].Status)
}
