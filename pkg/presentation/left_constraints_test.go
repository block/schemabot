package presentation

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/apitypes"
)

func backticks(s string) string { return "`" + s + "`" }

func plain(s string) string { return s }

var leftHelper = apitypes.LeftConstraint{
	Deployment: "us-west",
	Table:      "public.users",
	Name:       "users_name_not_null_check",
	Effect:     "rejects writes that break CHECK (name IS NOT NULL)",
	Removal:    `ALTER TABLE "public"."users" DROP CONSTRAINT "users_name_not_null_check"`,
}

const stoppedBecause = "apply-2 was created on the same target, and it was planned against the table with the constraint on it"

// While SchemaBot retries the drop, a live surface names the constraint,
// what it rejects, when the next retry runs, and the drop to run now.
func TestReadLeftConstraintsWhileRetrying(t *testing.T) {
	retrying := leftHelper
	retrying.Retrying = true
	retrying.NextAttemptAt = "2026-11-29T14:05:00Z"
	assert.Equal(t, []LeftConstraintNotice{{
		Headline:    "Constraint `users_name_not_null_check` is still on `public.users` and rejects writes that break CHECK (name IS NOT NULL). The cancelled schema change added it.",
		Status:      "SchemaBot retries dropping it until the drop succeeds, next at 14:05 UTC.",
		ActionLabel: "To drop it now:",
		Removal:     leftHelper.Removal,
	}}, ReadLeftConstraints([]apitypes.LeftConstraint{retrying}, LeftConstraintView{Code: backticks, Text: plain}))
}

// A constraint a failed apply left reads as the failed schema change's, so
// the operator does not go looking for a cancel nobody issued.
func TestReadLeftConstraintsAfterAFailedApply(t *testing.T) {
	failed := leftHelper
	failed.Outcome = "failed"
	failed.Retrying = true
	failed.NextAttemptAt = "2026-11-29T14:05:00Z"
	notices := ReadLeftConstraints([]apitypes.LeftConstraint{failed}, LeftConstraintView{Code: backticks, Text: plain})
	assert.Len(t, notices, 1)
	assert.Equal(t, "Constraint `users_name_not_null_check` is still on `public.users` and rejects writes that break CHECK (name IS NOT NULL). The failed schema change added it.",
		notices[0].Headline)
	assert.Equal(t, "SchemaBot retries dropping it until the drop succeeds, next at 14:05 UTC.", notices[0].Status)
}

// Once SchemaBot stopped retrying, the notice says why and the drop is the
// operator's.
func TestReadLeftConstraintsOnceRetryingStopped(t *testing.T) {
	stopped := leftHelper
	stopped.StoppedBecause = stoppedBecause
	notices := ReadLeftConstraints([]apitypes.LeftConstraint{stopped}, LeftConstraintView{Code: backticks, Text: plain})
	assert.Len(t, notices, 1)
	assert.Equal(t, "SchemaBot stopped retrying the drop because "+stoppedBecause+".", notices[0].Status)
	assert.Equal(t, "Drop it with:", notices[0].ActionLabel)
	assert.Empty(t, ReadLeftConstraints(nil, LeftConstraintView{Code: backticks, Text: plain}), "an apply that left nothing says nothing")
}

// A surface that names deployments names each constraint's own, with its own
// retry state.
func TestReadLeftConstraintsNamingDeployments(t *testing.T) {
	retrying := leftHelper
	retrying.Retrying = true
	stopped := leftHelper
	stopped.Deployment = "eu-west"
	notices := ReadLeftConstraints([]apitypes.LeftConstraint{retrying, stopped}, LeftConstraintView{Code: backticks, Text: plain, NameDeployment: true})
	assert.Len(t, notices, 2)
	assert.Equal(t, "Constraint `users_name_not_null_check` is still on `public.users` on deployment `us-west` and rejects writes that break CHECK (name IS NOT NULL). The cancelled schema change added it.", notices[0].Headline)
	assert.Equal(t, "SchemaBot retries dropping it until the drop succeeds.", notices[0].Status)
	assert.Equal(t, "Constraint `users_name_not_null_check` is still on `public.users` on deployment `eu-west` and rejects writes that break CHECK (name IS NOT NULL). The cancelled schema change added it.", notices[1].Headline)
	assert.Equal(t, "SchemaBot stopped retrying the drop.", notices[1].Status)
}

// A surface written once reads as of when it was written, since a retry may
// drop the constraint afterwards, and asks for the drop only if it is still
// there.
func TestReadLeftConstraintsAsASnapshot(t *testing.T) {
	retrying := leftHelper
	retrying.Retrying = true
	retrying.NextAttemptAt = "2026-11-29T14:05:00Z"
	stopped := leftHelper
	stopped.StoppedBecause = stoppedBecause
	notices := ReadLeftConstraints([]apitypes.LeftConstraint{retrying, stopped}, LeftConstraintView{Code: backticks, Text: plain, Snapshot: true})
	assert.Equal(t, []LeftConstraintNotice{{
		Headline:    "Constraint `users_name_not_null_check` was left on `public.users` and rejects writes that break CHECK (name IS NOT NULL). The cancelled schema change added it.",
		Status:      "When this was posted, SchemaBot was retrying the drop, next at 14:05 UTC.",
		ActionLabel: "If it is still there and you cannot wait, drop it with:",
		Removal:     leftHelper.Removal,
	}, {
		Headline:    "Constraint `users_name_not_null_check` was left on `public.users` and rejects writes that break CHECK (name IS NOT NULL). The cancelled schema change added it.",
		Status:      "SchemaBot stopped retrying the drop because " + stoppedBecause + ".",
		ActionLabel: "If it is still there, drop it with:",
		Removal:     leftHelper.Removal,
	}}, notices)
}

// Engine-supplied prose goes through the surface's Text, and identifiers
// through its Code.
func TestReadLeftConstraintsMakesProseSafe(t *testing.T) {
	odd := leftHelper
	odd.Effect = "rejects writes\nthat break CHECK (note <> '[x](y)')"
	odd.StoppedBecause = "the apply\nno longer exists"
	upper := func(s string) string { return "<" + s + ">" }
	notices := ReadLeftConstraints([]apitypes.LeftConstraint{odd}, LeftConstraintView{Code: backticks, Text: upper})
	assert.Equal(t, "Constraint `users_name_not_null_check` is still on `public.users` and <rejects writes that break CHECK (note <> '[x](y)')>. The cancelled schema change added it.", notices[0].Headline)
	assert.Equal(t, "SchemaBot stopped retrying the drop because <the apply no longer exists>.", notices[0].Status)
}

// Once SchemaBot stopped retrying because a later apply was planned with the
// constraint in place, the drop waits for that apply and depends on whether
// its schema keeps the constraint. A later apply that could not be read asks
// the operator to check for one.
func TestReadLeftConstraintsAfterALaterApply(t *testing.T) {
	label := func(c apitypes.LeftConstraint, snapshot bool) string {
		notices := ReadLeftConstraints([]apitypes.LeftConstraint{c}, LeftConstraintView{Code: backticks, Text: plain, Snapshot: snapshot})
		assert.Len(t, notices, 1)
		return notices[0].ActionLabel
	}
	running := leftHelper
	running.StoppedBecause = stoppedBecause
	running.LaterApply = "apply-2"
	assert.Equal(t, "Once `apply-2` finishes, if its schema does not keep it, drop it with:", label(running, false))
	assert.Equal(t, "Once `apply-2` finishes, if it is still there and its schema does not keep it, drop it with:", label(running, true))

	finished := running
	finished.LaterApplyFinished = true
	assert.Equal(t, "If the schema of `apply-2` does not keep it, drop it with:", label(finished, false))
	assert.Equal(t, "If it is still there and the schema of `apply-2` does not keep it, drop it with:", label(finished, true))

	unchecked := leftHelper
	unchecked.LaterApplyUnchecked = true
	assert.Equal(t, "If no apply created after this one on its deployment keeps it, drop it with:", label(unchecked, false))
}
