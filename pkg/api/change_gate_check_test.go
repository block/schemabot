package api

import (
	"errors"

	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/auth"
)

// A PR apply asks the change gates before it takes the lock, so a freeze can
// answer it with a refusal alone. The check answers what the apply's own gate
// would: a freeze refuses it, and under the approval policy the override
// request is recorded once, as the apply's gate records it. An override the
// reason policy admits is neither recorded nor counted by the check, so the
// apply's gate, which runs again and admits the apply, records it once.
func TestCheckApplyChangeGatesAnswersAsTheApplyGateWould(t *testing.T) {
	const freezeRefusals = "schemabot.change_gate.refusals"
	const overrideAdmissions = "schemabot.change_gate.overrides"
	const counted = "checkpoint=start,environment=staging,gate=freeze"
	withReason := ApplyRequest{PlanID: "plan-1", Environment: "staging", Override: "fix for incident 42"}

	t.Run("nothing frozen", func(t *testing.T) {
		svc, _ := newGateApplyTestService(t)
		require.NoError(t, svc.CheckApplyChangeGates(t.Context(), ApplyRequest{PlanID: "plan-1", Environment: "staging"}))
	})

	t.Run("a freeze refuses", func(t *testing.T) {
		reader := newFreezeMetricsReader(t)
		svc, applies := newGateApplyTestService(t, gateTestFreeze("freeze-incident"))

		err := svc.CheckApplyChangeGates(t.Context(), ApplyRequest{PlanID: "plan-1", Environment: "staging"})

		refused, ok := errors.AsType[*ChangeGateRefusedError](err)
		require.True(t, ok, "want a refusal, got %v", err)
		assert.Equal(t, "freeze-incident", refused.Blockers[0].ID)
		assert.Nil(t, applies.apply)
		assert.Equal(t, map[string]int64{counted: 1}, changeGateCounters(t, reader, freezeRefusals))
	})

	t.Run("the approval policy records the request the refusal names", func(t *testing.T) {
		svc, _ := newGateApplyTestService(t, gateTestFreeze("freeze-incident"))
		store := withOverrides(svc)
		ctx := auth.WithVerifiedUser(t.Context(), overrideRequester)

		err := svc.CheckApplyChangeGates(ctx, withReason)

		refused, ok := errors.AsType[*ChangeGateRefusedError](err)
		require.True(t, ok, "want a refusal, got %v", err)
		require.NotNil(t, refused.OverrideRequest)
		assert.Equal(t, 1, store.count())
		assert.Equal(t, "fix for incident 42", store.requests[0].Reason)
	})

	t.Run("an override the reason policy admits is left to the apply", func(t *testing.T) {
		reader := newFreezeMetricsReader(t)
		svc, applies := newGateApplyTestService(t, gateTestFreeze("freeze-incident"))
		store := withOverrides(svc)
		svc.config.Freeze.OverridePolicy = "" // the default
		ctx := auth.WithVerifiedUser(t.Context(), overrideRequester)

		require.NoError(t, svc.CheckApplyChangeGates(ctx, withReason))
		assert.Zero(t, store.count(), "the check records no override")
		assert.Empty(t, changeGateCounters(t, reader, overrideAdmissions), "the check counts no override")

		_, _, err := svc.ExecuteApply(ctx, withReason)
		require.NoError(t, err)
		require.NotNil(t, applies.apply)
		require.Equal(t, 1, store.count(), "the apply's gate records the one override")
		assert.Equal(t, store.requests[0].Identifier, applies.apply.GetOptions().FreezeOverride)
		assert.Equal(t, map[string]int64{counted: 1}, changeGateCounters(t, reader, overrideAdmissions))
	})
}
