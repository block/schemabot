package templates

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/state"
)

// While a freeze holds a deferred cutover, the waiting-for-cutover footer
// says so, and the command it offers carries the --override placeholder when
// an override can get the cutover through, as the plan comment's apply command
// does. With no freeze, or with no way to override, the command is plain.
func TestCutoverFooterOffersOverrideWhileAFreezeHoldsIt(t *testing.T) {
	render := func(freeze CutoverFreeze) string {
		data := sampleApplyData(state.Apply.WaitingForCutover, sampleApplyTables())
		data.ApplyID, data.Environment, data.DeferCutover = "apply-123", "production", true
		data.CutoverFreeze = freeze
		return RenderApplyStatusComment(data)
	}

	assert.Contains(t, render(CutoverFreeze{}),
		"To proceed with cutover:\n```\nschemabot cutover apply-123 -e production\n```")
	assert.Contains(t, render(CutoverFreeze{Held: true, OffersOverride: true}),
		"A freeze holds this cutover. Wait for the freeze to end, or if the cutover can't wait, run it with your reason:\n"+
			"```\nschemabot cutover apply-123 -e production --override \"<why it can't wait>\"\n```")
	noOverride := render(CutoverFreeze{Held: true})
	assert.Contains(t, noOverride, "A freeze holds this cutover. Once the freeze ends, run:\n```\nschemabot cutover apply-123 -e production\n```")
	assert.NotContains(t, noOverride, "--override")
}

// A deployment waiting for its deploy command offers the same cutover command,
// so a freeze that holds it changes that footer the same way.
func TestDeployFooterOffersOverrideWhileAFreezeHoldsIt(t *testing.T) {
	data := sampleApplyData(state.Apply.WaitingForDeploy, sampleApplyTables())
	data.ApplyID, data.Environment = "apply-123", "production"
	data.CutoverFreeze = CutoverFreeze{Held: true, OffersOverride: true}
	assert.Contains(t, RenderApplyStatusComment(data),
		"```\nschemabot cutover apply-123 -e production --override \"<why it can't wait>\"\n```")
}

// A rollout parked at a deferred cutover names the member whose cutover the
// freeze holds, and its command carries the --override placeholder.
func TestRolloutCutoverFooterOffersOverrideWhileAFreezeHoldsIt(t *testing.T) {
	out := RenderMultiDeploymentApplyComment(MultiDeploymentApplyData{
		Model: presentation.Derive([]presentation.Operation{
			barrierOp("eu", state.ApplyOperation.WaitingForCutover),
			barrierOp("us", state.ApplyOperation.Running),
		}),
		ApplyID:       "apply-123",
		Environment:   "production",
		Details:       deferredCutoverDetails(),
		CutoverFreeze: CutoverFreeze{Held: true, OffersOverride: true},
	})
	assert.Contains(t, out, "A freeze holds the cutover for `eu`. Wait for the freeze to end, or if the cutover can't wait, run it with your reason:\n"+
		"```\nschemabot cutover apply-123 -e production --override \"<why it can't wait>\"\n```")
}

// Each refused --override reason gets the message for its own cause: a
// missing reason is told to add one in quotes, the placeholder to be replaced,
// and a long reason the limit it is over.
func TestRenderInvalidOverrideReasonNamesTheCause(t *testing.T) {
	assert.Equal(t, "`--override` on `apply` needs a reason. Put why this change can't wait in quotes after it, "+
		"like `--override \"fix the index\"`, and run the command again.",
		RenderInvalidOverrideReason(InvalidOverrideReasonData{Action: "apply", Problem: OverrideReasonMissing}))
	assert.Equal(t, "The reason after `--override` on `cutover` is still the placeholder. "+
		"Replace it with why this change can't wait, like `--override \"fix the index\"`, and run the command again.",
		RenderInvalidOverrideReason(InvalidOverrideReasonData{Action: "cutover", Problem: OverrideReasonPlaceholder}))
	tooLong := RenderInvalidOverrideReason(InvalidOverrideReasonData{Action: "apply", Problem: OverrideReasonTooLong, Length: 520, Limit: 500})
	assert.Equal(t, "The reason after `--override` on `apply` is 520 characters. The limit is 500. Shorten it and run the command again.", tooLong)
	assert.NotContains(t, tooLong, "quotes", "a quoted reason that is too long needs no quotes")
}
