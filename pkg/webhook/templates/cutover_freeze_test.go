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
	assert.Contains(t, render(CutoverFreeze{Held: true, OverrideOnReason: true}),
		"A freeze holds this cutover. Wait for the freeze to end, or if the cutover can't wait, run it with your reason:\n"+
			"```\nschemabot cutover apply-123 -e production --override \"<why it can't wait>\"\n```")
	noOverride := render(CutoverFreeze{Held: true})
	assert.Contains(t, noOverride, "A freeze holds this cutover. Once the freeze ends, run:\n```\nschemabot cutover apply-123 -e production\n```")
	assert.NotContains(t, noOverride, "--override")
}

// Under the approval policy the command only asks for an override, so the
// footer names who approves it and says to run the command again after, as
// the plan notice does.
func TestCutoverFooterNamesTheApproversUnderTheApprovalPolicy(t *testing.T) {
	data := sampleApplyData(state.Apply.WaitingForCutover, sampleApplyTables())
	data.ApplyID, data.Environment, data.DeferCutover = "apply-123", "production", true
	data.CutoverFreeze = CutoverFreeze{Held: true, Approvers: []string{"acme/freeze-approvers", "acme/sre"}}
	assert.Contains(t, RenderApplyStatusComment(data),
		"A freeze holds this cutover. Wait for the freeze to end. If the cutover can't wait, run this with your reason to ask for an override. "+
			"A freeze approver other than you and the PR author, a member of `acme/freeze-approvers` or `acme/sre`, must approve it, and then you run the command again:\n"+
			"```\nschemabot cutover apply-123 -e production --override \"<why it can't wait>\"\n```")
}

// Once a freeze approver has approved the override, the gate lets its
// requester's cutover through, so the footer offers that login the plain
// command instead of asking for another override.
func TestCutoverFooterOffersThePlainCommandOnceTheOverrideIsApproved(t *testing.T) {
	data := sampleApplyData(state.Apply.WaitingForCutover, sampleApplyTables())
	data.ApplyID, data.Environment, data.DeferCutover = "apply-123", "production", true
	data.CutoverFreeze = CutoverFreeze{Held: true, ApprovedFor: "carol", Approvers: []string{"acme/freeze-approvers"}}
	out := RenderApplyStatusComment(data)
	assert.Contains(t, out, "A freeze holds this cutover. Its override is approved, so @carol can run the cutover now:\n"+
		"```\nschemabot cutover apply-123 -e production\n```")
	assert.NotContains(t, out, "--override")
}

// A deployment waiting for its deploy command offers the same cutover command,
// so a freeze that holds it changes that footer the same way.
func TestDeployFooterOffersOverrideWhileAFreezeHoldsIt(t *testing.T) {
	data := sampleApplyData(state.Apply.WaitingForDeploy, sampleApplyTables())
	data.ApplyID, data.Environment = "apply-123", "production"
	data.CutoverFreeze = CutoverFreeze{Held: true, OverrideOnReason: true}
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
		CutoverFreeze: CutoverFreeze{Held: true, OverrideOnReason: true},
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

// A rollout whose every member waits for its deploy command offers the
// cutover command from its apply-wide footer, so a freeze that holds it
// changes that footer too.
func TestRolloutDeployFooterOffersOverrideWhileAFreezeHoldsIt(t *testing.T) {
	ops := rollingTargets(2)
	ops[0].State, ops[1].State = state.ApplyOperation.WaitingForDeploy, state.ApplyOperation.WaitingForDeploy
	staged := func(database string) *ApplyStatusCommentData {
		return tablesDetail(database, TableProgressData{TableName: "orders", Status: state.Task.WaitingForDeploy})
	}
	out := RenderMultiDeploymentApplyComment(MultiDeploymentApplyData{
		Model: presentation.Derive(ops), ApplyID: "apply-123", Environment: "production",
		Details:       []*ApplyStatusCommentData{staged("testapp_001"), staged("testapp_002")},
		CutoverFreeze: CutoverFreeze{Held: true, OverrideOnReason: true},
	})
	assert.Contains(t, out, "A freeze holds this cutover. Wait for the freeze to end, or if the cutover can't wait, run it with your reason:\n"+
		"```\nschemabot cutover apply-123 -e production --override \"<why it can't wait>\"\n```", out)
}
