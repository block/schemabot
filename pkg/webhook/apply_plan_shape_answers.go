package webhook

import "context"

// recordedError answers with a command-failure comment carrying detail, for a
// refusal that depends on state the apply can read again before a re-drive. It
// is recorded like any other answer (see recorded).
func (a applyAnswerer) recordedError(ctx context.Context, detail string) (retry bool, err error) {
	return a.recorded(ctx, a.h.commandErrorBody(a.command, a.environment, a.requestedBy, detail))
}

// answerRolloutRefusal tells the operator why an apply that cannot run what the
// rollout has pending did not run. The caller has already recorded the pending
// rollout on the check. The answer is recorded rather than decided again on a
// re-drive: what the other targets have pending can change before the driver
// runs the command again. retry and err are the disposition of the answer for
// the command core to hand its caller (see applyAnswerer).
func (h *Handler) answerRolloutRefusal(ctx context.Context, answers applyAnswerer, refusal rolloutRefusal, message string) (retry bool, err error) {
	h.logRolloutRefusal(refusal, message)
	return answers.recordedError(ctx, message)
}
