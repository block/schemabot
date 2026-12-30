package webhook

import (
	"context"
	"errors"
)

// answerApplyPRSchemaRefusal answers an apply or apply-confirm that the PR
// database limit check refused, and returns the command's result. The
// refusal's text goes to the person who ran the command, as the answer that
// ends it. A durable run records the answer on the delivery before posting it,
// so a re-drive after GitHub failed the post posts the same words and never
// admits a PR whose head or database registrations changed under the person
// who asked (AV-7).
//
// A refusal that left the hold published needs no answer here. The hold is a
// check and a comment on the PR, and that publication is what tells the person
// the limit stopped the command.
func (h *Handler) answerApplyPRSchemaRefusal(ctx context.Context, a applyAdmission, admission prSchemaAdmission, refusal error) (retry bool, err error) {
	if errors.Is(refusal, errPRSchemaCapHeld) && prSchemaHoldPublished(admission) {
		h.logger.Info(a.action+" refused by the PR database limit; the published hold is the answer",
			"repo", a.repo, "pr", a.pr, "environment", a.environment, "database", a.database, "requested_by", a.requestedBy)
		return false, nil
	}
	h.logger.Info(a.action+" refused by the PR database limit",
		"repo", a.repo, "pr", a.pr, "environment", a.environment, "database", a.database, "requested_by", a.requestedBy, "error", refusal)
	retry, err = h.postRecordedAnswer(ctx, a.repo, a.pr, a.installationID, a.result,
		h.commandErrorBody(a.action, a.environment, a.requestedBy, userFacingError(refusal)))
	return retry, a.gateError("PR database limit answer", err)
}

// prSchemaHoldPublished reports whether the admission that held a PR over its
// database limit also published the hold. admitPRSchemaCommand publishes it
// whenever the PR is open and no exception label applied. A closed PR gets no
// hold, and neither does a PR whose exception label was removed after the
// check read it, so those holds are visible to nobody.
func prSchemaHoldPublished(admission prSchemaAdmission) bool {
	return admission.info != nil && admission.info.IsOpen() && admission.exception == ""
}
