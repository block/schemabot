package webhook

import (
	"context"

	"github.com/block/schemabot/pkg/webhook/templates"
)

// answerApplyConfirmRefusal ends an apply-confirm with a refusal about the
// pending confirmation it found, or failed to find, and returns the command's
// result. The refusal describes the lock as the command saw it, and a re-run
// could see a different lock: another command may have pinned a new plan in
// between, and a re-run would then confirm a plan the operator never reviewed.
// So a durable run records the refusal on the delivery before it posts it
// (AV-7), and when GitHub fails to take the post, the re-drive posts the
// recorded text without running the command again. A run that is not durable
// posts the refusal once, as before. The refusal leaves the lock as it is.
func (h *Handler) answerApplyConfirmRefusal(ctx context.Context, a applyAdmission, body string) (retry bool, err error) {
	retry, err = h.postRecordedAnswer(ctx, a.repo, a.pr, a.installationID, a.result, body)
	return retry, a.gateError("refusal answer", err)
}

// answerApplyConfirmNoLock says no confirmation is pending for the database.
func (h *Handler) answerApplyConfirmNoLock(ctx context.Context, a applyAdmission, database string) (retry bool, err error) {
	return h.answerApplyConfirmRefusal(ctx, a, templates.RenderApplyConfirmNoLock(database, a.environment))
}

// answerApplyConfirmRollbackLock says the lock this PR holds belongs to a
// rollback plan, which rollback-confirm executes and apply-confirm never does.
// The lock can change before a re-drive, by an unlock or by the rollback-confirm
// itself, so the refusal is recorded and a re-run never decides it again.
func (h *Handler) answerApplyConfirmRollbackLock(ctx context.Context, a applyAdmission) (retry bool, err error) {
	return h.answerApplyConfirmRefusal(ctx, a, h.commandErrorBody(a.action, a.environment, a.requestedBy,
		"This lock belongs to a rollback plan. Use `schemabot rollback-confirm` to execute it, or `schemabot unlock` to cancel it."))
}

// answerApplyConfirmPlanUnavailable says the plan the pending confirmation
// pins can no longer be loaded.
func (h *Handler) answerApplyConfirmPlanUnavailable(ctx context.Context, a applyAdmission) (retry bool, err error) {
	return h.answerApplyConfirmRefusal(ctx, a, templates.RenderConfirmationPlanUnavailable(templates.ConfirmationRefusalData{
		RequestedBy:          a.requestedBy,
		Database:             a.database,
		RequestedEnvironment: a.environment,
		Options:              applyCommandOptionsOf(a.result),
	}))
}

// answerApplyConfirmPlanForOtherEnvironment says the pending confirmation was
// planned for planEnvironment and cannot be confirmed into another.
func (h *Handler) answerApplyConfirmPlanForOtherEnvironment(ctx context.Context, a applyAdmission, planEnvironment string) (retry bool, err error) {
	return h.answerApplyConfirmRefusal(ctx, a, templates.RenderConfirmationPlanForOtherEnvironment(templates.ConfirmationRefusalData{
		RequestedBy:          a.requestedBy,
		Database:             a.database,
		PlanEnvironment:      planEnvironment,
		RequestedEnvironment: a.environment,
		Options:              applyCommandOptionsOf(a.result),
	}))
}
