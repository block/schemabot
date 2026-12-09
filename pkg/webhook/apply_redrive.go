package webhook

import (
	"context"
	"fmt"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/ui"
	"github.com/block/schemabot/pkg/webhook/action"
	"github.com/block/schemabot/pkg/webhook/templates"
)

// postPendingConfirmation posts the plan comment a pending confirmation is meant
// to be confirmed against, and releases the confirmation when the comment does
// not land. The lock is acquired before this comment exists and already records
// what the comment discloses about an unfinished copy, so a post that fails
// would leave consent behind for a disclosure nobody was shown. A confirmation
// whose comment never appeared is also one no operator can act on: they were
// told nothing to confirm, and the lock would sit until someone unlocked it by
// hand.
//
// The release is keyed on this plan's intent, so a lock that has since changed
// hands or been re-pinned is preserved. Callers stay retryable — the re-drive
// re-plans from the top, reacquires the lock, and asks again — and do not post a
// command error, because posting is the operation that just failed.
//
// A durable delivery records the pinned plan before posting, so an attempt
// that stops after this point is resumed from the record instead of planned
// again. Without the record a later attempt cannot find this pin, so it is
// released when the record cannot be written.
func (h *Handler) postPendingConfirmation(
	ctx context.Context, repo string, pr int, installationID int64, delivery *storage.WebhookEvent,
	database, dbType, environment, planID, body, reason string,
) error {
	if delivery != nil {
		if err := h.webhookEventStore().RecordCommandPlan(ctx, delivery.ID, delivery.LeaseToken, storage.WebhookCommandPlan{
			PlanID:    planID,
			LockOwner: fmt.Sprintf("%s#%d", repo, pr),
		}); err != nil {
			h.logger.Error("failed to record the pending confirmation's plan on the delivery; releasing the lock, whose pin no later attempt could find",
				"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment,
				"plan_id", planID, "delivery_id", delivery.DeliveryID, "reason", reason, "error", err)
			h.releaseApplyLockIfIntentUnchanged(ctx, repo, pr, database, dbType, environment, planID, reason)
			return fmt.Errorf("record pending confirmation plan %s on delivery %s %s#%d: %w", planID, delivery.DeliveryID, repo, pr, err)
		}
	}
	return h.postRecordedPendingConfirmation(ctx, repo, pr, installationID, delivery, database, dbType, environment, planID, body, reason)
}

// postRecordedPendingConfirmation posts the pending confirmation's comment for
// a plan already pinned and, on a durable delivery, already recorded. The post
// is marked on the delivery before anything else is written for it, under the
// delivery's lease, so an attempt another driver displaced writes nothing to
// the plan and posts nothing, and leaves the pin for the attempt that holds
// the delivery, which resumes from the record. A post that fails for any other
// reason releases the pin and clears the record, so the retry plans from the
// top.
func (h *Handler) postRecordedPendingConfirmation(
	ctx context.Context, repo string, pr int, installationID int64, delivery *storage.WebhookEvent,
	database, dbType, environment, planID, body, reason string,
) error {
	attrs := []any{"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment, "plan_id", planID, "reason", reason}
	if delivery != nil {
		attrs = append(attrs, "delivery_id", delivery.DeliveryID)
	}
	notPosted := func(err error) error {
		if isWebhookEventLeaseGone(err) {
			h.logger.Warn("pending confirmation comment not posted: another driver owns the delivery and resumes it from the recorded plan, so the pin stays",
				append(attrs, "error", err)...)
			return err
		}
		h.logger.Error("failed to post the comment the pending confirmation is confirmed against, so the confirmation was released rather than left recording consent for a disclosure that was never shown",
			append(attrs, "error", err)...)
		h.releaseApplyLockIfIntentUnchanged(ctx, repo, pr, database, dbType, environment, planID, reason)
		h.clearDeliveryCommandPlan(ctx, delivery, attrs)
		return err
	}
	if delivery != nil {
		// Marked before the plan's own posting record: a displaced attempt
		// that cleared that record on its way out would erase the mark of the
		// attempt that holds the delivery.
		if err := h.webhookEventStore().MarkCommandCommentPosting(ctx, delivery.ID, delivery.LeaseToken); err != nil {
			return notPosted(fmt.Errorf("mark pending confirmation comment posting on delivery %s: %w", delivery.DeliveryID, err))
		}
	}
	commentID, err := h.publishPlans(ctx, []string{planID}, func() (int64, error) {
		return h.postCommentReportingID(repo, pr, installationID, body)
	}, attrs...)
	if err != nil {
		return notPosted(err)
	}
	if delivery != nil {
		if err := h.webhookEventStore().MarkCommandCommentPosted(ctx, delivery.ID, delivery.LeaseToken, commentID); err != nil {
			// The comment is on the PR, which is the command's answer. A retry
			// would post it a second time, so the failed record is logged
			// rather than returned; a later attempt reads the post as
			// unconfirmed and posts the comment again.
			h.logger.Error("pending confirmation comment posted, but recording it on the delivery failed; a re-drive of this delivery posts it again",
				append(attrs, "comment_id", commentID, "error", err)...)
		}
	}
	return nil
}

// clearDeliveryCommandPlan clears the plan a durable delivery recorded after
// its pin was released, so the retry plans from the top instead of answering
// that a plan nobody was shown is out of date. A failure is logged: the
// release already happened, and the retry then answers that the plan is out of
// date, which is still true.
func (h *Handler) clearDeliveryCommandPlan(ctx context.Context, delivery *storage.WebhookEvent, attrs []any) {
	if delivery == nil {
		return
	}
	if err := h.webhookEventStore().ClearCommandPlan(ctx, delivery.ID, delivery.LeaseToken); err != nil {
		h.logger.Error("failed to clear the released plan from the delivery; a re-drive answers that the plan is out of date instead of planning again",
			append(attrs, "error", err)...)
	}
}

// handOverDeliveryToApply clears the delivery's recorded plan before an
// automatic apply goes on to run, since a recorded confirmation no longer
// describes what a later attempt should resume. The write is lease-fenced, so
// it also stops an attempt another driver displaced from running the apply.
// On any failure nothing has been posted or run for this plan, so its pin is
// released and the command stays retryable.
func (h *Handler) handOverDeliveryToApply(ctx context.Context, repo string, pr int, database, dbType, environment, planID string, delivery *storage.WebhookEvent) error {
	if delivery == nil {
		return nil
	}
	err := h.webhookEventStore().ClearCommandPlan(ctx, delivery.ID, delivery.LeaseToken)
	if err == nil {
		return nil
	}
	attrs := []any{"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment,
		"plan_id", planID, "delivery_id", delivery.DeliveryID, "error", err}
	if isWebhookEventLeaseGone(err) {
		h.logger.Warn("automatic apply not run: another driver owns the delivery and plans it again; releasing this attempt's pin", attrs...)
	} else {
		h.logger.Error("automatic apply not run: could not clear the delivery's recorded plan; releasing the pin and staying retryable", attrs...)
	}
	h.releaseApplyLockIfIntentUnchanged(ctx, repo, pr, database, dbType, environment, planID, "delivery hand-over to the apply failed")
	return fmt.Errorf("apply command hand over delivery %s to the apply of plan %s %s#%d: %w", delivery.DeliveryID, planID, repo, pr, err)
}

// applyCommandOutOfDateMessage answers an apply whose recorded plan is no
// longer the pending confirmation on the lock: the lock was released, or
// another command pinned another plan. This command changed nothing, and the
// remedy is a fresh plan.
func applyCommandOutOfDateMessage(database, environment string, command string) string {
	return fmt.Sprintf("The plan this apply made for %s in %s is no longer the pending confirmation: the lock was released or another command pinned another plan. This command changed nothing. Comment %s to make a fresh plan.",
		ui.CodeSpan(database), ui.CodeSpan(environment), ui.CodeSpan(command))
}

// applyPinIntact reports whether the live lock still pins the plan a delivery
// recorded, under the owner it recorded it for.
func applyPinIntact(lock *storage.Lock, progress *storage.WebhookCommandProgress) bool {
	return lock != nil &&
		lock.Owner == progress.LockOwner &&
		lock.PendingPlanID == progress.PlanID
}

// resumeApplyCommand drives an apply delivery an earlier attempt already
// pinned and recorded for apply-confirm. It never plans again and never pins:
// the recorded plan is the only one this delivery may offer for confirmation.
//
//   - A lock that no longer pins the recorded plan under the recorded owner
//     means the operator unlocked or another command pinned since, so the
//     attempt answers that the plan is out of date.
//   - A pin whose comment was recorded as posted completes silently. This
//     includes an apply-confirm that started from it: the pin stays on the
//     lock while that apply runs.
//   - Otherwise the pending confirmation's comment is posted again from the
//     stored plan.
func (h *Handler) resumeApplyCommand(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, installationID int64, requestedBy string, schemaResult *ghclient.SchemaRequestResult, result CommandResult) (bool, error) {
	progress := result.Delivery.CommandProgress
	database, dbType, environment := schemaResult.Database, schemaResult.Type, result.Environment
	attrs := []any{"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment,
		"command", action.Apply, "plan_id", progress.PlanID, "delivery_id", result.DeliveryID}
	stor := h.service.Storage()
	lock, err := stor.Locks().Get(ctx, database, dbType)
	if err != nil {
		h.logger.Error("failed to read the lock an earlier attempt pinned the apply's plan on; the delivery stays retryable", append(attrs, "error", err)...)
		return true, fmt.Errorf("apply command read lock for recorded plan %s %s#%d database %s: %w", progress.PlanID, repo, pr, database, err)
	}
	if !applyPinIntact(lock, progress) {
		h.logger.Info("apply delivery re-driven after its pinned plan stopped being the pending confirmation; answering that the plan is out of date and leaving the lock as it is",
			append(attrs, "lock_owner", progress.LockOwner, "lock_present", lock != nil)...)
		h.postCommandError(repo, pr, installationID, action.Apply, environment, requestedBy,
			applyCommandOutOfDateMessage(database, environment, templates.ApplyCommand(environment, result.Database, applyCommandOptionsOf(result))))
		return false, nil
	}
	if progress.CommentPostedAt != nil {
		h.logger.Info("apply delivery re-driven after its pending confirmation comment was posted; completing without posting again",
			append(attrs, "comment_id", progress.CommentID)...)
		return false, nil
	}
	// A post that was started but never recorded as landed may or may not be
	// on the PR. Posting again risks a duplicate comment; not posting risks a
	// pinned plan nobody was shown, which apply-confirm would still run. A
	// duplicate is the lesser harm, so the comment is posted again.
	body, rebuildable, err := h.storedPendingConfirmationComment(ctx, client, repo, pr, schemaResult, lock, progress.PlanID, requestedBy, result)
	if err != nil {
		h.logger.Error("failed to rebuild the pending confirmation comment from storage; the delivery stays retryable", append(attrs, "error", err)...)
		return true, fmt.Errorf("apply command rebuild comment for recorded plan %s %s#%d: %w", progress.PlanID, repo, pr, err)
	}
	if !rebuildable {
		// The comment disclosed what storage does not keep, so a rebuilt one
		// would show less than apply-confirm runs. The pin does not outlive a
		// comment nobody may have seen, so it is released and the retry plans
		// from the top.
		h.logger.Warn("apply delivery re-driven before its pending confirmation comment was recorded as posted, and that comment cannot be rebuilt from storage; releasing the pin so the retry plans again",
			attrs...)
		h.releaseApplyLockIfIntentUnchanged(ctx, repo, pr, database, dbType, environment, progress.PlanID, "pending confirmation comment cannot be rebuilt from storage")
		h.clearDeliveryCommandPlan(ctx, result.Delivery, attrs)
		return true, fmt.Errorf("apply command recorded plan %s %s#%d: its pending confirmation comment cannot be rebuilt from storage, so the pin was released to plan again", progress.PlanID, repo, pr)
	}
	h.logger.Info("apply delivery re-driven before its pending confirmation comment was recorded as posted; posting it again from the stored plan",
		append(attrs, "comment_posting_started", progress.CommentPostingAt != nil)...)
	if err := h.postRecordedPendingConfirmation(ctx, repo, pr, installationID, result.Delivery, database, dbType, environment, progress.PlanID, body,
		"re-driven pending confirmation post failure"); err != nil {
		return true, fmt.Errorf("apply command post recorded plan %s %s#%d: %w", progress.PlanID, repo, pr, err)
	}
	return false, nil
}

// storedPendingConfirmationComment renders the pending confirmation comment
// for a stored plan of one target. It keeps what apply-confirm runs and gates
// on: the statements and unsafe changes from the stored plan, and the lock.
// Lint warnings and the reason the apply stopped, such as how the plan differs
// from the one the PR showed, are not stored with a plan, so the comment omits
// the warnings and its heading says only that it is posted again. It reports
// false when the first comment disclosed something apply-confirm would act on
// that storage does not keep: the plans of the other rollout targets, or an
// unfinished copy the apply discards.
func (h *Handler) storedPendingConfirmationComment(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, schemaResult *ghclient.SchemaRequestResult, lock *storage.Lock, planID, requestedBy string, result CommandResult) (string, bool, error) {
	if len(lock.DisclosedCopies) > 0 {
		return "", false, nil
	}
	plan, err := h.service.Storage().Plans().Get(ctx, planID)
	if err != nil {
		return "", false, fmt.Errorf("load pinned plan %s: %w", planID, err)
	}
	if plan == nil {
		return "", false, nil
	}
	members, err := h.service.MemberPlansForReviewRound(ctx, plan, plan.Environment)
	if err != nil {
		return "", false, fmt.Errorf("load the other targets' plans of pinned plan %s: %w", planID, err)
	}
	if len(members) > 0 {
		return "", false, nil
	}
	planned := *schemaResult
	planned.HeadSHA = plan.HeadSHA
	planResp := api.PlanContentFromStorage(plan)
	commentData := h.commandPlanCommentData(&planned, planResp, nil, plan.Environment, requestedBy, result)
	commentData.ScopedDatabase = result.Database
	commentData.Target = narrowedTarget(planResp, result.Target)
	h.annotateAttributedChanges(ctx, client, &commentData, planResp, nil, repo, pr, plan.Environment)
	commentData.UnsafeChanges = rollbackPlanUnsafeChanges(plan)
	commentData.HasUnsafeChanges = len(commentData.UnsafeChanges) > 0
	commentData.IsLocked = true
	commentData.LockOwner = lock.Owner
	commentData.LockAcquired = lock.CreatedAt.UTC().Format("2006-01-02 15:04:05 UTC")
	commentData.DeferCutover = result.DeferCutover
	commentData.SkipRevert = result.SkipRevert
	commentData.AllowUnsafe = result.AllowUnsafe
	commentData.PendingManualConfirmation = true
	commentData.PausedApplyCause = &templates.PausedApplyCauseData{
		Heading: "This apply is waiting for confirmation, and SchemaBot posted this comment again because it could not confirm the first one reached the PR",
	}
	return templates.RenderPlanComment(commentData), true, nil
}
