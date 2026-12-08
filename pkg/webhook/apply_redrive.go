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
// is marked on the delivery before it is made, under the delivery's lease, so
// an attempt another driver displaced posts nothing and leaves the pin for the
// attempt that holds the delivery, which resumes from the record. A post that
// fails for any other reason releases the pin and clears the record, so the
// retry plans from the top.
func (h *Handler) postRecordedPendingConfirmation(
	ctx context.Context, repo string, pr int, installationID int64, delivery *storage.WebhookEvent,
	database, dbType, environment, planID, body, reason string,
) error {
	attrs := []any{"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment, "plan_id", planID, "reason", reason}
	if delivery != nil {
		attrs = append(attrs, "delivery_id", delivery.DeliveryID)
	}
	commentID, err := h.publishPlans(ctx, []string{planID}, func() (int64, error) {
		if delivery != nil {
			if err := h.webhookEventStore().MarkCommandCommentPosting(ctx, delivery.ID, delivery.LeaseToken, storage.WebhookCommandCommentPendingConfirmation); err != nil {
				return 0, fmt.Errorf("mark pending confirmation comment posting on delivery %s: %w", delivery.DeliveryID, err)
			}
		}
		return h.postCommentReportingID(repo, pr, installationID, body)
	}, attrs...)
	if err != nil {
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

// recordAutomaticApplyPlan records the plan an automatic apply pinned on its
// durable delivery before the apply is announced or run, so an attempt that
// stops before the apply is stored is resumed from the record as a pending
// confirmation instead of being planned and run again. The write is
// lease-fenced, so it also stops an attempt another driver displaced. On any
// failure nothing has been posted or run for this plan and nothing names its
// pin, so the pin is released and the command stays retryable.
func (h *Handler) recordAutomaticApplyPlan(ctx context.Context, repo string, pr int, database, dbType, environment, planID string, delivery *storage.WebhookEvent) error {
	if delivery == nil {
		return nil
	}
	err := h.webhookEventStore().RecordCommandPlan(ctx, delivery.ID, delivery.LeaseToken, storage.WebhookCommandPlan{
		PlanID:    planID,
		LockOwner: fmt.Sprintf("%s#%d", repo, pr),
	})
	if err == nil {
		return nil
	}
	attrs := []any{"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment,
		"plan_id", planID, "delivery_id", delivery.DeliveryID, "error", err}
	if isWebhookEventLeaseGone(err) {
		h.logger.Warn("automatic apply not run: another driver owns the delivery and plans it again; releasing this attempt's pin", attrs...)
	} else {
		h.logger.Error("automatic apply not run: could not record its plan on the delivery; releasing the pin and staying retryable", attrs...)
	}
	h.releaseApplyLockIfIntentUnchanged(ctx, repo, pr, database, dbType, environment, planID, "recording the automatic apply's plan on the delivery failed")
	return fmt.Errorf("apply command record automatic apply plan %s on delivery %s %s#%d: %w", planID, delivery.DeliveryID, repo, pr, err)
}

// markAutomaticApplyCommentPosting records on a durable delivery that the
// comment announcing its automatic apply is about to be posted. The comment is
// posted only when this returns nil.
func (h *Handler) markAutomaticApplyCommentPosting(ctx context.Context, delivery *storage.WebhookEvent) error {
	if delivery == nil {
		return nil
	}
	if err := h.webhookEventStore().MarkCommandCommentPosting(ctx, delivery.ID, delivery.LeaseToken, storage.WebhookCommandCommentAutomaticApply); err != nil {
		return fmt.Errorf("mark automatic apply comment posting on delivery %s: %w", delivery.DeliveryID, err)
	}
	return nil
}

// handOverDeliveryToApply records on a durable delivery that the comment
// announcing its automatic apply was posted, when it was, and then that the
// recorded plan is handed over to run. The apply runs only when the hand-over
// is recorded. Both writes are lease-fenced, so an attempt another driver
// displaced runs nothing. A failure leaves the pin and the record in place:
// the attempt that holds the delivery finds no apply stored against the pin
// and asks for apply-confirm rather than running the apply on its own.
func (h *Handler) handOverDeliveryToApply(ctx context.Context, repo string, pr int, database, dbType, environment, planID string, delivery *storage.WebhookEvent, commentID int64) error {
	if delivery == nil {
		return nil
	}
	attrs := []any{"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment,
		"plan_id", planID, "delivery_id", delivery.DeliveryID}
	events := h.webhookEventStore()
	if commentID != 0 {
		if err := events.MarkCommandCommentPosted(ctx, delivery.ID, delivery.LeaseToken, commentID); err != nil {
			if isWebhookEventLeaseGone(err) {
				h.logger.Warn("automatic apply not run: another driver owns the delivery and asks for apply-confirm instead; the pin stays",
					append(attrs, "comment_id", commentID, "error", err)...)
				return fmt.Errorf("apply command record automatic apply comment %d on delivery %s %s#%d: %w", commentID, delivery.DeliveryID, repo, pr, err)
			}
			// The hand-over below is what decides whether the apply runs, so
			// a comment whose post could not be recorded does not stop it.
			h.logger.Error("automatic apply comment posted, but recording it on the delivery failed; the apply still runs once its hand-over is recorded",
				append(attrs, "comment_id", commentID, "error", err)...)
		}
	}
	if err := events.MarkCommandHandedOver(ctx, delivery.ID, delivery.LeaseToken); err != nil {
		if isWebhookEventLeaseGone(err) {
			h.logger.Warn("automatic apply not run: another driver owns the delivery and asks for apply-confirm instead; the pin stays",
				append(attrs, "error", err)...)
		} else {
			h.logger.Error("automatic apply not run: could not record its hand-over on the delivery; the pin stays and the re-drive asks for apply-confirm",
				append(attrs, "error", err)...)
		}
		return fmt.Errorf("apply command hand over delivery %s to the apply of plan %s %s#%d: %w", delivery.DeliveryID, planID, repo, pr, err)
	}
	return nil
}

// recordDowngradedConfirmation records on a durable delivery the re-plan an
// automatic apply stopped on, with the pin it moves the confirmation from, and
// marks the comment about to ask for apply-confirm against it. The comment is
// posted only when this returns nil, so an attempt another driver displaced
// posts nothing and moves no pin; the attempt that holds the delivery resumes
// from whichever plan this one last recorded.
func (h *Handler) recordDowngradedConfirmation(ctx context.Context, repo string, pr int, delivery *storage.WebhookEvent, postedPlanID, planID string) error {
	events := h.webhookEventStore()
	if err := events.RecordCommandPlan(ctx, delivery.ID, delivery.LeaseToken, storage.WebhookCommandPlan{
		PlanID:             planID,
		PriorPendingPlanID: postedPlanID,
		LockOwner:          fmt.Sprintf("%s#%d", repo, pr),
	}); err != nil {
		return fmt.Errorf("record re-plan %s replacing pin %s on delivery %s: %w", planID, postedPlanID, delivery.DeliveryID, err)
	}
	if err := events.MarkCommandCommentPosting(ctx, delivery.ID, delivery.LeaseToken, storage.WebhookCommandCommentPendingConfirmation); err != nil {
		return fmt.Errorf("mark pending confirmation comment posting for re-plan %s on delivery %s: %w", planID, delivery.DeliveryID, err)
	}
	return nil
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

// Headings of a pending confirmation comment a re-drive rebuilds from
// storage, one for each thing the earlier attempt recorded it was posting.
const (
	repostedConfirmationHeading = "This apply is waiting for confirmation, and SchemaBot posted this comment again because it could not confirm the first one reached the PR"
	unknownCommentHeading       = "This apply is waiting for confirmation, and SchemaBot posted this comment because it could not tell which comment about this plan reached the PR"
)

// interruptedAutomaticApplyHeading heads the pending confirmation a re-drive
// posts in place of an automatic apply that was interrupted before its apply
// was stored.
func interruptedAutomaticApplyHeading(environment string) string {
	return "This automatic apply was interrupted before it started and did not run, so it now waits for " +
		ui.CodeSpan("schemabot apply-confirm -e "+environment)
}

// resumeApplyCommand drives an apply delivery an earlier attempt already
// pinned and recorded. It never plans again, never pins, and never runs an
// apply: the recorded plan is the only one this delivery may offer, and only
// for confirmation. The comment kind the earlier attempt recorded says which
// comment the PR may show.
//
//   - A pending confirmation resumes as one (resumeApplyConfirmation).
//   - An automatic apply, or a comment of unknown kind, resumes as an apply
//     that may have been created (resumeUnconfirmedApply).
func (h *Handler) resumeApplyCommand(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, installationID int64, requestedBy string, schemaResult *ghclient.SchemaRequestResult, result CommandResult) (bool, error) {
	progress := result.Delivery.CommandProgress
	database, dbType := schemaResult.Database, schemaResult.Type
	attrs := []any{"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", result.Environment,
		"command", action.Apply, "plan_id", progress.PlanID, "delivery_id", result.DeliveryID, "comment_kind", string(progress.CommentKind)}
	lock, err := h.service.Storage().Locks().Get(ctx, database, dbType)
	if err != nil {
		h.logger.Error("failed to read the lock an earlier attempt pinned the apply's plan on; the delivery stays retryable", append(attrs, "error", err)...)
		return true, fmt.Errorf("apply command read lock for recorded plan %s %s#%d database %s: %w", progress.PlanID, repo, pr, database, err)
	}
	if progress.CommentKind == storage.WebhookCommandCommentPendingConfirmation {
		return h.resumeApplyConfirmation(ctx, client, repo, pr, installationID, requestedBy, schemaResult, result, lock, attrs)
	}
	return h.resumeUnconfirmedApply(ctx, client, repo, pr, installationID, requestedBy, schemaResult, result, lock, attrs)
}

// resumeApplyConfirmation resumes a delivery whose earlier attempt was posting
// a pending confirmation.
//
//   - A lock that no longer pins the recorded plan under the recorded owner
//     means the operator unlocked or another command pinned since, so the
//     attempt answers that the plan is out of date.
//   - A pin whose comment was recorded as posted completes silently. This
//     includes an apply-confirm that started from it: the pin stays on the
//     lock while that apply runs.
//   - Otherwise the pending confirmation's comment is posted again from the
//     stored plan.
func (h *Handler) resumeApplyConfirmation(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, installationID int64, requestedBy string, schemaResult *ghclient.SchemaRequestResult, result CommandResult, lock *storage.Lock, attrs []any) (bool, error) {
	progress := result.Delivery.CommandProgress
	if !applyPinIntact(lock, progress) {
		h.answerApplyPinOutOfDate(repo, pr, installationID, requestedBy, schemaResult.Database, result, lock, attrs)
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
	h.logger.Info("apply delivery re-driven before its pending confirmation comment was recorded as posted; posting it again from the stored plan",
		append(attrs, "comment_posting_started", progress.CommentPostingAt != nil)...)
	return h.postStoredPendingConfirmation(ctx, client, repo, pr, installationID, requestedBy, schemaResult, result, lock, repostedConfirmationHeading, attrs)
}

// resumeUnconfirmedApply resumes a delivery whose earlier attempt recorded
// an automatic apply, or a comment of unknown kind, which a release that did
// not record the kind leaves. Either may have gone on to create the apply,
// and the applies created against the recorded pin tell whether it did.
//
//   - An apply stored against the pin means it ran, so the attempt completes
//     silently: the apply's own progress comment and check answer the PR.
//   - A lock that no longer pins the recorded plan under the recorded owner
//     answers that the plan is out of date, as a pending confirmation does.
//   - Otherwise no apply exists, and none is run now: the PR may show a
//     comment announcing an apply that never started, or no comment at all,
//     and running it this late would apply a plan nobody may still be
//     watching. The pinned plan is posted from storage as a pending
//     confirmation instead, whatever the earlier attempt recorded about its
//     comment, so the operator decides with apply-confirm.
func (h *Handler) resumeUnconfirmedApply(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, installationID int64, requestedBy string, schemaResult *ghclient.SchemaRequestResult, result CommandResult, lock *storage.Lock, attrs []any) (bool, error) {
	progress := result.Delivery.CommandProgress
	if lock != nil {
		applies, err := h.service.Storage().Applies().GetByLockAndPendingPlan(ctx, lock.ID, progress.PlanID)
		if err != nil {
			h.logger.Error("failed to look up the apply an earlier attempt may have created from its pinned plan; the delivery stays retryable", append(attrs, "error", err)...)
			return true, fmt.Errorf("apply command look up applies of recorded plan %s %s#%d: %w", progress.PlanID, repo, pr, err)
		}
		if len(applies) > 0 {
			h.logger.Info("apply delivery re-driven after its apply was stored; completing without posting, since the apply's own comment and check answer the PR",
				append(attrs, "apply_id", applies[0].ApplyIdentifier, "handed_over", progress.HandedOverAt != nil)...)
			return false, nil
		}
	}
	if !applyPinIntact(lock, progress) {
		h.answerApplyPinOutOfDate(repo, pr, installationID, requestedBy, schemaResult.Database, result, lock, attrs)
		return false, nil
	}
	heading := unknownCommentHeading
	if progress.CommentKind == storage.WebhookCommandCommentAutomaticApply {
		heading = interruptedAutomaticApplyHeading(result.Environment)
	}
	h.logger.Info("apply delivery re-driven with no apply stored against its pinned plan; asking for apply-confirm instead of running the apply",
		append(attrs, "comment_posting_started", progress.CommentPostingAt != nil, "comment_posted", progress.CommentPostedAt != nil,
			"handed_over", progress.HandedOverAt != nil)...)
	return h.postStoredPendingConfirmation(ctx, client, repo, pr, installationID, requestedBy, schemaResult, result, lock, heading, attrs)
}

// answerApplyPinOutOfDate answers a re-driven apply whose recorded plan the
// lock no longer pins under the recorded owner, and leaves the lock as it is.
func (h *Handler) answerApplyPinOutOfDate(repo string, pr int, installationID int64, requestedBy, database string, result CommandResult, lock *storage.Lock, attrs []any) {
	progress := result.Delivery.CommandProgress
	h.logger.Info("apply delivery re-driven after its pinned plan stopped being the pending confirmation; answering that the plan is out of date and leaving the lock as it is",
		append(attrs, "lock_owner", progress.LockOwner, "lock_present", lock != nil)...)
	h.postCommandError(repo, pr, installationID, action.Apply, result.Environment, requestedBy,
		applyCommandOutOfDateMessage(database, result.Environment, templates.ApplyCommand(result.Environment, result.Database, applyCommandOptionsOf(result))))
}

// postStoredPendingConfirmation posts the recorded plan's pending
// confirmation, rebuilt from storage under heading, for a pin the caller
// found intact.
func (h *Handler) postStoredPendingConfirmation(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, installationID int64, requestedBy string, schemaResult *ghclient.SchemaRequestResult, result CommandResult, lock *storage.Lock, heading string, attrs []any) (bool, error) {
	progress := result.Delivery.CommandProgress
	database, dbType, environment := schemaResult.Database, schemaResult.Type, result.Environment
	body, rebuildable, err := h.storedPendingConfirmationComment(ctx, client, repo, pr, schemaResult, lock, progress.PlanID, requestedBy, result, heading)
	if err != nil {
		h.logger.Error("failed to rebuild the pending confirmation comment from storage; the delivery stays retryable", append(attrs, "error", err)...)
		return true, fmt.Errorf("apply command rebuild comment for recorded plan %s %s#%d: %w", progress.PlanID, repo, pr, err)
	}
	if !rebuildable {
		// The comment disclosed what storage does not keep, so a rebuilt one
		// would show less than apply-confirm runs. The pin does not outlive a
		// comment nobody may have seen, so it is released. The delivery is not
		// retried: a retry plans from the top, and a plan with nothing to stop
		// for runs as an automatic apply, which a late re-drive must never
		// start without a human. The operator is told to apply again instead.
		h.logger.Warn("apply delivery re-driven, and the pending confirmation comment of its pinned plan cannot be rebuilt from storage; releasing the pin and answering that the plan is out of date",
			attrs...)
		h.releaseApplyLockIfIntentUnchanged(ctx, repo, pr, database, dbType, environment, progress.PlanID, "pending confirmation comment cannot be rebuilt from storage")
		h.clearDeliveryCommandPlan(ctx, result.Delivery, attrs)
		h.postCommandError(repo, pr, installationID, action.Apply, environment, requestedBy,
			applyCommandOutOfDateMessage(database, environment, templates.ApplyCommand(environment, result.Database, applyCommandOptionsOf(result))))
		return false, nil
	}
	if err := h.postRecordedPendingConfirmation(ctx, repo, pr, installationID, result.Delivery, database, dbType, environment, progress.PlanID, body,
		"re-driven pending confirmation post failure"); err != nil {
		return true, fmt.Errorf("apply command post recorded plan %s %s#%d: %w", progress.PlanID, repo, pr, err)
	}
	return false, nil
}

// storedPendingConfirmationComment renders the pending confirmation comment
// for a stored plan of one target. Lint warnings and the reason the apply
// stopped are not stored with a plan, so the comment omits the warnings and
// says only why it is posted now, under heading; the statements and unsafe
// changes, which apply-confirm gates on, come from the stored plan. It reports
// false when the first comment disclosed something storage does not keep: the
// plans of the other rollout targets, or an unfinished copy the apply
// discards.
func (h *Handler) storedPendingConfirmationComment(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, schemaResult *ghclient.SchemaRequestResult, lock *storage.Lock, planID, requestedBy string, result CommandResult, heading string) (string, bool, error) {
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
	commentData.PausedApplyCause = &templates.PausedApplyCauseData{Heading: heading}
	return templates.RenderPlanComment(commentData), true, nil
}
