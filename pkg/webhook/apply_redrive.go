package webhook

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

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
	ctx context.Context, repo string, pr int, installationID int64, requestedBy string, result CommandResult,
	database, dbType, environment, planID, body, reason string,
) (bool, error) {
	if delivery := result.Delivery; delivery != nil {
		if err := h.webhookEventStore().RecordCommandPlan(ctx, delivery.ID, delivery.LeaseToken, storage.WebhookCommandPlan{
			PlanID:    planID,
			LockOwner: fmt.Sprintf("%s#%d", repo, pr),
		}); err != nil {
			h.logger.Error("failed to record the pending confirmation's plan on the delivery; releasing the lock, whose pin no later attempt could find",
				"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment,
				"plan_id", planID, "delivery_id", delivery.DeliveryID, "reason", reason, "error", err)
			h.restoreApplyLock(ctx, applyLockPin{repo: repo, pr: pr, database: database, dbType: dbType, environment: environment,
				planID: planID, found: result.LockFound}, reason)
			return true, fmt.Errorf("record pending confirmation plan %s on delivery %s %s#%d: %w", planID, delivery.DeliveryID, repo, pr, err)
		}
	}
	_, retry, err := h.postRecordedPendingConfirmation(ctx, repo, pr, installationID, requestedBy, result, database, dbType, environment, planID, body, reason, false)
	return retry, err
}

// postRecordedPendingConfirmation posts the pending confirmation's comment for
// a plan already pinned and, on a durable delivery, already recorded. The post
// is marked on the delivery before anything else is written for it, under the
// delivery's lease, so an attempt another driver displaced writes nothing to
// the plan and posts nothing, and leaves the pin for the attempt that holds
// the delivery, which resumes from the record.
//
// A post that fails for any other reason depends on keepPinOnFailure. On a
// first attempt it is false: the pin is released, unless an apply already runs
// under it, and the record is cleared, so the retry plans from the top. A
// re-drive sets it, since planning from the top there could run an automatic
// apply nobody is watching: the pin and the record stay, and the retry resumes
// the same record and posts the comment again.
//
// The pin is read again just before the post: an operator who unlocked, or a
// command that pinned another plan, since this attempt pinned or checked it
// gets the out-of-date answer instead of a confirmation for a plan the lock no
// longer offers.
//
// It returns the posted comment's ID, zero when no confirmation was posted.
func (h *Handler) postRecordedPendingConfirmation(
	ctx context.Context, repo string, pr int, installationID int64, requestedBy string, result CommandResult,
	database, dbType, environment, planID, body, reason string, keepPinOnFailure bool,
) (int64, bool, error) {
	delivery := result.Delivery
	lockOwner := fmt.Sprintf("%s#%d", repo, pr)
	attrs := []any{"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment, "plan_id", planID, "reason", reason}
	if delivery != nil {
		attrs = append(attrs, "delivery_id", delivery.DeliveryID)
	}
	notPosted := func(err error) (int64, bool, error) {
		// A displaced attempt shares the recorded plan with the attempt that
		// now holds the delivery, so a release keyed on the plan alone would
		// take that attempt's pin. Its own failure proves nothing about the
		// lease, so the lease is checked before anything is released.
		if isWebhookEventLeaseGone(err) || (delivery != nil && h.deliveryDisplaced(ctx, delivery)) {
			h.logger.Warn("pending confirmation comment not posted: another driver owns the delivery and resumes it from the recorded plan, so the pin stays",
				append(attrs, "error", err)...)
			return 0, true, err
		}
		if keepPinOnFailure {
			h.logger.Error("failed to post the re-driven pending confirmation comment; the pin and the recorded plan stay, so the retry resumes them and posts the comment again instead of planning from the top",
				append(attrs, "error", err)...)
			return 0, true, err
		}
		h.logger.Error("failed to post the comment the pending confirmation is confirmed against, so the confirmation is withdrawn rather than left recording consent for a disclosure that was never shown",
			append(attrs, "error", err)...)
		h.withdrawUnpostedConfirmation(ctx, applyLockPin{repo: repo, pr: pr, database: database, dbType: dbType, environment: environment,
			planID: planID, found: result.LockFound}, reason, delivery)
		return 0, true, err
	}
	if delivery != nil {
		// Marked before the plan's own posting record: a displaced attempt
		// that cleared that record on its way out would erase the mark of the
		// attempt that holds the delivery.
		if err := h.webhookEventStore().MarkCommandCommentPosting(ctx, delivery.ID, delivery.LeaseToken, storage.WebhookCommandCommentPendingConfirmation); err != nil {
			return notPosted(fmt.Errorf("mark pending confirmation comment posting on delivery %s: %w", delivery.DeliveryID, err))
		}
	}
	lock, err := h.service.Storage().Locks().Get(ctx, database, dbType)
	if err != nil {
		h.logger.Error("failed to read the lock again before posting the pending confirmation; the pin stays and the delivery stays retryable",
			append(attrs, "error", err)...)
		return 0, true, fmt.Errorf("read lock before posting pending confirmation plan %s %s#%d: %w", planID, repo, pr, err)
	}
	if lock == nil || lock.Owner != lockOwner || lock.PendingPlanID != planID {
		h.logger.Info("the pending confirmation's plan stopped being pinned before its comment was posted; answering that the plan is out of date and leaving the lock as it is",
			append(attrs, "lock_present", lock != nil)...)
		retry, err := h.answerApplyOutOfDate(repo, pr, installationID, requestedBy, environment, database, result)
		return 0, retry, err
	}
	commentID, err := h.publishPlans(ctx, []string{planID}, nil, func() (int64, error) {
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
	return commentID, false, nil
}

// withdrawUnpostedConfirmation withdraws a pending confirmation whose comment
// was not posted. A lock the PR held before the command keeps being held,
// pinned to the plan it carried then (OW-13); a lock the command took is
// released, unless an apply already runs under it. Once the pin is withdrawn
// the delivery's record of it is cleared, so the retry plans from the top.
func (h *Handler) withdrawUnpostedConfirmation(ctx context.Context, pin applyLockPin, reason string, delivery *storage.WebhookEvent) {
	attrs := pin.logAttrs(reason)
	if delivery != nil {
		attrs = append(attrs, "delivery_id", delivery.DeliveryID)
	}
	var withdrawn bool
	if pin.found != nil {
		_, withdrawn = h.restoreApplyLock(ctx, pin, reason)
	} else {
		withdrawn = h.releaseUnusedApplyPin(ctx, pin.database, pin.dbType, pin.owner(), pin.planID, attrs)
	}
	if withdrawn {
		h.clearDeliveryCommandPlan(ctx, delivery, attrs)
	}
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
// pin, so the lock is put back the way the command found it and the command
// stays retryable.
func (h *Handler) recordAutomaticApplyPlan(ctx context.Context, pin applyLockPin, delivery *storage.WebhookEvent) error {
	if delivery == nil {
		return nil
	}
	err := h.webhookEventStore().RecordCommandPlan(ctx, delivery.ID, delivery.LeaseToken, storage.WebhookCommandPlan{
		PlanID:    pin.planID,
		LockOwner: pin.owner(),
	})
	if err == nil {
		return nil
	}
	attrs := append(pin.logAttrs("recording the automatic apply's plan on the delivery failed"), "delivery_id", delivery.DeliveryID, "error", err)
	if isWebhookEventLeaseGone(err) {
		h.logger.Warn("automatic apply not run: another driver owns the delivery and plans it again; withdrawing this attempt's pin", attrs...)
	} else {
		h.logger.Error("automatic apply not run: could not record its plan on the delivery; withdrawing the pin and staying retryable", attrs...)
	}
	h.restoreApplyLock(ctx, pin, "recording the automatic apply's plan on the delivery failed")
	return fmt.Errorf("apply command record automatic apply plan %s on delivery %s %s#%d: %w", pin.planID, delivery.DeliveryID, pin.repo, pin.pr, err)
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
// automatic apply stopped on, in place of the pin it moves the confirmation
// from, and marks the comment about to ask for apply-confirm against it. The
// comment is posted only when this returns nil, so an attempt another driver
// displaced posts nothing and moves no pin; the attempt that holds the
// delivery resumes from whichever plan this one last recorded.
func (h *Handler) recordDowngradedConfirmation(ctx context.Context, repo string, pr int, delivery *storage.WebhookEvent, postedPlanID, planID string) error {
	events := h.webhookEventStore()
	if err := events.RecordCommandPlan(ctx, delivery.ID, delivery.LeaseToken, storage.WebhookCommandPlan{
		PlanID:    planID,
		LockOwner: fmt.Sprintf("%s#%d", repo, pr),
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

// interruptedApplyStillUnanswered reports whether a delivery handed over to an
// automatic apply has an attempt to post its pending confirmation that was
// never recorded as posted. Only an automatic apply records a hand-over, and
// recording a new plan clears it, so the confirmation is the one a re-drive
// posts in place of that apply.
func interruptedApplyStillUnanswered(progress *storage.WebhookCommandProgress) bool {
	return progress.HandedOverAt != nil &&
		progress.CommentKind == storage.WebhookCommandCommentPendingConfirmation &&
		progress.CommentPostedAt == nil
}

// postedCommentOfUnknownKind reports whether the earlier attempt recorded its
// plan comment as posted, and handed nothing over, but its record does not say
// which comment that was. A row an earlier release wrote reads this way, since
// that release did not bind the comment kind to its plan. The PR shows the
// comment, which may be a pending confirmation the operator can still confirm,
// so a re-drive and the stuck-row sweep must not answer as if nothing was
// shown.
func postedCommentOfUnknownKind(progress *storage.WebhookCommandProgress) bool {
	return progress.HandedOverAt == nil && !progress.CommentKind.Valid() && progress.CommentPostedAt != nil
}

// resumeApplyCommand drives an apply delivery an earlier attempt already
// pinned and recorded. It never plans again, never pins, and never runs an
// apply: the recorded plan is the only one this delivery may offer, and only
// for confirmation. The comment kind the earlier attempt recorded says which
// comment the PR may show.
//
//   - A pending confirmation resumes as one (resumeApplyConfirmation), unless
//     the delivery was handed over to an automatic apply and that
//     confirmation was never recorded as posted: a re-drive that failed to
//     post the confirmation for an interrupted automatic apply leaves that.
//   - An automatic apply, a comment of unknown kind, or that unposted
//     confirmation resumes as an apply that may have been created
//     (resumeUnconfirmedApply).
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
	if progress.CommentKind == storage.WebhookCommandCommentPendingConfirmation && !interruptedApplyStillUnanswered(progress) {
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
		return h.answerApplyPinOutOfDate(repo, pr, installationID, requestedBy, schemaResult.Database, result, lock, attrs)
	}
	if progress.CommentPostedAt != nil {
		h.logger.Info("apply delivery re-driven after its pending confirmation comment was posted; completing without posting again",
			append(attrs, "comment_id", progress.CommentID)...)
		return false, nil
	}
	// The comment can land without its post being recorded, and an operator
	// who saw it may already have confirmed. The pin stays on the lock while
	// that apply runs, so asking again would offer a plan that is already
	// running.
	started, err := h.applyStartedFromPlan(ctx, lock.ID, progress.PlanID)
	if err != nil {
		h.logger.Error("failed to check whether an apply already started from the recorded plan; the delivery stays retryable", append(attrs, "error", err)...)
		return true, fmt.Errorf("apply command check applies of recorded plan %s %s#%d: %w", progress.PlanID, repo, pr, err)
	}
	if started {
		h.logger.Info("apply delivery re-driven after an apply already started from its recorded plan; completing without posting the confirmation again",
			attrs...)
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
		return h.answerApplyPinOutOfDate(repo, pr, installationID, requestedBy, schemaResult.Database, result, lock, attrs)
	}
	heading := unknownCommentHeading
	if progress.CommentKind == storage.WebhookCommandCommentAutomaticApply || interruptedApplyStillUnanswered(progress) {
		heading = interruptedAutomaticApplyHeading(result.Environment)
	}
	h.logger.Info("apply delivery re-driven with no apply stored against its pinned plan; asking for apply-confirm instead of running the apply",
		append(attrs, "comment_posting_started", progress.CommentPostingAt != nil, "comment_posted", progress.CommentPostedAt != nil,
			"handed_over", progress.HandedOverAt != nil)...)
	return h.postStoredPendingConfirmation(ctx, client, repo, pr, installationID, requestedBy, schemaResult, result, lock, heading, attrs)
}

// answerApplyPinOutOfDate answers a re-driven apply whose recorded plan the
// lock no longer pins under the recorded owner, and leaves the lock as it is.
func (h *Handler) answerApplyPinOutOfDate(repo string, pr int, installationID int64, requestedBy, database string, result CommandResult, lock *storage.Lock, attrs []any) (bool, error) {
	progress := result.Delivery.CommandProgress
	h.logger.Info("apply delivery re-driven after its pinned plan stopped being the pending confirmation; answering that the plan is out of date and leaving the lock as it is",
		append(attrs, "lock_owner", progress.LockOwner, "lock_present", lock != nil)...)
	return h.answerApplyOutOfDate(repo, pr, installationID, requestedBy, result.Environment, database, result)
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
		return h.answerUnrebuildableConfirmation(ctx, client, repo, pr, installationID, requestedBy, schemaResult, result, attrs)
	}
	// The announcement's ID comes from the record this attempt was claimed
	// with. The post's own posting mark clears it from storage.
	announcementID := interruptedAnnouncementID(progress)
	confirmationID, retry, err := h.postRecordedPendingConfirmation(ctx, repo, pr, installationID, requestedBy, result, database, dbType, environment, progress.PlanID, body,
		"re-driven pending confirmation post failure", true)
	if err != nil {
		return retry, fmt.Errorf("apply command post recorded plan %s %s#%d: %w", progress.PlanID, repo, pr, err)
	}
	foldAttrs := append(slices.Clip(attrs), "confirmation_comment_id", confirmationID)
	if confirmationID == 0 {
		h.logger.Info("the re-drive posted no pending confirmation, so the automatic apply announcement is left as it was posted",
			append(foldAttrs, "announcement_comment_id", announcementID)...)
		return retry, nil
	}
	h.foldInterruptedAnnouncement(ctx, client, repo, announcementID, func(previousBody string) string {
		return templates.RenderInterruptedAutomaticApplyComment(templates.SupersededProgressData{Repo: repo, PR: pr, NewCommentID: confirmationID, PreviousBody: previousBody})
	}, "under a pointer to its pending confirmation", foldAttrs)
	return retry, nil
}

// answerUnrebuildableConfirmation answers a re-drive whose pending
// confirmation cannot be rebuilt from storage, because the comment disclosed
// what storage does not keep, so a rebuilt one would show less than
// apply-confirm runs.
//
// A comment of unknown kind recorded as posted is on the PR already, and the
// operator can still confirm it, so the re-drive keeps the pin and posts
// nothing.
//
// Otherwise the pin does not outlive a comment nobody may have seen, so it is
// withdrawn. The lock stays held: a re-drive cannot tell whether the PR held
// it before the command, and a PR keeps a lock it held (OW-13). The record
// stays: without it a retry, or a re-drive after this attempt stops before the
// delivery completes, would plan from the top, and a plan with nothing to stop
// for runs as an automatic apply, which a late re-drive must never start
// without a human. With it, the next attempt finds the pin gone and answers
// out of date again, so a failed answer stays retryable. The operator is told
// to apply again.
func (h *Handler) answerUnrebuildableConfirmation(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, installationID int64, requestedBy string, schemaResult *ghclient.SchemaRequestResult, result CommandResult, attrs []any) (bool, error) {
	progress := result.Delivery.CommandProgress
	database, dbType := schemaResult.Database, schemaResult.Type
	if postedCommentOfUnknownKind(progress) {
		h.logger.Info("apply delivery re-driven after a plan comment of unknown kind was posted, and its pending confirmation cannot be rebuilt from storage; completing without posting and keeping the pin, since the PR shows the posted comment",
			append(attrs, "comment_id", progress.CommentID)...)
		return false, nil
	}
	h.logger.Warn("apply delivery re-driven, and the pending confirmation comment of its pinned plan cannot be rebuilt from storage; withdrawing the pin, keeping the PR's lock, and answering that the plan is out of date",
		attrs...)
	cleared, err := h.service.Storage().Locks().ClearPendingPlanID(ctx, &storage.Lock{DatabaseName: database, DatabaseType: dbType, Owner: progress.LockOwner, PendingPlanID: progress.PlanID}, nil)
	if err != nil {
		h.logger.Error("failed to withdraw the pin of a pending confirmation that cannot be rebuilt; the delivery stays retryable", append(attrs, "error", err)...)
		return true, fmt.Errorf("apply command withdraw recorded plan %s %s#%d: %w", progress.PlanID, repo, pr, err)
	}
	if !cleared {
		h.logger.Warn("pin of a pending confirmation that cannot be rebuilt was not withdrawn: the lock no longer pins this plan; the delivery stays retryable", attrs...)
		return true, fmt.Errorf("apply command recorded plan %s %s#%d: its pending confirmation comment cannot be rebuilt from storage, and the lock no longer pins it", progress.PlanID, repo, pr)
	}
	// Folded before the answer, since nothing after the withdrawal returns to
	// this path: a retry of a failed answer finds the pin gone and only answers
	// again.
	h.foldInterruptedAnnouncement(ctx, client, repo, interruptedAnnouncementID(progress), templates.RenderWithdrawnAutomaticApplyComment,
		"under a headline that says to apply again", attrs)
	return h.answerApplyOutOfDate(repo, pr, installationID, requestedBy, result.Environment, database, result)
}

// interruptedAnnouncementID returns the GitHub ID of the comment that
// announced the automatic apply a re-drive asks to confirm instead, or zero
// when the delivery's record names no posted announcement. A retry after the
// re-drive's posting mark succeeded finds zero when that attempt then stopped
// before posting, whether its post failed or its read of the lock just before
// the post did: the mark cleared the ID, which the record keeps only for the
// comment of its current kind, so that retry leaves the announcement as it was
// posted. Keeping it would take a record field the mark does not clear, which
// a best-effort edit does not justify.
func interruptedAnnouncementID(progress *storage.WebhookCommandProgress) int64 {
	if progress.CommentKind != storage.WebhookCommandCommentAutomaticApply || progress.CommentPostedAt == nil {
		return 0
	}
	return progress.CommentID
}

// foldInterruptedAnnouncement edits the comment that announced an automatic
// apply the re-drive found never started, so it stops saying the apply is
// running: render folds the announcement's body into a details block under a
// headline that says what happened instead, as a rotated progress comment
// does, and folded names that headline in the log. The edit is best effort.
// The re-drive's answer does not depend on it, so a failure is logged with the
// caller's attrs and changes nothing else.
func (h *Handler) foldInterruptedAnnouncement(ctx context.Context, client *ghclient.InstallationClient, repo string, announcementID int64, render func(previousBody string) string, folded string, attrs []any) {
	fields := append(slices.Clip(attrs), "announcement_comment_id", announcementID)
	if announcementID == 0 {
		h.logger.Debug("no automatic apply announcement is recorded as posted for this re-drive; no comment to fold", fields...)
		return
	}
	editCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	announcement, err := client.GetIssueComment(editCtx, repo, announcementID)
	if err != nil {
		h.logger.Error("failed to read the automatic apply announcement to fold it; it still says the apply is running",
			append(fields, "error", err)...)
		return
	}
	if _, err := client.EditIssueComment(editCtx, repo, announcementID, render(announcement)); err != nil {
		h.logger.Error("failed to fold the automatic apply announcement; it still says the apply is running",
			append(fields, "error", err)...)
		return
	}
	h.logger.Info("folded the automatic apply announcement "+folded, fields...)
}

// answerApplyOutOfDate answers an apply whose plan is no longer the pending
// confirmation on the lock. The answer is the command's only outcome, so a
// post GitHub may accept on a later attempt keeps the delivery retryable.
func (h *Handler) answerApplyOutOfDate(repo string, pr int, installationID int64, requestedBy, environment, database string, result CommandResult) (bool, error) {
	command := templates.ApplyCommand(environment, result.Database, applyCommandOptionsOf(result))
	return h.postTerminalAnswer(repo, pr, installationID, result,
		h.commandErrorBody(action.Apply, environment, requestedBy, applyCommandOutOfDateMessage(database, environment, command)))
}

// applyStartedFromPlan reports whether an apply recorded under the lock row
// was created from the pinned plan, which means apply-confirm already ran it.
func (h *Handler) applyStartedFromPlan(ctx context.Context, lockID int64, planID string) (bool, error) {
	stor := h.service.Storage()
	plan, err := stor.Plans().Get(ctx, planID)
	if err != nil {
		return false, fmt.Errorf("load plan %s: %w", planID, err)
	}
	if plan == nil {
		return false, nil
	}
	applies, err := stor.Applies().GetByLock(ctx, lockID)
	if err != nil {
		return false, fmt.Errorf("load applies of lock %d: %w", lockID, err)
	}
	for _, apply := range applies {
		if apply.PlanID == plan.ID {
			return true, nil
		}
	}
	return false, nil
}

// releaseUnusedApplyPin releases the lock pinning planID for owner, unless an
// apply already runs under it: the pin stays on the lock while an apply from
// it runs, and releasing it would let another command take the database out
// from under that apply. It reports whether the lock was released. A lock
// that no longer pins this plan, or that an apply uses, is left as it is.
func (h *Handler) releaseUnusedApplyPin(ctx context.Context, database, dbType, owner, planID string, attrs []any) bool {
	locks := h.service.Storage().Locks()
	lock, err := locks.Get(ctx, database, dbType)
	if err != nil {
		h.logger.Error("failed to read the lock to release the pending confirmation's pin; the pin stays", append(attrs, "error", err)...)
		return false
	}
	if lock == nil || lock.Owner != owner || lock.PendingPlanID != planID {
		h.logger.Info("pending confirmation's pin not released: the lock no longer pins this plan", append(attrs, "lock_present", lock != nil)...)
		return false
	}
	err = locks.ReleaseByIDIfUnused(ctx, lock.ID, database, dbType, owner, planID)
	switch {
	case err == nil:
		return true
	case errors.Is(err, storage.ErrLockInUse):
		h.logger.Info("pending confirmation's pin not released: an apply already runs under the lock", append(attrs, "error", err)...)
	case errors.Is(err, storage.ErrLockIntentChanged), errors.Is(err, storage.ErrLockNotFound),
		errors.Is(err, storage.ErrLockReplaced), errors.Is(err, storage.ErrLockNotOwned):
		h.logger.Info("pending confirmation's pin not released: the lock changed since it was read", append(attrs, "error", err)...)
	default:
		h.logger.Error("failed to release the pending confirmation's pin; the pin stays", append(attrs, "error", err)...)
	}
	return false
}

// storedPendingConfirmationComment renders the pending confirmation comment
// for a stored plan of one target. It keeps what apply-confirm runs and gates
// on: the statements and unsafe changes from the stored plan, and the lock.
// Lint warnings and the reason the apply stopped, such as how the plan differs
// from the one the PR showed, are not stored with a plan, so the comment omits
// the warnings and its heading says only why it is posted now. It reports
// false when the first comment disclosed something apply-confirm would act on
// that storage does not keep: the plans of the other rollout targets, or an
// unfinished copy the apply discards.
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
