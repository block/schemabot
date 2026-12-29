package webhook

import (
	"context"
	"errors"
	"fmt"

	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/action"
)

// withdrawEndedRollbackPin takes back the pin of a rollback delivery that has
// ended without its plan comment recorded as posted: the driver ended it at the
// attempt cap, or the reconciler swept it. The commenter was never shown the
// plan, and nothing will post it now, so a rollback-confirm, with or without
// --allow-unsafe, must not run it (RV-3).
//
// The lease is gone, so the withdrawal is not fenced on it. It clears only the
// pin and keeps the lock, because the first attempt's record does not say
// whether the command took the lock or found it held. Storage clears the pin
// only while the lock still pins the recorded plan under the recorded owner,
// so a pin a newer command placed is left alone, and never once an apply was
// stored from the plan (ST-2). A comment whose post was attempted but never
// recorded may be on the PR. Withdrawing then only makes a confirm of it
// answer that no rollback is pending, and the command can be issued again.
//
// A failure is logged and leaves the pin for `unlock`, since the ended delivery
// has no later attempt to retry it.
func (h *Handler) withdrawEndedRollbackPin(ctx context.Context, store storage.WebhookEventStore, event *storage.WebhookEvent) {
	if event.Event != "issue_comment" {
		return
	}
	attrs := []any{"delivery_id", event.DeliveryID, "repo", event.Repository, "pr", event.PullRequest}
	command, _, _, _, _, err := durableIssueCommentCommand(event)
	if err != nil {
		h.logger.Warn("failed to read the ended delivery's command; any rollback pin it holds stays until `unlock` releases it", append(attrs, "error", err)...)
		return
	}
	if command.Action != action.Rollback {
		h.logger.Debug("ended delivery carries no rollback command; no rollback pin to withdraw", append(attrs, "action", command.Action)...)
		return
	}
	lock, attrs, err := h.endedRollbackPin(ctx, store, event, attrs)
	if err != nil {
		h.logger.Error("failed to find the pin of the ended rollback delivery; it stays until `unlock` releases it", append(attrs, "error", err)...)
		return
	}
	if lock == nil {
		return
	}
	h.clearEndedRollbackPin(ctx, lock, attrs)
}

// endedRollbackPin returns the lock that still pins the plan an ended rollback
// delivery recorded without recording its plan comment as posted, with the log
// attributes of what it found. It returns a nil lock, after logging why, when
// there is no such pin.
func (h *Handler) endedRollbackPin(ctx context.Context, store storage.WebhookEventStore, event *storage.WebhookEvent, attrs []any) (*storage.Lock, []any, error) {
	progress, err := h.unpostedRollbackProgress(ctx, store, event)
	if err != nil {
		return nil, attrs, err
	}
	if progress == nil {
		h.logger.Debug("ended rollback delivery recorded no pinned plan or shows its plan comment; nothing to withdraw", attrs...)
		return nil, attrs, nil
	}
	attrs = append(attrs, "plan_id", progress.PlanID, "lock_owner", progress.LockOwner)
	stor := h.service.Storage()
	plan, err := stor.Plans().Get(ctx, progress.PlanID)
	if err != nil {
		return nil, attrs, fmt.Errorf("load plan %s of ended delivery %s: %w", progress.PlanID, event.DeliveryID, err)
	}
	if plan == nil {
		h.logger.Warn("the ended rollback delivery's plan is not stored; no pin can be matched to it", attrs...)
		return nil, attrs, nil
	}
	attrs = append(attrs, "database", plan.Database, "database_type", plan.DatabaseType)
	lock, err := stor.Locks().Get(ctx, plan.Database, plan.DatabaseType)
	if err != nil {
		return nil, attrs, fmt.Errorf("read lock of database %s for ended delivery %s: %w", plan.Database, event.DeliveryID, err)
	}
	if !rollbackPinIntact(lock, progress) {
		h.logger.Info("the lock no longer pins the ended rollback delivery's plan; leaving the lock as it is", attrs...)
		return nil, attrs, nil
	}
	return lock, attrs, nil
}

// unpostedRollbackProgress returns what the ended delivery recorded about the
// plan it pinned, read from storage because the claimed row predates the
// attempts that recorded it. It returns nil when the delivery recorded no plan
// or its plan comment is recorded as posted.
//
// It also returns nil when the row is no longer the receipt that ended: a
// GitHub Redeliver can reopen it between the end and this read, and then the
// progress belongs to the new attempt, whose pin must stay for its own plan
// comment.
func (h *Handler) unpostedRollbackProgress(ctx context.Context, store storage.WebhookEventStore, event *storage.WebhookEvent) (*storage.WebhookCommandProgress, error) {
	current, err := store.GetByDeliveryID(ctx, event.Provider, event.DeliveryID)
	if err != nil {
		return nil, fmt.Errorf("read ended delivery %s %s#%d: %w", event.DeliveryID, event.Repository, event.PullRequest, err)
	}
	if !sameEndedReceipt(current, event) {
		return nil, nil
	}
	return unpostedPlanProgress(current.CommandProgress), nil
}

// sameEndedReceipt reports whether current is still the receipt of event
// that ended: the same row, still failed, not reopened since.
func sameEndedReceipt(current, event *storage.WebhookEvent) bool {
	return current != nil &&
		current.ID == event.ID &&
		current.State == storage.WebhookEventFailed &&
		current.Reopens == event.Reopens &&
		current.ReceivedAt.Equal(event.ReceivedAt)
}

// unpostedPlanProgress returns progress when it records a pinned plan whose
// comment is not recorded as posted, and nil otherwise.
func unpostedPlanProgress(progress *storage.WebhookCommandProgress) *storage.WebhookCommandProgress {
	if progress == nil || progress.PlanID == "" {
		return nil
	}
	if progress.CommentPostedAt != nil {
		return nil
	}
	return progress
}

// clearEndedRollbackPin clears the pin on lock and logs the outcome.
func (h *Handler) clearEndedRollbackPin(ctx context.Context, lock *storage.Lock, attrs []any) {
	cleared, err := h.service.Storage().Locks().ClearPendingPlanID(ctx, lock, nil)
	switch {
	case errors.Is(err, storage.ErrRollbackPlanAlreadyApplied):
		h.logger.Warn("kept the ended rollback delivery's pin because rollback-confirm already started an apply from its plan", append(attrs, "error", err)...)
	case err != nil:
		h.logger.Error("failed to withdraw the ended rollback delivery's pin; it stays until `unlock` releases it", append(attrs, "error", err)...)
	case !cleared:
		h.logger.Info("kept the lock after the rollback delivery ended because its pending intent changed", attrs...)
	default:
		h.logger.Info("withdrew the pin of a rollback delivery that ended before its plan comment was posted, so rollback-confirm cannot run a plan that was never shown", attrs...)
	}
}
