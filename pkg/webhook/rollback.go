package webhook

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/apitypes"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/ui"
	"github.com/block/schemabot/pkg/webhook/action"
	"github.com/block/schemabot/pkg/webhook/templates"
)

const (
	rollbackPendingPlanPrefix = storage.RollbackPendingPlanPrefix

	// rollbackLockReleaseTimeout bounds the lock release that runs after a
	// rollback will not proceed. The release runs detached from the command's
	// own context, which may already be cancelled at that point, so it needs
	// its own deadline.
	rollbackLockReleaseTimeout = 5 * time.Second
)

// rollbackCommandCore looks up the specified apply, generates a rollback plan
// from its captured original schema, acquires a lock, and posts the plan for
// confirmation. It returns a durability disposition for a durable
// issue_comment driver:
//
//   - retry=true, err!=nil — a transient infrastructure failure (command
//     bootstrap, a storage read, the PR state read that gates a merged PR,
//     lock acquisition, remote-deployment
//     unavailability during plan generation, or plan pinning) that a durable
//     driver should re-drive; the same window may succeed on a later attempt.
//     When the exit also released a command-acquired lock, a failed release
//     joins the returned error so the disposition never asserts a release
//     that did not happen.
//   - retry=false, err=nil — a terminal outcome that is the command's answer
//     (a missing apply ID, an apply not found, a non-owned environment, a gate
//     block on the merits, a rollback from a merged PR, a source-apply guardrail rejection, a lock held by
//     another PR, a typed deterministic plan-generation rejection, nothing to
//     do, a posted rollback plan, or a plan comment that failed to post after
//     rollback-confirm had already started an apply from the plan, which keeps
//     its pin). Untyped plan-generation failures, such
//     as storage and remote-service failures, remain retryable. A
//     source-apply validation failure is terminal only when it is a typed
//     deterministic rejection or invariant violation; transient storage
//     failures there stay retryable.
//   - retry=false, err!=nil — a deterministic failure a re-drive would only
//     reproduce (a GitHub App resolution failure resolving the authorization
//     client): the delivery must not be re-driven, but no PR comment could
//     be posted without a client, so the error is recorded on the delivery
//     as its only triage trail rather than marking it completed.
//
// A gate block is terminal only when the gate evaluated its inputs and
// blocked on the merits. A gate that could not evaluate (for example a
// GitHub or storage read inside the gate failed) returns an error, which
// the core classifies retryable: the gate still fails closed for this
// delivery, but the outcome is not the command's answer.
//
// A posted PR comment does not imply a terminal disposition: under
// synchronous handling retryable sites post best-effort error comments too.
// Under the durable driver they post nothing, and the driver posts the one
// terminal answer if every attempt fails.
//
// The command's own terminal answers go out through postTerminalAnswer. Under
// the durable driver, an answer GitHub fails to take for a reason that may
// clear returns retry=true wrapping errAnswerNotPosted, and the re-drive runs
// the command again. Most answers come before the command reads the lock, so
// the re-run reaches the same answer. An answer that says the lock changed
// while the command planned is different: a re-run would read the newer lock
// as its starting point and pin over it. So that answer is posted only after
// the delivery records the plan the command never pinned, and the re-drive
// resumes from that record and answers without writing the lock. An answer
// that follows a lock the command took is posted after the command released
// it, and a plan the command stored but never pinned cannot be confirmed.
//
// The parent context scopes the command beyond its own timeout: the
// request path passes context.Background(), while the durable driver
// passes its run context so lease loss or shutdown cancels in-flight work.
//
// The core logs each failure at its site, so the request path can
// discard the result without losing observability.
func (h *Handler) rollbackCommandCore(parent context.Context, repo string, pr int, installationID int64, requestedBy string, result CommandResult) (bool, error) {
	ctx, cancel := h.commandContext(parent, commandTimeout)
	defer cancel()

	applyID := result.ApplyID
	if applyID == "" {
		if h.silentUsageErrorOnUnscopedFanOut(repo, result.Tenant) {
			h.logger.Info("skipping missing-apply-id reply for unscoped fan-out rollback; the leader posts it once",
				"repo", repo,
				"pr", pr,
				"environment", result.Environment,
				"requested_by", requestedBy)
			return false, nil
		}
		return h.postTerminalAnswer(repo, pr, installationID, result,
			templates.RenderRollbackMissingApplyID(h.cliName(), result.Environment, h.deploymentTenant()))
	}

	if h.service == nil {
		h.logger.Error("service not configured for rollback")
		return true, fmt.Errorf("rollback command %s#%d: service not configured", repo, pr)
	}

	stor := h.service.Storage()
	if stor == nil {
		h.logger.Error("storage not configured for rollback", "repo", repo, "pr", pr, "apply_id", applyID)
		h.postRollbackRetryableError(repo, pr, installationID, result.Environment, requestedBy, result.SuppressRetryComments, "Storage is not available")
		return true, fmt.Errorf("rollback command %s#%d: storage not configured", repo, pr)
	}
	applyStore := stor.Applies()
	if applyStore == nil {
		h.logger.Error("apply store not configured for rollback", "repo", repo, "pr", pr, "apply_id", applyID)
		h.postRollbackRetryableError(repo, pr, installationID, result.Environment, requestedBy, result.SuppressRetryComments, "Apply store is not available")
		return true, fmt.Errorf("rollback command %s#%d: apply store not configured", repo, pr)
	}
	apply, err := applyStore.GetByApplyIdentifier(ctx, applyID)
	if err != nil {
		h.logger.Error("failed to look up rollback apply; the rollback did not start",
			"repo", repo, "pr", pr, "environment", result.Environment, "command", action.Rollback,
			"apply_id", applyID, "error", err)
		h.postRollbackRetryableError(repo, pr, installationID, result.Environment, requestedBy, result.SuppressRetryComments,
			rollbackNotStartedMessage("look up the apply to roll back"))
		return true, fmt.Errorf("rollback command apply lookup %s#%d apply %s: %w", repo, pr, applyID, err)
	}
	if apply == nil {
		// On an aggregate repo an unscoped rollback fans out to every
		// deployment, but the apply lives in exactly one tenant's storage. A
		// deployment that doesn't have it is not the owner and stays silent so
		// only the owning deployment answers.
		if h.silentOnUnscopedFanOut(repo, result.Tenant) {
			h.logger.Info("unscoped fan-out rollback targets an apply not stored on this deployment; staying silent so the owning deployment responds",
				"repo", repo, "pr", pr, "apply_id", applyID, "environment", result.Environment)
			return false, nil
		}
		return h.postTerminalAnswer(repo, pr, installationID, result, templates.RenderRollbackApplyNotFound(applyID))
	}

	database := apply.Database
	environment := apply.Environment
	dbType := apply.DatabaseType

	// In multi-instance setups, only the instance that owns this environment
	// should process the rollback. Without this check, every instance receives
	// the comment delivery and can react to the same rollback request.
	if h.service != nil && !h.service.Config().IsEnvironmentAllowed(environment) {
		h.logger.Info("ignoring rollback for non-allowed environment",
			"repo", repo, "pr", pr, "apply_id", applyID, "environment", environment)
		return false, nil
	}
	h.acknowledgeCommandActPoint(repo, pr, installationID, result)

	// Rollback executes DDL against the target database, so the actor must be an
	// authorized admin/operator before SchemaBot reveals any lock or plan detail
	// for the database. The gate runs as soon as the database is known and only
	// after the environment-routing check above, so a non-owning instance stays
	// silent instead of posting a denial for an environment it does not manage.
	// An unauthorized actor must not learn lock ownership or rollback plan
	// contents by probing apply IDs.
	client, err := h.actorAuthorizationClient(repo, pr, installationID, requestedBy, database, environment, action.Rollback, result.SuppressRetryComments)
	if err != nil {
		// The gate has already logged the client-creation failure and posted
		// its best-effort authorization-unavailable comment, unless a durable
		// attempt withheld it for the driver's terminal answer; it fails
		// closed for this delivery. A GitHub App resolution failure is deterministic
		// per deployment config, so a re-drive reproduces it and the error is
		// recorded on the delivery instead; any other cause (an installation
		// token fetch, for example) may clear on a later attempt.
		if errors.Is(err, errGitHubAppResolution) {
			return false, fmt.Errorf("rollback command actor authorization client %s#%d: %w", repo, pr, err)
		}
		return true, fmt.Errorf("rollback command actor authorization client %s#%d: %w", repo, pr, err)
	}
	blocked, authErr := h.enforcePRCommandActorAuthorization(ctx, client, repo, pr, installationID, requestedBy, database, dbType, environment, action.Rollback, result)
	if authErr != nil {
		return true, fmt.Errorf("rollback command actor authorization gate %s#%d database %s: %w", repo, pr, database, authErr)
	}
	if blocked {
		return false, nil
	}

	// A merged PR's change is on the base branch, so a rollback from it is
	// refused before the source apply is validated or any lock is taken.
	if merged, gateErr := h.enforceRollbackPRNotMerged(ctx, client, repo, pr, installationID, action.Rollback, environment, database, dbType, requestedBy, result.SuppressRetryComments); gateErr != nil {
		return !errors.Is(gateErr, errGitHubAppResolution), fmt.Errorf("rollback command merged-PR gate %s#%d: %w", repo, pr, gateErr)
	} else if merged {
		return false, nil
	}

	// An earlier attempt at this delivery already planned and pinned a
	// rollback plan. Planning again would pin a second plan over whatever the
	// lock holds now, which may be an operator's unlock or a newer command's
	// pin, so the attempt resumes from what the earlier one recorded.
	if result.Delivery != nil && result.Delivery.CommandProgress != nil {
		return h.resumeRollbackCommand(ctx, repo, pr, installationID, requestedBy, apply, result)
	}

	if _, _, err := h.service.ValidateRollbackSourceApply(ctx, api.RollbackSourceRequest{
		ApplyIdentifier:         applyID,
		Environment:             result.Environment,
		Repository:              repo,
		PullRequest:             pr,
		RequirePullRequestScope: true,
	}); err != nil {
		return h.handleRollbackSourceError(ctx, repo, pr, installationID, requestedBy, apply, result, err)
	}

	// Check for existing lock
	lockStore := stor.Locks()
	if lockStore == nil {
		h.logger.Error("lock store not configured for rollback", "repo", repo, "pr", pr, "apply_id", applyID, "database", database, "database_type", dbType)
		h.postRollbackRetryableError(repo, pr, installationID, environment, requestedBy, result.SuppressRetryComments, "Lock store is not available")
		return true, fmt.Errorf("rollback command %s#%d: lock store not configured", repo, pr)
	}
	existingLock, err := lockStore.Get(ctx, database, dbType)
	if err != nil {
		h.logger.Error("failed to check lock; the rollback did not start",
			append(apply.LogAttrs(), "command", action.Rollback, "error", err)...)
		h.postRollbackRetryableError(repo, pr, installationID, environment, requestedBy, result.SuppressRetryComments,
			rollbackNotStartedMessage("check the lock for "+ui.CodeSpan(database)))
		return true, fmt.Errorf("rollback command lock lookup %s#%d database %s: %w", repo, pr, database, err)
	}

	lockOwner := fmt.Sprintf("%s#%d", repo, pr)

	if existingLock != nil && existingLock.Owner != lockOwner {
		return h.postTerminalAnswer(repo, pr, installationID, result, templates.RenderRollbackBlockedByLock(
			database, environment,
			existingLock.Owner, existingLock.Repository, existingLock.PullRequest,
			h.deploymentTenant(), h.lockedDatabaseApplyForComment(ctx, repo, pr, environment, existingLock)))
	}

	lockAcquiredByCommand := existingLock == nil
	if lockAcquiredByCommand {
		lock := &storage.Lock{
			DatabaseName: database,
			DatabaseType: dbType,
			Owner:        lockOwner,
			Repository:   repo,
			PullRequest:  pr,
		}
		if err := lockStore.Acquire(ctx, lock); err != nil {
			h.logRollbackLockWriteFailure("acquire lock", apply, err)
			message := rollbackLockFailureMessage(err, database, "take the lock for "+ui.CodeSpan(database))
			if errors.Is(err, storage.ErrLockHeld) {
				// Another command holds the lock now. The refusal is the
				// command's answer, so a durable driver must not re-drive it.
				return h.postTerminalAnswer(repo, pr, installationID, result,
					h.commandErrorBody(action.Rollback, environment, requestedBy, message))
			}
			h.postRollbackRetryableError(repo, pr, installationID, environment, requestedBy, result.SuppressRetryComments, message)
			return true, fmt.Errorf("rollback command acquire lock %s#%d database %s: %w", repo, pr, database, err)
		}
	}

	if _, _, err := h.service.ValidateRollbackSourceApply(ctx, api.RollbackSourceRequest{
		ApplyIdentifier:         applyID,
		Environment:             result.Environment,
		Repository:              repo,
		PullRequest:             pr,
		RequirePullRequestScope: true,
	}); err != nil {
		releaseErr := h.releaseRollbackLockAfterRejectedPlan(ctx, database, dbType, lockOwner, lockAcquiredByCommand)
		// The released lock lets a re-drive start over, so an internal
		// validation failure stays retryable; a deterministic guardrail
		// rejection is the command's answer.
		if !api.IsTerminalControlError(err) {
			h.logger.Error("rollback source revalidation failed after lock acquisition; the rollback did not start",
				append(apply.LogAttrs(), "command", action.Rollback, "error", err)...)
			h.postRollbackRetryableError(repo, pr, installationID, environment, requestedBy, result.SuppressRetryComments,
				rollbackSourceFailureMessage(err))
			return true, errors.Join(
				fmt.Errorf("rollback command revalidate source apply %s#%d apply %s: %w", repo, pr, applyID, err),
				releaseErr)
		}
		h.logRollbackLockReleaseFailure(repo, pr, database, dbType, lockOwner, releaseErr)
		if api.IsInternalControlError(err) {
			return h.postRollbackTerminalInvariant("rollback source revalidation found a terminal data invariant violation",
				repo, pr, installationID, requestedBy, result, database, err)
		}
		h.logger.Warn("rollback rejected by source apply guardrails after lock acquisition",
			"repo", repo, "pr", pr, "apply_id", applyID,
			"environment", result.Environment, "database", database, "error", err)
		return h.postRollbackRejected(repo, pr, installationID, result, apply,
			h.rollbackRejectionReason(ctx, repo, pr, installationID, environment, applyID, err))
	}

	// Generate the rollback plan from the requested apply's captured original
	// schema. The lock is already held and the source apply was revalidated
	// after lock acquisition, so the plan can be pinned for confirmation.
	planResp, err := h.service.ExecuteRollbackPlanRestoringDrops(ctx, apply)
	if unsupported, refused := asRolloutRollbackUnsupported(err); refused {
		// Release before reading the PR state, so a slow GitHub read does not
		// hold the database lock for a rollback that was already refused.
		releaseErr := h.releaseRollbackLockAfterRejectedPlan(ctx, database, dbType, lockOwner, lockAcquiredByCommand)
		h.logRollbackLockReleaseFailure(repo, pr, database, dbType, lockOwner, releaseErr)
		comment := templates.RenderRollbackOfRolloutUnsupported(templates.RollbackOfRolloutUnsupportedData{
			Environment:    environment,
			Database:       database,
			ApplyID:        unsupported.ApplyID,
			RoutingChecked: unsupported.RoutingChecked,
			Unrouted:       unsupported.Unrouted,
			PR:             h.prStateForRemedy(ctx, repo, pr, installationID, environment, applyID),
			Tenant:         h.deploymentTenant(),
		})
		h.logger.Warn("rollback refused: rollback is not supported for an apply in an environment with multiple targets; the PR comment names reverting the PR's schema files and applying again",
			"repo", repo, "pr", pr, "apply_id", applyID, "environment", environment, "database", database, "error", err)
		return h.postTerminalAnswer(repo, pr, installationID, result, comment)
	}
	if err != nil {
		releaseErr := h.releaseRollbackLockAfterRejectedPlan(ctx, database, dbType, lockOwner, lockAcquiredByCommand)
		// ExecuteRollbackPlanRestoringDrops classifies its own failures: transient
		// infrastructure (storage reads/writes, remote unavailability, a
		// secrets lookup for the engine client that failed) stays retryable,
		// while data invariant violations, a deployment missing from or
		// misconfigured in the server configuration, and deterministic engine
		// rejections come back terminal. Its engine client failures carry a message SchemaBot
		// wrote, never the raw cause.
		retryable := !api.IsTerminalControlError(err)
		h.logger.Error("rollback plan failed; the rollback did not start",
			append(apply.LogAttrs(), "command", action.Rollback, "retryable", retryable, "error", err)...)
		message := rollbackPlanFailureMessage(err, database, environment)
		if retryable {
			h.postRollbackRetryableError(repo, pr, installationID, environment, requestedBy, result.SuppressRetryComments, message)
			return true, errors.Join(
				fmt.Errorf("rollback command plan %s#%d apply %s: %w", repo, pr, applyID, err),
				releaseErr)
		}
		h.logRollbackLockReleaseFailure(repo, pr, database, dbType, lockOwner, releaseErr)
		return h.postTerminalAnswer(repo, pr, installationID, result,
			h.commandErrorBody(action.Rollback, environment, requestedBy, message))
	}

	if planResp == nil || !planResp.HasChanges() {
		releaseErr := h.releaseRollbackLockAfterRejectedPlan(ctx, database, dbType, lockOwner, lockAcquiredByCommand)
		h.logRollbackLockReleaseFailure(repo, pr, database, dbType, lockOwner, releaseErr)
		return h.postTerminalAnswer(repo, pr, installationID, result,
			templates.RenderRollbackNothingToDo(database, environment, applyID, h.cliName(), rollbackKept(planResp)))
	}

	// A reverse plan the engine blocks guarantees the rollback fails, so it is
	// rejected before anything is pinned: no rollback-confirm can succeed, and
	// holding the lock would only force a manual unlock.
	if planResp.HasBlockedChanges() {
		releaseErr := h.releaseRollbackLockAfterRejectedPlan(ctx, database, dbType, lockOwner, lockAcquiredByCommand)
		h.logRollbackLockReleaseFailure(repo, pr, database, dbType, lockOwner, releaseErr)
		h.logger.Info("rollback rejected: the reverse plan contains engine-blocked changes; nothing was pinned",
			append(apply.LogAttrs(), "command", action.Rollback, "plan_id", planResp.PlanID)...)
		commentData := h.rollbackPlanCommentData(apply, planResp, requestedBy)
		commentData.BlockedChanges = templates.BlockedChangesData(planResp)
		return h.postTerminalAnswer(repo, pr, installationID, result, templates.RenderBlockedChangesRollbackRejected(commentData))
	}

	// The pin replaces only the intent this command read before planning, so
	// a pin another command made meanwhile, such as one a confirmed rollback
	// runs from, is never overwritten by a plan nobody confirmed, and a lock
	// an operator released while it planned is not re-created.
	observedPin := ""
	if existingLock != nil {
		observedPin = existingLock.PendingPlanID
	}
	lock, err := h.service.PinConfirmation(ctx, api.ConfirmationPin{Database: database, DatabaseType: dbType, Repository: repo, PullRequest: pr,
		PlanID: rollbackPendingPlanID(planResp.PlanID)}, existingLock)
	if err != nil {
		releaseErr := h.releaseRollbackLockAfterRejectedPlan(ctx, database, dbType, lockOwner, lockAcquiredByCommand)
		if errors.Is(err, storage.ErrLockIntentChanged) {
			h.logger.Info("rollback plan not pinned: the lock was released or pinned to another plan while the rollback was planning; nothing was pinned",
				append(apply.LogAttrs(), "command", action.Rollback, "plan_id", planResp.PlanID, "observed_pending_plan_id", observedPin)...)
			h.logRollbackLockReleaseFailure(repo, pr, database, dbType, lockOwner, releaseErr)
			return h.answerUnpinnedRollback(ctx, repo, pr, installationID, result, apply, planResp.PlanID, lockOwner,
				h.commandErrorBody(action.Rollback, environment, requestedBy, rollbackCommandOutOfDateMessage(applyID, database, environment, h.deploymentTenant())))
		}
		h.logRollbackLockWriteFailure("pin rollback plan on lock", apply, err, "plan_id", planResp.PlanID)
		message := rollbackLockFailureMessage(err, database, "save the rollback plan on the lock for "+ui.CodeSpan(database))
		if errors.Is(err, storage.ErrLockHeld) {
			// Another command holds the lock now. The refusal is the
			// command's answer: a re-drive that planned again could take the
			// lock once that command released it, so it answers from the
			// recorded plan instead.
			h.logRollbackLockReleaseFailure(repo, pr, database, dbType, lockOwner, releaseErr)
			return h.answerUnpinnedRollback(ctx, repo, pr, installationID, result, apply, planResp.PlanID, lockOwner,
				h.commandErrorBody(action.Rollback, environment, requestedBy, message))
		}
		h.postRollbackRetryableError(repo, pr, installationID, environment, requestedBy, result.SuppressRetryComments, message)
		return true, errors.Join(
			fmt.Errorf("rollback command pin plan on lock %s#%d database %s plan %s: %w", repo, pr, database, planResp.PlanID, err),
			releaseErr)
	}

	// The plan comment is the disclosure rollback-confirm consents to: it names
	// every unsafe change, so --allow-unsafe on the confirm is consent to
	// changes the operator was shown. A pin whose comment never landed would let
	// that consent cover changes nobody saw, so the pin does not outlive a
	// failed post, unless a rollback-confirm already started an apply from the
	// plan (ST-2).
	//
	// A durable delivery records the pin before posting, so an attempt that
	// stops after this point is resumed from the record instead of planned
	// again. Without the record a later attempt cannot find this pin, so it is
	// withdrawn when the record cannot be written, with the same exception.
	if result.Delivery != nil {
		if err := h.webhookEventStore().RecordCommandPlan(ctx, result.Delivery.ID, result.Delivery.LeaseToken, storage.WebhookCommandPlan{
			PlanID:    planResp.PlanID,
			LockOwner: lockOwner,
		}); err != nil {
			h.logger.Error("failed to record the pinned rollback plan on the delivery; the pin is withdrawn unless another driver holds the delivery and it records the plan, or an apply already ran from the plan",
				append(apply.LogAttrs(), "command", action.Rollback, "plan_id", planResp.PlanID, "delivery_id", result.DeliveryID, "error", err)...)
			// The error does not prove the record never committed: it may have
			// committed and lost its answer, and then a driver that claims the
			// delivery resumes from it and posts the plan. The withdrawal
			// leaves the pin to that driver when the delivery has moved and
			// records this plan, and takes it back otherwise.
			withdrawErr := h.withdrawUndisclosedRollbackPin(ctx, lock, lockAcquiredByCommand, result.Delivery, true)
			return rollbackPlanNotShownOutcome(
				fmt.Errorf("rollback command record plan %s on delivery %s %s#%d: %w", planResp.PlanID, result.DeliveryID, repo, pr, err),
				withdrawErr)
		}
	}
	commentData := h.rollbackPlanCommentData(apply, planResp, requestedBy)
	return h.postPinnedRollbackPlan(ctx, repo, pr, installationID, requestedBy, result, apply, lock, lockAcquiredByCommand,
		planResp.PlanID, templates.RenderRollbackPlanComment(commentData))
}

// postPinnedRollbackPlan posts the plan comment for a pinned rollback plan. On
// a durable delivery the post is recorded before it is made, under the
// delivery's lease, so an attempt another driver displaced never posts a plan
// over the newer attempt's, and a later attempt can tell whether the comment
// landed. Right before the post it reads the lock again and posts only while
// the lock still pins this plan under this owner, so a plan another command
// replaced is never shown as the pending rollback. A post that fails, or a
// record that cannot be written for another reason, withdraws the pin, since
// its comment never reached the PR, unless the attempt has lost the
// delivery, where the attempt holding it resumes from the recorded pin, or a
// rollback-confirm already started an apply from the plan, which keeps it.
func (h *Handler) postPinnedRollbackPlan(ctx context.Context, repo string, pr int, installationID int64, requestedBy string, result CommandResult, apply *storage.Apply, pinned *storage.Lock, acquiredByCommand bool, planID, body string) (bool, error) {
	delivery := result.Delivery
	if delivery != nil {
		if err := h.webhookEventStore().MarkCommandCommentPosting(ctx, delivery.ID, delivery.LeaseToken, storage.WebhookCommandCommentPendingConfirmation); err != nil {
			if rollbackAttemptDisplaced(ctx, err) {
				// The attempt that holds the delivery now resumes from the
				// recorded pin, so the pin stays and this attempt posts
				// nothing.
				h.logger.Warn("rollback plan comment not posted: this attempt lost the delivery, and the attempt that holds it resumes from the recorded plan",
					append(apply.LogAttrs(), "command", action.Rollback, "plan_id", planID, "delivery_id", delivery.DeliveryID, "error", err)...)
				return true, fmt.Errorf("rollback command mark plan %s comment posting on delivery %s %s#%d: %w", planID, delivery.DeliveryID, repo, pr, err)
			}
			h.logger.Error("failed to record that the rollback plan comment is being posted; the pin is withdrawn unless an apply already ran from the plan, so rollback-confirm cannot run a plan that was never shown",
				append(apply.LogAttrs(), "command", action.Rollback, "plan_id", planID, "delivery_id", delivery.DeliveryID, "error", err)...)
			withdrawErr := h.withdrawUndisclosedRollbackPin(ctx, pinned, acquiredByCommand, delivery, false)
			return rollbackPlanNotShownOutcome(
				fmt.Errorf("rollback command mark plan %s comment posting on delivery %s %s#%d: %w", planID, delivery.DeliveryID, repo, pr, err),
				withdrawErr)
		}
	}
	stillPinned, err := h.rollbackPinStillPending(ctx, pinned)
	if err != nil {
		// The pin stays: a durable retry resumes from the recorded plan and
		// posts it, and on a one-shot path the post was never attempted.
		h.logger.Error("failed to read the lock again before posting the rollback plan comment; the delivery stays retryable",
			append(apply.LogAttrs(), "command", action.Rollback, "plan_id", planID, "error", err)...)
		return true, fmt.Errorf("rollback command re-read lock before posting plan %s %s#%d database %s: %w", planID, repo, pr, apply.Database, err)
	}
	if !stillPinned {
		h.logger.Info("rollback plan comment not posted: the lock no longer pins this plan, so it is answered as out of date and the lock is left as it is",
			append(apply.LogAttrs(), "command", action.Rollback, "plan_id", planID)...)
		// A durable delivery recorded this plan before the post, so a re-drive
		// takes the resume path, finds the pin gone, and answers the same way
		// without writing the lock.
		return h.postTerminalAnswer(repo, pr, installationID, result, h.commandErrorBody(action.Rollback, apply.Environment, requestedBy,
			rollbackCommandOutOfDateMessage(apply.ApplyIdentifier, apply.Database, apply.Environment, h.deploymentTenant())))
	}
	commentID, err := h.postCommentReportingID(repo, pr, installationID, body)
	if err != nil {
		if delivery != nil && h.deliveryDisplaced(ctx, delivery) {
			// The attempt holding the delivery resumes from the recorded
			// pin and may already have posted it, so withdrawing here would
			// take back a pin whose comment is on the PR.
			h.logger.Warn("rollback plan comment failed to post after this attempt lost the delivery; leaving the pin for the attempt that holds it",
				append(apply.LogAttrs(), "command", action.Rollback, "plan_id", planID, "delivery_id", delivery.DeliveryID, "error", err)...)
			return true, fmt.Errorf("rollback command post plan comment %s#%d database %s plan %s: %w", repo, pr, apply.Database, planID, err)
		}
		h.logger.Error("failed to post the rollback plan comment the pinned rollback is confirmed against; the pin is withdrawn unless an apply already ran from the plan, so rollback-confirm cannot run a plan that was never shown",
			append(apply.LogAttrs(), "command", action.Rollback, "plan_id", planID, "error", err)...)
		withdrawErr := h.withdrawUndisclosedRollbackPin(ctx, pinned, acquiredByCommand, delivery, false)
		return rollbackPlanNotShownOutcome(
			fmt.Errorf("rollback command post plan comment %s#%d database %s plan %s: %w", repo, pr, apply.Database, planID, err),
			withdrawErr)
	}
	if delivery != nil {
		if err := h.webhookEventStore().MarkCommandCommentPosted(ctx, delivery.ID, delivery.LeaseToken, commentID); err != nil {
			// The comment is on the PR, which is the command's answer. A
			// retry would post it a second time, so the failed record is
			// logged rather than returned; a later attempt reads the post as
			// unconfirmed and posts the plan again.
			h.logger.Error("rollback plan comment posted, but recording it on the delivery failed; a re-drive of this delivery posts the plan again",
				append(apply.LogAttrs(), "command", action.Rollback, "plan_id", planID, "delivery_id", delivery.DeliveryID, "comment_id", commentID, "error", err)...)
		}
	}
	return false, nil
}

// isWebhookEventLeaseGone reports whether a lease-guarded delivery write found
// that this attempt no longer holds the delivery: another driver claimed it,
// or the row is gone.
func isWebhookEventLeaseGone(err error) bool {
	return errors.Is(err, storage.ErrWebhookEventLeaseLost) || errors.Is(err, storage.ErrWebhookEventNotFound)
}

// rollbackAttemptDisplaced reports whether a failed lease-guarded delivery
// write means this attempt no longer holds the delivery: the write found the
// lease gone, or the attempt's context was cancelled, which the durable
// driver does when a heartbeat finds the lease gone.
func rollbackAttemptDisplaced(ctx context.Context, err error) bool {
	return isWebhookEventLeaseGone(err) || ctx.Err() != nil
}

// deliveryDisplaced reports whether this attempt has proven it no
// longer holds the delivery, by its cancelled context or by a heartbeat that
// finds the lease gone. A heartbeat that fails for another reason proves
// nothing, so it reports false and the caller withdraws the pin unless an
// apply already ran from its plan: a pin whose comment may not have posted
// must not stay where a confirm command could run it.
func (h *Handler) deliveryDisplaced(ctx context.Context, delivery *storage.WebhookEvent) bool {
	if ctx.Err() != nil {
		return true
	}
	hbCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rollbackLockReleaseTimeout)
	defer cancel()
	err := h.webhookEventStore().Heartbeat(hbCtx, delivery.ID, delivery.LeaseToken, h.durableWebhookLeaseDuration)
	if err == nil {
		return false
	}
	if isWebhookEventLeaseGone(err) {
		return true
	}
	h.logger.Warn("could not confirm the delivery's lease after a failed plan comment post; the pin is withdrawn unless an apply already ran from the plan",
		"delivery_id", delivery.DeliveryID, "error", err)
	return false
}

// rollbackPinStillPending reports whether the live lock still pins the
// rollback plan pinned names, under the owner pinned names.
func (h *Handler) rollbackPinStillPending(ctx context.Context, pinned *storage.Lock) (bool, error) {
	locks := h.service.Storage().Locks()
	if locks == nil {
		return false, errors.New("lock store not configured")
	}
	lock, err := locks.Get(ctx, pinned.DatabaseName, pinned.DatabaseType)
	if err != nil {
		return false, fmt.Errorf("read lock for database %s type %s: %w", pinned.DatabaseName, pinned.DatabaseType, err)
	}
	return lock != nil && lock.Owner == pinned.Owner && lock.PendingPlanID == pinned.PendingPlanID, nil
}

// rollbackCommandOutOfDateMessage answers a rollback whose plan is no longer
// the pending rollback on the lock: the lock was released, another command
// pinned another plan, or the pin was taken back because its plan comment
// could not be posted. Nothing is changed, and the remedy is a fresh plan.
func rollbackCommandOutOfDateMessage(applyID, database, environment, tenant string) string {
	return fmt.Sprintf("The rollback plan this command made for %s in %s is no longer the pending rollback: the lock was released, another command pinned another plan, or its plan comment could not be posted. Nothing was changed. Comment %s to make a fresh rollback plan.",
		ui.CodeSpan(database), ui.CodeSpan(environment),
		ui.CodeSpan(templates.TenantCommand("schemabot "+action.Rollback+" "+applyID, environment, tenant)))
}

// answerUnpinnedRollback posts the answer to a rollback whose plan could not
// be pinned because the lock changed while it planned: an operator released
// it, another command pinned another plan, or another owner holds it. A
// re-drive that planned again would read that newer lock as its own starting
// point and pin over it, so a durable delivery first records the plan it
// never pinned. The re-drive then takes the resume path, finds the plan is
// not the pending rollback, and answers that it is out of date without
// writing the lock. When the record cannot be written, the answer is posted
// once and the delivery completes, since a re-drive without the record would
// reopen the same window.
func (h *Handler) answerUnpinnedRollback(ctx context.Context, repo string, pr int, installationID int64, result CommandResult, apply *storage.Apply, planID, lockOwner, body string) (bool, error) {
	if delivery := result.Delivery; delivery != nil {
		if err := h.webhookEventStore().RecordCommandPlan(ctx, delivery.ID, delivery.LeaseToken, storage.WebhookCommandPlan{
			PlanID:    planID,
			LockOwner: lockOwner,
		}); err != nil {
			h.logger.Error("failed to record the unpinned rollback plan on the delivery; posting its answer once, with no re-drive if the post fails, so a later attempt cannot pin over the lock that changed",
				append(apply.LogAttrs(), "command", action.Rollback, "plan_id", planID, "delivery_id", delivery.DeliveryID, "error", err)...)
			h.postComment(repo, pr, installationID, body)
			return false, nil
		}
	}
	return h.postTerminalAnswer(repo, pr, installationID, result, body)
}

// rollbackPinIntact reports whether the live lock still pins the rollback
// plan a delivery recorded, under the owner it recorded it for.
func rollbackPinIntact(lock *storage.Lock, progress *storage.WebhookCommandProgress) bool {
	return lock != nil &&
		lock.Owner == progress.LockOwner &&
		lock.PendingPlanID == rollbackPendingPlanID(progress.PlanID)
}

// resumeRollbackCommand drives a rollback delivery an earlier attempt already
// planned and pinned. It never plans again and never writes the lock: the
// recorded plan is the only one this delivery may offer for confirmation.
//
//   - A rollback apply already stored from the recorded plan means
//     rollback-confirm ran, so the attempt completes silently.
//   - A lock that no longer pins the recorded plan under the recorded owner
//     means the operator unlocked or another command pinned since, so the
//     attempt answers that the plan is out of date.
//   - A pin whose comment was recorded as posted completes silently.
//   - Otherwise the plan comment is posted again from the stored plan.
func (h *Handler) resumeRollbackCommand(ctx context.Context, repo string, pr int, installationID int64, requestedBy string, apply *storage.Apply, result CommandResult) (bool, error) {
	progress := result.Delivery.CommandProgress
	attrs := append(apply.LogAttrs(), "command", action.Rollback, "plan_id", progress.PlanID, "delivery_id", result.DeliveryID)
	stor := h.service.Storage()
	plan, err := stor.Plans().Get(ctx, progress.PlanID)
	if err != nil {
		h.logger.Error("failed to load the rollback plan an earlier attempt pinned; the delivery stays retryable", append(attrs, "error", err)...)
		return true, fmt.Errorf("rollback command load recorded plan %s %s#%d: %w", progress.PlanID, repo, pr, err)
	}
	if plan == nil {
		h.logger.Warn("the rollback plan an earlier attempt pinned is not stored; answering that the plan is out of date", attrs...)
		return h.postTerminalAnswer(repo, pr, installationID, result, h.commandErrorBody(action.Rollback, apply.Environment, requestedBy,
			rollbackCommandOutOfDateMessage(apply.ApplyIdentifier, apply.Database, apply.Environment, h.deploymentTenant())))
	}
	confirmed, err := stor.Applies().GetByPlan(ctx, plan.ID)
	if err != nil {
		h.logger.Error("failed to check whether the pinned rollback plan already ran; the delivery stays retryable", append(attrs, "error", err)...)
		return true, fmt.Errorf("rollback command look up apply for recorded plan %s %s#%d: %w", progress.PlanID, repo, pr, err)
	}
	if confirmed != nil {
		h.logger.Info("rollback delivery re-driven after rollback-confirm ran its plan; leaving the lock as it is and completing",
			append(attrs, "rollback_apply_id", confirmed.ApplyIdentifier)...)
		return false, nil
	}
	lock, err := stor.Locks().Get(ctx, apply.Database, apply.DatabaseType)
	if err != nil {
		h.logger.Error("failed to read the lock an earlier attempt pinned the rollback plan on; the delivery stays retryable", append(attrs, "error", err)...)
		return true, fmt.Errorf("rollback command read lock for recorded plan %s %s#%d database %s: %w", progress.PlanID, repo, pr, apply.Database, err)
	}
	if !rollbackPinIntact(lock, progress) {
		h.logger.Info("rollback delivery re-driven after its pinned plan stopped being the pending rollback; answering that the plan is out of date and leaving the lock as it is",
			append(attrs, "lock_owner", progress.LockOwner, "lock_present", lock != nil)...)
		return h.postTerminalAnswer(repo, pr, installationID, result, h.commandErrorBody(action.Rollback, apply.Environment, requestedBy,
			rollbackCommandOutOfDateMessage(apply.ApplyIdentifier, apply.Database, apply.Environment, h.deploymentTenant())))
	}
	if progress.CommentPostedAt != nil {
		h.logger.Info("rollback delivery re-driven after its plan comment was posted; completing without posting again",
			append(attrs, "comment_id", progress.CommentID)...)
		return false, nil
	}
	// A post that was started but never recorded as landed may or may not be
	// on the PR. Posting again risks a duplicate comment; not posting risks a
	// pinned plan nobody was shown, which rollback-confirm would still run.
	// A duplicate is the lesser harm, so the plan is posted again.
	body, err := h.storedRollbackPlanComment(ctx, apply, plan, requestedBy)
	if err != nil {
		h.logger.Error("failed to rebuild the pinned rollback plan comment from storage; the delivery stays retryable", append(attrs, "error", err)...)
		return true, fmt.Errorf("rollback command rebuild comment for recorded plan %s %s#%d: %w", progress.PlanID, repo, pr, err)
	}
	h.logger.Info("rollback delivery re-driven before its plan comment was recorded as posted; posting the pinned plan again",
		append(attrs, "comment_posting_started", progress.CommentPostingAt != nil)...)
	// The command cannot tell whether it took this lock or found it held, so
	// a withdrawal keeps the lock and clears only the pin.
	return h.postPinnedRollbackPlan(ctx, repo, pr, installationID, requestedBy, result, apply, lock, false, plan.PlanIdentifier, body)
}

// storedRollbackPlanComment renders the plan comment for a stored rollback
// plan, as the command that pinned it rendered it, with the changes the
// rollback keeps read from the source apply's plan. Lint warnings and the
// tables the rollback leaves alone are not stored with a plan, so the comment
// omits them; the unsafe changes come from the stored plan, as rollback-confirm
// gates on them.
func (h *Handler) storedRollbackPlanComment(ctx context.Context, apply *storage.Apply, plan *storage.Plan, requestedBy string) (string, error) {
	source, err := h.service.Storage().Plans().GetByID(ctx, apply.PlanID)
	if err != nil {
		return "", fmt.Errorf("load source plan of apply %s: %w", apply.ApplyIdentifier, err)
	}
	if source == nil {
		return "", fmt.Errorf("source plan of apply %s not found", apply.ApplyIdentifier)
	}
	kept, err := api.RollbackKeptChanges(source)
	if err != nil {
		return "", fmt.Errorf("list the changes a rollback of apply %s keeps: %w", apply.ApplyIdentifier, err)
	}
	planResp := api.PlanContentFromStorage(plan)
	planResp.RollbackKeeps = kept
	if len(kept) > 0 {
		planResp.RollbackKeepsPlanID = source.PlanIdentifier
	}
	commentData := h.rollbackPlanCommentData(apply, planResp, requestedBy)
	commentData.UnsafeChanges = rollbackPlanUnsafeChanges(plan)
	commentData.HasUnsafeChanges = len(commentData.UnsafeChanges) > 0
	return templates.RenderRollbackPlanComment(commentData), nil
}

// withdrawUndisclosedRollbackPin takes back a rollback pin whose plan comment
// failed to post. A lock this command acquired is released; a lock the PR
// already held keeps its hold with the pin cleared. Both writes are
// conditional on the lock still pinning this rollback, so a newer intent
// pinned meanwhile is left alone, and on no apply having been stored from the
// plan, so a rollback-confirm that already ran it keeps the pin its apply and
// every later confirm find it through (ST-2). When storage refuses for that
// reason the returned error matches storage.ErrRollbackPlanAlreadyApplied and
// the lock is untouched.
//
// A non-nil delivery makes both writes also
// conditional on the attempt still holding the delivery's lease, so an attempt
// another driver displaced since its last heartbeat leaves the pin for the
// driver that holds the delivery, which resumes from it and may already have
// posted its comment. The returned error then matches
// storage.ErrWebhookEventLeaseLost and the lock is untouched. recordUncertain
// says the attempt could not tell whether it recorded the pin. A lost lease
// then keeps the pin only when the delivery records it, since otherwise no
// attempt can find the pin. Once the pin is withdrawn, the plan the delivery
// recorded is cleared under the same lease, so a retry plans afresh.
func (h *Handler) withdrawUndisclosedRollbackPin(ctx context.Context, pinned *storage.Lock, acquiredByCommand bool, delivery *storage.WebhookEvent, recordUncertain bool) error {
	withdrawCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rollbackLockReleaseTimeout)
	defer cancel()
	locks := h.service.Storage().Locks()
	var lease *storage.WebhookEventLease
	if delivery != nil {
		lease = &storage.WebhookEventLease{ID: delivery.ID, Token: delivery.LeaseToken, RecordUncertain: recordUncertain}
	}
	var withdrawn bool
	var err error
	if acquiredByCommand {
		withdrawn, err = locks.ReleaseUnconsumedRollbackPin(withdrawCtx, pinned, lease)
	} else {
		withdrawn, err = locks.ClearPendingPlanID(withdrawCtx, pinned, lease)
	}
	attrs := []any{"repo", pinned.Repository, "pr", pinned.PullRequest, "database", pinned.DatabaseName,
		"database_type", pinned.DatabaseType, "owner", pinned.Owner, "expected_pending_plan_id", pinned.PendingPlanID,
		"acquired_by_command", acquiredByCommand}
	if errors.Is(err, storage.ErrWebhookEventLeaseLost) {
		h.logger.Warn("kept the rollback pin after a failed plan comment because this attempt lost the delivery; the attempt that holds it resumes from the recorded pin",
			append(attrs, "delivery_id", delivery.DeliveryID, "error", err)...)
	}
	if errors.Is(err, storage.ErrRollbackPlanAlreadyApplied) {
		h.logger.Warn("kept the rollback pin after a failed plan comment because rollback-confirm already started an apply from the plan; the pin stays for the confirms that find that apply",
			append(attrs, "error", err)...)
	}
	if err != nil {
		return fmt.Errorf("withdraw undisclosed rollback pin %s on database %s type %s owner %s: %w", pinned.PendingPlanID, pinned.DatabaseName, pinned.DatabaseType, pinned.Owner, err)
	}
	if !withdrawn {
		h.logger.Info("kept the lock after a failed rollback plan comment because its pending intent changed", attrs...)
		return nil
	}
	h.logger.Info("withdrew the rollback pin after a failed plan comment, so rollback-confirm cannot run a plan that was never shown", attrs...)
	return h.clearWithdrawnRollbackRecord(withdrawCtx, delivery, attrs)
}

// clearWithdrawnRollbackRecord clears the plan a delivery recorded once its
// pin was withdrawn, so a retry of the delivery plans afresh instead of
// answering that its plan is out of date. The write is guarded by the
// delivery's lease, so an attempt another driver displaced changes nothing.
// A record left in place only makes the retry answer that the plan is out of
// date, so a failed clear is returned for the retry and never undoes the
// withdrawal.
func (h *Handler) clearWithdrawnRollbackRecord(ctx context.Context, delivery *storage.WebhookEvent, attrs []any) error {
	if delivery == nil {
		return nil
	}
	if err := h.webhookEventStore().ClearCommandPlan(ctx, delivery.ID, delivery.LeaseToken); err != nil {
		h.logger.Warn("withdrew the rollback pin but could not clear the plan the delivery recorded; a retry that finds the record answers that the plan is out of date instead of planning again",
			append(attrs, "delivery_id", delivery.DeliveryID, "error", err)...)
		return fmt.Errorf("clear the rollback plan recorded on delivery %s: %w", delivery.DeliveryID, err)
	}
	return nil
}

// withdrawExhaustedRollbackPin withdraws the pin a rollback delivery recorded
// when the delivery ran out of attempts before its plan comment was recorded
// as posted. No attempt resumes the delivery, so a pin left in place would let
// rollback-confirm run a plan whose comment may never have reached the PR
// (RV-3). A pin whose comment was recorded as posted stays. The withdrawal is
// the one a failed post makes: it needs the delivery's lease, the lock still
// pinning the recorded plan, and no apply run from it. It keeps the lock,
// since the record does not say whether the command took it. The delivery is
// already terminal, so a failure is logged rather than retried.
func (h *Handler) withdrawExhaustedRollbackPin(parent context.Context, store storage.WebhookEventStore, event *storage.WebhookEvent) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), rollbackLockReleaseTimeout)
	defer cancel()
	pinned, err := h.unpostedRollbackPin(ctx, store, event)
	if err != nil {
		h.logger.Error("could not read the rollback pin of a delivery that ran out of attempts; a pin whose plan comment may not have posted can stay on the lock, so run schemabot unlock before confirming the rollback",
			"delivery_id", event.DeliveryID, "repo", event.Repository, "pr", event.PullRequest, "error", err)
		return
	}
	if pinned == nil {
		return
	}
	err = h.withdrawUndisclosedRollbackPin(ctx, pinned, false, event, false)
	if err != nil && !rollbackPinKeptOnPurpose(err) {
		h.logger.Error("withdrawing the rollback pin of a delivery that ran out of attempts before its plan comment was recorded as posted failed; if the lock still pins the plan, run schemabot unlock before confirming the rollback",
			"delivery_id", event.DeliveryID, "repo", event.Repository, "pr", event.PullRequest,
			"expected_pending_plan_id", pinned.PendingPlanID, "error", err)
	}
}

// rollbackPinKeptOnPurpose reports whether a withdrawal refused because the
// pin still has a reader: an apply rollback-confirm started from the plan, or
// the driver that holds the delivery now. withdrawUndisclosedRollbackPin logs
// both, and neither calls for an unlock.
func rollbackPinKeptOnPurpose(err error) bool {
	if errors.Is(err, storage.ErrRollbackPlanAlreadyApplied) {
		return true
	}
	return errors.Is(err, storage.ErrWebhookEventLeaseLost)
}

// unpostedRollbackPin returns the lock pin a rollback delivery recorded and
// never recorded a posted plan comment for, or nil, with the reason logged,
// when the delivery is not a rollback or has no such pin.
func (h *Handler) unpostedRollbackPin(ctx context.Context, store storage.WebhookEventStore, event *storage.WebhookEvent) (*storage.Lock, error) {
	attrs := []any{"delivery_id", event.DeliveryID, "event", event.Event, "repo", event.Repository, "pr", event.PullRequest}
	result, repo, pr, ok := h.exhaustedRollbackCommand(event, attrs)
	if !ok {
		return nil, nil
	}
	current, err := store.GetByDeliveryID(ctx, event.Provider, event.DeliveryID)
	if err != nil {
		return nil, fmt.Errorf("read rollback delivery %s: %w", event.DeliveryID, err)
	}
	if current == nil || current.CommandProgress == nil {
		h.logger.Debug("no rollback pin to withdraw: the exhausted delivery recorded no plan", attrs...)
		return nil, nil
	}
	progress := current.CommandProgress
	if progress.CommentPostedAt != nil {
		h.logger.Info("kept the rollback pin of a delivery that ran out of attempts, because its plan comment was recorded as posted",
			append(attrs, "plan_id", progress.PlanID, "comment_id", progress.CommentID)...)
		return nil, nil
	}
	pinned, err := h.recordedRollbackPin(ctx, result.ApplyID, progress)
	if err != nil {
		return nil, fmt.Errorf("rollback delivery %s: %w", event.DeliveryID, err)
	}
	pinned.Repository, pinned.PullRequest = repo, pr
	return pinned, nil
}

// exhaustedRollbackCommand returns the rollback command an exhausted delivery
// carries, with its repository and PR. It reports false, with the reason
// logged, when the delivery carries no rollback command.
func (h *Handler) exhaustedRollbackCommand(event *storage.WebhookEvent, attrs []any) (CommandResult, string, int, bool) {
	if event.Event != "issue_comment" {
		h.logger.Debug("no rollback pin to withdraw: the exhausted delivery is not a PR comment command", attrs...)
		return CommandResult{}, "", 0, false
	}
	result, repo, pr, _, _, err := durableIssueCommentCommand(event)
	if err != nil {
		h.logger.Debug("no rollback pin to withdraw: the exhausted delivery is not a PR comment command SchemaBot drives", append(attrs, "error", err)...)
		return CommandResult{}, "", 0, false
	}
	if result.Action != action.Rollback {
		h.logger.Debug("no rollback pin to withdraw: the exhausted delivery is not a rollback command", append(attrs, "command", result.Action)...)
		return CommandResult{}, "", 0, false
	}
	return result, repo, pr, true
}

// recordedRollbackPin returns the lock pin a rollback of applyID recorded as
// progress: the rollback plan, on the lock of the apply's database, under the
// recorded owner.
func (h *Handler) recordedRollbackPin(ctx context.Context, applyID string, progress *storage.WebhookCommandProgress) (*storage.Lock, error) {
	apply, err := h.service.Storage().Applies().GetByApplyIdentifier(ctx, applyID)
	if err != nil {
		return nil, fmt.Errorf("look up apply %s: %w", applyID, err)
	}
	if apply == nil {
		return nil, fmt.Errorf("apply %s not found", applyID)
	}
	return &storage.Lock{DatabaseName: apply.Database, DatabaseType: apply.DatabaseType, Owner: progress.LockOwner,
		PendingPlanID: rollbackPendingPlanID(progress.PlanID)}, nil
}

// rollbackPlanNotShownOutcome is the disposition for a rollback plan comment
// that never reached the PR, once the pin it would have disclosed was
// withdrawn. cause is the failure that stopped the comment, and withdrawErr is
// the withdrawal's own result.
//
// A rollback-confirm that stored its apply from the plan first leaves the pin
// in place, and the command has nothing left to retry: a re-drive would only
// find that apply and complete, and the plan comment would be posted over a
// rollback that is already running. That is the command's final state, so it
// is not a failure to retry. Every other outcome is retryable, with a failed
// withdrawal joined to cause so the disposition never claims a withdrawal that
// did not happen.
func rollbackPlanNotShownOutcome(cause, withdrawErr error) (bool, error) {
	if errors.Is(withdrawErr, storage.ErrRollbackPlanAlreadyApplied) {
		return false, nil
	}
	return true, errors.Join(cause, withdrawErr)
}

// rollbackPlanCommentData builds the rollback plan comment for the stored
// rollback plan planResp. The source apply ID stays in the comment metadata for
// auditability, but rollback-confirm loads the lock-pinned rollback plan so the
// user does not need to repeat the apply ID. The comment carries the stored
// plan's identifier, so reversal DDL cut to fit names the command that prints
// the plan in full: the schema files hold the desired schema, not the
// statements that reverse it.
func (h *Handler) rollbackPlanCommentData(apply *storage.Apply, planResp *apitypes.PlanResponse, requestedBy string) templates.PlanCommentData {
	return h.rollbackCommentData(apply.Database, apply.DatabaseType, apply.Environment, apply.ApplyIdentifier, planResp, requestedBy)
}

// rollbackKept returns what the apply being rolled back changed that the
// rollback leaves in place, and the tables it leaves alone because the apply
// did not change them, as the rollback plan reports them.
func rollbackKept(planResp *apitypes.PlanResponse) templates.RollbackKeptData {
	if planResp == nil {
		return templates.RollbackKeptData{}
	}
	return templates.RollbackKeptData{Changes: planResp.RollbackKeeps, PlanID: planResp.RollbackKeepsPlanID, LeftAlone: planResp.RollbackLeavesAlone}
}

// rollbackCommentData builds the comment data for a rollback plan, naming every
// unsafe change it carries, a divergent shard's included, so the change an
// operator consents to with --allow-unsafe is one the comment showed. It names
// every change that runs as direct execution too, since rollback-confirm runs
// those as native DDL that blocks writes and cannot be reverted.
func (h *Handler) rollbackCommentData(database, dbType, environment, sourceApplyID string, planResp *apitypes.PlanResponse, requestedBy string) templates.PlanCommentData {
	commentData := templates.PlanCommentData{
		Database:         database,
		Environment:      environment,
		RequestedBy:      requestedBy,
		OperationsAtOnce: h.plannedOperationsAtOnce(environment, plannedDeployments(planResp, nil)...),
		DatabaseType:     dbType,
		IsMySQL:          dbType == "mysql",
		ApplyID:          sourceApplyID,
		PlanID:           planResp.PlanID,
		Tenant:           h.deploymentTenant(),
		AgentHint:        h.agentHint(),
		CLIName:          h.cliName(),
	}

	commentData.Changes = rollbackKeyspaceChanges(planResp.Changes, planResp.Shards)
	commentData.RollbackKeeps = rollbackKept(planResp)
	commentData.RollbackRestores = planResp.RollbackRestores
	commentData.RollbackEmptyTables = planResp.RollbackEmptyTables
	commentData.DirectChanges = planDirectChanges(planResp)
	if unsafe := planUnsafeChanges(planResp); len(unsafe) > 0 {
		commentData.HasUnsafeChanges = true
		commentData.UnsafeChanges = unsafe
	}

	for _, w := range planResp.LintNonErrors() {
		commentData.LintViolations = append(commentData.LintViolations, templates.LintViolationData{
			Message:    w.Message,
			Table:      w.Table,
			Column:     w.Column,
			LinterName: w.Linter,
			Suggestion: w.Suggestion,
			Context:    w.Context,
			Namespace:  w.Namespace,
		})
	}
	commentData.Errors = planResp.Errors
	return commentData
}

// handleRollbackSourceError posts the user-facing answer for a source-apply
// validation failure and returns its durability disposition: a missing apply
// and a guardrail rejection are deterministic answers, while an internal
// validation failure stays retryable for a durable driver.
func (h *Handler) handleRollbackSourceError(ctx context.Context, repo string, pr int, installationID int64, requestedBy string, apply *storage.Apply, result CommandResult, err error) (bool, error) {
	applyID, environment := result.ApplyID, result.Environment
	if api.ControlOperationHTTPStatus(err) == http.StatusNotFound {
		return h.postTerminalAnswer(repo, pr, installationID, result, templates.RenderRollbackApplyNotFound(applyID))
	}
	database := ""
	if apply != nil {
		database = apply.Database
	}
	if !api.IsTerminalControlError(err) {
		h.logger.Error("rollback source validation failed; the rollback did not start",
			"repo", repo, "pr", pr, "environment", environment, "database", database,
			"command", action.Rollback, "apply_id", applyID, "error", err)
		h.postRollbackRetryableError(repo, pr, installationID, environment, requestedBy, result.SuppressRetryComments,
			rollbackSourceFailureMessage(err))
		return true, fmt.Errorf("rollback command validate source apply %s#%d apply %s: %w", repo, pr, applyID, err)
	}
	if api.IsInternalControlError(err) {
		return h.postRollbackTerminalInvariant("rollback source validation found a terminal data invariant violation",
			repo, pr, installationID, requestedBy, result, database, err)
	}
	h.logger.Warn("rollback rejected by source apply guardrails",
		"repo", repo, "pr", pr, "apply_id", applyID,
		"environment", environment, "database", database,
		"command", action.Rollback, "error", err)
	return h.postRollbackRejected(repo, pr, installationID, result, apply,
		h.rollbackRejectionReason(ctx, repo, pr, installationID, environment, applyID, err))
}

// rollbackRejectionReason is the reason a rollback rejection comment shows.
// A refusal whose remedy is to undo the apply without a rollback names the
// way for the state this pull request is in, which the server does not read;
// the scope check has already confirmed the apply came from this pull
// request. When the state cannot be read, the server's wording stands, since
// it names the way for every state.
func (h *Handler) rollbackRejectionReason(ctx context.Context, repo string, pr int, installationID int64, environment, applyID string, err error) string {
	undo, ok := errors.AsType[*api.RollbackUndoError](err)
	if !ok {
		return rollbackSourceFailureMessage(err)
	}
	remedy := templates.RollbackUndoRemedy(undo.ApplyID, h.prStateForRemedy(ctx, repo, pr, installationID, environment, applyID))
	if remedy == "" {
		return rollbackSourceFailureMessage(err)
	}
	return undo.Reason + ". " + remedy
}

// postRollbackRetryableError posts the error comment for a rollback exit that
// returns a retryable disposition. Synchronous handling posts it as the
// command's answer. The durable driver withholds it, because it re-drives the
// command and posts the one terminal answer itself if every attempt fails;
// posting here would repeat the comment on each attempt.
func (h *Handler) postRollbackRetryableError(repo string, pr int, installationID int64, environment, requestedBy string, suppress bool, message string) {
	if suppress {
		h.logger.Debug("withholding the rollback error comment because the durable driver will retry the command",
			"repo", repo, "pr", pr, "environment", environment, "command", action.Rollback)
		return
	}
	h.postCommandError(repo, pr, installationID, action.Rollback, environment, requestedBy, message)
}

// postRollbackConfirmRetryableError is postRollbackRetryableError for a
// rollback-confirm exit that returns a retryable disposition.
func (h *Handler) postRollbackConfirmRetryableError(repo string, pr int, installationID int64, environment, requestedBy string, suppress bool, message string) {
	if suppress {
		h.logger.Debug("withholding the rollback-confirm error comment because the durable driver will retry the command",
			"repo", repo, "pr", pr, "environment", environment, "command", action.RollbackConfirm)
		return
	}
	h.postCommandError(repo, pr, installationID, action.RollbackConfirm, environment, requestedBy, message)
}

// rollbackConfirmLockHeldError is the retryable error of a rollback-confirm
// that found nothing left to roll back but could not release the database
// lock. It carries what the lock-held answer names, so when every durable
// attempt fails the terminal answer still tells the operator the lock is held
// and how to release it, rather than only to run the command again.
type rollbackConfirmLockHeldError struct {
	database, environment, lockOwner string
	err                              error
}

func (e *rollbackConfirmLockHeldError) Error() string { return e.err.Error() }
func (e *rollbackConfirmLockHeldError) Unwrap() error { return e.err }

// rollbackPlanPostdatesConfirmation reports whether the rollback plan was
// created at or after the comment confirming it was written, so the comment's
// author cannot have seen it. Both times are whole seconds once stored, so a
// plan created in the comment's own second counts as newer: that costs a
// prompt to confirm again, the direction that fails safe. The comparison spans
// two clocks, GitHub's for the comment and SchemaBot's for the plan. A
// SchemaBot clock running ahead also only costs that prompt; one running
// behind narrows the bound by the skew. A zero comment time (a caller with no
// comment behind it) bounds nothing.
func rollbackPlanPostdatesConfirmation(plan *storage.Plan, confirmedAt time.Time) bool {
	if confirmedAt.IsZero() {
		return false
	}
	return !plan.CreatedAt.Before(confirmedAt.Truncate(time.Second))
}

// postRollbackTerminalInvariant logs an internal terminal invariant violation
// and posts the command error as the delivery's answer. It runs only after
// IsTerminalControlError has already classified the failure as terminal;
// IsInternalControlError is re-checked at the call sites because terminal
// covers two classes with different surfacing: an internal invariant
// violation (error-level log and a generic command error, handled here) and a
// sub-500 guardrail rejection (warn-level log and a rejection comment, handled
// by the caller).
func (h *Handler) postRollbackTerminalInvariant(logMsg, repo string, pr int, installationID int64, requestedBy string, result CommandResult, database string, err error) (bool, error) {
	attrs := []any{"repo", repo, "pr", pr, "apply_id", result.ApplyID, "environment", result.Environment, "command", action.Rollback}
	if database != "" {
		attrs = append(attrs, "database", database)
	}
	h.logger.Error(logMsg, append(attrs, "error", err)...)
	return h.postTerminalAnswer(repo, pr, installationID, result,
		h.commandErrorBody(action.Rollback, result.Environment, requestedBy, rollbackSourceFailureMessage(err)))
}

// asRolloutRollbackUnsupported reports whether err is a rollback refused
// because the apply's rollout plans each target against its own schema. The
// refusal is the command's answer, not a failure: in a PR the remedy is an
// apply of schema files without the change, which the comment names in place
// of the API's message.
func asRolloutRollbackUnsupported(err error) (*api.RolloutRollbackUnsupportedError, bool) {
	var unsupported *api.RolloutRollbackUnsupportedError
	if !errors.As(err, &unsupported) {
		return nil, false
	}
	return unsupported, true
}

// prStateForRemedy reads whether the PR is open, closed or merged, which
// decides where a remedy's schema files can be applied from. A failed read is
// logged and returns PRStateUnknown, and the comment words its remedy so it
// holds for every state.
func (h *Handler) prStateForRemedy(ctx context.Context, repo string, pr int, installationID int64, environment, applyID string) templates.PRState {
	client, err := h.clientForRepo(repo, installationID)
	if err != nil {
		h.logger.Warn("could not create a GitHub client to read the PR state for the rollback remedy; the comment names the remedy for every PR state",
			"repo", repo, "pr", pr, "environment", environment, "apply_id", applyID, "error", err)
		return templates.PRStateUnknown
	}
	prInfo, err := client.FetchPullRequestNoCache(ctx, repo, pr)
	if err != nil {
		h.logger.Warn("could not read the PR state to name the rollback remedy; the comment names the remedy for every PR state",
			"repo", repo, "pr", pr, "environment", environment, "apply_id", applyID, "error", err)
		return templates.PRStateUnknown
	}
	switch {
	case prInfo.Merged:
		return templates.PRStateMerged
	case prInfo.IsClosed():
		return templates.PRStateClosed
	default:
		return templates.PRStateOpen
	}
}

// postRollbackRejected posts the rejection comment for a rollback the source
// apply guardrails refused, as the command's terminal answer. The comment names
// the stored apply's database and environment when the apply is known, and the
// command's own environment otherwise.
func (h *Handler) postRollbackRejected(repo string, pr int, installationID int64, result CommandResult, apply *storage.Apply, reason string) (bool, error) {
	data := templates.RollbackRejectedData{
		ApplyID:     result.ApplyID,
		Environment: result.Environment,
		Reason:      reason,
	}
	if apply != nil {
		data.Database = apply.Database
		data.Environment = apply.Environment
	}
	return h.postTerminalAnswer(repo, pr, installationID, result, templates.RenderRollbackRejected(data))
}

// releaseRollbackLockAfterRejectedPlan releases the lock this command acquired
// once the rollback will not proceed. The release runs detached from the
// command's cancellation with its own timeout: the exits that need it include
// an expired command deadline, and the release must still happen so the
// database is not left locked with no pinned plan. The caller decides what a
// failed release means for its disposition: retryable exits join it into the
// returned error, terminal exits log it.
func (h *Handler) releaseRollbackLockAfterRejectedPlan(ctx context.Context, database, dbType, lockOwner string, release bool) error {
	if !release {
		return nil
	}
	releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rollbackLockReleaseTimeout)
	defer cancel()
	// The command took the lock with no pending plan, so it releases the lock
	// only while it still has none. Another command for the same PR may have
	// pinned a plan since; that pin is newer and is left in place.
	released, err := h.service.Storage().Locks().ReleaseIfPendingPlanID(releaseCtx, database, dbType, lockOwner, "")
	if err != nil {
		return fmt.Errorf("release rollback lock database %s type %s owner %s: %w", database, dbType, lockOwner, err)
	}
	if !released {
		h.logger.Info("rollback lock was not released: it is gone or another command for the PR pinned a plan on it since; leaving the current lock state untouched",
			"database", database, "database_type", dbType, "lock_owner", lockOwner)
	}
	return nil
}

// logRollbackLockWriteFailure records a lock write that stopped a rollback
// before it started. A lock someone else took after the command's check is a
// race the command answers on the PR, so it logs at info level; any other
// failure is an internal error and logs at error level. The raw error is logged
// here and never reaches the PR comment.
func (h *Handler) logRollbackLockWriteFailure(operation string, apply *storage.Apply, err error, extra ...any) {
	attrs := append(apply.LogAttrs(), "command", action.Rollback, "operation", operation)
	attrs = append(attrs, extra...)
	attrs = append(attrs, "error", err)
	if errors.Is(err, storage.ErrLockHeld) {
		h.logger.Info("rollback lock write lost the race to another holder; the rollback did not start and the PR comment says to run the command again", attrs...)
		return
	}
	h.logger.Error("rollback lock write failed; the rollback did not start", attrs...)
}

// logRollbackLockReleaseFailure records a lock release that did not happen on
// a terminal exit. The terminal disposition is still the command's answer —
// a re-drive would reproduce it, and a re-drive under the same lock owner
// skips the release anyway — but the database stays locked until an operator
// runs unlock, so the failure must be visible for triage.
func (h *Handler) logRollbackLockReleaseFailure(repo string, pr int, database, dbType, lockOwner string, err error) {
	if err == nil {
		return
	}
	h.logger.Error("rollback lock release failed; database stays locked until an operator runs unlock",
		"repo", repo, "pr", pr, "database", database, "database_type", dbType, "owner", lockOwner, "error", err)
}

// rollbackConfirmRejectionError marks a deterministic rollback-confirm
// rejection inside the pinned-plan resolution: the message is the command's
// answer, so a durable driver must not re-drive the delivery, while plain
// errors from the same lookups stay retryable.
type rollbackConfirmRejectionError struct{ err error }

func (e *rollbackConfirmRejectionError) Error() string { return e.err.Error() }
func (e *rollbackConfirmRejectionError) Unwrap() error { return e.err }

// rollbackConfirmRejection marks err as the command's answer. Every rejection
// SchemaBot raises today is a rollbackConfirmRefusal; a cause that is not an
// authored refusal still renders as the generic line, never as its own text.
func rollbackConfirmRejection(err error) error { return &rollbackConfirmRejectionError{err: err} }

// rollbackConfirmRefusalError is a rollback-confirm rejection whose words
// SchemaBot wrote for the person who ran the command, from the lock and plan
// identifiers, so a PR comment shows them as they stand.
type rollbackConfirmRefusalError struct{ message string }

func (e *rollbackConfirmRefusalError) Error() string { return e.message }

// rollbackConfirmRefusal is rollbackConfirmRejection for a refusal SchemaBot
// words itself.
func rollbackConfirmRefusal(format string, args ...any) error {
	return rollbackConfirmRejection(&rollbackConfirmRefusalError{message: fmt.Sprintf(format, args...)})
}

func isRollbackConfirmRejection(err error) bool {
	var rejection *rollbackConfirmRejectionError
	return errors.As(err, &rejection)
}

// rollbackConfirmCommandCore verifies the lock, loads the rollback plan pinned
// by the preceding rollback command, and executes the apply. It returns a
// durability disposition for a durable issue_comment driver:
//
//   - retry=true, err!=nil — a transient infrastructure failure before the
//     rollback apply is dispatched (command bootstrap, a storage read inside
//     the pinned-plan resolution, an unevaluable authorization gate, or a
//     failed lock release when there is nothing left to roll back) that a
//     durable driver should re-drive; the same window may succeed on a later
//     attempt. Also a durable run cancelled at or after the dispatch, which
//     posts nothing.
//   - retry=false, err=nil — a terminal outcome that is the command's answer
//     (no pending rollback, a deterministic pinned-plan rejection, an
//     authorization block on the merits, nothing left to roll back, unsafe
//     changes refused without --allow-unsafe, or any other exit at or after
//     the ExecuteApply dispatch).
//   - retry=true, err wrapping errAnswerNotPosted — a terminal answer that
//     GitHub failed to take under the durable driver. The pinned-plan
//     rejections, the no-lock answer and the restore-check refusals read
//     locks or check rows that can change before the re-drive, so they are
//     recorded on the delivery first (postRecordedAnswer) and the re-drive
//     posts the recorded answer without running the command. The
//     plan-predates-confirmation, unsafe-changes and --defer-cutover answers
//     depend only on the pinned plan, and the already-confirmed answer on the
//     apply that plan produced, so the re-drive runs the command again and
//     reaches the same answer. The already-confirmed answer can also follow
//     the ExecuteApply dispatch, when storage refused a second apply from the
//     plan; its re-drive finds that apply and answers with it. The other
//     answers that follow a lock release or the dispatch are not re-driven,
//     since a re-run could not be shown to reach the same state.
//   - retry=false, err!=nil — a deterministic failure a re-drive would only
//     reproduce (a GitHub App resolution failure): the delivery must not be
//     re-driven, but the command never ran and no PR comment could be posted,
//     so the error is recorded on the delivery as its only triage trail
//     rather than marking it completed.
//
// Every exit at or after the ExecuteApply call is terminal, except two: the
// already-confirmed answer to a lost race that GitHub failed to take, above,
// and a durable run cancelled (shutdown or lease loss) during or after the
// dispatch, for which the core withholds the failure comment it would post and
// reports retry=true. A re-drive never stores a second apply from the plan:
// it finds the apply the plan produced and answers with it, and storage
// refuses a second one in the transaction that creates it (ST-2). The pinned
// lock is not released on failures where its intent is unchanged, so recovery
// for those pre-acceptance failures is re-issuing rollback-confirm. If the
// lock intent changed, recovery starts with a fresh rollback command.
//
// A gate block is terminal only when the gate evaluated its inputs and
// blocked on the merits. A gate that could not evaluate (for example a
// GitHub team-membership read failed) returns an error, which the core
// classifies retryable: the gate still fails closed for this delivery, but
// the outcome is not the command's answer.
//
// A posted PR comment does not imply a terminal disposition: under
// synchronous handling retryable sites post best-effort error comments too.
// Under the durable driver they post nothing, and the driver posts the one
// terminal answer if every attempt fails.
//
// A re-drive after the rollback apply was stored resolves the same pinned
// plan, finds the apply that plan already produced, and answers with it
// instead of storing a second one. While that apply is still running, the
// re-drive also takes the steps an earlier attempt may have stopped before:
// it claims the PR's check for the rollback and posts the progress comment if
// the apply has none.
//
// The parent context scopes the command beyond its own timeout: the
// request path passes context.Background(), while the durable driver
// passes its run context so lease loss or shutdown cancels in-flight work.
//
// The core logs each failure at its site, so the request path can
// discard the result without losing observability.
func (h *Handler) rollbackConfirmCommandCore(parent context.Context, repo string, pr int, environment string, installationID int64, requestedBy string, result CommandResult) (bool, error) {
	ctx, cancel, client, err := h.commandBootstrap(parent, repo, installationID)
	if err != nil {
		// A GitHub App resolution failure inside the bootstrap is deterministic
		// per deployment config, so a re-drive reproduces it; recovery is an
		// operator fixing the App mapping and the user re-issuing the command.
		// The command never ran and no PR comment could be posted, so the
		// error is returned (with retry=false) to record the failure on the
		// delivery instead of marking it completed. Other bootstrap failures
		// (an installation token fetch, for example) are transient and stay
		// retryable.
		if errors.Is(err, errGitHubAppResolution) {
			h.logger.Error("rollback-confirm blocked: cannot resolve GitHub App client for repo",
				"repo", repo, "pr", pr, "environment", environment, "error", err)
			return false, fmt.Errorf("rollback-confirm command bootstrap %s#%d: %w", repo, pr, err)
		}
		h.logger.Error("rollback-confirm: failed to bootstrap command", "repo", repo, "pr", pr,
			"environment", environment, "error", err)
		return true, fmt.Errorf("rollback-confirm command bootstrap %s#%d: %w", repo, pr, err)
	}
	defer cancel()

	lockOwner := fmt.Sprintf("%s#%d", repo, pr)
	existingLock, rollbackPlan, err := h.rollbackConfirmPlanForPR(ctx, repo, pr, environment, lockOwner)
	if err != nil {
		h.logger.Error("failed to resolve rollback-confirm plan; nothing was confirmed and nothing ran",
			"repo", repo, "pr", pr, "environment", environment, "command", action.RollbackConfirm, "error", err)
		if isRollbackConfirmRejection(err) {
			// The rejection reads the PR's rollback locks, which can change
			// before a re-drive: with one of two pending plans released, a
			// re-run would confirm the other. So the answer is recorded and a
			// re-drive posts it instead of deciding again (AV-7).
			return h.postRecordedAnswer(ctx, repo, pr, installationID, result,
				h.commandErrorBody(action.RollbackConfirm, environment, requestedBy, rollbackConfirmPlanFailureMessage(err, environment)))
		}
		h.postRollbackConfirmRetryableError(repo, pr, installationID, environment, requestedBy, result.SuppressRetryComments,
			rollbackConfirmPlanFailureMessage(err, environment))
		return true, fmt.Errorf("rollback-confirm command resolve pinned plan %s#%d environment %s: %w", repo, pr, environment, err)
	}
	if existingLock == nil || rollbackPlan == nil {
		// On an aggregate repo an unscoped rollback-confirm fans out to every
		// deployment, but only the deployment holding the pinned rollback lock
		// has anything to confirm. One with no pending rollback stays silent so
		// only the owning deployment answers.
		if h.silentOnUnscopedFanOut(repo, result.Tenant) {
			h.logger.Info("unscoped fan-out rollback-confirm found no pending rollback on this deployment; staying silent so the owning deployment responds",
				"repo", repo, "pr", pr, "environment", environment)
			return false, nil
		}
		// Recorded for the same reason: a re-drive gives this answer, not
		// whatever a lock taken or released since then would decide.
		return h.postRecordedAnswer(ctx, repo, pr, installationID, result, templates.RenderRollbackConfirmNoLock("", environment, h.deploymentTenant()))
	}
	h.acknowledgeCommandActPoint(repo, pr, installationID, result)

	database := rollbackPlan.Database
	dbType := rollbackPlan.DatabaseType
	schemaResult := &ghclient.SchemaRequestResult{
		Database:    database,
		Type:        dbType,
		Repository:  repo,
		PullRequest: pr,
	}

	// Rollback-confirm executes DDL on the target, so the actor must be an
	// authorized admin/operator before any lock is released or acted on. The
	// database comes from the lock-pinned rollback plan instead of current PR
	// files so confirmation follows the reviewed rollback artifact.
	blocked, authErr := h.enforcePRCommandActorAuthorization(ctx, client, repo, pr, installationID, requestedBy, database, dbType, environment, action.RollbackConfirm, result)
	if authErr != nil {
		return true, fmt.Errorf("rollback-confirm command actor authorization gate %s#%d database %s: %w", repo, pr, database, authErr)
	}
	if blocked {
		return false, nil
	}

	// A merged PR's change is on the base branch, so a confirmation from it is
	// refused before anything is released or run. Any pinned rollback is left
	// untouched.
	if merged, gateErr := h.enforceRollbackPRNotMerged(ctx, client, repo, pr, installationID, action.RollbackConfirm, environment, database, dbType, requestedBy, result.SuppressRetryComments); gateErr != nil {
		return true, fmt.Errorf("rollback-confirm command merged-PR gate %s#%d database %s: %w", repo, pr, database, gateErr)
	} else if merged {
		return false, nil
	}

	// A confirmation consents to the rollback plan its author was shown, so
	// it never confirms a plan pinned after the comment was written. A durable
	// delivery can run long after its comment: a backlog, or a replay after a
	// lost completion write, by which time the first rollback apply may have
	// failed and a newer rollback command pinned a different plan. Neither
	// duplicate guard below catches that plan, since nothing has run from it
	// yet, so without this check the old comment, and any --allow-unsafe it
	// carried, would start it. The pin is left in place for a fresh confirm.
	if rollbackPlanPostdatesConfirmation(rollbackPlan, result.RequestedAt) {
		h.logger.Warn("rollback-confirm refused: the pinned rollback plan was created after the confirmation was written; nothing ran and the pending rollback is kept",
			"repo", repo, "pr", pr, "database", database, "database_type", dbType,
			"environment", environment, "plan_id", rollbackPlan.PlanIdentifier,
			"plan_created_at", rollbackPlan.CreatedAt, "command_requested_at", result.RequestedAt,
			"delivery_id", result.DeliveryID)
		return h.postTerminalAnswer(repo, pr, installationID, result, h.commandErrorBody(action.RollbackConfirm, environment, requestedBy,
			fmt.Sprintf(msgRollbackConfirmPredatesPlan, ui.CodeSpan(environment),
				ui.CodeSpan(templates.TenantCommand("schemabot "+action.RollbackConfirm, environment, h.deploymentTenant())))))
	}

	// A rollback plan runs once. The lock keeps pinning the plan after its
	// rollback apply is stored, so a second rollback-confirm — a repeated
	// comment, or a re-drive of this one — resolves the same plan and would
	// store a second apply from it. The check runs after the authorization
	// gate so it cannot tell an unauthorized actor whether a rollback ran.
	confirm := rollbackConfirmRequest{repo: repo, pr: pr, installationID: installationID, requestedBy: requestedBy,
		environment: environment, plan: rollbackPlan, lock: existingLock}
	if done, retry, err := h.answerRollbackAlreadyConfirmed(ctx, repo, pr, installationID, requestedBy, environment, rollbackPlan, result,
		&rollbackStartRepair{client: client, run: parent, confirm: confirm}); done {
		return retry, err
	}

	// If no changes remain, release the lock and notify. The release is
	// conditioned on the observed pending plan so a newer same-owner intent
	// acquired after the resolution above stays intact; a mismatch or missing
	// lock is a no-op because the release's job is already done. A failed
	// release stays retryable: nothing has executed yet and a re-drive
	// re-resolves the pinned plan and retries the release, so the lock is not
	// stranded on a transient storage write failure.
	if !planHasChanges(rollbackPlan) {
		released, relErr := h.service.Storage().Locks().ReleaseIfPendingPlanID(ctx, database, dbType, lockOwner, existingLock.PendingPlanID)
		if relErr != nil {
			h.logger.Error("rollback-confirm found nothing to roll back but failed to release the database lock; applies on this database stay blocked until a re-issued rollback-confirm releases it",
				"repo", repo, "pr", pr, "database", database,
				"database_type", dbType, "environment", environment,
				"lock_owner", lockOwner, "error", relErr)
			if result.SuppressRetryComments {
				h.logger.Debug("withholding the rollback-confirm lock release error comment because the durable driver will retry the command",
					"repo", repo, "pr", pr, "database", database, "environment", environment, "command", action.RollbackConfirm)
			} else {
				h.postComment(repo, pr, installationID,
					templates.RenderRollbackAlreadyRolledBackLockHeld(database, environment, lockOwner, h.deploymentTenant()))
			}
			return true, &rollbackConfirmLockHeldError{
				database: database, environment: environment, lockOwner: lockOwner,
				err: fmt.Errorf("rollback-confirm command release lock with nothing to roll back %s#%d database %s type %s owner %s: %w",
					repo, pr, database, dbType, lockOwner, relErr),
			}
		}
		if !released {
			h.logger.Info("rollback-confirm found nothing to roll back and the pinned rollback lock was already released or superseded; leaving the current lock state untouched",
				"repo", repo, "pr", pr, "database", database,
				"database_type", dbType, "environment", environment,
				"lock_owner", lockOwner, "pending_plan_id", existingLock.PendingPlanID)
		}
		h.postComment(repo, pr, installationID,
			templates.RenderRollbackAlreadyRolledBack(database, environment))
		return false, nil
	}

	// A rollback runs its unsafe changes only with --allow-unsafe, like an
	// apply. The refusal leaves the lock pin in place, so re-issuing the
	// command with the flag confirms the same plan.
	if blocked, retry, err := h.blockRollbackUnsafeWithoutOptIn(repo, pr, installationID, rollbackPlan, environment, requestedBy, result); blocked {
		return retry, err
	}

	// --defer-cutover has nothing to defer when every change runs as direct
	// execution. The refusal keeps the lock pin, so confirming again without
	// the flag runs the same plan. The offered command keeps the consent the
	// operator already gave, so it drops only --defer-cutover.
	if result.DeferCutover && rollbackPlan.AllChangesDirect() {
		h.logger.Info("rollback-confirm rejected: --defer-cutover on a rollback plan whose every change runs as direct execution; the pending rollback is kept",
			"repo", repo, "pr", pr, "database", database, "database_type", dbType,
			"environment", environment, "plan_id", rollbackPlan.PlanIdentifier)
		retryCommand := templates.TenantCommand("schemabot "+action.RollbackConfirm, environment, h.deploymentTenant())
		if result.AllowUnsafe {
			retryCommand += " --allow-unsafe"
		}
		return h.postTerminalAnswer(repo, pr, installationID, result, h.commandErrorBody(action.RollbackConfirm, environment, requestedBy,
			fmt.Sprintf(msgDeferCutoverAllDirectRollbackConfirm, retryCommand)))
	}

	if stop, retry, err := h.gateRollbackRestoresOnCheck(ctx, confirm, result); stop {
		return retry, err
	}

	// Build apply options. The apply is marked as a rollback so the terminal
	// check update lands action_required (the PR's change is reverted) even
	// when an operator driver, not this command's observer, publishes the
	// terminal result. Consent to unsafe changes is sent only when the
	// operator gave it.
	options := map[string]string{
		"rollback": "true",
	}
	if result.AllowUnsafe {
		options["allow_unsafe"] = "true"
	}
	if result.DeferCutover {
		options["defer_cutover"] = "true"
	}

	// The command bootstrap already resolved this factory, so this lookup only
	// fails when the deployment config changed mid-command. The failure is
	// still deterministic for a re-drive against the changed config, so it
	// stays terminal; recovery is fixing the config and re-issuing the command.
	factory, factoryErr := h.factoryForRepo(repo)
	if factoryErr != nil {
		h.logger.Error("rollback blocked: cannot resolve GitHub App client for repo",
			"repo", repo, "pr", pr, "database", database, "environment", environment, "error", factoryErr)
		return false, nil
	}

	observerCfg := h.commentObserverConfig(factory, repo, pr, installationID)
	observerCfg.DeferCutover = options["defer_cutover"] == "true"
	observerCfg.OnTerminalHook = func(a *storage.Apply) {
		// refreshChecksForTerminalApply routes a completed rollback straight
		// to action_required so the stored check state never passes through
		// success while the PR's schema change is reverted on the target.
		h.refreshChecksForTerminalApply(context.Background(), a, "rollback confirm")
	}
	observer := NewCommentObserver(observerCfg)
	pendingObserver := h.service.SetPendingObserver(database, rollbackPlan.Deployment, environment, observer)

	// Execute apply with the rollback plan. The caller attributes the apply to
	// the user who confirmed the rollback, not the lock owner (repo#pr), so
	// history and progress views show who acted.
	//
	// The expected lock owner and pending plan pin the rollback to the lock
	// intent the confirm resolved: storage re-checks both in the transaction
	// that stores the apply, so an unlock or a newer pin landing after the
	// resolution above rejects the rollback instead of running it, and any
	// unsafe changes it was consented for, under a lock that no longer names
	// this plan.
	applyReq := api.ApplyRequest{
		PlanID:                rollbackPlan.PlanIdentifier,
		Environment:           environment,
		Options:               options,
		Caller:                formatGitHubCaller(requestedBy, repo, pr),
		InstallationID:        installationID,
		ExpectedLockOwner:     lockOwner,
		ExpectedPendingPlanID: existingLock.PendingPlanID,
	}

	// Every exit from here on is terminal for a durable driver unless its run
	// was cancelled. ExecuteApply stores a pending apply for an operator driver
	// to run; an error back from it does not prove nothing was stored (the
	// storage commit can be ambiguous), so the posted error is the answer and
	// a re-issued rollback-confirm names the apply if one was stored. A
	// dispatch rejected for a changed lock intent stored nothing, but the pin
	// this confirm resolved is gone, so there is nothing left for a re-drive to
	// confirm. If the lock intent is unchanged, a dispatch error leaves the
	// pin in place for another rollback-confirm; if it changed, the user must
	// start with a fresh rollback command.
	applyResp, applyID, err := h.service.ExecuteApply(ctx, applyReq)
	if err != nil {
		h.service.ClearPendingObserver(pendingObserver)
		if runErr := parent.Err(); runErr != nil {
			// The durable driver re-drives a cancelled run, so a failure
			// comment here would be followed by the re-drive's answer naming
			// the rollback apply this dispatch may have stored. The
			// request path's context is never cancelled.
			h.logger.Warn("rollback-confirm run was cancelled while dispatching the rollback apply; withholding the failure comment because the driver re-drives the command, which answers with the rollback apply if one was stored",
				"repo", repo, "pr", pr, "database", database, "database_type", dbType,
				"environment", environment, "plan_id", rollbackPlan.PlanIdentifier,
				"delivery_id", result.DeliveryID, "error", err)
			return true, fmt.Errorf("rollback-confirm command dispatch rollback plan %s %s#%d environment %s: run cancelled: %w (dispatch error: %w)",
				rollbackPlan.PlanIdentifier, repo, pr, environment, runErr, err)
		}
		if errors.Is(err, storage.ErrRollbackPlanAlreadyApplied) {
			// Another confirm of this plan stored its apply after the check
			// above read none, and storage refused this one in the create.
			// Answer it the same way as a repeated confirm.
			h.logger.Info("rollback-confirm lost the race to another confirm of the same rollback plan; storage refused a second apply",
				"repo", repo, "pr", pr, "database", database, "database_type", dbType,
				"environment", environment, "plan_id", rollbackPlan.PlanIdentifier, "error", err)
			// The confirm that won is still taking the steps that follow its
			// dispatch, so this answer leaves them to it.
			if done, retry, answerErr := h.answerRollbackAlreadyConfirmed(ctx, repo, pr, installationID, requestedBy, environment, rollbackPlan, result, nil); done {
				return retry, answerErr
			}
			h.logger.Error("storage refused a second apply from this rollback plan, but no apply for the plan was found; posting the generic rollback error",
				"repo", repo, "pr", pr, "database", database, "database_type", dbType,
				"environment", environment, "plan_id", rollbackPlan.PlanIdentifier)
		}
		if isChangeGateError(err) {
			// The change gates never hold a pinned PR rollback (AZ-10), so
			// this is defense in depth: should one refuse it, the refusal
			// stores nothing, leaves the pin in place, and is posted as a
			// gate's refusal rather than as a failed rollback.
			h.logger.Info("rollback refused by a change gate", "repo", repo, "pr", pr, "database", database,
				"database_type", dbType, "environment", environment, "plan_id", rollbackPlan.PlanIdentifier, "error", err)
			h.postChangeGateRefusal(repo, pr, installationID, action.RollbackConfirm, environment, requestedBy, err)
			return false, nil
		}
		if errors.Is(err, storage.ErrLockIntentChanged) {
			h.logger.Warn("rollback-confirm rejected: the database lock no longer pins the confirmed rollback plan; no rollback apply was created",
				"repo", repo, "pr", pr, "database", database, "database_type", dbType,
				"environment", environment, "plan_id", rollbackPlan.PlanIdentifier,
				"lock_owner", lockOwner, "pending_plan_id", existingLock.PendingPlanID, "error", err)
		} else {
			h.logger.Error("rollback apply failed", "repo", repo, "pr", pr, "database", database,
				"database_type", dbType, "environment", environment, "plan_id", rollbackPlan.PlanIdentifier, "error", err)
		}
		h.postCommandError(repo, pr, installationID, action.RollbackConfirm, environment, requestedBy, rollbackExecutionErrorMessage(environment, h.deploymentTenant(), err))
		return false, nil
	}

	if !applyResp.Accepted {
		h.service.ClearPendingObserver(pendingObserver)
		h.postComment(repo, pr, installationID,
			templates.RenderRollbackNotAccepted(database, environment, applyResp.ErrorMessage))
		return false, nil
	}

	if h.answerRollbackRestored(ctx, confirm, applyResp) {
		h.service.ClearPendingObserver(pendingObserver)
		return false, nil
	}

	// Track rollback progress. After the rollback apply completes, set the check
	// to action_required because the PR's schema changes need to be re-applied.
	// ExecuteApply rejects accepted rollbacks unless SchemaBot stored its own
	// apply row. Keep this guard fail-closed in case that invariant changes.
	if applyID <= 0 {
		h.service.ClearPendingObserver(pendingObserver)
		h.logger.Error("accepted rollback did not return an apply id",
			"repo", repo, "pr", pr, "database", database,
			"database_type", dbType, "environment", environment)
		h.postCommandError(repo, pr, installationID, action.RollbackConfirm, environment, requestedBy, "Rollback was accepted, but SchemaBot did not receive a stored apply ID. SchemaBot cannot safely track progress or update required status checks. An operator must reconcile the apply state before retrying.")
		return false, nil
	}

	apply, err := h.service.Storage().Applies().Get(ctx, applyID)
	if err != nil {
		// The apply is stored, so the next rollback-confirm of this plan, a
		// re-drive included, finds it and claims the check for it.
		h.logger.Error("failed to load rollback apply after accepted rollback; leaving the check claim to the next rollback-confirm of this plan, which finds the stored apply",
			"repo", repo, "pr", pr, "database", database,
			"database_type", dbType, "environment", environment,
			"apply_id", applyResp.ApplyID, "delivery_id", result.DeliveryID, "error", err)
		return true, fmt.Errorf("rollback-confirm command load rollback apply %s %s#%d after dispatch: %w",
			applyResp.ApplyID, repo, pr, err)
	}
	if apply == nil {
		h.logger.Error("rollback apply missing after accepted apply",
			"repo", repo, "pr", pr, "database", database,
			"database_type", dbType, "environment", environment,
			"apply_id", applyResp.ApplyID)
		return false, nil
	}
	if err := h.updateCheckRecordForApplyStart(ctx, client, repo, pr, schemaResult, environment, apply, applyChangeSummary{}); err != nil {
		if runErr := parent.Err(); runErr != nil {
			// The re-drive of a cancelled run claims the check for this apply,
			// so the failure comment is withheld for its answer.
			h.logger.Warn("rollback-confirm run was cancelled while marking the check in_progress for the rollback; withholding the failure comment because the driver re-drives the command, which claims the check",
				append(apply.LogAttrs(), "command", action.RollbackConfirm, "delivery_id", result.DeliveryID, "error", err)...)
			return true, fmt.Errorf("rollback-confirm command mark check in_progress for rollback apply %s %s#%d: run cancelled: %w (check error: %w)",
				apply.ApplyIdentifier, repo, pr, runErr, err)
		}
		if isApplyStartCheckRefusal(err) {
			h.logger.Warn("rollback-confirm left the check as it is for the rollback apply because a review-time block refuses the claim",
				append(apply.LogAttrs(), "command", action.RollbackConfirm, "error", err)...)
			h.postCommandError(repo, pr, installationID, action.RollbackConfirm, environment, requestedBy,
				rollbackCheckUpdateFailedMessage(err, database, environment))
			return false, nil
		}
		// The apply is stored, so the re-drive finds it running and claims
		// the check from stored state, as any later confirm of the plan does.
		h.logger.Error("failed to mark check in_progress for rollback; the command stays retryable and the next rollback-confirm of this plan claims it",
			append(apply.LogAttrs(), "command", action.RollbackConfirm, "delivery_id", result.DeliveryID, "error", err)...)
		h.postRollbackConfirmRetryableError(repo, pr, installationID, environment, requestedBy, result.SuppressRetryComments,
			rollbackCheckUpdateFailedMessage(err, database, environment))
		return true, fmt.Errorf("rollback-confirm command mark check in_progress for rollback apply %s %s#%d: %w",
			apply.ApplyIdentifier, repo, pr, err)
	}

	// Post initial progress comment for the observer to edit. VSchema status is
	// omitted on this first comment — the observer refreshes it from engine
	// display metadata on the next progress tick.
	progressBody := formatProgressComment(apply, nil, nil, h.deploymentTenant(), freshProgressCommentCadence())
	h.postInitialProgressComment(ctx, repo, pr, installationID, apply, progressBody)
	return false, nil
}

// answerRollbackAlreadyConfirmed answers a rollback-confirm whose pinned
// rollback plan already produced an apply, and reports done=true with the
// command's disposition when it did. Nothing runs on that path: the answer
// names the existing apply and is terminal once it lands, and an answer GitHub
// failed to take leaves the delivery retryable. A failed lookup is also done: it
// proves nothing either way, so the command stops before anything runs and
// stays retryable. done=false means no apply exists for the plan and the
// confirm proceeds.
//
// A non-nil repair finishes the start of a rollback apply that is still
// running (rollbackStartRepair): it claims the PR's check for the apply before
// the answer when the stored check row does not name the apply, and posts the
// apply's progress comment after the answer when none is tracked, so the
// comment lands at the bottom of the PR. The progress comment is posted even
// when the apply has finished since, unless its summary is already on the PR
// (postInitialProgressComment). A confirm that finds both in place only answers.
func (h *Handler) answerRollbackAlreadyConfirmed(ctx context.Context, repo string, pr int, installationID int64, requestedBy, environment string, plan *storage.Plan, result CommandResult, repair *rollbackStartRepair) (done, retry bool, err error) {
	existing, err := h.service.Storage().Applies().GetByPlan(ctx, plan.ID)
	if err != nil {
		h.logger.Error("rollback-confirm could not check whether the pinned rollback plan already ran; nothing ran",
			"repo", repo, "pr", pr, "database", plan.Database, "database_type", plan.DatabaseType,
			"environment", environment, "plan_id", plan.PlanIdentifier, "command", action.RollbackConfirm, "error", err)
		h.postRollbackConfirmRetryableError(repo, pr, installationID, environment, requestedBy, result.SuppressRetryComments,
			fmt.Sprintf("SchemaBot could not check whether this rollback plan already ran in %s, so nothing ran. %s", ui.CodeSpan(environment), rerunAdvice))
		return true, true, fmt.Errorf("rollback-confirm command look up apply for rollback plan %s %s#%d: %w", plan.PlanIdentifier, repo, pr, err)
	}
	if existing == nil {
		return false, false, nil
	}
	h.logger.Info("rollback-confirm found that the pinned rollback plan already produced an apply; nothing new was started",
		append(existing.LogAttrs(), "command", action.RollbackConfirm, "plan_id", plan.PlanIdentifier)...)
	if repair != nil && rollbackStoredRestoreOnly(plan, existing) {
		h.finishStoredRestoreOnlyRollback(ctx, repair.confirm, existing)
		return true, false, nil
	}
	data := h.rollbackAlreadyConfirmedData(ctx, plan.Database, environment, existing)
	var start rollbackStartGaps
	if repair != nil {
		// The progress comment is read even for an apply that has finished:
		// an earlier attempt whose answer GitHub refused stopped before
		// posting it, and the apply may have finished before this re-drive.
		start, err = h.readRollbackStartGaps(ctx, repo, pr, environment, plan, existing, data.Finished)
		if err != nil {
			h.logger.Error("rollback-confirm could not read whether the rollback apply's check and progress comment are in place; nothing was posted",
				append(existing.LogAttrs(), "command", action.RollbackConfirm, "delivery_id", result.DeliveryID, "error", err)...)
			h.postRollbackConfirmRetryableError(repo, pr, installationID, environment, requestedBy, result.SuppressRetryComments,
				fmt.Sprintf("The rollback for %s in %s already started, but SchemaBot could not check whether its required status check and progress comment are in place. %s", ui.CodeSpan(plan.Database), ui.CodeSpan(environment), rerunAdvice))
			return true, true, fmt.Errorf("rollback-confirm command read start state of running rollback apply %s %s#%d: %w",
				existing.ApplyIdentifier, repo, pr, err)
		}
	}
	if start.checkUnclaimed {
		if stop, retry, err := h.claimCheckBeforeAlreadyConfirmedAnswer(ctx, existing, result, repair); stop {
			return true, retry, err
		}
	}
	if repair != nil && !data.Finished && !start.checkUnclaimed {
		// The check row names the rollback, but the Check Run is published
		// only after the row is written, so a run that stopped in between left
		// it showing the apply being rolled back. Recomputing the aggregate is
		// idempotent, and a repeated confirm is rare and human-driven.
		h.logger.Info("rollback-confirm found the check row already naming the running rollback apply; refreshing the aggregate Check Run from stored check state",
			append(existing.LogAttrs(), "command", action.RollbackConfirm, "head_sha", start.checkHeadSHA)...)
		h.updateAggregateCheck(ctx, repair.client, repo, pr, start.checkHeadSHA)
	}
	if retry, postErr := h.postTerminalAnswer(repo, pr, installationID, result, templates.RenderRollbackAlreadyConfirmed(data)); retry {
		// The re-drive reads the gaps again and posts the progress comment
		// after the answer lands.
		return true, true, postErr
	}
	if start.progressCommentMissing {
		h.logger.Info("rollback-confirm found no progress comment for the running rollback apply; posting it",
			append(existing.LogAttrs(), "command", action.RollbackConfirm)...)
		progressBody := formatProgressComment(existing, nil, nil, h.deploymentTenant(), freshProgressCommentCadence())
		h.postInitialProgressComment(ctx, repo, pr, installationID, existing, progressBody)
	}
	return true, false, nil
}

// claimCheckBeforeAlreadyConfirmedAnswer claims the PR's check for the running
// rollback apply an earlier confirm stored, before the already-confirmed answer
// is posted, and reports whether the command stops with the returned
// disposition. A run cancelled during the claim and a claim failure a retry can
// get past are retryable. A claim a review-time block refuses is answered and
// terminal. A claim that landed does not stop the command.
func (h *Handler) claimCheckBeforeAlreadyConfirmedAnswer(ctx context.Context, existing *storage.Apply, result CommandResult, repair *rollbackStartRepair) (stop, retry bool, err error) {
	confirm := repair.confirm
	claimErr := h.claimCheckForRunningRollback(ctx, repair.client, confirm.repo, confirm.pr, confirm.environment, confirm.plan, existing)
	if claimErr == nil {
		return false, false, nil
	}
	if runErr := repair.run.Err(); runErr != nil {
		h.logger.Warn("rollback-confirm run was cancelled while claiming the check for the running rollback apply; withholding the failure comment because the driver re-drives the command, which claims the check",
			append(existing.LogAttrs(), "command", action.RollbackConfirm, "delivery_id", result.DeliveryID, "error", claimErr)...)
		return true, true, fmt.Errorf("rollback-confirm command claim check for running rollback apply %s %s#%d: run cancelled: %w (check error: %w)",
			existing.ApplyIdentifier, confirm.repo, confirm.pr, runErr, claimErr)
	}
	if isApplyStartCheckRefusal(claimErr) {
		h.logger.Warn("rollback-confirm left the check as it is for the running rollback apply because a review-time block refuses the claim",
			append(existing.LogAttrs(), "command", action.RollbackConfirm, "error", claimErr)...)
		h.postCommandError(confirm.repo, confirm.pr, confirm.installationID, action.RollbackConfirm, confirm.environment, confirm.requestedBy,
			rollbackCheckUpdateFailedMessage(claimErr, confirm.plan.Database, confirm.environment))
		return true, false, nil
	}
	h.logger.Error("rollback-confirm failed to mark the check in_progress for the running rollback apply; the command stays retryable and the next rollback-confirm of this plan claims it",
		append(existing.LogAttrs(), "command", action.RollbackConfirm, "delivery_id", result.DeliveryID, "error", claimErr)...)
	h.postRollbackConfirmRetryableError(confirm.repo, confirm.pr, confirm.installationID, confirm.environment, confirm.requestedBy, result.SuppressRetryComments,
		rollbackCheckUpdateFailedMessage(claimErr, confirm.plan.Database, confirm.environment))
	return true, true, fmt.Errorf("rollback-confirm command claim check for running rollback apply %s %s#%d: %w",
		existing.ApplyIdentifier, confirm.repo, confirm.pr, claimErr)
}

// rollbackAlreadyConfirmedData describes existing, the rollback apply an
// earlier confirm of the same plan stored, for the comment that says the
// rollback already ran: its state, and for one that failed, whether it
// changed the database part-way.
func (h *Handler) rollbackAlreadyConfirmedData(ctx context.Context, database, environment string, existing *storage.Apply) templates.RollbackAlreadyConfirmedData {
	data := templates.RollbackAlreadyConfirmedData{
		Database:    database,
		Environment: environment,
		ApplyID:     existing.ApplyIdentifier,
		State:       existing.State,
		Finished:    state.IsTerminalApplyState(existing.State),
		Completed:   state.IsState(existing.State, state.Apply.Completed),
		Stopped:     state.IsState(existing.State, state.Apply.Stopped),
		Tenant:      h.deploymentTenant(),
	}
	// Only a rollback that failed can have changed the database part-way;
	// one that completed or was stopped says so already.
	failed := data.Finished && !data.Completed && !data.Stopped
	if failed {
		data.PartlyRan, data.PartlyRanKnown = h.rollbackApplyPartlyRan(ctx, existing)
	}
	return data
}

// rollbackStartRepair is what a rollback-confirm needs to finish starting a
// rollback apply that an earlier confirm of the same plan stored. That confirm
// claims the PR's check and posts the progress comment only after the apply is
// stored, so a run that stops in between leaves the check showing the outcome
// of the apply being rolled back, which can be a passing check, and the PR
// with no progress comment for the rollback.
type rollbackStartRepair struct {
	client *ghclient.InstallationClient
	// run is the durable driver's run context. A claim that fails because the
	// run ended is withheld, since the driver re-drives the command.
	run context.Context
	// confirm is the rollback-confirm being answered. Its lock is the one that
	// pins the rollback plan, which a restore-only rollback stopped before its
	// release still holds.
	confirm rollbackConfirmRequest
}

// rollbackStartGaps is what stored state says is missing from the start of a
// running rollback apply: the PR's check row does not name it, or it has no
// tracked progress comment. Both are read rather than inferred from whether
// this delivery ran before, because any confirm of the plan can be the first
// one to find them missing.
type rollbackStartGaps struct {
	checkUnclaimed         bool
	progressCommentMissing bool
	// checkHeadSHA is the head the stored check row names, which the
	// aggregate Check Run is refreshed for when the row already names the
	// apply.
	checkHeadSHA string
}

// readRollbackStartGaps reads the PR's check row and the apply's tracked
// progress comment. It runs before anything is posted, so a failed read leaves
// the command retryable with nothing on the PR. A finished apply's check
// already shows its outcome, so only its progress comment can be missing.
func (h *Handler) readRollbackStartGaps(ctx context.Context, repo string, pr int, environment string, plan *storage.Plan, apply *storage.Apply, finished bool) (rollbackStartGaps, error) {
	check, err := h.service.Storage().Checks().Get(ctx, repo, pr, environment, plan.DatabaseType, plan.Database)
	if err != nil {
		return rollbackStartGaps{}, fmt.Errorf("read check row %s#%d environment %s database_type %s database %s: %w",
			repo, pr, environment, plan.DatabaseType, plan.Database, err)
	}
	tracked, err := h.service.Storage().ApplyComments().Get(ctx, apply.ID, state.Comment.Progress)
	if err != nil {
		return rollbackStartGaps{}, fmt.Errorf("read tracked progress comment of apply %s: %w", apply.ApplyIdentifier, err)
	}
	gaps := rollbackStartGaps{
		checkUnclaimed:         !finished && (check == nil || check.ApplyID != apply.ID),
		progressCommentMissing: tracked == nil,
	}
	if check != nil {
		gaps.checkHeadSHA = check.HeadSHA
	}
	if !gaps.checkUnclaimed && !gaps.progressCommentMissing {
		h.logger.Debug("running rollback apply already has its check claim and progress comment; the rollback-confirm refreshes the aggregate Check Run and answers",
			append(apply.LogAttrs(), "command", action.RollbackConfirm, "github_comment_id", tracked.GitHubCommentID)...)
	}
	return gaps, nil
}

// isApplyStartCheckRefusal reports whether a failed check claim is a stored
// review-time block refusing it, which every retry meets again, rather than a
// failure a retry can get past.
func isApplyStartCheckRefusal(err error) bool {
	return errors.Is(err, errApplyStartDriftBlocked) || errors.Is(err, errApplyStartPlacementBlocked)
}

// claimCheckForRunningRollback marks the PR's check in_progress for the
// running rollback apply, as the confirm that stored it would have. The claim
// is the same write that confirm makes, so making it again changes nothing,
// and it refreshes the check to the apply's outcome if the apply finished in
// the meantime.
func (h *Handler) claimCheckForRunningRollback(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, environment string, plan *storage.Plan, apply *storage.Apply) error {
	h.logger.Info("rollback-confirm found its rollback apply running and the check not claimed for it; marking the check in_progress",
		append(apply.LogAttrs(), "command", action.RollbackConfirm)...)
	schemaResult := &ghclient.SchemaRequestResult{
		Database:    plan.Database,
		Type:        plan.DatabaseType,
		Repository:  repo,
		PullRequest: pr,
	}
	return h.updateCheckRecordForApplyStart(ctx, client, repo, pr, schemaResult, environment, apply, applyChangeSummary{})
}

// rollbackApplyPartlyRan reports whether a rollback apply that failed or was
// cancelled completed any of its tasks, and whether that could be read. Once
// one did, the original apply no longer made the latest change, so a new
// rollback plan of it is refused and the answer points at the schema files
// instead. A failed read is logged and reported as unknown, and the answer
// then covers both cases.
func (h *Handler) rollbackApplyPartlyRan(ctx context.Context, rollbackApply *storage.Apply) (partlyRan, known bool) {
	tasks, err := h.service.Storage().Tasks().GetByApplyID(ctx, rollbackApply.ID)
	if err != nil {
		h.logger.Warn("rollback-confirm could not read the tasks of the rollback apply that already ran; the answer will not say whether it changed the database",
			append(rollbackApply.LogAttrs(), "command", action.RollbackConfirm, "error", err)...)
		return false, false
	}
	for _, task := range tasks {
		if state.IsState(task.State, state.Task.Completed) {
			return true, true
		}
	}
	return false, true
}

// blockRollbackUnsafeWithoutOptIn posts the unsafe-changes refusal and reports
// blocked when the pinned rollback plan carries an unsafe change and
// rollback-confirm was not given --allow-unsafe. The refusal lists every unsafe
// change, a divergent shard's included, and names the command to re-issue. It
// is the command's answer, so a post GitHub failed to take is retryable under
// the durable driver (postTerminalAnswer).
func (h *Handler) blockRollbackUnsafeWithoutOptIn(repo string, pr int, installationID int64, plan *storage.Plan, environment, requestedBy string, result CommandResult) (blocked, retry bool, err error) {
	if result.AllowUnsafe {
		return false, false, nil
	}
	unsafe := rollbackPlanUnsafeChanges(plan)
	if len(unsafe) == 0 {
		h.logger.Debug("rollback-confirm plan carries no unsafe changes; no --allow-unsafe needed",
			"repo", repo, "pr", pr, "database", plan.Database, "database_type", plan.DatabaseType,
			"environment", environment, "plan_id", plan.PlanIdentifier)
		return false, false, nil
	}
	planResp := api.PlanContentFromStorage(plan)
	commentData := h.rollbackCommentData(plan.Database, plan.DatabaseType, environment, "", planResp, requestedBy)
	commentData.HasUnsafeChanges = true
	commentData.UnsafeChanges = unsafe
	// The retry repeats --defer-cutover only where it has a cutover to defer.
	// On an all-direct plan rollback-confirm refuses the flag, so repeating it
	// would make the command this refusal offers fail too.
	commentData.DeferCutover = result.DeferCutover && !plan.AllChangesDirect()
	h.logger.Info("rollback-confirm blocked by unsafe changes without --allow-unsafe; the lock still pins the rollback plan",
		"repo", repo, "pr", pr, "database", plan.Database, "database_type", plan.DatabaseType,
		"environment", environment, "plan_id", plan.PlanIdentifier, "unsafe", len(unsafe))
	retry, err = h.postTerminalAnswer(repo, pr, installationID, result, templates.RenderRollbackUnsafeChangesBlocked(commentData))
	return true, retry, err
}

// rollbackPlanUnsafeChanges lists the unsafe changes a stored rollback plan
// carries: the table changes as a plan comment lists them, with the shards a
// change confined to some shards applies to, and the VSchema changes the
// stored plan's own unsafe gate reports. The table changes use the same
// predicate over the same stored rows as the server's stored-plan gate, which
// still refuses the apply without allow_unsafe if the two ever drift apart.
// The VSchema changes come from the stored plan directly, because the plan
// response carries no VSchema deletion detail.
func rollbackPlanUnsafeChanges(plan *storage.Plan) []templates.UnsafeChangeData {
	unsafe := planUnsafeChanges(api.PlanContentFromStorage(plan))
	for _, vc := range plan.UnsafeVSchemaChanges() {
		unsafe = append(unsafe, templates.UnsafeChangeData{
			Table:            vc.Namespace + "/vschema.json",
			Reason:           vc.Reason,
			ChangeType:       apitypes.VSchemaChangeType,
			VSchemaNamespace: vc.Namespace,
		})
	}
	return unsafe
}

// msgRollbackLockIntentChanged is the rollback-confirm answer when the lock
// stopped pinning the confirmed rollback plan before the rollback was stored:
// an unlock, a newer rollback, or an apply re-pinned it. Nothing ran, and the
// plan the operator reviewed is no longer the one the lock names, so the
// recovery is a fresh rollback plan rather than re-confirming.
const msgRollbackLockIntentChanged = "The pending rollback changed while this command was running. The rollback was rejected and nothing was applied. Run the rollback command again to review a fresh rollback plan before confirming."

// msgRollbackLockIntentChangedAfterRestores is msgRollbackLockIntentChanged
// for a rollback that had already restored tables from quarantine when the
// lock stopped pinning its plan. The restores stay, so the answer names them
// instead of saying nothing was applied.
const msgRollbackLockIntentChangedAfterRestores = "The pending rollback changed while this command was running, so the rollback was not recorded. Run the rollback command again to review a fresh rollback plan before confirming."

// rollbackExecutionErrorMessage renders the PR-facing detail for a failed
// rollback dispatch. It shares the apply renderer so a rollback rejected for a
// deterministic reason, such as a feature the database type does not support,
// tells the operator why and which command to re-issue instead of coaching a
// retry that would fail the same way; the pin survives that refusal, so the
// remedy says so. A lock intent change gets the rollback-specific recovery.
// tenant is the deployment's own tenant, carried by every command the detail
// coaches so pasting one addresses this deployment.
//
// The re-plan names the rollback command without the apply it reverses: the
// stored rollback plan does not record that apply, and the rollback plan
// comment on the PR does, so the detail says where to read it. The command
// renders without a placeholder because this detail is HTML-escaped on its way
// into the comment, which would show a `<apply-id>` placeholder as its entity
// text; pasted as it stands, the command is answered with the rollback usage
// rather than ignored.
//
// A rollback that restored tables from quarantine before it failed does not
// undo them, so the detail ends by naming the tables that are back.
func rollbackExecutionErrorMessage(environment, tenant string, err error) string {
	return api.WithRestoredTables(rollbackFailureDetail(environment, tenant, err), err)
}

// rollbackFailureDetail is the cause of a failed rollback dispatch, before
// any note of the tables it restored.
func rollbackFailureDetail(environment, tenant string, err error) string {
	// A restore from quarantine that SchemaBot declined carries words that
	// name the table and what to do next.
	if refusal, ok := api.PendingDropRestoreRefusalMessage(err); ok {
		return refusal
	}
	lockIntentChanged := msgRollbackLockIntentChanged
	if _, kept := errors.AsType[*api.RollbackRestoresKeptError](err); kept {
		lockIntentChanged = msgRollbackLockIntentChangedAfterRestores
	}
	return dispatchErrorMessage(err, dispatchMessages{
		command:           action.RollbackConfirm,
		environment:       environment,
		tenant:            tenant,
		lockIntentChanged: lockIntentChanged,
		afterRefusal:      "The pending rollback stays pinned for it.",
		replan: fmt.Sprintf("Run %s followed by the apply ID from the rollback plan comment to create a new rollback plan, then confirm it with %s.",
			ui.CodeSpan(templates.TenantCommand("schemabot "+action.Rollback, environment, tenant)),
			ui.CodeSpan(templates.TenantCommand("schemabot "+action.RollbackConfirm, environment, tenant))),
		internal: "Failed to execute rollback. See SchemaBot server logs for details.",
	})
}

func (h *Handler) rollbackConfirmPlanForPR(ctx context.Context, repo string, pr int, environment, lockOwner string) (*storage.Lock, *storage.Plan, error) {
	locks, err := h.service.Storage().Locks().GetByPR(ctx, repo, pr)
	if err != nil {
		return nil, nil, fmt.Errorf("list locks for %s#%d: %w", repo, pr, err)
	}

	var matchedLock *storage.Lock
	var matchedPlan *storage.Plan
	for _, lock := range locks {
		if lock == nil {
			h.logger.Warn("rollback-confirm skipping nil lock from storage", "repo", repo, "pr", pr, "environment", environment)
			continue
		}
		if !strings.HasPrefix(lock.PendingPlanID, rollbackPendingPlanPrefix) {
			h.logger.Debug("rollback-confirm skipping non-rollback lock",
				"repo", repo, "pr", pr, "database", lock.DatabaseName,
				"database_type", lock.DatabaseType, "pending_plan_id", lock.PendingPlanID)
			continue
		}
		if lock.Owner != lockOwner {
			return nil, nil, rollbackConfirmRefusal("rollback lock for %s/%s belongs to %s, not %s",
				lock.DatabaseName, lock.DatabaseType, lock.Owner, lockOwner)
		}

		plan, err := h.rollbackPlanForLock(ctx, lock)
		if err != nil {
			return nil, nil, fmt.Errorf("load rollback plan for %s/%s: %w", lock.DatabaseName, lock.DatabaseType, err)
		}
		if plan == nil {
			h.logger.Warn("rollback-confirm skipping rollback lock with no pinned plan",
				"repo", repo, "pr", pr, "database", lock.DatabaseName,
				"database_type", lock.DatabaseType, "pending_plan_id", lock.PendingPlanID)
			continue
		}
		if plan.Environment != environment {
			h.logger.Debug("rollback-confirm skipping rollback plan for another environment",
				"repo", repo, "pr", pr, "database", lock.DatabaseName,
				"database_type", lock.DatabaseType, "plan_id", plan.PlanIdentifier,
				"plan_environment", plan.Environment, "requested_environment", environment)
			continue
		}
		if mismatch := rollbackPlanCommandMismatch(plan, repo, pr, lock.DatabaseName, lock.DatabaseType, environment); mismatch != "" {
			return nil, nil, rollbackConfirmRefusal("rollback lock %s/%s has mismatched pinned plan: %s", lock.DatabaseName, lock.DatabaseType, mismatch)
		}
		if matchedPlan != nil {
			return nil, nil, rollbackConfirmRefusal("multiple rollback plans are pending for environment %s. Cancel one with `schemabot unlock` before retrying `schemabot rollback-confirm -e %s`", environment, environment)
		}
		matchedLock = lock
		matchedPlan = plan
	}

	return matchedLock, matchedPlan, nil
}

func rollbackPendingPlanID(planID string) string {
	if planID == "" {
		return ""
	}
	return rollbackPendingPlanPrefix + planID
}

func rollbackPlanIDFromLock(lock *storage.Lock) (string, bool) {
	if lock == nil || !strings.HasPrefix(lock.PendingPlanID, rollbackPendingPlanPrefix) {
		return "", false
	}
	planID := strings.TrimPrefix(lock.PendingPlanID, rollbackPendingPlanPrefix)
	return planID, planID != ""
}

// rollbackPlanForLock loads the rollback plan the lock pins. A failed storage
// read stays a plain (retryable) error; a pinned plan whose row is missing is
// a deterministic rejection — a re-drive re-reads the same dangling pin.
func (h *Handler) rollbackPlanForLock(ctx context.Context, lock *storage.Lock) (*storage.Plan, error) {
	planID, ok := rollbackPlanIDFromLock(lock)
	if !ok {
		return nil, nil
	}
	plan, err := h.service.Storage().Plans().Get(ctx, planID)
	if err != nil {
		return nil, fmt.Errorf("load rollback plan %s: %w", planID, err)
	}
	if plan == nil {
		return nil, rollbackConfirmRefusal("rollback plan not found: %s", planID)
	}
	return plan, nil
}

func rollbackPlanCommandMismatch(plan *storage.Plan, repo string, pr int, database, dbType, environment string) string {
	if plan == nil {
		return "rollback plan is missing"
	}
	if plan.Repository != repo || plan.PullRequest != pr {
		return fmt.Sprintf("rollback plan %s belongs to %s#%d, not %s#%d",
			plan.PlanIdentifier, plan.Repository, plan.PullRequest, repo, pr)
	}
	if plan.Database != database {
		return fmt.Sprintf("rollback plan %s belongs to database %s, not %s",
			plan.PlanIdentifier, plan.Database, database)
	}
	if plan.DatabaseType != dbType {
		return fmt.Sprintf("rollback plan %s belongs to database type %s, not %s",
			plan.PlanIdentifier, plan.DatabaseType, dbType)
	}
	if plan.Environment != environment {
		return fmt.Sprintf("rollback plan %s belongs to environment %s, not %s",
			plan.PlanIdentifier, plan.Environment, environment)
	}
	return ""
}

func planHasChanges(plan *storage.Plan) bool {
	if plan == nil {
		return false
	}
	if len(plan.FlatDDLChanges()) > 0 || len(plan.Restores()) > 0 {
		return true
	}
	return len(plan.FinalizerNamespaces()) > 0
}

// rollbackKeyspaceChanges maps a rollback plan's changes onto the comment's
// per-keyspace sections: each keyspace's DDL plus the namespace-level work the
// engine planned beside it. A statement any of shards refuses is marked
// refused, as the plan comment marks it. A plan carries a namespace-level
// change for every namespace a shard changes, so each shard's refusals have
// a section to land in.
func rollbackKeyspaceChanges(changes []*apitypes.SchemaChangeResponse, shards []*apitypes.ShardPlanResponse) []templates.KeyspaceChangeData {
	refusedOnShards := shardRefusals(shards)
	var out []templates.KeyspaceChangeData
	for _, sc := range changes {
		nsData := templates.KeyspaceChangeData{
			Keyspace: sc.Namespace,
		}
		for _, t := range sc.TableChanges {
			if !t.HasStatement() {
				continue
			}
			nsData.Statements = append(nsData.Statements, t.DDL)
			markRefused(&nsData, t.DDL, t.EngineBlocked())
		}
		for _, stmt := range refusedOnShards[sc.Namespace] {
			markRefused(&nsData, stmt, true)
		}
		setNamespaceWork(&nsData, sc)
		out = append(out, nsData)
	}
	return out
}
