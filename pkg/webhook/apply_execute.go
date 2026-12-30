package webhook

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/apitypes"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/routing"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/ui"
	"github.com/block/schemabot/pkg/webhook/action"
	"github.com/block/schemabot/pkg/webhook/templates"
)

// autoApplyComment is the "Schema Change Apply" comment an automatic apply
// posted before dispatch, with the data it was rendered from. A change gate
// that refuses the apply after the comment is up re-renders it from Data, so
// the comment stops announcing an apply that will not run.
type autoApplyComment struct {
	ID   int64
	Data templates.PlanCommentData
}

// executeApply re-plans for drift detection and executes the apply. This is the shared
// execution core used by both applyConfirmCommandCore and applyCommandCore.
//
// When storedPlan is non-nil (auto-confirm path), the re-plan DDL is compared against it.
// If the DDL differs, execution is downgraded to manual confirmation — a plan comment is
// posted with a warning and the user must run apply-confirm separately. The copy-discard
// gate below is not scoped that way: it stops an operator's own apply-confirm too,
// because a copy can appear after the comment they confirmed was posted.
//
// disclosedPlan is the plan whose comment the operator was last shown: the
// stored plan on the auto-confirm path, the pending confirmation's plan on
// apply-confirm. A re-plan that routes a statement to direct execution that
// disclosedPlan did not stops on either path, since no comment disclosed it.
//
// disclosedCopies are the unfinished copies the comment behind this apply told
// the operator it discards, read from the lock's pending confirmation. They are
// the consent this re-plan is checked against: the plan decided whether to
// stop, and the same decision is made again here, copy by copy, against the
// targets as they are now.
//
// autoComment is the comment the automatic path posted announcing the apply,
// nil on apply-confirm, whose comment never promised one, and when that post
// did not land.
//
// interrupted reports that the command's run was cancelled before the apply
// was dispatched, and executeApply stopped without answering the PR and left
// the pin on the lock, so the durable driver's re-drive gives the answer.
//
// retry and answerErr are the disposition of an answer executeApply stopped
// on before it called the schema change engine, for the core to hand its
// caller (see applyAnswerer). They are set only on apply-confirm: a durable
// automatic apply is re-driven by resumeApplyCommand, which never runs
// executeApply again, so its answers are posted once and end the command.
func (h *Handler) executeApply(
	ctx context.Context, client *ghclient.InstallationClient,
	repo string, pr int, schemaResult *ghclient.SchemaRequestResult, sharedSchemaPeers []sharedSchemaPeerInputs,
	environment string, installationID int64, requestedBy string,
	result CommandResult, storedPlan, disclosedPlan *storage.Plan, expectedPendingPlanID string,
	disclosedCopies []storage.DisclosedCopy, autoComment *autoApplyComment,
) (interrupted, retry bool, answerErr error) {
	database := schemaResult.Database
	dbType := schemaResult.Type
	actionName := action.ApplyConfirm
	// The plan the apply's --allow-unsafe was given against is disclosedPlan,
	// as a stop for confirmation words it.
	consentGivenOn := templates.UnsafeConsentGivenOnConfirmedPlan
	// automaticDelivery is the durable delivery an automatic apply records a
	// stop for confirmation on, so a re-drive resumes the confirmation.
	var automaticDelivery *storage.WebhookEvent
	pin := applyLockPin{repo: repo, pr: pr, database: database, dbType: dbType, environment: environment,
		planID: expectedPendingPlanID, found: result.LockFound}
	if storedPlan != nil {
		actionName = action.Apply
		consentGivenOn = templates.UnsafeConsentGivenOnStartedPlan
		automaticDelivery = result.Delivery
	}

	answers := applyAnswerer{h: h, ctx: ctx, repo: repo, pr: pr, installationID: installationID, result: result,
		command: actionName, environment: environment, requestedBy: requestedBy, rerun: storedPlan == nil}

	// A refused automatic apply has no pending confirmation to resume.
	// Admission runs before acceptance, so only this attempt's pin can be released.
	handleAdmissionError := func(err error) bool {
		if _, refused := errors.AsType[*api.PRSchemaAdmissionError](err); !refused {
			return false
		}
		if storedPlan != nil {
			releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			h.restoreApplyLock(releaseCtx, pin, "PR schema admission refused")
		}
		if !isPRSchemaRefusal(err) {
			retry, answerErr = answers.commandError("Could not verify the PR database limit. Retry the command.")
		}
		return true
	}

	// stoppedByCancelledRun reports whether a failure before the dispatch came
	// from the command's run being cancelled, by shutdown or lease loss. The
	// durable driver re-drives a cancelled run, and the re-drive gives the
	// command's answer, so a failure comment here would tell the PR the apply
	// failed ahead of that answer. The pin stays on the lock for the re-drive
	// to read. The synchronous handler's run is never cancelled.
	stoppedByCancelledRun := func(site string, err error) bool {
		run, cancelled := runCancelled(ctx)
		if !cancelled {
			return false
		}
		h.logger.Warn("apply stopped before dispatch because the command's run was cancelled; posting no failure comment, because the durable driver re-drives the command",
			"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment,
			"command", actionName, "plan_id", expectedPendingPlanID, "delivery_id", result.DeliveryID,
			"site", site, "cause", context.Cause(run), "error", err)
		interrupted = true
		return true
	}

	if narrowed := narrowedLikeConfirmedPlan(result, disclosedPlan); narrowed.Target != result.Target || !slices.Equal(narrowed.Shards, result.Shards) {
		h.logger.Info("apply narrowed to the rollout member and shards its confirmed plan was made for",
			"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment,
			"plan_id", disclosedPlan.PlanIdentifier, "narrowed_to", narrowed.Target, "narrowed_to_shards", narrowed.Shards)
		result = narrowed
	}
	// Re-plan for drift detection
	planReq := prPlanRequest(repo, pr, environment, schemaResult)
	// This re-plan is what the copy-discard gate below reads, so it has to
	// predict the apply that is about to run, not the default shape. The
	// command carrying that decision is already resolved here.
	planReq.GroupedExecution = storage.GroupsEngineExecution(schemaResult.Type, result.DeferCutover)
	planReq.Target = result.Target
	planReq.Shards = result.Shards

	planProto, planResp, planOrder, err := h.executePlanProtoWithTransientRetry(ctx, planReq, repo, pr)
	if err != nil && stoppedByCancelledRun("re-plan", err) {
		return
	}
	if handleAdmissionError(err) {
		return
	}

	if err != nil {
		h.logger.Error("plan execution failed on confirm", "repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment, "error", err)
		// The confirm plans again first, so a plan it cannot produce answers
		// as the plan command would. Nothing was applied, so the lock goes
		// back the way the command found it.
		releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		h.restoreApplyLock(releaseCtx, pin, "re-plan failed before the apply ran")
		retry, answerErr = answers.comment(h.planCommandErrorBody(environment, requestedBy, dbType, err))
		return
	}

	// Revalidate the PR before interpreting the re-plan. The earlier handler
	// checks provide fast rejection, but the re-plan can be retried and the
	// base branch or PR HEAD can advance while it runs. A stale snapshot must
	// be rejected before any plan-derived response — the "no changes" release,
	// the drift downgrade, and especially the unsafe-change prompt would all
	// misread DDL that is only an artifact of the stale branch.
	// What a refusal tells the operator when the lock changed under the apply:
	// re-run the apply they sent, narrowed as its confirmed plan was, with the
	// options they typed.
	repinRefusal := applyLockIntentChangedRefusal(actionName, database, environment, requestedBy, result.Database, applyCommandOptionsOf(result))

	freshPRInfo, err := client.FetchPullRequestNoCache(ctx, repo, pr)
	if err != nil {
		if stoppedByCancelledRun("final PR freshness fetch", err) {
			return
		}
		h.logger.Error("apply rejected: failed final PR freshness fetch",
			"repo", repo, "pr", pr, "database", database, "database_type", dbType,
			"environment", environment, "action", actionName, "error", err)
		retry, answerErr = answers.commandError("SchemaBot could not verify the current PR state. The apply was rejected. Retry the command.")
		h.restoreApplyLock(ctx, pin, "final PR freshness fetch failure")
		return
	}
	// A PR closed or turned back to a draft while the re-plan ran must not
	// start the apply (AZ-15). The author can fix the PR before a re-drive,
	// so the refusal goes through the answerer, which records it first.
	if body, notReady := prNotReadyToApplyAnswer(freshPRInfo, environment, requestedBy); notReady != api.PRReady {
		h.logPRNotReadyToApply(applyGateCommand{repo: repo, pr: pr, name: actionName, environment: environment, requestedBy: requestedBy}, notReady)
		h.restoreApplyLock(ctx, pin, "the PR was closed or turned back to a draft before the apply ran")
		retry, answerErr = answers.comment(body)
		return
	}
	targetDecision, targetErr := h.evaluatePRTarget(ctx, client, repo, freshPRInfo)
	if targetErr != nil && stoppedByCancelledRun("PR target check", targetErr) {
		return
	}
	if blocked, gateErr := h.enforcePRTargetDecision(repo, pr, installationID, freshPRInfo, actionName, environment, requestedBy, false, false, targetDecision, targetErr); gateErr != nil {
		return
	} else if blocked {
		return
	}
	if rejected := h.assertSchemaStillCurrent(ctx, repo, pr, installationID, schemaResult, freshPRInfo.HeadSHA, environment, requestedBy, actionName); rejected {
		h.restoreApplyLock(ctx, pin, "final stale-schema rejection")
		return
	}
	// executeApply runs past the durable hand-off boundary, so a verification
	// failure and a verified-stale rejection both stop the apply here and put
	// the lock back the way the command found it; the gate has already logged and
	// posted the distinction, and the user's recovery is re-issuing the
	// command.
	rejected, freshnessErr := h.assertBaseSchemaStillCurrent(ctx, client, repo, pr, installationID, schemaResult, sharedSchemaPeers, freshPRInfo, environment, requestedBy, actionName)
	if freshnessErr != nil {
		if stoppedByCancelledRun("base schema freshness check", freshnessErr) {
			return
		}
		h.restoreApplyLock(ctx, pin, "final base-schema freshness verification failure")
		return
	}
	if rejected {
		h.restoreApplyLock(ctx, pin, "final base-schema freshness rejection")
		return
	}

	// A confirmation given against the comment saying the primary target
	// already had this schema, which showed only the other targets' plans, does
	// not cover changes the primary target has gained since: none of them were
	// on that comment, so they never run on the strength of it. Nor does it
	// cover a primary target that is another member now, even one whose plan
	// that comment showed: consent given under one target does not transfer to
	// the target that leads the rollout since. Any other confirmation was given
	// against the primary target's own plan, and the gates below re-check that.
	confirm := api.ApplyConfirm{PinnedPlanID: expectedPendingPlanID, CurrentPlanID: planResp.PlanID, Environment: environment}
	if storedPlan == nil && planResp.HasChanges() {
		refusal, primary, roundErr := h.service.ConfirmedConvergedTargetRound(ctx, confirm)
		if roundErr != nil {
			if stoppedByCancelledRun("confirmed plan round read", roundErr) {
				return
			}
			h.logger.Error("apply-confirm rejected: could not load the confirmed plan, its review round, or the re-plan to compare with the primary target's changes; the pending confirmation is preserved",
				"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment,
				"pending_plan_id", expectedPendingPlanID, "plan_id", planResp.PlanID, "error", roundErr)
			retry, answerErr = answers.commandError("SchemaBot could not verify the plan this confirmation covers, so nothing was applied. Retry the command, and see server logs if it persists.")
			return
		}
		switch refusal {
		case api.ConvergedRoundPrimaryMoved:
			reason := primaryTargetDifferenceReason(primary, api.WorkTarget)
			h.logger.Info("apply-confirm refused: the primary target is not the one the confirmed comment showed as converged",
				"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment,
				"pending_plan_id", expectedPendingPlanID, "plan_id", planResp.PlanID, "reason", reason)
			h.restoreApplyLock(ctx, pin, reason)
			retry, answerErr = answers.commandError(unconfirmedWorkMessage(memberWork{}, reason))
			return
		case api.ConvergedRoundPrimaryGainedWork:
			h.logger.Info("apply-confirm refused: the primary target has changes the confirmed comment did not show",
				"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment,
				"pending_plan_id", expectedPendingPlanID, "plan_id", planResp.PlanID)
			h.restoreApplyLock(ctx, pin, "the primary target has changes the confirmation did not cover")
			retry, answerErr = answers.commandError(
				fmt.Sprintf("The comment this confirmation acts on showed target %s already at the desired schema, but it now has changes of its own, so nothing was applied. Run apply again for this environment to review and confirm the current plans.", ui.CodeSpan(primary)))
			return
		case api.ConvergedRoundAccepts:
		}
	}

	// No changes (neither table DDL nor a VSchema update) — release the lock
	// (keyed on the pending intent this handler observed, so a lock re-pinned by
	// a newer plan is preserved) and notify. An empty primary plan speaks only
	// for the primary where members hold schemas of their own, so the other
	// members are planned first and their work, if any, answers.
	//
	// The rollout round runs for a primary target with work too: the apply is
	// created from this re-plan, and each other target runs the plan this round
	// stores for it, bound to this re-plan.
	//
	// Other targets' work runs only when the comment behind this apply showed
	// exactly that work: on apply-confirm, the comment the confirmation was
	// given against, and on an automatic apply, the comment the apply command
	// posted with every target's plan just before this re-plan. Work that comment
	// did not show stops for a fresh confirmation or is refused.
	rollout, rolloutPreview := h.reviewTimeDrift(ctx, planReq, planProto, planResp, repo, pr)
	rollout.planOrder = planOrder
	if handleAdmissionError(rollout.admissionErr) {
		return
	}

	primaryTargetConverged := !planResp.HasChanges()
	refuseRollout := func(reason string) (bool, error) {
		h.restoreApplyLock(ctx, pin, reason)
		return h.refusePendingRollout(ctx, client, answers, schemaResult, planResp, rollout, primaryTargetConverged)
	}
	decision := rolloutDecision(rollout, rolloutPreview, planResp)
	runsMemberWork := decision == api.RolloutRunsEveryTarget
	discarding := rolloutDisclosedCopies(planResp, rollout, runsMemberWork)
	// confirmedMemberWork records that this apply was checked against every
	// other target's work on the comment behind it, so apply creation may run
	// the direct changes that comment disclosed under those targets.
	confirmedMemberWork := false
	switch decision {
	case api.RolloutRunsEveryTarget:
		uncovered, coverErr := h.service.ConfirmationCoversMemberWork(ctx, confirm)
		if coverErr != nil {
			retry, answerErr = h.rejectUnverifiedMemberWork(ctx, answers, pin, planResp.PlanID,
				"could not verify that the reviewed plans cover the other targets' work", coverErr,
				"the plans this apply covers")
			return
		}
		// Work the apply cannot run is refused before anything else, releasing
		// the lock, whether or not the comment showed it: a copy can appear on
		// a target after the comment was posted, a fresh confirmation could
		// never run it, and apply creation would refuse it with the lock still
		// pinned.
		// When the confirmation is also stale, the refusal is the reason the
		// operator is told: it is the one that blocks any confirmation, where
		// a stale one would only send them to confirm again into the same
		// refusal.
		refusal, refusalErr := h.memberWorkRefusal(ctx, planResp.PlanID, environment, rollout, primaryTargetConverged)
		if refusalErr != nil {
			retry, answerErr = h.rejectUnverifiedMemberWork(ctx, answers, pin, planResp.PlanID,
				"could not verify that the other targets' plans can run from this apply", refusalErr,
				"the other targets' plans")
			return
		}
		if refusal.refuses() {
			h.logger.Info("apply refused: the other targets' work cannot run from this apply",
				"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment,
				"pending_plan_id", expectedPendingPlanID, "plan_id", planResp.PlanID, "reason", refusal.String())
			h.restoreApplyLock(ctx, pin, "the other targets' work cannot run from this apply")
			retry, answerErr = h.refuseRollout(ctx, client, answers, schemaResult, planResp, rollout, primaryTargetConverged, memberWorkRefusalMessage(refusal))
			return
		}
		// A primary plan the engine now blocks cannot run from any
		// confirmation, so an automatic apply rejects it here rather than
		// pausing on a confirmation that would only be rejected in turn.
		if storedPlan != nil && planResp.HasBlockedChanges() {
			retry, answerErr = h.rejectBlockedChanges(ctx, answers, schemaResult, planResp, rolloutPreview, result, pin)
			return
		}
		covered, reason := uncovered.Covered(), uncoveredWorkReason(uncovered, func() string {
			return h.primaryTargetName(rollout.work, planResp, schemaResult.Database, environment)
		})
		if !covered && storedPlan != nil {
			// The apply command posted every target's plan moments ago, and a
			// target's schema changed before this re-plan. As with a primary
			// plan whose DDL drifted, stop and ask against a comment that
			// shows each target's plan as it is now, naming each target whose
			// plan changed and how.
			cause, causeErr := h.rolloutPlansChangedCause(ctx, expectedPendingPlanID, planResp.PlanID, environment)
			if causeErr != nil {
				retry, answerErr = h.rejectUnverifiedMemberWork(ctx, answers, pin, planResp.PlanID,
					"could not read the targets' plans to say how they changed", causeErr,
					"the plans this apply covers")
				return
			}
			h.logger.Info("automatic apply downgraded: a target's plan changed after the apply posted it",
				"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment,
				"posted_plan_id", expectedPendingPlanID, "plan_id", planResp.PlanID, "reason", reason)
			if err := h.postAutoConfirmDowngrade(ctx, client, repo, pr, installationID, schemaResult, planResp, environment, result, requestedBy,
				cause, rolloutPreview, runsMemberWork, disclosedPlan, consentGivenOn,
				automaticDelivery, expectedPendingPlanID); err != nil {
				h.logger.Error("failed to post the comment showing the targets' changed plans, so the pending confirmation was not moved",
					"repo", repo, "pr", pr, "database", database, "database_type", dbType,
					"environment", environment, "plan_id", planResp.PlanID, "error", err)
				return
			}
			if err := h.repinPendingConfirmation(ctx, repo, pr, database, dbType, environment, actionName, expectedPendingPlanID, planResp.PlanID, discarding); err != nil {
				if h.reportRepinRefused(err, repo, pr, installationID, repinRefusal) {
					return
				}
				h.logger.Error("failed to re-pin the pending confirmation onto the plan whose comment shows the targets' changed plans",
					"repo", repo, "pr", pr, "database", database, "database_type", dbType,
					"environment", environment, "plan_id", planResp.PlanID, "error", err)
				h.postCommandError(repo, pr, installationID, actionName, environment, requestedBy,
					"The targets' plans changed before this apply could start. SchemaBot stopped the apply but could not record the confirmation. Re-run "+ui.CodeSpan("schemabot apply -e "+environment)+" to review them.")
			}
			return
		}
		if !covered {
			h.logger.Info("apply-confirm refused: the confirmation does not cover the work the rollout would run",
				"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment,
				"pending_plan_id", expectedPendingPlanID, "plan_id", planResp.PlanID, "reason", reason)
			h.restoreApplyLock(ctx, pin, reason)
			retry, answerErr = h.refuseRollout(ctx, client, answers, schemaResult, planResp, rollout, primaryTargetConverged, unconfirmedWorkMessage(rollout.work, reason))
			return
		}
		confirmedMemberWork = true
		h.logger.Info("apply: running the reviewed plans of the other targets that still need the change",
			"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment,
			"action", actionName, "plan_id", planResp.PlanID, "primary_target_converged", primaryTargetConverged, "pending_targets", rollout.work.names)
	case api.RolloutBlocked:
		// A target that could not be planned is blocked too, and a cancelled
		// run fails that plan read.
		retry, answerErr = answers.readFailed("rollout round", nil, func() (bool, error) {
			return refuseRollout("the rollout round could not confirm every target's plan")
		})
		return
	case api.RolloutPending:
		retry, answerErr = refuseRollout("the rest of the rollout is not at the desired schema")
		return
	case api.RolloutUpToDate:
		lockReleased, _ := h.restoreApplyLock(ctx, pin, "no changes to apply")
		// A narrowed re-plan speaks for one target only, so it records nothing.
		if planNarrowed(planResp) {
			h.logger.Info("narrowed re-plan has no changes; stored check state is left unchanged",
				"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment,
				"plan_id", planResp.PlanID, "narrowed_to", planResp.NarrowedTo, "narrowed_to_shards", planResp.NarrowedToShards)
		} else if recordErr := h.recordUpToDateRollout(ctx, client, repo, pr, schemaResult, planResp, environment, rollout); recordErr != nil {
			h.logger.Error("re-plan found no changes but could not record the passing check; the aggregate check is left as it was",
				"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment, "action", actionName, "plan_id", planResp.PlanID, "error", recordErr)
		}
		retry, answerErr = answers.comment(templates.RenderApplyConfirmNoChanges(database, environment, lockReleased))
		return
	case api.RolloutRunsPrimary:
		// The primary target's re-plan runs from this confirmation even when
		// no other target has work left, so in a rollout it must be the work
		// the confirmed comment showed. A rollout that has since shrunk to the
		// primary target is still checked against its confirmed round.
		if storedPlan == nil {
			difference, changedTables, coverErr := h.service.ConfirmationCoversPrimaryTarget(ctx, confirm, rollout.work.members > 1)
			if coverErr != nil {
				retry, answerErr = answers.readFailed("confirmed primary target read", coverErr, func() (bool, error) {
					h.logger.Error("apply-confirm rejected: could not load the confirmed plan, its round, or the re-plan to compare the primary target's work; the pending confirmation is preserved",
						"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment,
						"pending_plan_id", expectedPendingPlanID, "plan_id", planResp.PlanID, "error", coverErr)
					return answers.commandError("SchemaBot could not verify the plan this confirmation covers, so nothing was applied. Retry the command, and see server logs if it persists.")
				})
				return
			}
			if difference != api.WorkUnchanged {
				primary := h.primaryTargetName(rollout.work, planResp, schemaResult.Database, environment)
				reason := primaryTargetDifferenceReason(primary, difference)
				if difference == api.WorkObjects {
					reason = objectsDifferenceReason(primary, changedTables)
				}
				h.logger.Info("apply-confirm refused: the primary target would run work the confirmed plan did not show",
					"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment,
					"pending_plan_id", expectedPendingPlanID, "plan_id", planResp.PlanID, "reason", reason)
				h.restoreApplyLock(ctx, pin, reason)
				retry, answerErr = answers.commandError(unconfirmedWorkMessage(rollout.work, reason))
				return
			}
		}
		h.logger.Debug("apply: only the primary target's own plan runs",
			"repo", repo, "pr", pr, "database", database, "environment", environment, "plan_id", planResp.PlanID)
	}
	// Engine-blocked changes reject the apply outright — the re-plan may have
	// resolved a change to blocked even if the primary plan had none (e.g.
	// the direct execution policy changed, or the table grew past its bound).
	// Release the lock: no retry of this command can succeed, so holding it
	// would only force a manual unlock after the schema is rewritten. An
	// apply-confirm given on a rollout's comment refuses a reviewed-target
	// statement newly resolved to blocked above instead, since how each
	// statement runs is part of the confirmed plan it is held to.
	if planResp.HasBlockedChanges() {
		retry, answerErr = h.rejectBlockedChanges(ctx, answers, schemaResult, planResp, rolloutPreview, result, pin)
		return
	}

	// An automatic apply is held to the plan its comment posted: the
	// statements, and the objects the engine recorded each one acting on at
	// plan time. An object replaced since the plan was posted leaves its
	// statement unchanged, so the re-plan is compared on both, and a re-plan
	// that differs in either is shown again and confirmed by hand. The comment
	// names every difference, so a statement drift elsewhere in the plan never
	// hides an unchanged statement whose object was replaced. An automatic
	// apply that cannot make the comparison puts the lock back the way it
	// found it, as its other failures past the hand-off do.
	if storedPlan != nil {
		const unverifiedReplan = "SchemaBot could not verify the plan this apply would run, so nothing was applied. Retry the command, and see server logs if it persists."
		current, err := h.service.Storage().Plans().Get(ctx, planResp.PlanID)
		if err != nil {
			h.logger.Error("automatic apply stopped: could not load the re-plan to compare the objects its statements act on with the posted plan",
				"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment,
				"plan_id", planResp.PlanID, "posted_plan_id", storedPlan.PlanIdentifier, "error", err)
			h.restoreApplyLock(ctx, pin, "re-plan unreadable for the objects comparison")
			h.postCommandError(repo, pr, installationID, actionName, environment, requestedBy, unverifiedReplan)
			return
		}
		if current == nil {
			h.logger.Error("automatic apply stopped: the re-plan was not stored, so the objects its statements act on cannot be compared with the posted plan",
				"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment,
				"plan_id", planResp.PlanID, "posted_plan_id", storedPlan.PlanIdentifier)
			h.restoreApplyLock(ctx, pin, "re-plan missing for the objects comparison")
			h.postCommandError(repo, pr, installationID, actionName, environment, requestedBy, unverifiedReplan)
			return
		}
		changedTables := api.ObjectsChangedSinceReview(narrowedApplyWork(storedPlan, current))
		if !replanMatchesPostedStatements(planResp, storedPlan, current) {
			h.logger.Info("automatic apply downgraded: DDL drift detected",
				"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment,
				"plan_id", planResp.PlanID, "posted_plan_id", storedPlan.PlanIdentifier, "tables_with_changed_objects", changedTables)
			if err := h.postAutoConfirmDowngrade(ctx, client, repo, pr, installationID, schemaResult, planResp, environment, result, requestedBy,
				replanDriftCause(planResp, storedPlan, current, changedTables), rolloutPreview, runsMemberWork, disclosedPlan, consentGivenOn,
				automaticDelivery, expectedPendingPlanID); err != nil {
				h.logger.Error("failed to post the DDL-drift downgrade comment, so the pending confirmation was not moved",
					"repo", repo, "pr", pr, "database", database, "database_type", dbType,
					"environment", environment, "error", err)
				return
			}
			h.moveConfirmationToShownReplan(ctx, repo, pr, installationID, database, dbType, environment, actionName, requestedBy,
				expectedPendingPlanID, planResp.PlanID, discarding, repinRefusal,
				"DDL drift", "The schema changes differ from the posted plan")
			return
		}
		if len(changedTables) > 0 {
			h.logger.Info("automatic apply downgraded: a statement now acts on objects the posted plan did not record",
				"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment,
				"plan_id", planResp.PlanID, "posted_plan_id", storedPlan.PlanIdentifier, "tables", changedTables)
			if err := h.postAutoConfirmDowngrade(ctx, client, repo, pr, installationID, schemaResult, planResp, environment, result, requestedBy,
				objectsChangedCause(changedTables), rolloutPreview, runsMemberWork, disclosedPlan, consentGivenOn,
				automaticDelivery, expectedPendingPlanID); err != nil {
				h.logger.Error("failed to post the comment showing the changed objects, so the pending confirmation was not moved",
					"repo", repo, "pr", pr, "database", database, "database_type", dbType,
					"environment", environment, "plan_id", planResp.PlanID, "error", err)
				return
			}
			h.moveConfirmationToShownReplan(ctx, repo, pr, installationID, database, dbType, environment, actionName, requestedBy,
				expectedPendingPlanID, planResp.PlanID, discarding, repinRefusal,
				"changed objects", "The objects some schema changes act on changed after the plan was posted")
			return
		}
	}

	// Engine refusals are judged against the live table, so the re-plan can
	// route a statement to direct execution that the plan behind the comment the
	// operator was last shown ran through the engine, without its DDL changing.
	// That comment never disclosed the native DDL, so stop and ask against one
	// that does.
	//
	// On a single target, the pending confirmation moves onto this re-plan, so
	// confirming it is checked against the comment that disclosed the direct
	// statements rather than stopping again on the old one. An apply-confirm
	// given on a rollout's comment never reaches here with such a change: the
	// primary target is held to its whole confirmed plan above, how each
	// statement runs included, so a statement newly routed to direct execution
	// refuses there, and the operator reviews the rollout again with a fresh
	// apply.
	if disclosedPlan != nil {
		if newlyDirect := newlyDirectChanges(planResp, disclosedPlan); len(newlyDirect) > 0 {
			h.logger.Info("apply stopped for confirmation: re-plan routes changes to direct execution that the disclosed plan did not",
				"repo", repo, "pr", pr, "database", database, "database_type", dbType,
				"environment", environment, "action", actionName,
				"plan_id", planResp.PlanID, "disclosed_plan_id", disclosedPlan.PlanIdentifier, "newly_direct", len(newlyDirect))
			if err := h.postAutoConfirmDowngrade(ctx, client, repo, pr, installationID, schemaResult, planResp, environment, result, requestedBy,
				newlyDirectCause(newlyDirect), rolloutPreview, runsMemberWork, disclosedPlan, consentGivenOn,
				automaticDelivery, expectedPendingPlanID); err != nil {
				h.logger.Error("failed to post the comment disclosing the newly-direct changes, so the pending confirmation was not moved",
					"repo", repo, "pr", pr, "database", database, "database_type", dbType,
					"environment", environment, "plan_id", planResp.PlanID, "error", err)
				retry, answerErr = answers.downgradeFailed(err)
				return
			}
			h.moveConfirmationToShownReplan(ctx, repo, pr, installationID, database, dbType, environment, actionName, requestedBy,
				expectedPendingPlanID, planResp.PlanID, discarding, repinRefusal,
				"newly-direct changes", "Some changes now run as direct execution")
			return
		}
	}

	// The copy on the target is read fresh on every plan, so this re-plan can
	// discover a discard the comment behind this apply never showed: another
	// apply can start a copy, or an adopted copy's checkpoint can age out,
	// between the disclosure and this moment. An apply that was allowed to reach
	// here because nothing was at stake must not become one that destroys hours
	// of work with nobody asked, so it stops and asks against a comment that
	// discloses the copy actually at stake.
	//
	// A discard the operator was already shown proceeds. They agreed to that
	// cost, and asking again on every confirm would make the stop unpassable.
	// Consent is to the copies named, on the targets they were named on, so a
	// copy the disclosure did not name stops the apply even when it named
	// others.
	if undisclosed := undisclosedDiscards(discarding, disclosedCopies); undisclosed > 0 {
		h.logger.Info("apply stopped for confirmation: re-plan discards an existing copy the disclosure did not show",
			"repo", repo, "pr", pr, "database", database, "database_type", dbType,
			"environment", environment, "action", actionName,
			"plan_id", planResp.PlanID, "discarded_copies", len(discarding), "undisclosed_copies", undisclosed)
		// The disclosure is posted before it is recorded. The record's whole
		// claim is that the operator was shown the copy, so a post that never
		// lands must leave no consent behind: the next attempt stops and asks
		// again rather than dispatching over a disclosure nobody read.
		if err := h.postAutoConfirmDowngrade(ctx, client, repo, pr, installationID, schemaResult, planResp, environment, result, requestedBy,
			nil, rolloutPreview, runsMemberWork, disclosedPlan, consentGivenOn,
			automaticDelivery, expectedPendingPlanID); err != nil {
			h.logger.Error("failed to post the comment disclosing the discard, so no consent was recorded",
				"repo", repo, "pr", pr, "database", database, "database_type", dbType,
				"environment", environment, "plan_id", planResp.PlanID, "error", err)
			retry, answerErr = answers.downgradeFailed(err)
			return
		}
		if err := h.repinPendingConfirmation(ctx, repo, pr, database, dbType, environment, actionName, expectedPendingPlanID, planResp.PlanID, discarding); err != nil {
			if h.reportRepinRefused(err, repo, pr, installationID, repinRefusal) {
				return
			}
			// Without the re-pin the confirm command would load the disclosure
			// that showed no discard and stop again, so say what happened rather
			// than leaving a confirmation the operator cannot pass.
			h.logger.Error("failed to re-pin pending confirmation onto the plan that discloses the discard",
				"repo", repo, "pr", pr, "database", database, "database_type", dbType,
				"environment", environment, "plan_id", planResp.PlanID, "error", err)
			h.postCommandError(repo, pr, installationID, actionName, environment, requestedBy,
				"Applying would destroy work in progress on the target. SchemaBot stopped the apply but could not record the confirmation. Re-run "+ui.CodeSpan("schemabot apply -e "+environment)+" to see what is at stake.")
		}
		return
	}

	// --defer-cutover only affects engine-driven statements; an apply whose
	// every target runs only direct statements has no cutover to defer, so
	// reject the flag instead of silently ignoring it. Apply-confirm keeps the
	// lock: it still pins the plan the operator confirmed against, and
	// re-running apply-confirm without the flag executes it. An automatic
	// apply releases it, as on its other rejections, so the apply command
	// starts over. The apply command rejects the flag before locking on an
	// apply with nothing to defer, so an automatic apply normally rejects
	// here only when reading the targets' plans fails.
	if result.DeferCutover {
		automatic := storedPlan != nil
		nothingToDefer, deferErr := h.service.DeferCutoverHasNothingToDefer(ctx, planResp, environment, runsMemberWork)
		if deferErr != nil {
			retry, answerErr = h.rejectUnverifiedMemberWork(ctx, answers, pin, planResp.PlanID,
				"could not read every target's plan to tell whether --defer-cutover has a cutover to defer", deferErr,
				"the other targets' plans")
			return
		}
		if nothingToDefer && automatic {
			h.logger.Info("automatic apply rejected: --defer-cutover on an apply whose every target runs only direct changes; releasing the lock",
				"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment, "action", actionName,
				"posted_plan_id", expectedPendingPlanID, "plan_id", planResp.PlanID, "runs_other_targets", runsMemberWork)
			h.restoreApplyLock(ctx, pin, "--defer-cutover has nothing to defer")
			h.postCommandError(repo, pr, installationID, actionName, environment, requestedBy, msgDeferCutoverAllDirect)
			return
		}
		if nothingToDefer {
			h.logger.Info("apply rejected: --defer-cutover on an apply whose every target runs only direct changes; the pending confirmation is preserved",
				"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment, "action", actionName,
				"plan_id", planResp.PlanID, "runs_other_targets", runsMemberWork)
			retry, answerErr = answers.commandError(fmt.Sprintf(msgDeferCutoverAllDirectConfirm, environment))
			return
		}
	}

	// Block unsafe changes on confirm (re-plan may have detected new unsafe
	// changes), on every target the apply runs.
	if blocked, blockRetry, blockErr := h.blockUnsafeWithoutOptIn(ctx, client, answers, schemaResult, planResp, result, runsMemberWork, rolloutPreview); blocked {
		retry, answerErr = blockRetry, blockErr
		return
	}

	// Build apply options
	options := make(map[string]string)
	if result.DeferCutover {
		options["defer_cutover"] = "true"
	}
	if result.SkipRevert {
		options["skip_revert"] = "true"
	}
	if result.AllowUnsafe {
		options["allow_unsafe"] = "true"
	}

	caller := formatGitHubCaller(requestedBy, repo, pr)

	// Resolve the App factory for this repo once so the observer captures
	// the correct App for all subsequent GitHub calls (comments, check runs).
	// Failure here is unrecoverable for outbound calls — the same error would
	// also block postComment — so log and return without attempting a comment.
	factory, factoryErr := h.factoryForRepo(repo)
	if factoryErr != nil {
		h.logger.Error("apply blocked: cannot resolve GitHub App client for repo",
			"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment, "error", factoryErr)
		return
	}

	// Re-read both the PR target and its policy before durable acceptance.
	// A cached eligibility result cannot authorize database work.
	blocked, gateErr := h.enforcePRTargetWithPolicy(ctx, client, repo, pr, installationID, actionName, environment, requestedBy, false, false, client.EvaluatePRTargetFresh)
	if gateErr != nil {
		return
	}
	if blocked {
		// Preserve the pending confirmation and lock intent for a later eligible retry.
		return
	}

	// Set observer before queuing the apply so ExecuteApply can register it on
	// the durable apply row before operator dispatch starts.
	observerCfg := h.commentObserverConfig(factory, repo, pr, installationID)
	observerCfg.DeferCutover = options["defer_cutover"] == "true"
	observerCfg.OnTerminalHook = func(apply *storage.Apply) {
		// refreshChecksForTerminalApply routes a completed rollback straight
		// to action_required. The observer registered here can be consumed by
		// a rollback apply (pending observers share a per-target key), so the
		// terminal ordering must honor the rollback intent from the durable
		// apply, not from the command that registered the observer.
		h.refreshChecksForTerminalApply(context.Background(), apply, "apply command")
	}
	observer := NewCommentObserver(observerCfg)
	pendingObserver := h.service.SetPendingObserver(database, "", environment, observer)

	applyReq := api.ApplyRequest{
		PlanID:                planResp.PlanID,
		Environment:           environment,
		Options:               options,
		Caller:                caller,
		InstallationID:        installationID,
		ExpectedLockOwner:     fmt.Sprintf("%s#%d", repo, pr),
		ExpectedPendingPlanID: expectedPendingPlanID,
		ConfirmedMemberWork:   confirmedMemberWork,
		Target:                result.Target,
		PlanCommentID: h.planCommentAppliedFrom(ctx, planCommentDatabase{
			planCommentPR: planCommentPR{repo: repo, pr: pr}, database: database, databaseType: dbType,
		}, environment),
	}
	// The commenter is who the gate admits on an approved override, so it
	// rides on every apply, not only one asking for an override. The author
	// is from the fresh read above: a request needs one, and the gate records
	// none without it. A fan-out runs this once per deployment, so each
	// records its own request.
	ctx = api.WithPullRequestOverrideRequester(ctx, api.PullRequestRequester{
		Login: requestedBy, Repository: repo, PullRequest: pr, Author: freshPRInfo.User,
	})
	if result.OverrideGiven {
		applyReq.Override = result.Override
	}

	applyResp, applyID, err := h.service.ExecuteApply(ctx, applyReq)
	if err != nil {
		h.service.ClearPendingObserver(pendingObserver)
		// The error says nothing about whether the apply was stored, and the
		// re-drive reads the pin to find out.
		if stoppedByCancelledRun("apply dispatch", err) {
			return
		}
		if handleAdmissionError(err) {
			return
		}
		if isChangeGateError(err) {
			// The gate refused before the apply was created, so the pending
			// lock this attempt pinned, by an apply or an apply-confirm,
			// would otherwise stay held. The release is conditional on that
			// pin, so a lock repinned meanwhile stays.
			releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			lockReleased, _ := h.restoreApplyLock(releaseCtx, pin, "change gate refused")
			cancel()
			h.logger.Info("apply refused by a change gate", "repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment, "error", err)
			refusalPosted := h.postChangeGateRefusal(repo, pr, installationID, actionName, environment, requestedBy, err)
			// The refusal is posted first: it is what the operator acts on, and
			// the edited footer points at it, so the edit never waits on it. A
			// refusal that did not land leaves the edit to carry the next step.
			h.markAutoApplyCommentRefused(ctx, client, repo, pr, database, dbType, environment, autoComment, lockReleased, refusalPosted)
			return
		}
		h.logger.Error("apply execution failed", "repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment, "error", err)
		h.postCommandError(repo, pr, installationID, actionName, environment, requestedBy, applyExecutionErrorMessage(actionName, environment, h.deploymentTenant(), err))
		return
	}

	if !applyResp.Accepted {
		h.service.ClearPendingObserver(pendingObserver)
		h.logger.Info("apply rejected by engine", "repo", repo, "pr", pr, "database", database, "environment", environment, "error", applyResp.ErrorMessage)
		h.postCommandError(repo, pr, installationID, actionName, environment, requestedBy, "The apply was not accepted. See SchemaBot server logs for details.")
		return
	}

	// ExecuteApply rejects accepted applies unless SchemaBot stored its own
	// apply row. Keep this guard fail-closed in case that invariant changes.
	if applyID <= 0 {
		h.service.ClearPendingObserver(pendingObserver)
		h.logger.Error("accepted apply did not return an apply id",
			"repo", repo, "pr", pr, "database", database,
			"database_type", schemaResult.Type, "environment", environment,
			"apply_id", applyResp.ApplyID)
		h.postCommandError(repo, pr, installationID, action.Apply, environment, requestedBy, "Apply was accepted, but SchemaBot did not receive a stored apply ID. SchemaBot cannot safely track progress or update required status checks. An operator must reconcile the apply state before retrying.")
		return
	}

	apply, err := h.service.Storage().Applies().Get(ctx, applyID)
	if err != nil {
		h.logger.Error("failed to load apply after accepted apply",
			"repo", repo, "pr", pr, "database", database,
			"database_type", schemaResult.Type, "environment", environment,
			"apply_id", applyResp.ApplyID, "error", err)
		return
	}
	if apply == nil {
		h.logger.Error("apply missing after accepted apply",
			"repo", repo, "pr", pr, "database", database,
			"database_type", schemaResult.Type, "environment", environment,
			"apply_id", applyResp.ApplyID)
		return
	}

	// Post the progress comment immediately so the observer always has a
	// comment to edit. This must happen before any terminal check — otherwise
	// the apply could complete between the check and the post, leaving a
	// stale "In Progress" comment that the observer never edits.
	progressBody := templates.RenderApplyStarted(templates.ApplyStatusCommentData{
		ApplyID:      applyResp.ApplyID,
		Database:     database,
		Environment:  environment,
		RequestedBy:  requestedBy,
		State:        apply.State,
		Engine:       schemaResult.Type,
		DeferCutover: apply.GetOptions().DeferCutover,
		SkipRevert:   apply.GetOptions().SkipRevert,
	})
	h.postInitialProgressComment(ctx, repo, pr, installationID, apply, progressBody)

	// Update stored check state to in_progress (transitions action_required to in_progress).
	if err := h.updateCheckRecordForApplyStart(ctx, client, repo, pr, schemaResult, environment, apply,
		h.rolloutApplyChangeSummary(schemaResult, planResp, environment, rollout.work)); err != nil {
		h.logger.Error("failed to mark check in_progress for apply",
			append(apply.LogAttrs(), "error", err)...)
		h.postCommandError(repo, pr, installationID, action.Apply, environment, requestedBy, applyCheckUpdateFailedMessage(database, environment, err))
		return
	}
	return
}

// runCancelled reports whether the run that started this command has ended,
// as a durable delivery's run does on lease loss or shutdown, and returns that
// run. The command's own work deadline does not count: a command that ran out
// of time answers like any other failure, since nothing re-drives it for that.
func runCancelled(ctx context.Context) (context.Context, bool) {
	run, ok := runParent(ctx)
	if !ok || run.Err() == nil {
		return nil, false
	}
	return run, true
}

// rolloutPlansChangedCause heads the comment an automatic apply posts when a
// target's plan changed between the comment the apply command posted and the
// re-plan the apply runs from. It names each target whose plan changed and,
// per table, how, so the reader sees what moved without diffing two comments.
// A target whose statements are unchanged but whose plan still differs, in how
// a statement runs, which statements are unsafe, the namespaces it finalizes,
// or the VSchema it writes, gets one entry naming that part.
func (h *Handler) rolloutPlansChangedCause(ctx context.Context, postedPlanID, planID, environment string) (*templates.PausedApplyCauseData, error) {
	postedPrimary, posted, err := h.service.ReviewRoundPlans(ctx, postedPlanID, environment)
	if err != nil {
		return nil, fmt.Errorf("load the round the apply posted: %w", err)
	}
	currentPrimary, current, err := h.service.ReviewRoundPlans(ctx, planID, environment)
	if err != nil {
		return nil, fmt.Errorf("load the round the apply re-planned: %w", err)
	}
	changed := changedRoundTargets(roundWithPrimary(postedPrimary, posted), roundWithPrimary(currentPrimary, current))
	// One changed target is named in the heading, so its entries need not
	// repeat it; with several, each entry says which target it is on.
	entries := changedRoundTargetEntries(changed, len(changed) > 1)

	heading := "The targets' plans changed before this apply could start"
	switch {
	case len(changed) == 1:
		heading = fmt.Sprintf("The plan for target %s changed before this apply could start", ui.CodeSpan(changed[0].name))
	case len(changed) > 1:
		heading = fmt.Sprintf("The plans for %d targets changed before this apply could start", len(changed))
	}
	return &templates.PausedApplyCauseData{
		Heading: heading,
		Entries: entries,
	}, nil
}

// changedRoundTarget is a target whose plan differs between two review rounds.
// Either plan is nil when the target is in one round only.
type changedRoundTarget struct {
	name    string
	was, is *storage.Plan
}

// changedRoundTargets returns, in member order, the targets whose plans differ
// between the rounds started and now, each keyed by member with the primary
// target's own plan included (see roundWithPrimary). A target only one round
// has counts when its plan there has work.
func changedRoundTargets(started, now map[string]*storage.Plan) []changedRoundTarget {
	members := make(map[string]struct{}, len(started)+len(now))
	for member := range started {
		members[member] = struct{}{}
	}
	for member := range now {
		members[member] = struct{}{}
	}
	var changed []changedRoundTarget
	for _, member := range slices.Sorted(maps.Keys(members)) {
		was, is := started[member], now[member]
		named, round := is, now
		if named == nil {
			named, round = was, started
		}
		target := changedRoundTarget{name: api.RoundMemberName(named, round), was: was, is: is}
		if len(targetPlanDriftEntries(target.was, target.is, "")) > 0 {
			changed = append(changed, target)
		}
	}
	return changed
}

// changedRoundTargetEntries says, per table, how each changed target's plan
// differs, starting each entry with the target's name when named is set, and
// keeps the list to planDriftEntryCap entries.
func changedRoundTargetEntries(changed []changedRoundTarget, named bool) []string {
	var entries []string
	for _, target := range changed {
		name := ""
		if named {
			name = target.name
		}
		entries = append(entries, targetPlanDriftEntries(target.was, target.is, name)...)
	}
	if len(entries) > planDriftEntryCap {
		remaining := len(entries) - planDriftEntryCap
		entries = append(entries[:planDriftEntryCap:planDriftEntryCap],
			fmt.Sprintf("and %d more %s", remaining, ui.PluralizeLabel("change", "changes", remaining)))
	}
	return entries
}

// roundWithPrimary is a round's plans keyed by member, the primary target's
// own plan included.
func roundWithPrimary(primary *storage.Plan, members map[string]*storage.Plan) map[string]*storage.Plan {
	round := maps.Clone(members)
	if round == nil {
		round = make(map[string]*storage.Plan, 1)
	}
	round[qualifiedTargetName(routing.ExecutionTarget{Deployment: primary.Deployment, Target: primary.Target})] = primary
	return round
}

// targetPlanDriftEntries says how one target's plan now differs from the plan
// the apply was started from, either of which may be absent. A non-empty name
// starts each entry, for an apply whose entries span several targets.
func targetPlanDriftEntries(was, is *storage.Plan, name string) []string {
	var wasIDs, isIDs map[planChangeIdentity]int
	if was != nil {
		wasIDs = storedPlanIdentities(was)
	}
	if is != nil {
		isIDs = storedPlanIdentities(is)
	}
	tablePrefix, subject := "", "It"
	if name != "" {
		tablePrefix, subject = "Target "+ui.CodeSpan(name)+": ", "Target "+ui.CodeSpan(name)
	}
	if entries := planDriftEntries(planDriftStatements(isIDs), planDriftStatements(wasIDs), tablePrefix); len(entries) > 0 {
		if was != nil && is != nil {
			entries = append(entries, changedObjectEntries(api.ObjectsChangedSinceReview(was, is), tablePrefix)...)
		}
		return entries
	}
	switch {
	case was == nil && is != nil && is.HasWork():
		return []string{subject + " now has changes to apply"}
	case was != nil && is == nil && was.HasWork():
		return []string{subject + " no longer has changes to apply"}
	case was != nil && is != nil:
		if difference := api.MemberWorkDifference(was, is); difference != api.WorkUnchanged {
			if name == "" {
				return []string{fmt.Sprintf("%s changed", ui.CapitalizeFirst(string(difference)))}
			}
			return []string{fmt.Sprintf("%s: %s changed", subject, difference)}
		}
	}
	return nil
}

// rejectUnverifiedMemberWork answers an apply that could not read what it needs
// to tell whether the other targets' work is what the comment behind it showed.
// Nothing is known to be wrong with that comment, so an apply-confirm keeps its
// pending confirmation for a retry. An automatic apply leaves the lock as it
// found it, as its other failures past the hand-off do: the operator's
// recovery is re-issuing the command. It returns the disposition of the answer.
// A read the command's cancelled run failed is not answered (see
// applyAnswerer.readFailed).
func (h *Handler) rejectUnverifiedMemberWork(
	ctx context.Context, answers applyAnswerer, pin applyLockPin, planID string,
	what string, err error, unverified string,
) (retry bool, answerErr error) {
	return answers.readFailed(what, err, func() (bool, error) {
		automatic := !answers.rerun
		attrs := []any{"repo", answers.repo, "pr", answers.pr, "database", pin.database, "database_type", pin.dbType,
			"environment", answers.environment, "plan_id", planID, "error", err}
		if automatic {
			h.logger.Error("automatic apply rejected: "+what+"; leaving the lock as the command found it",
				append(attrs, "posted_plan_id", pin.planID)...)
			h.restoreApplyLock(ctx, pin, what)
		} else {
			h.logger.Error("apply-confirm rejected: "+what+"; the pending confirmation is preserved",
				append(attrs, "pending_plan_id", pin.planID)...)
		}
		return answers.commandError(unverifiedMemberWorkMessage(unverified, answers.environment, automatic))
	})
}

// rejectBlockedChanges rejects an apply whose re-plan the engine blocks and
// leaves the lock as the command found it: no retry of the command can
// succeed, so a lock this command took is released rather than held until a
// manual unlock. It returns the disposition of the answer.
func (h *Handler) rejectBlockedChanges(
	ctx context.Context, answers applyAnswerer, schemaResult *ghclient.SchemaRequestResult,
	planResp *apitypes.PlanResponse, rolloutPreview *templates.DeploymentDriftData, result CommandResult, pin applyLockPin,
) (retry bool, answerErr error) {
	commentData := h.commandPlanCommentData(schemaResult, planResp, rolloutPreview, answers.environment, answers.requestedBy, result)
	commentData.ScopedDatabase = result.Database
	narrowPlanComment(&commentData, planResp, result.Target)
	h.logger.Info("apply rejected: re-plan contains engine-blocked changes",
		"repo", answers.repo, "pr", answers.pr, "database", schemaResult.Database, "database_type", schemaResult.Type,
		"environment", answers.environment, "action", answers.command, "plan_id", planResp.PlanID)
	retry, answerErr = answers.comment(templates.RenderBlockedChangesApplyRejected(commentData))
	h.restoreApplyLock(ctx, pin, "engine-blocked changes rejection")
	return retry, answerErr
}

// applyAnswerer posts the answers executeApply ends a command with, before it
// calls the schema change engine, and says how the core should end.
//
// A durable apply-confirm would be re-driven by running its core again, so
// its answer is recorded on the delivery before it is posted
// (postRecordedAnswer), and the re-drive posts that answer without running
// the command (rerun is true). Running it again could act on what the
// operator was just told did not happen: another apply can move the lock's
// pin onto a plan nobody confirmed, and a failure that has cleared would let
// the apply start below a comment saying it was rejected. Every such answer
// says what to do next, such as retrying the command, so the operator's own
// new comment is what runs it again. A durable automatic apply is re-driven by
// resumeApplyCommand from the plan its delivery recorded, which never runs
// executeApply and answers with a pending confirmation or an out-of-date
// notice instead, so its answers are posted once and end the command, as they
// always have (rerun is false).
//
// result is the command as it arrived. postRecordedAnswer reads only its
// delivery, identifiers and SuppressRetryComments, which a narrowing of the
// command's target leaves alone.
type applyAnswerer struct {
	h              *Handler
	ctx            context.Context
	repo           string
	pr             int
	installationID int64
	result         CommandResult
	command        string
	environment    string
	requestedBy    string
	rerun          bool
}

// readFailed gives answer for a read that failed, unless the command's run was
// cancelled, by shutdown or lease loss. A cancelled run fails the read itself,
// so the answer would say SchemaBot could not verify something nothing was
// wrong with, and the answer is recorded, so the re-drive would only post it
// again and the apply would never run. On a cancelled run readFailed answers
// nothing, leaves the lock as it is and keeps the delivery retryable, so the
// re-drive runs the command against reads that complete.
func (a applyAnswerer) readFailed(site string, readErr error, answer func() (bool, error)) (retry bool, err error) {
	run, cancelled := runCancelled(a.ctx)
	if !cancelled {
		return answer()
	}
	a.h.logger.Warn("apply stopped because the command's run was cancelled during a read; posting no answer, because the durable driver re-drives the command",
		"repo", a.repo, "pr", a.pr, "environment", a.environment, "command", a.command, "delivery_id", a.result.DeliveryID,
		"site", site, "cause", context.Cause(run), "error", readErr)
	return true, fmt.Errorf("%s %s#%d environment %s: run cancelled during %s: %w", a.command, a.repo, a.pr, a.environment, site, context.Cause(run))
}

// commandError answers with a command-failure comment carrying detail.
func (a applyAnswerer) commandError(detail string) (retry bool, err error) {
	return a.comment(a.h.commandErrorBody(a.command, a.environment, a.requestedBy, detail))
}

// comment answers with body. On a command a re-drive would run again, the
// answer is recorded before it is posted, and the delivery stays retryable
// when GitHub fails to take it, so the re-drive posts it (see
// postRecordedAnswer); otherwise the post is best effort and the command ends.
func (a applyAnswerer) comment(body string) (retry bool, err error) {
	if !a.rerun {
		a.h.postComment(a.repo, a.pr, a.installationID, body)
		return false, nil
	}
	retry, err = a.h.postRecordedAnswer(a.ctx, a.repo, a.pr, a.installationID, a.result, body)
	if err != nil {
		return retry, fmt.Errorf("%s %s#%d environment %s: %w", a.command, a.repo, a.pr, a.environment, err)
	}
	return retry, nil
}

// downgradeFailed is the disposition of a stop-for-confirmation comment that
// postAutoConfirmDowngrade could not post. The caller stops without moving the
// pin, so a re-run of an apply-confirm reaches the same stop and posts the
// comment again. If another command pins a newer plan before the re-run, the
// re-run is refused instead (refuseConfirmationOfAnotherPlan), because this
// confirmation was written before that plan existed. An error that is not a
// post GitHub may clear, or a command that is not re-run, ends the command, as
// it always has.
func (a applyAnswerer) downgradeFailed(err error) (retry bool, answerErr error) {
	if !a.rerun || !errors.Is(err, errAnswerNotPosted) {
		return false, nil
	}
	a.h.logger.Warn("the comment asking for confirmation was not posted and will be posted again when the delivery is re-driven",
		"repo", a.repo, "pr", a.pr, "command", a.command, "environment", a.environment,
		"delivery_id", a.result.DeliveryID, "error", err)
	return true, fmt.Errorf("%s %s#%d environment %s: %w", a.command, a.repo, a.pr, a.environment, err)
}

// retryableAnswerPostError wraps a failed post of an answer with
// errAnswerNotPosted when the delivery is durable and GitHub may take the post
// on a later attempt (see postTerminalAnswer). It is for an answer the caller
// must also know did not land, because it moves state only once the answer
// has: a nil error means the answer landed.
func retryableAnswerPostError(result CommandResult, postErr error) error {
	if postErr == nil {
		return nil
	}
	if !result.SuppressRetryComments {
		return postErr
	}
	if !answerPostMayClear(postErr) {
		return postErr
	}
	return fmt.Errorf("%w: %w", errAnswerNotPosted, postErr)
}

// unverifiedMemberWorkMessage tells the operator that nothing ran because
// SchemaBot could not verify the named plans, and how to recover from the
// state the rejection left: an automatic apply releases its lock unless the
// intent changed, so the apply command starts over, while apply-confirm kept the pending confirmation, so
// confirming again with the same flags retries against the same comment.
func unverifiedMemberWorkMessage(unverified, environment string, automatic bool) string {
	recovery := fmt.Sprintf("The pending confirmation is preserved. Re-run `schemabot %s -e %s` with the same flags, and see server logs if it persists.", action.ApplyConfirm, environment)
	if automatic {
		recovery = "Run apply again, and see server logs if it persists."
	}
	return fmt.Sprintf("SchemaBot could not verify %s, so nothing was applied. %s", unverified, recovery)
}

// applyExecutionErrorMessage renders the PR-facing detail for a failed apply
// dispatch. tenant is the deployment's own tenant, carried by every command the
// detail coaches so pasting one addresses this deployment.
func applyExecutionErrorMessage(command, environment, tenant string, err error) string {
	return dispatchErrorMessage(err, dispatchMessages{
		command:     command,
		environment: environment,
		tenant:      tenant,
		lockIntentChanged: "The pending schema change changed while this command was running. " +
			"The apply was rejected. Review the latest plan and run the command again.",
		replan:   fmt.Sprintf("Run %s to create a new plan.", ui.CodeSpan(templates.TenantCommand("schemabot "+action.Apply, environment, tenant))),
		internal: "Failed to execute apply. See SchemaBot server logs for details.",
	})
}

// isChangeGateError reports whether a change gate refused the change or could
// not check it. Either way the change was refused before it was created.
func isChangeGateError(err error) bool {
	if _, ok := errors.AsType[*api.ChangeGateRefusedError](err); ok {
		return true
	}
	_, ok := errors.AsType[*api.ChangeGateUnavailableError](err)
	return ok
}

// dispatchMessages carries the command-specific words dispatchErrorMessage
// renders around the shared classification of a failed dispatch.
type dispatchMessages struct {
	// command, environment and tenant name the PR command to re-issue in a
	// remedy, for example `schemabot rollback-confirm -e staging --tenant acme`.
	command     string
	environment string
	tenant      string
	// lockIntentChanged is the whole message for a lock intent change; its
	// recovery differs between apply and rollback.
	lockIntentChanged string
	// afterRefusal, when set, follows the remedy for a refused feature and
	// says what the refusal left in place for the re-issued command to use.
	afterRefusal string
	// replan follows a refusal of the stored plan itself (missing, created
	// for another environment, or stored without routing) and names the
	// command that creates a plan the dispatch can run.
	replan string
	// internal is the fixed line for every failure whose text belongs in
	// server logs.
	internal string
}

// dispatchErrorMessage renders the PR-facing detail for a failed apply or
// rollback dispatch. Two failures are deterministic and carry their own
// recovery, so they are named rather than sanitized: a lock intent change is an
// expected race whose answer is lockIntentChanged, and an unsupported feature
// is rejected before anything is stored and would be refused the same way on
// retry, so the operator sees the feature error followed by the command to
// re-issue without the option that asked for it. A stored plan the dispatch
// cannot run as it stands (missing, created for another environment, or
// stored without routing) is named by its identifier, followed by the command
// that creates a new one. A rollout member's refused
// plan is named by target and table from fields SchemaBot controls. Everything
// else is an internal error whose text stays in server logs behind the fixed
// line. A change gate's error never reaches here: both callers post it with
// postChangeGateRefusal first, and a refusal's raw text would carry the
// freezes' reasons, mentions and all.
func dispatchErrorMessage(err error, msgs dispatchMessages) string {
	if errors.Is(err, storage.ErrLockIntentChanged) {
		return msgs.lockIntentChanged
	}
	var featureErr *api.UnsupportedFeatureError
	if errors.As(err, &featureErr) {
		parts := []string{featureErr.Error() + "."}
		if remedy := unsupportedFeatureRemedy(featureErr.Feature, msgs); remedy != "" {
			parts = append(parts, remedy)
			if msgs.afterRefusal != "" {
				parts = append(parts, msgs.afterRefusal)
			}
		}
		return strings.Join(parts, " ")
	}
	if refused, ok := errors.AsType[*api.RolloutShapeRefusedError](err); ok {
		parts := []string{rolloutShapeRefusalMessage(refused, msgs.command, msgs.environment, msgs.tenant)}
		// Only a refused option leaves the pending plan usable: a refused
		// deployment shape is refused again however the command is re-issued.
		if refused.Refusal == api.RolloutDeferCutoverRefused && msgs.afterRefusal != "" {
			parts = append(parts, msgs.afterRefusal)
		}
		return strings.Join(parts, " ")
	}
	if refused, ok := errors.AsType[*api.DeferredCutoverCapacityError](err); ok {
		parts := []string{deferredCutoverCapacityMessage(refused, msgs.command, msgs.environment, msgs.tenant)}
		if msgs.afterRefusal != "" {
			parts = append(parts, msgs.afterRefusal)
		}
		return strings.Join(parts, " ")
	}
	if inUse, ok := errors.AsType[*api.DropTablesInUseError](err); ok {
		// Built from the config entry, the apply's identifier and state, and
		// the table its plan changes, never from storage error text.
		return inUse.Error()
	}
	if missing, ok := errors.AsType[*api.PlanNotFoundError](err); ok {
		return templates.PlanNotFoundDetail(missing.PlanID, msgs.replan)
	}
	if mismatch, ok := errors.AsType[*api.PlanEnvironmentMismatchError](err); ok {
		return templates.PlanEnvironmentMismatchDetail(mismatch.PlanID, mismatch.PlanEnvironment, mismatch.RequestedEnvironment, msgs.replan)
	}
	if unrouted, ok := errors.AsType[*api.PlanRoutingMetadataError](err); ok {
		return templates.PlanRoutingMetadataDetail(unrouted.PlanID, unrouted.Field, msgs.replan)
	}
	if refused, ok := errors.AsType[*api.MemberPlanRefusedError](err); ok {
		switch refused.Refusal {
		case api.MemberPlanBlocked:
			return templates.MemberPlanBlockedDetail(refused.Target, refused.Table)
		case api.MemberPlanUndisclosedUnsafe:
			return templates.MemberPlanUndisclosedUnsafeDetail(refused.Target, refused.Table, refused.Namespace)
		case api.MemberPlanUnsafeWithoutOptIn:
			return templates.MemberPlanUnsafeWithoutOptInDetail(refused.Target, refused.Table, refused.Namespace)
		}
		// A refusal kind with no line of its own takes the generic one below,
		// never the error text.
	}
	return msgs.internal
}

// unsupportedFeatureRemedy names the command to re-issue without the option
// that asked for a feature the database type refused. Features no PR command
// option requests have no remedy: the operator cannot change the request.
func unsupportedFeatureRemedy(feature schema.Feature, msgs dispatchMessages) string {
	if feature != schema.FeatureDeferredCutover {
		return ""
	}
	return fmt.Sprintf("Run %s again without `--defer-cutover`.", ui.CodeSpan(templates.TenantCommand("schemabot "+msgs.command, msgs.environment, msgs.tenant)))
}

// rolloutShapeRefusalMessage is the PR comment line for an apply a multi-target
// rollout does not run, with the command that runs instead. It reads only the
// refusal's kind and the configured target to start with, so no error text
// reaches the comment.
//
// A refused --defer-cutover is fixed by re-issuing the same command without the
// flag. A refused multi-deployment shape is not: the pending plan covers every
// deployment, so the remedy is a fresh apply narrowed to one target, and a
// rollback, which cannot be narrowed, is reverted in the schema files instead.
//
// Every command it names carries the deployment's tenant, since a tenant
// deployment ignores a pasted command that does not.
func rolloutShapeRefusalMessage(refused *api.RolloutShapeRefusedError, command, environment, tenant string) string {
	switch refused.Refusal {
	case api.RolloutDeferCutoverRefused:
		return fmt.Sprintf("`--defer-cutover` is not supported on an apply to more than one target: each target runs its cutover as its table finishes. Run %s again without `--defer-cutover`.", ui.CodeSpan(templates.TenantCommand("schemabot "+command, environment, tenant)))
	case api.RolloutMultiTargetDeploymentsRefused:
		narrowed := ui.CodeSpan(templates.TenantCommand("schemabot "+action.Apply, environment, tenant) + " --target " + refused.FirstTarget)
		if command == action.RollbackConfirm {
			// The refused rollback still holds this PR's lock, which would
			// block the apply the remedy names, so the remedy releases it first.
			unlock := "schemabot " + action.Unlock
			if tenant != "" {
				unlock += " --tenant " + tenant
			}
			return fmt.Sprintf("A rollback to more than one deployment is not currently supported when a deployment has several targets. Release this PR's lock with %s, then revert the schema files in a new PR and apply it one target at a time, starting with %s.", ui.CodeSpan(unlock), narrowed)
		}
		return "An apply to more than one deployment is not supported yet when a deployment has several targets. Apply one target at a time, starting with " + narrowed + "."
	}
	return "This rollout shape is not supported. See SchemaBot server logs for details."
}

// deferredCutoverCapacityMessage is the PR comment line for an apply started
// with --defer-cutover that would keep more drivers waiting at its cutover
// than max_drivers_per_apply gives one apply, or than SchemaBot's servers
// have. When the refusal is about a deployment whose operations run on
// another plane, the line names that deployment. It reads only the refusal's
// counts and deployment, so no error text reaches the comment. Re-issuing
// without the flag always runs. An apply's remedy names `apply`, never
// `apply-confirm`: the refusal is reached at apply, before the operator is
// asked to confirm. A rollback's names `rollback-confirm`, which the pinned
// rollback plan lets the operator re-issue as it stands.
func deferredCutoverCapacityMessage(refused *api.DeferredCutoverCapacityError, command, environment, tenant string) string {
	work, rerunCommand := "apply", action.Apply
	if command == action.RollbackConfirm {
		work, rerunCommand = "rollback", action.RollbackConfirm
	}
	rerun := ui.CodeSpan(templates.TenantCommand("schemabot "+rerunCommand, environment, tenant))
	if refused.Deployment != "" {
		return deploymentDeferredCutoverCapacityMessage(refused, work, rerun)
	}
	switch {
	case refused.ExceedsPerApplyCap():
		return fmt.Sprintf("This %s can't defer its cutover: it would keep %d drivers waiting for the cutover, and one apply can use at most %d (`max_drivers_per_apply`). To defer it, raise `max_drivers_per_apply` to %d. Otherwise run %s without `--defer-cutover`.",
			work, refused.Operations, refused.PerApplyCap, refused.Operations, rerun)
	case refused.NoLiveServers():
		return fmt.Sprintf("This %s can't defer its cutover: no SchemaBot server running drivers has checked in during the last %s. Apply again once SchemaBot's drivers are running, or run %s without `--defer-cutover`.",
			work, api.LiveWindowText(), rerun)
	default:
		return fmt.Sprintf("This %s can't defer its cutover: it would keep %d drivers waiting for the cutover, and SchemaBot's servers have %d drivers that can wait. To defer it, give the servers %d more by raising `drivers` or running more servers. Otherwise run %s without `--defer-cutover`.",
			work, refused.Operations, refused.Drivers, refused.Operations-refused.Drivers, rerun)
	}
}

// deploymentDeferredCutoverCapacityMessage is deferredCutoverCapacityMessage
// for a refusal about one deployment whose operations run on another plane:
// the counts are that deployment's operations and that plane's drivers and
// cap.
func deploymentDeferredCutoverCapacityMessage(refused *api.DeferredCutoverCapacityError, work, rerun string) string {
	switch {
	case refused.Unreported:
		return fmt.Sprintf("This %s can't defer its cutover: the %s deployment doesn't report its drivers. To defer it, upgrade SchemaBot there. Otherwise run %s without `--defer-cutover`.",
			work, ui.CodeSpan(refused.Deployment), rerun)
	case refused.ExceedsPerApplyCap():
		return fmt.Sprintf("This %s can't defer its cutover: it would keep %d drivers waiting for the cutover on the %s deployment, and one apply can use at most %d there (`max_drivers_per_apply`). To defer it, raise `max_drivers_per_apply` on that deployment to %d. Otherwise run %s without `--defer-cutover`.",
			work, refused.Operations, ui.CodeSpan(refused.Deployment), refused.PerApplyCap, refused.Operations, rerun)
	case refused.NoLiveServers():
		return fmt.Sprintf("This %s can't defer its cutover: no SchemaBot server running drivers on the %s deployment has checked in during the last %s. Apply again once its drivers are running, or run %s without `--defer-cutover`.",
			work, ui.CodeSpan(refused.Deployment), api.LiveWindowText(), rerun)
	default:
		return fmt.Sprintf("This %s can't defer its cutover: it would keep %d drivers waiting for the cutover on the %s deployment, and its servers have %d drivers that can wait. To defer it, give that deployment's servers %d more by raising `drivers` or running more servers. Otherwise run %s without `--defer-cutover`.",
			work, refused.Operations, ui.CodeSpan(refused.Deployment), refused.Drivers, refused.Operations-refused.Drivers, rerun)
	}
}

// postAutoConfirmDowngrade posts the locked plan comment that pauses an
// automatic apply for manual confirmation. It carries the original command's
// flags and the lock owner so the coached apply-confirm command re-issues the
// operator's full intent and the comment shows who holds the lock. The one
// exception is --allow-unsafe, which it carries only when the re-plan's unsafe
// changes were all on consentPlan, the plan the flag was given against, worded
// on the comment as consentGivenOn (see compareUnsafeConsent).
//
// The re-plan this downgrade acts on is the first time an automatic apply sees
// the live database, so it is also the first time it can see a destructive
// change to a table another pull request owns. The attributed-change disclosure
// belongs on this comment for the same reason as the direct-execution one: it
// must sit on the comment the confirmation acts on.
// It reports whether the comment landed, so a caller that records what the
// comment disclosed can decline to record it when the operator was shown
// nothing.
//
// delivery is the durable delivery of an automatic apply, nil on apply-confirm
// and on a delivery that is not durable. On it the re-plan is recorded, with
// postedPlanID as the pin it replaces, and the post is marked before it is
// made, so a re-drive after the re-pin resumes this comment as a pending
// confirmation, and an attempt another driver displaced posts nothing.
func (h *Handler) postAutoConfirmDowngrade(
	ctx context.Context, client *ghclient.InstallationClient,
	repo string, pr int, installationID int64, schemaResult *ghclient.SchemaRequestResult,
	planResp *apitypes.PlanResponse, environment string, result CommandResult, requestedBy string,
	cause *templates.PausedApplyCauseData, rolloutPreview *templates.DeploymentDriftData, runsMemberWork bool,
	consentPlan *storage.Plan, consentGivenOn string,
	delivery *storage.WebhookEvent, postedPlanID string,
) error {
	commentData := h.commandPlanCommentData(schemaResult, planResp, rolloutPreview, environment, requestedBy, result)
	commentData.ScopedDatabase = result.Database
	narrowPlanComment(&commentData, planResp, result.Target)
	h.annotateAttributedChanges(ctx, client, &commentData, planResp, rolloutPreview, repo, pr, environment)
	commentData.IsLocked = true
	commentData.LockOwner = fmt.Sprintf("%s#%d", repo, pr)
	commentData.AllowUnsafe = result.AllowUnsafe
	commentData.DeferCutover = result.DeferCutover
	if result.DeferCutover {
		commentData.NoCutoverToDefer = h.confirmCommandHasNoCutoverToDefer(ctx, repo, pr, planResp, environment, runsMemberWork)
	}
	commentData.SkipRevert = result.SkipRevert
	commentData.PendingManualConfirmation = true
	commentData.PausedApplyCause = cause
	h.compareUnsafeConsent(ctx, &commentData, repo, pr, planResp, environment, consentPlan, consentGivenOn)
	// A confirmation of this comment covers the other targets' work only if
	// the comment renders their plans.
	commentData.DeploymentDrift = rolloutPreview
	body := templates.RenderPlanComment(commentData)
	if delivery == nil {
		return retryableAnswerPostError(result, h.postCommentReportingError(repo, pr, installationID, body))
	}
	if err := h.recordDowngradedConfirmation(ctx, repo, pr, delivery, postedPlanID, planResp.PlanID); err != nil {
		// The PR shows the comment announcing this apply, and the delivery
		// completes after this attempt, so a displaced attempt leaves the
		// answer to the driver that holds the delivery, and any other failure
		// answers here that nothing ran.
		if !isWebhookEventLeaseGone(err) {
			h.postCommandError(repo, pr, installationID, action.Apply, environment, requestedBy,
				"The plan changed before this automatic apply could start, so SchemaBot stopped it, but could not record the new plan's confirmation. Nothing was applied. Re-run "+ui.CodeSpan("schemabot apply -e "+environment)+" to review the new plan.")
		}
		return err
	}
	commentID, err := h.postCommentReportingID(repo, pr, installationID, body)
	if err != nil {
		return err
	}
	if err := h.webhookEventStore().MarkCommandCommentPosted(ctx, delivery.ID, delivery.LeaseToken, commentID); err != nil {
		if isWebhookEventLeaseGone(err) {
			// The driver that holds the delivery reads the recorded re-plan
			// while the lock still pins the old one, so moving the pin now
			// would contradict its answer.
			h.logger.Warn("downgrade comment posted, but another driver owns the delivery now; the pin stays",
				"repo", repo, "pr", pr, "database", schemaResult.Database, "database_type", schemaResult.Type, "environment", environment,
				"plan_id", planResp.PlanID, "posted_plan_id", postedPlanID, "delivery_id", delivery.DeliveryID, "comment_id", commentID, "error", err)
			return fmt.Errorf("record downgrade comment %d on delivery %s: %w", commentID, delivery.DeliveryID, err)
		}
		// The comment is on the PR and asks for apply-confirm, so the pin
		// still moves onto its plan. A re-drive reads the post as unconfirmed
		// and posts the confirmation again.
		h.logger.Error("downgrade comment posted, but recording it on the delivery failed; a re-drive of this delivery posts the confirmation again",
			"repo", repo, "pr", pr, "database", schemaResult.Database, "database_type", schemaResult.Type, "environment", environment,
			"plan_id", planResp.PlanID, "posted_plan_id", postedPlanID, "delivery_id", delivery.DeliveryID, "comment_id", commentID, "error", err)
	}
	return nil
}

// compareUnsafeConsent compares the unsafe changes of the re-plan a stop for
// confirmation shows with those of consentPlan, the plan the apply's
// --allow-unsafe was given against, and records the result on the comment, so
// its apply-confirm carries the flag only when no target of the re-plan's round
// has an unsafe change that target lacked in consentPlan's round. When the
// comparison cannot be made the comment records none, and its apply-confirm
// leaves the flag out.
func (h *Handler) compareUnsafeConsent(ctx context.Context, commentData *templates.PlanCommentData, repo string, pr int,
	planResp *apitypes.PlanResponse, environment string, consentPlan *storage.Plan, consentGivenOn string,
) {
	if !commentData.AllowUnsafe {
		h.logger.Debug("stop for confirmation has no --allow-unsafe to carry, so its unsafe changes are not compared",
			"repo", repo, "pr", pr, "environment", environment, "plan_id", planResp.PlanID)
		return
	}
	if consentPlan == nil {
		h.logger.Info("stop for confirmation leaves --allow-unsafe out of its apply-confirm: there is no plan the flag was given against to compare the re-plan with",
			"repo", repo, "pr", pr, "database", commentData.Database, "database_type", commentData.DatabaseType,
			"environment", environment, "plan_id", planResp.PlanID)
		return
	}
	current, err := h.service.Storage().Plans().Get(ctx, planResp.PlanID)
	if err != nil {
		h.logger.Warn("stop for confirmation leaves --allow-unsafe out of its apply-confirm: could not load the re-plan to compare its unsafe changes with the plan the flag was given against",
			"repo", repo, "pr", pr, "database", commentData.Database, "database_type", commentData.DatabaseType,
			"environment", environment, "plan_id", planResp.PlanID, "consent_plan_id", consentPlan.PlanIdentifier, "error", err)
		return
	}
	if current == nil {
		h.logger.Warn("stop for confirmation leaves --allow-unsafe out of its apply-confirm: the re-plan was not stored, so its unsafe changes cannot be compared with the plan the flag was given against",
			"repo", repo, "pr", pr, "database", commentData.Database, "database_type", commentData.DatabaseType,
			"environment", environment, "plan_id", planResp.PlanID, "consent_plan_id", consentPlan.PlanIdentifier)
		return
	}
	notShown, err := h.roundUnsafeChangesNotShown(ctx, consentPlan, current, environment)
	if err != nil {
		h.logger.Warn("stop for confirmation leaves --allow-unsafe out of its apply-confirm: could not compare every target's unsafe changes in the re-plan's round with the round the flag was given against",
			"repo", repo, "pr", pr, "database", commentData.Database, "database_type", commentData.DatabaseType,
			"environment", environment, "plan_id", planResp.PlanID, "consent_plan_id", consentPlan.PlanIdentifier, "error", err)
		commentData.UnsafeConsentUnplannedTargets = unsafeConsentUnplannedTargets(err)
		return
	}
	commentData.UnsafeConsentComparedWith = consentGivenOn
	commentData.UnsafeChangesNotShown = notShown
	h.logger.Info("stop for confirmation compared the re-plan's unsafe changes with the plan --allow-unsafe was given against",
		"repo", repo, "pr", pr, "database", commentData.Database, "database_type", commentData.DatabaseType,
		"environment", environment, "plan_id", planResp.PlanID, "consent_plan_id", consentPlan.PlanIdentifier,
		"unsafe_changes_not_shown", len(commentData.UnsafeChangesNotShown))
}

// moveConfirmationToShownReplan moves the pending confirmation onto the
// re-plan that a stop for confirmation just posted. The next apply-confirm is
// checked against the plan its comment showed, so a confirmation left on the
// earlier plan would meet that plan's statements and records and stop again.
// The comment renders the re-plan, so it discloses whatever unfinished copy the
// re-plan would discard, and disclosed moves with the pin. A re-pin the lock
// refused reports the lock change; any other failure is logged and tells the
// operator to run apply again. stop names the cause for the log, and stopped
// leads the operator's message.
func (h *Handler) moveConfirmationToShownReplan(ctx context.Context, repo string, pr int, installationID int64,
	database, dbType, environment, actionName, requestedBy, expectedPendingPlanID, planID string,
	disclosed []storage.DisclosedCopy, repinRefusal templates.ApplyLockIntentChangedData, stop, stopped string,
) {
	err := h.repinPendingConfirmation(ctx, repo, pr, database, dbType, environment, actionName, expectedPendingPlanID, planID, disclosed)
	if err == nil {
		return
	}
	if h.reportRepinRefused(err, repo, pr, installationID, repinRefusal) {
		return
	}
	h.logger.Error("failed to re-pin the pending confirmation onto the re-plan the stop comment shows",
		"repo", repo, "pr", pr, "database", database, "database_type", dbType,
		"environment", environment, "plan_id", planID, "stop", stop, "error", err)
	h.postCommandError(repo, pr, installationID, actionName, environment, requestedBy,
		stopped+". SchemaBot stopped the apply but could not record the confirmation. Re-run "+ui.CodeSpan("schemabot apply -e "+environment)+" to review the new plan.")
}

// repinPendingConfirmation moves this PR's apply lock onto the plan whose
// comment is being posted now, together with what that comment discloses about
// an unfinished copy on the target. Both move in one storage write, so the
// record can never describe a plan other than the one apply-confirm loads.
//
// A stop that does not re-pin is a stop nobody can pass: the confirm command
// reads the lock to learn what the operator was shown, so a lock still pointing
// at the comment that disclosed nothing would stop the same apply again on every
// attempt.
// A lock that no longer carries the intent this apply observed keeps what it
// holds: a rollback the operator issued while the gate ran keeps its pin, so the
// rollback-confirm they are about to send still finds it, and a released lock
// stays released. Declining leaves the copy gate armed, so the next
// apply-confirm stops and discloses again rather than proceeding on consent
// that was never recorded.
func (h *Handler) repinPendingConfirmation(ctx context.Context, repo string, pr int, database, dbType, environment, actionName, expectedPendingPlanID, planID string, disclosedCopies []storage.DisclosedCopy) error {
	_, err := h.service.PinConfirmation(ctx, api.ConfirmationPin{Database: database, DatabaseType: dbType, Repository: repo, PullRequest: pr,
		PlanID: planID, DisclosedCopies: disclosedCopies}, &storage.Lock{PendingPlanID: expectedPendingPlanID})
	if errors.Is(err, storage.ErrLockIntentChanged) {
		h.logPreservedLockIntent(ctx, repo, pr, database, dbType, environment, actionName, expectedPendingPlanID, planID)
	}
	return err
}

// logPreservedLockIntent records that a re-pin left the lock as another
// command set it, with the lock's state after the refusal so the log says
// whether a newer intent holds it or it was released. The lock is keyed by
// database, so the environment and the command that was refused are named
// here for a recurring race to be placed.
func (h *Handler) logPreservedLockIntent(ctx context.Context, repo string, pr int, database, dbType, environment, actionName, expectedPendingPlanID, planID string) {
	attrs := []any{
		"repo", repo, "pr", pr, "database", database, "database_type", dbType,
		"environment", environment, "action", actionName,
		"expected_pending_plan_id", expectedPendingPlanID, "plan_id", planID,
	}
	current, err := h.service.Storage().Locks().Get(ctx, database, dbType)
	switch {
	case err != nil:
		attrs = append(attrs, "lock_read_error", err)
	case current == nil:
		attrs = append(attrs, "lock_present", false)
	default:
		attrs = append(attrs, "lock_present", true, "observed_pending_plan_id", current.PendingPlanID, "lock_owner", current.Owner)
	}
	h.logger.Warn("preserved the lock's current intent instead of re-pinning the confirmation onto the disclosing plan", attrs...)
}

// reportRepinRefused answers an apply whose pending confirmation could not be
// re-pinned because another command pinned or released the lock meanwhile. The
// stop comment just posted coaches a confirmation the lock no longer carries,
// so the operator is given refusal, which says the lock changed, names the
// apply to re-run, and says a retry names the command holding the lock. It reports
// whether err was that refusal; any other error is left for the caller to
// report. repinPendingConfirmation has already logged the refusal with the
// lock's state, so it is not logged again here.
func (h *Handler) reportRepinRefused(err error, repo string, pr int, installationID int64, refusal templates.ApplyLockIntentChangedData) bool {
	if !errors.Is(err, storage.ErrLockIntentChanged) {
		return false
	}
	h.postComment(repo, pr, installationID, templates.RenderApplyLockIntentChanged(refusal))
	return true
}

// releaseApplyLockIfIntentUnchanged releases this PR's apply lock after a
// pre-execution gate rejected (or obviated) the apply, but only while the lock
// still carries the exact pending intent the rejecting handler observed. A lock
// whose pending plan has since changed — e.g. a rollback plan re-pinned it while
// the gate ran — belongs to that newer intent and is preserved. The reason names
// the gate that triggered the release so logs distinguish the call sites.
// It reports whether this call released the lock, for a caller that tells the
// operator the lock is gone: a failed release and a preserved lock both leave
// it held, and most callers have nothing to say about either.
func (h *Handler) releaseApplyLockIfIntentUnchanged(ctx context.Context, repo string, pr int, database, dbType, environment, expectedPendingPlanID, reason string) bool {
	lockOwner := fmt.Sprintf("%s#%d", repo, pr)
	released, relErr := h.service.Storage().Locks().ReleaseIfPendingPlanID(ctx, database, dbType, lockOwner, expectedPendingPlanID)
	if relErr != nil {
		h.logger.Error("failed to release apply lock after pre-execution rejection",
			"repo", repo, "pr", pr, "database", database, "database_type", dbType,
			"environment", environment, "reason", reason, "error", relErr)
		return false
	}
	if !released {
		h.logger.Info("preserved apply lock after pre-execution rejection because its pending intent changed",
			"repo", repo, "pr", pr, "database", database, "database_type", dbType,
			"environment", environment, "reason", reason,
			"expected_pending_plan_id", expectedPendingPlanID)
	}
	return released
}

// applyLockPin is the plan an apply command pinned on this PR's lock, with
// the lock as the command found it before it pinned that plan.
type applyLockPin struct {
	repo        string
	pr          int
	database    string
	dbType      string
	environment string
	// planID is the plan this command pinned on the lock.
	planID string
	// found is this PR's lock as the command found it before pinning planID,
	// or nil when the PR held no lock on the database.
	found *storage.Lock
}

func (p applyLockPin) owner() string { return fmt.Sprintf("%s#%d", p.repo, p.pr) }

func (p applyLockPin) logAttrs(reason string) []any {
	attrs := []any{"repo", p.repo, "pr", p.pr, "database", p.database, "database_type", p.dbType,
		"environment", p.environment, "plan_id", p.planID, "reason", reason, "lock_found", p.found != nil}
	if p.found != nil {
		attrs = append(attrs, "found_pending_plan_id", p.found.PendingPlanID)
	}
	return attrs
}

// restoreApplyLock puts this PR's lock back the way the apply command found it
// after a gate refused (or obviated) the apply, so a PR keeps a lock it held
// before the command (OW-13):
//
//   - The PR held no lock: the command took it, so it is released, keyed on
//     the command's own pin.
//   - The lock already carried this plan (apply-confirm): it stays as it is,
//     still pinned to the plan the operator confirmed.
//   - The lock carried no plan: the command's plan is withdrawn and the lock
//     stays held.
//   - The lock carried another plan: that plan is pinned again, with the
//     copies its comment disclosed, so a later apply-confirm runs only a plan
//     the operator was asked to confirm.
//
// Each write is conditional on the lock still carrying the command's plan, so
// a lock another command released or re-pinned meanwhile is left alone. It
// reports whether the PR no longer holds the lock, for a caller that tells the
// operator so, and whether the command's plan is no longer pinned.
func (h *Handler) restoreApplyLock(ctx context.Context, pin applyLockPin, reason string) (released, withdrawn bool) {
	found := pin.found
	switch {
	case found == nil:
		released = h.releaseApplyLockIfIntentUnchanged(ctx, pin.repo, pin.pr, pin.database, pin.dbType, pin.environment, pin.planID, reason)
		return released, released
	case found.PendingPlanID == pin.planID:
		h.logger.Info("kept the PR's lock after the apply was refused: it carried this plan before the command", pin.logAttrs(reason)...)
		return false, false
	case found.PendingPlanID == "":
		cleared, err := h.service.Storage().Locks().ClearPendingPlanID(ctx, &storage.Lock{DatabaseName: pin.database, DatabaseType: pin.dbType, Owner: pin.owner(), PendingPlanID: pin.planID}, nil)
		if err != nil {
			h.logger.Error("failed to withdraw the refused apply's plan from the PR's lock; the lock stays pinned to it", append(pin.logAttrs(reason), "error", err)...)
			return false, false
		}
		if !cleared {
			h.logger.Info("left the PR's lock as it is after the apply was refused: another command changed it meanwhile", pin.logAttrs(reason)...)
		}
		return false, cleared
	}
	_, err := h.service.PinConfirmation(ctx, api.ConfirmationPin{Database: pin.database, DatabaseType: pin.dbType, Repository: pin.repo, PullRequest: pin.pr,
		PlanID: found.PendingPlanID, DisclosedCopies: found.DisclosedCopies}, &storage.Lock{ID: found.ID, PendingPlanID: pin.planID})
	switch {
	case err == nil:
		h.logger.Info("pinned the PR's lock to its earlier plan again after the apply was refused", pin.logAttrs(reason)...)
		return false, true
	case errors.Is(err, storage.ErrLockIntentChanged), errors.Is(err, storage.ErrLockHeld):
		h.logger.Info("left the PR's lock as it is after the apply was refused: another command changed it meanwhile", append(pin.logAttrs(reason), "error", err)...)
	default:
		h.logger.Error("failed to pin the PR's lock to its earlier plan again; the lock stays pinned to the refused plan", append(pin.logAttrs(reason), "error", err)...)
	}
	return false, false
}

// planChangeIdentity is the drift-comparison key for a single table change. A
// bare DDL string is not enough: the same DDL text can move between namespaces,
// tables, or operations (e.g. one keyspace dropping a table and another creating
// it), which a DDL-only multiset would treat as unchanged and auto-apply. The
// full identity is what the operator reviewed, so drift must be judged on it.
type planChangeIdentity struct {
	namespace string
	table     string
	operation string
	ddl       string
}

// planDriftEntryCap bounds the drift disclosure. A re-plan that differs in
// dozens of changes has already told the reader what they need — the plan they
// are looking at is not the one the apply started from — and listing every one
// buries the statements above it.
const planDriftEntryCap = 8

// planDriftChange is one table's change without the DDL that realizes it. Drift
// is reported at this granularity because an entry names the table and the
// operation, so two identities that differ only in DDL are one line to the
// reader, not two.
type planDriftChange struct {
	namespace string
	table     string
	operation string
}

// planDriftStatements groups a plan's change identities by the table change
// they realize, keeping each distinct statement and how many times it appears.
func planDriftStatements(identities map[planChangeIdentity]int) map[planDriftChange]map[string]int {
	grouped := make(map[planDriftChange]map[string]int)
	for id, count := range identities {
		change := planDriftChange{namespace: id.namespace, table: id.table, operation: id.operation}
		if grouped[change] == nil {
			grouped[change] = make(map[string]int)
		}
		grouped[change][id.ddl] += count
	}
	return grouped
}

// planDriftCause describes how the re-plan differs from the plan the apply was
// started from, per table, so the reader can see what moved without diffing two
// comments themselves. The DDL itself is not repeated: the statements that will
// run are already fenced above this disclosure. That is why a table in both
// plans with an amended statement is one "differs" entry rather than an added
// and a removed one — the pair would name the same table and operation twice,
// once as present and once as absent, and the field that tells them apart is
// the one deliberately left out.
func planDriftCause(planResp *apitypes.PlanResponse, storedPlan *storage.Plan, changedTables []string) *templates.PausedApplyCauseData {
	now := planDriftStatements(responsePlanIdentities(planResp))
	started := planDriftStatements(storedPlanIdentities(storedPlan))

	entries := append(planDriftEntries(now, started, ""), changedObjectEntries(changedTables, "")...)
	return &templates.PausedApplyCauseData{
		Heading: planDriftHeading,
		Entries: capPlanDriftEntries(entries),
	}
}

// planDriftHeading heads the cause of an automatic apply stopped because its
// re-plan's statements differ from the posted plan's.
const planDriftHeading = "Schema changes differ from the plan this apply was started from"

// changedObjectEntries names, among the entries of a statement drift, each
// table with an unchanged statement that now acts on an object the posted plan
// did not record. The statement reads the same in both plans, so without its
// own entry the replaced object would go unmentioned.
func changedObjectEntries(tables []string, prefix string) []string {
	entries := make([]string, 0, len(tables))
	for _, table := range tables {
		entries = append(entries, fmt.Sprintf("%s`%s`: a statement now acts on an object that changed after the plan was posted", prefix, table))
	}
	return entries
}

// objectsChangedCause names the tables whose statements now act on objects the
// posted plan did not record, such as a column dropped and added again under
// the same name.
func objectsChangedCause(tables []string) *templates.PausedApplyCauseData {
	entries := make([]string, 0, len(tables))
	for _, table := range tables {
		entries = append(entries, fmt.Sprintf("`%s`", table))
	}
	if len(entries) > planDriftEntryCap {
		remaining := len(entries) - planDriftEntryCap
		entries = append(entries[:planDriftEntryCap:planDriftEntryCap],
			fmt.Sprintf("and %d more %s", remaining, ui.PluralizeLabel("table", "tables", remaining)))
	}
	return &templates.PausedApplyCauseData{
		Heading: "The objects these schema changes act on changed after the plan was posted",
		Entries: entries,
	}
}

// directChangeIdentity is one statement routed to direct execution, keyed by
// where it runs: a sharded plan routes each shard's statement on its own.
type directChangeIdentity struct {
	namespace string
	shard     string
	table     string
	ddl       string
}

// newlyDirectChanges returns the statements the re-plan routes to direct
// execution that disclosedPlan did not, sorted for a stable disclosure. A
// statement that stops being direct is not returned: it now runs through the
// engine, which the comment already overstated rather than hid.
//
// A sharded namespace's own rows summarize its shards, so where a namespace has
// per-shard rows those alone are compared: counting the summary too would name
// one table once for the namespace and again for every shard. DDL is compared
// trimmed, since the stored plan trims each shard's statement and a planner's
// response need not.
func newlyDirectChanges(planResp *apitypes.PlanResponse, disclosedPlan *storage.Plan) []directChangeIdentity {
	disclosedSharded := make(map[string]bool)
	for _, sp := range disclosedPlan.Shards {
		disclosedSharded[normalizePlanNamespace(sp.Namespace)] = true
	}
	disclosed := make(map[directChangeIdentity]struct{})
	for _, tc := range disclosedPlan.FlatDDLChanges() {
		namespace := normalizePlanNamespace(tc.Namespace)
		if tc.DirectExecution() && !disclosedSharded[namespace] {
			disclosed[directChangeIdentity{namespace: namespace, table: tc.Table, ddl: strings.TrimSpace(tc.DDL)}] = struct{}{}
		}
	}
	for _, sp := range disclosedPlan.Shards {
		for _, tc := range sp.Changes {
			if tc.DirectExecution() {
				disclosed[directChangeIdentity{namespace: normalizePlanNamespace(sp.Namespace), shard: sp.Shard, table: tc.Table, ddl: strings.TrimSpace(tc.DDL)}] = struct{}{}
			}
		}
	}

	replanSharded := make(map[string]bool)
	for _, sp := range planResp.Shards {
		if sp != nil {
			replanSharded[normalizePlanNamespace(sp.Namespace)] = true
		}
	}
	var newly []directChangeIdentity
	addIfNew := func(id directChangeIdentity) {
		if _, ok := disclosed[id]; !ok {
			newly = append(newly, id)
		}
	}
	for _, sc := range planResp.Changes {
		namespace := normalizePlanNamespace(sc.Namespace)
		if replanSharded[namespace] {
			continue
		}
		for _, tc := range sc.TableChanges {
			if tc.DirectExecution() {
				addIfNew(directChangeIdentity{namespace: namespace, table: tc.TableName, ddl: strings.TrimSpace(tc.DDL)})
			}
		}
	}
	for _, sp := range planResp.Shards {
		if sp == nil {
			continue
		}
		for _, tc := range sp.Changes {
			if tc.DirectExecution() {
				addIfNew(directChangeIdentity{namespace: normalizePlanNamespace(sp.Namespace), shard: sp.Shard, table: tc.TableName, ddl: strings.TrimSpace(tc.DDL)})
			}
		}
	}
	slices.SortFunc(newly, func(a, b directChangeIdentity) int {
		return cmp.Or(
			cmp.Compare(a.namespace, b.namespace),
			cmp.Compare(a.table, b.table),
			cmp.Compare(a.shard, b.shard),
			cmp.Compare(a.ddl, b.ddl),
		)
	})
	return newly
}

// newlyDirectCause names each table the re-plan newly routes to direct
// execution, once per table with the shards it moved on. How the statements
// run is disclosed in the direct execution section, so the entries only say
// which tables moved.
func newlyDirectCause(newly []directChangeIdentity) *templates.PausedApplyCauseData {
	type tableKey struct{ namespace, table string }
	var order []tableKey
	shards := make(map[tableKey][]string)
	for _, id := range newly {
		key := tableKey{id.namespace, id.table}
		if _, seen := shards[key]; !seen {
			order = append(order, key)
			shards[key] = nil
		}
		if id.shard != "" && !slices.Contains(shards[key], id.shard) {
			shards[key] = append(shards[key], id.shard)
		}
	}
	var entries []string
	for _, key := range order {
		subject := fmt.Sprintf("`%s`", key.table)
		switch names := shards[key]; len(names) {
		case 0:
		case 1:
			subject += fmt.Sprintf(" (shard `%s`)", names[0])
		default:
			subject += " (shards `" + strings.Join(names, "`, `") + "`)"
		}
		entries = append(entries, subject+" now runs as direct execution")
	}
	if len(entries) > planDriftEntryCap {
		remaining := len(entries) - planDriftEntryCap
		entries = append(entries[:planDriftEntryCap:planDriftEntryCap],
			fmt.Sprintf("and %d more %s", remaining, ui.PluralizeLabel("change", "changes", remaining)))
	}
	return &templates.PausedApplyCauseData{
		Heading: "Changes run differently from the plan this apply was started from",
		Entries: entries,
	}
}

// planDriftEntries lists, per table, how the changes now differ from the ones
// the apply was started from. prefix, when set, starts each entry, for example
// with the target the table is on.
func planDriftEntries(now, started map[planDriftChange]map[string]int, prefix string) []string {
	// The namespace distinguishes the same table under two keyspaces, so it is
	// named only when the drift spans more than one — on the single-namespace
	// database it is noise the rest of the comment does not carry either.
	namespaces := make(map[string]struct{})
	for change := range now {
		namespaces[change.namespace] = struct{}{}
	}
	for change := range started {
		namespaces[change.namespace] = struct{}{}
	}
	qualify := len(namespaces) > 1

	changes := slices.SortedFunc(
		maps.Keys(planDriftUnion(now, started)),
		func(a, b planDriftChange) int {
			return cmp.Or(
				cmp.Compare(a.namespace, b.namespace),
				cmp.Compare(a.table, b.table),
				cmp.Compare(a.operation, b.operation),
			)
		})

	var entries []string
	for _, change := range changes {
		phrase, drifted := planDriftPhrase(now[change], started[change])
		if !drifted {
			continue
		}
		subject := fmt.Sprintf("`%s`", change.table)
		if qualify {
			subject = fmt.Sprintf("`%s` in `%s`", change.table, change.namespace)
		}
		entries = append(entries, fmt.Sprintf("%s%s (%s) %s", prefix, subject, change.operation, phrase))
	}
	return entries
}

// planDriftUnion is every table change either plan carries, so one pass over it
// classifies each as added, dropped, or amended rather than two passes finding
// the same change from both ends.
func planDriftUnion(now, started map[planDriftChange]map[string]int) map[planDriftChange]struct{} {
	union := make(map[planDriftChange]struct{}, len(now)+len(started))
	for change := range now {
		union[change] = struct{}{}
	}
	for change := range started {
		union[change] = struct{}{}
	}
	return union
}

// planDriftPhrase says how one table change differs between the two plans, and
// whether it differs at all.
func planDriftPhrase(now, started map[string]int) (string, bool) {
	switch {
	case len(started) == 0:
		return "is new", true
	case len(now) == 0:
		return "is no longer planned", true
	case maps.Equal(now, started):
		return "", false
	default:
		return "now runs a different statement", true
	}
}

// replanMatchesPostedStatements reports whether the re-plan runs the
// statements the posted plan showed. A re-plan narrowed to some shards leaves
// every other shard out of its response, and its apply runs only those shards'
// own changes, so it is compared with the posted plan by those shards alone: a
// change on a shard the apply leaves for later is not drift in this apply. A
// re-plan of every shard is compared change by change.
func replanMatchesPostedStatements(planResp *apitypes.PlanResponse, posted, current *storage.Plan) bool {
	if len(current.NarrowedToShards) == 0 {
		return ddlMatchesStoredPlan(planResp, posted)
	}
	shown, work := narrowedApplyWork(posted, current)
	return api.SameShardChanges(shown.Shards, work.Shards, api.SameStatement)
}

// replanDriftCause names how the re-plan's statements differ from the posted
// plan's, by the same scope replanMatchesPostedStatements compared them on: the
// named shards' own statements for a re-plan narrowed to some shards, and
// every change otherwise.
func replanDriftCause(planResp *apitypes.PlanResponse, posted, current *storage.Plan, changedTables []string) *templates.PausedApplyCauseData {
	if len(current.NarrowedToShards) == 0 {
		return planDriftCause(planResp, posted, changedTables)
	}
	shown, work := narrowedApplyWork(posted, current)
	entries := append(shardStatementEntries(shown, work), changedObjectEntries(changedTables, "")...)
	return &templates.PausedApplyCauseData{
		Heading: planDriftHeading,
		Entries: capPlanDriftEntries(entries),
	}
}

// ddlMatchesStoredPlan reports whether the re-plan describes the same set of
// table changes the operator reviewed in storedPlan. Comparison is
// order-independent (the flattening helpers may emit changes in different order)
// and keyed on the full change identity, not DDL text alone. Any mismatch means
// drift, and the caller downgrades an automatic apply to manual confirmation —
// so this errs toward requiring re-review, never toward silently applying a
// changed plan.
func ddlMatchesStoredPlan(planResp *apitypes.PlanResponse, storedPlan *storage.Plan) bool {
	newChanges := responsePlanIdentities(planResp)
	storedChanges := storedPlanIdentities(storedPlan)

	if len(newChanges) != len(storedChanges) {
		return false
	}

	for identity, count := range newChanges {
		if storedChanges[identity] != count {
			return false
		}
	}
	return true
}

// responsePlanIdentities builds the change-identity multiset from a re-plan
// response. Namespace comes from the SchemaChangeResponse grouping (the
// authoritative source; FlatTables() does not carry it onto each change) and is
// normalized the same way the stored plan is — an empty namespace becomes
// "default" — so the two multisets are keyed identically.
func responsePlanIdentities(planResp *apitypes.PlanResponse) map[planChangeIdentity]int {
	identities := make(map[planChangeIdentity]int)
	for _, sc := range planResp.Changes {
		namespace := normalizePlanNamespace(sc.Namespace)
		for _, tc := range sc.TableChanges {
			identities[planChangeIdentity{
				namespace: namespace,
				table:     tc.TableName,
				operation: strings.ToLower(tc.ChangeType),
				ddl:       tc.DDL,
			}]++
		}
	}
	return identities
}

// storedPlanIdentities builds the change-identity multiset from a stored plan.
// FlatDDLChanges backfills each change's namespace from its map key, which the
// store already normalized (empty → "default"), so it matches the response side.
func storedPlanIdentities(storedPlan *storage.Plan) map[planChangeIdentity]int {
	identities := make(map[planChangeIdentity]int)
	for _, tc := range storedPlan.FlatDDLChanges() {
		identities[planChangeIdentity{
			namespace: normalizePlanNamespace(tc.Namespace),
			table:     tc.Table,
			operation: strings.ToLower(tc.Operation),
			ddl:       tc.DDL,
		}]++
	}
	return identities
}

// normalizePlanNamespace mirrors the store's namespace handling so a plan whose
// proto namespace is empty (persisted as "default") compares equal to the
// re-plan response that still carries the empty grouping namespace.
func normalizePlanNamespace(namespace string) string {
	if namespace == "" {
		return "default"
	}
	return namespace
}

// markAutoApplyCommentRefused edits the comment an automatic apply posted
// before a change gate refused it, so its footer says the apply did not run
// instead of "Applying now". It is best effort: a failed edit leaves
// the refusal comment, which is posted either way, as the correct record. A
// nil comment, the apply-confirm path, has nothing to edit. The edit claims only
// what happened: the lock released only when this refusal released it, and the
// refusal comment below only when it posted.
func (h *Handler) markAutoApplyCommentRefused(
	ctx context.Context, client *ghclient.InstallationClient,
	repo string, pr int, database, dbType, environment string, comment *autoApplyComment,
	lockReleased, refusalPosted bool,
) {
	if comment == nil {
		return
	}
	data := comment.Data
	data.RefusedByChangeGate = true
	data.LockReleased = lockReleased
	data.RefusalPosted = refusalPosted

	editCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	// The post wrapped the body with an empty environment, so the edit does too.
	body := h.renderPRComment(repo, pr, "", templates.RenderPlanComment(data))
	if _, err := client.EditIssueComment(editCtx, repo, comment.ID, body); err != nil {
		h.logger.Error("failed to edit the automatic apply comment after a change gate refused the apply; it still says the apply is running",
			"repo", repo, "pr", pr, "database", database, "database_type", dbType,
			"environment", environment, "comment_id", comment.ID, "error", err)
	}
}

// narrowedLikeConfirmedPlan returns result narrowed the way disclosedPlan, the
// plan an apply-confirm confirms, was narrowed. apply-confirm names no target
// or shard: it confirms the plan its apply posted, so a plan narrowed to one
// rollout member narrows the re-plan and the apply to that same member, and a
// plan narrowed to some shards applies those shards and no others.
func narrowedLikeConfirmedPlan(result CommandResult, disclosedPlan *storage.Plan) CommandResult {
	if disclosedPlan == nil {
		return result
	}
	if result.Target == "" && disclosedPlan.NarrowedTo != "" {
		result.Target = disclosedPlan.NarrowedTo
	}
	if len(result.Shards) == 0 && len(disclosedPlan.NarrowedToShards) > 0 {
		result.Shards = slices.Clone(disclosedPlan.NarrowedToShards)
	}
	return result
}
