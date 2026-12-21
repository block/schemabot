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
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/ui"
	"github.com/block/schemabot/pkg/webhook/action"
	"github.com/block/schemabot/pkg/webhook/templates"
)

// applyCommandCore generates a plan, acquires a lock, and applies automatically
// unless safety rechecks require a manual confirmation. It returns a durability
// disposition for the durable issue_comment driver:
//
//   - retry=true, err!=nil — a transient infrastructure failure (command
//     bootstrap, a GitHub read, or a storage operation) that a durable driver
//     should re-drive; the same window may succeed on a later attempt.
//   - retry=false, err=nil — a terminal outcome that is the command's answer
//     (lock conflict, apply-in-progress, gate blocks, stale-schema rejection,
//     no changes, unsafe changes, deterministic plan rejections,
//     downgrade-to-manual, or a dispatched apply). A schema-request failure is
//     terminal only when handleSchemaRequestError recognizes it as a
//     user-facing rejection; an unexpected failure there (for example a
//     transient GitHub config read) stays retryable.
//   - retry=false, err!=nil — a deterministic failure a re-drive would only
//     reproduce (a GitHub App resolution failure inside the bootstrap): the
//     delivery must not be re-driven, but the command never ran and no PR
//     comment could be posted, so the error is recorded on the delivery as
//     its only triage trail rather than marking it completed.
//
// A gate block is terminal only when the gate evaluated its inputs and
// blocked on the merits. A gate that could not evaluate (for example a
// GitHub or storage read inside the gate failed) returns an error, which
// the core classifies retryable: the gate still fails closed for this
// delivery, but the outcome is not the command's answer.
//
// Retryable failures post their best-effort error comment synchronously.
// Durable attempts stay silent because the driver will retry and post the
// single terminal answer if the retry budget is exhausted.
//
// The parent context scopes the command beyond its own timeout: the
// request path passes context.Background(), while the durable driver
// passes its run context so lease loss or shutdown cancels in-flight work.
//
// The core logs each failure at its site, so the request path can discard
// the result without losing observability.
func (h *Handler) applyCommandCore(parent context.Context, repo string, pr int, environment, databaseName string, installationID int64, requestedBy string, result CommandResult) (bool, error) {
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
			h.logger.Error("apply blocked: cannot resolve GitHub App client for repo",
				"repo", repo, "pr", pr, "database", databaseName, "environment", environment, "error", err)
			return false, fmt.Errorf("apply command bootstrap %s#%d: %w", repo, pr, err)
		}
		h.logger.Error("apply: failed to bootstrap command", "repo", repo, "pr", pr, "database", databaseName, "environment", environment, "error", err)
		return true, fmt.Errorf("apply command bootstrap %s#%d: %w", repo, pr, err)
	}
	defer cancel()

	if h.answerUnregisteredDatabase(repo, pr, installationID, environment, databaseName, result.Tenant, requestedBy, action.Apply, result.SuppressRetryComments) {
		return false, nil
	}

	if blocked, gateErr := h.enforcePRTarget(ctx, client, repo, pr, installationID, action.Apply, environment, requestedBy, false, result.SuppressRetryComments); gateErr != nil {
		return true, gateErr
	} else if blocked {
		return false, nil
	}

	admission, err := h.admitPRSchemaCommand(ctx, client, repo, pr, prPlanDiscoveryKey{})
	if err != nil {
		if isPRSchemaRefusal(err) {
			return false, nil
		}
		if !result.SuppressRetryComments {
			h.postCommandError(repo, pr, installationID, action.Apply, environment, requestedBy, applyAdmissionFailedMessage(err))
		}
		return true, fmt.Errorf("verify PR database limit for %s#%d: %w", repo, pr, err)
	}
	ctx = withPRSchemaAdmission(ctx, admission)

	if handled, err := h.handleNoManagedSchemaChangesForCommand(ctx, client, repo, pr, installationID, action.Apply, environment, databaseName, requestedBy); err != nil {
		h.logger.Error("failed to check whether apply command needs schema change reconciliation", "repo", repo, "pr", pr, "environment", environment, "database", databaseName, "error", err)
		if !result.SuppressRetryComments {
			h.postCommandError(repo, pr, installationID, action.Apply, environment, requestedBy, applyPRChangesCheckFailedMessage(err, environment))
		}
		return true, fmt.Errorf("apply command managed-schema check %s#%d: %w", repo, pr, err)
	} else if handled {
		return false, nil
	}

	ackedEarly := h.acknowledgeCommandEarlyIfOwned(ctx, client, repo, pr, databaseName, result.Tenant, installationID, result.DeliveryID, result.CommentID)

	// Discover config and fetch schema files from PR
	schemaResult, err := h.createManagedSchemaRequestFromPR(ctx, client, repo, pr, environment, databaseName, action.Apply)
	if err != nil {
		if h.silentDiscoveryFailureOnUnscopedFanOut(repo, environment, result.Tenant, err) {
			h.logger.Debug("unscoped fan-out apply resolves to no schema this deployment answers for; staying silent",
				"repo", repo, "pr", pr, "environment", environment, "database", databaseName, "error", err)
			return false, nil
		}
		// Answering the failure is acting on the command: the deployment that
		// posts the answer is the one that acknowledges.
		if !ackedEarly {
			h.acknowledgeCommandActPoint(repo, pr, installationID, result)
		}
		if h.handleSchemaRequestError(repo, pr, installationID, environment, databaseName, requestedBy, action.Apply, err, result.SuppressRetryComments) {
			return false, nil
		}
		return true, fmt.Errorf("apply command schema request %s#%d: %w", repo, pr, err)
	}
	if err := h.attachServerEnvironments(schemaResult, environment); err != nil {
		if h.handleSchemaRequestError(repo, pr, installationID, environment, databaseName, requestedBy, action.Apply, err, result.SuppressRetryComments) {
			return false, nil
		}
		return true, fmt.Errorf("apply command attach server environments %s#%d: %w", repo, pr, err)
	}
	if !ackedEarly {
		h.acknowledgeCommandActPoint(repo, pr, installationID, result)
	}

	if blocked, gateErr := h.enforceOpenPR(ctx, client, repo, pr, installationID, action.Apply, environment, requestedBy, result.SuppressRetryComments); gateErr != nil {
		return true, fmt.Errorf("apply command open-PR gate %s#%d: %w", repo, pr, gateErr)
	} else if blocked {
		return false, nil
	}

	if blocked, gateErr := h.enforcePRCommandActorAuthorization(ctx, client, repo, pr, installationID, requestedBy, schemaResult.Database, schemaResult.Type, environment, action.Apply, result.SuppressRetryComments); gateErr != nil {
		return true, fmt.Errorf("apply command actor authorization gate %s#%d: %w", repo, pr, gateErr)
	} else if blocked {
		return false, nil
	}

	// An earlier attempt at this delivery already pinned a plan and recorded
	// it for apply-confirm. Planning again would pin a second plan over
	// whatever the lock holds now, which may be an operator's unlock or a
	// newer command's pin, so the attempt resumes from what was recorded.
	if result.Delivery != nil && result.Delivery.CommandProgress != nil {
		return h.resumeApplyCommand(ctx, client, repo, pr, installationID, requestedBy, schemaResult, result)
	}

	sharedSchemaPeers, blocked, gateErr := h.enforceSharedSchemaIgnoreLists(ctx, client, repo, pr, installationID, environment, requestedBy, action.Apply, schemaResult, result.SuppressRetryComments)
	if gateErr != nil {
		return true, fmt.Errorf("apply command shared schema ignore_tables check %s#%d: %w", repo, pr, gateErr)
	} else if blocked {
		h.logger.Info("apply refused: ignore_tables disagree with a database sharing the same schema", "repo", repo, "pr", pr, "environment", environment, "database", schemaResult.Database, "requested_by", requestedBy)
		return false, nil
	}

	// Fix checks stuck at "in_progress" from crashed applies after the actor
	// is authorized to run apply for this database.
	if err := h.reconcileStaleChecks(ctx, client, repo, pr); err != nil {
		h.logger.Error("failed to reconcile stale status checks", "repo", repo, "pr", pr, "error", err)
		if !result.SuppressRetryComments {
			h.postCommandError(repo, pr, installationID, action.Apply, environment, requestedBy, "Failed to reconcile stale status checks. Retry, and see server logs if it persists.")
		}
		return true, fmt.Errorf("apply command reconcile stale checks %s#%d: %w", repo, pr, err)
	}

	// Tier 1: review gate (server-owned review policy for this database)
	if blocked, gateErr := h.enforceReviewGate(ctx, client, repo, pr, installationID, schemaResult, environment, requestedBy, action.Apply, result.SuppressRetryComments); gateErr != nil {
		return true, fmt.Errorf("apply command review gate %s#%d: %w", repo, pr, gateErr)
	} else if blocked {
		h.logger.Info("apply blocked by review gate", "repo", repo, "pr", pr, "environment", environment, "requested_by", requestedBy)
		return false, nil
	}

	// Tier 2: PR checks gate — block if non-SchemaBot checks are not passing
	prInfo, err := client.FetchPullRequest(ctx, repo, pr)
	if err != nil {
		h.logger.Error("failed to fetch PR for checks gate", "repo", repo, "pr", pr, "database", schemaResult.Database, "database_type", schemaResult.Type, "environment", environment, "error", err)
		if !result.SuppressRetryComments {
			h.postCommandError(repo, pr, installationID, action.Apply, environment, requestedBy, "Failed to fetch PR info. Retry, and see server logs if it persists.")
		}
		return true, fmt.Errorf("apply command fetch PR for checks gate %s#%d: %w", repo, pr, err)
	}
	if blocked, gateErr := h.enforcePassingChecks(ctx, client, repo, pr, installationID, prInfo.HeadSHA, environment, result.SuppressRetryComments); gateErr != nil {
		return true, fmt.Errorf("apply command checks gate %s#%d: %w", repo, pr, gateErr)
	} else if blocked {
		return false, nil
	}

	database := schemaResult.Database
	dbType := schemaResult.Type
	lockOwner := fmt.Sprintf("%s#%d", repo, pr)

	// Environment ordering enforcement: prior server-configured environments must be clean before applying.
	if blocked, gateErr := h.checkPriorEnvironments(ctx, repo, pr, prInfo.HeadSHA, database, dbType, environment, schemaResult.Environments, installationID, result.SuppressRetryComments,
		templates.ApplyRetry(environment, result.Database, applyCommandOptionsOf(result))); gateErr != nil {
		return true, fmt.Errorf("apply command prior environment gate %s#%d: %w", repo, pr, gateErr)
	} else if blocked {
		h.logger.Info("apply blocked by environment ordering", "repo", repo, "pr", pr, "database", database, "environment", environment)
		return false, nil
	}

	// Check for existing lock
	existingLock, err := h.service.Storage().Locks().Get(ctx, database, dbType)
	if err != nil {
		h.logger.Error("failed to check lock", "repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment, "error", err)
		if !result.SuppressRetryComments {
			h.postCommandError(repo, pr, installationID, action.Apply, environment, requestedBy, applyLockCheckFailedMessage(database))
		}
		return true, fmt.Errorf("apply command check lock %s#%d: %w", repo, pr, err)
	}

	if existingLock != nil {
		if existingLock.Owner != lockOwner {
			// Lock held by a different entity
			h.logger.Info("apply blocked by lock conflict", "repo", repo, "pr", pr, "database", database, "lock_owner", existingLock.Owner)
			h.postComment(repo, pr, installationID, templates.RenderApplyBlockedByOtherPR(templates.ApplyLockConflictData{
				Database:     database,
				DatabaseType: dbType,
				Environment:  environment,
				RequestedBy:  requestedBy,
				LockOwner:    existingLock.Owner,
				LockRepo:     existingLock.Repository,
				LockPR:       existingLock.PullRequest,
				LockCreated:  existingLock.CreatedAt,
				CLIName:      h.cliName(),
				Tenant:       h.deploymentTenant(),
				LockedApply:  h.lockedDatabaseApplyForComment(ctx, repo, pr, environment, existingLock),
			}))
			return false, nil
		}

		// Lock held by this PR — check for active applies
		ask := applyCommandAsk{repo: repo, pr: pr, installationID: installationID, database: database, environment: environment,
			databaseName: databaseName, requestedBy: requestedBy, headSHA: prInfo.HeadSHA}
		if answered, err := h.answerActiveApply(ctx, ask, result); err != nil {
			return true, err
		} else if answered {
			return false, nil
		}

		// A rollback this PR is still waiting to confirm holds the lock. Planning
		// on would replace its pin and leave rollback-confirm nothing to confirm,
		// so the apply is refused until the operator confirms or cancels it.
		if isSamePRRollbackLock(existingLock, lockOwner) {
			rollbackPlan, awaiting, rbErr := h.rollbackAwaitsConfirmation(ctx, existingLock)
			if rbErr != nil {
				h.logger.Error("apply rejected: cannot tell whether the rollback pinned by this PR's lock has run; the lock stays in place",
					"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment,
					"pending_plan_id", existingLock.PendingPlanID, "error", rbErr)
				if !result.SuppressRetryComments {
					h.postCommandError(repo, pr, installationID, action.Apply, environment, requestedBy,
						"SchemaBot could not check this PR's pending rollback. The apply was rejected. Retry the command, and see server logs if it persists.")
				}
				return true, fmt.Errorf("apply command check pending rollback %s#%d: %w", repo, pr, rbErr)
			}
			if awaiting {
				h.logger.Info("apply rejected: lock is pinned to a rollback awaiting confirmation",
					"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment,
					"pending_plan_id", existingLock.PendingPlanID)
				h.postCommandError(repo, pr, installationID, action.Apply, environment, requestedBy,
					pendingRollbackApplyRefusal(database, rollbackPlan))
				return false, nil
			}
			h.logger.Info("rollback pinned by this PR's lock has already run; re-planning under the PR's lock",
				"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment,
				"pending_plan_id", existingLock.PendingPlanID)
		}

		// The PR keeps this lock whatever the command decides (OW-13). The
		// apply pins its own plan on it only once every gate has passed, and a
		// gate that refuses after that puts back the plan the lock carries now.
		// A rollback that has already run leaves nothing to put back.
		result.LockFound = lockToRestore(existingLock)
	}

	// Reject a stale snapshot before planning. A stale branch needs an update
	// no matter what a plan would say, so freshness rejections outrank every
	// plan-derived response — in particular the unsafe-change prompt, which
	// would otherwise coach the user toward `--allow-unsafe` for DDL that only
	// looks destructive because the branch is missing newer base-branch schema
	// changes. The apply has pinned nothing yet, so a rejection leaves this
	// PR's lock as it found it.
	//
	// Use FetchPullRequestNoCache: the cached FetchPullRequest used by
	// discovery would return the discovery-time HeadSHA, masking the race.
	prInfo, prErr := client.FetchPullRequestNoCache(ctx, repo, pr)
	if prErr != nil {
		h.logger.Error("failed to fetch PR for stale-schema check",
			"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment, "error", prErr)
		if !result.SuppressRetryComments {
			h.postCommandError(repo, pr, installationID, action.Apply, environment, requestedBy,
				"SchemaBot could not verify the current PR state. The apply was rejected. Retry the command.")
		}
		return true, fmt.Errorf("apply command fetch PR for stale-schema check %s#%d: %w", repo, pr, prErr)
	}
	if rejected := h.assertSchemaStillCurrent(ctx, repo, pr, installationID, schemaResult, prInfo.HeadSHA, environment, requestedBy, action.Apply); rejected {
		return false, nil
	}
	if rejected, gateErr := h.assertBaseSchemaStillCurrent(ctx, client, repo, pr, installationID, schemaResult, sharedSchemaPeers, prInfo, environment, requestedBy, action.Apply); gateErr != nil {
		return true, fmt.Errorf("apply command base schema freshness gate %s#%d: %w", repo, pr, gateErr)
	} else if rejected {
		return false, nil
	}

	// Generate plan
	planReq := prPlanRequest(repo, pr, environment, schemaResult)
	// The copy disclosure in the comment this plan becomes is what the
	// operator confirms, and the apply re-checks its own re-plan against
	// that consent, so both have to predict the same apply. The command
	// carrying the decision is already parsed here.
	planReq.GroupedExecution = storage.GroupsEngineExecution(schemaResult.Type, result.DeferCutover)
	// A --target apply plans, and then applies, only the rollout member it
	// names; the other targets are neither planned nor ordered against it.
	planReq.Target = result.Target
	// A --shard apply plans every shard but applies only those it names;
	// the plan records them, and apply creation reads them from there.
	planReq.Shards = result.Shards
	planReq.DropHiddenTables = result.DropHiddenTables

	planProto, planResp, planOrder, err := h.executePlanProtoWithTransientRetry(ctx, planReq, repo, pr)
	if isPRSchemaRefusal(err) {
		return false, nil
	}
	if _, refused := errors.AsType[*api.PRSchemaAdmissionError](err); refused {
		return true, err
	}

	if err != nil {
		h.logger.Error("plan execution failed", "repo", repo, "pr", pr, "database", schemaResult.Database, "database_type", schemaResult.Type, "environment", environment, "error", err)
		if isTransientRemotePlanError(err) {
			if !result.SuppressRetryComments {
				h.postCommandError(repo, pr, installationID, action.Apply, environment, requestedBy, remoteUnavailableNotStartedMessage(err, "apply"))
			}
			return true, fmt.Errorf("apply command plan %s#%d: %w", repo, pr, err)
		}
		// The apply plans first, so a plan it cannot produce answers as the
		// plan command would: headed as a plan failure, with every schema
		// file problem listed. Nothing was applied.
		h.postPlanCommandError(repo, pr, installationID, environment, requestedBy, schemaResult.Type, err)
		// Failures other than remote-deployment unavailability are treated
		// as deterministic: the posted error is the command's answer. Some
		// of them are not truly deterministic (planning runs against a live
		// target database, which can be briefly unreachable), so recovery
		// for those is the user re-issuing the command.
		return false, nil
	}

	// No changes (neither table DDL nor a VSchema update) — record the passing
	// check and refresh the aggregate the same as the no-change plan path, so a
	// stale non-success record (e.g. a target reconciled out-of-band) cannot
	// keep the prior-environment gate blocking later environments. Then post a
	// regular plan comment (no lock, no confirm footer). An empty primary plan
	// speaks only for the primary where members hold schemas of their own, so
	// the other members are planned first and their work, if any, answers.
	//
	// The rollout round runs whether or not the primary target has work: it
	// stores the plan each other target runs, bound to this plan, and an apply
	// created from this plan has nothing to run on a target without one. When
	// other targets have work, the apply runs their own plans in the same step,
	// as it runs the primary plan: every gate below reads each target's plan,
	// and the comment the apply posts renders every target's plan.
	rollout, rolloutPreview := h.reviewTimeDrift(ctx, planReq, planProto, planResp, repo, pr)
	rollout.planOrder = planOrder
	if rollout.admissionErr != nil {
		if isPRSchemaRefusal(rollout.admissionErr) {
			return false, nil
		}
		return true, rollout.admissionErr
	}

	if len(result.DropHiddenTables) > 0 && (rollout.hiddenDropHasSchemaWork || rollout.blocks()) {
		if err := h.refreshChecksBeforeHiddenDropApply(ctx, client, repo, pr, schemaResult, environment); err != nil {
			if !result.SuppressRetryComments {
				h.postCommandError(repo, pr, installationID, action.Apply, environment, requestedBy,
					"SchemaBot could not verify the required check before starting this apply. Retry the command.")
			}
			return true, fmt.Errorf("refresh declarative check before hidden-table apply: %w", err)
		}
	}
	if h.hiddenDropApplyRefused(repo, pr, installationID, environment, requestedBy, action.Apply, planResp, rollout) {
		return false, nil
	}
	primaryTargetConverged := !planResp.HasChanges()
	runsMemberWork := rolloutRunsMemberWork(rollout, rolloutPreview)
	switch {
	case runsMemberWork:
		// Record the pending work on the check before anything else can end
		// this apply: the preflight, the plan's own gates, the lock acquire, and
		// the fresh-HEAD gate below all have exits of their own, and the stored
		// check state must not be left reading as a pass from an earlier plan on
		// any of them (MG-12). The apply has pinned nothing yet, so a failure
		// leaves the lock as it found it.
		if recordErr := h.recordPendingRollout(ctx, client, repo, pr, schemaResult, planResp, environment, rollout); recordErr != nil {
			h.logger.Error("apply rejected: could not record the other targets' pending work on the check; published a failing aggregate from the rollout round instead",
				"repo", repo, "pr", pr, "head_sha", schemaResult.HeadSHA, "database", database, "database_type", dbType, "environment", environment,
				"plan_id", planResp.PlanID, "primary_target_converged", primaryTargetConverged, "error", recordErr)
			if !result.SuppressRetryComments {
				h.postCommandError(repo, pr, installationID, action.Apply, environment, requestedBy,
					"SchemaBot could not record the check state for this apply, so nothing was applied. Retry the command, and see server logs if it persists.")
			}
			return true, fmt.Errorf("apply command member-work check record %s#%d: %w", repo, pr, recordErr)
		}
		refusal, refusalErr := h.memberWorkRefusal(ctx, planResp.PlanID, environment, rollout, primaryTargetConverged)
		if refusalErr != nil {
			h.logger.Error("apply rejected: could not verify that the other targets' plans can run from this apply",
				"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment,
				"plan_id", planResp.PlanID, "error", refusalErr)
			if !result.SuppressRetryComments {
				h.postCommandError(repo, pr, installationID, action.Apply, environment, requestedBy,
					msgOtherTargetPlansUnverified)
			}
			return true, fmt.Errorf("apply command member-work preflight %s#%d: %w", repo, pr, refusalErr)
		}
		if refusal.refuses() {
			h.postRolloutRefusal(repo, pr, installationID, schemaResult, planResp, environment, requestedBy, action.Apply, rollout, primaryTargetConverged, memberWorkRefusalMessage(refusal))
			return false, nil
		}
		h.logger.Info("apply: other targets have plans of their own; the apply runs each of them",
			"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment,
			"plan_id", planResp.PlanID, "primary_target_converged", primaryTargetConverged,
			"targets_pending", rollout.work.pending, "targets", rollout.work.members,
			"pending_targets", rollout.work.names)
	case rollout.blocks():
		// A target that diverged or could not be planned has no plan the apply
		// could run for it.
		h.refusePendingRollout(ctx, client, repo, pr, installationID, schemaResult, planResp, environment, requestedBy, action.Apply, rollout, primaryTargetConverged)
		return false, nil
	case primaryTargetConverged && rolloutStillPending(rollout):
		// The primary plan is empty and the pending work cannot be shown on a
		// comment rendering every target's plan, so there is nothing to confirm.
		h.refusePendingRollout(ctx, client, repo, pr, installationID, schemaResult, planResp, environment, requestedBy, action.Apply, rollout, primaryTargetConverged)
		return false, nil
	case !primaryTargetConverged:
		h.logger.Debug("apply: only the primary target's own plan runs",
			"repo", repo, "pr", pr, "database", database, "environment", environment, "plan_id", planResp.PlanID)
	case planNarrowed(planResp):
		// The named target already has the change. Its empty plan says nothing
		// about the other targets, so it records no stored check state.
		h.logger.Info("apply: the target the apply was narrowed to has no changes; posting its plan without updating stored check state",
			"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment,
			"plan_id", planResp.PlanID, "narrowed_to", planResp.NarrowedTo, "narrowed_to_shards", planResp.NarrowedToShards)
		commentData := h.commandPlanCommentData(schemaResult, planResp, nil, environment, requestedBy, result)
		commentData.ScopedDatabase = result.Database
		narrowPlanComment(&commentData, planResp, result.Target)
		h.postComment(repo, pr, installationID, templates.RenderPlanComment(commentData))
		return false, nil
	default:
		commentData := h.commandPlanCommentData(schemaResult, planResp, rolloutPreview, environment, requestedBy, result)
		commentData.ScopedDatabase = result.Database
		commentData.DeploymentDrift = rolloutPreview
		if headSHA, checkErr := h.storePlanCheckRecord(ctx, client, repo, pr, schemaResult, planResp, environment, rollout); errors.Is(checkErr, errPRClosed) {
			h.logger.Info("no-changes check for apply command not stored because the PR is closed; the aggregate check is left alone",
				"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment)
		} else if checkErr != nil {
			h.logger.Error("failed to record no-changes check for apply command",
				"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment, "error", checkErr)
		} else if headSHA != "" {
			h.updateAggregateCheck(ctx, client, repo, pr, headSHA)
		}
		h.postComment(repo, pr, installationID, templates.RenderPlanComment(commentData))
		return false, nil
	}

	// A rollout shape apply creation refuses is refused here, before the lock
	// is taken, so the command holds nothing. It follows the no-change branch
	// above: a rollout already up to date records its passing check and says
	// so, and an apply that confirms convergence stays a no-op.
	if refused := h.unsupportedRolloutShape(database, environment, result); refused != nil {
		h.logger.Info("apply rejected: the multi-target rollout does not run what the command asked for",
			"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment,
			"plan_id", planResp.PlanID, "targets", refused.Targets, "deployments", refused.Deployments, "defer_cutover", result.DeferCutover)
		h.postCommandError(repo, pr, installationID, action.Apply, environment, requestedBy,
			rolloutShapeRefusalMessage(refused, action.Apply, environment, h.deploymentTenant()))
		return false, nil
	}

	// Engine-blocked changes reject the apply before the unsafe gate: no flag
	// lets a refused statement through, so the user must never be coached
	// toward --allow-unsafe for a guaranteed failure. The apply has pinned
	// nothing yet, so the rejection leaves the lock as it found it.
	if planResp.HasBlockedChanges() {
		commentData := h.commandPlanCommentData(schemaResult, planResp, rolloutPreview, environment, requestedBy, result)
		commentData.ScopedDatabase = result.Database
		narrowPlanComment(&commentData, planResp, result.Target)
		h.logger.Info("apply rejected: plan contains engine-blocked changes",
			"repo", repo, "pr", pr, "database", database, "environment", environment)
		h.postComment(repo, pr, installationID, templates.RenderBlockedChangesApplyRejected(commentData))
		return false, nil
	}

	// --defer-cutover only affects engine-driven statements; an apply whose
	// every target runs only direct statements has no cutover to defer, so
	// reject the flag instead of silently ignoring it. The apply has pinned
	// nothing yet, so a plan that cannot be read leaves the command retryable.
	if result.DeferCutover {
		nothingToDefer, deferErr := h.deferCutoverHasNothingToDefer(ctx, planResp, environment, runsMemberWork)
		if deferErr != nil {
			h.logger.Error("apply rejected: could not read every target's plan to tell whether --defer-cutover has a cutover to defer",
				"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment,
				"plan_id", planResp.PlanID, "error", deferErr)
			if !result.SuppressRetryComments {
				h.postCommandError(repo, pr, installationID, action.Apply, environment, requestedBy,
					msgOtherTargetPlansUnverified)
			}
			return true, fmt.Errorf("apply command defer-cutover check %s#%d: %w", repo, pr, deferErr)
		}
		if nothingToDefer {
			h.logger.Info("apply rejected: --defer-cutover on an apply whose every target runs only direct changes",
				"repo", repo, "pr", pr, "database", database, "environment", environment,
				"plan_id", planResp.PlanID, "runs_other_targets", runsMemberWork)
			h.postCommandError(repo, pr, installationID, action.Apply, environment, requestedBy,
				msgDeferCutoverAllDirect)
			return false, nil
		}
		// An apply that would keep more drivers waiting at its cutover than it
		// can have is refused before the operator is asked to confirm it, so
		// the remedy is to re-run this command without the flag. Apply
		// creation checks again, so this only moves the refusal earlier.
		refused, capacityErr := h.service.DeferredCutoverCapacityRefusal(ctx, api.ApplyRequest{
			PlanID:      planResp.PlanID,
			Environment: environment,
			Options:     map[string]string{"defer_cutover": "true"},
			Caller:      formatGitHubCaller(requestedBy, repo, pr),
			Target:      result.Target,
		})
		if capacityErr != nil {
			h.logger.Error("apply rejected: could not check whether the fleet has the drivers --defer-cutover would keep waiting",
				"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment,
				"plan_id", planResp.PlanID, "error", capacityErr)
			if !result.SuppressRetryComments {
				h.postCommandError(repo, pr, installationID, action.Apply, environment, requestedBy,
					msgDeferredCutoverCapacityUnverified)
			}
			return true, fmt.Errorf("apply command deferred cutover capacity check %s#%d: %w", repo, pr, capacityErr)
		}
		if refused != nil {
			h.logger.Info("apply rejected: --defer-cutover would keep more drivers waiting at the cutover than the apply can have",
				"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment,
				"plan_id", planResp.PlanID, "operations", refused.Operations, "drivers", refused.Drivers,
				"live_servers", refused.LiveServers, "max_drivers_per_apply", refused.PerApplyCap)
			h.postCommandError(repo, pr, installationID, action.Apply, environment, requestedBy,
				deferredCutoverCapacityMessage(refused, action.Apply, environment, h.deploymentTenant()))
			return false, nil
		}
	}

	// Block unsafe changes unless --allow-unsafe was specified, on every target
	// the apply runs: one opt-in consents for all of them, as it does for one.
	if blocked := h.blockUnsafeWithoutOptIn(ctx, client, repo, pr, installationID, schemaResult, planResp, environment, requestedBy, result, runsMemberWork, rolloutPreview); blocked {
		return false, nil
	}

	if blocked, gateErr := h.enforcePRTarget(ctx, client, repo, pr, installationID, action.Apply, environment, requestedBy, false, result.SuppressRetryComments); gateErr != nil {
		return true, gateErr
	} else if blocked {
		return false, nil
	}

	if refused, retry, gateErr := h.refuseApplyByChangeGate(ctx, client, gatedApply{
		requester:      api.PullRequestRequester{Login: requestedBy, Repository: repo, PullRequest: pr, Author: prInfo.User},
		installationID: installationID,
		schema:         schemaResult,
		plan:           planResp,
		environment:    environment,
		rollout:        rollout,
		runsMemberWork: runsMemberWork,
		result:         result,
	}); refused {
		return retry, gateErr
	}

	// Acquire lock. PendingPlanID pins the confirmation plan this lock was
	// posted with so apply-confirm can load the exact plan the human reviewed
	// (not whatever happens to be newest in the plans table at confirm time).
	// DisclosedCopies records which copies that plan's comment tells the
	// operator are destroyed, so the apply can later tell a discard they agreed
	// to from one that appeared after they were asked.
	//
	// The acquire is conditional on the lock still being as the apply found it
	// before planning: free, or this PR's with the same pending plan. A rollback
	// or another apply on this PR can pin the lock while this one plans, and the
	// pin it holds must not be replaced by a plan the operator never saw
	// alongside it. Re-pinning this PR's own lock keeps its row, and only that
	// row: a lock an operator released while the apply planned is not
	// re-created.
	observedPendingPlanID := ""
	var observedLockID int64
	if existingLock != nil {
		observedPendingPlanID = existingLock.PendingPlanID
		observedLockID = existingLock.ID
	}
	lock := &storage.Lock{
		ID:              observedLockID,
		DatabaseName:    database,
		DatabaseType:    dbType,
		Owner:           lockOwner,
		Repository:      repo,
		PullRequest:     pr,
		PendingPlanID:   planResp.PlanID,
		DisclosedCopies: rolloutDisclosedCopies(planResp, rollout, runsMemberWork),
	}
	if err := h.service.Storage().Locks().AcquireIfPendingPlanID(ctx, lock, observedPendingPlanID); err != nil {
		if errors.Is(err, storage.ErrLockHeld) {
			// Another owner won the lock between the pre-check above and this
			// acquire: the same answer the pre-check gives, so it is terminal.
			h.logger.Info("apply blocked by lock conflict at acquire",
				"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment, "error", err)
			h.postCommandError(repo, pr, installationID, action.Apply, environment, requestedBy, applyLockHeldAtAcquireMessage(database))
			return false, nil
		}
		if errors.Is(err, storage.ErrLockIntentChanged) {
			// This PR pinned another intent while the apply was planning. The
			// pin stays; a retry sees it and answers for it.
			h.logger.Info("apply rejected: this PR's lock was pinned to another plan while the apply was planning",
				"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment,
				"plan_id", planResp.PlanID)
			h.postComment(repo, pr, installationID, templates.RenderApplyLockIntentChanged(
				applyLockIntentChangedRefusal(action.Apply, database, environment, requestedBy, databaseName, applyCommandOptionsOf(result))))
			return false, nil
		}
		h.logger.Error("failed to acquire lock",
			"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment,
			"plan_id", planResp.PlanID, "error", err)
		if !result.SuppressRetryComments {
			h.postCommandError(repo, pr, installationID, action.Apply, environment, requestedBy, applyLockAcquireFailedMessage(database))
		}
		return true, fmt.Errorf("apply command acquire lock %s#%d: %w", repo, pr, err)
	}
	pin := applyLockPin{repo: repo, pr: pr, database: database, dbType: dbType, environment: environment,
		planID: planResp.PlanID, found: result.LockFound}
	ask := applyCommandAsk{repo: repo, pr: pr, installationID: installationID, database: database, environment: environment,
		databaseName: databaseName, requestedBy: requestedBy, headSHA: prInfo.HeadSHA}
	if answered, err := h.answerApplyStartedWhilePlanning(ctx, pin, ask, result); err != nil {
		return true, err
	} else if answered {
		return false, nil
	}

	// Build plan comment data with lock info. Attributed changes are annotated
	// here so that a downgrade to manual confirmation below discloses them on
	// the comment apply-confirm acts on; the template omits them when the
	// apply proceeds automatically and the unsafe opt-in already solicited
	// consent for every attributed table, where the re-plan choice the
	// disclosure coaches is no longer open.
	commentData := h.commandPlanCommentData(schemaResult, planResp, rolloutPreview, environment, requestedBy, result)
	commentData.ScopedDatabase = result.Database
	narrowPlanComment(&commentData, planResp, result.Target)
	h.annotateAttributedChanges(ctx, client, &commentData, planResp, rolloutPreview, repo, pr, environment)
	commentData.IsLocked = true
	commentData.LockOwner = lockOwner
	commentData.LockAcquired = time.Now().UTC().Format("2006-01-02 15:04:05 UTC")
	// The check above refused --defer-cutover when no target has a cutover to
	// defer, so the apply-confirm the comment suggests keeps the flag.
	commentData.DeferCutover = result.DeferCutover
	commentData.SkipRevert = result.SkipRevert
	commentData.AllowUnsafe = result.AllowUnsafe
	commentData.DeploymentDrift = rolloutPreview

	// Re-evaluate the checks gate against the freshness-checked HEAD before
	// executing. The early gate at the top of applyCommandCore ran against
	// the discovery-time HeadSHA. On the automatic apply path there is no
	// second user action between plan and apply, so a required check that
	// transitioned to failing on the same SHA (e.g. CI re-ran red, or a
	// new required check was added) would otherwise sneak past. A block puts
	// the lock back the way the command found it, so the user can re-run
	// `schemabot apply -e <env>` once the checks recover, without a manual
	// unlock: a lock the command took is released, and a lock the PR already
	// held keeps it (OW-13). Each write is keyed on the (owner, pending plan)
	// intent pinned above, so a lock that has since changed hands or been
	// re-pinned is preserved. A check-status read failure does the same, and
	// the retryable re-drive (or a user retry) re-plans from the top.
	if blocked, gateErr := h.enforcePassingChecks(ctx, client, repo, pr, installationID, prInfo.HeadSHA, environment, result.SuppressRetryComments); gateErr != nil {
		h.restoreApplyLock(ctx, pin, "fresh-HEAD checks gate read failure")
		return true, fmt.Errorf("apply command fresh-HEAD checks gate %s#%d: %w", repo, pr, gateErr)
	} else if blocked {
		h.restoreApplyLock(ctx, pin, "fresh-HEAD checks gate block")
		return false, nil
	}

	// Discarding an unfinished copy destroys work already done on the target —
	// often hours of it — so it never happens in one step. Downgrade to the
	// two-step confirm against the locked comment that discloses what is being
	// thrown away: the operator spends the hours, so the operator decides, and
	// there is no flag that converts an automatic apply into that consent.
	if discarded := rolloutDiscardedCopies(planResp, rollout, runsMemberWork); discarded > 0 {
		h.logger.Info("automatic apply downgraded: applying discards an existing copy",
			"repo", repo, "pr", pr, "database", database, "environment", environment,
			"discarded_copies", discarded)
		// The discard section above names the copies and the remedy, so the
		// footer carries the instruction alone.
		commentData.PendingManualConfirmation = true
		return h.pauseAutomaticApply(ctx, client, repo, pr, installationID, schemaResult, planResp, environment, requestedBy, result, rollout, runsMemberWork,
			commentData, "copy-discard downgrade")
	}

	// Look up the plan we just created for DDL comparison in executeApply.
	// Fail closed: if we can't load the plan, downgrade to manual confirmation
	// rather than skipping the DDL drift check entirely.
	storedPlan, planErr := h.service.Storage().Plans().Get(ctx, planResp.PlanID)
	if planErr != nil || storedPlan == nil {
		h.logger.Info("automatic apply downgraded: could not load plan for DDL comparison",
			"repo", repo, "pr", pr, "planID", planResp.PlanID, "error", planErr)
		commentData.PendingManualConfirmation = true
		commentData.PausedApplyCause = &templates.PausedApplyCauseData{
			Heading: "The plan this apply would be checked against could not be read",
		}
		return h.pauseAutomaticApply(ctx, client, repo, pr, installationID, schemaResult, planResp, environment, requestedBy, result, rollout, runsMemberWork,
			commentData, "plan unreadable for the DDL comparison")
	}

	// The plan the operator agreed to is the one the PR showed, not the one
	// this command just made. When the database changed in between, the apply
	// would run statements nobody was shown, so it waits for apply-confirm
	// against a comment that names what changed. A PR plan that can't be read
	// waits the same way rather than skipping the comparison, and so does a PR
	// plan whose comment began posting but was never recorded as posted.
	shown, shownErr := h.planThisPRShowedBefore(ctx, storedPlan)
	if len(result.DropHiddenTables) > 0 && shownErr == nil {
		changed := true
		if shown != nil && !publicationUnrecorded(shown) {
			changed, shownErr = h.hiddenDropRoundChanged(ctx, shown.PlanIdentifier, storedPlan.PlanIdentifier, environment)
		}
		if changed || shownErr != nil {
			commentData.PendingManualConfirmation = true
			commentData.AllowUnsafe = false
			commentData.PausedApplyCause = &templates.PausedApplyCauseData{
				Heading: "Review this hidden-table drop plan and its target scope",
			}
			return h.pauseAutomaticApply(ctx, client, repo, pr, installationID, schemaResult, planResp, environment, requestedBy, result, rollout, runsMemberWork,
				commentData, "hidden-table drop review required")
		}
	}
	var changedTargets []changedRoundTarget
	var changedTargetsErr error
	if shown != nil && shownErr == nil && !publicationUnrecorded(shown) {
		changedTargets, changedTargetsErr = h.prRoundOtherTargetsChanged(ctx, shown, storedPlan, environment)
	}
	switch {
	case errors.Is(shownErr, errShownPlanCommentUntracked):
		h.logger.Warn("automatic apply downgraded: this PR showed a plan of an earlier head that no tracked plan comment accounts for, so which plan the PR shows is unknown",
			"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment,
			"plan_id", planResp.PlanID, "head_sha", storedPlan.HeadSHA, "error", shownErr)
		commentData.PendingManualConfirmation = true
		commentData.PausedApplyCause = &templates.PausedApplyCauseData{
			Heading: "SchemaBot could not confirm which plan this PR showed last",
		}
		return h.pauseAutomaticApply(ctx, client, repo, pr, installationID, schemaResult, planResp, environment, requestedBy, result, rollout, runsMemberWork,
			commentData, "PR plan comment untracked")
	case shownErr != nil:
		h.logger.Warn("automatic apply downgraded: could not read the plans this PR was shown",
			"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment,
			"plan_id", planResp.PlanID, "head_sha", storedPlan.HeadSHA, "error", shownErr)
		commentData.PendingManualConfirmation = true
		commentData.PausedApplyCause = &templates.PausedApplyCauseData{
			Heading: "The plan this PR showed before this apply could not be read",
		}
		return h.pauseAutomaticApply(ctx, client, repo, pr, installationID, schemaResult, planResp, environment, requestedBy, result, rollout, runsMemberWork,
			commentData, "PR plan read failure")
	case shown != nil && publicationUnrecorded(shown):
		h.logger.Warn("automatic apply downgraded: the last plan comment of this head began posting but was never recorded as posted, so which plan the PR shows is unknown",
			"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment,
			"plan_id", planResp.PlanID, "shown_plan_id", shown.PlanIdentifier, "head_sha", storedPlan.HeadSHA)
		commentData.PendingManualConfirmation = true
		commentData.PausedApplyCause = &templates.PausedApplyCauseData{
			Heading: "SchemaBot could not confirm which plan this PR showed last",
		}
		return h.pauseAutomaticApply(ctx, client, repo, pr, installationID, schemaResult, planResp, environment, requestedBy, result, rollout, runsMemberWork,
			commentData, "PR plan publication unrecorded")
	case changedTargetsErr != nil:
		h.logger.Warn("automatic apply downgraded: could not read the other targets' plans of the plan this PR showed or of this apply",
			"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment,
			"plan_id", planResp.PlanID, "shown_plan_id", shown.PlanIdentifier, "head_sha", storedPlan.HeadSHA, "error", changedTargetsErr)
		commentData.PendingManualConfirmation = true
		commentData.PausedApplyCause = &templates.PausedApplyCauseData{
			Heading: "The other targets' plans this PR showed before this apply could not be read",
		}
		return h.pauseAutomaticApply(ctx, client, repo, pr, installationID, schemaResult, planResp, environment, requestedBy, result, rollout, runsMemberWork,
			commentData, "PR plan read failure")
	case shown != nil && (prPlanChanged(shown, storedPlan) || len(changedTargets) > 0):
		// The apply's --allow-unsafe was given against the plan the PR showed,
		// so it does not consent to an unsafe change that plan did not have:
		// the comment names each one and its apply-confirm asks for the flag
		// again. This is the one pause here that can make the comparison;
		// every other one leaves the flag out (see withholdsUnsafeConsent), as
		// does this one when a target's plans cannot be compared.
		notShown, compareErr := h.roundUnsafeChangesNotShown(ctx, shown, storedPlan, environment)
		h.logger.Info("automatic apply downgraded: the database changed since the plan this PR showed",
			"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment,
			"plan_id", planResp.PlanID, "shown_plan_id", shown.PlanIdentifier, "head_sha", storedPlan.HeadSHA,
			"unsafe_changes_not_shown", len(notShown), "unsafe_comparison_failed", compareErr != nil, "changed_targets", len(changedTargets))
		commentData.PendingManualConfirmation = true
		commentData.PausedApplyCause = planChangedSincePRPlanCause(shown, storedPlan)
		if len(changedTargets) > 0 {
			commentData.PausedApplyCause.Entries = changedRoundTargetEntries(changedTargets, true)
		}
		if compareErr != nil {
			h.logger.Warn("automatic apply leaves --allow-unsafe out of its apply-confirm: could not compare every target's unsafe changes with the plan this PR showed",
				"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment,
				"plan_id", planResp.PlanID, "shown_plan_id", shown.PlanIdentifier, "error", compareErr)
			commentData.UnsafeConsentUnplannedTargets = unsafeConsentUnplannedTargets(compareErr)
		} else {
			commentData.UnsafeConsentComparedWith = templates.UnsafeConsentGivenOnPRPlan
			commentData.UnsafeChangesNotShown = notShown
		}
		return h.pauseAutomaticApply(ctx, client, repo, pr, installationID, schemaResult, planResp, environment, requestedBy, result, rollout, runsMemberWork,
			commentData, "PR plan drift")
	case shown == nil:
		h.logger.Info("automatic apply has no earlier plan of this head to compare against; its own comment discloses the plan",
			"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment,
			"plan_id", planResp.PlanID, "head_sha", storedPlan.HeadSHA)
	}

	// Store the check record before anything runs: the merge gate must block on
	// the pending changes before the target starts changing. A storage failure
	// puts the lock back the way the command found it (keyed on this plan's
	// intent) and stays retryable — the re-drive re-plans from the top, pins
	// the lock again, and stores again —
	// so the apply never dispatches over unknown check state.
	headSHA, checkErr := h.storeApplyCheckRecord(ctx, client, repo, pr, schemaResult, planResp, environment, rollout, runsMemberWork)
	if errors.Is(checkErr, errPRClosed) {
		return h.stopApplyOnClosedPR(ctx, client, repo, pr, installationID, database, dbType, environment, planResp.PlanID, requestedBy, result.SuppressRetryComments)
	}
	if checkErr != nil {
		h.logger.Error("failed to store check state for automatic apply; the merge gate does not reflect the pending changes, so nothing was dispatched and the command stays retryable",
			"repo", repo, "pr", pr, "database", database, "database_type", dbType,
			"environment", environment, "plan_id", planResp.PlanID, "error", checkErr)
		h.restoreApplyLock(ctx, pin, "automatic apply check state store failure")
		if !result.SuppressRetryComments {
			h.postCommandError(repo, pr, installationID, action.Apply, environment, requestedBy,
				"SchemaBot could not record the check state for this apply. Nothing was applied. Retry the command, and see server logs if it persists.")
		}
		return true, fmt.Errorf("apply command check record %s#%d: %w", repo, pr, checkErr)
	}
	if headSHA != "" {
		h.updateAggregateCheck(ctx, client, repo, pr, headSHA)
	}

	// From here the delivery announces and runs the apply. A durable delivery
	// records the plan first, so an attempt that stops before the apply is
	// stored is resumed as a pending confirmation of this plan rather than
	// planned and run again; the check state stored above already blocks merge
	// on it.
	if err := h.recordAutomaticApplyPlan(ctx, pin, result.Delivery); err != nil {
		return true, err
	}

	// This comment is what discloses the other targets' plans an automatic
	// apply runs without a confirmation, so that work dispatches only once it
	// lands. A failed post withdraws the pin and stays retryable, as a pending
	// confirmation whose comment never appeared does; the stored check keeps
	// blocking merge on the pending changes meanwhile.
	// The comment's ID and data ride into executeApply so a change gate that
	// refuses the apply can edit the footer this comment posts, which promises
	// an apply that then never starts.
	// On a durable delivery the post is marked first, under the delivery's
	// lease, so an attempt another driver displaced announces nothing. The
	// mark comes before the plan's own posting record, so a displaced attempt
	// never writes or clears that record under the attempt that holds the
	// delivery.
	var autoComment *autoApplyComment
	shownAttrs := []any{"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment, "plan_id", planResp.PlanID}
	if markErr := h.markAutomaticApplyCommentPosting(ctx, result.Delivery); markErr != nil {
		if isWebhookEventLeaseGone(markErr) {
			h.logger.Warn("automatic apply not announced or run: another driver owns the delivery and asks for apply-confirm instead; the pin stays",
				append(shownAttrs, "error", markErr)...)
			return true, fmt.Errorf("apply command automatic apply comment %s#%d: %w", repo, pr, markErr)
		}
		h.logger.Error("automatic apply not announced or run: could not record on the delivery that its comment was posting; withdrawing the pin",
			append(shownAttrs, "error", markErr)...)
		h.restoreApplyLock(ctx, pin, "automatic apply comment posting mark failure")
		h.clearDeliveryCommandPlan(ctx, result.Delivery, shownAttrs)
		return true, fmt.Errorf("apply command automatic apply comment %s#%d: %w", repo, pr, markErr)
	}
	var commentID int64
	var postErr error
	if runsMemberWork {
		commentID, postErr = h.publishPlans(ctx, []string{planResp.PlanID}, nil, func() (int64, error) {
			return h.postCommentReportingID(repo, pr, installationID, templates.RenderPlanComment(commentData))
		}, shownAttrs...)
	} else {
		commentID, postErr = h.publishPlans(ctx, []string{planResp.PlanID}, nil, func() (int64, error) {
			if id := h.postCommentBestEffortID(repo, pr, installationID, templates.RenderPlanComment(commentData)); id != 0 {
				return id, nil
			}
			return 0, errCommentNotPosted
		}, shownAttrs...)
	}
	switch {
	case postErr != nil && runsMemberWork:
		h.logger.Error("failed to post the comment disclosing the other targets' plans, so nothing was dispatched; withdrawing the pin",
			"repo", repo, "pr", pr, "database", database, "database_type", dbType,
			"environment", environment, "plan_id", planResp.PlanID, "error", postErr)
		h.restoreApplyLock(ctx, pin, "automatic apply disclosure post failure")
		h.clearDeliveryCommandPlan(ctx, result.Delivery, shownAttrs)
		return true, fmt.Errorf("apply command disclosure of the other targets' plans %s#%d: %w", repo, pr, postErr)
	case postErr != nil:
		h.logger.Warn("automatic apply proceeds without its plan comment",
			append(shownAttrs, "error", postErr)...)
	default:
		autoComment = &autoApplyComment{ID: commentID, Data: commentData}
	}

	// The apply runs only once the delivery records that it is handed over,
	// so a re-drive that finds no apply stored against this pin knows the
	// apply never started and asks for apply-confirm instead of running it.
	if err := h.handOverDeliveryToApply(ctx, repo, pr, database, dbType, environment, planResp.PlanID, result.Delivery, commentID); err != nil {
		return true, err
	}

	// Check 2 (DDL drift) happens inside executeApply after re-plan. A run
	// cancelled before the dispatch leaves the answer to the re-drive, which
	// finds no apply stored against the pin and posts the pending
	// confirmation.
	if h.executeApply(ctx, client, repo, pr, schemaResult, sharedSchemaPeers, environment, installationID, requestedBy, result, storedPlan, storedPlan, planResp.PlanID, lock.DisclosedCopies, autoComment) {
		return true, fmt.Errorf("apply command %s#%d database %s environment %s: run cancelled while the apply was dispatched: %w",
			repo, pr, database, environment, context.Cause(parent))
	}
	return false, nil
}

// gatedApply is a planned PR apply on its way to the lock: who asked for it
// and what it would run.
type gatedApply struct {
	requester      api.PullRequestRequester
	installationID int64
	schema         *ghclient.SchemaRequestResult
	plan           *apitypes.PlanResponse
	environment    string
	rollout        reviewDriftOutcome
	runsMemberWork bool
	result         CommandResult
}

// logAttrs are the identifiers of the apply's change gate logs.
func (a gatedApply) logAttrs() []any {
	return []any{"repo", a.requester.Repository, "pr", a.requester.PullRequest, "database", a.schema.Database,
		"database_type", a.schema.Type, "environment", a.environment, "plan_id", a.plan.PlanID}
}

// refuseApplyByChangeGate asks the change gates about an apply before it pins
// its plan on the lock or posts its comment, so a freeze answers the command with its
// refusal alone, as a held lock does, and the PR never reads that the apply is
// running. A refusal is the command's answer, posted as one, so a post GitHub
// may accept on a later attempt is retried. A gate that could not decide stops
// the command too, before its plan is pinned, and leaves it retryable. A lock
// the PR already held stays as it was (OW-13). Either way
// the check state of the plan the apply found is stored first, as it is for an
// apply that pauses, so the merge gate blocks on work the apply did not run
// (MG-12). Any other failure of the check is logged and the apply goes on: the
// gate in ExecuteApply still decides whether the apply is admitted (AZ-10), and
// it refuses a freeze that starts after this check.
func (h *Handler) refuseApplyByChangeGate(ctx context.Context, client *ghclient.InstallationClient, a gatedApply) (refused, retry bool, err error) {
	repo, pr, requestedBy := a.requester.Repository, a.requester.PullRequest, a.requester.Login
	gateErr := h.askApplyChangeGates(ctx, a)
	if gateErr == nil {
		return false, false, nil
	}
	attrs := append(a.logAttrs(), "error", gateErr)
	if storeErr := h.storeGateRefusedApplyCheck(ctx, client, a); storeErr != nil {
		h.logger.Error("apply stopped by a change gate before it pinned its plan on the lock, and its check state could not be stored; nothing ran and the command stays retryable",
			append(a.logAttrs(), "gate_error", gateErr, "error", storeErr)...)
		h.postGatedApplyRetryable(a, h.commandErrorBody(action.Apply, a.environment, requestedBy,
			"SchemaBot could not record the check state for this apply. Nothing was applied. Retry the command, and see server logs if it persists."))
		return true, true, fmt.Errorf("apply command %s#%d change gate refusal: %w", repo, pr, storeErr)
	}
	if _, isRefusal := errors.AsType[*api.ChangeGateRefusedError](gateErr); !isRefusal {
		h.logger.Error("apply stopped before it pinned its plan on the lock: a change gate could not decide; the command stays retryable", attrs...)
		h.postGatedApplyRetryable(a, h.changeGateRefusalBody(action.Apply, a.environment, requestedBy, gateErr))
		return true, true, fmt.Errorf("apply command change gate check %s#%d: %w", repo, pr, gateErr)
	}
	h.logger.Info("apply refused by a change gate before it pinned its plan on the lock", attrs...)
	retry, err = h.postTerminalAnswer(repo, pr, a.installationID, a.result,
		h.changeGateRefusalBody(action.Apply, a.environment, requestedBy, gateErr))
	return true, retry, err
}

// postGatedApplyRetryable posts the answer of an apply stopped before the lock
// that stays retryable. A durable delivery posts nothing, since its re-drive
// answers.
func (h *Handler) postGatedApplyRetryable(a gatedApply, body string) {
	if a.result.SuppressRetryComments {
		h.logger.Debug("retryable apply answer not posted; the durable delivery re-drives the command", a.logAttrs()...)
		return
	}
	h.postCommentBestEffortID(a.requester.Repository, a.requester.PullRequest, a.installationID, body)
}

// askApplyChangeGates returns the change gate answer that stops the apply: a
// refusal, or a gate that could not decide. A failure of the check itself is
// logged and returns nil, since the gate at the dispatch decides.
func (h *Handler) askApplyChangeGates(ctx context.Context, a gatedApply) error {
	repo, pr, requestedBy := a.requester.Repository, a.requester.PullRequest, a.requester.Login
	req := api.ApplyRequest{
		PlanID:      a.plan.PlanID,
		Environment: a.environment,
		Caller:      formatGitHubCaller(requestedBy, repo, pr),
		Target:      a.result.Target,
	}
	if a.result.OverrideGiven {
		req.Override = a.result.Override
	}
	// The requester executeApply records too, so an override request this
	// check records names who asked for it on which PR.
	gateErr := h.service.CheckApplyChangeGates(api.WithPullRequestOverrideRequester(ctx, a.requester), req)
	if gateErr == nil || isChangeGateError(gateErr) {
		return gateErr
	}
	h.logger.Warn("could not ask the change gates before taking the lock; the apply goes on, and its own change gate decides",
		append(a.logAttrs(), "error", gateErr)...)
	return nil
}

// storeGateRefusedApplyCheck stores the check state of the plan an apply a
// change gate stopped found, the record an apply that pauses stores. A PR
// closed by now leaves the aggregate check alone, as close cleanup has run.
func (h *Handler) storeGateRefusedApplyCheck(ctx context.Context, client *ghclient.InstallationClient, a gatedApply) error {
	repo, pr := a.requester.Repository, a.requester.PullRequest
	headSHA, err := h.storeApplyCheckRecord(ctx, client, repo, pr, a.schema, a.plan, a.environment, a.rollout, a.runsMemberWork)
	if errors.Is(err, errPRClosed) {
		h.logger.Info("check state of the apply a change gate stopped not stored because the PR is closed; the aggregate check is left alone", a.logAttrs()...)
		return nil
	}
	if err != nil {
		return fmt.Errorf("store check state of plan %s: %w", a.plan.PlanID, err)
	}
	if headSHA != "" {
		h.updateAggregateCheck(ctx, client, repo, pr, headSHA)
	}
	return nil
}

// stopApplyOnClosedPR answers an apply whose check state store found the PR
// closed. The closed-PR gate passed earlier in the command, so the PR closed
// while the apply was being planned. Nothing has run yet: the lock this plan
// pinned is released, since close cleanup has already run and will not
// release it, and the author gets the same closed-PR answer the gate gives. A
// PR that is open again by the time the answer is read stays retryable.
func (h *Handler) stopApplyOnClosedPR(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, installationID int64, database, dbType, environment, planID, requestedBy string, suppressRetryComments bool) (bool, error) {
	h.logger.Info("apply stopped before anything ran because the PR is closed; its check state is not stored and the lock is released",
		"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment, "plan_id", planID)
	h.releaseApplyLockIfIntentUnchanged(ctx, repo, pr, database, dbType, environment, planID, "PR closed before the apply check state was stored")
	blocked, err := h.enforceOpenPR(ctx, client, repo, pr, installationID, action.Apply, environment, requestedBy, suppressRetryComments)
	if err != nil {
		return true, fmt.Errorf("apply command closed-PR answer %s#%d: %w", repo, pr, err)
	}
	if !blocked {
		h.logger.Warn("PR is open again after the apply found it closed; nothing was applied and the command stays retryable",
			"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment, "plan_id", planID)
		if !suppressRetryComments {
			h.postCommandError(repo, pr, installationID, action.Apply, environment, requestedBy,
				"The pull request was closed and reopened while this apply was being planned. Nothing was applied. Retry the command.")
		}
		return true, fmt.Errorf("apply command %s#%d: PR reopened after its check state store was refused", repo, pr)
	}
	return false, nil
}

// applyConfirmCommandCore verifies lock ownership, re-plans for drift detection,
// executes the apply, and watches progress. It returns a durability disposition
// for the durable issue_comment driver:
//
//   - retry=true, err!=nil — a transient infrastructure failure (command
//     bootstrap, a GitHub read, or a storage operation) that a durable driver
//     should re-drive; the same window may succeed on a later attempt.
//   - retry=false, err=nil — a terminal outcome that is the command's answer
//     (silent fan-out skip, no pending confirmation, gate blocks, lock conflict,
//     a pending confirmation with no loadable plan, a pending confirmation
//     planned for another environment, a prior environment that is no longer
//     clean at confirm time, stale-schema/base/plan rejection, or a hand-off
//     to executeApply, which
//     may itself fail before dispatching). A schema-request failure is terminal
//     only when handleSchemaRequestError recognizes it as a user-facing
//     rejection; an unexpected failure there (for example a transient GitHub
//     config read) stays retryable.
//   - retry=false, err!=nil — a deterministic failure a re-drive would only
//     reproduce (a GitHub App resolution failure inside the bootstrap): the
//     delivery must not be re-driven, but the command never ran and no PR
//     comment could be posted, so the error is recorded on the delivery as
//     its only triage trail rather than marking it completed.
//
// A gate block is terminal only when the gate evaluated its inputs and
// blocked on the merits. A gate that could not evaluate (for example a
// GitHub or storage read inside the gate failed) returns an error, which
// the core classifies retryable: the gate still fails closed for this
// delivery, but the outcome is not the command's answer. In particular a
// base-schema freshness verification failure keeps the pending confirmation
// lock pinned, so a re-drive (or user retry) can still confirm the reviewed
// plan.
//
// Retryable failures post their best-effort error comment synchronously.
// Durable attempts stay silent because the driver will retry and post the
// single terminal answer if the retry budget is exhausted.
//
// The parent context scopes the command beyond its own timeout: the
// request path passes context.Background(), while the durable driver
// passes its run context so lease loss or shutdown cancels in-flight work.
// The hand-off to executeApply is terminal unless executeApply reports that
// the run was cancelled before the apply was dispatched: then it posted no
// failure comment and the core reports retry=true, because the re-drive gives
// the command's answer. A cancel that lands after the apply was stored leaves
// the outcome terminal, so the stored apply is not re-driven.
//
// The core logs each failure at its site, so the request path can discard
// the result without losing observability.
func (h *Handler) applyConfirmCommandCore(parent context.Context, repo string, pr int, environment, databaseName string, installationID int64, requestedBy string, result CommandResult) (bool, error) {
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
			h.logger.Error("apply-confirm blocked: cannot resolve GitHub App client for repo",
				"repo", repo, "pr", pr, "database", databaseName, "environment", environment, "error", err)
			return false, fmt.Errorf("apply-confirm command bootstrap %s#%d: %w", repo, pr, err)
		}
		h.logger.Error("apply-confirm: failed to bootstrap command", "repo", repo, "pr", pr, "database", databaseName, "environment", environment, "error", err)
		return true, fmt.Errorf("apply-confirm command bootstrap %s#%d: %w", repo, pr, err)
	}
	defer cancel()

	if h.answerUnregisteredDatabase(repo, pr, installationID, environment, databaseName, result.Tenant, requestedBy, action.ApplyConfirm, result.SuppressRetryComments) {
		return false, nil
	}

	if blocked, gateErr := h.enforcePRTarget(ctx, client, repo, pr, installationID, action.ApplyConfirm, environment, requestedBy, false, result.SuppressRetryComments); gateErr != nil {
		return true, gateErr
	} else if blocked {
		return false, nil
	}

	admission, err := h.admitPRSchemaCommand(ctx, client, repo, pr, prPlanDiscoveryKey{})
	if err != nil {
		if isPRSchemaRefusal(err) {
			return false, nil
		}
		if !result.SuppressRetryComments {
			h.postCommandError(repo, pr, installationID, action.ApplyConfirm, environment, requestedBy, applyAdmissionFailedMessage(err))
		}
		return true, fmt.Errorf("verify PR database limit for %s#%d: %w", repo, pr, err)
	}
	ctx = withPRSchemaAdmission(ctx, admission)

	if handled, err := h.handleNoManagedSchemaChangesForCommand(ctx, client, repo, pr, installationID, action.ApplyConfirm, environment, databaseName, requestedBy); err != nil {
		h.logger.Error("failed to check whether apply-confirm command needs schema change reconciliation", "repo", repo, "pr", pr, "environment", environment, "database", databaseName, "error", err)
		if !result.SuppressRetryComments {
			h.postCommandError(repo, pr, installationID, action.ApplyConfirm, environment, requestedBy, applyPRChangesCheckFailedMessage(err, environment))
		}
		return true, fmt.Errorf("apply-confirm command managed-schema check %s#%d: %w", repo, pr, err)
	} else if handled {
		return false, nil
	}

	// Discover database config from PR's schemabot.yaml
	schemaResult, err := h.createManagedSchemaRequestFromPR(ctx, client, repo, pr, environment, databaseName, action.ApplyConfirm)
	if err != nil {
		if h.silentDiscoveryFailureOnUnscopedFanOut(repo, environment, result.Tenant, err) {
			h.logger.Debug("unscoped fan-out apply-confirm resolves to no schema this deployment answers for; staying silent",
				"repo", repo, "pr", pr, "environment", environment, "database", databaseName, "error", err)
			return false, nil
		}
		// Answering the failure is acting on the command: the deployment that
		// posts the answer is the one that acknowledges.
		h.acknowledgeCommandActPoint(repo, pr, installationID, result)
		if h.handleSchemaRequestError(repo, pr, installationID, environment, databaseName, requestedBy, action.ApplyConfirm, err, result.SuppressRetryComments) {
			return false, nil
		}
		return true, fmt.Errorf("apply-confirm command schema request %s#%d: %w", repo, pr, err)
	}
	if err := h.attachServerEnvironments(schemaResult, environment); err != nil {
		if h.handleSchemaRequestError(repo, pr, installationID, environment, databaseName, requestedBy, action.ApplyConfirm, err, result.SuppressRetryComments) {
			return false, nil
		}
		return true, fmt.Errorf("apply-confirm command attach server environments %s#%d: %w", repo, pr, err)
	}

	if blocked, gateErr := h.enforceOpenPR(ctx, client, repo, pr, installationID, action.ApplyConfirm, environment, requestedBy, result.SuppressRetryComments); gateErr != nil {
		return true, fmt.Errorf("apply-confirm command open-PR gate %s#%d: %w", repo, pr, gateErr)
	} else if blocked {
		return false, nil
	}

	if blocked, gateErr := h.enforcePRCommandActorAuthorization(ctx, client, repo, pr, installationID, requestedBy, schemaResult.Database, schemaResult.Type, environment, action.ApplyConfirm, result.SuppressRetryComments); gateErr != nil {
		return true, fmt.Errorf("apply-confirm command actor authorization gate %s#%d: %w", repo, pr, gateErr)
	} else if blocked {
		return false, nil
	}

	sharedSchemaPeers, blocked, gateErr := h.enforceSharedSchemaIgnoreLists(ctx, client, repo, pr, installationID, environment, requestedBy, action.ApplyConfirm, schemaResult, result.SuppressRetryComments)
	if gateErr != nil {
		return true, fmt.Errorf("apply-confirm command shared schema ignore_tables check %s#%d: %w", repo, pr, gateErr)
	} else if blocked {
		h.logger.Info("apply-confirm refused: ignore_tables disagree with a database sharing the same schema", "repo", repo, "pr", pr, "environment", environment, "database", schemaResult.Database, "requested_by", requestedBy)
		return false, nil
	}

	// Tier 1: review gate (re-check on confirm to prevent bypass)
	if blocked, gateErr := h.enforceReviewGate(ctx, client, repo, pr, installationID, schemaResult, environment, requestedBy, action.ApplyConfirm, result.SuppressRetryComments); gateErr != nil {
		return true, fmt.Errorf("apply-confirm command review gate %s#%d: %w", repo, pr, gateErr)
	} else if blocked {
		h.logger.Info("apply-confirm blocked by review gate", "repo", repo, "pr", pr, "environment", environment, "requested_by", requestedBy)
		return false, nil
	}

	// Tier 2: PR checks gate — re-check on confirm to prevent bypass.
	//
	// Use FetchPullRequestNoCache here — the whole point of re-checking on
	// confirm is to use the *current* GitHub HEAD. The dedupe-friendly
	// FetchPullRequest would return the cached HeadSHA populated by
	// CreateSchemaRequestFromPR above, making enforcePassingChecks run
	// against a stale HeadSHA if a new commit landed during this delivery.
	confirmPRInfo, err := client.FetchPullRequestNoCache(ctx, repo, pr)
	if err != nil {
		h.logger.Error("failed to fetch PR for checks gate", "repo", repo, "pr", pr, "database", schemaResult.Database, "database_type", schemaResult.Type, "environment", environment, "error", err)
		if !result.SuppressRetryComments {
			h.postCommandError(repo, pr, installationID, action.ApplyConfirm, environment, requestedBy, "Failed to fetch PR info. Retry, and see server logs if it persists.")
		}
		return true, fmt.Errorf("apply-confirm command fetch PR for checks gate %s#%d: %w", repo, pr, err)
	}

	if blocked, gateErr := h.enforcePRTargetSnapshot(ctx, client, repo, pr, installationID, confirmPRInfo, action.ApplyConfirm, environment, requestedBy, false, result.SuppressRetryComments); gateErr != nil {
		return true, gateErr
	} else if blocked {
		return false, nil
	}

	if blocked, gateErr := h.enforcePassingChecks(ctx, client, repo, pr, installationID, confirmPRInfo.HeadSHA, environment, result.SuppressRetryComments); gateErr != nil {
		return true, fmt.Errorf("apply-confirm command checks gate %s#%d: %w", repo, pr, gateErr)
	} else if blocked {
		return false, nil
	}

	database := schemaResult.Database
	dbType := schemaResult.Type
	lockOwner := fmt.Sprintf("%s#%d", repo, pr)

	// Check lock ownership
	existingLock, err := h.service.Storage().Locks().Get(ctx, database, dbType)
	if err != nil {
		h.logger.Error("failed to check lock", "repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment, "error", err)
		if !result.SuppressRetryComments {
			h.postCommandError(repo, pr, installationID, action.ApplyConfirm, environment, requestedBy, applyLockCheckFailedMessage(database))
		}
		return true, fmt.Errorf("apply-confirm command check lock %s#%d: %w", repo, pr, err)
	}
	if existingLock == nil {
		if h.silentOnUnscopedFanOut(repo, result.Tenant) {
			h.logger.Info("unscoped fan-out apply-confirm found no pending confirmation on this deployment; staying silent",
				"repo", repo, "pr", pr, "database", database, "environment", environment)
			return false, nil
		}
		h.logger.Info("apply-confirm rejected: no lock held", "repo", repo, "pr", pr, "database", database, "environment", environment)
		h.postComment(repo, pr, installationID, templates.RenderApplyConfirmNoLock(database, environment))
		return false, nil
	}
	// A same-PR rollback lock uses the same owner string but is confirmed via
	// rollback-confirm, never here. Reject it before the freshness checks so no
	// rejection path below can release it.
	if isSamePRRollbackLock(existingLock, lockOwner) {
		h.logger.Info("apply-confirm rejected: lock belongs to rollback plan", "repo", repo, "pr", pr,
			"database", database, "environment", environment, "pending_plan_id", existingLock.PendingPlanID)
		h.postCommandError(repo, pr, installationID, action.ApplyConfirm, environment, requestedBy,
			"This lock belongs to a rollback plan. Use `schemabot rollback-confirm` to execute it, or `schemabot unlock` to cancel it.")
		return false, nil
	}

	// Freshness rejections outrank the lock-conflict comment: a stale branch
	// needs a rebase no matter who holds the lock. A rejection leaves the lock
	// and its pending confirmation as they are (OW-13): confirming a stale
	// plan again is rejected again, and the next apply pins a fresh plan.
	if rejected := h.assertSchemaStillCurrent(ctx, repo, pr, installationID, schemaResult, confirmPRInfo.HeadSHA, environment, requestedBy, action.ApplyConfirm); rejected {
		return false, nil
	}
	// A verification failure keeps the pending confirmation pinned: the plan
	// is not known stale, and confirming again (or a durable re-drive)
	// requires the lock, so releasing it would turn a transient GitHub read
	// failure into a lost confirmation.
	if rejected, gateErr := h.assertBaseSchemaStillCurrent(ctx, client, repo, pr, installationID, schemaResult, sharedSchemaPeers, confirmPRInfo, environment, requestedBy, action.ApplyConfirm); gateErr != nil {
		return true, fmt.Errorf("apply-confirm command base schema freshness gate %s#%d: %w", repo, pr, gateErr)
	} else if rejected {
		return false, nil
	}

	if existingLock.Owner != lockOwner {
		h.logger.Info("apply-confirm blocked by lock conflict", "repo", repo, "pr", pr, "database", database, "lock_owner", existingLock.Owner)
		h.postComment(repo, pr, installationID, templates.RenderApplyBlockedByOtherPR(templates.ApplyLockConflictData{
			Database:     database,
			DatabaseType: dbType,
			Environment:  environment,
			RequestedBy:  requestedBy,
			LockOwner:    existingLock.Owner,
			LockRepo:     existingLock.Repository,
			LockPR:       existingLock.PullRequest,
			LockCreated:  existingLock.CreatedAt,
			CLIName:      h.cliName(),
			Tenant:       h.deploymentTenant(),
			LockedApply:  h.lockedDatabaseApplyForComment(ctx, repo, pr, environment, existingLock),
		}))
		return false, nil
	}
	h.acknowledgeCommandActPoint(repo, pr, installationID, result)

	// Cross-delivery freshness check: reject if the confirmation plan (the one
	// the user reviewed) was rendered against a commit that is no longer the
	// PR HEAD. This closes the window that assertSchemaStillCurrent cannot
	// see — HEAD advancing between the plan being posted and the user clicking
	// apply-confirm. We compare against the *stored plan's* SHA, not the
	// confirm-time discovery SHA, because at this point both ends of a
	// confirm-time-discovery-vs-fresh-HEAD comparison would see the new SHA.
	//
	// We load the plan by lock.PendingPlanID — the plan_identifier this lock
	// was acquired with — instead of "newest plan for repo+pr+env+database".
	// The newest-plan lookup is unsafe because plain `schemabot plan` results
	// land in the same plans table and can supersede the confirmation plan a
	// reviewer is about to confirm.
	//
	// The rejection release is keyed on the (owner, pending plan) intent
	// observed above, so a lock that has since changed hands or been re-pinned
	// by a newer plan is preserved.
	storedPlan, planLoadErr := h.confirmationPlanForLock(ctx, existingLock)
	if planLoadErr != nil {
		h.logger.Error("failed to load confirmation plan for cross-delivery freshness check",
			"repo", repo, "pr", pr, "database", database, "database_type", dbType, "environment", environment,
			"pending_plan_id", existingLock.PendingPlanID, "error", planLoadErr)
		if !result.SuppressRetryComments {
			h.postCommandError(repo, pr, installationID, action.ApplyConfirm, environment, requestedBy, applyConfirmPlanLoadFailedMessage(database))
		}
		return true, fmt.Errorf("apply-confirm command load confirmation plan %s#%d: %w", repo, pr, planLoadErr)
	}
	if storedPlan == nil {
		h.logger.Warn("apply-confirm rejected: pending confirmation has no loadable plan",
			"repo", repo, "pr", pr, "database", database, "database_type", dbType,
			"environment", environment, "pending_plan_id", existingLock.PendingPlanID, "requested_by", requestedBy)
		h.postComment(repo, pr, installationID, templates.RenderConfirmationPlanUnavailable(templates.ConfirmationRefusalData{
			RequestedBy:          requestedBy,
			Database:             databaseName,
			RequestedEnvironment: environment,
			Options:              applyCommandOptionsOf(result),
		}))
		return false, nil
	}
	// The pending confirmation authorizes the environment it was planned for
	// and nothing else: confirming it into another environment would dispatch
	// there with no plan comment, no disclosure, and no ordering gate for that
	// environment. The lock is kept, so the operator can still confirm the
	// environment the plan was made for.
	if confirmationPlanTargetsOtherEnvironment(storedPlan, environment) {
		h.logger.Warn("apply-confirm rejected: pending confirmation was planned for another environment",
			"repo", repo, "pr", pr, "database", database, "database_type", dbType,
			"environment", environment, "plan_environment", storedPlan.Environment,
			"pending_plan_id", existingLock.PendingPlanID, "requested_by", requestedBy)
		h.postComment(repo, pr, installationID, templates.RenderConfirmationPlanForOtherEnvironment(templates.ConfirmationRefusalData{
			RequestedBy:          requestedBy,
			Database:             databaseName,
			PlanEnvironment:      storedPlan.Environment,
			RequestedEnvironment: environment,
			Options:              applyCommandOptionsOf(result),
		}))
		return false, nil
	}
	// Environment mismatch wins over stale-plan rejection because this outcome
	// preserves the reviewed intent.
	if rejected := h.assertPlanStillCurrent(ctx, repo, pr, installationID, storedPlan, confirmPRInfo.HeadSHA, environment, requestedBy); rejected {
		return false, nil
	}

	// Re-check environment ordering at confirm time, as the review and checks
	// gates are: a prior environment can stop being clean between the plan and
	// its confirmation without the PR HEAD moving. A block keeps the pending
	// confirmation pinned, since the plan itself is not known to be wrong.
	if blocked, gateErr := h.checkPriorEnvironments(ctx, repo, pr, confirmPRInfo.HeadSHA, database, dbType, environment, schemaResult.Environments, installationID, result.SuppressRetryComments,
		templates.ApplyConfirmRetry(environment, result.Database, applyCommandOptionsOf(result))); gateErr != nil {
		return true, fmt.Errorf("apply-confirm command prior environment gate %s#%d: %w", repo, pr, gateErr)
	} else if blocked {
		h.logger.Info("apply-confirm blocked by environment ordering", "repo", repo, "pr", pr, "database", database, "environment", environment)
		return false, nil
	}

	disclosedCopies := disclosureDescribesThisApply(existingLock, storedPlan, environment)
	// A gate inside the apply that refuses keeps the lock pinned to the plan
	// the operator confirmed, so confirming again runs it (OW-13).
	result.LockFound = existingLock

	if h.executeApply(ctx, client, repo, pr, schemaResult, sharedSchemaPeers, environment, installationID, requestedBy, result, nil, storedPlan, existingLock.PendingPlanID, disclosedCopies, nil) {
		return true, fmt.Errorf("apply-confirm command %s#%d database %s environment %s: run cancelled while the apply was dispatched: %w",
			repo, pr, database, environment, context.Cause(parent))
	}
	return false, nil
}

// disclosureDescribesThisApply returns the consent recorded on the pending
// confirmation when it was earned for the apply about to run, and none when it
// was not. The lock carries no environment dimension, so a disclosure the
// operator was shown confirming one environment must not disarm the copy gate
// in another: the pinned plan names the environment they actually saw. A
// missing plan never counts as consent, though apply-confirm rejects that state
// before reaching this helper.
func disclosureDescribesThisApply(lock *storage.Lock, plan *storage.Plan, environment string) []storage.DisclosedCopy {
	if plan == nil || plan.Environment != environment {
		return nil
	}
	return lock.DisclosedCopies
}

// isSamePRRollbackLock reports whether this PR holds the lock for a rollback
// plan. A rollback lock carries the same owner string as the PR's apply lock,
// so only its pending plan tells the two intents apart; the apply commands must
// never confirm, replace, or release it as if it were their own.
func isSamePRRollbackLock(lock *storage.Lock, lockOwner string) bool {
	return lock.Owner == lockOwner && strings.HasPrefix(lock.PendingPlanID, rollbackPendingPlanPrefix)
}

// rollbackAwaitsConfirmation reports whether the rollback plan a same-PR
// rollback lock pins has not run yet, returning the plan when it loads. Only an
// apply created from that plan proves the rollback ran, after which the lock is
// stale and a new apply may take it over. A pin whose plan cannot be found
// proves nothing, so it counts as still awaiting confirmation and the lock
// stays until an operator confirms or unlocks it.
func (h *Handler) rollbackAwaitsConfirmation(ctx context.Context, lock *storage.Lock) (*storage.Plan, bool, error) {
	planID, ok := rollbackPlanIDFromLock(lock)
	if !ok {
		h.logger.Warn("rollback lock pins no plan identifier; treating the rollback as awaiting confirmation",
			"database", lock.DatabaseName, "database_type", lock.DatabaseType,
			"lock_owner", lock.Owner, "pending_plan_id", lock.PendingPlanID)
		return nil, true, nil
	}
	plan, err := h.service.Storage().Plans().Get(ctx, planID)
	if err != nil {
		return nil, false, fmt.Errorf("load rollback plan %s pinned by lock %s/%s: %w", planID, lock.DatabaseName, lock.DatabaseType, err)
	}
	if plan == nil {
		h.logger.Warn("rollback lock pins a plan that no longer exists; treating the rollback as awaiting confirmation",
			"database", lock.DatabaseName, "database_type", lock.DatabaseType,
			"lock_owner", lock.Owner, "pending_plan_id", lock.PendingPlanID)
		return nil, true, nil
	}
	apply, err := h.service.Storage().Applies().GetByPlan(ctx, plan.ID)
	if err != nil {
		return nil, false, fmt.Errorf("load apply for rollback plan %s pinned by lock %s/%s: %w", planID, lock.DatabaseName, lock.DatabaseType, err)
	}
	return plan, apply == nil, nil
}

// pendingRollbackApplyRefusal tells the operator why a same-PR apply was
// refused while a rollback awaits confirmation, and how to settle the rollback
// first. The rollback's environment is named when its plan loaded.
func pendingRollbackApplyRefusal(database string, rollbackPlan *storage.Plan) string {
	if rollbackPlan == nil {
		return fmt.Sprintf("The lock this PR holds on %s belongs to a rollback plan that is unavailable, and a new apply would discard it. "+
			"Use `schemabot unlock` to cancel it, then retry the apply.", ui.CodeSpan(database))
	}
	confirm := "schemabot rollback-confirm"
	if rollbackPlan.Environment != "" {
		confirm += " -e " + rollbackPlan.Environment
	}
	return fmt.Sprintf("The lock this PR holds on %s belongs to a rollback plan that has not been confirmed, and a new apply would discard it. "+
		"Use %s to execute the rollback, or `schemabot unlock` to cancel it, then retry the apply.", ui.CodeSpan(database), ui.CodeSpan(confirm))
}

// applyLockIntentChangedRefusal tells the operator that another command pinned
// or released the lock while this apply was checking or planning against it,
// with the apply to re-run, scoped and optioned as the operator sent it.
func applyLockIntentChangedRefusal(commandName, database, environment, requestedBy, scopedDatabase string, opts templates.ApplyCommandOptions) templates.ApplyLockIntentChangedData {
	return templates.ApplyLockIntentChangedData{
		CommandName:       commandName,
		Database:          database,
		Environment:       environment,
		RequestedBy:       requestedBy,
		ApplyAgainCommand: templates.ApplyCommand(environment, scopedDatabase, opts),
		ApplyAgainConsent: templates.UnsafeReconsent(opts),
	}
}

// applyCommandOptionsOf carries the target and option flags the operator typed
// on a rejected apply or apply-confirm into the recovery command the rejection
// recommends. Both commands read their options from the comment that carries
// them alone, so a hint that dropped them would run with defaults the operator
// did not choose.
func applyCommandOptionsOf(result CommandResult) templates.ApplyCommandOptions {
	return templates.ApplyCommandOptions{
		Target:           result.Target,
		Shards:           result.Shards,
		Tenant:           result.Tenant,
		AllowUnsafe:      result.AllowUnsafe,
		DeferCutover:     result.DeferCutover,
		SkipRevert:       result.SkipRevert,
		Override:         result.OverrideGiven,
		DropHiddenTables: result.DropHiddenTables,
	}
}

// unlockRejectionError marks a deterministic unlock rejection: the message is
// the command's answer, which the same input will always reproduce, so a
// durable driver must not re-drive it. It renders the wrapped error verbatim
// so the marker never leaks into a PR comment.
type unlockRejectionError struct{ err error }

func (e *unlockRejectionError) Error() string { return e.err.Error() }
func (e *unlockRejectionError) Unwrap() error { return e.err }

func unlockRejection(err error) error { return &unlockRejectionError{err: err} }

// unlockRefusalError is a deterministic unlock rejection whose words SchemaBot
// wrote for the person who ran the command, so a PR comment shows them as they
// stand. cause, when set, is the error the refusal was built from; it appears
// in Error for the server log and never in the PR comment.
type unlockRefusalError struct {
	message string
	cause   error
}

func (e *unlockRefusalError) Error() string {
	if e.cause == nil {
		return e.message
	}
	return e.message + ": " + e.cause.Error()
}

func (e *unlockRefusalError) Unwrap() error { return e.cause }

// unlockRefusal is unlockRejection for a refusal SchemaBot words itself.
func unlockRefusal(message string, cause error) error {
	return unlockRejection(&unlockRefusalError{message: message, cause: cause})
}

func isUnlockRejection(err error) bool {
	var rejection *unlockRejectionError
	return errors.As(err, &rejection)
}

// unlockCommandCore finds all locks held by this PR and releases them. With
// `--force`, it can also release a CLI-owned lock for the database inferred
// from this PR's SchemaBot config; `-d <database>` disambiguates multi-database
// PRs. This lets a PR author clear a stale local-session lock from the PR
// workflow that it is blocking. It returns a durability disposition for the
// durable issue_comment driver:
//
//   - retry=true, err!=nil — a transient infrastructure failure (a GitHub
//     read during database inference, a storage lock lookup, the active-apply
//     verification, or a lock release) that a durable driver should re-drive.
//     Released locks drop out of the lookup, so a re-drive retries only the
//     locks that remain.
//   - retry=false, err=nil — a terminal outcome that is the command's answer
//     (a completed release, a deterministic inference or lookup rejection, no
//     locks found, an authorization block on the merits, an active apply
//     still protecting the lock, or a command that predates every lock it
//     matched).
//   - retry=false, err!=nil — a deterministic failure a re-drive would only
//     reproduce (a GitHub App resolution failure during database inference or
//     the authorization client): the delivery must not be re-driven, but no
//     PR comment could be posted without a client, so the error is recorded
//     on the delivery as its only triage trail rather than marking it
//     completed.
//
// issuedAt bounds the release targets: a lock acquired after issuedAt is
// never released. On the durable path issuedAt is the delivery's received-at,
// so a re-drive minutes later still releases only the locks the command
// covered when it arrived — not a lock acquired since, which may be
// protecting a fresh apply awaiting confirmation or another session's work.
// A same-owner acquire that refreshes a still-held row for a new pending plan
// counts as an acquisition too: a row updated after issuedAt is skipped, and
// release is pinned to the row and pending plan that were looked up, so a
// refresh landing after the lookup also leaves the lock held.
// The bound is per delivery receipt, not per original comment: a GitHub
// Redeliver reopens the stored delivery with a fresh received-at, so a
// redelivered command may release locks acquired after the original comment,
// as long as they predate the redelivery. That is deliberate — Redeliver is
// an operator action to re-run the command now, and the authorization and
// active-apply gates re-evaluate against current state. The request
// path passes time.Now().
//
// A terminal rejection is a per-delivery decision: it is deterministic for
// the PR head this delivery read, and a later push can change the answer.
// The recovery path is a fresh comment after the push — never a re-drive of
// the superseded delivery.
//
// A gate block is terminal only when the gate evaluated its inputs and
// blocked on the merits. A gate that could not evaluate (for example a
// GitHub or storage read inside the gate failed) returns an error, which
// the core classifies retryable: the gate still fails closed for this
// delivery, but the outcome is not the command's answer.
//
// Retryable failures post their best-effort error comment synchronously.
// Durable attempts stay silent because the driver will retry and post the
// single terminal answer if the retry budget is exhausted.
//
// The parent context scopes the command beyond its own timeout: the
// request path passes context.Background(), while the durable driver
// passes its run context so lease loss or shutdown cancels in-flight work.
//
// Every failure is logged where it is classified — by the core at its own
// exits, and by the authorization gates for gate outcomes — so the request
// path can discard the result without losing observability.
func (h *Handler) unlockCommandCore(parent context.Context, issuedAt time.Time, repo string, pr int, installationID int64, requestedBy string, result CommandResult) (bool, error) {
	ctx, cancel := h.commandContext(parent, 30*time.Second)
	defer cancel()
	if result.Force && result.Database == "" {
		database, err := h.inferUnlockDatabase(ctx, repo, pr, installationID)
		if err != nil {
			h.logger.Error("failed to infer database for force unlock", "repo", repo, "pr", pr, "error", err)
			if isUnlockRejection(err) {
				h.postCommandError(repo, pr, installationID, action.Unlock, "", requestedBy, "Failed to infer database for force unlock: "+userFacingError(err))
				return false, nil
			}
			// A GitHub App resolution failure is deterministic per deployment
			// config, so a re-drive reproduces it; recovery is an operator
			// fixing the App mapping and the user re-issuing the command. No
			// PR comment could be posted without a client, so the error is
			// returned (with retry=false) to record the failure on the
			// delivery instead of marking it completed.
			if errors.Is(err, errGitHubAppResolution) {
				return false, fmt.Errorf("unlock command infer database %s#%d: %w", repo, pr, err)
			}
			if !result.SuppressRetryComments {
				h.postCommandError(repo, pr, installationID, action.Unlock, "", requestedBy, unlockInferenceFailedMessage)
			}
			return true, fmt.Errorf("unlock command infer database %s#%d: %w", repo, pr, err)
		}
		result.Database = database
	}

	locks, err := h.locksForUnlock(ctx, repo, pr, result)
	if err != nil {
		h.logger.Error("failed to look up unlock targets", "repo", repo, "pr", pr, "database", result.Database, "force", result.Force, "error", err)
		if isUnlockRejection(err) {
			h.postCommandError(repo, pr, installationID, action.Unlock, "", requestedBy, "Failed to look up locks: "+userFacingError(err))
			return false, nil
		}
		if !result.SuppressRetryComments {
			h.postCommandError(repo, pr, installationID, action.Unlock, "", requestedBy, unlockLookupFailedMessage(result.Database))
		}
		return true, fmt.Errorf("unlock command lock lookup %s#%d: %w", repo, pr, err)
	}

	// Release only locks that existed when the command was received. A lock
	// acquired afterwards was never covered by the command's intent and may be
	// protecting newer work — a fresh apply awaiting confirmation, or another
	// session's CLI lock on a force unlock. The release below is pinned to the
	// row, owner, and pending plan this lookup read, which guards everything
	// that changes after the lookup; this timestamp bound is the only guard
	// for the window between receipt and the lookup. A lock its owner acquired
	// again for a new pending plan in that window was read here with the new
	// plan, so the pin alone would release it: only its UpdatedAt tells it
	// apart. A liveness touch advances UpdatedAt too and costs such a lock a
	// stale-command answer rather than a release, the direction that fails
	// safe. The comparison spans two clocks (the lock timestamps are the
	// storage DB's clock, issuedAt the webhook pod's). Storage running ahead
	// skips a lock that did predate the command, which again only costs a
	// stale-command answer; storage running behind narrows the bound by the
	// skew, so a lock acquired within it after receipt but before the lookup
	// is released as if it predated the command. The bound is as good as the
	// clock alignment between the two hosts, never better.
	fresh := make([]*storage.Lock, 0, len(locks))
	var skippedNewer int
	receiptSecond := issuedAt.Truncate(time.Second)
	for _, lock := range locks {
		if !lock.CreatedAt.Before(receiptSecond) || !lock.UpdatedAt.Before(receiptSecond) {
			skippedNewer++
			h.logger.Warn("unlock will not release a lock acquired after the command was received",
				"repo", repo, "pr", pr, "database", lock.DatabaseName, "database_type", lock.DatabaseType,
				"owner", lock.Owner, "lock_created_at", lock.CreatedAt, "lock_updated_at", lock.UpdatedAt,
				"command_received_at", issuedAt)
			continue
		}
		fresh = append(fresh, lock)
	}
	locks = fresh
	if len(locks) == 0 && skippedNewer > 0 {
		h.logger.Info("unlock released nothing because every matched lock postdates the command", "repo", repo, "pr", pr)
		h.postCommandError(repo, pr, installationID, action.Unlock, "", requestedBy, unlockStaleCommandMessage)
		return false, nil
	}

	if len(locks) == 0 {
		// On an unscoped fan-out every deployment runs the same lookup, but only
		// the one holding a lock has anything to release. One with no locks stays
		// silent so only the owning deployment answers.
		if h.silentOnUnscopedFanOut(repo, result.Tenant) {
			h.logger.Info("unscoped fan-out unlock found no locks on this deployment; staying silent so the owning deployment responds",
				"repo", repo, "pr", pr)
			return false, nil
		}
		h.logger.Info("unlock: no locks found", "repo", repo, "pr", pr)
		h.postComment(repo, pr, installationID, templates.RenderNoLocksFound())
		return false, nil
	}
	h.acknowledgeCommandActPoint(repo, pr, installationID, result)

	// Unlock mutates lock state for every matched database, including
	// force-releasing CLI-owned locks, so the actor must be an authorized
	// admin/operator for each affected database before any lock is released.
	// Locks are not environment-scoped, so authorization is enforced per
	// database without an environment.
	client, err := h.actorAuthorizationClient(repo, pr, installationID, requestedBy, locks[0].DatabaseName, "", action.Unlock, result.SuppressRetryComments)
	if err != nil {
		// The gate has already logged the client-creation failure and posted
		// its best-effort authorization-unavailable comment, unless a durable
		// attempt withheld it for the driver's terminal answer; it fails
		// closed for this delivery. A GitHub App resolution failure is deterministic
		// per deployment config, so a re-drive reproduces it and the error is
		// recorded on the delivery instead; any other cause (an installation
		// token fetch, for example) may clear on a later attempt.
		if errors.Is(err, errGitHubAppResolution) {
			return false, fmt.Errorf("unlock command actor authorization client %s#%d: %w", repo, pr, err)
		}
		return true, fmt.Errorf("unlock command actor authorization client %s#%d: %w", repo, pr, err)
	}
	for _, lock := range locks {
		blocked, authErr := h.enforcePRCommandActorAuthorization(ctx, client, repo, pr, installationID, requestedBy, lock.DatabaseName, lock.DatabaseType, "", action.Unlock, result.SuppressRetryComments)
		if authErr != nil {
			return true, fmt.Errorf("unlock command actor authorization gate %s#%d database %s: %w", repo, pr, lock.DatabaseName, authErr)
		}
		if blocked {
			return false, nil
		}
	}

	// Check for active applies on any locked database. Even force-unlock should
	// not break a lock while SchemaBot still has a non-terminal apply recorded
	// for the same database/type. When apply state cannot be read, the unlock
	// fails closed: storage uncertainty must never release a lock that could be
	// protecting an in-flight apply.
	for _, lock := range locks {
		running, err := h.runningApplyOnLockedDatabase(ctx, lock)
		if err != nil {
			h.logger.Error("unlock refused: cannot verify active applies, no locks will be released",
				"repo", repo, "pr", pr, "database", lock.DatabaseName, "database_type", lock.DatabaseType, "error", err)
			if !result.SuppressRetryComments {
				h.postCommandError(repo, pr, installationID, action.Unlock, "", requestedBy,
					"Failed to verify active applies for database "+ui.CodeSpan(lock.DatabaseName)+". No locks were released. Retry the command.")
			}
			return true, fmt.Errorf("unlock command verify active applies %s#%d database %s: %w", repo, pr, lock.DatabaseName, err)
		}
		if running != nil {
			h.postComment(repo, pr, installationID, templates.RenderCannotUnlock(
				lock.DatabaseName, running.Environment, running.ApplyIdentifier, running.State))
			return false, nil
		}
	}

	// Release all locks. Every release, force or not, deletes only the lock row
	// this command looked up and vetted above: the ownership, issued-at, and
	// authorization decisions were all made against that row, so a lock
	// released and acquired again while they ran (for example another PR's
	// pending-confirmation apply lock) is a different row and stays held, as
	// does the same row acquired again for a new plan. The active-apply check
	// above reads applies before the release, so an apply that records this
	// lock row and becomes durable after that read would leave the row
	// unchanged. The release therefore re-checks under the row's lock and
	// keeps the lock while any apply recording it has not settled, a stopped
	// apply included, and the command answers with the apply holding it.
	// A failed release is logged and the loop continues so one failure does
	// not strand the remaining locks; the collected errors make the delivery
	// retryable, and a re-drive only sees the locks that are still held.
	var releaseErrs []error
	var released, alreadyGone, reacquired, inUse int
	// A kept lock's answer waits until the pass is known not to retry: a
	// retried delivery sees the kept lock again and would answer it again.
	var inUseAnswers []string
	for _, lock := range locks {
		err := h.service.Storage().Locks().ReleaseByIDIfUnused(ctx, lock.ID, lock.DatabaseName, lock.DatabaseType, lock.Owner, lock.PendingPlanID)
		var inUseErr *storage.LockInUseError
		if errors.As(err, &inUseErr) {
			// An apply recording this lock row has not settled, so the lock
			// still protects it. This is the command's answer for this lock,
			// not a failure to retry.
			inUse++
			h.logger.Warn("unlock refused: an apply recording the lock has not settled; the lock stays held",
				append(inUseErr.Apply.LogAttrs(),
					"command_repo", repo, "command_pr", pr, "lock_owner", lock.Owner, "force", result.Force, "error", err)...)
			inUseAnswers = append(inUseAnswers, templates.RenderCannotUnlock(
				lock.DatabaseName, inUseErr.Apply.Environment, inUseErr.Apply.ApplyIdentifier, inUseErr.Apply.State))
			continue
		}
		if isLockAcquiredSinceVetting(err) {
			// The database is locked again since the lookup — the same row with
			// a new pending plan, or a new row after the vetted one was released
			// — so the current lock protects work this command never vetted and
			// stays held, exactly as a lock acquired after the command was
			// received.
			reacquired++
			h.logger.Warn("unlock will not release a lock acquired again after the command was vetted",
				"repo", repo, "pr", pr, "database", lock.DatabaseName, "database_type", lock.DatabaseType,
				"owner", lock.Owner, "vetted_pending_plan_id", lock.PendingPlanID, "force", result.Force, "error", err)
			continue
		}
		if isVettedLockGone(err) {
			// The vetted lock row vanished between lookup and release — a
			// concurrent unlock or apply's own stale-lock cleanup got there
			// first — or is now held under another owner. The lock this command
			// targeted is gone, which is the command's goal, so this is not a
			// failure to retry; skip the success comment too, since this
			// command did not do the releasing.
			alreadyGone++
			h.logger.Info("unlock target already released",
				"repo", repo, "pr", pr, "database", lock.DatabaseName, "database_type", lock.DatabaseType,
				"owner", lock.Owner, "force", result.Force, "error", err)
			continue
		}
		if err != nil {
			h.logger.Error("failed to release lock",
				"repo", repo, "pr", pr, "database", lock.DatabaseName, "database_type", lock.DatabaseType,
				"owner", lock.Owner, "force", result.Force, "error", err)
			releaseErrs = append(releaseErrs, fmt.Errorf("release lock for %s: %w", lock.DatabaseName, err))
			continue
		}

		released++
		h.postComment(repo, pr, installationID, templates.RenderUnlockSuccess(
			lock.DatabaseName, "", requestedBy, h.unlockedAppliedChange(ctx, repo, pr, installationID, lock)))
	}
	if len(releaseErrs) > 0 {
		if len(inUseAnswers) > 0 {
			h.logger.Info("unlock is retrying a failed release; the answer for each kept lock waits for the retry",
				"repo", repo, "pr", pr, "in_use", inUse)
		}
		return true, fmt.Errorf("unlock command release locks %s#%d: %w", repo, pr, errors.Join(releaseErrs...))
	}
	for _, answer := range inUseAnswers {
		h.postComment(repo, pr, installationID, answer)
	}
	if released == 0 && reacquired > 0 {
		h.logger.Info("unlock released nothing because at least one current lock was acquired again after the command",
			"repo", repo, "pr", pr, "reacquired", reacquired, "already_gone", alreadyGone)
		h.postCommandError(repo, pr, installationID, action.Unlock, "", requestedBy, unlockStaleCommandMessage)
		return false, nil
	}
	if released == 0 && inUse == 0 && alreadyGone > 0 {
		// Every matched lock was released by a concurrent operation before this
		// command could act. The per-lock skips stay silent, so without an
		// aggregate answer the acked command would end without any comment;
		// an acknowledged command must always answer. A lock kept for an apply
		// already answered with its own comment, and was not released.
		h.logger.Info("unlock: every matched lock was already released concurrently",
			"repo", repo, "pr", pr, "already_gone", alreadyGone)
		h.postComment(repo, pr, installationID, templates.RenderLocksAlreadyReleased())
	}
	return false, nil
}

// unlockStaleCommandMessage answers an unlock when at least one current lock
// was acquired, or acquired again, no earlier than the command receipt second
// — by timestamp before the lookup, or by the row pin after it.
const unlockStaleCommandMessage = "At least one current lock matched by this unlock command was acquired after the command was received, and this command released nothing. Comment `schemabot unlock` again to release the current locks."

// isLockAcquiredSinceVetting reports whether a row-pinned release found the
// database locked again since unlock looked the lock up: a different row now
// holds it (ErrLockReplaced), or the vetted row was acquired again for another
// pending plan (ErrLockIntentChanged). Either way a lock is still held and
// this command never vetted it, so the answer is the stale-command prompt to
// comment again, not that nothing is left to unlock. The caller logs the
// specific error so the two causes stay distinguishable.
func isLockAcquiredSinceVetting(err error) bool {
	return errors.Is(err, storage.ErrLockReplaced) ||
		errors.Is(err, storage.ErrLockIntentChanged)
}

// isVettedLockGone reports whether a row-pinned release found that the lock
// row the caller (unlock, or PR close cleanup) vetted no longer holds the
// lock: no lock is held at all (ErrLockNotFound), or the row is held under
// another owner (ErrLockNotOwned). Each means the lock the caller targeted is
// gone and nothing it vetted is left to release; the caller logs the specific
// error so the cause stays distinguishable.
func isVettedLockGone(err error) bool {
	return errors.Is(err, storage.ErrLockNotFound) ||
		errors.Is(err, storage.ErrLockNotOwned)
}

// runningApplyOnLockedDatabase returns the non-terminal apply recorded for the
// locked database, or nil when none is. While one runs, neither closing the
// holding PR nor an unlock releases the lock; unlock refuses on this check.
func (h *Handler) runningApplyOnLockedDatabase(ctx context.Context, lock *storage.Lock) (*storage.Apply, error) {
	applies, err := h.service.Storage().Applies().GetByDatabase(ctx, lock.DatabaseName, lock.DatabaseType, "")
	if err != nil {
		return nil, fmt.Errorf("list applies for locked database %s (%s): %w", lock.DatabaseName, lock.DatabaseType, err)
	}
	for _, a := range applies {
		if a.Database == lock.DatabaseName && !state.IsTerminalApplyState(a.State) {
			return a, nil
		}
	}
	return nil, nil
}

// unlockedAppliedChange names the schema changes the released lock's holding
// PR applied to the locked database and still has there, one per environment,
// unless the PR has merged and its changes are on the default branch. It
// returns nil for a CLI lock, for a PR with no such change, and for a merged
// PR. The lookups only word the unlock confirmation, so a failure is logged
// and the confirmation keeps wording that holds without it.
func (h *Handler) unlockedAppliedChange(ctx context.Context, repo string, pr int, installationID int64, lock *storage.Lock) *templates.UnlockedAppliedChange {
	if lock.PullRequest == 0 {
		h.logger.Debug("released lock was held by the CLI; no PR change to name", "repo", repo, "pr", pr, "database", lock.DatabaseName, "database_type", lock.DatabaseType)
		return nil
	}
	applies, err := h.service.Storage().Applies().GetByDatabase(ctx, lock.DatabaseName, lock.DatabaseType, "")
	if err != nil {
		h.logger.Warn("unlock confirmation will not name the holder's applied change: apply lookup failed",
			"repo", repo, "pr", pr, "database", lock.DatabaseName, "database_type", lock.DatabaseType,
			"lock_repository", lock.Repository, "lock_pr", lock.PullRequest, "error", err)
		return nil
	}
	standing := standingAppliesBy(applies, lock, func(source *storage.Apply) rollbackRemainder {
		return h.rollbackRemainder(ctx, source)
	})
	if len(standing) == 0 {
		h.logger.Debug("released lock's holder has no applied change on the database", "repo", repo, "pr", pr,
			"database", lock.DatabaseName, "database_type", lock.DatabaseType, "lock_repository", lock.Repository, "lock_pr", lock.PullRequest)
		return nil
	}
	change := &templates.UnlockedAppliedChange{
		Applies:  standing,
		HolderPR: lock.PullRequest,
		ThisPR:   strings.EqualFold(lock.Repository, repo) && lock.PullRequest == pr,
	}
	client, err := h.clientForRepo(repo, installationID)
	if err != nil {
		h.logger.Warn("unlock confirmation will not say whether the holder merged: GitHub client could not be created",
			"repo", repo, "pr", pr, "database", lock.DatabaseName, "database_type", lock.DatabaseType,
			"lock_repository", lock.Repository, "lock_pr", lock.PullRequest, "error", err)
		change.MergeUnknown = true
		return change
	}
	holder, err := client.FetchPullRequest(ctx, lock.Repository, lock.PullRequest)
	if err != nil {
		h.logger.Warn("unlock confirmation will not say whether the holder merged: PR lookup failed",
			"repo", repo, "pr", pr, "database", lock.DatabaseName, "database_type", lock.DatabaseType,
			"lock_repository", lock.Repository, "lock_pr", lock.PullRequest, "error", err)
		change.MergeUnknown = true
		return change
	}
	if holder.Merged {
		h.logger.Debug("released lock's holder has merged; its applied changes are on the default branch", "repo", repo, "pr", pr,
			"database", lock.DatabaseName, "database_type", lock.DatabaseType, "lock_repository", lock.Repository, "lock_pr", lock.PullRequest)
		return nil
	}
	return change
}

// standingAppliesBy returns, for each environment, the latest completed apply
// the lock's holding PR made on the locked database that is still standing
// there, in environment order. Locks are not environment-scoped, so each
// environment is judged on its own. A rollback restores the schema from
// before the latest change still standing, so the holder's completed applies
// in one environment are replayed in order: an apply stands, and a rollback
// undoes the most recent one still standing. A PR that applied twice and
// rolled back only the second still has the first standing.
//
// A rollback reverses table changes only, so an apply whose rollback kept a
// change, or whose rollback's remainder could not be read (remainderOf), is
// still named when nothing else stands in its environment.
func standingAppliesBy(applies []*storage.Apply, lock *storage.Lock, remainderOf func(*storage.Apply) rollbackRemainder) []templates.StandingApply {
	byEnvironment := map[string][]*storage.Apply{}
	for _, a := range applies {
		if a.Database != lock.DatabaseName || !strings.EqualFold(a.Repository, lock.Repository) || a.PullRequest != lock.PullRequest {
			continue
		}
		if !state.IsState(a.State, state.Apply.Completed) {
			continue
		}
		byEnvironment[a.Environment] = append(byEnvironment[a.Environment], a)
	}
	var standing []templates.StandingApply
	for _, environment := range slices.Sorted(maps.Keys(byEnvironment)) {
		completed := byEnvironment[environment]
		slices.SortFunc(completed, func(a, b *storage.Apply) int { return cmp.Compare(a.ID, b.ID) })
		var stack []*storage.Apply
		// partlyUndone is the latest rolled-back apply whose rollback left
		// part of its change, or may have, on the database.
		var partlyUndone *templates.StandingApply
		for _, a := range completed {
			if !a.IsRollback() {
				stack = append(stack, a)
				continue
			}
			if len(stack) == 0 {
				continue
			}
			source := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			switch remainderOf(source) {
			case rollbackKeptChanges:
				partlyUndone = &templates.StandingApply{ApplyID: source.ApplyIdentifier, Environment: environment, RollbackKept: true}
			case rollbackRemainderUnknown:
				partlyUndone = &templates.StandingApply{ApplyID: source.ApplyIdentifier, Environment: environment, RollbackUnchecked: true}
			case rollbackUndidAll:
				// The rollback restored everything, so nothing of source stands.
			}
		}
		switch {
		case len(stack) > 0:
			standing = append(standing, templates.StandingApply{ApplyID: stack[len(stack)-1].ApplyIdentifier, Environment: environment})
		case partlyUndone != nil:
			standing = append(standing, *partlyUndone)
		}
	}
	return standing
}

// rollbackRemainder is what a completed rollback left of the apply it rolled
// back.
type rollbackRemainder int

const (
	// rollbackUndidAll is a rollback that restored everything the apply changed.
	rollbackUndidAll rollbackRemainder = iota
	// rollbackKeptChanges is a rollback that kept PostgreSQL types the apply
	// created or changed.
	rollbackKeptChanges
	// rollbackRemainderUnknown is a rollback whose remainder could not be read.
	rollbackRemainderUnknown
)

// rollbackRemainder reads what a rollback of source kept. A rollback reverses
// table changes only, so on PostgreSQL it keeps the types source created or
// changed, which source's stored plan lists. Other engines have no such
// changes. A plan that cannot be read is logged and reported as unknown, so
// the confirmation never calls a database free that may still carry the
// change.
func (h *Handler) rollbackRemainder(ctx context.Context, source *storage.Apply) rollbackRemainder {
	if source.DatabaseType != storage.DatabaseTypePostgres {
		return rollbackUndidAll
	}
	if source.PlanID == 0 {
		h.logger.Warn("unlock confirmation cannot read what a rollback kept: the rolled-back apply has no stored plan",
			append(source.LogAttrs(), "operation", "unlock")...)
		return rollbackRemainderUnknown
	}
	plan, err := h.service.Storage().Plans().GetByID(ctx, source.PlanID)
	if err != nil {
		h.logger.Warn("unlock confirmation cannot read what a rollback kept: plan lookup failed",
			append(source.LogAttrs(), "operation", "unlock", "error", err)...)
		return rollbackRemainderUnknown
	}
	if plan == nil {
		h.logger.Warn("unlock confirmation cannot read what a rollback kept: the rolled-back apply's plan is missing",
			append(source.LogAttrs(), "operation", "unlock")...)
		return rollbackRemainderUnknown
	}
	kept, err := plan.RollbackKeptChanges()
	if err != nil {
		h.logger.Warn("unlock confirmation cannot read what a rollback kept: the plan's changes could not be read",
			append(source.LogAttrs(), "operation", "unlock", "plan_id", plan.PlanIdentifier, "error", err)...)
		return rollbackRemainderUnknown
	}
	if len(kept) == 0 {
		return rollbackUndidAll
	}
	return rollbackKeptChanges
}

// lockedDatabaseApplyForComment looks up the running apply for a lock-conflict
// comment. The comment only words its release hint from the answer, so a
// lookup failure is logged and returned unchecked: the hint then says only
// what holds without it.
func (h *Handler) lockedDatabaseApplyForComment(ctx context.Context, repo string, pr int, environment string, lock *storage.Lock) templates.LockedDatabaseApply {
	running, err := h.runningApplyOnLockedDatabase(ctx, lock)
	if err != nil {
		h.logger.Warn("lock conflict comment will not suggest an unlock: running apply lookup failed",
			"repo", repo, "pr", pr, "database", lock.DatabaseName, "database_type", lock.DatabaseType,
			"environment", environment, "lock_owner", lock.Owner, "error", err)
		return templates.LockedDatabaseApply{}
	}
	if running == nil {
		return templates.LockedDatabaseApply{Checked: true}
	}
	return templates.LockedDatabaseApply{
		Checked:              true,
		RunningApplyID:       running.ApplyIdentifier,
		RunningIsLockHolders: strings.EqualFold(running.Repository, lock.Repository) && running.PullRequest == lock.PullRequest,
	}
}

func (h *Handler) locksForUnlock(ctx context.Context, repo string, pr int, result CommandResult) ([]*storage.Lock, error) {
	if result.Force {
		if result.Database == "" {
			return nil, unlockRefusal("--force requires a database target", nil)
		}

		locks, err := h.service.Storage().Locks().List(ctx)
		if err != nil {
			return nil, err
		}

		var matches []*storage.Lock
		for _, lock := range locks {
			if lock.DatabaseName != result.Database {
				continue
			}
			if lock.PullRequest != 0 && (lock.Repository != repo || lock.PullRequest != pr) {
				return nil, unlockRefusal(fmt.Sprintf("lock for %s is held by %s#%d. Run `schemabot unlock` on that PR to release it", result.Database, lock.Repository, lock.PullRequest), nil)
			}
			matches = append(matches, lock)
		}
		return matches, nil
	}

	locks, err := h.service.Storage().Locks().GetByPR(ctx, repo, pr)
	if err != nil {
		return nil, err
	}
	if result.Database == "" {
		return locks, nil
	}

	filtered := locks[:0]
	for _, lock := range locks {
		if lock.DatabaseName == result.Database {
			filtered = append(filtered, lock)
		}
	}
	return filtered, nil
}

func (h *Handler) inferUnlockDatabase(ctx context.Context, repo string, pr int, installationID int64) (string, error) {
	client, err := h.clientForRepo(repo, installationID)
	if err != nil {
		return "", err
	}

	config, _, err := h.resolveUnscopedManagedConfig(ctx, client, repo, pr, "", action.Unlock)
	if err != nil {
		// Schema another deployment owns — whether outside allowed_dirs or for
		// a database this leader never registered — was never locked by this
		// deployment, so there is nothing here to unlock. The repository does
		// have a config, so the refusal says that rather than asking the
		// author to add a schemabot.yaml for schema they do not own. The
		// refusal carries no cause: the plan path's own line for these errors
		// asks for a server config change, which an unlock never needs, and
		// it would take precedence over this one in the comment.
		if _, notRegistered := errors.AsType[*databaseNotRegisteredError](err); notRegistered || isSchemaUnownedByDeploymentError(err) {
			h.logger.Info("force unlock found no schema this deployment manages", "repo", repo, "pr", pr, "error", err)
			return "", unlockRefusal("this SchemaBot deployment manages no schema in this PR, so it holds no lock here to release", nil)
		}
		// A repo with no config, or only malformed ones, is a deterministic
		// discovery outcome the same delivery always reproduces — the
		// command's answer, not a transient read failure.
		if errors.Is(err, ghclient.ErrNoConfig) || errors.Is(err, ghclient.ErrInvalidConfig) {
			return "", unlockRejection(err)
		}
		if errors.Is(err, ghclient.ErrMultipleConfigs) {
			message := "multiple SchemaBot configs match this PR"
			if multiple, ok := errors.AsType[*ghclient.MultipleConfigsError](err); ok {
				described := make([]string, 0, len(multiple.Candidates))
				for _, candidate := range multiple.Candidates {
					described = append(described, fmt.Sprintf("%s (%s)", ui.CodeSpan(candidate.Database), candidate.SchemaDir))
				}
				message += ": " + strings.Join(described, ", ")
			}
			return "", unlockRefusal(message+". Retry with `schemabot unlock -d <database> --force`", err)
		}
		return "", err
	}
	if config == nil || config.Database == "" {
		return "", unlockRefusal("the SchemaBot config for this PR names no database. Retry with `schemabot unlock -d <database> --force`", nil)
	}
	return config.Database, nil
}

// activeApplyLeavesWork names why an active apply, even one planned from the
// PR's latest commit, leaves work for another apply once it ends, or returns
// "" when it applies the whole change. A rollback and a reverting apply undo
// the change rather than apply it, and an apply narrowed to one target leaves
// the environment's other targets to a later apply.
func activeApplyLeavesWork(active *storage.Apply) string {
	switch {
	case active.IsRollback():
		return "rollback"
	case state.IsState(active.State, state.Apply.Reverting):
		return "reverting"
	case storage.ParseApplyOptions(active.Options).NarrowedTo != "":
		return "narrowed to one target"
	case len(storage.ParseApplyOptions(active.Options).NarrowedToShards) > 0:
		return "narrowed to some shards"
	}
	return ""
}

// activeApplyAppliesLatestCommit reports whether this PR's active apply was
// planned from the PR's latest commit in the requested environment. Such an
// apply is already applying the change the requester asked for, so applying
// again once it ends would plan nothing. When the apply's plan cannot be read,
// it reports false, and the comment offers the apply again as it would for
// an older commit: that apply is harmless, since it plans first.
func (h *Handler) activeApplyAppliesLatestCommit(ctx context.Context, environment, headSHA string, active *storage.Apply) bool {
	if active.Environment != environment {
		return false
	}
	if reason := activeApplyLeavesWork(active); reason != "" {
		h.logger.Debug("active apply leaves part of the change to a later apply; the comment offers the apply again",
			append(active.LogAttrs(), "head_sha", headSHA, "reason", reason)...)
		return false
	}
	if active.PlanID == 0 {
		h.logger.Warn("active apply has no plan to compare with the PR's latest commit; the comment offers the apply again",
			append(active.LogAttrs(), "head_sha", headSHA)...)
		return false
	}
	plan, err := h.service.Storage().Plans().GetByID(ctx, active.PlanID)
	if err != nil {
		h.logger.Warn("could not load the active apply's plan to compare with the PR's latest commit; the comment offers the apply again",
			append(active.LogAttrs(), "head_sha", headSHA, "error", err)...)
		return false
	}
	if plan == nil {
		h.logger.Warn("active apply's plan no longer exists to compare with the PR's latest commit; the comment offers the apply again",
			append(active.LogAttrs(), "head_sha", headSHA)...)
		return false
	}
	if plan.NarrowedTo != "" {
		h.logger.Debug("active apply's plan was narrowed to one target, leaving the others to a later apply; the comment offers the apply again",
			append(active.LogAttrs(), "head_sha", headSHA, "narrowed_to", plan.NarrowedTo)...)
		return false
	}
	if len(plan.NarrowedToShards) > 0 {
		h.logger.Debug("active apply's plan was narrowed to some shards, leaving the others to a later apply; the comment offers the apply again",
			append(active.LogAttrs(), "head_sha", headSHA, "narrowed_to_shards", plan.NarrowedToShards)...)
		return false
	}
	return plan.HeadSHA != "" && plan.HeadSHA == headSHA
}

// lockToRestore is the lock an apply command puts back when it applies
// nothing: this PR's lock as found, except that a rollback pin whose rollback
// has already run is not pinned again, since it has nothing left to confirm.
func lockToRestore(found *storage.Lock) *storage.Lock {
	if !strings.HasPrefix(found.PendingPlanID, storage.RollbackPendingPlanPrefix) {
		return found
	}
	held := *found
	held.PendingPlanID = ""
	held.DisclosedCopies = nil
	held.DisclosedCopyDiscard = false
	return &held
}

// applyCommandAsk is an apply command as an answer to it needs it: the PR and
// database it names, and who asked, on which commit.
type applyCommandAsk struct {
	repo           string
	pr             int
	installationID int64
	database       string
	environment    string
	databaseName   string
	requestedBy    string
	headSHA        string
}

// answerApplyStartedWhilePlanning answers an apply command whose PR already
// held the lock with an apply an apply-confirm on the PR started between the
// command's check for one and the pin it just made. The apply is created only
// while the lock still carries the plan it confirmed, and both writes hold the
// lock row, so either the apply exists now or it can no longer start. On an
// answer, or a failed check, the lock is put back the way the command found it.
func (h *Handler) answerApplyStartedWhilePlanning(ctx context.Context, pin applyLockPin, ask applyCommandAsk, result CommandResult) (bool, error) {
	if pin.found == nil {
		return false, nil
	}
	answered, err := h.answerActiveApply(ctx, ask, result)
	if err != nil || answered {
		h.restoreApplyLock(ctx, pin, "an apply started on this PR while the command planned")
	}
	return answered, err
}

// answerActiveApply answers an apply command with the apply already running on
// the database for this PR, when there is one. It reports whether it answered.
func (h *Handler) answerActiveApply(ctx context.Context, ask applyCommandAsk, result CommandResult) (bool, error) {
	repo, pr, database, environment := ask.repo, ask.pr, ask.database, ask.environment
	applies, err := h.service.Storage().Applies().GetByPR(ctx, repo, pr)
	if err != nil {
		h.logger.Error("failed to check active applies", "repo", repo, "pr", pr, "database", database, "environment", environment, "error", err)
		return false, fmt.Errorf("apply command check active applies %s#%d: %w", repo, pr, err)
	}
	for _, a := range applies {
		if a.Database != database || state.IsTerminalApplyState(a.State) {
			continue
		}
		h.logger.Info("apply blocked by in-progress apply", "repo", repo, "pr", pr, "database", database, "apply_id", a.ApplyIdentifier, "state", a.State)
		h.postComment(repo, pr, ask.installationID, templates.RenderApplyInProgress(templates.ApplyLockConflictData{
			Database:            database,
			Environment:         environment,
			RequestedBy:         ask.requestedBy,
			ApplyID:             a.ApplyIdentifier,
			ApplyState:          a.State,
			ApplyEnvironment:    a.Environment,
			DeferCutover:        a.GetOptions().DeferCutover,
			Tenant:              h.deploymentTenant(),
			ApplyAgainCommand:   templates.ApplyCommand(environment, ask.databaseName, applyCommandOptionsOf(result)),
			ApplyAgainConsent:   templates.UnsafeReconsent(applyCommandOptionsOf(result)),
			AppliesLatestCommit: h.activeApplyAppliesLatestCommit(ctx, environment, ask.headSHA, a),
		}))
		return true, nil
	}
	return false, nil
}
