package webhook

import (
	"context"
	"fmt"
	"strings"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/checkstate"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/metrics"
	"github.com/block/schemabot/pkg/webhook/templates"
)

// enforcePRReadyToApply rejects apply-family commands on closed PRs, merged or
// not, and on draft PRs.
// An abandoned PR's schema changes can never merge, so applying them would
// push schema to the target database from code with no path to the base
// branch; a merged PR's timeline is no longer the driving surface for new
// applies. In both cases the PR's close-time lock cleanup has already run, so
// a lock acquired by the apply would be orphaned until a manual unlock. The
// rejection copy distinguishes the two so the operator gets recovery guidance
// that is actually possible (a merged PR cannot be reopened). A draft PR is
// open, but its author has not yet said it is ready for review, so its schema
// changes are not ready to run against a database either; the author marks it
// ready and runs the command again. Rollback and
// unlock stay available on PRs closed without merging: they are the recovery
// paths for an apply that ran while the PR was open. Rollback is refused on a
// merged PR (see enforceRollbackPRNotMerged), and unlock stays available there
// so a lock the merge left behind can still be released.
//
// A PR fetch failure stops the command (fail closed) and is returned as an
// error, not a block: the PR state could not be verified, so the outcome is
// not the command's answer and a durable driver may re-drive it. blocked is
// true only for a PR verified closed or draft. suppressRetryComments silences the
// evaluation-failure comment on durable attempts, where the driver retries
// and posts the single terminal answer instead; merit blocks always comment
// because they are the command's answer.
//
// This is a safety re-check, so it bypasses the request-scoped PR-info cache:
// discovery earlier in the same delivery may have cached the PR as open, and a
// close, or a conversion to draft, landing between discovery and this gate
// must still block the apply.
func (h *Handler) enforcePRReadyToApply(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, installationID int64, commandName, environment, requestedBy string, suppressRetryComments bool) (blocked bool, err error) {
	prInfo, err := client.FetchPullRequestNoCache(ctx, repo, pr)
	if err != nil {
		h.logger.Error("failed to fetch PR state for the closed- and draft-PR apply gate; stopping the command",
			"repo", repo, "pr", pr, "environment", environment, "command", commandName, "error", err)
		// The raw error can carry internal detail (hosts, headers, newlines)
		// that must not render in PR markdown; operators triage from the log
		// line above.
		if !suppressRetryComments {
			h.postCommandError(repo, pr, installationID, commandName, environment, requestedBy, "Could not verify the pull request state, so the command was blocked. Retry, and see server logs if it persists.")
		}
		return false, fmt.Errorf("ready-to-apply gate fetch PR %s#%d: %w", repo, pr, err)
	}
	return h.refusePRNotReadyToApply(repo, pr, installationID, prInfo, commandName, environment, requestedBy), nil
}

// refusePRNotReadyToApply answers an apply from a PR that GitHub reports closed
// or draft: it logs the refusal, posts the matching comment, and returns true.
// It reads only the snapshot it is given, so the apply path can hold the final
// PR read it takes after re-planning to the same rule as the command gate
// (AZ-15): a PR closed or turned back to a draft while the re-plan ran must
// not start the apply.
func (h *Handler) refusePRNotReadyToApply(repo string, pr int, installationID int64, prInfo *ghclient.PullRequestInfo, commandName, environment, requestedBy string) bool {
	if prInfo.IsClosed() {
		h.logger.Info("apply command rejected: PR is closed",
			"repo", repo, "pr", pr, "environment", environment, "command", commandName, "requested_by", requestedBy, "merged", prInfo.Merged)
		h.postComment(repo, pr, installationID, templates.RenderApplyBlockedClosedPR(environment, requestedBy, prInfo.Merged))
		return true
	}
	if prInfo.Draft {
		h.logger.Info("apply command rejected: PR is a draft",
			"repo", repo, "pr", pr, "environment", environment, "command", commandName, "requested_by", requestedBy)
		h.postComment(repo, pr, installationID, templates.RenderApplyBlockedDraftPR(environment, requestedBy))
		return true
	}
	return false
}

// enforceTrustedForkApply refuses an apply or apply-confirm command, named by
// commandName, on a PR from a fork whose author the repository does not trust
// (AZ-16). The PR's schema files come from someone who cannot write to the
// repository, so SchemaBot runs them against a database only after the change
// is pushed to a branch of the repository, or when the author is an owner,
// member, or collaborator.
//
// A PR fetch failure stops the command (fail closed) and is returned as an
// error, not a block, so a durable driver may re-drive it. blocked is true
// only for a verified untrusted fork. suppressRetryComments silences the
// fetch-failure comment on durable attempts; the refusal always comments
// because it is the command's answer.
func (h *Handler) enforceTrustedForkApply(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, installationID int64, commandName, environment, database, requestedBy string, suppressRetryComments bool) (blocked bool, err error) {
	prInfo, err := client.FetchPullRequest(ctx, repo, pr)
	if err != nil {
		h.logger.Error("failed to fetch the PR for the fork apply gate; stopping the command",
			"repo", repo, "pr", pr, "environment", environment, "database", database, "command", commandName, "requested_by", requestedBy, "error", err)
		if !suppressRetryComments {
			h.postCommandError(repo, pr, installationID, commandName, environment, requestedBy, "Could not verify where the pull request comes from, so the apply was blocked. Retry, and see server logs if it persists.")
		}
		return false, fmt.Errorf("fork apply gate fetch PR %s#%d: %w", repo, pr, err)
	}
	if autoPlanAuthorTrusted(prInfo) {
		return false, nil
	}
	h.logger.Warn("apply command refused: the PR comes from a fork whose author is not an owner, member, or collaborator of the repository",
		"repo", repo, "pr", pr, "environment", environment, "database", database, "command", commandName, "requested_by", requestedBy,
		"author", prInfo.User, "author_association", prInfo.AuthorAssociation, "head_repo", prInfo.HeadRepo)
	h.postComment(repo, pr, installationID, templates.RenderApplyBlockedForkPR(environment, requestedBy, forkPRData(prInfo)))
	return true, nil
}

// enforceRollbackPRNotMerged refuses a rollback or rollback-confirm command
// from a merged PR. The merge put the change on the base branch, so a rollback
// from the PR would leave the next plan proposing the change again; the
// remedy is a new PR that reverts the change. A PR closed without merging
// keeps rollback, which is the recovery path for the apply an abandoned PR ran.
//
// client may be nil when the caller has not resolved one; the gate then
// resolves it for the repo. A client or PR fetch failure stops the command
// (fail closed) and is returned as an error, not a block: the PR state could
// not be verified, so the outcome is not the command's answer and a durable
// driver may re-drive it. blocked is true only for a verified merged PR.
// suppressRetryComments silences the verification-failure comment on durable
// attempts, where the driver retries and posts the single terminal answer
// instead; the merged refusal always comments because it is the command's
// answer. When this PR still holds the database lock, the refusal also names
// unlock as the way to release it (see mergedPRRollbackLockHint).
//
// Like enforcePRReadyToApply, this is a safety re-check that bypasses the
// request-scoped PR-info cache, so a merge landing between discovery and this
// gate still blocks the rollback.
func (h *Handler) enforceRollbackPRNotMerged(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, installationID int64, commandName, environment, database, dbType, requestedBy string, suppressRetryComments bool) (blocked bool, err error) {
	if client == nil {
		resolved, clientErr := h.clientForRepo(repo, installationID)
		if clientErr != nil {
			h.logger.Error("failed to create a GitHub client for the merged-PR rollback gate; stopping the command",
				"repo", repo, "pr", pr, "environment", environment, "command", commandName, "error", clientErr)
			h.postRollbackPRStateUnverified(repo, pr, installationID, commandName, environment, requestedBy, suppressRetryComments)
			return false, fmt.Errorf("merged-PR rollback gate GitHub client %s#%d: %w", repo, pr, clientErr)
		}
		client = resolved
	}
	prInfo, err := client.FetchPullRequestNoCache(ctx, repo, pr)
	if err != nil {
		h.logger.Error("failed to fetch PR state for the merged-PR rollback gate; stopping the command",
			"repo", repo, "pr", pr, "environment", environment, "command", commandName, "error", err)
		h.postRollbackPRStateUnverified(repo, pr, installationID, commandName, environment, requestedBy, suppressRetryComments)
		return false, fmt.Errorf("merged-PR rollback gate fetch PR %s#%d: %w", repo, pr, err)
	}
	if !prInfo.Merged {
		return false, nil
	}
	h.logger.Info("rollback command rejected: PR is merged",
		"repo", repo, "pr", pr, "environment", environment, "command", commandName, "requested_by", requestedBy)
	h.postComment(repo, pr, installationID, templates.RenderRollbackBlockedMergedPR(environment, requestedBy, database, h.deploymentTenant(), h.mergedPRRollbackLockHint(ctx, repo, pr, environment, database, dbType, commandName)))
	return true, nil
}

// mergedPRRollbackLockHint reports whether the merged-PR refusal should tell
// the operator to release a lock this PR still holds on the database. A
// rollback can pin a plan and take the lock while the PR is open, and a merge
// that lands before rollback-confirm (or while the lock is being taken) leaves
// that lock behind, where it blocks applies from the PR that reverts the
// change. Unlock is the release path and works on a merged PR, so the refusal
// points at it instead of releasing the lock itself. A failed lookup is logged
// and answered with the conditional hint: the refusal stays terminal and the
// operator is not left without the way out.
func (h *Handler) mergedPRRollbackLockHint(ctx context.Context, repo string, pr int, environment, database, dbType, commandName string) templates.RollbackLockHint {
	lock, err := h.service.Storage().Locks().Get(ctx, database, dbType)
	if err != nil {
		h.logger.Error("failed to read the database lock for the merged-PR rollback refusal; the refusal will carry the conditional unlock hint",
			"repo", repo, "pr", pr, "environment", environment, "database", database, "database_type", dbType, "command", commandName, "error", err)
		return templates.RollbackLockHintUnknown
	}
	if lock == nil {
		h.logger.Debug("no database lock for the merged-PR rollback refusal; the refusal will carry no unlock hint",
			"repo", repo, "pr", pr, "environment", environment, "database", database, "database_type", dbType, "command", commandName)
		return templates.RollbackLockHintNone
	}
	if lock.Owner != fmt.Sprintf("%s#%d", repo, pr) {
		h.logger.Debug("database lock is held by another owner; the merged-PR rollback refusal will carry no unlock hint",
			"repo", repo, "pr", pr, "environment", environment, "database", database, "database_type", dbType, "command", commandName, "lock_owner", lock.Owner)
		return templates.RollbackLockHintNone
	}
	h.logger.Info("merged PR still holds the database lock; the rollback refusal will tell the operator to unlock",
		"repo", repo, "pr", pr, "environment", environment, "database", database, "database_type", dbType, "command", commandName)
	return templates.RollbackLockHintHeld
}

// postRollbackPRStateUnverified posts the retryable error for a rollback
// command whose PR state could not be verified. The raw error can carry
// internal detail (hosts, headers, newlines) that must not render in PR
// markdown; operators triage from the log line at the failure site.
func (h *Handler) postRollbackPRStateUnverified(repo string, pr int, installationID int64, commandName, environment, requestedBy string, suppressRetryComments bool) {
	if suppressRetryComments {
		h.logger.Debug("withholding the PR state verification error comment because the durable driver will retry the command",
			"repo", repo, "pr", pr, "environment", environment, "command", commandName)
		return
	}
	h.postCommandError(repo, pr, installationID, commandName, environment, requestedBy, "Could not verify the pull request state, so the command was blocked. Retry, and see server logs if it persists.")
}

// isAggregateCheckName reports whether a check name matches this deployment's
// configured aggregate Check Run name: the base name itself or the
// environment-scoped form "base (<env>)". Aggregate identity is decided by
// the creating GitHub App, never by name — this predicate exists only to
// flag aggregate-named checks from untrusted apps for operator triage.
func isAggregateCheckName(name, aggregateBase string) bool {
	if name == aggregateBase {
		return true
	}
	return strings.HasPrefix(name, aggregateBase+" (") && strings.HasSuffix(name, ")")
}

// filterNonPassingNonSchemaBotChecks returns completed checks that block apply,
// excluding checks created by trusted SchemaBot GitHub Apps. A completed check
// is ignored only when its conclusion is "success", "neutral", or "skipped";
// every other conclusion (such as "failure", "timed_out", "cancelled",
// "action_required", "stale", or "startup_failure") blocks apply, so
// unrecognized conclusions fail closed.
func filterNonPassingNonSchemaBotChecks(statuses []ghclient.PRCheckStatus, config *api.ServerConfig) []templates.BlockingCheck {
	var notPassing []templates.BlockingCheck
	filterRequiredChecks := statusesContainRequiredCheck(statuses, config)
	for _, s := range statuses {
		if s.IsSchemaBot {
			continue
		}
		if filterRequiredChecks && !config.IsCheckRequired(s.Name) {
			continue
		}
		if !checkHasFinished(s.Status) {
			continue
		}
		if checkstate.ConclusionClearsGate(s.Conclusion) {
			continue
		}
		notPassing = append(notPassing, templates.BlockingCheck{
			Name:  s.Name,
			State: s.Conclusion,
		})
	}
	return notPassing
}

// enforcePassingChecks verifies that all non-SchemaBot PR checks are passing.
// Returns blocked=true when the checks gate blocks on the merits (caller
// should return); blocks on both non-passing completed checks and in-progress
// checks with distinct messages. A check-status read failure stops the command
// (fail closed) and is returned as an error, not a block: the gate could not
// evaluate its inputs, so the outcome is not the command's answer and a
// durable driver may re-drive it. suppressRetryComments silences the
// read-failure comment on durable attempts, where the driver retries and
// posts the single terminal answer instead; merit blocks always comment.
func (h *Handler) enforcePassingChecks(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, installationID int64, headSHA, environment string, suppressRetryComments bool) (blocked bool, err error) {
	config := h.service.Config()
	if !config.ShouldRequirePassingChecks() {
		h.logger.Debug("passing checks gate disabled", "repo", repo, "pr", pr)
		return false, nil
	}

	statuses, err := client.GetPRCheckStatuses(ctx, repo, headSHA, config.RequiredChecks)
	if err != nil {
		details := &templates.CheckStatusAccessDetails{
			GitHubApp: h.githubAppDisplayNameForRepo(repo, client),
		}
		diagnostic := ghclient.CheckStatusAccessDiagnostic{}
		diagnosticRan := checkStatusReadLooksPermissionDenied(err)
		if diagnosticRan {
			diagnostic = client.DiagnoseCheckStatusAccess(ctx, repo, headSHA)
			details.MissingPermissions = diagnostic.MissingPermissions
			details.ChecksReadable = diagnostic.ChecksReadable
			details.CommitStatusesReadable = diagnostic.CommitStatusesReadable
		}
		h.logger.Error("failed to fetch PR check statuses, stopping apply",
			"repo", repo,
			"pr", pr,
			"environment", environment,
			"head_sha", headSHA,
			"installation_id", installationID,
			"github_operation", "read_pr_check_statuses",
			"github_app", details.GitHubApp,
			"diagnostic_ran", diagnosticRan,
			"checks_readable", diagnostic.ChecksReadable,
			"commit_statuses_readable", diagnostic.CommitStatusesReadable,
			"missing_permissions", diagnostic.MissingPermissions,
			"checks_error", diagnostic.ChecksError,
			"commit_statuses_error", diagnostic.CommitStatusesError,
			"error", err)
		if !suppressRetryComments {
			h.postComment(repo, pr, installationID,
				templates.RenderApplyBlockedByCheckStatusError(environment, err, details))
		}
		return false, fmt.Errorf("checks gate read PR check statuses %s#%d: %w", repo, pr, err)
	}

	notPassing := filterNonPassingNonSchemaBotChecks(statuses, config)
	inProgress := filterInProgressNonSchemaBotChecks(statuses, config)
	notReported := missingRequiredChecks(statuses, config)
	h.flagUntrustedAggregateNamedChecks(ctx, statuses, config, repo, pr, headSHA, environment)

	if len(notPassing) > 0 {
		h.logger.Info("apply blocked by non-passing PR checks",
			"repo", repo, "pr", pr, "environment", environment,
			"not_passing_count", len(notPassing))
		h.postComment(repo, pr, installationID,
			templates.RenderApplyBlockedByNonPassingChecks(environment, notPassing))
		return true, nil
	}

	if len(inProgress) > 0 || len(notReported) > 0 {
		h.logger.Info("apply blocked: PR checks have not finished verifying this commit",
			"repo", repo, "pr", pr, "environment", environment,
			"in_progress_count", len(inProgress),
			"missing_required_count", len(notReported),
			"missing_required_checks", blockingCheckNames(notReported))
		h.postComment(repo, pr, installationID,
			templates.RenderApplyBlockedByInProgressChecks(environment, inProgress, notReported))
		return true, nil
	}

	return false, nil
}

// blockingCheckNames extracts the check names from a slice of blocking checks
// so triage logs can name the checks rather than only count them.
func blockingCheckNames(checks []templates.BlockingCheck) []string {
	names := make([]string, 0, len(checks))
	for _, c := range checks {
		names = append(names, c.Name)
	}
	return names
}

func checkStatusReadLooksPermissionDenied(err error) bool {
	return err != nil && strings.Contains(err.Error(), "Resource not accessible")
}

func (h *Handler) githubAppDisplayNameForRepo(repo string, client *ghclient.InstallationClient) string {
	if client != nil {
		if slug := client.AppSlug(); slug != "" {
			return slug
		}
	}
	if cfg := h.config(); cfg != nil {
		if resolved, err := cfg.ResolveGitHubAppForRepo(repo); err == nil && resolved.Name != defaultAppName {
			return resolved.Name
		}
	}
	return ""
}

// flagUntrustedAggregateNamedChecks surfaces PR checks that carry this
// deployment's aggregate Check Run name but were not created by a trusted
// SchemaBot GitHub App. Such a check is either a spoof attempt or a sibling
// deployment whose App slug is missing from trusted-check-app-slugs; the
// signal fires in both cases because operators need the app identity to tell
// the two apart, independent of whether the check currently gates applies.
// The log states the check's actual gating impact: it is treated as ordinary
// external CI, but when required_checks narrowing is active a non-required
// check does not block.
func (h *Handler) flagUntrustedAggregateNamedChecks(ctx context.Context, statuses []ghclient.PRCheckStatus, config *api.ServerConfig, repo string, pr int, headSHA, environment string) {
	aggregateBase := h.aggregateCheckNameForRepo(repo)
	filterRequiredChecks := statusesContainRequiredCheck(statuses, config)
	for _, s := range statuses {
		if s.IsSchemaBot {
			continue
		}
		if !isAggregateCheckName(s.Name, aggregateBase) {
			continue
		}
		if filterRequiredChecks && !config.IsCheckRequired(s.Name) {
			h.logger.Warn("aggregate-named check from untrusted GitHub App is present; required_checks narrowing keeps it from gating applies, but it may be impersonating SchemaBot",
				"repo", repo, "pr", pr, "head_sha", headSHA, "environment", environment,
				"check_name", s.Name, "app_slug", s.AppSlug,
				"check_status", s.Status, "check_conclusion", s.Conclusion)
		} else {
			h.logger.Warn("aggregate-named check from untrusted GitHub App is treated as external CI and will block applies unless passing",
				"repo", repo, "pr", pr, "head_sha", headSHA, "environment", environment,
				"check_name", s.Name, "app_slug", s.AppSlug,
				"check_status", s.Status, "check_conclusion", s.Conclusion)
		}
		metrics.RecordUntrustedAggregateNamedCheck(ctx, repo, environment, s.AppSlug, metrics.CheckTrustGatePassingChecks)
	}
}

// checkHasFinished reports whether a check has reached its final state. Only
// "completed" counts: every other status ("in_progress", "queued", "pending",
// "waiting", "requested", or one GitHub adds later) means the check has not
// concluded, so an unrecognized status blocks apply instead of passing it.
func checkHasFinished(status string) bool {
	return status == "completed"
}

// filterInProgressNonSchemaBotChecks returns checks that have not finished,
// excluding checks created by trusted SchemaBot GitHub Apps.
func filterInProgressNonSchemaBotChecks(statuses []ghclient.PRCheckStatus, config *api.ServerConfig) []templates.BlockingCheck {
	var inProgress []templates.BlockingCheck
	filterRequiredChecks := statusesContainRequiredCheck(statuses, config)
	for _, s := range statuses {
		if s.IsSchemaBot {
			continue
		}
		if filterRequiredChecks && !config.IsCheckRequired(s.Name) {
			continue
		}
		if checkHasFinished(s.Status) {
			continue
		}
		inProgress = append(inProgress, templates.BlockingCheck{
			Name:  s.Name,
			State: s.Status,
		})
	}
	return inProgress
}

// missingRequiredStateNotReported is the State surfaced for a configured
// required check that GitHub has not yet reported on the PR commit. It mirrors
// how a legacy commit status in the EXPECTED state maps to in_progress: GitHub
// knows the check is owed but has not delivered a result, so apply must wait.
const missingRequiredStateNotReported = "not reported"

// missingRequiredChecks returns the configured required checks that GitHub has
// not reported on the commit, by name regardless of which app owns the status.
// An absent required check is treated as a blocking in-progress check so the
// apply gate fails closed: a required check that has not reported must never
// let an apply through. Returns nil when no required checks are configured,
// since the gate then has no named checks to demand.
func missingRequiredChecks(statuses []ghclient.PRCheckStatus, config *api.ServerConfig) []templates.BlockingCheck {
	if config == nil || len(config.RequiredChecks) == 0 {
		return nil
	}
	reported := make(map[string]struct{}, len(statuses))
	for _, s := range statuses {
		reported[s.Name] = struct{}{}
	}
	var missing []templates.BlockingCheck
	for _, name := range config.RequiredChecks {
		if _, ok := reported[name]; ok {
			continue
		}
		missing = append(missing, templates.BlockingCheck{
			Name:  name,
			State: missingRequiredStateNotReported,
		})
	}
	return missing
}

func statusesContainRequiredCheck(statuses []ghclient.PRCheckStatus, config *api.ServerConfig) bool {
	if config == nil || len(config.RequiredChecks) == 0 {
		return false
	}
	for _, s := range statuses {
		if s.IsSchemaBot {
			continue
		}
		if config.IsCheckRequired(s.Name) {
			return true
		}
	}
	return false
}
