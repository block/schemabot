package webhook

import (
	"context"
	"fmt"
	"strings"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/metrics"
	"github.com/block/schemabot/pkg/webhook/templates"
)

// enforcePRReadyToApply refuses an apply-family command when GitHub reports
// the PR closed, merged or not, or a draft (api.PullRequest.NotReadyToApply).
// A closed PR's close-time lock cleanup has already run, so a lock the apply
// took would be orphaned until a manual unlock. The refusal tells a merged PR
// from an abandoned one, so its recovery guidance is actually possible (a
// merged PR cannot be reopened); a draft's author marks it ready and runs the
// command again. Rollback and unlock stay available on PRs closed without
// merging: they are the recovery paths for an apply that ran while the PR was
// open. Rollback is refused on a merged PR (see enforceRollbackPRNotMerged),
// and unlock stays available there so a lock the merge left behind can still
// be released.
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
	cmd := applyGateCommand{repo: repo, pr: pr, installationID: installationID, name: commandName, environment: environment, requestedBy: requestedBy}
	prInfo, err := h.fetchPRForReadyGate(ctx, client, cmd, suppressRetryComments)
	if err != nil {
		return false, err
	}
	return h.refusePRNotReadyToApply(repo, pr, installationID, prInfo, commandName, environment, requestedBy), nil
}

// applyGateCommand identifies the apply-family command the gates answer: the PR
// it comes from, who ran it, and what it targets.
type applyGateCommand struct {
	repo           string
	pr             int
	installationID int64
	name           string
	environment    string
	database       string
	requestedBy    string
}

// fetchPRForReadyGate reads the PR fresh from GitHub for the ready-to-apply
// gate. A failed read stops the command (fail closed) and is returned as an
// error; unless a durable driver will retry it, the commenter is told to retry.
func (h *Handler) fetchPRForReadyGate(ctx context.Context, client *ghclient.InstallationClient, cmd applyGateCommand, suppressRetryComments bool) (*ghclient.PullRequestInfo, error) {
	prInfo, err := client.FetchPullRequestNoCache(ctx, cmd.repo, cmd.pr)
	if err != nil {
		h.logger.Error("failed to fetch PR state for the closed- and draft-PR apply gate; stopping the command",
			"repo", cmd.repo, "pr", cmd.pr, "environment", cmd.environment, "command", cmd.name, "error", err)
		// The raw error can carry internal detail (hosts, headers, newlines)
		// that must not render in PR markdown; operators triage from the log
		// line above.
		if !suppressRetryComments {
			h.postCommandError(cmd.repo, cmd.pr, cmd.installationID, cmd.name, cmd.environment, cmd.requestedBy, "Could not verify the pull request state, so the command was blocked. Retry, and see server logs if it persists.")
		}
		return nil, fmt.Errorf("ready-to-apply gate fetch PR %s#%d: %w", cmd.repo, cmd.pr, err)
	}
	return prInfo, nil
}

// refusePRNotReadyToApply answers an apply from a PR that GitHub reports closed
// or draft: it logs the refusal, posts the matching comment, and returns true.
// It reads only the snapshot it is given, so the apply path can hold the final
// PR read it takes after re-planning to the same rule as the command gate
// (AZ-15): a PR closed or turned back to a draft while the re-plan ran must
// not start the apply. The post is best effort, for a caller that has no
// durable delivery to keep retryable; answerPRNotReadyToApply is the
// retryable form.
func (h *Handler) refusePRNotReadyToApply(repo string, pr int, installationID int64, prInfo *ghclient.PullRequestInfo, commandName, environment, requestedBy string) bool {
	body, notReady := prNotReadyToApplyAnswer(prInfo, environment, requestedBy)
	if notReady == api.PRReady {
		return false
	}
	h.postComment(repo, pr, installationID, body)
	h.logPRNotReadyToApply(applyGateCommand{repo: repo, pr: pr, name: commandName, environment: environment, requestedBy: requestedBy}, notReady)
	return true
}

// answerPRNotReadyToApply is refusePRNotReadyToApply for a command whose caller
// returns the error to a durable driver. A PR that is closed or a draft is
// refused through postRecordedAnswer: the author can reopen the PR or mark it
// ready before a re-drive, and running the command again then would go ahead
// with what the failed post was about to refuse. A durable attempt records the
// refusal on the delivery before posting it, and the re-drive posts that
// refusal instead of deciding again. blocked is true when the PR is refused,
// and err wraps errAnswerNotPosted when a durable attempt could not post the
// refusal and a later attempt may.
func (h *Handler) answerPRNotReadyToApply(ctx context.Context, cmd applyGateCommand, prInfo *ghclient.PullRequestInfo, result CommandResult) (blocked bool, err error) {
	body, notReady := prNotReadyToApplyAnswer(prInfo, cmd.environment, cmd.requestedBy)
	if notReady == api.PRReady {
		return false, nil
	}
	h.logPRNotReadyToApply(cmd, notReady)
	if _, err := h.postRecordedAnswer(ctx, cmd.repo, cmd.pr, cmd.installationID, result, body); err != nil {
		return true, fmt.Errorf("answer %s command from a PR that is not ready to apply %s#%d: %w", cmd.name, cmd.repo, cmd.pr, err)
	}
	return true, nil
}

// prNotReadyToApplyAnswer reads the PR's state and returns the comment that
// refuses the apply it is in, or PRReady and no comment when the PR may apply.
func prNotReadyToApplyAnswer(prInfo *ghclient.PullRequestInfo, environment, requestedBy string) (body string, notReady api.PRNotReady) {
	notReady = pullRequestFacts(prInfo).NotReadyToApply()
	switch notReady {
	case api.PRReady:
		return "", notReady
	case api.PRDraft:
		return templates.RenderApplyBlockedDraftPR(environment, requestedBy), notReady
	default:
		return templates.RenderApplyBlockedClosedPR(environment, requestedBy, notReady == api.PRMerged), notReady
	}
}

func (h *Handler) logPRNotReadyToApply(cmd applyGateCommand, notReady api.PRNotReady) {
	h.logger.Info("apply command rejected: PR is not open and ready for review",
		"repo", cmd.repo, "pr", cmd.pr, "environment", cmd.environment, "command", cmd.name, "requested_by", cmd.requestedBy, "pr_state", string(notReady))
}

// enforcePRMayApply runs, in order, the gates every apply and apply-confirm
// command passes before anything is planned: the PR is open and ready for
// review (AZ-15), the commenter may run the command, and the PR comes from a
// source the repository trusts (AZ-16). It reads the PR fresh from GitHub
// once, so a close or a conversion to draft that lands after discovery still
// blocks the command.
//
// A failure to verify any gate stops the command and is returned as an error,
// not a block, so a durable driver may re-drive it. blocked is true when a gate
// refused and answered the command. result.SuppressRetryComments silences the
// verification-failure comments on durable attempts; refusals always comment
// because they are the command's answer. A refusal that a durable attempt could
// not post, and a later attempt may, is blocked with an error wrapping
// errAnswerNotPosted, so a caller that sees an error returns it as retryable
// whatever blocked says (AV-7).
func (h *Handler) enforcePRMayApply(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, installationID int64, commandName, environment, database, dbType, requestedBy string, result CommandResult) (blocked bool, err error) {
	cmd := applyGateCommand{repo: repo, pr: pr, installationID: installationID, name: commandName, environment: environment, database: database, requestedBy: requestedBy}
	prInfo, err := h.fetchPRForReadyGate(ctx, client, cmd, result.SuppressRetryComments)
	if err != nil {
		return false, err
	}
	blocked, err = h.answerPRNotReadyToApply(ctx, cmd, prInfo, result)
	if err != nil || blocked {
		return blocked, err
	}
	blocked, err = h.enforcePRCommandActorAuthorization(ctx, client, repo, pr, installationID, requestedBy, database, dbType, environment, commandName, result)
	if err != nil {
		return false, fmt.Errorf("actor authorization gate: %w", err)
	}
	if blocked || pullRequestFacts(prInfo).FromTrustedSource() {
		return blocked, nil
	}
	return h.answerForkPRApply(ctx, cmd, prInfo, result)
}

// answerForkPRApply refuses an apply from a PR whose schema files come from
// someone who cannot write to the repository: SchemaBot runs them against a
// database only after the change is pushed to a branch of the repository. The
// refusal depends on the author's association with the repository, which can
// change before a re-drive, so it goes through postRecordedAnswer like the
// other refusals that depend on state that can change. blocked is always true,
// and err wraps errAnswerNotPosted when a durable attempt could not post the
// refusal and a later attempt may.
func (h *Handler) answerForkPRApply(ctx context.Context, cmd applyGateCommand, prInfo *ghclient.PullRequestInfo, result CommandResult) (blocked bool, err error) {
	h.logger.Warn("apply command refused: the PR comes from a fork whose author is not an owner, member, or collaborator of the repository",
		"repo", cmd.repo, "pr", cmd.pr, "environment", cmd.environment, "database", cmd.database, "command", cmd.name, "requested_by", cmd.requestedBy,
		"author", prInfo.User, "author_association", prInfo.AuthorAssociation, "head_repo", prInfo.HeadRepo)
	body := templates.RenderApplyBlockedForkPR(cmd.environment, cmd.requestedBy, forkPRData(prInfo))
	if _, err := h.postRecordedAnswer(ctx, cmd.repo, cmd.pr, cmd.installationID, result, body); err != nil {
		return true, fmt.Errorf("answer %s command from a fork PR %s#%d: %w", cmd.name, cmd.repo, cmd.pr, err)
	}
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
// answer. When a durable attempt cannot post that refusal, the gate returns
// blocked with an error wrapping errAnswerNotPosted, so the driver posts it
// again (see answerGateRefusal). When this PR still holds the database lock,
// the refusal also names unlock as the way to release it (see
// mergedPRRollbackLockHint).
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
	cmd := applyGateCommand{repo: repo, pr: pr, installationID: installationID, name: commandName, environment: environment, database: database, requestedBy: requestedBy}
	body := templates.RenderRollbackBlockedMergedPR(environment, requestedBy, database, h.deploymentTenant(), h.mergedPRRollbackLockHint(ctx, repo, pr, environment, database, dbType, commandName))
	return true, h.answerGateRefusal(cmd, suppressRetryComments, body)
}

// answerGateRefusal posts the comment that refuses a command at a gate that
// reads current state on every attempt, and returns the error a durable driver
// needs to retry the post. A PR never becomes unmerged, and a check that has
// not passed yet is what the refusal asks the author to wait for, so a
// re-drive that decides again can only answer with what is true by then. That
// is why the answer is not recorded on the delivery first, as the refusals
// that depend on the author's own changes are (postRecordedAnswer). The
// returned error wraps errAnswerNotPosted when a durable attempt could not post
// the refusal and a later attempt may, and is nil otherwise (AV-7).
func (h *Handler) answerGateRefusal(cmd applyGateCommand, suppressRetryComments bool, body string) error {
	result := CommandResult{Action: cmd.name, Environment: cmd.environment, SuppressRetryComments: suppressRetryComments}
	if _, err := h.postTerminalAnswer(cmd.repo, cmd.pr, cmd.installationID, result, body); err != nil {
		return fmt.Errorf("answer the gate refusal on %s#%d in %s: %w", cmd.repo, cmd.pr, cmd.environment, err)
	}
	return nil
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

// enforcePassingChecks verifies that all non-SchemaBot PR checks are passing.
// Returns blocked=true when the checks gate blocks on the merits (caller
// should return); blocks on both non-passing completed checks and in-progress
// checks with distinct messages. A check-status read failure stops the command
// (fail closed) and is returned as an error, not a block: the gate could not
// evaluate its inputs, so the outcome is not the command's answer and a
// durable driver may re-drive it. suppressRetryComments silences the
// read-failure comment on durable attempts, where the driver retries and
// posts the single terminal answer instead; merit blocks always comment. A
// merit block that a durable attempt could not post is blocked with an error
// wrapping errAnswerNotPosted, so the caller returns it as retryable whatever
// blocked says, and the re-drive reads the checks again (see answerGateRefusal).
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

	checks := prChecksOf(statuses)
	verdict := config.JudgePRChecks(checks)
	cmd := applyGateCommand{repo: repo, pr: pr, installationID: installationID, environment: environment}
	h.flagUntrustedAggregateNamedChecks(ctx, checks, config, verdict.Narrowed, repo, pr, headSHA, environment)

	if len(verdict.Failing) > 0 {
		h.logger.Info("apply blocked by non-passing PR checks",
			"repo", repo, "pr", pr, "environment", environment,
			"not_passing_count", len(verdict.Failing))
		body := templates.RenderApplyBlockedByNonPassingChecks(environment, blockingChecks(verdict.Failing, func(c api.PRCheck) string { return c.Conclusion }))
		return true, h.answerGateRefusal(cmd, suppressRetryComments, body)
	}

	if len(verdict.Unfinished) > 0 || len(verdict.NotReported) > 0 {
		h.logger.Info("apply blocked: PR checks have not finished verifying this commit",
			"repo", repo, "pr", pr, "environment", environment,
			"in_progress_count", len(verdict.Unfinished),
			"missing_required_count", len(verdict.NotReported),
			"missing_required_checks", verdict.NotReported)
		body := templates.RenderApplyBlockedByInProgressChecks(environment,
			blockingChecks(verdict.Unfinished, func(c api.PRCheck) string { return c.Status }),
			notReportedChecks(verdict.NotReported))
		return true, h.answerGateRefusal(cmd, suppressRetryComments, body)
	}

	return false, nil
}

// prChecksOf converts the check statuses GitHub reports into the code
// host-neutral form the apply gate judges.
func prChecksOf(statuses []ghclient.PRCheckStatus) []api.PRCheck {
	checks := make([]api.PRCheck, 0, len(statuses))
	for _, s := range statuses {
		checks = append(checks, api.PRCheck{Name: s.Name, Status: s.Status, Conclusion: s.Conclusion, App: s.AppSlug, FromSchemaBot: s.IsSchemaBot})
	}
	return checks
}

// blockingChecks renders checks for the refusal comment, showing each one's
// state as state reads it.
func blockingChecks(checks []api.PRCheck, state func(api.PRCheck) string) []templates.BlockingCheck {
	rendered := make([]templates.BlockingCheck, 0, len(checks))
	for _, c := range checks {
		rendered = append(rendered, templates.BlockingCheck{Name: c.Name, State: state(c)})
	}
	return rendered
}

// notReportedChecks renders required checks GitHub has not reported on the
// commit. The comment lists them with the in-progress checks: GitHub knows
// the check is owed but has not delivered a result, so apply must wait.
func notReportedChecks(names []string) []templates.BlockingCheck {
	rendered := make([]templates.BlockingCheck, 0, len(names))
	for _, name := range names {
		rendered = append(rendered, templates.BlockingCheck{Name: name, State: "not reported"})
	}
	return rendered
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
func (h *Handler) flagUntrustedAggregateNamedChecks(ctx context.Context, checks []api.PRCheck, config *api.ServerConfig, narrowed bool, repo string, pr int, headSHA, environment string) {
	aggregateBase := h.aggregateCheckNameForRepo(repo)
	for _, s := range checks {
		if s.FromSchemaBot {
			continue
		}
		if !isAggregateCheckName(s.Name, aggregateBase) {
			continue
		}
		if narrowed && !config.IsCheckRequired(s.Name) {
			h.logger.Warn("aggregate-named check from untrusted GitHub App is present; required_checks narrowing keeps it from gating applies, but it may be impersonating SchemaBot",
				"repo", repo, "pr", pr, "head_sha", headSHA, "environment", environment,
				"check_name", s.Name, "app_slug", s.App,
				"check_status", s.Status, "check_conclusion", s.Conclusion)
		} else {
			h.logger.Warn("aggregate-named check from untrusted GitHub App is treated as external CI and will block applies unless passing",
				"repo", repo, "pr", pr, "head_sha", headSHA, "environment", environment,
				"check_name", s.Name, "app_slug", s.App,
				"check_status", s.Status, "check_conclusion", s.Conclusion)
		}
		metrics.RecordUntrustedAggregateNamedCheck(ctx, repo, environment, s.App, metrics.CheckTrustGatePassingChecks)
	}
}
