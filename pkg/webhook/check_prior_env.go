package webhook

import (
	"context"
	"fmt"
	"time"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/metrics"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/templates"
)

// checkPriorEnvironments enforces the database's effective environment
// promotion order: all enabled environments before the current one in that
// order must have a successful SchemaBot check.
// Returns blocked=true when a prior environment verifiably fails the gate
// (caller should return). Each such block is the command's terminal answer and
// is posted through postPriorEnvBlock, which records it on a durable delivery
// first: when the post fails in a way that may clear, the block is returned
// together with an error wrapping errAnswerNotPosted, so the caller returns it
// as a retryable error and the re-drive posts the recorded block without
// running the gate again. A failure to read a prior environment's state — a
// storage read for a locally owned environment or a GitHub Check Run lookup
// for a remotely owned one — stops the command (fail closed) and is returned
// as an error, not a block: the ordering could not be verified, so the outcome
// is not the command's answer and a durable driver may re-drive it.
// Deployment-shape errors in that class (for example an own-App slug the
// Check Run trust check cannot verify) may not clear on a re-drive alone, but
// they are bounded by the driver's retry budget, so the gate does not
// maintain a separate taxonomy for them. result.SuppressRetryComments silences
// the read-failure comments on durable attempts, where the driver retries and
// posts the single terminal answer instead; merit blocks always comment.
//
// For environments: [sandbox, staging, production]
//   - applying to sandbox: no prior envs, always allowed
//   - applying to staging: sandbox must be success
//   - applying to production: both sandbox and staging must be success
//
// Server config owns the configured environments and their promotion order.
// The effective order is the database's environment_order override when
// configured, otherwise the server-wide environment_order — databases promote
// through different environment sequences, so the gate resolves the order per
// database. When allowed_environments is configured, this instance only owns a
// subset of environments. For prior environments owned by this instance, local
// storage is checked. For prior environments owned by another instance, the
// GitHub Checks API is queried for the per-environment aggregate check run.
// Either way, only a result recorded on the PR's current head commit satisfies
// the gate: headSHA is the head the caller read, and stored check state for
// any other commit does not count for it.
func (h *Handler) checkPriorEnvironments(
	ctx context.Context, repo string, pr int, headSHA string,
	database, dbType, environment string,
	environments []string,
	installationID int64,
	result CommandResult,
	retry templates.RetryCommand,
) (blocked bool, err error) {
	config := h.service.Config()

	order, prior, unlisted := config.PriorEnvironments(database, environment, environments)
	if unlisted {
		h.logger.Warn("target environment is absent from the configured promotion order, blocking apply",
			"repo", repo, "pr", pr,
			"database", database, "database_type", dbType,
			"environment", environment,
			"promotion_order", order)
		metrics.RecordPromotionConfigErrorBlock(ctx, repo, database, environment)
		err = h.postPriorEnvBlock(ctx, repo, pr, installationID, result,
			templates.RenderApplyBlockedByUnlistedEnvironment(environment, order))
		return true, err
	}

	for _, priorEnv := range prior {
		// This instance reads its own environments from storage, and another
		// instance's environments from the Check Run that instance publishes.
		var blocked bool
		var err error
		if config.IsEnvironmentAllowed(priorEnv) {
			blocked, err = h.checkPriorEnvViaLocal(ctx, repo, pr, headSHA, database, dbType, environment, priorEnv, installationID, result, retry)
		} else {
			blocked, err = h.checkPriorEnvViaGitHub(ctx, repo, pr, database, environment, priorEnv, installationID, result, retry)
		}
		if err != nil {
			return blocked, err
		}
		if blocked {
			return true, nil
		}
	}

	return false, nil
}

// promotionCheckNameForRepo returns the aggregate Check Run base name the
// promotion gate queries when a prior environment is owned by another
// deployment: the owning App's promotion-check-name override when configured,
// otherwise this deployment's own aggregate base.
func (h *Handler) promotionCheckNameForRepo(repo string) string {
	config, ok := h.serverConfig()
	if !ok {
		return aggregateCheckName
	}
	return config.PromotionCheckNameBaseForRepo(repo)
}

// checkPriorEnvViaLocal checks the prior environment status using the local
// database. A storage read failure stops the command (fail closed) and is
// returned as an error rather than a block.
//
// The stored check state is one row per target, not one per commit, so a
// success recorded on an earlier commit is still in the row after a push. The
// gate only accepts a success whose commit is headSHA, the PR's current head:
// a row for any other commit blocks, since the prior environment has not been
// verified against what would now be applied.
func (h *Handler) checkPriorEnvViaLocal(
	ctx context.Context, repo string, pr int, headSHA string,
	database, dbType, environment, priorEnv string,
	installationID int64,
	result CommandResult,
	retry templates.RetryCommand,
) (blocked bool, err error) {
	if headSHA == "" {
		h.logger.Error("PR head commit is unknown, cannot verify prior environment check, stopping apply",
			"repo", repo, "pr", pr,
			"database", database, "database_type", dbType,
			"environment", environment, "prior_environment", priorEnv)
		if !result.SuppressRetryComments {
			h.postComment(repo, pr, installationID,
				templates.RenderApplyBlockedByPriorEnvCheckError(priorEnv, "resolve the PR head commit"))
		}
		return false, fmt.Errorf("prior environment gate for %s: PR %s#%d head commit is empty", priorEnv, repo, pr)
	}

	check, err := h.waitForLocalPriorEnvCheck(ctx, repo, pr, headSHA, database, dbType, environment, priorEnv)
	if err != nil {
		h.logger.Error("failed to look up prior environment check",
			"repo", repo, "pr", pr, "head_sha", headSHA,
			"database", database, "database_type", dbType,
			"environment", environment, "prior_environment", priorEnv,
			"error", err)
		if !result.SuppressRetryComments {
			h.postComment(repo, pr, installationID,
				templates.RenderApplyBlockedByPriorEnvCheckError(priorEnv, "read SchemaBot storage"))
		}
		return false, fmt.Errorf("prior environment gate read stored check for %s: %w", priorEnv, err)
	}

	verdict := api.JudgeStoredPriorEnvCheck(check, headSHA)
	attrs := []any{"repo", repo, "pr", pr, "head_sha", headSHA,
		"database", database, "database_type", dbType,
		"environment", environment, "prior_environment", priorEnv,
		"verdict", string(verdict), "attempts", h.priorEnvCheckMaxAttemptCount()}
	if check != nil {
		attrs = append(attrs, "check_id", check.ID, "check_head_sha", check.HeadSHA,
			"check_status", check.Status, "check_conclusion", check.Conclusion)
	}
	var body string
	switch {
	case verdict == api.PriorEnvClean:
		h.logger.Debug("prior environment check passed on the PR head commit, allowing apply", attrs...)
		return false, nil
	case verdict == api.PriorEnvMissing:
		h.logger.Warn("prior environment check is missing, blocking apply", attrs...)
		body = templates.RenderApplyBlockedByMissingPriorEnvCheck(priorEnv)
	case verdict == api.PriorEnvRunning:
		h.logger.Warn("prior environment check is still in progress after retries, blocking apply", attrs...)
		body = templates.RenderApplyBlockedByPriorEnvInProgress(database, environment, priorEnv, retry)
	case verdict == api.PriorEnvOnAnotherCommit:
		h.logger.Warn("prior environment check was recorded on a commit other than the PR head, blocking apply", attrs...)
		body = templates.RenderApplyBlockedByStalePriorEnvCheck(priorEnv, check.HeadSHA, headSHA)
	case verdict == api.PriorEnvPendingDatabase && validCommandArg.MatchString(database):
		body = templates.RenderPendingPriorDatabases(database, environment, priorEnv, h.deploymentTenant(), []string{database})
	default:
		body = templates.RenderApplyBlockedByPriorEnv(database, environment, priorEnv, verdict == api.PriorEnvFailed)
	}
	err = h.postPriorEnvBlock(ctx, repo, pr, installationID, result, body)
	return true, err
}

// postPriorEnvBlock posts an environment-order block, the command's terminal
// answer, and returns an error wrapping errAnswerNotPosted when a durable
// delivery should be re-driven to post it again. The block depends on state
// that changes: once the prior environment is clean, running the gate again
// would let the command plan or apply after the author was told it would not
// (RV-3). So a durable delivery records the block before posting it, and the
// re-drive posts the recorded block instead of running the command. When the
// record cannot be written, the block is posted once and the delivery
// completes, since a re-drive without the record would run the gate again.
// When the lease is gone, another driver holds the delivery and is running the
// command from the top, so this attempt posts nothing: its block could
// contradict what that driver does.
func (h *Handler) postPriorEnvBlock(ctx context.Context, repo string, pr int, installationID int64, result CommandResult, body string) error {
	if delivery := result.Delivery; delivery != nil {
		if err := h.webhookEventStore().RecordCommandAnswer(ctx, delivery.ID, delivery.LeaseToken, body); err != nil {
			return h.priorEnvBlockNotRecorded(repo, pr, installationID, result, body, err)
		}
		delivery.CommandAnswer = body
	}
	_, err := h.postTerminalAnswer(repo, pr, installationID, result, body)
	return err
}

// priorEnvBlockNotRecorded handles a block whose record could not be written.
// A lost lease returns its error and posts nothing. Any other failure posts
// the block once and completes the delivery.
func (h *Handler) priorEnvBlockNotRecorded(repo string, pr int, installationID int64, result CommandResult, body string, err error) error {
	attrs := []any{"repo", repo, "pr", pr, "command", result.Action, "environment", result.Environment, "database", result.Database,
		"delivery_id", result.Delivery.DeliveryID, "error", err}
	if isWebhookEventLeaseGone(err) {
		h.logger.Warn("environment-order block not posted: another driver now holds the delivery and runs the command again, so this attempt's block could contradict it",
			attrs...)
		return err
	}
	h.logger.Error("failed to record the environment-order block on the delivery; posting it once, with no re-drive if the post fails, so a later attempt cannot run the gate again",
		attrs...)
	h.postComment(repo, pr, installationID, body)
	return nil
}

func (h *Handler) waitForLocalPriorEnvCheck(
	ctx context.Context, repo string, pr int, headSHA string,
	database, dbType, environment, priorEnv string,
) (*storage.Check, error) {
	// A later-environment apply can race a prior-environment plan/apply webhook
	// that has not persisted its check state yet — including the plan a push
	// triggers for the new head, which runs asynchronously and leaves the row
	// naming the previous commit until it lands. Retry briefly, then preserve
	// the fail-closed behavior if the prior environment still cannot be proven
	// safe.
	attempts := h.priorEnvCheckMaxAttemptCount()
	for attempt := 1; attempt <= attempts; attempt++ {
		check, err := h.service.Storage().Checks().Get(ctx, repo, pr, priorEnv, dbType, database)
		if err != nil {
			return nil, err
		}
		if !api.StoredPriorEnvCheckMayChange(check, headSHA) || attempt == attempts {
			return check, nil
		}

		h.logger.Debug("prior environment check state not ready, retrying",
			"repo", repo, "pr", pr, "head_sha", headSHA,
			"database", database, "database_type", dbType,
			"environment", environment, "prior_environment", priorEnv,
			"verdict", string(api.JudgeStoredPriorEnvCheck(check, headSHA)),
			"attempt", attempt, "max_attempts", attempts)
		if err := h.waitBeforePriorEnvCheckRetry(ctx); err != nil {
			return nil, err
		}
	}

	return nil, nil
}

// checkPriorEnvViaGitHub checks the prior environment status by querying the
// GitHub Checks API for the per-environment aggregate check run created by the
// other SchemaBot instance that owns that environment.
//
// The remote check uses the prior environment's aggregate Check Run, which rolls
// up ALL databases in the prior environment. This is stricter than per-database
// checking: production apply for any database is blocked until ALL databases in
// staging are applied. This is the correct behavior for the remote case — we
// cannot query per-database check state from another instance, and it is safer to
// require the entire environment to be healthy before promoting.
//
// Only Check Runs created by a trusted SchemaBot GitHub App are accepted:
// this deployment's own App or a configured trusted sibling deployment App
// (github.trusted-check-app-slugs). A same-named check run from any other app
// (e.g. a GitHub Actions job) cannot satisfy the gate, and when ownership
// cannot be verified the gate blocks the apply.
//
// A GitHub read failure (client creation, PR fetch, or the Check Run query)
// stops the command (fail closed) and is returned as an error rather than a
// block.
func (h *Handler) checkPriorEnvViaGitHub(
	ctx context.Context, repo string, pr int,
	database, environment, priorEnv string,
	installationID int64,
	result CommandResult,
	retry templates.RetryCommand,
) (blocked bool, err error) {
	client, err := h.clientForRepo(repo, installationID)
	if err != nil {
		h.logger.Error("failed to create GitHub client for prior env check, stopping apply",
			"prior_env", priorEnv, "error", err)
		if !result.SuppressRetryComments {
			h.postComment(repo, pr, installationID,
				templates.RenderApplyBlockedByPriorEnvCheckError(priorEnv, "create GitHub client"))
		}
		return false, fmt.Errorf("prior environment gate create GitHub client for %s: %w", priorEnv, err)
	}

	prInfo, err := client.FetchPullRequest(ctx, repo, pr)
	if err != nil {
		h.logger.Error("failed to fetch PR for prior env check, stopping apply",
			"prior_env", priorEnv, "error", err)
		if !result.SuppressRetryComments {
			h.postComment(repo, pr, installationID,
				templates.RenderApplyBlockedByPriorEnvCheckError(priorEnv, "fetch PR details"))
		}
		return false, fmt.Errorf("prior environment gate fetch PR %s#%d for %s: %w", repo, pr, priorEnv, err)
	}

	checkName := aggregateCheckNameForEnv(h.promotionCheckNameForRepo(repo), priorEnv)
	checkResult, untrustedApps, err := h.waitForGitHubPriorEnvCheck(ctx, client, repo, pr, database, environment, priorEnv, prInfo.HeadSHA, checkName)
	if err != nil {
		h.logger.Error("failed to query GitHub check for prior environment, stopping apply",
			"repo", repo, "pr", pr,
			"database", database,
			"environment", environment, "prior_environment", priorEnv,
			"head_sha", prInfo.HeadSHA,
			"check_name", checkName, "error", err)
		if !result.SuppressRetryComments {
			h.postComment(repo, pr, installationID,
				templates.RenderApplyBlockedByPriorEnvCheckError(priorEnv, "query check runs"))
		}
		return false, fmt.Errorf("prior environment gate query check run %q for %s: %w", checkName, priorEnv, err)
	}

	if checkResult == nil && len(untrustedApps) > 0 {
		// The prior environment's check exists on this commit but none of the
		// creating apps are trusted — re-running plan/apply on the prior
		// environment cannot fix this; only trusting the owning deployment's
		// App (or removing a spoofed check) can.
		h.logger.Warn("prior environment check exists only from untrusted GitHub Apps, blocking apply",
			"repo", repo, "pr", pr,
			"database", database,
			"environment", environment, "prior_environment", priorEnv,
			"head_sha", prInfo.HeadSHA,
			"check_name", checkName,
			"untrusted_app_slugs", untrustedApps)
		for _, appSlug := range untrustedApps {
			metrics.RecordUntrustedAggregateNamedCheck(ctx, repo, environment, appSlug, metrics.CheckTrustGatePromotion)
		}
		err = h.postPriorEnvBlock(ctx, repo, pr, installationID, result,
			templates.RenderApplyBlockedByUntrustedPriorEnvCheck(priorEnv, checkName, untrustedApps))
		return true, err
	}

	if checkResult == nil {
		if lastCheckedSHA := h.priorEnvCheckBeforeHead(ctx, client, repo, pr, database, environment, priorEnv, prInfo.HeadSHA, checkName); lastCheckedSHA != "" {
			h.logger.Warn("prior environment check has not run on the PR head yet but ran on an earlier commit, blocking apply until it reports on the head",
				"repo", repo, "pr", pr,
				"database", database,
				"environment", environment, "prior_environment", priorEnv,
				"head_sha", prInfo.HeadSHA, "last_checked_sha", lastCheckedSHA,
				"check_name", checkName,
				"attempts", h.priorEnvCheckMaxAttemptCount())
			err = h.postPriorEnvBlock(ctx, repo, pr, installationID, result,
				templates.RenderApplyBlockedByPriorEnvNotOnHead(database, environment, checkName, lastCheckedSHA, prInfo.HeadSHA, retry))
			return true, err
		}
		h.logger.Warn("no GitHub check found for prior environment, blocking apply",
			"repo", repo, "pr", pr,
			"database", database,
			"environment", environment, "prior_environment", priorEnv,
			"check_name", checkName,
			"attempts", h.priorEnvCheckMaxAttemptCount())
		err = h.postPriorEnvBlock(ctx, repo, pr, installationID, result,
			templates.RenderApplyBlockedByMissingPriorEnvCheck(priorEnv))
		return true, err
	}

	switch {
	case checkResult.Status == checkStatusCompleted && checkResult.Conclusion == checkConclusionSuccess:
		h.logger.Debug("prior environment verified via GitHub check",
			"repo", repo, "pr", pr,
			"database", database,
			"environment", environment, "prior_environment", priorEnv,
			"check_name", checkName, "conclusion", checkResult.Conclusion)
		return false, nil
	case checkResult.Status == checkStatusInProgress || checkResult.Status == checkStatusQueued:
		h.logger.Warn("prior environment GitHub check is still non-terminal after retries, blocking apply",
			"repo", repo, "pr", pr,
			"database", database,
			"environment", environment, "prior_environment", priorEnv,
			"check_name", checkName,
			"check_status", checkResult.Status, "check_conclusion", checkResult.Conclusion,
			"attempts", h.priorEnvCheckMaxAttemptCount())
		err = h.postPriorEnvBlock(ctx, repo, pr, installationID, result,
			templates.RenderApplyBlockedByPriorEnvInProgress(database, environment, priorEnv, retry))
		return true, err
	case isStoppedAppliesAggregate(checkResult):
		h.logger.Info("prior environment GitHub check is held by a stopped apply, blocking apply",
			"repo", repo, "pr", pr,
			"database", database,
			"environment", environment, "prior_environment", priorEnv,
			"check_name", checkName, "check_title", checkResult.Title)
		err = h.postPriorEnvBlock(ctx, repo, pr, installationID, result,
			templates.RenderApplyBlockedByStoppedPriorEnvApply(database, environment, priorEnv, retry))
		return true, err
	case checkResult.Conclusion == checkConclusionActionRequired:
		details := readPendingDatabaseMarker(checkResult.Summary, priorEnv)
		var comment string
		if len(details.Databases) > 0 {
			comment = templates.RenderPendingPriorDatabases(database, environment, priorEnv, details.Tenant, details.Databases)
		} else {
			checkURL := fmt.Sprintf("https://github.com/%s/runs/%d", repo, checkResult.ID)
			comment = templates.RenderApplyBlockedByPriorCheck(database, environment, priorEnv, checkURL)
		}
		err = h.postPriorEnvBlock(ctx, repo, pr, installationID, result, comment)
		return true, err
	default:
		err = h.postPriorEnvBlock(ctx, repo, pr, installationID, result,
			templates.RenderApplyBlockedByPriorEnv(database, environment, priorEnv, checkResult.Conclusion == checkConclusionFailure))
		return true, err
	}
}

func (h *Handler) waitForGitHubPriorEnvCheck(
	ctx context.Context, client *ghclient.InstallationClient,
	repo string, pr int,
	database, environment, priorEnv, headSHA, checkName string,
) (*ghclient.CheckRunResult, []string, error) {
	// Cross-instance prior environment checks depend on GitHub Check Run
	// visibility. Retry briefly so ordering jitter does not cause an avoidable
	// block, then fail closed if the required check is still missing or running.
	attempts := h.priorEnvCheckMaxAttemptCount()
	var untrustedApps []string
	for attempt := 1; attempt <= attempts; attempt++ {
		checkResult, untrusted, err := client.FindCheckRunByName(ctx, repo, headSHA, checkName)
		if err != nil {
			return nil, nil, err
		}
		untrustedApps = untrusted
		if !shouldRetryGitHubPriorEnvCheck(checkResult) || attempt == attempts {
			return checkResult, untrustedApps, nil
		}

		h.logger.Debug("prior environment GitHub check not ready, retrying",
			"repo", repo, "pr", pr,
			"database", database,
			"environment", environment, "prior_environment", priorEnv,
			"head_sha", headSHA,
			"check_name", checkName,
			"check_status", githubPriorEnvCheckStatus(checkResult),
			"attempt", attempt, "max_attempts", attempts)
		if err := h.waitBeforePriorEnvCheckRetry(ctx); err != nil {
			return nil, nil, err
		}
	}

	return nil, untrustedApps, nil
}

// maxEarlierCommitsForPriorEnvCheck bounds how far back the gate looks for the
// prior environment's check when the PR head has none. A push can add several
// commits and only the newest is checked, so the previous head can sit a few
// commits behind the new one.
const maxEarlierCommitsForPriorEnvCheck = 3

// priorEnvCheckBeforeHead returns the newest of the few commits before headSHA
// on the PR that carries a trusted prior-environment Check Run, or "" when
// none of them does or the lookup fails. A check on an earlier commit means the
// deployment that owns the prior environment checks this PR, and it checks
// every push, so its check on the head is on its way.
//
// The apply is blocked whatever this returns: the answer only picks the
// guidance in the comment. A failed lookup is therefore logged and the caller
// renders the guidance for a missing check, which is true without it.
func (h *Handler) priorEnvCheckBeforeHead(
	ctx context.Context, client *ghclient.InstallationClient,
	repo string, pr int,
	database, environment, priorEnv, headSHA, checkName string,
) string {
	shas, err := client.RecentPullRequestCommits(ctx, repo, pr, maxEarlierCommitsForPriorEnvCheck+1)
	if err != nil {
		h.logger.Warn("could not list the PR's commits to find an earlier prior environment check, blocked comment will ask for a prior environment plan",
			"repo", repo, "pr", pr,
			"database", database,
			"environment", environment, "prior_environment", priorEnv,
			"head_sha", headSHA, "check_name", checkName, "error", err)
		return ""
	}
	if len(shas) == 0 || shas[0] != headSHA {
		h.logger.Info("PR commit list does not end at the head the gate read, blocked comment will ask for a prior environment plan",
			"repo", repo, "pr", pr,
			"database", database,
			"environment", environment, "prior_environment", priorEnv,
			"head_sha", headSHA, "listed_commits", len(shas), "check_name", checkName)
		return ""
	}
	for _, sha := range shas[1:] {
		run, _, err := client.FindCheckRunByName(ctx, repo, sha, checkName)
		if err != nil {
			h.logger.Warn("could not read the prior environment check on an earlier PR commit, blocked comment will ask for a prior environment plan",
				"repo", repo, "pr", pr,
				"database", database,
				"environment", environment, "prior_environment", priorEnv,
				"head_sha", headSHA, "commit_sha", sha, "check_name", checkName, "error", err)
			return ""
		}
		if run != nil {
			return sha
		}
	}
	h.logger.Info("no prior environment check on the commits before the PR head, blocked comment will ask for a prior environment plan",
		"repo", repo, "pr", pr,
		"database", database,
		"environment", environment, "prior_environment", priorEnv,
		"head_sha", headSHA, "commits_read", len(shas)-1, "check_name", checkName)
	return ""
}

func shouldRetryGitHubPriorEnvCheck(check *ghclient.CheckRunResult) bool {
	return check == nil || check.Status == checkStatusQueued || check.Status == checkStatusInProgress
}

func githubPriorEnvCheckStatus(check *ghclient.CheckRunResult) string {
	if check == nil {
		return "missing"
	}
	return check.Status
}

func (h *Handler) priorEnvCheckMaxAttemptCount() int {
	if h == nil || h.priorEnvCheckMaxAttempts <= 0 {
		return defaultPriorEnvCheckMaxAttempts
	}
	return h.priorEnvCheckMaxAttempts
}

func (h *Handler) priorEnvCheckRetryDelay() time.Duration {
	if h == nil || h.priorEnvCheckRetryInterval <= 0 {
		return defaultPriorEnvCheckRetryInterval
	}
	return h.priorEnvCheckRetryInterval
}

func (h *Handler) waitBeforePriorEnvCheckRetry(ctx context.Context) error {
	timer := time.NewTimer(h.priorEnvCheckRetryDelay())
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
