package webhook

import (
	"context"
	"fmt"
	"strings"

	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/metrics"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/templates"
)

// trustedAutoPlanAuthorAssociations are the author associations GitHub reports
// for someone the repository has made an owner, member, or collaborator.
var trustedAutoPlanAuthorAssociations = map[string]bool{
	"OWNER":        true,
	"MEMBER":       true,
	"COLLABORATOR": true,
}

// autoPlanAuthorTrusted reports whether SchemaBot plans a PR that changes
// managed schema on its own, without someone asking for the plan.
//
// An automatic plan reads the live schema of every database the PR touches
// and posts what it finds on the PR. A PR whose head branch lives in the
// repository it targets was pushed by someone who can already write there,
// and an owner, member, or collaborator of the repository is trusted the
// same way. Anyone else, such as the author of a PR from a fork, gets a plan
// only when someone comments the plan command, which PR command
// authorization governs. A fork that has been deleted has no head repository,
// so its PR is trusted only by its author's association.
func autoPlanAuthorTrusted(info *ghclient.PullRequestInfo) bool {
	if info.HeadRepo != "" && strings.EqualFold(info.HeadRepo, info.BaseRepo) {
		return true
	}
	return trustedAutoPlanAuthorAssociations[info.AuthorAssociation]
}

// untrustedAuthorAutoPlanTitle and untrustedAuthorAutoPlanMessage are the
// failing aggregate posted when auto-plan skips a PR whose author it does not
// trust.
const (
	untrustedAuthorAutoPlanTitle   = "Plan not generated"
	untrustedAuthorAutoPlanMessage = "Automatic plans run only on a branch of this repository, or on a fork whose author is an owner, member, or collaborator. Comment `schemabot plan` to plan this commit."
)

// forkPRData is what the fork PR comments say about where a PR comes from.
func forkPRData(info *ghclient.PullRequestInfo) templates.ForkPRData {
	return templates.ForkPRData{Author: info.User, HeadRepo: info.HeadRepo}
}

// holdAutoPlanForUntrustedAuthor leaves the merge gate closed for a PR that
// changes managed schema when auto-plan does not trust its author.
//
// Every database the PR changes that has no plan result at this head gets a
// pending row, so any fold of the aggregate, from this delivery or a later
// one, stays non-passing until a plan replaces the row with a result (MG-1,
// MG-2). A row that already holds a result at this head is left alone: a plan
// someone asked for wrote it, and a late or redelivered event for the same
// head must not take it back. The failing aggregate and a PR comment then
// tell the reader why no plan ran and how to start one. The plan comments an
// earlier head left are retired, since this head has no automatic plan.
//
// It returns an error when the pending rows could not be stored or the
// failing aggregate could not be posted, so a durable delivery retries rather
// than leaving the PR without its blocking Check Run (MG-1).
func (h *Handler) holdAutoPlanForUntrustedAuthor(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, installationID int64, headSHA string, info *ghclient.PullRequestInfo, configs []ghclient.DiscoveredConfig, shouldPostComment func() bool, source, deliveryID string) error {
	logAttrs := []any{
		"repo", repo, "pr", pr, "head_sha", headSHA,
		"author", info.User, "author_association", info.AuthorAssociation,
		"head_repo", info.HeadRepo, "databases", managedDatabaseNames(configs),
		"source", source, "delivery_id", deliveryID,
	}
	if h.isRepoListenOnly(repo) || !h.config().AreChecksEnabled(repo) {
		h.logger.Info("auto-plan skipped for a fork PR from an outside author; this deployment publishes no checks or comments for the repository", logAttrs...)
		return nil
	}
	held, err := h.markUnplannedDatabasesPending(ctx, repo, pr, headSHA, configs)
	if err != nil {
		h.logger.Error("could not store pending check state for an auto-plan skipped for its author; the delivery will retry",
			append(logAttrs, "error", err)...)
		return fmt.Errorf("store pending check state for %s#%d at %s: %w", repo, pr, headSHA, err)
	}
	if held.pending == 0 {
		h.logger.Info("auto-plan skip leaves the fork PR alone: every database already has a plan result at this head from a plan someone asked for", logAttrs...)
		return nil
	}
	h.logger.Warn("auto-plan skipped because the PR comes from a fork whose author is not an owner, member, or collaborator of the repository", logAttrs...)
	metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
		Operation:  "auto_plan_author_gate",
		Repository: repo,
		Status:     "blocked",
	})
	h.retireStalePlanCommentsForPR(ctx, client, repo, pr, headSHA)

	// The failing aggregate stores no blocking reason. The pending rows
	// already keep every fold from passing, and a plan someone comments
	// replaces those rows with results, which a stored aggregate block would
	// not let through.
	block := checkBlockReason{title: untrustedAuthorAutoPlanTitle, message: untrustedAuthorAutoPlanMessage, summaryIsSafeMarkup: true}
	if !h.postFailingAggregatesWithBlock(ctx, client, repo, pr, headSHA, h.aggregateMessagesForAllEnvironments(block.message), block) {
		h.logger.Error("auto-plan skip could not post its failing aggregate; the pending check state still blocks merge and the delivery will retry", logAttrs...)
		return fmt.Errorf("post failing aggregate for skipped auto-plan on %s#%d at %s", repo, pr, headSHA)
	}
	if held.alreadyHeld == held.pending {
		h.logger.Info("fork PR comment not posted: an earlier delivery already held this head", logAttrs...)
		return nil
	}
	if !shouldPostComment() {
		h.logger.Info("fork PR comment suppressed by comment cadence: the push changed no schema files", logAttrs...)
		return nil
	}
	h.postComment(repo, pr, installationID, templates.RenderAutoPlanNotRunForFork(forkPRData(info)))
	return nil
}

// heldPlans counts the rows a skipped auto-plan left waiting for a plan.
type heldPlans struct {
	// pending is how many rows wait for a plan at this head.
	pending int
	// alreadyHeld is how many of them already waited at this head before
	// this delivery.
	alreadyHeld int
}

// markUnplannedDatabasesPending stores a pending row for every database and
// environment the PR changes that has no plan result at headSHA.
func (h *Handler) markUnplannedDatabasesPending(ctx context.Context, repo string, pr int, headSHA string, configs []ghclient.DiscoveredConfig) (heldPlans, error) {
	var held heldPlans
	for _, cfg := range configs {
		environments, err := h.configuredDatabaseEnvironments(cfg.Config.Database)
		if err != nil {
			return held, err
		}
		dbType := string(cfg.Config.GetType())
		for _, env := range environments {
			if !h.service.Config().IsEnvironmentAllowed(env) {
				continue
			}
			row, err := h.service.Storage().Checks().Get(ctx, repo, pr, env, dbType, cfg.Config.Database)
			if err != nil {
				return held, fmt.Errorf("read stored check state for %s in %s: %w", cfg.Config.Database, env, err)
			}
			if hasPlanResultAtHead(row, headSHA) {
				continue
			}
			if row != nil && row.HeadSHA == headSHA {
				held.alreadyHeld++
			}
			if err := h.service.Storage().Checks().MarkPlanPending(ctx, &storage.Check{
				Repository: repo, PullRequest: pr, HeadSHA: headSHA, Environment: env,
				DatabaseType: dbType, DatabaseName: cfg.Config.Database,
			}); err != nil {
				return held, err
			}
			held.pending++
		}
	}
	return held, nil
}

// hasPlanResultAtHead reports whether stored check state already holds a
// plan's result for headSHA, rather than the placeholder a skipped plan
// leaves.
func hasPlanResultAtHead(row *storage.Check, headSHA string) bool {
	return row != nil && row.HeadSHA == headSHA && row.ChangeSummary != storage.PlanPendingSummary
}
