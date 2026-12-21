package webhook

import (
	"context"
	"fmt"
	"strings"

	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/metrics"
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
	untrustedAuthorAutoPlanTitle   = "Plan not run automatically"
	untrustedAuthorAutoPlanMessage = "SchemaBot does not plan a PR from a fork on its own unless its author is an owner, member, or collaborator of this repository. Comment `schemabot plan` to plan this commit."
)

// holdAutoPlanForUntrustedAuthor leaves the merge gate closed for a PR that
// changes managed schema when auto-plan does not trust its author.
//
// Every database the PR changes gets a pending row at this head, so any fold
// of the aggregate, from this delivery or a later one, stays non-passing until
// a plan replaces the row with a result (MG-1, MG-2). The failing aggregate
// then tells the reader why no plan ran and how to start one. The plan
// comments an earlier head left are retired, since this head has no plan.
//
// It returns an error when the pending rows could not be stored, so a durable
// delivery retries rather than leaving the gate to a fold that cannot see the
// skip.
func (h *Handler) holdAutoPlanForUntrustedAuthor(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, headSHA string, info *ghclient.PullRequestInfo, configs []ghclient.DiscoveredConfig, source, deliveryID string) error {
	logAttrs := []any{
		"repo", repo, "pr", pr, "head_sha", headSHA,
		"author", info.User, "author_association", info.AuthorAssociation,
		"head_repo", info.HeadRepo, "databases", managedDatabaseNames(configs),
		"source", source, "delivery_id", deliveryID,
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
	messages := h.aggregateMessagesForAllEnvironments(block.message)
	if h.isRepoListenOnly(repo) || !h.config().AreChecksEnabled(repo) {
		h.logger.Info("auto-plan skip writes no check state because this deployment publishes no checks for the repository", logAttrs...)
		return nil
	}
	if err := h.markAggregatePlansPending(ctx, repo, pr, headSHA, aggregateSentinel, configs); err != nil {
		h.logger.Error("could not store pending check state for an auto-plan skipped for its author; posting the failing aggregate anyway",
			append(logAttrs, "error", err)...)
		h.postFailingAggregatesWithBlock(ctx, client, repo, pr, headSHA, messages, block)
		return fmt.Errorf("store pending check state for %s#%d at %s: %w", repo, pr, headSHA, err)
	}
	if !h.postFailingAggregatesWithBlock(ctx, client, repo, pr, headSHA, messages, block) {
		// The pending rows are stored, so any fold still blocks. Only the
		// words explaining the skip are missing from the PR.
		h.logger.Warn("auto-plan skip could not post its failing aggregate; the pending check state still blocks merge", logAttrs...)
	}
	return nil
}
