package webhook

import (
	"context"
	"fmt"
	"strings"

	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/metrics"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/action"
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
// only when an owner, member, or collaborator comments the plan command (see
// enforceTrustedForkPlan). A fork that has been deleted has no head repository,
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
	untrustedAuthorAutoPlanMessage = "Automatic plans run only on a branch of this repository, or on a fork whose author is an owner, member, or collaborator. An owner, member, or collaborator can comment `schemabot plan` to plan this commit."
)

// untrustedForkPendingSummary is the summary of the pending rows a skipped
// auto-plan leaves, which the aggregate shows in each database's Change
// column. It is display text only: nothing decides on it.
const untrustedForkPendingSummary = "Plan not generated"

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
// head must not take it back, and when every row holds one the stored state
// is folded instead. The failing aggregate and a PR comment then tell the
// reader why no plan ran and how to start one. The comment is posted once per
// commit, after the aggregate, so a re-run, a backfill, a redelivery, or a
// retry for the same commit does not repeat it. The plan comments an earlier
// head left are retired, since this head has no automatic plan.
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
	pending, err := h.markUnplannedDatabasesPending(ctx, repo, pr, headSHA, configs)
	if err != nil {
		h.logger.Error("could not store pending check state for an auto-plan skipped for its author; the delivery will retry",
			append(logAttrs, "error", err)...)
		return fmt.Errorf("store pending check state for %s#%d at %s: %w", repo, pr, headSHA, err)
	}
	if len(pending) == 0 {
		// Every row holds a result a requested plan wrote, perhaps blocked
		// since by the merge gate. Fold it, so a check re-run or the merge
		// gate's catch-up delivery publishes what is stored (MG-1).
		h.logger.Info("auto-plan skip found a plan result at this head for every database; publishing the stored check state", logAttrs...)
		followUp, err := h.updateAggregateCheckOnce(ctx, client, repo, pr, headSHA)
		h.applyAggregateFoldFollowUp(ctx, client, repo, pr, headSHA, followUp)
		if err != nil {
			h.logger.Error("auto-plan skip could not publish the stored check state; the delivery will retry", append(logAttrs, "error", err)...)
			return fmt.Errorf("fold aggregate for fork PR %s#%d at %s: %w", repo, pr, headSHA, err)
		}
		return nil
	}
	h.logger.Warn("auto-plan skipped because the PR comes from a fork whose author is not an owner, member, or collaborator of the repository", logAttrs...)
	metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
		Operation:  "auto_plan_author_gate",
		Repository: repo,
		Status:     "blocked",
	})
	h.retireStalePlanCommentsForPR(ctx, client, repo, pr, headSHA)

	// Read before posting: the failing aggregate this delivery posts is
	// stored at this head, and is what tells a later delivery for the same
	// commit that its comment already went out.
	targets := h.heldAggregateTargets(repo, pending)
	alreadyPosted, err := h.forkHoldPublishedAtHead(ctx, repo, pr, headSHA, targets)
	if err != nil {
		h.logger.Error("could not read the stored aggregate for a skipped auto-plan; the delivery will retry", append(logAttrs, "error", err)...)
		return fmt.Errorf("read stored aggregate for %s#%d at %s: %w", repo, pr, headSHA, err)
	}

	// The failing aggregate stores no blocking reason. The pending rows
	// already keep every fold from passing, and a plan someone comments
	// replaces those rows with results, which a stored aggregate block would
	// not let through.
	block := checkBlockReason{title: untrustedAuthorAutoPlanTitle, message: untrustedAuthorAutoPlanMessage, summaryIsSafeMarkup: true}
	messages := make(map[string]string, len(targets))
	for _, target := range targets {
		messages[target.environment] = block.message
	}
	if !h.postFailingAggregateTargetsWithBlock(ctx, client, repo, pr, headSHA, targets, messages, block) {
		h.logger.Error("auto-plan skip could not post its failing aggregate; the pending check state still blocks merge and the delivery will retry", logAttrs...)
		return fmt.Errorf("post failing aggregate for skipped auto-plan on %s#%d at %s", repo, pr, headSHA)
	}
	if alreadyPosted {
		h.logger.Info("fork PR comment not posted: an earlier delivery for this commit already posted it", logAttrs...)
		return nil
	}
	h.postAutoPlanNotRunComment(repo, pr, installationID, info, shouldPostComment, logAttrs)
	return nil
}

// heldAggregateTargets returns the aggregates the hold fails: with allowed
// environments configured, those of the environments that have a pending
// row, so an environment a requested plan already covers keeps its result.
// Without them, the single aggregate.
func (h *Handler) heldAggregateTargets(repo string, pending map[string]bool) []aggregateCheckTarget {
	all := h.aggregateCheckTargetsForRepo(repo)
	if len(all) == 1 && all[0].environment == aggregateSentinel {
		return all
	}
	held := make([]aggregateCheckTarget, 0, len(all))
	for _, target := range all {
		if pending[storage.CanonicalKey(target.environment)] {
			held = append(held, target)
		}
	}
	if len(held) == 0 {
		// A pending row outside every published environment would leave
		// nothing to fail. Fail every aggregate rather than none.
		h.logger.Warn("no aggregate environment matched the pending fork PR rows; failing every aggregate", "repo", repo)
		return all
	}
	return held
}

// forkHoldPublishedAtHead reports whether every aggregate in targets already holds a
// failing Check Run posted for headSHA with no stored block, which is what
// the hold leaves once its aggregate is posted. A plan or a fold at the head
// replaces it.
func (h *Handler) forkHoldPublishedAtHead(ctx context.Context, repo string, pr int, headSHA string, targets []aggregateCheckTarget) (bool, error) {
	for _, target := range targets {
		stored, err := h.service.Storage().Checks().Get(ctx, repo, pr, target.environment, aggregateSentinel, aggregateSentinel)
		if err != nil {
			return false, fmt.Errorf("read stored aggregate %q: %w", target.name, err)
		}
		if stored == nil || stored.HeadSHA != headSHA || stored.CheckRunID == 0 ||
			stored.Conclusion != checkConclusionFailure || stored.BlockingReason != "" {
			return false, nil
		}
	}
	return true, nil
}

// postAutoPlanNotRunComment posts the Plan Not Generated comment when the
// push changed schema files.
func (h *Handler) postAutoPlanNotRunComment(repo string, pr int, installationID int64, info *ghclient.PullRequestInfo, shouldPostComment func() bool, logAttrs []any) {
	if !shouldPostComment() {
		h.logger.Info("fork PR comment suppressed by comment cadence: the push changed no schema files", logAttrs...)
		return
	}
	h.postComment(repo, pr, installationID, templates.RenderAutoPlanNotRunForFork(forkPRData(info)))
}

// markUnplannedDatabasesPending stores a pending row for every database and
// environment the PR changes that has no plan result at headSHA, and returns
// the environments, canonically keyed, with a row that waits for a plan.
func (h *Handler) markUnplannedDatabasesPending(ctx context.Context, repo string, pr int, headSHA string, configs []ghclient.DiscoveredConfig) (map[string]bool, error) {
	planned, err := h.plannedAtHead(ctx, repo, pr, headSHA)
	if err != nil {
		return nil, err
	}
	pending := make(map[string]bool)
	for _, cfg := range configs {
		environments, err := h.configuredDatabaseEnvironments(cfg.Config.Database)
		if err != nil {
			return pending, err
		}
		dbType := string(cfg.Config.GetType())
		for _, env := range environments {
			if !h.service.Config().IsEnvironmentAllowed(env) {
				continue
			}
			row, err := h.service.Storage().Checks().Get(ctx, repo, pr, env, dbType, cfg.Config.Database)
			if err != nil {
				return pending, fmt.Errorf("read stored check state for %s in %s: %w", cfg.Config.Database, env, err)
			}
			if hasPlanResultAtHead(row, headSHA, planned[newPlannedSlot(env, dbType, cfg.Config.Database)]) {
				continue
			}
			if err := h.service.Storage().Checks().MarkPlanPending(ctx, &storage.Check{
				Repository: repo, PullRequest: pr, HeadSHA: headSHA, Environment: env,
				DatabaseType: dbType, DatabaseName: cfg.Config.Database,
				ChangeSummary: untrustedForkPendingSummary,
			}); err != nil {
				return pending, err
			}
			pending[storage.CanonicalKey(env)] = true
		}
	}
	return pending, nil
}

// plannedSlot names one database in one environment, canonically keyed as
// storage keys plans and check state.
type plannedSlot struct{ environment, databaseType, database string }

func newPlannedSlot(environment, databaseType, database string) plannedSlot {
	return plannedSlot{storage.CanonicalKey(environment), storage.CanonicalKey(databaseType), storage.CanonicalKey(database)}
}

// plannedAtHead returns the databases a stored plan covers at headSHA.
func (h *Handler) plannedAtHead(ctx context.Context, repo string, pr int, headSHA string) (map[plannedSlot]bool, error) {
	plans, err := h.service.Storage().Plans().GetByPR(ctx, repo, pr)
	if err != nil {
		return nil, fmt.Errorf("read stored plans for %s#%d: %w", repo, pr, err)
	}
	planned := make(map[plannedSlot]bool)
	for _, plan := range plans {
		if plan.HeadSHA == headSHA {
			planned[newPlannedSlot(plan.Environment, plan.DatabaseType, plan.Database)] = true
		}
	}
	return planned, nil
}

// hasPlanResultAtHead reports whether stored check state holds a plan's
// result for headSHA, rather than a placeholder that waits for a plan. A
// placeholder is a completed action_required row with no block, and no plan
// is stored for it at the head. Any other row at the head is a plan's result,
// or a block written over one.
func hasPlanResultAtHead(row *storage.Check, headSHA string, plannedAtHead bool) bool {
	if row == nil || row.HeadSHA != headSHA {
		return false
	}
	return plannedAtHead || !awaitsPlan(row)
}

// awaitsPlan reports whether a row has the shape MarkPlanPending writes.
func awaitsPlan(row *storage.Check) bool {
	return row.Status == checkStatusCompleted && row.Conclusion == checkConclusionActionRequired && row.BlockingReason == ""
}

// enforceTrustedForkPlan refuses a plan command on a PR from a fork whose
// author the repository does not trust, unless an owner, member, or
// collaborator commented it (AZ-16). Such a PR is never planned on its own,
// and this is what keeps its author from starting the plan themselves,
// whether or not PR command authorization is on.
//
// commenterAssociation is the comment's author_association from the
// issue_comment delivery. A trusted commenter plans any PR, so the gate reads
// the PR only for anyone else. The PR's author is never let through by this:
// GitHub reports the same association for their comment as for their PR, and
// an untrusted PR's is not trusted. A command App's comment carries no owner,
// member, or collaborator association, so an App does not plan such a PR
// either. A PR fetch failure blocks the plan (fail closed) and comments that
// the source could not be verified.
func (h *Handler) enforceTrustedForkPlan(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, installationID int64, environment, database, requestedBy, commenterAssociation string) (blocked bool) {
	if trustedAutoPlanAuthorAssociations[commenterAssociation] {
		return false
	}
	prInfo, err := client.FetchPullRequest(ctx, repo, pr)
	if err != nil {
		h.logger.Error("failed to fetch the PR for the fork plan gate; blocking the plan",
			"repo", repo, "pr", pr, "environment", environment, "database", database, "requested_by", requestedBy, "error", err)
		h.postCommandError(repo, pr, installationID, action.Plan, environment, requestedBy, "Could not verify where the pull request comes from, so the plan was blocked. Retry, and see server logs if it persists.")
		return true
	}
	if autoPlanAuthorTrusted(prInfo) {
		return false
	}
	h.logger.Warn("plan command refused: the PR comes from a fork whose author is not an owner, member, or collaborator, and the commenter is not one either",
		"repo", repo, "pr", pr, "environment", environment, "database", database,
		"requested_by", requestedBy, "commenter_association", commenterAssociation,
		"author", prInfo.User, "author_association", prInfo.AuthorAssociation, "head_repo", prInfo.HeadRepo)
	h.postComment(repo, pr, installationID, templates.RenderPlanBlockedForkPR(environment, requestedBy, forkPRData(prInfo)))
	return true
}
