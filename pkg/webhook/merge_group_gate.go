package webhook

import (
	"context"
	"fmt"
	"strings"

	"github.com/block/schemabot/pkg/checkstate"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/metrics"
	"github.com/block/schemabot/pkg/storage"
)

// mergeGroup is the part of a merge_group delivery that decides its check: the
// repository, the merge group's head commit, and the full ref that names the
// queued pull request the group was built for.
type mergeGroup struct {
	repo, headSHA, headRef string
}

// queuedPullRequest is the pull request a merge group was built for and its
// stored check rows. number is 0 when the group's ref names no pull request.
// targetExcluded is true when skip_unrequired_branches excludes the pull
// request's target branch, so SchemaBot publishes no check for it.
type queuedPullRequest struct {
	repo           string
	number         int
	rows           []*storage.Check
	targetExcluded bool
}

// mergeGroupVerdict is what a queued pull request's stored check state says
// about the merge group built for it. It carries no GitHub types: the decision
// reads stored rows only, and postMergeGroupChecks turns it into a Check Run.
type mergeGroupVerdict struct {
	passes  bool
	title   string
	summary string
}

// postMergeGroupChecks publishes, on the merge group's head commit, the outcome
// the PR-head aggregate fold gives the pull request the group was built for
// (MG-1, MG-6). It reads that pull request's stored check state once and adds
// no GitHub request beyond the environment coverage reads and the Check Run
// lookup and write the merge group check always made.
//
// The group's head_ref names the queued pull request. Each queued pull request
// has its own merge group, built on the groups ahead of it, so the pull request
// the ref names is the one whose state this group's check reports. A ref that
// names no pull request fails the check closed: with the pull request unknown,
// nothing shows its state is safe to merge.
//
// A check that does not pass is published as completed and failing. Nothing
// updates a merge group's check after this delivery, so an in-progress run
// would hold the queue until its timeout, while a failing run ejects the entry
// at once and its summary says what to fix before queueing the pull request
// again.
func (h *Handler) postMergeGroupChecks(ctx context.Context, client *ghclient.InstallationClient, group mergeGroup) error {
	operation := mergeGroupCheckContent().operation
	targets, err := h.passingAggregateCheckTargets(ctx, client, group.repo, group.headSHA, operation)
	if err != nil {
		return err
	}
	queued, err := h.loadQueuedPullRequest(ctx, client, group)
	if err != nil {
		return err
	}
	if queued.targetExcluded {
		return nil
	}
	for _, target := range targets {
		verdict := h.mergeGroupVerdictFor(ctx, queued, target)
		h.logger.Info("merge group verdict from stored check state",
			"repo", group.repo, "pr", queued.number, "head_sha", group.headSHA, "check_name", target.name,
			"environment", target.environment, "passes", verdict.passes)
		write := aggregateHeadWrite{
			repo: group.repo, headSHA: group.headSHA, operation: operation,
			target: target, opts: mergeGroupCheckRunOptions(target, verdict),
		}
		if err := h.publishAggregateOnHead(ctx, client, write); err != nil {
			return err
		}
	}
	return nil
}

// loadQueuedPullRequest reads the stored check rows of the pull request the
// merge group's head_ref names. A ref that names none loads nothing and
// returns number 0, which the verdict fails closed on. A failed read is an
// error, so no check is published on state SchemaBot could not read.
//
// A pull request whose target branch skip_unrequired_branches excludes loads
// no rows and is marked targetExcluded. The PR-head publishers record no
// check state for it, so a check here could only fail with a remedy that
// cannot clear it, on a branch that does not require the check.
func (h *Handler) loadQueuedPullRequest(ctx context.Context, client *ghclient.InstallationClient, group mergeGroup) (queuedPullRequest, error) {
	number := ghclient.MergeQueuePRFromRef(group.headRef)
	if number == 0 {
		h.logger.Warn("merge_group head_ref names no pull request; the merge group check will fail closed",
			"repo", group.repo, "head_sha", group.headSHA, "head_ref", group.headRef)
		return queuedPullRequest{repo: group.repo}, nil
	}
	excluded, err := h.queuedPullRequestTargetExcluded(ctx, client, group, number)
	if err != nil {
		return queuedPullRequest{}, err
	}
	if excluded {
		return queuedPullRequest{repo: group.repo, number: number, targetExcluded: true}, nil
	}
	rows, err := h.service.Storage().Checks().GetByPR(ctx, group.repo, number)
	if err != nil {
		return queuedPullRequest{}, fmt.Errorf("read stored check state of queued %s#%d for merge group %s: %w", group.repo, number, group.headSHA, err)
	}
	return queuedPullRequest{repo: group.repo, number: number, rows: rows}, nil
}

// queuedPullRequestTargetExcluded reports whether skip_unrequired_branches
// excludes the target branch of queued pull request pr, as the PR-head
// publishers decide it (evaluatePRTarget). With the setting off, no target is
// excluded and nothing is read. A failed read is an error, so no check is
// published until SchemaBot can tell whether the branch requires it.
func (h *Handler) queuedPullRequestTargetExcluded(ctx context.Context, client *ghclient.InstallationClient, group mergeGroup, pr int) (bool, error) {
	if !h.skipsUnrequiredBranches() {
		return false, nil
	}
	info, err := client.FetchPullRequest(ctx, group.repo, pr)
	if err != nil {
		return false, fmt.Errorf("read queued %s#%d to check its target branch for merge group %s: %w", group.repo, pr, group.headSHA, err)
	}
	decision, err := h.evaluatePRTarget(ctx, client, group.repo, info)
	if err != nil {
		return false, fmt.Errorf("check the target branch of queued %s#%d for merge group %s: %w", group.repo, pr, group.headSHA, err)
	}
	if decision.Eligible {
		return false, nil
	}
	h.logger.Info("merge group check not published: the queued pull request targets a branch that does not require SchemaBot's check",
		"repo", group.repo, "pr", pr, "head_sha", group.headSHA, "head_ref", group.headRef, "effective_target", decision.Target)
	metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
		Operation:  mergeGroupCheckContent().operation,
		Repository: group.repo,
		Status:     "skipped",
	})
	return true, nil
}

// mergeGroupVerdictFor decides whether the queued pull request, from its stored
// rows, may pass target's check.
//
// The check passes only when the pull request's stored aggregate for the
// environment is a completed success with no guard block, and the
// per-database rows still fold to a success on the commit that aggregate was
// published for. Either alone could be stale: the aggregate is the last
// published fold, which can lag a row changed since, and the rows alone leave
// out participant results the aggregate folded in.
func (h *Handler) mergeGroupVerdictFor(ctx context.Context, queued queuedPullRequest, target aggregateCheckTarget) mergeGroupVerdict {
	pr := queued.number
	if pr == 0 {
		return blockedMergeGroupVerdict("SchemaBot cannot tell which pull request this merge group was built for.\n\n" +
			"Remove the pull request from the merge queue and add it again. If this keeps happening, the SchemaBot server log records the merge group ref it received.")
	}
	aggregate := storedAggregateForEnvironment(queued.rows, target.environment)
	if aggregate == nil {
		return blockedMergeGroupVerdict(fmt.Sprintf("SchemaBot has no stored check state for pull request #%d.\n\n"+
			"Push a commit to the pull request so SchemaBot records its check state, then add it to the merge queue again.", pr))
	}
	tenant := h.deploymentTenant()
	if guardBlockHoldsAggregate(aggregate) {
		return diagnosedMergeGroupVerdict(queued, checkstate.Diagnose(aggregate, aggregate.HeadSHA, nil, "", tenant))
	}
	if passes, title, summary := h.foldQueuedRows(ctx, queued, target.environment, aggregate.HeadSHA); !passes {
		return blockedMergeGroupVerdict(fmt.Sprintf("SchemaBot's check on pull request #%d is not passing: %s.\n\n%s\n\n"+
			"Resolve this on the pull request, then add it to the merge queue again.", pr, title, summary))
	}
	if !isPassingOutcome(aggregate.Status, aggregate.Conclusion) {
		return diagnosedMergeGroupVerdict(queued, checkstate.Diagnose(aggregate, aggregate.HeadSHA, nil, "", tenant))
	}
	return mergeGroupVerdict{
		passes:  true,
		title:   mergeGroupCheckContent().title,
		summary: fmt.Sprintf("SchemaBot's check on queued pull request #%d passes, and its stored check state agrees.", pr),
	}
}

// foldQueuedRows folds the queued pull request's stored rows for environment
// on headSHA as its own SchemaBot check folds them (currentContributions): a
// real environment also waits on the earlier environments it depends on
// (withLocalPrerequisites). It returns whether the fold passes, and the title
// and summary that check would show.
func (h *Handler) foldQueuedRows(ctx context.Context, queued queuedPullRequest, environment, headSHA string) (passes bool, title, summary string) {
	rows := perDatabaseRowsForEnvironment(queued.rows, environment)
	if environment != aggregateSentinel {
		rows = h.withLocalPrerequisites(rows, perDatabaseRowsForEnvironment(queued.rows, aggregateSentinel), environment, queued.repo, queued.number, headSHA)
	}
	contributions, staleCount, stopped, conclusion, status := h.aggregateOutcome(ctx, queued.repo, queued.number, headSHA, rows)
	render := aggregateRender{
		Status:             status,
		Conclusion:         conclusion,
		Contributions:      ownContributions(contributions),
		Stopped:            stopped,
		PrerequisiteNotice: prerequisiteSummary(contributions, h.aggregateCheckNameForRepo(queued.repo), queued.repo, headSHA),
		Tenant:             h.deploymentTenant(),
	}
	render.AwaitingCurrentCommit = staleCount > 0 && status == checkStatusInProgress && !anyInProgressOnCommit(rows, headSHA)
	title, summary = render.text()
	return isPassingOutcome(status, conclusion), title, summary
}

// diagnosedMergeGroupVerdict blocks the merge group with what the stored
// aggregate's diagnosis says. The diagnosis's remedy can point at rows or a
// summary only the pull request's own SchemaBot check shows, so the verdict
// sends the reader to that check instead.
func diagnosedMergeGroupVerdict(queued queuedPullRequest, d checkstate.Disposition) mergeGroupVerdict {
	return blockedMergeGroupVerdict(fmt.Sprintf("SchemaBot's check on pull request #%d is not passing. %s\n\n"+
		"Open SchemaBot's check on [pull request #%d](https://github.com/%s/pull/%d/checks) for what failed and how to fix it. Then add the pull request to the merge queue again.",
		queued.number, d.Summary, queued.number, queued.repo, queued.number))
}

// blockedMergeGroupVerdict is a failing merge group check whose summary says
// what is wrong and what to do.
func blockedMergeGroupVerdict(summary string) mergeGroupVerdict {
	if len(summary) > maxCheckRunTextLength {
		summary = strings.ToValidUTF8(summary[:maxCheckRunTextLength], "")
	}
	return mergeGroupVerdict{title: "Queued pull request is not ready to merge", summary: summary}
}

// storedAggregateForEnvironment returns the stored aggregate row for
// environment, or nil when the pull request has none.
func storedAggregateForEnvironment(rows []*storage.Check, environment string) *storage.Check {
	for _, c := range rows {
		if isAggregateCheck(c) && c.Environment == environment {
			return c
		}
	}
	return nil
}

// perDatabaseRowsForEnvironment returns the per-database rows an environment's
// aggregate folds. The unscoped aggregate folds every row.
func perDatabaseRowsForEnvironment(rows []*storage.Check, environment string) []*storage.Check {
	var perDatabase []*storage.Check
	for _, c := range rows {
		if foldsIntoAggregate(c, environment) {
			perDatabase = append(perDatabase, c)
		}
	}
	return perDatabase
}

// foldsIntoAggregate reports whether the stored row is a per-database row the
// environment's aggregate folds.
func foldsIntoAggregate(c *storage.Check, environment string) bool {
	if isAggregateCheck(c) {
		return false
	}
	return environment == aggregateSentinel || c.Environment == environment
}

// mergeGroupCheckRunOptions is the Check Run a verdict publishes for target.
func mergeGroupCheckRunOptions(target aggregateCheckTarget, verdict mergeGroupVerdict) ghclient.CheckRunOptions {
	conclusion := checkConclusionFailure
	if verdict.passes {
		conclusion = checkConclusionSuccess
	}
	return ghclient.CheckRunOptions{
		Name:       target.name,
		Status:     checkStatusCompleted,
		Conclusion: conclusion,
		Output:     &ghclient.CheckRunOutput{Title: verdict.title, Summary: verdict.summary},
	}
}
