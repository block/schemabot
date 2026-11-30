package webhook

import (
	"context"
	"fmt"
	"slices"
	"strings"

	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/storage"
)

// mergeGroupAdmission is what the checks on a merge queue commit are decided
// from: the pull request the merge group was built for and that pull
// request's stored check state, read once per delivery.
//
// Branch protection lets a pull request into the queue only while its PR-head
// check passes, but the queue then tests the merge group commit, not the PR
// head. Stored check state can turn blocking after the pull request entered:
// a re-plan after another apply finds it would change the schema again, a plan
// fails, or an apply starts. The merge group's checks therefore read the
// stored state again rather than pass on the strength of the entry.
type mergeGroupAdmission struct {
	repo    string
	headSHA string
	// pr is 0 when the merge group's branch names no pull request, which
	// blocks every check on the commit: the state to read cannot be found.
	pr     int
	checks []*storage.Check
}

// loadMergeGroupAdmission reads the stored check state of the pull request a
// merge group was built for. A branch that names no pull request is not an
// error: the admission it returns blocks every check, and retrying the
// delivery would read the same branch. A storage failure is an error, so the
// caller retries rather than post a check it could not decide.
func (h *Handler) loadMergeGroupAdmission(ctx context.Context, repo, headSHA string, pr int) (mergeGroupAdmission, error) {
	admission := mergeGroupAdmission{repo: repo, headSHA: headSHA, pr: pr}
	if pr <= 0 {
		h.logger.Error("merge queue checks will block this merge group: its branch names no pull request, so SchemaBot cannot read the stored check state it would pass on",
			"repo", repo, "head_sha", headSHA)
		admission.pr = 0
		return admission, nil
	}
	if h.service == nil || h.service.Storage() == nil {
		return admission, fmt.Errorf("storage unavailable to read stored check state for merge group %s@%s (PR %d)", repo, headSHA, pr)
	}
	checks, err := h.service.Storage().Checks().GetByPR(ctx, repo, pr)
	if err != nil {
		return admission, fmt.Errorf("read stored check state for merge group %s@%s (PR %d): %w", repo, headSHA, pr, err)
	}
	admission.checks = checks
	return admission, nil
}

// mergeGroupBlock says why one aggregate check on a merge queue commit blocks.
// A zero value means the check passes.
type mergeGroupBlock struct {
	// reason is for the logs: it names the stored state that decided the block.
	reason string
	// databases are the queued pull request's databases whose stored state
	// keeps the aggregate from passing, for the check summary.
	databases []string
}

func (b mergeGroupBlock) blocks() bool {
	return b.reason != ""
}

// decide reports whether the aggregate check for environment may pass on the
// merge queue commit. It reads two records, because each can block where the
// other still passes:
//
//   - The stored aggregate is the PR-head check's own result. Its fold took in
//     what the stored rows cannot show, such as other deployments' Check Runs
//     and rows recorded for an older commit, so a blocking reason or any result
//     other than a completed success blocks.
//   - The per-database rows can turn blocking after that fold published: the
//     merge gate fails a row closed when it cannot re-plan the PR, and a plan
//     or apply moves a row to in progress. Each row is read as stored, whatever
//     commit it was recorded for. A row from an older commit was already judged
//     by the PR-head check that let the pull request into the queue, and a push
//     to the pull request removes it from the queue.
//
// A pull request with no stored state at all changes no schema, and its
// PR-head check passed without any, so it passes here too.
func (h *Handler) decide(ctx context.Context, a mergeGroupAdmission, environment string) mergeGroupBlock {
	if a.pr == 0 {
		return mergeGroupBlock{reason: "the merge group's branch names no pull request"}
	}
	aggregate := storedAggregateFor(a.checks, environment)
	if aggregate != nil && aggregate.BlockingReason != "" {
		return mergeGroupBlock{reason: "the stored aggregate carries blocking reason " + aggregate.BlockingReason}
	}
	if aggregate != nil && !storedCheckPasses(aggregate) {
		return mergeGroupBlock{reason: fmt.Sprintf("the stored aggregate is %s with conclusion %q", aggregate.Status, aggregate.Conclusion)}
	}
	rows := storedContributionsFor(a.checks, environment)
	stopped := h.stoppedAppliesForPR(ctx, a.repo, a.pr, rows)
	conclusion, status := computeAggregate(rows, stopped)
	if status == checkStatusCompleted && conclusion == checkConclusionSuccess {
		return mergeGroupBlock{}
	}
	var holding []*storage.Check
	for _, c := range rows {
		if !storedCheckPasses(c) || failsAggregate(c) {
			holding = append(holding, c)
		}
	}
	return mergeGroupBlock{
		reason:    fmt.Sprintf("the per-database rows fold to %s with conclusion %q", status, conclusion),
		databases: databasesOf(holding),
	}
}

// storedAggregateFor returns the stored aggregate row for environment
// (aggregateSentinel for a deployment that does not gate environments), or nil
// when none is stored.
func storedAggregateFor(checks []*storage.Check, environment string) *storage.Check {
	for _, c := range checks {
		if isAggregateCheck(c) && c.Environment == environment {
			return c
		}
	}
	return nil
}

// storedContributionsFor returns the per-database rows the aggregate for
// environment folds: every non-aggregate row for a deployment that does not
// gate environments, otherwise the rows for that environment.
func storedContributionsFor(checks []*storage.Check, environment string) []*storage.Check {
	if environment != aggregateSentinel {
		return filterChecksByEnvironment(checks, environment)
	}
	var rows []*storage.Check
	for _, c := range checks {
		if !isAggregateCheck(c) {
			rows = append(rows, c)
		}
	}
	return rows
}

// storedCheckPasses reports whether a stored row is concluded successful.
func storedCheckPasses(c *storage.Check) bool {
	return c.Status == checkStatusCompleted && c.Conclusion == checkConclusionSuccess
}

// databasesOf returns the sorted, distinct database names of rows.
func databasesOf(rows []*storage.Check) []string {
	var names []string
	for _, c := range rows {
		if c.DatabaseName != "" && !slices.Contains(names, c.DatabaseName) {
			names = append(names, c.DatabaseName)
		}
	}
	slices.Sort(names)
	return names
}

// mergeGroupCheckRunOptions decides the aggregate Check Run for target on the
// merge queue commit and logs the decision.
func (h *Handler) mergeGroupCheckRunOptions(ctx context.Context, a mergeGroupAdmission, target aggregateCheckTarget) ghclient.CheckRunOptions {
	block := h.decide(ctx, a, target.environment)
	if !block.blocks() {
		h.logger.Info("merge queue check will pass: the queued pull request's stored check state still passes",
			"repo", a.repo, "pr", a.pr, "head_sha", a.headSHA,
			"check_name", target.name, "environment", target.environment)
		return aggregateCheckRunOptions(target, mergeGroupPassContent(a.pr), checkConclusionSuccess)
	}
	h.logger.Warn("merge queue check will block this merge group, removing the pull request from the queue: its stored check state no longer passes",
		"repo", a.repo, "pr", a.pr, "head_sha", a.headSHA,
		"check_name", target.name, "environment", target.environment,
		"reason", block.reason, "databases", block.databases)
	return aggregateCheckRunOptions(target, mergeGroupBlockedContent(a.pr, block.databases), checkConclusionFailure)
}

// mergeGroupPassContent is the Check Run content for a merge queue commit whose
// queued pull request's stored check state still passes.
func mergeGroupPassContent(pr int) passingAggregateCheckContent {
	return passingAggregateCheckContent{
		operation: mergeGroupCheckOperation,
		title:     "Schema checks still pass",
		summary:   fmt.Sprintf("SchemaBot read the stored check state of #%d when this merge group was built. Nothing in it blocks the merge.", pr),
	}
}

// mergeGroupBlockedContent is the Check Run content for a merge queue commit
// whose queued pull request's checks no longer pass, or whose pull request
// could not be identified (pr is 0).
func mergeGroupBlockedContent(pr int, databases []string) passingAggregateCheckContent {
	if pr == 0 {
		return passingAggregateCheckContent{
			operation: mergeGroupCheckOperation,
			title:     "Schema checks could not be read",
			summary: "SchemaBot could not tell which pull request this merge group was built for, " +
				"so it cannot confirm that pull request's schema checks still pass. The server logs name the merge group.",
		}
	}
	summary := fmt.Sprintf("SchemaBot's checks on #%d stopped passing after it entered the merge queue, so this merge group cannot merge.", pr)
	if len(databases) > 0 {
		quoted := make([]string, len(databases))
		for i, name := range databases {
			quoted[i] = "`" + sanitizeSummaryCell(name) + "`"
		}
		summary += " Blocking: " + strings.Join(quoted, ", ") + "."
	}
	summary += " Resolve the checks on the pull request, then add it to the queue again."
	return passingAggregateCheckContent{
		operation: mergeGroupCheckOperation,
		title:     "Schema checks no longer pass",
		summary:   summary,
	}
}
