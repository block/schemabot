package webhook

import (
	"context"
	"fmt"
	"slices"
	"strings"

	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/metrics"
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
	// pr is 0 when neither the merge group's branch nor the merge queue
	// names the pull request. Every check on the commit then passes without
	// reading stored state (MG-16): SchemaBot has no claim on a pull request
	// it cannot identify, and that pull request's own check had to pass
	// before it entered the queue.
	pr     int
	checks []*storage.Check
}

// loadMergeGroupAdmission reads the stored check state of the pull request a
// merge group was built for. A pull request that could not be identified is
// not an error: the admission it returns passes every check, and retrying the
// delivery would find the same nothing. A storage failure is an error, so the
// caller retries rather than post a check it could not decide.
// headRef is the merge group's branch, for the logs; the backfill, which reads
// the pull request from the queue listing instead, passes "".
func (h *Handler) loadMergeGroupAdmission(ctx context.Context, repo, headSHA, headRef string, pr int) (mergeGroupAdmission, error) {
	admission := mergeGroupAdmission{repo: repo, headSHA: headSHA, pr: pr}
	if pr <= 0 {
		h.logger.Error("merge queue checks will pass this merge group without reading stored check state: neither its branch nor the merge queue names its pull request",
			"repo", repo, "head_sha", headSHA, "head_ref", headRef)
		metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
			Operation:  mergeGroupCheckOperation,
			Repository: repo,
			Status:     "unidentified",
		})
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
// The rows include each earlier environment's rows that the environment
// waits on, as the PR-head check folds them, so a staging plan that turned
// blocking also blocks the production check.
//
// A pull request with no per-database stored state and no stored aggregate
// that blocks changes no schema, and its PR-head check passed without any, so
// it passes here too, as does a merge group whose pull request could not be
// identified (MG-16). A blocking stored aggregate fails the check even with no
// per-database rows: a source policy refusal, a failed plan, and an unverified
// scope each store one without writing any row. A pull request
// with per-database rows but no stored aggregate for the environment blocks: every
// PR-head check SchemaBot publishes stores its aggregate, so the missing one
// means the environment's check was never decided for this pull request, for
// example because coverage gained the environment after it entered the queue.
//
// Whether an in-progress row is held by a stopped apply only changes how the
// PR-head check renders it; either way the row blocks, so decide reads no
// applies.
func (h *Handler) decide(a mergeGroupAdmission, environment string) mergeGroupBlock {
	if a.pr == 0 {
		return mergeGroupBlock{}
	}
	aggregate := storedAggregateFor(a.checks, environment)
	if aggregate == nil && hasDatabaseRows(a.checks) {
		return mergeGroupBlock{reason: "the pull request has per-database stored state but no stored aggregate for this environment", databases: databasesOf(a.checks)}
	}
	if aggregate != nil && aggregate.BlockingReason != "" {
		return mergeGroupBlock{reason: "the stored aggregate carries blocking reason " + aggregate.BlockingReason}
	}
	if aggregate != nil && !storedCheckPasses(aggregate) {
		return mergeGroupBlock{reason: fmt.Sprintf("the stored aggregate is %s with conclusion %q", aggregate.Status, aggregate.Conclusion)}
	}
	rows := h.storedContributionsFor(a, environment)
	conclusion, status := computeAggregate(rows, nil)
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
// gate environments, otherwise the rows for that environment plus the earlier
// environments' rows it waits on.
func (h *Handler) storedContributionsFor(a mergeGroupAdmission, environment string) []*storage.Check {
	var stored []*storage.Check
	for _, c := range a.checks {
		if !isAggregateCheck(c) {
			stored = append(stored, c)
		}
	}
	if environment == aggregateSentinel {
		return stored
	}
	return append(filterChecksByEnvironment(stored, environment), h.earlierEnvironmentRows(a, stored, environment)...)
}

// earlierEnvironmentRows returns the rows from earlier environments that the
// aggregate for environment waits on and that do not pass: a stored row that
// is in progress or failed, or a placeholder for an earlier environment where
// no row is stored yet.
//
// CheckRowsForEnvironment drops an earlier row that passed on the commit it is
// given. The PR-head publisher gives it the PR head, so a passing row from an
// older commit still waits there. Here it is given no commit, and a passing
// row is dropped by its own result instead, whatever commit it was recorded
// for, for the same reason decide does not re-judge an older passing row in
// the environment itself.
func (h *Handler) earlierEnvironmentRows(a mergeGroupAdmission, stored []*storage.Check, environment string) []*storage.Check {
	var rows []*storage.Check
	for _, c := range h.service.Config().CheckRowsForEnvironment(stored, environment, a.repo, a.pr, "") {
		if c.Environment == environment {
			continue
		}
		if storedCheckPasses(c) && c.BlockingReason == "" {
			continue
		}
		rows = append(rows, c)
	}
	return rows
}

// storedCheckPasses reports whether a stored row is concluded successful.
func storedCheckPasses(c *storage.Check) bool {
	return c.Status == checkStatusCompleted && c.Conclusion == checkConclusionSuccess
}

// databasesOf returns the sorted, distinct database names of the per-database
// rows in rows.
func databasesOf(rows []*storage.Check) []string {
	var names []string
	for _, c := range rows {
		if isAggregateCheck(c) {
			continue
		}
		if c.DatabaseName != "" && !slices.Contains(names, c.DatabaseName) {
			names = append(names, c.DatabaseName)
		}
	}
	slices.Sort(names)
	return names
}

// hasDatabaseRows reports whether checks hold any per-database row, the state
// SchemaBot records only for a pull request that changes schema. Stored
// aggregates alone, such as the passing ones a pull request with no schema
// change gets on its head commit, do not count (MG-16).
func hasDatabaseRows(checks []*storage.Check) bool {
	return slices.ContainsFunc(checks, func(c *storage.Check) bool { return !isAggregateCheck(c) })
}

// mergeGroupCheckRunOptions decides the aggregate Check Run for target on the
// merge queue commit and logs the decision.
func (h *Handler) mergeGroupCheckRunOptions(a mergeGroupAdmission, target aggregateCheckTarget) ghclient.CheckRunOptions {
	block := h.decide(a, target.environment)
	if a.pr == 0 {
		h.logger.Warn("merge queue check will pass: SchemaBot could not identify the queued pull request, so it has no stored check state to block on",
			"repo", a.repo, "head_sha", a.headSHA,
			"check_name", target.name, "environment", target.environment)
		return aggregateCheckRunOptions(target, mergeGroupPassContent(0), checkConclusionSuccess)
	}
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
	if pr == 0 {
		return passingAggregateCheckContent{
			operation: mergeGroupCheckOperation,
			title:     "No schema checks to read",
			summary:   "SchemaBot could not tell which pull request this merge group was built for, so it has no stored check state to read. That pull request's own SchemaBot check had to pass before it entered the queue.",
		}
	}
	return passingAggregateCheckContent{
		operation: mergeGroupCheckOperation,
		title:     "Schema checks still pass",
		summary:   fmt.Sprintf("SchemaBot read the stored check state of #%d when this merge group was built. Nothing in it blocks the merge.", pr),
	}
}

// mergeGroupBlockedContent is the Check Run content for a merge queue commit
// whose queued pull request's checks no longer pass.
func mergeGroupBlockedContent(pr int, databases []string) passingAggregateCheckContent {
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
