package webhook

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/metrics"
	"github.com/block/schemabot/pkg/storage"
)

// planCommentSlot identifies the stream of plan comments a posted comment
// belongs to — one database on one PR — plus the head and environments the
// comment renders. Comments in the same slot supersede each other per
// planCommentSupersedes; manual and auto-plan comments share the slot.
type planCommentSlot struct {
	Database     string
	DatabaseType string
	Environments []string
	HeadSHA      string
	// UpToDate records that the comment shows nothing to act on, so a later
	// plan can tell whether the comment still matches its outcome.
	UpToDate bool
	// BaseSchemaNotice records that the comment warns the base branch has
	// newer changes to the schema, or that it could not check, so a later plan
	// can tell whether the comment still says the same about the base.
	BaseSchemaNotice bool
	// PlanIDs names the stored plans the comment renders, which are recorded
	// as shown once the comment posts.
	PlanIDs []string
	// UnlessNewerPlanThan, when set, is the stored plan the comment renders,
	// and the comment posts only while no plan of the same database and
	// environment stored after it has begun posting its own comment. The
	// check is the same storage operation that records the comment as about
	// to post (see publishPlans), so a plan that a newer one made obsolete
	// never posts last and retires the newer comment, and a comment whose
	// claim cannot be made does not post.
	UnlessNewerPlanThan *storage.Plan
}

// environmentScope canonicalizes the slot's environments (sorted,
// comma-joined) so the same set always compares equal regardless of the
// order the caller assembled it in.
func (s planCommentSlot) environmentScope() string {
	envs := append([]string(nil), s.Environments...)
	sort.Strings(envs)
	return strings.Join(envs, ",")
}

// soleEnvironment is the environment the slot's plan comment is about when it
// covers exactly one, and empty when it covers several, so a CLI hint for the
// comment scopes to an environment only when one is unambiguous.
func (s planCommentSlot) soleEnvironment() string {
	if len(s.Environments) != 1 {
		return ""
	}
	return s.Environments[0]
}

// postTrackedPlanComment posts a plan comment, records it in plan_comments,
// and retires the prior comments in the same slot that it supersedes.
// Tracking and retirement failures never affect the posted comment: every
// failure mode here leaves extra comments visible on the PR, never a hidden
// or lost record.
func (h *Handler) postTrackedPlanComment(repo string, pr int, installationID int64, slot planCommentSlot, body string) {

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	client, err := h.clientForRepo(repo, installationID)
	if err != nil {
		h.logger.Error("failed to create GitHub client for plan comment",
			"repo", repo, "pr", pr, "installation_id", installationID, "error", err)
		return
	}

	verifyStart := time.Now()
	info, err := client.FetchPullRequestNoCache(ctx, repo, pr)
	if err != nil {
		h.logger.Error("could not verify plan comment target", "repo", repo, "pr", pr, "error", err)
		return
	}
	decision, err := h.evaluatePRTarget(ctx, client, repo, info)
	if err != nil {
		h.logger.Error("could not verify plan comment eligibility", "repo", repo, "pr", pr, "error", err)
		return
	}
	if !decision.Eligible {
		h.logger.Info("skipping plan comment because PR target is excluded",
			"repo", repo, "pr", pr, "plan_head_sha", slot.HeadSHA, "current_head_sha", info.HeadSHA, "effective_target", decision.Target)
		return
	}
	if slot.HeadSHA != "" && info.HeadSHA != slot.HeadSHA {
		h.logger.Info("skipping plan comment because PR head moved",
			"repo", repo, "pr", pr, "plan_head_sha", slot.HeadSHA, "current_head_sha", info.HeadSHA, "effective_target", decision.Target)
		return
	}

	if slot.Database == "" || slot.HeadSHA == "" {
		// A plan whose every environment failed renders an error-only comment
		// with no resolved database or head, so there is no slot identity to
		// track. Post it untracked: an untracked comment only stays expanded,
		// while tracking it under an empty identity would let error-only
		// comments for different databases supersede each other.
		h.logger.Info("posting plan comment untracked because no database or head resolved to key the slot",
			"repo", repo, "pr", pr, "database", slot.Database, "database_type", slot.DatabaseType,
			"head_sha", slot.HeadSHA)
		h.postComment(repo, pr, installationID, body)
		return
	}
	verifyMS := time.Since(verifyStart).Milliseconds()

	var nodeID string
	var postedBytes int
	var fitMS, createMS int64
	var postAttempted bool
	publishStart := time.Now()
	commentID, err := h.publishPlans(ctx, slot.PlanIDs, slot.UnlessNewerPlanThan, func() (int64, error) {
		postAttempted = true
		fitStart := time.Now()
		fitted := h.renderPRComment(repo, pr, slot.soleEnvironment(), body)
		fitMS, postedBytes = time.Since(fitStart).Milliseconds(), len(fitted)
		createStart := time.Now()
		id, node, postErr := client.CreateIssueComment(ctx, repo, pr, fitted)
		createMS = time.Since(createStart).Milliseconds()
		nodeID = node
		return id, postErr
	}, "repo", repo, "pr", pr, "database", slot.Database, "database_type", slot.DatabaseType, "head_sha", slot.HeadSHA)
	publishMS := time.Since(publishStart).Milliseconds()
	if errors.Is(err, errNewerPlanPosting) {
		return
	}
	if err != nil {
		attrs := []any{"repo", repo, "pr", pr, "installation_id", installationID,
			"rendered_bytes", len(body), "post_attempted", postAttempted, "verify_ms", verifyMS}
		if postAttempted {
			// Only a post that ran has fit and create timings; a zero would
			// otherwise read as a fast GitHub call.
			attrs = append(attrs, "posted_bytes", postedBytes, "fit_ms", fitMS, "create_ms", createMS)
		}
		h.logger.Error("failed to post plan comment", append(attrs, "publish_ms", publishMS, "error", err)...)
		return
	}
	// verify_ms is the PR re-read that proves the head current plus the check
	// that the PR's target is still eligible, fit_ms the check against
	// GitHub's size cap, create_ms the GitHub call itself, and publish_ms all
	// of publishing, including recording the plans as posted.
	h.logger.Info("plan comment posted",
		"repo", repo, "pr", pr, "database", slot.Database, "database_type", slot.DatabaseType,
		"head_sha", slot.HeadSHA, "comment_id", commentID, "rendered_bytes", len(body), "posted_bytes", postedBytes,
		"verify_ms", verifyMS, "fit_ms", fitMS, "create_ms", createMS, "publish_ms", publishMS)

	posted := &storage.PlanComment{
		Repository:       repo,
		PullRequest:      pr,
		DatabaseName:     slot.Database,
		DatabaseType:     slot.DatabaseType,
		EnvironmentScope: slot.environmentScope(),
		HeadSHA:          slot.HeadSHA,
		GitHubCommentID:  commentID,
		GitHubNodeID:     nodeID,
		UpToDate:         slot.UpToDate,
		BaseSchemaNotice: slot.BaseSchemaNotice,
		PostingAt:        h.planCommentPostingStamp(ctx, slot.PlanIDs),
	}
	if err := h.service.Storage().PlanComments().Insert(ctx, posted); err != nil {
		// The comment is live on GitHub either way, but without a row it can
		// neither be auto-retired nor anchor a sweep: an unrecorded anchor
		// cannot prove any prior row older than itself, so its sweep retires
		// nothing and every comment in the slot stays expanded until the next
		// recorded post sweeps them.
		h.logger.Error("failed to record posted plan comment; the slot's comments stay expanded until the next recorded plan comment supersedes them",
			"repo", repo, "pr", pr, "database", slot.Database, "database_type", slot.DatabaseType,
			"head_sha", slot.HeadSHA, "comment_id", commentID, "error", err)
		return
	}

	h.retireSupersededPlanComments(ctx, client, posted)
}

// retireSupersededPlanComments retires the still-visible plan comments that
// the newly posted comment supersedes, per planCommentSupersedes. The posted
// comment's head is verified against the PR's current head first: a push can
// land while the plan that produced this comment was running, and a sweep
// anchored to the stale head would retire the newer head's live comment with
// nothing replacing it. When the head moved, nothing is retired — the current
// head's own plan outcome sweeps the slot, including this comment.
func (h *Handler) retireSupersededPlanComments(ctx context.Context, client *ghclient.InstallationClient, posted *storage.PlanComment) {
	if !h.planSweepHeadIsCurrent(ctx, client, posted.Repository, posted.PullRequest, posted.HeadSHA,
		"database", posted.DatabaseName, "database_type", posted.DatabaseType) {
		return
	}
	priors, err := h.service.Storage().PlanComments().ListUnretiredForSlot(ctx,
		posted.Repository, posted.PullRequest, posted.DatabaseName, posted.DatabaseType)
	if err != nil {
		h.logger.Error("failed to list prior plan comments; superseded plan comments stay visible until the next supersede sweep",
			append(planCommentAttrs(posted), "error", err)...)
		return
	}
	if newer := newerPlanCommentReplacing(priors, posted); newer != nil {
		// The newer comment began posting after this one but its GitHub
		// request returned first, so its row and its sweep came before this
		// row existed. That sweep could not retire this comment, so this
		// comment retires itself, and the newer plan stays the PR's answer.
		h.logger.Info("retiring the plan comment just posted: a comment of the same head and environments began posting after it and is already recorded",
			append(planCommentAttrs(posted), "newer_comment_id", newer.GitHubCommentID)...)
		h.retireSupersededPlanCommentRows(ctx, client, []*storage.PlanComment{posted}, posted.HeadSHA, newer)
		return
	}
	h.retireSupersededPlanCommentRows(ctx, client, priors, posted.HeadSHA, posted)
}

// planCommentPostingStamp returns the newest posting stamp of the plans a
// comment rendered, read back after the post, or nil when none was stamped
// or the plans cannot be read. A nil stamp orders the comment by its row ID,
// as an older SchemaBot's rows are.
func (h *Handler) planCommentPostingStamp(ctx context.Context, planIDs []string) *time.Time {
	var newest *time.Time
	for _, id := range planIDs {
		if id == "" {
			continue
		}
		plan, err := h.service.Storage().Plans().Get(ctx, id)
		if err != nil {
			h.logger.Warn("could not read a posted plan's posting stamp; its comment is ordered by when its record was written",
				"plan_id", id, "error", err)
			return nil
		}
		if plan != nil && plan.PostingAt != nil && (newest == nil || plan.PostingAt.After(*newest)) {
			newest = plan.PostingAt
		}
	}
	return newest
}

// planCommentPostedAfter reports whether comment a began posting after b.
// Posting stamps decide when both comments carry one, since the stamps of one
// scope are written one at a time. Otherwise the row IDs decide, which order
// comments by when their GitHub requests returned.
func planCommentPostedAfter(a, b *storage.PlanComment) bool {
	if a.PostingAt != nil && b.PostingAt != nil && !a.PostingAt.Equal(*b.PostingAt) {
		return a.PostingAt.After(*b.PostingAt)
	}
	return a.ID > b.ID
}

// newerPlanCommentReplacing returns a recorded comment that began posting
// after posted, for the same head and environment scope, so it replaces
// posted. Only stamped comments count: rows ordered by ID are recorded in the
// order their sweeps run, so the later row's own sweep retires the earlier.
func newerPlanCommentReplacing(priors []*storage.PlanComment, posted *storage.PlanComment) *storage.PlanComment {
	if posted.PostingAt == nil {
		return nil
	}
	for _, prior := range priors {
		if prior.ID == posted.ID || prior.PostingAt == nil {
			continue
		}
		if prior.HeadSHA == posted.HeadSHA && prior.EnvironmentScope == posted.EnvironmentScope && planCommentPostedAfter(prior, posted) {
			return prior
		}
	}
	return nil
}

// priorHeadPlanCommentNeedsReplacing reports whether this head's plan comment
// must post to replace the plan answer the slot shows, for an auto-plan that
// would otherwise post nothing.
//
// The answer for this plan is the newest visible comment covering the same
// environments, the comment the auto-plan dispatch gate also reads. A
// comment covering other environments says nothing about the ones this plan
// covers, so it neither stands in for the answer nor hides an outdated one.
// Every post supersedes the comments before it, so an older comment in the
// scope that is still visible is history — a comment an apply owns stays
// expanded under the minimize-based policy — and is never the answer to
// replace. With no comment in the scope, the plan posts when another scope's
// comment renders a prior head, so a reply to a narrower command is
// superseded rather than left showing an outdated plan; the post then becomes
// the scope's answer.
//
// When keepMatchingOutcome is set, the caller vouches that the answer still
// fits this head: the push left the schema inputs unchanged, or the plan
// re-runs after a terminal apply. The live target can still move without the
// inputs — a change applied outside this PR turns a plan with DDL into no
// changes — and so can the base branch, so the answer is kept only while its
// recorded outcome matches slot.UpToDate and its recorded base-schema notice
// matches slot.BaseSchemaNotice. Otherwise an answer from a prior head is replaced, so an
// auto-plan that resolves to no changes supersedes it rather than leaving it
// in place. An answer already rendered at this head is kept while its outcome
// matches, either way.
//
// A plan with no resolved head, or whose head the PR has moved past, posts
// nothing: its comment would be stale on arrival, and the current head's own
// plan answers instead. A failed head read posts nothing for the same reason;
// since nothing is retired without a post, the visible answer stays. A failed
// comment read counts as needing a replacement: an extra visible comment is
// the safe failure, while a wrong false could leave a stale plan as the PR's
// only answer.
func (h *Handler) priorHeadPlanCommentNeedsReplacing(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, slot planCommentSlot, keepMatchingOutcome bool) bool {
	slotAttrs := []any{
		"repo", repo, "pr", pr,
		"database", slot.Database, "database_type", slot.DatabaseType,
		"head_sha", slot.HeadSHA, "up_to_date", slot.UpToDate,
		"keep_matching_outcome", keepMatchingOutcome,
	}
	if slot.HeadSHA == "" {
		h.logger.Info("not posting a plan comment to replace the visible one because no head resolved to compare it against", slotAttrs...)
		return false
	}
	if !h.planCommentAnswerNeedsReplacing(ctx, repo, pr, slot, keepMatchingOutcome, slotAttrs) {
		return false
	}
	if !h.planSweepHeadIsCurrent(ctx, client, repo, pr, slot.HeadSHA,
		"database", slot.Database, "database_type", slot.DatabaseType) {
		h.logger.Info("not posting a plan comment to replace the visible one because this plan's head is not verified as the PR's current head", slotAttrs...)
		return false
	}
	return true
}

// planCommentAnswerNeedsReplacing applies priorHeadPlanCommentNeedsReplacing's
// outcome rules to the newest visible comment in the slot's environment scope.
func (h *Handler) planCommentAnswerNeedsReplacing(ctx context.Context, repo string, pr int, slot planCommentSlot, keepMatchingOutcome bool, slotAttrs []any) bool {
	comments, err := h.service.Storage().PlanComments().ListUnretiredForSlot(ctx, repo, pr, slot.Database, slot.DatabaseType)
	if err != nil {
		h.logger.Error("failed to list the slot's plan comments; posting the plan comment so the PR still shows a current answer",
			append(slotAttrs, "error", err)...)
		return true
	}
	scope := slot.environmentScope()
	answer := newestPlanCommentInScope(comments, scope)
	if answer == nil {
		if other := planCommentFromAnotherHead(comments, slot.HeadSHA); other != nil {
			h.logger.Info("no visible plan comment covers this plan's environments, and another scope's comment renders a prior head; this head's plan comment replaces it",
				append(planCommentAttrs(other), "current_head_sha", slot.HeadSHA, "plan_environment_scope", scope)...)
			return true
		}
		h.logger.Debug("no visible plan comment to replace", append(slotAttrs, "environment_scope", scope)...)
		return false
	}
	answerAttrs := append(planCommentAttrs(answer), "current_head_sha", slot.HeadSHA,
		"comment_up_to_date", answer.UpToDate, "plan_up_to_date", slot.UpToDate,
		"comment_base_schema_notice", answer.BaseSchemaNotice, "plan_base_schema_notice", slot.BaseSchemaNotice)
	if answer.UpToDate != slot.UpToDate {
		h.logger.Info("the visible plan comment shows a different outcome than this head's plan; this head's plan comment replaces it", answerAttrs...)
		return true
	}
	if answer.BaseSchemaNotice != slot.BaseSchemaNotice {
		h.logger.Info("the visible plan comment says something different about the base branch than this head's plan; this head's plan comment replaces it", answerAttrs...)
		return true
	}
	if answer.HeadSHA != slot.HeadSHA && !keepMatchingOutcome {
		h.logger.Info("the visible plan comment renders a prior head; this head's plan comment replaces it", answerAttrs...)
		return true
	}
	h.logger.Debug("the visible plan comment still answers for this head's plan", answerAttrs...)
	return false
}

// newestPlanCommentInScope returns the most recently recorded comment
// covering exactly the given environment scope, or nil when there is none.
// Rows are inserted right after their comment posts, so the highest ID is the
// newest comment on the PR timeline.
func newestPlanCommentInScope(comments []*storage.PlanComment, scope string) *storage.PlanComment {
	var newest *storage.PlanComment
	for _, c := range comments {
		if c.EnvironmentScope != scope {
			continue
		}
		if newest == nil || c.ID > newest.ID {
			newest = c
		}
	}
	return newest
}

// planCommentFromAnotherHead returns a comment rendering a head other than
// headSHA, or nil when every comment renders headSHA.
func planCommentFromAnotherHead(comments []*storage.PlanComment, headSHA string) *storage.PlanComment {
	for _, c := range comments {
		if c.HeadSHA != headSHA {
			return c
		}
	}
	return nil
}

// retireStalePlanCommentsForPR retires every plan comment still visible on
// the PR that renders a head other than the current one, without needing a
// database to key a slot. A delivery that discovers no schema config — or whose
// discovery failed — has no slot to sweep, yet an earlier head's plan comment is
// exactly what it leaves behind: still showing that head's DDL and its apply
// prompt, with only the check run moving on. Same-head comments stay expanded,
// so this never hides the plan for the commit the PR is currently at.
func (h *Handler) retireStalePlanCommentsForPR(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, headSHA string) {
	if headSHA == "" {
		h.logger.Info("skipping PR-wide stale plan comment sweep because the delivery carries no head to compare against",
			"repo", repo, "pr", pr)
		return
	}

	if !h.planSweepHeadIsCurrent(ctx, client, repo, pr, headSHA) {
		return
	}

	priors, err := h.service.Storage().PlanComments().ListUnretiredForRepoPR(ctx, repo, pr)
	if err != nil {
		h.logger.Error("failed to list the PR's plan comments; superseded plan comments stay visible until the next supersede sweep",
			"repo", repo, "pr", pr, "head_sha", headSHA, "error", err)
		return
	}
	h.retireSupersededPlanCommentRows(ctx, client, priors, headSHA, nil)
}

// retirePlanCommentsForRemovedDatabases retires the plan comments of databases
// the PR's head no longer plans under the same name and type. A plan comment is
// retired by the next comment posted for its own database and type, so a
// database the head drops gets no post and its earlier-head comment stays
// expanded, still showing DDL this head does not propose and its apply prompt.
// The same holds for a database whose type changed: the post under its new type
// never lists the comment under its old type. A database the head still plans
// under the same type is left to its own plan's sweep, as are comments that
// render the current head. snapshot is the PR as discovery read it when it
// computed affectedDatabases. Nothing reaches GitHub unless a comment needs
// retiring.
func (h *Handler) retirePlanCommentsForRemovedDatabases(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, headSHA string, snapshot *ghclient.PullRequestInfo, affectedDatabases map[checkDatabaseKey]bool) {
	if headSHA == "" {
		h.logger.Info("skipping plan comment sweep for removed databases because the delivery carries no head to compare against",
			"repo", repo, "pr", pr)
		return
	}

	priors, err := h.service.Storage().PlanComments().ListUnretiredForRepoPR(ctx, repo, pr)
	if err != nil {
		h.logger.Error("failed to list the PR's plan comments; plan comments for databases this head no longer plans stay visible until the next sweep",
			"repo", repo, "pr", pr, "head_sha", headSHA, "error", err)
		return
	}

	removed := planCommentsForRemovedDatabases(priors, affectedDatabases, headSHA)
	if len(removed) == 0 {
		h.logger.Debug("no plan comments to retire for databases this head no longer plans",
			"repo", repo, "pr", pr, "head_sha", headSHA)
		return
	}

	// The planned set came from discovery against snapshot. A push changes the
	// head, and a retarget keeps the head but changes which commits the PR
	// proposes, so either one can put a database back in the PR. Retire only
	// while the PR still matches what discovery read.
	_, moved, err := h.revalidateAutoPlanInputs(ctx, client, repo, pr, headSHA, snapshot)
	if err != nil && ctx.Err() != nil {
		h.logger.Info("skipping plan comment sweep for removed databases because its run has ended; their plan comments stay visible until the next sweep",
			"repo", repo, "pr", pr, "head_sha", headSHA, "cause", context.Cause(ctx), "error", err)
		return
	}
	if err != nil {
		h.logger.Error("failed to re-verify the PR before retiring plan comments for removed databases; they stay visible until the next sweep",
			"repo", repo, "pr", pr, "head_sha", headSHA, "error", err)
		return
	}
	if moved != autoPlanInputsUnchanged {
		h.logger.Info("skipping plan comment sweep for removed databases because the PR moved after discovery; the event that moved it sweeps instead",
			"repo", repo, "pr", pr, "head_sha", headSHA, "head_moved", moved == autoPlanHeadMoved)
		return
	}

	h.logger.Info("retiring plan comments for databases this head no longer plans",
		"repo", repo, "pr", pr, "head_sha", headSHA, "comments", len(removed))
	h.retireSupersededPlanCommentRows(ctx, client, removed, headSHA, nil)
}

// planCommentsForRemovedDatabases returns the comments among priors that
// render an earlier head for a database the PR's head no longer plans under
// the comment's name and type.
func planCommentsForRemovedDatabases(priors []*storage.PlanComment, affectedDatabases map[checkDatabaseKey]bool, headSHA string) []*storage.PlanComment {
	var removed []*storage.PlanComment
	for _, prior := range priors {
		if affectedDatabases[newCheckDatabaseKey(prior.DatabaseName, prior.DatabaseType)] {
			continue
		}
		if prior.HeadSHA == headSHA {
			continue
		}
		removed = append(removed, prior)
	}
	return removed
}

// planSweepHeadIsCurrent reports whether headSHA is still the PR's head. The
// sweep's head comes from the delivery's cached PR fetch or from the plan
// that produced a posted comment, so a concurrent push can make it stale:
// sweeping on the old head would retire the newer head's live comment with
// nothing replacing it — minimized comments are never automatically restored,
// and deleted comments cannot be restored at all. On a fetch failure or a
// moved head nothing is retired — the newer head's own plan outcome sweeps
// instead. A run whose context has ended skips the sweep without an error:
// the sweep is cleanup, and the next supersede sweep finishes it. attrs name
// what is being swept.
func (h *Handler) planSweepHeadIsCurrent(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, headSHA string, attrs ...any) bool {
	sweepAttrs := append([]any{"repo", repo, "pr", pr, "head_sha", headSHA}, attrs...)

	freshPR, err := client.FetchPullRequestNoCache(ctx, repo, pr)
	if err != nil && ctx.Err() != nil {
		h.logger.Info("skipping stale plan comment sweep because its run has ended; prior plan comments stay visible until the next supersede sweep",
			append(sweepAttrs, "cause", context.Cause(ctx), "error", err)...)
		return false
	}
	if err != nil {
		h.logger.Error("failed to verify PR head for stale plan comment sweep; prior plan comments stay visible until the next supersede sweep",
			append(sweepAttrs, "error", err)...)
		return false
	}
	if freshPR.HeadSHA != headSHA {
		h.logger.Info("skipping stale plan comment sweep because the PR head moved past this plan outcome; the current head's own plan outcome sweeps instead",
			append(sweepAttrs, "current_head_sha", freshPR.HeadSHA)...)
		return false
	}
	return true
}

// retireSupersededPlanCommentRows retires the superseded comments among
// priors. posted is the newly posted comment when the sweep follows a post:
// its own row is skipped and supersession follows planCommentSupersedes. When
// posted is nil the sweep follows an outcome with no new comment, and only
// comments from heads other than headSHA are superseded.
//
// How a superseded comment is retired depends on the repository's configured
// policy. Under the delete-based policy, a comment an apply acted on
// (planCommentIsActioned) is minimized — the apply makes its plan the
// operational record of what ran, so the comment stays on the timeline,
// collapsed but expandable — while a comment no apply ever acted on carries
// no record worth keeping (its DDL never ran and is reproducible from the
// head it was rendered at) and is deleted from the timeline; its storage row
// keeps the identifiers for triage. Under the opt-out minimize-based policy,
// a comment an apply acted on stays fully expanded and every other
// superseded comment is minimized.
// Every failure leaves the comment as it is and its row unretired, so the
// next sweep retries it.
func (h *Handler) retireSupersededPlanCommentRows(ctx context.Context, client *ghclient.InstallationClient, priors []*storage.PlanComment, headSHA string, posted *storage.PlanComment) {
	evidence := newPlanCommentApplyEvidence()
	for _, prior := range priors {
		// Skip the comment that was just posted (its row is in the list too).
		if posted != nil && (prior.ID == posted.ID || prior.GitHubCommentID == posted.GitHubCommentID) {
			continue
		}
		priorAttrs := planCommentAttrs(prior)
		if posted != nil {
			// A comment that began posting after the sweep's anchor is newer
			// and is never retired here: either its own sweep sees this
			// anchor as a prior and decides between them, or this anchor's
			// sweep retires the anchor itself (newerPlanCommentReplacing).
			// Anchors whose insert failed carry no ID and cannot order, so
			// they retire nothing they cannot prove older.
			if planCommentPostedAfter(prior, posted) {
				h.logger.Info("keeping plan comment expanded: it was posted after this sweep's anchor, so its own sweep decides between them", priorAttrs...)
				continue
			}
			if !planCommentSupersedes(posted, prior) {
				h.logger.Debug("keeping plan comment expanded: not superseded (same head, different environment scope)", priorAttrs...)
				continue
			}
		} else if prior.HeadSHA == headSHA {
			h.logger.Debug("keeping plan comment expanded: it renders the current head", priorAttrs...)
			continue
		}

		actioned, reliedOn, err := h.planCommentIsActioned(ctx, evidence, prior)
		if err != nil {
			h.logger.Error("failed to check whether an apply acted on superseded plan comment; leaving it untouched",
				append(priorAttrs, "error", err)...)
			metrics.RecordPlanCommentRetirement(ctx, prior.Repository, "guard_error")
			continue
		}
		var actionAttrs []any
		if reliedOn != nil {
			actionAttrs = []any{"relied_on_by_apply_id", reliedOn.ApplyIdentifier, "relied_on_by_apply_environment", reliedOn.Environment}
		}

		if h.service.Config().DeletesUnactionedPlanComments() {
			if actioned {
				h.minimizeSupersededPlanComment(ctx, client, prior, actionAttrs...)
			} else {
				h.deleteUnactionedPlanComment(ctx, client, prior)
			}
			continue
		}

		// Minimize-based policy: an apply-owned comment stays fully expanded
		// — the apply makes it the operational record of what ran, and hiding
		// it costs more than the noise it saves.
		if actioned {
			h.logger.Info("keeping superseded plan comment expanded: an apply acted on it", append(priorAttrs, actionAttrs...)...)
			metrics.RecordPlanCommentRetirement(ctx, prior.Repository, "apply_owned")
			continue
		}
		h.minimizeSupersededPlanComment(ctx, client, prior)
	}
}

// planCommentApplyEvidence caches what one sweep reads from storage to decide
// whether an apply relied on each superseded comment: the PR's applies and
// plans, and every comment recorded for a database, retired ones included.
// Each is read at most once per sweep, and only when a comment needs it.
type planCommentApplyEvidence struct {
	applies  map[planCommentPR][]*storage.Apply
	plans    map[planCommentPR][]*storage.Plan
	comments map[planCommentDatabase][]*storage.PlanComment
}

// planCommentPR names the pull request a plan comment was posted on.
type planCommentPR struct {
	repo string
	pr   int
}

// planCommentDatabase names the database slot of a pull request's plan
// comments.
type planCommentDatabase struct {
	planCommentPR
	database, databaseType string
}

func newPlanCommentApplyEvidence() *planCommentApplyEvidence {
	return &planCommentApplyEvidence{
		applies:  map[planCommentPR][]*storage.Apply{},
		plans:    map[planCommentPR][]*storage.Plan{},
		comments: map[planCommentDatabase][]*storage.PlanComment{},
	}
}

func (e *planCommentApplyEvidence) appliesOf(ctx context.Context, store storage.ApplyStore, comment *storage.PlanComment) ([]*storage.Apply, error) {
	key := planCommentPR{repo: comment.Repository, pr: comment.PullRequest}
	if applies, ok := e.applies[key]; ok {
		return applies, nil
	}
	applies, err := store.GetByPR(ctx, comment.Repository, comment.PullRequest)
	if err != nil {
		return nil, fmt.Errorf("list applies of %s#%d to check whether one relied on plan comment %d: %w",
			comment.Repository, comment.PullRequest, comment.GitHubCommentID, err)
	}
	e.applies[key] = applies
	return applies, nil
}

func (e *planCommentApplyEvidence) plansOf(ctx context.Context, store storage.PlanStore, comment *storage.PlanComment) ([]*storage.Plan, error) {
	key := planCommentPR{repo: comment.Repository, pr: comment.PullRequest}
	if plans, ok := e.plans[key]; ok {
		return plans, nil
	}
	plans, err := store.GetByPR(ctx, comment.Repository, comment.PullRequest)
	if err != nil {
		return nil, fmt.Errorf("list plans of %s#%d to bound when plan comment %d began posting: %w",
			comment.Repository, comment.PullRequest, comment.GitHubCommentID, err)
	}
	e.plans[key] = plans
	return plans, nil
}

func (e *planCommentApplyEvidence) commentsOf(ctx context.Context, store storage.PlanCommentStore, comment *storage.PlanComment) ([]*storage.PlanComment, error) {
	key := planCommentDatabase{
		planCommentPR: planCommentPR{repo: comment.Repository, pr: comment.PullRequest},
		database:      comment.DatabaseName, databaseType: comment.DatabaseType,
	}
	if comments, ok := e.comments[key]; ok {
		return comments, nil
	}
	comments, err := store.ListForSlot(ctx, comment.Repository, comment.PullRequest, comment.DatabaseName, comment.DatabaseType)
	if err != nil {
		return nil, fmt.Errorf("list plan comments of %s#%d database %s to check whether an apply relied on plan comment %d: %w",
			comment.Repository, comment.PullRequest, comment.DatabaseName, comment.GitHubCommentID, err)
	}
	e.comments[key] = comments
	return comments, nil
}

// planCommentIsActioned reports whether an apply acted on the plan comment,
// which makes the comment the record of what the PR showed before that apply
// ran. Two applies act on a comment: one made from the comment's own head, and
// one made at a later head while the comment was still the plan the PR showed
// for the apply's environment. The second happens when a push leaves the
// schema inputs unchanged, so the comment carries over to the new head and is
// what the author approved; it is returned so the caller can log it.
func (h *Handler) planCommentIsActioned(ctx context.Context, evidence *planCommentApplyEvidence, prior *storage.PlanComment) (bool, *storage.Apply, error) {
	ownHead, err := h.service.Storage().Applies().ExistsForDatabaseHead(ctx,
		prior.Repository, prior.PullRequest, prior.DatabaseName, prior.DatabaseType, prior.HeadSHA)
	if err != nil {
		return false, nil, fmt.Errorf("check applies from plan comment %d's head %s: %w", prior.GitHubCommentID, prior.HeadSHA, err)
	}
	if ownHead {
		return true, nil, nil
	}
	apply, err := h.applyThatReliedOnPlanComment(ctx, evidence, prior)
	if err != nil {
		return false, nil, err
	}
	return apply != nil, apply, nil
}

// applyThatReliedOnPlanComment returns an apply of the comment's PR and
// database that was made, at any head, while the comment was the plan the PR
// showed for the apply's environment, or nil when there is none. The plan the
// PR showed is the newest comment of the database, neither minimized nor
// deleted, whose environments include the apply's.
//
// An apply records that comment when it is made (storage.Apply.PlanCommentID),
// and that record decides: such an apply relied on this comment exactly when
// it recorded this comment. Only an apply that recorded none, such as one an
// older release made, is judged by recorded times
// (applyThatReliedOnPlanCommentByTime).
func (h *Handler) applyThatReliedOnPlanComment(ctx context.Context, evidence *planCommentApplyEvidence, prior *storage.PlanComment) (*storage.Apply, error) {
	applies, err := evidence.appliesOf(ctx, h.service.Storage().Applies(), prior)
	if err != nil {
		return nil, err
	}
	var unrecorded []*storage.Apply
	for _, apply := range applies {
		recorded := apply.PlanCommentID != 0
		if recorded && apply.PlanCommentID == prior.ID {
			return apply, nil
		}
		if !recorded && applyTargetsPlanCommentScope(apply, prior) {
			unrecorded = append(unrecorded, apply)
		}
	}
	return h.applyThatReliedOnPlanCommentByTime(ctx, evidence, prior, unrecorded)
}

// applyThatReliedOnPlanCommentByTime judges candidates, the applies of the
// comment's database in an environment it covers that recorded no plan
// comment, by recorded times. It returns one made while the comment was the
// plan the PR showed, or nil when there is none.
//
// Recorded times only bound the real ones, so each comparison leans toward
// keeping the comment. The comment is visible now, so it was visible when the
// apply was made, and it counts as posted by the time its first plan began
// posting (planCommentPostedBy). It was the newest one unless a newer comment
// covering the same environment was surely on the PR when the apply was made
// (newerPlanCommentShownAtApply). Timestamps carry whole seconds on some
// storage engines, so every tie counts toward keeping the comment.
func (h *Handler) applyThatReliedOnPlanCommentByTime(ctx context.Context, evidence *planCommentApplyEvidence, prior *storage.PlanComment, candidates []*storage.Apply) (*storage.Apply, error) {
	if len(candidates) == 0 {
		return nil, nil
	}
	postedBy, err := h.planCommentPostedBy(ctx, evidence, prior, candidates)
	if err != nil {
		return nil, err
	}
	comments, err := evidence.commentsOf(ctx, h.service.Storage().PlanComments(), prior)
	if err != nil {
		return nil, err
	}
	for _, apply := range candidates {
		if apply.CreatedAt.Before(postedBy) {
			continue
		}
		if !newerPlanCommentShownAtApply(comments, prior, apply) {
			return apply, nil
		}
	}
	return nil, nil
}

// planCommentPostedBy returns a time no later than when the comment appeared
// on the PR, truncated to the second. The comment's row is recorded after
// GitHub publishes it, so an apply made in between would look made before the
// comment. The comment's plans are stamped as posting before the post, so the
// earliest such stamp among the plans of its head, database and environments
// bounds the publication from below. The plans are read only when an apply
// was recorded before the comment's row.
func (h *Handler) planCommentPostedBy(ctx context.Context, evidence *planCommentApplyEvidence, comment *storage.PlanComment, candidates []*storage.Apply) (time.Time, error) {
	postedBy := comment.CreatedAt
	if !slices.ContainsFunc(candidates, func(apply *storage.Apply) bool { return apply.CreatedAt.Before(postedBy) }) {
		return postedBy.Truncate(time.Second), nil
	}
	plans, err := evidence.plansOf(ctx, h.service.Storage().Plans(), comment)
	if err != nil {
		return time.Time{}, err
	}
	for _, plan := range plans {
		if plan.PostingAt == nil || !planRenderedByPlanComment(plan, comment) {
			continue
		}
		if plan.PostingAt.Before(postedBy) {
			postedBy = *plan.PostingAt
		}
	}
	return postedBy.Truncate(time.Second), nil
}

// planRenderedByPlanComment reports whether the plan is one the comment could
// render: the same database and head, in an environment the comment covers.
func planRenderedByPlanComment(plan *storage.Plan, comment *storage.PlanComment) bool {
	return storage.CanonicalKey(plan.Database) == storage.CanonicalKey(comment.DatabaseName) &&
		storage.CanonicalKey(plan.DatabaseType) == storage.CanonicalKey(comment.DatabaseType) &&
		plan.HeadSHA == comment.HeadSHA &&
		planCommentScopeCovers(comment.EnvironmentScope, plan.Environment)
}

// applyTargetsPlanCommentScope reports whether the apply targets the
// comment's database in an environment the comment renders.
func applyTargetsPlanCommentScope(apply *storage.Apply, comment *storage.PlanComment) bool {
	return storage.CanonicalKey(apply.Database) == storage.CanonicalKey(comment.DatabaseName) &&
		storage.CanonicalKey(apply.DatabaseType) == storage.CanonicalKey(comment.DatabaseType) &&
		planCommentScopeCovers(comment.EnvironmentScope, apply.Environment)
}

// newerPlanCommentShownAtApply reports whether a comment recorded after
// prior, and covering the apply's environment, was surely on the PR when the
// apply was made, so the apply relied on it rather than on prior. That
// comment's row was recorded before the apply, and the comment was neither
// minimized nor deleted by then; a comment retired since still counts.
func newerPlanCommentShownAtApply(comments []*storage.PlanComment, prior *storage.PlanComment, apply *storage.Apply) bool {
	for _, c := range comments {
		if c.ID <= prior.ID || !planCommentScopeCovers(c.EnvironmentScope, apply.Environment) {
			continue
		}
		if c.CreatedAt.Before(apply.CreatedAt) && planCommentStillShownAt(c, apply.CreatedAt) {
			return true
		}
	}
	return false
}

// planCommentStillShownAt reports whether the comment was surely neither
// minimized nor deleted at t. A retirement recorded in the same second as t
// may have happened before it.
func planCommentStillShownAt(comment *storage.PlanComment, t time.Time) bool {
	for _, retiredAt := range []*time.Time{comment.MinimizedAt, comment.DeletedAt} {
		if retiredAt != nil && !retiredAt.After(t) {
			return false
		}
	}
	return true
}

// minimizeSupersededPlanComment collapses a superseded plan comment in the PR
// timeline. The comment stays expandable, so nothing is lost — minimizing
// hides the noise while keeping the record. attrs say why, when an apply
// relied on the comment.
func (h *Handler) minimizeSupersededPlanComment(ctx context.Context, client *ghclient.InstallationClient, prior *storage.PlanComment, attrs ...any) {
	priorAttrs := append(planCommentAttrs(prior), attrs...)
	if err := client.MinimizeComment(ctx, prior.Repository, prior.GitHubNodeID); err != nil {
		h.logger.Error("failed to minimize superseded plan comment; it stays expanded and is retried on the next supersede sweep",
			append(priorAttrs, "error", err)...)
		metrics.RecordPlanCommentRetirement(ctx, prior.Repository, "minimize_error")
		return
	}
	if err := h.service.Storage().PlanComments().MarkMinimized(ctx, prior.ID); err != nil {
		// GitHub already minimized the comment; leaving the row unretired
		// only means the next supersede re-minimizes it, which is idempotent.
		h.logger.Error("minimized plan comment on GitHub but failed to record it; the next supersede re-minimizes it",
			append(priorAttrs, "error", err)...)
		metrics.RecordPlanCommentRetirement(ctx, prior.Repository, "minimize_mark_error")
		return
	}
	metrics.RecordPlanCommentRetirement(ctx, prior.Repository, "minimized")
	h.logger.Info("minimized superseded plan comment", priorAttrs...)
}

// planCommentRestoreTimeout bounds the storage write that clears a deleted
// mark. It runs even after the sweep's own context has ended, so a run that
// was cut short does not leave a comment marked deleted that is still on the
// timeline.
const planCommentRestoreTimeout = 10 * time.Second

// deleteUnactionedPlanComment removes a superseded plan comment no apply
// acted on. The storage row survives with deleted_at stamped, so the
// comment's identifiers stay available for triage even though the timeline
// entry is gone.
//
// A GitHub delete cannot be undone and cannot join a storage transaction, so
// the row is marked deleted first. Every reader that lists unretired comments,
// including the apply path's lookup of the plan the PR showed, then stops
// seeing the comment. The applies are read again after the mark, because the
// sweep read them once for the whole batch and an apply can have been stored
// since. An apply stored before the mark is found by the second read. An
// apply that looked the comment up before the mark but is stored after the
// second read is not found: the re-check narrows that window to the apply's
// own lookup-to-store gap, and does not close it. A comment the second read
// cannot settle stays on the timeline: it is minimized, which keeps it
// recoverable, or its mark is cleared so the next sweep retries it.
//
// Only the sweep whose mark stamped the row goes on: another sweep that
// listed the same comment finds it already marked and leaves it to the sweep
// that owns the mark, so no sweep clears a mark it did not set.
func (h *Handler) deleteUnactionedPlanComment(ctx context.Context, client *ghclient.InstallationClient, prior *storage.PlanComment) {
	priorAttrs := planCommentAttrs(prior)
	claimed, err := h.service.Storage().PlanComments().MarkDeleted(ctx, prior.ID)
	if err != nil {
		// The mark may have committed before the error, and then no sweep
		// lists the comment again, so it is minimized rather than left
		// expanded. A minimized comment is still on the timeline and
		// recoverable, and nothing is deleted.
		h.logger.Error("failed to record the deletion of unactioned superseded plan comment before deleting it; minimizing it instead of deleting it",
			append(priorAttrs, "error", err)...)
		metrics.RecordPlanCommentRetirement(ctx, prior.Repository, "delete_mark_error")
		h.minimizeDetached(ctx, client, prior)
		return
	}
	if !claimed {
		h.logger.Info("superseded plan comment is already marked deleted by another sweep or an earlier delete; leaving it to that sweep",
			priorAttrs...)
		return
	}

	actioned, reliedOn, err := h.planCommentIsActioned(ctx, newPlanCommentApplyEvidence(), prior)
	if err != nil {
		h.logger.Error("failed to re-check whether an apply acted on superseded plan comment after marking it deleted; not deleting it",
			append(priorAttrs, "error", err)...)
		metrics.RecordPlanCommentRetirement(ctx, prior.Repository, "guard_error")
		h.restoreUndeletedPlanComment(ctx, client, prior, true)
		return
	}
	if actioned {
		var actionAttrs []any
		if reliedOn != nil {
			actionAttrs = []any{"relied_on_by_apply_id", reliedOn.ApplyIdentifier, "relied_on_by_apply_environment", reliedOn.Environment}
		}
		h.logger.Info("an apply acted on superseded plan comment after the sweep first read the PR's applies; minimizing it instead of deleting it",
			append(priorAttrs, actionAttrs...)...)
		h.restoreUndeletedPlanComment(ctx, client, prior, false)
		h.minimizeDetached(ctx, client, prior, actionAttrs...)
		return
	}

	if err := client.DeleteIssueComment(ctx, prior.Repository, prior.GitHubCommentID); err != nil {
		h.logger.Error("failed to delete unactioned superseded plan comment; it stays visible and is retried on the next supersede sweep",
			append(priorAttrs, "error", err)...)
		metrics.RecordPlanCommentRetirement(ctx, prior.Repository, "delete_error")
		h.restoreUndeletedPlanComment(ctx, client, prior, true)
		return
	}
	metrics.RecordPlanCommentRetirement(ctx, prior.Repository, "deleted")
	h.logger.Info("deleted unactioned superseded plan comment", priorAttrs...)
}

// restoreUndeletedPlanComment clears the deleted mark of a comment that is
// still on the timeline, so the next sweep lists it again. When the mark
// cannot be cleared and minimizeOnFailure is set, nothing would ever list the
// comment again, so it is minimized to keep the timeline collapsed.
func (h *Handler) restoreUndeletedPlanComment(ctx context.Context, client *ghclient.InstallationClient, prior *storage.PlanComment, minimizeOnFailure bool) {
	restoreCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), planCommentRestoreTimeout)
	defer cancel()
	err := h.service.Storage().PlanComments().UnmarkDeleted(restoreCtx, prior.ID)
	if err == nil {
		return
	}
	metrics.RecordPlanCommentRetirement(ctx, prior.Repository, "delete_unmark_error")
	if !minimizeOnFailure {
		h.logger.Error("failed to clear the deleted mark of a plan comment that stays on the timeline as a minimized comment; its row keeps both marks",
			append(planCommentAttrs(prior), "error", err)...)
		return
	}
	h.logger.Error("failed to clear the deleted mark of a plan comment that stays on the timeline; no later sweep lists it, so it is minimized instead",
		append(planCommentAttrs(prior), "error", err)...)
	h.minimizeDetached(ctx, client, prior)
}

// minimizeDetached minimizes a comment that no later sweep may list, so it
// runs on its own bounded context: a sweep cut short, or a restore that used
// up its own deadline, must not leave the comment expanded.
func (h *Handler) minimizeDetached(ctx context.Context, client *ghclient.InstallationClient, prior *storage.PlanComment, attrs ...any) {
	minimizeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), planCommentRestoreTimeout)
	defer cancel()
	h.minimizeSupersededPlanComment(minimizeCtx, client, prior, attrs...)
}

// planCommentAttrs builds the triage log attributes identifying one tracked
// plan comment.
func planCommentAttrs(prior *storage.PlanComment) []any {
	return []any{
		"repo", prior.Repository, "pr", prior.PullRequest,
		"database", prior.DatabaseName, "database_type", prior.DatabaseType,
		"environment_scope", prior.EnvironmentScope, "head_sha", prior.HeadSHA,
		"comment_id", prior.GitHubCommentID,
	}
}

// planCommentSupersedes reports whether the newly posted plan comment makes a
// prior comment in the same slot outdated. Any comment for a different head
// is stale — the plan it shows no longer matches the PR branch. On the same
// head, a comment is only replaced by one covering the same environment
// scope; a differently-scoped comment may be the sole visible plan for its
// environments, so it stays expanded.
func planCommentSupersedes(posted, prior *storage.PlanComment) bool {
	if prior.HeadSHA != posted.HeadSHA {
		return true
	}
	return prior.EnvironmentScope == posted.EnvironmentScope
}

// errCommentNotPosted reports a best-effort comment that did not post; the
// post already logged why.
var errCommentNotPosted = errors.New("comment not posted")

// errNewerPlanPosting reports a comment that was not posted because a plan
// stored after the one it renders has begun posting its own comment; the claim
// already logged which.
var errNewerPlanPosting = errors.New("a newer plan has begun posting its comment")

// publishPlans posts a comment rendering the plans and records the
// publication, so an automatic apply of the same head later compares its plan
// with the one the PR shows last. It stamps posting_at before the post, so a
// comment that posts without its shown record still leaves a trace, and an
// apply that finds one waits for confirmation instead of comparing with an
// older plan. If posting_at cannot be recorded, the comment is not posted.
// After the post it stamps shown_at; when the post fails it clears posting_at.
// post returns the posted comment's ID.
//
// A comment that renders unlessNewerThan, the stored plan it is about, records
// posting_at only while no primary plan of the same PR, database and
// environment stored after that plan has begun posting, in one storage
// operation so a newer plan that begins posting meanwhile is not missed. When
// one has, nothing is recorded or posted and errNewerPlanPosting is returned,
// since the comment would retire the newer plan's comment and leave an
// obsolete plan as the PR's answer.
func (h *Handler) publishPlans(ctx context.Context, planIDs []string, unlessNewerThan *storage.Plan, post func() (int64, error), attrs ...any) (int64, error) {
	ids := slices.DeleteFunc(slices.Clone(planIDs), func(id string) bool { return id == "" })
	if len(ids) == 0 {
		h.logger.Debug("comment renders no stored plan to record as shown", attrs...)
		return post()
	}
	plans := h.service.Storage().Plans()
	var err error
	if unlessNewerThan != nil {
		var newerPlanID string
		newerPlanID, err = plans.MarkPostingUnlessNewerPosting(ctx, ids, unlessNewerThan)
		if err == nil && newerPlanID != "" {
			h.logger.Info("not posting the plan comment: a plan of the environment stored after it has begun posting its own comment, which shows the newer plan",
				append(attrs, "plan_id", unlessNewerThan.PlanIdentifier, "environment", unlessNewerThan.Environment, "newer_plan_id", newerPlanID)...)
			return 0, errNewerPlanPosting
		}
	} else {
		err = plans.MarkPosting(ctx, ids)
	}
	if err != nil {
		h.logger.Error("comment not posted: could not record that it is about to show these plans, and an automatic apply of this head compares against the plans the PR is recorded showing",
			append(attrs, "plan_ids", ids, "error", err)...)
		return 0, fmt.Errorf("record plans %v as posting: %w", ids, err)
	}
	commentID, err := post()
	if err != nil {
		if clearErr := plans.ClearPosting(ctx, ids); clearErr != nil {
			h.logger.Error("failed to clear the posting record of plans whose comment did not post; an automatic apply of this head will wait for confirmation until a later plan comment posts",
				append(attrs, "plan_ids", ids, "post_error", err, "error", clearErr)...)
		}
		return 0, err
	}
	if err := plans.MarkShown(ctx, ids); err != nil {
		h.logger.Error("failed to record that a posted comment showed these plans; an automatic apply of this head will wait for confirmation until a later plan comment posts",
			append(attrs, "plan_ids", ids, "comment_id", commentID, "error", err)...)
	}
	return commentID, nil
}
