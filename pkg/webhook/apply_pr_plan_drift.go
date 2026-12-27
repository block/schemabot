package webhook

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/apitypes"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/ui"
	"github.com/block/schemabot/pkg/webhook/action"
	"github.com/block/schemabot/pkg/webhook/templates"
)

// planThisPRShowedBefore returns the plan the PR showed last for the same
// change before the automatic apply planned again: the same database,
// environment, head commit, deployment and target, covering the shards the
// apply runs (see showsTheShardsOf), as a primary plan rather than a rollout
// member's. Only a plan whose comment was posted counts,
// and the last one is the last to post, not the last to be made: two plans of
// one head can post in the other order. A plan is stored before its comment, so
// one whose comment failed to post, or was held back because the visible
// comment still answered, is a plan nobody saw, and the comparison stays with
// the last one somebody did. It returns nil when the PR showed no such plan,
// which leaves the apply's own comment as the first disclosure. The plan it
// returns can lack ShownAt (see publicationUnrecorded).
//
// A push that changes no schema input keeps the visible plan comment of an
// earlier head rather than posting a new one, so the PR can show no plan of
// the current head at all. The plan behind the newest visible comment that
// covers the apply's environment is then what the operator saw, and it is the
// one compared. When the PR showed a plan of the change at an earlier head but
// no tracked comment accounts for it, as when a comment posted and recording
// it failed, which plan the PR shows is unknown, and it returns
// errShownPlanCommentUntracked.
func (h *Handler) planThisPRShowedBefore(ctx context.Context, current *storage.Plan) (*storage.Plan, error) {
	plans, err := h.service.Storage().Plans().GetByPR(ctx, current.Repository, current.PullRequest)
	if err != nil {
		return nil, fmt.Errorf("list plans of %s#%d: %w", current.Repository, current.PullRequest, err)
	}
	if shown := lastPostedPlanOfChange(plans, current); shown != nil {
		return shown, nil
	}
	visible, err := h.visiblePlanCommentCovering(ctx, current)
	if err != nil {
		return nil, err
	}
	if visible != nil && visible.HeadSHA != "" && visible.HeadSHA != current.HeadSHA {
		if shown := lastPostedPlanOfChangeAtHead(plans, current, visible.HeadSHA); shown != nil {
			h.logger.Info("comparing the apply's plan with the plan behind the visible comment of an earlier head",
				"repo", current.Repository, "pr", current.PullRequest, "database", current.Database,
				"database_type", current.DatabaseType, "environment", current.Environment,
				"head_sha", current.HeadSHA, "shown_head_sha", visible.HeadSHA, "shown_plan_id", shown.PlanIdentifier)
			return shown, nil
		}
	}
	if earlier := lastPostedPlanOfChangeAtEarlierHead(plans, current); earlier != nil {
		return nil, fmt.Errorf("plan %s of %s#%d for database %s environment %s posted at head %s, but no tracked plan comment covers it: %w",
			earlier.PlanIdentifier, current.Repository, current.PullRequest, current.Database, current.Environment, earlier.HeadSHA, errShownPlanCommentUntracked)
	}
	h.logger.Debug("the PR showed no plan of this change at any head; the apply's own comment discloses its plan",
		"repo", current.Repository, "pr", current.PullRequest, "database", current.Database,
		"database_type", current.DatabaseType, "environment", current.Environment, "head_sha", current.HeadSHA)
	return nil, nil
}

// errShownPlanCommentUntracked is planThisPRShowedBefore finding a plan the PR
// showed at an earlier head with no tracked plan comment to say whether it is
// still the one the PR shows.
var errShownPlanCommentUntracked = errors.New("a plan this PR showed has no tracked plan comment")

// visiblePlanCommentCovering returns the newest unretired plan comment of
// current's database whose environments include current's environment, or
// nil. Unlike visiblePlanComment, which the auto-plan uses to decide whether
// its own full-scope comment still answers, it also counts a comment scoped to
// fewer environments, such as one a plan of a single environment posted.
func (h *Handler) visiblePlanCommentCovering(ctx context.Context, current *storage.Plan) (*storage.PlanComment, error) {
	comments, err := h.service.Storage().PlanComments().ListUnretiredForSlot(ctx, current.Repository, current.PullRequest, current.Database, string(current.DatabaseType))
	if err != nil {
		return nil, fmt.Errorf("read the plan comments %s#%d shows for database %s: %w", current.Repository, current.PullRequest, current.Database, err)
	}
	for _, comment := range slices.Backward(comments) {
		if planCommentScopeCovers(comment.EnvironmentScope, current.Environment) {
			return comment, nil
		}
	}
	return nil, nil
}

// planCommentAppliedFrom returns the storage ID of the plan comment the PR
// shows for the database and environment as the apply is made, which is the
// comment the apply acts on, so plan comment clean-up reads it from the apply
// instead of working it out from recorded times. It returns 0 when the PR
// shows no such comment or it cannot be read: the apply then records none,
// and clean-up falls back to recorded times, as for an apply an older release
// made.
func (h *Handler) planCommentAppliedFrom(ctx context.Context, slot planCommentDatabase, environment string) int64 {
	comment, err := h.visiblePlanCommentCovering(ctx, &storage.Plan{
		Repository: slot.repo, PullRequest: slot.pr,
		Database: slot.database, DatabaseType: slot.databaseType, Environment: environment,
	})
	if err != nil {
		h.logger.Warn("could not read the plan comment this apply acts on; the apply records none, and plan comment clean-up falls back to recorded times for it",
			"repo", slot.repo, "pr", slot.pr, "database", slot.database,
			"database_type", slot.databaseType, "environment", environment, "error", err)
		return 0
	}
	if comment == nil {
		h.logger.Debug("the PR shows no plan comment covering this apply's environment, so the apply records none and plan comment clean-up falls back to recorded times for it",
			"repo", slot.repo, "pr", slot.pr, "database", slot.database,
			"database_type", slot.databaseType, "environment", environment)
		return 0
	}
	return comment.ID
}

// lastPostedPlanOfChange returns, of the plans, the one whose comment began
// posting last among those showing the same change as current, or nil.
func lastPostedPlanOfChange(plans []*storage.Plan, current *storage.Plan) *storage.Plan {
	return lastPostedPlanOfChangeAtHead(plans, current, current.HeadSHA)
}

// planCommentScopeCovers reports whether a plan comment's environment scope,
// the sorted comma-joined environments it covers, includes environment. Plans
// and applies store their environment folded to lower case while the comment
// keeps the configured casing, so both sides are folded before they are
// compared. Comparisons of one comment's scope with another's, such as
// whether a newer comment supersedes an older one, stay exact on purpose:
// both sides come from config, so they agree while its casing does.
func planCommentScopeCovers(scope, environment string) bool {
	return slices.Contains(strings.Split(storage.CanonicalKey(scope), ","), storage.CanonicalKey(environment))
}

// lastPostedPlanOfChangeAtEarlierHead returns, of the plans made for heads
// other than current's, the one whose comment began posting last among those
// showing the same change as current at their own head, or nil.
func lastPostedPlanOfChangeAtEarlierHead(plans []*storage.Plan, current *storage.Plan) *storage.Plan {
	var shown *storage.Plan
	for _, plan := range plans {
		if plan.HeadSHA == current.HeadSHA || !showsTheSameChangeAtHead(plan, current, plan.HeadSHA) {
			continue
		}
		if shown == nil || postedAfter(plan, shown) {
			shown = plan
		}
	}
	return shown
}

// lastPostedPlanOfChangeAtHead is lastPostedPlanOfChange for plans made for
// headSHA, which may be an earlier head of the PR than current's.
func lastPostedPlanOfChangeAtHead(plans []*storage.Plan, current *storage.Plan, headSHA string) *storage.Plan {
	var shown *storage.Plan
	for _, plan := range plans {
		if !showsTheSameChangeAtHead(plan, current, headSHA) {
			continue
		}
		if shown == nil || postedAfter(plan, shown) {
			shown = plan
		}
	}
	return shown
}

// postedAfter reports whether plan's comment began posting after other's,
// taking the later-stored plan when both began at the same instant.
func postedAfter(plan, other *storage.Plan) bool {
	if plan.PostingAt.Equal(*other.PostingAt) {
		return plan.ID > other.ID
	}
	return plan.PostingAt.After(*other.PostingAt)
}

// publicationUnrecorded reports whether the plan's comment began posting but
// was never recorded as posted: it is still posting, or it posted and the
// record failed. Whether the PR shows this plan is then unknown.
func publicationUnrecorded(plan *storage.Plan) bool {
	return plan.ShownAt == nil
}

// showsTheSameChangeAtHead reports whether plan is an earlier plan of the
// change current plans, whose comment began posting: made for headSHA on the
// same PR, against the same database, environment and rollout member, and
// covering the shards current runs (see showsTheShardsOf).
func showsTheSameChangeAtHead(plan, current *storage.Plan, headSHA string) bool {
	return plan.PlanIdentifier != current.PlanIdentifier &&
		plan.PostingAt != nil &&
		plan.ID < current.ID &&
		plan.HeadSHA != "" && plan.HeadSHA == headSHA &&
		plan.PrimaryPlanIdentifier == "" &&
		plan.Database == current.Database &&
		plan.DatabaseType == current.DatabaseType &&
		plan.Environment == current.Environment &&
		plan.Deployment == current.Deployment &&
		plan.Target == current.Target &&
		plan.NarrowedTo == current.NarrowedTo &&
		showsTheShardsOf(plan, current)
}

// showsTheShardsOf reports whether plan showed the work current runs on its
// shards. A plan of every shard shows every shard's work, so it counts for a
// plan narrowed to some shards as well as for another plan of every shard: an
// apply narrowed to shards the PR showed only in its plan of every shard is
// compared with that plan, and asks again for what it did not show. A plan
// narrowed to some shards shows only theirs, so it counts only for a plan
// narrowed within them.
func showsTheShardsOf(plan, current *storage.Plan) bool {
	if len(plan.NarrowedToShards) == 0 {
		return true
	}
	if len(current.NarrowedToShards) == 0 {
		return false
	}
	for _, shard := range current.NarrowedToShards {
		if !slices.Contains(plan.NarrowedToShards, shard) {
			return false
		}
	}
	return true
}

// prPlanChanged reports whether the plan the apply would run differs from the
// one the PR showed in anything the apply executes or the comment showed: the
// table changes and each shard's own changes, the objects each statement acts
// on, how each runs, its unsafe verdict, and the finalizers and VSchema.
func prPlanChanged(shown, current *storage.Plan) bool {
	shown, current = narrowedApplyWork(shown, current)
	return api.MemberWorkDifference(shown, current) != api.WorkUnchanged
}

// prRoundOtherTargetsChanged reports whether a target other than the primary
// has a plan in the apply's round that differs from its plan in the round the
// PR showed, including a target only one of the two rounds planned with work.
// prPlanChanged compares the primary target, so a rollout whose only change is
// on another target still pauses. When one did change, it returns every
// changed target of the round, the primary included, for the comment to name.
func (h *Handler) prRoundOtherTargetsChanged(ctx context.Context, shown, current *storage.Plan, environment string) ([]changedRoundTarget, error) {
	shownMembers, err := h.service.MemberPlansForReviewRound(ctx, shown, environment)
	if err != nil {
		return nil, fmt.Errorf("load the other targets' plans of round %s: %w", shown.PlanIdentifier, err)
	}
	currentMembers, err := h.service.MemberPlansForReviewRound(ctx, current, environment)
	if err != nil {
		return nil, fmt.Errorf("load the other targets' plans of round %s: %w", current.PlanIdentifier, err)
	}
	changed := changedRoundTargets(roundWithPrimary(shown, shownMembers), roundWithPrimary(current, currentMembers))
	for _, target := range changed {
		if target.is != current && target.was != shown {
			return changed, nil
		}
	}
	return nil, nil
}

// narrowedApplyWork returns shown and current as the work an apply of current
// runs. An apply narrowed to some shards runs only those shards' own changes,
// which are what it builds its operations from, and holds back the namespace
// finalizers, so a plan of it is compared by those shards alone: a change on a
// shard it leaves for later neither pauses it nor asks again for
// --allow-unsafe. A plan of every shard is returned as it is.
func narrowedApplyWork(shown, current *storage.Plan) (*storage.Plan, *storage.Plan) {
	if len(current.NarrowedToShards) == 0 {
		return shown, current
	}
	return shardWorkOf(shown, current.NarrowedToShards), shardWorkOf(current, current.NarrowedToShards)
}

// shardWorkOf is plan reduced to the named shards' own changes, with no
// namespace-level entries or finalizers.
func shardWorkOf(plan *storage.Plan, shards []string) *storage.Plan {
	work := *plan
	work.Namespaces = nil
	work.Shards = nil
	for _, sp := range plan.Shards {
		if slices.Contains(shards, sp.Shard) {
			work.Shards = append(work.Shards, sp)
		}
	}
	return &work
}

// planChangedSincePRPlanCause names how the plan the apply would run differs
// from the one the PR showed, so the reader sees what the database changed
// without comparing two comments: per table for the statements, per shard for
// a shard's own statements, and per table for a statement that now acts on
// another object. A difference outside those, such as how a statement runs,
// is named once for the whole plan.
func planChangedSincePRPlanCause(shown, current *storage.Plan) *templates.PausedApplyCauseData {
	shown, current = narrowedApplyWork(shown, current)
	entries := planDriftEntries(planDriftStatements(storedPlanIdentities(current)), planDriftStatements(storedPlanIdentities(shown)), "")
	entries = append(entries, shardStatementEntries(shown, current)...)
	entries = append(entries, changedObjectEntries(api.ObjectsChangedSinceReview(shown, current), "")...)
	if len(entries) == 0 {
		entries = targetPlanDriftEntries(shown, current, "")
	}
	// A plan of an earlier head can differ because the push changed the
	// schema files as well as because the database changed, so its heading
	// names neither.
	heading := fmt.Sprintf("The database changed since this PR's plan at %s, so the apply plans different changes", ui.FormatUTCMinute(shown.CreatedAt))
	if shown.HeadSHA != current.HeadSHA {
		heading = fmt.Sprintf("This apply plans different changes from the PR's plan at %s, made for an earlier commit", ui.FormatUTCMinute(shown.CreatedAt))
	}
	return &templates.PausedApplyCauseData{
		Heading: heading,
		Entries: capPlanDriftEntries(entries),
	}
}

// unsafeChangesNotShown returns the unsafe changes current would run that
// shown did not have, so a paused apply asks for --allow-unsafe again rather
// than letting an opt-in given against shown cover them. A statement counts as
// shown only when shown ran the same statement on the same table and shard,
// against the same objects as the engine recorded them, and called it unsafe
// for the same findings; a VSchema change, only when shown recorded the same
// finding for the same namespace as many times. Each plan is read the way its
// comment lists unsafe changes: per shard in a namespace with an unsafe
// per-shard change, whose namespace-level entries only represent those
// shards, and from the namespace-level entries everywhere else.
func unsafeChangesNotShown(shown, current *storage.Plan) []templates.UnsafeChangeData {
	shown, current = narrowedApplyWork(shown, current)
	type statementKey struct{ namespace, shard, table, operation, ddl string }
	eachUnsafeStatement := func(plan *storage.Plan, fn func(key statementKey, tc storage.TableChange)) {
		type shardChange struct {
			shard string
			tc    storage.TableChange
		}
		shardView := make(map[string]bool)
		var shardChanges []shardChange
		for _, shard := range plan.Shards {
			for _, tc := range shard.Changes {
				if tc.Namespace == "" {
					tc.Namespace = shard.Namespace
				}
				if tc.RequiresUnsafeOptIn() {
					shardView[tc.Namespace] = true
				}
				shardChanges = append(shardChanges, shardChange{shard.Shard, tc})
			}
		}
		visit := func(shard string, tc storage.TableChange) {
			if tc.RequiresUnsafeOptIn() {
				fn(statementKey{tc.Namespace, shard, tc.Table, strings.ToLower(tc.Operation), tc.DDL}, tc)
			}
		}
		for _, tc := range plan.FlatDDLChanges() {
			if !shardView[tc.Namespace] {
				visit("", tc)
			}
		}
		for _, c := range shardChanges {
			if shardView[c.tc.Namespace] {
				visit(c.shard, c.tc)
			}
		}
	}

	shownAs := make(map[statementKey][]storage.TableChange)
	eachUnsafeStatement(shown, func(key statementKey, tc storage.TableChange) {
		shownAs[key] = append(shownAs[key], tc)
	})
	sameConsent := func(current storage.TableChange) func(storage.TableChange) bool {
		return func(shown storage.TableChange) bool {
			return api.SameUnsafeReason(shown.UnsafeReason, current.UnsafeReason) && maps.Equal(shown.Metadata, current.Metadata)
		}
	}
	var notShown []templates.UnsafeChangeData
	eachUnsafeStatement(current, func(key statementKey, tc storage.TableChange) {
		if slices.ContainsFunc(shownAs[key], sameConsent(tc)) {
			return
		}
		// The reason is the plan comment's own, the one for a drop the engine
		// gave none for included.
		reason := tc.UnsafeOptInReason()
		if key.shard != "" {
			at := slices.IndexFunc(notShown, func(c templates.UnsafeChangeData) bool {
				return len(c.Shards) > 0 && c.Table == tc.Table && c.DDL == tc.DDL && c.Reason == reason
			})
			if at >= 0 {
				notShown[at].Shards = append(notShown[at].Shards, key.shard)
				return
			}
		}
		entry := templates.UnsafeChangeData{Table: tc.Table, Reason: reason, DDL: tc.DDL, ChangeType: tc.Operation}
		if key.shard != "" {
			entry.Shards = []string{key.shard}
		}
		notShown = append(notShown, entry)
	})

	type vschemaFinding struct{ namespace, reason string }
	shownVSchema := make(map[vschemaFinding]int)
	for _, c := range shown.UnsafeVSchemaChanges() {
		shownVSchema[vschemaFinding{c.Namespace, c.Reason}]++
	}
	for _, c := range current.UnsafeVSchemaChanges() {
		finding := vschemaFinding{c.Namespace, c.Reason}
		if shownVSchema[finding] > 0 {
			shownVSchema[finding]--
			continue
		}
		notShown = append(notShown, templates.UnsafeChangeData{
			Table:            c.Namespace + "/vschema.json",
			Reason:           c.Reason,
			ChangeType:       apitypes.VSchemaChangeType,
			VSchemaNamespace: c.Namespace,
		})
	}
	return notShown
}

// roundUnsafeChangesNotShown is unsafeChangesNotShown over a whole rollout
// round: the unsafe changes current's primary target would run that shown's did
// not have, then those of each other target, found by comparing the plan each
// target has in current's round with the plan it has in shown's round. When any
// other target has such a change, every change names its target, the primary's
// included. A comparison that cannot be made returns an error and no changes,
// so the caller leaves the opt-in out: the primary target is not the one shown's
// plan reviewed, a round cannot be read, shown's round planned each target on
// its own while current's runs the primary's plan on every target, so a change
// shown only for the primary would now run on targets it was never shown for,
// or a target that now has an unsafe change had no plan in shown's round to hold
// it against, which returns an *unplannedUnsafeTargetsError naming them.
func (h *Handler) roundUnsafeChangesNotShown(ctx context.Context, shown, current *storage.Plan, environment string) ([]templates.UnsafeChangeData, error) {
	if shown.MemberID() != current.MemberID() {
		return nil, fmt.Errorf("plan %s was made for target %s, not the target of plan %s",
			shown.PlanIdentifier, shown.MemberID(), current.PlanIdentifier)
	}
	shownMembers, err := h.service.MemberPlansForReviewRound(ctx, shown, environment)
	if err != nil {
		return nil, fmt.Errorf("load the other targets' plans of round %s: %w", shown.PlanIdentifier, err)
	}
	currentMembers, err := h.service.MemberPlansForReviewRound(ctx, current, environment)
	if err != nil {
		return nil, fmt.Errorf("load the other targets' plans of round %s: %w", current.PlanIdentifier, err)
	}
	if len(shownMembers) > 0 && len(currentMembers) == 0 {
		return nil, fmt.Errorf("round %s planned each target on its own, but round %s runs the primary target's plan on every target",
			shown.PlanIdentifier, current.PlanIdentifier)
	}
	primaryChanges := unsafeChangesNotShown(shown, current)
	round := roundWithPrimary(current, currentMembers)
	var memberChanges []templates.UnsafeChangeData
	var unplanned []string
	for _, member := range slices.Sorted(maps.Keys(currentMembers)) {
		plan := currentMembers[member]
		was, paired := shownMembers[member]
		if !paired {
			was = &storage.Plan{}
		}
		changes := unsafeChangesNotShown(was, plan)
		if len(changes) == 0 {
			continue
		}
		name := api.RoundMemberName(plan, round)
		if !paired {
			unplanned = append(unplanned, name)
			continue
		}
		for i := range changes {
			changes[i].Targets = []string{name}
		}
		memberChanges = append(memberChanges, changes...)
	}
	if len(unplanned) > 0 {
		return nil, &unplannedUnsafeTargetsError{round: shown.PlanIdentifier, targets: unplanned}
	}
	if len(memberChanges) > 0 {
		// An entry with no target reads as a change every target carries, so
		// once another target is named the primary's changes are named too.
		primary := api.RoundMemberName(current, round)
		for i := range primaryChanges {
			primaryChanges[i].Targets = []string{primary}
		}
	}
	return append(primaryChanges, memberChanges...), nil
}

// unplannedUnsafeTargetsError names the targets that now have unsafe changes
// but had no plan in the round --allow-unsafe was given against, so nothing
// there showed them.
type unplannedUnsafeTargetsError struct {
	round   string
	targets []string
}

func (e *unplannedUnsafeTargetsError) Error() string {
	return fmt.Sprintf("targets %s have unsafe changes but no plan in round %s to compare them with", strings.Join(e.targets, ", "), e.round)
}

// unsafeConsentUnplannedTargets returns the targets an unplannedUnsafeTargetsError
// names, or nil for any other error.
func unsafeConsentUnplannedTargets(err error) []string {
	var unplanned *unplannedUnsafeTargetsError
	if errors.As(err, &unplanned) {
		return unplanned.targets
	}
	return nil
}

// shardStatementEntries names each shard whose own statements differ between
// the two plans, including a shard only one of them has.
func shardStatementEntries(was, is *storage.Plan) []string {
	type shardKey struct{ namespace, shard string }
	changesByShard := func(plan *storage.Plan) map[shardKey][]storage.TableChange {
		byShard := make(map[shardKey][]storage.TableChange, len(plan.Shards))
		for _, shard := range plan.Shards {
			key := shardKey{shard.Namespace, shard.Shard}
			byShard[key] = append(byShard[key], shard.Changes...)
		}
		return byShard
	}
	before, after := changesByShard(was), changesByShard(is)
	keys := make(map[shardKey]struct{}, len(before)+len(after))
	for key := range before {
		keys[key] = struct{}{}
	}
	for key := range after {
		keys[key] = struct{}{}
	}
	sorted := slices.SortedFunc(maps.Keys(keys), func(a, b shardKey) int {
		return cmp.Or(cmp.Compare(a.namespace, b.namespace), cmp.Compare(a.shard, b.shard))
	})
	var entries []string
	for _, key := range sorted {
		if slices.EqualFunc(before[key], after[key], api.SameStatement) {
			continue
		}
		entries = append(entries, fmt.Sprintf("Shard `%s/%s`: its statements changed", key.namespace, key.shard))
	}
	return entries
}

// capPlanDriftEntries keeps a drift disclosure to planDriftEntryCap entries
// and counts the rest.
func capPlanDriftEntries(entries []string) []string {
	if len(entries) <= planDriftEntryCap {
		return entries
	}
	remaining := len(entries) - planDriftEntryCap
	return append(entries[:planDriftEntryCap:planDriftEntryCap],
		fmt.Sprintf("and %d more %s", remaining, ui.PluralizeLabel("change", "changes", remaining)))
}

// pauseAutomaticApply turns an automatic apply into a pending confirmation:
// the lock already pins this plan, so the comment it posts is the one
// apply-confirm acts on. The check record is stored before the comment, so the
// pause is acknowledged only once the stored check state blocks the merge gate
// on the pending changes. A storage failure puts the lock back the way the
// command found it (keyed on this plan's intent) and stays retryable: the re-drive plans from the top,
// reacquires the lock, and reaches the same pause, so the pause is never
// acknowledged over unknown check state. reason names the pause in logs.
func (h *Handler) pauseAutomaticApply(
	ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, installationID int64,
	schemaResult *ghclient.SchemaRequestResult, planResp *apitypes.PlanResponse, environment, requestedBy string,
	result CommandResult, rollout reviewDriftOutcome, runsMemberWork bool, commentData templates.PlanCommentData, reason string,
) (bool, error) {
	database, dbType := schemaResult.Database, schemaResult.Type
	headSHA, checkErr := h.storeApplyCheckRecord(ctx, client, repo, pr, schemaResult, planResp, environment, rollout, runsMemberWork)
	if errors.Is(checkErr, errPRClosed) {
		return h.stopApplyOnClosedPR(ctx, client, repo, pr, installationID, database, dbType, environment, planResp.PlanID, requestedBy, result.SuppressRetryComments)
	}
	if checkErr != nil {
		h.logger.Error("failed to store check state for a paused automatic apply; the merge gate does not reflect the pending changes, so the command stays retryable",
			"repo", repo, "pr", pr, "database", database, "database_type", dbType,
			"environment", environment, "plan_id", planResp.PlanID, "reason", reason, "error", checkErr)
		h.restoreApplyLock(ctx, applyLockPin{repo: repo, pr: pr, database: database, dbType: dbType, environment: environment,
			planID: planResp.PlanID, found: result.LockFound}, reason+" check state store failure")
		if !result.SuppressRetryComments {
			h.postCommandError(repo, pr, installationID, action.Apply, environment, requestedBy,
				"SchemaBot could not record the check state for this apply. Retry the command, and see server logs if it persists.")
		}
		return true, fmt.Errorf("apply command %s check record %s#%d: %w", reason, repo, pr, checkErr)
	}
	if headSHA != "" {
		h.foldAggregateWithCatchUp(ctx, client, planFold{repo: repo, pr: pr, headSHA: headSHA, path: planFoldPathPausedApply,
			environment: environment, database: database})
	}
	retry, postErr := h.postPendingConfirmation(ctx, repo, pr, installationID, requestedBy, result, database, dbType, environment, planResp.PlanID,
		templates.RenderPlanComment(commentData), reason+" disclosure post failure")
	if postErr != nil {
		return retry, fmt.Errorf("apply command %s disclosure %s#%d: %w", reason, repo, pr, postErr)
	}
	return retry, nil
}
