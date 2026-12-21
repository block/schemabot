package webhook

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"

	"github.com/block/schemabot/pkg/engine"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/proto/ternconv"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/routing"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
	"github.com/block/schemabot/pkg/webhook/templates"
)

// plannedPrimaryMember is the rollout member the primary plan was created
// against, as the plan response recorded it: the deployment and target, and
// the namespaces the target's entry selected. The rollup checks all three
// against its own resolution, so a config reloaded between the plan and the
// rollup fails closed instead of pairing this plan with a different placement.
func plannedPrimaryMember(planResp *apitypes.PlanResponse) routing.ExecutionTarget {
	return routing.ExecutionTarget{
		Deployment: planResp.Deployment,
		Target:     planResp.Target,
		Namespaces: planResp.SelectedNamespaces,
	}
}

// reviewTimeDrift computes the review-time drift rollup for a database and
// environment and turns it into the check-record outcome plus the preview
// rendering of that rollup.
//
// It returns a clean outcome when every deployment matches the primary plan,
// and a blocked outcome on any divergence, a deployment that could not be diffed
// or compared, or a failure to compute the rollup at all: without a trustworthy
// comparison SchemaBot cannot confirm the reviewed change is safe to apply
// everywhere, so the plan check fails closed. A computed rollup's outcome also
// counts the members that still have work, so a check whose primary target is
// already at the desired schema does not pass while another member is not.
//
// The primary plan reporting errors is not a drift signal — that generic plan
// failure already fails the check on its own — so the rollup is skipped and the
// outcome is not-evaluated, avoiding N-1 live per-deployment diffs whose result
// the rollup would classify entirely from the unusable baseline anyway.
//
// On a successful rollup the preview data is nil for a single-deployment
// database (nothing to compare) and non-nil otherwise, so the PR comment can
// show a uniform "same plan everywhere" line or a per-deployment breakdown even
// when the primary plan is a clean no-op. On a rollup failure the
// preview is always non-nil (Computed:false), regardless of deployment count,
// so the PR comment explains why the check is failing closed.
//
// A plan narrowed to one rollout member with --target is not rolled up: the
// rollup compares every deployment against the rollout's primary member, and a
// narrowed plan is of whichever member it names. It is reported not evaluated,
// which records nothing about drift; a narrowed apply blocks the check on its
// own terms (storeNarrowedApplyCheck) and keeps a drift block already stored.
// A narrowed apply is not refused on drift: applying to one target at a time
// is how an operator brings diverged targets back in line, and the stored
// block stays until a rollup of the whole environment finds them converged.
//
// primaryPlan is the primary plan proto returned by
// executePlanProtoWithTransientRetry, reused as the rollup baseline so the
// comparison is against exactly what was reviewed. primaryMember is the
// deployment and target that plan was created against.
func (h *Handler) reviewTimeDrift(ctx context.Context, planReq api.PlanRequest, primaryPlan *ternv1.PlanResponse, planResp *apitypes.PlanResponse, repo string, pr int) (reviewDriftOutcome, *templates.DeploymentDriftData) {
	var cleanupHasSchemaWork bool
	if len(planReq.DropHiddenTables) > 0 {
		primaryChanges := tern.ChangeSet{Changes: primaryPlan.GetChanges(), Shards: primaryPlan.GetShards()}
		cleanupHasSchemaWork = hasDeclarativeWork(primaryChanges, planReq.DropHiddenTables, planReq.DropTables, planResp.NarrowedToShards)
	}
	if planNarrowed(planResp) {
		h.logger.Info("skipping review-time drift rollup: the plan was narrowed to one rollout member or to some shards",
			"repo", repo, "pr", pr, "database", planReq.Database, "environment", planReq.Environment,
			"plan_id", planResp.PlanID, "narrowed_to", planResp.NarrowedTo, "narrowed_to_shards", planResp.NarrowedToShards)
		return reviewDriftOutcome{state: driftNotEvaluated, hiddenDropHasSchemaWork: cleanupHasSchemaWork}, nil
	}
	primaryMember := plannedPrimaryMember(planResp)
	if len(primaryPlan.GetErrors()) > 0 {
		h.logger.Debug("skipping review-time drift rollup: primary plan reported errors",
			"repo", repo, "pr", pr, "database", planReq.Database, "environment", planReq.Environment)
		return reviewDriftOutcome{state: driftNotEvaluated}, nil
	}

	rollup, err := h.service.RollupReviewTimeDrift(ctx, planReq, primaryPlan, primaryMember)
	if _, refused := errors.AsType[*api.PRSchemaAdmissionError](err); refused {
		return reviewDriftOutcome{admissionErr: err}, nil
	}
	if err != nil {
		h.logger.Error("review-time drift rollup failed",
			"repo", repo,
			"pr", pr,
			"database", planReq.Database,
			"database_type", planReq.Type,
			"environment", planReq.Environment,
			"plan_id", planResp.PlanID,
			"error", err)
		if len(planReq.DropHiddenTables) > 0 {
			return reviewDriftOutcome{state: driftBlocked, hiddenDropErr: err}, nil
		}
		// Keep the stored Change column short and stable; the root cause is in the
		// log above, and the raw error is untrusted for the aggregate's markdown.
		// The preview says drift could not be verified so reviewers see why the
		// check is failing closed.
		return reviewDriftOutcome{
			state:   driftBlocked,
			summary: "drift check failed (see the server logs)",
		}, &templates.DeploymentDriftData{Computed: false}
	}
	if len(planReq.DropHiddenTables) > 0 && !cleanupHasSchemaWork {
		cleanupHasSchemaWork = slices.ContainsFunc(rollup.Entries, func(entry api.DeploymentRollupEntry) bool {
			return hasDeclarativeWork(entry.ChangeSet, planReq.DropHiddenTables, planReq.DropTables, nil)
		})
	}
	planResp.HiddenTableDrops = rollup.HiddenTableDrops
	if planResp.RunningApply != nil {
		rollup = rollup.WithoutInvalidIndexRebuildNotes()
	}
	preview := reviewDriftPreview(rollup,
		"repo", repo, "pr", pr, "database", planReq.Database, "environment", planReq.Environment)
	if rollup.Clean {
		return reviewDriftOutcome{state: driftClean, work: memberWorkOf(&rollup), hiddenDropHasSchemaWork: cleanupHasSchemaWork}, preview
	}
	return reviewDriftOutcome{
		state:   driftBlocked,
		summary: summarizeReviewDrift(rollup),
		work:    memberWorkOf(&rollup),
	}, preview
}

// erroredDriftDetail is the sanitized detail shown in the PR preview for a
// deployment whose diff could not be computed. The raw error is untrusted for
// PR markdown (it can carry internal hostnames, IPs, or DSN fragments) and is
// logged server-side instead.
const erroredDriftDetail = "diff failed (see the server logs)"

// reviewDriftPreview builds the PR-preview rendering data for a computed
// rollup, carrying each target's table sizes when the rollup is clean so the
// size section totals a table across the targets that change it. A blocked
// rollup's targets do not apply one primary plan, so its preview carries no
// target sizes and the section shows the primary plan's. logAttrs identify
// the plan in logs.
func reviewDriftPreview(rollup api.PlanRollup, logAttrs ...any) *templates.DeploymentDriftData {
	preview := deploymentDriftPreview(rollup)
	if preview == nil {
		return nil
	}
	if !rollup.Clean {
		slog.Debug("review-time drift rollup is blocked; the size section shows the primary plan's sizes, not each target's", logAttrs...)
		return preview
	}
	preview.TableSizes = targetTableSizes(rollup, logAttrs...)
	preview.DiscardedCopies = targetDiscardedCopies(rollup)
	return preview
}

// targetDiscardedCopies lists the unfinished copies applying the other
// targets' own plans discards, each naming its target the way the rest of the
// comment does.
func targetDiscardedCopies(rollup api.PlanRollup) []templates.TargetExistingCopy {
	names := rollupMemberNames(rollup)
	var out []templates.TargetExistingCopy
	for _, d := range rollup.MemberDiscardedCopies() {
		discarded, _, _ := splitExistingCopies([]*apitypes.ExistingCopyResponse{d.Copy})
		for _, c := range discarded {
			out = append(out, templates.TargetExistingCopy{Target: names[d.Entry], Copy: c})
		}
	}
	return out
}

// deploymentDriftPreview turns a computed rollup into the PR-preview rendering
// data. It returns nil for a single-deployment database: with one deployment
// there is nothing to compare, so a "same plan everywhere" line would be noise.
func deploymentDriftPreview(rollup api.PlanRollup) *templates.DeploymentDriftData {
	if len(rollup.Entries) <= 1 {
		return nil
	}
	entries := make([]templates.DeploymentDriftEntry, len(rollup.Entries))
	for i, e := range rollup.Entries {
		entry := templates.DeploymentDriftEntry{
			Deployment: e.Deployment,
			Target:     e.Target,
			Primary:    i == 0,
			Class:      e.Class.String(),
			Blocked:    e.Blocked,
		}
		switch e.Class {
		case api.DeploymentDiverged:
			entry.Detail = describeDriftDiff(e.Diff)
		case api.DeploymentErrored:
			// A member the engine refused for the declared schema shows the
			// refusal, the same detail the plan response gives the CLI for it.
			if detail, ok := api.MemberRefusalDetail(e.Err); ok {
				entry.Detail = detail
				break
			}
			// Any other diff error can wrap dial failures carrying internal
			// hostnames, IPs, or DSN fragments, so it stays out of the PR
			// markdown. The root cause is logged with the deployment in
			// RollupReviewTimeDrift; the preview shows only a sanitized line.
			entry.Detail = erroredDriftDetail
		}
		entries[i] = entry
	}
	independent := rollup.Planning == api.PlanIndependent
	data := &templates.DeploymentDriftData{
		Deployments:              entries,
		Clean:                    rollup.Clean,
		Computed:                 true,
		Independent:              independent,
		UnmatchedDropTables:      rollup.UnmatchedDropTables(),
		IgnoredManagedNamespaces: rollup.IgnoredManagedNamespaces(),
	}
	// Grouping describes the targets that were planned, so it is only meaningful
	// once every one of them was. A blocked rollup lists each member on its own
	// instead: the operator's next step is the member that could not be planned,
	// not the plans of an apply that cannot run.
	//
	// Mirrored members are left ungrouped because a clean mirrored rollup has
	// already proved they are one group. Saying so a second time, in the
	// vocabulary of a fleet that may diverge, would suggest the agreement was an
	// outcome rather than the requirement that let the check pass.
	if rollup.Clean && independent {
		data.Plans = deploymentPlanGroups(rollup)
	}
	return data
}

// addMemberLint records that a target raised each of its advisory lint
// findings, folding a finding into the group's entry for it when another target
// already raised it. Error-severity findings are left out: they are unsafe
// changes, which the plan discloses and gates as such, the way a single plan's
// lint section leaves them out.
func addMemberLint(group []templates.LintViolationData, member []*ternv1.LintViolation, target string) []templates.LintViolationData {
	for _, v := range member {
		if v.GetSeverity() == "error" {
			continue
		}
		i := slices.IndexFunc(group, func(f templates.LintViolationData) bool {
			return f.Namespace == v.GetNamespace() && f.Table == v.GetTable() && f.Message == v.GetMessage()
		})
		if i < 0 {
			group = append(group, templates.LintViolationData{
				Message:    v.GetMessage(),
				Table:      v.GetTable(),
				Column:     v.GetColumn(),
				LinterName: v.GetLinter(),
				Suggestion: v.GetSuggestion(),
				Context:    v.GetContext(),
				Namespace:  v.GetNamespace(),
			})
			i = len(group) - 1
		}
		if !slices.Contains(group[i].Targets, target) {
			group[i].Targets = append(group[i].Targets, target)
		}
	}
	return group
}

// deploymentPlanGroups groups the rollout's members by the plan each would run,
// one entry per distinct plan.
//
// Members are grouped on api.ChangeLabelsKey: the work fingerprint, which two
// members share exactly when their plans are the same work, wherever each
// member's schema name is its own, together with the
// catalog-only label and the notes of each change, which each member derives
// from its own catalog — so a group can be described once and attributed to all of its
// members without comparing every pair. Groups come out
// in the rollout order of their first member, with the primary's group first:
// the primary plan is the one an operator has already seen, and a fixed order
// keeps a comment that is re-rendered on a later push from reshuffling under a
// reader who is looking for what changed.
func deploymentPlanGroups(rollup api.PlanRollup) []templates.DeploymentPlanGroup {
	names := rollupMemberNames(rollup)
	var groups []templates.DeploymentPlanGroup
	// A member that could not be keyed carries an empty fingerprint, which means
	// "do not group" and would collapse every such member into one plan here. Only
	// a clean rollup reaches this function, and a clean rollup has no unkeyed
	// member, so the empty key is never a key. The caller's gate is what
	// establishes that, in a package of its own — a later caller that groups a
	// rollup that did not pass has to key the members itself.
	byPlan := make(map[string]int, len(rollup.Entries))
	// groupFirst is each group's first member, whose plan the group's Changes
	// show.
	var groupFirst []api.DeploymentRollupEntry
	for i, e := range rollup.Entries {
		// A group renders its first member's catalog-only labels and notes, so
		// members whose labels or notes differ are kept apart.
		key := api.ChangeLabelsKey(e)
		at, ok := byPlan[key]
		if !ok {
			groups = append(groups, templates.DeploymentPlanGroup{
				Primary: i == 0,
				Changes: memberPlanChanges(e.ChangeSet),
				PlanID:  e.PlanIdentifier,
			})
			at = len(groups) - 1
			byPlan[key] = at
			groupFirst = append(groupFirst, e)
		}
		groups[at].MemberNamespaces = append(groups[at].MemberNamespaces, e.WorkNamespace)
		// The merges below match a member's refusals, verdicts, and findings
		// to the group's by namespace, table, and statement, and a member
		// grouped under a schema of its own names that schema, in its DDL
		// too, so it is read in the words of the group's first member.
		e = e.InGroupOf(groupFirst[at])
		changes := memberPlanChanges(e.ChangeSet)
		if ok {
			// The group renders its first member's DDL, and a later member
			// can refuse a statement the first runs, so the summary counts
			// it as refused for the whole group.
			groups[at].Changes = templates.WithRefusals(groups[at].Changes, changes)
		}
		// A line that describes this member alone, such as its row when the
		// comment lists targets one row each, counts only its own refusals.
		groups[at].MemberRefusals = append(groups[at].MemberRefusals, templates.RefusedByNamespace(changes))
		groups[at].Members = append(groups[at].Members, names[i])
		for _, bc := range memberBlockedChanges(e.ChangeSet) {
			addModeTarget(&groups[at].BlockedChanges, bc, names[i])
		}
		// A direct verdict is read per member for the same reason a refusal is:
		// the policy judges each target's own table, so members that run the same
		// DDL can differ in how it runs. That write-blocking DDL is disclosed
		// under the targets that run it, the way a refusal is.
		for _, dc := range memberModeChanges(e.ChangeSet, engine.ExecutionModeDirect) {
			addModeTarget(&groups[at].DirectChanges, templates.DirectChangeData(dc), names[i])
		}
		// Lint reads each member's live schema, so members that run the same
		// DDL can still raise different findings. The group carries every
		// finding any of its members raised, each once, naming the targets
		// that raised it, so the comment can say which targets each is on.
		groups[at].LintViolations = addMemberLint(groups[at].LintViolations, e.LintViolations, names[i])
		// An unsafe change is disclosed under the targets that carry it too, so
		// one --allow-unsafe consents to it on every target the apply runs.
		for _, uc := range memberUnsafeChanges(e.ChangeSet, e.DatabaseType) {
			addUnsafeTarget(&groups[at].UnsafeChanges, uc, names[i])
		}
	}
	// A change every target in the group carries needs no names beside it: the
	// group heading already lists them.
	for gi := range groups {
		groups[gi].MemberNamespaces = api.GroupMemberNamespaces(groups[gi].MemberNamespaces)
		qualifyModeTables(groups[gi].BlockedChanges)
		qualifyModeTables(groups[gi].DirectChanges)
		members := len(groups[gi].Members)
		for bi := range groups[gi].BlockedChanges {
			trimModeTargets(&groups[gi].BlockedChanges[bi].Targets, &groups[gi].BlockedChanges[bi].TotalTargets, members)
		}
		for di := range groups[gi].DirectChanges {
			trimModeTargets(&groups[gi].DirectChanges[di].Targets, &groups[gi].DirectChanges[di].TotalTargets, members)
		}
		for ui := range groups[gi].UnsafeChanges {
			trimModeTargets(&groups[gi].UnsafeChanges[ui].Targets, &groups[gi].UnsafeChanges[ui].TotalTargets, members)
		}
		for li := range groups[gi].LintViolations {
			trimModeTargets(&groups[gi].LintViolations[li].Targets, &groups[gi].LintViolations[li].TotalTargets, members)
		}
	}
	// The primary is the first member, so its group is already first. Ordering is
	// stated as a property of the result rather than left to that coincidence,
	// which a later change to rollout order would silently break.
	slices.SortStableFunc(groups, func(a, b templates.DeploymentPlanGroup) int {
		switch {
		case a.Primary == b.Primary:
			return 0
		case a.Primary:
			return -1
		default:
			return 1
		}
	})
	return groups
}

// targetTableSizes lists every rollout target's size estimate for each table
// api.MemberSizedTables names for it, in rollout order, primary first, so the
// PR comment sizes the same tables the CLI's rollout plan does. logAttrs
// identify the plan in logs.
func targetTableSizes(rollup api.PlanRollup, logAttrs ...any) []templates.TargetTableSize {
	names := rollupMemberNames(rollup)
	var sizes []templates.TargetTableSize
	for i, e := range rollup.Entries {
		for _, st := range api.MemberSizedTables(e, logAttrs...) {
			sizes = append(sizes, templates.TargetTableSize{
				Target:   names[i],
				Keyspace: st.Namespace,
				Size: templates.TableSizeData{
					Table:          st.Change.GetTableName(),
					ShardCount:     int(st.Change.GetShardCount()),
					EstimatedBytes: st.Change.EstimatedBytes,
				},
			})
		}
	}
	return sizes
}

// trimModeTargets drops the target names from a group's disclosure when every
// target in the group carries it, and otherwise records the group's size so a
// subset too wide to name reads as coverage.
func trimModeTargets(targets *[]string, totalTargets *int, members int) {
	if len(*targets) == members {
		*targets = nil
		return
	}
	*totalTargets = members
}

// memberModeChanges lists the changes in one member's plan that its engine
// judged to run in the given execution mode. Grouping keys members on the work
// they would run, not on how their engines run it, so each member's verdict is
// read from its own plan. A sharded namespace is read per shard, the way the
// primary plan's verdicts are, so a change judged that way on some shards
// names them.
func memberModeChanges(cs tern.ChangeSet, mode string) []templates.BlockedChangeData {
	if len(cs.Shards) > 0 {
		// Each entry lists one namespace's shards, so it counts them against
		// that namespace's shards alone.
		totals := make(map[string]int)
		var out []templates.BlockedChangeData
		for _, sp := range cs.Shards {
			if sp == nil {
				continue
			}
			totals[sp.GetNamespace()]++
			for _, tc := range sp.GetChanges() {
				if !strings.EqualFold(tc.GetExecutionMode(), mode) {
					continue
				}
				out = mergeModeShard(out, sp.GetNamespace(), tc.GetTableName(), tc.GetModeReason(), sp.GetShard())
			}
		}
		for i := range out {
			out[i].TotalShards = totals[out[i].Namespace]
		}
		return out
	}
	var out []templates.BlockedChangeData
	for _, sc := range cs.Changes {
		for _, tc := range sc.GetTableChanges() {
			if strings.EqualFold(tc.GetExecutionMode(), mode) {
				out = append(out, templates.BlockedChangeData{Namespace: sc.GetNamespace(), Table: tc.GetTableName(), Reason: tc.GetModeReason()})
			}
		}
	}
	return out
}

// memberBlockedChanges lists the changes in one member's plan that its engine
// refuses, read by apitypes.PlanResponse.BlockedChanges as the primary plan's
// are, so a member's disclosure groups statements and shards, and counts
// steps, the way the CLI and the primary plan's comment do.
func memberBlockedChanges(cs tern.ChangeSet) []templates.BlockedChangeData {
	verdicts := func(changes []*ternv1.TableChange) []*apitypes.TableChangeResponse {
		out := make([]*apitypes.TableChangeResponse, 0, len(changes))
		for _, tc := range changes {
			out = append(out, &apitypes.TableChangeResponse{
				TableName:     tc.GetTableName(),
				Namespace:     tc.GetNamespace(),
				DDL:           tc.GetDdl(),
				ExecutionMode: tc.GetExecutionMode(),
				ModeReason:    tc.GetModeReason(),
			})
		}
		return out
	}
	plan := &apitypes.PlanResponse{}
	for _, sc := range cs.Changes {
		if sc == nil {
			continue
		}
		plan.Changes = append(plan.Changes, &apitypes.SchemaChangeResponse{Namespace: sc.GetNamespace(), TableChanges: verdicts(sc.GetTableChanges())})
	}
	for _, sp := range cs.Shards {
		if sp == nil {
			continue
		}
		plan.Shards = append(plan.Shards, &apitypes.ShardPlanResponse{Namespace: sp.GetNamespace(), Shard: sp.GetShard(), Changes: verdicts(sp.GetChanges())})
	}
	return templates.BlockedChangesData(plan)
}

// mergeModeShard records a shard's verdict on a table change, folding it into
// the entry for the same namespace, table and reason when one exists.
func mergeModeShard(out []templates.BlockedChangeData, namespace, table, reason, shard string) []templates.BlockedChangeData {
	for i := range out {
		if out[i].Namespace == namespace && out[i].Table == table && out[i].Reason == reason {
			out[i].Shards = append(out[i].Shards, shard)
			return out
		}
	}
	return append(out, templates.BlockedChangeData{Namespace: namespace, Table: table, Reason: reason, Shards: []string{shard}})
}

// modeChange is a disclosure of how a target's engine runs one of its changes,
// refused or direct, keyed the same way whichever verdict it discloses.
type modeChange interface {
	templates.BlockedChangeData | templates.DirectChangeData
}

// addModeTarget records that a target carries one of its group's verdicts,
// folding it into the group's entry for the same change when another target
// already carries it. A target is listed once however many of its changes
// fold into the entry, such as the same table in two namespaces: the list is
// compared against the group's size to decide whether every target carries
// the verdict, so a repeated name would credit it to targets that do not.
//
// Two targets carry the same verdict when it names the same table in the same
// namespace, for the same reason, over the same number of statements and the
// same shards. The table is compared without the namespace qualifier, which
// each target's list adds only when its own refusals span namespaces;
// qualifyModeTables qualifies the group's list once every target is in.
func addModeTarget[T modeChange](list *[]T, change T, target string) {
	bc := templates.BlockedChangeData(change)
	bc.Table = bareModeTable(bc)
	for i := range *list {
		existing := templates.BlockedChangeData((*list)[i])
		if sameModeVerdict(existing, bc) {
			if slices.Contains(existing.Targets, target) {
				slog.Debug("target already carries this verdict in its group; not listing it twice",
					"target", target, "table", bc.Table)
				return
			}
			existing.Targets = append(existing.Targets, target)
			(*list)[i] = T(existing)
			return
		}
	}
	bc.Targets = []string{target}
	*list = append(*list, T(bc))
}

// sameModeVerdict reports whether two targets' disclosures are the same
// verdict on the same work, both tables already bare.
func sameModeVerdict(a, b templates.BlockedChangeData) bool {
	return a.Namespace == b.Namespace &&
		a.Table == b.Table &&
		a.Reason == b.Reason &&
		max(a.Steps, 1) == max(b.Steps, 1) &&
		slices.Equal(a.Shards, b.Shards) &&
		slices.Equal(a.Statements, b.Statements) &&
		a.Unrefused == b.Unrefused
}

// bareModeTable is the disclosure's table without the namespace qualifier its
// target's list may have added.
func bareModeTable(bc templates.BlockedChangeData) string {
	if bc.Namespace == "" {
		return bc.Table
	}
	return strings.TrimPrefix(bc.Table, bc.Namespace+".")
}

// qualifyModeTables qualifies each table in a group's disclosures with its
// namespace when they span more than one namespace, as
// apitypes.PlanResponse.BlockedChanges does for one plan, so two tables that
// share a name read apart and every target's copy reads the same.
func qualifyModeTables[T modeChange](list []T) {
	namespaces := make(map[string]bool)
	for _, c := range list {
		namespaces[templates.BlockedChangeData(c).Namespace] = true
	}
	if len(namespaces) < 2 {
		return
	}
	for i := range list {
		bc := templates.BlockedChangeData(list[i])
		if bc.Namespace != "" {
			bc.Table = bc.Namespace + "." + bc.Table
		}
		list[i] = T(bc)
	}
}

// memberUnsafeChanges lists the table changes in one member's plan that need
// the unsafe opt-in, read the way the primary plan's are: per shard for a
// sharded namespace, so a change unsafe on some shards names them, and
// otherwise from the namespace view. The unsafe verdict and the drop fallback
// are apitypes.TableChangeResponse.UnsafeChange, the primary plan's own rule.
// Each namespace's unsafe VSchema change follows its table changes, read by
// apitypes.SchemaChangeResponse.VSchemaUnsafeChanges as the primary plan's
// are, so an undecodable record is listed as unsafe rather than dropped.
func memberUnsafeChanges(cs tern.ChangeSet, databaseType string) []templates.UnsafeChangeData {
	noun := templates.NamespaceNounFor(databaseType == storage.DatabaseTypeMySQL, databaseType)
	tables := templates.FoldUnsafeNamespaces(memberUnsafeTableChanges(cs), noun, memberNamespacesWithTableChanges(cs))
	return append(tables, memberUnsafeVSchemaChanges(cs)...)
}

// memberNamespacesWithTableChanges counts the namespaces one member's plan
// changes a table in, as PlanResponse.NamespacesWithTableChanges counts the
// primary plan's.
func memberNamespacesWithTableChanges(cs tern.ChangeSet) int {
	namespaces := make(map[string]bool)
	for _, sc := range cs.Changes {
		if len(sc.GetTableChanges()) > 0 {
			namespaces[sc.GetNamespace()] = true
		}
	}
	for _, sp := range cs.Shards {
		if sp != nil && len(sp.GetChanges()) > 0 {
			namespaces[sp.GetNamespace()] = true
		}
	}
	return len(namespaces)
}

// memberUnsafeVSchemaChanges lists each namespace's unsafe VSchema change in
// one member's plan, from the namespace view, where the plan records VSchema
// work whether or not the namespace is sharded.
func memberUnsafeVSchemaChanges(cs tern.ChangeSet) []templates.UnsafeChangeData {
	var out []templates.UnsafeChangeData
	for _, sc := range cs.Changes {
		namespace := &apitypes.SchemaChangeResponse{Namespace: sc.GetNamespace(), Metadata: sc.GetMetadata()}
		for _, uc := range namespace.VSchemaUnsafeChanges() {
			out = append(out, templates.UnsafeChangeData{Table: uc.Table, Reason: uc.Reason, DDL: uc.DDL, ChangeType: uc.ChangeType})
		}
	}
	return out
}

// memberUnsafeTableChanges lists the table changes in one member's plan that
// need the unsafe opt-in, as memberUnsafeChanges describes.
func memberUnsafeTableChanges(cs tern.ChangeSet) []templates.UnsafeChangeData {
	unsafeOf := func(tc *ternv1.TableChange) (apitypes.UnsafeChange, bool) {
		op, ok := ternconv.ChangeTypeToOp(tc.GetChangeType())
		if !ok {
			op = "other"
		}
		return (&apitypes.TableChangeResponse{
			TableName:    tc.GetTableName(),
			DDL:          tc.GetDdl(),
			ChangeType:   op,
			IsUnsafe:     tc.GetIsUnsafe(),
			UnsafeReason: tc.GetUnsafeReason(),
		}).UnsafeChange()
	}
	var out []templates.UnsafeChangeData
	if len(cs.Shards) > 0 {
		// Each entry lists one namespace's shards, so it counts them against
		// that namespace's shards alone.
		totals := make(map[string]int)
		for _, sp := range cs.Shards {
			if sp == nil {
				continue
			}
			totals[sp.GetNamespace()]++
			for _, tc := range sp.GetChanges() {
				uc, ok := unsafeOf(tc)
				if !ok {
					continue
				}
				// Shards whose reasons name the same findings in any order share
				// an entry, which keeps the first shard's reason text.
				at := slices.IndexFunc(out, func(c templates.UnsafeChangeData) bool {
					return c.Namespace == sp.GetNamespace() && c.Table == uc.Table && sameUnsafeReason(c.Reason, uc.Reason)
				})
				if at < 0 {
					out = append(out, templates.UnsafeChangeData{Namespace: sp.GetNamespace(), Table: uc.Table, Reason: uc.Reason, DDL: uc.DDL, ChangeType: uc.ChangeType})
					at = len(out) - 1
				}
				out[at].Shards = append(out[at].Shards, sp.GetShard())
			}
		}
		for i := range out {
			out[i].TotalShards = totals[out[i].Namespace]
		}
		return out
	}
	for _, sc := range cs.Changes {
		for _, tc := range sc.GetTableChanges() {
			if uc, ok := unsafeOf(tc); ok {
				out = append(out, templates.UnsafeChangeData{Namespace: sc.GetNamespace(), Table: uc.Table, Reason: uc.Reason, DDL: uc.DDL, ChangeType: uc.ChangeType})
			}
		}
	}
	return out
}

// addUnsafeTarget records that a target carries one of its group's unsafe
// changes, folding it into the group's entry for the same change when another
// target already carries it, the way addModeTarget folds a verdict. Reasons
// match when they name the same findings in any order, and the folded entry
// keeps the reason text of the first target that carried it: the findings are
// the same, so only their order on the comment can differ from a later
// target's.
func addUnsafeTarget(list *[]templates.UnsafeChangeData, change templates.UnsafeChangeData, target string) {
	for i := range *list {
		existing := &(*list)[i]
		if sameUnsafeChange(*existing, change) {
			if !slices.Contains(existing.Targets, target) {
				existing.Targets = append(existing.Targets, target)
			}
			return
		}
	}
	change.Targets = []string{target}
	*list = append(*list, change)
}

// sameUnsafeChange reports whether two targets' unsafe changes are the same
// change: on the same table, for the same findings, on the same shards and in
// the same namespaces.
func sameUnsafeChange(a, b templates.UnsafeChangeData) bool {
	if a.Table != b.Table || !sameUnsafeReason(a.Reason, b.Reason) {
		return false
	}
	return slices.Equal(a.Shards, b.Shards) && slices.Equal(a.Namespaces, b.Namespaces)
}

// memberPlanChanges renders one member's plan into the shape the comment renders
// the primary plan in, so a group's changes can be shown the way a reviewer has
// already read the primary's. It is a second builder of that shape, not the same
// one: the primary plan is built from the plan response in buildPlanCommentData,
// and the two have to be kept in step by hand. Both record a namespace's
// VSchema change and finalize through setNamespaceWork, so a member's plan
// shows them the way the primary plan does.
//
// A sharded namespace carries its changes twice: once per shard, and once in a
// collapsed namespace view that dedupes tables across shards. Both are kept, the
// same way the primary plan keeps them, so the rendering can show what applies
// where rather than a namespace-level view that hides a shard.
//
// A namespace that appears only on shard rows still gets an entry. The planner
// opens a namespace's collapsed entry and its shard rows in the same step, so it
// does not produce one — the entry exists because dropping a namespace would
// silently remove work from a plan the comment claims to describe in full, and a
// renderer should not be the thing that decides a shape is impossible.
func memberPlanChanges(cs tern.ChangeSet) []templates.KeyspaceChangeData {
	shardsByNamespace := make(map[string][]templates.KeyspaceShardChange, len(cs.Shards))
	refusedOnShards := make(map[string][]string)
	var shardedNamespaces []string
	for _, sp := range cs.Shards {
		if sp == nil {
			continue
		}
		shard := templates.KeyspaceShardChange{Shard: sp.GetShard()}
		for _, tc := range sp.GetChanges() {
			if tc.GetDdl() == "" {
				continue
			}
			shard.Statements = append(shard.Statements, tc.GetDdl())
			if strings.EqualFold(tc.GetExecutionMode(), engine.ExecutionModeBlocked) {
				refusedOnShards[sp.GetNamespace()] = append(refusedOnShards[sp.GetNamespace()], tc.GetDdl())
			}
		}
		// A shard with nothing to run already matches the desired schema while
		// its siblings change. It is carried as a satisfied group rather than
		// dropped, so a partially-applied namespace shows its divergent state.
		//
		// A shard that reported changes and produced no DDL is a different thing:
		// an incomplete plan, which the primary plan refuses to render rather
		// than call satisfied. Calling it satisfied here would say the inverse —
		// already at this schema — so it is worth naming why it cannot arrive.
		// canonicalDDLForDrift rejects a blank statement, so a member carrying
		// one fails its own comparison, classifies errored, and is excluded from
		// the clean rollup this grouping runs on.
		shard.Satisfied = len(shard.Statements) == 0
		if _, seen := shardsByNamespace[sp.GetNamespace()]; !seen {
			shardedNamespaces = append(shardedNamespaces, sp.GetNamespace())
		}
		shardsByNamespace[sp.GetNamespace()] = append(shardsByNamespace[sp.GetNamespace()], shard)
	}

	changes := make([]templates.KeyspaceChangeData, 0, len(cs.Changes))
	named := make(map[string]bool, len(cs.Changes))
	for _, sc := range cs.Changes {
		if sc == nil {
			continue
		}
		named[sc.GetNamespace()] = true
		ks := templates.KeyspaceChangeData{
			Keyspace: sc.GetNamespace(),
			Shards:   shardsByNamespace[sc.GetNamespace()],
		}
		for _, tc := range sc.GetTableChanges() {
			if tc.GetDdl() == "" {
				continue
			}
			ks.Statements = append(ks.Statements, tc.GetDdl())
			markCatalogOnly(&ks, tc.GetDdl(), apitypes.LabelsCatalogOnly(tc.GetCatalogOnly(), tc.GetExecutionMode()))
			markRefused(&ks, tc.GetDdl(), strings.EqualFold(tc.GetExecutionMode(), engine.ExecutionModeBlocked))
			addChangeNotes(&ks, tc.GetDdl(), tc.GetNotes())
			recordStatementTable(&ks, tc.GetDdl(), tc.GetTableName())
		}
		for _, stmt := range refusedOnShards[sc.GetNamespace()] {
			markRefused(&ks, stmt, true)
		}
		setNamespaceWork(&ks, &apitypes.SchemaChangeResponse{Namespace: sc.GetNamespace(), Metadata: sc.GetMetadata()})
		changes = append(changes, ks)
	}
	for _, ns := range shardedNamespaces {
		if named[ns] {
			continue
		}
		ks := templates.KeyspaceChangeData{Keyspace: ns, Shards: shardsByNamespace[ns]}
		for _, stmt := range refusedOnShards[ns] {
			markRefused(&ks, stmt, true)
		}
		changes = append(changes, ks)
	}
	return changes
}

// describeDriftDiff renders a short, count-based summary of how a diverged
// deployment differs from the primary plan, e.g. "1 unexpected, 2 missing
// changes". The full DDL is intentionally omitted to keep the preview compact;
// the operator reconciles by replanning the diverged deployment.
func describeDriftDiff(diff tern.ChangeSetDiff) string {
	var parts []string
	if n := len(diff.UnexpectedInCandidate); n > 0 {
		parts = append(parts, fmt.Sprintf("%d unexpected", n))
	}
	if n := len(diff.MissingFromCandidate); n > 0 {
		parts = append(parts, fmt.Sprintf("%d missing", n))
	}
	if n := len(diff.UnexpectedVSchema); n > 0 {
		parts = append(parts, fmt.Sprintf("%d unexpected vschema", n))
	}
	if n := len(diff.MissingVSchema); n > 0 {
		parts = append(parts, fmt.Sprintf("%d missing vschema", n))
	}
	if n := len(diff.UnexpectedFinalize); n > 0 {
		parts = append(parts, fmt.Sprintf("%d unexpected finalize", n))
	}
	if n := len(diff.MissingFinalize); n > 0 {
		parts = append(parts, fmt.Sprintf("%d missing finalize", n))
	}
	if len(parts) == 0 {
		return ""
	}
	return strings.Join(parts, ", ") + " change(s) vs this plan"
}

// rollupMemberNames renders each rollup entry the way an operator addresses it,
// index-parallel to rollup.Entries.
func rollupMemberNames(rollup api.PlanRollup) []string {
	members := make([]routing.ExecutionTarget, len(rollup.Entries))
	for i, e := range rollup.Entries {
		members[i] = routing.ExecutionTarget{Deployment: e.Deployment, Target: e.Target}
	}
	return routing.DisplayNames(members)
}

// maxDriftSummaryLen bounds the stored drift summary to the checks table's
// change_summary column width. The summary is truncated on a rune boundary so it
// never exceeds the column or splits a multibyte character.
const maxDriftSummaryLen = 255

// summarizeReviewDrift builds the concise operator-facing reason a review-time
// drift rollup blocked the plan check. It names the deployments that diverged
// from the primary plan and those that could not be diffed or compared, so the
// check's Change column tells an operator exactly which deployment to reconcile.
//
// Independent members are never expected to agree, so their failure is an
// unplanned target rather than drift between them, and the summary says so. A
// summary that told an operator to reconcile targets that are supposed to
// differ would point the incident at the wrong thing.
func summarizeReviewDrift(rollup api.PlanRollup) string {
	independent := rollup.Planning == api.PlanIndependent
	// One deployment can address several targets, so the deployment name alone
	// does not always say which member failed. The shared naming rule adds the
	// target only where it disambiguates.
	names := rollupMemberNames(rollup)
	var diverged, errored []string
	for i, entry := range rollup.Entries {
		switch entry.Class {
		case api.DeploymentDiverged:
			diverged = append(diverged, names[i])
		case api.DeploymentErrored:
			errored = append(errored, names[i])
		}
	}

	var parts []string
	if len(diverged) > 0 {
		parts = append(parts, fmt.Sprintf("diverged: %s", strings.Join(diverged, ", ")))
	}
	if len(errored) > 0 {
		// An errored member means different things under the two contracts: a
		// mirrored member's diff could not be confirmed against the reviewed
		// plan, while an independent member has no plan of its own at all.
		reason := "could not verify"
		if independent {
			reason = "could not plan"
		}
		parts = append(parts, fmt.Sprintf("%s: %s", reason, strings.Join(errored, ", ")))
	}
	if len(parts) == 0 {
		// A not-clean rollup always has at least one non-passing entry; guard
		// anyway so the check never records an empty, uninformative reason.
		if independent {
			return "blocks apply: not every target could be planned"
		}
		return "drift blocks apply: deployments differ from the reviewed plan"
	}
	// Targets that hold their own schemas are never expected to agree, so their
	// failure is an unplanned target, not drift between them.
	if independent {
		return sanitizeSummaryCell("blocks apply — " + strings.Join(parts, "; "))
	}
	return sanitizeSummaryCell("drift blocks apply — " + strings.Join(parts, "; "))
}

// sanitizeSummaryCell makes a change summary safe to store in the checks
// table's change_summary column and to render in a cell of the aggregate
// check's markdown table: it collapses newlines, neutralizes the table cell
// separator, and truncates on a rune boundary to the column width. Every
// summary that carries caller-influenced text depends on the sanitizing, not
// only the truncation, so a plain clamp is not a substitute.
func sanitizeSummaryCell(s string) string {
	s = strings.ReplaceAll(s, "\n", " ")
	s = strings.ReplaceAll(s, "\r", " ")
	s = strings.ReplaceAll(s, "|", "/")
	runes := []rune(s)
	if len(runes) > maxDriftSummaryLen {
		return string(runes[:maxDriftSummaryLen-1]) + "…"
	}
	return s
}
