// The plan replay in this file is a test and preview aid: tests render saved
// plans through it, and no server path calls it. It is exported only so the
// CLI package's replay test can reach it, and is not a supported API.

package webhook

import (
	"cmp"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/apitypes"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/proto/ternconv"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/routing"
	"github.com/block/schemabot/pkg/webhook/templates"
)

// PlanReplayOptions are the PR context a replayed plan comment is rendered
// under. A plan response does not carry them, so the caller supplies what the
// comment should name.
type PlanReplayOptions struct {
	// Database and DatabaseType name the database when the plans leave them
	// out, as the CLI's plan output does. The webhook reads both from the
	// server config.
	Database     string
	DatabaseType string
	Repository   string
	PullRequest  int
	HeadSHA      string
	RequestedBy  string
	Tenant       string
	AgentHint    string
	CLIName      string
	// IgnoredNamespaces are the namespace directories the repository's
	// ignore_namespaces kept out of the plan, as the schema request would
	// report them. A plan response does not carry them, so a replay that
	// leaves this empty shows no ignored-namespaces line for them.
	IgnoredNamespaces []string
	// OperationsAtOnce is how many of a planned apply's operations the
	// server would run at once in each environment, as its config sets it.
	// An environment it leaves out gets no line.
	OperationsAtOnce map[string]int
	// Environments are the environments the comment lists, in the order the
	// repository's schemabot.yaml names them. A deployment posts only the
	// environments it serves, so one comment can hold a subset. Empty lists
	// every planned environment, staging first, then production, then the
	// rest by name.
	Environments []string
	// CommandScopeDatabases is how many databases a bare command on the PR
	// would reach. Above one, the comment's copy-paste commands name the
	// database, as an auto-plan's do. Only the multi-environment replay, which
	// renders the auto-plan comment, reads it.
	CommandScopeDatabases int
	// RequestedDatabase is the -d value of the `plan -e` command whose
	// comment ReplayPlanComment renders. Its copy-paste commands name exactly
	// this database, so empty renders a bare `plan -e`.
	RequestedDatabase string
}

// ReplayMultiEnvPlanComment renders the plan comment SchemaBot posts for a PR
// from the plans the CLI's `plan --json` reports, one per environment, without
// a server, a database or GitHub. Each environment's rollout block is turned
// back into the per-member diffs the server rolls up, and those run through
// the same rollup, comment builder and templates the webhook uses, so the
// replay shows how the current code renders those plans.
//
// The replay leaves out what the webhook reads from storage or GitHub at post
// time: the base schema notice, attributed changes, freezes, member apply
// refusals and who may apply. The namespaces ignore_namespaces kept out are
// not in a plan response either, so they come from the options. Each member's table sizes are its estimated
// bytes; row estimates are kept only for the first member of each group,
// whose plan the group's changes are. The plan names only the primary
// member's stored plan, so DDL from another member that the comment has to
// cut short points at the PR's schema files rather than at that member's plan.
func ReplayMultiEnvPlanComment(plans map[string]*apitypes.PlanResponse, opts PlanReplayOptions) (string, error) {
	data := templates.MultiEnvPlanCommentData{
		RequestedBy:  opts.RequestedBy,
		Tenant:       opts.Tenant,
		AgentHint:    opts.AgentHint,
		HeadSHA:      opts.HeadSHA,
		Repository:   opts.Repository,
		Environments: opts.Environments,
		Plans:        make(map[string]*templates.PlanCommentData, len(plans)),
		Errors:       make(map[string]string),
		PlanProblems: make(map[string]templates.RefusedStatements),
	}
	if len(data.Environments) == 0 {
		data.Environments = replayEnvironmentOrder(plans)
	}
	for _, env := range data.Environments {
		plan := plans[env]
		if plan == nil {
			return "", fmt.Errorf("environment %s has no plan", env)
		}
		commentData, err := replayPlanCommentData(plan, env, opts, true)
		if err != nil {
			return "", fmt.Errorf("replay %s plan: %w", env, err)
		}
		if data.Database == "" {
			data.Database = commentData.Database
			data.DatabaseType = commentData.DatabaseType
			data.IsMySQL = commentData.IsMySQL
			data.ScopedDatabase = commentData.ScopedDatabase
		}
		data.Plans[env] = &commentData
	}
	return templates.RenderMultiEnvPlanComment(data), nil
}

// ReplayPlanComment renders the comment `schemabot plan -e <environment>`
// posts for one environment's plan. See ReplayMultiEnvPlanComment for what a
// replay leaves out.
func ReplayPlanComment(plan *apitypes.PlanResponse, environment string, opts PlanReplayOptions) (string, error) {
	data, err := replayPlanCommentData(plan, environment, opts, false)
	if err != nil {
		return "", err
	}
	return templates.RenderPlanComment(data), nil
}

// replayEnvironmentOrder orders environments the way the comment lists them:
// staging, then production, then the rest by name.
func replayEnvironmentOrder(plans map[string]*apitypes.PlanResponse) []string {
	rank := func(env string) int {
		switch env {
		case "staging":
			return 0
		case "production":
			return 1
		default:
			return 2
		}
	}
	envs := slices.Collect(maps.Keys(plans))
	slices.SortFunc(envs, func(a, b string) int {
		return cmp.Or(cmp.Compare(rank(a), rank(b)), strings.Compare(a, b))
	})
	return envs
}

// replayPlanCommentData builds one environment's plan comment data from its
// plan response, rolling the rollout block up the way the webhook rolls up
// the members it planned. autoPlan picks how the copy-paste commands name the
// database: an auto-plan names it when a bare command would reach several,
// and a `plan -e` names the database its command did. See
// ReplayMultiEnvPlanComment for what a replay leaves out.
func replayPlanCommentData(plan *apitypes.PlanResponse, environment string, opts PlanReplayOptions, autoPlan bool) (templates.PlanCommentData, error) {
	filled := *plan
	filled.Database = cmp.Or(plan.Database, opts.Database)
	filled.DatabaseType = cmp.Or(plan.DatabaseType, opts.DatabaseType)
	if filled.DatabaseType == "" {
		return templates.PlanCommentData{}, fmt.Errorf("plan %s names no database type; set one in the replay options", plan.PlanID)
	}
	plan = &filled
	if planNarrowed(plan) {
		return templates.PlanCommentData{}, fmt.Errorf("plan %s is narrowed to %q; replay the plan of the whole environment", plan.PlanID, plan.NarrowedTo)
	}
	preview, err := replayDriftPreview(plan)
	if err != nil {
		return templates.PlanCommentData{}, err
	}
	schemaResult := &ghclient.SchemaRequestResult{
		Database:          plan.Database,
		Type:              plan.DatabaseType,
		HeadSHA:           opts.HeadSHA,
		Repository:        opts.Repository,
		PullRequest:       opts.PullRequest,
		IgnoredNamespaces: opts.IgnoredNamespaces,
	}
	data := buildPlanCommentData(schemaResult, plan, environment, opts.Tenant, opts.RequestedBy, opts.AgentHint, opts.CLIName)
	data.OperationsAtOnce = opts.OperationsAtOnce[environment]
	data.IgnoredNamespaces = excludedNamespaces(schemaResult, plan, preview)
	data.DeploymentDrift = preview
	data.ScopedDatabase = planCommentDatabaseFlag(opts.RequestedDatabase, plan.Database, autoPlan, opts.CommandScopeDatabases)
	return data, nil
}

// replayDriftPreview is the rollout preview the webhook would have built for
// plan: nil when the environment has one member or the primary plan reported
// errors, since the webhook rolls up neither.
func replayDriftPreview(plan *apitypes.PlanResponse) (*templates.DeploymentDriftData, error) {
	if plan.Rollout == nil || plan.Rollout.Members <= 1 {
		return nil, nil
	}
	if len(plan.Errors) > 0 {
		slog.Debug("replay skips the rollout: the primary plan reported errors, so the webhook rolls up no members", "plan_id", plan.PlanID)
		return nil, nil
	}
	diffs, members, err := ReplayMemberDiffs(plan)
	if err != nil {
		return nil, err
	}
	planning := api.PlanMirrored
	if plan.Rollout.Independent {
		planning = api.PlanIndependent
	}
	rollup, err := api.RollupDeploymentDiffs(diffs, members, planning)
	if err != nil {
		return nil, fmt.Errorf("roll up replayed members: %w", err)
	}
	if err := checkReplayRegroups(plan.Rollout, rollup); err != nil {
		return nil, err
	}
	return reviewDriftPreview(rollup, "plan_id", plan.PlanID), nil
}

// checkReplayRegroups confirms the replayed rollup groups its members the way
// the server did. A replay that groups them differently would render a
// comment the server never would, so it fails rather than shows one.
func checkReplayRegroups(want *apitypes.PlanRolloutResponse, rollup api.PlanRollup) error {
	got := api.PlanRolloutResponse(rollup)
	groupsOf := func(r *apitypes.PlanRolloutResponse) []string {
		var out []string
		for _, g := range r.Groups {
			out = append(out, strings.Join(g.Members, ","))
		}
		slices.Sort(out)
		return out
	}
	if w, g := groupsOf(want), groupsOf(got); !slices.Equal(w, g) {
		return fmt.Errorf("replayed members group as %v, but the plan grouped them as %v", g, w)
	}
	return nil
}

// ReplayMemberDiffs turns a plan's rollout block back into the per-member
// diffs the server rolled up, in rollout order with the primary first, and the
// members they belong to. The primary's diff is the plan's own. Every other
// member's is its group's changes in its own namespace, with its own table
// sizes and the lint findings it raised. A member listed for attention has no
// plan, so its diff carries the reason as its error.
func ReplayMemberDiffs(plan *apitypes.PlanResponse) ([]api.DeploymentPlanDiff, []routing.ExecutionTarget, error) {
	rollout := plan.Rollout
	if len(rollout.Groups) == 0 || !rollout.Groups[0].Primary {
		return nil, nil, fmt.Errorf("plan %s has no primary group in its rollout block", plan.PlanID)
	}
	byName, grouped, attention, err := replayMembersByName(plan)
	if err != nil {
		return nil, nil, err
	}
	if len(byName) != rollout.Members {
		return nil, nil, fmt.Errorf("plan %s lists %d members in its rollout block but names %d", plan.PlanID, rollout.Members, len(byName))
	}

	order := replayMemberOrder(rollout, grouped, attention)
	diffs := make([]api.DeploymentPlanDiff, len(order))
	members := make([]routing.ExecutionTarget, len(order))
	for i, name := range order {
		diffs[i] = byName[name]
		members[i] = routing.ExecutionTarget{Deployment: diffs[i].Deployment, Target: diffs[i].Target}
	}
	return diffs, members, nil
}

// replayMembersByName is every member's diff by display name, with the names
// of the grouped members and of those listed for attention, each in the order
// the plan lists them. A member named twice is an error.
func replayMembersByName(plan *apitypes.PlanResponse) (byName map[string]api.DeploymentPlanDiff, grouped, attention []string, err error) {
	rollout := plan.Rollout
	byName = make(map[string]api.DeploymentPlanDiff, rollout.Members)
	for _, group := range rollout.Groups {
		names, err := addReplayGroupMembers(byName, plan, group)
		if err != nil {
			return nil, nil, nil, err
		}
		grouped = append(grouped, names...)
	}
	attention, err = addReplayAttentionMembers(byName, plan)
	if err != nil {
		return nil, nil, nil, err
	}
	return byName, grouped, attention, nil
}

// addReplayAttentionMembers adds the diff of each member the plan lists for
// attention to byName, carrying the reason as its error, and returns their
// names. A member that planned different changes is an error: the plan does
// not save its changes, and a replay without them would show it as unplanned.
func addReplayAttentionMembers(byName map[string]api.DeploymentPlanDiff, plan *apitypes.PlanResponse) ([]string, error) {
	var names []string
	for _, a := range plan.Rollout.Attention {
		if a.Reason == apitypes.PlanMemberDiverged {
			return nil, fmt.Errorf("member %s planned different changes, and the plan does not save them, so its rollout cannot be replayed", a.Member)
		}
		if _, dup := byName[a.Member]; dup {
			return nil, fmt.Errorf("member %s is both grouped and listed for attention", a.Member)
		}
		diff := replayMemberIdentity(plan, a.Member)
		diff.Err = errors.New(cmp.Or(a.Detail, a.Reason))
		byName[a.Member] = diff
		names = append(names, a.Member)
	}
	return names, nil
}

// addReplayGroupMembers adds the diff of each of a group's members to byName
// and returns their names.
func addReplayGroupMembers(byName map[string]api.DeploymentPlanDiff, plan *apitypes.PlanResponse, group *apitypes.PlanMemberGroupResponse) ([]string, error) {
	for i, name := range group.Members {
		if _, dup := byName[name]; dup {
			return nil, fmt.Errorf("member %s is listed in more than one group", name)
		}
		byName[name] = replayGroupMemberDiff(plan, group, i)
	}
	return group.Members, nil
}

// replayMemberOrder is the rollout order of a plan's members, primary first.
// A plan lists table sizes per member in rollout order, so when every grouped
// member has a size that order is used. Otherwise the members keep the order
// the plan lists them in, group by group, which keeps each group's first
// member first. Members listed for attention follow, in the order the plan
// lists them.
func replayMemberOrder(rollout *apitypes.PlanRolloutResponse, grouped, attention []string) []string {
	primary := rollout.Groups[0].Members[0]
	var sized []string
	for _, s := range rollout.TableSizes {
		if !slices.Contains(sized, s.Member) {
			sized = append(sized, s.Member)
		}
	}
	rest := slices.DeleteFunc(slices.Clone(grouped), func(m string) bool { return m == primary })
	if !slices.ContainsFunc(rest, func(m string) bool { return !slices.Contains(sized, m) }) {
		slices.SortStableFunc(rest, func(a, b string) int { return cmp.Compare(slices.Index(sized, a), slices.Index(sized, b)) })
	}
	return append(append([]string{primary}, rest...), attention...)
}

// replayMemberIdentity is a diff naming the member a display name refers to:
// deployment/target for a deployment that addresses several targets, the
// deployment alone otherwise.
func replayMemberIdentity(plan *apitypes.PlanResponse, name string) api.DeploymentPlanDiff {
	diff := api.DeploymentPlanDiff{DatabaseType: plan.DatabaseType}
	if deployment, target, ok := strings.Cut(name, "/"); ok {
		diff.Deployment, diff.Target = deployment, target
		return diff
	}
	diff.Deployment = name
	return diff
}

// replayGroupMemberDiff is the diff of the i-th member of group.
func replayGroupMemberDiff(plan *apitypes.PlanResponse, group *apitypes.PlanMemberGroupResponse, i int) api.DeploymentPlanDiff {
	name := group.Members[i]
	diff := replayMemberIdentity(plan, name)
	if group.Primary && i == 0 {
		diff.Changes = schemaChangesToProto(plan.Changes)
		diff.Shards = shardPlansToProto(plan.Shards)
		diff.LintViolations = lintViolationsToProto(plan.LintResults)
		diff.UnmatchedDropTables = plan.UnmatchedDropTables
		diff.IgnoredManagedNamespaces = plan.IgnoredManagedNamespaces
		return diff
	}
	rename := replayMemberRename(group, i)
	// The plan saves the rollout's drop_tables entries that matched nothing
	// on every member, and the ignored namespaces SchemaBot manages on any
	// member, not each member's own lists. Each other member is given the
	// rollout's lists, so the rollup's intersection and union with the
	// primary's own lists come back to them.
	diff.UnmatchedDropTables = slices.Clone(plan.Rollout.UnmatchedDropTables)
	diff.IgnoredManagedNamespaces = slices.Clone(plan.Rollout.IgnoredManagedNamespaces)
	diff.Changes = schemaChangesToProto(group.Changes)
	diff.Shards = shardPlansToProto(group.Shards)
	sizes := replayMemberSizes(plan.Rollout, name)
	for _, sc := range diff.Changes {
		sc.Namespace = rename(sc.Namespace)
		replayMemberTables(sc.TableChanges, rename, sizes, i == 0)
	}
	for _, sp := range diff.Shards {
		sp.Namespace = rename(sp.Namespace)
		replayMemberTables(sp.Changes, rename, sizes, i == 0)
	}
	namespaces := replayDiffNamespaces(diff)
	diff.LintViolations = replayMemberLint(plan.Rollout, group, name, func(f *apitypes.LintViolationResponse) []string {
		raised := replayFindingNamespaces(f, namespaces, rename)
		if !replayEachRaiserHeldOne(plan.Rollout, f) {
			return raised
		}
		return []string{replayRaiserNamespace(raised, replayRaiserOrdinal(f, name, i))}
	})
	return diff
}

// replayDiffNamespaces is the namespaces a member's changes run under.
func replayDiffNamespaces(diff api.DeploymentPlanDiff) []string {
	var namespaces []string
	add := func(ns string) {
		if ns != "" && !slices.Contains(namespaces, ns) {
			namespaces = append(namespaces, ns)
		}
	}
	for _, sc := range diff.Changes {
		add(sc.Namespace)
	}
	for _, sp := range diff.Shards {
		add(sp.Namespace)
	}
	return namespaces
}

// replayMemberRename maps the namespace a group's changes name, its first
// member's, to the i-th member's. A group whose members share one namespace
// lists none, and its changes need no renaming.
func replayMemberRename(group *apitypes.PlanMemberGroupResponse, i int) func(string) string {
	if len(group.MemberNamespaces) != len(group.Members) {
		return func(ns string) string { return ns }
	}
	from, to := group.MemberNamespaces[0], group.MemberNamespaces[i]
	return func(ns string) string {
		if ns == from {
			return to
		}
		return ns
	}
}

// replayMemberTables puts each of a group's table changes in a member's own
// words.
func replayMemberTables(changes []*ternv1.TableChange, rename func(string) string, sizes map[string]*int64, first bool) {
	for _, tc := range changes {
		replayMemberTable(tc, rename, sizes, first)
	}
}

// replayMemberTable puts a group's table change in a member's own words: its
// namespace, and its own size estimate. Row estimates are the group's first
// member's, so they are kept only for that member.
func replayMemberTable(tc *ternv1.TableChange, rename func(string) string, sizes map[string]*int64, first bool) {
	tc.Namespace = rename(tc.Namespace)
	if first {
		return
	}
	tc.EstimatedRows = nil
	tc.LargestShardRows = nil
	tc.EstimatedBytes = sizes[tc.Namespace+"."+tc.TableName]
}

// replayMemberSizes is a member's estimated bytes per namespace.table.
func replayMemberSizes(rollout *apitypes.PlanRolloutResponse, member string) map[string]*int64 {
	sizes := make(map[string]*int64)
	for _, s := range rollout.TableSizes {
		if s.Member == member {
			sizes[s.Namespace+"."+s.Table] = s.EstimatedBytes
		}
	}
	return sizes
}

// replayMemberLint is the findings a member raised. The rollout lists each
// finding once, naming the members that raised it, or none when every member
// it speaks for did. A member raised an unnamed finding when its plan has
// table changes, or when the finding is about the live schema, which every
// member's plan checks. A member's plan reports a finding once per schema
// that raised it, so the finding is listed under each of the member's own
// namespaces among those the rollout names, which raisedIn gives.
func replayMemberLint(rollout *apitypes.PlanRolloutResponse, group *apitypes.PlanMemberGroupResponse, member string, raisedIn func(*apitypes.LintViolationResponse) []string) []*ternv1.LintViolation {
	hasWork := replayGroupHasWork(group)
	var out []*ternv1.LintViolation
	for _, f := range rollout.LintResults {
		if !replayMemberRaised(f, member, hasWork) {
			continue
		}
		for _, ns := range raisedIn(f) {
			v := lintViolationsToProto([]*apitypes.LintViolationResponse{f})[0]
			v.Namespace = ns
			out = append(out, v)
		}
	}
	return out
}

// replayFindingNamespaces is the namespaces of a member's under which it
// may have raised finding f: those of its namespaces the finding names, or,
// when it names none of them, each namespace the finding names in the
// member's words. A finding about the live schema holds in namespaces the
// member's changes need not touch.
func replayFindingNamespaces(f *apitypes.LintViolationResponse, namespaces []string, rename func(string) string) []string {
	var raised []string
	for _, ns := range namespaces {
		if slices.Contains(f.Namespaces, ns) {
			raised = append(raised, ns)
		}
	}
	if len(raised) > 0 {
		return raised
	}
	for _, ns := range append([]string{f.Namespace}, f.Namespaces...) {
		if own := rename(ns); !slices.Contains(raised, own) {
			raised = append(raised, own)
		}
	}
	return raised
}

// replayEachRaiserHeldOne reports whether each member that raised finding f
// raised it in one namespace: the rollout records that no member raised
// findings in more than one, and the finding has a member for each namespace
// it holds in. A plan from a server that does not record it leaves it unset,
// and a finding with fewer members than namespaces shows that one member
// raised it in several.
func replayEachRaiserHeldOne(rollout *apitypes.PlanRolloutResponse, f *apitypes.LintViolationResponse) bool {
	if rollout.LintInSeveralNamespaces {
		return false
	}
	raisers := len(f.Targets)
	if raisers == 0 {
		raisers = rollout.Members
	}
	return raisers >= len(f.Namespaces)
}

// replayRaiserNamespace is the one namespace a member raised a finding in when
// the rollout records that no member raised findings in more than one. The
// merged finding no longer pairs its members with its namespaces, so the
// members that raised it take the namespaces it may hold in by turns, and
// between them they hold it in every namespace it names, as the live plans
// did. ordinal is the member's place among them.
func replayRaiserNamespace(raised []string, ordinal int) string {
	return raised[ordinal%len(raised)]
}

// replayRaiserOrdinal is a member's place among the members that raised
// finding f: its place in the finding's targets, or its place in its group
// when every member raised it.
func replayRaiserOrdinal(f *apitypes.LintViolationResponse, member string, inGroup int) int {
	if i := slices.Index(f.Targets, member); i >= 0 {
		return i
	}
	return inGroup
}

// replayGroupHasWork reports whether a group's plan changes any table.
func replayGroupHasWork(group *apitypes.PlanMemberGroupResponse) bool {
	return slices.ContainsFunc(group.Changes, func(sc *apitypes.SchemaChangeResponse) bool { return sc != nil && len(sc.TableChanges) > 0 }) ||
		slices.ContainsFunc(group.Shards, func(sp *apitypes.ShardPlanResponse) bool { return sp != nil && len(sp.Changes) > 0 })
}

// replayMemberRaised reports whether member raised finding f.
func replayMemberRaised(f *apitypes.LintViolationResponse, member string, hasWork bool) bool {
	if len(f.Targets) > 0 {
		return slices.Contains(f.Targets, member)
	}
	return hasWork || presentation.LintDescribesLiveSchema(f.Linter)
}

// schemaChangesToProto is the inverse of the API's proto-to-response mapping
// for a plan's namespace changes.
func schemaChangesToProto(changes []*apitypes.SchemaChangeResponse) []*ternv1.SchemaChange {
	out := make([]*ternv1.SchemaChange, 0, len(changes))
	for _, sc := range changes {
		if sc == nil {
			continue
		}
		pc := &ternv1.SchemaChange{Namespace: sc.Namespace, Metadata: maps.Clone(sc.Metadata)}
		for _, b := range sc.RollbackBlockers {
			pc.RollbackBlockers = append(pc.RollbackBlockers, &ternv1.SkippedTable{Table: b.Table, Reason: b.Reason})
		}
		for _, tc := range sc.TableChanges {
			if tc != nil {
				pc.TableChanges = append(pc.TableChanges, tableChangeToProto(tc))
			}
		}
		out = append(out, pc)
	}
	return out
}

func shardPlansToProto(shards []*apitypes.ShardPlanResponse) []*ternv1.ShardPlan {
	out := make([]*ternv1.ShardPlan, 0, len(shards))
	for _, sp := range shards {
		if sp == nil {
			continue
		}
		ps := &ternv1.ShardPlan{Namespace: sp.Namespace, Shard: sp.Shard}
		for _, tc := range sp.Changes {
			if tc != nil {
				ps.Changes = append(ps.Changes, tableChangeToProto(tc))
			}
		}
		out = append(out, ps)
	}
	return out
}

// tableChangeToProto maps every field the API's table change response carries
// back onto the proto table change it was read from.
func tableChangeToProto(tc *apitypes.TableChangeResponse) *ternv1.TableChange {
	pc := &ternv1.TableChange{
		TableName:        tc.TableName,
		Namespace:        tc.Namespace,
		Ddl:              tc.DDL,
		ChangeType:       ternconv.OpToChangeType(tc.ChangeType),
		IsUnsafe:         tc.IsUnsafe,
		UnsafeReason:     tc.UnsafeReason,
		ExecutionMode:    tc.ExecutionMode,
		ModeReason:       tc.ModeReason,
		EstimatedRows:    tc.EstimatedRows,
		ShardCount:       int32(min(tc.ShardCount, int(^uint32(0)>>1))),
		LargestShardRows: tc.LargestShardRows,
		EstimatedBytes:   tc.EstimatedBytes,
		CatalogOnly:      tc.CatalogOnly,
		Notes:            slices.Clone(tc.Notes),
	}
	for _, c := range tc.CollationChanges {
		pc.CollationChanges = append(pc.CollationChanges, &ternv1.CollationChange{
			Column:                  c.Column,
			FromCollation:           c.From,
			ToCollation:             c.To,
			CaseComparison:          c.Case,
			TrailingSpaceComparison: c.TrailingSpaces,
			CanMergeValues:          c.CanMergeValues,
			UniqueIndexes:           slices.Clone(c.UniqueIndexes),
		})
	}
	return pc
}

// lintResponses is a member's findings as its plan reports them, the inverse
// of lintViolationsToProto.
func lintResponses(findings []*ternv1.LintViolation) []*apitypes.LintViolationResponse {
	out := make([]*apitypes.LintViolationResponse, 0, len(findings))
	for _, v := range findings {
		out = append(out, &apitypes.LintViolationResponse{
			Message:    v.GetMessage(),
			Table:      v.GetTable(),
			Column:     v.GetColumn(),
			Linter:     v.GetLinter(),
			Severity:   v.GetSeverity(),
			FixType:    v.GetFixType(),
			Suggestion: v.GetSuggestion(),
			Context:    maps.Clone(v.GetContext()),
			Namespace:  v.GetNamespace(),
		})
	}
	return out
}

func lintViolationsToProto(findings []*apitypes.LintViolationResponse) []*ternv1.LintViolation {
	out := make([]*ternv1.LintViolation, 0, len(findings))
	for _, f := range findings {
		if f == nil {
			continue
		}
		out = append(out, &ternv1.LintViolation{
			Message:    f.Message,
			Table:      f.Table,
			Column:     f.Column,
			Linter:     f.Linter,
			Severity:   f.Severity,
			FixType:    f.FixType,
			Suggestion: f.Suggestion,
			Context:    maps.Clone(f.Context),
			Namespace:  f.Namespace,
		})
	}
	return out
}
