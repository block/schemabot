package api

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/presentation"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/routing"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
	"google.golang.org/protobuf/proto"
)

// unplannedMemberDetail is the detail a plan response gives for a member that
// could not be planned, with what to do next. The raw error can carry dial
// failures and internal hostnames, so it is logged with the member rather
// than returned.
const unplannedMemberDetail = "could not be planned. See server logs for the cause, then plan again"

// unplannedDetail is the attention detail for a member that could not be
// planned. A member the engine refused for the declared schema gets the
// refusal (MemberRefusalDetail); any other failure gets unplannedMemberDetail.
func unplannedDetail(err error) string {
	if detail, ok := MemberRefusalDetail(err); ok {
		return detail
	}
	return unplannedMemberDetail
}

// MemberRefusalDetail is the detail every surface shows for a rollout member
// the engine refused for the declared schema, and reports whether err is such
// a refusal. The refusal's own text says what to change, in the schema files
// or on the target, so it is shown in place of a fixed "see server logs" line,
// which would send the reader to plan again unchanged. Only the refusal's text
// is kept, never the wrap around it, which can name an address the member was
// dialed at. The text still quotes names from the schema files, so it is
// redacted and kept to one line here, and a markdown surface escapes it too.
//
// The plan response and the pull request's plan comment both read it from
// here, so the CLI, which prints the response, and the comment show the same
// words for the same member.
func MemberRefusalDetail(err error) (string, bool) {
	text, ok := schemaRefusalText(err)
	if !ok {
		return "", false
	}
	return "refused: " + presentation.InlineError(text), true
}

// notPlannedBesideErroredPrimaryDetail is the detail a plan response gives
// for a member that was not planned because the primary's plan reported
// errors, which the response carries.
const notPlannedBesideErroredPrimaryDetail = "not planned, because the primary's plan reported errors. Fix them, then plan again"

// divergedMemberDetail is the detail a plan response gives for a member whose
// own plan differs from the primary plan it is expected to mirror, with what
// to do next. A rollout-wide apply is refused while it diverges, so the way
// out is a narrowed apply: of this member when it lacks the change, or of the
// others when it already has it. selector is what --target accepts for it.
func divergedMemberDetail(selector string) string {
	return fmt.Sprintf("its live schema differs from the primary's, so the primary's plan does not describe it. Apply each target on its own with --target until they match (this one is --target %s), then plan again", selector)
}

// planRollout plans the other members of a rollout for a plan requested
// through the API, so the response says what an apply would run on each
// member, and an apply created from the primary's plan has a stored plan for
// every member planned against its own schema. It returns nil for an
// environment with a single member and for a plan narrowed to one member.
// Beside the primary plan that reported errors no other member is planned, and
// the rollout lists each of them as needing attention, so the operator reading
// the primary's errors can tell the other members were not looked at rather
// than found fine.
//
// A narrowed plan speaks for its one member only. Planning the other members
// beside it would present that member's plan as the rollout's and store member
// plans bound to it, so the rollout is planned only beside the primary's plan.
func (s *Service) planRollout(ctx context.Context, req PlanRequest, primaryPlan *ternv1.PlanResponse, planResp *apitypes.PlanResponse) (*apitypes.PlanRolloutResponse, error) {
	if req.Target != "" {
		s.logger.Info("skipping rollout member plans: the plan is narrowed to one rollout member",
			"database", req.Database, "environment", req.Environment, "plan_id", primaryPlan.GetPlanId(),
			"selector", req.Target, "narrowed_to", planResp.NarrowedTo)
		return nil, nil
	}
	targets, err := s.config.ResolveDatabaseTargets(req.Database, req.Environment)
	if err != nil {
		return nil, fmt.Errorf("resolve rollout members for %s/%s: %w", req.Database, req.Environment, err)
	}
	if len(targets) <= 1 {
		s.logger.Debug("skipping rollout member plans: the environment has a single rollout member",
			"database", req.Database, "environment", req.Environment, "plan_id", primaryPlan.GetPlanId())
		return nil, nil
	}
	if len(primaryPlan.GetErrors()) > 0 {
		planning, err := s.config.MemberPlanningFor(req.Database, req.Environment)
		if err != nil {
			return nil, fmt.Errorf("member planning for %s/%s: %w", req.Database, req.Environment, err)
		}
		s.logger.Info("rollout members not planned: the primary plan reported errors; the plan lists every other member as needing attention",
			"database", req.Database, "environment", req.Environment, "plan_id", primaryPlan.GetPlanId(), "members", len(targets))
		rollout := primaryErroredRollout(planning, targets)
		rollout.ShapeRefusal = rolloutShapeRefusal(req.Database, req.Environment, targets)
		return rollout, nil
	}
	// The primary is held to the namespace selection it was planned under, so
	// the rollup can tell a placement change since the plan from the plan
	// itself.
	primary := routing.ExecutionTarget{Deployment: planResp.Deployment, Target: planResp.Target, Namespaces: planResp.SelectedNamespaces}
	if primary.MemberID() != targets[0].MemberID() {
		return nil, fmt.Errorf("plan %s for %s/%s was made for rollout member %s, not the rollout primary %s. The other members are planned only beside the primary's plan",
			primaryPlan.GetPlanId(), req.Database, req.Environment, primary.MemberID(), targets[0].MemberID())
	}
	rollup, err := s.planRolloutMembers(ctx, req, primaryPlan, primary, targets)
	if err != nil {
		return nil, err
	}
	rollout := PlanRolloutResponse(rollup, "database", req.Database, "environment", req.Environment, "plan_id", primaryPlan.GetPlanId())
	rollout.ShapeRefusal = rolloutShapeRefusal(req.Database, req.Environment, targets)
	rollout.UnmatchedDropTables = rollup.UnmatchedDropTables()
	rollout.IgnoredManagedNamespaces = rollup.IgnoredManagedNamespaces()
	if len(rollout.Attention) == 0 {
		refused, err := s.rolloutApplyRefusals(ctx, req.Environment, primaryPlan.GetPlanId(), targets)
		if err != nil {
			return nil, fmt.Errorf("every rollout member of plan %s was planned, but the members a rollout-wide apply of it refuses could not be listed: %w", primaryPlan.GetPlanId(), err)
		}
		rollout.Refused = refused
	} else {
		s.logger.Debug("skipping the rollout's apply refusals: members need attention, which refuses the apply first",
			"database", req.Database, "environment", req.Environment, "plan_id", primaryPlan.GetPlanId(), "members_needing_attention", len(rollout.Attention))
	}
	for i, entry := range rollup.Entries {
		attrs := []any{
			"database", req.Database,
			"environment", req.Environment,
			"plan_id", primaryPlan.GetPlanId(),
			"member_planning", rollup.Planning.String(),
			"deployment", entry.Deployment,
			"target", entry.Target,
			"member_index", i,
		}
		switch entry.Class {
		case DeploymentErrored:
			s.logger.Warn("rollout member could not be planned; "+unplannedMemberApplyOutcome(rollup.Planning), append(attrs, "error", entry.Err)...)
		case DeploymentDiverged:
			s.logger.Warn("rollout member diverged from the primary it mirrors; the plan lists it as needing attention, and the CLI refuses a rollout-wide apply until it matches",
				append(attrs, driftDiffLogAttrs(entry.Diff)...)...)
		case DeploymentMatch, DeploymentPlanned:
		}
	}
	s.logger.Info("planned every rollout member",
		"database", req.Database,
		"environment", req.Environment,
		"plan_id", primaryPlan.GetPlanId(),
		"member_planning", rollup.Planning.String(),
		"members", rollout.Members,
		"distinct_plans", len(rollout.Groups),
		"members_needing_attention", len(rollout.Attention),
		"members_refused_rollout_wide", len(rollout.Refused))
	return rollout, nil
}

// primaryErroredRollout is the rollout block of a plan whose primary reported
// errors. No other member is planned beside a failed primary plan, so there is
// no plan to group them under, and each is listed as needing attention instead
// of being left out.
func primaryErroredRollout(planning MemberPlanning, targets []routing.ExecutionTarget) *apitypes.PlanRolloutResponse {
	members := make([]routing.ExecutionTarget, len(targets))
	for i, t := range targets {
		members[i] = routing.ExecutionTarget{Deployment: t.Deployment, Target: t.Target}
	}
	names := routing.DisplayNames(members)
	resp := &apitypes.PlanRolloutResponse{Members: len(targets), Independent: planning == PlanIndependent, MultiTarget: IsMultiTargetRollout(members)}
	for _, name := range names[1:] {
		resp.Attention = append(resp.Attention, &apitypes.PlanMemberAttentionResponse{
			Member: name, Reason: apitypes.PlanMemberUnplanned, Detail: notPlannedBesideErroredPrimaryDetail,
		})
	}
	return resp
}

// unplannedMemberApplyOutcome says what becomes of a rollout-wide apply of a
// plan beside a member that could not be planned. A member planned against its
// own schema has no stored plan, so apply creation refuses the apply; a
// mirrored member would be paired with the primary's plan, so the refusal is
// the CLI's, on the member the plan lists as needing attention.
func unplannedMemberApplyOutcome(planning MemberPlanning) string {
	if planning == PlanIndependent {
		return "apply creation refuses a rollout-wide apply of this plan, which stores no plan for it"
	}
	return "the plan lists it as needing attention, and the CLI refuses a rollout-wide apply until it is planned"
}

// PlanRolloutResponse groups a rollout's members by the plan each would run,
// one group per distinct plan with the primary's first, and lists the members
// an apply cannot run on as planned.
//
// Members are grouped on the work fingerprint, which two members share exactly
// when their plans are the same work, together with the execution verdict each
// change runs under and its reason (see planGroupKey). A member that errored has no
// fingerprint and no plan, and a mirrored member that diverged would still run
// the primary's plan, so neither joins a group: each is listed for attention.
//
// Each grouped member's table sizes are read from its own plan, not from its
// group's, since a group's changes are its first member's. logAttrs identify
// the plan in logs.
func PlanRolloutResponse(rollup PlanRollup, logAttrs ...any) *apitypes.PlanRolloutResponse {
	members := make([]routing.ExecutionTarget, len(rollup.Entries))
	for i, e := range rollup.Entries {
		members[i] = routing.ExecutionTarget{Deployment: e.Deployment, Target: e.Target}
	}
	names := routing.DisplayNames(members)
	selectors := rolloutMemberSelectors(members)

	resp := &apitypes.PlanRolloutResponse{
		Members:     len(rollup.Entries),
		Independent: rollup.Planning == PlanIndependent,
		MultiTarget: IsMultiTargetRollout(members),
	}
	byPlan := make(map[string]*apitypes.PlanMemberGroupResponse, len(rollup.Entries))
	// groupFirst is each group's first member, whose plan the group's Changes
	// show.
	groupFirst := make(map[*apitypes.PlanMemberGroupResponse]DeploymentRollupEntry, len(rollup.Entries))
	var lint rolloutLintMerge
	for i, e := range rollup.Entries {
		switch e.Class {
		case DeploymentErrored:
			resp.Attention = append(resp.Attention, &apitypes.PlanMemberAttentionResponse{
				Member: names[i], Reason: apitypes.PlanMemberUnplanned, Detail: unplannedDetail(e.Err),
			})
			continue
		case DeploymentDiverged:
			resp.Attention = append(resp.Attention, &apitypes.PlanMemberAttentionResponse{
				Member: names[i], Reason: apitypes.PlanMemberDiverged, Detail: divergedMemberDetail(selectors[i]),
			})
			continue
		case DeploymentMatch, DeploymentPlanned:
		}
		key := planGroupKey(e)
		group, ok := byPlan[key]
		if !ok {
			plan := planResponseFromProto(&ternv1.PlanResponse{Changes: e.ChangeSet.Changes, Shards: e.ChangeSet.Shards})
			group = &apitypes.PlanMemberGroupResponse{Primary: i == 0, Changes: plan.Changes, Shards: plan.Shards}
			byPlan[key] = group
			groupFirst[group] = e
			resp.Groups = append(resp.Groups, group)
		}
		group.Members = append(group.Members, names[i])
		group.MemberNamespaces = append(group.MemberNamespaces, e.WorkNamespace)
		resp.TableSizes = append(resp.TableSizes, memberTableSizes(names[i], e, logAttrs...)...)
		// A member grouped under a schema of its own words a finding about
		// that schema in it, so the finding is read in the group's first
		// member's words before the findings merge, and listed under the
		// member's own schema.
		lint.add(names[i], e.InGroupOf(groupFirst[group]), e)
	}
	for _, g := range resp.Groups {
		g.MemberNamespaces = GroupMemberNamespaces(g.MemberNamespaces)
	}
	// Each member was planned against its own live schema, so each raised its
	// own findings. A mirrored rollout runs the primary's plan everywhere, and
	// the response's own lint is the primary's.
	if resp.Independent {
		resp.LintResults = lint.results()
		resp.LintInSeveralNamespaces = lint.oneMemberRaisedSeveralNamespaces()
	}
	// The primary is the first member, so its group is already first unless
	// the primary itself needs attention. Ordering is stated as a property of
	// the result rather than left to that coincidence.
	slices.SortStableFunc(resp.Groups, func(a, b *apitypes.PlanMemberGroupResponse) int {
		switch {
		case a.Primary == b.Primary:
			return 0
		case a.Primary:
			return -1
		default:
			return 1
		}
	})
	return resp
}

// GroupMemberNamespaces is the per-member namespace list a display group
// shows: nil when every member runs its plan under the same namespace, since
// the group's changes then name each member's own, and the list otherwise.
// The CLI and the PR comment both read it, so they show a schema table for
// the same groups.
func GroupMemberNamespaces(namespaces []string) []string {
	for _, ns := range namespaces {
		if ns != namespaces[0] {
			return namespaces
		}
	}
	return nil
}

// rolloutLintMerge collects the advisory lint findings of every planned member
// of a rollout, each finding once, with the members that raised it.
type rolloutLintMerge struct {
	findings []*apitypes.LintViolationResponse
	raisers  [][]string
	// planned are every member whose plan was linted, in rollout order.
	planned []string
	// withWork are the members whose plans have changes. A member already at
	// the desired schema has no change to lint, so it does not keep a finding
	// about a change from reading as raised by the whole rollout.
	withWork []string
	// raisedIn is, per member, the namespaces it raised findings in.
	raisedIn map[string][]string
}

func (m *rolloutLintMerge) add(member string, e, own DeploymentRollupEntry) {
	m.planned = append(m.planned, member)
	if changeSetHasTableChanges(e.ChangeSet) {
		m.withWork = append(m.withWork, member)
	}
	for j, v := range e.LintViolations {
		if v.GetSeverity() == "error" {
			slog.Debug("lint error is reported among the plan's errors, not its advisory findings",
				"member", member, "table", v.GetTable(), "linter", v.GetLinter())
			continue
		}
		ns := own.LintViolations[j].GetNamespace()
		m.addRaisedIn(member, ns)
		i := m.finding(v, ns)
		if ns != "" && !slices.Contains(m.findings[i].Namespaces, ns) {
			m.findings[i].Namespaces = append(m.findings[i].Namespaces, ns)
		}
		if !slices.Contains(m.raisers[i], member) {
			m.raisers[i] = append(m.raisers[i], member)
		}
	}
}

// addRaisedIn records that member raised a finding in namespace.
func (m *rolloutLintMerge) addRaisedIn(member, namespace string) {
	if namespace == "" || slices.Contains(m.raisedIn[member], namespace) {
		return
	}
	if m.raisedIn == nil {
		m.raisedIn = make(map[string][]string)
	}
	m.raisedIn[member] = append(m.raisedIn[member], namespace)
}

// oneMemberRaisedSeveralNamespaces reports whether a member raised findings
// in more than one namespace, so each finding has to say which namespaces it
// holds in. The merged findings cannot answer this on their own: a finding
// raised by two members, each in a namespace of its own, names two namespaces
// and two members without saying which member raised it where.
func (m *rolloutLintMerge) oneMemberRaisedSeveralNamespaces() bool {
	for _, namespaces := range m.raisedIn {
		if len(namespaces) > 1 {
			return true
		}
	}
	return false
}

// finding is the index of the merged finding v folds into, added when no
// earlier member raised it. A database split into schemas raises the same
// finding in every schema that runs the same change, so the finding is listed
// once, naming each of those schemas and the members that raised it. namespace
// is the schema v was raised in, in the raising member's own words.
func (m *rolloutLintMerge) finding(v *ternv1.LintViolation, namespace string) int {
	i := slices.IndexFunc(m.findings, func(f *apitypes.LintViolationResponse) bool {
		return f.Table == v.GetTable() && f.Column == v.GetColumn() && f.Message == v.GetMessage()
	})
	if i >= 0 {
		return i
	}
	m.findings = append(m.findings, &apitypes.LintViolationResponse{
		Message:    v.GetMessage(),
		Table:      v.GetTable(),
		Column:     v.GetColumn(),
		Linter:     v.GetLinter(),
		Severity:   v.GetSeverity(),
		FixType:    v.GetFixType(),
		Suggestion: v.GetSuggestion(),
		Context:    v.GetContext(),
		Namespace:  namespace,
	})
	m.raisers = append(m.raisers, nil)
	return len(m.findings) - 1
}

// results is the merged findings in presentation.CompareLintFindings order,
// the way the PR comment lists them. A finding every member it
// speaks for raised names no members; one only some raised names them in
// rollout order.
func (m *rolloutLintMerge) results() []*apitypes.LintViolationResponse {
	for i, f := range m.findings {
		if raisedByEveryMember(m.speaksFor(f), m.raisers[i]) {
			continue
		}
		f.Targets = m.raisers[i]
	}
	slices.SortStableFunc(m.findings, func(a, b *apitypes.LintViolationResponse) int {
		return presentation.CompareLintFindings(
			presentation.LintFindingKey{Table: a.Table, Column: a.Column, Linter: a.Linter, Message: a.Message},
			presentation.LintFindingKey{Table: b.Table, Column: b.Column, Linter: b.Linter, Message: b.Message})
	})
	return m.findings
}

// speaksFor is the members a finding is checked against, by the rule the PR
// comment uses: every member with work, or every planned member when none has
// work or when the finding is about each member's live schema, which every
// member's plan checks whether or not it has work.
func (m *rolloutLintMerge) speaksFor(f *apitypes.LintViolationResponse) []string {
	if presentation.LintDescribesLiveSchema(f.Linter) || len(m.withWork) == 0 {
		return m.planned
	}
	return m.withWork
}

func raisedByEveryMember(members, raisers []string) bool {
	for _, member := range members {
		if !slices.Contains(raisers, member) {
			return false
		}
	}
	return true
}

func changeSetHasTableChanges(cs tern.ChangeSet) bool {
	return slices.ContainsFunc(cs.Changes, func(sc *ternv1.SchemaChange) bool { return len(sc.GetTableChanges()) > 0 })
}

// memberTableRef names a table within one member's plan namespace.
type memberTableRef struct{ namespace, table string }

// SizedTableChange is an existing table a rollout member's plan copies,
// rebuilds, or scans, with the namespace-view change that carries its size
// estimate.
type SizedTableChange struct {
	Namespace string
	Change    *ternv1.TableChange
}

// MemberSizedTables lists each existing table one rollout member's own plan
// copies, rebuilds, or scans, in plan order. It is the one rule both the CLI's
// rollout plan and the PR comment's size section show sizes by, so the two
// list the same tables. Sizes are read from the member's own plan, since each
// member applies to its own data. A table is listed once however many
// statements change it, since each statement carries the whole table's
// estimate. Tables the member creates are left out, having no data yet, and so
// are tables whose every change is labelled catalog-only.
// The namespace view carries the estimate, which for a sharded namespace is
// summed across its shards, while every shard's DDL decides whether the
// table's cost grows with its size. The tables come from the namespace view
// alone: a plan lists every table it changes there, sharded or not, and the
// shard plans repeat those same tables per shard, so they add DDL to judge but
// never a table of their own. logAttrs identify the plan in logs.
func MemberSizedTables(e DeploymentRollupEntry, logAttrs ...any) []SizedTableChange {
	shardDDL := distinctShardDDL(e.ChangeSet.Shards)
	catalogOnly := catalogOnlyMemberTables(e)
	var sized []SizedTableChange
	listed := make(map[memberTableRef]bool)
	for _, sc := range e.ChangeSet.Changes {
		for _, tc := range sc.GetTableChanges() {
			ref := memberTableRef{sc.GetNamespace(), tc.GetTableName()}
			attrs := slices.Concat(logAttrs, []any{"deployment", e.Deployment, "target", e.Target, "namespace", ref.namespace, "table", ref.table})
			if listed[ref] {
				slog.Debug("table already has a size on this rollout member; skipping its further statements", attrs...)
				continue
			}
			if tc.GetChangeType() == ternv1.ChangeType_CHANGE_TYPE_CREATE {
				slog.Debug("table is created by this rollout member's plan; it has no size to show", attrs...)
				continue
			}
			if catalogOnly[ref] {
				slog.Debug("every change to the table on this rollout member is labelled catalog-only; it gets no size", attrs...)
				continue
			}
			ddls := shardDDL[ref]
			if !slices.Contains(ddls, tc.GetDdl()) {
				ddls = append([]string{tc.GetDdl()}, ddls...)
			}
			if !ddl.TableCostScalesWithSize(e.DatabaseType, ddls, attrs...) {
				slog.Debug("table's changes on this rollout member are metadata-only; it gets no size", attrs...)
				continue
			}
			listed[ref] = true
			sized = append(sized, SizedTableChange{Namespace: ref.namespace, Change: tc})
		}
	}
	return sized
}

// distinctShardDDL gathers each table's DDL across a plan's shard plans, each
// distinct statement once in the order the shards first carry it. Shards of
// one namespace usually run the same statement, so a wide keyspace would
// otherwise hand the cost check one copy per shard to parse.
func distinctShardDDL(shards []*ternv1.ShardPlan) map[memberTableRef][]string {
	byTable := make(map[memberTableRef][]string)
	for _, sp := range shards {
		for _, tc := range sp.GetChanges() {
			if tc.GetDdl() == "" {
				continue
			}
			ref := memberTableRef{sp.GetNamespace(), tc.GetTableName()}
			if !slices.Contains(byTable[ref], tc.GetDdl()) {
				byTable[ref] = append(byTable[ref], tc.GetDdl())
			}
		}
	}
	return byTable
}

// catalogOnlyMemberTables lists the member's tables whose every change, in
// the namespace view and on every shard, is labelled catalog-only. The size
// rule reads DDL alone, and a change such as a type widen can rewrite or scan
// in general while the engine proved this one touches only the catalog. One
// unlabelled change, on any shard, keeps the table's size.
func catalogOnlyMemberTables(e DeploymentRollupEntry) map[memberTableRef]bool {
	labeled, unlabeled := make(map[memberTableRef]bool), make(map[memberTableRef]bool)
	record := func(namespace string, tc *ternv1.TableChange) {
		ref := memberTableRef{namespace, tc.GetTableName()}
		switch {
		case tc.GetDdl() == "":
		case apitypes.LabelsCatalogOnly(tc.GetCatalogOnly(), tc.GetExecutionMode()):
			labeled[ref] = true
		default:
			unlabeled[ref] = true
		}
	}
	for _, sc := range e.ChangeSet.Changes {
		for _, tc := range sc.GetTableChanges() {
			record(sc.GetNamespace(), tc)
		}
	}
	for _, sp := range e.ChangeSet.Shards {
		for _, tc := range sp.GetChanges() {
			record(sp.GetNamespace(), tc)
		}
	}
	tables := make(map[memberTableRef]bool)
	for ref := range labeled {
		if !unlabeled[ref] {
			tables[ref] = true
		}
	}
	return tables
}

// memberTableSizes lists one rollout member's size estimate for each table
// MemberSizedTables names for it. logAttrs identify the plan in logs.
func memberTableSizes(member string, e DeploymentRollupEntry, logAttrs ...any) []*apitypes.PlanMemberTableSizeResponse {
	var sizes []*apitypes.PlanMemberTableSizeResponse
	for _, st := range MemberSizedTables(e, logAttrs...) {
		sizes = append(sizes, &apitypes.PlanMemberTableSizeResponse{
			Member:         member,
			Namespace:      st.Namespace,
			Table:          st.Change.GetTableName(),
			EstimatedBytes: st.Change.EstimatedBytes,
		})
	}
	return sizes
}

// planGroupKey is what two members share when one group describes both: the
// same work, and the same execution verdict on every change, reason included.
// The fingerprint alone is the work, and the direct execution policy judges
// each target's own table, so two members can plan the same DDL while one runs
// it as native DDL that blocks writes and the other through the engine. A
// verdict's reason carries the member's own measurements, such as its table's
// size. A group's changes carry its first member's verdicts and reasons, so
// members whose verdicts or reasons differ are kept apart rather than shown
// under a verdict or a measurement that is not theirs.
func planGroupKey(e DeploymentRollupEntry) string {
	var verdicts []string
	record := func(namespace, shard string, changes []*ternv1.TableChange) {
		for _, tc := range changes {
			if tc.GetExecutionMode() == "" {
				continue
			}
			verdicts = append(verdicts, strings.Join([]string{e.groupedNamespace(namespace), shard, tc.GetTableName(), tc.GetExecutionMode(), tc.GetModeReason()}, "\x00"))
		}
	}
	for _, sc := range e.ChangeSet.Changes {
		record(sc.GetNamespace(), "", sc.GetTableChanges())
	}
	for _, sp := range e.ChangeSet.Shards {
		record(sp.GetNamespace(), sp.GetShard(), sp.GetChanges())
	}
	slices.Sort(verdicts)
	return ChangeLabelsKey(e) + "\x1e" + strings.Join(verdicts, "\x1e")
}

// ChangeLabelsKey is the entry's work fingerprint together with the
// catalog-only label and the notes of every change. Each target proves a
// change catalog-only against its own catalog, and notes what it found on
// its own tables, so members that run the same DDL can differ in which
// statements carry a label or a note. A group shows its first member's
// labels and notes, so a display group keyed by this never shows one that
// is not every member's. It is a display grouping key only: drift and dedupe
// compare PlanFingerprint, for which the namespace is part of the work.
func ChangeLabelsKey(e DeploymentRollupEntry) string {
	var labeled []string
	record := func(namespace, shard string, changes []*ternv1.TableChange) {
		for _, tc := range changes {
			if apitypes.LabelsCatalogOnly(tc.GetCatalogOnly(), tc.GetExecutionMode()) {
				labeled = append(labeled, strings.Join([]string{e.groupedNamespace(namespace), shard, tc.GetTableName(), e.statementKey(tc.GetDdl())}, "\x00"))
			}
			if len(tc.GetNotes()) > 0 {
				labeled = append(labeled, strings.Join(append([]string{e.groupedNamespace(namespace), shard, tc.GetTableName(), e.statementKey(tc.GetDdl()), "notes"}, tc.GetNotes()...), "\x00"))
			}
		}
	}
	for _, sc := range e.ChangeSet.Changes {
		record(sc.GetNamespace(), "", sc.GetTableChanges())
	}
	for _, sp := range e.ChangeSet.Shards {
		record(sp.GetNamespace(), sp.GetShard(), sp.GetChanges())
	}
	slices.Sort(labeled)
	return e.WorkFingerprint + "\x1d" + strings.Join(labeled, "\x1d")
}

// groupedNamespace is how a grouping key names one of the entry's namespaces:
// the entry's sole namespace is left out, the way WorkFingerprint leaves it
// out, so members that each hold the database under a namespace of their own
// key the same when they run the same work.
func (e DeploymentRollupEntry) groupedNamespace(namespace string) string {
	if e.WorkNamespace != "" && namespace == e.WorkNamespace {
		return ""
	}
	return namespace
}

// statementKey is how a grouping key names one of the entry's statements: by
// the identity its work fingerprint keys it by, so members that write the same
// statement under schemas of their own key it the same. A statement with no
// recorded identity is named by its text.
func (e DeploymentRollupEntry) statementKey(ddl string) string {
	if identity, ok := e.StatementIdentities[ddl]; ok {
		return identity
	}
	return ddl
}

// InGroupOf returns the entry as it reads in the display group that first
// heads: its sole namespace is renamed to first's, and each statement is
// written as first writes the statement with the same identity. A display
// group merges each member's refusals, verdicts, and findings into its first
// member's by namespace, table, and statement, so a member grouped under a
// schema of its own is read in first's words before it is merged. A statement
// first does not plan keeps its own text, and the merge then shows it apart.
// The entry itself is not changed: its messages are cloned.
func (e DeploymentRollupEntry) InGroupOf(first DeploymentRollupEntry) DeploymentRollupEntry {
	from, to := e.WorkNamespace, first.WorkNamespace
	if !readsUnderAnotherSchema(from, to) {
		return e
	}
	// A statement's identity leaves its schema out, so two statements on
	// tables of one name in different schemas share it. Each is matched in
	// its own namespace, never across.
	written := map[string]string{}
	record := func(namespace string, changes []*ternv1.TableChange) {
		for _, tc := range changes {
			identity, ok := first.StatementIdentities[tc.GetDdl()]
			if !ok {
				continue
			}
			key := namespace + "\x00" + identity
			if _, ok := written[key]; !ok {
				written[key] = tc.GetDdl()
			}
		}
	}
	for _, sc := range first.ChangeSet.Changes {
		record(sc.GetNamespace(), sc.GetTableChanges())
	}
	for _, sp := range first.ChangeSet.Shards {
		record(sp.GetNamespace(), sp.GetChanges())
	}
	rename := func(ns string) string {
		if ns == from {
			return to
		}
		return ns
	}
	rewrite := func(namespace, ddl string) string {
		identity, ok := e.StatementIdentities[ddl]
		if !ok {
			return ddl
		}
		if theirs, ok := written[namespace+"\x00"+identity]; ok {
			return theirs
		}
		slog.Warn("display group member plans a statement its group's first member does not; the statement is shown apart",
			"database_type", e.DatabaseType, "deployment", e.Deployment, "target", e.Target,
			"group_deployment", first.Deployment, "group_target", first.Target)
		return ddl
	}
	renameTables := func(changes []*ternv1.TableChange) []*ternv1.TableChange {
		out := make([]*ternv1.TableChange, len(changes))
		for i, tc := range changes {
			if tc == nil {
				continue
			}
			c := proto.CloneOf(tc)
			c.Namespace = rename(c.GetNamespace())
			c.Ddl = rewrite(c.GetNamespace(), c.GetDdl())
			out[i] = c
		}
		return out
	}
	cs := tern.ChangeSet{
		Changes: make([]*ternv1.SchemaChange, len(e.ChangeSet.Changes)),
		Shards:  make([]*ternv1.ShardPlan, len(e.ChangeSet.Shards)),
	}
	for i, sc := range e.ChangeSet.Changes {
		if sc == nil {
			continue
		}
		c := proto.CloneOf(sc)
		c.Namespace = rename(c.GetNamespace())
		c.TableChanges = renameTables(sc.GetTableChanges())
		cs.Changes[i] = c
	}
	for i, sp := range e.ChangeSet.Shards {
		if sp == nil {
			continue
		}
		c := proto.CloneOf(sp)
		c.Namespace = rename(c.GetNamespace())
		c.Changes = renameTables(sp.GetChanges())
		cs.Shards[i] = c
	}
	e.ChangeSet = cs
	lint := make([]*ternv1.LintViolation, len(e.LintViolations))
	for i, v := range e.LintViolations {
		if v == nil {
			continue
		}
		c := proto.CloneOf(v)
		c.Namespace = rename(c.GetNamespace())
		lint[i] = c
	}
	e.LintViolations = lint
	// Every statement of the entry is in its sole namespace, now to, so the
	// rewritten texts are as distinct as the originals.
	identities := make(map[string]string, len(e.StatementIdentities))
	for ddl, identity := range e.StatementIdentities {
		identities[rewrite(to, ddl)] = identity
	}
	e.StatementIdentities = identities
	e.WorkNamespace = to
	return e
}

// readsUnderAnotherSchema reports whether a member whose sole namespace is
// from reads differently in a group whose first member's is to. A member with
// no sole namespace keyed every name into its work, so it groups only with
// members that name the same ones, and a member already under to is read as
// it is.
func readsUnderAnotherSchema(from, to string) bool {
	return from != "" && to != "" && from != to
}

// RolloutUnrenderedError refuses a rollout-wide plan or apply of an
// environment with more than one member from an HTTP caller that did not say
// it renders the plan of every member. Such a caller shows the primary's plan
// as the whole rollout's: "no changes" while another member still needs the
// change, or a confirmation for DDL that runs on members it never showed.
type RolloutUnrenderedError struct {
	Database    string
	Environment string
	Members     int
}

func (e *RolloutUnrenderedError) Error() string {
	return fmt.Sprintf("%s/%s has %d rollout members, and this client does not show the plan of each one. Upgrade the schemabot CLI to plan or apply a multi-target environment, or plan and apply one member with its target",
		e.Database, e.Environment, e.Members)
}

// refusePlanRolloutUnrenderedByCaller refuses a rollout-wide plan request from
// a caller that does not render the rollout, for an environment with more than
// one member. A plan narrowed to one member speaks for that member alone and
// renders as one plan, so it is not refused.
//
// An environment whose members the config cannot resolve is refused here too,
// with the resolution error, rather than left to a later check: the members
// are what this check counts, so it holds on its own only if it never lets a
// plan through without knowing them.
func (s *Service) refusePlanRolloutUnrenderedByCaller(req PlanRequest) error {
	if req.RendersRollout || req.Target != "" {
		return nil
	}
	targets, err := s.config.ResolveDatabaseTargets(req.Database, req.Environment)
	if err != nil {
		return fmt.Errorf("resolve rollout members of %s/%s to check the caller renders them: %w", req.Database, req.Environment, err)
	}
	if len(targets) <= 1 {
		return nil
	}
	return &RolloutUnrenderedError{Database: req.Database, Environment: req.Environment, Members: len(targets)}
}

// refuseApplyRolloutUnrenderedByCaller refuses a rollout-wide apply over HTTP
// of an environment with more than one member from a caller that does not
// render the rollout, by the rule refusePlanRolloutUnrenderedByCaller states.
// The webhook and the trusted enqueue path never come through HTTP: the
// webhook renders every member's plan on the comment it confirms.
func refuseApplyRolloutUnrenderedByCaller(plan *storage.Plan, req ApplyRequest, targets []routing.ExecutionTarget, narrowedTo string) error {
	if !req.viaHTTP || req.RendersRollout || narrowedTo != "" || len(targets) <= 1 {
		return nil
	}
	return &RolloutUnrenderedError{Database: plan.Database, Environment: req.Environment, Members: len(targets)}
}

// rolloutApplyRefusals lists the members whose own plans apply creation
// refuses when the primary's plan is applied rollout-wide through the API, so
// a caller can refuse before it takes a lock and prompts, and name the
// narrowed apply that runs each one.
//
// It pairs the members with the stored plans an apply would pair them with
// (resolveApplyMembers) and asks of each what apply creation asks of it for a
// caller other than a pull request apply-confirm
// (memberWorkARolloutWideAPIApplyCannotRun).
func (s *Service) rolloutApplyRefusals(ctx context.Context, environment, planID string, targets []routing.ExecutionTarget) ([]*apitypes.PlanMemberRefusalResponse, error) {
	plan, err := s.storage.Plans().Get(ctx, planID)
	if err != nil {
		return nil, fmt.Errorf("load plan %s to check what an apply of it refuses: %w", planID, err)
	}
	if plan == nil {
		return nil, fmt.Errorf("plan %s was stored, but no row carries its identifier", planID)
	}
	members, err := s.resolveApplyMembers(ctx, plan, environment, targets)
	if err != nil {
		return nil, fmt.Errorf("pair the rollout members of plan %s with their plans: %w", planID, err)
	}
	if len(members) != len(targets) {
		return nil, fmt.Errorf("pair the rollout members of plan %s with their plans: %d members for %d targets", planID, len(members), len(targets))
	}
	selectors := rolloutMemberSelectors(targets)
	names := applyMemberDisplayNames(members)
	var refusals []*apitypes.PlanMemberRefusalResponse
	for i, member := range members {
		if member.Target.MemberID() != targets[i].MemberID() {
			return nil, fmt.Errorf("pair the rollout members of plan %s with their plans: member %d is %s, not %s", planID, i, member.Target.MemberID(), targets[i].MemberID())
		}
		reason, detail := memberWorkARolloutWideAPIApplyCannotRun(plan, member.Plan)
		if reason == "" {
			s.logger.Debug("rollout member admitted to a rollout-wide apply of the plan",
				"database", plan.Database, "environment", environment, "plan_id", planID,
				"member", member.MemberID(), "member_plan_id", member.Plan.PlanIdentifier)
			continue
		}
		refusals = append(refusals, &apitypes.PlanMemberRefusalResponse{
			Member:      names[i],
			Target:      selectors[i],
			Reason:      reason,
			Detail:      detail,
			AllowUnsafe: len(member.Plan.UnsafeDDLChanges()) > 0 || len(member.Plan.UnsafeVSchemaChanges()) > 0,
		})
	}
	return refusals, nil
}

// memberWorkARolloutWideAPIApplyCannotRun asks of one member's plan what apply
// creation asks of it when the primary plan is applied rollout-wide by a
// caller other than a pull request apply-confirm, and returns the refusal
// reason and a description naming only tables and namespaces, or two empty
// strings when apply creation admits it.
//
// A member running the primary plan runs exactly what the caller was shown.
// A member with a plan of its own is held to what the primary plan's apply
// can run (MemberWorkThePrimaryPlanCannotRun, and
// MemberWorkAConvergedPrimaryPlanCannotRun when the primary plan is empty),
// and its direct-execution change and any unsafe change the primary plan does
// not carry are refused as well: only a pull request comment disclosed them
// under the target that runs them (rejectUnconfirmedMemberDirectExecution,
// rejectMemberUndisclosedUnsafe). Those are refused as needing a
// target: an apply narrowed to the member runs its own plan as the reviewed
// one, which carries its own unsafe changes and direct verdicts. Work that
// apply refuses as well is refused as blocked, since no apply runs it
// (memberWorkANarrowedApplyCannotRun).
//
// A member running the primary plan is recognized by the plan's identifier,
// not by the pointer it was paired with, so a copy of the primary plan still
// reads as the plan the caller was shown, and the primary never lands on its
// own refusal list. Every member planned on its own is stored under an
// identifier of its own.
func memberWorkARolloutWideAPIApplyCannotRun(primary, member *storage.Plan) (reason, detail string) {
	if member.PlanIdentifier == primary.PlanIdentifier {
		return "", ""
	}
	if detail := memberWorkANarrowedApplyCannotRun(member); detail != "" {
		return apitypes.PlanMemberBlocked, detail
	}
	if detail := MemberWorkThePrimaryPlanCannotRun(primary, member); detail != "" {
		return apitypes.PlanMemberNeedsTarget, detail
	}
	if !primary.HasWork() {
		if detail := MemberWorkAConvergedPrimaryPlanCannotRun(member); detail != "" {
			return apitypes.PlanMemberNeedsTarget, detail
		}
	}
	if change, ok := firstUndisclosedMemberUnsafeChange(primary, member); ok {
		return apitypes.PlanMemberNeedsTarget, change.description()
	}
	if table := firstDirectExecutionTable(member); table != "" {
		return apitypes.PlanMemberNeedsTarget, fmt.Sprintf("runs table %q as direct-execution DDL, which a rollout-wide apply runs only from the pull request comment that discloses it under this target", table)
	}
	return "", ""
}

// memberWorkANarrowedApplyCannotRun describes the first thing in a member's
// plan that apply creation refuses even when the apply is narrowed to the
// member, which runs that plan as the apply's own, or returns "" when there
// is none. Its shape is then chosen from its own plan, so what remains is what
// no apply runs: a change its engine refuses, per-shard changes in a
// namespace the plan carries no table statement for outside the per-shard
// shape (memberWorkOutsideShape), and a finalize the engine asked for that the
// one-operation-per-target shape has nowhere to run (buildApplyOperationGroups).
func memberWorkANarrowedApplyCannotRun(member *storage.Plan) string {
	if member.BlockedApplyError() != nil {
		return "carries changes its target's engine refuses"
	}
	shape := operationShapeOf(member, applyTaskChanges(member))
	if reason := memberWorkOutsideShape(member, member, shape); reason != "" {
		return reason
	}
	if shape == operationShapePerMember {
		if namespaces := member.EngineFinalizedNamespaces(); len(namespaces) > 0 {
			return fmt.Sprintf("asks to finalize namespaces %v with no per-shard plan to schedule the finalize behind", namespaces)
		}
	}
	return ""
}
