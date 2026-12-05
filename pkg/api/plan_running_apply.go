package api

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/routing"
	"github.com/block/schemabot/pkg/storage"
)

// runningApplyListLimit bounds the read of the applies holding a database. An
// apply is refused while another holds the database, so a handful of rows is
// every holder there can be.
const runningApplyListLimit = 20

// AnnotatePlanRunningApply sets resp.RunningApply and marks the statements it
// covers, so the PR plan comment the webhook builds from resp tells the same
// story as the plan the API returns. See planRunningApply.
func (s *Service) AnnotatePlanRunningApply(ctx context.Context, req PlanRequest, resp *apitypes.PlanResponse) {
	resp.RunningApply = s.planRunningApply(ctx, req, resp)
}

// planRunningApply names the apply that holds the database a plan was made
// for, and marks each statement of the plan that apply is already making, so
// a reader of the plan knows the change is in flight and that an apply of the
// plan is refused until it ends.
//
// The holder is read with the lookup the status list uses for active applies:
// a plan narrowed to one rollout member asks about that member's deployment,
// and a plan of the whole rollout about the database and environment, as the
// apply's own preflight does. What the holder covers is read from the stored
// plans its operations run, member by member, which the control plane keeps
// whichever data plane runs the apply.
//
// It only informs: apply creation reads the active applies again under the
// target lock and is the one that refuses (storage.ErrActiveApplyExists). A
// read that fails therefore leaves the plan without the notice rather than
// failing it, and says so in the log. A holder whose stored plan cannot be
// read is still named, with no statement marked as covered.
func (s *Service) planRunningApply(ctx context.Context, req PlanRequest, resp *apitypes.PlanResponse) *apitypes.RunningApplyResponse {
	if s.storage == nil || s.storage.Applies() == nil {
		return nil
	}
	filter := storage.RecentAppliesFilter{
		Database:    req.Database,
		Environment: req.Environment,
		ActiveOnly:  true,
		Limit:       runningApplyListLimit,
	}
	if resp.NarrowedTo != "" {
		filter.Deployment = storage.CanonicalKey(resp.Deployment)
	}
	applies, err := s.storage.Applies().GetRecent(ctx, filter)
	if err != nil {
		s.logger.Warn("could not read the applies running on the database for the plan response; it names no running apply, and an apply of the plan checks again",
			"repository", req.Repository, "database", req.Database, "database_type", req.Type,
			"environment", req.Environment, "deployment", resp.Deployment, "plan_id", resp.PlanID, "error", err)
		return nil
	}
	var holder *storage.Apply
	for _, apply := range applies {
		if appliesToSameDatabase(apply, req.Database, req.Type, req.Environment) {
			holder = apply
			break
		}
		s.logger.Debug("plan response skips an active apply on another database type",
			append(apply.LogAttrs(), "planned_database_type", req.Type)...)
	}
	if holder == nil {
		s.logger.Debug("no apply is running on the database the plan was made for",
			"database", req.Database, "database_type", req.Type, "environment", req.Environment, "plan_id", resp.PlanID)
		return nil
	}
	s.logger.Info("plan response names the apply running on the database",
		append(holder.LogAttrs(), "plan_id", resp.PlanID, "narrowed_to", resp.NarrowedTo)...)

	s.markRunningApplyCoverage(ctx, req, resp, holder)
	return &apitypes.RunningApplyResponse{ApplyID: holder.ApplyIdentifier, State: holder.State}
}

// markRunningApplyCoverage marks, on the plan response, each statement the
// holder is already making. A group of rollout members that run one plan is
// marked only for a statement the holder makes on every member of the group
// (RV-9): the holder's plan for one member never stands in for another's, so a
// group that mixes covered and uncovered members stays unmarked rather than
// claiming a statement for a member the holder does not run it on. The
// group's counts are the plan's own and are not split (UX-6). A failure leaves
// the statements it affects unmarked and is logged, since the notice still
// holds.
func (s *Service) markRunningApplyCoverage(ctx context.Context, req PlanRequest, resp *apitypes.PlanResponse, holder *storage.Apply) {
	covered, err := s.runningApplyChanges(ctx, holder)
	if err != nil {
		s.logger.Warn("plan response names the running apply but marks only the statements of the operations whose stored plan could be read",
			append(holder.LogAttrs(), "plan_id", resp.PlanID, "error", err)...)
	}
	primary, groups, err := s.plannedMemberGroups(req, resp)
	if err != nil {
		s.logger.Warn("plan response names the running apply but marks no statement as being applied by it: the rollout members the plan covers could not be resolved",
			append(holder.LogAttrs(), "plan_id", resp.PlanID, "error", err)...)
		return
	}
	marked := markChangesBeingApplied(req.Type, covered, holder.ApplyIdentifier, primary, resp.Changes, resp.Shards)
	for _, group := range groups {
		marked += markChangesBeingApplied(req.Type, covered, holder.ApplyIdentifier, group.members, group.changes, group.shards)
	}
	s.logger.Info("plan response marks the statements the running apply is already making",
		append(holder.LogAttrs(), "plan_id", resp.PlanID, "marked_statements", marked)...)
}

// plannedMemberGroup is the plan of a group of rollout members that run it.
type plannedMemberGroup struct {
	members []string
	changes []*apitypes.SchemaChangeResponse
	shards  []*apitypes.ShardPlanResponse
}

// plannedMemberGroups names the rollout members each part of a plan response
// is for, by member identity (deployment and target together): the members
// the response's own changes run on, and the members of each of its rollout
// groups.
//
// A plan narrowed to one member is for that member alone. A plan of the whole
// rollout with a rollout block is for the members of each group, the
// response's own changes being the primary group's. A plan of the whole
// rollout without one, such as the webhook's, is for every member of the
// environment, since the response does not say which of them mirror the
// primary, so its statements are marked only when the holder makes them on
// them all.
func (s *Service) plannedMemberGroups(req PlanRequest, resp *apitypes.PlanResponse) (primary []string, groups []plannedMemberGroup, err error) {
	self := routing.ExecutionTarget{Deployment: resp.Deployment, Target: resp.Target}.MemberID()
	if resp.NarrowedTo != "" {
		return []string{self}, nil, nil
	}
	targets, err := s.config.ResolveDatabaseTargets(req.Database, req.Environment)
	if err != nil {
		return nil, nil, fmt.Errorf("resolve the rollout members of %s/%s: %w", req.Database, req.Environment, err)
	}
	members := make([]routing.ExecutionTarget, len(targets))
	for i, t := range targets {
		members[i] = routing.ExecutionTarget{Deployment: t.Deployment, Target: t.Target}
	}
	idByName := make(map[string]string, len(members))
	var all []string
	for i, name := range routing.DisplayNames(members) {
		id := members[i].MemberID()
		idByName[name] = id
		if !slices.Contains(all, id) {
			all = append(all, id)
		}
	}
	if len(all) <= 1 {
		return []string{self}, nil, nil
	}
	if resp.Rollout == nil || len(resp.Rollout.Groups) == 0 {
		return all, nil, nil
	}
	primary = []string{self}
	for _, group := range resp.Rollout.Groups {
		if group == nil {
			continue
		}
		ids := make([]string, 0, len(group.Members))
		for _, name := range group.Members {
			id, ok := idByName[name]
			if !ok {
				ids = nil
				break
			}
			ids = append(ids, id)
		}
		if group.Primary && ids != nil {
			primary = ids
		}
		groups = append(groups, plannedMemberGroup{members: ids, changes: group.Changes, shards: group.Shards})
	}
	return primary, groups, nil
}

// coveredChange is one statement a running apply makes: on one rollout member
// (deployment and target together), in one namespace, on one shard of it when
// the plan is per shard (empty for the namespace-level change), for one table.
type coveredChange struct {
	member    string
	namespace string
	shard     string
	table     string
	ddl       string
}

// runningApplyChanges returns the statements the apply was created to run, each
// on the member whose operation runs it. Each work operation of the apply is
// read with the plan it executes (storage.PlanIDForOperation), which is its
// own when the members were planned independently and the apply's otherwise,
// one read per distinct plan. An apply that recorded no operation runs its one
// plan on the member that plan was made for.
//
// An operation whose plan cannot be read is left out and reported in the
// returned error beside the statements of the operations that could be read,
// so one unreadable member never marks another's statements.
func (s *Service) runningApplyChanges(ctx context.Context, apply *storage.Apply) ([]coveredChange, error) {
	var work []*storage.ApplyOperation
	if ops := s.storage.ApplyOperations(); ops != nil {
		listed, err := ops.ListByApply(ctx, apply.ID)
		if err != nil {
			return nil, fmt.Errorf("list the operations of apply %s: %w", apply.ApplyIdentifier, err)
		}
		for _, op := range listed {
			if op != nil && op.OperationKind != storage.ApplyOperationKindGroupFinalizer {
				work = append(work, op)
			}
		}
	}
	plans := make(map[int64]*storage.Plan)
	loadPlan := func(planID int64) (*storage.Plan, error) {
		if plan, ok := plans[planID]; ok {
			return plan, nil
		}
		plan, err := s.storage.Plans().GetByID(ctx, planID)
		if err != nil {
			return nil, fmt.Errorf("load plan %d of apply %s: %w", planID, apply.ApplyIdentifier, err)
		}
		if plan == nil {
			return nil, fmt.Errorf("plan %d of apply %s is no longer stored", planID, apply.ApplyIdentifier)
		}
		plans[planID] = plan
		return plan, nil
	}
	if len(work) == 0 {
		if apply.PlanID == 0 {
			return nil, fmt.Errorf("apply %s names no plan", apply.ApplyIdentifier)
		}
		plan, err := loadPlan(apply.PlanID)
		if err != nil {
			return nil, err
		}
		member := routing.ExecutionTarget{Deployment: cmp.Or(plan.Deployment, apply.Deployment), Target: plan.Target}
		return coveredChangesOf(plan, member.MemberID()), nil
	}
	var covered []coveredChange
	var errs []error
	for _, op := range work {
		planID, err := storage.PlanIDForOperation(apply, op)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		plan, err := loadPlan(planID)
		if err != nil {
			errs = append(errs, fmt.Errorf("operation on deployment %q: %w", op.Deployment, err))
			continue
		}
		member := routing.ExecutionTarget{Deployment: op.Deployment, Target: cmp.Or(op.Target, plan.Target)}
		covered = append(covered, coveredChangesOf(plan, member.MemberID())...)
	}
	return covered, errors.Join(errs...)
}

// coveredChangesOf lists a stored plan's statements as run on member: each
// namespace's table changes and, for a sharded plan, each shard's own.
func coveredChangesOf(plan *storage.Plan, member string) []coveredChange {
	var covered []coveredChange
	add := func(change storage.TableChange, namespace, shard string) {
		covered = append(covered, coveredChange{
			member: member, namespace: cmp.Or(change.Namespace, namespace), shard: shard, table: change.Table, ddl: change.DDL,
		})
	}
	for _, change := range plan.FlatDDLChanges() {
		add(change, "", "")
	}
	for _, shard := range plan.Shards {
		for _, change := range shard.Changes {
			add(change, shard.Namespace, shard.Shard)
		}
	}
	return covered
}

// markChangesBeingApplied sets BeingAppliedBy to applyID on every planned
// statement that the running apply already makes on every one of members, and
// returns how many it marked. A statement is covered only when it is the same
// namespace's change to the same table on the same shard with the same
// statement (statementsMatch), on that member: a different statement on a table
// the apply changes, the same statement on another table, another shard, or
// another member, or a statement with no text is never covered. A
// namespace-level change of a namespace the plan also lists per shard is
// covered only when every shard that runs it is.
//
// A covered statement also loses its invalid-index rebuild note: the note says
// the apply it belongs to drops and rebuilds the invalid copy, but the running
// apply, not an apply of this plan, owns that rebuild, so the note would
// contradict the mark. An uncovered statement keeps it.
func markChangesBeingApplied(databaseType string, running []coveredChange, applyID string, members []string, changes []*apitypes.SchemaChangeResponse, shards []*apitypes.ShardPlanResponse) int {
	marked := 0
	covers := func(namespace, shard string, change *apitypes.TableChangeResponse) bool {
		return isCoveredByApply(databaseType, running, members, namespace, shard, change.TableName, change.DDL)
	}
	mark := func(change *apitypes.TableChangeResponse) {
		change.BeingAppliedBy = applyID
		change.Notes = withoutInvalidIndexRebuildNotes(change.Notes)
		marked++
	}
	for _, sc := range changes {
		if sc == nil {
			continue
		}
		for _, change := range sc.TableChanges {
			if change == nil || !change.HasStatement() {
				continue
			}
			namespace := cmp.Or(change.Namespace, sc.Namespace)
			shardNames := plannedShardsOf(databaseType, shards, namespace, change)
			if len(shardNames) == 0 {
				if covers(namespace, "", change) {
					mark(change)
				}
				continue
			}
			if !slices.ContainsFunc(shardNames, func(shard string) bool { return !covers(namespace, shard, change) }) {
				mark(change)
			}
		}
	}
	for _, sp := range shards {
		if sp == nil {
			continue
		}
		for _, change := range sp.Changes {
			if change == nil || !change.HasStatement() {
				continue
			}
			if covers(cmp.Or(change.Namespace, sp.Namespace), sp.Shard, change) {
				mark(change)
			}
		}
	}
	return marked
}

// plannedShardsOf names the shards of the plan that run change, the same
// statement on the same table in the same namespace, in plan order. It is empty
// for a change of an unsharded plan.
func plannedShardsOf(databaseType string, shards []*apitypes.ShardPlanResponse, namespace string, change *apitypes.TableChangeResponse) []string {
	var names []string
	for _, sp := range shards {
		if sp == nil {
			continue
		}
		for _, planned := range sp.Changes {
			if planned == nil || !planned.HasStatement() || planned.TableName != change.TableName || cmp.Or(planned.Namespace, sp.Namespace) != namespace {
				continue
			}
			if statementsMatch(databaseType, planned.DDL, change.DDL) {
				names = append(names, sp.Shard)
				break
			}
		}
	}
	return names
}

// isCoveredByApply reports whether the running apply's statements include this
// namespace's change to this table on this shard, on every one of members. With
// no members nothing is covered.
func isCoveredByApply(databaseType string, running []coveredChange, members []string, namespace, shard, table, statement string) bool {
	if len(members) == 0 {
		return false
	}
	for _, member := range members {
		if !slices.ContainsFunc(running, func(c coveredChange) bool {
			return c.member == member && c.namespace == namespace && c.shard == shard && c.table == table && statementsMatch(databaseType, c.ddl, statement)
		}) {
			return false
		}
	}
	return true
}

// statementsMatch reports whether two statements are the same change, read the
// way the PR comment groups targets: canonicalized by the dialect's parser, so
// formatting never makes one change read as two. A statement the parser cannot
// read matches only an identical one, so an unreadable statement is never
// reported as covered.
func statementsMatch(databaseType, a, b string) bool {
	if a == "" || b == "" {
		return false
	}
	return sameUnsafeStatement(databaseType, a, b)
}

// withoutInvalidIndexRebuildNotes returns notes without the invalid-index
// rebuild note, and nil when nothing else is left.
func withoutInvalidIndexRebuildNotes(notes []string) []string {
	var kept []string
	for _, note := range notes {
		if !engine.IsInvalidIndexRebuildNote(note) {
			kept = append(kept, note)
		}
	}
	return kept
}
