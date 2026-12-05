package api

import (
	"cmp"
	"context"
	"fmt"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/engine"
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
// plan it was created from, which the control plane keeps whichever data plane
// runs the apply.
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

	covered, err := s.runningApplyChanges(ctx, holder)
	if err != nil {
		s.logger.Warn("plan response names the running apply but marks no statement as being applied by it: its stored plan could not be read",
			append(holder.LogAttrs(), "plan_id", resp.PlanID, "error", err)...)
	} else {
		marked := markChangesBeingApplied(req.Type, covered, holder.ApplyIdentifier, resp.Changes, resp.Shards)
		if rollout := resp.Rollout; rollout != nil {
			for _, group := range rollout.Groups {
				if group != nil {
					marked += markChangesBeingApplied(req.Type, covered, holder.ApplyIdentifier, group.Changes, group.Shards)
				}
			}
		}
		s.logger.Info("plan response marks the statements the running apply is already making",
			append(holder.LogAttrs(), "plan_id", resp.PlanID, "marked_statements", marked)...)
	}
	return &apitypes.RunningApplyResponse{ApplyID: holder.ApplyIdentifier, State: holder.State}
}

// runningApplyChanges returns the statements the apply was created to run,
// from the plan it names: each namespace's table changes and, for a sharded
// plan, each shard's own.
func (s *Service) runningApplyChanges(ctx context.Context, apply *storage.Apply) ([]storage.TableChange, error) {
	if apply.PlanID == 0 {
		return nil, fmt.Errorf("apply %s names no plan", apply.ApplyIdentifier)
	}
	plan, err := s.storage.Plans().GetByID(ctx, apply.PlanID)
	if err != nil {
		return nil, fmt.Errorf("load the plan of apply %s: %w", apply.ApplyIdentifier, err)
	}
	if plan == nil {
		return nil, fmt.Errorf("the plan of apply %s is no longer stored", apply.ApplyIdentifier)
	}
	changes := plan.FlatDDLChanges()
	for _, shard := range plan.Shards {
		for _, change := range shard.Changes {
			change.Namespace = cmp.Or(change.Namespace, shard.Namespace)
			changes = append(changes, change)
		}
	}
	return changes, nil
}

// markChangesBeingApplied sets BeingAppliedBy to applyID on every planned
// statement that the running apply's statements already include, and returns
// how many it marked. A statement is covered only when it is the same
// namespace's change to the same table with the same statement
// (statementsMatch): a different statement on a table the apply changes, the
// same statement on another table, or a statement with no text is never
// covered.
//
// A covered statement also loses its invalid-index rebuild note: the note says
// the apply it belongs to drops and rebuilds the invalid copy, but the running
// apply, not an apply of this plan, owns that rebuild, so the note would
// contradict the mark. An uncovered statement keeps it.
func markChangesBeingApplied(databaseType string, running []storage.TableChange, applyID string, changes []*apitypes.SchemaChangeResponse, shards []*apitypes.ShardPlanResponse) int {
	marked := 0
	mark := func(namespace string, change *apitypes.TableChangeResponse) {
		if change == nil || !change.HasStatement() {
			return
		}
		if !isCoveredByApply(databaseType, running, namespace, change.TableName, change.DDL) {
			return
		}
		change.BeingAppliedBy = applyID
		change.Notes = withoutInvalidIndexRebuildNotes(change.Notes)
		marked++
	}
	for _, sc := range changes {
		if sc == nil {
			continue
		}
		for _, change := range sc.TableChanges {
			if change != nil {
				mark(cmp.Or(change.Namespace, sc.Namespace), change)
			}
		}
	}
	for _, sp := range shards {
		if sp == nil {
			continue
		}
		for _, change := range sp.Changes {
			if change != nil {
				mark(cmp.Or(change.Namespace, sp.Namespace), change)
			}
		}
	}
	return marked
}

// isCoveredByApply reports whether the running apply's statements include this
// namespace's change to this table.
func isCoveredByApply(databaseType string, running []storage.TableChange, namespace, table, statement string) bool {
	for _, change := range running {
		if change.Namespace == namespace && change.Table == table && statementsMatch(databaseType, change.DDL, statement) {
			return true
		}
	}
	return false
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
