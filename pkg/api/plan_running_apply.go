package api

import (
	"context"
	"slices"

	"google.golang.org/protobuf/proto"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/engine"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
)

// runningApplyListLimit bounds the read of the applies holding a database. An
// apply is refused while another holds the database, so a handful of rows is
// every holder there can be.
const runningApplyListLimit = 20

// AnnotatePlanRunningApply sets resp.RunningApply, so the PR plan comment the
// webhook builds from resp tells the same story as the plan the API returns.
// A plan that names a running apply carries no invalid-index rebuild notes: an
// index that apply is still building reads as invalid.
func (s *Service) AnnotatePlanRunningApply(ctx context.Context, req PlanRequest, resp *apitypes.PlanResponse) {
	resp.RunningApply = s.planRunningApply(ctx, req, resp)
	if resp.RunningApply != nil {
		dropInvalidIndexRebuildNotes(resp)
	}
}

// planRunningApply names the apply that holds the database a plan was made
// for. The holder is read with the lookup the status list uses for active
// applies: a plan narrowed to one rollout member asks about that member's
// deployment, and a plan of the whole rollout about the database and
// environment, as the apply's own preflight does.
//
// It only informs: apply creation reads the active applies again under the
// target lock and is the one that refuses (storage.ErrActiveApplyExists). A
// read that fails therefore leaves the plan without the notice rather than
// failing it, and says so in the log.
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
	return &apitypes.RunningApplyResponse{
		ApplyID:     holder.ApplyIdentifier,
		State:       holder.State,
		Repository:  holder.Repository,
		PullRequest: holder.PullRequest,
	}
}

// dropInvalidIndexRebuildNotes removes the invalid-index rebuild note from
// every change of the plan: its namespace changes, its per-shard changes, and
// those of each rollout group.
func dropInvalidIndexRebuildNotes(resp *apitypes.PlanResponse) {
	var tables []*apitypes.TableChangeResponse
	collect := func(changes []*apitypes.SchemaChangeResponse, shards []*apitypes.ShardPlanResponse) {
		for _, sc := range changes {
			if sc != nil {
				tables = append(tables, sc.TableChanges...)
			}
		}
		for _, sp := range shards {
			if sp != nil {
				tables = append(tables, sp.Changes...)
			}
		}
	}
	collect(resp.Changes, resp.Shards)
	if resp.Rollout != nil {
		for _, group := range resp.Rollout.Groups {
			if group != nil {
				collect(group.Changes, group.Shards)
			}
		}
	}
	for _, table := range tables {
		if table != nil {
			table.Notes = withoutInvalidIndexRebuildNotes(table.Notes)
		}
	}
}

// WithoutInvalidIndexRebuildNotes returns the rollup with the invalid-index
// rebuild note removed from every member's change set, so a comment that draws
// the other deployments' plans from it names no note the primary's plan was
// cleared of (see AnnotatePlanRunningApply). The change sets are copies: the
// messages the rollup was built from, among them the primary plan's, keep
// their notes.
func (r PlanRollup) WithoutInvalidIndexRebuildNotes() PlanRollup {
	entries := slices.Clone(r.Entries)
	for i := range entries {
		entries[i].ChangeSet = changeSetWithoutInvalidIndexRebuildNotes(entries[i].ChangeSet)
	}
	r.Entries = entries
	return r
}

func changeSetWithoutInvalidIndexRebuildNotes(cs tern.ChangeSet) tern.ChangeSet {
	var out tern.ChangeSet
	for _, sc := range cs.Changes {
		if sc == nil {
			out.Changes = append(out.Changes, sc)
			continue
		}
		clone := proto.Clone(sc).(*ternv1.SchemaChange)
		dropInvalidIndexRebuildNotesFromProto(clone.GetTableChanges())
		out.Changes = append(out.Changes, clone)
	}
	for _, sp := range cs.Shards {
		if sp == nil {
			out.Shards = append(out.Shards, sp)
			continue
		}
		clone := proto.Clone(sp).(*ternv1.ShardPlan)
		dropInvalidIndexRebuildNotesFromProto(clone.GetChanges())
		out.Shards = append(out.Shards, clone)
	}
	return out
}

func dropInvalidIndexRebuildNotesFromProto(changes []*ternv1.TableChange) {
	for _, tc := range changes {
		if tc != nil {
			tc.Notes = withoutInvalidIndexRebuildNotes(tc.Notes)
		}
	}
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
