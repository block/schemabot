package api

import (
	"fmt"
	"slices"
	"strings"

	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/routing"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/ui"
)

// ShardNarrowingError refuses a plan narrowed to some of its shards that an
// apply could not run on those shards alone. It is the request's answer, the
// same on every retry until the request or the target changes.
type ShardNarrowingError struct {
	Reason string
}

func (e *ShardNarrowingError) Error() string { return e.Reason }

// AuthoredText reports the refusal as SchemaBot wrote it: it names the shards
// and the namespaces in code spans, and quotes nothing from the repository.
func (e *ShardNarrowingError) AuthoredText() (string, bool) { return e.Reason, false }

// refuseShardNarrowingOfRollout refuses, before anything is planned, a shard
// narrowing the rollout's shape leaves no meaning for. A narrowing names
// shards of one target, so an environment of several rollout members has no
// one target for it to name, and a plan already narrowed to one member would
// narrow along two axes at once, which no engine runs.
func refuseShardNarrowingOfRollout(req PlanRequest, targets []routing.ExecutionTarget, narrowedTo string) error {
	if len(req.Shards) == 0 {
		return nil
	}
	if narrowedTo != "" {
		return &ShardNarrowingError{Reason: fmt.Sprintf(
			"A plan narrowed to target %s cannot also be narrowed to shards. Narrow it to one or the other.", ui.CodeSpan(narrowedTo))}
	}
	if len(targets) > 1 {
		return &ShardNarrowingError{Reason: fmt.Sprintf(
			"Database %s has %d targets in %s, so a plan of it cannot be narrowed to shards. Shards can be named only for a database with one target.",
			ui.CodeSpan(req.Database), len(targets), ui.CodeSpan(req.Environment))}
	}
	return nil
}

// refuseUnrunnableShardNarrowing refuses a plan narrowed to shards that the
// engine that planned it could not apply to those shards alone. The engine
// must say it applies a plan to some shards first, since an engine or a data
// plane that does not would run the apply on every shard. The plan itself is
// then held to refuseShardNarrowingOfPlan.
func refuseUnrunnableShardNarrowing(req PlanRequest, resp *ternv1.PlanResponse, plan *storage.Plan) error {
	shards := storage.NormalizeShardNarrowing(req.Shards)
	if len(shards) == 0 {
		return nil
	}
	if !resp.GetAppliesShardSubsets() {
		return &ShardNarrowingError{Reason: fmt.Sprintf(
			"The engine that plans %s in %s applies a schema change to every shard together, so the plan cannot be narrowed to %s.",
			ui.CodeSpan(req.Database), ui.CodeSpan(req.Environment), ui.ShardList(shards))}
	}
	return refuseShardNarrowingOfPlan(plan, shards)
}

// refuseShardNarrowingOfPlan refuses a narrowing an apply of the plan could
// not run on the named shards alone. The plan must be one an apply fans out
// per shard, since only then does an apply have a shard to leave out. Every
// named shard must be one the plan changes, and at least one changing shard
// must be left out, since a narrowing to all of them holds back the namespace
// finalizer for no shard. Plan creation and apply creation both ask it, so a
// plan row stored before its plan was refused is never applied.
func refuseShardNarrowingOfPlan(plan *storage.Plan, shards []string) error {
	shards = storage.NormalizeShardNarrowing(shards)
	if len(shards) == 0 {
		return nil
	}
	if operationShapeOf(plan, applyTaskChanges(plan)) != operationShapeSharded {
		return &ShardNarrowingError{Reason: fmt.Sprintf(
			"This plan of %s changes a namespace that is not split into shards, so it cannot be narrowed to %s.",
			ui.CodeSpan(plan.Database), ui.ShardList(shards))}
	}
	unchanged, namesEvery := storage.ShardsOutsideChanges(plan.Shards, shards)
	if len(unchanged) > 0 {
		return &ShardNarrowingError{Reason: fmt.Sprintf(
			"This plan of %s does not change %s. Name only shards the plan changes.",
			ui.CodeSpan(plan.Database), ui.ShardList(unchanged))}
	}
	if namesEvery {
		return &ShardNarrowingError{Reason: fmt.Sprintf(
			"This plan of %s changes only %s, so narrowing it to them leaves no shard for later. Plan it without naming shards.",
			ui.CodeSpan(plan.Database), ui.ShardList(shards))}
	}
	return nil
}

// refuseUnrunnablePlanShardNarrowing runs refuseUnrunnableShardNarrowing on
// the plan row the response would be stored as, so the shape it judges is the
// one apply creation later builds operations from.
func refuseUnrunnablePlanShardNarrowing(req PlanRequest, resp *ternv1.PlanResponse, route storedPlanRoute) error {
	if len(req.Shards) == 0 {
		return nil
	}
	plan, err := planRow(req, resp.GetPlanId(), resp.GetChanges(), resp.GetShards(), route)
	if err != nil {
		return fmt.Errorf("build plan %s to check its shard narrowing: %w", resp.GetPlanId(), err)
	}
	return refuseUnrunnableShardNarrowing(req, resp, plan)
}

// refuseShardNarrowedApplyOfRollout holds apply creation to the rule the plan
// was held to: a plan narrowed to shards is applied to the one target it was
// planned for, and never also narrowed to a rollout member.
func refuseShardNarrowedApplyOfRollout(plan *storage.Plan, targets []routing.ExecutionTarget, narrowedTo string) error {
	if len(plan.NarrowedToShards) == 0 {
		return nil
	}
	if narrowedTo != "" || len(targets) != 1 {
		return &ShardNarrowingError{Reason: fmt.Sprintf(
			"Plan %s is narrowed to %s, so it can be applied only to the one target it was planned for, but this apply would run on %d targets. Plan it again.",
			ui.CodeSpan(plan.PlanIdentifier), ui.ShardList(plan.NarrowedToShards), len(targets))}
	}
	return nil
}

// refuseShardNarrowingOutsideShape refuses to build an apply narrowed to
// shards in any shape but the per-shard one, which is the only shape with a
// shard to leave out: built any other way, the apply would run on every shard.
func refuseShardNarrowingOutsideShape(plan *storage.Plan, shards []string, shape operationShape) error {
	if len(shards) == 0 || shape == operationShapeSharded {
		return nil
	}
	return &ShardNarrowingError{Reason: fmt.Sprintf(
		"Plan %s is narrowed to %s, but an apply of it would not run shard by shard, so it cannot run on those shards alone. Plan it again.",
		ui.CodeSpan(plan.PlanIdentifier), ui.ShardList(shards))}
}

// refuseHTTPApplyOfPullRequestShardNarrowing refuses an apply over HTTP of a
// pull request's plan narrowed to shards. An apply of some shards must block
// the pull request's check before it runs, since its success leaves the other
// shards without the change (MG-12), and the pull request comment is the path
// that stores that block. A plan with no pull request has no check to block.
func refuseHTTPApplyOfPullRequestShardNarrowing(plan *storage.Plan, req ApplyRequest) error {
	if !req.viaHTTP || len(plan.NarrowedToShards) == 0 || plan.Repository == "" || plan.PullRequest <= 0 {
		return nil
	}
	comment := fmt.Sprintf("schemabot apply -e %s --shard=%s", plan.Environment, strings.Join(plan.NarrowedToShards, ","))
	return &ShardNarrowingError{Reason: fmt.Sprintf(
		"Plan %s is narrowed to %s and belongs to pull request #%d in %s. Comment %s on the pull request instead, which keeps its check blocked until every shard has the change.",
		ui.CodeSpan(plan.PlanIdentifier), ui.ShardList(plan.NarrowedToShards), plan.PullRequest, ui.CodeSpan(plan.Repository), ui.CodeSpan(comment))}
}

// refuseShardNarrowedRollback refuses a rollback of an apply narrowed to some
// shards. A rollback plans the schema the apply replaced against every shard,
// so it would also run on the shards the apply never changed.
func refuseShardNarrowedRollback(apply *storage.Apply) error {
	shards := apply.GetOptions().NarrowedToShards
	if len(shards) == 0 {
		return nil
	}
	return controlConflictf("Apply %s changed only %s, so it cannot be rolled back. Undo the change in the schema files, then plan and apply it without naming shards, which changes only the shards this apply changed.",
		ui.CodeSpan(apply.ApplyIdentifier), ui.ShardList(shards))
}

// shardsNamed keeps, in each namespace, only the changing shards a narrowing
// names, and drops a namespace left with none.
func shardsNamed(shardsByNamespace map[string][]storage.ShardPlan, names []string) map[string][]storage.ShardPlan {
	named := make(map[string][]storage.ShardPlan, len(shardsByNamespace))
	for namespace, shards := range shardsByNamespace {
		for _, shard := range shards {
			if slices.Contains(names, shard.Shard) {
				named[namespace] = append(named[namespace], shard)
			}
		}
	}
	return named
}

// shardsNarrowingConflicts reports whether a plan row already stored under a
// plan's identifier records a different shard narrowing from the plan's own,
// so the row is not this plan.
func shardsNarrowingConflicts(stored, planned []string) bool {
	return !slices.Equal(storage.NormalizeShardNarrowing(stored), storage.NormalizeShardNarrowing(planned))
}
