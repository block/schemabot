package api

import (
	"context"
	"fmt"
	"slices"
	"strings"

	grpccodes "google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/engine"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/routing"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
)

func (req PlanRequest) withHiddenTableDrops() (PlanRequest, error) {
	if len(req.DropHiddenTables) == 0 {
		return req, nil
	}
	if req.Type != storage.DatabaseTypeMySQL {
		return req, hiddenTableDropRefusal("--drop-hidden-tables is supported only on MySQL")
	}
	names, err := engine.NormalizeHiddenTableDrops(req.DropHiddenTables)
	if err != nil {
		return req, &engine.PlanRefusedError{Err: err}
	}
	req.DropHiddenTables = names
	req.DropTables = slices.Clone(req.DropTables)
	for _, name := range names {
		if !slices.Contains(req.DropTables, name) {
			req.DropTables = append(req.DropTables, name)
		}
	}
	return req, nil
}

func hiddenTableDropRefusal(format string, args ...any) error {
	return &engine.PlanRefusedError{Err: engine.OperatorErrorf(nil, format, args...)}
}

func planWithHiddenDropSupport(ctx context.Context, client tern.Client, req *ternv1.PlanRequest, names []string) (*ternv1.PlanResponse, error) {
	if len(names) == 0 {
		return client.Plan(ctx, req)
	}
	// The control plane owns the one-time intent. Using PlanDiff avoids a
	// second, independently stored plan ID that only knows the effective list.
	diff, err := client.PlanDiff(ctx, req)
	if grpcstatus.Code(err) == grpccodes.Unimplemented {
		return nil, hiddenTableDropRefusal("planner for target %q cannot verify --drop-hidden-tables", req.GetTarget())
	}
	if err != nil {
		return nil, err
	}
	if diff == nil || len(diff.GetErrors()) > 0 {
		return nil, hiddenTableDropRefusal("planner for target %q could not verify --drop-hidden-tables", req.GetTarget())
	}
	return planResponseForDiff(diff), nil
}

func hiddenTableDropReport(names []string, diffs []DeploymentPlanDiff, shards []string) ([]apitypes.HiddenTableDrop, error) {
	var report []apitypes.HiddenTableDrop
	for _, name := range names {
		drop := apitypes.HiddenTableDrop{Table: name}
		namespaces := make(map[string]bool)
		for _, diff := range diffs {
			member := diff.Deployment
			if diff.Target != "" && diff.Target != diff.Deployment {
				member = routing.ExecutionTarget{Deployment: diff.Deployment, Target: diff.Target}.MemberID()
			}
			if err := addHiddenTableDrop(&drop, namespaces, diff, member, shards); err != nil {
				return nil, err
			}
		}
		slices.Sort(drop.Matches)
		slices.Sort(drop.Absent)
		namespaceNames := make([]string, 0, len(namespaces))
		for namespace := range namespaces {
			namespaceNames = append(namespaceNames, namespace)
		}
		slices.Sort(namespaceNames)
		if len(namespaceNames) > 1 {
			return nil, hiddenTableDropRefusal("--drop-hidden-tables name %q matches multiple namespaces: %s", name, quotedTableList(namespaceNames))
		}
		if len(namespaceNames) == 1 {
			drop.Namespace = namespaceNames[0]
		}
		report = append(report, drop)
	}
	return report, nil
}

func addHiddenTableDrop(drop *apitypes.HiddenTableDrop, namespaces map[string]bool, diff DeploymentPlanDiff, member string, shards []string) error {
	if detail, ok := authoredPlanFailureText(diff.Err); ok {
		return hiddenTableDropRefusal("planner for target %q refused --drop-hidden-tables: %s", member, detail)
	}
	if diff.Engine != ternv1.Engine_ENGINE_SPIRIT || diff.Err != nil {
		return hiddenTableDropRefusal("planner for target %q could not verify --drop-hidden-tables", member)
	}
	locations := hiddenTableDropLocations(diff, drop.Table)
	unmatched := slices.Contains(diff.UnmatchedDropTables, drop.Table)
	// A matching DROP or an explicit unmatched entry is positive evidence.
	// Older planners ignore the list and return neither for a hidden table.
	if unmatched == (len(locations) > 0) {
		return hiddenTableDropRefusal("planner for target %q did not verify --drop-hidden-tables entry %q", member, drop.Table)
	}
	if len(diff.Shards) == 0 {
		if unmatched {
			drop.Absent = append(drop.Absent, member)
			return nil
		}
		drop.Matches = append(drop.Matches, member)
		for namespace := range locations[""] {
			namespaces[namespace] = true
		}
		return nil
	}

	var visited []string
	for _, shard := range diff.Shards {
		name := shard.GetShard()
		if slices.Contains(visited, name) || (len(shards) > 0 && !slices.Contains(shards, name)) {
			continue
		}
		visited = append(visited, name)
		location := member + "/" + name
		if len(locations[name]) == 0 {
			drop.Absent = append(drop.Absent, location)
			continue
		}
		drop.Matches = append(drop.Matches, location)
		for namespace := range locations[name] {
			namespaces[namespace] = true
		}
	}
	return nil
}

func hiddenTableDropLocations(diff DeploymentPlanDiff, table string) map[string]map[string]bool {
	locations := make(map[string]map[string]bool)
	add := func(shard, namespace string, changes []*ternv1.TableChange) {
		for _, change := range changes {
			if change.GetTableName() != table || change.GetChangeType() != ternv1.ChangeType_CHANGE_TYPE_DROP {
				continue
			}
			if locations[shard] == nil {
				locations[shard] = make(map[string]bool)
			}
			resolvedNamespace := change.GetNamespace()
			if resolvedNamespace == "" {
				resolvedNamespace = namespace
			}
			if resolvedNamespace == "" {
				resolvedNamespace = "default"
			}
			locations[shard][resolvedNamespace] = true
		}
	}
	if len(diff.Shards) > 0 {
		for _, shard := range diff.Shards {
			add(shard.GetShard(), shard.GetNamespace(), shard.GetChanges())
		}
		return locations
	}
	for _, change := range diff.Changes {
		add("", change.GetNamespace(), change.GetTableChanges())
	}
	return locations
}

func validateHiddenDropApply(plan *storage.Plan, members []applyMember, allowUnsafe bool) error {
	names := plan.HiddenTableDrops()
	if len(names) == 0 {
		return nil
	}
	if !allowUnsafe {
		return &unsafeOptInRequiredError{PlanID: plan.PlanIdentifier, Reason: "--drop-hidden-tables requires --allow-unsafe"}
	}
	matches := make(map[string]string, len(names))
	for _, member := range members {
		if !slices.Equal(names, member.Plan.HiddenTableDrops()) {
			return &blockedPlanError{cause: fmt.Errorf("target %q has no reviewed --drop-hidden-tables plan", member.MemberID())}
		}
		if err := collectStoredHiddenDrops(member.Plan, names, matches); err != nil {
			return err
		}
	}
	var unmatched []string
	for _, name := range names {
		if _, ok := matches[name]; !ok {
			unmatched = append(unmatched, name)
		}
	}
	if len(unmatched) != 0 {
		return &blockedPlanError{cause: fmt.Errorf("--drop-hidden-tables entries absent across the selected scope: %s", quotedTableList(unmatched))}
	}
	return nil
}

func collectStoredHiddenDrops(plan *storage.Plan, names []string, matches map[string]string) error {
	for _, change := range plan.FlatDDLChanges() {
		if !isRequestedHiddenDrop(names, change) {
			continue
		}
		if namespace, exists := matches[change.Table]; exists && namespace != change.Namespace {
			return &blockedPlanError{cause: fmt.Errorf("--drop-hidden-tables name %q matches namespaces %q and %q", change.Table, namespace, change.Namespace)}
		}
		matches[change.Table] = change.Namespace
	}
	return nil
}

func (req ApplyRequest) prepareHiddenDropCheckClaim(apply *storage.Apply, plan *storage.Plan, groups []*storage.ApplyOperationWithTasks, opts *storage.ApplyOptions) error {
	if !opts.HiddenTableCleanup || req.ExpectedLockOwner == "" {
		return nil
	}
	if !hiddenDropIncludesSchemaWork(groups, plan.HiddenTableDrops(), req.RepositoryDropTables) {
		return nil
	}
	if plan.HeadSHA == "" {
		return &blockedPlanError{cause: fmt.Errorf("hidden-table apply with schema changes requires a PR head")}
	}
	opts.HiddenTableCleanupOwnsCheck = true
	apply.CheckClaimHeadSHA = plan.HeadSHA
	return nil
}

// hiddenDropIncludesSchemaWork examines the operations actually being queued,
// including work on a member whose plan differs from the primary's.
func hiddenDropIncludesSchemaWork(groups []*storage.ApplyOperationWithTasks, cleanup, configured []string) bool {
	cleanupOnly := slices.DeleteFunc(slices.Clone(cleanup), func(name string) bool {
		return slices.Contains(configured, name)
	})
	for _, group := range groups {
		if group.Operation.OperationKind == storage.ApplyOperationKindGroupFinalizer {
			return true
		}
		for _, task := range group.Tasks {
			if task.DDLAction != "drop" || !slices.Contains(cleanupOnly, task.TableName) {
				return true
			}
		}
	}
	return false
}

func isRequestedHiddenDrop(names []string, change storage.TableChange) bool {
	return strings.EqualFold(change.Operation, "drop") && slices.Contains(names, change.Table)
}

// On a mirrored rollout, only differences caused by the explicit cleanup
// list may vary between members. The declarative plan still has to agree.
func refuseHiddenDropDeclarativeDrift(diffs []DeploymentPlanDiff, targets []routing.ExecutionTarget, names []string) error {
	rollup, err := RollupDeploymentDiffs(diffs, targets, PlanMirrored)
	if err != nil {
		return err
	}
	for _, member := range rollup.Entries {
		if member.Class != DeploymentDiverged {
			continue
		}
		diff := member.Diff
		cleanup := func(item tern.ChangeSetDiffItem) bool {
			return strings.EqualFold(item.Operation, "drop") && slices.Contains(names, item.Table)
		}
		diff.MissingFromCandidate = slices.DeleteFunc(slices.Clone(diff.MissingFromCandidate), cleanup)
		diff.UnexpectedInCandidate = slices.DeleteFunc(slices.Clone(diff.UnexpectedInCandidate), cleanup)
		if !diff.Empty() {
			target := routing.ExecutionTarget{Deployment: member.Deployment, Target: member.Target}
			return hiddenTableDropRefusal("target %q has declarative schema drift. Reconcile it before using --drop-hidden-tables across the rollout", target.MemberID())
		}
	}
	return nil
}

// A plan for one member may only run through its original scope. In
// particular, a rollout plan cannot silently shrink to a single member.
func (s *Service) validateHiddenDropApplyScope(ctx context.Context, plan *storage.Plan, req ApplyRequest, targets []routing.ExecutionTarget, narrowedTo string) error {
	refusal := func(message string) error {
		return &blockedPlanError{cause: engine.OperatorErrorf(nil, "%s", message)}
	}
	if len(targets) == 0 || plan.PrimaryPlanIdentifier != "" || plan.NarrowedTo != narrowedTo {
		return refusal("--drop-hidden-tables requires a plan covering exactly the selected targets. Plan again before applying.")
	}
	if plan.SchemaPath != "" && (req.ExpectedLockOwner == "" || req.ExpectedPendingPlanID == "") {
		return refusal("Apply this pull request's hidden-table drop plan from the pull request.")
	}
	if len(targets) == 1 && narrowedTo == "" {
		members, err := s.MemberPlansForReviewRound(ctx, plan, req.Environment)
		if err != nil {
			return err
		}
		if len(members) > 0 {
			return refusal("The rollout's targets changed after --drop-hidden-tables was planned. Plan again before applying.")
		}
	}
	return nil
}

// Explicit requests have their own scope report. Avoid also rendering those
// absences as if they came from the repository's drop_tables configuration.
func withoutHiddenDropNames(unmatched, names []string) []string {
	if len(names) == 0 {
		return unmatched
	}
	return slices.DeleteFunc(slices.Clone(unmatched), func(name string) bool {
		return slices.Contains(names, name)
	})
}
