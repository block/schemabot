package api

import (
	"cmp"
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/ddl"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/storage"
)

// rollbackRestores is what a rollback puts back from quarantine instead of
// creating empty: the tables the rolled-back apply dropped whose every copy is
// still quarantined, keyed by namespace.
type rollbackRestores map[string][]storage.PlanRestore

// tableNames is the restored tables' names, which the rollback withholds from
// its plan as ignore_tables withholds a table, one per name.
func (r rollbackRestores) tableNames() []string {
	var names []string
	for _, tables := range r {
		for _, table := range tables {
			names = append(names, table.Table)
		}
	}
	slices.Sort(names)
	return slices.Compact(names)
}

// keys is the set of restored tables within their namespaces.
func (r rollbackRestores) keys() map[rollbackTableKey]bool {
	keys := make(map[rollbackTableKey]bool)
	for ns, tables := range r {
		for _, table := range tables {
			keys[rollbackTableKey{namespace: ns, table: table.Table}] = true
		}
	}
	return keys
}

// rollbackRestoreEntry is one restored table with its namespace.
type rollbackRestoreEntry struct {
	namespace string
	storage.PlanRestore
}

// entries lists the restored tables ordered by namespace and table, so a plan
// and the apply of it name and restore them in the same order.
func (r rollbackRestores) entries() []rollbackRestoreEntry {
	var out []rollbackRestoreEntry
	for ns, tables := range r {
		for _, table := range tables {
			out = append(out, rollbackRestoreEntry{namespace: ns, PlanRestore: table})
		}
	}
	slices.SortFunc(out, func(a, b rollbackRestoreEntry) int {
		return cmp.Or(strings.Compare(a.namespace, b.namespace), strings.Compare(a.Table, b.Table))
	})
	return out
}

// response lists the restored tables for the API.
func (r rollbackRestores) response() []*apitypes.RollbackRestore {
	var out []*apitypes.RollbackRestore
	for _, entry := range r.entries() {
		out = append(out, entry.response())
	}
	return out
}

func (e rollbackRestoreEntry) response() *apitypes.RollbackRestore {
	return &apitypes.RollbackRestore{
		Namespace:      e.namespace,
		Table:          e.Table,
		DropID:         e.DropID,
		EstimatedRows:  e.EstimatedRows,
		EstimatedBytes: e.EstimatedBytes,
		ExpiresAt:      e.ExpiresAt,
	}
}

func (e rollbackRestoreEntry) label() string { return e.namespace + "." + e.Table }

// rollbackRestoresFor returns the tables a rollback planned with drops
// restores from quarantine: none when it plans every drop as a CREATE.
func (s *Service) rollbackRestoresFor(ctx context.Context, drops rollbackDrops, apply *storage.Apply, source *storage.Plan, full rollbackPlannedChanges) (rollbackRestores, error) {
	if drops != rollbackRestoresDrops {
		s.logger.Debug("rollback plans every dropped table as a create; restores are not offered on this path", apply.LogAttrs()...)
		return nil, nil
	}
	restores, err := s.quarantinedDropsToRestore(ctx, apply, source, full)
	if err != nil {
		return nil, fmt.Errorf("find the tables a rollback of apply %s restores from quarantine: %w", apply.ApplyIdentifier, err)
	}
	return restores, nil
}

// quarantinedDropsToRestore finds the tables a rollback restores from
// quarantine: those the full rollback plan creates that the source apply
// dropped, and whose every copy SchemaBot's records still hold quarantined.
// The records decide, so the plan states what an apply of it will try; the
// apply checks every target again before it renames anything. A dropped table
// whose copy is gone, or that was dropped with no copy kept, stays a CREATE
// TABLE and comes back empty.
func (s *Service) quarantinedDropsToRestore(ctx context.Context, apply *storage.Apply, source *storage.Plan, full rollbackPlannedChanges) (rollbackRestores, error) {
	recreated := rollbackRecreatedDrops(full, source)
	if len(recreated) == 0 {
		return nil, nil
	}
	drops, err := s.storage.PendingDrops().ListByApply(ctx, apply.ID)
	if err != nil {
		return nil, fmt.Errorf("list the pending drops of apply %s: %w", apply.ApplyIdentifier, err)
	}
	restores := rollbackRestores{}
	for _, drop := range drops {
		key := rollbackTableKey{namespace: drop.SchemaName, table: drop.TableName}
		dropped, ok := recreated[key]
		if !ok {
			s.logger.Debug("rollback plan does not create the table of this pending drop, so it has nothing to restore",
				append(apply.LogAttrs(), "drop_id", drop.DropIdentifier, "namespace", key.namespace, "table", key.table)...)
			continue
		}
		targets, err := s.storage.PendingDrops().ListTargets(ctx, drop.ID)
		if err != nil {
			return nil, fmt.Errorf("list the copies of pending drop %s (%s.%s): %w", drop.DropIdentifier, key.namespace, key.table, err)
		}
		if reason := unrestorableCopiesReason(targets); reason != "" {
			s.logger.Info("rollback plan creates a dropped table empty because its copy cannot be restored",
				append(apply.LogAttrs(), "drop_id", drop.DropIdentifier, "namespace", key.namespace, "table", key.table, "reason", reason)...)
			continue
		}
		restores[key.namespace] = append(restores[key.namespace], storage.PlanRestore{
			Table:          key.table,
			DropID:         drop.DropIdentifier,
			SourceApply:    apply.ApplyIdentifier,
			EstimatedRows:  dropped.EstimatedRows,
			EstimatedBytes: dropped.EstimatedBytes,
			ExpiresAt:      earliestCopyExpiry(targets),
		})
	}
	if len(restores) == 0 {
		return nil, nil
	}
	return restores, nil
}

// rollbackRecreatedDrops is the source plan's DROP TABLE changes for the
// tables the full rollback plan creates, keyed by table.
func rollbackRecreatedDrops(full rollbackPlannedChanges, source *storage.Plan) map[rollbackTableKey]storage.TableChange {
	created := rollbackCreatedTables(full)
	recreated := make(map[rollbackTableKey]storage.TableChange)
	for _, tc := range source.FlatDDLChanges() {
		key := rollbackTableKey{namespace: tc.Namespace, table: tc.Table}
		if tc.Operation == ddl.StatementTypeToOp(ddl.StatementDropTable) && created[key] {
			recreated[key] = tc
		}
	}
	return recreated
}

// rollbackCreatedTables is the set of tables a rollback plan creates, across
// its namespace changes and its per-shard plans.
func rollbackCreatedTables(resp rollbackPlannedChanges) map[rollbackTableKey]bool {
	created := make(map[rollbackTableKey]bool)
	for _, change := range resp.GetChanges() {
		addCreatedTables(created, change.GetNamespace(), change.GetTableChanges())
	}
	for _, shard := range resp.GetShards() {
		addCreatedTables(created, shard.GetNamespace(), shard.GetChanges())
	}
	return created
}

// addCreatedTables adds the tables changes create to created. A change names
// its own namespace when it differs from the one it is listed under.
func addCreatedTables(created map[rollbackTableKey]bool, namespace string, changes []*ternv1.TableChange) {
	for _, tc := range changes {
		if tc.GetChangeType() != ternv1.ChangeType_CHANGE_TYPE_CREATE {
			continue
		}
		created[rollbackTableKey{namespace: cmp.Or(tc.GetNamespace(), namespace), table: tc.GetTableName()}] = true
	}
}

// unrestorableCopiesReason says why a drop's copies cannot be restored, or
// returns empty when every copy is quarantined. A restore renames every copy
// or none, so one copy in any other state keeps the whole table out.
func unrestorableCopiesReason(targets []*storage.PendingDropTarget) string {
	if len(targets) == 0 {
		return "no copy is recorded"
	}
	for _, target := range targets {
		if target.State == storage.PendingDropTargetQuarantined {
			continue
		}
		return fmt.Sprintf("the copy on %s/%s is %s", target.Deployment, target.Target, target.State)
	}
	return ""
}

// earliestCopyExpiry is the earliest time a copy is due to be dropped for
// good, or nil when a copy has no quarantine time or retention reported yet.
func earliestCopyExpiry(targets []*storage.PendingDropTarget) *time.Time {
	var earliest *time.Time
	for _, target := range targets {
		if target.QuarantinedAt == nil || target.RetentionSeconds <= 0 {
			return nil
		}
		expiry := target.QuarantinedAt.Add(time.Duration(target.RetentionSeconds) * time.Second).UTC()
		if earliest == nil || expiry.Before(*earliest) {
			earliest = &expiry
		}
	}
	return earliest
}

// restoreRollbackDrops renames back every table a rollback plan restores
// from quarantine, when the request restores them. Apply creation calls it
// after every other check has admitted the apply and before the apply is
// stored, so no apply of the rollback exists yet and the restore's refusal
// while an apply can still run holds unchanged. Each drop is found in the
// quarantines as the restore command finds it, and must still name the apply
// the rollback reverses. Any table not restored on every target refuses the
// apply: a rollback never creates empty a table it planned to restore. A
// copy an earlier restore already renamed back refuses it too, since the
// table may have changed since; planning the rollback again finishes it.
func (s *Service) restoreRollbackDrops(ctx context.Context, plan *storage.Plan, req ApplyRequest) error {
	entries := rollbackRestores(plan.Restores()).entries()
	if !req.restoresFromQuarantine || len(entries) == 0 {
		return nil
	}
	if err := refuseRestoresUnshownByCaller(plan, req); err != nil {
		return err
	}
	if err := s.refuseChangedRollbackPin(ctx, plan, req); err != nil {
		return err
	}
	for _, entry := range entries {
		if err := s.restoreRollbackDrop(ctx, plan, entry); err != nil {
			return err
		}
	}
	return nil
}

// rollbackRestoresMade lists the tables an admitted apply of plan restored
// from quarantine: every table the plan restores, since any table left
// unrestored refuses the apply.
func rollbackRestoresMade(plan *storage.Plan, req ApplyRequest) []*apitypes.RollbackRestore {
	if !req.restoresFromQuarantine {
		return nil
	}
	return rollbackRestores(plan.Restores()).response()
}

// isRestoreOnlyRollback reports whether an apply of plan only restores tables
// from quarantine, leaving nothing for an apply to run.
func isRestoreOnlyRollback(plan *storage.Plan, req ApplyRequest) bool {
	return req.restoresFromQuarantine && len(plan.Restores()) > 0 && !plan.HasWork()
}

// restoreOnlyRollback restores the tables of a rollback plan that has nothing
// else to run, and stores no apply. The lock the caller named must still be
// held, as it must for an apply.
func (s *Service) restoreOnlyRollback(ctx context.Context, plan *storage.Plan, req ApplyRequest) (*apitypes.ApplyResponse, error) {
	lock, err := s.storage.Locks().Get(ctx, plan.Database, plan.DatabaseType)
	if err != nil {
		return nil, fmt.Errorf("look up the lock on %s/%s before restoring the tables of rollback plan %s: %w", plan.Database, plan.DatabaseType, plan.PlanIdentifier, err)
	}
	if err := refuseNamedLockNotHeld(plan.Database, plan.DatabaseType, req.LockID, lock); err != nil {
		return nil, err
	}
	// The selector is checked against the plan as it is for an apply, so a
	// request naming another rollout member restores nothing.
	if _, _, err := s.applyTargets(plan, req); err != nil {
		return nil, err
	}
	if err := s.restoreRollbackDrops(ctx, plan, req); err != nil {
		return nil, err
	}
	restored := rollbackRestoresMade(plan, req)
	s.logger.Info("rollback restored its tables from quarantine and has nothing else to run, so no apply is stored",
		"plan_id", plan.PlanIdentifier, "database", plan.Database, "deployment", plan.Deployment, "environment", req.Environment,
		"repository", plan.Repository, "pull_request", plan.PullRequest, "restored", len(restored))
	return &apitypes.ApplyResponse{Accepted: true, Restored: restored}, nil
}

// refuseRestoresUnshownByCaller refuses an apply over HTTP of a plan that
// restores tables from quarantine when the caller does not say it showed the
// restores (apitypes.ApplyRequest.ShowsRestores). A client that predates
// restores would otherwise confirm renames it never showed. The webhook calls
// the service in process and plans no restores.
func refuseRestoresUnshownByCaller(plan *storage.Plan, req ApplyRequest) error {
	if !req.viaHTTP || req.ShowsRestores {
		return nil
	}
	return refuseRestore(apitypes.ErrCodeInvalidRequest, http.StatusBadRequest,
		"Rollback plan %s restores tables from quarantine, and this client does not show them, so nothing was restored. Upgrade the schemabot CLI and roll back again, or restore each table with 'schemabot pending-drops restore' first.",
		plan.PlanIdentifier)
}

// refuseChangedRollbackPin refuses a pinned PR rollback whose lock no longer
// pins it, before anything is restored. Storage checks the pin again in the
// transaction that stores the apply; this check keeps a confirm the lock has
// moved on from from renaming tables first.
func (s *Service) refuseChangedRollbackPin(ctx context.Context, plan *storage.Plan, req ApplyRequest) error {
	if req.ExpectedLockOwner == "" {
		return nil
	}
	lock, err := s.storage.Locks().Get(ctx, storage.CanonicalKey(plan.Database), storage.CanonicalKey(plan.DatabaseType))
	if err != nil {
		return fmt.Errorf("read the lock on %s to confirm it still pins rollback plan %s: %w", plan.Database, plan.PlanIdentifier, err)
	}
	if !lockPinsRollback(lock, req) {
		s.logger.Warn("rollback refused before restoring its tables: the database lock no longer pins the confirmed rollback plan",
			"plan_id", plan.PlanIdentifier, "database", plan.Database, "environment", plan.Environment,
			"expected_lock_owner", req.ExpectedLockOwner, "expected_pending_plan_id", req.ExpectedPendingPlanID)
		return fmt.Errorf("restore the tables of rollback plan %s: %w", plan.PlanIdentifier, storage.ErrLockIntentChanged)
	}
	return nil
}

// lockPinsRollback reports whether lock still pins the rollback a pinned
// request confirms.
func lockPinsRollback(lock *storage.Lock, req ApplyRequest) bool {
	return lock != nil && lock.Owner == req.ExpectedLockOwner && lock.PendingPlanID == req.ExpectedPendingPlanID
}

// restoreRollbackDrop restores one table of a rollback plan.
func (s *Service) restoreRollbackDrop(ctx context.Context, plan *storage.Plan, entry rollbackRestoreEntry) error {
	drop, err := s.findPendingDrop(ctx, plan.Environment, entry.DropID)
	if err != nil {
		return fmt.Errorf("find pending drop %s to restore %s for rollback plan %s: %w", entry.DropID, entry.label(), plan.PlanIdentifier, err)
	}
	if drop.refusal != nil {
		return drop.refusal
	}
	if drop.Apply.ApplyIdentifier != entry.SourceApply || drop.Database != storage.CanonicalKey(plan.Database) {
		s.logger.Error("rollback refused: the quarantined copy no longer belongs to the apply the rollback reverses",
			"plan_id", plan.PlanIdentifier, "database", plan.Database, "environment", plan.Environment, "drop_id", entry.DropID,
			"table", entry.label(), "source_apply_id", entry.SourceApply, "recorded_apply_id", drop.Apply.ApplyIdentifier, "recorded_database", drop.Database)
		return refuseRestore(apitypes.ErrCodePendingDropRefused, http.StatusConflict,
			"The quarantined copy %s of %s does not belong to apply %s, so the rollback did not start. Plan the rollback again.",
			entry.DropID, entry.label(), entry.SourceApply)
	}
	// The renames run to the end even when the caller hangs up, as the
	// restore command's do: a restore cut off part-way leaves some targets
	// holding their copy.
	resp, err := s.RestorePendingDrop(context.WithoutCancel(ctx), *drop)
	if err != nil {
		return fmt.Errorf("restore %s from pending drop %s for rollback plan %s: %w", entry.label(), entry.DropID, plan.PlanIdentifier, err)
	}
	if !resp.Complete {
		s.logger.Error("rollback refused: a quarantined copy was not restored on every target",
			"plan_id", plan.PlanIdentifier, "database", plan.Database, "environment", plan.Environment, "drop_id", entry.DropID,
			"table", entry.label(), "targets", restoreTargetOutcomes(resp))
		return refuseRestore(apitypes.ErrCodePendingDropRefused, http.StatusConflict,
			"SchemaBot could not restore %s from %s on every target, so the rollback did not start: %s. Run 'schemabot pending-drops -d %s -e %s' to see where each copy is, then confirm the rollback again.",
			entry.label(), entry.DropID, restoreTargetOutcomes(resp), plan.Database, plan.Environment)
	}
	if earlier := restoredBeforeThisRollback(resp); earlier != "" {
		// The rollback withholds the table from its DDL on the strength of
		// this restore. A rename an earlier restore made says nothing about
		// whether the table is still there: an apply since may have dropped
		// it again. Planning again reads the table as it is now.
		s.logger.Error("rollback refused: an earlier restore already renamed the quarantined copy back",
			"plan_id", plan.PlanIdentifier, "database", plan.Database, "environment", plan.Environment, "drop_id", entry.DropID,
			"table", entry.label(), "targets", earlier)
		return refuseRestore(apitypes.ErrCodePendingDropRefused, http.StatusConflict,
			"An earlier restore already brought %s back from %s, so this rollback plan no longer shows what the rollback would change, and the rollback did not start. Plan the rollback again.",
			entry.label(), entry.DropID)
	}
	s.logger.Info("rollback restored a dropped table from quarantine before storing its apply",
		"plan_id", plan.PlanIdentifier, "database", plan.Database, "environment", plan.Environment, "drop_id", entry.DropID, "table", entry.label())
	return nil
}

// restoreTargetOutcomes describes the targets a restore left a copy on.
// restoredBeforeThisRollback names the targets whose copy an earlier restore
// had already renamed back, or returns "" when this restore renamed every one.
func restoredBeforeThisRollback(resp *apitypes.PendingDropRestoreResponse) string {
	var targets []string
	for _, target := range resp.Targets {
		if target.Outcome == apitypes.PendingDropRestoreAlreadyRestored {
			targets = append(targets, target.Deployment+"/"+target.Target)
		}
	}
	return strings.Join(targets, ", ")
}

func restoreTargetOutcomes(resp *apitypes.PendingDropRestoreResponse) string {
	var outcomes []string
	for _, target := range resp.Targets {
		if len(target.NotRestored) == 0 && target.Reason == "" {
			continue
		}
		outcomes = append(outcomes, fmt.Sprintf("%s/%s: %s", target.Deployment, target.Target, cmp.Or(target.Reason, target.Outcome)))
	}
	return strings.Join(outcomes, "; ")
}

// rollbackWithheldTableNames is every table name a scoped rollback withholds:
// the tables the source apply did not change and the tables it restores.
func rollbackWithheldTableNames(leftAlone []*apitypes.RollbackLeftTable, restores rollbackRestores) []string {
	names := append(rollbackLeftTableNames(leftAlone), restores.tableNames()...)
	slices.Sort(names)
	return slices.Compact(names)
}

// rollbackWithheldDescription names the tables a scoped rollback withholds,
// and why, for a refusal to scope it.
func rollbackWithheldDescription(apply *storage.Apply, leftAlone []*apitypes.RollbackLeftTable, restores rollbackRestores) string {
	var parts []string
	if len(leftAlone) > 0 {
		parts = append(parts, fmt.Sprintf("the tables apply %s did not change (%s)", apply.ApplyIdentifier, strings.Join(rollbackLeftTableLabels(leftAlone), ", ")))
	}
	if len(restores) > 0 {
		var labels []string
		for _, entry := range restores.entries() {
			labels = append(labels, entry.label())
		}
		parts = append(parts, fmt.Sprintf("the tables apply %s dropped that the rollback restores from quarantine (%s)", apply.ApplyIdentifier, strings.Join(labels, ", ")))
	}
	return strings.Join(parts, " and ")
}
