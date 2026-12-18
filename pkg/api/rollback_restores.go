package api

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/metrics"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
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

// label names the table as namespace.table, or by itself when it has no
// namespace.
func (e rollbackRestoreEntry) label() string {
	if e.namespace == "" {
		return e.Table
	}
	return e.namespace + "." + e.Table
}

// rollbackDropPlan is what a rollback does with the tables the rolled-back
// apply dropped: it restores those whose copies are still quarantined, and
// creates the rest again without their rows.
type rollbackDropPlan struct {
	restores rollbackRestores
	empty    rollbackEmptyTables
}

// rollbackEmptyTables are the dropped tables a rollback creates again without
// their rows (apitypes.PlanResponse.RollbackEmptyTables).
type rollbackEmptyTables []*apitypes.RollbackEmptyTable

// rollbackRestoresFor returns the tables a rollback planned with drops
// restores from quarantine and those it creates again empty: nothing when it
// plans every drop as a CREATE, since its client shows neither.
func (s *Service) rollbackRestoresFor(ctx context.Context, drops rollbackDrops, apply *storage.Apply, source *storage.Plan, full rollbackPlannedChanges) (rollbackDropPlan, error) {
	if drops != rollbackRestoresDrops {
		s.logger.Debug("rollback plans every dropped table as a create; restores are not offered on this path", apply.LogAttrs()...)
		return rollbackDropPlan{}, nil
	}
	dropPlan, err := s.quarantinedDropsToRestore(ctx, apply, source, full)
	if err != nil {
		return rollbackDropPlan{}, fmt.Errorf("find the tables a rollback of apply %s restores from quarantine: %w", apply.ApplyIdentifier, err)
	}
	return dropPlan, nil
}

// quarantinedDropsToRestore finds the tables a rollback restores from
// quarantine: those the full rollback plan creates that the source apply
// dropped, and whose every copy SchemaBot's records still hold quarantined.
// The records decide, so the plan states what an apply of it will try; the
// apply checks every target again before it renames anything. A dropped table
// whose copy is gone, or that was dropped with no copy kept, stays a CREATE
// TABLE and comes back empty, and is returned with the reason. So does a
// dropped table whose name the rollback also changes in another namespace:
// the rollback withholds a restored table by its name alone, which would
// withhold that other table's change too.
func (s *Service) quarantinedDropsToRestore(ctx context.Context, apply *storage.Apply, source *storage.Plan, full rollbackPlannedChanges) (rollbackDropPlan, error) {
	recreated := rollbackRecreatedDrops(full, source)
	if len(recreated) == 0 {
		return rollbackDropPlan{}, nil
	}
	drops, err := s.storage.PendingDrops().ListByApply(ctx, apply.ID)
	if err != nil {
		return rollbackDropPlan{}, fmt.Errorf("list the pending drops of apply %s: %w", apply.ApplyIdentifier, err)
	}
	out := rollbackDropPlan{restores: rollbackRestores{}}
	recorded := make(map[rollbackTableKey]bool)
	changed := rollbackChangedTableNamespaces(full)
	for _, drop := range drops {
		dropped, ok := s.recreatedDrop(apply, drop, recreated)
		if !ok {
			continue
		}
		recorded[rollbackTableKey{namespace: drop.SchemaName, table: drop.TableName}] = true
		restore, empty, err := s.planRecordedDrop(ctx, apply, drop, dropped, changed)
		if err != nil {
			return rollbackDropPlan{}, err
		}
		out.add(drop.SchemaName, restore, empty)
	}
	out.empty = append(out.empty, s.droppedWithoutRecord(apply, recreated, recorded)...)
	out.empty.sort()
	if len(out.restores) == 0 {
		out.restores = nil
	}
	return out, nil
}

// sort orders the tables by namespace, then table.
func (e rollbackEmptyTables) sort() {
	slices.SortFunc(e, func(a, b *apitypes.RollbackEmptyTable) int {
		return cmp.Or(strings.Compare(a.Namespace, b.Namespace), strings.Compare(a.Table, b.Table))
	})
}

// stored keys the tables by namespace, as a stored plan records them.
func (e rollbackEmptyTables) stored() map[string][]storage.PlanEmptyTable {
	if len(e) == 0 {
		return nil
	}
	stored := make(map[string][]storage.PlanEmptyTable)
	for _, table := range e {
		stored[table.Namespace] = append(stored[table.Namespace], storage.PlanEmptyTable{Table: table.Table, Reason: table.Reason})
	}
	return stored
}

// storedRollbackEmptyTables reads back the tables a stored rollback plan
// creates again empty, in the order the fresh plan listed them.
func storedRollbackEmptyTables(stored map[string][]storage.PlanEmptyTable) rollbackEmptyTables {
	var empty rollbackEmptyTables
	for namespace, tables := range stored {
		for _, table := range tables {
			empty = append(empty, &apitypes.RollbackEmptyTable{Namespace: namespace, Table: table.Table, Reason: table.Reason})
		}
	}
	empty.sort()
	return empty
}

// droppedWithoutRecord lists the recreated tables the source apply dropped
// with no pending drop recorded, such as while the quarantine was off. No copy
// of them is recorded, so the rollback creates them again empty.
func (s *Service) droppedWithoutRecord(apply *storage.Apply, recreated map[rollbackTableKey]storage.TableChange, recorded map[rollbackTableKey]bool) rollbackEmptyTables {
	var empty rollbackEmptyTables
	for key := range recreated {
		if recorded[key] {
			continue
		}
		s.logger.Info("rollback plan creates a dropped table empty because no copy of it was recorded",
			append(apply.LogAttrs(), "namespace", key.namespace, "table", key.table)...)
		empty = append(empty, &apitypes.RollbackEmptyTable{Namespace: key.namespace, Table: key.table, Reason: apitypes.RollbackEmptyNoCopy})
	}
	return empty
}

// add records what the rollback does with one dropped table of namespace:
// restore it, or create it again empty.
func (p *rollbackDropPlan) add(namespace string, restore *storage.PlanRestore, empty *apitypes.RollbackEmptyTable) {
	if empty != nil {
		p.empty = append(p.empty, empty)
		return
	}
	p.restores[namespace] = append(p.restores[namespace], *restore)
}

// recreatedDrop returns the source plan's DROP TABLE change for the table of
// drop when the rollback creates that table again.
func (s *Service) recreatedDrop(apply *storage.Apply, drop *storage.PendingDrop, recreated map[rollbackTableKey]storage.TableChange) (storage.TableChange, bool) {
	dropped, ok := recreated[rollbackTableKey{namespace: drop.SchemaName, table: drop.TableName}]
	if !ok {
		s.logger.Debug("rollback plan does not create the table of this pending drop, so it has nothing to restore",
			append(apply.LogAttrs(), "drop_id", drop.DropIdentifier, "namespace", drop.SchemaName, "table", drop.TableName)...)
	}
	return dropped, ok
}

// planRecordedDrop decides what the rollback does with a table it creates
// again whose drop the apply recorded: restore it from its quarantined copy,
// or create it empty and say why. It is created empty when its copy cannot
// be restored, or when the rollback also changes a table of the same name in
// another namespace, since the rollback withholds a restored table by its
// name alone and would withhold that other table's change too. A copy that is
// gone is named before the shared name, so the plan never suggests a copy it
// could restore. A copy not yet confirmed in quarantine is named only after
// the name check passes, since planning again once it is confirmed restores
// the rows only when nothing else keeps the table out.
func (s *Service) planRecordedDrop(ctx context.Context, apply *storage.Apply, drop *storage.PendingDrop, dropped storage.TableChange, changed rollbackTableNamespaces) (*storage.PlanRestore, *apitypes.RollbackEmptyTable, error) {
	key := rollbackTableKey{namespace: drop.SchemaName, table: drop.TableName}
	targets, err := s.storage.PendingDrops().ListTargets(ctx, drop.ID)
	if err != nil {
		return nil, nil, fmt.Errorf("list the copies of pending drop %s (%s.%s): %w", drop.DropIdentifier, key.namespace, key.table, err)
	}
	reason, detail := unrestorableCopies(targets)
	copyStillExpected := reason == apitypes.RollbackEmptyCopyUnconfirmed
	if reason != "" && !copyStillExpected {
		return nil, s.emptyBecauseOfCopies(apply, drop, reason, detail), nil
	}
	if other := changed.otherNamespace(key); other != "" {
		s.logger.Info("rollback plan creates a dropped table empty because it also changes a table of the same name in another namespace",
			append(apply.LogAttrs(), "drop_id", drop.DropIdentifier, "namespace", key.namespace, "table", key.table, "other_namespace", other)...)
		return nil, &apitypes.RollbackEmptyTable{Namespace: key.namespace, Table: key.table, Reason: apitypes.RollbackEmptyNameShared}, nil
	}
	if copyStillExpected {
		return nil, s.emptyBecauseOfCopies(apply, drop, reason, detail), nil
	}
	return &storage.PlanRestore{
		Table:          key.table,
		DropID:         drop.DropIdentifier,
		SourceApply:    apply.ApplyIdentifier,
		EstimatedRows:  dropped.EstimatedRows,
		EstimatedBytes: dropped.EstimatedBytes,
		ExpiresAt:      earliestCopyExpiry(targets),
	}, nil, nil
}

// emptyBecauseOfCopies logs and names a dropped table the rollback creates
// empty because its copies cannot be restored, for reason.
func (s *Service) emptyBecauseOfCopies(apply *storage.Apply, drop *storage.PendingDrop, reason, detail string) *apitypes.RollbackEmptyTable {
	s.logger.Info("rollback plan creates a dropped table empty because its copy cannot be restored",
		append(apply.LogAttrs(), "drop_id", drop.DropIdentifier, "namespace", drop.SchemaName, "table", drop.TableName, "reason", detail)...)
	return &apitypes.RollbackEmptyTable{Namespace: drop.SchemaName, Table: drop.TableName, Reason: reason}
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

// rollbackTableNamespaces is, for each table name a rollback plan changes, the
// namespaces it changes a table of that name in.
type rollbackTableNamespaces map[string][]string

// otherNamespace returns a namespace other than key's in which the rollback
// changes a table named key.table, or "" when there is none.
func (n rollbackTableNamespaces) otherNamespace(key rollbackTableKey) string {
	for _, namespace := range n[key.table] {
		if namespace != key.namespace {
			return namespace
		}
	}
	return ""
}

// rollbackChangedTableNamespaces is every table a rollback plan changes, in
// any way, across its namespace changes and its per-shard plans.
func rollbackChangedTableNamespaces(resp rollbackPlannedChanges) rollbackTableNamespaces {
	changed := rollbackTableNamespaces{}
	add := func(namespace string, changes []*ternv1.TableChange) {
		for _, tc := range changes {
			ns := cmp.Or(tc.GetNamespace(), namespace)
			if !slices.Contains(changed[tc.GetTableName()], ns) {
				changed[tc.GetTableName()] = append(changed[tc.GetTableName()], ns)
			}
		}
	}
	for _, change := range resp.GetChanges() {
		add(change.GetNamespace(), change.GetTableChanges())
	}
	for _, shard := range resp.GetShards() {
		add(shard.GetNamespace(), shard.GetChanges())
	}
	return changed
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

// unrestorableCopies says why a drop's copies cannot be restored, as an
// apitypes.RollbackEmpty reason and a detail for the log, or returns empty
// when every copy is quarantined. A restore renames every copy or none, so one
// copy in any other state keeps the whole table out. A copy that is gone for
// good wins over one not yet confirmed in quarantine, since waiting for the
// second one restores nothing while the first stays gone.
func unrestorableCopies(targets []*storage.PendingDropTarget) (reason, detail string) {
	if len(targets) == 0 {
		return apitypes.RollbackEmptyNoCopy, "no copy is recorded"
	}
	for _, target := range targets {
		if target.State == storage.PendingDropTargetQuarantined {
			continue
		}
		copyReason := rollbackEmptyReasonForCopy(target.State)
		copyDetail := fmt.Sprintf("the copy on %s/%s is %s", target.Deployment, target.Target, target.State)
		if copyReason != apitypes.RollbackEmptyCopyUnconfirmed {
			return copyReason, copyDetail
		}
		if reason == "" {
			reason, detail = copyReason, copyDetail
		}
	}
	return reason, detail
}

// rollbackEmptyReasonForCopy is the reason a copy in state keeps its table
// from being restored.
func rollbackEmptyReasonForCopy(state storage.PendingDropTargetState) string {
	switch state {
	case storage.PendingDropTargetRestored:
		return apitypes.RollbackEmptyCopyRestored
	case storage.PendingDropTargetDropped:
		return apitypes.RollbackEmptyCopyDropped
	case storage.PendingDropTargetMissing:
		return apitypes.RollbackEmptyCopyMissing
	case storage.PendingDropTargetNeverMoved:
		return apitypes.RollbackEmptyCopyNeverMoved
	default:
		return apitypes.RollbackEmptyCopyUnconfirmed
	}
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
	// A refusal part-way leaves the tables restored before it in place, so
	// the refusal names them.
	var restored []string
	for _, entry := range entries {
		if err := s.restoreRollbackDrop(ctx, plan, entry); err != nil {
			return s.keepRestoresNamed(plan, req, restored, err)
		}
		restored = append(restored, entry.label())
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
// else to run, then stores the rollback as an apply that is already
// completed. The lock the caller named must still be held, as it must for an
// apply.
//
// The stored apply is what makes the restores count as a completed rollback:
// the PR check reaches action_required (MG-7), and the merge gate request it
// records fences plans read before the restores and re-plans the target's
// other PRs (MG-1). The restores run first, because an apply stored before
// them would claim a change a failed restore never made. Should storing it
// fail, the tables stay restored and the refusal names them.
func (s *Service) restoreOnlyRollback(ctx context.Context, plan *storage.Plan, req ApplyRequest, options map[string]string) (*apitypes.ApplyResponse, int64, error) {
	apply, err := s.admitRestoreOnlyRollback(ctx, plan, req, options)
	if err != nil {
		return nil, 0, err
	}
	if err := s.restoreRollbackDrops(ctx, plan, req); err != nil {
		return nil, 0, err
	}
	storedApplyID, err := s.storage.Applies().Create(ctx, apply)
	if err != nil {
		return nil, 0, s.keepRestoresNamed(plan, req, rollbackRestoreLabels(plan, req), applyCreationError(plan, req.LockID, apply, err))
	}
	apply.ID = storedApplyID
	restored := rollbackRestoresMade(plan, req)
	s.logger.Info("rollback restored its tables from quarantine and had nothing else to run, so it is stored as a completed rollback apply",
		append(apply.LogAttrs(), "plan_id", plan.PlanIdentifier, "restored", len(restored))...)
	s.finishRestoreOnlyRollback(ctx, apply)
	return &apitypes.ApplyResponse{Accepted: true, ApplyID: apply.ApplyIdentifier, Restored: restored, RestoredOnly: true}, storedApplyID, nil
}

// admitRestoreOnlyRollback checks a rollback whose only work is restoring
// tables the way an apply of its plan is checked, and builds the completed
// apply that will record it. The lock the caller named must still be held,
// and the selector must name the plan's target, so a request naming another
// rollout member restores nothing. The apply carries the lock intent an apply
// of the plan would, so storing it is refused when the lock no longer pins
// the plan or the rollback plan already ran.
func (s *Service) admitRestoreOnlyRollback(ctx context.Context, plan *storage.Plan, req ApplyRequest, options map[string]string) (*storage.Apply, error) {
	lock, err := s.storage.Locks().Get(ctx, plan.Database, plan.DatabaseType)
	if err != nil {
		return nil, fmt.Errorf("look up the lock on %s/%s before restoring the tables of rollback plan %s: %w", plan.Database, plan.DatabaseType, plan.PlanIdentifier, err)
	}
	if err := refuseNamedLockNotHeld(plan.Database, plan.DatabaseType, req.LockID, lock); err != nil {
		return nil, err
	}
	targets, narrowedTo, err := s.applyTargets(plan, req)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	opts := storage.ApplyOptionsFromMap(options)
	opts.Rollback = true
	opts.PinnedRollback = isPinnedRollback(plan, req)
	opts.NarrowedTo = narrowedTo
	if req.freezeOverride != nil {
		opts.FreezeOverride = req.freezeOverride.Identifier
	}
	var lockID int64
	if lock != nil {
		lockID = lock.ID
	}
	return &storage.Apply{
		ApplyIdentifier:       engine.NewApplyID(),
		LockID:                lockID,
		ExpectedLockOwner:     req.ExpectedLockOwner,
		ExpectedPendingPlanID: req.ExpectedPendingPlanID,
		PlanID:                plan.ID,
		Database:              plan.Database,
		DatabaseType:          plan.DatabaseType,
		Repository:            plan.Repository,
		PullRequest:           plan.PullRequest,
		Environment:           req.Environment,
		Deployment:            targets[0].Deployment,
		Caller:                resolveCaller(ctx, req.Caller),
		InstallationID:        req.InstallationID,
		Engine:                storage.EngineForType(plan.DatabaseType),
		State:                 state.Apply.Completed,
		Options:               storage.MarshalApplyOptions(opts),
		StartedAt:             &now,
		CompletedAt:           &now,
		CreatedAt:             now,
		UpdatedAt:             now,
	}, nil
}

// finishRestoreOnlyRollback runs for a rollback stored already completed what
// a drive's terminal tail runs for one it completes: it records the merge gate
// request and refreshes the PR check. Each step is logged and left to its
// reconciler on failure, as it is after a drive; the apply stays completed.
func (s *Service) finishRestoreOnlyRollback(ctx context.Context, apply *storage.Apply) {
	if s.hasMergeGateConsumer() {
		s.recordMergeGateRequest(ctx, apply, metrics.MergeGateSourceRestoreOnlyRollback)
	} else {
		s.logger.Debug("no merge gate consumer registered on this server; no merge gate request recorded for the restore-only rollback",
			apply.LogAttrs()...)
	}
	if s.OnRestoreOnlyRollbackStored == nil {
		s.logger.Debug("no check refresh registered for a restore-only rollback on this server; its PR check is left as it is",
			apply.LogAttrs()...)
		return
	}
	s.OnRestoreOnlyRollbackStored(apply)
}

// refuseRestoresUnshownByCaller refuses an apply over HTTP of a plan that
// restores tables from quarantine when the caller does not say it showed the
// restores (apitypes.ApplyRequest.ShowsRestores). A client that predates
// restores would otherwise confirm renames it never showed. The webhook calls
// the service in process, and its rollback plan comment shows the restores.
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

// rollbackDropToRestore finds the pending drop one table of a rollback plan
// restores, as the restore command finds it, and refuses it unless it still
// belongs to the apply the rollback reverses.
func (s *Service) rollbackDropToRestore(ctx context.Context, plan *storage.Plan, entry rollbackRestoreEntry) (*pendingDrop, error) {
	drop, err := s.findPendingDrop(ctx, plan.Environment, entry.DropID)
	if dataPlaneCannotRestore(err) {
		return nil, s.refuseRollbackOnOutdatedDataPlane(plan, entry, err)
	}
	if err != nil {
		return nil, fmt.Errorf("find pending drop %s to restore %s for rollback plan %s: %w", entry.DropID, entry.label(), plan.PlanIdentifier, err)
	}
	if drop.refusal != nil {
		return nil, drop.refusal
	}
	if drop.Apply.ApplyIdentifier != entry.SourceApply || drop.Database != storage.CanonicalKey(plan.Database) {
		s.logger.Error("rollback refused: the quarantined copy no longer belongs to the apply the rollback reverses",
			"plan_id", plan.PlanIdentifier, "database", plan.Database, "environment", plan.Environment, "drop_id", entry.DropID,
			"table", entry.label(), "source_apply_id", entry.SourceApply, "recorded_apply_id", drop.Apply.ApplyIdentifier, "recorded_database", drop.Database)
		return nil, refuseRestore(apitypes.ErrCodePendingDropRefused, http.StatusConflict,
			"The quarantined copy %s of %s does not belong to apply %s, so the rollback stopped before restoring it. Plan the rollback again.",
			entry.DropID, entry.label(), entry.SourceApply)
	}
	return drop, nil
}

// restoreRollbackDrop restores one table of a rollback plan.
func (s *Service) restoreRollbackDrop(ctx context.Context, plan *storage.Plan, entry rollbackRestoreEntry) error {
	drop, err := s.rollbackDropToRestore(ctx, plan, entry)
	if err != nil {
		return err
	}
	// The renames run to the end even when the caller hangs up, as the
	// restore command's do: a restore cut off part-way leaves some targets
	// holding their copy.
	resp, err := s.RestorePendingDrop(context.WithoutCancel(ctx), *drop)
	if dataPlaneCannotRestore(err) {
		return s.refuseRollbackOnOutdatedDataPlane(plan, entry, err)
	}
	if err != nil {
		return fmt.Errorf("restore %s from pending drop %s for rollback plan %s: %w", entry.label(), entry.DropID, plan.PlanIdentifier, err)
	}
	if !resp.Complete {
		s.logger.Error("rollback refused: a quarantined copy was not restored on every target",
			"plan_id", plan.PlanIdentifier, "database", plan.Database, "environment", plan.Environment, "drop_id", entry.DropID,
			"table", entry.label(), "targets", restoreTargetOutcomes(resp))
		return refuseRestore(apitypes.ErrCodePendingDropRefused, http.StatusConflict,
			"SchemaBot could not restore %s from %s on every target, so the rollback stopped: %s. Run 'schemabot pending-drops -d %s -e %s' to see where each copy is, then plan the rollback again.",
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
			"An earlier restore already brought %s back from %s, so this rollback plan no longer shows what the rollback would change, and the rollback stopped. Plan the rollback again.",
			entry.label(), entry.DropID)
	}
	s.logger.Info("rollback restored a dropped table from quarantine before storing its apply",
		"plan_id", plan.PlanIdentifier, "database", plan.Database, "environment", plan.Environment, "drop_id", entry.DropID, "table", entry.label())
	return nil
}

// refuseRollbackOnOutdatedDataPlane refuses a rollback whose restore reached a
// data plane that predates restoring pending drops. Nothing on that target was
// renamed, and the operator's way forward is an upgrade, not a retry.
func (s *Service) refuseRollbackOnOutdatedDataPlane(plan *storage.Plan, entry rollbackRestoreEntry, err error) error {
	s.logger.Warn("rollback refused: a data plane predates restoring pending drops, so the table was not restored",
		"plan_id", plan.PlanIdentifier, "database", plan.Database, "environment", plan.Environment, "drop_id", entry.DropID,
		"table", entry.label(), "error", err)
	return refuseRestore(apitypes.ErrCodeDataPlaneOutdated, http.StatusNotImplemented,
		"A data plane for %s runs a SchemaBot version that cannot restore pending drops, so %s was not restored and the rollback stopped. Upgrade it, then plan the rollback again.",
		plan.Environment, entry.label())
}

// dataPlaneCannotRestore reports whether err says the target's data plane
// predates restoring pending drops.
func dataPlaneCannotRestore(err error) bool {
	return errors.Is(err, tern.ErrPendingDropsUnimplemented) || errors.Is(err, tern.ErrPendingDropRestoreUnimplemented)
}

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

// restoreTargetOutcomes describes the targets a restore left a copy on.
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

// RollbackRestoresKeptError is a failure of a rollback that had already
// restored tables from quarantine: a refusal of a later table, or a failure to
// store the apply. The restores are not undone, so the refusal names the
// tables that are back and the operator needs no pending-drops lookup to find
// them. Its text is the wrapped failure's; WithRestoredTables adds the names
// to the answer.
type RollbackRestoresKeptError struct {
	// Tables names each restored table as namespace.table.
	Tables []string
	Err    error
}

func (e *RollbackRestoresKeptError) Error() string { return e.Err.Error() }

func (e *RollbackRestoresKeptError) Unwrap() error { return e.Err }

// keepRestoresNamed wraps err, a failure of the rollback of plan after it
// restored tables, as namespace.table, from quarantine, so the refusal names
// them. A rollback that restored nothing gets err back unchanged.
func (s *Service) keepRestoresNamed(plan *storage.Plan, req ApplyRequest, tables []string, err error) error {
	if len(tables) == 0 {
		return err
	}
	s.logger.Warn("rollback restored tables from quarantine, then failed before its apply was stored; the tables stay restored",
		"plan_id", plan.PlanIdentifier, "database", plan.Database, "database_type", plan.DatabaseType, "deployment", plan.Deployment,
		"environment", req.Environment, "repo", plan.Repository, "pr", plan.PullRequest, "restored", tables, "error", err)
	return &RollbackRestoresKeptError{Tables: tables, Err: err}
}

// rollbackRestoreLabels names the tables an apply of plan restored from
// quarantine, as namespace.table.
func rollbackRestoreLabels(plan *storage.Plan, req ApplyRequest) []string {
	if !req.restoresFromQuarantine {
		return nil
	}
	var labels []string
	for _, entry := range rollbackRestores(plan.Restores()).entries() {
		labels = append(labels, entry.label())
	}
	return labels
}

// WithRestoredTables ends message with the tables the rollback restored
// before err stopped it, when it restored any.
func WithRestoredTables(message string, err error) string {
	kept, ok := errors.AsType[*RollbackRestoresKeptError](err)
	if !ok {
		return message
	}
	stays := "They stay"
	if len(kept.Tables) == 1 {
		stays = "It stays"
	}
	return fmt.Sprintf("%s The rollback already restored `%s` from quarantine. %s restored, and planning the rollback again plans only the rest.",
		endSentence(message), strings.Join(kept.Tables, "`, `"), stays)
}
