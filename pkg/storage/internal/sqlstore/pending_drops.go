// pending_drops.go implements PendingDropStore: the tables an apply drops,
// written where the apply is admitted, and the lease a drop driver holds while
// it works on one.
package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/google/uuid"

	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/spirit/pkg/utils"
)

const pendingDropColumns = `id, drop_identifier, apply_id, database_name, database_type, environment, schema_name, table_name,
	request, requested_by, requested_at, lease_owner, lease_token, lease_heartbeat, created_at, updated_at`

const pendingDropTargetColumns = `id, pending_drop_id, deployment, target, operation_key, source_schema, quarantine_namespace,
	quarantine_table, quarantined_at, retention_seconds, state, outcome, outcome_at, record_pruned_at, created_at, updated_at`

// pendingDropStore implements storage.PendingDropStore.
type pendingDropStore struct {
	db       *rebindDB
	dialect  Dialect
	identity identityInserter
}

// pendingDropGroup is one logical drop of an apply being admitted: every
// DROP TABLE task for one canonical schema and table, across the operations
// that run it.
type pendingDropGroup struct {
	schemaName string
	tableName  string
	operations []*storage.ApplyOperation
}

// pendingDropOperationKey names one copy within a drop: the operation's
// deployment, target, and key, as the unique key on pending_drop_targets
// does.
type pendingDropOperationKey struct {
	deployment   string
	target       string
	operationKey string
}

// groupPendingDrops groups an admitted apply's DROP TABLE tasks by logical
// drop, so a drop across many shards is one drop with one copy per operation.
// The groups come back in schema and table order, so the rows are written in
// the same order on every admission.
func groupPendingDrops(groups []*storage.ApplyOperationWithTasks) []*pendingDropGroup {
	type dropKey struct{ schemaName, tableName string }
	byDrop := map[dropKey]*pendingDropGroup{}
	seen := map[dropKey]map[pendingDropOperationKey]bool{}
	for _, group := range groups {
		for _, task := range group.Tasks {
			if !isDropTableTask(task) {
				continue
			}
			key := dropKey{schemaName: task.Namespace, tableName: task.TableName}
			drop := byDrop[key]
			if drop == nil {
				drop = &pendingDropGroup{schemaName: task.Namespace, tableName: task.TableName}
				byDrop[key] = drop
				seen[key] = map[pendingDropOperationKey]bool{}
			}
			op := pendingDropOperationKey{
				deployment:   group.Operation.Deployment,
				target:       group.Operation.Target,
				operationKey: group.Operation.OperationKey,
			}
			if seen[key][op] {
				continue
			}
			seen[key][op] = true
			drop.operations = append(drop.operations, group.Operation)
		}
	}
	drops := make([]*pendingDropGroup, 0, len(byDrop))
	for _, drop := range byDrop {
		drops = append(drops, drop)
	}
	sort.Slice(drops, func(i, j int) bool {
		if drops[i].schemaName != drops[j].schemaName {
			return drops[i].schemaName < drops[j].schemaName
		}
		return drops[i].tableName < drops[j].tableName
	})
	return drops
}

// isDropTableTask reports whether a task drops a table.
func isDropTableTask(task *storage.Task) bool {
	return task != nil && task.DDLAction == ddl.StatementTypeToOp(ddl.StatementDropTable)
}

// insertPendingDrops writes the admitted apply's pending drops: one
// pending_drops row per logical drop and one expected pending_drop_targets
// row per operation that runs it. It runs in the transaction that creates the
// apply, after the operations are inserted, so the drops and the apply become
// visible together or not at all.
func insertPendingDrops(ctx context.Context, tx *rebindTx, identity identityInserter, apply *storage.Apply, applyID int64, groups []*storage.ApplyOperationWithTasks) error {
	for _, drop := range groupPendingDrops(groups) {
		dropID := engine.PendingDropID(apply.ApplyIdentifier, drop.schemaName, drop.tableName)
		pendingDropID, err := identity.InsertID(ctx, tx, `
			INSERT INTO pending_drops (drop_identifier, apply_id, database_name, database_type, environment, schema_name, table_name, request)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
			dropID, applyID, apply.Database, apply.DatabaseType, apply.Environment, drop.schemaName, drop.tableName, storage.PendingDropRequestNone)
		if err != nil {
			return fmt.Errorf("insert pending drop %s (%s.%s) for apply %s: %w", dropID, drop.schemaName, drop.tableName, apply.ApplyIdentifier, err)
		}
		for _, op := range drop.operations {
			if _, err := identity.InsertID(ctx, tx, `
				INSERT INTO pending_drop_targets (pending_drop_id, deployment, target, operation_key, state)
				VALUES (?, ?, ?, ?, ?)`,
				pendingDropID, storage.CanonicalKey(op.Deployment), op.Target, op.OperationKey, storage.PendingDropTargetExpected); err != nil {
				return fmt.Errorf("insert pending drop %s copy on %s/%s (operation %q) for apply %s: %w",
					dropID, op.Deployment, op.Target, op.OperationKey, apply.ApplyIdentifier, err)
			}
		}
	}
	return nil
}

// Get returns the pending drop with dropID, or nil when there is none.
func (s *pendingDropStore) Get(ctx context.Context, dropID string) (*storage.PendingDrop, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+pendingDropColumns+` FROM pending_drops WHERE drop_identifier = ?`, dropID)
	drop, err := scanPendingDrop(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get pending drop %s: %w", dropID, err)
	}
	return drop, nil
}

// ListByApply returns the pending drops of an apply, oldest first.
func (s *pendingDropStore) ListByApply(ctx context.Context, applyID int64) ([]*storage.PendingDrop, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+pendingDropColumns+` FROM pending_drops WHERE apply_id = ? ORDER BY id`, applyID)
	if err != nil {
		return nil, fmt.Errorf("list pending drops of apply %d: %w", applyID, err)
	}
	defer utils.CloseAndLog(rows)
	var drops []*storage.PendingDrop
	for rows.Next() {
		drop, err := scanPendingDrop(rows)
		if err != nil {
			return nil, fmt.Errorf("scan pending drop of apply %d: %w", applyID, err)
		}
		drops = append(drops, drop)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read pending drops of apply %d: %w", applyID, err)
	}
	return drops, nil
}

// ListTargets returns the copies of a pending drop, in the order they were
// written.
func (s *pendingDropStore) ListTargets(ctx context.Context, pendingDropID int64) ([]*storage.PendingDropTarget, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+pendingDropTargetColumns+` FROM pending_drop_targets WHERE pending_drop_id = ? ORDER BY id`, pendingDropID)
	if err != nil {
		return nil, fmt.Errorf("list copies of pending drop %d: %w", pendingDropID, err)
	}
	defer utils.CloseAndLog(rows)
	var targets []*storage.PendingDropTarget
	for rows.Next() {
		target, err := scanPendingDropTarget(rows)
		if err != nil {
			return nil, fmt.Errorf("scan copy of pending drop %d: %w", pendingDropID, err)
		}
		targets = append(targets, target)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read copies of pending drop %d: %w", pendingDropID, err)
	}
	return targets, nil
}

// ClaimNext claims one pending drop that arm has work for and no live lease
// holds. A lease is live while its heartbeat is newer than the apply lease's
// staleness window, so a driver that died gives its drop up as an apply
// driver gives up its apply.
func (s *pendingDropStore) ClaimNext(ctx context.Context, owner string, arm storage.PendingDropArm, after int64) (*storage.PendingDrop, error) {
	if owner == "" {
		return nil, fmt.Errorf("claim pending drop for the %s arm: owner is required", arm)
	}
	query, args, err := claimablePendingDropQuery(s.dialect, arm, after)
	if err != nil {
		return nil, err
	}

	// Read committed keeps concurrent SKIP LOCKED claims from taking next-key
	// range locks, as the apply claim does.
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, fmt.Errorf("begin claim pending drop for the %s arm: %w", arm, err)
	}
	defer rollbackTx(ctx, tx, "claim pending drop")

	row := tx.QueryRowContext(ctx, query, args...)
	drop, err := scanPendingDrop(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("query claimable pending drop for the %s arm: %w", arm, err)
	}

	token := uuid.NewString()
	now := s.dialect.CurrentTimestamp(TimestampPrecisionDefault)
	if _, err := tx.ExecContext(ctx, `
		UPDATE pending_drops
		SET lease_owner = ?, lease_token = ?, lease_heartbeat = `+now+`, updated_at = `+now+`
		WHERE id = ?`, owner, token, drop.ID); err != nil {
		return nil, fmt.Errorf("persist claim of pending drop %s for the %s arm: %w", drop.DropIdentifier, arm, err)
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit claim of pending drop %s for the %s arm: %w", drop.DropIdentifier, arm, err)
	}
	drop.LeaseOwner = owner
	drop.LeaseToken = token
	return drop, nil
}

// claimablePendingDropQuery is the claim's locking read of the pending drop
// with the lowest ID above after that arm has work for and no live lease
// holds. The arm's subqueries read
// applies, tasks, and pending_drop_targets without locking them: only the
// pending_drops row is locked, so a claim never blocks an apply driver.
func claimablePendingDropQuery(dialect Dialect, arm storage.PendingDropArm, after int64) (string, []any, error) {
	armPredicate, armArgs, err := pendingDropArmPredicate(dialect, arm)
	if err != nil {
		return "", nil, err
	}
	staleCutoff := dialect.RelativeTime(TimestampPrecisionDefault, BeforeCurrentTime,
		LiteralIntervalAmount(uint64(storage.ApplyLeaseStaleAfter.Microseconds())), IntervalMicrosecond)
	return `
		SELECT ` + pendingDropColumns + `
		FROM pending_drops d
		WHERE d.id > ?
			AND (d.lease_token = '' OR d.lease_heartbeat IS NULL OR d.lease_heartbeat < ` + staleCutoff + `)
			AND ` + armPredicate + `
		ORDER BY d.id
		LIMIT 1
		FOR UPDATE SKIP LOCKED`, append([]any{after}, armArgs...), nil
}

// pendingDropArmPredicate returns the condition, over pending_drops d, that
// makes a drop claimable for arm.
func pendingDropArmPredicate(dialect Dialect, arm storage.PendingDropArm) (string, []any, error) {
	switch arm {
	case storage.PendingDropArmConfirm:
		// The claim starts from the copies still expected, which the
		// (state, pending_drop_id) index on pending_drop_targets finds, so
		// settled drops cost a claim nothing as history grows.
		//
		// A stopped apply is terminal but can start again and replay its DROP
		// phase, so only a settled apply confirms. One failed task settles its
		// apply while sibling tasks still run, so the drop's own DROP TABLE
		// tasks must be terminal too.
		settled := state.SettledApplyStates
		terminal := state.TerminalTaskStates
		args := []any{}
		args = append(args, stringArgs(settled)...)
		args = append(args, storage.PendingDropTargetExpected, ddl.StatementTypeToOp(ddl.StatementDropTable))
		args = append(args, stringArgs(terminal)...)
		return `EXISTS (SELECT 1 FROM applies a WHERE a.id = d.apply_id AND a.state IN (` + placeholders(len(settled)) + `))
			AND d.id IN (SELECT pt.pending_drop_id FROM pending_drop_targets pt WHERE pt.state = ?)
			AND NOT EXISTS (
				SELECT 1 FROM tasks t
				WHERE t.apply_id = d.apply_id AND t.ddl_action = ? AND t.namespace = d.schema_name AND t.table_name = d.table_name
					AND t.state NOT IN (` + placeholders(len(terminal)) + `)
			)`, args, nil
	case storage.PendingDropArmExpiry:
		// The condition PendingDropTarget.ExpiryDue states, over the copies
		// still quarantined, which the (state, pending_drop_id) index finds.
		// A drop with an open request is the restore's, which beats expiry.
		now := dialect.CurrentTimestamp(TimestampPrecisionDefault)
		retryCutoff := dialect.RelativeTime(TimestampPrecisionDefault, BeforeCurrentTime,
			LiteralIntervalAmount(uint64(storage.PendingDropRetryAfter.Seconds())), IntervalSecond)
		backoffCutoff := dialect.RelativeTime(TimestampPrecisionDefault, BeforeCurrentTime,
			LiteralIntervalAmount(uint64(storage.PendingDropBackoff.Seconds())), IntervalSecond)
		args := []any{storage.PendingDropRequestNone, storage.PendingDropTargetQuarantined}
		args = append(args, stringArgs(storage.PendingDropBackoffOutcomes)...)
		return `d.request = ?
			AND d.id IN (
				SELECT pt.pending_drop_id FROM pending_drop_targets pt
				WHERE pt.state = ?
					AND pt.quarantined_at IS NOT NULL
					AND (pt.retention_seconds = 0 OR ` + dialect.AddSeconds("pt.quarantined_at", "pt.retention_seconds") + ` <= ` + now + `)
					AND (pt.outcome_at IS NULL
						OR (pt.outcome IN (` + placeholders(len(storage.PendingDropBackoffOutcomes)) + `) AND pt.outcome_at <= ` + backoffCutoff + `)
						OR (pt.outcome NOT IN (` + placeholders(len(storage.PendingDropBackoffOutcomes)) + `) AND pt.outcome_at <= ` + retryCutoff + `))
			)`, append(args, stringArgs(storage.PendingDropBackoffOutcomes)...), nil
	default:
		return "", nil, fmt.Errorf("claim pending drop: unknown arm %q", arm)
	}
}

// Heartbeat renews drop's lease.
func (s *pendingDropStore) Heartbeat(ctx context.Context, drop *storage.PendingDrop) error {
	return s.underLease(ctx, drop, "heartbeat", func(tx *rebindTx) error {
		now := s.dialect.CurrentTimestamp(TimestampPrecisionDefault)
		if _, err := tx.ExecContext(ctx, `UPDATE pending_drops SET lease_heartbeat = `+now+`, updated_at = `+now+` WHERE id = ?`, drop.ID); err != nil {
			return fmt.Errorf("renew lease of pending drop %s: %w", drop.DropIdentifier, err)
		}
		return nil
	})
}

// Release gives up drop's lease. A lease that is no longer drop's is left as
// it is.
func (s *pendingDropStore) Release(ctx context.Context, drop *storage.PendingDrop) error {
	err := s.underLease(ctx, drop, "release", func(tx *rebindTx) error {
		if _, err := tx.ExecContext(ctx, `
			UPDATE pending_drops
			SET lease_owner = '', lease_token = '', lease_heartbeat = NULL, updated_at = `+s.dialect.CurrentTimestamp(TimestampPrecisionDefault)+`
			WHERE id = ?`, drop.ID); err != nil {
			return fmt.Errorf("release lease of pending drop %s: %w", drop.DropIdentifier, err)
		}
		return nil
	})
	if errors.Is(err, storage.ErrPendingDropLeaseLost) {
		return nil
	}
	return err
}

// UpdateTarget writes target's state, outcome, and confirmed fields under
// drop's lease.
func (s *pendingDropStore) UpdateTarget(ctx context.Context, drop *storage.PendingDrop, target *storage.PendingDropTarget) error {
	if target == nil {
		return fmt.Errorf("update copy of pending drop %s: copy is nil", drop.DropIdentifier)
	}
	return s.underLease(ctx, drop, "update copy", func(tx *rebindTx) error {
		// The drop row is locked, so its copies cannot change under the write.
		var copies int
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM pending_drop_targets WHERE id = ? AND pending_drop_id = ?`, target.ID, drop.ID).Scan(&copies); err != nil {
			return fmt.Errorf("check copy %d of pending drop %s: %w", target.ID, drop.DropIdentifier, err)
		}
		if copies == 0 {
			return fmt.Errorf("update copy %d of pending drop %s: the drop has no such copy", target.ID, drop.DropIdentifier)
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE pending_drop_targets
			SET source_schema = ?, quarantine_namespace = ?, quarantine_table = ?, quarantined_at = ?, retention_seconds = ?, state = ?, outcome = ?,
				outcome_at = ?, record_pruned_at = ?, updated_at = `+s.dialect.CurrentTimestamp(TimestampPrecisionDefault)+`
			WHERE id = ? AND pending_drop_id = ?`,
			target.SourceNamespace, target.QuarantineNamespace, target.QuarantineTable, utcNullTime(target.QuarantinedAt), target.RetentionSeconds, target.State, target.Outcome,
			utcNullTime(target.OutcomeAt), utcNullTime(target.RecordPrunedAt), target.ID, drop.ID); err != nil {
			return fmt.Errorf("update copy %d of pending drop %s on %s/%s: %w", target.ID, drop.DropIdentifier, target.Deployment, target.Target, err)
		}
		return nil
	})
}

// underLease runs write in a transaction that holds drop's row locked and
// has proven the lease is still drop's. Checking the token under the row lock,
// rather than in the write's WHERE clause, keeps a write that changes nothing
// from reading as a lost lease.
func (s *pendingDropStore) underLease(ctx context.Context, drop *storage.PendingDrop, desc string, write func(tx *rebindTx) error) error {
	if drop == nil || drop.ID == 0 {
		return fmt.Errorf("%s pending drop: drop is required", desc)
	}
	if drop.LeaseToken == "" {
		return fmt.Errorf("%s pending drop %s: the drop holds no lease: %w", desc, drop.DropIdentifier, storage.ErrPendingDropLeaseLost)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin %s of pending drop %s: %w", desc, drop.DropIdentifier, err)
	}
	defer rollbackTx(ctx, tx, desc+" pending drop")

	var token string
	err = tx.QueryRowContext(ctx, `SELECT lease_token FROM pending_drops WHERE id = ? FOR UPDATE`, drop.ID).Scan(&token)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%s pending drop %s: the drop no longer exists: %w", desc, drop.DropIdentifier, storage.ErrPendingDropLeaseLost)
	}
	if err != nil {
		return fmt.Errorf("lock pending drop %s for %s: %w", drop.DropIdentifier, desc, err)
	}
	if token != drop.LeaseToken {
		return fmt.Errorf("%s pending drop %s: another driver holds the lease: %w", desc, drop.DropIdentifier, storage.ErrPendingDropLeaseLost)
	}
	if err := write(tx); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit %s of pending drop %s: %w", desc, drop.DropIdentifier, err)
	}
	return nil
}

type pendingDropScanner interface {
	Scan(dest ...any) error
}

func scanPendingDrop(row pendingDropScanner) (*storage.PendingDrop, error) {
	var drop storage.PendingDrop
	var request string
	var requestedAt, heartbeat sql.NullTime
	if err := row.Scan(&drop.ID, &drop.DropIdentifier, &drop.ApplyID, &drop.Database, &drop.DatabaseType, &drop.Environment,
		&drop.SchemaName, &drop.TableName, &request, &drop.RequestedBy, &requestedAt, &drop.LeaseOwner, &drop.LeaseToken, &heartbeat,
		&drop.CreatedAt, &drop.UpdatedAt); err != nil {
		return nil, err
	}
	drop.Request = storage.PendingDropRequest(request)
	drop.RequestedAt = scannedTime(requestedAt)
	drop.LeaseHeartbeat = scannedTime(heartbeat)
	return &drop, nil
}

func scanPendingDropTarget(row pendingDropScanner) (*storage.PendingDropTarget, error) {
	var target storage.PendingDropTarget
	var targetState string
	var quarantinedAt, outcomeAt, prunedAt sql.NullTime
	if err := row.Scan(&target.ID, &target.PendingDropID, &target.Deployment, &target.Target, &target.OperationKey, &target.SourceNamespace,
		&target.QuarantineNamespace, &target.QuarantineTable, &quarantinedAt, &target.RetentionSeconds, &targetState, &target.Outcome, &outcomeAt, &prunedAt,
		&target.CreatedAt, &target.UpdatedAt); err != nil {
		return nil, err
	}
	target.State = storage.PendingDropTargetState(targetState)
	target.QuarantinedAt = scannedTime(quarantinedAt)
	target.OutcomeAt = scannedTime(outcomeAt)
	target.RecordPrunedAt = scannedTime(prunedAt)
	return &target, nil
}

// utcNullTime returns t in UTC for a write, or NULL when t is unset.
func utcNullTime(t *time.Time) sql.NullTime {
	if t == nil {
		return sql.NullTime{}
	}
	return sql.NullTime{Time: t.UTC(), Valid: true}
}

// scannedTime returns a scanned nullable time, or nil when it is NULL.
func scannedTime(t sql.NullTime) *time.Time {
	if !t.Valid {
		return nil
	}
	v := t.Time
	return &v
}
