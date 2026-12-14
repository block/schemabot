// apply_logs.go implements ApplyLogStore for audit and debugging log entries.
// Captures state transitions, errors, and progress events during applies.
package sqlstore

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"time"

	"github.com/block/schemabot/pkg/storage"
	"github.com/block/spirit/pkg/utils"
)

// applyLogColumns lists all columns for SELECT queries.
const applyLogColumns = `id, apply_id, task_id, apply_operation_id, level, event_type, source, message,
	old_state, new_state, metadata, created_at`

// applyLogStore implements storage.ApplyLogStore using MySQL.
type applyLogStore struct {
	db       *rebindDB
	dialect  Dialect
	identity identityInserter
	// afterPurgeSelect lets a test act between the two statements of a purge
	// batch, to pin the guard the DELETE carries. It is nil outside tests.
	afterPurgeSelect func()
}

// applyLogLeasedAppendStatement renders Append's statement for a caller holding
// the apply lease. It binds the ten inserted columns, then the apply ID, then
// the lease token. The row is selected from the leased applies row, so a
// displaced driver's statement selects nothing and inserts nothing; the token
// check goes through LeaseSourceFence so it serializes against a concurrent
// steal instead of passing against a token the statement's snapshot still
// holds, at whatever isolation level the storage session runs.
func applyLogLeasedAppendStatement(d Dialect) string {
	return "INSERT INTO apply_logs (apply_id, task_id, apply_operation_id, level, event_type, source, message, old_state, new_state, metadata) " +
		"SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ? FROM applies a WHERE a.id = ? AND " + d.LeaseSourceFence("applies", "a", "id", "lease_token")
}

// Append adds a new log entry.
func (s *applyLogStore) Append(ctx context.Context, log *storage.ApplyLog) error {
	lease, hasLease, err := applyLeaseFromContext(ctx, log.ApplyID)
	if err != nil {
		return err
	}
	if log.ApplyOperationID == nil && !log.ApplyWide {
		log.ApplyOperationID = drivingOperationID(ctx, log.ApplyID)
	}
	// Default source to schemabot if not set
	source := log.Source
	if source == "" {
		source = storage.LogSourceSchemaBot
	}
	message := storedMessage(ctx, "apply_logs.message", log.Message, func() []any {
		return []any{"level", log.Level, "event_type", log.EventType, "source", source}
	})

	if hasLease {
		id, inserted, err := s.identity.InsertGuardedID(ctx, s.db, applyLogLeasedAppendStatement(s.dialect),
			log.ApplyID, nullInt64Ptr(log.TaskID), nullInt64Ptr(log.ApplyOperationID), log.Level, log.EventType, source, message,
			nullString(log.OldState), nullString(log.NewState), nullJSON(log.Metadata),
			lease.ApplyID, lease.Token,
		)
		if err != nil {
			return fmt.Errorf("append apply log for apply %d: %w", log.ApplyID, err)
		}
		if !inserted {
			if err := ensureApplyLeaseStillOwned(ctx, s.db, lease); err != nil {
				return err
			}
			return fmt.Errorf("append apply log for apply %d matched no rows despite current lease", log.ApplyID)
		}
		log.ID = id
		return nil
	}

	id, err := s.identity.InsertID(ctx, s.db, `
		INSERT INTO apply_logs (
			apply_id, task_id, apply_operation_id, level, event_type, source, message,
			old_state, new_state, metadata
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`,
		log.ApplyID, nullInt64Ptr(log.TaskID), nullInt64Ptr(log.ApplyOperationID), log.Level, log.EventType, source, message,
		nullString(log.OldState), nullString(log.NewState), nullJSON(log.Metadata),
	)
	if err != nil {
		return err
	}
	log.ID = id

	return nil
}

// drivingOperationID returns the operation whose drive is writing to applyID,
// read off the operation lease on ctx: an operation-scoped drive carries its
// operation's lease for every write it makes. Nil when ctx carries no
// operation lease, or one for another apply.
func drivingOperationID(ctx context.Context, applyID int64) *int64 {
	lease, ok := storage.OperationLeaseFromContext(ctx)
	if !ok || lease.ApplyID != applyID || lease.OperationID <= 0 {
		return nil
	}
	id := lease.OperationID
	return &id
}

// GetByApply returns all logs for an apply, ordered by created_at ascending.
// Ties on created_at are broken by id so entries keep their insertion order.
func (s *applyLogStore) GetByApply(ctx context.Context, applyID int64) ([]*storage.ApplyLog, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+applyLogColumns+`
		FROM apply_logs
		WHERE apply_id = ?
		ORDER BY created_at ASC, id ASC
	`, applyID)
	if err != nil {
		return nil, err
	}
	defer utils.CloseAndLog(rows)

	return scanApplyLogs(rows)
}

// GetRecentByApply returns the newest limit logs for an apply, ordered by
// created_at ascending. Ties on created_at (second precision) are broken by
// id so entries keep their insertion order.
func (s *applyLogStore) GetRecentByApply(ctx context.Context, applyID int64, limit int) ([]*storage.ApplyLog, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+applyLogColumns+`
		FROM apply_logs
		WHERE apply_id = ?
		ORDER BY created_at DESC, id DESC
		LIMIT ?
	`, applyID, limit)
	if err != nil {
		return nil, err
	}
	defer utils.CloseAndLog(rows)

	logs, err := scanApplyLogs(rows)
	if err != nil {
		return nil, err
	}
	slices.Reverse(logs)
	return logs, nil
}

// List returns the newest Limit logs matching the filter criteria, ordered by
// created_at ascending so the result reads chronologically. Ties on created_at
// (second precision) are broken by id so entries keep their insertion order.
// Callers rendering a bounded tail (like the CLI logs command) need the newest
// entries — a long-running apply accumulates far more log rows than the window.
func (s *applyLogStore) List(ctx context.Context, filter storage.ApplyLogFilter) ([]*storage.ApplyLog, error) {
	// Build query with filters
	query := `
		SELECT ` + applyLogColumns + `
		FROM apply_logs
		WHERE apply_id = ?
	`
	args := []any{filter.ApplyID}

	if filter.TaskID != nil {
		query += " AND task_id = ?"
		args = append(args, *filter.TaskID)
	}
	if len(filter.OperationIDs) > 0 {
		// An entry belongs to an operation when its drive wrote it, or when it
		// is about one of the operation's tasks: a task-scoped entry written
		// outside the operation's drive still names the task. An entry that
		// names neither is about the whole apply, and so about every operation.
		marks := placeholders(len(filter.OperationIDs))
		query += " AND (apply_operation_id IN (" + marks + ") OR task_id IN (SELECT id FROM tasks WHERE apply_operation_id IN (" + marks + ")) OR (apply_operation_id IS NULL AND task_id IS NULL))"
		for range 2 {
			for _, id := range filter.OperationIDs {
				args = append(args, id)
			}
		}
	}
	if filter.Level != "" {
		query += " AND level = ?"
		args = append(args, filter.Level)
	}
	if filter.EventType != "" {
		query += " AND event_type = ?"
		args = append(args, filter.EventType)
	}

	query += " ORDER BY created_at DESC, id DESC"

	limit := filter.Limit
	if limit <= 0 {
		limit = 100
	}
	query += " LIMIT ?"
	args = append(args, limit)

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer utils.CloseAndLog(rows)

	logs, err := scanApplyLogs(rows)
	if err != nil {
		return nil, err
	}
	slices.Reverse(logs)
	return logs, nil
}

// undrivenSettledApply renders the test that no driver holds a fresh lease on
// the apply aliased a: neither the apply's own lease nor any of its operations'.
// Under a rollout, one deployment's failure settles the apply while a sibling
// deployment is still driven and still appending log entries (RC-2), so a
// settled state and an old completed_at do not show that the logs stopped
// changing.
func undrivenSettledApply(d Dialect) string {
	staleCutoff := d.RelativeTime(TimestampPrecisionDefault, BeforeCurrentTime,
		LiteralIntervalAmount(uint64(storage.ApplyLeaseStaleAfter.Microseconds())), IntervalMicrosecond)
	return fmt.Sprintf("(a.lease_owner = '' OR a.updated_at < %s) AND %s", staleCutoff, undrivenApplyGateCorrelatedOn(d, "a.id"))
}

// settledApplyLogEligibility renders the test, on the apply aliased a, that
// decides whether the log entries of an apply may be deleted: the apply is
// settled, it completed more than age ago on the database clock, and no driver
// holds a fresh lease on it. It returns the test and the settled states it
// binds, in placeholder order. Deleting and counting both build their
// statements from it, so a dry run reports what a real pass could delete.
func settledApplyLogEligibility(d Dialect, age time.Duration) (string, []any) {
	cutoff := d.RelativeTime(TimestampPrecisionDefault, BeforeCurrentTime,
		LiteralIntervalAmount(uint64(age.Microseconds())), IntervalMicrosecond)
	settled := settledApplyStates()
	eligible := `a.state IN (` + placeholders(len(settled)) + `) AND a.completed_at < ` + cutoff + `
		AND ` + undrivenSettledApply(d)
	return eligible, stringArgs(settled)
}

// settledApplyLogPageQuery renders the statement that selects one page of apply
// log ids, each with the completed_at, state, and id of its apply, belonging to
// applies that pass the eligibility test from settledApplyLogEligibility. When
// startAfterCursor is set, it also keeps only applies after a cursor. It binds
// the settled states the eligibility test supplies, then, when startAfterCursor
// is set, the cursor's completed_at three times, its state twice, and its apply
// id, then the page limit.
//
// The order is the parent apply's (completed_at, state, id), which is the order
// of the applies completed_at index: MySQL's InnoDB index on (completed_at,
// state) carries the primary key after them, and PostgreSQL's index on the same
// pair hands the rows over sorted by both, leaving only the apply id to sort
// within one (completed_at, state) group. So both databases read the page
// through that index, probe apply_logs by apply_id, and stop once the page is
// full. The apply id makes the order total, so applies that completed in the
// same second come in the same order on every call, and the entries of one apply
// are next to each other in the page. Ordering by the log id would let the
// database walk apply_logs from the start to avoid a sort, and a call that finds
// nothing left to delete would then scan the whole table, including the logs of
// stopped and recent applies. Ordering by (completed_at, id) without the state
// is no better: the index does not provide that order, so MySQL would read and
// sort every matching log before it could apply the limit.
//
// The cursor test keeps an apply that completed after the cursor's apply, or in
// the same instant with a later state, or in the same instant and state with a
// higher id. It leads with completed_at >= the cursor's so both databases start
// the index range at the cursor, and a call skips the applies before it instead
// of probing them. The test is spelled out column by column rather than as a
// row comparison because MySQL builds an index range from this form that
// starts exactly at the cursor, and does not from a row comparison, with which
// it can read every apply from the cursor to the cutoff and sort them.
func settledApplyLogPageQuery(eligible string, startAfterCursor bool) string {
	after := ""
	if startAfterCursor {
		after = `
			AND a.completed_at >= ?
			AND (a.completed_at > ?
				OR (a.completed_at = ? AND (a.state > ? OR (a.state = ? AND a.id > ?))))`
	}
	return `
		SELECT l.id, a.completed_at, a.state, a.id
		FROM apply_logs l
		JOIN applies a ON a.id = l.apply_id
		WHERE ` + eligible + after + `
		ORDER BY a.completed_at, a.state, a.id
		LIMIT ?
	`
}

// nextApplyLogPurgeCursor returns the cursor that follows a page whose entries'
// applies, in page order, are pageApplies. A page shorter than limit holds
// every eligible entry after the cursor, so the walk has finished with every
// apply in it. A full page can stop part way through its last apply, so the
// walk has finished only with the apply before that one, and with none when the
// page is all one apply.
func nextApplyLogPurgeCursor(after storage.ApplyLogPurgeCursor, pageApplies []storage.ApplyLogPurgeCursor, limit int) storage.ApplyLogPurgeCursor {
	if len(pageApplies) == 0 {
		return after
	}
	last := pageApplies[len(pageApplies)-1]
	if len(pageApplies) < limit {
		return last
	}
	for i := len(pageApplies) - 1; i >= 0; i-- {
		if pageApplies[i].ApplyID != last.ApplyID {
			return pageApplies[i]
		}
	}
	return after
}

// DeleteForSettledAppliesOlderThan deletes at most limit log entries of applies
// that settled more than age ago, and returns how many it deleted. It takes the
// applies that settled longest ago first, and makes no promise about the order
// of one apply's entries. Only the states in state.SettledApplyStates count as
// settled. A stopped apply can be resumed and an in-flight apply is still
// writing, so their entries stay however old they are, and so do the entries of
// an apply with no completed_at. An apply a driver still holds a fresh lease
// on, on the apply or on any of its operations, keeps its entries too: a
// sibling deployment can still be writing after another one settled the apply.
//
// The cutoff is rendered as database-clock SQL rather than computed from the
// caller's time.Now(), so the same age cuts at the same instant on every pod.
// An apply is dated by completed_at, which the applies idx_completed_at_state
// index serves; the state test is a residual filter.
//
// A batch is two statements because MySQL rejects LIMIT inside an IN subquery
// and PostgreSQL has no DELETE ... LIMIT: select a page of entry ids (see
// settledApplyLogPageQuery for why the page is ordered by the parent), then
// delete by id. The DELETE repeats the settled and cutoff tests on the parent
// apply and the lease test, so an entry whose apply stopped being settled or
// was claimed between the two statements is not deleted.
//
// The page starts after the cursor after, and the returned cursor names the
// last apply this call finished with (see nextApplyLogPurgeCursor), so a run of
// calls walks the settled applies once instead of probing every apply an
// earlier call already emptied. On an error the cursor comes back unchanged.
func (s *applyLogStore) DeleteForSettledAppliesOlderThan(ctx context.Context, age time.Duration, limit int, after storage.ApplyLogPurgeCursor) (int64, storage.ApplyLogPurgeCursor, error) {
	if age.Microseconds() <= 0 {
		return 0, after, fmt.Errorf("delete apply logs of settled applies: age must be positive, got %s", age)
	}
	if limit <= 0 {
		return 0, after, fmt.Errorf("delete apply logs of settled applies: limit must be positive, got %d", limit)
	}
	if limit > storage.MaxApplyLogPurgeBatch {
		return 0, after, fmt.Errorf("delete apply logs of settled applies: limit %d is above the largest batch, %d", limit, storage.MaxApplyLogPurgeBatch)
	}

	eligible, eligibleArgs := settledApplyLogEligibility(s.dialect, age)

	selectArgs := slices.Clone(eligibleArgs)
	if !after.IsStart() {
		selectArgs = append(selectArgs,
			after.CompletedAt, after.CompletedAt, after.CompletedAt, after.State, after.State, after.ApplyID)
	}
	selectArgs = append(selectArgs, limit)
	rows, err := s.db.QueryContext(ctx, settledApplyLogPageQuery(eligible, !after.IsStart()), selectArgs...)
	if err != nil {
		return 0, after, fmt.Errorf("select apply logs of applies settled more than %s ago: %w", age, err)
	}
	defer utils.CloseAndLog(rows)
	ids := make([]any, 0, limit)
	pageApplies := make([]storage.ApplyLogPurgeCursor, 0, limit)
	for rows.Next() {
		var id int64
		var apply storage.ApplyLogPurgeCursor
		if err := rows.Scan(&id, &apply.CompletedAt, &apply.State, &apply.ApplyID); err != nil {
			return 0, after, fmt.Errorf("scan apply log id: %w", err)
		}
		ids = append(ids, id)
		pageApplies = append(pageApplies, apply)
	}
	if err := rows.Err(); err != nil {
		return 0, after, fmt.Errorf("iterate apply log ids: %w", err)
	}
	if len(ids) == 0 {
		return 0, after, nil
	}
	if s.afterPurgeSelect != nil {
		s.afterPurgeSelect()
	}

	deleteArgs := make([]any, 0, len(ids)+len(eligibleArgs))
	deleteArgs = append(deleteArgs, ids...)
	deleteArgs = append(deleteArgs, eligibleArgs...)
	result, err := s.db.ExecContext(ctx, `
		DELETE FROM apply_logs
		WHERE id IN (`+placeholders(len(ids))+`)
			AND EXISTS (
				SELECT 1 FROM applies a
				WHERE a.id = apply_logs.apply_id
					AND `+eligible+`
			)
	`, deleteArgs...)
	if err != nil {
		return 0, after, fmt.Errorf("delete %d apply logs of applies settled more than %s ago: %w", len(ids), age, err)
	}
	deleted, err := result.RowsAffected()
	if err != nil {
		return 0, after, fmt.Errorf("read deleted apply logs rows affected: %w", err)
	}
	return deleted, nextApplyLogPurgeCursor(after, pageApplies, limit), nil
}

// settledApplyLogCountQuery renders the statement that counts the apply log
// entries belonging to applies that pass the eligibility test from
// settledApplyLogEligibility, the same test settledApplyLogPageQuery renders.
//
// The statement selects from applies alone and counts each eligible apply's
// entries in a subquery correlated on the apply id, rather than joining the two
// tables. A join leaves the planner free to read apply_logs first, and
// PostgreSQL does: it scans every log entry, those of recent and stopped
// applies included, and hashes them against the eligible applies. With the
// subquery both databases read applies through the completed_at index and
// probe apply_logs by apply_id once per eligible apply, so the count reads the
// entries it counts and no others. COALESCE turns the SUM over no applies into
// zero.
func settledApplyLogCountQuery(eligible string) string {
	return `
		SELECT COALESCE(SUM((SELECT COUNT(*) FROM apply_logs l WHERE l.apply_id = a.id)), 0)
		FROM applies a
		WHERE ` + eligible + `
	`
}

// CountForSettledAppliesOlderThan counts the log entries
// DeleteForSettledAppliesOlderThan may delete for the same age, using the same
// eligibility test, so a dry run reports what a real pass could remove. The
// figure is an estimate as of the statement: applies keep settling and leases
// come and go, so a later pass can remove more or fewer entries.
//
// It is one count over every eligible entry, with no limit, so on a deployment
// that has never purged it reads every entry of the backlog, though no entry of
// an apply it keeps (see settledApplyLogCountQuery). On a deployment's first
// purge, when most applies are eligible, it probes apply_logs once per apply
// and so can run past its deadline. A caller bounds it with a deadline and
// reads a deadline error as a count that is unavailable, never as zero.
func (s *applyLogStore) CountForSettledAppliesOlderThan(ctx context.Context, age time.Duration) (int64, error) {
	if age.Microseconds() <= 0 {
		return 0, fmt.Errorf("count apply logs of settled applies: age must be positive, got %s", age)
	}

	eligible, eligibleArgs := settledApplyLogEligibility(s.dialect, age)
	var count int64
	err := s.db.QueryRowContext(ctx, settledApplyLogCountQuery(eligible), eligibleArgs...).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("count apply logs of applies settled more than %s ago: %w", age, err)
	}
	return count, nil
}

// scanApplyLogs scans multiple apply log rows.
func scanApplyLogs(rows *sql.Rows) ([]*storage.ApplyLog, error) {
	var logs []*storage.ApplyLog
	for rows.Next() {
		log, err := scanApplyLogInto(rows)
		if err != nil {
			return nil, err
		}
		logs = append(logs, log)
	}
	return logs, rows.Err()
}

// scanApplyLogInto scans apply log data from a scanner.
func scanApplyLogInto(s scanner) (*storage.ApplyLog, error) {
	var log storage.ApplyLog
	var taskID, operationID sql.NullInt64
	var oldState, newState sql.NullString
	var metadata []byte

	err := s.Scan(
		&log.ID, &log.ApplyID, &taskID, &operationID, &log.Level, &log.EventType, &log.Source, &log.Message,
		&oldState, &newState, &metadata, &log.CreatedAt,
	)
	if err != nil {
		return nil, err
	}

	if taskID.Valid {
		log.TaskID = &taskID.Int64
	}
	if operationID.Valid {
		log.ApplyOperationID = &operationID.Int64
	}
	if oldState.Valid {
		log.OldState = oldState.String
	}
	if newState.Valid {
		log.NewState = newState.String
	}
	log.Metadata = metadata

	return &log, nil
}
