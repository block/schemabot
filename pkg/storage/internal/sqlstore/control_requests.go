package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/block/schemabot/pkg/namedlock"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/spirit/pkg/utils"
)

const controlRequestColumns = `id, apply_id, operation, status,
	requested_by, error_message, metadata, completed_at, created_at, updated_at, revision`

type controlRequestStore struct {
	db         *rebindDB
	identity   identityInserter
	classifier ErrorClassifier
	dialect    Dialect
	locker     namedlock.Locker
}

// strandedControlRequestReaperLockName is the advisory lock that elects one
// stranded control-request reaper per pass. Instance-wide, like the other
// reaper locks: the sweep scans every apply's requests in one pass.
const strandedControlRequestReaperLockName = "schemabot_stranded_control_request_reaper"

// strandedControlRequestSweep identifies the stranded control-request sweep to
// the shared election wrapper.
var strandedControlRequestSweep = strandedSweep{
	lockName: strandedControlRequestReaperLockName,
	busy:     storage.ErrStrandedControlRequestReaperBusy,
	subject:  "stranded control requests",
}

// ListStrandedPending elects one reaper per pass and lists under the lock. See
// storage.ControlRequestStore for the contract.
func (s *controlRequestStore) ListStrandedPending(ctx context.Context, limit int) ([]*storage.StrandedControlRequest, error) {
	return reapUnderElection(ctx, s.db, s.locker, strandedControlRequestSweep,
		func(ctx context.Context) ([]*storage.StrandedControlRequest, error) {
			return s.listStrandedPending(ctx, limit)
		})
}

// listStrandedPending lists pending control requests on settled, quiescent,
// unleased applies without electing a reaper. ListStrandedPending is the entry
// point that holds the lock; this is separate so the listing itself can be
// exercised on its own.
//
// It shares the operation sweep's parent gate and quiescence window: a drive
// that has just settled an apply may still be running its own post-drive
// settlement, and the window keeps the reaper's answer from racing it. The
// lease gate is apply-granular because a control request belongs to the apply
// rather than to one operation: under a fan-out rollout a sibling drive holding
// only an operation lease is still a drive of this apply, and its post-drive
// settlement is the one that should answer the request.
func (s *controlRequestStore) listStrandedPending(ctx context.Context, limit int) ([]*storage.StrandedControlRequest, error) {
	if limit <= 0 {
		return nil, fmt.Errorf("list stranded control requests: limit must be positive, got %d", limit)
	}

	parentGate, parentGateArgs := strandedParentGate(s.dialect, "apply_control_requests.apply_id", strandedParentQuiescence)

	selectArgs := []any{storage.ControlRequestPending}
	selectArgs = append(selectArgs, parentGateArgs...)
	selectArgs = append(selectArgs, limit)
	rows, err := s.db.QueryContext(ctx, fmt.Sprintf(`
		SELECT %s
		FROM apply_control_requests
		WHERE status = ?
			AND %s
			AND %s
		ORDER BY created_at, id
		LIMIT ?
	`, controlRequestColumns, parentGate,
		undrivenApplyGateCorrelatedOn(s.dialect, "apply_control_requests.apply_id")), selectArgs...)
	if err != nil {
		return nil, fmt.Errorf("query stranded control requests: %w", err)
	}
	defer utils.CloseAndLog(rows)

	var stranded []*storage.ApplyControlRequest
	for rows.Next() {
		req, err := scanControlRequest(rows)
		if err != nil {
			return nil, fmt.Errorf("scan stranded control request: %w", err)
		}
		stranded = append(stranded, req)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read stranded control requests: %w", err)
	}
	if len(stranded) == 0 {
		return nil, nil
	}

	applyIDs := make([]int64, 0, len(stranded))
	for _, req := range stranded {
		applyIDs = append(applyIDs, req.ApplyID)
	}
	parents, err := loadSettledParents(ctx, s.db, applyIDs, "stranded control requests")
	if err != nil {
		return nil, err
	}

	listed := make([]*storage.StrandedControlRequest, 0, len(stranded))
	for _, req := range stranded {
		parent, ok := parents[req.ApplyID]
		if !ok {
			// The scan selects only requests whose settled apply exists, so the
			// apply was removed between the scan and the parent read. SchemaBot
			// never deletes an apply, so this was a delete from outside SchemaBot.
			// There is no apply to answer for, so the request stays as it is.
			slog.WarnContext(ctx, "apply disappeared between the stranded control request scan and the parent read; the request is left unchanged",
				"control_request_id", req.ID, "operation", req.Operation, "requested_by", req.RequestedBy)
			continue
		}
		listed = append(listed, &storage.StrandedControlRequest{Request: req, Apply: parent})
	}
	return listed, nil
}

func (s *controlRequestStore) RequestPending(ctx context.Context, req *storage.ApplyControlRequest) (*storage.ApplyControlRequest, bool, error) {
	return s.requestPendingWithRetry(ctx, req, "", "")
}

// RequestPendingCommand is RequestPending that leaves a settled row carrying
// req's command as it is. See storage.ControlRequestStore.
func (s *controlRequestStore) RequestPendingCommand(ctx context.Context, req *storage.ApplyControlRequest) (*storage.ApplyControlRequest, bool, error) {
	commandID, err := req.ControlCommandID()
	if err != nil {
		return nil, false, fmt.Errorf("request control request for apply %d operation %s: %w", req.ApplyID, req.Operation, err)
	}
	return s.requestPendingWithRetry(ctx, req, "", commandID)
}

// RequestPendingSuperseding is RequestPending with the superseded operation's
// pending request completed in the same transaction. See
// storage.ControlRequestStore.
func (s *controlRequestStore) RequestPendingSuperseding(ctx context.Context, req *storage.ApplyControlRequest, superseded storage.ControlOperation) (*storage.ApplyControlRequest, bool, error) {
	if superseded == "" {
		return nil, false, fmt.Errorf("request control request for apply %d operation %s: superseded operation is required", req.ApplyID, req.Operation)
	}
	if superseded == req.Operation {
		return nil, false, fmt.Errorf("request control request for apply %d operation %s: a request cannot supersede its own operation", req.ApplyID, req.Operation)
	}
	return s.requestPendingWithRetry(ctx, req, superseded, "")
}

// requestPendingWithRetry records req, completing superseded's pending request
// in the same transaction when superseded is set, and leaving a settled row
// that carries commandID as it is when commandID is set.
func (s *controlRequestStore) requestPendingWithRetry(ctx context.Context, req *storage.ApplyControlRequest, superseded storage.ControlOperation, commandID string) (*storage.ApplyControlRequest, bool, error) {
	var controlReq *storage.ApplyControlRequest
	var alreadyPending bool
	op := fmt.Sprintf("request control request for apply %d operation %s", req.ApplyID, req.Operation)
	err := withLockRetry(ctx, s.classifier, op, func() error {
		var attemptErr error
		controlReq, alreadyPending, attemptErr = s.requestPending(ctx, req, superseded, commandID)
		if attemptErr == nil || !s.classifier.IsDuplicateKey(attemptErr) {
			return attemptErr
		}

		slog.DebugContext(ctx, "retrying control request after duplicate insert",
			"apply_id", req.ApplyID,
			"operation", req.Operation)

		// requestPending opens its transaction at READ COMMITTED. The unique key
		// on apply_id + operation is the durable guard when two first-time
		// callers both observe no row and race to insert. Re-read once so the
		// losing insert returns the winning row as "already requested"; if the
		// re-read also fails, return that storage error instead of hiding an
		// unexpected conflict.
		controlReq, alreadyPending, attemptErr = s.requestPending(ctx, req, superseded, commandID)
		if attemptErr != nil {
			return fmt.Errorf("retry control request after duplicate insert for apply %d operation %s: %w", req.ApplyID, req.Operation, attemptErr)
		}
		return nil
	})
	if err != nil {
		return nil, false, err
	}
	return controlReq, alreadyPending, nil
}

// markResumed records when a start request resumes a stopped apply. A stopped
// apply holds no driver, so a resumed one queues for drivers behind every
// deferred apply that started while it was stopped (deferredCutoverQueueSQL).
// A start against an apply that is not stopped resumes nothing and leaves its
// place alone. The write keeps updated_at, the apply's heartbeat, as it was:
// recording a request is not a driver touching the apply.
func markResumed(ctx context.Context, tx *rebindTx, req *storage.ApplyControlRequest) error {
	if req.Operation != storage.ControlOperationStart {
		return nil
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE applies SET resumed_at = NOW(), updated_at = updated_at
		WHERE id = ? AND state = ?
	`, req.ApplyID, state.Apply.Stopped); err != nil {
		return fmt.Errorf("record resume of stopped apply %d: %w", req.ApplyID, err)
	}
	return nil
}

// recordJoiningCommand records commandID on the pending request it joins, under
// the row lock requestPending holds, when it is the latest command to reach the
// request (ApplyControlRequest.JoinedByControlCommand). Once the request
// settles, a re-send of the joining command then finds it settled instead of
// re-arming it, as a re-send of the command that created it does. A command
// that asks for other operations than the pending request is bound to is not
// joining it: the caller refuses that command (a cutover for another operation
// of the apply), so recording it would later answer its re-send with an
// outcome it never had. It returns the request as it now stands.
func (s *controlRequestStore) recordJoiningCommand(ctx context.Context, tx *rebindTx, pending, req *storage.ApplyControlRequest, commandID string) (*storage.ApplyControlRequest, error) {
	if commandID == "" {
		// A request that names no command, such as one from the CLI, has
		// nothing to record; the pending request answers it as it stands.
		return pending, nil
	}
	pendingFor, err := pending.CutoverOperationIDs()
	if err != nil {
		return nil, fmt.Errorf("read the operations of pending control request for apply %d operation %s: %w", pending.ApplyID, pending.Operation, err)
	}
	requestedFor, err := req.CutoverOperationIDs()
	if err != nil {
		return nil, fmt.Errorf("read the operations command %s asks for on apply %d operation %s: %w", commandID, req.ApplyID, req.Operation, err)
	}
	if !slices.Equal(pendingFor, requestedFor) {
		slog.DebugContext(ctx, "command asks for other operations than the pending control request; not recording it, since the caller refuses it",
			"apply_id", pending.ApplyID, "operation", pending.Operation, "command_id", commandID,
			"pending_for_operations", pendingFor, "requested_for_operations", requestedFor)
		return pending, nil
	}
	// The row is locked and was read in this transaction, so its revision is
	// the one observed and recording cannot find it moved.
	outcome, err := recordCommandOnRequest(ctx, tx, pending, pending.Revision, commandID)
	if err != nil {
		return nil, err
	}
	switch outcome {
	case storage.CommandRecorded:
		slog.DebugContext(ctx, "recorded the latest command to join a pending control request",
			"apply_id", pending.ApplyID, "operation", pending.Operation, "command_id", commandID)
		return s.getByIDForUpdate(ctx, tx, pending.ID)
	case storage.CommandKept:
		recorded, err := pending.ControlCommandID()
		if err != nil {
			return nil, fmt.Errorf("read the command of pending control request for apply %d operation %s: %w", pending.ApplyID, pending.Operation, err)
		}
		// The recorded command is this one, a later one from the same
		// origin, or one with no order against it (TakesControlCommand).
		// Only the first two answer this command once the request settles.
		slog.DebugContext(ctx, "pending control request keeps its recorded command; the joining command is the same, earlier, or has no order against it",
			"apply_id", pending.ApplyID, "operation", pending.Operation, "command_id", commandID, "recorded_command_id", recorded)
		return pending, nil
	default:
		return nil, fmt.Errorf("record command %s on pending control request for apply %d operation %s: unexpected outcome %q under the row lock", commandID, pending.ApplyID, pending.Operation, outcome)
	}
}

// RecordCommandOnObserved records a command on the request the caller observed
// at a revision. See storage.ControlRequestStore.
func (s *controlRequestStore) RecordCommandOnObserved(ctx context.Context, applyID int64, operation storage.ControlOperation, observed int64, commandID string) (storage.CommandRecord, error) {
	var record storage.CommandRecord
	err := withLockRetry(ctx, s.classifier, fmt.Sprintf("record command %s on %s control request for apply %d", commandID, operation, applyID), func() error {
		var attemptErr error
		record, attemptErr = s.recordCommandOnObserved(ctx, applyID, operation, observed, commandID)
		return attemptErr
	})
	if err != nil {
		return storage.CommandRecord{}, err
	}
	return record, nil
}

func (s *controlRequestStore) recordCommandOnObserved(ctx context.Context, applyID int64, operation storage.ControlOperation, observed int64, commandID string) (storage.CommandRecord, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return storage.CommandRecord{}, fmt.Errorf("begin record of command %s on %s control request for apply %d: %w", commandID, operation, applyID, err)
	}
	defer rollbackTx(ctx, tx, "record command on observed control request")

	req, err := s.getByApplyOperationForUpdate(ctx, tx, applyID, operation)
	if err != nil {
		return storage.CommandRecord{}, err
	}
	if req == nil {
		return storage.CommandRecord{Outcome: storage.CommandRequestMissing}, nil
	}
	outcome, err := recordCommandOnRequest(ctx, tx, req, observed, commandID)
	if err != nil {
		return storage.CommandRecord{}, err
	}
	if outcome == storage.CommandRecorded {
		req, err = s.getByIDForUpdate(ctx, tx, req.ID)
		if err != nil {
			return storage.CommandRecord{}, err
		}
	}
	if err := tx.Commit(); err != nil {
		return storage.CommandRecord{}, fmt.Errorf("commit record of command %s on %s control request for apply %d: %w", commandID, operation, applyID, err)
	}
	return storage.CommandRecord{Outcome: outcome, Request: req}, nil
}

// recordCommandOnRequest is the one write that records commandID on the control
// request req, which the caller holds under its row lock after observing it at
// revision observed. A request at another revision was re-armed by a later
// command and is left as it is. Otherwise the command is recorded when it is
// the latest to reach the request (ApplyControlRequest.TakesControlCommand),
// whatever the request's status, so a command that reaches a request that
// settled since it was read still finds it settled on a re-send.
//
// The request keeps its status and revision: the driver that settles it settles
// the same request, which now answers one more command. updated_at = updated_at
// keeps the column's ON UPDATE default from stamping this as a new request. The
// write repeats the revision condition, so a row that moved despite the lock
// is reported as an error and never overwritten.
func recordCommandOnRequest(ctx context.Context, tx *rebindTx, req *storage.ApplyControlRequest, observed int64, commandID string) (storage.CommandRecordOutcome, error) {
	if req.Revision != observed {
		slog.DebugContext(ctx, "control request was re-armed since the command read it; not recording the command on it",
			"apply_id", req.ApplyID, "operation", req.Operation, "command_id", commandID,
			"observed_revision", observed, "revision", req.Revision)
		return storage.CommandRevisionMoved, nil
	}
	take, err := req.TakesControlCommand(commandID)
	if err != nil {
		return "", fmt.Errorf("read the command of %s control request for apply %d: %w", req.Operation, req.ApplyID, err)
	}
	if !take {
		return storage.CommandKept, nil
	}
	metadata, err := storage.WithControlCommandID(req.Metadata, commandID)
	if err != nil {
		return "", fmt.Errorf("record command %s on %s control request for apply %d: %w", commandID, req.Operation, req.ApplyID, err)
	}
	result, err := tx.ExecContext(ctx, `
		UPDATE apply_control_requests
		SET metadata = ?, updated_at = updated_at
		WHERE id = ? AND revision = ?
	`, nullJSON(metadata), req.ID, observed)
	if err != nil {
		return "", fmt.Errorf("record command %s on %s control request for apply %d: %w", commandID, req.Operation, req.ApplyID, err)
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return "", fmt.Errorf("read rows recording command %s on %s control request for apply %d: %w", commandID, req.Operation, req.ApplyID, err)
	}
	// MySQL counts changed rows, not matched ones, unless the connection sets
	// clientFoundRows, so a write that leaves the row as it was reports 0.
	// That never happens here: TakesControlCommand is true only for a command
	// other than the one recorded, so the metadata always changes, and 0 means
	// the row moved.
	if rows != 1 {
		return "", fmt.Errorf("record command %s on %s control request for apply %d: the request changed under its row lock", commandID, req.Operation, req.ApplyID)
	}
	return storage.CommandRecorded, nil
}

// rearmMetadata is the metadata a settled request is re-armed with. A re-arm
// that names its command records it. One that names none, such as a retry from
// the CLI, keeps the command the request already carries, so a later re-send
// of that command still finds the request settled by it rather than re-arming
// it a second time.
func rearmMetadata(settled *storage.ApplyControlRequest, metadata []byte, commandID string) ([]byte, error) {
	if commandID != "" {
		return metadata, nil
	}
	recorded, err := settled.ControlCommandID()
	if err != nil {
		return nil, fmt.Errorf("read the command of control request for apply %d operation %s: %w", settled.ApplyID, settled.Operation, err)
	}
	if recorded == "" {
		return metadata, nil
	}
	carried, err := storage.WithControlCommandID(metadata, recorded)
	if err != nil {
		return nil, fmt.Errorf("keep command %s when re-arming control request for apply %d operation %s: %w", recorded, settled.ApplyID, settled.Operation, err)
	}
	return carried, nil
}

func (s *controlRequestStore) requestPending(ctx context.Context, req *storage.ApplyControlRequest, superseded storage.ControlOperation, commandID string) (*storage.ApplyControlRequest, bool, error) {
	metadata := nullJSON(req.Metadata)
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, false, fmt.Errorf("begin control request transaction for apply %d operation %s: %w", req.ApplyID, req.Operation, err)
	}
	defer rollbackTx(ctx, tx, "request pending")

	// Share-lock the apply row before touching its requests, the order every
	// transaction that reads them under a lock takes. A row lock on the
	// existing requests cannot hold off the insert of a first request, so the
	// apply row is what serializes this intake with the start requeue, which
	// locks it for update: a cancel either commits before the requeue reads
	// the requests, which then see it pending and requeue nothing, or commits
	// after the requeue, which finds the rows pending for the cancel's sweep
	// to settle. An apply with no row has nothing to requeue, so its intake
	// proceeds as before.
	//
	// A start request may write the apply row (markResumed), so it takes the
	// row for update from the start. Two start requests that each held the
	// row shared would each wait for the other to let go before writing, and
	// the database would fail one of them as a deadlock.
	applyLock := "FOR SHARE"
	if req.Operation == storage.ControlOperationStart {
		applyLock = "FOR UPDATE"
	}
	var lockedApplyID int64
	if err := tx.QueryRowContext(ctx, `SELECT id FROM applies WHERE id = ? `+applyLock, req.ApplyID).Scan(&lockedApplyID); err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, false, fmt.Errorf("lock apply %d to record %s control request: %w", req.ApplyID, req.Operation, err)
	}

	if superseded != "" {
		if _, err := tx.ExecContext(ctx, `
			UPDATE apply_control_requests
			SET status = ?, completed_at = COALESCE(completed_at, NOW()), updated_at = NOW()
			WHERE apply_id = ? AND operation = ? AND status = ?
		`, storage.ControlRequestCompleted, req.ApplyID, superseded, storage.ControlRequestPending); err != nil {
			return nil, false, fmt.Errorf("complete pending %s control request for apply %d superseded by %s: %w", superseded, req.ApplyID, req.Operation, err)
		}
	}

	existing, err := s.getByApplyOperationForUpdate(ctx, tx, req.ApplyID, req.Operation)
	if err != nil {
		return nil, false, err
	}
	if existing != nil && existing.Status == storage.ControlRequestPending {
		joined, err := s.recordJoiningCommand(ctx, tx, existing, req, commandID)
		if err != nil {
			return nil, false, err
		}
		if err := tx.Commit(); err != nil {
			return nil, false, fmt.Errorf("commit pending control request read for apply %d operation %s: %w", req.ApplyID, req.Operation, err)
		}
		return joined, true, nil
	}
	if settledByCommand, err := existing.SettledByControlCommand(commandID); err != nil {
		return nil, false, fmt.Errorf("read the command of control request for apply %d operation %s: %w", req.ApplyID, req.Operation, err)
	} else if settledByCommand {
		if err := tx.Commit(); err != nil {
			return nil, false, fmt.Errorf("commit settled control request read for apply %d operation %s: %w", req.ApplyID, req.Operation, err)
		}
		slog.DebugContext(ctx, "control request already settled for this command; leaving it settled",
			"apply_id", req.ApplyID, "operation", req.Operation, "command_id", commandID, "status", existing.Status)
		return existing, false, nil
	}
	// A start or cutover this call records is admitted here, so it is
	// checked against the freeze epoch the change gate read. A request
	// already pending or settled was admitted before and returned above.
	if req.Operation == storage.ControlOperationStart || req.Operation == storage.ControlOperationCutover {
		if err := checkFreezeEpochGuard(ctx, tx); err != nil {
			return nil, false, fmt.Errorf("record %s control request for apply %d: %w", req.Operation, req.ApplyID, err)
		}
	}
	if req.Operation == storage.ControlOperationStart {
		if err := s.checkStartAfterLatestStop(ctx, tx, req.ApplyID); err != nil {
			return nil, false, err
		}
	}
	if err := markResumed(ctx, tx, req); err != nil {
		return nil, false, err
	}
	if existing != nil {
		rearmed, err := rearmMetadata(existing, req.Metadata, commandID)
		if err != nil {
			return nil, false, err
		}
		rearmed, err = keepLaterStopSentAt(existing, rearmed)
		if err != nil {
			return nil, false, err
		}
		_, err = tx.ExecContext(ctx, `
			UPDATE apply_control_requests
			SET status = ?, requested_by = ?, error_message = NULL, metadata = ?,
				completed_at = NULL, updated_at = NOW(), revision = revision + 1
			WHERE id = ?
		`, storage.ControlRequestPending, req.RequestedBy, nullJSON(rearmed), existing.ID)
		if err != nil {
			return nil, false, fmt.Errorf("reset control request for apply %d operation %s to pending: %w", req.ApplyID, req.Operation, err)
		}
		updated, err := s.getByIDForUpdate(ctx, tx, existing.ID)
		if err != nil {
			return nil, false, err
		}
		if err := tx.Commit(); err != nil {
			return nil, false, fmt.Errorf("commit reset control request for apply %d operation %s: %w", req.ApplyID, req.Operation, err)
		}
		return updated, false, nil
	}

	id, err := s.identity.InsertID(ctx, tx, `
		INSERT INTO apply_control_requests (
			apply_id, operation, status, requested_by, error_message, metadata
		) VALUES (?, ?, ?, ?, ?, ?)
	`,
		req.ApplyID, req.Operation, storage.ControlRequestPending,
		req.RequestedBy, nullString(req.ErrorMessage), metadata,
	)
	if err != nil {
		return nil, false, fmt.Errorf("create control request for apply %d operation %s: %w", req.ApplyID, req.Operation, err)
	}
	req.ID = id
	created, err := s.getByIDForUpdate(ctx, tx, id)
	if err != nil {
		return nil, false, err
	}
	if err := tx.Commit(); err != nil {
		return nil, false, fmt.Errorf("commit control request for apply %d operation %s: %w", req.ApplyID, req.Operation, err)
	}
	return created, false, nil
}

// StopQueuedStart records a stop against a stopped apply whose start no driver
// has acted on yet. See storage.ControlRequestStore.
func (s *controlRequestStore) StopQueuedStart(ctx context.Context, stop *storage.ApplyControlRequest, operationLease bool) (*storage.ApplyControlRequest, storage.QueuedStartStop, error) {
	if stop.Operation != storage.ControlOperationStop {
		return nil, "", fmt.Errorf("stop queued start for apply %d: request operation is %s, not stop", stop.ApplyID, stop.Operation)
	}
	var (
		recorded *storage.ApplyControlRequest
		outcome  storage.QueuedStartStop
	)
	err := withLockRetry(ctx, s.classifier, fmt.Sprintf("stop queued start for apply %d", stop.ApplyID), func() error {
		var attemptErr error
		recorded, outcome, attemptErr = s.stopQueuedStart(ctx, stop, operationLease)
		return attemptErr
	})
	if err != nil {
		return nil, "", err
	}
	return recorded, outcome, nil
}

// stopQueuedStart takes its locks in the order the claims that resume a stopped
// apply take theirs: the apply row, which the apply-level claim holds while it
// moves the apply to resuming, then the operation rows, which the operation
// claim holds while it moves one to resuming. Holding both means no claim can
// act on the start this transaction completes, and a claim that committed first
// is visible here.
func (s *controlRequestStore) stopQueuedStart(ctx context.Context, stop *storage.ApplyControlRequest, operationLease bool) (*storage.ApplyControlRequest, storage.QueuedStartStop, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, "", fmt.Errorf("begin stop queued start transaction for apply %d: %w", stop.ApplyID, err)
	}
	defer rollbackTx(ctx, tx, "stop queued start")

	var applyState string
	if err := tx.QueryRowContext(ctx, `SELECT state FROM applies WHERE id = ? FOR UPDATE`, stop.ApplyID).Scan(&applyState); err != nil {
		return nil, "", fmt.Errorf("lock apply %d to stop its queued start: %w", stop.ApplyID, err)
	}
	if !state.IsState(applyState, state.Apply.Stopped) {
		return nil, storage.QueuedStartApplyNotStopped, nil
	}

	start, err := s.getByApplyOperationForUpdate(ctx, tx, stop.ApplyID, storage.ControlOperationStart)
	if err != nil {
		return nil, "", err
	}
	if start == nil || start.Status != storage.ControlRequestPending {
		recorded, err := s.recordStopInEffectTx(ctx, tx, stop)
		if err != nil {
			return nil, "", err
		}
		if err := tx.Commit(); err != nil {
			return nil, "", fmt.Errorf("commit stop of already stopped apply %d: %w", stop.ApplyID, err)
		}
		return recorded, storage.QueuedStartNone, nil
	}

	claimed, err := lockOperationsAndFindClaimed(ctx, tx, stop.ApplyID)
	if err != nil {
		return nil, "", err
	}
	outcome := storage.QueuedStartWithdrawn
	if operationLease && claimed {
		outcome = storage.QueuedStartStopPending
	}

	if _, err := tx.ExecContext(ctx, `
		UPDATE apply_control_requests
		SET status = ?, completed_at = COALESCE(completed_at, NOW()), updated_at = NOW()
		WHERE id = ?
	`, storage.ControlRequestCompleted, start.ID); err != nil {
		return nil, "", fmt.Errorf("complete start control request for apply %d withdrawn by stop: %w", stop.ApplyID, err)
	}
	recorded, err := s.recordStopTx(ctx, tx, stop, outcome == storage.QueuedStartStopPending)
	if err != nil {
		return nil, "", err
	}
	if err := tx.Commit(); err != nil {
		return nil, "", fmt.Errorf("commit stop of queued start for apply %d: %w", stop.ApplyID, err)
	}
	return recorded, outcome, nil
}

// lockOperationsAndFindClaimed locks the apply's operation rows and reports
// whether any of them was claimed for a drive: every row of a stopped apply
// rests in pending, stopped, or a terminal state until a claim moves it on.
func lockOperationsAndFindClaimed(ctx context.Context, tx *rebindTx, applyID int64) (bool, error) {
	rows, err := tx.QueryContext(ctx, `SELECT state FROM apply_operations WHERE apply_id = ? FOR UPDATE`, applyID)
	if err != nil {
		return false, fmt.Errorf("lock operations of apply %d to stop its queued start: %w", applyID, err)
	}
	defer utils.CloseAndLog(rows)
	claimed := false
	for rows.Next() {
		var opState string
		if err := rows.Scan(&opState); err != nil {
			return false, fmt.Errorf("scan operation state of apply %d: %w", applyID, err)
		}
		if !state.IsTerminalApplyState(opState) && !state.IsState(opState, state.ApplyOperation.Pending) {
			claimed = true
		}
	}
	if err := rows.Err(); err != nil {
		return false, fmt.Errorf("read operations of apply %d: %w", applyID, err)
	}
	return claimed, nil
}

// recordStopTx writes the apply's stop request as pending or completed,
// re-arming the existing row when there is one.
func (s *controlRequestStore) recordStopTx(ctx context.Context, tx *rebindTx, stop *storage.ApplyControlRequest, pending bool) (*storage.ApplyControlRequest, error) {
	status := storage.ControlRequestCompleted
	completedAt := "NOW()"
	if pending {
		status = storage.ControlRequestPending
		completedAt = "NULL"
	}
	existing, err := s.getByApplyOperationForUpdate(ctx, tx, stop.ApplyID, storage.ControlOperationStop)
	if err != nil {
		return nil, err
	}
	kept, err := keepLaterStopSentAt(existing, stop.Metadata)
	if err != nil {
		return nil, err
	}
	metadata := nullJSON(kept)
	id := int64(0)
	if existing != nil {
		id = existing.ID
		if _, err := tx.ExecContext(ctx, `
			UPDATE apply_control_requests
			SET status = ?, requested_by = ?, error_message = NULL, metadata = ?,
				completed_at = `+completedAt+`, updated_at = NOW(), revision = revision + 1
			WHERE id = ?
		`, status, stop.RequestedBy, metadata, existing.ID); err != nil {
			return nil, fmt.Errorf("record %s stop control request for apply %d: %w", status, stop.ApplyID, err)
		}
	} else {
		id, err = s.identity.InsertID(ctx, tx, `
			INSERT INTO apply_control_requests (
				apply_id, operation, status, requested_by, metadata, completed_at
			) VALUES (?, ?, ?, ?, ?, `+completedAt+`)
		`, stop.ApplyID, storage.ControlOperationStop, status, stop.RequestedBy, metadata)
		if err != nil {
			return nil, fmt.Errorf("create %s stop control request for apply %d: %w", status, stop.ApplyID, err)
		}
	}
	return s.getByIDForUpdate(ctx, tx, id)
}

// recordStopInEffectTx records a stop that found the apply already stopped
// with no start queued. The stop changes nothing, but it is the latest stop
// the operator sent, so its sent time goes on the apply's stop request, under
// the apply row lock that a start's write also takes (checkStartAfterLatestStop):
// a start sent before this stop is then refused however the two race. A stop
// that carries no sent time refuses nothing and records nothing. With no stop
// request, or only one that failed, the stop is recorded completed. A
// stop request already in effect keeps its status and who sent it and takes
// only the later sent time. A freeze's stop records nothing: its sweep stops
// nothing here, and the freeze itself holds a start, except one an approved
// override admits, which a sweep time recorded here would refuse.
func (s *controlRequestStore) recordStopInEffectTx(ctx context.Context, tx *rebindTx, stop *storage.ApplyControlRequest) (*storage.ApplyControlRequest, error) {
	if storage.IsFreezeStopCaller(stop.RequestedBy) {
		slog.DebugContext(ctx, "a freeze's stop found the apply already stopped; the sweep's time is not recorded as a stop sent",
			"apply_id", stop.ApplyID, "requested_by", stop.RequestedBy)
		return nil, nil
	}
	sentAt, found, err := stop.StopSentAt()
	if err != nil {
		return nil, fmt.Errorf("read when the stop of apply %d was sent: %w", stop.ApplyID, err)
	}
	if !found {
		slog.DebugContext(ctx, "a stop found the apply already stopped and carries no sent time; it refuses no start, so nothing is recorded",
			"apply_id", stop.ApplyID, "requested_by", stop.RequestedBy)
		return nil, nil
	}
	existing, err := s.getByApplyOperationForUpdate(ctx, tx, stop.ApplyID, storage.ControlOperationStop)
	if err != nil {
		return nil, err
	}
	if existing == nil || existing.Status == storage.ControlRequestFailed {
		return s.recordStopTx(ctx, tx, stop, false)
	}
	updated, changed, err := storage.WithStopSentAt(existing.Metadata, sentAt)
	if err != nil {
		return nil, fmt.Errorf("record when the stop of apply %d was sent on the stop already in effect: %w", stop.ApplyID, err)
	}
	if !changed {
		return existing, nil
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE apply_control_requests SET metadata = ?, updated_at = NOW() WHERE id = ?
	`, nullJSON(updated), existing.ID); err != nil {
		return nil, fmt.Errorf("record when the stop of apply %d was sent on the stop already in effect: %w", stop.ApplyID, err)
	}
	return s.getByIDForUpdate(ctx, tx, existing.ID)
}

// keepLaterStopSentAt returns the metadata a stop request is re-armed with,
// carrying over the sent time the existing request records when it is later
// than the arriving stop's, so a stop delivered late never moves the record
// back and lets through a start sent between the two stops (CO-4). A failed
// stop never took effect and refuses no start (RefusesStartSentAt), so its
// sent time is not carried into the stop that re-arms it.
func keepLaterStopSentAt(existing *storage.ApplyControlRequest, metadata []byte) ([]byte, error) {
	if existing == nil || existing.Operation != storage.ControlOperationStop || existing.Status == storage.ControlRequestFailed {
		return metadata, nil
	}
	recorded, found, err := existing.StopSentAt()
	if err != nil {
		return nil, fmt.Errorf("read when the stop of apply %d was sent before re-arming it: %w", existing.ApplyID, err)
	}
	if !found {
		return metadata, nil
	}
	kept, _, err := storage.WithStopSentAt(metadata, recorded)
	if err != nil {
		return nil, fmt.Errorf("keep when the stop of apply %d was sent while re-arming it: %w", existing.ApplyID, err)
	}
	return kept, nil
}

// checkStartAfterLatestStop refuses with storage.ErrStartSentBeforeLatestStop
// a start that the apply's latest stop was sent after, when ctx carries the
// start's sent time (storage.WithStartSentAt). It runs under the apply row
// lock the start's write holds, so a stop that recorded its sent time just
// before is seen here.
func (s *controlRequestStore) checkStartAfterLatestStop(ctx context.Context, tx *rebindTx, applyID int64) error {
	sentAt, ok := storage.StartSentAtFrom(ctx)
	if !ok {
		return nil
	}
	stop, err := s.getByApplyOperationForUpdate(ctx, tx, applyID, storage.ControlOperationStop)
	if err != nil {
		return err
	}
	refused, err := stop.RefusesStartSentAt(sentAt)
	if err != nil {
		return fmt.Errorf("read when the latest stop of apply %d was sent before recording a start: %w", applyID, err)
	}
	if refused {
		return fmt.Errorf("record start control request for apply %d sent at %s: %w", applyID, sentAt.UTC().Format(time.RFC3339Nano), storage.ErrStartSentBeforeLatestStop)
	}
	return nil
}

// UpdateMetadata rewrites a request's metadata under a row lock. See
// storage.ControlRequestStore.
func (s *controlRequestStore) UpdateMetadata(ctx context.Context, applyID int64, operation storage.ControlOperation, update func(*storage.ApplyControlRequest) ([]byte, error)) (bool, error) {
	var found bool
	err := withLockRetry(ctx, s.classifier, fmt.Sprintf("update %s control request metadata for apply %d", operation, applyID), func() error {
		var attemptErr error
		found, attemptErr = s.updateMetadata(ctx, applyID, operation, update)
		return attemptErr
	})
	if err != nil {
		return false, err
	}
	return found, nil
}

func (s *controlRequestStore) updateMetadata(ctx context.Context, applyID int64, operation storage.ControlOperation, update func(*storage.ApplyControlRequest) ([]byte, error)) (bool, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return false, fmt.Errorf("begin %s control request metadata update for apply %d: %w", operation, applyID, err)
	}
	defer rollbackTx(ctx, tx, "update control request metadata")

	req, err := s.getByApplyOperationForUpdate(ctx, tx, applyID, operation)
	if err != nil {
		return false, err
	}
	if req == nil {
		return false, nil
	}
	metadata, err := update(req)
	if err != nil {
		return true, fmt.Errorf("update metadata of %s control request for apply %d: %w", operation, applyID, err)
	}
	if metadata == nil {
		return true, nil
	}
	// updated_at = updated_at keeps the column's ON UPDATE default from
	// stamping a metadata rewrite as a change to the request itself.
	if _, err := tx.ExecContext(ctx, `
		UPDATE apply_control_requests
		SET metadata = ?, updated_at = updated_at
		WHERE id = ?
	`, nullJSON(metadata), req.ID); err != nil {
		return true, fmt.Errorf("write metadata of %s control request for apply %d: %w", operation, applyID, err)
	}
	if err := tx.Commit(); err != nil {
		return true, fmt.Errorf("commit metadata of %s control request for apply %d: %w", operation, applyID, err)
	}
	return true, nil
}

func (s *controlRequestStore) GetPending(ctx context.Context, applyID int64, operation storage.ControlOperation) (*storage.ApplyControlRequest, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT `+controlRequestColumns+`
		FROM apply_control_requests
		WHERE apply_id = ? AND operation = ? AND status = ?
	`, applyID, operation, storage.ControlRequestPending)
	return scanControlRequest(row)
}

func (s *controlRequestStore) ListPending(ctx context.Context, applyID int64) ([]*storage.ApplyControlRequest, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+controlRequestColumns+`
		FROM apply_control_requests
		WHERE apply_id = ? AND status = ?
		ORDER BY operation
	`, applyID, storage.ControlRequestPending)
	if err != nil {
		return nil, fmt.Errorf("list pending control requests for apply %d: %w", applyID, err)
	}
	defer utils.CloseAndLog(rows)

	var requests []*storage.ApplyControlRequest
	for rows.Next() {
		req, err := scanControlRequest(rows)
		if err != nil {
			return nil, fmt.Errorf("scan pending control request for apply %d: %w", applyID, err)
		}
		requests = append(requests, req)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read pending control requests for apply %d: %w", applyID, err)
	}
	return requests, nil
}

func (s *controlRequestStore) GetByOperation(ctx context.Context, applyID int64, operation storage.ControlOperation) (*storage.ApplyControlRequest, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT `+controlRequestColumns+`
		FROM apply_control_requests
		WHERE apply_id = ? AND operation = ?
	`, applyID, operation)
	req, err := scanControlRequest(row)
	if err != nil {
		return nil, fmt.Errorf("get control request for apply %d operation %s: %w", applyID, operation, err)
	}
	return req, nil
}

func (s *controlRequestStore) CompletePending(ctx context.Context, applyID int64, operation storage.ControlOperation) error {
	lease, hasLease, err := applyLeaseFromContext(ctx, applyID)
	if err != nil {
		return err
	}
	if !hasLease {
		_, err := s.db.ExecContext(ctx, `
			UPDATE apply_control_requests
			SET status = ?, completed_at = COALESCE(completed_at, NOW()), updated_at = NOW()
			WHERE apply_id = ? AND operation = ? AND status = ?
		`, storage.ControlRequestCompleted, applyID, operation, storage.ControlRequestPending)
		if err != nil {
			return fmt.Errorf("complete pending control requests for apply %d operation %s: %w", applyID, operation, err)
		}
		return nil
	}
	query := s.dialect.JoinedUpdate(
		"apply_control_requests", "cr", "applies", "a", "a.id = cr.apply_id",
		[]JoinedUpdateAssignment{
			{Column: "status", Expr: "?"},
			{Column: "completed_at", Expr: "COALESCE(cr.completed_at, NOW())"},
			{Column: "updated_at", Expr: "NOW()"},
		},
		"cr.apply_id = ? AND cr.operation = ? AND cr.status = ? AND "+s.dialect.LeaseTokenFence("applies", "a", "id", "lease_token"),
	)
	result, err := s.db.ExecContext(ctx, query, storage.ControlRequestCompleted, applyID, operation, storage.ControlRequestPending, lease.Token)
	if err != nil {
		return fmt.Errorf("complete pending control requests for apply %d operation %s: %w", applyID, operation, err)
	}
	if _, err := confirmLeaseOnZeroRows(ctx, s.db, result, lease, "completed control request", fmt.Sprintf("apply %d operation %s", applyID, operation)); err != nil {
		return err
	}
	return nil
}

func (s *controlRequestStore) FailPending(ctx context.Context, applyID int64, operation storage.ControlOperation, errorMessage string) error {
	errorMessage = storedMessage(ctx, "apply_control_requests.error_message", errorMessage, func() []any {
		return []any{"operation", operation}
	})
	lease, hasLease, err := applyLeaseFromContext(ctx, applyID)
	if err != nil {
		return err
	}
	if !hasLease {
		_, err := s.db.ExecContext(ctx, `
			UPDATE apply_control_requests
			SET status = ?, error_message = ?, completed_at = COALESCE(completed_at, NOW()), updated_at = NOW()
			WHERE apply_id = ? AND operation = ? AND status = ?
		`, storage.ControlRequestFailed, nullString(errorMessage), applyID, operation, storage.ControlRequestPending)
		if err != nil {
			return fmt.Errorf("fail pending control requests for apply %d operation %s: %w", applyID, operation, err)
		}
		return nil
	}
	query := s.dialect.JoinedUpdate(
		"apply_control_requests", "cr", "applies", "a", "a.id = cr.apply_id",
		[]JoinedUpdateAssignment{
			{Column: "status", Expr: "?"},
			{Column: "error_message", Expr: "?"},
			{Column: "completed_at", Expr: "COALESCE(cr.completed_at, NOW())"},
			{Column: "updated_at", Expr: "NOW()"},
		},
		"cr.apply_id = ? AND cr.operation = ? AND cr.status = ? AND "+s.dialect.LeaseTokenFence("applies", "a", "id", "lease_token"),
	)
	result, err := s.db.ExecContext(ctx, query, storage.ControlRequestFailed, nullString(errorMessage), applyID, operation, storage.ControlRequestPending, lease.Token)
	if err != nil {
		return fmt.Errorf("fail pending control requests for apply %d operation %s: %w", applyID, operation, err)
	}
	if _, err := confirmLeaseOnZeroRows(ctx, s.db, result, lease, "failed control request", fmt.Sprintf("apply %d operation %s", applyID, operation)); err != nil {
		return err
	}
	return nil
}

func (s *controlRequestStore) SettlePendingRevision(ctx context.Context, req *storage.ApplyControlRequest, status storage.ControlRequestStatus, errorMessage string) (bool, error) {
	if req == nil {
		return false, fmt.Errorf("settle pending control request: no request given")
	}
	if status != storage.ControlRequestCompleted && status != storage.ControlRequestFailed {
		return false, fmt.Errorf("settle pending %s control request %d for apply %d as %q: only completed or failed settles a request", req.Operation, req.ID, req.ApplyID, status)
	}
	if status != storage.ControlRequestFailed {
		errorMessage = ""
	}
	errorMessage = storedMessage(ctx, "apply_control_requests.error_message", errorMessage, func() []any {
		return []any{"operation", req.Operation}
	})
	target := fmt.Sprintf("apply %d operation %s request %d revision %d", req.ApplyID, req.Operation, req.ID, req.Revision)
	lease, hasLease, err := applyLeaseFromContext(ctx, req.ApplyID)
	if err != nil {
		return false, err
	}
	if !hasLease {
		result, err := s.db.ExecContext(ctx, `
			UPDATE apply_control_requests
			SET status = ?, error_message = ?, completed_at = COALESCE(completed_at, NOW()), updated_at = NOW()
			WHERE id = ? AND apply_id = ? AND revision = ? AND status = ?
		`, status, nullString(errorMessage), req.ID, req.ApplyID, req.Revision, storage.ControlRequestPending)
		if err != nil {
			return false, fmt.Errorf("settle pending control request for %s as %s: %w", target, status, err)
		}
		rows, err := result.RowsAffected()
		if err != nil {
			return false, fmt.Errorf("read settled control request rows for %s: %w", target, err)
		}
		return rows > 0, nil
	}
	query := s.dialect.JoinedUpdate(
		"apply_control_requests", "cr", "applies", "a", "a.id = cr.apply_id",
		[]JoinedUpdateAssignment{
			{Column: "status", Expr: "?"},
			{Column: "error_message", Expr: "?"},
			{Column: "completed_at", Expr: "COALESCE(cr.completed_at, NOW())"},
			{Column: "updated_at", Expr: "NOW()"},
		},
		"cr.id = ? AND cr.apply_id = ? AND cr.revision = ? AND cr.status = ? AND "+s.dialect.LeaseTokenFence("applies", "a", "id", "lease_token"),
	)
	result, err := s.db.ExecContext(ctx, query, status, nullString(errorMessage), req.ID, req.ApplyID, req.Revision, storage.ControlRequestPending, lease.Token)
	if err != nil {
		return false, fmt.Errorf("settle pending control request for %s as %s: %w", target, status, err)
	}
	rows, err := confirmLeaseOnZeroRows(ctx, s.db, result, lease, "settled control request", target)
	if err != nil {
		return false, err
	}
	return rows > 0, nil
}

func (s *controlRequestStore) ListSettled(ctx context.Context, applyID int64) ([]*storage.ApplyControlRequest, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+controlRequestColumns+`
		FROM apply_control_requests
		WHERE apply_id = ? AND status IN (?, ?)
		ORDER BY operation
	`, applyID, storage.ControlRequestCompleted, storage.ControlRequestFailed)
	if err != nil {
		return nil, fmt.Errorf("list settled control requests for apply %d: %w", applyID, err)
	}
	defer utils.CloseAndLog(rows)

	var requests []*storage.ApplyControlRequest
	for rows.Next() {
		req, err := scanControlRequest(rows)
		if err != nil {
			return nil, fmt.Errorf("scan settled control request for apply %d: %w", applyID, err)
		}
		requests = append(requests, req)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read settled control requests for apply %d: %w", applyID, err)
	}
	return requests, nil
}

func (s *controlRequestStore) ListByApply(ctx context.Context, applyID int64) ([]*storage.ApplyControlRequest, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+controlRequestColumns+`
		FROM apply_control_requests
		WHERE apply_id = ?
		ORDER BY operation
	`, applyID)
	if err != nil {
		return nil, fmt.Errorf("list control requests for apply %d: %w", applyID, err)
	}
	defer utils.CloseAndLog(rows)

	var requests []*storage.ApplyControlRequest
	for rows.Next() {
		req, err := scanControlRequest(rows)
		if err != nil {
			return nil, fmt.Errorf("scan control request for apply %d: %w", applyID, err)
		}
		requests = append(requests, req)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read control requests for apply %d: %w", applyID, err)
	}
	return requests, nil
}

func (s *controlRequestStore) RecordRemoteFailure(ctx context.Context, req *storage.ApplyControlRequest) (bool, error) {
	var changed bool
	op := fmt.Sprintf("record remote failure for apply %d operation %s", req.ApplyID, req.Operation)
	err := withLockRetry(ctx, s.classifier, op, func() error {
		var attemptErr error
		changed, attemptErr = s.recordRemoteFailure(ctx, req)
		return attemptErr
	})
	if err != nil {
		return false, err
	}
	return changed, nil
}

func (s *controlRequestStore) recordRemoteFailure(ctx context.Context, req *storage.ApplyControlRequest) (bool, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return false, fmt.Errorf("begin remote failure transaction for apply %d operation %s: %w", req.ApplyID, req.Operation, err)
	}
	defer rollbackTx(ctx, tx, "record remote failure")

	existing, err := s.getByApplyOperationForUpdate(ctx, tx, req.ApplyID, req.Operation)
	if err != nil {
		return false, err
	}
	// A pending row is a live request this plane has not handed to the serving
	// plane yet, so it is necessarily newer than anything the serving plane has
	// already settled — the report in hand describes a superseded attempt. The
	// local plane completes a request the moment the serving plane accepts it,
	// so the row a real rejection lands on is completed or absent, never
	// pending. Overwriting a pending row would drop the operator's command:
	// nothing forwards it once it stops being pending.
	if existing != nil && existing.Status == storage.ControlRequestPending {
		if err := tx.Commit(); err != nil {
			return false, fmt.Errorf("commit superseded remote failure read for apply %d operation %s: %w", req.ApplyID, req.Operation, err)
		}
		slog.DebugContext(ctx, "ignoring remote control rejection for an operation that has been requested again",
			"apply_id", req.ApplyID, "operation", req.Operation)
		return false, nil
	}
	// A mirrored report crosses the control RPC boundary, which carries no
	// operator identity, so its requester can name the forwarding path instead
	// of a person. A row this plane queued does name the operator, and the
	// notice exists to tell them which of their commands did not take effect —
	// so keep whichever value names an operator rather than letting the mirror
	// replace one with the forwarder.
	requestedBy := req.RequestedBy
	if existing != nil && !storage.ControlRequestNamesAnOperator(requestedBy) && existing.RequestedBy != "" {
		requestedBy = existing.RequestedBy
	}
	// The same rejection is reported on every poll until the operator retries
	// the operation, so an unchanged row means the failure is already recorded.
	// The requester is part of that identity: a second operator whose re-issued
	// command fails for the same reason is a distinct rejection, and the notice
	// names who issued the command that did not take effect. The row holds the
	// message in its stored form, so the report is compared in that form too:
	// a report too long for the column still matches the row that recorded it.
	if existing != nil && existing.Status == storage.ControlRequestFailed &&
		storage.StoredMessage(existing.ErrorMessage) == storage.StoredMessage(req.ErrorMessage) &&
		existing.RequestedBy == requestedBy {
		if err := tx.Commit(); err != nil {
			return false, fmt.Errorf("commit unchanged remote failure read for apply %d operation %s: %w", req.ApplyID, req.Operation, err)
		}
		return false, nil
	}
	errorMessage := storedMessage(ctx, "apply_control_requests.error_message", req.ErrorMessage, func() []any {
		return []any{"operation", req.Operation}
	})
	if existing != nil {
		if _, err := tx.ExecContext(ctx, `
			UPDATE apply_control_requests
			SET status = ?, requested_by = ?, error_message = ?, completed_at = NOW(), updated_at = NOW()
			WHERE id = ?
		`, storage.ControlRequestFailed, requestedBy, nullString(errorMessage), existing.ID); err != nil {
			return false, fmt.Errorf("record remote failure on control request %d for apply %d operation %s: %w", existing.ID, req.ApplyID, req.Operation, err)
		}
	} else if _, err := s.identity.InsertID(ctx, tx, `
		INSERT INTO apply_control_requests (
			apply_id, operation, status, requested_by, error_message, metadata, completed_at
		) VALUES (?, ?, ?, ?, ?, ?, NOW())
	`,
		req.ApplyID, req.Operation, storage.ControlRequestFailed,
		req.RequestedBy, nullString(errorMessage), nullJSON(storage.MirroredControlRequestMetadata()),
	); err != nil {
		return false, fmt.Errorf("create failed control request for apply %d operation %s: %w", req.ApplyID, req.Operation, err)
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit remote failure for apply %d operation %s: %w", req.ApplyID, req.Operation, err)
	}
	return true, nil
}

func (s *controlRequestStore) ClearRemoteFailure(ctx context.Context, applyID int64, operation storage.ControlOperation) (bool, error) {
	var changed bool
	op := fmt.Sprintf("clear remote failure for apply %d operation %s", applyID, operation)
	err := withLockRetry(ctx, s.classifier, op, func() error {
		var attemptErr error
		changed, attemptErr = s.clearRemoteFailure(ctx, applyID, operation)
		return attemptErr
	})
	if err != nil {
		return false, err
	}
	return changed, nil
}

func (s *controlRequestStore) clearRemoteFailure(ctx context.Context, applyID int64, operation storage.ControlOperation) (bool, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return false, fmt.Errorf("begin clear remote failure transaction for apply %d operation %s: %w", applyID, operation, err)
	}
	defer rollbackTx(ctx, tx, "clear remote failure")

	existing, err := s.getByApplyOperationForUpdate(ctx, tx, applyID, operation)
	if err != nil {
		return false, err
	}
	// Only a row the mirror itself created is the mirror's to clear. A row this
	// plane queued carries its own lifecycle — re-requesting it resets it to
	// pending — so clearing one here could erase a failure this plane recorded
	// for its own reason.
	clearable := existing != nil &&
		existing.Status == storage.ControlRequestFailed &&
		existing.IsMirroredRemoteRejection()
	if !clearable {
		if err := tx.Commit(); err != nil {
			return false, fmt.Errorf("commit clear remote failure read for apply %d operation %s: %w", applyID, operation, err)
		}
		return false, nil
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE apply_control_requests
		SET status = ?, error_message = NULL, completed_at = NOW(), updated_at = NOW()
		WHERE id = ?
	`, storage.ControlRequestCompleted, existing.ID); err != nil {
		return false, fmt.Errorf("clear remote failure on control request %d for apply %d operation %s: %w", existing.ID, applyID, operation, err)
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit clear remote failure for apply %d operation %s: %w", applyID, operation, err)
	}
	return true, nil
}

func (s *controlRequestStore) getByIDForUpdate(ctx context.Context, tx *rebindTx, id int64) (*storage.ApplyControlRequest, error) {
	row := tx.QueryRowContext(ctx, `
		SELECT `+controlRequestColumns+`
		FROM apply_control_requests
		WHERE id = ?
		FOR UPDATE
	`, id)
	req, err := scanControlRequest(row)
	if err != nil {
		return nil, fmt.Errorf("get control request %d: %w", id, err)
	}
	return req, nil
}

func (s *controlRequestStore) getByApplyOperationForUpdate(
	ctx context.Context,
	tx *rebindTx,
	applyID int64,
	operation storage.ControlOperation,
) (*storage.ApplyControlRequest, error) {
	row := tx.QueryRowContext(ctx, `
		SELECT `+controlRequestColumns+`
		FROM apply_control_requests
		WHERE apply_id = ? AND operation = ?
		FOR UPDATE
	`, applyID, operation)
	req, err := scanControlRequest(row)
	if err != nil {
		return nil, fmt.Errorf("get control request for apply %d operation %s: %w", applyID, operation, err)
	}
	return req, nil
}

func scanControlRequest(s scanner) (*storage.ApplyControlRequest, error) {
	var req storage.ApplyControlRequest
	var errorMessage sql.NullString
	var completedAt sql.NullTime

	err := s.Scan(
		&req.ID, &req.ApplyID, &req.Operation, &req.Status,
		&req.RequestedBy, &errorMessage, &req.Metadata, &completedAt,
		&req.CreatedAt, &req.UpdatedAt, &req.Revision,
	)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	if errorMessage.Valid {
		req.ErrorMessage = errorMessage.String
	}
	if completedAt.Valid {
		req.CompletedAt = &completedAt.Time
	}
	return &req, nil
}
