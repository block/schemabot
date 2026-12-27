// apply_operations.go implements ApplyOperationStore for per-(apply,
// deployment, operation_key) child rows under a multi-operation apply — the
// unit of work the driver claims.
package sqlstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/block/schemabot/pkg/changeevents"
	"github.com/block/schemabot/pkg/namedlock"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/spirit/pkg/utils"
)

// applyOperationColumns lists all columns for SELECT queries.
const applyOperationColumns = `id, apply_id, plan_id, deployment, operation_key, operation_kind, target, external_id, external_operation_id, state, error_message,
	cutover_policy, on_failure, attempt, already_converged, rollout_step, ended_by_operation_id, started_at, completed_at, lease_owner, lease_token, lease_acquired_at,
	engine_resume_context, engine_resume_metadata, progress_metadata, created_at, updated_at, placement`

// applyOperationStore implements storage.ApplyOperationStore using MySQL.
type applyOperationStore struct {
	events     *changeEventRecorder
	db         *rebindDB
	dialect    Dialect
	identity   identityInserter
	locker     namedlock.Locker
	classifier ErrorClassifier

	// maxDriversPerApply caps how many operation leases one apply may hold at
	// once; see freshLeaseCountSQL. Always positive — NewWithDependencies
	// substitutes storage.DefaultMaxDriversPerApply for an unset value, so the
	// claim path has no uncapped mode.
	maxDriversPerApply int
}

// Insert stores a new apply_operations row and returns its ID.
// Translates a unique-key conflict on (apply_id, deployment, operation_key) into
// storage.ErrApplyOperationExists so callers can branch cleanly.
func (s *applyOperationStore) Insert(ctx context.Context, ad *storage.ApplyOperation) (int64, error) {
	return insertApplyOperation(ctx, s.db, s.identity, s.classifier, ad)
}

// insertApplyOperation inserts one apply_operations row using the supplied
// executer (pool or transaction). On success the row's ID and State fields
// are set. A duplicate-key violation on (apply_id, deployment, operation_key)
// is translated to storage.ErrApplyOperationExists for callers to branch on.
func insertApplyOperation(ctx context.Context, exec queryExecer, identity identityInserter, classifier ErrorClassifier, ad *storage.ApplyOperation) (int64, error) {
	stateVal := ad.State
	if stateVal == "" {
		stateVal = state.ApplyOperation.Pending
	}

	// An empty policy means the caller did not resolve a cutover_policy, so fall
	// back to rolling — the serial default that matches the column's NOT NULL
	// DEFAULT 'rolling'.
	cutoverPolicy := ad.CutoverPolicy
	if cutoverPolicy == "" {
		cutoverPolicy = storage.CutoverPolicyRolling
	}

	// An empty policy means the caller did not resolve an on_failure preference,
	// so fall back to halting — the safe default that matches the column's
	// NOT NULL DEFAULT 'halt' and never silently degrades to non-halting
	// behaviour.
	onFailure := ad.OnFailure
	if onFailure == "" {
		onFailure = storage.OnFailureHalt
	}

	operationKind := ad.OperationKind
	if operationKind == "" {
		operationKind = storage.ApplyOperationKindWork
	}

	if ad.RolloutStep < 0 {
		return 0, fmt.Errorf("insert apply_operations (apply=%d, deployment=%s, operation_key=%s): rollout step %d is negative. A row runs step 1 or later, or 0 for a member's whole change",
			ad.ApplyID, ad.Deployment, ad.OperationKey, ad.RolloutStep)
	}

	// A row is recorded as already converged only as the completed work no
	// driver ever ran. Anything else would tell an operator a target already
	// had the change when work was still to run there, or did run.
	if ad.AlreadyConverged && (!state.IsState(stateVal, state.ApplyOperation.Completed) || ad.StartedAt != nil) {
		return 0, fmt.Errorf("insert apply_operations (apply=%d, deployment=%s, operation_key=%s): an already converged operation must be completed and never started, got state %q",
			ad.ApplyID, ad.Deployment, ad.OperationKey, stateVal)
	}

	id, err := identity.InsertID(ctx, exec, `
		INSERT INTO apply_operations (
			apply_id, plan_id, deployment, operation_key, operation_kind, target, external_id, external_operation_id, state, error_message, cutover_policy, on_failure,
			already_converged, rollout_step, started_at, completed_at, engine_resume_context, engine_resume_metadata, placement
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`,
		ad.ApplyID, nullInt64(ad.PlanID), ad.Deployment, ad.OperationKey, operationKind, ad.Target, nullString(ad.ExternalID), nullString(ad.ExternalOperationID), stateVal, nullString(storedMessage(ctx, "apply_operations.error_message", ad.ErrorMessage, ad.LogAttrs)), cutoverPolicy, onFailure,
		ad.AlreadyConverged, ad.RolloutStep, ad.StartedAt, ad.CompletedAt, nullString(ad.EngineResumeContext), nullString(ad.EngineResumeMetadata), ad.Placement,
	)
	if err != nil {
		if classifier.IsDuplicateKey(err) {
			return 0, storage.ErrApplyOperationExists
		}
		return 0, fmt.Errorf("insert apply_operations (apply=%d, deployment=%s, operation_key=%s): %w", ad.ApplyID, ad.Deployment, ad.OperationKey, err)
	}
	ad.ID = id
	ad.State = stateVal
	ad.OperationKind = operationKind
	ad.CutoverPolicy = cutoverPolicy
	ad.OnFailure = onFailure
	return id, nil
}

// Get returns a child row by ID, or nil if not found.
func (s *applyOperationStore) Get(ctx context.Context, id int64) (*storage.ApplyOperation, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT `+applyOperationColumns+`
		FROM apply_operations
		WHERE id = ?
	`, id)
	return scanApplyOperation(row)
}

// GetLocked returns a child row by ID read FOR UPDATE in its own
// transaction, so the read waits for any claim transaction holding the row
// and sees what that claim committed.
func (s *applyOperationStore) GetLocked(ctx context.Context, id int64) (*storage.ApplyOperation, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, fmt.Errorf("begin locked read transaction for apply_operation %d: %w", id, err)
	}
	defer rollbackTx(ctx, tx, "locked read of apply_operation")
	op, err := scanApplyOperation(tx.QueryRowContext(ctx, `
		SELECT `+applyOperationColumns+`
		FROM apply_operations
		WHERE id = ?
		FOR UPDATE
	`, id))
	if err != nil {
		return nil, fmt.Errorf("locked read of apply_operation %d: %w", id, err)
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit locked read transaction for apply_operation %d: %w", id, err)
	}
	return op, nil
}

// GetByApplyAndDeployment returns the legacy unkeyed child row for
// (apply_id, deployment), or nil if not found.
func (s *applyOperationStore) GetByApplyAndDeployment(ctx context.Context, applyID int64, deployment string) (*storage.ApplyOperation, error) {
	return s.GetByApplyDeploymentAndOperationKey(ctx, applyID, deployment, "")
}

// GetByApplyDeploymentAndOperationKey returns the child row for
// (apply_id, deployment, operation_key), or nil if not found.
func (s *applyOperationStore) GetByApplyDeploymentAndOperationKey(ctx context.Context, applyID int64, deployment, operationKey string) (*storage.ApplyOperation, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT `+applyOperationColumns+`
		FROM apply_operations
		WHERE apply_id = ? AND deployment = ? AND operation_key = ?
	`, applyID, deployment, operationKey)
	return scanApplyOperation(row)
}

// ListByApply returns all child rows for an apply, ordered by (created_at, id)
// ascending — the same deployment order the claim gate enforces. Keeping the
// projection and "first failed deployment" derivation on this order means the
// aggregate apply state and its surfaced failure reason agree with the order the
// rollout actually drives deployments in.
func (s *applyOperationStore) ListByApply(ctx context.Context, applyID int64) ([]*storage.ApplyOperation, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+applyOperationColumns+`
		FROM apply_operations
		WHERE apply_id = ?
		ORDER BY created_at, id
	`, applyID)
	if err != nil {
		return nil, fmt.Errorf("query apply_operations for apply %d: %w", applyID, err)
	}
	defer utils.CloseAndLog(rows)

	return scanApplyOperations(rows)
}

// FailedSiblingHaltingOperation returns the earliest failed work sibling of
// the same rollout member that halts the work row operationID, or nil. It is
// the running-work counterpart of sameMemberFailureGateSQL, which keeps the
// member's unstarted work from being claimed behind the same failure. The
// apply_operations alias is the failed sibling and halted is the row asked
// about, so rolloutMembersOrderedHereSQL reads the apply both share.
func (s *applyOperationStore) FailedSiblingHaltingOperation(ctx context.Context, applyID, operationID int64) (*storage.ApplyOperation, error) {
	op, err := scanApplyOperation(s.db.QueryRowContext(ctx, `
		SELECT `+applyOperationColumns+`
		FROM apply_operations
		WHERE apply_operations.apply_id = ?
			AND apply_operations.operation_kind = ?
			AND apply_operations.state = ?
			AND EXISTS (
				SELECT 1
				FROM apply_operations AS halted
				WHERE halted.id = ?
					AND halted.apply_id = apply_operations.apply_id
					AND halted.deployment = apply_operations.deployment
					AND halted.target = apply_operations.target
					AND halted.id <> apply_operations.id
					AND halted.operation_kind = ?
					AND halted.on_failure NOT IN (?, ?)
			)
			AND `+rolloutMembersOrderedHereSQL+`
		ORDER BY apply_operations.created_at, apply_operations.id
		LIMIT 1
	`, applyID, storage.ApplyOperationKindWork, state.ApplyOperation.Failed,
		operationID, storage.ApplyOperationKindWork, storage.OnFailureContinue, storage.OnFailurePause))
	if err != nil {
		return nil, fmt.Errorf("find failed sibling halting apply_operation %d of apply %d: %w", operationID, applyID, err)
	}
	return op, nil
}

// ListByApplies returns all child rows for the requested applies in
// (apply_id, created_at, id) order.
func (s *applyOperationStore) ListByApplies(ctx context.Context, applyIDs []int64) ([]*storage.ApplyOperation, error) {
	if len(applyIDs) == 0 {
		return nil, nil
	}
	placeholders := strings.TrimRight(strings.Repeat("?,", len(applyIDs)), ",")
	args := make([]any, 0, len(applyIDs))
	for _, applyID := range applyIDs {
		args = append(args, applyID)
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+applyOperationColumns+`
		FROM apply_operations
		WHERE apply_id IN (`+placeholders+`)
		ORDER BY apply_id, created_at, id
	`, args...)
	if err != nil {
		return nil, fmt.Errorf("query apply_operations for %d applies: %w", len(applyIDs), err)
	}
	defer utils.CloseAndLog(rows)

	return scanApplyOperations(rows)
}

// ListRecentTargets returns each distinct (database, environment, target) an
// apply of databaseType ran an operation against, among applies last written
// within lookback of the storage database's clock. Every write to an apply,
// its settlement included, stamps updated_at, so an apply created long ago
// that settled recently counts as recent. The cutoff is computed by the
// database so it is compared against updated_at in the same clock and time
// zone the row was stamped with.
func (s *applyOperationStore) ListRecentTargets(ctx context.Context, databaseType string, lookback time.Duration) ([]storage.AppliedTarget, error) {
	// The cutoff is rendered in whole microseconds, so a shorter lookback
	// would truncate to an empty window rather than the one asked for.
	if lookback < time.Microsecond {
		return nil, fmt.Errorf("list recent %s apply targets: lookback must be at least %s, got %s", databaseType, time.Microsecond, lookback)
	}
	cutoff := s.dialect.RelativeTime(TimestampPrecisionDefault, BeforeCurrentTime,
		LiteralIntervalAmount(uint64(lookback.Microseconds())), IntervalMicrosecond)
	// Targets are resolver keys that differ byte for byte, so the tuple is
	// made distinct under a binary collation: under a column collation that
	// folds case, two targets differing only by case would collapse into one
	// and a target the data plane applied to would go unreported. The same
	// collation orders the aliases bytewise, so every dialect returns the
	// tuples in one order; database names and environments are stored
	// folded to lowercase, so for them it carries the order alone. The
	// cutoff and the collated expressions are trusted internal fragments;
	// they are concatenated rather than formatted so a stray % can never
	// corrupt the SQL.
	key := s.dialect.BinarySortKey
	rows, err := s.db.QueryContext(ctx, `
		SELECT DISTINCT
			`+key("a.database_name")+` AS database_name,
			`+key("a.environment")+` AS environment,
			`+key("ao.target")+` AS target
		FROM apply_operations ao
		JOIN applies a ON a.id = ao.apply_id
		WHERE a.database_type = ?
			AND ao.target <> ''
			AND a.updated_at >= `+cutoff+`
		ORDER BY database_name, environment, target`, databaseType)
	if err != nil {
		return nil, fmt.Errorf("query recent %s apply targets within %s: %w", databaseType, lookback, err)
	}
	defer utils.CloseAndLog(rows)

	var targets []storage.AppliedTarget
	for rows.Next() {
		var target storage.AppliedTarget
		if err := rows.Scan(&target.Database, &target.Environment, &target.Target); err != nil {
			return nil, fmt.Errorf("scan recent %s apply target: %w", databaseType, err)
		}
		targets = append(targets, target)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read recent %s apply targets: %w", databaseType, err)
	}
	return targets, nil
}

// execStateUpdate runs a guarded UPDATE against a single apply_operations row,
// applying the given SET assignments with their placeholder args and the write
// guard's statement rendering. It centralizes the guard load, argument
// ordering, error wrapping, and idempotent row-existence check shared by the
// state-transition helpers. updateStatement stamps updated_at on every write.
func (s *applyOperationStore) execStateUpdate(ctx context.Context, id int64, errContext string, assignments []JoinedUpdateAssignment, setArgs ...any) error {
	guard, err := operationWriteGuardFromContext(ctx)
	if err != nil {
		return err
	}
	guardArgs := guard.args()
	args := make([]any, 0, len(setArgs)+1+len(guardArgs))
	args = append(args, setArgs...)
	args = append(args, id)
	args = append(args, guardArgs...)
	statement := guard.updateStatement(s.dialect, assignments)

	var newState string
	if len(setArgs) > 0 && assignments[0].Column == "state" {
		newState, _ = setArgs[0].(string)
	}
	attempt := storage.OperationChangeAttemptFromContext(ctx)
	if s.events != nil && s.events.sender.Selects(changeevents.OperationFinished) &&
		guard.kind == operationGuardOperation && guard.opLease.OperationID == id &&
		attempt != nil && attempt.OperationID == id && attempt.ObservedDispatch() &&
		state.IsState(newState, operationFinishStates...) {
		written, err := s.writeOperationFinish(ctx, statement, args, guard.opLease, attempt, newState)
		if err != nil {
			return fmt.Errorf("%s (id=%d): %w", errContext, id, err)
		}
		if written {
			s.events.finishOperation(ctx, guard.opLease.ApplyID, attempt, newState)
			return nil
		}
	}

	result, err := s.db.ExecContext(ctx, statement, args...)
	if err != nil {
		return fmt.Errorf("%s (id=%d): %w", errContext, id, err)
	}
	return s.checkUpdatedOrExists(ctx, result, id, guard, false)
}

var operationFinishStates = append(slices.Clone(state.SettledApplyStates), state.ApplyOperation.FailedRetryable)

// writeOperationFinish ties the event to a lease-fenced outcome write from an
// open attempt. A newly admitted retry can still carry the previous attempt's
// failed_retryable state, so its own outcome write may keep that state.
func (s *applyOperationStore) writeOperationFinish(ctx context.Context, statement string, args []any, lease storage.OperationLease, attempt *storage.OperationChangeAttempt, outcome string) (bool, error) {
	excluded := operationFinishStates
	if attempt.Retry {
		excluded = state.SettledApplyStates
	}
	statement += " AND ao.apply_id = ? AND ao.attempt = ? AND ao.state NOT IN (" + placeholders(len(excluded)) + ")"
	result, err := s.db.ExecContext(ctx, statement, append(append(args, lease.ApplyID, attempt.Number-1), stringArgs(excluded)...)...)
	if err != nil {
		return false, err
	}
	rows, err := result.RowsAffected()
	if err != nil || rows > 0 || !attempt.Retry || !state.IsState(outcome, state.ApplyOperation.FailedRetryable) {
		return rows > 0, err
	}

	// MySQL can return zero changed rows for a same-state retry write. Confirm
	// the fresh claim still owns that outcome under the same attempt identity.
	var owned bool
	readCtx, cancel := context.WithTimeout(ctx, changeEventStorageTimeout)
	defer cancel()
	err = s.db.QueryRowContext(readCtx, `
		SELECT EXISTS(SELECT 1 FROM apply_operations
			WHERE id = ? AND apply_id = ? AND lease_token = ? AND attempt = ? AND state = ?)
	`, lease.OperationID, lease.ApplyID, lease.Token, attempt.Number-1, outcome).Scan(&owned)
	return err == nil && owned, nil
}

// UpdateState transitions a child row to the given state.
// Returns storage.ErrApplyOperationNotFound if no row matches the ID.
//
// Idempotent: re-applying the same state to a row is a no-op and returns nil.
// MySQL's RowsAffected reports rows *changed* (not matched) by default, so a
// repeat call would report 0; we disambiguate with an existence check.
func (s *applyOperationStore) UpdateState(ctx context.Context, id int64, newState string) error {
	return s.execStateUpdate(ctx, id, "update apply_operations state",
		[]JoinedUpdateAssignment{{Column: "state", Expr: "?"}}, newState)
}

// MarkStoppedNeverStarted returns an operation claimed out of pending to
// stopped before its first dispatch, clearing the started_at its claim
// stamped. See storage.ApplyOperationStore.
func (s *applyOperationStore) MarkStoppedNeverStarted(ctx context.Context, id int64) error {
	return s.execStateUpdate(ctx, id, "return never-started apply_operations row to stopped",
		[]JoinedUpdateAssignment{{Column: "state", Expr: "?"}, {Column: "started_at", Expr: "NULL"}}, state.ApplyOperation.Stopped)
}

// MarkResumedRunning moves a resumed operation from resuming to running. The
// start claim leaves the row resuming while its drive asks the engine to pick
// the work up again; once the engine is working, running is what the row is.
// The update is a compare-and-set on resuming, so a row a drive has since
// settled, or a peer's state written over it, is left alone. It is fenced on
// the operation lease for this row.
func (s *applyOperationStore) MarkResumedRunning(ctx context.Context, id int64) (bool, error) {
	lease, ok := storage.OperationLeaseFromContext(ctx)
	if !ok {
		return false, fmt.Errorf("mark resumed apply_operation %d running: no operation lease in context", id)
	}
	if !lease.Valid() || lease.OperationID != id {
		return false, fmt.Errorf("operation lease for apply_operation %d does not authorize marking apply_operation %d running: %w", lease.OperationID, id, storage.ErrApplyLeaseLost)
	}
	result, err := s.db.ExecContext(ctx, `
		UPDATE apply_operations
		SET state = ?, updated_at = NOW()
		WHERE id = ? AND state = ? AND lease_token = ?
	`, state.ApplyOperation.Running, id, state.ApplyOperation.Resuming, lease.Token)
	if err != nil {
		return false, fmt.Errorf("mark resumed apply_operation %d running: %w", id, err)
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("read rows affected marking resumed apply_operation %d running: %w", id, err)
	}
	if rows == 1 {
		return true, nil
	}
	if err := ensureOperationLeaseStillOwned(ctx, s.db, lease); err != nil {
		return false, err
	}
	return false, nil
}

// MarkStarted sets state=running and stamps started_at=NOW().
// Returns storage.ErrApplyOperationNotFound if no row matches the ID.
//
// Idempotent: COALESCE preserves started_at on repeat calls, so a re-issue
// against an already-started row is a no-op and returns nil.
func (s *applyOperationStore) MarkStarted(ctx context.Context, id int64) error {
	return s.execStateUpdate(ctx, id, "mark apply_operation started",
		[]JoinedUpdateAssignment{
			{Column: "state", Expr: "?"},
			{Column: "started_at", Expr: "COALESCE(ao.started_at, NOW())"},
		}, state.ApplyOperation.Running)
}

// checkUpdatedOrExists returns nil if the UPDATE affected at least one row,
// nil if it affected zero rows but the row exists (idempotent no-op), or
// ErrApplyOperationNotFound if the row truly does not exist.
//
// Needed for idempotent UPDATEs where MySQL's default RowsAffected ("changed"
// rather than "matched") can return 0 for a successful no-op write.
func (s *applyOperationStore) checkUpdatedOrExists(ctx context.Context, result sql.Result, id int64, guard operationWriteGuard, missingOK bool) error {
	rows, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("read apply_operation update rows affected (id=%d): %w", id, err)
	}
	if rows > 0 {
		return nil
	}
	switch guard.kind {
	case operationGuardOperation:
		// Zero rows under an operation lease is either an idempotent no-op (the
		// row is still ours but no column changed) or a lost lease. Re-checking
		// the token disambiguates the two.
		ownsRow, err := operationLeaseOwnsRow(ctx, s.db, id, guard.opLease.Token)
		if err != nil {
			return err
		}
		if ownsRow {
			return nil
		}
		exists, err := s.applyOperationExists(ctx, id)
		if err != nil {
			return err
		}
		if !exists {
			return applyOperationMissingResult(id, missingOK)
		}
		return fmt.Errorf("apply_operation %d is no longer owned by its operation lease: %w", id, storage.ErrApplyLeaseLost)
	case operationGuardApply:
		if err := ensureApplyLeaseStillOwned(ctx, s.db, guard.applyLease); err != nil {
			return err
		}
		match, err := s.applyOperationLeaseMatch(ctx, id, guard.applyLease)
		if err != nil {
			return err
		}
		if !match.Exists {
			return applyOperationMissingResult(id, missingOK)
		}
		if !match.BelongsToLease {
			return fmt.Errorf("apply_operation %d is not owned by apply lease %d: %w", id, guard.applyLease.ApplyID, storage.ErrApplyLeaseLost)
		}
		return nil
	default:
		exists, err := s.applyOperationExists(ctx, id)
		if err != nil {
			return err
		}
		if !exists {
			return applyOperationMissingResult(id, missingOK)
		}
		return nil
	}
}

// applyOperationExists reports whether an apply_operations row exists by id.
func (s *applyOperationStore) applyOperationExists(ctx context.Context, id int64) (bool, error) {
	var exists bool
	if err := s.db.QueryRowContext(ctx,
		`SELECT EXISTS(SELECT 1 FROM apply_operations WHERE id = ?)`, id,
	).Scan(&exists); err != nil {
		return false, fmt.Errorf("verify apply_operation exists (id=%d): %w", id, err)
	}
	return exists, nil
}

// operationLeaseOwnsRow reports whether the apply_operations row still carries
// the given lease token, i.e. the operation lease is current.
func operationLeaseOwnsRow(ctx context.Context, db queryRower, id int64, token string) (bool, error) {
	var x int
	err := db.QueryRowContext(ctx,
		`SELECT 1 FROM apply_operations WHERE id = ? AND lease_token = ?`,
		id, token,
	).Scan(&x)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("verify operation lease for apply_operation %d: %w", id, err)
	}
	return true, nil
}

// ensureOperationLeaseStillOwned returns ErrApplyLeaseLost if the operation row
// no longer carries the lease's token, mirroring ensureApplyLeaseStillOwned.
func ensureOperationLeaseStillOwned(ctx context.Context, db queryRower, lease storage.OperationLease) error {
	owns, err := operationLeaseOwnsRow(ctx, db, lease.OperationID, lease.Token)
	if err != nil {
		return err
	}
	if !owns {
		return fmt.Errorf("operation lease for apply_operation %d is no longer current: %w", lease.OperationID, storage.ErrApplyLeaseLost)
	}
	return nil
}

func applyOperationMissingResult(id int64, missingOK bool) error {
	if missingOK {
		return nil
	}
	return fmt.Errorf("apply_operation %d not found: %w", id, storage.ErrApplyOperationNotFound)
}

type applyOperationLeaseMatch struct {
	Exists         bool
	BelongsToLease bool
}

func (s *applyOperationStore) applyOperationLeaseMatch(ctx context.Context, id int64, lease storage.ApplyLease) (applyOperationLeaseMatch, error) {
	var applyID int64
	err := s.db.QueryRowContext(ctx, `
		SELECT apply_id
		FROM apply_operations
		WHERE id = ?
	`, id).Scan(&applyID)
	if errors.Is(err, sql.ErrNoRows) {
		return applyOperationLeaseMatch{}, nil
	}
	if err != nil {
		return applyOperationLeaseMatch{}, fmt.Errorf("verify apply_operation lease ownership (id=%d): %w", id, err)
	}
	return applyOperationLeaseMatch{
		Exists:         true,
		BelongsToLease: applyID == lease.ApplyID,
	}, nil
}

// operationGuardKind selects which lease (if any) guards an operation write.
type operationGuardKind int

const (
	// operationGuardNone performs an unguarded write (no lease in context).
	operationGuardNone operationGuardKind = iota
	// operationGuardApply guards on the parent apply's lease token.
	operationGuardApply
	// operationGuardOperation guards on the operation row's own lease token.
	operationGuardOperation
)

// operationWriteGuard carries the lease that authorizes a write to an
// apply_operations row, plus the SQL fragments needed to enforce it. An
// operation lease takes precedence over the parent apply lease so the operator
// can move to operation-scoped writes while still falling back to the apply
// lease for callers that have not adopted operation leases yet.
type operationWriteGuard struct {
	kind       operationGuardKind
	applyLease storage.ApplyLease
	opLease    storage.OperationLease
}

// updateStatement renders the guarded single-row UPDATE against
// apply_operations for the store's dialect. The apply-lease guard joins the
// parent applies row, so its statement goes through the dialect's joined-UPDATE
// rendering; the other guards produce a portable single-table UPDATE. In both
// shapes the WHERE placeholders follow the SET placeholders, so callers append
// the row ID and then args() to their SET arguments.
//
// The apply-lease guard's token check is built with the dialect's
// LeaseTokenFence, so it serializes against a concurrent lease steal on every
// dialect: MySQL's joined rendering locks the applies row it scans, and
// PostgreSQL's fence locks it explicitly. The operation-lease guard checks the
// token on the updated row itself, which every dialect locks.
//
// Assignment columns are unqualified (the dialect qualifies them where its
// syntax requires); expressions that read current row values qualify them with
// the "ao" alias, which is valid in every rendering. Every guarded write stamps
// updated_at: the column is the claim's lease heartbeat read by the staleness
// predicates, and stamping is the application's responsibility on every
// dialect, so the stamp is appended here rather than left to each caller.
func (g operationWriteGuard) updateStatement(d Dialect, assignments []JoinedUpdateAssignment) string {
	stamped := make([]JoinedUpdateAssignment, 0, len(assignments)+1)
	stamped = append(stamped, assignments...)
	stamped = append(stamped, JoinedUpdateAssignment{Column: "updated_at", Expr: "NOW()"})
	if g.kind == operationGuardApply {
		return d.JoinedUpdate(
			"apply_operations", "ao", "applies", "a", "a.id = ao.apply_id",
			stamped,
			"ao.id = ? AND ao.apply_id = ? AND "+d.LeaseTokenFence("applies", "a", "id", "lease_token"),
		)
	}
	sets := make([]string, len(stamped))
	for i, assignment := range stamped {
		sets[i] = assignment.Column + " = " + assignment.Expr
	}
	predicate := "ao.id = ?"
	if g.kind == operationGuardOperation {
		predicate += " AND ao.lease_token = ?"
	}
	return "UPDATE apply_operations ao SET " + strings.Join(sets, ", ") + " WHERE " + predicate
}

// args returns the bind args matching updateStatement's guard predicate, to
// append after the statement's own arguments and the row ID.
func (g operationWriteGuard) args() []any {
	switch g.kind {
	case operationGuardOperation:
		return []any{g.opLease.Token}
	case operationGuardApply:
		return []any{g.applyLease.ApplyID, g.applyLease.Token}
	default:
		return nil
	}
}

// operationWriteGuardFromContext resolves the guard for an operation write,
// preferring an operation lease over the parent apply lease. An invalid lease
// is fail-closed: it returns an error rather than degrading to an unguarded
// write.
func operationWriteGuardFromContext(ctx context.Context) (operationWriteGuard, error) {
	if lease, ok := storage.OperationLeaseFromContext(ctx); ok {
		if !lease.Valid() {
			return operationWriteGuard{}, fmt.Errorf("invalid operation lease: %w", storage.ErrApplyLeaseLost)
		}
		return operationWriteGuard{kind: operationGuardOperation, opLease: lease}, nil
	}
	if lease, ok := storage.ApplyLeaseFromContext(ctx); ok {
		if !lease.Valid() {
			return operationWriteGuard{}, fmt.Errorf("invalid apply_operation lease: %w", storage.ErrApplyLeaseLost)
		}
		return operationWriteGuard{kind: operationGuardApply, applyLease: lease}, nil
	}
	return operationWriteGuard{kind: operationGuardNone}, nil
}

// MarkCompleted sets state=completed and stamps completed_at=NOW().
// Returns storage.ErrApplyOperationNotFound if no row matches the ID.
//
// Idempotent: a retry within the same MySQL DATETIME second on an already-
// completed row may leave every column unchanged, producing RowsAffected=0.
// checkUpdatedOrExists disambiguates that no-op from a missing row so we
// don't spuriously return ErrApplyOperationNotFound.
func (s *applyOperationStore) MarkCompleted(ctx context.Context, id int64) error {
	return s.execStateUpdate(ctx, id, "mark apply_operation completed",
		[]JoinedUpdateAssignment{
			{Column: "state", Expr: "?"},
			{Column: "completed_at", Expr: "COALESCE(ao.completed_at, NOW())"},
		}, state.ApplyOperation.Completed)
}

// MarkFailed sets state=failed, error_message, and stamps completed_at=NOW().
// Returns storage.ErrApplyOperationNotFound if no row matches the ID.
//
// Idempotent: same rationale as MarkCompleted — a retry within the same
// DATETIME second on an already-failed row with the same error_message can
// produce RowsAffected=0, which checkUpdatedOrExists disambiguates from
// a missing row.
func (s *applyOperationStore) MarkFailed(ctx context.Context, id int64, errMsg string) error {
	return s.execStateUpdate(ctx, id, "mark apply_operation failed",
		[]JoinedUpdateAssignment{
			{Column: "state", Expr: "?"},
			{Column: "error_message", Expr: "?"},
			{Column: "completed_at", Expr: "COALESCE(ao.completed_at, NOW())"},
		},
		state.ApplyOperation.Failed, nullString(storedMessage(ctx, "apply_operations.error_message", errMsg, nil)))
}

// MarkFailedRetryable sets state=failed_retryable and error_message, leaving
// completed_at untouched: the row is resumable, not terminal, so it carries no
// completion time. The write goes through the same lease guard as MarkFailed.
// Returns storage.ErrApplyOperationNotFound if no row matches the ID.
//
// Idempotent for the same reason as MarkFailed: re-issuing it against a row
// already failed_retryable with the same message may report zero rows changed,
// which checkUpdatedOrExists disambiguates from a missing row.
func (s *applyOperationStore) MarkFailedRetryable(ctx context.Context, id int64, errMsg string) error {
	return s.execStateUpdate(ctx, id, "mark apply_operation failed_retryable",
		[]JoinedUpdateAssignment{
			{Column: "state", Expr: "?"},
			{Column: "error_message", Expr: "?"},
		},
		state.ApplyOperation.FailedRetryable, nullString(storedMessage(ctx, "apply_operations.error_message", errMsg, nil)))
}

// MarkTerminal sets the given terminal state and stamps completed_at=NOW().
// Returns storage.ErrApplyOperationNotFound if no row matches the ID.
//
// For terminal states that record a reconciliation time (cancelled, reverted).
// stopped is resumable and must keep completed_at nil — use UpdateState for it.
//
// Idempotent: COALESCE preserves completed_at, and re-applying the same state
// is a no-op, so a re-issue against an already-terminal row returns nil.
func (s *applyOperationStore) MarkTerminal(ctx context.Context, id int64, newState string) error {
	return s.execStateUpdate(ctx, id, fmt.Sprintf("mark apply_operation terminal (state=%s)", newState),
		[]JoinedUpdateAssignment{
			{Column: "state", Expr: "?"},
			{Column: "completed_at", Expr: "COALESCE(ao.completed_at, NOW())"},
		}, newState)
}

// ApplyIdentifierForRemoteApply returns the identifier of the apply this control
// plane dispatched as externalID, or "" when it dispatched no such thing.
//
// An empty externalID correlates to nothing by definition, and is answered
// without a query so that stays true however the column spells "none". The
// answer happens to be the same today, since an unrecorded id is stored as NULL
// and NULL matches nothing; making it a property of the method instead means a
// caller with no identifier can never be correlated to every operation that has
// none, which would name an unrelated schema change as the one to go look at.
//
// Distinct parents are counted rather than taking the first row: sibling
// operations of one deployment share a remote apply, so many rows for one
// parent is the normal shape, but two parents for one remote apply means the
// one-remote-apply-per-deployment invariant has already been violated. Naming
// either one would send an operator to the wrong schema change, so the store
// reports the ambiguity instead.
func (s *applyOperationStore) ApplyIdentifierForRemoteApply(ctx context.Context, externalID string) (string, error) {
	if externalID == "" {
		return "", nil
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT a.apply_identifier
		FROM applies a
		WHERE a.external_id = ?
		UNION
		SELECT a.apply_identifier
		FROM apply_operations o
		JOIN applies a ON a.id = o.apply_id
		WHERE o.external_id = ?
	`, externalID, externalID)
	if err != nil {
		return "", fmt.Errorf("query apply identifier for remote apply %q: %w", externalID, err)
	}
	defer utils.CloseAndLog(rows)

	var identifiers []string
	for rows.Next() {
		var identifier string
		if err := rows.Scan(&identifier); err != nil {
			return "", fmt.Errorf("scan apply identifier for remote apply %q: %w", externalID, err)
		}
		identifiers = append(identifiers, identifier)
	}
	if err := rows.Err(); err != nil {
		return "", fmt.Errorf("iterate apply identifiers for remote apply %q: %w", externalID, err)
	}
	switch len(identifiers) {
	case 0:
		return "", nil
	case 1:
		return identifiers[0], nil
	default:
		return "", fmt.Errorf("remote apply %q correlates to %d applies (%s): %w",
			externalID, len(identifiers), strings.Join(identifiers, ", "), storage.ErrRemoteApplyDeploymentIDConflict)
	}
}

// SaveExternalID stores the remote data plane's apply_id on the operation row,
// together with its apply_operation_id when externalOperationID is non-empty.
// It refuses an empty apply id so callers do not convert a missing remote field
// into an apparent successful correlation. Both ids are written by one UPDATE:
// an operation that recorded its remote apply but not its remote operation
// could never be dispatched again (it already has a remote apply) nor
// addressed apart from its sibling operations (it has no remote operation).
//
// The write is atomic with the deployment's one-remote-apply invariant: in one
// transaction it locks the apply's operation rows, verifies the operation's
// deployment records no remote apply id other than the one being stored, and
// only then writes. Sibling operations of one deployment persist concurrently
// across the driver pool, so a check outside the writing transaction cannot
// stop two of them from each seeing "no id recorded yet" and committing
// divergent ids. Divergence — among the siblings themselves or between the
// siblings and this id — returns an error wrapping
// storage.ErrRemoteApplyDeploymentIDConflict.
func (s *applyOperationStore) SaveExternalID(ctx context.Context, applyID, operationID int64, externalID, externalOperationID string) error {
	if externalID == "" {
		return fmt.Errorf("save external id for apply_operation %d: external id is empty", operationID)
	}
	guard, err := operationWriteGuardFromContext(ctx)
	if err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return fmt.Errorf("begin save external id transaction for apply_operation %d: %w", operationID, err)
	}
	defer rollbackTx(ctx, tx, "save apply_operation external id")

	ops, err := lockApplyOperationsForUpdate(ctx, tx, applyID)
	if err != nil {
		return fmt.Errorf("lock apply_operations of apply %d before storing remote apply id for apply_operation %d: %w", applyID, operationID, err)
	}
	var current *storage.ApplyOperation
	for _, op := range ops {
		if op.ID == operationID {
			current = op
			break
		}
	}
	if current == nil {
		return fmt.Errorf("apply_operation %d does not belong to apply %d: %w", operationID, applyID, storage.ErrApplyOperationNotFound)
	}
	sharedID, err := storage.DeploymentRemoteApplyID(ops, current.Deployment)
	if err != nil {
		return fmt.Errorf("refusing to store remote apply id %q for apply_operation %d: %w: %w", externalID, operationID, err, storage.ErrRemoteApplyDeploymentIDConflict)
	}
	if sharedID != "" && sharedID != externalID {
		return fmt.Errorf("deployment %q of apply %d already correlates to remote apply %q, so storing %q for apply_operation %d is refused: %w", current.Deployment, applyID, sharedID, externalID, operationID, storage.ErrRemoteApplyDeploymentIDConflict)
	}
	if externalOperationID != "" && current.ExternalOperationID != "" && current.ExternalOperationID != externalOperationID {
		return fmt.Errorf("apply_operation %d already records remote apply_operation id %q, so overwriting it with %q is refused", operationID, current.ExternalOperationID, externalOperationID)
	}

	assignments := []JoinedUpdateAssignment{{Column: "external_id", Expr: "?"}}
	values := []any{externalID}
	if externalOperationID != "" {
		assignments = append(assignments, JoinedUpdateAssignment{Column: "external_operation_id", Expr: "?"})
		values = append(values, externalOperationID)
	}
	args := append(append(values, operationID), guard.args()...)
	query := guard.updateStatement(s.dialect, assignments)
	result, err := tx.ExecContext(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("save external id for apply_operation %d: %w", operationID, err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit save external id transaction for apply_operation %d: %w", operationID, err)
	}
	return s.checkUpdatedOrExists(ctx, result, operationID, guard, false)
}

// lockApplyOperationsForUpdate returns all child rows for an apply, locked
// FOR UPDATE inside the given transaction so concurrent writers that must
// agree across sibling rows serialize against each other.
func lockApplyOperationsForUpdate(ctx context.Context, tx *rebindTx, applyID int64) ([]*storage.ApplyOperation, error) {
	rows, err := tx.QueryContext(ctx, `
		SELECT `+applyOperationColumns+`
		FROM apply_operations
		WHERE apply_id = ?
		ORDER BY created_at, id
		FOR UPDATE
	`, applyID)
	if err != nil {
		return nil, fmt.Errorf("lock apply_operations for apply %d: %w", applyID, err)
	}
	defer utils.CloseAndLog(rows)

	return scanApplyOperations(rows)
}

// SaveEngineResumeState stores opaque engine state on the operation that owns
// the execution. It updates only resume-state columns (plus the updated_at
// heartbeat) so callers can persist engine progress without changing operation
// lifecycle state.
func (s *applyOperationStore) SaveEngineResumeState(ctx context.Context, operationID int64, resumeState *storage.EngineResumeState) error {
	if resumeState == nil {
		return fmt.Errorf("save engine resume state for apply_operation %d: resume state is nil", operationID)
	}
	if resumeState.ApplyOperationID != 0 && resumeState.ApplyOperationID != operationID {
		return fmt.Errorf("save engine resume state for apply_operation %d: resume state belongs to apply_operation %d", operationID, resumeState.ApplyOperationID)
	}
	guard, err := operationWriteGuardFromContext(ctx)
	if err != nil {
		return err
	}
	metadata := resumeState.Metadata
	if metadata == "" {
		metadata = "{}"
	}
	args := append([]any{nullString(resumeState.MigrationContext), metadata, operationID}, guard.args()...)
	query := guard.updateStatement(s.dialect, []JoinedUpdateAssignment{
		{Column: "engine_resume_context", Expr: "?"},
		{Column: "engine_resume_metadata", Expr: "?"},
	})
	result, err := s.db.ExecContext(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("save engine resume state for apply_operation %d: %w", operationID, err)
	}
	return s.checkUpdatedOrExists(ctx, result, operationID, guard, false)
}

// GetEngineResumeState returns opaque engine state for an operation. Missing
// state is distinct from a missing operation so control/progress callers can
// surface the storage invariant violation clearly.
func (s *applyOperationStore) GetEngineResumeState(ctx context.Context, operationID int64) (*storage.EngineResumeState, error) {
	var contextVal sql.NullString
	var metadata sql.NullString
	err := s.db.QueryRowContext(ctx, `
		SELECT engine_resume_context, engine_resume_metadata
		FROM apply_operations
		WHERE id = ?
	`, operationID).Scan(&contextVal, &metadata)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, storage.ErrApplyOperationNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get engine resume state for apply_operation %d: %w", operationID, err)
	}
	if !metadata.Valid || metadata.String == "" {
		return nil, storage.ErrEngineResumeStateNotFound
	}
	return &storage.EngineResumeState{
		ApplyOperationID: operationID,
		MigrationContext: contextVal.String,
		Metadata:         metadata.String,
	}, nil
}

// ClearEngineResumeState removes an operation's engine resume state under the
// caller's lease guard, so the next GetEngineResumeState reports the state
// missing. See storage.ApplyOperationStore.
//
// Idempotent: clearing a row whose state is already absent leaves the state
// columns as they are, and checkUpdatedOrExists disambiguates an unchanged row
// from a missing one.
func (s *applyOperationStore) ClearEngineResumeState(ctx context.Context, operationID int64) error {
	return s.execStateUpdate(ctx, operationID, "clear engine resume state for apply_operation",
		[]JoinedUpdateAssignment{
			{Column: "engine_resume_context", Expr: "NULL"},
			{Column: "engine_resume_metadata", Expr: "NULL"},
		})
}

// SaveProgressMetadata stores the engine's latest progress display metadata as
// a JSON object on the operation that owns the execution. The operation write
// guard preserves OW-2 by rejecting writes from a displaced driver.
func (s *applyOperationStore) SaveProgressMetadata(ctx context.Context, operationID int64, metadata map[string]string) error {
	if metadata == nil {
		metadata = make(map[string]string)
	}
	encoded, err := json.Marshal(metadata)
	if err != nil {
		return fmt.Errorf("encode progress metadata for apply_operation %d: %w", operationID, err)
	}
	guard, err := operationWriteGuardFromContext(ctx)
	if err != nil {
		return err
	}
	args := append([]any{nullJSON(encoded), operationID}, guard.args()...)
	query := guard.updateStatement(s.dialect, []JoinedUpdateAssignment{{Column: "progress_metadata", Expr: "?"}})
	result, err := s.db.ExecContext(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("save progress metadata for apply_operation %d: %w", operationID, err)
	}
	return s.checkUpdatedOrExists(ctx, result, operationID, guard, false)
}

// finalizerFinalizesWorkSQL matches when the group_finalizer at finalizerAlias
// finalizes the work at workAlias: the finalizer's key ends in the
// group_finalizer segment after a non-empty scope, and the work's key is that
// scope or begins with it and the delimiter. It is state.FinalizerFinalizesWork
// in SQL, so the claim query and every rollout projection agree on which work
// a finalizer waits for and is orphaned by: one namespace of one target, in
// both the single-target and the targets-list key shape. A finalizer and its
// work also share a deployment, which callers match separately. Every
// comparison is byte-exact through the dialect's binary collation, as the Go
// rule's string comparisons are: namespaces and tables are case-significant,
// so "orders/group_finalizer" never finalizes "Orders/-80/orders" work. The
// fragment takes no placeholders.
func finalizerFinalizesWorkSQL(d Dialect, finalizerAlias, workAlias string) string {
	suffix := state.OperationKeyDelimiter + state.GroupFinalizerKeySegment
	suffixLen := strconv.Itoa(len(suffix))
	finalizerKey := finalizerAlias + `.operation_key`
	workKey := workAlias + `.operation_key`
	scopeLen := `CHAR_LENGTH(` + finalizerKey + `) - ` + suffixLen
	// The scope with the delimiter that closes it, so ns_0 never claims
	// ns_01's work.
	scopeWithDelimiterLen := scopeLen + ` + ` + strconv.Itoa(len(state.OperationKeyDelimiter))
	bin := d.BinaryCollation
	return `(
		CHAR_LENGTH(` + finalizerKey + `) > ` + suffixLen + `
		AND ` + bin(`RIGHT(`+finalizerKey+`, `+suffixLen+`)`) + ` = '` + suffix + `'
		AND (
			` + bin(workKey) + ` = ` + bin(`LEFT(`+finalizerKey+`, `+scopeLen+`)`) + `
			OR ` + bin(`LEFT(`+workKey+`, `+scopeWithDelimiterLen+`)`) + ` = ` + bin(`LEFT(`+finalizerKey+`, `+scopeWithDelimiterLen+`)`) + `
		)
	)`
}

// orphanedFinalizerSQL matches a group_finalizer at alias that nothing will
// ever start: it has not started (pending, or stopped before it started) and
// work it finalizes has terminally failed. Its own claim waits for that work
// to complete, and a failed operation never runs again, so it holds the
// rollout exactly as long as the failure that orphaned it does, and no longer.
// state.RolloutChildren (pkg/state/rollout.go) applies the same predicate to
// loaded rows for every rollout state derivation. The fragment references the
// alias it is given; its placeholders are listed by orphanedFinalizerArgs.
func orphanedFinalizerSQL(d Dialect, alias string) string {
	return `(
	` + alias + `.operation_kind = ?
	AND ` + alias + `.state IN (?, ?)
	AND EXISTS (
		SELECT 1
		FROM apply_operations AS orphaning
		WHERE orphaning.apply_id = ` + alias + `.apply_id
			AND orphaning.deployment = ` + alias + `.deployment
			AND orphaning.operation_kind = ?
			AND ` + finalizerFinalizesWorkSQL(d, alias, "orphaning") + `
			AND orphaning.state = ?
	)
)`
}

// orphanedFinalizerArgs returns the positional arguments for
// orphanedFinalizerSQL, in placeholder order: the finalizer kind, pending,
// stopped, the work kind and failed.
func orphanedFinalizerArgs() []any {
	return []any{
		storage.ApplyOperationKindGroupFinalizer,
		state.ApplyOperation.Pending,
		state.ApplyOperation.Stopped,
		storage.ApplyOperationKindWork,
		state.ApplyOperation.Failed,
	}
}

// orphanedStepSQL matches a table step at alias that nothing will ever start:
// it has not started (pending, or stopped before it started) and work of an
// earlier step in its deployment settled without completing. The step gate
// (rolloutStepGateSQL) starts a step only once every earlier one has
// completed, so the row is dead rather than queued. It is
// state.StepRowCanNeverPass applied the way state.RolloutChildren applies it,
// so the claim and the derivation agree on which steps a failure has ended.
// The fragment references the alias it is given; its placeholders are listed
// by orphanedStepArgs.
func orphanedStepSQL(alias string) string {
	return `(
	` + alias + `.rollout_step > 0
	AND ` + alias + `.state IN (?, ?)
	AND EXISTS (
		SELECT 1
		FROM apply_operations AS ended_step
		WHERE ended_step.apply_id = ` + alias + `.apply_id
			AND ended_step.deployment = ` + alias + `.deployment
			AND ended_step.operation_kind = ?
			AND ended_step.rollout_step > 0
			AND ended_step.rollout_step < ` + alias + `.rollout_step
			AND ended_step.state IN (?, ?, ?)
	)
)`
}

// orphanedStepArgs returns the positional arguments for orphanedStepSQL, in
// placeholder order: pending, stopped, the work kind, and the three states a
// step row can never get past.
func orphanedStepArgs() []any {
	return []any{
		state.ApplyOperation.Pending,
		state.ApplyOperation.Stopped,
		storage.ApplyOperationKindWork,
		state.ApplyOperation.Failed,
		state.ApplyOperation.Cancelled,
		state.ApplyOperation.Reverted,
	}
}

// orphanedOperationSQL matches a row at alias that no claim will ever start,
// for either reason state.RolloutChildren marks a row Orphaned: a finalizer
// whose work failed, or a table step behind one that can never pass. The
// derivation settles a rollout without such rows, so a selection that waits
// for every row to settle has to leave them out the same way, or it waits for
// a row that never moves. Its placeholders are listed by orphanedOperationArgs.
func orphanedOperationSQL(d Dialect, alias string) string {
	return `(` + orphanedFinalizerSQL(d, alias) + ` OR ` + orphanedStepSQL(alias) + `)`
}

// orphanedOperationArgs returns the positional arguments for
// orphanedOperationSQL, in placeholder order.
func orphanedOperationArgs() []any {
	return append(orphanedFinalizerArgs(), orphanedStepArgs()...)
}

// heldBackByFailClosedFailureSQL matches a row at alias that no driver has
// started — pending, or stopped before it was ever claimed — under a rollout a
// fail-closed failure has already decided: a sibling in the same apply
// terminally failed under a policy that neither continues past the failure
// nor pauses for a release. Only a halting policy, or one the rollout does not
// recognize, fails closed; a paused rollout either waits for its release or
// continues once released, so a paused failure never ends a queued sibling.
// The operation claim admits a later member past a failure only under those
// two policies, so a row this matches is one nothing will ever start, and
// state.DeriveRolloutApplyState records the verdict without waiting on it. A
// selection that waits for every row to settle has to read it the same way,
// or the rollout the derivation has already failed is never handed to the
// projection that records that failure. The fragment references the alias it
// is given; its placeholders are listed by heldBackByFailClosedFailureArgs.
func heldBackByFailClosedFailureSQL(alias string) string {
	return `(
	(
		` + alias + `.state = ?
		OR (` + alias + `.state = ? AND ` + alias + `.started_at IS NULL)
	)
	AND EXISTS (
		SELECT 1
		FROM apply_operations AS fail_closed
		WHERE fail_closed.apply_id = ` + alias + `.apply_id
			AND fail_closed.state = ?
			AND fail_closed.on_failure NOT IN (?, ?)
	)
)`
}

// heldBackByFailClosedFailureArgs returns the positional arguments for
// heldBackByFailClosedFailureSQL, in placeholder order: pending, stopped,
// failed, and the two policies that do not fail closed.
func heldBackByFailClosedFailureArgs() []any {
	return []any{
		state.ApplyOperation.Pending,
		state.ApplyOperation.Stopped,
		state.ApplyOperation.Failed,
		storage.OnFailureContinue,
		storage.OnFailurePause,
	}
}

// releasedFailureExemptionSQL stops a terminal-failed earlier sibling from
// blocking a later deployment's claim once the rollout policy says to keep
// going: on_failure='continue', or on_failure='pause' after a release control
// request latches the rollout open. A release latches while pending or
// completed; a failed release does not (fail-closed), mirroring
// storage.ApplyControlRequest.ReleasesPausedRollout. Only terminal `failed` is
// exempted — in-flight or recoverable earlier siblings still block — together
// with a finalizer that failure orphaned (orphanedFinalizerSQL), which can
// never start and so would otherwise hold every later member forever behind a
// failure the policy has already let them pass. The fragment references the
// apply_operations and earlier aliases, so the copy claim's work and finalizer
// gates (FindNextApplyOperation) and the cutover claim
// (FindNextApplyOperationCutover) embed it identically, and a later member
// that one of them admits past the failure is admitted by the others too.
// Placeholders, in order: earlier-failed state, the orphanedFinalizerSQL
// placeholders, continue, pause, release operation, pending, completed (see
// releasedFailureExemptionArgs).
func releasedFailureExemptionSQL(d Dialect) string {
	return `NOT (
	(
		earlier.state = ?
		OR ` + orphanedFinalizerSQL(d, "earlier") + `
	)
	AND (
		apply_operations.on_failure = ?
		OR (
			apply_operations.on_failure = ?
			AND EXISTS (
				SELECT 1
				FROM apply_control_requests AS release_req
				WHERE release_req.apply_id = apply_operations.apply_id
					AND release_req.operation = ?
					AND release_req.status IN (?, ?)
			)
		)
	)
)`
}

// earlierRolloutMemberSQL matches an earlier sibling that belongs to a
// different rollout member than the candidate row. A rollout member is a
// (deployment, target) pair: a deployments map gives each member its own
// deployment, and a targets list gives each member its own target within one
// deployment. Operations of the same member — one target's per-shard,
// per-namespace work and its finalizers — share both columns, so this
// fragment never gates one on another and their copies start in parallel.
// Their cutovers are still ordered under barrier and parallel by the cutover
// claim, which has no member filter, and a finalizer still waits for its
// member's work through the finalizer arm. Every operation row stamps its
// member's target at creation, and a row with no target (a single-target
// shape) shares the empty value with its siblings, so the target half only
// ever separates rows that name different targets. The fragment references
// the apply_operations and earlier aliases and takes no placeholders.
const earlierRolloutMemberSQL = `(
	earlier.deployment <> apply_operations.deployment
	OR earlier.target <> apply_operations.target
)`

// rolloutMembersOrderedHereSQL holds when this store is the plane that orders
// the candidate's rollout members, which is every apply except one a remote
// dispatch created. A dispatched apply carries the idempotency key its
// dispatcher stamped, and every operation of it arrived as its own dispatch
// that the dispatcher had already admitted under the rollout's cutover and
// on_failure policy. Ordering those operations a second time here, under the
// rolling and halt defaults their rows carry, would serialize a parallel
// rollout and hold a later member pending behind an earlier one the
// dispatcher already settled. The copy-start gate therefore leaves member
// order to the dispatcher on such an apply; the cutovers it sends name the
// operation they are for. The fragment references the apply_operations alias
// and takes no placeholders.
const rolloutMembersOrderedHereSQL = `NOT EXISTS (
	SELECT 1
	FROM applies AS dispatched
	WHERE dispatched.id = apply_operations.apply_id
		AND dispatched.idempotency_key IS NOT NULL
)`

// earlierSiblingHoldsCutoverSQL is the cutover hold rule: an earlier sibling
// (lower created_at, id — deployment_order as materialized at apply-create)
// holds a later operation's cutover as earlierHoldsUnderOrderedCutoverSQL
// says, unless releasedFailureExemptionSQL lets a terminal-failed one stop
// holding where on_failure continues past it. It references the
// apply_operations (the operation whose cutover is asked about) and earlier
// aliases, so the automatic cutover claim (FindNextApplyOperationCutover) and
// the manual-request check (CutoverBlocker) evaluate the same rule.
// pkg/presentation holdsCutover is the render-side mirror. Placeholders: see
// earlierSiblingHoldsCutoverArgs.
func earlierSiblingHoldsCutoverSQL(d Dialect) string {
	return `earlier.apply_id = apply_operations.apply_id
	AND (earlier.created_at, earlier.id) < (apply_operations.created_at, apply_operations.id)
	AND ` + earlierHoldsUnderOrderedCutoverSQL() + `
	AND ` + releasedFailureExemptionSQL(d)
}

// earlierSiblingHoldsCutoverArgs returns the positional arguments for
// earlierSiblingHoldsCutoverSQL, in placeholder order.
func earlierSiblingHoldsCutoverArgs() []any {
	return append(earlierHoldsUnderOrderedCutoverArgs(), releasedFailureExemptionArgs()...)
}

// earlierHoldsUnderOrderedCutoverSQL is the rule by which an earlier operation
// holds a later one's cutover, and its finalizer, under an ordered cutover
// policy (barrier or parallel). It splits on deployment:
//
//   - An earlier operation of another deployment holds until it has completed,
//     its revert window included, so deployments cut over strictly in order
//     and the first one finishes before the next one starts.
//   - An earlier operation of the same deployment, such as another of its
//     targets or shards, holds only while it is in a state the rollout halts
//     on (earlierMemberHoldsSQL). One still copying, parked, cutting over or
//     complete holds nothing, so the targets of one deployment each cut over
//     as soon as their own copy is ready.
//
// The fragment references the apply_operations and earlier aliases; its
// placeholders are listed by earlierHoldsUnderOrderedCutoverArgs.
func earlierHoldsUnderOrderedCutoverSQL() string {
	return `(
	(
		earlier.deployment <> apply_operations.deployment
		AND earlier.state <> ?
	)
	OR (
		earlier.deployment = apply_operations.deployment
		AND ` + earlierMemberHoldsSQL() + `
	)
)`
}

// earlierHoldsUnderOrderedCutoverArgs returns the positional arguments for
// earlierHoldsUnderOrderedCutoverSQL, in placeholder order.
func earlierHoldsUnderOrderedCutoverArgs() []any {
	return append([]any{state.ApplyOperation.Completed}, earlierMemberHoldsArgs()...)
}

// earlierMemberHoldsSQL matches an earlier operation in a state the rollout
// halts on (memberHoldStates), or one whose drive is riding out a data-plane
// retry. A remote data plane parks its apply between recovery attempts while
// the drive keeps its lease and keeps polling, so the operation row stays in
// its active state and only the operation's task rows record the retry. The
// rollout halts on that retry exactly as on a failed_retryable row, so the
// task rows count as the same evidence. The fragment references the earlier
// alias; its placeholders are listed by earlierMemberHoldsArgs.
func earlierMemberHoldsSQL() string {
	return `(
	earlier.state IN (` + placeholders(len(memberHoldStates())) + `)
	OR EXISTS (
		SELECT 1
		FROM tasks AS retrying_task
		WHERE retrying_task.apply_operation_id = earlier.id
			AND retrying_task.state = ?
	)
)`
}

// earlierMemberHoldsArgs returns the positional arguments for
// earlierMemberHoldsSQL, in placeholder order.
func earlierMemberHoldsArgs() []any {
	return append(stringArgs(memberHoldStates()), state.Task.FailedRetryable)
}

// memberHoldStates lists the states in which an earlier operation of the same
// deployment holds a later one's cutover and finalizer under an ordered
// cutover policy (barrier or parallel): the states a rollout halts on rather
// than waits through. Failed is final unless on_failure continues past it; retrying and
// stopped may still go either way, so they hold until they resolve; cancelled
// and reverted mean the rollout is not going ahead on that member. A retry a
// live drive rides out holds too, by its task rows (earlierMemberHoldsSQL).
// The list must match storage.CutoverHoldState and pkg/presentation
// holdsCutover.
func memberHoldStates() []string {
	return []string{
		state.ApplyOperation.Failed,
		state.ApplyOperation.FailedRetryable,
		state.ApplyOperation.Stopped,
		state.ApplyOperation.Cancelled,
		state.ApplyOperation.Reverted,
	}
}

// earlierFinalizerAtBarrierSQL matches an earlier group_finalizer that the
// barrier copy gate treats as having reached the barrier. A finalizer never
// parks at waiting_for_cutover: it stays pending until its member's work has
// cut over and completed, then publishes in one running step. Counting pending
// or running as blocking would hold every later member's copy until the
// earlier member had fully cut over, which is rolling, not barrier. Letting
// the copy start publishes nothing: the later member's cutover and its
// finalizer both still wait for this finalizer to complete. While the earlier
// member's work is still copying, or has failed, that work blocks the later
// copy on its own; where the policy exempts that failure, the finalizer it
// orphaned is exempted with it at every later step (orphanedFinalizerSQL), so
// the copy this lets start is never parked behind a finalizer nothing will
// run. A stopped, failed_retryable or failed finalizer still blocks, as the
// matching work states do. The fragment references the earlier alias; its
// placeholders, in order, are the finalizer kind, pending and running (see
// earlierFinalizerAtBarrierArgs).
const earlierFinalizerAtBarrierSQL = `(
	earlier.operation_kind = ?
	AND earlier.state IN (?, ?)
)`

// earlierFinalizerAtBarrierArgs returns the positional arguments for
// earlierFinalizerAtBarrierSQL, in placeholder order.
func earlierFinalizerAtBarrierArgs() []any {
	return []any{
		storage.ApplyOperationKindGroupFinalizer,
		state.ApplyOperation.Pending,
		state.ApplyOperation.Running,
	}
}

// finalizerStartGateSQL is the gate a group_finalizer starts through, on every
// claim arm that can start one. It waits for the work it finalizes to
// complete (a namespace whose only change is its VSchema has no such work).
// Earlier members then hold it the way they hold a cutover: under barrier and
// parallel as earlierHoldsUnderOrderedCutoverSQL says, so an earlier
// deployment holds until it has completed and an earlier target of the same
// deployment only while the rollout halts on it, and under rolling, and any
// unrecognized policy, which fails closed to the serial gate, until every
// earlier member has completed. Both carry the on_failure exemption.
// The fragment references the apply_operations alias; its placeholders are
// listed by finalizerStartGateArgs.
func finalizerStartGateSQL(d Dialect) string {
	return `(
	NOT EXISTS (
		SELECT 1
		FROM apply_operations AS sibling
		WHERE sibling.apply_id = apply_operations.apply_id
			AND sibling.deployment = apply_operations.deployment
			AND sibling.operation_kind = ?
			AND ` + finalizerFinalizesWorkSQL(d, "apply_operations", "sibling") + `
			AND sibling.state <> ?
	)
	AND NOT EXISTS (
		SELECT 1
		FROM apply_operations AS earlier
		WHERE earlier.apply_id = apply_operations.apply_id
			AND ` + earlierRolloutMemberSQL + `
			AND ` + rolloutMembersOrderedHereSQL + `
			AND (earlier.created_at, earlier.id) < (apply_operations.created_at, apply_operations.id)
			AND (
				(
					apply_operations.cutover_policy IN (?, ?)
					AND ` + earlierHoldsUnderOrderedCutoverSQL() + `
				)
				OR (
					apply_operations.cutover_policy NOT IN (?, ?)
					AND earlier.state <> ?
				)
			)
			AND ` + releasedFailureExemptionSQL(d) + `
	)
)`
}

// finalizerStartGateArgs returns the positional arguments for
// finalizerStartGateSQL, in placeholder order.
func finalizerStartGateArgs() []any {
	args := []any{
		storage.ApplyOperationKindWork,
		state.ApplyOperation.Completed,
		storage.CutoverPolicyBarrier, storage.CutoverPolicyParallel,
	}
	args = append(args, earlierHoldsUnderOrderedCutoverArgs()...)
	args = append(args,
		storage.CutoverPolicyBarrier, storage.CutoverPolicyParallel,
		state.ApplyOperation.Completed,
	)
	return append(args, releasedFailureExemptionArgs()...)
}

// workStartGateSQL gates a work row's first start on failure admission and
// cutover_policy-aware phase sequencing (see FindNextApplyOperation). A failed
// earlier member blocks under every cutover policy unless the on_failure
// exemption releases it. Under barrier an earlier sibling stops blocking once
// it reaches the cutover barrier or succeeds, and an earlier group_finalizer
// counts as at the barrier while pending or running (earlierFinalizerAtBarrierSQL).
// Parallel leaves copy start unordered, but still obeys failure admission.
// Under rolling, and any unrecognized value, which fails closed to the serial
// gate via NOT IN (barrier, parallel), only a completed earlier sibling stops
// blocking. A table step of a rollout that runs table by table also waits on
// rolloutStepGateSQL. The fragment references the apply_operations alias; see
// workStartGateArgs for its placeholders.
func workStartGateSQL(d Dialect) string {
	return `(
NOT EXISTS (
	SELECT 1
	FROM apply_operations AS earlier
	WHERE earlier.apply_id = apply_operations.apply_id
		AND ` + earlierRolloutMemberSQL + `
		AND ` + rolloutMembersOrderedHereSQL + `
		AND (earlier.created_at, earlier.id) < (apply_operations.created_at, apply_operations.id)
		AND (
			earlier.state = ?
			OR (
				apply_operations.cutover_policy = ?
				AND earlier.state NOT IN (?, ?, ?, ?)
				AND NOT ` + earlierFinalizerAtBarrierSQL + `
			)
			OR (
				apply_operations.cutover_policy NOT IN (?, ?)
				AND earlier.state <> ?
			)
		)
		AND ` + releasedFailureExemptionSQL(d) + `
)
AND ` + sameMemberFailureGateSQL(d) + `
AND ` + rolloutStepGateSQL + `
)`
}

// sameMemberFailureGateSQL holds a work row back once another work row of its
// own rollout member has failed, under the same on_failure exemption that lets
// a later member past an earlier one's failure. One member's work rows, such
// as a target's per-shard work, start in parallel rather than in order, so the
// member gate above never compares them. The gate holds every work row of
// the member, whatever change it runs. Most of them are the member's shards,
// which run the same change on the same schema, so a failure on one usually
// repeats on the rest; holding the member's other work too is the fail-safe
// side of the same rule. The
// failed row takes the earlier alias only so the exemption can be shared with
// the member gate; it is a sibling of the same member, not an earlier one. As
// with the member gate, an apply a remote dispatch created leaves this to its
// dispatcher (rolloutMembersOrderedHereSQL). The fragment references the
// apply_operations alias; see sameMemberFailureGateArgs for its placeholders.
func sameMemberFailureGateSQL(d Dialect) string {
	return `NOT EXISTS (
	SELECT 1
	FROM apply_operations AS earlier
	WHERE earlier.apply_id = apply_operations.apply_id
		AND earlier.deployment = apply_operations.deployment
		AND earlier.target = apply_operations.target
		AND earlier.id <> apply_operations.id
		AND earlier.operation_kind = ?
		AND earlier.state = ?
		AND ` + rolloutMembersOrderedHereSQL + `
		AND ` + releasedFailureExemptionSQL(d) + `
)`
}

// sameMemberFailureGateArgs returns the positional arguments for
// sameMemberFailureGateSQL, in placeholder order.
func sameMemberFailureGateArgs() []any {
	args := []any{storage.ApplyOperationKindWork, state.ApplyOperation.Failed}
	return append(args, releasedFailureExemptionArgs()...)
}

// haltedBySameMemberFailureSQL matches a work row whose rollout member has a
// failed work sibling under on_failure halt, in either order: the stored-row
// counterpart of FailedSiblingHaltingOperation, which finds the same failure
// for a row that is still being driven. Under ST-10 such a row starts nothing
// new, its cutover included, and its running copy is cancelled.
// failedSiblingGuard, when not empty, is an extra condition on the failed
// sibling (aliased failed_sibling). The fragment references the
// apply_operations alias; see haltedBySameMemberFailureArgs for its
// placeholders.
func haltedBySameMemberFailureSQL(failedSiblingGuard string) string {
	guard := ""
	if failedSiblingGuard != "" {
		guard = `
			AND ` + failedSiblingGuard
	}
	return `(
	apply_operations.operation_kind = ?
	AND apply_operations.on_failure NOT IN (?, ?)
	AND EXISTS (
		SELECT 1
		FROM apply_operations AS failed_sibling
		WHERE failed_sibling.apply_id = apply_operations.apply_id
			AND failed_sibling.deployment = apply_operations.deployment
			AND failed_sibling.target = apply_operations.target
			AND failed_sibling.id <> apply_operations.id
			AND failed_sibling.operation_kind = ?
			AND failed_sibling.state = ?` + guard + `
	)
	AND ` + rolloutMembersOrderedHereSQL + `
)`
}

// haltedBySameMemberFailureArgs returns the positional arguments for
// haltedBySameMemberFailureSQL, in placeholder order.
func haltedBySameMemberFailureArgs() []any {
	return []any{
		storage.ApplyOperationKindWork, storage.OnFailureContinue, storage.OnFailurePause,
		storage.ApplyOperationKindWork, state.ApplyOperation.Failed,
	}
}

// parkedHaltedBySameMemberFailureSQL matches a work row parked at the cutover
// barrier that a same-member failure halts. A parked row has no drive to
// notice the failure, and the cutover claim will not take it, so the copy
// claim takes it for the drive that cancels its finished copy. The claim
// applies it only to an apply that does not defer its cutover: the reaper's
// ended-operation sweep records a stop on a deferred one instead, which saves
// each parked copy for the next apply. The claim
// leaves the row parked, so like a request-gated parked claim it is admitted
// only when the failure is newer than the row's last lease rotation, or once
// the row's heartbeat goes stale. Its placeholders are
// haltedBySameMemberFailureArgs.
func parkedHaltedBySameMemberFailureSQL(staleCutoff string) string {
	return haltedBySameMemberFailureSQL(`(
				apply_operations.lease_acquired_at IS NULL
				OR apply_operations.lease_acquired_at ` + string(rematchOnlyAfterLease) + ` failed_sibling.updated_at
				OR apply_operations.updated_at < ` + staleCutoff + `
			)`)
}

// rolloutStepGateSQL is the table-step boundary of a rollout that runs table by
// table: a work row of step N starts only once every row of an earlier step in
// its deployment has completed, so each table lands on every target before any
// target starts the next. It holds under every cutover_policy, since parallel
// and barrier order only targets within a step, and under every on_failure,
// since a failure the policy continues past lets the step's remaining targets
// run but never starts the next table on a fleet where one target is missing
// the last. A row of step zero runs its member's whole change and is never
// gated here, and an earlier step-zero row never holds one. As with the member
// gate, an apply a remote dispatch created leaves the order to its dispatcher
// (rolloutMembersOrderedHereSQL). The fragment references the apply_operations
// alias; its one placeholder is completed.
const rolloutStepGateSQL = `NOT EXISTS (
	SELECT 1
	FROM apply_operations AS earlier_step
	WHERE earlier_step.apply_id = apply_operations.apply_id
		AND earlier_step.deployment = apply_operations.deployment
		AND earlier_step.rollout_step > 0
		AND earlier_step.rollout_step < apply_operations.rollout_step
		AND earlier_step.state <> ?
		AND ` + rolloutMembersOrderedHereSQL + `
)`

// workStartGateArgs returns the positional arguments for workStartGateSQL,
// in placeholder order.
func workStartGateArgs() []any {
	args := []any{
		state.ApplyOperation.Failed,
		storage.CutoverPolicyBarrier,
		state.ApplyOperation.WaitingForCutover,
		state.ApplyOperation.CuttingOver,
		state.ApplyOperation.RevertWindow,
		state.ApplyOperation.Completed,
	}
	args = append(args, earlierFinalizerAtBarrierArgs()...)
	args = append(args,
		storage.CutoverPolicyBarrier,
		storage.CutoverPolicyParallel,
		state.ApplyOperation.Completed,
	)
	args = append(args, releasedFailureExemptionArgs()...)
	args = append(args, sameMemberFailureGateArgs()...)
	return append(args, state.ApplyOperation.Completed)
}

// operationStartGateSQL is the member-order gate every claim arm that starts
// an operation applies: a work row through workStartGateSQL, and a
// group_finalizer through finalizerStartGateSQL. The pending arm starts rows
// through it, and the stopped+start arm resumes through it the rows a stop
// caught before they ever started, so a stop and start cannot reorder the
// rollout. The fragment references the apply_operations alias; see
// operationStartGateArgs for its placeholders.
func operationStartGateSQL(d Dialect) string {
	return `(
	(
		apply_operations.operation_kind <> ?
		AND ` + workStartGateSQL(d) + `
	)
	OR (
		apply_operations.operation_kind = ?
		AND ` + finalizerStartGateSQL(d) + `
	)
)`
}

// operationStartGateArgs returns the positional arguments for
// operationStartGateSQL, in placeholder order.
func operationStartGateArgs() []any {
	args := []any{storage.ApplyOperationKindGroupFinalizer}
	args = append(args, workStartGateArgs()...)
	args = append(args, storage.ApplyOperationKindGroupFinalizer)
	return append(args, finalizerStartGateArgs()...)
}

// claimableParentSQL renders the gate that admits an operation to start only
// while its parent apply is itself claimable: not terminal, or stopped with a
// pending start request (see the claimable-parent comment in
// FindNextApplyOperation). terminalPlaceholders is the placeholder list for
// terminalApplyStates; see claimableParentArgs for the arguments.
func claimableParentSQL(terminalPlaceholders string) string {
	return `EXISTS (
	SELECT 1
	FROM applies a
	WHERE a.id = apply_operations.apply_id
		AND (
			a.state NOT IN (` + terminalPlaceholders + `)
			OR (
				a.state = ?
				AND EXISTS (
					SELECT 1
					FROM apply_control_requests cr
					WHERE cr.apply_id = a.id
						AND cr.operation = ?
						AND cr.status = ?
				)
			)
		)
)`
}

// claimableParentArgs returns the positional arguments for
// claimableParentSQL, in placeholder order.
func claimableParentArgs() []any {
	args := stringArgs(terminalApplyStates())
	return append(args,
		state.Apply.Stopped,
		storage.ControlOperationStart, storage.ControlRequestPending)
}

// freshLeaseCountSQL counts the operation leases the candidate row's parent
// apply already holds: sibling operations in an active state, owned by some
// driver, whose heartbeat is still inside the staleness window. It is the
// measure behind maxDriversPerApply: it is how many drivers the
// apply occupies right now.
//
// Neither a stale-lease row nor a released one is counted. A stale row's driver
// is gone and the row is claimable again by the recovery clauses, so counting it
// would let a dead driver keep an apply capped out of the pool; a row released
// at the cutover barrier clears its lease and backdates its heartbeat, so it is
// parked, not occupying anything.
//
// The cap is a filter on the arms that start work, never a sort key. Sorting by the
// count would replace the indexed (created_at, id) walk with a full sort that
// evaluates a correlated subquery per row, which is the claim cost the ordering
// index exists to avoid. Filtering keeps the index walk: a driver steps past a
// capped apply's rows to the next apply's oldest claimable row, which is the
// fairness the cap is for.
//
// It takes two format arguments in order: the occupying-state placeholder list
// and the dialect's staleness cutoff expression, and one positional argument per
// occupying state.
const freshLeaseCountSQL = `(
			SELECT COUNT(*)
			FROM apply_operations AS busy
			WHERE busy.apply_id = apply_operations.apply_id
				AND busy.lease_owner <> ''
				AND busy.state IN (%s)
				AND busy.updated_at >= %s
		)`

// driverOccupyingOperationStates lists the operation states in which a driver
// is holding the row and doing work on it. It is the question the fan-out cap
// asks, and it is deliberately not claimableApplyStates(): "states an apply can
// be claimed in" and "states in which a driver occupies an operation" are
// different questions that only mostly overlap.
//
// failed_retryable is where they part. A row redispatched under a parent-lease
// drive keeps that state for its whole drive — the claim rotates the lease and
// leaves the state alone, and the row is not rewritten until the drive settles
// it — so a driver really is occupying it the entire time. Counting it is what
// keeps a retry sweep from running the apply at twice its cap. An
// operation-lease redispatch moves its row to running instead, which the cap
// already counts.
func driverOccupyingOperationStates() []string {
	return append(claimableApplyStates(), state.ApplyOperation.FailedRetryable)
}

// redispatchParentStates lists the parent apply states under which claiming a
// failed_retryable operation is a deliberate, budget-gated redispatch: the
// claim charges the operation's attempt and, under an operation-lease drive,
// the parent's retry budget.
//
// failed_retryable is the plain case: the whole apply is awaiting a retry.
// running_degraded is the rollout case: a sibling has halt-failed and the
// rollout projection holds the parent open over this row, the retry nobody is
// driving. The projection never moves the parent back to failed_retryable, so
// without this state the row would be re-leased by crash recovery on every
// staleness window with no attempt ever charged, and ExpireRetryable's budget
// path would never fire for it.
func redispatchParentStates() []string {
	return []string{state.Apply.FailedRetryable, state.Apply.RunningDegraded}
}

// crashRecoveryParentStates lists the parent apply states under which a stale
// failed_retryable operation is re-leased as crash recovery — its retry was
// admitted and counted when the parent was claimed, so no budget is charged
// again. It is claimableApplyStates without running_degraded: a
// failed_retryable row under a degraded rollout is a retry nobody admitted, so
// redispatchParentStates owns it and charges it.
func crashRecoveryParentStates() []string {
	states := make([]string, 0, len(claimableApplyStates()))
	for _, s := range claimableApplyStates() {
		if s != state.Apply.RunningDegraded {
			states = append(states, s)
		}
	}
	return states
}

// redispatchRecoveryWindowSQL renders the predicate that keeps a deliberate
// redispatch inside the recovery window, and returns it with its positional
// arguments. The parent is aliased a and the paused row is apply_operations.
//
// The window is the age of the pause, and which row carries that age depends
// on the parent state. A failed_retryable parent entered that state when the
// pause happened, so its own updated_at is the age. A running_degraded parent
// was not written by the pause: the projection leaves a state it re-derives
// unchanged and an operation-lease drive never heartbeats the parent, so its
// updated_at is the age of the sibling's failure, which can be days older than
// a pause under it. The paused row's own updated_at is the pause time for that
// parent — a parked row is not heartbeated — so the window reads it there.
func redispatchRecoveryWindowSQL(cutoff string) (string, []any) {
	return `(
		(a.state = ? AND a.updated_at >= ` + cutoff + `)
		OR (a.state = ? AND apply_operations.updated_at >= ` + cutoff + `)
	)`, []any{
			state.Apply.FailedRetryable, retryableRecoveryFreshnessDays,
			state.Apply.RunningDegraded, retryableRecoveryFreshnessDays,
		}
}

// driverCapClause renders the fan-out cap predicate and returns it with its
// positional arguments, so an arm can be gated by appending both together.
//
// The clause is rendered here rather than spliced into the claim query as `%s`
// verbs on purpose. The claim is a long hand-ordered query with many positional
// arguments; adding the cap's arguments to that list at three separate sites
// would put them in the middle of it, where one misplaced entry shifts every
// later binding and silently corrupts eligibility for unrelated arms. Rendering
// the count up front keeps each site's arguments to one named unit.
//
// Each deployment cap in caps adds a second bound for that deployment's
// operations alone (see deploymentLeaseCountSQL), so the stricter of the two
// caps decides.
func (s *applyOperationStore) driverCapClause(staleClaimCutoff string, caps []storage.DeploymentDriverCap) (string, []any) {
	occupyingStates := driverOccupyingOperationStates()
	statePlaceholders := placeholders(len(occupyingStates))
	var clause strings.Builder
	clause.WriteString(fmt.Sprintf(freshLeaseCountSQL, statePlaceholders, staleClaimCutoff) + " < ?")
	args := append(stringArgs(occupyingStates), s.maxDriversPerApply)
	for _, deploymentCap := range caps {
		fmt.Fprintf(&clause, deploymentLeaseCountSQL, statePlaceholders, staleClaimCutoff)
		args = append(args, deploymentCap.Deployment, deploymentCap.Environment)
		args = append(args, stringArgs(occupyingStates)...)
		args = append(args, deploymentCap.MaxDriversPerApply)
	}
	return clause.String(), args
}

// placementCopyingStates lists the operation states in which an operation is
// copying rows on the host its placement names. An operation waiting for or
// running its cutover is not: its copy is done and it no longer loads the host,
// so a sibling on the same placement can start its copy then.
func placementCopyingStates() []string {
	return []string{
		state.ApplyOperation.Running,
		state.ApplyOperation.Resuming,
		state.ApplyOperation.Recovering,
		state.ApplyOperation.CatchingUp,
		state.ApplyOperation.Checksumming,
		state.ApplyOperation.PostChecksum,
	}
}

// placementCopyingTaskStates are the task states in which a table's copy may
// still be running or about to run. A sibling in a copying state whose tasks
// have all left these states has finished copying: under a manual deferred
// cutover its driver keeps the claim and the operation stays running while
// every table waits for the operator, and that sibling must not hold the
// placement, or the shard that shares its host could never copy and reach
// the cutover with it. A state missing here frees the placement early, which
// the soft gate tolerates; it never strands a shard.
func placementCopyingTaskStates() []string {
	return []string{
		state.Task.Pending,
		state.Task.Running,
		state.Task.Recovering,
		state.Task.CatchingUp,
		state.Task.Checksumming,
		state.Task.PostChecksum,
	}
}

// placementGateSQL excludes an operation that would start a copy while a
// sibling is copying on its placement. An engine names a placement for each
// shard it plans, such as the host that serves it, and an apply copies one
// operation at a time per placement, so tables whose shards share a host take
// turns instead of contending for its buffer pool and disk. An operation with
// no placement is not limited. A sibling is an operation of the same apply,
// deployment and target: each rollout member's placements name its own hosts,
// and a mirrored member's plan carries the primary's, so members never wait on
// each other's placements. Like the driver cap, the gate is soft: drivers
// claiming at the same instant can each see the placement free and each start
// a copy there, and those copies run to completion.
//
// A sibling counts by its state, not by its lease. Its copy may still be
// running after the driver that dispatched it dies, on a remote data plane for
// one, so a stale lease does not free the placement until crash recovery
// settles the operation. The exception is failed_retryable, which is copying only
// while a driver redispatches it, so it counts only under a fresh lease. A
// sibling in a copying state whose tasks have all finished copying (see
// placementCopyingTaskStates) does not count either; one with no tasks does.
//
// It gates only the arms that start a copy, never crash recovery. A row it
// holds back is pending, stopped, or awaiting a retry, none of which counts,
// so it waits only on siblings that are copying. Those finish, or crash
// recovery re-leases them, so the placement always frees and no operation is
// stranded behind another.
//
// It begins with AND, takes three format arguments in order: the copying-state
// placeholder list, the copying task-state placeholder list, and the dialect's
// staleness cutoff expression. It binds one argument per copying state, one
// per copying task state, and then failed_retryable.
const placementGateSQL = `
				AND (
					apply_operations.placement = ''
					OR NOT EXISTS (
						SELECT 1
						FROM apply_operations AS copying_here
						WHERE copying_here.apply_id = apply_operations.apply_id
							AND copying_here.deployment = apply_operations.deployment
							AND copying_here.target = apply_operations.target
							AND copying_here.placement = apply_operations.placement
							AND copying_here.id <> apply_operations.id
							AND (
								(
									copying_here.state IN (%s)
									AND (
										NOT EXISTS (
											SELECT 1
											FROM tasks AS op_task
											WHERE op_task.apply_operation_id = copying_here.id
										)
										OR EXISTS (
											SELECT 1
											FROM tasks AS copying_task
											WHERE copying_task.apply_operation_id = copying_here.id
												AND copying_task.state IN (%s)
										)
									)
								)
								OR (
									copying_here.state = ?
									AND copying_here.lease_owner <> ''
									AND copying_here.updated_at >= %s
								)
							)
					)
				)`

// placementGateClause renders placementGateSQL and returns it with its
// positional arguments.
func placementGateClause(staleClaimCutoff string) (string, []any) {
	copying := placementCopyingStates()
	copyingTasks := placementCopyingTaskStates()
	clause := fmt.Sprintf(placementGateSQL, placeholders(len(copying)), placeholders(len(copyingTasks)), staleClaimCutoff)
	args := append(stringArgs(copying), stringArgs(copyingTasks)...)
	return clause, append(args, state.ApplyOperation.FailedRetryable)
}

// deploymentLeaseCountSQL is freshLeaseCountSQL for one deployment of one
// environment: it excludes the candidate row when it belongs to that
// deployment and the apply already holds the deployment's cap of fresh
// operation leases there. A deployment that runs its operations on another
// plane runs at most its own max_drivers_per_apply of one apply at once, so a
// lease past that number would hold a driver here for an operation that only
// waits there.
//
// It begins with AND, takes the same two format arguments as
// freshLeaseCountSQL, and binds the deployment, the environment, one argument
// per occupying state, and the cap.
const deploymentLeaseCountSQL = `
				AND NOT (
					apply_operations.deployment = ?
					AND EXISTS (
						SELECT 1
						FROM applies AS capped_apply
						WHERE capped_apply.id = apply_operations.apply_id
							AND capped_apply.environment = ?
					)
					AND (
						SELECT COUNT(*)
						FROM apply_operations AS busy_here
						WHERE busy_here.apply_id = apply_operations.apply_id
							AND busy_here.deployment = apply_operations.deployment
							AND busy_here.lease_owner <> ''
							AND busy_here.state IN (%s)
							AND busy_here.updated_at >= %s
					) >= ?
				)`

// deferredCutoverRecoveryExclusion is deferredCutoverWorkExclusion for the
// branches that recover a crashed drive: the stale-active arm and the
// failed_retryable arm's crash-recovery branch. They are the only branches
// that reach a crashed drive's operation when a stop or cancel is pending for
// it: stop reconciliation leaves an apply with an active operation to them. A
// driver skipping deferred work therefore still claims a deferred operation
// here while its apply has a pending stop or cancel, so the request is
// delivered even when every other driver is waiting on a cutover. Its drive
// delivers the request and hands the apply back without driving it on.
//
// The fragment begins with AND and binds the arguments it returns.
func (s *applyOperationStore) deferredCutoverRecoveryExclusion(filter storage.OperationClaimFilter) (string, []any) {
	if !filter.SkipDeferredCutoverWork {
		return "", nil
	}
	fragment := `
				AND (
					NOT ` + s.deferredCutoverApplySQL() + `
					OR EXISTS (
						SELECT 1
						FROM apply_control_requests ending
						WHERE ending.apply_id = apply_operations.apply_id
							AND ending.operation IN (?, ?)
							AND ending.status = ?
					)
				)`
	return fragment, []any{storage.ControlOperationStop, storage.ControlOperationCancel, storage.ControlRequestPending}
}

// deferredCutoverWorkExclusion returns the predicate FindNextApplyOperation
// adds to each arm that starts, resumes, or redispatches an operation when
// filter skips deferred-cutover work, or "" when it does not. The branches that
// recover a crashed drive take deferredCutoverRecoveryExclusion instead. It matches operations
// whose apply defers its cutover, read from the same applies.options key the
// cutover claim reads. The arms that only deliver a stop or cancel request
// leave it out, so a driver skipping deferred work can still end it.
//
// The fragment begins with AND and binds no arguments.
func (s *applyOperationStore) deferredCutoverWorkExclusion(filter storage.OperationClaimFilter) string {
	if !filter.SkipDeferredCutoverWork {
		return ""
	}
	return `
				AND NOT ` + s.deferredCutoverApplySQL()
}

// skippedOperationExclusion returns the predicate that leaves
// filter.SkipOperationIDs out of the arms that start or resume work, or ""
// when it lists none. The ids are integers written into the statement, so it
// binds no arguments and every placeholder keeps its position.
//
// The fragment begins with AND.
func skippedOperationExclusion(filter storage.OperationClaimFilter) string {
	if len(filter.SkipOperationIDs) == 0 {
		return ""
	}
	ids := make([]string, len(filter.SkipOperationIDs))
	for i, id := range filter.SkipOperationIDs {
		ids[i] = strconv.FormatInt(id, 10)
	}
	return `
				AND apply_operations.id NOT IN (` + strings.Join(ids, ", ") + `)`
}

// deferredCutoverQueueClause keeps deferred applies from deadlocking the
// drivers between them. A deferred operation keeps its driver until an
// operator cuts its apply over, and the cutover waits for every operation of
// the apply. Two deferred applies that each fit the fleet alone could otherwise
// split it between them, each holding part of its operations with the rest
// queued behind the other, and neither could ever be cut over.
//
// So deferred applies take drivers in turn: an operation of a deferred apply
// does not start while a deferred apply ahead of it still has an operation
// waiting to start. An apply's place is when it last started, its creation or
// the start request that resumed it from stopped (markResumed), with the apply
// id breaking ties. The apply at the front always gets the drivers it needs:
// apply creation refuses one wider than the fleet, every apply ahead of it has
// all its operations running and can be cut over, and no apply behind it takes
// a driver it is waiting for. A failed_retryable operation keeps its apply's
// place, since the driver its failed drive released is the one its retry
// takes. A stopped apply holds no driver and its operations wait on nobody, so
// it holds no place until a start resumes it, at the back.
//
// The gate holds back only operations that start work, on the arms that start
// it; recovery and control requests are never queued. It matches nothing for
// an apply that does not defer its cutover. It begins with AND and binds the
// arguments it returns.
func (s *applyOperationStore) deferredCutoverQueueClause() (string, []any) {
	terminal := terminalApplyStates()
	startPending := func(apply string) string {
		return `EXISTS (
							SELECT 1
							FROM apply_control_requests AS resume
							WHERE resume.apply_id = ` + apply + `.id
								AND resume.operation = ?
								AND resume.status = ?
						)`
	}
	clause := `
				AND NOT EXISTS (
					SELECT 1
					FROM applies AS mine
					JOIN applies AS ahead
						ON (COALESCE(ahead.resumed_at, ahead.created_at), ahead.id) < (COALESCE(mine.resumed_at, mine.created_at), mine.id)
					JOIN apply_operations AS unstarted ON unstarted.apply_id = ahead.id
					WHERE mine.id = apply_operations.apply_id
						AND ` + s.dialect.JSONBooleanIsTrue("mine.options", []string{"defer_cutover"}) + `
						AND ` + s.dialect.JSONBooleanIsTrue("ahead.options", []string{"defer_cutover"}) + `
						AND (
							ahead.state NOT IN (` + placeholders(len(terminal)) + `)
							OR (ahead.state = ? AND ` + startPending("ahead") + `)
						)
						AND unstarted.operation_kind = ?
						AND (
							unstarted.state IN (?, ?)
							OR (unstarted.state = ? AND ` + startPending("ahead") + `)
						)
				)`
	args := stringArgs(terminal)
	args = append(args,
		state.Apply.Stopped, storage.ControlOperationStart, storage.ControlRequestPending,
		storage.ApplyOperationKindWork,
		state.ApplyOperation.Pending, state.ApplyOperation.FailedRetryable,
		state.ApplyOperation.Stopped, storage.ControlOperationStart, storage.ControlRequestPending)
	return clause, args
}

// deferredCutoverApplySQL matches an operation whose apply defers its cutover.
// It binds no arguments.
func (s *applyOperationStore) deferredCutoverApplySQL() string {
	return `EXISTS (
					SELECT 1
					FROM applies AS deferred
					WHERE deferred.id = apply_operations.apply_id
						AND ` + s.dialect.JSONBooleanIsTrue("deferred.options", []string{"defer_cutover"}) + `
				)`
}

// cutoverPhaseOperationStates lists the operation states a driver occupies
// while it cuts an operation over. The cutover claim caps these on their own
// lane (cutoverCapClause) rather than against every occupying state, so an
// operation whose copy is ready never waits for a driver behind other members
// that are still copying.
func cutoverPhaseOperationStates() []string {
	return []string{state.ApplyOperation.CuttingOver, state.ApplyOperation.RevertWindow}
}

// cutoverCapClause renders the cutover claim's fan-out cap: the apply may hold
// at most maxDriversPerApply fresh leases mid-cutover at once. Copies count
// against the copy claim's cap (driverCapClause), which counts cutovers too,
// so the drivers one apply holds stay bounded at twice the cap.
//
// Each deployment cap in caps bounds that deployment's cutovers alone, as
// driverCapClause bounds its copies, so the stricter of the two caps decides.
func (s *applyOperationStore) cutoverCapClause(staleClaimCutoff string, caps []storage.DeploymentDriverCap) (string, []any) {
	cutoverStates := cutoverPhaseOperationStates()
	statePlaceholders := placeholders(len(cutoverStates))
	var clause strings.Builder
	clause.WriteString(fmt.Sprintf(freshLeaseCountSQL, statePlaceholders, staleClaimCutoff) + " < ?")
	args := append(stringArgs(cutoverStates), s.maxDriversPerApply)
	for _, deploymentCap := range caps {
		fmt.Fprintf(&clause, deploymentLeaseCountSQL, statePlaceholders, staleClaimCutoff)
		args = append(args, deploymentCap.Deployment, deploymentCap.Environment)
		args = append(args, stringArgs(cutoverStates)...)
		args = append(args, deploymentCap.MaxDriversPerApply)
	}
	return clause.String(), args
}

// releasedFailureExemptionArgs returns the positional arguments for
// releasedFailureExemptionSQL, in placeholder order.
func releasedFailureExemptionArgs() []any {
	args := []any{state.ApplyOperation.Failed}
	args = append(args, orphanedFinalizerArgs()...)
	return append(args,
		storage.OnFailureContinue,
		storage.OnFailurePause,
		storage.ControlOperationRelease,
		storage.ControlRequestPending,
		storage.ControlRequestCompleted,
	)
}

// FindNextApplyOperation atomically claims the next apply_operations row that
// needs attention and refreshes its heartbeat in the same transaction.
//
// Pending rows are transitioned to running and stamped with started_at;
// already-active rows with a stale heartbeat (updated_at older than the
// staleness window) are re-leased without changing their state. Terminal
// rows are never claimed.
//
// Sibling ordering: a pending row's claimability is gated only on its earlier
// siblings in an EARLIER rollout member (rows of the same apply with a
// different deployment or target and a lower created_at, id, see
// earlierRolloutMemberSQL) along the resolved member order — deployment_order,
// then each deployment's targets list, materialized by the apply-create
// dual-write into row insertion order. Work rows of the SAME member (the
// per-shard, per-namespace fan-out of a sharded target) do not gate each
// other, so a member's shard work drives in parallel. A work row's gate is
// cutover_policy-aware (the policy is captured per row at apply-create):
//
//   - rolling (the default, and any value other than barrier or parallel,
//     which fails closed to the serial gate): a pending row is claimable only
//     once every earlier-member sibling has reached completed. This serializes
//     the rollout and halts it on the first non-completed sibling (e.g. a
//     failed deployment).
//   - barrier: an earlier sibling stops blocking once it reaches the cutover
//     barrier or succeeds (waiting_for_cutover, cutting_over, revert_window,
//     completed), so a later deployment may start its copy phase while earlier
//     siblings sit at the barrier. An earlier group_finalizer that is pending
//     or running counts as at the barrier, since a finalizer never parks (see
//     earlierFinalizerAtBarrierSQL). Earlier siblings that are still in-flight
//     or not yet at the barrier (pending, running, failed_retryable, stopped)
//     — and terminal non-success states (failed, cancelled, reverted) — still
//     block, so a failed earlier deployment still halts the rollout.
//   - parallel: earlier siblings do not order a work row's copy start, but a
//     failed earlier member still gates admission under on_failure. The fan-out
//     cap below bounds concurrent copies.
//
// A group_finalizer waits for the work it finalizes to complete (a namespace
// whose only change is its VSchema has no such work). Earlier members hold it
// the way they hold a cutover, since a finalizer never parks at the cutover
// barrier and its drive publishes the member's change in one step: under
// rolling until every earlier member has completed, and under barrier and
// parallel until every earlier deployment has completed and while an earlier
// target of its own deployment has failed, is retrying, or was stopped,
// cancelled or reverted (earlierHoldsUnderOrderedCutoverSQL), so a later
// member's VSchema never goes out ahead of an earlier deployment or past a
// failure the rollout halts on. The stopped+start
// resume arm holds a stopped finalizer to the same gate (finalizerStartGateSQL),
// so a stop and start cannot publish it past one either.
//
// on_failure (per-apply policy, also captured on each row at create)
// layers on top of every gate: "halt" (the default) keeps a terminal-failed
// earlier sibling blocking every later sibling, so the rollout halts on the
// first failure. "continue" treats a terminal `failed` earlier sibling as
// settled so it no longer blocks: later deployments are still claimed and
// attempted. "pause" holds the rollout like "halt" until an operator releases
// it; once a release control request latches the apply open (pending or
// completed), a terminal-failed earlier sibling stops blocking and the rollout
// proceeds like "continue". Only terminal `failed` is exempted — pending,
// running, failed_retryable, and stopped earlier siblings still block wherever
// phase sequencing requires them (work is in-flight or recoverable) — along
// with a finalizer that failure orphaned, which can never start (see
// orphanedFinalizerSQL). The exemption is shared by the work gate, the finalizer
// gate and the cutover
// claim, so a later member admitted past a failure is never parked behind it
// at a later step. The policy governs only rollout
// continuation; the apply's pass/fail verdict and the merge gate stay
// fail-closed on any failed deployment. See releasedFailureExemptionSQL.
//
// A pending stop control request layers a hard halt on top: while a stop is
// pending for the apply, no pending sibling is claimable for start, regardless
// of cutover_policy or on_failure. This is what makes `stop` halt remaining
// siblings under "continue" — without it a continue-exempted pending sibling
// would still be started after the user asked to stop.
//
// The gate applies to starting a row: a pending one, or one a stop moved to
// stopped before it ever started, which start resumes through the same gate
// (and every stopped group_finalizer). An already-active row re-leasing a
// stale heartbeat, or a stopped work row that had started, is recovering work
// it already began, so it is never re-gated. A single-operation apply has no earlier-member
// sibling, so the gate is a no-op for it regardless of policy.
//
// Mirrors ApplyStore.ClaimApplyByID: SELECT ... FOR UPDATE SKIP LOCKED to
// avoid driver races, READ COMMITTED isolation to prevent next-key range
// locks from serializing claims across otherwise independent rows.
//
// Caller: the operator's per-poll recovery (Service.recoverApplyOperation)
// claims one operation per tick through this primitive when operation-level
// claiming is enabled. Multiple drivers each claim a different claimable row
// (FOR UPDATE SKIP LOCKED), so same-deployment shard work siblings of one
// apply drive concurrently across the driver pool.
//
// The ORDER BY must be able to walk an index on (created_at, id) rather than
// sort. The eligibility filter ORs across several states, so no state-prefixed
// index serves the ordering; without one on the ordering pair the planner
// collects every claimable row and sorts it. On InnoDB that sort runs under
// FOR UPDATE and locks the whole candidate set before LIMIT 1 applies, giving
// SKIP LOCKED the opposite of its intended effect — each driver skips
// everything a peer locked instead of taking the next free row, so concurrent
// claims serialize. PostgreSQL locks rows only after the sort, so a single row
// is ever locked; there the index spares the sort itself, which otherwise
// reads and spills the full candidate set. Each dialect's schema file names
// that index by its own convention.
//
// The index bounds the sort, not the walk: nothing prunes terminal rows from
// an ascending scan, so a claim still steps over dead history before reaching
// claimable work as the table grows. A filtered or partial index is not an
// option — the schema parity tests pin both dialects to the same index shape,
// and MySQL has no partial indexes — so retention, not indexing, is the lever
// for that remaining bound.
//
// Oldest-first is fair only between applies of comparable width. On its own it
// lets one wide fan-out hold every driver on the plane for as long as its
// slowest operation runs, so the pending arm is additionally capped at
// maxDriversPerApply fresh leases per apply (see freshLeaseCountSQL). With
// FewestHeldFirst set, a claim that starts an operation goes further and
// prefers the apply holding the fewest drivers (see claimFewestHeldFirst).
func (s *applyOperationStore) FindNextApplyOperation(ctx context.Context, owner string, opts ...storage.OperationClaimOption) (*storage.ApplyOperation, error) {
	if owner == "" {
		return nil, fmt.Errorf("operator owner is required to claim apply_operation: %w", storage.ErrApplyLeaseLost)
	}
	claimFilter := storage.BuildOperationClaimFilter(opts...)
	if claimFilter.FewestHeldFirst {
		return s.claimFewestHeldFirst(ctx, owner, claimFilter)
	}
	return s.claimNextApplyOperation(ctx, owner, claimFilter, 0)
}

// claimFewestHeldFirst gives a driver that frees up to start an operation to
// the apply holding the fewest drivers among those with an operation it can
// start. It claims under a lower ceiling on the drivers an apply may already
// hold, one ceiling per number of drivers some apply holds, lowest first, and
// then under the server's own cap. The first claim that takes a row wins.
//
// The ceilings decide only which apply a start goes to. The claim query still
// decides what can start. The arms that recover an operation whose driver
// crashed, deliver a stop or cancel, or run a deploy an operator started take
// no ceiling, so they match on every claim in the same oldest-first order as
// without this: each acts on work already running or on a person's command,
// and the order shares drivers among new starts only. An apply that waits on a person to cut it
// over takes no ceiling either: deferred applies take drivers in turn instead
// (deferredCutoverQueueClause), and holding one back would keep the apply at
// the front of that queue from reaching its cutover.
//
// Only applies with an operation waiting to start set the ceilings. When none
// of them holds a driver, every apply that could take one holds the same
// number, so the claim runs once, under the server's cap. That includes the
// idle poll, which finds no operation waiting.
func (s *applyOperationStore) claimFewestHeldFirst(ctx context.Context, owner string, claimFilter storage.OperationClaimFilter) (*storage.ApplyOperation, error) {
	levels, err := s.heldDriverLevels(ctx)
	if err != nil {
		return nil, err
	}
	for _, ceiling := range heldDriverCeilings(levels, s.maxDriversPerApply) {
		op, err := s.claimNextApplyOperation(ctx, owner, claimFilter, ceiling)
		if err != nil || op != nil {
			return op, err
		}
	}
	return s.claimNextApplyOperation(ctx, owner, claimFilter, 0)
}

// heldDriverCeilings returns the ceilings claimFewestHeldFirst tries before the
// server's cap, lowest first: one above each number of drivers an apply holds,
// including none, and each below maxDriversPerApply. levels lists, ascending,
// how many drivers each apply holds, counting only applies that hold at least
// one. It returns none when levels is empty.
func heldDriverCeilings(levels []int, maxDriversPerApply int) []int {
	if len(levels) == 0 {
		return nil
	}
	ceilings := []int{1}
	for _, held := range levels {
		ceiling := held + 1
		if ceiling >= maxDriversPerApply {
			break
		}
		if ceiling > ceilings[len(ceilings)-1] {
			ceilings = append(ceilings, ceiling)
		}
	}
	if ceilings[0] >= maxDriversPerApply {
		return nil
	}
	return ceilings
}

// heldDriverLevelsSQL lists, ascending and without repeats, how many fresh
// operation leases each apply holds, counted as freshLeaseCountSQL counts
// them. It counts only applies that hold at least one lease and have an
// operation waiting to start, since only those can take a start a ceiling
// holds back. Applies that defer their cutover are left out, since their
// claims take no ceiling. It takes four format arguments, the occupying-state
// placeholder list, the staleness cutoff, the waiting-state placeholder list
// and the deferred-apply predicate, then one positional argument per
// occupying state and one per waiting state.
const heldDriverLevelsSQL = `
	SELECT DISTINCT levels.held
	FROM (
		SELECT apply_operations.apply_id, COUNT(*) AS held
		FROM apply_operations
		WHERE apply_operations.lease_owner <> ''
			AND apply_operations.state IN (%s)
			AND apply_operations.updated_at >= %s
			AND EXISTS (
				SELECT 1
				FROM apply_operations waiting
				WHERE waiting.apply_id = apply_operations.apply_id
					AND waiting.state IN (%s)
			)
			AND NOT %s
		GROUP BY apply_operations.apply_id
	) AS levels
	ORDER BY levels.held`

// heldDriverLevels reads, ascending, how many drivers each apply with an
// operation waiting to start holds (see heldDriverLevelsSQL).
func (s *applyOperationStore) heldDriverLevels(ctx context.Context) ([]int, error) {
	occupyingStates := driverOccupyingOperationStates()
	staleClaimCutoff := s.dialect.RelativeTime(TimestampPrecisionDefault, BeforeCurrentTime, LiteralIntervalAmount(uint64(storage.ApplyLeaseStaleAfter.Microseconds())), IntervalMicrosecond)
	waitingStates := waitingToStartOperationStates()
	query := fmt.Sprintf(heldDriverLevelsSQL, placeholders(len(occupyingStates)), staleClaimCutoff, placeholders(len(waitingStates)), s.deferredCutoverApplySQL())
	args := append(stringArgs(occupyingStates), stringArgs(waitingStates)...)
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("read how many drivers each apply holds to order the claim: %w", err)
	}
	defer utils.CloseAndLog(rows)
	var levels []int
	for rows.Next() {
		var held int
		if err := rows.Scan(&held); err != nil {
			return nil, fmt.Errorf("scan how many drivers an apply holds: %w", err)
		}
		levels = append(levels, held)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read how many drivers each apply holds to order the claim: %w", err)
	}
	return levels, nil
}

// waitingToStartOperationStates are the operation states a claim that starts
// work takes a row from: a first start, a resume after a stop, and a retry.
// The claim's own gates still decide whether the row can start; this list only
// decides which applies set the ceilings, so naming a state the gates then
// refuse costs one claim pass and never a wrong order.
func waitingToStartOperationStates() []string {
	return []string{state.ApplyOperation.Pending, state.ApplyOperation.Stopped, state.ApplyOperation.FailedRetryable}
}

// heldDriverCeilingClause bounds the arms that start an operation to applies
// holding fewer than ceiling fresh operation leases, leaving out applies that
// defer their cutover (see claimFewestHeldFirst). It is empty when ceiling is
// zero. The fragment begins with AND and binds the arguments it returns.
func (s *applyOperationStore) heldDriverCeilingClause(staleClaimCutoff string, ceiling int) (string, []any) {
	if ceiling <= 0 {
		return "", nil
	}
	occupyingStates := driverOccupyingOperationStates()
	clause := `
				AND (` + s.deferredCutoverApplySQL() + ` OR ` +
		fmt.Sprintf(freshLeaseCountSQL, placeholders(len(occupyingStates)), staleClaimCutoff) + ` < ?)`
	return clause, append(stringArgs(occupyingStates), ceiling)
}

// claimNextApplyOperation is FindNextApplyOperation's claim. A positive
// ceiling also holds the arms that start an operation to applies holding
// fewer than that many fresh operation leases (heldDriverCeilingClause).
func (s *applyOperationStore) claimNextApplyOperation(ctx context.Context, owner string, claimFilter storage.OperationClaimFilter, ceiling int) (*storage.ApplyOperation, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, fmt.Errorf("begin claim apply_operation transaction: %w", err)
	}
	defer rollbackTx(ctx, tx, "claim apply_operation")

	activeStates := claimableApplyStates()
	activeStatePlaceholders := placeholders(len(activeStates))
	parentClaimable := claimableParentSQL(placeholders(len(terminalApplyStates())))
	staleClaimCutoff := s.dialect.RelativeTime(TimestampPrecisionDefault, BeforeCurrentTime, LiteralIntervalAmount(uint64(storage.ApplyLeaseStaleAfter.Microseconds())), IntervalMicrosecond)
	// notDeferred is empty unless the claim skips deferred-cutover work. It
	// binds no arguments, so adding it to an arm leaves every placeholder's
	// position unchanged. notDeferredRecovery, its crash-recovery form, binds
	// arguments that follow that arm's own; the stale-active arm and the
	// failed_retryable arm's crash-recovery branch take it.
	driverCap, driverCapArgs := s.driverCapClause(staleClaimCutoff, claimFilter.DeploymentDriverCaps)
	// copyStartCap gates the arms that start or restart a copy: the pending
	// arm, a stopped operation's resume, and a deliberate redispatch. Each is
	// bounded by the apply's driver cap and by its placement (see
	// placementGateClause). The deferred-deploy arm starts no copy and takes
	// driverCap alone; crash recovery takes neither.
	placementGate, placementGateArgs := placementGateClause(staleClaimCutoff)
	ceilingGate, ceilingGateArgs := s.heldDriverCeilingClause(staleClaimCutoff, ceiling)
	copyStartCap := driverCap + ceilingGate + placementGate
	copyStartCapArgs := append(append(append([]any{}, driverCapArgs...), ceilingGateArgs...), placementGateArgs...)
	notDeferred := s.deferredCutoverWorkExclusion(claimFilter)
	// startExclusions gates every arm that starts or resumes work: the
	// deferred-cutover exclusion and the operations the driver holds back
	// unstarted. Neither binds arguments.
	startExclusions := notDeferred + skippedOperationExclusion(claimFilter)
	notDeferredRecovery, notDeferredRecoveryArgs := s.deferredCutoverRecoveryExclusion(claimFilter)
	// deferredQueue holds a deferred apply's operations back while a deferred
	// apply ahead of it still has operations waiting to start, so deferred
	// applies never split the drivers between them. It gates the arms that
	// start work and binds arguments that follow the fan-out cap's.
	deferredQueue, deferredQueueArgs := s.deferredCutoverQueueClause()

	queryArgs := []any{state.ApplyOperation.Pending}
	// Member-order gate for the pending claim (operationStartGateSQL): a work
	// row starts through the cutover_policy-aware workStartGateSQL, and a
	// group_finalizer through finalizerStartGateSQL. A group_finalizer waits
	// for its own member's work to complete, and then for every earlier
	// rollout member to complete, under every cutover_policy: a finalizer
	// never parks at the cutover barrier, so its drive publishes the member's
	// change in one step, and the only place to order that publish is its
	// start. Both carry the on_failure exemption: a terminal-failed earlier
	// sibling no longer blocks later ones under "continue", or under "pause"
	// once a release latches the rollout open.
	queryArgs = append(queryArgs, operationStartGateArgs()...)
	// Pending stop and cancel gate: a pending operation is not claimable for
	// start while its apply has a pending stop or cancel control request. This
	// is what makes `stop` halt remaining siblings under on_failure "continue"
	// — without it, a continue-exempted pending sibling would still be claimed
	// and started even though the user asked to stop the rollout — and what
	// keeps a cancel from starting engine work on a target it is about to
	// settle. The gate covers only pending (not-yet-started) rows; an
	// already-active row re-leasing a stale heartbeat is recovering work it
	// started and is handled by the staleness clause below. A rollout with
	// nothing active left to carry the request is settled by stop
	// reconciliation instead.
	queryArgs = append(queryArgs,
		storage.ControlOperationStop, storage.ControlOperationCancel, storage.ControlRequestPending)
	// Claimable-parent gate: a pending operation is claimable exactly while its
	// parent apply is itself claimable. Starting a deployment belongs to a
	// rollout a driver can still take somewhere; a terminal parent means the
	// apply's outcome is already settled (completed, failed, cancelled,
	// reverted) and its never-started rows must not be claimed or shadow live
	// work in the claim order.
	//
	// The one terminal state that stays claimable is stopped with a pending
	// start request — a stopped rollout is resumable, and ClaimApplyByID admits
	// exactly that pair. Mirroring it here keeps the two claims from
	// disagreeing: a stopped apply whose deployments had not started yet has
	// only pending rows, so gating them off would leave an accepted start
	// request with nothing able to service it, and the rollout could never
	// resume. Without a start request those same rows stay gated off, so a
	// stopped-and-abandoned apply still costs the queue nothing.
	//
	// The non-stopped half is written NOT IN terminal rather than IN claimable
	// so a future non-terminal parent state keeps its pending operations
	// claimable. It gates this pending arm and, in the stopped+start arm, the
	// rows that arm starts rather than resumes (see claimableParentSQL). The
	// stale-active, waiting_for_deploy+start, and failed_retryable arms, and a
	// stopped work row that had started, recover or resume work that already
	// started. The window where the parent
	// terminalizes after this SELECT is handled by the driver-side parent claim
	// refusing and reconcileUnclaimableParent settling the claimed row from the
	// parent's state.
	queryArgs = append(queryArgs, claimableParentArgs()...)
	// Fan-out cap: a pending row is claimable only while its apply holds fewer
	// than maxDriversPerApply fresh operation leases.
	//
	// The cap gates every arm that *starts* work — this pending arm, the
	// stopped+start resume arm, the deferred-deploy arm, and the deliberate
	// redispatch half of the failed_retryable arm — because all four admit an
	// apply's siblings onto drivers, and an uncapped one is a way around the
	// bound rather than an exception to it. A stop/start cycle is the shape
	// that matters: stop bulk-moves every pending row to stopped, so an uncapped
	// resume arm would make all of them claimable at once and hand one apply the
	// whole pool durably, which is the starvation this exists to prevent. A
	// retry sweep is the same shape: an outage that leaves every deployment
	// failed_retryable would otherwise redispatch all of them at once.
	//
	// The recovery and control-request arms stay uncapped: a capped-out apply
	// still has to be able to re-lease a crashed operation and to consume a
	// pending stop or cancel, and gating those on the same count would make the
	// cap itself the thing that wedges the apply it is bounding.
	//
	// Capping a start arm cannot wedge either, because the states it admits work
	// into (resuming, running, and a single-operation redispatch's leased
	// failed_retryable) are themselves counted: each operation drops out of the
	// count as it settles, so the rest drain behind it exactly as the pending
	// arm's do.
	queryArgs = append(queryArgs, copyStartCapArgs...)
	queryArgs = append(queryArgs, deferredQueueArgs...)
	queryArgs = append(queryArgs, stringArgs(activeStates)...)
	// Stale-active barrier-park exemption (see the staleness clause below): a
	// multi-deployment operation parked at the cutover barrier under an
	// ordered-cutover policy (barrier or parallel) is reserved for the
	// cutover claim, so the copy claim must not re-lease it as
	// stale-active work. A single-operation apply has no sibling and is never
	// exempted, so manual --defer-cutover behaviour is unchanged.
	queryArgs = append(queryArgs,
		state.ApplyOperation.WaitingForCutover,
		storage.CutoverPolicyBarrier, storage.CutoverPolicyParallel)
	queryArgs = append(queryArgs, notDeferredRecoveryArgs...)
	// A stopped operation is reclaimable for start and for cancel, but the two
	// arms are separate because only one of them terminates itself. The start
	// claim always resolves — it either moves the row to resuming or the parent
	// claim fails the request — so it needs no rematch guard. The cancel claim
	// leaves the row stopped when the parent apply refuses to be claimed (a
	// stopped apply is terminal), so it carries the rematch guard to keep an
	// undeliverable cancel from re-claiming a driver on every poll.
	queryArgs = append(queryArgs,
		state.ApplyOperation.Stopped,
		storage.ControlOperationStart, storage.ControlRequestPending)
	// Stop moves every row that had not started from pending to stopped, so a
	// start that resumed those rows with no gate would start them out of
	// member order: a later member's copy while an earlier one is still
	// copying or has failed, or a finalizer's publish before its own work
	// completed. A stopped row that never started (no started_at) therefore
	// resumes only through the gates a pending row starts through: the
	// member-order gate (operationStartGateSQL) and the claimable-parent gate.
	// The rollout derivation counts such a row as pending
	// (state.RolloutChild.NeverStarted), so a halt that holds it settles the
	// rollout failed and an unreleased pause settles it paused, rather than
	// holding it open behind a row the gate never admits.
	//
	// A stopped work row that had started resumes ungated: it is recovering
	// work it already began, not starting a new member. A stopped
	// group_finalizer is always gated, since it publishes in one step; one
	// that had started already passed the gate, and nothing it waits on can
	// leave completed, so the gate holds back only the ones that never
	// started.
	queryArgs = append(queryArgs, storage.ApplyOperationKindGroupFinalizer)
	queryArgs = append(queryArgs, operationStartGateArgs()...)
	queryArgs = append(queryArgs, claimableParentArgs()...)
	queryArgs = append(queryArgs, copyStartCapArgs...)
	queryArgs = append(queryArgs, deferredQueueArgs...)
	queryArgs = append(queryArgs,
		state.ApplyOperation.Stopped,
		storage.ControlOperationCancel, storage.ControlRequestPending)
	// A barrier-parked operation is driven by nothing: its copy drive exits at
	// the barrier, the stale-active arm leaves it to the cutover claim, and the
	// cutover claim will not start it behind a failed earlier sibling under
	// halt, nor while the rollout is being stopped. A pending cancel or stop
	// must still reach it, so the drive that delivers the request claims it
	// here: without it the parked row never settles, the parent never derives
	// stopped or cancelled, and the request is never completed. The claim
	// leaves the row parked, so it carries the rematch guard; the drive moves
	// it out of waiting_for_cutover once the request lands.
	queryArgs = append(queryArgs,
		state.ApplyOperation.WaitingForCutover,
		storage.CutoverPolicyBarrier, storage.CutoverPolicyParallel,
		storage.ControlOperationCancel, storage.ControlOperationStop, storage.ControlRequestPending)
	// A failed shard of the same rollout member halts a parked sibling just as
	// a cancel does (ST-10), but no request carries that halt: the sibling's
	// failure is the signal, so the drive that cancels the parked copy claims
	// it here the same way.
	queryArgs = append(queryArgs, haltedBySameMemberFailureArgs()...)
	// Deferred-deploy start gate keys on the PARENT apply state, not the
	// operation state: the operation row stays active (running) while the apply
	// parks at waiting_for_deploy, because the copy phase finished and only the
	// deploy is deferred. The operation row is never persisted to
	// waiting_for_deploy, so an operation-state predicate would never match.
	// Gating on the parent's waiting_for_deploy state mirrors
	// ApplyStore.ClaimApplyByID's deferred-deploy clause.
	queryArgs = append(queryArgs, stringArgs(activeStates)...)
	queryArgs = append(queryArgs, state.Apply.WaitingForDeploy)
	queryArgs = append(queryArgs,
		storage.ControlOperationStart, storage.ControlRequestPending)
	queryArgs = append(queryArgs, driverCapArgs...)
	redispatchParents := redispatchParentStates()
	redispatchParentPlaceholders := placeholders(len(redispatchParents))
	retryFreshnessCutoff := s.dialect.RelativeTime(TimestampPrecisionDefault, BeforeCurrentTime, ParameterIntervalAmount(), IntervalDay)
	redispatchWindow, redispatchWindowArgs := redispatchRecoveryWindowSQL(retryFreshnessCutoff)
	crashRecoveryParents := crashRecoveryParentStates()
	crashRecoveryParentPlaceholders := placeholders(len(crashRecoveryParents))
	queryArgs = append(queryArgs, state.ApplyOperation.FailedRetryable)
	queryArgs = append(queryArgs, stringArgs(redispatchParents)...)
	queryArgs = append(queryArgs, maxRecoveryAttempts)
	queryArgs = append(queryArgs, redispatchWindowArgs...)
	queryArgs = append(queryArgs, copyStartCapArgs...)
	queryArgs = append(queryArgs, deferredQueueArgs...)
	queryArgs = append(queryArgs, stringArgs(crashRecoveryParents)...)
	queryArgs = append(queryArgs, notDeferredRecoveryArgs...)

	// The stopped-row and failed_retryable clauses mirror ApplyStore.ClaimApplyByID.
	// The failed_retryable clause carries no deployment-order gate, because
	// the row already ran and resuming it is recovering work it started. The
	// stopped+start clause gates every row a stop caught before it started,
	// and every group_finalizer, exactly as the pending clause does (see the
	// comment on its arguments above); only a stopped work row that had
	// started resumes ungated.
	//
	//   - A stopped operation whose parent apply has a pending start request is
	//     reclaimable so the operator can resume it, and one whose parent has a
	//     pending cancel request is reclaimable so the drive can terminalize it.
	//     The cancel arm carries the rematch guard because its claim can leave
	//     the row stopped; see requestRematchGuardSQL.
	//
	//   - An operation parked at the cutover barrier of a multi-operation
	//     apply whose parent has a pending cancel or stop request is
	//     reclaimable so the drive can deliver it to the engine holding the
	//     parked copy.
	//     Nothing else drives a parked row before its cutover turn, and under
	//     halt that turn never comes. The arm carries the rematch guard because
	//     the claim leaves the row parked.
	//
	//   - An active operation whose PARENT apply is waiting_for_deploy and has a
	//     pending start request is reclaimable so the operator can trigger the
	//     deferred deploy. The operation row stays running while the apply parks
	//     at waiting_for_deploy (only the deploy is deferred), so this gate keys
	//     on the parent apply state, mirroring ApplyStore.ClaimApplyByID.
	//
	//   - A failed_retryable operation is reclaimable only while its PARENT apply
	//     is itself claimable for that operation's recovery. The operator claim
	//     path drives the parent apply, so the operation row is a shadow of the
	//     parent: gating on the parent's claimability (not just its retry budget)
	//     is what keeps a healthy retry from being re-claimed every poll. The two
	//     sub-conditions follow the parent clauses in ApplyStore.ClaimApplyByID,
	//     and the first admits one parent state that clause never sees, because
	//     only a rollout's operation rows can hold a retry under it:
	//       * parent in a redispatch state (redispatchParentStates: still
	//         failed_retryable, or running_degraded with this row the retry it
	//         holds open), within recovery budget (attempt < max) and recent — a
	//         fresh bounded retry. Recent is measured from the pause, which
	//         redispatchRecoveryWindowSQL reads from whichever row the pause
	//         wrote; and
	//       * parent already claimed into an active state but its lease has gone
	//         stale — crash recovery, with no budget gate (the attempt was already
	//         admitted and counted when the parent was claimed), and gated on this
	//         operation row's OWN heartbeat as well as the parent's. The active
	//         set here is crashRecoveryParentStates: a running_degraded parent is
	//         left to the budget-gated sub-condition alone, since a
	//         failed_retryable row under one is a retry nobody admitted.
	//     Claiming a failed_retryable parent transitions it to running and refreshes
	//     applies.updated_at (see persistApplyClaim), so once a driver owns the
	//     retry neither sub-condition matches and peers back off instead of
	//     churning on a row another driver is actively driving.
	//
	//     The parent's heartbeat alone cannot carry the crash-recovery
	//     sub-condition, which is why it also gates on this row's updated_at.
	//     The operation claim and the parent claim are separate transactions —
	//     a driver leases the row here, then acquires the parent lease in
	//     ApplyStore.ClaimApplyByID several round trips later — so the parent
	//     stays stale for the whole gap, and every peer polling inside it would
	//     otherwise lease the same row and rotate its token. The driver that
	//     went on to win the parent lease would then hold a superseded
	//     operation token, and its first operation-scoped write would be
	//     refused with ErrApplyLeaseLost, ending the drive before it did
	//     anything. Because the peer that loses the parent claim releases its
	//     operation lease (backdating updated_at past the window, see
	//     ReleaseClaim), the row starts every staleness window released and
	//     stale, so that race would re-run identically each window and the
	//     apply could never terminalize. Gating on this row's own heartbeat —
	//     which this claim refreshes in the same transaction, exactly as the
	//     stale-active clause does — admits one driver per window.
	//
	//     The deliberate-redispatch sub-condition has the same gap and needs a
	//     different gate. A peer whose claim read the parent before the
	//     winner's failed_retryable -> running transition committed would
	//     otherwise lease the row after the winner's lease recheck, lose the
	//     parent claim, and release the row, leaving the winner's first
	//     operation-scoped write refused with ErrApplyLeaseLost. So the arm
	//     takes only a row with no lease, or one whose lease has gone stale.
	//     A heartbeat gate alone would stall every retry for a full staleness
	//     window, but a drive that ends failed_retryable clears its lease
	//     (ReleaseFinishedClaim) and a claim that loses the parent releases
	//     its own (ReleaseClaim), so a healthy retry finds the row unleased.
	//     A lease left by a driver that died is taken once it goes stale.
	//
	// There is intentionally no "pending + pending start request" clause to
	// match ApplyStore.ClaimApplyByID's pending-start clause. That apply-level
	// clause only matters because apply-level pending claimability is
	// task-gated (state = pending AND EXISTS tasks); a start request lets a
	// no-task pending apply be claimed. Operation-level pending claimability is
	// instead deployment-order-gated (the clause below), so a pending operation
	// is already claimable the moment it is legal to start — once every
	// earlier-member sibling has completed. A parent start request must not
	// relax that gate: adding an ungated pending-start clause would let a later
	// deployment be claimed out of order while an earlier one is still
	// non-completed, and
	// a gated one would be redundant with the pending clause below. Start
	// requests resume eligible work; they do not reorder the rollout.
	// The guarded arms differ in the equal-timestamp case for the same reason
	// they do in ApplyStore.ClaimApplyByID: the stopped+cancel claim moves the row
	// out of stopped atomically with its lease rotation, so no peer can match it
	// in the same second and it can admit an equal timestamp; the
	// waiting_for_deploy and parked claims leave the row where it is and
	// must refuse one. See leaseRematchComparison.
	deferredDeployGuard := requestRematchGuardSQL("apply_operations", rematchOnlyAfterLease, staleClaimCutoff)
	stoppedCancelGuard := requestRematchGuardSQL("apply_operations", rematchAtOrAfterLease, staleClaimCutoff)
	parkedControlGuard := requestRematchGuardSQL("apply_operations", rematchOnlyAfterLease, staleClaimCutoff)
	claimQuery := fmt.Sprintf(`
		SELECT %s
		FROM apply_operations
		WHERE (
			(
				state = ?
				AND `+operationStartGateSQL(s.dialect)+`
				AND NOT EXISTS (
					SELECT 1
					FROM apply_control_requests cr
					WHERE cr.apply_id = apply_operations.apply_id
						AND cr.operation IN (?, ?)
						AND cr.status = ?
				)
				AND `+parentClaimable+`
				AND `+copyStartCap+startExclusions+deferredQueue+`
			)
			OR (
				state IN (%s)
				AND updated_at < %s
				AND NOT (
					state = ?
					AND cutover_policy IN (?, ?)
					AND EXISTS (
						SELECT 1
						FROM apply_operations AS sibling
						WHERE sibling.apply_id = apply_operations.apply_id
							AND sibling.id <> apply_operations.id
					)
				)`+notDeferredRecovery+`
			)
			OR (
				state = ?
				AND EXISTS (
					SELECT 1
					FROM apply_control_requests cr
					WHERE cr.apply_id = apply_operations.apply_id
						AND cr.operation = ?
						AND cr.status = ?
				)
				AND (
					(
						apply_operations.operation_kind <> ?
						AND apply_operations.started_at IS NOT NULL
					)
					OR (
						`+operationStartGateSQL(s.dialect)+`
						AND `+parentClaimable+`
					)
				)
				AND `+copyStartCap+startExclusions+deferredQueue+`
			)
			OR (
				state = ?
				AND EXISTS (
					SELECT 1
					FROM apply_control_requests cr
					WHERE cr.apply_id = apply_operations.apply_id
						AND cr.operation = ?
						AND cr.status = ?
						AND `+stoppedCancelGuard+`
				)
			)
			OR (
				state = ?
				AND cutover_policy IN (?, ?)
				AND EXISTS (
					SELECT 1
					FROM apply_operations AS sibling
					WHERE sibling.apply_id = apply_operations.apply_id
						AND sibling.id <> apply_operations.id
				)
				AND (
					EXISTS (
						SELECT 1
						FROM apply_control_requests cr
						WHERE cr.apply_id = apply_operations.apply_id
							AND cr.operation IN (?, ?)
							AND cr.status = ?
							AND `+parkedControlGuard+`
					)
					OR (
						NOT EXISTS (
							SELECT 1
							FROM applies AS parked_apply
							WHERE parked_apply.id = apply_operations.apply_id
								AND `+s.dialect.JSONBooleanIsTrue("parked_apply.options", []string{"defer_cutover"})+`
						)
						AND `+parkedHaltedBySameMemberFailureSQL(staleClaimCutoff)+`
					)
				)
			)
			OR (
				state IN (%s)
				AND EXISTS (
					SELECT 1
					FROM applies a
					WHERE a.id = apply_operations.apply_id
						AND a.state = ?
				)
				AND EXISTS (
					SELECT 1
					FROM apply_control_requests cr
					WHERE cr.apply_id = apply_operations.apply_id
						AND cr.operation = ?
						AND cr.status = ?
						AND `+deferredDeployGuard+`
				)
				AND `+driverCap+startExclusions+`
			)
			OR (
				state = ?
				AND EXISTS (
					SELECT 1
					FROM applies a
					WHERE a.id = apply_operations.apply_id
						AND (
							(
								a.state IN (%s)
								-- The budget is the operation's own: a sibling
								-- that spent its retries leaves this one's intact.
								AND apply_operations.attempt < ?
								AND `+redispatchWindow+`
								-- A lease another driver took and still
								-- heartbeats is a retry already being claimed.
								AND (
									apply_operations.lease_token = ''
									OR apply_operations.updated_at < `+staleClaimCutoff+`
								)
								-- Names no column of a, but belongs to this arm
								-- alone: a deliberate redispatch starts work, so
								-- it is capped, and crash recovery below is not.
								AND `+copyStartCap+startExclusions+deferredQueue+`
							)
							OR (
								a.state IN (%s)
								AND a.updated_at < %s
								-- Names no column of a, but belongs to this arm
								-- alone: hoisted out of the EXISTS it would gate
								-- deliberate redispatch too and stall every retry
								-- for a staleness window.
								AND apply_operations.updated_at < %s`+notDeferredRecovery+`
							)
						)
				)
			)
		)
		ORDER BY created_at, id
		LIMIT 1
	`, applyOperationColumns, activeStatePlaceholders, staleClaimCutoff, activeStatePlaceholders,
		redispatchParentPlaceholders, crashRecoveryParentPlaceholders, staleClaimCutoff, staleClaimCutoff)
	row := tx.QueryRowContext(ctx, claimQuery+`
		FOR UPDATE SKIP LOCKED`, queryArgs...)

	ad, err := scanApplyOperationInto(row)
	if errors.Is(err, sql.ErrNoRows) {
		if claimFilter.ReportContention {
			return nil, claimContention(ctx, tx, claimQuery, queryArgs)
		}
		return nil, nil // nothing to claim
	}
	if err != nil {
		return nil, fmt.Errorf("query next claimable apply_operation: %w", err)
	}

	// Rotate a fresh operation lease onto the claimed row so the claiming driver
	// can guard operation-scoped writes on this token. Mirrors persistApplyClaim
	// at the apply level.
	leaseToken := uuid.NewString()
	leaseAcquiredAt := time.Now()

	switch ad.State {
	case state.ApplyOperation.Pending:
		// Pending → running: stamp started_at, rotate the lease, and update the
		// heartbeat in the same write. WHERE state = ? guards against a concurrent
		// transition landing between the SELECT and this UPDATE; RowsAffected == 0
		// means another writer already moved the row, so we back off cleanly. The
		// NOT EXISTS guard mirrors the SELECT's pending stop and cancel gate so a
		// stop or cancel committed between the SELECT and this UPDATE still wins:
		// the pending sibling is not started once either is pending.
		result, err := tx.ExecContext(ctx, `
			UPDATE apply_operations
			SET state = ?, started_at = COALESCE(started_at, NOW()), updated_at = NOW(),
			    lease_owner = ?, lease_token = ?, lease_acquired_at = NOW()
			WHERE id = ? AND state = ?
				AND NOT EXISTS (
					SELECT 1
					FROM apply_control_requests cr
					WHERE cr.apply_id = ? AND cr.operation IN (?, ?) AND cr.status = ?
				)
		`, state.ApplyOperation.Running, owner, leaseToken, ad.ID, state.ApplyOperation.Pending,
			ad.ApplyID, storage.ControlOperationStop, storage.ControlOperationCancel, storage.ControlRequestPending)
		if err != nil {
			return nil, fmt.Errorf("claim pending apply_operation %d: %w", ad.ID, err)
		}
		rows, err := result.RowsAffected()
		if err != nil {
			return nil, fmt.Errorf("read claim rows affected for apply_operation %d: %w", ad.ID, err)
		}
		if rows == 0 {
			return nil, nil
		}
		ad.StartsAttempt = true
	case state.ApplyOperation.Stopped:
		// Stopped → resuming: a stopped operation whose parent apply has a
		// pending start or cancel request is claimable, mirroring the
		// apply-level stopped claim. The claim must move the row out of stopped
		// atomically with the lease rotation because the stopped-row predicate
		// is request-gated, not heartbeat-gated: while the row stays stopped it
		// keeps matching that predicate and a peer could re-lease it mid-drive.
		// As resuming (an active state) it is re-leasable only by the
		// heartbeat-guarded stale-active clause, which recovers a crashed drive.
		// A cancel drive holds resuming only transiently: after the drive the
		// row is re-derived from its own tasks — cancelled tasks terminalize
		// it, and a drive that delivered nothing settles it back to stopped.
		// A crashed drive's leftover resuming row is recovered by the
		// stale-active clause, whose next drive re-derives it the same way or,
		// when the parent already terminalized, mirrors the terminal parent
		// down (reconcileUnclaimableParent).
		// WHERE state = ? guards a concurrent transition landing between the
		// SELECT and this UPDATE; RowsAffected == 0 means another writer moved it.
		result, err := tx.ExecContext(ctx, `
			UPDATE apply_operations
			SET state = ?, updated_at = NOW(),
			    lease_owner = ?, lease_token = ?, lease_acquired_at = NOW()
			WHERE id = ? AND state = ?
		`, state.ApplyOperation.Resuming, owner, leaseToken, ad.ID, state.ApplyOperation.Stopped)
		if err != nil {
			return nil, fmt.Errorf("claim stopped apply_operation %d: %w", ad.ID, err)
		}
		rows, err := result.RowsAffected()
		if err != nil {
			return nil, fmt.Errorf("read claim rows affected for stopped apply_operation %d: %w", ad.ID, err)
		}
		if rows == 0 {
			return nil, nil
		}
		ad.StartsAttempt = ad.StartedAt == nil
	default:
		// Re-leasing a row that already started with a stale active heartbeat:
		// crash recovery. The row keeps its current (active) state and is driven
		// by the caller, so rotate the lease onto this driver and refresh the
		// heartbeat.
		_, err = tx.ExecContext(ctx, `
			UPDATE apply_operations
			SET updated_at = NOW(),
			    lease_owner = ?, lease_token = ?, lease_acquired_at = NOW()
			WHERE id = ?
		`, owner, leaseToken, ad.ID)
		if err != nil {
			return nil, fmt.Errorf("refresh heartbeat for claimed apply_operation %d: %w", ad.ID, err)
		}

		// Re-claiming a failed_retryable operation is a redispatch, so it spends
		// one unit of that operation's retry budget, and the parent apply's
		// attempt is raised to the operation's new attempt. The budget is per
		// operation: the parent records the highest attempt of any of its
		// operations, so one interruption that reaches every operation at once
		// costs each of them one attempt instead of costing the apply one per
		// operation, and the apply still expires once any one operation has
		// spent its budget. Only operations the operator drives under the
		// operation lease raise the parent here (see
		// redispatchDrivesUnderOperationLease): a parent-lease drive increments
		// the parent attempt in the ClaimApplyByID it performs, so raising it
		// here too would double-count. Without this, an operation-lease retry
		// never advances applies.attempt, so ExpireRetryable's budget path never
		// fires and a permanently failing deployment retries forever — stranding
		// a healthy sibling parked at the cutover barrier under on_failure
		// "continue". The redispatch parent guard (redispatchParentStates) keeps
		// this to genuine redispatches: a terminal-failed parent never re-leases
		// its operations, and a running_degraded parent is charged because the
		// paused operation it holds open is the only work its budget bounds.
		// GREATEST makes concurrent redispatches commute: two operators can claim
		// different failed_retryable operations of the same apply at once, the
		// parent row lock bumpRedispatchAttempt takes first serializes them, and
		// the parent ends at the higher of the two attempts whichever commits
		// first.
		if ad.State == state.ApplyOperation.FailedRetryable {
			// Advance the operation's own attempt only on a genuine deliberate
			// redispatch — the parent apply is in a redispatch state. A
			// failed_retryable child is also re-claimed for crash recovery when
			// the parent apply is already active (running) with a stale heartbeat
			// (its retry was admitted, then the driver crashed); that re-lease
			// must leave attempt untouched so the count records only deliberate
			// retries. The dispatch idempotency key does not read it. Unlike the
			// budget bump this is not gated on the drive mode: attempt is
			// operation-local and a sibling's retry must never advance it.
			if err := s.bumpRedispatchAttempt(ctx, tx, ad); err != nil {
				return nil, err
			}

			underOperationLease, err := redispatchDrivesUnderOperationLease(ctx, tx, ad)
			if err != nil {
				return nil, err
			}
			if underOperationLease {
				budgetArgs := append([]any{ad.Attempt, ad.ApplyID}, stringArgs(redispatchParents)...)
				if _, err := tx.ExecContext(ctx, `
					UPDATE applies
					SET attempt = GREATEST(attempt, ?), updated_at = NOW()
					WHERE id = ?
						AND state IN (`+redispatchParentPlaceholders+`)
				`, budgetArgs...); err != nil {
					return nil, fmt.Errorf("consume retry budget for apply_operation %d redispatch: %w", ad.ID, err)
				}

				// An operation-lease redispatch must move the row out of
				// failed_retryable atomically with the lease rotation, for the
				// same reason the stopped claim moves its row to resuming: the
				// redispatch arm is budget-gated, not heartbeat-gated, and nothing
				// else closes it. A parent-lease retry is closed by its parent
				// claim's failed_retryable -> running transition, but an
				// operation-lease parent is owned by the rollout projection and
				// stays failed_retryable while any operation is, so a row left
				// failed_retryable would be re-leased on every poll, rotating the
				// live driver's lease out from under it and starving every
				// failed_retryable sibling behind it. As running, the row is
				// re-leasable only by the heartbeat-guarded stale-active arm,
				// which recovers a crashed drive.
				moved, err := moveRedispatchToRunning(ctx, tx, ad)
				if err != nil {
					return nil, err
				}
				if moved {
					ad.State = state.ApplyOperation.Running
					ad.ErrorMessage = ""
					ad.CompletedAt = nil
				}
			}
		}
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit claim apply_operation %d: %w", ad.ID, err)
	}

	ad.LeaseOwner = owner
	ad.LeaseToken = leaseToken
	ad.LeaseAcquiredAt = &leaseAcquiredAt

	return ad, nil
}

// bumpRedispatchAttempt advances a redispatched operation's own attempt while
// its parent apply is in a redispatch state (redispatchParentStates). The
// parent-state gate mirrors the budget bump that follows it; the join lets one
// statement both test the parent state and write the child row.
//
// It first takes the parent apply row's update lock. Two drivers can claim two
// failed_retryable operations of one apply at once, and each claim later
// updates the parent row for the retry budget. A claim that held only a share
// lock on that row until then would wait for the other claim's share lock to
// upgrade, and the database would abort one claim as a deadlock: PostgreSQL's
// share-locking fence and InnoDB's join both take one. Taking the update lock
// first queues the second claim here instead. The state test still goes
// through JoinedStateFence, so a parent transition such as an expiry sweep
// that committed while the claim waited is the state the bump reads, on every
// dialect.
func (s *applyOperationStore) bumpRedispatchAttempt(ctx context.Context, tx *rebindTx, ad *storage.ApplyOperation) error {
	if _, err := tx.ExecContext(ctx, `SELECT id FROM applies WHERE id = ? FOR UPDATE`, ad.ApplyID); err != nil {
		return fmt.Errorf("lock parent apply %d for apply_operation %d redispatch: %w", ad.ApplyID, ad.ID, err)
	}
	redispatchParents := redispatchParentStates()
	redispatchParentPlaceholders := placeholders(len(redispatchParents))
	attemptBump := s.dialect.JoinedUpdate(
		"apply_operations", "o", "applies", "a", "a.id = o.apply_id",
		[]JoinedUpdateAssignment{
			{Column: "attempt", Expr: "o.attempt + 1"},
			{Column: "updated_at", Expr: "NOW()"},
		},
		"o.id = ? AND "+s.dialect.JoinedStateFence("applies", "a", "state", redispatchParentPlaceholders),
	)
	res, err := tx.ExecContext(ctx, attemptBump, append([]any{ad.ID}, stringArgs(redispatchParents)...)...)
	if err != nil {
		return fmt.Errorf("advance attempt for apply_operation %d redispatch: %w", ad.ID, err)
	}
	bumped, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("read attempt bump rows affected for apply_operation %d: %w", ad.ID, err)
	}
	if bumped > 0 {
		ad.Attempt++
		ad.StartsAttempt = true
	}
	return nil
}

// redispatchDrivesUnderOperationLease reports whether the operator will drive
// a redispatched operation under its operation lease, with the rollout
// projection owning the parent, rather than under a parent-lease drive that
// claims the parent itself. It mirrors the operator's drive-mode decision
// (recoverApplyOperation in pkg/api): the operation lease applies when the
// apply has other attached operations, when its generation manifest still
// expects an operation that has not attached, or when the operation has no
// tasks to drive a parent claim from. Each check is its own read because
// MySQL refuses an UPDATE whose subquery reads the table being updated.
func redispatchDrivesUnderOperationLease(ctx context.Context, tx *rebindTx, ad *storage.ApplyOperation) (bool, error) {
	var siblings int
	if err := tx.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM apply_operations WHERE apply_id = ? AND id <> ?
	`, ad.ApplyID, ad.ID).Scan(&siblings); err != nil {
		return false, fmt.Errorf("count siblings of redispatched apply_operation %d: %w", ad.ID, err)
	}
	if siblings > 0 {
		return true, nil
	}

	var manifestJSON []byte
	if err := tx.QueryRowContext(ctx, `SELECT expected_operation_keys FROM applies WHERE id = ?`, ad.ApplyID).Scan(&manifestJSON); err != nil {
		return false, fmt.Errorf("load generation manifest for redispatched apply_operation %d: %w", ad.ID, err)
	}
	if len(manifestJSON) > 0 {
		parent := &storage.Apply{}
		if err := json.Unmarshal(manifestJSON, &parent.ExpectedOperationKeys); err != nil {
			return false, fmt.Errorf("unmarshal expected_operation_keys for redispatched apply_operation %d: %w", ad.ID, err)
		}
		if len(parent.MissingExpectedOperationKeys([]*storage.ApplyOperation{ad})) > 0 {
			return true, nil
		}
	}

	var tasks int
	if err := tx.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM tasks WHERE apply_operation_id = ?
	`, ad.ID).Scan(&tasks); err != nil {
		return false, fmt.Errorf("count tasks of redispatched apply_operation %d: %w", ad.ID, err)
	}
	return tasks == 0, nil
}

// moveRedispatchToRunning moves a failed_retryable operation to running when
// its parent is in a redispatch state (redispatchParentStates), which is what
// makes the claim a deliberate redispatch rather than crash recovery. It
// reports whether the row moved.
func moveRedispatchToRunning(ctx context.Context, tx *rebindTx, ad *storage.ApplyOperation) (bool, error) {
	parents := redispatchParentStates()
	args := []any{state.ApplyOperation.Running, ad.ID, state.ApplyOperation.FailedRetryable}
	args = append(args, stringArgs(parents)...)
	res, err := tx.ExecContext(ctx, `
		UPDATE apply_operations
		SET state = ?, error_message = '', completed_at = NULL, updated_at = NOW()
		WHERE id = ?
			AND state = ?
			AND EXISTS (
				SELECT 1 FROM applies a
				WHERE a.id = apply_operations.apply_id AND a.state IN (`+placeholders(len(parents))+`)
			)
	`, args...)
	if err != nil {
		return false, fmt.Errorf("move redispatched apply_operation %d to running: %w", ad.ID, err)
	}
	rows, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("read redispatch rows affected for apply_operation %d: %w", ad.ID, err)
	}
	return rows > 0, nil
}

// FindNextApplyOperationCutover atomically claims the next operation parked at
// the cutover barrier that no earlier sibling holds, and rotates a fresh
// operation lease onto it in the same transaction. It is the cutover counterpart
// to FindNextApplyOperation: that primitive gates the copy phase (pending →
// running); this one gates the cutover phase (waiting_for_cutover → cutting_over).
//
// Both claim paths are bound by a shared eligibility gate — barrier policy, a
// multi-operation apply, and a parent apply not started with manual
// --defer-cutover — so the worker only ever drives the operations OC-2
// parks-and-releases for it (see the gate comment in the body and
// shouldReleaseAtCutoverBarrier in pkg/tern/cutover_barrier.go). Anything else
// (single-op, rolling, or manual-defer) stays on the copy/manual cutover path.
//
// Two claim paths, mirroring FindNextApplyOperation:
//
//   - Start a parked cutover. A waiting_for_cutover row is claimed and
//     transitioned to cutting_over once no earlier operation holds it
//     (earlierSiblingHoldsCutoverSQL), no pending stop control request
//     exists, and the apply has fewer than maxDriversPerApply operations
//     mid-cutover. An earlier deployment holds it until that deployment has
//     completed, so deployments cut over strictly in order. Within one
//     deployment an earlier target holds it only while the rollout halts on
//     that target, so targets that finish their copies at different times
//     each cut over when ready rather than queueing behind the slowest earlier
//     one. The on_failure "continue"
//     exemption lets a terminal-failed earlier sibling stop holding, matching
//     the copy gate.
//   - Recover a stale in-flight cutover. A row already in cutting_over or
//     revert_window whose heartbeat has gone stale is re-leased without changing
//     its state — its driver died mid-cutover and another driver resumes it. This
//     path carries no ordering gate: the row already started its cutover, so
//     resuming is recovering work, not starting a new swap.
//
// As with FindNextApplyOperation, the returned row carries its pre-claim state:
// a returned waiting_for_cutover row means a parked cutover was just started (the
// row is now cutting_over), while a returned cutting_over/revert_window row means
// an in-flight cutover was recovered. owner is required and recorded as the lease
// owner. Returns nil when nothing is ready to cut over.
//
// This path shares FindNextApplyOperation's claim ordering and its dependence
// on an index over (created_at, id): the same OR'd state filter defeats every
// state-prefixed index, so without that index the claim sorts the full
// candidate set before LIMIT 1 — locking all of it on InnoDB, where the sort
// runs under FOR UPDATE and turns SKIP LOCKED into a serializer, and paying
// the sort itself on every dialect. Both claim queries draw from the same
// driver pool, so a change to one claim's ordering or eligibility belongs in
// the other.
//
// The start arm is capped at maxDriversPerApply operations mid-cutover at
// once (cutoverCapClause): with no ordering between the targets of one
// deployment, every parked operation of a wide deployment could otherwise
// take a driver at once, which is
// the starvation the cap exists to prevent. Only cutting_over and
// revert_window count, so members still copying never hold a ready cutover
// back, and it cannot wedge, since each drops out of the count as its
// cutover settles. The recovery arm is uncapped for the same reason the copy
// claim's is: a stale mid-cutover row must always be re-leasable.
func (s *applyOperationStore) FindNextApplyOperationCutover(ctx context.Context, owner string, opts ...storage.OperationClaimOption) (*storage.ApplyOperation, error) {
	if owner == "" {
		return nil, fmt.Errorf("operator owner is required to claim apply_operation cutover: %w", storage.ErrApplyLeaseLost)
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, fmt.Errorf("begin claim apply_operation cutover transaction: %w", err)
	}
	defer rollbackTx(ctx, tx, "claim apply_operation cutover")

	// Eligibility gate (the three leading conditions in the SQL below). The
	// cutover worker may only claim operations it is actually responsible for
	// driving — exactly the population OC-2 parks-and-releases. This mirrors
	// shouldReleaseAtCutoverBarrier in pkg/tern/cutover_barrier.go:
	//
	//   1. cutover_policy is ordered (barrier or parallel) — rolling rows never
	//      park at the barrier. Barrier and parallel both park at the barrier
	//      and cut over through this claim; they differ only in the copy-start
	//      gate, so both are eligible here.
	//   2. multi-operation apply (EXISTS sibling) — a single-op apply has no
	//      siblings to hold it, so it never auto-defers; its cutover stays on the
	//      copy/manual path. Mirrors shouldAutoDeferCutover's multiOperation arg.
	//   3. parent apply NOT started with manual --defer-cutover — that contract
	//      keeps the operator holding the claim and polling for a manual cutover,
	//      so the cutover worker must not steal it. defer_cutover lives in the
	//      applies.options JSON (boolean, omitted when false), not a column; the
	//      predicate matches exactly JSON boolean true per Dialect.JSONBooleanIsTrue,
	//      so absent keys, JSON null, and non-boolean values do not match.
	//
	// The gate wraps BOTH claim branches (start and stale recovery): a stale
	// cutting_over/revert_window row outside this population reached that state
	// via the copy/manual path, so recovering it here would steal legitimate work.
	staleClaimCutoff := s.dialect.RelativeTime(TimestampPrecisionDefault, BeforeCurrentTime, LiteralIntervalAmount(uint64(storage.ApplyLeaseStaleAfter.Microseconds())), IntervalMicrosecond)
	deploymentCaps := storage.BuildOperationClaimFilter(opts...).DeploymentDriverCaps
	cutoverCap, cutoverCapArgs := s.cutoverCapClause(staleClaimCutoff, deploymentCaps)
	queryArgs := []any{storage.CutoverPolicyBarrier, storage.CutoverPolicyParallel}
	// Start-a-parked-cutover gate (see SQL below). A waiting_for_cutover row is
	// claimable unless an earlier operation of the apply holds it: one of an
	// earlier deployment that has not completed, or one of its own deployment
	// in a state the rollout halts on;
	// releasedFailureExemptionArgs exempt a terminal-failed earlier sibling so
	// it no longer holds later cutovers under "continue", or under "pause" once
	// a release latches the rollout open; the pending-stop NOT EXISTS makes
	// `stop` halt remaining cutovers even under those exemptions; and the
	// cutover cap bounds how many of the apply's operations cut over at once.
	queryArgs = append(queryArgs, state.ApplyOperation.WaitingForCutover)
	queryArgs = append(queryArgs, earlierSiblingHoldsCutoverArgs()...)
	// A failed shard of the same rollout member halts the rest of its work
	// under ST-10, whichever of the two was ordered first, so a parked shard
	// does not begin its cutover behind it; the copy claim takes it to cancel
	// its finished copy instead.
	queryArgs = append(queryArgs, haltedBySameMemberFailureArgs()...)
	queryArgs = append(queryArgs,
		storage.ControlOperationStop, storage.ControlRequestPending,
	)
	queryArgs = append(queryArgs, cutoverCapArgs...)
	// Recovery clause: a row already mid-cutover whose heartbeat has gone stale is
	// re-leased without changing state, so it carries no ordering gate (but is
	// still bound by the eligibility gate above).
	queryArgs = append(queryArgs,
		state.ApplyOperation.CuttingOver,
		state.ApplyOperation.RevertWindow,
	)

	deferCutoverIsTrue := s.dialect.JSONBooleanIsTrue("a.options", []string{"defer_cutover"})
	row := tx.QueryRowContext(ctx, fmt.Sprintf(`
		SELECT %s
		FROM apply_operations
		WHERE apply_operations.cutover_policy IN (?, ?)
		AND EXISTS (
			SELECT 1
			FROM apply_operations AS sibling
			WHERE sibling.apply_id = apply_operations.apply_id
				AND sibling.id <> apply_operations.id
		)
		AND EXISTS (
			SELECT 1
			FROM applies AS a
			WHERE a.id = apply_operations.apply_id
				AND NOT %s
		)
		AND (
			(
				state = ?
				AND NOT EXISTS (
					SELECT 1
					FROM apply_operations AS earlier
					WHERE `+earlierSiblingHoldsCutoverSQL(s.dialect)+`
				)
				AND NOT `+haltedBySameMemberFailureSQL("")+`
				AND NOT EXISTS (
					SELECT 1
					FROM apply_control_requests cr
					WHERE cr.apply_id = apply_operations.apply_id
						AND cr.operation = ?
						AND cr.status = ?
				)
				AND %s
			)
			OR (state IN (?, ?) AND updated_at < %s)
		)
		ORDER BY created_at, id
		LIMIT 1
		FOR UPDATE SKIP LOCKED
	`, applyOperationColumns, deferCutoverIsTrue, cutoverCap, staleClaimCutoff), queryArgs...)

	ad, err := scanApplyOperationInto(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil // nothing ready to cut over
	}
	if err != nil {
		return nil, fmt.Errorf("query next claimable apply_operation cutover: %w", err)
	}

	// Rotate a fresh operation lease onto the claimed row, mirroring
	// FindNextApplyOperation.
	leaseToken := uuid.NewString()
	leaseAcquiredAt := time.Now()

	if ad.State == state.ApplyOperation.WaitingForCutover {
		admitted, err := s.admitCutoverUnderCap(ctx, tx, ad, owner, staleClaimCutoff, deploymentCaps)
		if err != nil {
			return nil, err
		}
		if !admitted {
			return nil, nil
		}
		// waiting_for_cutover → cutting_over: rotate the lease and refresh the
		// heartbeat in the same write, leaving started_at untouched (it was
		// stamped when the copy phase started). WHERE state = ? guards against a
		// concurrent transition between the SELECT and this UPDATE; the mirrored
		// pending-stop NOT EXISTS lets a stop committed in that window still win.
		// RowsAffected == 0 means another writer moved the row or a stop landed,
		// so we back off cleanly.
		result, err := tx.ExecContext(ctx, `
			UPDATE apply_operations
			SET state = ?, updated_at = NOW(),
			    lease_owner = ?, lease_token = ?, lease_acquired_at = NOW()
			WHERE id = ? AND state = ?
				AND NOT EXISTS (
					SELECT 1
					FROM apply_control_requests cr
					WHERE cr.apply_id = ? AND cr.operation = ? AND cr.status = ?
				)
		`, state.ApplyOperation.CuttingOver, owner, leaseToken, ad.ID, state.ApplyOperation.WaitingForCutover,
			ad.ApplyID, storage.ControlOperationStop, storage.ControlRequestPending)
		if err != nil {
			return nil, fmt.Errorf("claim waiting_for_cutover apply_operation %d: %w", ad.ID, err)
		}
		rows, err := result.RowsAffected()
		if err != nil {
			return nil, fmt.Errorf("read cutover claim rows affected for apply_operation %d: %w", ad.ID, err)
		}
		if rows == 0 {
			return nil, nil
		}
	} else {
		// Recovering a stale in-flight cutover (cutting_over or revert_window):
		// keep the current state and rotate the lease onto this driver.
		_, err = tx.ExecContext(ctx, `
			UPDATE apply_operations
			SET updated_at = NOW(),
			    lease_owner = ?, lease_token = ?, lease_acquired_at = NOW()
			WHERE id = ?
		`, owner, leaseToken, ad.ID)
		if err != nil {
			return nil, fmt.Errorf("refresh heartbeat for recovered cutover apply_operation %d: %w", ad.ID, err)
		}
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit claim apply_operation cutover %d: %w", ad.ID, err)
	}

	ad.LeaseOwner = owner
	ad.LeaseToken = leaseToken
	ad.LeaseAcquiredAt = &leaseAcquiredAt

	return ad, nil
}

// claimContention tells a claim that took nothing whether that was because
// nothing is claimable or because the row it would take was locked. The claim
// skips locked rows rather than wait on them, and a row is locked for an
// instant far more often than it is claimed: a peer claim's scan locks each
// row it reads before its gates turn the row down, and a write such as
// SaveExternalID locks every operation of an apply. A driver woken for that
// row would otherwise conclude there is nothing to do and wait out a poll
// interval while the work sits claimable.
//
// It reruns the claim's own read, gates and order unchanged, without taking
// row locks, in a fresh snapshot. A row found there was usually eligible but
// held, and can also be one that became claimable after the claim ran; either
// way it returns ErrOperationClaimContended. No row means nothing is
// claimable, and it returns nil.
func claimContention(ctx context.Context, tx *rebindTx, claimQuery string, args []any) error {
	held, err := scanApplyOperationInto(tx.QueryRowContext(ctx, claimQuery, args...))
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("reread claimable apply_operations without row locks after the claim took none: %w", err)
	}
	return fmt.Errorf("apply_operation %d of apply %d is claimable but the claim took none: %w",
		held.ID, held.ApplyID, storage.ErrOperationClaimContended)
}

// admitCutoverUnderCap makes the cutover cap a hard bound per apply. The
// claim query's cap filter is evaluated by each claim on its own, so two
// claims polling in the same instant could both read the count below the cap
// and both start a cutover. Admission therefore serializes on the parent
// apply row: the claim locks it, then recounts the apply's fresh cutover
// leases, which now include any cutover another claim committed before
// releasing the lock.
//
// The lock is taken with SKIP LOCKED, so a claim never waits on the parent
// row while it holds the candidate operation's row lock. A claim that finds
// the parent locked backs off, and the candidate is claimable again on the
// next poll.
func (s *applyOperationStore) admitCutoverUnderCap(ctx context.Context, tx *rebindTx, ad *storage.ApplyOperation, owner, staleClaimCutoff string, deploymentCaps []storage.DeploymentDriverCap) (bool, error) {
	var parentID int64
	err := tx.QueryRowContext(ctx, `SELECT id FROM applies WHERE id = ? FOR UPDATE SKIP LOCKED`, ad.ApplyID).Scan(&parentID)
	if errors.Is(err, sql.ErrNoRows) {
		slog.Debug("cutover claim backed off: another writer holds the parent apply, so the cutover is retried on the next poll",
			append(ad.LogAttrs(), "owner", owner)...)
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("lock parent apply to admit the cutover of apply_operation %d: %w", ad.ID, err)
	}

	capClause, capArgs := s.cutoverCapClause(staleClaimCutoff, deploymentCaps)
	var underCap int
	err = tx.QueryRowContext(ctx, fmt.Sprintf(`
		SELECT CASE WHEN %s THEN 1 ELSE 0 END
		FROM apply_operations
		WHERE id = ?
	`, capClause), append(capArgs, ad.ID)...).Scan(&underCap)
	if err != nil {
		return false, fmt.Errorf("recount cutovers in flight to admit apply_operation %d: %w", ad.ID, err)
	}
	if underCap != 1 {
		slog.Debug("cutover claim backed off: the apply is at its cutover cap, so the cutover starts once one in flight settles",
			append(ad.LogAttrs(), "owner", owner, "max_drivers_per_apply", s.maxDriversPerApply)...)
		return false, nil
	}
	return true, nil
}

// CutoverBlocker returns the earliest earlier sibling that holds the given
// operation's cutover, or nil when nothing does. It evaluates
// earlierSiblingHoldsCutoverSQL, the rule the automatic cutover claim gates on,
// so a manually requested cutover and the automatic one agree on when an
// earlier deployment, or an earlier target's failure, holds a later one. Only operations of another
// rollout member (earlierRolloutMemberSQL) are considered: under a requested
// cutover a member's own operations, its shards and tables, cut over
// together, since the cutover a request sends addresses the member's remote
// apply and takes whichever of them are parked. It reads the rollout and does
// not claim anything.
func (s *applyOperationStore) CutoverBlocker(ctx context.Context, operationID int64) (*storage.ApplyOperation, error) {
	args := append([]any{operationID}, earlierSiblingHoldsCutoverArgs()...)
	row := s.db.QueryRowContext(ctx, `
		SELECT `+applyOperationColumns+`
		FROM apply_operations AS earlier
		WHERE EXISTS (
			SELECT 1
			FROM apply_operations
			WHERE apply_operations.id = ?
				AND `+earlierRolloutMemberSQL+`
				AND `+earlierSiblingHoldsCutoverSQL(s.dialect)+`
		)
		ORDER BY created_at, id
		LIMIT 1
	`, args...)
	blocker, err := scanApplyOperation(row)
	if err != nil {
		return nil, fmt.Errorf("find sibling holding the cutover of apply_operation %d: %w", operationID, err)
	}
	return blocker, nil
}

// ReleaseClaim clears the lease fields and backdates the heartbeat past the
// staleness window, guarded on the lease token, so the row is re-claimable on
// the next poll through the stale-active recovery arm of
// FindNextApplyOperation. State is intentionally untouched: a released row is
// indistinguishable from a crashed driver's work, and the recovery arm already
// re-leases active rows without changing their state. Reports false when the
// lease no longer matches, meaning another writer already rotated or cleared
// it and the row has moved on.
func (s *applyOperationStore) ReleaseClaim(ctx context.Context, lease storage.OperationLease) (bool, error) {
	if !lease.Valid() {
		return false, fmt.Errorf("release claim for apply_operation %d: %w", lease.OperationID, storage.ErrApplyLeaseLost)
	}
	// Backdate one second past the staleness window: updated_at has second
	// precision, so a backdate of exactly the window can round onto the cutoff
	// boundary and fail the claim's strict comparison.
	staleBackdate := storage.ApplyLeaseStaleAfter + time.Second
	staleHeartbeat := s.dialect.RelativeTime(TimestampPrecisionDefault, BeforeCurrentTime, LiteralIntervalAmount(uint64(staleBackdate.Microseconds())), IntervalMicrosecond)
	result, err := s.db.ExecContext(ctx, fmt.Sprintf(`
		UPDATE apply_operations
		SET lease_owner = '', lease_token = '', lease_acquired_at = NULL,
		    updated_at = %s
		WHERE id = ? AND lease_token = ?
	`, staleHeartbeat), lease.OperationID, lease.Token)
	if err != nil {
		return false, fmt.Errorf("release claim for apply_operation %d: %w", lease.OperationID, err)
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("read release claim rows affected for apply_operation %d: %w", lease.OperationID, err)
	}
	return rows > 0, nil
}

// ResumeRetryClaim moves a re-claimed failed_retryable operation to running
// under the lease its claim rotated on.
func (s *applyOperationStore) ResumeRetryClaim(ctx context.Context, lease storage.OperationLease) (bool, error) {
	if !lease.Valid() {
		return false, fmt.Errorf("resume retry claim of apply_operation %d: %w", lease.OperationID, storage.ErrApplyLeaseLost)
	}
	result, err := s.db.ExecContext(ctx, `
		UPDATE apply_operations
		SET state = ?, error_message = '', completed_at = NULL, updated_at = NOW()
		WHERE id = ? AND lease_token = ? AND state = ?
	`, state.ApplyOperation.Running, lease.OperationID, lease.Token, state.ApplyOperation.FailedRetryable)
	if err != nil {
		return false, fmt.Errorf("resume retry claim of apply_operation %d: %w", lease.OperationID, err)
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("read resume retry claim rows affected for apply_operation %d: %w", lease.OperationID, err)
	}
	return rows > 0, nil
}

// ReturnUnstartedClaim undoes the claim of an operation the claiming driver
// will not start: the pending claim's move to running and started_at stamp,
// or the stopped claim's move to resuming, with the lease it rotated on. The
// write is a compare-and-set on the claim's state and lease token.
func (s *applyOperationStore) ReturnUnstartedClaim(ctx context.Context, lease storage.OperationLease, claimedFrom string) (bool, error) {
	if !lease.Valid() {
		return false, fmt.Errorf("return unstarted claim of apply_operation %d: %w", lease.OperationID, storage.ErrApplyLeaseLost)
	}
	var query string
	var args []any
	switch {
	case state.IsState(claimedFrom, state.ApplyOperation.Pending):
		query = `
			UPDATE apply_operations
			SET state = ?, started_at = NULL, updated_at = NOW(),
			    lease_owner = '', lease_token = '', lease_acquired_at = NULL
			WHERE id = ? AND lease_token = ? AND state = ?
		`
		args = []any{state.ApplyOperation.Pending, lease.OperationID, lease.Token, state.ApplyOperation.Running}
	case state.IsState(claimedFrom, state.ApplyOperation.Stopped):
		query = `
			UPDATE apply_operations
			SET state = ?, updated_at = NOW(),
			    lease_owner = '', lease_token = '', lease_acquired_at = NULL
			WHERE id = ? AND lease_token = ? AND state = ?
		`
		args = []any{state.ApplyOperation.Stopped, lease.OperationID, lease.Token, state.ApplyOperation.Resuming}
	default:
		return false, fmt.Errorf("return unstarted claim of apply_operation %d: a claim from %q starts nothing to undo", lease.OperationID, claimedFrom)
	}
	result, err := s.db.ExecContext(ctx, query, args...)
	if err != nil {
		return false, fmt.Errorf("return unstarted claim of apply_operation %d: %w", lease.OperationID, err)
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("read rows affected returning unstarted claim of apply_operation %d: %w", lease.OperationID, err)
	}
	return rows > 0, nil
}

// ReleaseFinishedClaim clears the lease on an operation whose drive has ended,
// so a fresh lease on a row means a drive is in progress rather than that one
// ended here.
//
// "Ended" is the settled states plus failed_retryable. Settled is the terminal
// set minus stopped, matching state.SettledApplyStates: a stopped operation is
// terminal but still addressable, so a driver may resume writing under its
// lease and the lease is not this call's to clear. failed_retryable is the
// state whose leftover lease is indistinguishable from a live retry's, which is
// what makes the clear worth doing at all; the settled states are here because
// a lease-only reader cannot tell those leftovers apart either.
//
// It carries the heartbeat forward rather than moving it, unlike every other
// write here. The settling write set updated_at moments ago, so the column
// already says when the row last moved, and both directions from there are
// wrong: ReleaseClaim's backdate would report a row that was just written as
// stalled, and a fresh stamp would push out the crash-recovery arm of
// FindNextApplyOperation, which re-offers a failed_retryable operation under a
// stale parent only once the operation's own heartbeat has aged. Carrying it
// forward leaves re-claim timing exactly as the settling write left it.
//
// The assignment is explicit for the same reason it is not a stamp: left out,
// MySQL's ON UPDATE CURRENT_TIMESTAMP would refresh the heartbeat here and
// PostgreSQL would not, so the two dialects would recover this row on different
// schedules.
//
// Guarded on both the lease token and the ended states so it cannot clear a
// lease a peer rotated onto the row, or one belonging to a drive that left the
// row somewhere a driver may still resume from.
func (s *applyOperationStore) ReleaseFinishedClaim(ctx context.Context, lease storage.OperationLease) (bool, error) {
	if !lease.Valid() {
		return false, fmt.Errorf("release finished claim for apply_operation %d: %w", lease.OperationID, storage.ErrApplyLeaseLost)
	}
	endedStates := append([]string{state.ApplyOperation.FailedRetryable}, state.SettledApplyStates...)
	args := []any{lease.OperationID, lease.Token}
	for _, s := range endedStates {
		args = append(args, s)
	}
	result, err := s.db.ExecContext(ctx, fmt.Sprintf(`
		UPDATE apply_operations
		SET lease_owner = '', lease_token = '', lease_acquired_at = NULL,
		    updated_at = updated_at
		WHERE id = ? AND lease_token = ? AND state IN (%s)
	`, placeholders(len(endedStates))), args...)
	if err != nil {
		return false, fmt.Errorf("release finished claim for apply_operation %d: %w", lease.OperationID, err)
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("read release finished claim rows affected for apply_operation %d: %w", lease.OperationID, err)
	}
	return rows > 0, nil
}

// Heartbeat refreshes updated_at to maintain the claim's lease. Should be
// called periodically by a driver holding the lease. Silent no-op when the
// row no longer exists (mirrors ApplyStore.Heartbeat).
func (s *applyOperationStore) Heartbeat(ctx context.Context, id int64) error {
	guard, err := operationWriteGuardFromContext(ctx)
	if err != nil {
		return err
	}
	args := append([]any{id}, guard.args()...)
	result, err := s.db.ExecContext(ctx, guard.updateStatement(s.dialect, nil), args...)
	if err != nil {
		return fmt.Errorf("heartbeat apply_operation %d: %w", id, err)
	}
	return s.checkUpdatedOrExists(ctx, result, id, guard, true)
}

// DeleteByApply removes all child rows for an apply.
func (s *applyOperationStore) DeleteByApply(ctx context.Context, applyID int64) error {
	lease, hasLease, err := applyLeaseFromContext(ctx, applyID)
	if err != nil {
		return err
	}
	if !hasLease {
		_, err := s.db.ExecContext(ctx, `DELETE FROM apply_operations WHERE apply_id = ?`, applyID)
		if err != nil {
			return fmt.Errorf("delete apply_operations for apply %d: %w", applyID, err)
		}
		return nil
	}
	query := s.dialect.JoinedDelete(
		"apply_operations", "ao", "applies", "a", "a.id = ao.apply_id",
		"ao.apply_id = ? AND "+s.dialect.LeaseTokenFence("applies", "a", "id", "lease_token"),
	)
	result, err := s.db.ExecContext(ctx, query, applyID, lease.Token)
	if err != nil {
		return fmt.Errorf("delete apply_operations for apply %d: %w", applyID, err)
	}
	if _, err := confirmLeaseOnZeroRows(ctx, s.db, result, lease, "deleted apply_operations", fmt.Sprintf("apply %d", applyID)); err != nil {
		return err
	}
	return nil
}

// MarkPendingStoppedByApply transitions every still-pending operation of an
// apply to stopped, returning the number of rows changed. It is the operator's
// stop-reconciliation primitive: once a stop is pending the claim gate keeps
// pending siblings from ever starting, so they must be terminalized here or the
// apply would strand non-terminal under on_failure "continue" — a failed sibling
// holds the projection running while the pending siblings never settle.
//
// Only pending rows are touched, never running or terminal: an in-flight
// operation is left for its own driver (which observes the stop through the
// engine) and an already-terminal operation keeps its recorded result. stopped
// is resumable, so completed_at is left nil to match the apply-level convention.
// Writes are apply-lease guarded when a lease is present in ctx, mirroring
// DeleteByApply.
func (s *applyOperationStore) MarkPendingStoppedByApply(ctx context.Context, applyID int64) (int64, error) {
	return s.markPendingByApply(ctx, applyID, state.ApplyOperation.Stopped, "stop", pendingRows)
}

// MarkPendingCancelledByApply transitions every operation of an apply that
// never started to cancelled, returning the number of rows changed: the
// pending ones, and the ones a stop moved from pending to stopped before any
// driver claimed them. Neither changed anything on its target, so nothing has
// to be stopped there. The claim gate would only ever refuse a pending one once
// the rollout settles, and the rollout settles cancelled without waiting on a
// never-started stopped one, so either left alone would outlive the cancelled
// apply. Cancelled is final, so completed_at is stamped. A stopped operation
// that had started is left to the drive that delivers the cancel to it, and
// writes are lease guarded exactly as MarkPendingStoppedByApply's.
func (s *applyOperationStore) MarkPendingCancelledByApply(ctx context.Context, applyID int64) (int64, error) {
	return s.markPendingByApply(ctx, applyID, state.ApplyOperation.Cancelled, "cancel", neverStartedRows)
}

// RequeueNeverStartedForStartByApply moves every stopped operation of an apply
// that never started back to pending while a start request is pending and
// neither a stop nor a cancel request is. A stop moved such a row from
// pending to stopped before any driver claimed it, so it wrote nothing; the
// pending start makes it queued work again. Back at pending, it starts through
// the same claim gates it would have resumed through, and the rollout reads as
// queued rather than stopped while the start works through the members ahead
// of it.
//
// Only a row whose tasks are all still pending and that holds no engine
// handle is requeued: a row a start claimed out of stopped carries no
// started_at, so its tasks and its external_id are what show whether an
// engine ever took up its work, and work an engine took up resumes from its
// checkpoint rather than starting again.
//
// The requests are read in a transaction that takes its locks in the order
// stopQueuedStart takes them, the apply row first, so a stop that withdraws the
// start either commits before these reads, which then see the start completed,
// or waits for the requeue and then finds the rows it stops pending. A cancel
// intake share-locks the apply row too, so a first cancel serializes the same
// way. The caller's lease is checked inside the same transaction, after the
// apply row is locked.
func (s *applyOperationStore) RequeueNeverStartedForStartByApply(ctx context.Context, applyID int64) (int64, error) {
	// Every operation claim calls this, and almost none has a start pending,
	// so a plain read settles the common case without locking the apply row
	// its sibling claims also lock. A start recorded after this read is no
	// different from one recorded after the transaction: the next claim
	// requeues for it.
	startPending, err := s.startRequestPending(ctx, applyID)
	if err != nil {
		return 0, err
	}
	if !startPending {
		return 0, nil
	}
	var requeued int64
	err = withLockRetry(ctx, s.classifier, fmt.Sprintf("requeue never-started operations of apply %d for its start", applyID), func() error {
		var attemptErr error
		requeued, attemptErr = s.requeueNeverStartedForStart(ctx, applyID)
		return attemptErr
	})
	if err != nil {
		return 0, err
	}
	return requeued, nil
}

// startRequestPending reports, without taking a lock, whether an apply has a
// pending start request.
func (s *applyOperationStore) startRequestPending(ctx context.Context, applyID int64) (bool, error) {
	var one int
	err := s.db.QueryRowContext(ctx, `
		SELECT 1 FROM apply_control_requests
		WHERE apply_id = ? AND operation = ? AND status = ?
		LIMIT 1
	`, applyID, storage.ControlOperationStart, storage.ControlRequestPending).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read pending start request of apply %d: %w", applyID, err)
	}
	return true, nil
}

func (s *applyOperationStore) requeueNeverStartedForStart(ctx context.Context, applyID int64) (int64, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return 0, fmt.Errorf("begin requeue of never-started operations for apply %d: %w", applyID, err)
	}
	defer rollbackTx(ctx, tx, "requeue never-started operations for start")

	var applyLeaseToken sql.NullString
	if err := tx.QueryRowContext(ctx, `SELECT lease_token FROM applies WHERE id = ? FOR UPDATE`, applyID).Scan(&applyLeaseToken); err != nil {
		return 0, fmt.Errorf("lock apply %d to requeue its never-started operations: %w", applyID, err)
	}
	if err := requeueLeaseStillOwned(ctx, tx, applyID, applyLeaseToken); err != nil {
		return 0, err
	}
	pending, err := pendingControlOperationsForUpdate(ctx, tx, applyID)
	if err != nil {
		return 0, err
	}
	if !pending[storage.ControlOperationStart] || pending[storage.ControlOperationStop] || pending[storage.ControlOperationCancel] {
		return 0, nil
	}
	result, err := tx.ExecContext(ctx, `
		UPDATE apply_operations
		SET state = ?, updated_at = NOW()
		WHERE apply_id = ? AND state = ? AND started_at IS NULL AND external_id IS NULL
		  AND NOT EXISTS (
		    SELECT 1 FROM tasks t
		    WHERE t.apply_operation_id = apply_operations.id AND t.state <> ?
		  )
	`, state.ApplyOperation.Pending, applyID, state.ApplyOperation.Stopped, state.Task.Pending)
	if err != nil {
		return 0, fmt.Errorf("requeue never-started stopped operations of apply %d: %w", applyID, err)
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("read requeued operation rows of apply %d: %w", applyID, err)
	}
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("commit requeue of never-started operations for apply %d: %w", applyID, err)
	}
	return rows, nil
}

// requeueLeaseStillOwned fences a requeue on the caller's lease: the operation
// lease when ctx carries one, otherwise the apply lease, whose current token is
// read from the locked apply row.
func requeueLeaseStillOwned(ctx context.Context, tx *rebindTx, applyID int64, applyLeaseToken sql.NullString) error {
	if opLease, ok := storage.OperationLeaseFromContext(ctx); ok {
		if !opLease.Valid() {
			return fmt.Errorf("invalid operation lease to requeue never-started operations of apply %d: %w", applyID, storage.ErrApplyLeaseLost)
		}
		if opLease.ApplyID != applyID {
			return fmt.Errorf("operation lease for apply %d does not authorize requeuing operations of apply %d: %w", opLease.ApplyID, applyID, storage.ErrApplyLeaseLost)
		}
		return ensureOperationLeaseStillOwned(ctx, tx, opLease)
	}
	lease, hasLease, err := applyLeaseFromContext(ctx, applyID)
	if err != nil {
		return err
	}
	if hasLease && (!applyLeaseToken.Valid || applyLeaseToken.String != lease.Token) {
		return fmt.Errorf("apply lease for apply %d is no longer current to requeue its never-started operations: %w", applyID, storage.ErrApplyLeaseLost)
	}
	return nil
}

// pendingControlOperationsForUpdate locks an apply's control requests and
// reports which operations are pending.
func pendingControlOperationsForUpdate(ctx context.Context, tx *rebindTx, applyID int64) (map[storage.ControlOperation]bool, error) {
	rows, err := tx.QueryContext(ctx, `SELECT operation, status FROM apply_control_requests WHERE apply_id = ? FOR UPDATE`, applyID)
	if err != nil {
		return nil, fmt.Errorf("lock control requests of apply %d: %w", applyID, err)
	}
	defer utils.CloseAndLog(rows)
	pending := make(map[storage.ControlOperation]bool)
	for rows.Next() {
		var operation, status string
		if err := rows.Scan(&operation, &status); err != nil {
			return nil, fmt.Errorf("scan control request of apply %d: %w", applyID, err)
		}
		if storage.ControlRequestStatus(status) == storage.ControlRequestPending {
			pending[storage.ControlOperation(operation)] = true
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read control requests of apply %d: %w", applyID, err)
	}
	return pending, nil
}

// sweptRows selects the operation rows a bulk sweep of an apply settles. The
// predicate names its columns through the given prefix, "" or a table alias
// with its trailing dot.
type sweptRows struct {
	predicate func(prefix string) string
	args      []any
}

// pendingRows are the operations no driver has claimed yet.
var pendingRows = sweptRows{
	predicate: func(prefix string) string { return prefix + "state = ?" },
	args:      []any{state.ApplyOperation.Pending},
}

// neverStartedRows are the pending operations plus the stopped ones that never
// started, which a stop reached while they were still pending.
var neverStartedRows = sweptRows{
	predicate: func(prefix string) string {
		return "(" + prefix + "state = ? OR (" + prefix + "state = ? AND " + prefix + "started_at IS NULL))"
	},
	args: []any{state.ApplyOperation.Pending, state.ApplyOperation.Stopped},
}

// markPendingByApply moves the swept operations of an apply to newState,
// stamping completed_at when newState is terminal and not resumable.
func (s *applyOperationStore) markPendingByApply(ctx context.Context, applyID int64, newState, verb string, swept sweptRows) (int64, error) {
	assignments := []JoinedUpdateAssignment{
		{Column: "state", Expr: "?"},
		{Column: "updated_at", Expr: "NOW()"},
	}
	plainSet := "state = ?, updated_at = NOW()"
	if newState != state.ApplyOperation.Stopped {
		assignments = append(assignments, JoinedUpdateAssignment{Column: "completed_at", Expr: "NOW()"})
		plainSet += ", completed_at = NOW()"
	}
	// An operation-lease-only drive (fan-out multi-operation mode) holds no
	// parent apply lease, but it is still an authorized driver of the apply's
	// rollout and may terminalize the apply's still-pending sibling operations
	// under a pending stop or cancel. Authorize the bulk write by joining the
	// owning operation row and requiring it still carries the lease token, so a
	// displaced driver that lost its lease fails closed instead of moving
	// siblings it no longer owns. Operation lease takes precedence over the
	// parent apply lease, matching operationWriteGuardFromContext.
	if opLease, ok := storage.OperationLeaseFromContext(ctx); ok {
		if !opLease.Valid() {
			return 0, fmt.Errorf("invalid operation lease for %s of pending apply_operations of apply %d: %w", verb, applyID, storage.ErrApplyLeaseLost)
		}
		if opLease.ApplyID != applyID {
			return 0, fmt.Errorf("operation lease for apply %d does not authorize %s of pending operations of apply %d: %w", opLease.ApplyID, verb, applyID, storage.ErrApplyLeaseLost)
		}
		query := s.dialect.JoinedUpdate(
			"apply_operations", "ao", "apply_operations", "owner_op", "owner_op.apply_id = ao.apply_id",
			assignments,
			"ao.apply_id = ? AND "+swept.predicate("ao.")+" AND owner_op.id = ? AND "+s.dialect.LeaseTokenFence("apply_operations", "owner_op", "id", "lease_token"),
		)
		args := append([]any{newState, applyID}, swept.args...)
		args = append(args, opLease.OperationID, opLease.Token)
		result, err := s.db.ExecContext(ctx, query, args...)
		if err != nil {
			return 0, fmt.Errorf("%s pending apply_operations for apply %d under operation lease: %w", verb, applyID, err)
		}
		rows, err := result.RowsAffected()
		if err != nil {
			return 0, fmt.Errorf("read %s pending apply_operations rows affected for apply %d: %w", verb, applyID, err)
		}
		if rows == 0 {
			// No pending rows changed: either there were none (lease still
			// valid, a legitimate no-op) or the operation lease token no longer
			// matches (ownership lost). Distinguish so a displaced driver fails
			// closed.
			if err := ensureOperationLeaseStillOwned(ctx, s.db, opLease); err != nil {
				return 0, err
			}
		}
		return rows, nil
	}

	lease, hasLease, err := applyLeaseFromContext(ctx, applyID)
	if err != nil {
		return 0, err
	}
	if hasLease {
		query := s.dialect.JoinedUpdate(
			"apply_operations", "ao", "applies", "a", "a.id = ao.apply_id",
			assignments,
			"ao.apply_id = ? AND "+swept.predicate("ao.")+" AND "+s.dialect.LeaseTokenFence("applies", "a", "id", "lease_token"),
		)
		args := append([]any{newState, applyID}, swept.args...)
		args = append(args, lease.Token)
		result, err := s.db.ExecContext(ctx, query, args...)
		if err != nil {
			return 0, fmt.Errorf("%s pending apply_operations for apply %d: %w", verb, applyID, err)
		}
		rows, err := confirmLeaseOnZeroRows(ctx, s.db, result, lease, verb+" pending apply_operations", fmt.Sprintf("apply %d", applyID))
		if err != nil {
			return 0, err
		}
		return rows, nil
	}
	args := append([]any{newState, applyID}, swept.args...)
	result, err := s.db.ExecContext(ctx, `
		UPDATE apply_operations
		SET `+plainSet+`
		WHERE apply_id = ? AND `+swept.predicate("")+`
	`, args...)
	if err != nil {
		return 0, fmt.Errorf("%s pending apply_operations for apply %d: %w", verb, applyID, err)
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("read %s pending apply_operations rows affected for apply %d: %w", verb, applyID, err)
	}
	return rows, nil
}

// strandedParentQuiescence is how long a parent apply must have been settled
// before the reaper mirrors its outcome onto a pending operation row. Stranded
// rows keep indefinitely, so the wait costs nothing, and it keeps the reaper
// clear of an apply that only just terminalized and whose own paths — stop
// reconciliation, terminal derivation — may still be writing sibling rows.
const strandedParentQuiescence = 10 * time.Minute

// strandedReaperLockName is the advisory lock that elects one reaper per pass.
// It is instance-wide rather than per-target: the reaper scans every deployment's
// rows in one pass, so there is nothing to scope it to.
const strandedReaperLockName = "schemabot_stranded_reaper"

// strandedOperationSweep identifies the stranded-operation sweep to the shared
// election wrapper.
var strandedOperationSweep = strandedSweep{
	lockName: strandedReaperLockName,
	busy:     storage.ErrStrandedReaperBusy,
	subject:  "stranded apply_operations",
}

// strandedParentGate renders the EXISTS admitting only parents whose outcome can
// no longer change, correlated on the given apply_id column. Both a reaper
// sweep's SELECT and its guarded per-row UPDATE assert it, so the write
// re-verifies the parent it was chosen for rather than trusting a read that may
// be seconds old.
//
// Two conditions, each for its own reason:
//   - settled state: the rollout has a verdict, so a child row describing
//     future work (a pending operation, a promised task retry) is dead.
//   - quiescent for the given window: the apply's own paths — stop
//     reconciliation, terminal derivation — may still be writing child rows
//     just after it terminalized. Each reaper picks the window matching what
//     could still race it.
func strandedParentGate(d Dialect, correlation string, quiescence time.Duration) (string, []any) {
	parentStates := settledApplyStates()
	quiescentBefore := d.RelativeTime(TimestampPrecisionDefault, BeforeCurrentTime,
		LiteralIntervalAmount(uint64(quiescence.Microseconds())), IntervalMicrosecond)

	args := stringArgs(parentStates)
	return fmt.Sprintf(`EXISTS (
			SELECT 1
			FROM applies a
			WHERE a.id = %s
				AND a.state IN (%s)
				AND a.updated_at < %s
		)`, correlation, placeholders(len(parentStates)), quiescentBefore), args
}

// unleasedOperationGate renders the NOT EXISTS admitting only task rows whose
// operation no driver currently holds.
//
// This is what separates a reaper from a driver by the same mechanism drivers
// are separated from each other, rather than by a timing argument. A driver
// takes an operation lease to work an operation and heartbeats it for as long as
// it lives, and the claim path treats a lease whose heartbeat is older than
// storage.ApplyLeaseStaleAfter as re-claimable. Reading the lease the same way
// means a reaper writes a row only where a driver would be allowed to take it.
//
// What that buys is a window, not an impossibility. The gate is a plain
// NOT EXISTS with no row lock, and the claim path locks apply_operations rather
// than tasks, so a driver claiming just after the reaper's UPDATE commits is not
// excluded by anything here. The residual race is the width of one autocommit
// statement; without the gate it was the width of the whole scan-to-write gap,
// which is seconds. Both sweeps assert the gate in the guarded write as well as
// the scan so that gap is not what the write rests on.
//
// It reads the lease slightly more strictly than the claim path does, in both
// directions that matter. It requires an owner, which the claim path's steal arm
// does not test, so an operation the operation reaper released with a fresh
// stamp is correctly unowned rather than mistaken for held. It omits the
// occupying-state filter that freshLeaseCountSQL carries, so a heartbeated lease
// holds the row whatever state its operation is in. Both departures make the
// reaper more reluctant to write than a driver is to claim, which is the safe
// direction when the write is a terminal verdict.
//
// It matters most under fan-out, where a live sibling drive holds only an
// operation lease: the parent apply can be settled and quiet while that drive
// works, so no gate on the parent sees it, and the lease is the only signal
// that does not depend on the drive having recently mirrored the row.
//
// A task with no operation is admitted. Nothing holds a lease over it, so there
// is nothing here to exclude it by, and it is left to the caller's other gates.
func unleasedOperationGate(d Dialect) string {
	freshLeaseAfter := d.RelativeTime(TimestampPrecisionDefault, BeforeCurrentTime,
		LiteralIntervalAmount(uint64(storage.ApplyLeaseStaleAfter.Microseconds())), IntervalMicrosecond)

	return fmt.Sprintf(`NOT EXISTS (
			SELECT 1
			FROM apply_operations lease_holder
			WHERE lease_holder.id = tasks.apply_operation_id
				AND lease_holder.lease_owner <> ''
				AND lease_holder.updated_at >= %s
		)`, freshLeaseAfter)
}

// undrivenApplyGate renders the NOT EXISTS admitting only applies with no fresh
// operation lease. It is the apply-granular counterpart of
// unleasedOperationGate: that gate excludes one task row by its own operation's
// lease, this one excludes a whole apply by any operation under it.
//
// Whole-apply is the granularity a writer needs when it settles an apply and its
// rows together. Skipping the rows a live drive holds while writing the apply's
// own verdict would settle the parent over children the writer just declined to
// touch, so the two have to be decided as one, and the decision has to be made
// where the parent is selected.
//
// It reads the lease and nothing else, because state does not tell the two
// meanings of a lease apart. A redispatched single-operation row keeps its
// failed_retryable state for the whole drive — the claim rotates the lease and
// leaves the state alone — so any state filter that admits failed_retryable
// admits an apply a driver is part-way through retrying, which is the one case a
// whole-apply write must not land under. Filtering it out instead would exclude the retry but not
// the drive.
//
// Reading the lease alone only terminalizes because a drive clears its lease as
// it ends. A leftover lease is indistinguishable from a live one for a full
// staleness window, and a single-deployment apply that has just spent its last
// attempt would be in that window every time, so without the handback this gate
// would defer the ordinary shape of the work it exists to settle.
//
// The gate is a candidate filter, not the decision. An unlocked NOT EXISTS is a
// read a claim can win the moment after it is evaluated, so a writer relying on
// this repeats it under lockUndrivenApplies, holding every operation row of the
// apply.
//
// An apply with no operations is admitted. Nothing holds a lease over it, so
// there is nothing here to exclude it by.
func undrivenApplyGate(d Dialect) string {
	return undrivenApplyGateBoundedTo(d, "")
}

// undrivenApplyGateCorrelatedOn is undrivenApplyGate for a query whose FROM
// clause is a child table rather than applies, correlated on the child's
// apply_id column. It admits the same applies undrivenApplyGate does; only the
// column the lease lookup is keyed on differs.
func undrivenApplyGateCorrelatedOn(d Dialect, correlation string) string {
	return undrivenGate(d, correlation, "")
}

// undrivenApplyGateBoundedTo is undrivenApplyGate restricted to a known set of
// candidate applies, given as the placeholder list of a caller's IN clause. An
// empty list leaves the lease lookup correlated only.
//
// The bound is redundant with the correlation on applies.id and cannot change
// which applies the gate admits. It exists for the planner: correlated alone, a
// caller that gates a whole batch in one statement gives the optimizer no
// restriction on the inner side, and it reads every operation row once and joins.
// That cost grows with the table rather than with the batch, and the expiry
// transaction pays it while holding blocking parent locks that attaching an
// operation waits on. Repeating the bound inside keeps the lease lookup an index
// probe over the candidates.
func undrivenApplyGateBoundedTo(d Dialect, applyIDList string) string {
	return undrivenGate(d, "applies.id", applyIDList)
}

// undrivenGate renders the fresh-lease NOT EXISTS behind the undriven-apply
// gates, keyed on the given apply id expression and optionally bounded to a
// placeholder list of candidate applies.
func undrivenGate(d Dialect, correlation string, applyIDList string) string {
	freshLeaseAfter := d.RelativeTime(TimestampPrecisionDefault, BeforeCurrentTime,
		LiteralIntervalAmount(uint64(storage.ApplyLeaseStaleAfter.Microseconds())), IntervalMicrosecond)
	bound := ""
	if applyIDList != "" {
		bound = fmt.Sprintf("\n\t\t\t\tAND lease_holder.apply_id IN (%s)", applyIDList)
	}
	return fmt.Sprintf(`NOT EXISTS (
			SELECT 1
			FROM apply_operations lease_holder
			WHERE lease_holder.apply_id = %s%s
				AND lease_holder.lease_owner <> ''
				AND lease_holder.updated_at >= %s
		)`, correlation, bound, freshLeaseAfter)
}

// ReapStranded elects one reaper per pass and reaps under the lock. See
// storage.ApplyOperationStore for the contract.
func (s *applyOperationStore) ReapStranded(ctx context.Context, limit int) ([]*storage.ReapedOperation, error) {
	return reapUnderElection(ctx, s.db, s.locker, strandedOperationSweep,
		func(ctx context.Context) ([]*storage.ReapedOperation, error) {
			return s.reapStranded(ctx, limit)
		})
}

// reapStranded mirrors settled parents' outcomes onto their pending, unleased
// operation rows, without electing a reaper. ReapStranded is the entry point that
// holds the lock; this is separate so the reaping itself can be exercised on its
// own.
//
// Each row is settled by its own committed write, so a mid-pass failure returns
// the settlements that already landed alongside the error: they are durable
// whatever the caller does next, and dropping them would leave real state
// changes with no log line and no count behind them.
func (s *applyOperationStore) reapStranded(ctx context.Context, limit int) ([]*storage.ReapedOperation, error) {
	if limit <= 0 {
		return nil, fmt.Errorf("reap stranded apply_operations: limit must be positive, got %d", limit)
	}

	parentGate, parentGateArgs := strandedParentGate(s.dialect, "apply_operations.apply_id", strandedParentQuiescence)

	selectArgs := []any{state.ApplyOperation.Pending}
	selectArgs = append(selectArgs, parentGateArgs...)
	selectArgs = append(selectArgs, limit)
	rows, err := s.db.QueryContext(ctx, fmt.Sprintf(`
		SELECT %s
		FROM apply_operations
		WHERE state = ?
			AND (lease_owner IS NULL OR lease_owner = '')
			AND %s
		ORDER BY created_at, id
		LIMIT ?
	`, applyOperationColumns, parentGate), selectArgs...)
	if err != nil {
		return nil, fmt.Errorf("query stranded apply_operations: %w", err)
	}
	stranded, err := scanApplyOperations(rows)
	utils.CloseAndLog(rows)
	if err != nil {
		return nil, fmt.Errorf("scan stranded apply_operations: %w", err)
	}
	if len(stranded) == 0 {
		return nil, nil
	}

	applyIDs := make([]int64, 0, len(stranded))
	for _, op := range stranded {
		applyIDs = append(applyIDs, op.ApplyID)
	}
	parents, err := loadSettledParents(ctx, s.db, applyIDs, "stranded apply_operations")
	if err != nil {
		return nil, err
	}

	reaped := make([]*storage.ReapedOperation, 0, len(stranded))
	for _, op := range stranded {
		parent, ok := parents[op.ApplyID]
		if !ok {
			// The scan selects only rows whose settled parent exists, so the
			// parent was removed between the scan and the parent read. SchemaBot
			// never deletes an apply, so this was a delete from outside SchemaBot.
			// There is no apply to settle against, so the row stays as it is.
			slog.WarnContext(ctx, "parent apply disappeared between the stranded apply_operation scan and the parent read; the operation is left unchanged",
				op.LogAttrs()...)
			continue
		}
		settled, err := s.reapStrandedOperation(ctx, op, parent)
		if err != nil {
			return reaped, err
		}
		if !settled {
			// The row left pending (or was claimed) between the read and the
			// guarded write, so it is live again and belongs to whoever moved it.
			slog.DebugContext(ctx, "stranded apply_operation changed before it could be reaped; skipping",
				op.LogAttrs()...)
			continue
		}
		reaped = append(reaped, &storage.ReapedOperation{Operation: op, Parent: parent})
	}
	return reaped, nil
}

// loadSettledParents returns the settled parent applies of the rows a reaper
// sweep selected, keyed by apply id. subject names the reaped row kind for
// error context.
func loadSettledParents(ctx context.Context, db *rebindDB, applyIDs []int64, subject string) (map[int64]*storage.Apply, error) {
	args := make([]any, 0, len(applyIDs))
	seen := make(map[int64]bool, len(applyIDs))
	for _, applyID := range applyIDs {
		if seen[applyID] {
			continue
		}
		seen[applyID] = true
		args = append(args, applyID)
	}

	rows, err := db.QueryContext(ctx, `
		SELECT `+applyColumns+`
		FROM applies
		WHERE id IN (`+placeholders(len(args))+`)
	`, args...)
	if err != nil {
		return nil, fmt.Errorf("query settled parents of %d %s: %w", len(applyIDs), subject, err)
	}
	applies, err := scanApplies(rows)
	utils.CloseAndLog(rows)
	if err != nil {
		return nil, fmt.Errorf("scan settled parents of %d %s: %w", len(applyIDs), subject, err)
	}

	parents := make(map[int64]*storage.Apply, len(applies))
	for _, apply := range applies {
		parents[apply.ID] = apply
	}
	return parents, nil
}

// reapStrandedOperation writes one operation row from its settled parent,
// reporting whether the guarded write landed. The row keeps the same field
// stamping the claim-path settle uses: every settled parent state is
// non-resumable, so completed_at is stamped, and error_message is mirrored only
// for a failed parent — the state that owns an explanation.
//
// The write re-asserts the parent gate rather than trusting the sweep's read:
// the guarded UPDATE re-verifies the parent it was chosen for, so a write never
// lands on the strength of a read that may be seconds old.
func (s *applyOperationStore) reapStrandedOperation(ctx context.Context, op *storage.ApplyOperation, parent *storage.Apply) (bool, error) {
	setClause := "state = ?, completed_at = COALESCE(completed_at, NOW())"
	args := []any{parent.State}
	if state.IsState(parent.State, state.Apply.Failed) {
		setClause = "state = ?, error_message = ?, completed_at = COALESCE(completed_at, NOW())"
		args = []any{parent.State, nullString(storedMessage(ctx, "apply_operations.error_message", parent.ErrorMessage, op.LogAttrs))}
	}
	parentGate, parentGateArgs := strandedParentGate(s.dialect, "apply_operations.apply_id", strandedParentQuiescence)
	args = append(args, op.ID, state.ApplyOperation.Pending)
	args = append(args, parentGateArgs...)

	result, err := s.db.ExecContext(ctx, `
		UPDATE apply_operations
		SET `+setClause+`, updated_at = NOW()
		WHERE id = ? AND state = ? AND (lease_owner IS NULL OR lease_owner = '')
			AND `+parentGate+`
	`, args...)
	if err != nil {
		return false, fmt.Errorf("reap stranded apply_operation %d (deployment %q) from %s parent apply: %w",
			op.ID, op.Deployment, parent.State, err)
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("read reaped rows for stranded apply_operation %d (deployment %q): %w",
			op.ID, op.Deployment, err)
	}
	if changed == 0 {
		return false, nil
	}

	// Mirror the write onto the returned row so a caller reporting the
	// settlement reads what is now stored, not the pre-write values.
	now := time.Now()
	op.State = parent.State
	op.UpdatedAt = now
	if op.CompletedAt == nil {
		op.CompletedAt = &now
	}
	if state.IsState(parent.State, state.Apply.Failed) {
		op.ErrorMessage = parent.ErrorMessage
	}
	return true, nil
}

// scanApplyOperation scans a single apply_operations row, returning nil if not found.
func scanApplyOperation(row *sql.Row) (*storage.ApplyOperation, error) {
	ad, err := scanApplyOperationInto(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return ad, err
}

// scanApplyOperations scans multiple apply_operations rows.
func scanApplyOperations(rows *sql.Rows) ([]*storage.ApplyOperation, error) {
	var out []*storage.ApplyOperation
	for rows.Next() {
		ad, err := scanApplyOperationInto(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, ad)
	}
	return out, rows.Err()
}

// scanApplyOperationInto scans apply_operations data from any scanner.
func scanApplyOperationInto(s scanner) (*storage.ApplyOperation, error) {
	var ad storage.ApplyOperation
	var errMsg sql.NullString
	var externalID sql.NullString
	var externalOperationID sql.NullString
	var engineResumeContext, engineResumeMetadata, progressMetadata sql.NullString
	var startedAt, completedAt, leaseAcquiredAt sql.NullTime
	var planID, endedByOperationID sql.NullInt64

	if err := s.Scan(
		&ad.ID, &ad.ApplyID, &planID, &ad.Deployment, &ad.OperationKey, &ad.OperationKind, &ad.Target, &externalID, &externalOperationID, &ad.State, &errMsg,
		&ad.CutoverPolicy, &ad.OnFailure, &ad.Attempt, &ad.AlreadyConverged, &ad.RolloutStep, &endedByOperationID, &startedAt, &completedAt, &ad.LeaseOwner, &ad.LeaseToken, &leaseAcquiredAt,
		&engineResumeContext, &engineResumeMetadata, &progressMetadata, &ad.CreatedAt, &ad.UpdatedAt, &ad.Placement,
	); err != nil {
		return nil, err
	}

	if planID.Valid {
		ad.PlanID = planID.Int64
	}
	if endedByOperationID.Valid {
		ad.EndedByOperationID = endedByOperationID.Int64
	}
	if errMsg.Valid {
		ad.ErrorMessage = errMsg.String
	}
	if externalID.Valid {
		ad.ExternalID = externalID.String
	}
	if externalOperationID.Valid {
		ad.ExternalOperationID = externalOperationID.String
	}
	if startedAt.Valid {
		t := startedAt.Time
		ad.StartedAt = &t
	}
	if completedAt.Valid {
		t := completedAt.Time
		ad.CompletedAt = &t
	}
	if leaseAcquiredAt.Valid {
		t := leaseAcquiredAt.Time
		ad.LeaseAcquiredAt = &t
	}
	if engineResumeContext.Valid {
		ad.EngineResumeContext = engineResumeContext.String
	}
	if engineResumeMetadata.Valid {
		ad.EngineResumeMetadata = engineResumeMetadata.String
	}
	if progressMetadata.Valid {
		ad.ProgressMetadata = progressMetadata.String
	}
	return &ad, nil
}

// CountInProgress counts the operations operationInProgressPredicate
// matches, across every apply.
func (s *applyOperationStore) CountInProgress(ctx context.Context) (int, error) {
	inProgress, args := operationInProgressPredicate(s.dialect, "op")
	var count int
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM apply_operations op WHERE `+inProgress, args...).Scan(&count); err != nil {
		return 0, fmt.Errorf("count in-progress apply operations: %w", err)
	}
	return count, nil
}
