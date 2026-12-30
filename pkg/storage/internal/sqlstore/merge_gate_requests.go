// merge_gate_requests.go implements MergeGateRequestStore for the durable
// merge gate fan-out.
package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/block/spirit/pkg/utils"

	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

const mergeGateColumns = `id, apply_id, apply_identifier, environment, database_type, database_name,
	provider, repository, change_key, requested_by, state, attempts,
	lease_owner, lease_token, lease_expires_at, retry_after, last_error,
	completed_at, created_at, updated_at`

type mergeGateRequestStore struct {
	db         *rebindDB
	dialect    Dialect
	identity   identityInserter
	classifier ErrorClassifier
}

// canonicalizeMergeGateRequest folds the request's identity keys in place.
// The target triple is what the fan-out and the sibling coalescing look rows
// up by, so an unfolded spelling on a byte-comparing dialect would hide a
// recorded request from every one of those lookups.
func canonicalizeMergeGateRequest(req *storage.MergeGateRequest) {
	if req == nil {
		return
	}
	req.Environment = storage.CanonicalKey(req.Environment)
	req.DatabaseType = storage.CanonicalKey(req.DatabaseType)
	req.DatabaseName = storage.CanonicalKey(req.DatabaseName)
	req.Repository = storage.CanonicalKey(req.Repository)
}

func (s *mergeGateRequestStore) Record(ctx context.Context, req *storage.MergeGateRequest) (bool, error) {
	canonicalizeMergeGateRequest(req)
	if req.ApplyID == 0 {
		return false, fmt.Errorf("merge gate request requires the originating apply row id")
	}
	if req.ApplyIdentifier == "" {
		return false, fmt.Errorf("merge gate request for apply row %d requires the apply identifier", req.ApplyID)
	}
	if req.Environment == "" || req.DatabaseType == "" || req.DatabaseName == "" {
		return false, fmt.Errorf("merge gate request for apply %s requires environment, database type, and database name", req.ApplyIdentifier)
	}

	provider := req.Provider
	if provider == "" {
		provider = storage.ProviderGitHub
	}

	id, err := s.identity.InsertID(ctx, s.db, `
		INSERT INTO merge_gate_requests (
			apply_id, apply_identifier, environment, database_type, database_name,
			provider, repository, change_key, requested_by, state
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, req.ApplyID, req.ApplyIdentifier, req.Environment, req.DatabaseType, req.DatabaseName,
		provider, req.Repository, req.ChangeKey, req.RequestedBy, storage.MergeGatePending)
	if err != nil {
		// The unique key on apply_id is the idempotency guard: the drive tail
		// and the backfill sweep may both record the same apply, and a request
		// already in any state means the fan-out is recorded or done.
		if s.classifier.IsDuplicateKey(err) {
			return false, nil
		}
		return false, fmt.Errorf("record merge gate request for apply %s (%s/%s in %s): %w",
			req.ApplyIdentifier, req.DatabaseType, req.DatabaseName, req.Environment, err)
	}
	req.ID = id
	req.Provider = provider
	req.State = storage.MergeGatePending
	return true, nil
}

func (s *mergeGateRequestStore) GetByApplyID(ctx context.Context, applyID int64) (*storage.MergeGateRequest, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT `+mergeGateColumns+`
		FROM merge_gate_requests
		WHERE apply_id = ?
	`, applyID)
	req, err := scanMergeGateRequest(row)
	if err != nil {
		return nil, fmt.Errorf("get merge gate request for apply row %d: %w", applyID, err)
	}
	return req, nil
}

// mergeGateClaimablePredicate matches exactly the rows a processor would
// claim: a pending row, a retryable row whose retry window has elapsed and is
// under the attempt cap, or a processing row whose lease has expired and is
// under the attempt cap. Bind its placeholders with mergeGateClaimableArgs.
func (s *mergeGateRequestStore) mergeGateClaimablePredicate() string {
	return `(
			state = ?
			OR (state = ? AND retry_after IS NOT NULL AND retry_after <= ` + s.dialect.CurrentTimestamp(TimestampPrecisionDefault) + ` AND attempts < ?)
			OR (state = ? AND lease_expires_at <= ` + s.dialect.CurrentTimestamp(TimestampPrecisionMicrosecond) + ` AND attempts < ?)
		)`
}

// mergeGateClaimableArgs returns the placeholder bindings for
// mergeGateClaimablePredicate, in order.
func mergeGateClaimableArgs() []any {
	return []any{
		storage.MergeGatePending,
		storage.MergeGateFailed, storage.MaxMergeGateAttempts,
		storage.MergeGateProcessing, storage.MaxMergeGateAttempts,
	}
}

// claimNextQuery selects the id of the oldest claimable request and locks it,
// skipping rows a peer's claim holds. Bind it with mergeGateClaimableArgs.
//
// The ORDER BY must walk the index on (created_at, id) rather than sort. The
// claimable predicate ORs across states, so no state-prefixed index serves the
// ordering. On InnoDB a sort runs under FOR UPDATE and locks every claimable
// row before LIMIT 1 applies, so a peer's concurrent claim skips them all and
// finds nothing: merge gate work runs one request at a time across the fleet.
// The index alone does not fix that, because MySQL's planner still prefers a
// table scan or the claimable index plus a sort, so the MySQL query also hints
// the ordering index. The hint is ignored, not an error, on a database that
// lacks the index, which then falls back to the sort. PostgreSQL locks rows
// only after the sort, so it locks one row either way; there the index spares
// the sort itself.
//
// The walk starts at the oldest row and evaluates the predicate per row, so a
// claim reads past every finished request before the first claimable one. A
// driver claims only when it is woken or its poll timer fires, so that walk is
// cheaper than a fleet that drives one request at a time.
func (s *mergeGateRequestStore) claimNextQuery() string {
	return `
		SELECT` + s.dialect.OrderIndexHint("merge_gate_requests", "idx_merge_gate_created_id") + ` id
		FROM merge_gate_requests
		WHERE ` + s.mergeGateClaimablePredicate() + `
		ORDER BY created_at, id
		LIMIT 1
		FOR UPDATE SKIP LOCKED
	`
}

func (s *mergeGateRequestStore) ClaimNext(ctx context.Context, owner string, leaseDuration time.Duration) (*storage.MergeGateRequest, error) {
	if owner == "" {
		return nil, fmt.Errorf("merge gate claim owner is required")
	}
	if leaseDuration <= 0 {
		return nil, fmt.Errorf("merge gate lease duration must be positive")
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, fmt.Errorf("begin claim merge gate request transaction: %w", err)
	}
	defer rollbackTx(ctx, tx, "claim merge gate request")

	var id int64
	err = tx.QueryRowContext(ctx, s.claimNextQuery(), mergeGateClaimableArgs()...).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("query next claimable merge gate request: %w", err)
	}

	row := tx.QueryRowContext(ctx, `
		SELECT `+mergeGateColumns+`
		FROM merge_gate_requests
		WHERE id = ?
	`, id)
	req, err := scanMergeGateRequestInto(row)
	if err != nil {
		return nil, fmt.Errorf("load claimed merge gate request %d: %w", id, err)
	}

	// The highest id visible now bounds which siblings this claim may
	// coalesce. Ids are allocated at insert and a request is inserted only
	// after its apply completed, so every request at or below this id belongs
	// to an apply that finished before the claim, and therefore before the
	// fan-out that follows it.
	var coalesceThroughID int64
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(id), 0) FROM merge_gate_requests`).Scan(&coalesceThroughID); err != nil {
		return nil, fmt.Errorf("read coalesce cutoff for merge gate request %d: %w", req.ID, err)
	}

	leaseToken := uuid.NewString()
	now := time.Now()
	leaseExpiresAt := now.Add(leaseDuration)
	_, err = tx.ExecContext(ctx, `
		UPDATE merge_gate_requests
		SET state = ?, attempts = attempts + 1, lease_owner = ?, lease_token = ?,
			lease_expires_at = `+s.dialect.RelativeTime(TimestampPrecisionMicrosecond, AfterCurrentTime, ParameterIntervalAmount(), IntervalMicrosecond)+`,
			retry_after = NULL, updated_at = NOW()
		WHERE id = ?
	`, storage.MergeGateProcessing, owner, leaseToken, leaseDuration.Microseconds(), req.ID)
	if err != nil {
		return nil, fmt.Errorf("claim merge gate request %d: %w", req.ID, err)
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit claim merge gate request %d: %w", req.ID, err)
	}

	// Reflect the committed claim on the scanned row instead of reloading it.
	// The row was held under FOR UPDATE for the whole transaction, so no other
	// writer could have changed it. lease_expires_at is the application-clock
	// estimate of the database's NOW(6)+leaseDuration.
	req.State = storage.MergeGateProcessing
	req.Attempts++
	req.LeaseOwner = owner
	req.LeaseToken = leaseToken
	req.LeaseExpiresAt = &leaseExpiresAt
	req.RetryAfter = nil
	req.UpdatedAt = now
	req.CoalesceThroughID = coalesceThroughID

	return req, nil
}

func (s *mergeGateRequestStore) PendingForTarget(ctx context.Context, claimed *storage.MergeGateRequest) ([]*storage.MergeGateRequest, error) {
	if claimed == nil {
		return nil, fmt.Errorf("pending merge gate requests: claimed request is required")
	}
	if claimed.CoalesceThroughID <= 0 {
		return nil, fmt.Errorf("pending merge gate requests for request %d: no coalesce cutoff, because the request did not come from ClaimNext", claimed.ID)
	}
	environment := storage.CanonicalKey(claimed.Environment)
	databaseType := storage.CanonicalKey(claimed.DatabaseType)
	databaseName := storage.CanonicalKey(claimed.DatabaseName)
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+mergeGateColumns+`
		FROM merge_gate_requests
		WHERE environment = ? AND database_type = ? AND database_name = ?
		  AND state = ? AND id != ? AND id <= ?
		ORDER BY created_at, id
	`, environment, databaseType, databaseName, storage.MergeGatePending, claimed.ID, claimed.CoalesceThroughID)
	if err != nil {
		return nil, fmt.Errorf("query pending merge gate requests for %s/%s in %s: %w",
			databaseType, databaseName, environment, err)
	}
	defer utils.CloseAndLog(rows)

	reqs, err := scanRows(rows, scanMergeGateRequestInto)
	if err != nil {
		return nil, fmt.Errorf("read pending merge gate requests for %s/%s in %s: %w",
			databaseType, databaseName, environment, err)
	}
	return reqs, nil
}

// Heartbeat extends the lease on a claimed request. Returns
// ErrMergeGateLeaseLost when the lease token is stale, and when the request is
// no longer processing: a terminal write retains the lease token so its own
// retry stays idempotent, so a token match alone is not evidence the drive is
// still live. A successful heartbeat means this driver still owns an
// in-flight request, which is the only thing its caller can act on.
func (s *mergeGateRequestStore) Heartbeat(ctx context.Context, id int64, leaseToken string, leaseDuration time.Duration) error {
	if leaseToken == "" {
		return fmt.Errorf("merge gate lease token is required")
	}
	if leaseDuration <= 0 {
		return fmt.Errorf("merge gate lease duration must be positive")
	}
	result, err := s.db.ExecContext(ctx, `
		UPDATE merge_gate_requests
		SET lease_expires_at = `+s.dialect.RelativeTime(TimestampPrecisionMicrosecond, AfterCurrentTime, ParameterIntervalAmount(), IntervalMicrosecond)+`, updated_at = NOW()
		WHERE id = ? AND lease_token = ? AND state = ?
	`, leaseDuration.Microseconds(), id, leaseToken, storage.MergeGateProcessing)
	if err != nil {
		return fmt.Errorf("heartbeat merge gate request %d: %w", id, err)
	}
	return s.mergeGateActiveLeaseResult(ctx, result, id, leaseToken, "heartbeat")
}

// Release hands a claimed request back to the queue without consuming the
// attempt it was claimed under. A driver that is shutting down, or that lost
// the target before doing any work, releases rather than failing: the request
// is not the thing that went wrong, and burning its attempt budget on a
// process lifecycle event is how a fan-out that would have succeeded reaches
// the attempt cap and stops being claimed at all.
func (s *mergeGateRequestStore) Release(ctx context.Context, id int64, leaseToken string) error {
	if leaseToken == "" {
		return fmt.Errorf("merge gate lease token is required")
	}
	result, err := s.db.ExecContext(ctx, `
		UPDATE merge_gate_requests
		SET state = ?, attempts = GREATEST(attempts - 1, 0),
			lease_owner = NULL, lease_token = NULL, lease_expires_at = NULL,
			retry_after = NULL, updated_at = NOW()
		WHERE id = ? AND lease_token = ? AND state = ?
	`, storage.MergeGatePending, id, leaseToken, storage.MergeGateProcessing)
	if err != nil {
		return fmt.Errorf("release merge gate request %d: %w", id, err)
	}
	return s.mergeGateActiveLeaseResult(ctx, result, id, leaseToken, "release")
}

// MarkCompleted marks a claimed request terminal-successful.
//
// Idempotent: the lease token is retained (not cleared) and completed_at is
// COALESCE-preserved, so a retry after a committed-but-unacknowledged first
// attempt still matches the row and is a no-op, rather than misreporting the
// completion as a lost lease. A genuine reclaim rotates the token, so a write
// with a stale token still returns ErrMergeGateLeaseLost.
func (s *mergeGateRequestStore) MarkCompleted(ctx context.Context, id int64, leaseToken string) error {
	result, err := s.db.ExecContext(ctx, `
		UPDATE merge_gate_requests
		SET state = ?, completed_at = COALESCE(completed_at, NOW()), updated_at = NOW()
		WHERE id = ? AND lease_token = ?
	`, storage.MergeGateCompleted, id, leaseToken)
	if err != nil {
		return fmt.Errorf("mark merge gate request %d completed: %w", id, err)
	}
	return s.mergeGateLeaseResult(ctx, result, id, leaseToken)
}

func (s *mergeGateRequestStore) CompletePendingCoalesced(ctx context.Context, id int64) (bool, error) {
	result, err := s.db.ExecContext(ctx, `
		UPDATE merge_gate_requests
		SET state = ?, completed_at = COALESCE(completed_at, NOW()), updated_at = NOW()
		WHERE id = ? AND state = ?
	`, storage.MergeGateCompleted, id, storage.MergeGatePending)
	if err != nil {
		return false, fmt.Errorf("complete coalesced merge gate request %d: %w", id, err)
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("read coalesced merge gate request %d rows affected: %w", id, err)
	}
	return rows > 0, nil
}

// MarkFailed marks a claimed request failed. A non-nil retryAfter keeps it
// retryable after that time; nil makes the failure terminal. Idempotent for
// the same lease token, on the same rationale as MarkCompleted.
//
// A retryable failure at the attempt cap is recorded terminally instead. The
// claim predicate only takes a failed row while it is under the cap, so a
// capped row left retryable is one no processor will ever claim again and no
// sweep will ever resolve: it would sit failed with a retry time that never
// arrives, indistinguishable from work still queued.
func (s *mergeGateRequestStore) MarkFailed(ctx context.Context, id int64, leaseToken string, errMsg string, retryAfter *time.Time) error {
	if retryAfter != nil {
		result, err := s.db.ExecContext(ctx, `
			UPDATE merge_gate_requests
			SET state = ?, last_error = ?, retry_after = ?, updated_at = NOW()
			WHERE id = ? AND lease_token = ? AND attempts < ?
		`, storage.MergeGateFailed, nullString(errMsg), *retryAfter, id, leaseToken, storage.MaxMergeGateAttempts)
		if err != nil {
			return fmt.Errorf("mark merge gate request %d failed retryable: %w", id, err)
		}
		rows, err := result.RowsAffected()
		if err != nil {
			return fmt.Errorf("read merge gate request %d retryable failure rows affected: %w", id, err)
		}
		if rows > 0 {
			return nil
		}

		// Zero rows carries three different meanings, and only one of them
		// means this request should be failed terminally. Read the row to tell
		// them apart: under changed-rows semantics a retry that rewrites the
		// failure it already recorded also reports zero, and terminalizing
		// that row would end a fan-out that is still owed its remaining
		// attempts.
		var attempts int
		var currentToken sql.NullString
		err = s.db.QueryRowContext(ctx, `SELECT attempts, lease_token FROM merge_gate_requests WHERE id = ?`, id).Scan(&attempts, &currentToken)
		if errors.Is(err, sql.ErrNoRows) {
			return storage.ErrMergeGateNotFound
		}
		if err != nil {
			return fmt.Errorf("verify merge gate request %d attempts after retryable failure: %w", id, err)
		}
		if !currentToken.Valid || currentToken.String != leaseToken {
			return storage.ErrMergeGateLeaseLost
		}
		if attempts < storage.MaxMergeGateAttempts {
			return nil
		}
	}

	result, err := s.db.ExecContext(ctx, `
		UPDATE merge_gate_requests
		SET state = ?, last_error = ?, retry_after = NULL,
			completed_at = COALESCE(completed_at, NOW()),
			updated_at = NOW()
		WHERE id = ? AND lease_token = ?
	`, storage.MergeGateFailed, nullString(errMsg), id, leaseToken)
	if err != nil {
		return fmt.Errorf("mark merge gate request %d failed: %w", id, err)
	}
	return s.mergeGateLeaseResult(ctx, result, id, leaseToken)
}

func (s *mergeGateRequestStore) FindCompletedAppliesMissingRequest(ctx context.Context, lookback time.Duration, floor time.Time, limit int) ([]*storage.Apply, error) {
	if lookback <= 0 {
		return nil, fmt.Errorf("merge gate sweep lookback must be positive")
	}
	if limit <= 0 {
		return nil, fmt.Errorf("merge gate sweep batch size must be positive, got %d", limit)
	}
	if floor.IsZero() {
		return nil, fmt.Errorf("merge gate sweep floor must be set")
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+applyColumnsForApplyAlias+`
		FROM applies a
		LEFT JOIN merge_gate_requests r ON r.apply_id = a.id
		WHERE a.state = ?
		  AND a.completed_at > `+s.dialect.RelativeTime(TimestampPrecisionDefault, BeforeCurrentTime, ParameterIntervalAmount(), IntervalSecond)+`
		  AND a.completed_at >= ?
		  AND r.id IS NULL
		ORDER BY a.completed_at, a.id
		LIMIT ?
	`, state.Apply.Completed, int64(lookback.Seconds()), floor, limit)
	if err != nil {
		return nil, fmt.Errorf("query completed applies missing merge gate requests: %w", err)
	}
	defer utils.CloseAndLog(rows)

	applies, err := scanRows(rows, scanApplyInto)
	if err != nil {
		return nil, fmt.Errorf("read completed applies missing merge gate requests: %w", err)
	}
	return applies, nil
}

// stuckProcessingPredicate matches a request whose driver stopped on its final
// attempt: still processing, lease expired, attempts at the cap. ClaimNext
// stops reclaiming at the cap, so nothing else ever moves such a row.
const stuckProcessingPredicate = `state = ? AND lease_expires_at <= %s AND attempts >= ?`

func (s *mergeGateRequestStore) stuckProcessingWhere() string {
	return fmt.Sprintf(stuckProcessingPredicate, s.dialect.CurrentTimestamp(TimestampPrecisionMicrosecond))
}

func (s *mergeGateRequestStore) ListStuckProcessing(ctx context.Context) ([]*storage.MergeGateRequest, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+mergeGateColumns+`
		FROM merge_gate_requests
		WHERE `+s.stuckProcessingWhere()+`
		ORDER BY id
	`, storage.MergeGateProcessing, storage.MaxMergeGateAttempts)
	if err != nil {
		return nil, fmt.Errorf("query stuck processing merge gate requests: %w", err)
	}
	defer utils.CloseAndLog(rows)

	reqs, err := scanRows(rows, scanMergeGateRequestInto)
	if err != nil {
		return nil, fmt.Errorf("read stuck processing merge gate requests: %w", err)
	}
	return reqs, nil
}

func (s *mergeGateRequestStore) TerminateStuck(ctx context.Context, id int64, reason string) (bool, error) {
	result, err := s.db.ExecContext(ctx, `
		UPDATE merge_gate_requests
		SET state = ?, last_error = ?, completed_at = COALESCE(completed_at, NOW()),
			lease_owner = NULL, lease_token = NULL, lease_expires_at = NULL,
			retry_after = NULL, updated_at = NOW()
		WHERE id = ? AND `+s.stuckProcessingWhere()+`
	`, storage.MergeGateFailed, nullString(reason), id,
		storage.MergeGateProcessing, storage.MaxMergeGateAttempts)
	if err != nil {
		return false, fmt.Errorf("terminate stuck processing merge gate request %d: %w", id, err)
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("read terminate stuck processing merge gate request %d rows affected: %w", id, err)
	}
	return rows > 0, nil
}

func (s *mergeGateRequestStore) mergeGateLeaseResult(ctx context.Context, result sql.Result, id int64, leaseToken string) error {
	rows, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("read merge gate request %d lease write rows affected: %w", id, err)
	}
	if rows > 0 {
		return nil
	}
	var currentToken sql.NullString
	err = s.db.QueryRowContext(ctx, `SELECT lease_token FROM merge_gate_requests WHERE id = ?`, id).Scan(&currentToken)
	if errors.Is(err, sql.ErrNoRows) {
		return storage.ErrMergeGateNotFound
	}
	if err != nil {
		return fmt.Errorf("verify merge gate request %d lease token: %w", id, err)
	}
	if currentToken.Valid && currentToken.String == leaseToken {
		return nil
	}
	return storage.ErrMergeGateLeaseLost
}

// mergeGateActiveLeaseResult resolves a write that requires the request to
// still be processing under this driver's lease. Unlike mergeGateLeaseResult
// it does not treat a retained token as success: a terminal write keeps the
// token, so only a row still in the processing state proves the drive is live.
func (s *mergeGateRequestStore) mergeGateActiveLeaseResult(ctx context.Context, result sql.Result, id int64, leaseToken, operation string) error {
	rows, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("read merge gate request %d %s rows affected: %w", id, operation, err)
	}
	if rows > 0 {
		return nil
	}
	var currentToken sql.NullString
	var currentState string
	err = s.db.QueryRowContext(ctx, `SELECT lease_token, state FROM merge_gate_requests WHERE id = ?`, id).Scan(&currentToken, &currentState)
	if errors.Is(err, sql.ErrNoRows) {
		return storage.ErrMergeGateNotFound
	}
	if err != nil {
		return fmt.Errorf("verify merge gate request %d lease for %s: %w", id, operation, err)
	}
	if currentToken.Valid && currentToken.String == leaseToken && currentState == storage.MergeGateProcessing {
		return nil
	}
	return storage.ErrMergeGateLeaseLost
}

func scanMergeGateRequest(row *sql.Row) (*storage.MergeGateRequest, error) {
	req, err := scanMergeGateRequestInto(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return req, err
}

func scanMergeGateRequestInto(row scanner) (*storage.MergeGateRequest, error) {
	var req storage.MergeGateRequest
	var leaseOwner, leaseToken, lastError sql.NullString
	var leaseExpiresAt, retryAfter, completedAt sql.NullTime
	err := row.Scan(
		&req.ID, &req.ApplyID, &req.ApplyIdentifier, &req.Environment, &req.DatabaseType, &req.DatabaseName,
		&req.Provider, &req.Repository, &req.ChangeKey, &req.RequestedBy, &req.State, &req.Attempts,
		&leaseOwner, &leaseToken, &leaseExpiresAt, &retryAfter, &lastError,
		&completedAt, &req.CreatedAt, &req.UpdatedAt,
	)
	if err != nil {
		return nil, err
	}
	req.LeaseOwner = leaseOwner.String
	req.LeaseToken = leaseToken.String
	req.LastError = lastError.String
	if leaseExpiresAt.Valid {
		req.LeaseExpiresAt = &leaseExpiresAt.Time
	}
	if retryAfter.Valid {
		req.RetryAfter = &retryAfter.Time
	}
	if completedAt.Valid {
		req.CompletedAt = &completedAt.Time
	}
	return &req, nil
}

// LatestIDForTarget returns the highest request id recorded for the target in
// any state, or zero when the target has none. It reads through the
// idx_merge_gate_target index.
func (s *mergeGateRequestStore) LatestIDForTarget(ctx context.Context, environment, dbType, database string) (int64, error) {
	environment = storage.CanonicalKey(environment)
	dbType = storage.CanonicalKey(dbType)
	database = storage.CanonicalKey(database)
	var latest sql.NullInt64
	err := s.db.QueryRowContext(ctx, `
		SELECT MAX(id)
		FROM merge_gate_requests
		WHERE environment = ? AND database_type = ? AND database_name = ?
	`, environment, dbType, database).Scan(&latest)
	if err != nil {
		return 0, fmt.Errorf("read latest merge gate request for %s/%s in %s: %w", dbType, database, environment, err)
	}
	return latest.Int64, nil
}
