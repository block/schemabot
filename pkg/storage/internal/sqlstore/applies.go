// applies.go implements ApplyStore for tracking schema change executions.
// Each apply is a top-level container that holds one or more tasks.
package sqlstore

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/block/schemabot/pkg/changeevents"
	"github.com/block/schemabot/pkg/namedlock"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/spirit/pkg/utils"
	"github.com/google/uuid"
)

// applyColumns lists all columns for SELECT queries.
const applyColumns = `id, apply_identifier, lock_id, plan_id, database_name, database_type,
	repository, pull_request, environment, deployment, caller, installation_id, external_id, idempotency_key, expected_operation_keys, engine,
	state, error_message, options, attempt,
	lease_owner, lease_token, lease_acquired_at,
	created_at, started_at, completed_at, updated_at, revert_skipped_at, superseded_by, plan_comment_id`

const applyColumnsForApplyAlias = `a.id, a.apply_identifier, a.lock_id, a.plan_id, a.database_name, a.database_type,
	a.repository, a.pull_request, a.environment, a.deployment, a.caller, a.installation_id, a.external_id, a.idempotency_key, a.expected_operation_keys, a.engine,
	a.state, a.error_message, a.options, a.attempt,
	a.lease_owner, a.lease_token, a.lease_acquired_at,
	a.created_at, a.started_at, a.completed_at, a.updated_at, a.revert_skipped_at, a.superseded_by, a.plan_comment_id`

const (
	// maxRecoveryAttempts is the retry budget for failed_retryable applies,
	// shared with operator-facing progress rendering via the exported constant.
	maxRecoveryAttempts = storage.MaxRecoveryAttempts

	// retryableRecoveryFreshnessDays prevents old retryable failures from
	// being redispatched unexpectedly after retry policy or attempt budgets
	// change. Old failures require deliberate operator action instead of
	// automatic operator pickup.
	retryableRecoveryFreshnessDays = 1
)

// applyStore implements storage.ApplyStore using MySQL.
type applyStore struct {
	events     *changeEventRecorder
	db         *rebindDB
	dialect    Dialect
	identity   identityInserter
	classifier ErrorClassifier
	// locker serializes concurrent applies against the same target with a
	// session-scoped advisory lock held on the pinned apply connection. It must
	// match the storage database's family.
	locker namedlock.Locker
}

type applyWriteTx struct {
	tx             *rebindTx
	locker         namedlock.Locker
	targetLockConn *rebindConn
	targetLockName string
}

type queryRower interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

type txBeginner interface {
	BeginTx(ctx context.Context, opts *sql.TxOptions) (*rebindTx, error)
}

// claimableApplyStates returns active apply states where operator recovery can
// safely resume work after the heartbeat becomes stale. Pending has a separate
// queue path and does not need to be stale before a driver claims it. Terminal
// states are already done, failed_retryable has its own retry path, and stopped
// requires an explicit user start.
//
// The PlanetScale setup-phase states (preparing_branch through
// validating_deploy_request) are included: a stale heartbeat in any of them
// unambiguously means the driver driving engine setup died, and the persisted
// branch/deploy metadata lets recovery resume the apply from stored state. A
// healthy driver mid-setup keeps its heartbeat fresh, so it is never claimed out
// from under itself. Leaving these states out would strand a crashed setup-phase
// apply non-terminal and unclaimable, so no operator could ever recover it.
//
// Resuming is included for the same reason: it is a transient state a driver
// holds while waiting for the data plane to leave stopped after a start. A
// stale heartbeat there means the driver died mid-resume, and recovery must be
// able to reclaim and finish driving it to a terminal state.
//
// The revert-phase states (reverting, skipping_revert) are included because an
// apply can dwell in them while the engine works: a driver killed by routine
// pod churn mid-revert must not strand the apply non-terminal forever. Recovery
// re-attaches to the engine (the deploy request keeps reverting or finalizing
// server-side) and drives the apply to its terminal state. The durable
// revert/skip-revert signals mean a re-claim normally does not re-issue the
// command; a crash between the engine accepting the command and the durable
// write can cause a harmless re-issue, which the engine treats as idempotent.
//
// Every non-terminal state an apply can dwell in must appear here (or have its
// own claim arm, like pending and stopped-with-start): the stale-heartbeat
// re-claim is the only recovery path after a driver dies, and a dwellable state
// missing from this list is orphaned by any pod restart.
func claimableApplyStates() []string {
	return []string{
		state.Apply.Running,
		state.Apply.RunningDegraded,
		state.Apply.CatchingUp,
		state.Apply.Checksumming,
		state.Apply.PostChecksum,
		state.Apply.Resuming,
		state.Apply.WaitingForDeploy,
		state.Apply.WaitingForCutover,
		state.Apply.Recovering,
		"recovering_cutover",
		state.Apply.CuttingOver,
		state.Apply.RevertWindow,
		state.Apply.Reverting,
		state.Apply.SkippingRevert,
		state.Apply.PreparingBranch,
		state.Apply.ApplyingBranchChanges,
		state.Apply.ValidatingBranch,
		state.Apply.CreatingDeployRequest,
		state.Apply.ValidatingDeployRequest,
	}
}

// retryRestartableApplyStates lists the active states whose work a retry
// restarts from running. It is the set MarkStaleApplyRetryable moves out of,
// and it is deliberately narrower than claimableApplyStates(): "states a
// driver can be reclaimed in" and "states a retry can honestly re-enter" are
// different questions.
//
// The retryable claim writes running over whatever the apply was, and that is
// the right answer only while the apply is still copying, or staging the
// change before any rows move (the deploy setup phases, which DeriveApplyState
// ranks with running for the same reason). An apply waiting for a deploy, at
// or past its cutover, or in its revert window has work behind it that running
// does not describe: rewinding it would announce a copy the engine is not
// doing, and an exhausted budget would then settle failed a change that has
// already cut over. Those applies stay with the stale-active claim, which
// rotates the lease and leaves the state alone.
//
// Recovering is one of them. It is entered only from waiting_for_cutover, when
// a resume finds the engine's cutover checkpoint and reattaches to it, so the
// copy is already behind it; the resume path reads the state to know it must
// look for that checkpoint rather than re-plan. The cost of leaving it out is
// that a driver that keeps dying during the reattach is never charged to the
// retry budget; the stale-active claim keeps rotating the lease instead, as it
// does for waiting_for_cutover itself.
func retryRestartableApplyStates() []string {
	return []string{
		state.Apply.Running,
		state.Apply.RunningDegraded,
		state.Apply.CatchingUp,
		state.Apply.Checksumming,
		state.Apply.PostChecksum,
		state.Apply.Resuming,
		state.Apply.PreparingBranch,
		state.Apply.ApplyingBranchChanges,
		state.Apply.ValidatingBranch,
		state.Apply.CreatingDeployRequest,
		state.Apply.ValidatingDeployRequest,
	}
}

func terminalApplyStates() []string {
	return []string{
		state.Apply.Completed,
		state.Apply.Failed,
		state.Apply.Stopped,
		state.Apply.Cancelled,
		state.Apply.Reverted,
	}
}

// settledApplyStates are the terminal states whose verdict is final: the
// rollout is over and nothing will claim its rows again. It is
// terminalApplyStates minus stopped, which is terminal for claiming but
// resumable — a stopped apply's rows belong to its resume path.
//
// Defined in pkg/state so the storage gate and every read-side consumer share
// one definition of settled and cannot drift apart.
func settledApplyStates() []string {
	return state.SettledApplyStates
}

func isActiveApplyState(applyState string) bool {
	return !state.IsTerminalApplyState(applyState)
}

func hasApplyTarget(database, dbType, environment string) bool {
	return database != "" && dbType != "" && environment != ""
}

func canonicalizeApplyIdentity(apply *storage.Apply) {
	apply.Database = storage.CanonicalKey(apply.Database)
	apply.DatabaseType = storage.CanonicalKey(apply.DatabaseType)
	apply.Repository = storage.CanonicalKey(apply.Repository)
	apply.Environment = storage.CanonicalKey(apply.Environment)
}

// canonicalizeApplyState stores the state in its canonical form. The state
// guards compare the stored column against the canonical constants, and
// PostgreSQL compares strings case-sensitively, so a non-canonical value such
// as COMPLETED would read as unsettled there and take a settled write
// unguarded. An empty state is left as it is rather than normalized to the
// no-active-change sentinel, which is not an apply state.
func canonicalizeApplyState(apply *storage.Apply) {
	if apply.State == "" {
		return
	}
	apply.State = state.NormalizeState(apply.State)
}

func placeholders(count int) string {
	return strings.TrimSuffix(strings.Repeat("?,", count), ",")
}

func stringArgs(values []string) []any {
	args := make([]any, len(values))
	for i, value := range values {
		args[i] = value
	}
	return args
}

func nonTerminalApplyStatePredicate(column string) (string, []any) {
	terminalStates := terminalApplyStates()
	return fmt.Sprintf("%s NOT IN (%s)", column, placeholders(len(terminalStates))), stringArgs(terminalStates)
}

func unsettledApplyStatePredicate(column string) (string, []any) {
	settled := settledApplyStates()
	return fmt.Sprintf("%s NOT IN (%s)", column, placeholders(len(settled))), stringArgs(settled)
}

// wouldReopenFinishedApply reports whether writing newState over a row in
// currentState would hand a finished apply back to a path that can drive it.
// An active state reopens any terminal row. Stopped reopens a settled row,
// because a stopped apply can be claimed to resume. Every other terminal write
// leaves a finished apply finished, so cancelling a stopped apply is allowed.
func wouldReopenFinishedApply(currentState, newState string) bool {
	if isActiveApplyState(newState) {
		return state.IsTerminalApplyState(currentState)
	}
	if state.IsState(newState, state.Apply.Stopped) {
		return state.IsState(currentState, settledApplyStates()...)
	}
	return false
}

// wouldRewriteSettledOutcome reports whether writing newState over a row in
// currentState would replace one settled outcome with a different one, such
// as a late cancel recording a completed apply as cancelled. The settled row is
// what happened on the database; rewriting the same outcome, for example to
// refresh a failure message, changes nothing about it.
func wouldRewriteSettledOutcome(currentState, newState string) bool {
	if !state.IsState(newState, settledApplyStates()...) {
		return false
	}
	return state.IsState(currentState, settledApplyStates()...) && !state.IsState(currentState, newState)
}

// finishedApplyGuardPredicate is the SQL form of wouldReopenFinishedApply and
// wouldRewriteSettledOutcome: the WHERE predicate that lets a general update
// land only on a row it neither reopens nor gives a different outcome. ok is
// false when newState can do neither to any row, so the write is unguarded.
func finishedApplyGuardPredicate(column, newState string) (predicate string, args []any, ok bool) {
	if isActiveApplyState(newState) {
		predicate, args = nonTerminalApplyStatePredicate(column)
		return predicate, args, true
	}
	if state.IsState(newState, state.Apply.Stopped) {
		predicate, args = unsettledApplyStatePredicate(column)
		return predicate, args, true
	}
	if state.IsState(newState, settledApplyStates()...) {
		unsettled, unsettledArgs := unsettledApplyStatePredicate(column)
		predicate = fmt.Sprintf("(%s OR %s = ?)", unsettled, column)
		return predicate, append(unsettledArgs, state.NormalizeState(newState)), true
	}
	return "", nil, false
}

// ensureFinishedApplyGuardHeld resolves a zero-rows result from an update that
// carried the finished-apply guard. Zero rows is ambiguous: the write may have
// changed nothing, the row may not exist, or the guard may have refused a
// finished row. The row's current state tells these apart, so each surfaces as
// its own cause.
func ensureFinishedApplyGuardHeld(ctx context.Context, db queryRower, apply *storage.Apply) error {
	// The two dialects reach the finished row by different routes. On MySQL,
	// InnoDB's locking read returns the latest committed row whatever the
	// transaction's snapshot, so a finishing write another writer committed
	// mid-update is exactly what the guard refused. On PostgreSQL under
	// REPEATABLE READ, a row another writer changed after this transaction's
	// snapshot raises a serialization failure instead, from the guarded UPDATE
	// or from this read. Update retries the whole attempt through
	// withLockRetry, and the retry's fresh snapshot sees the finished row.
	var currentState string
	err := db.QueryRowContext(ctx, `SELECT state FROM applies WHERE id = ? FOR UPDATE`, apply.ID).Scan(&currentState)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("apply %s does not exist for update to state %s: %w", apply.ApplyIdentifier, apply.State, storage.ErrApplyNotFound)
	}
	if err != nil {
		return fmt.Errorf("re-read apply %s after guarded update to state %s: %w", apply.ApplyIdentifier, apply.State, err)
	}
	if wouldReopenFinishedApply(currentState, apply.State) {
		return fmt.Errorf("apply %s is %s, so an update to %s would reopen it: %w", apply.ApplyIdentifier, currentState, apply.State, storage.ErrApplyReopenRefused)
	}
	if wouldRewriteSettledOutcome(currentState, apply.State) {
		return fmt.Errorf("apply %s already settled as %s, so an update to %s would rewrite its outcome: %w", apply.ApplyIdentifier, currentState, apply.State, storage.ErrApplyOutcomeSettled)
	}
	return nil
}

func beginApplyWriteTx(ctx context.Context, beginner txBeginner, operation string) (*applyWriteTx, error) {
	tx, err := beginner.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return nil, fmt.Errorf("begin %s transaction: %w", operation, err)
	}

	return &applyWriteTx{tx: tx}, nil
}

func beginApplyTargetWriteTx(ctx context.Context, db *rebindDB, locker namedlock.Locker, operation, database, dbType, environment string) (*applyWriteTx, error) {
	conn, lockName, err := acquireApplyTargetLockConn(ctx, db, locker, database, dbType, environment)
	if err != nil {
		return nil, err
	}

	writeTx, err := beginApplyWriteTx(ctx, conn, operation)
	if err != nil {
		releaseApplyTargetLockConn(ctx, locker, conn, lockName, operation)
		return nil, err
	}
	writeTx.locker = locker
	writeTx.targetLockConn = conn
	writeTx.targetLockName = lockName
	return writeTx, nil
}

func (w *applyWriteTx) close(ctx context.Context, operation string) {
	if w == nil {
		return
	}
	if w.tx != nil {
		rollbackTx(ctx, w.tx, operation)
	}
	if w.targetLockConn != nil {
		releaseApplyTargetLockConn(ctx, w.locker, w.targetLockConn, w.targetLockName, operation)
		w.targetLockConn = nil
	}
}

func (w *applyWriteTx) commit() error {
	err := w.tx.Commit()
	w.tx = nil
	return err
}

func applyTargetLockName(database, dbType, environment string) string {
	// Fold every component so caller spelling cannot change the derived lock name.
	database = storage.CanonicalKey(database)
	dbType = storage.CanonicalKey(dbType)
	environment = storage.CanonicalKey(environment)
	sum := sha256.Sum256([]byte(database + "\x00" + dbType + "\x00" + environment))
	return "schemabot_apply_" + hex.EncodeToString(sum[:16])
}

func acquireApplyTargetLockConn(ctx context.Context, db *rebindDB, locker namedlock.Locker, database, dbType, environment string) (*rebindConn, string, error) {
	if !hasApplyTarget(database, dbType, environment) {
		return nil, "", fmt.Errorf("active apply target is required for %s/%s/%s", database, dbType, environment)
	}
	if locker == nil {
		return nil, "", fmt.Errorf("apply target lock for %s/%s/%s requires an advisory locker, because applies cannot serialize across instances without one", database, dbType, environment)
	}

	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, "", fmt.Errorf("get apply target connection for %s/%s/%s: %w", database, dbType, environment, err)
	}

	lockName := applyTargetLockName(database, dbType, environment)
	acquired, err := locker.Acquire(ctx, conn.lockerConn(), lockName, storage.ApplyTargetLockWait)
	if err != nil {
		slog.WarnContext(ctx, "failed to acquire apply target lock",
			"database", database,
			"database_type", dbType,
			"environment", environment,
			"lock", lockName,
			"wait", storage.ApplyTargetLockWait,
			"error", err)
		closeApplyTargetLockConn(ctx, conn, lockName, "acquire apply target lock")
		return nil, "", fmt.Errorf("acquire apply target lock for %s/%s/%s: %w", database, dbType, environment, err)
	}
	if !acquired {
		slog.WarnContext(ctx, "timed out waiting for apply target lock",
			"database", database,
			"database_type", dbType,
			"environment", environment,
			"lock", lockName,
			"wait", storage.ApplyTargetLockWait)
		closeApplyTargetLockConn(ctx, conn, lockName, "acquire apply target lock")
		return nil, "", fmt.Errorf("timed out waiting for apply target lock for %s/%s/%s", database, dbType, environment)
	}
	return conn, lockName, nil
}

func releaseApplyTargetLockConn(ctx context.Context, locker namedlock.Locker, conn *rebindConn, lockName, operation string) {
	releaseLockConn(ctx, locker, conn, lockName, "apply target lock", "operation", operation, "lock", lockName)
}

func closeApplyTargetLockConn(ctx context.Context, conn *rebindConn, lockName, operation string) {
	closeLockConn(ctx, conn, "apply target lock", "operation", operation, "lock", lockName)
}

// dedupeDeployments returns the input deployments as a sorted, de-duplicated
// slice. The empty string is a valid deployment value: it is the column default
// for single-deployment applies that predate fan-out, so it must be matched
// like any other key rather than dropped. An empty result means the caller
// passed no deployments at all, which the overlap check treats as a fail-closed
// error rather than skipping the check.
func dedupeDeployments(deployments []string) []string {
	seen := make(map[string]struct{}, len(deployments))
	out := make([]string, 0, len(deployments))
	for _, deployment := range deployments {
		if _, ok := seen[deployment]; ok {
			continue
		}
		seen[deployment] = struct{}{}
		out = append(out, deployment)
	}
	slices.Sort(out)
	return out
}

// operationDeploymentsForApply returns the deployments of an apply's
// apply_operations rows. It is used to build the full target set of an existing
// apply being started/resumed/reclaimed so the overlap check covers every
// deployment the apply owns, not just the parent's primary deployment.
func operationDeploymentsForApply(ctx context.Context, tx *rebindTx, applyID int64) ([]string, error) {
	rows, err := tx.QueryContext(ctx, `SELECT deployment FROM apply_operations WHERE apply_id = ?`, applyID)
	if err != nil {
		return nil, fmt.Errorf("list operation deployments for apply %d: %w", applyID, err)
	}
	defer utils.CloseAndLog(rows)

	var deployments []string
	for rows.Next() {
		var deployment string
		if err := rows.Scan(&deployment); err != nil {
			return nil, fmt.Errorf("scan operation deployment for apply %d: %w", applyID, err)
		}
		deployments = append(deployments, deployment)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate operation deployments for apply %d: %w", applyID, err)
	}
	return deployments, nil
}

// checkNoActiveApplyForTargets enforces the "one active apply per physical
// deployment" invariant across the full target set an apply owns. Each
// deployment is a distinct physical target (its own Tern endpoint): two applies
// in the same environment that touch disjoint deployments may run concurrently,
// while a new apply is rejected if any of its deployments overlaps a deployment
// owned by a non-terminal apply.
//
// A non-terminal PARENT apply blocks every deployment in its operation set,
// even deployments whose own operation already completed under on_failure
// "continue": the apply is the unit of safety and reconciliation, so its whole
// target set stays reserved until the parent reaches a terminal state. Overlap
// is matched against both the parent applies.deployment (the primary) and the
// apply_operations.deployment rows, so single-operation applies (where the two
// are equal) behave exactly as before.
//
// A terminal parent keeps its whole target set reserved while any of its
// operations is still in progress (checkNoInProgressRolloutForTargets).
func checkNoActiveApplyForTargets(ctx context.Context, tx *rebindTx, dialect Dialect, database, dbType, environment string, deployments []string, excludeApplyID int64) error {
	deployments = dedupeDeployments(deployments)
	if len(deployments) == 0 {
		return fmt.Errorf("active apply target requires at least one deployment for %s/%s/%s", database, dbType, environment)
	}
	holders, err := activeApplyHoldersForTargets(ctx, tx, dialect, database, dbType, environment, deployments, excludeApplyID)
	if err != nil {
		return err
	}
	if len(holders) > 0 {
		return activeApplyExistsError(database, dbType, environment, deployments, holders[0])
	}
	return checkNoInProgressRolloutForTargets(ctx, tx, dialect, database, dbType, environment, deployments, excludeApplyID)
}

// checkNoActiveApplyForNewGeneration is checkNoActiveApplyForTargets for the
// creation of an apply that carries a generation manifest: the first dispatch
// of a deployment-keyed generation. It admits the new generation past one kind
// of holder only, an earlier generation held open waiting for operations that
// never attached (settledManifestHold), and returns the holders it admitted
// past so the create can record the handoff on them (markAdmittedPast). The
// dispatcher starts a new generation on a deployment only once it is done with
// every earlier one there, so those operations can no longer arrive, and the
// earlier generation has no work left to protect: everything that attached to
// it has settled. Every other holder blocks exactly as it does for any apply.
func checkNoActiveApplyForNewGeneration(ctx context.Context, tx *rebindTx, dialect Dialect, database, dbType, environment string, deployments []string) ([]activeApplyHolder, error) {
	deployments = dedupeDeployments(deployments)
	if len(deployments) == 0 {
		return nil, fmt.Errorf("active apply target requires at least one deployment for %s/%s/%s", database, dbType, environment)
	}
	holders, err := activeApplyHoldersForTargets(ctx, tx, dialect, database, dbType, environment, deployments, 0)
	if err != nil {
		return nil, err
	}
	for _, holder := range holders {
		held, err := settledManifestHold(ctx, tx, holder)
		if err != nil {
			return nil, err
		}
		if !held {
			return nil, activeApplyExistsError(database, dbType, environment, deployments, holder)
		}
		slog.WarnContext(ctx, "admitting a new generation past an earlier one held open for operations that never attached; the new generation takes over its work and its driver settles it on its next pass",
			"database", database, "database_type", dbType, "environment", environment, "deployments", deployments,
			"held_apply_id", holder.identifier)
	}
	if err := checkNoInProgressRolloutForTargets(ctx, tx, dialect, database, dbType, environment, deployments, 0); err != nil {
		return nil, err
	}
	return holders, nil
}

// checkNoActiveApplyForCreate runs the admission check for a new apply's
// targets and returns the holders it was admitted past. An apply that declares
// a generation manifest is the first dispatch of a new generation, which only
// an earlier generation's manifest hold cannot block; every other apply is held
// to the plain check and is never admitted past anything.
func checkNoActiveApplyForCreate(ctx context.Context, tx *rebindTx, dialect Dialect, apply *storage.Apply, deployments []string) ([]activeApplyHolder, error) {
	if len(apply.ExpectedOperationKeys) > 0 {
		return checkNoActiveApplyForNewGeneration(ctx, tx, dialect, apply.Database, apply.DatabaseType, apply.Environment, deployments)
	}
	return nil, checkNoActiveApplyForTargets(ctx, tx, dialect, apply.Database, apply.DatabaseType, apply.Environment, deployments, 0)
}

// markAdmittedPast records successor as the apply that took over the work of
// a held generation it was admitted past. It runs in the create's transaction,
// under the apply target lock, so the newer apply and the handoff become
// visible together: an attach to the held apply, which takes the same lock,
// either lands before both or sees the marker and is refused. The marker is
// the same write-once superseded_by that a dispatch records on a stopped apply
// whose copy it takes over (MarkSuperseded): the held apply can never be
// started again, it stops reserving its targets, and its driver settles it
// over what attached.
func markAdmittedPast(ctx context.Context, tx *rebindTx, holder activeApplyHolder, successor string) error {
	result, err := tx.ExecContext(ctx,
		`UPDATE applies SET superseded_by = ?, updated_at = updated_at WHERE id = ? AND superseded_by = ''`,
		successor, holder.id)
	if err != nil {
		return fmt.Errorf("record apply %s taking over held apply %s: %w", successor, holder.identifier, err)
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("read rows affected recording apply %s taking over held apply %s: %w", successor, holder.identifier, err)
	}
	if rows != 1 {
		return fmt.Errorf("record apply %s taking over held apply %s: the held apply already names a successor: %w", successor, holder.identifier, storage.ErrApplyAlreadySuperseded)
	}
	return nil
}

func activeApplyExistsError(database, dbType, environment string, deployments []string, holder activeApplyHolder) error {
	return &storage.ActiveApplyError{
		HolderApplyID: holder.identifier,
		HolderState:   holder.state,
		Database:      database,
		Environment:   environment,
		Detail:        fmt.Sprintf("active apply %s (state %s) exists for %s/%s/%s deployments %v", holder.identifier, holder.state, database, dbType, environment, deployments),
	}
}

// activeApplyHolder is a non-terminal apply reserving one of the deployments
// an admission check asked about.
type activeApplyHolder struct {
	id         int64
	identifier string
	state      string
}

// activeApplyHoldersForTargets returns every non-terminal apply that reserves
// one of the deployments, through its primary deployment or any of its
// operations.
//
// An apply whose work another apply took over (superseded_by) reserves
// nothing. Only a held generation that a newer one was admitted past is still
// non-terminal when it carries the marker: it has no work in flight, no
// operation can attach to it, and it can never be started again, so its
// driver's remaining pass only settles it.
func activeApplyHoldersForTargets(ctx context.Context, tx *rebindTx, dialect Dialect, database, dbType, environment string, deployments []string, excludeApplyID int64) ([]activeApplyHolder, error) {
	statePredicate, stateArgs := nonTerminalApplyStatePredicate("a.state")
	deploymentPlaceholders := placeholders(len(deployments))
	query := fmt.Sprintf(`
		SELECT a.id, a.apply_identifier, a.state FROM applies a%s
		WHERE a.database_name = ?
		AND a.database_type = ?
		AND a.environment = ?
		AND %s
		AND a.superseded_by = ''
		AND (
			a.deployment IN (%s)
			OR EXISTS (
				SELECT 1 FROM apply_operations o
				WHERE o.apply_id = a.id
				AND o.deployment IN (%s)
			)
		)
	`, dialect.IndexHint("idx_database_env_deployment"), statePredicate, deploymentPlaceholders, deploymentPlaceholders)
	args := []any{database, dbType, environment}
	args = append(args, stateArgs...)
	args = append(args, stringArgs(deployments)...)
	args = append(args, stringArgs(deployments)...)
	if excludeApplyID > 0 {
		query += " AND a.id != ?"
		args = append(args, excludeApplyID)
	}
	query += " ORDER BY a.id"

	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("check active applies for %s/%s/%s deployments %v: %w", database, dbType, environment, deployments, err)
	}
	defer utils.CloseAndLog(rows)
	var holders []activeApplyHolder
	for rows.Next() {
		var holder activeApplyHolder
		if err := rows.Scan(&holder.id, &holder.identifier, &holder.state); err != nil {
			return nil, fmt.Errorf("scan active apply for %s/%s/%s deployments %v: %w", database, dbType, environment, deployments, err)
		}
		holders = append(holders, holder)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate active applies for %s/%s/%s deployments %v: %w", database, dbType, environment, deployments, err)
	}
	return holders, nil
}

// settledManifestHold reports whether an active apply is an earlier generation
// held open only by its generation manifest: the operator's projection keeps it
// running because declared operations never attached, while everything that
// did attach has settled. It must be running, declare a manifest, have at
// least one attached operation and at least one declared operation missing,
// and carry no unsettled operation and no unfinished task, so it provably has
// no engine work in flight. The verdict over what attached must also be one
// the projection holds for the manifest (state.IsManifestGatedVerdict): a
// generation whose attached operations failed or were cancelled settles on
// its own and was never held. Anything else is a live apply.
func settledManifestHold(ctx context.Context, tx *rebindTx, holder activeApplyHolder) (bool, error) {
	if !state.IsState(holder.state, state.Apply.Running) {
		return false, nil
	}
	var manifestJSON []byte
	if err := tx.QueryRowContext(ctx, `SELECT expected_operation_keys FROM applies WHERE id = ?`, holder.id).Scan(&manifestJSON); err != nil {
		return false, fmt.Errorf("load generation manifest of active apply %s: %w", holder.identifier, err)
	}
	if len(manifestJSON) == 0 {
		return false, nil
	}
	held := &storage.Apply{ApplyIdentifier: holder.identifier}
	if err := json.Unmarshal(manifestJSON, &held.ExpectedOperationKeys); err != nil {
		return false, fmt.Errorf("unmarshal expected_operation_keys for apply %s: %w", holder.identifier, err)
	}

	rows, err := tx.QueryContext(ctx, `SELECT operation_key, state FROM apply_operations WHERE apply_id = ?`, holder.id)
	if err != nil {
		return false, fmt.Errorf("list operations of active apply %s: %w", holder.identifier, err)
	}
	defer utils.CloseAndLog(rows)
	var ops []*storage.ApplyOperation
	for rows.Next() {
		op := &storage.ApplyOperation{}
		if err := rows.Scan(&op.OperationKey, &op.State); err != nil {
			return false, fmt.Errorf("scan operation of active apply %s: %w", holder.identifier, err)
		}
		ops = append(ops, op)
	}
	if err := rows.Err(); err != nil {
		return false, fmt.Errorf("iterate operations of active apply %s: %w", holder.identifier, err)
	}
	if len(ops) == 0 || len(held.MissingExpectedOperationKeys(ops)) == 0 {
		return false, nil
	}
	opStates := make([]string, len(ops))
	for i, op := range ops {
		if !slices.Contains(settledApplyStates(), state.NormalizeState(op.State)) {
			return false, nil
		}
		opStates[i] = op.State
	}
	if !state.IsManifestGatedVerdict(state.DeriveApplyState(opStates)) {
		return false, nil
	}

	var unfinished int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM tasks WHERE apply_id = ? AND state NOT IN (`+terminalTaskStatesSQL+`)`, holder.id).Scan(&unfinished); err != nil {
		return false, fmt.Errorf("count unfinished tasks of active apply %s: %w", holder.identifier, err)
	}
	return unfinished == 0, nil
}

// operationInProgressPredicate matches an operation row, under the given
// alias, that is still in progress: one a driver has started and that has not
// reached a terminal state.
//
// Two non-terminal states are not in progress, because no driver works them
// while their parent's verdict stands:
//   - pending: the claim refuses to start an operation whose parent is
//     terminal, and the stranded reaper later settles the row.
//   - failed_retryable: the retry claim resumes an operation only while its
//     parent is retryable or active. An operation-lease redispatch moves the
//     row to running, so it is in progress by state like any running row. A
//     parent-lease redispatch leaves the state alone for the whole drive and
//     clears its lease when the drive ends, so for that one a fresh lease is
//     what tells a retry in progress from an idle row.
//
// A running operation is in progress by state alone, not by lease. When its
// driver dies, the stale-active claim re-leases it whatever the parent's state
// and the drive settles it from the terminal parent, which is what ends it.
// Gating on a fresh lease instead would end the reservation while a live
// driver's heartbeat lags.
//
// An operation parked at a cutover barrier has no such release. The
// stale-active claim leaves it to the cutover claim, and the cutover claim
// will not start it behind a failed earlier sibling under halt. It keeps the
// rollout's targets reserved anyway: the engine may still hold the run that
// parked it, so releasing the targets on the row's state alone would admit a
// second drive beside that run.
func operationInProgressPredicate(dialect Dialect, alias string) (string, []any) {
	notInProgress := terminalApplyStates()
	notInProgress = append(notInProgress, state.ApplyOperation.Pending, state.ApplyOperation.FailedRetryable)
	freshLeaseAfter := dialect.RelativeTime(TimestampPrecisionDefault, BeforeCurrentTime,
		LiteralIntervalAmount(uint64(storage.ApplyLeaseStaleAfter.Microseconds())), IntervalMicrosecond)
	clause := fmt.Sprintf(`(
			%[1]s.state NOT IN (%[2]s)
			OR (%[1]s.state = ? AND %[1]s.lease_owner <> '' AND %[1]s.updated_at >= %[3]s)
		)`, alias, placeholders(len(notInProgress)), freshLeaseAfter)
	args := stringArgs(notInProgress)
	args = append(args, state.ApplyOperation.FailedRetryable)
	return clause, args
}

// checkNoInProgressRolloutForTargets keeps a terminal parent's whole target set
// reserved while any of its operations is in progress. A rollout's parent can
// record a terminal verdict while an operation is still in progress: a
// sibling's failure can terminalize the parent before the projection
// re-derives it. Until that operation reaches a terminal state the rollout is
// still live. Its drive can reopen the parent (ST-1), and the reopened rollout
// can then start its pending operations, so its targets stay reserved exactly
// as an active parent's would. The parent check above covers active parents.
func checkNoInProgressRolloutForTargets(ctx context.Context, tx *rebindTx, dialect Dialect, database, dbType, environment string, deployments []string, excludeApplyID int64) error {
	parentStates := terminalApplyStates()
	inProgress, inProgressArgs := operationInProgressPredicate(dialect, "busy")
	deploymentPlaceholders := placeholders(len(deployments))
	query := fmt.Sprintf(`
		SELECT a.apply_identifier, a.state, busy.deployment, busy.state
		FROM applies a%s
		JOIN apply_operations busy ON busy.apply_id = a.id
		WHERE a.database_name = ?
		AND a.database_type = ?
		AND a.environment = ?
		AND a.state IN (%s)
		AND %s
		AND (
			a.deployment IN (%s)
			OR EXISTS (
				SELECT 1 FROM apply_operations o
				WHERE o.apply_id = a.id
				AND o.deployment IN (%s)
			)
		)
	`, dialect.IndexHint("idx_database_env_deployment"), placeholders(len(parentStates)), inProgress, deploymentPlaceholders, deploymentPlaceholders)
	args := []any{database, dbType, environment}
	args = append(args, stringArgs(parentStates)...)
	args = append(args, inProgressArgs...)
	args = append(args, stringArgs(deployments)...)
	args = append(args, stringArgs(deployments)...)
	if excludeApplyID > 0 {
		query += " AND a.id != ?"
		args = append(args, excludeApplyID)
	}
	query += " LIMIT 1"

	var holderIdentifier, holderState, busyDeployment, busyState string
	err := tx.QueryRowContext(ctx, query, args...).Scan(&holderIdentifier, &holderState, &busyDeployment, &busyState)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("check in-progress rollouts for %s/%s/%s deployments %v: %w", database, dbType, environment, deployments, err)
	}
	return &storage.ActiveApplyError{
		HolderApplyID: holderIdentifier,
		HolderState:   holderState,
		Database:      database,
		Environment:   environment,
		Detail: fmt.Sprintf("apply %s (state %s) still has a %s operation on deployment %s and holds its targets among %v for %s/%s/%s",
			holderIdentifier, holderState, busyState, busyDeployment, deployments, database, dbType, environment),
	}
}

func applyLeaseFromContext(ctx context.Context, applyID int64) (storage.ApplyLease, bool, error) {
	lease, ok := storage.ApplyLeaseFromContext(ctx)
	if !ok {
		return storage.ApplyLease{}, false, nil
	}
	if !lease.Valid() {
		return storage.ApplyLease{}, true, fmt.Errorf("invalid apply lease for apply %d: %w", applyID, storage.ErrApplyLeaseLost)
	}
	if lease.ApplyID != applyID {
		return storage.ApplyLease{}, true, fmt.Errorf("apply lease for apply %d cannot write apply %d: %w", lease.ApplyID, applyID, storage.ErrApplyLeaseLost)
	}
	return lease, true, nil
}

func applyLeaseMatches(ctx context.Context, db queryRower, lease storage.ApplyLease) (bool, error) {
	var match int
	err := db.QueryRowContext(ctx, `
		SELECT 1
		FROM applies
		WHERE id = ? AND lease_token = ?
	`, lease.ApplyID, lease.Token).Scan(&match)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("verify apply lease for apply %d: %w", lease.ApplyID, err)
	}
	return true, nil
}

func ensureApplyLeaseStillOwned(ctx context.Context, db queryRower, lease storage.ApplyLease) error {
	matches, err := applyLeaseMatches(ctx, db, lease)
	if err != nil {
		return err
	}
	if !matches {
		return fmt.Errorf("apply lease for apply %d is no longer current: %w", lease.ApplyID, storage.ErrApplyLeaseLost)
	}
	return nil
}

// confirmLeaseOnZeroRows fails closed when a lease-scoped write changed no rows.
// Zero rows is ambiguous: either a legitimate idempotent no-op (the lease is
// still valid) or the lease token no longer matches because ownership was lost.
// It reloads the lease to distinguish the two so a displaced driver returns
// ErrApplyLeaseLost instead of silently treating a lost lease as a no-op. desc
// names the write and target identifies the row(s) in the rows-affected error
// ("read <desc> rows affected for <target>"). The affected row count is returned
// for callers that need it.
func confirmLeaseOnZeroRows(ctx context.Context, db queryRower, result sql.Result, lease storage.ApplyLease, desc, target string) (int64, error) {
	rows, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("read %s rows affected for %s: %w", desc, target, err)
	}
	if rows == 0 {
		if err := ensureApplyLeaseStillOwned(ctx, db, lease); err != nil {
			return rows, err
		}
	}
	return rows, nil
}

// applyTargetForUpdate resolves the (database, type, environment, deployment)
// target an update should lock and check against. The stored row is
// authoritative, so it is reloaded whenever the in-memory apply is missing the
// 3-tuple target or carries an empty deployment (the Go zero value is
// indistinguishable from "not populated", and deployment is part of the active
// target identity).
func applyTargetForUpdate(ctx context.Context, db queryRower, apply *storage.Apply) (string, string, string, string, error) {
	if hasApplyTarget(apply.Database, apply.DatabaseType, apply.Environment) && apply.Deployment != "" {
		return apply.Database, apply.DatabaseType, apply.Environment, apply.Deployment, nil
	}

	var database, dbType, environment, deployment string
	err := db.QueryRowContext(ctx, `
		SELECT database_name, database_type, environment, deployment
		FROM applies
		WHERE id = ?
	`, apply.ID).Scan(&database, &dbType, &environment, &deployment)
	if errors.Is(err, sql.ErrNoRows) {
		return "", "", "", "", nil
	}
	if err != nil {
		return "", "", "", "", fmt.Errorf("load apply target for update %d: %w", apply.ID, err)
	}
	return database, dbType, environment, deployment, nil
}

// Create stores a new apply and returns its ID.
func (s *applyStore) Create(ctx context.Context, apply *storage.Apply) (int64, error) {
	if err := refusePendingDropRecording(apply, "create apply"); err != nil {
		return 0, err
	}
	if len(apply.TakesOverApplyIDs) > 0 {
		return 0, fmt.Errorf("create apply %s: taking over stopped applies is recorded only by the create paths that write rows in one transaction", apply.ApplyIdentifier)
	}
	canonicalizeApplyIdentity(apply)
	canonicalizeApplyState(apply)

	// Ensure options has valid JSON (empty object if nil)
	options := apply.Options
	if len(options) == 0 {
		options = []byte("{}")
	}

	lockTarget := isActiveApplyState(apply.State)
	var writeTx *applyWriteTx
	var err error
	if lockTarget {
		writeTx, err = beginApplyTargetWriteTx(ctx, s.db, s.locker, "create apply", apply.Database, apply.DatabaseType, apply.Environment)
		if err != nil {
			return 0, err
		}
	} else {
		writeTx, err = beginApplyWriteTx(ctx, s.db, "create apply")
		if err != nil {
			return 0, err
		}
	}
	defer writeTx.close(ctx, "create apply")
	if err := verifyExpectedLockIntent(ctx, writeTx.tx, apply); err != nil {
		return 0, err
	}
	if err := refuseConsumedRollbackPlan(ctx, writeTx.tx, apply); err != nil {
		return 0, err
	}
	if err := pinRecordedLock(ctx, writeTx.tx, apply); err != nil {
		return 0, err
	}
	if err := checkFreezeEpochGuard(ctx, writeTx.tx); err != nil {
		return 0, fmt.Errorf("create apply %s: %w", apply.ApplyIdentifier, err)
	}

	if lockTarget {
		if err := checkNoActiveApplyForTargets(ctx, writeTx.tx, s.dialect, apply.Database, apply.DatabaseType, apply.Environment, []string{apply.Deployment}, 0); err != nil {
			return 0, err
		}
	}

	expectedOperationKeys, err := expectedOperationKeysValue(apply)
	if err != nil {
		return 0, err
	}
	id, err := s.identity.InsertID(ctx, writeTx.tx, `
		INSERT INTO applies (
			apply_identifier, lock_id, plan_id, database_name, database_type,
			repository, pull_request, environment, deployment, caller, installation_id, external_id, idempotency_key, expected_operation_keys, engine,
			state, error_message, options, attempt, expected_pending_plan_id, plan_comment_id, started_at, completed_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`,
		apply.ApplyIdentifier, apply.LockID, apply.PlanID, apply.Database, apply.DatabaseType,
		apply.Repository, apply.PullRequest, apply.Environment, apply.Deployment, apply.Caller, apply.InstallationID, apply.ExternalID, nullString(apply.IdempotencyKey), expectedOperationKeys, apply.Engine,
		apply.State, storedMessage(ctx, "applies.error_message", apply.ErrorMessage, apply.LogAttrs), string(options), apply.Attempt, nullString(apply.ExpectedPendingPlanID), nullInt64(apply.PlanCommentID), nullTimePtr(apply.StartedAt), nullTimePtr(apply.CompletedAt),
	)
	if err != nil {
		if s.classifier.IsDuplicateKey(err) {
			return 0, fmt.Errorf("create apply %s: %w", apply.ApplyIdentifier, storage.ErrApplyIDExists)
		}
		return 0, fmt.Errorf("insert apply %s: %w", apply.ApplyIdentifier, err)
	}

	if err := writeTx.commit(); err != nil {
		return 0, fmt.Errorf("commit create apply: %w", err)
	}

	return id, nil
}

// expectedOperationKeysValue renders the expected_operation_keys column value
// for an apply insert: NULL when the apply carries no generation manifest,
// else the manifest as a JSON array.
func expectedOperationKeysValue(apply *storage.Apply) (any, error) {
	if len(apply.ExpectedOperationKeys) == 0 {
		return nil, nil
	}
	encoded, err := json.Marshal(apply.ExpectedOperationKeys)
	if err != nil {
		return nil, fmt.Errorf("marshal expected operation keys for apply %s: %w", apply.ApplyIdentifier, err)
	}
	return string(encoded), nil
}

// CreateWithTasks stores an apply and its initial tasks in one transaction.
func (s *applyStore) CreateWithTasks(ctx context.Context, apply *storage.Apply, tasks []*storage.Task) (int64, error) {
	return s.CreateWithTasksAndOperations(ctx, apply, tasks, nil)
}

type applyCreateWriter func(ctx context.Context, tx *rebindTx, apply *storage.Apply, applyID int64) error

// CreateWithTasksAndOperations is the unified atomic apply-create path: it
// inserts the applies row, the initial tasks, and (optionally) the
// per-deployment apply_operations rows in a single transaction. Pending
// applies become operator-claimable only after every row commits, so no
// reader observes a partially-populated apply.
func (s *applyStore) CreateWithTasksAndOperations(ctx context.Context, apply *storage.Apply, tasks []*storage.Task, operations []*storage.ApplyOperation) (int64, error) {
	const opName = "create apply with tasks"
	if err := refusePendingDropRecording(apply, opName); err != nil {
		return 0, err
	}
	deployments := []string{apply.Deployment}
	for _, op := range operations {
		deployments = append(deployments, op.Deployment)
	}
	return s.createWithRows(ctx, apply, opName, deployments, func(ctx context.Context, tx *rebindTx, apply *storage.Apply, applyID int64) error {
		return insertApplyTasksAndOperations(ctx, tx, s.identity, s.classifier, apply, applyID, tasks, operations)
	})
}

// refusePendingDropRecording fails a create path that writes no pending drops
// when the caller asked for them, so an admission built on the wrong path
// errors instead of admitting an apply whose drops nothing tracks.
func refusePendingDropRecording(apply *storage.Apply, opName string) error {
	if apply.RecordsPendingDrops {
		return fmt.Errorf("%s %s: pending drops are recorded only by CreateWithGroupedOperations", opName, apply.ApplyIdentifier)
	}
	return nil
}

// CreateWithGroupedOperations stores an apply with per-operation task groups in one transaction.
func (s *applyStore) CreateWithGroupedOperations(ctx context.Context, apply *storage.Apply, groups []*storage.ApplyOperationWithTasks) (int64, error) {
	const opName = "create apply with grouped operations"
	deployments := []string{apply.Deployment}
	for _, group := range groups {
		if group != nil && group.Operation != nil {
			deployments = append(deployments, group.Operation.Deployment)
		}
	}
	return s.createWithRows(ctx, apply, opName, deployments, func(ctx context.Context, tx *rebindTx, apply *storage.Apply, applyID int64) error {
		if err := insertApplyGroupedOperations(ctx, tx, s.identity, s.classifier, apply, applyID, groups); err != nil {
			return err
		}
		if !apply.RecordsPendingDrops {
			return nil
		}
		return insertPendingDrops(ctx, tx, s.identity, apply, applyID, groups)
	})
}

// AttachOperationWithTasks inserts one apply_operations row and its tasks
// under an existing apply. The parent applies row is locked and re-read inside
// the transaction so the attach cannot race a concurrent terminalization; the
// apply's target reservation and idempotency key are untouched — the attach
// adds work to the reservation the apply already holds. Each stopped apply
// named in apply.TakesOverApplyIDs is stamped as taken over by this apply in the
// same transaction (markTakenOver), after the target lock is held, so the
// attached operation and the handoff become visible together or not at all.
func (s *applyStore) AttachOperationWithTasks(ctx context.Context, apply *storage.Apply, operation *storage.ApplyOperation, tasks []*storage.Task) error {
	if apply == nil {
		return fmt.Errorf("attach operation: apply is nil")
	}
	if operation == nil {
		return fmt.Errorf("attach operation to apply %s: operation is nil", apply.ApplyIdentifier)
	}
	// A group_finalizer carries no tasks — it applies namespace-level work
	// reconstructed from the plan at drive time. Every work operation must
	// have at least one task so operation-scoped drives fail closed on bad
	// scoping.
	if len(tasks) == 0 && operation.OperationKind != storage.ApplyOperationKindGroupFinalizer {
		return fmt.Errorf("attach operation %s to apply %s: work operation has no tasks", operation.OperationKey, apply.ApplyIdentifier)
	}
	for _, task := range tasks {
		if task == nil {
			return fmt.Errorf("attach operation %s to apply %s: operation has a nil task", operation.OperationKey, apply.ApplyIdentifier)
		}
	}

	// The target lock is taken before the transaction begins, as every write
	// that checks the target reservation takes it, so the transaction's
	// snapshot is taken under the lock and sees the handoff of any create
	// admitted past this apply before it (markAdmittedPast).
	const opName = "attach operation to apply"
	database, dbType, environment, _, err := applyTargetForUpdate(ctx, s.db, apply)
	if err != nil {
		return err
	}
	if !hasApplyTarget(database, dbType, environment) {
		return attachTargetMissingError(ctx, s.db, apply, operation)
	}
	writeTx, err := beginApplyTargetWriteTx(ctx, s.db, s.locker, opName, database, dbType, environment)
	if err != nil {
		return err
	}
	defer writeTx.close(ctx, opName)

	var currentState, supersededBy string
	err = writeTx.tx.QueryRowContext(ctx, `SELECT state, superseded_by FROM applies WHERE id = ? FOR UPDATE`, apply.ID).Scan(&currentState, &supersededBy)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("attach operation %s to apply %s: %w", operation.OperationKey, apply.ApplyIdentifier, storage.ErrApplyNotFound)
	}
	if err != nil {
		return fmt.Errorf("lock apply %s to attach operation %s: %w", apply.ApplyIdentifier, operation.OperationKey, err)
	}
	if !isActiveApplyState(currentState) {
		return &storage.ApplyNotActiveError{
			ApplyID: apply.ApplyIdentifier,
			State:   currentState,
			Detail:  fmt.Sprintf("attach operation %s to apply %s in state %s", operation.OperationKey, apply.ApplyIdentifier, currentState),
		}
	}
	// A newer generation admitted past this one took over its work
	// (markAdmittedPast). A late operation of this generation must not join
	// it, whatever state the newer apply has reached since: it would run work
	// the newer apply now owns.
	if supersededBy != "" {
		return fmt.Errorf("attach operation %s to apply %s: apply %s took over its work: %w", operation.OperationKey, apply.ApplyIdentifier, supersededBy, storage.ErrApplyTakenOver)
	}

	if err := requireAttachKeyingMatches(ctx, writeTx.tx, apply, operation); err != nil {
		return err
	}

	operation.ApplyID = apply.ID
	if _, err := insertApplyOperation(ctx, writeTx.tx, s.identity, s.classifier, operation); err != nil {
		return fmt.Errorf("attach apply_operation (deployment=%s, operation_key=%s) to apply %s: %w", operation.Deployment, operation.OperationKey, apply.ApplyIdentifier, err)
	}
	for _, task := range tasks {
		task.ApplyID = apply.ID
		task.ApplyOperationID = &operation.ID
		taskID, err := insertTask(ctx, writeTx.tx, s.identity, task)
		if err != nil {
			return fmt.Errorf("insert task %s for attached operation %s of apply %s: %w", task.TaskIdentifier, operation.OperationKey, apply.ApplyIdentifier, err)
		}
		task.ID = taskID
	}
	for _, holderID := range apply.TakesOverApplyIDs {
		if holderID == apply.ID {
			return fmt.Errorf("attach operation %s to apply %s: an apply cannot take over its own work", operation.OperationKey, apply.ApplyIdentifier)
		}
		if err := markTakenOver(ctx, writeTx.tx, holderID, apply.ApplyIdentifier); err != nil {
			return err
		}
	}

	if err := writeTx.commit(); err != nil {
		return fmt.Errorf("commit %s: %w", opName, err)
	}
	return nil
}

// attachTargetMissingError explains why an attach found no target to lock:
// the apply row is gone, or it exists without the target metadata the
// exclusivity check needs.
func attachTargetMissingError(ctx context.Context, db queryRower, apply *storage.Apply, operation *storage.ApplyOperation) error {
	var exists int
	err := db.QueryRowContext(ctx, `SELECT 1 FROM applies WHERE id = ?`, apply.ID).Scan(&exists)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("attach operation %s to apply %s: %w", operation.OperationKey, apply.ApplyIdentifier, storage.ErrApplyNotFound)
	}
	if err != nil {
		return fmt.Errorf("check apply %s exists to attach operation %s: %w", apply.ApplyIdentifier, operation.OperationKey, err)
	}
	return fmt.Errorf("attach operation %s to apply %s: apply is missing target metadata for the exclusivity check", operation.OperationKey, apply.ApplyIdentifier)
}

// requireAttachKeyingMatches refuses an attach whose operation is keyed by
// its target when the deployment's existing operations of the apply are not,
// or the reverse. It runs under the apply's row lock, which serializes every
// attach to the apply, so two attaches of different shapes cannot both pass.
//
// It compares work operations only. A group_finalizer's key cannot say on its
// own whether it leads with a target ("orders/group_finalizer" is both target
// orders' deployment-scoped finalizer and namespace orders' finalizer), so a
// target-keyed finalizer attaches beside its target's work, and the apply's
// recorded key shape (storage.ApplyOptions.OperationKeysLeadWithTarget), which
// the dispatch checks before attaching, is what holds finalizers to one shape.
func requireAttachKeyingMatches(ctx context.Context, tx *rebindTx, apply *storage.Apply, operation *storage.ApplyOperation) error {
	if operation.OperationKind == storage.ApplyOperationKindGroupFinalizer {
		return nil
	}
	rows, err := tx.QueryContext(ctx, `SELECT id, operation_key, operation_kind, target FROM apply_operations WHERE apply_id = ? AND deployment = ?`, apply.ID, operation.Deployment)
	if err != nil {
		return fmt.Errorf("list deployment %s operations of apply %s to attach operation %s: %w", operation.Deployment, apply.ApplyIdentifier, operation.OperationKey, err)
	}
	defer utils.CloseAndLog(rows)

	attachKeyedByTarget := operation.KeyedByTarget()
	for rows.Next() {
		existing := &storage.ApplyOperation{Deployment: operation.Deployment}
		if err := rows.Scan(&existing.ID, &existing.OperationKey, &existing.OperationKind, &existing.Target); err != nil {
			return fmt.Errorf("scan deployment %s operation of apply %s to attach operation %s: %w", operation.Deployment, apply.ApplyIdentifier, operation.OperationKey, err)
		}
		if existing.OperationKind == storage.ApplyOperationKindGroupFinalizer {
			continue
		}
		if existing.KeyedByTarget() != attachKeyedByTarget {
			return fmt.Errorf("attach operation %q (target %q) to apply %s: deployment %s already holds apply_operation %d keyed %q for target %q: %w",
				operation.OperationKey, operation.Target, apply.ApplyIdentifier, operation.Deployment, existing.ID, existing.OperationKey, existing.Target, storage.ErrApplyOperationKeyingMismatch)
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate deployment %s operations of apply %s to attach operation %s: %w", operation.Deployment, apply.ApplyIdentifier, operation.OperationKey, err)
	}
	return nil
}

// createWithRows creates an apply and its child rows in one transaction. The
// whole create retries on a transient conflict: admission past a held
// generation writes the held apply's row (markAdmittedPast), which its driver's
// heartbeat can update concurrently, and on PostgreSQL that surfaces as a
// serialization failure that a fresh snapshot resolves.
func (s *applyStore) createWithRows(ctx context.Context, apply *storage.Apply, opName string, newDeployments []string, writeRows applyCreateWriter) (int64, error) {
	var id int64
	err := withLockRetry(ctx, s.classifier, fmt.Sprintf("%s %s", opName, apply.ApplyIdentifier), func() error {
		var err error
		id, err = s.createWithRowsOnce(ctx, apply, opName, newDeployments, writeRows)
		return err
	})
	return id, err
}

// createWithRowsOnce runs one attempt of createWithRows in its own transaction.
func (s *applyStore) createWithRowsOnce(ctx context.Context, apply *storage.Apply, opName string, newDeployments []string, writeRows applyCreateWriter) (int64, error) {
	canonicalizeApplyIdentity(apply)
	canonicalizeApplyState(apply)

	// Ensure options has valid JSON (empty object if nil)
	options := apply.Options
	if len(options) == 0 {
		options = []byte("{}")
	}

	lockTarget := isActiveApplyState(apply.State)
	var writeTx *applyWriteTx
	var err error
	if lockTarget {
		writeTx, err = beginApplyTargetWriteTx(ctx, s.db, s.locker, opName, apply.Database, apply.DatabaseType, apply.Environment)
		if err != nil {
			return 0, err
		}
	} else {
		writeTx, err = beginApplyWriteTx(ctx, s.db, opName)
		if err != nil {
			return 0, err
		}
	}
	defer writeTx.close(ctx, opName)
	if err := verifyExpectedLockIntent(ctx, writeTx.tx, apply); err != nil {
		return 0, err
	}
	if err := refuseConsumedRollbackPlan(ctx, writeTx.tx, apply); err != nil {
		return 0, err
	}
	if err := pinRecordedLock(ctx, writeTx.tx, apply); err != nil {
		return 0, err
	}
	if err := checkFreezeEpochGuard(ctx, writeTx.tx); err != nil {
		return 0, fmt.Errorf("%s %s: %w", opName, apply.ApplyIdentifier, err)
	}

	var admittedPast []activeApplyHolder
	if lockTarget {
		admittedPast, err = checkNoActiveApplyForCreate(ctx, writeTx.tx, s.dialect, apply, newDeployments)
		if err != nil {
			return 0, err
		}
	}

	expectedOperationKeys, err := expectedOperationKeysValue(apply)
	if err != nil {
		return 0, err
	}
	id, err := s.identity.InsertID(ctx, writeTx.tx, `
		INSERT INTO applies (
			apply_identifier, lock_id, plan_id, database_name, database_type,
			repository, pull_request, environment, deployment, caller, installation_id, external_id, idempotency_key, expected_operation_keys, engine,
			state, error_message, options, attempt, expected_pending_plan_id, plan_comment_id
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`,
		apply.ApplyIdentifier, apply.LockID, apply.PlanID, apply.Database, apply.DatabaseType,
		apply.Repository, apply.PullRequest, apply.Environment, apply.Deployment, apply.Caller, apply.InstallationID, apply.ExternalID, nullString(apply.IdempotencyKey), expectedOperationKeys, apply.Engine,
		apply.State, storedMessage(ctx, "applies.error_message", apply.ErrorMessage, apply.LogAttrs), string(options), apply.Attempt, nullString(apply.ExpectedPendingPlanID), nullInt64(apply.PlanCommentID),
	)
	if err != nil {
		if s.classifier.IsDuplicateKey(err) {
			return 0, fmt.Errorf("create apply %s: %w", apply.ApplyIdentifier, storage.ErrApplyIDExists)
		}
		return 0, fmt.Errorf("insert apply %s: %w", apply.ApplyIdentifier, err)
	}

	if err := writeRows(ctx, writeTx.tx, apply, id); err != nil {
		return 0, err
	}
	for _, holder := range admittedPast {
		if err := markAdmittedPast(ctx, writeTx.tx, holder, apply.ApplyIdentifier); err != nil {
			return 0, err
		}
	}
	for _, holderID := range apply.TakesOverApplyIDs {
		if err := markTakenOver(ctx, writeTx.tx, holderID, apply.ApplyIdentifier); err != nil {
			return 0, err
		}
	}

	if err := writeTx.commit(); err != nil {
		return 0, fmt.Errorf("commit %s: %w", opName, err)
	}

	return id, nil
}

// markTakenOver records successor as the apply that took over a stopped apply's
// unfinished work, in the transaction that creates the successor or attaches the
// operation that takes the work over. It is the same write-once superseded_by
// marker MarkSuperseded writes, so a failure here rolls the create or attach back
// and leaves no takeover without its handoff.
//
// The first successor to record a handoff owns the marker. A holder already
// stamped by an earlier successor is left alone and is not an error: the stopped
// apply is refused either way, and reassigning the marker would resolve an
// ambiguous takeover by overwriting.
func markTakenOver(ctx context.Context, tx *rebindTx, holderID int64, successor string) error {
	if _, err := tx.ExecContext(ctx,
		`UPDATE applies SET superseded_by = ?, updated_at = updated_at WHERE id = ? AND superseded_by = ''`,
		successor, holderID); err != nil {
		return fmt.Errorf("record apply %s taking over stopped apply %d: %w", successor, holderID, err)
	}
	// The read-back locks the row so it reads the latest committed marker, as the
	// UPDATE did. A plain read inside the create's snapshot can predate a marker
	// another writer committed since, and would report an earlier successor's
	// stamp as unset.
	var stored string
	err := tx.QueryRowContext(ctx, `SELECT superseded_by FROM applies WHERE id = ? FOR UPDATE`, holderID).Scan(&stored)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("record apply %s taking over stopped apply %d: %w", successor, holderID, storage.ErrApplyNotFound)
	}
	if err != nil {
		return fmt.Errorf("read superseded_by of stopped apply %d taken over by apply %s: %w", holderID, successor, err)
	}
	if stored == "" {
		return fmt.Errorf("record apply %s taking over stopped apply %d: the marker is still unset after the write", successor, holderID)
	}
	return nil
}

// verifyExpectedLockIntent locks and validates the webhook apply intent in the
// same transaction that inserts the apply. This closes the gap where a
// same-owner rollback can replace pending_plan_id after freshness validation
// but before the forward apply becomes durable.
func verifyExpectedLockIntent(ctx context.Context, tx *rebindTx, apply *storage.Apply) error {
	if apply.ExpectedLockOwner == "" {
		if apply.ExpectedPendingPlanID != "" {
			return fmt.Errorf("verify lock intent for %s/%s: expected pending plan ID set without an expected lock owner", apply.Database, apply.DatabaseType)
		}
		return nil
	}

	// An empty ExpectedPendingPlanID is a real observed intent, not a missing
	// one: it matches only a lock whose pending_plan_id is unset (the column is
	// NOT NULL DEFAULT ''), so an unpinned lock that a rollback re-pins mid-flight
	// still fails this check.
	database := storage.CanonicalKey(apply.Database)
	databaseType := storage.CanonicalKey(apply.DatabaseType)
	var lockID int64
	err := tx.QueryRowContext(ctx, `
		SELECT id
		FROM locks
		WHERE database_name = ? AND database_type = ? AND owner = ? AND pending_plan_id = ?
		FOR UPDATE
	`, database, databaseType, apply.ExpectedLockOwner, apply.ExpectedPendingPlanID).Scan(&lockID)
	if errors.Is(err, sql.ErrNoRows) {
		return storage.ErrLockIntentChanged
	}
	if err != nil {
		return fmt.Errorf("verify lock intent for %s/%s: %w", apply.Database, apply.DatabaseType, err)
	}
	apply.LockID = lockID
	return nil
}

// refuseConsumedRollbackPlan refuses an apply confirmed from a lock-pinned
// rollback plan when that plan already produced an apply. A rollback plan runs
// once (ST-2), and the pin stays on the lock after its apply is stored, so the
// refusal has to happen here, in the transaction that inserts the apply. It
// runs after verifyExpectedLockIntent has locked the pinned lock row, so two
// confirms of one plan take turns: the second reads the first one's apply,
// whatever state that apply has reached by then. The read is a locking read
// so it sees the latest committed apply rather than an older snapshot.
func refuseConsumedRollbackPlan(ctx context.Context, tx *rebindTx, apply *storage.Apply) error {
	if !strings.HasPrefix(apply.ExpectedPendingPlanID, storage.RollbackPendingPlanPrefix) {
		return nil
	}
	var existing string
	err := tx.QueryRowContext(ctx, `
		SELECT apply_identifier
		FROM applies
		WHERE plan_id = ?
		ORDER BY id
		LIMIT 1
		FOR UPDATE
	`, apply.PlanID).Scan(&existing)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("check whether rollback plan %d already produced an apply before creating apply %s: %w", apply.PlanID, apply.ApplyIdentifier, err)
	}
	return fmt.Errorf("create apply %s: rollback plan %d already ran as apply %s: %w", apply.ApplyIdentifier, apply.PlanID, existing, storage.ErrRollbackPlanAlreadyApplied)
}

// pinRecordedLock locks the lock row an apply records as its lock, in the
// transaction that inserts the apply, so a release that checks for applies
// recording the row before it deletes it either sees this apply or deletes
// the row first and makes this create refuse. An apply with an expected lock
// owner already locked its row in verifyExpectedLockIntent, and an apply that
// records no lock has no row to pin.
//
// It returns ErrLockNotFound when no lock is held for the apply's database
// any more, and ErrLockReplaced when a different lock row holds it.
func pinRecordedLock(ctx context.Context, tx *rebindTx, apply *storage.Apply) error {
	if apply.ExpectedLockOwner != "" || apply.LockID == 0 {
		return nil
	}
	database := storage.CanonicalKey(apply.Database)
	databaseType := storage.CanonicalKey(apply.DatabaseType)
	var lockID int64
	err := tx.QueryRowContext(ctx, `
		SELECT id
		FROM locks
		WHERE id = ? AND database_name = ? AND database_type = ?
		FOR UPDATE
	`, apply.LockID, database, databaseType).Scan(&lockID)
	if err == nil {
		return nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("lock row %d recorded by apply %s for %s/%s: %w", apply.LockID, apply.ApplyIdentifier, apply.Database, apply.DatabaseType, err)
	}
	var currentID int64
	err = tx.QueryRowContext(ctx, `
		SELECT id FROM locks WHERE database_name = ? AND database_type = ?
	`, database, databaseType).Scan(&currentID)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("apply %s records lock row %d for %s/%s, which was released: %w",
			apply.ApplyIdentifier, apply.LockID, apply.Database, apply.DatabaseType, storage.ErrLockNotFound)
	}
	if err != nil {
		return fmt.Errorf("read the lock for %s/%s after apply %s found its lock row %d gone: %w",
			apply.Database, apply.DatabaseType, apply.ApplyIdentifier, apply.LockID, err)
	}
	return fmt.Errorf("apply %s records lock row %d for %s/%s, which lock row %d replaced: %w",
		apply.ApplyIdentifier, apply.LockID, apply.Database, apply.DatabaseType, currentID, storage.ErrLockReplaced)
}

func insertApplyTasksAndOperations(ctx context.Context, tx *rebindTx, identity identityInserter, classifier ErrorClassifier, apply *storage.Apply, applyID int64, tasks []*storage.Task, operations []*storage.ApplyOperation) error {
	// Operations are inserted BEFORE tasks so each task can be persisted
	// with the apply_operation_id of the operation it belongs to. Today
	// the config layer hard-blocks multi-entry deployments so there is
	// always exactly one operation per apply, and all tasks are linked
	// to it. When the multi-entry block is lifted and apply-create fans
	// tasks out per-operation, the per-task mapping needs to be encoded
	// by the caller (see the multi-op guard below).
	for _, op := range operations {
		op.ApplyID = applyID
		if _, err := insertApplyOperation(ctx, tx, identity, classifier, op); err != nil {
			return fmt.Errorf("insert apply_operation (deployment=%s) for apply %s: %w", op.Deployment, apply.ApplyIdentifier, err)
		}
	}

	// tasks.apply_operation_id is indexed but not a foreign key, so the
	// store must validate the link itself: any non-nil ApplyOperationID
	// MUST point at one of the apply_operations rows just inserted above.
	// Without this check a caller could persist an arbitrary or zero id
	// and silently break per-operation task scoping once the operator
	// claim loop comes online.
	insertedOpIDs := make(map[int64]struct{}, len(operations))
	for _, op := range operations {
		insertedOpIDs[op.ID] = struct{}{}
	}

	switch {
	case len(tasks) == 0:
		// no tasks; nothing to link.
	case len(operations) == 0:
		// No operations supplied; any pre-populated ApplyOperationID is
		// invalid because there is no row it can reference for this apply.
		for _, task := range tasks {
			if task.ApplyOperationID != nil {
				return fmt.Errorf("create apply %s: task %s has apply_operation_id=%d but apply has no operations", apply.ApplyIdentifier, task.TaskIdentifier, *task.ApplyOperationID)
			}
		}
	case len(operations) == 1:
		// Single-operation apply: link every task to the lone operation
		// unless the caller already supplied an explicit value. An explicit
		// value still has to match the inserted operation.
		for _, task := range tasks {
			if task.ApplyOperationID == nil {
				task.ApplyOperationID = &operations[0].ID
				continue
			}
			if _, ok := insertedOpIDs[*task.ApplyOperationID]; !ok {
				return fmt.Errorf("create apply %s: task %s apply_operation_id=%d does not match any inserted operation for this apply", apply.ApplyIdentifier, task.TaskIdentifier, *task.ApplyOperationID)
			}
		}
	case len(operations) > 1:
		// Multi-operation apply: caller MUST decide which operation each
		// task belongs to and pre-populate task.ApplyOperationID. Silently
		// assigning every task to operations[0] would lock in a wrong
		// mapping the moment multi-entry deployments are unblocked.
		for _, task := range tasks {
			if task.ApplyOperationID == nil {
				return fmt.Errorf("create apply %s: task %s missing apply_operation_id (apply has %d operations, so the caller must encode the per-task mapping)", apply.ApplyIdentifier, task.TaskIdentifier, len(operations))
			}
			if _, ok := insertedOpIDs[*task.ApplyOperationID]; !ok {
				return fmt.Errorf("create apply %s: task %s apply_operation_id=%d does not match any inserted operation for this apply", apply.ApplyIdentifier, task.TaskIdentifier, *task.ApplyOperationID)
			}
		}
	}

	for _, task := range tasks {
		task.ApplyID = applyID
		taskID, err := insertTask(ctx, tx, identity, task)
		if err != nil {
			return fmt.Errorf("insert task %s for apply %s: %w", task.TaskIdentifier, apply.ApplyIdentifier, err)
		}
		task.ID = taskID
	}
	return nil
}

// needsTasksToBeDrivable reports whether an operation has to carry tasks for a
// drive to have work to claim. A group_finalizer rebuilds its work from the
// plan, and an operation stored already terminal is never claimed at all, so
// neither can strand a driver by arriving empty.
func needsTasksToBeDrivable(op *storage.ApplyOperation) bool {
	if op.OperationKind == storage.ApplyOperationKindGroupFinalizer {
		return false
	}
	return !state.IsApplyOperationTerminal(op.State)
}

func insertApplyGroupedOperations(ctx context.Context, tx *rebindTx, identity identityInserter, classifier ErrorClassifier, apply *storage.Apply, applyID int64, groups []*storage.ApplyOperationWithTasks) error {
	if len(groups) == 0 {
		return fmt.Errorf("create apply %s: grouped operations are empty", apply.ApplyIdentifier)
	}
	for _, group := range groups {
		deployment := ""
		if group != nil && group.Operation != nil {
			deployment = group.Operation.Deployment
		}
		if group == nil {
			return fmt.Errorf("create apply %s deployment %s: grouped operation is nil", apply.ApplyIdentifier, deployment)
		}
		if group.Operation == nil {
			return fmt.Errorf("create apply %s deployment %s: grouped operation is missing its operation row", apply.ApplyIdentifier, deployment)
		}
		// A group_finalizer carries no tasks — it applies namespace-level work
		// reconstructed from the plan at drive time. A rollout member whose own
		// plan found nothing to change carries none either, and is recorded
		// already terminal so the apply covers every member it addressed.
		// Every other work operation must have at least one task, so an
		// operation-scoped drive fails closed on bad scoping rather than
		// claiming work it cannot find.
		if len(group.Tasks) == 0 && needsTasksToBeDrivable(group.Operation) {
			return fmt.Errorf("create apply %s deployment %s: grouped work operation has no tasks", apply.ApplyIdentifier, deployment)
		}

		group.Operation.ApplyID = applyID
		if _, err := insertApplyOperation(ctx, tx, identity, classifier, group.Operation); err != nil {
			return fmt.Errorf("insert apply_operation (deployment=%s) for apply %s: %w", group.Operation.Deployment, apply.ApplyIdentifier, err)
		}
		for _, task := range group.Tasks {
			if task == nil {
				return fmt.Errorf("create apply %s deployment %s: grouped operation has a nil task", apply.ApplyIdentifier, group.Operation.Deployment)
			}
			task.ApplyID = applyID
			task.ApplyOperationID = &group.Operation.ID
			taskID, err := insertTask(ctx, tx, identity, task)
			if err != nil {
				return fmt.Errorf("insert task %s for apply %s deployment %s: %w", task.TaskIdentifier, apply.ApplyIdentifier, group.Operation.Deployment, err)
			}
			task.ID = taskID
		}
	}
	return nil
}

// Get returns an apply by ID, or nil if not found.
func (s *applyStore) Get(ctx context.Context, id int64) (*storage.Apply, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT `+applyColumns+`
		FROM applies
		WHERE id = ?
	`, id)

	return scanApply(row)
}

// GetByApplyIdentifier returns an apply by apply_identifier, or nil if not found.
func (s *applyStore) GetByApplyIdentifier(ctx context.Context, applyIdentifier string) (*storage.Apply, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT `+applyColumns+`
		FROM applies
		WHERE apply_identifier = ?
	`, applyIdentifier)

	return scanApply(row)
}

// GetByIdempotencyKey returns the apply stamped with the given idempotency key,
// or nil if none exists. An empty key returns nil without querying: NULL keys
// are not deduplicated, so an empty lookup would never match a real dispatch.
func (s *applyStore) GetByIdempotencyKey(ctx context.Context, idempotencyKey string) (*storage.Apply, error) {
	if idempotencyKey == "" {
		return nil, nil
	}
	row := s.db.QueryRowContext(ctx, `
		SELECT `+applyColumns+`
		FROM applies
		WHERE idempotency_key = ?
	`, idempotencyKey)

	return scanApply(row)
}

// GetByPlan returns the apply for a plan_id, or nil if not found.
func (s *applyStore) GetByPlan(ctx context.Context, planID int64) (*storage.Apply, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT `+applyColumns+`
		FROM applies
		WHERE plan_id = ?
		ORDER BY id
		LIMIT 1
	`, planID)

	return scanApply(row)
}

// GetByLock returns applies for a lock (0-2: staging + production).
func (s *applyStore) GetByLock(ctx context.Context, lockID int64) ([]*storage.Apply, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+applyColumns+`
		FROM applies
		WHERE lock_id = ?
		ORDER BY created_at DESC
	`, lockID)
	if err != nil {
		return nil, fmt.Errorf("query applies for lock %d: %w", lockID, err)
	}
	defer utils.CloseAndLog(rows)

	return scanApplies(rows)
}

// GetByLockAndPendingPlan returns the applies created on a lock against a
// pending plan pin. It reads through idx_lock_id: a lock row holds only the
// applies one pull request made while it held the lock, so the pin is
// filtered from a handful of rows rather than needing an index of its own.
func (s *applyStore) GetByLockAndPendingPlan(ctx context.Context, lockID int64, pendingPlanID string) ([]*storage.Apply, error) {
	if pendingPlanID == "" {
		return nil, fmt.Errorf("query applies for lock %d by pending plan: pending plan ID is required", lockID)
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+applyColumns+`
		FROM applies
		WHERE lock_id = ? AND expected_pending_plan_id = ?
		ORDER BY created_at DESC, id DESC
	`, lockID, pendingPlanID)
	if err != nil {
		return nil, fmt.Errorf("query applies for lock %d created against pending plan %s: %w", lockID, pendingPlanID, err)
	}
	defer utils.CloseAndLog(rows)

	return scanApplies(rows)
}

// Update updates apply state and fields.
func (s *applyStore) Update(ctx context.Context, apply *storage.Apply) error {
	canonicalizeApplyIdentity(apply)
	canonicalizeApplyState(apply)

	// A drive that holds only an operation lease must never write the parent
	// applies row directly: under fan-out the parent state is owned solely by
	// the rollout projection (UpdateDerivedState). A single-operation drive
	// still carries the parent apply lease alongside the operation lease, so it
	// keeps the direct-write path; only an operation-lease-only context is
	// refused here.
	if _, hasOpLease := storage.OperationLeaseFromContext(ctx); hasOpLease {
		if _, hasApplyLease := storage.ApplyLeaseFromContext(ctx); !hasApplyLease {
			return fmt.Errorf("operation lease does not authorize a direct update of apply %d, because the rollout projection owns parent state: %w", apply.ID, storage.ErrApplyLeaseLost)
		}
	}

	lease, hasLease, err := applyLeaseFromContext(ctx, apply.ID)
	if err != nil {
		return err
	}
	// The whole write retries on a transient conflict. On PostgreSQL a writer
	// that finishes the apply after this transaction's snapshot surfaces as a
	// serialization failure rather than as a row the guard refused; the retry
	// takes a fresh snapshot, sees the finished row, and refuses it as such.
	return withLockRetry(ctx, s.classifier, fmt.Sprintf("update apply %d", apply.ID), func() error {
		return s.updateOnce(ctx, apply, lease, hasLease)
	})
}

// updateOnce runs one attempt of Update in its own transaction.
func (s *applyStore) updateOnce(ctx context.Context, apply *storage.Apply, lease storage.ApplyLease, hasLease bool) error {
	var err error
	finishSelected := s.events.selectsApplyFinish(apply)
	lockTarget := isActiveApplyState(apply.State)
	database, dbType, environment, deployment := apply.Database, apply.DatabaseType, apply.Environment, apply.Deployment
	if lockTarget && (!hasApplyTarget(database, dbType, environment) || deployment == "") {
		database, dbType, environment, deployment, err = applyTargetForUpdate(ctx, s.db, apply)
		if err != nil {
			return err
		}
	}

	shouldLockTarget := lockTarget && hasApplyTarget(database, dbType, environment)
	var writeTx *applyWriteTx
	if shouldLockTarget {
		writeTx, err = beginApplyTargetWriteTx(ctx, s.db, s.locker, "update apply", database, dbType, environment)
		if err != nil {
			return err
		}
	} else {
		writeTx, err = beginApplyWriteTx(ctx, s.db, "update apply")
		if err != nil {
			return err
		}
	}
	defer writeTx.close(ctx, "update apply")

	if shouldLockTarget {
		deployments, err := operationDeploymentsForApply(ctx, writeTx.tx, apply.ID)
		if err != nil {
			return err
		}
		deployments = append(deployments, deployment)
		if err := checkNoActiveApplyForTargets(ctx, writeTx.tx, s.dialect, database, dbType, environment, deployments, apply.ID); err != nil {
			return err
		}
	}

	optionsUpdate := ""
	args := []any{
		apply.State, storedMessage(ctx, "applies.error_message", apply.ErrorMessage, apply.LogAttrs),
		apply.ExternalID,
	}
	if len(apply.Options) > 0 {
		optionsUpdate = ", options = ?"
		args = append(args, string(apply.Options))
	}
	args = append(args, apply.StartedAt, apply.CompletedAt, apply.ID)
	leasePredicate := ""
	if hasLease {
		leasePredicate = " AND lease_token = ?"
		args = append(args, lease.Token)
	}
	// A finished apply stays finished whoever writes it, and a settled outcome
	// keeps the outcome it recorded. The guard is evaluated against the stored
	// row, so a caller holding an in-memory copy from before another writer
	// finished the apply can neither hand it back to a driver nor overwrite
	// what it recorded.
	finishedPredicate := ""
	guardPredicate, guardArgs, finishedGuarded := finishedApplyGuardPredicate("state", apply.State)
	if finishedGuarded {
		finishedPredicate = " AND " + guardPredicate
		args = append(args, guardArgs...)
	}

	// The recovery budget (attempt) is deliberately not written here. It is
	// owned by the insert at create time and by the claim transition's atomic
	// attempt + 1: a driver's in-memory copy goes stale the moment the stored
	// budget is adjusted out-of-band mid-drive, and persisting it absolutely
	// would silently reset that adjustment and re-open expired recovery.
	statement := fmt.Sprintf(`
		UPDATE applies
		SET state = ?, error_message = ?,
		    external_id = ?%s, started_at = ?, completed_at = ?, updated_at = NOW()
		WHERE id = ?%s%s
	`, optionsUpdate, leasePredicate, finishedPredicate)

	// The first write matches a real terminal transition. An idempotent
	// write still uses the original statement to preserve its other updates.
	var result sql.Result
	var terminalTransition bool
	if finishSelected {
		result, err = writeTx.tx.ExecContext(ctx, statement+" AND state <> ?", append(args, apply.State)...)
		if err != nil {
			return fmt.Errorf("update apply %d: %w", apply.ID, err)
		}
		rows, err := result.RowsAffected()
		if err != nil {
			return fmt.Errorf("read apply update rows affected for apply %d: %w", apply.ID, err)
		}
		terminalTransition = rows > 0
	}
	if !terminalTransition {
		result, err = writeTx.tx.ExecContext(ctx, statement, args...)
		if err != nil {
			return fmt.Errorf("update apply %d: %w", apply.ID, err)
		}
	}
	if hasLease || finishedGuarded {
		rows, err := result.RowsAffected()
		if err != nil {
			return fmt.Errorf("read apply update rows affected for apply %d: %w", apply.ID, err)
		}
		if rows == 0 {
			// A lost lease outranks a refusal from the finished-apply guard:
			// the caller no longer owns the apply at all, which is the cause it
			// needs to act on.
			if hasLease {
				if err := ensureApplyLeaseStillOwned(ctx, writeTx.tx, lease); err != nil {
					return err
				}
			}
			if finishedGuarded {
				if err := ensureFinishedApplyGuardHeld(ctx, writeTx.tx, apply); err != nil {
					return err
				}
			}
		}
	}
	var settled settledOperation
	if lease, ok := settlesLeasedOperation(ctx, apply.ID, apply.State); ok {
		settled, err = settleLeasedOperationWithApply(ctx, writeTx.tx, lease, apply.LogAttrs)
		if err != nil {
			return err
		}
	}
	if err := writeTx.commit(); err != nil {
		return fmt.Errorf("commit update apply %d: %w", apply.ID, err)
	}
	if settled.finishSelected(s.events) {
		s.events.finishOperation(ctx, apply.ID, settled.attempt, state.ApplyOperation.Completed)
	}
	if terminalTransition {
		s.events.finishApply(ctx, apply.ID, apply.State, true)
	}
	return nil
}

// settledOperation describes the operation row a single-operation drive
// settled in the same transaction as its apply's outcome.
type settledOperation struct {
	attempt *storage.OperationChangeAttempt
	// finishes reports that the write closed the attempt the drive opened, so
	// it is the operation's finish rather than a rewrite of an earlier one.
	finishes bool
}

// finishSelected reports whether the settle owes an operation finish event.
func (o settledOperation) finishSelected(events *changeEventRecorder) bool {
	return o.finishes && events != nil && events.sender.Selects(changeevents.OperationFinished)
}

// settlesLeasedOperation reports whether a write of outcome to applyID also
// settles the operation the drive holds. Only a single-operation drive holds
// the apply lease and the operation lease together; a rollout member holds
// only its operation lease and leaves the parent to the projection.
//
// Only completed settles the operation early. It is the one outcome that
// proves the engine finished the work: a failed or cancelled apply can be
// recorded while the engine is still being halted, and the target stays
// reserved until the drive records the operation's outcome after that halt.
func settlesLeasedOperation(ctx context.Context, applyID int64, outcome string) (storage.OperationLease, bool) {
	if !state.IsState(outcome, state.Apply.Completed) {
		return storage.OperationLease{}, false
	}
	applyLease, hasApplyLease := storage.ApplyLeaseFromContext(ctx)
	if !hasApplyLease || applyLease.ApplyID != applyID {
		return storage.OperationLease{}, false
	}
	lease, hasOperationLease := storage.OperationLeaseFromContext(ctx)
	if !hasOperationLease || !lease.Valid() || lease.ApplyID != applyID {
		return storage.OperationLease{}, false
	}
	return lease, true
}

// settleLeasedOperationWithApply settles the operation row a single-operation
// drive holds, in the transaction that records its apply as completed.
//
// A single-operation drive records the outcome on the apply first and on its
// operation only after it returns, which can be seconds later. A terminal
// apply keeps its targets reserved while any operation is in progress, so a
// follow-up apply admitted in that window would be refused although nothing is
// running. Writing both rows in one transaction leaves no window.
//
// The write is fenced on the operation lease. A row the drive no longer holds
// is left to whoever holds it now, and a row already settled keeps the
// outcome it recorded. Neither refuses the apply write, which the apply lease
// already authorized. The drive's own later write of the same outcome stays
// idempotent.
//
// The caller has established, through settlesLeasedOperation, that the apply
// completed, so the row is written with the operation's own completed state
// rather than the caller's spelling of it.
func settleLeasedOperationWithApply(ctx context.Context, q queryExecer, lease storage.OperationLease, logAttrs func() []any) (settledOperation, error) {
	completed := state.ApplyOperation.Completed
	var current string
	var storedAttempt int
	err := q.QueryRowContext(ctx, `
		SELECT state, attempt FROM apply_operations
		WHERE id = ? AND apply_id = ? AND lease_token = ?
		FOR UPDATE`, lease.OperationID, lease.ApplyID, lease.Token).Scan(&current, &storedAttempt)
	if errors.Is(err, sql.ErrNoRows) {
		slog.Warn("apply completed without its operation: the drive no longer holds the operation lease, so the operation is left to its current holder",
			append(logAttrs(), "apply_operation_id", lease.OperationID, "lease_owner", lease.Owner)...)
		return settledOperation{}, nil
	}
	if err != nil {
		return settledOperation{}, fmt.Errorf("lock leased apply_operation %d to settle it with its apply: %w", lease.OperationID, err)
	}
	if state.IsState(current, state.SettledApplyStates...) {
		// The triage identifiers can cost a query, so they are read only when
		// the line is written.
		if slog.Default().Enabled(ctx, slog.LevelDebug) {
			slog.Debug("leased operation already settled; it keeps the outcome it recorded",
				append(logAttrs(), "apply_operation_id", lease.OperationID, "operation_state", current)...)
		}
		return settledOperation{}, nil
	}

	if _, err := q.ExecContext(ctx, `
		UPDATE apply_operations
		SET state = ?, completed_at = COALESCE(completed_at, NOW()), updated_at = NOW()
		WHERE id = ? AND lease_token = ?`, completed, lease.OperationID, lease.Token); err != nil {
		return settledOperation{}, fmt.Errorf("settle leased apply_operation %d as %s with its apply: %w", lease.OperationID, completed, err)
	}
	slog.Info("settled the leased operation with its apply",
		append(logAttrs(), "apply_operation_id", lease.OperationID, "operation_state", completed, "previous_operation_state", current)...)

	attempt := storage.OperationChangeAttemptFromContext(ctx)
	return settledOperation{
		attempt:  attempt,
		finishes: closesOpenAttempt(attempt, lease.OperationID, current, storedAttempt),
	}, nil
}

// closesOpenAttempt reports whether settling an operation found in current
// state at storedAttempt closes the attempt this drive opened. It mirrors the
// fence writeOperationFinish puts on a drive's own outcome write: the attempt
// is this operation's, its dispatch was observed, and the row is still on that
// attempt and not already finished. A newly admitted retry can still carry the
// previous attempt's failed_retryable state.
func closesOpenAttempt(attempt *storage.OperationChangeAttempt, operationID int64, current string, storedAttempt int) bool {
	if attempt == nil || attempt.OperationID != operationID || !attempt.ObservedDispatch() {
		return false
	}
	if storedAttempt != attempt.Number-1 {
		return false
	}
	if !attempt.Retry && state.IsState(current, state.ApplyOperation.FailedRetryable) {
		return false
	}
	return true
}

// derivedStateUpdate renders the rollout projection's compare-and-swap over
// applies for the store's dialect, with guardPredicate appended to the
// id-and-expected-state match. The operation-lease guard joins the leased
// operation row, so its statement goes through the dialect's joined-UPDATE
// rendering; the other guards produce a portable single-table UPDATE. Both
// shapes render one SET list and address applies through the "a" alias, so
// guardPredicate qualifies apply columns with it. The four SET placeholders
// bind newState, errorMessage, startedAt and completedAt ahead of the
// predicate's. started_at is stamped only when it is still NULL so the
// projection can move the parent into an active state without ever rewinding
// a recorded start.
func derivedStateUpdate(dialect Dialect, joinLeasedOperation bool, guardPredicate string) string {
	assignments := []JoinedUpdateAssignment{
		{Column: "state", Expr: "?"},
		{Column: "error_message", Expr: "?"},
		{Column: "started_at", Expr: "COALESCE(a.started_at, ?)"},
		{Column: "completed_at", Expr: "?"},
		{Column: "updated_at", Expr: "NOW()"},
	}
	predicate := "a.id = ? AND a.state = ?" + guardPredicate
	if joinLeasedOperation {
		return dialect.JoinedUpdate("applies", "a", "apply_operations", "ao", "ao.apply_id = a.id", assignments, predicate)
	}
	sets := make([]string, len(assignments))
	for i, assignment := range assignments {
		sets[i] = assignment.Column + " = " + assignment.Expr
	}
	return "UPDATE applies a SET " + strings.Join(sets, ", ") + " WHERE " + predicate
}

// derivedStateGuard is the lease authorization for a rollout-projection write.
// query is the complete CAS UPDATE; it binds the projected values, then applyID
// and expectedState, then predicateArgs. ensureStillOwned re-checks ownership
// on a zero-rows result so the caller can fail closed on a lost lease (nil for
// an unguarded write).
type derivedStateGuard struct {
	query            string
	predicateArgs    []any
	ensureStillOwned func(ctx context.Context, db queryRower) error
}

// derivedStateGuardForContext selects how a UpdateDerivedState write is
// authorized. An operation lease takes precedence over the parent apply lease,
// mirroring taskStore.Update: a multi-operation drive advances the parent only
// through the projection, scoped to an operation that still holds its token and
// belongs to applyID. The apply-lease path keeps the single-operation behavior.
//
// The operation token lives on a different row from the one being written, so
// the operation-lease statement joins that row and checks it through
// LeaseTokenFence. A re-lease rotates the operation token and then writes the
// parent apply in the same transaction; a token check that did not lock the
// operation row would read it from the projection's snapshot, wait out the
// re-lease on the parent row, and pass against the token it had just replaced.
// The join binds the leased operation to the apply being written, so an
// operation that belongs to another apply cannot authorize the projection.
func derivedStateGuardForContext(ctx context.Context, dialect Dialect, applyID int64) (derivedStateGuard, error) {
	if opLease, ok := storage.OperationLeaseFromContext(ctx); ok {
		if !opLease.Valid() {
			return derivedStateGuard{}, fmt.Errorf("invalid operation lease for apply %d: %w", applyID, storage.ErrApplyLeaseLost)
		}
		if opLease.ApplyID != applyID {
			return derivedStateGuard{}, fmt.Errorf("operation lease for apply %d cannot write derived state for apply %d: %w", opLease.ApplyID, applyID, storage.ErrApplyLeaseLost)
		}
		return derivedStateGuard{
			query:         derivedStateUpdate(dialect, true, " AND ao.id = ? AND "+dialect.LeaseTokenFence("apply_operations", "ao", "id", "lease_token")),
			predicateArgs: []any{opLease.OperationID, opLease.Token},
			ensureStillOwned: func(ctx context.Context, db queryRower) error {
				return ensureOperationLeaseOwnsApply(ctx, db, opLease, applyID)
			},
		}, nil
	}

	lease, hasLease, err := applyLeaseFromContext(ctx, applyID)
	if err != nil {
		return derivedStateGuard{}, err
	}
	if hasLease {
		return derivedStateGuard{
			query:         derivedStateUpdate(dialect, false, " AND a.lease_token = ?"),
			predicateArgs: []any{lease.Token},
			ensureStillOwned: func(ctx context.Context, db queryRower) error {
				return ensureApplyLeaseStillOwned(ctx, db, lease)
			},
		}, nil
	}

	return derivedStateGuard{query: derivedStateUpdate(dialect, false, "")}, nil
}

// ensureOperationLeaseOwnsApply returns ErrApplyLeaseLost unless the operation
// row still holds the lease's token and still belongs to applyID, so a CAS that
// missed because the operation was reassigned (or rebound to another apply)
// fails closed instead of being read as a benign miss.
func ensureOperationLeaseOwnsApply(ctx context.Context, db queryRower, lease storage.OperationLease, applyID int64) error {
	var match int
	err := db.QueryRowContext(ctx, `
		SELECT 1
		FROM apply_operations
		WHERE id = ? AND apply_id = ? AND lease_token = ?
	`, lease.OperationID, applyID, lease.Token).Scan(&match)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("operation lease for apply_operation %d (apply %d) is no longer current: %w", lease.OperationID, applyID, storage.ErrApplyLeaseLost)
	}
	if err != nil {
		return fmt.Errorf("verify operation lease for apply_operation %d (apply %d): %w", lease.OperationID, applyID, err)
	}
	return nil
}

// UpdateDerivedState compare-and-swaps the rollout-projected applies.state.
// It writes only the fields owned by the projection and only when the row still
// holds expectedState, so a stale projection cannot clobber a newer state a
// sibling drive already wrote. A lost lease fails closed with an error; a CAS
// miss (state no longer matches) returns swapped=false so the caller can skip
// side-effects and reconcile on the next poll.
func (s *applyStore) UpdateDerivedState(ctx context.Context, applyID int64, expectedState, newState, errorMessage string, startedAt, completedAt *time.Time) (bool, error) {
	guard, err := derivedStateGuardForContext(ctx, s.dialect, applyID)
	if err != nil {
		return false, err
	}
	swap := derivedStateSwap{applyID: applyID, expectedState: expectedState, newState: newState,
		errorMessage: errorMessage, startedAt: startedAt, completedAt: completedAt}

	lease, settles := settlesLeasedOperation(ctx, applyID, newState)
	if !settles || state.IsState(expectedState, newState) {
		swapped, err := s.compareAndSwapDerivedState(ctx, s.db, guard, swap)
		if err != nil || !swapped {
			return swapped, err
		}
		if !state.IsState(expectedState, newState) {
			s.events.finishApply(ctx, applyID, newState, false)
		}
		return true, nil
	}

	// A single-operation drive completing its apply settles its operation in
	// the same transaction, so the apply never reads completed while its one
	// operation still reads in progress.
	var swapped bool
	var settled settledOperation
	err = withLockRetry(ctx, s.classifier, fmt.Sprintf("update derived state of apply %d", applyID), func() error {
		swapped, settled = false, settledOperation{}
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return fmt.Errorf("begin derived state update of apply %d: %w", applyID, err)
		}
		defer rollbackTx(ctx, tx, "update derived apply state")
		swapped, err = s.compareAndSwapDerivedState(ctx, tx, guard, swap)
		if err != nil || !swapped {
			return err
		}
		settled, err = settleLeasedOperationWithApply(ctx, tx, lease, func() []any { return derivedApplyLogAttrs(ctx, tx, applyID) })
		if err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("commit derived state update of apply %d: %w", applyID, err)
		}
		return nil
	})
	if err != nil || !swapped {
		return swapped, err
	}
	if settled.finishSelected(s.events) {
		s.events.finishOperation(ctx, applyID, settled.attempt, state.ApplyOperation.Completed)
	}
	s.events.finishApply(ctx, applyID, newState, false)
	return true, nil
}

// derivedStateSwap is one compare-and-swap of an apply's projected state.
type derivedStateSwap struct {
	applyID                 int64
	expectedState, newState string
	errorMessage            string
	startedAt, completedAt  *time.Time
}

// derivedApplyLogAttrs reads the triage identifiers of an apply the projection
// writes by row ID, for a log line on a path that holds no apply copy.
func derivedApplyLogAttrs(ctx context.Context, q queryRower, applyID int64) []any {
	var identifier, database, environment string
	err := q.QueryRowContext(ctx, `SELECT apply_identifier, database_name, environment FROM applies WHERE id = ?`, applyID).
		Scan(&identifier, &database, &environment)
	if err != nil {
		return []any{"apply_lookup_error", err}
	}
	return []any{"apply_id", identifier, "database", database, "environment", environment}
}

// compareAndSwapDerivedState runs one projection compare-and-swap on q and
// reports whether it swapped. See UpdateDerivedState.
func (s *applyStore) compareAndSwapDerivedState(ctx context.Context, q queryExecer, guard derivedStateGuard, swap derivedStateSwap) (bool, error) {
	applyID, expectedState, newState := swap.applyID, swap.expectedState, swap.newState
	args := []any{newState, storedMessage(ctx, "applies.error_message", swap.errorMessage, nil), swap.startedAt, swap.completedAt, applyID, expectedState}
	args = append(args, guard.predicateArgs...)

	result, err := q.ExecContext(ctx, guard.query, args...)
	if err != nil {
		return false, fmt.Errorf("compare-and-swap derived apply state for apply %d (%q -> %q): %w", applyID, expectedState, newState, err)
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("read derived apply state rows affected for apply %d: %w", applyID, err)
	}
	if rows > 0 {
		return true, nil
	}

	// Zero rows. A leased caller must distinguish a lost lease (fail closed) from
	// a benign CAS outcome: the former is an ownership change the caller must
	// surface, the latter is reconciled on the next poll.
	if guard.ensureStillOwned != nil {
		if err := guard.ensureStillOwned(ctx, q); err != nil {
			return false, err
		}
	}

	// Under production changed-rows semantics an UPDATE that touches a matching
	// row but leaves every column unchanged reports zero rows. That only happens
	// when the projection is a no-op (newState == expectedState and the other
	// projected fields already hold their target), so a re-read distinguishes
	// "row still holds expectedState" (idempotent swap) from a genuine CAS miss
	// where another drive already advanced the state. When newState differs from
	// expectedState a matching row would have changed, so zero rows is always a
	// miss and no re-read is needed.
	if !state.IsState(newState, expectedState) {
		return false, nil
	}
	var currentState string
	err = q.QueryRowContext(ctx, `SELECT state FROM applies WHERE id = ?`, applyID).Scan(&currentState)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("re-read derived apply state for apply %d: %w", applyID, err)
	}
	return state.IsState(currentState, expectedState), nil
}

// GetInProgress returns all applies in non-terminal states.
// Note: For recovery, use ClaimApplyByID which handles locking and heartbeat staleness.
func (s *applyStore) GetInProgress(ctx context.Context) ([]*storage.Apply, error) {
	statePredicate, args := nonTerminalApplyStatePredicate("state")
	rows, err := s.db.QueryContext(ctx, fmt.Sprintf(`
		SELECT `+applyColumns+`
		FROM applies
		WHERE %s
		ORDER BY created_at DESC
	`, statePredicate), args...)
	if err != nil {
		return nil, fmt.Errorf("query in-progress applies: %w", err)
	}
	defer utils.CloseAndLog(rows)

	return scanApplies(rows)
}

// GetUnsettled returns all applies in unsettled states: the non-terminal ones
// and the stopped ones a driver may still claim.
func (s *applyStore) GetUnsettled(ctx context.Context) ([]*storage.Apply, error) {
	statePredicate, args := unsettledApplyStatePredicate("state")
	rows, err := s.db.QueryContext(ctx, fmt.Sprintf(`
		SELECT `+applyColumns+`
		FROM applies
		WHERE %s
		ORDER BY created_at DESC
	`, statePredicate), args...)
	if err != nil {
		return nil, fmt.Errorf("query unsettled applies: %w", err)
	}
	defer utils.CloseAndLog(rows)

	return scanApplies(rows)
}

// FindStuckPendingApplies returns pending applies older than olderThan that
// carry child rows — the child-rows arm of the claim predicate (see
// ClaimApplyByID), so every row returned is one a driver should already have
// claimed. It is a read-only diagnostic (no lease, no FOR UPDATE): apply
// creation rejects a
// second active apply for the same target instead of queuing it, so a pending
// apply this old is never legitimately waiting its turn. Ordered oldest first
// (with an id tiebreak so same-second rows are stable) and capped at limit; a
// non-positive limit means no cap.
func (s *applyStore) FindStuckPendingApplies(ctx context.Context, olderThan time.Duration, limit int) ([]*storage.Apply, error) {
	cutoffMicros := max(olderThan.Microseconds(), 0)
	cutoff := s.dialect.RelativeTime(TimestampPrecisionDefault, BeforeCurrentTime, LiteralIntervalAmount(uint64(cutoffMicros)), IntervalMicrosecond)

	// The column list and cutoff are trusted internal fragments; concatenate
	// them directly rather than through a format string so a stray % can never
	// corrupt the SQL.
	query := `
		SELECT ` + applyColumnsForApplyAlias + `
		FROM applies a
		WHERE a.state = ?
			AND a.created_at < ` + cutoff + `
			AND (
				EXISTS (SELECT 1 FROM tasks t WHERE t.apply_id = a.id)
				OR EXISTS (SELECT 1 FROM apply_operations ao WHERE ao.apply_id = a.id)
			)
		ORDER BY a.created_at, a.id`
	if limit > 0 {
		query += fmt.Sprintf("\n\t\tLIMIT %d", limit)
	}

	rows, err := s.db.QueryContext(ctx, query, state.Apply.Pending)
	if err != nil {
		return nil, fmt.Errorf("query stuck pending applies older than %s: %w", olderThan, err)
	}
	defer utils.CloseAndLog(rows)

	return scanApplies(rows)
}

// recentAppliesWhere builds the WHERE predicates and args shared by the
// recent-apply list and count queries, so both views agree on which applies a
// filter selects.
func recentAppliesWhere(filter storage.RecentAppliesFilter) ([]string, []any) {
	filter.Environment = storage.CanonicalKey(filter.Environment)
	filter.Database = storage.CanonicalKey(filter.Database)

	var where []string
	var args []any
	if filter.Environment != "" {
		where = append(where, "environment = ?")
		args = append(args, filter.Environment)
	}
	if filter.Database != "" {
		where = append(where, "database_name = ?")
		args = append(args, filter.Database)
	}
	if filter.Deployment != "" {
		where = append(where, `(deployment = ? OR EXISTS (
			SELECT 1
			FROM apply_operations ao
			WHERE ao.apply_id = applies.id AND ao.deployment = ?
		))`)
		args = append(args, filter.Deployment, filter.Deployment)
	}
	if len(filter.States) > 0 {
		where = append(where, fmt.Sprintf("state IN (%s)", placeholders(len(filter.States))))
		args = append(args, stringArgs(filter.States)...)
	}
	if filter.ActiveOnly {
		terminal := terminalApplyStates()
		where = append(where, fmt.Sprintf("state NOT IN (%s)", placeholders(len(terminal))))
		args = append(args, stringArgs(terminal)...)
	}
	if filter.FinishedOnly {
		terminal := terminalApplyStates()
		where = append(where, fmt.Sprintf("state IN (%s)", placeholders(len(terminal))))
		args = append(args, stringArgs(terminal)...)
	}
	if !filter.UpdatedSince.IsZero() {
		activity, activityArgs := recentAppliesLastActivity(filter)
		where = append(where, activity+" >= ?")
		args = append(args, activityArgs...)
		args = append(args, filter.UpdatedSince)
	}
	return where, args
}

// recentAppliesLastActivity is the most recent activity on an apply, across the
// apply row and its operation rows. The status list's time window bounds on it.
//
// updated_at is the lease heartbeat a driver refreshes on every tick, so it
// tracks work in flight rather than when the apply was requested. Creation time
// does not: a window on it would drop a copy that has run for days while it is
// still the one schema change touching a production table, while the summary
// counts would still report it as running.
//
// The operation rows have to be part of the window because an operation-scoped
// drive is refused a parent heartbeat by design: parent liveness belongs to the
// parent lease, so a fanned-out apply advances apply_operations.updated_at every
// tick while applies.updated_at stays frozen at its last parent state change.
// Windowing on the apply row alone would drop exactly the multi-deployment
// rollout that is still copying rows.
//
// GREATEST keeps whichever row moved last, so an apply whose own state changed
// after its operations went quiet is still windowed on its own timestamp.
//
// Under a deployment filter the operation half is scoped to that deployment, so
// the view answers for the deployment an operator asked about: a rollout whose
// operation elsewhere is still heartbeating reads as quiet here, matching the
// per-deployment state the same row renders.
func recentAppliesLastActivity(filter storage.RecentAppliesFilter) (string, []any) {
	var scope string
	var args []any
	if filter.Deployment != "" {
		scope = " AND ao.deployment = ?"
		args = append(args, filter.Deployment)
	}
	return `GREATEST(
		applies.updated_at,
		COALESCE((
			SELECT MAX(ao.updated_at)
			FROM apply_operations ao
			WHERE ao.apply_id = applies.id` + scope + `
		), applies.updated_at)
	)`, args
}

// GetRecent returns applies matching the filter, newest first by when each was
// created, starting below filter.AfterID when it is set.
//
// The order is the row id, which never changes once an apply exists. That is
// what makes the list safe to page: an apply that starts, finishes, or is
// retried between two requests keeps its place, so a walk from the last apply
// of each page lists every matching apply once. A new apply takes a higher id
// and lands above every page already read. An order on state or activity would
// move applies across the page boundary mid-walk, skipping or repeating them.
// Callers that need in-flight work first ask for it separately with ActiveOnly.
func (s *applyStore) GetRecent(ctx context.Context, filter storage.RecentAppliesFilter) ([]*storage.Apply, error) {
	query := "SELECT " + applyColumns + " FROM applies"
	where, args := recentAppliesWhere(filter)
	if filter.AfterID > 0 {
		where = append(where, "id < ?")
		args = append(args, filter.AfterID)
	}
	if len(where) > 0 {
		query += " WHERE " + strings.Join(where, " AND ")
	}
	query += " ORDER BY id DESC LIMIT ?"
	args = append(args, filter.Limit)

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list recent applies (continuing after an earlier page: %t): %w", filter.AfterID > 0, err)
	}
	defer utils.CloseAndLog(rows)

	return scanApplies(rows)
}

// CountRecentByState returns how many applies match the filter, grouped by
// state. The filter's Limit is ignored: counts cover every matching row, so a
// summary over a window is not truncated by list pagination.
func (s *applyStore) CountRecentByState(ctx context.Context, filter storage.RecentAppliesFilter) (map[string]int, error) {
	query := "SELECT state, COUNT(*) FROM applies"
	where, args := recentAppliesWhere(filter)
	if len(where) > 0 {
		query += " WHERE " + strings.Join(where, " AND ")
	}
	query += " GROUP BY state"

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("count recent applies by state: %w", err)
	}
	defer utils.CloseAndLog(rows)

	counts := map[string]int{}
	for rows.Next() {
		var applyState string
		var count int
		if err := rows.Scan(&applyState, &count); err != nil {
			return nil, fmt.Errorf("scan recent apply state count: %w", err)
		}
		counts[applyState] = count
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate recent apply state counts: %w", err)
	}
	return counts, nil
}

// ClaimApplyByID atomically claims one specific apply by ID: a claim selects
// the row when it needs a driver — pending with persisted child rows; a stale
// active state whose heartbeat expired beyond the lease staleness window;
// recently failed_retryable with retry budget; pending, stopped, or
// waiting-for-deploy with a pending start control request; or stopped with a
// pending cancel control request (the drive delivers the cancel; the apply
// keeps its stopped state unless the cancel terminalizes it) — and rotates a
// fresh lease onto it (owner, token, heartbeat) in the same transaction. The
// operation-level claim loop calls this after claiming an apply_operations row
// to acquire the parent apply lease that lease-guarded writes (ResumeApply,
// MarkCompleted, Heartbeat) require. Returns nil when the apply does not
// exist, is locked by a peer (SKIP LOCKED), is not currently claimable —
// which includes a failed_retryable apply whose work another apply took over
// (superseded_by), excluded from automatic retry by the claim predicate — or,
// for a stopped apply with a pending start request, when the claim was refused
// because another active apply owns the target or because the apply was
// superseded (the start request is failed in either case; see
// persistApplyClaim).
//
// Resuming a stopped apply re-checks its target under the apply target lock,
// and that lock is taken before the apply row is locked, the order every write
// that checks the target reservation uses. The first claim attempt finds that
// the apply needs the lock and ends its transaction, releasing the row; the
// lock is then taken and the claim runs again under it. A claim that held the
// row while waiting for the lock could wait on a create that holds the lock and
// is stamping this apply as taken over (markTakenOver), while that create waits
// on the row.
func (s *applyStore) ClaimApplyByID(ctx context.Context, applyID int64, owner string) (*storage.Apply, error) {
	if owner == "" {
		return nil, fmt.Errorf("operator owner is required to claim apply %d: %w", applyID, storage.ErrApplyLeaseLost)
	}
	apply, outcome, err := s.claimApplyByIDOnce(ctx, applyID, owner, "")
	if err != nil {
		return nil, err
	}
	if outcome != claimNeedsTargetLock {
		return apply, nil
	}

	database, dbType, environment, _, err := applyTargetForUpdate(ctx, s.db, apply)
	if err != nil {
		return nil, err
	}
	conn, lockName, err := acquireApplyTargetLockConn(ctx, s.db, s.locker, database, dbType, environment)
	if err != nil {
		return nil, err
	}
	defer releaseApplyTargetLockConn(ctx, s.locker, conn, lockName, "claim stopped apply")

	apply, outcome, err = s.claimApplyByIDOnce(ctx, applyID, owner, lockName)
	if err != nil {
		return nil, err
	}
	if outcome == claimNeedsTargetLock {
		return nil, fmt.Errorf("claim stopped apply %d (%s) on %s/%s/%s: the claim still needs the apply target lock it holds", applyID, apply.ApplyIdentifier, database, dbType, environment)
	}
	return apply, nil
}

// claimApplyByIDOnce runs one claim attempt of ClaimApplyByID in its own
// transaction. heldTargetLock names the apply target lock the caller already
// holds, or is empty when it holds none. It returns the claimed apply only for
// an acquired claim; for claimNeedsTargetLock it returns the selected apply so
// the caller can take that apply's target lock, after this attempt's
// transaction has released the row.
func (s *applyStore) claimApplyByIDOnce(ctx context.Context, applyID int64, owner, heldTargetLock string) (*storage.Apply, claimOutcome, error) {
	// Read committed keeps concurrent SKIP LOCKED claims from taking next-key
	// range locks that can serialize drivers across otherwise independent targets.
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, claimLostRace, fmt.Errorf("begin claim apply %d transaction: %w", applyID, err)
	}
	defer rollbackTx(ctx, tx, "claim apply by id")

	activeStates := claimableApplyStates()
	activeStatePlaceholders := placeholders(len(activeStates))
	queryArgs := []any{applyID, state.Apply.Pending}
	queryArgs = append(queryArgs, stringArgs(activeStates)...)
	queryArgs = append(queryArgs, state.Apply.FailedRetryable, maxRecoveryAttempts, retryableRecoveryFreshnessDays)
	queryArgs = append(queryArgs,
		state.Apply.Pending,
		storage.ControlOperationStart, storage.ControlRequestPending)
	queryArgs = append(queryArgs,
		state.Apply.Stopped,
		storage.ControlOperationStart, storage.ControlRequestPending)
	queryArgs = append(queryArgs,
		state.Apply.WaitingForDeploy,
		storage.ControlOperationStart, storage.ControlRequestPending)
	queryArgs = append(queryArgs,
		state.Apply.Stopped,
		storage.ControlOperationCancel, storage.ControlRequestPending)

	staleClaimCutoff := s.dialect.RelativeTime(TimestampPrecisionDefault, BeforeCurrentTime, LiteralIntervalAmount(uint64(storage.ApplyLeaseStaleAfter.Microseconds())), IntervalMicrosecond)
	retryFreshnessCutoff := s.dialect.RelativeTime(TimestampPrecisionDefault, BeforeCurrentTime, ParameterIntervalAmount(), IntervalDay)

	// FOR UPDATE SKIP LOCKED prevents concurrent drivers from claiming the
	// same row.
	//
	// The pending clause requires child rows so a half-created apply is never
	// claimed. Creation dual-writes tasks and the apply_operations row in one
	// transaction, so either proves the create committed fully; a VSchema-only
	// apply carries an operation row but no tasks, so tasks alone would strand it.
	//
	// The retryable clause excludes an apply whose work another apply took over
	// (superseded_by): an automatic retry has no operator request behind it, so
	// there is nothing to refuse-and-fail inside the claim — the row must never
	// be selected. The stopped + pending start clause deliberately has no such
	// term: that claim must be admitted so it can fail the pending start request
	// with the reason instead of stranding it (see persistApplyClaim).
	//
	// The deferred-deploy start clause and the stopped + pending cancel clause
	// both carry the rematch guard, because neither claim moves the apply out of
	// the state it matched on: the deferred deploy stays waiting_for_deploy until
	// the drive advances it, and the cancel claim rotates only the lease and
	// leaves the state stopped (see persistApplyClaim). Without the guard, a
	// request the drive cannot finish on this claim would be re-claimed on every
	// poll.
	//
	// They differ in the equal-timestamp case, and the difference is load-bearing
	// (see leaseRematchComparison). The deferred deploy has no downstream
	// exclusive claim — its operation row also stays waiting_for_deploy — so it
	// must refuse the equal case or a same-second peer steals the lease. The
	// cancel claim is reachable only after the operation-level claim moved that
	// row stopped → resuming, which is what excludes peers, so it can admit the
	// equal case and deliver a stop-then-cancel without a staleness-window wait.
	deferredDeployGuard := requestRematchGuardSQL("a", rematchOnlyAfterLease, staleClaimCutoff)
	stoppedCancelGuard := requestRematchGuardSQL("a", rematchAtOrAfterLease, staleClaimCutoff)
	row := tx.QueryRowContext(ctx, fmt.Sprintf(`
		SELECT %s
		FROM applies a
		WHERE a.id = ?
			AND (
				(a.state = ? AND (
					EXISTS (SELECT 1 FROM tasks t WHERE t.apply_id = a.id)
					OR EXISTS (SELECT 1 FROM apply_operations ao WHERE ao.apply_id = a.id)
				))
				OR (a.state IN (%s) AND a.updated_at < %s)
				OR (a.state = ? AND a.attempt < ? AND a.updated_at >= %s AND a.superseded_by = '')
				OR (
					a.state = ?
					AND EXISTS (
						SELECT 1
						FROM apply_control_requests cr
						WHERE cr.apply_id = a.id AND cr.operation = ? AND cr.status = ?
					)
				)
				OR (
					a.state = ?
					AND EXISTS (
						SELECT 1
						FROM apply_control_requests cr
						WHERE cr.apply_id = a.id AND cr.operation = ? AND cr.status = ?
					)
				)
				OR (
					a.state = ?
					AND EXISTS (
						SELECT 1
						FROM apply_control_requests cr
						WHERE cr.apply_id = a.id AND cr.operation = ? AND cr.status = ?
						AND `+deferredDeployGuard+`
					)
				)
				OR (
					a.state = ?
					AND EXISTS (
						SELECT 1
						FROM apply_control_requests cr
						WHERE cr.apply_id = a.id AND cr.operation = ? AND cr.status = ?
						AND `+stoppedCancelGuard+`
					)
				)
			)
		LIMIT 1
		FOR UPDATE SKIP LOCKED
	`, applyColumns, activeStatePlaceholders, staleClaimCutoff, retryFreshnessCutoff), queryArgs...)

	apply, err := scanApplyInto(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, claimLostRace, nil // apply does not exist, is locked, or is not claimable
	}
	if err != nil {
		return nil, claimLostRace, fmt.Errorf("query claimable apply %d: %w", applyID, err)
	}

	outcome, err := persistApplyClaim(ctx, s.dialect, tx, apply, owner, heldTargetLock)
	if err != nil {
		return nil, claimLostRace, err
	}
	if outcome == claimNeedsTargetLock {
		return apply, outcome, nil
	}
	if outcome.claimedAndComplete() {
		return apply, outcome, nil
	}
	if outcome != claimAcquired {
		return nil, outcome, nil
	}

	if err := tx.Commit(); err != nil {
		return nil, claimLostRace, fmt.Errorf("commit claim apply %d (%s): %w", apply.ID, apply.ApplyIdentifier, err)
	}

	return apply, outcome, nil
}

// FindNextApplyForStopReconciliation claims one apply eligible for stop
// reconciliation (pending or an active recovery-claimable state; see
// claimableApplyStates) that has a
// pending stop control request, at least one pending operation, and no operation
// currently being driven, so the operator can terminalize the pending siblings
// and let the apply settle. See the interface doc for why this trigger is needed
// under on_failure "continue".
func (s *applyStore) FindNextApplyForStopReconciliation(ctx context.Context, owner string) (*storage.Apply, error) {
	if owner == "" {
		return nil, fmt.Errorf("operator owner is required to claim apply for stop reconciliation: %w", storage.ErrApplyLeaseLost)
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, fmt.Errorf("begin claim apply for stop reconciliation transaction: %w", err)
	}
	defer rollbackTx(ctx, tx, "claim apply for stop reconciliation")

	// Parent eligibility: pending and paused plus the active recovery-claimable
	// states (claimableApplyStates); the resumable failed_retryable and stopped
	// states are excluded because they have their own resume paths. pending is
	// included so a stop requested before the first operation is ever claimed is
	// not stranded — the claim gate refuses the pending ops, so reconciliation
	// must own them; persistApplyClaim transitions a pending apply to running for
	// the claim. paused is included so an on_failure='pause' rollout that an
	// operator stops (rather than releases) is terminalized: paused holds the
	// later siblings pending behind the failed one, and paused is deliberately
	// absent from claimableApplyStates (it needs an explicit human decision, not
	// stale-heartbeat recovery), so without it here a stopped paused apply would
	// strand its pending siblings forever.
	parentStates := append([]string{state.Apply.Pending, state.Apply.Paused}, claimableApplyStates()...)
	parentStatePlaceholders := placeholders(len(parentStates))

	// A child operation in any of these states is being driven, or is a crashed
	// driver awaiting stale recovery. Either way the operation-claim path owns
	// settling it through the engine (its drive observes the stop), so this path
	// skips the apply whenever any operation is active — stale or fresh — and
	// handles only applies with nothing active left to drive. recoverApplyPendingStop
	// runs before the operation claim, so an active operation falls through to be
	// recovered there, then a later tick reconciles the remaining pending siblings.
	activeOpStates := claimableApplyStates()
	activeOpStatePlaceholders := placeholders(len(activeOpStates))

	queryArgs := stringArgs(parentStates)
	queryArgs = append(queryArgs, storage.ControlOperationStop, storage.ControlOperationCancel, storage.ControlRequestPending)
	queryArgs = append(queryArgs, state.ApplyOperation.Pending)
	queryArgs = append(queryArgs, stringArgs(activeOpStates)...)

	// The claim itself rotates the lease (persistApplyClaim stamps
	// lease_acquired_at), so a lease newer than the request's last write
	// means this request was already claimed for reconciliation — re-matching
	// it every poll would consume the driver's tick before the operation claim
	// runs and starve the rest of the ladder whenever the reconciliation that
	// follows keeps failing. The apply becomes claimable again when the stop
	// request is re-issued or re-opened (cr.updated_at moves past the lease) or
	// when the prior claim's heartbeat goes stale (a crashed or wedged driver).
	staleClaimCutoff := s.dialect.RelativeTime(TimestampPrecisionDefault, BeforeCurrentTime, LiteralIntervalAmount(uint64(storage.ApplyLeaseStaleAfter.Microseconds())), IntervalMicrosecond)

	row := tx.QueryRowContext(ctx, fmt.Sprintf(`
		SELECT %s
		FROM applies a
		WHERE a.state IN (%s)
			AND EXISTS (
				SELECT 1
				FROM apply_control_requests cr
				WHERE cr.apply_id = a.id AND cr.operation IN (?, ?) AND cr.status = ?
					AND (
						a.lease_acquired_at IS NULL
						OR a.lease_acquired_at < cr.updated_at
						OR a.updated_at < %s
					)
			)
			AND EXISTS (
				SELECT 1
				FROM apply_operations pending
				WHERE pending.apply_id = a.id AND pending.state = ?
			)
			AND NOT EXISTS (
				SELECT 1
				FROM apply_operations active
				WHERE active.apply_id = a.id
					AND active.state IN (%s)
			)
		ORDER BY a.created_at
		LIMIT 1
		FOR UPDATE SKIP LOCKED
	`, applyColumns, parentStatePlaceholders, staleClaimCutoff, activeOpStatePlaceholders), queryArgs...)

	apply, err := scanApplyInto(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil // nothing to reconcile
	}
	if err != nil {
		return nil, fmt.Errorf("query next apply for stop reconciliation: %w", err)
	}

	// persistApplyClaim rotates the lease: an active apply just refreshes its
	// heartbeat, while a pending apply transitions to running for the claim (no
	// stopped apply reaches this path — terminal states are excluded above — so
	// claimAcquiredCommitted, the stopped-only outcome, cannot occur and the
	// caller always commits an acquired claim).
	outcome, err := persistApplyClaim(ctx, s.dialect, tx, apply, owner, "")
	if err != nil {
		return nil, err
	}
	if outcome != claimAcquired {
		return nil, nil
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit claim apply %d (%s) for stop reconciliation: %w", apply.ID, apply.ApplyIdentifier, err)
	}

	return apply, nil
}

// FindNextApplyForOperationProjection claims one apply whose operation rows have
// all settled while the apply itself is still non-terminal and its heartbeat has
// gone stale, so the operator can re-derive the parent from its operations. See
// the interface doc for why a parent can be left behind its own children.
func (s *applyStore) FindNextApplyForOperationProjection(ctx context.Context, owner string) (*storage.Apply, error) {
	if owner == "" {
		return nil, fmt.Errorf("operator owner is required to claim apply for operation projection: %w", storage.ErrApplyLeaseLost)
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, fmt.Errorf("begin claim apply for operation projection transaction: %w", err)
	}
	defer rollbackTx(ctx, tx, "claim apply for operation projection")

	// Parent eligibility is the recovery-claimable set: the same states
	// ClaimApplyByID re-leases when a heartbeat goes stale, which is exactly the
	// population a crashed operation drive can leave behind. pending is excluded
	// because an apply whose operations all settled was necessarily driven, and
	// the resumable stopped and failed_retryable states have their own resume
	// paths.
	parentStates := claimableApplyStates()
	parentStatePlaceholders := placeholders(len(parentStates))

	// Any operation not in a terminal state can still move the parent on its own,
	// so the parent is not stranded and this path leaves it alone. That includes
	// pending operations: a pending row under a non-terminal parent is queued
	// work for the operation claim, not residue. The exception is a row no claim
	// will ever start — a finalizer whose work failed, a table step behind one
	// that can never pass, or a member still queued under a rollout a
	// fail-closed failure has already ended. The derivation this claim hands
	// the parent to settles the rollout without those rows (state.RolloutChildren
	// marks the first two Orphaned, and state.DeriveRolloutApplyState records a
	// fail-closed verdict over the third), so the selection has to read them as
	// settled too, or a parent whose last live row failed waits forever on a
	// row that never moves.
	settledOpStates := terminalApplyStates()
	settledOpStatePlaceholders := placeholders(len(settledOpStates))
	neverStartedOp := `(` + orphanedOperationSQL(s.dialect, "unsettled") + ` OR ` + heldBackByFailClosedFailureSQL("unsettled") + `)`

	// The staleness gate is what keeps this off live rollouts. A driver that is
	// mid-projection still holds a fresh lease, so only a parent whose owner has
	// stopped heartbeating for the full window is claimable here.
	staleClaimCutoff := s.dialect.RelativeTime(TimestampPrecisionDefault, BeforeCurrentTime, LiteralIntervalAmount(uint64(storage.ApplyLeaseStaleAfter.Microseconds())), IntervalMicrosecond)

	queryArgs := stringArgs(parentStates)
	queryArgs = append(queryArgs, stringArgs(settledOpStates)...)
	queryArgs = append(queryArgs, orphanedOperationArgs()...)
	queryArgs = append(queryArgs, heldBackByFailClosedFailureArgs()...)

	row := tx.QueryRowContext(ctx, fmt.Sprintf(`
		SELECT %s
		FROM applies a
		WHERE a.state IN (%s)
			AND a.updated_at < %s
			AND EXISTS (
				SELECT 1
				FROM apply_operations ao
				WHERE ao.apply_id = a.id
			)
			AND NOT EXISTS (
				SELECT 1
				FROM apply_operations unsettled
				WHERE unsettled.apply_id = a.id
					AND unsettled.state NOT IN (%s)
					AND NOT %s
			)
		ORDER BY a.created_at
		LIMIT 1
		FOR UPDATE SKIP LOCKED
	`, applyColumns, parentStatePlaceholders, staleClaimCutoff, settledOpStatePlaceholders, neverStartedOp), queryArgs...)

	apply, err := scanApplyInto(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil // nothing to reconcile
	}
	if err != nil {
		return nil, fmt.Errorf("query next apply for operation projection: %w", err)
	}

	// persistApplyClaim rotates the lease and refreshes the heartbeat. Refreshing
	// it is what bounds re-claim churn: a parent the projection cannot settle is
	// not reconsidered until the staleness window elapses again.
	outcome, err := persistApplyClaim(ctx, s.dialect, tx, apply, owner, "")
	if err != nil {
		return nil, err
	}
	if outcome != claimAcquired {
		return nil, nil
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit claim apply %d (%s) for operation projection: %w", apply.ID, apply.ApplyIdentifier, err)
	}

	return apply, nil
}

// claimOutcome describes how persistApplyClaim resolved a claim attempt and
// who owns committing the transaction.
type claimOutcome int

const (
	// claimLostRace means a concurrent writer moved the row between the SELECT
	// and the guarded UPDATE; the caller must roll back and back off.
	claimLostRace claimOutcome = iota
	// claimAcquired means the claim succeeded and the caller must commit tx.
	claimAcquired
	// claimAcquiredCommitted means a stopped→running claim succeeded and was
	// already committed inside persistApplyClaim under the apply-target lock, so
	// the caller must return the apply without committing again.
	claimAcquiredCommitted
	// claimRefusedActiveTarget means a stopped→running claim was refused because
	// another active apply already owns the target. The pending start control
	// request was failed and committed inside persistApplyClaim, so the caller
	// must not claim and must not commit again.
	claimRefusedActiveTarget
	// claimRefusedSuperseded means a stopped→running claim was refused because
	// another apply already took over this one's unfinished work. Like
	// claimRefusedActiveTarget, the pending start control request was failed and
	// committed inside persistApplyClaim.
	claimRefusedSuperseded
	// claimNeedsTargetLock means a stopped→running claim must re-check its
	// target under the apply target lock, which the caller does not hold. Nothing
	// was written; the caller rolls back to release the row, takes the lock, and
	// claims again under it.
	claimNeedsTargetLock
)

// claimedAndComplete reports whether the outcome both acquired the claim and
// requires no further commit from the caller — i.e. the stopped path committed
// under the apply-target lock.
func (o claimOutcome) claimedAndComplete() bool {
	return o == claimAcquiredCommitted
}

// persistApplyClaim rotates the lease (owner, token, acquired_at) onto apply in
// memory and persists it inside tx, refreshing the heartbeat in the same write.
// Pending, stopped-start, and retryable applies move into running as part of the
// claim so another driver cannot immediately re-claim the same durable request
// after the transaction releases its row lock; active applies just refresh the
// heartbeat.
//
// A stopped→running claim re-checks the one-active-apply-per-target invariant
// under the apply-target lock before transitioning, because a stopped apply is
// not "active" and a newer apply may have been created for the same target while
// it sat stopped. The lock is held across the transition and the commit so a
// concurrent create cannot slip a second active apply onto the target in the
// window between the re-check and the commit. When another active apply owns the
// target the claim is refused and the pending start control request is failed so
// the operator sees why. A stopped apply whose unfinished work another apply
// took over (superseded_by) is refused and its pending start request failed the
// same way — but where the active-target refusal clears once the other apply
// settles, the superseded refusal is permanent. heldTargetLock names the apply
// target lock the caller already holds; a stopped→running claim made without it
// returns claimNeedsTargetLock rather than waiting for the lock with the row
// locked.
//
// A stopped apply with a pending cancel request is claimed to deliver the
// cancel, not to resume: the pending cancel routes the claim to
// claimStoppedApplyForCancel, which rotates only the lease. Cancel wins over a
// simultaneously pending start — resuming a copy the operator asked to discard
// is never the right answer.
func persistApplyClaim(ctx context.Context, dialect Dialect, tx *rebindTx, apply *storage.Apply, owner, heldTargetLock string) (claimOutcome, error) {
	leaseToken := uuid.NewString()
	leaseAcquiredAt := time.Now()
	apply.LeaseOwner = owner
	apply.LeaseToken = leaseToken
	apply.LeaseAcquiredAt = &leaseAcquiredAt

	if state.IsState(apply.State, state.Apply.Stopped) {
		cancelPending, err := hasPendingControlRequestTx(ctx, tx, apply.ID, storage.ControlOperationCancel)
		if err != nil {
			return claimLostRace, err
		}
		if cancelPending {
			return claimStoppedApplyForCancel(ctx, tx, apply, owner, leaseToken)
		}
		return claimStoppedApplyUnderTargetLock(ctx, dialect, tx, apply, owner, leaseToken, heldTargetLock)
	}

	if isStartingClaim(apply.State) {
		claimed, err := transitionClaimToState(ctx, tx, apply, state.Apply.Running, owner, leaseToken)
		if err != nil {
			return claimLostRace, err
		}
		if !claimed {
			return claimLostRace, nil
		}
		return claimAcquired, nil
	}

	if _, err := tx.ExecContext(ctx, `
		UPDATE applies
		SET updated_at = NOW(),
		    lease_owner = ?, lease_token = ?, lease_acquired_at = NOW()
		WHERE id = ?
	`, owner, leaseToken, apply.ID); err != nil {
		return claimLostRace, fmt.Errorf("refresh heartbeat for claimed apply %d (%s): %w", apply.ID, apply.ApplyIdentifier, err)
	}
	return claimAcquired, nil
}

// claimStoppedApplyUnderTargetLock drives the full stopped→resuming claim while
// the caller holds the apply-target lock: re-check the one-active-apply-per-target
// invariant, then either transition+commit or refuse+commit. It commits inside
// the lock so a concurrent create cannot add a second active apply between the
// re-check and the commit; the caller releases the lock only after the commit.
//
// The caller takes the lock before the transaction that locks this row, the
// order every write that checks the target reservation uses, so heldTargetLock
// must name the lock for this apply's target. A claim made without it returns
// claimNeedsTargetLock once the row-only checks pass, and writes nothing.
//
// It first asserts in-transaction that the durable start request the claim
// predicate matched on is still pending, so a stopped apply can never reach
// resuming without an operator's request behind it. Under READ COMMITTED the
// request can be settled between the claim SELECT and this read — by the cancel
// routing above, or by another driver that already resumed the apply — and
// backing off then is the correct outcome, not an error.
func claimStoppedApplyUnderTargetLock(ctx context.Context, dialect Dialect, tx *rebindTx, apply *storage.Apply, owner, leaseToken, heldTargetLock string) (claimOutcome, error) {
	startPending, err := hasPendingControlRequestTx(ctx, tx, apply.ID, storage.ControlOperationStart)
	if err != nil {
		return claimLostRace, err
	}
	if !startPending {
		slog.WarnContext(ctx, "operator: refusing to resume a stopped apply whose start request is no longer pending; another writer settled it after the claim selected this row",
			append(apply.LogAttrs(), "lease_owner", owner)...)
		return claimLostRace, nil
	}

	database, dbType, environment, deployment, err := applyTargetForUpdate(ctx, tx, apply)
	if err != nil {
		return claimLostRace, err
	}
	if !hasApplyTarget(database, dbType, environment) {
		return claimLostRace, fmt.Errorf("stopped apply %d (%s) is missing target metadata for claim re-check", apply.ID, apply.ApplyIdentifier)
	}

	// The handoff marker does not need the target lock to refuse, because it is
	// a fact about this row alone, which the claim holds FOR UPDATE. It also
	// outlives the successor: once that apply settles, the target is free again
	// and the one-active-apply re-check below would let this claim through even
	// though its work was already taken over. A create that takes this apply over
	// writes the marker under the target lock, so the claim made under that lock
	// reads a marker committed while it waited.
	if apply.SupersededBy != "" {
		return refuseStoppedClaimForSupersededApply(ctx, tx, apply, owner, database, dbType, environment)
	}

	if heldTargetLock == "" {
		slog.DebugContext(ctx, "operator: stopped apply needs the apply target lock to resume; releasing the row to claim again under the lock",
			append(apply.LogAttrs(), "lease_owner", owner)...)
		return claimNeedsTargetLock, nil
	}
	if lockName := applyTargetLockName(database, dbType, environment); lockName != heldTargetLock {
		return claimLostRace, fmt.Errorf("stopped apply %d (%s) targets %s/%s/%s, which the held apply target lock does not cover", apply.ID, apply.ApplyIdentifier, database, dbType, environment)
	}

	deployments, err := operationDeploymentsForApply(ctx, tx, apply.ID)
	if err != nil {
		return claimLostRace, err
	}
	deployments = append(deployments, deployment)
	if err := checkNoActiveApplyForTargets(ctx, tx, dialect, database, dbType, environment, deployments, apply.ID); err != nil {
		if !errors.Is(err, storage.ErrActiveApplyExists) {
			return claimLostRace, err
		}
		return refuseStoppedClaimForActiveTarget(ctx, tx, apply, owner, database, dbType, environment)
	}

	claimed, err := transitionClaimToState(ctx, tx, apply, state.Apply.Resuming, owner, leaseToken)
	if err != nil {
		return claimLostRace, err
	}
	if !claimed {
		return claimLostRace, nil
	}
	if err := tx.Commit(); err != nil {
		return claimLostRace, fmt.Errorf("commit claim stopped apply %d (%s) on %s/%s/%s: %w", apply.ID, apply.ApplyIdentifier, database, dbType, environment, err)
	}
	return claimAcquiredCommitted, nil
}

// claimStoppedApplyForCancel rotates the lease onto a stopped apply that has a
// pending cancel request, leaving the state stopped. The drive exists to
// terminalize the apply, not to resume it, so there is no stopped→resuming
// transition and no active-target re-check — delivering a cancel cannot add
// active work to the target. A pending start request is failed in the same
// transaction: the cancel supersedes it, and once the apply terminalizes to
// cancelled nothing would ever consume the start, so leaving it pending would
// silently strand it.
func claimStoppedApplyForCancel(ctx context.Context, tx *rebindTx, apply *storage.Apply, owner, leaseToken string) (claimOutcome, error) {
	if err := failPendingStartControlRequestTx(ctx, tx, apply.ID, "start refused: a cancel request is pending for this apply"); err != nil {
		return claimLostRace, fmt.Errorf("fail pending start superseded by cancel for apply %d (%s): %w", apply.ID, apply.ApplyIdentifier, err)
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE applies
		SET updated_at = NOW(),
		    lease_owner = ?, lease_token = ?, lease_acquired_at = NOW()
		WHERE id = ?
	`, owner, leaseToken, apply.ID); err != nil {
		return claimLostRace, fmt.Errorf("rotate lease onto stopped apply %d (%s) for pending cancel: %w", apply.ID, apply.ApplyIdentifier, err)
	}
	return claimAcquired, nil
}

// hasPendingControlRequestTx reports whether a pending control request for
// operation exists on the apply, read inside the claim transaction so the
// claim's stopped-state routing (cancel delivery vs start resume) and the lease
// rotation commit atomically.
func hasPendingControlRequestTx(ctx context.Context, tx *rebindTx, applyID int64, operation storage.ControlOperation) (bool, error) {
	var exists int
	err := tx.QueryRowContext(ctx, `
		SELECT 1 FROM apply_control_requests
		WHERE apply_id = ? AND operation = ? AND status = ?
		LIMIT 1
	`, applyID, operation, storage.ControlRequestPending).Scan(&exists)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("check pending %s control request for apply %d: %w", operation, applyID, err)
	}
	return true, nil
}

// isStartingClaim reports whether a claim of an apply in this state transitions
// it into running (as opposed to only refreshing the heartbeat of an already
// active apply).
func isStartingClaim(applyState string) bool {
	return state.IsState(applyState, state.Apply.Pending, state.Apply.Stopped, state.Apply.FailedRetryable)
}

// transitionClaimToState performs the guarded claim transition that rotates the
// lease and moves the apply into targetState. A pending or failed_retryable
// claim transitions to running; a stopped claim transitions to resuming, the
// transient state held while the driver waits for the data plane to leave
// stopped after a start. WHERE state = ? guards against a concurrent transition
// landing between the SELECT and this UPDATE; a zero rows-affected result means
// another driver already moved the row, so the caller backs off cleanly. Reports
// false on that lost race.
func transitionClaimToState(ctx context.Context, tx *rebindTx, apply *storage.Apply, targetState, owner, leaseToken string) (bool, error) {
	result, err := tx.ExecContext(ctx, `
		UPDATE applies
		SET state = ?, updated_at = NOW(),
		    lease_owner = ?, lease_token = ?, lease_acquired_at = NOW(),
		    attempt = CASE WHEN ? = ? THEN attempt + 1 ELSE attempt END,
		    completed_at = NULL,
		    error_message = CASE WHEN ? = ? THEN '' ELSE error_message END
		WHERE id = ? AND state = ?
	`, targetState, owner, leaseToken, apply.State, state.Apply.FailedRetryable, apply.State, state.Apply.FailedRetryable, apply.ID, apply.State)
	if err != nil {
		return false, fmt.Errorf("claim apply %d (%s) in state %s: %w", apply.ID, apply.ApplyIdentifier, apply.State, err)
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("read claim rows affected for apply %d (%s): %w", apply.ID, apply.ApplyIdentifier, err)
	}
	if rows == 0 {
		return false, nil
	}
	if state.IsState(apply.State, state.Apply.FailedRetryable) {
		apply.Attempt++
		apply.ErrorMessage = ""
	}
	return true, nil
}

// refuseStoppedClaimForActiveTarget fails the pending start control request for
// a stopped apply that cannot be resumed because another active apply owns the
// target, and commits that failure inside tx. The start was accepted but cannot
// be honored, so leaving the request pending would silently strand it; failing
// it surfaces the reason to the operator. Returns claimRefusedActiveTarget.
func refuseStoppedClaimForActiveTarget(ctx context.Context, tx *rebindTx, apply *storage.Apply, owner, database, dbType, environment string) (claimOutcome, error) {
	reason := fmt.Sprintf("start refused: another active apply exists for %s/%s/%s", database, dbType, environment)
	if err := failPendingStartControlRequestTx(ctx, tx, apply.ID, reason); err != nil {
		return claimLostRace, fmt.Errorf("fail pending start control request for apply %d (%s) on %s/%s/%s: %w", apply.ID, apply.ApplyIdentifier, database, dbType, environment, err)
	}
	if err := tx.Commit(); err != nil {
		return claimLostRace, fmt.Errorf("commit refused stopped claim for apply %d (%s) on %s/%s/%s: %w", apply.ID, apply.ApplyIdentifier, database, dbType, environment, err)
	}
	slog.WarnContext(ctx, "claim refused: another active apply exists for target; failing pending start control request",
		append(apply.LogAttrs(), "lease_owner", owner, "reason", reason)...)
	return claimRefusedActiveTarget, nil
}

// refuseStoppedClaimForSupersededApply fails the pending start control request
// for a stopped apply whose unfinished work another apply already took over, and
// commits that failure inside tx. Resuming it would replay its statements
// against a target where that work already happened, so the refusal is
// unconditional — there is no state of the successor that makes the replay safe
// again. Returns claimRefusedSuperseded.
func refuseStoppedClaimForSupersededApply(ctx context.Context, tx *rebindTx, apply *storage.Apply, owner, database, dbType, environment string) (claimOutcome, error) {
	reason := fmt.Sprintf("start refused: this schema change was superseded by %s", apply.SupersededBy)
	if err := failPendingStartControlRequestTx(ctx, tx, apply.ID, reason); err != nil {
		return claimLostRace, fmt.Errorf("fail pending start control request for superseded apply %d (%s) on %s/%s/%s: %w", apply.ID, apply.ApplyIdentifier, database, dbType, environment, err)
	}
	if err := tx.Commit(); err != nil {
		return claimLostRace, fmt.Errorf("commit refused superseded claim for apply %d (%s) on %s/%s/%s: %w", apply.ID, apply.ApplyIdentifier, database, dbType, environment, err)
	}
	slog.WarnContext(ctx, "claim refused: this apply's work was taken over by another apply; failing pending start control request",
		append(apply.LogAttrs(), "superseded_by", apply.SupersededBy, "lease_owner", owner, "reason", reason)...)
	return claimRefusedSuperseded, nil
}

// failPendingStartControlRequestTx marks the pending 'start' control request for
// an apply failed inside the supplied claim transaction so the refusal and the
// failed request commit atomically. Mirrors controlRequestStore.FailPending's
// SQL; this path holds no apply lease, so it is unguarded by lease token.
func failPendingStartControlRequestTx(ctx context.Context, tx *rebindTx, applyID int64, reason string) error {
	_, err := tx.ExecContext(ctx, `
		UPDATE apply_control_requests
		SET status = ?, error_message = ?, completed_at = COALESCE(completed_at, NOW()), updated_at = NOW()
		WHERE apply_id = ? AND operation = ? AND status = ?
	`, storage.ControlRequestFailed, storedMessage(ctx, "apply_control_requests.error_message", reason, nil), applyID, storage.ControlOperationStart, storage.ControlRequestPending)
	if err != nil {
		return fmt.Errorf("update apply_control_requests for apply %d: %w", applyID, err)
	}
	return nil
}

// Heartbeat updates the apply's updated_at timestamp to maintain the lease.
// Should be called every 10 seconds while working on an apply.
// If not called for > 1 minute, another driver can claim the apply via ClaimApplyByID.
// When ctx has an apply lease, a stale token returns ErrApplyLeaseLost so the
// old operator owner stops before writing state or external side effects.
// SetRevertSkipped records when skip-revert was dispatched for an apply. It is a
// targeted update of revert_skipped_at only — it touches no other apply fields
// and is not lease-guarded — so both the control-plane skip-revert handler (no
// lease) and the data-plane finalizer can set this visibility flag.
//
// updated_at is pinned to its current value so this write does not trip the
// column's ON UPDATE CURRENT_TIMESTAMP. updated_at is the apply's lease
// heartbeat (the staleness gate in the claim predicate); bumping it here would renew
// the heartbeat from a non-lease caller and could delay another driver's
// recovery claim.
func (s *applyStore) SetRevertSkipped(ctx context.Context, applyID int64, at time.Time) error {
	if _, err := s.db.ExecContext(ctx,
		`UPDATE applies SET revert_skipped_at = ?, updated_at = updated_at WHERE id = ?`, at, applyID); err != nil {
		return fmt.Errorf("set revert_skipped_at for apply %d: %w", applyID, err)
	}
	return nil
}

// MarkSuperseded records the apply that took over this one's unfinished work. It
// is a targeted write of superseded_by only, with updated_at pinned for the same
// reason SetRevertSkipped pins it: the caller holds no lease on the apply it is
// marking, and bumping the heartbeat would delay a recovery claim.
//
// The write is conditional on the marker still being unset, so the first
// successor to record the handoff owns it. The stored value is then read back to
// decide the outcome, rather than trusting rows-affected, which does not
// distinguish "another successor holds the marker" from "this successor wrote
// the same value again" on every dialect.
//
// A successor equal to the apply's own identifier is rejected before anything is
// written: the marker is never cleared, so a self-referential handoff would
// refuse the apply forever while pointing the operator back at the refused apply
// itself.
func (s *applyStore) MarkSuperseded(ctx context.Context, applyID int64, successor string) error {
	if successor == "" {
		return fmt.Errorf("mark apply %d superseded: successor apply identifier is required", applyID)
	}
	var identifier string
	err := s.db.QueryRowContext(ctx, `SELECT apply_identifier FROM applies WHERE id = ?`, applyID).Scan(&identifier)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("mark apply %d superseded by %s: %w", applyID, successor, storage.ErrApplyNotFound)
	}
	if err != nil {
		return fmt.Errorf("read apply identifier to mark apply %d superseded: %w", applyID, err)
	}
	if identifier == successor {
		return fmt.Errorf("mark apply %d superseded: an apply cannot take over its own work (successor %s is this apply)", applyID, successor)
	}

	if _, err := s.db.ExecContext(ctx,
		`UPDATE applies SET superseded_by = ?, updated_at = updated_at WHERE id = ? AND superseded_by = ''`,
		successor, applyID); err != nil {
		return fmt.Errorf("mark apply %d superseded by %s: %w", applyID, successor, err)
	}

	var stored string
	err = s.db.QueryRowContext(ctx, `SELECT superseded_by FROM applies WHERE id = ?`, applyID).Scan(&stored)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("mark apply %d superseded by %s: %w", applyID, successor, storage.ErrApplyNotFound)
	}
	if err != nil {
		return fmt.Errorf("read superseded_by for apply %d: %w", applyID, err)
	}
	if stored == "" {
		return fmt.Errorf("mark apply %d superseded by %s: the marker is still unset after the write", applyID, successor)
	}
	if stored != successor {
		return fmt.Errorf("mark apply %d superseded by %s (marker holds %q): %w", applyID, successor, stored, storage.ErrApplyAlreadySuperseded)
	}
	return nil
}

// GetSupersededBy reads only the superseded_by column. See storage.ApplyStore.
func (s *applyStore) GetSupersededBy(ctx context.Context, applyID int64) (string, error) {
	var successor string
	err := s.db.QueryRowContext(ctx, `SELECT superseded_by FROM applies WHERE id = ?`, applyID).Scan(&successor)
	if errors.Is(err, sql.ErrNoRows) {
		return "", fmt.Errorf("read superseded_by: %w", storage.ErrApplyNotFound)
	}
	if err != nil {
		return "", fmt.Errorf("read superseded_by: %w", err)
	}
	return successor, nil
}

// ReleaseClaim clears the lease fields and backdates the heartbeat past the
// staleness window, guarded on the lease token, so the row is re-claimable on
// the next poll. State is intentionally untouched: a released apply is
// indistinguishable from a crashed driver's work, and the recovery path already
// re-leases active applies without changing their state. Reports false when the
// lease no longer matches, meaning another writer already rotated or cleared it
// and the row has moved on.
func (s *applyStore) ReleaseClaim(ctx context.Context, lease storage.ApplyLease) (bool, error) {
	if !lease.Valid() {
		return false, fmt.Errorf("release claim for apply %d: %w", lease.ApplyID, storage.ErrApplyLeaseLost)
	}
	// Backdate one second past the staleness window: updated_at has second
	// precision, so a backdate of exactly the window can round onto the cutoff
	// boundary and fail the claim's strict comparison.
	staleBackdate := storage.ApplyLeaseStaleAfter + time.Second
	staleHeartbeat := s.dialect.RelativeTime(TimestampPrecisionDefault, BeforeCurrentTime, LiteralIntervalAmount(uint64(staleBackdate.Microseconds())), IntervalMicrosecond)
	result, err := s.db.ExecContext(ctx, fmt.Sprintf(`
		UPDATE applies
		SET lease_owner = '', lease_token = '', lease_acquired_at = NULL,
		    updated_at = %s
		WHERE id = ? AND lease_token = ?
	`, staleHeartbeat), lease.ApplyID, lease.Token)
	if err != nil {
		return false, fmt.Errorf("release claim for apply %d: %w", lease.ApplyID, err)
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("read release claim rows affected for apply %d: %w", lease.ApplyID, err)
	}
	return rows > 0, nil
}

// MarkStaleApplyRetryable moves a stale, still-active apply, and the named
// operation with it, to failed_retryable in one transaction. See
// storage.ApplyStore for the contract.
func (s *applyStore) MarkStaleApplyRetryable(ctx context.Context, req storage.StaleRetryableRequest) (bool, error) {
	if req.ApplyID <= 0 {
		return false, fmt.Errorf("mark stale apply retryable: apply id must be positive, got %d", req.ApplyID)
	}
	if req.OperationID < 0 {
		return false, fmt.Errorf("mark stale apply %d retryable: operation id must not be negative, got %d", req.ApplyID, req.OperationID)
	}
	var moved bool
	err := withLockRetry(ctx, s.classifier, fmt.Sprintf("mark stale apply %d retryable", req.ApplyID), func() error {
		var err error
		moved, err = s.markStaleApplyRetryableOnce(ctx, req)
		return err
	})
	return moved, err
}

// markStaleApplyRetryableOnce runs one attempt of MarkStaleApplyRetryable.
//
// Rows are taken in the order the operation claim takes them: the operation
// row first, then the parent apply, then the parent's other operations. The
// claim locks the operation, then charges the parent's budget, so the two
// transactions never wait on each other in opposite orders.
//
// The parent is locked before the sibling leases are read, and the siblings
// are locked with SKIP LOCKED, so a sibling claim that already holds its
// operation row shows up as a row this transaction could not lock and the
// parent is left alone. Read without those locks, the fresh-lease check would
// only be a candidate filter: a sibling claim could commit between the check
// and the apply write and the parent would move out from under a live drive.
//
// Every refusal is logged at debug with the row that refused, because the
// caller sees only false and the four reasons want different triage: the
// operation moved or was reclaimed, the apply row is gone, a sibling drive
// holds the parent, or the apply itself moved or was reclaimed.
func (s *applyStore) markStaleApplyRetryableOnce(ctx context.Context, req storage.StaleRetryableRequest) (bool, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return false, fmt.Errorf("begin mark stale apply %d retryable transaction: %w", req.ApplyID, err)
	}
	defer rollbackTx(ctx, tx, "mark stale apply retryable")

	activeStates := retryRestartableApplyStates()
	activeStatePlaceholders := placeholders(len(activeStates))
	staleCutoff := s.dialect.RelativeTime(TimestampPrecisionDefault, BeforeCurrentTime, LiteralIntervalAmount(uint64(storage.ApplyLeaseStaleAfter.Microseconds())), IntervalMicrosecond)
	// A lease is fresh only while it has an owner and a heartbeat inside the
	// staleness window, the reading Apply.HasFreshLease and
	// ApplyOperation.HasFreshLease give it.
	notFreshlyLeased := fmt.Sprintf("(lease_owner = '' OR updated_at < %s)", staleCutoff)

	if req.OperationID != 0 {
		opArgs := []any{state.ApplyOperation.FailedRetryable, nullString(storedMessage(ctx, "apply_operations.error_message", req.ErrorMessage, nil)), req.OperationID, req.ApplyID}
		opArgs = append(opArgs, stringArgs(activeStates)...)
		opArgs = append(opArgs, req.OperationLeaseToken)
		result, err := tx.ExecContext(ctx, fmt.Sprintf(`
			UPDATE apply_operations
			SET state = ?, error_message = ?, completed_at = NULL,
			    lease_owner = '', lease_token = '', lease_acquired_at = NULL,
			    updated_at = NOW()
			WHERE id = ? AND apply_id = ? AND state IN (%s) AND lease_token = ?
				AND %s
		`, activeStatePlaceholders, notFreshlyLeased), opArgs...)
		if err != nil {
			return false, fmt.Errorf("mark stale apply_operation %d of apply %d retryable: %w", req.OperationID, req.ApplyID, err)
		}
		rows, err := result.RowsAffected()
		if err != nil {
			return false, fmt.Errorf("read mark stale apply_operation %d retryable rows affected: %w", req.OperationID, err)
		}
		if rows == 0 {
			slog.DebugContext(ctx, "stale apply retry refused: the operation row is no longer the stale, restartable row the caller observed; it moved, was reclaimed, or belongs to another apply",
				"apply_row_id", req.ApplyID, "apply_operation_row_id", req.OperationID)
			return false, nil
		}
	}

	var lockedApplyID int64
	err = tx.QueryRowContext(ctx, `SELECT id FROM applies WHERE id = ? FOR UPDATE`, req.ApplyID).Scan(&lockedApplyID)
	if errors.Is(err, sql.ErrNoRows) {
		slog.DebugContext(ctx, "stale apply retry refused: the apply row is gone",
			"apply_row_id", req.ApplyID, "apply_operation_row_id", req.OperationID)
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("lock apply %d for stale retry: %w", req.ApplyID, err)
	}

	undriven, err := s.lockUndrivenApplies(ctx, tx, "stale retry", []int64{req.ApplyID})
	if err != nil {
		return false, err
	}
	if !undriven[req.ApplyID] {
		slog.DebugContext(ctx, "stale apply retry refused: a sibling drive holds a fresh operation lease under the apply; the parent stays as it is",
			"apply_row_id", req.ApplyID, "apply_operation_row_id", req.OperationID)
		return false, nil
	}

	applyArgs := []any{state.Apply.FailedRetryable, storedMessage(ctx, "applies.error_message", req.ErrorMessage, nil), req.ApplyID}
	applyArgs = append(applyArgs, stringArgs(activeStates)...)
	applyArgs = append(applyArgs, req.ApplyLeaseToken)
	result, err := tx.ExecContext(ctx, fmt.Sprintf(`
		UPDATE applies
		SET state = ?, error_message = ?, completed_at = NULL,
		    lease_owner = '', lease_token = '', lease_acquired_at = NULL,
		    updated_at = NOW()
		WHERE id = ? AND state IN (%s) AND lease_token = ?
			AND %s
	`, activeStatePlaceholders, notFreshlyLeased), applyArgs...)
	if err != nil {
		return false, fmt.Errorf("mark stale apply %d retryable: %w", req.ApplyID, err)
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("read mark stale apply %d retryable rows affected: %w", req.ApplyID, err)
	}
	if rows == 0 {
		slog.DebugContext(ctx, "stale apply retry refused: the apply row is no longer the stale, restartable row the caller observed; it moved past the copy or was reclaimed",
			"apply_row_id", req.ApplyID, "apply_operation_row_id", req.OperationID)
		return false, nil
	}

	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit mark stale apply %d retryable: %w", req.ApplyID, err)
	}
	return true, nil
}

func (s *applyStore) Heartbeat(ctx context.Context, applyID int64) error {
	// A drive that holds only an operation lease must never bump the parent
	// applies row: under fan-out the parent's liveness is owned by the parent
	// lease and the rollout projection, not a per-operation drive. A
	// single-operation drive still carries the parent apply lease alongside the
	// operation lease, so it keeps the heartbeat; only an operation-lease-only
	// context is refused here. Mirrors the guard in Update.
	if _, hasOpLease := storage.OperationLeaseFromContext(ctx); hasOpLease {
		if _, hasApplyLease := storage.ApplyLeaseFromContext(ctx); !hasApplyLease {
			return fmt.Errorf("operation lease does not authorize a heartbeat of apply %d, because the parent lease owns parent liveness: %w", applyID, storage.ErrApplyLeaseLost)
		}
	}

	lease, hasLease, err := applyLeaseFromContext(ctx, applyID)
	if err != nil {
		return err
	}
	args := []any{applyID}
	leasePredicate := ""
	if hasLease {
		leasePredicate = " AND lease_token = ?"
		args = append(args, lease.Token)
	}
	result, err := s.db.ExecContext(ctx, `
		UPDATE applies SET updated_at = NOW() WHERE id = ?`+leasePredicate+`
	`, args...)
	if err != nil {
		return fmt.Errorf("heartbeat apply %d: %w", applyID, err)
	}
	if hasLease {
		if _, err := confirmLeaseOnZeroRows(ctx, s.db, result, lease, "heartbeat", fmt.Sprintf("apply %d", applyID)); err != nil {
			return err
		}
	}
	return nil
}

func (s *applyStore) CheckLease(ctx context.Context, lease storage.ApplyLease) error {
	if !lease.Valid() {
		return fmt.Errorf("invalid apply lease for apply %d: %w", lease.ApplyID, storage.ErrApplyLeaseLost)
	}
	return ensureApplyLeaseStillOwned(ctx, s.db, lease)
}

// WithExclusiveTarget runs fn under the apply target's advisory lock, having
// first refused to run it at all if another active apply owns the target. The
// lock, held for the whole of fn, is what fn relies on; the re-check only
// decides whether fn runs. It excludes SchemaBot's own applies and nothing
// else, so fn stays responsible for anything a schema change run from outside
// SchemaBot could own.
func (s *applyStore) WithExclusiveTarget(ctx context.Context, apply *storage.Apply, fn func(context.Context) error) error {
	if apply == nil {
		return fmt.Errorf("apply is required to hold its target exclusively")
	}
	if fn == nil {
		return fmt.Errorf("work function is required to hold apply %d's target exclusively", apply.ID)
	}

	database, dbType, environment, deployment, err := applyTargetForUpdate(ctx, s.db, apply)
	if err != nil {
		return err
	}
	if !hasApplyTarget(database, dbType, environment) {
		return fmt.Errorf("apply %d (%s) is missing target metadata for an exclusive target hold", apply.ID, apply.ApplyIdentifier)
	}

	conn, lockName, err := acquireApplyTargetLockConn(ctx, s.db, s.locker, database, dbType, environment)
	if err != nil {
		return err
	}
	defer releaseApplyTargetLockConn(ctx, s.locker, conn, lockName, "hold apply target")

	// The re-check runs in its own transaction, which is finished before fn
	// starts: it only reads, so it ends by rollback and writes nothing to
	// commit. The advisory lock, not an open transaction, is what keeps a
	// competing apply out for the duration, and fn touches the target database
	// rather than storage, so holding a storage transaction open across it
	// would pin a connection for as long as the target work takes.
	if err := s.checkTargetUnclaimed(ctx, conn, apply, database, dbType, environment, deployment); err != nil {
		return err
	}

	return fn(ctx)
}

// WithTargetHeld runs fn under the named apply target's advisory lock. See
// storage.ApplyStore for the contract: unlike WithExclusiveTarget it refuses
// nothing, so fn runs alongside the applies that already own the target, and
// the lock only keeps the next apply write on the target waiting until fn
// returns.
func (s *applyStore) WithTargetHeld(ctx context.Context, database, dbType, environment string, fn func(context.Context) error) error {
	if fn == nil {
		return fmt.Errorf("work function is required to hold apply target %s/%s/%s", database, dbType, environment)
	}
	database = storage.CanonicalKey(database)
	dbType = storage.CanonicalKey(dbType)
	environment = storage.CanonicalKey(environment)
	if !hasApplyTarget(database, dbType, environment) {
		return fmt.Errorf("apply target %s/%s/%s is incomplete: database, type, and environment are all required to hold it", database, dbType, environment)
	}

	conn, lockName, err := acquireApplyTargetLockConn(ctx, s.db, s.locker, database, dbType, environment)
	if err != nil {
		return err
	}
	defer releaseApplyTargetLockConn(ctx, s.locker, conn, lockName, "hold apply target")

	return fn(ctx)
}

// UnsettledWorkOnTarget returns an apply of the target whose work can still
// change it: one that has not settled, or a settled one with an operation that
// has not settled.
func (s *applyStore) UnsettledWorkOnTarget(ctx context.Context, database, dbType, environment string) (*storage.UnsettledWork, error) {
	database = storage.CanonicalKey(database)
	dbType = storage.CanonicalKey(dbType)
	environment = storage.CanonicalKey(environment)
	if !hasApplyTarget(database, dbType, environment) {
		return nil, fmt.Errorf("apply target %s/%s/%s is incomplete: database, type, and environment are all required to read its unsettled work", database, dbType, environment)
	}
	settled := settledApplyStates()

	var work storage.UnsettledWork
	err := s.db.QueryRowContext(ctx, `
		SELECT apply_identifier, state FROM applies
		WHERE database_name = ? AND database_type = ? AND environment = ?
		AND state NOT IN (`+placeholders(len(settled))+`)
		ORDER BY created_at, id
		LIMIT 1`,
		append([]any{database, dbType, environment}, stringArgs(settled)...)...).Scan(&work.ApplyIdentifier, &work.ApplyState)
	switch {
	case err == nil:
		return &work, nil
	case !errors.Is(err, sql.ErrNoRows):
		return nil, fmt.Errorf("read unsettled applies of %s/%s/%s: %w", database, dbType, environment, err)
	}

	args := []any{database, dbType, environment}
	args = append(args, stringArgs(settled)...)
	args = append(args, stringArgs(settled)...)
	err = s.db.QueryRowContext(ctx, `
		SELECT a.apply_identifier, a.state, o.deployment, o.state
		FROM applies a
		JOIN apply_operations o ON o.apply_id = a.id
		WHERE a.database_name = ? AND a.database_type = ? AND a.environment = ?
		AND a.state IN (`+placeholders(len(settled))+`)
		AND o.state NOT IN (`+placeholders(len(settled))+`)
		ORDER BY a.created_at, a.id, o.id
		LIMIT 1`, args...).Scan(&work.ApplyIdentifier, &work.ApplyState, &work.OperationDeployment, &work.OperationState)
	switch {
	case err == nil:
		return &work, nil
	case errors.Is(err, sql.ErrNoRows):
		return nil, nil
	default:
		return nil, fmt.Errorf("read unsettled operations of settled applies of %s/%s/%s: %w", database, dbType, environment, err)
	}
}

// checkTargetUnclaimed reports whether any active apply other than this one
// owns the target, as ErrActiveApplyExists.
func (s *applyStore) checkTargetUnclaimed(ctx context.Context, conn *rebindConn, apply *storage.Apply, database, dbType, environment, deployment string) error {
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return fmt.Errorf("begin exclusive target check for apply %d: %w", apply.ID, err)
	}
	defer rollbackTx(ctx, tx, "hold apply target")

	deployments, err := operationDeploymentsForApply(ctx, tx, apply.ID)
	if err != nil {
		return err
	}
	deployments = append(deployments, deployment)
	return checkNoActiveApplyForTargets(ctx, tx, s.dialect, database, dbType, environment, deployments, apply.ID)
}

// retryableExpiryLockName is the advisory lock that elects one instance to
// expire retryable applies per pass. Instance-wide for the same reason as the
// reaper's other sweeps: the pass scans every target's applies, so there is
// nothing to scope it to. It is a separate lock so the sweeps never serialize on
// each other.
const retryableExpiryLockName = "schemabot_retryable_expiry"

// retryableExpirySweep identifies the retryable-apply expiry sweep to the shared
// election wrapper.
var retryableExpirySweep = strandedSweep{
	lockName: retryableExpiryLockName,
	busy:     storage.ErrRetryableExpiryBusy,
	subject:  "expired retryable applies",
}

// branchReconcileLockName elects the one instance that reconciles engine
// branches each pass. The pass lists every PlanetScale database this process
// executes against, so there is nothing to scope it to.
const branchReconcileLockName = "schemabot_branch_reconcile"

// branchReconcileSweep identifies the branch reconcile pass to the shared
// election.
var branchReconcileSweep = strandedSweep{
	lockName: branchReconcileLockName,
	busy:     storage.ErrBranchReconcileBusy,
	subject:  "engine branches",
}

// WithBranchReconcileElection runs fn on the elected instance, holding the
// lock until fn returns. See storage.ApplyStore for the contract.
func (s *applyStore) WithBranchReconcileElection(ctx context.Context, fn func(context.Context) error) error {
	if fn == nil {
		return fmt.Errorf("work function is required to reconcile engine branches under election")
	}
	_, err := reapUnderElection(ctx, s.db, s.locker, branchReconcileSweep,
		func(ctx context.Context) ([]struct{}, error) {
			return nil, fn(ctx)
		})
	return err
}

// storageRetentionLockName elects the one instance that purges old rows from
// SchemaBot's own tables each pass. One lock covers every table the purge
// handles, so tables added later share a single election and never purge in
// parallel with each other.
const storageRetentionLockName = "schemabot_storage_retention"

// storageRetentionSweep identifies the storage retention pass to the shared
// election.
var storageRetentionSweep = strandedSweep{
	lockName: storageRetentionLockName,
	busy:     storage.ErrStorageRetentionBusy,
	subject:  "old storage rows",
}

// WithStorageRetentionElection runs fn on the elected instance, holding the
// lock until fn returns. See storage.ApplyStore for the contract.
func (s *applyStore) WithStorageRetentionElection(ctx context.Context, fn func(context.Context) error) error {
	if fn == nil {
		return fmt.Errorf("work function is required to purge old storage rows under election")
	}
	_, err := reapUnderElection(ctx, s.db, s.locker, storageRetentionSweep,
		func(ctx context.Context) ([]struct{}, error) {
			return nil, fn(ctx)
		})
	return err
}

// ExpireRetryable elects one instance per pass and expires under the lock. See
// storage.ApplyStore for the contract.
func (s *applyStore) ExpireRetryable(ctx context.Context, endedOperationStopTypes []string, limit int) ([]*storage.RetryableApplyExpiration, error) {
	expired, err := reapUnderElection(ctx, s.db, s.locker, retryableExpirySweep,
		func(ctx context.Context) ([]*storage.RetryableApplyExpiration, error) {
			return s.expireRetryable(ctx, endedOperationStopTypes, limit)
		})
	if err == nil {
		for _, result := range expired {
			s.events.offerReapedApplyFinish(result.Apply)
		}
	}
	return expired, err
}

// expireRetryable transitions failed_retryable applies that exhausted their
// retry budget or recovery freshness window to permanent failed, without
// electing an instance. ExpireRetryable is the entry point that holds the lock;
// this is separate so the expiry itself can be exercised on its own.
func (s *applyStore) expireRetryable(ctx context.Context, endedOperationStopTypes []string, limit int) ([]*storage.RetryableApplyExpiration, error) {
	if limit <= 0 {
		return nil, fmt.Errorf("expire retryable applies: limit must be positive, got %d", limit)
	}

	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, fmt.Errorf("begin expire retryable applies transaction: %w", err)
	}
	defer rollbackTx(ctx, tx, "expire retryable applies")

	// An apply is taken whole or not at all, and only when no driver holds an
	// operation under it. The FOR UPDATE below takes the parent row, which
	// serializes this against an apply-level claim but says nothing about an
	// operation-level one: a driver holding only an operation lease never bumps
	// the parent, so under fan-out the parent sits failed_retryable on one
	// deployment's spent retry budget while a sibling deployment drives
	// underneath it, and both selection arms reach it there — the budget arm as
	// soon as the last redispatch consumes it, the freshness arm whenever that
	// sibling's copy outlives the window, which is likeliest on exactly the
	// tables that take longest.
	//
	// Writing that sibling's rows would be unrecoverable rather than merely
	// wrong. A terminal stored task is the durable final answer the drive
	// reconciles forward from (ST-4), so the live drive never moves it back: the
	// healthy deployment settles failed on a verdict no driver wrote.
	//
	// Passing over the apply costs nothing but a pass. This runs as a sweep, so
	// an apply it declines is offered again on the next one, once that drive has
	// ended or its lease has gone stale.
	undrivenApply := undrivenApplyGate(s.dialect)

	// Oldest first, so a backlog drains in the order it accumulated rather than
	// leaving the same tail unexpired every pass.
	//
	// The ordering rides an index on (state, updated_at) rather than sorting.
	// That is what makes the LIMIT bound the work: without an index in the
	// ordering's own direction the sort has to see every failed_retryable row
	// before it can take the first page, so the lease gate below would be
	// evaluated once per row in the state rather than once per row returned.
	//
	// An apply SchemaBot stopped because an operation ended before a deferred
	// cutover is settled by SettleAppliesStoppedForEndedOperation instead. That
	// settlement keeps the stopped operations' tasks stopped, with their saved
	// work, where this one would fail them. An apply that sweep is about to
	// stop is passed over too: its held operations may all be parked at the
	// cutover, which leaves no driver to keep this pass off it, and expiring it
	// first would fail the apply with those operations still holding their
	// targets.
	endedOperationStop, endedOperationStopArgs := "", []any(nil)
	if len(endedOperationStopTypes) > 0 {
		held, heldArgs := s.heldByEndedOperationSQL(endedOperationStopTypes)
		endedOperationStop, endedOperationStopArgs = "AND NOT ("+held+")", heldArgs
	}
	args := append([]any{state.Apply.FailedRetryable}, retryBudgetSpentArgs()...)
	args = append(args, retryableRecoveryFreshnessDays,
		storage.ControlOperationStop, storage.ControlRequestPending, storage.EndedOperationStopCaller)
	args = append(args, endedOperationStopArgs...)
	args = append(args, limit)
	rows, err := tx.QueryContext(ctx, `
		SELECT `+applyColumns+`
		FROM applies
		WHERE state = ? AND (
			`+retryBudgetSpentSQL+`
			OR updated_at < `+s.dialect.RelativeTime(TimestampPrecisionDefault, BeforeCurrentTime, ParameterIntervalAmount(), IntervalDay)+`
		)
			AND NOT EXISTS (
				SELECT 1 FROM apply_control_requests req
				WHERE req.apply_id = applies.id AND req.operation = ? AND req.status = ? AND req.requested_by = ?
			)
			`+endedOperationStop+`
			AND `+undrivenApply+`
		ORDER BY updated_at
		LIMIT ?
		FOR UPDATE
	`, args...)
	if err != nil {
		return nil, fmt.Errorf("query expired retryable applies: %w", err)
	}
	applies, err := scanApplies(rows)
	utils.CloseAndLog(rows)
	if err != nil {
		return nil, fmt.Errorf("scan expired retryable applies: %w", err)
	}
	if len(applies) == 0 {
		if err := tx.Commit(); err != nil {
			return nil, fmt.Errorf("commit empty expire retryable applies: %w", err)
		}
		return nil, nil
	}

	// The selection is only a candidate scan: operation-only drivers never
	// claim the parent. Lock their rows too and recheck leases so a claim or
	// heartbeat that won after the scan causes the whole apply to be deferred.
	// AttachOperationWithTasks locks the parent, so no new sibling can attach
	// while we establish and hold this complete set of operation locks.
	applies, err = s.lockUndrivenCandidates(ctx, tx, "retryable expiry", applies)
	if err != nil {
		return nil, err
	}
	if len(applies) == 0 {
		if err := tx.Commit(); err != nil {
			return nil, fmt.Errorf("commit deferred expire retryable applies: %w", err)
		}
		return nil, nil
	}

	budgetSpent, err := retryBudgetSpentApplies(ctx, tx, applies)
	if err != nil {
		return nil, err
	}
	applyIDs := make([]any, 0, len(applies))
	expirations := make([]*storage.RetryableApplyExpiration, 0, len(applies))
	for _, apply := range applies {
		applyIDs = append(applyIDs, apply.ID)
		expirations = append(expirations, &storage.RetryableApplyExpiration{
			Apply:  apply,
			Reason: retryableExpirationReason(budgetSpent[apply.ID]),
		})
	}

	// The writes below carry no gate of their own, and each way a drive can be
	// claimed is excluded by a different thing.
	//
	// A parent-lease drive cannot start here. Starting one means first claiming
	// its operation and then passing ClaimApplyByID. For an apply with no
	// failed_retryable operation, the claim's predicate is the complement of
	// this selection term for term: expiry takes attempt >= maxRecoveryAttempts
	// OR a lapsed freshness window, and the claim's retryable clause requires
	// attempt < maxRecoveryAttempts AND a live one. failed_retryable is also
	// absent from claimableApplyStates(), so the claim's stale-lease clause
	// cannot reach one either. That disjointness is pinned as a pair rather than
	// per side — see
	// TestApplyStore_ExpireRetryableAndTheParentClaimNeverAdmitTheSameApply.
	// Once a failed_retryable operation has spent its own budget, expiry takes
	// the apply whatever the parent's attempt reads, and the claim may still
	// admit it: the operation's final redispatch spends its last attempt before
	// the parent claim runs. The operation lease that redispatch holds is what
	// excludes expiry then, through the lease gate rechecked above. The parent
	// FOR UPDATE is the backstop: ClaimApplyByID reads the same row FOR UPDATE
	// SKIP LOCKED, so a driver that had already taken an operation row releases
	// that lease instead of driving it (reconcileUnclaimableParent).
	//
	// An operation-lease drive is excluded by the locks taken just above instead,
	// because the parent FOR UPDATE says nothing about it: a multi-operation
	// drive never calls ClaimApplyByID, and FindNextApplyOperation locks
	// apply_operations while reading applies only inside EXISTS subqueries, which
	// take no lock. Both the parent and every operation are now locked and the
	// lease gate was rechecked under those locks, so claims and heartbeats cannot
	// change operation ownership until these writes commit (OW-8, ST-4).

	// A pending task never started: it was blocked behind the failure that made
	// the apply retryable, so expiring the apply cancels it — mirroring how a
	// sequential drive resolves the tables queued behind a failed one. Marking
	// it failed instead would misattribute the failure to a table that did no
	// work.
	// The DROP TABLE tasks these writes end record the copies they moved here,
	// as Update records them, so expiry never leaves a task ended without its
	// copies (OW-12).
	endingDropTasks, err := openDropTaskIDs(ctx, tx, fmt.Sprintf("apply_id IN (%s)", placeholders(len(applyIDs))), applyIDs...)
	if err != nil {
		return nil, fmt.Errorf("expire retryable applies: %w", err)
	}
	cancelArgs := []any{state.Task.Cancelled, state.Task.Pending}
	cancelArgs = append(cancelArgs, applyIDs...)
	_, err = tx.ExecContext(ctx, fmt.Sprintf(`
		UPDATE tasks
		SET state = ?, completed_at = COALESCE(completed_at, NOW()), updated_at = NOW()
		WHERE state = ? AND apply_id IN (%s)
	`, placeholders(len(applyIDs))), cancelArgs...)
	if err != nil {
		return nil, fmt.Errorf("cancel pending tasks for expired retryable applies: %w", err)
	}

	taskArgs := []any{state.Task.Failed}
	taskArgs = append(taskArgs, stringArgs(state.TerminalTaskStates)...)
	taskArgs = append(taskArgs, applyIDs...)
	_, err = tx.ExecContext(ctx, fmt.Sprintf(`
		UPDATE tasks
		SET state = ?, completed_at = COALESCE(completed_at, NOW()), updated_at = NOW()
		WHERE state NOT IN (%s) AND apply_id IN (%s)
	`, placeholders(len(state.TerminalTaskStates)), placeholders(len(applyIDs))), taskArgs...)
	if err != nil {
		return nil, fmt.Errorf("expire retryable tasks: %w", err)
	}
	if err := recordCopiesOfEndedTasks(ctx, tx, s.dialect, s.identity, endingDropTasks); err != nil {
		return nil, fmt.Errorf("expire retryable applies: %w", err)
	}

	// Terminalize the apply's retryable operation rows alongside the apply: once
	// the apply is being expired — whether its retry budget is spent or its
	// recovery freshness window has elapsed — the rollout's verdict is final, so
	// a per-deployment operation that was still retryable is permanently failed,
	// not retryable. The deployment-order claim gates read earlier.state from
	// apply_operations, so a row left failed_retryable would keep blocking a
	// healthy later deployment under on_failure "continue" even though the
	// rollout has already failed. Only failed_retryable rows are flipped — a
	// successor parked at waiting_for_cutover is a healthy deployment that must
	// still be allowed to cut over, so it is left untouched.
	opArgs := append([]any{state.ApplyOperation.Failed, state.ApplyOperation.FailedRetryable}, applyIDs...)
	_, err = tx.ExecContext(ctx, fmt.Sprintf(`
		UPDATE apply_operations
		SET state = ?, completed_at = COALESCE(completed_at, NOW()), updated_at = NOW()
		WHERE state = ? AND apply_id IN (%s)
	`, placeholders(len(applyIDs))), opArgs...)
	if err != nil {
		return nil, fmt.Errorf("expire retryable apply_operations: %w", err)
	}

	applyArgs := append([]any{state.Apply.Failed}, applyIDs...)
	_, err = tx.ExecContext(ctx, fmt.Sprintf(`
		UPDATE applies
		SET state = ?, completed_at = COALESCE(completed_at, NOW()), updated_at = NOW()
		WHERE id IN (%s)
	`, placeholders(len(applyIDs))), applyArgs...)
	if err != nil {
		return nil, fmt.Errorf("expire retryable applies: %w", err)
	}
	if err := commitOwingReleases(ctx, tx, settledTasks{dialect: s.dialect, scopeColumn: "t.apply_id", ids: applyIDs}); err != nil {
		return nil, fmt.Errorf("commit expire retryable applies: %w", err)
	}
	now := time.Now()
	for _, apply := range applies {
		apply.State = state.Apply.Failed
		apply.CompletedAt = &now
		apply.UpdatedAt = now
	}
	return expirations, nil
}

// ExpireRetryableOperations elects one instance per pass and expires under the
// lock. See storage.ApplyStore for the contract.
func (s *applyStore) ExpireRetryableOperations(ctx context.Context, limit int) ([]*storage.RetryableOperationExpiration, error) {
	return reapUnderElection(ctx, s.db, s.locker, retryableExpirySweep,
		func(ctx context.Context) ([]*storage.RetryableOperationExpiration, error) {
			return s.expireRetryableOperations(ctx, limit)
		})
}

// expireRetryableOperations transitions failed_retryable operation rows under
// running_degraded applies whose retry budget or recovery freshness window is
// spent to permanent failed, without electing an instance.
// ExpireRetryableOperations is the entry point that holds the lock; this is
// separate so the expiry itself can be exercised on its own.
//
// It is the degraded-rollout counterpart of expireRetryable. A rollout under
// which one deployment halt-failed while another paused failed_retryable is
// derived running_degraded, and the projection holds it there — nothing moves
// the parent back to failed_retryable — so the paused row is the one piece of
// retryable work expireRetryable's selection cannot see. This is the path that
// retires the row once its retry budget is spent or its recovery window has
// closed. Without it the row parks until an operator cancels, holding the
// rollout open and blocking every deployment ordered behind it. The operation
// claim's redispatch of the same row is this pass's complement: the claim
// admits the row while it is within budget and its window and charges each
// redispatch to the row's budget, so a paused row is either the claim's to
// retry or this pass's to retire, never both and never neither.
//
// Only the paused rows and their tasks are written. The parent keeps its state
// and heartbeat: once its last unsettled row has settled, the rollout
// projection re-derives the parent from its operations and publishes the
// verdict, which is the same path a drive takes when it settles the last row
// itself.
func (s *applyStore) expireRetryableOperations(ctx context.Context, limit int) ([]*storage.RetryableOperationExpiration, error) {
	if limit <= 0 {
		return nil, fmt.Errorf("expire retryable operations: limit must be positive, got %d", limit)
	}

	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, fmt.Errorf("begin expire retryable operations transaction: %w", err)
	}
	defer rollbackTx(ctx, tx, "expire retryable operations")

	// The same gate expireRetryable applies, for the same reason: a driver
	// holding a sibling under this parent is live work whose rows this pass
	// must not write over, and the parent FOR UPDATE alone says nothing about an
	// operation-level lease. The eligibility arms read the same budget and the
	// same window the operation claim reads when it redispatches a paused row
	// under a degraded rollout, so a row this pass takes is one no claim would
	// have admitted, and a row a claim would admit is never taken.
	undrivenApply := undrivenApplyGate(s.dialect)

	// The budget is each operation's own (retryBudgetSpentSQL), so the paused
	// row's attempt is what decides the budget arm, as it does for
	// expireRetryable. The window is the paused row's own as well: nothing
	// writes the parent when a member pauses under a rollout that is already
	// degraded, so the parent's clock would run from the failure that degraded
	// it and a member that copied for longer than the window would be retired
	// on its first pause. The row's updated_at is the lease heartbeat its last
	// driver left, which is when that member last made progress. The window
	// arm holds only once every paused row has aged past it, since every
	// paused row under the apply is retired together.
	args := append([]any{state.Apply.RunningDegraded}, retryBudgetSpentArgs()...)
	args = append(args, state.ApplyOperation.FailedRetryable, retryableRecoveryFreshnessDays, state.ApplyOperation.FailedRetryable, limit)
	rows, err := tx.QueryContext(ctx, `
		SELECT `+applyColumns+`
		FROM applies
		WHERE state = ? AND (
			`+retryBudgetSpentSQL+`
			OR NOT EXISTS (
				SELECT 1 FROM apply_operations fresh
				WHERE fresh.apply_id = applies.id AND fresh.state = ?
					AND fresh.updated_at >= `+s.dialect.RelativeTime(TimestampPrecisionDefault, BeforeCurrentTime, ParameterIntervalAmount(), IntervalDay)+`
			)
		)
			AND EXISTS (
				SELECT 1 FROM apply_operations paused
				WHERE paused.apply_id = applies.id AND paused.state = ?
			)
			AND `+undrivenApply+`
		ORDER BY updated_at
		LIMIT ?
		FOR UPDATE
	`, args...)
	if err != nil {
		return nil, fmt.Errorf("query degraded applies with expired retryable operations: %w", err)
	}
	applies, err := scanApplies(rows)
	utils.CloseAndLog(rows)
	if err != nil {
		return nil, fmt.Errorf("scan degraded applies with expired retryable operations: %w", err)
	}
	if len(applies) == 0 {
		if err := tx.Commit(); err != nil {
			return nil, fmt.Errorf("commit empty expire retryable operations: %w", err)
		}
		return nil, nil
	}

	applies, err = s.lockUndrivenCandidates(ctx, tx, "retryable operation expiry", applies)
	if err != nil {
		return nil, err
	}
	if len(applies) == 0 {
		if err := tx.Commit(); err != nil {
			return nil, fmt.Errorf("commit deferred expire retryable operations: %w", err)
		}
		return nil, nil
	}

	budgetSpent, err := retryBudgetSpentApplies(ctx, tx, applies)
	if err != nil {
		return nil, err
	}

	// Every operation row of every remaining apply is now locked by this
	// transaction, so the paused rows read here are the rows written below.
	parentsByID := make(map[int64]*storage.Apply, len(applies))
	applyIDs := make([]any, 0, len(applies))
	for _, apply := range applies {
		parentsByID[apply.ID] = apply
		applyIDs = append(applyIDs, apply.ID)
	}
	pausedArgs := append([]any{state.ApplyOperation.FailedRetryable}, applyIDs...)
	pausedRows, err := tx.QueryContext(ctx, fmt.Sprintf(`
		SELECT %s
		FROM apply_operations
		WHERE state = ? AND apply_id IN (%s)
		ORDER BY apply_id, id
	`, applyOperationColumns, placeholders(len(applyIDs))), pausedArgs...)
	if err != nil {
		return nil, fmt.Errorf("query expired retryable operations of %d degraded applies: %w", len(applies), err)
	}
	paused, err := scanApplyOperations(pausedRows)
	utils.CloseAndLog(pausedRows)
	if err != nil {
		return nil, fmt.Errorf("scan expired retryable operations of %d degraded applies: %w", len(applies), err)
	}
	operationIDs := make([]any, 0, len(paused))
	expirations := make([]*storage.RetryableOperationExpiration, 0, len(paused))
	pausedUnder := make(map[int64]bool, len(applies))
	for _, op := range paused {
		parent, ok := parentsByID[op.ApplyID]
		if !ok {
			return nil, fmt.Errorf("expire retryable operations: apply_operation %d belongs to apply %d, which was not selected", op.ID, op.ApplyID)
		}
		pausedUnder[parent.ID] = true
		operationIDs = append(operationIDs, op.ID)
		expirations = append(expirations, &storage.RetryableOperationExpiration{
			Apply:     parent,
			Operation: op,
			Reason:    retryableExpirationReason(budgetSpent[parent.ID]),
		})
	}
	// A candidate whose paused row settled between the selection and the lock
	// scan lost a race with another writer, and that writer's outcome stands.
	// It is left for the next pass to read afresh rather than failing the
	// batch over an apply that has nothing left to retire.
	for _, apply := range applies {
		if !pausedUnder[apply.ID] {
			slog.WarnContext(ctx, "expire retryable operations: the paused operation settled between the selection and the lock scan; the rollout is read again on the next pass",
				apply.LogAttrs()...)
		}
	}
	if len(paused) == 0 {
		if err := tx.Commit(); err != nil {
			return nil, fmt.Errorf("commit expire retryable operations with nothing left to retire: %w", err)
		}
		return nil, nil
	}

	// Tasks settle the way expireRetryable settles them, scoped to the paused
	// rows: a pending task was queued behind the failure and is cancelled, and
	// anything else still open is failed. A sibling's tasks are never reached,
	// because every task under a multi-operation apply carries the operation it
	// belongs to.
	endingDropTasks, err := openDropTaskIDs(ctx, tx, fmt.Sprintf("apply_operation_id IN (%s)", placeholders(len(operationIDs))), operationIDs...)
	if err != nil {
		return nil, fmt.Errorf("expire retryable operations: %w", err)
	}
	cancelArgs := []any{state.Task.Cancelled, state.Task.Pending}
	cancelArgs = append(cancelArgs, operationIDs...)
	_, err = tx.ExecContext(ctx, fmt.Sprintf(`
		UPDATE tasks
		SET state = ?, completed_at = COALESCE(completed_at, NOW()), updated_at = NOW()
		WHERE state = ? AND apply_operation_id IN (%s)
	`, placeholders(len(operationIDs))), cancelArgs...)
	if err != nil {
		return nil, fmt.Errorf("cancel pending tasks for expired retryable operations: %w", err)
	}

	taskArgs := []any{state.Task.Failed}
	taskArgs = append(taskArgs, stringArgs(state.TerminalTaskStates)...)
	taskArgs = append(taskArgs, operationIDs...)
	_, err = tx.ExecContext(ctx, fmt.Sprintf(`
		UPDATE tasks
		SET state = ?, completed_at = COALESCE(completed_at, NOW()), updated_at = NOW()
		WHERE state NOT IN (%s) AND apply_operation_id IN (%s)
	`, placeholders(len(state.TerminalTaskStates)), placeholders(len(operationIDs))), taskArgs...)
	if err != nil {
		return nil, fmt.Errorf("expire tasks of retryable operations: %w", err)
	}
	if err := recordCopiesOfEndedTasks(ctx, tx, s.dialect, s.identity, endingDropTasks); err != nil {
		return nil, fmt.Errorf("expire retryable operations: %w", err)
	}

	opArgs := []any{state.ApplyOperation.Failed, state.ApplyOperation.FailedRetryable}
	opArgs = append(opArgs, operationIDs...)
	_, err = tx.ExecContext(ctx, fmt.Sprintf(`
		UPDATE apply_operations
		SET state = ?, completed_at = COALESCE(completed_at, NOW()), updated_at = NOW()
		WHERE state = ? AND id IN (%s)
	`, placeholders(len(operationIDs))), opArgs...)
	if err != nil {
		return nil, fmt.Errorf("expire retryable operations: %w", err)
	}
	if err := commitOwingReleases(ctx, tx, settledTasks{dialect: s.dialect, scopeColumn: "t.apply_operation_id", ids: operationIDs}); err != nil {
		return nil, fmt.Errorf("commit expire retryable operations: %w", err)
	}
	now := time.Now()
	for _, op := range paused {
		op.State = state.ApplyOperation.Failed
		op.CompletedAt = &now
		op.UpdatedAt = now
	}
	return expirations, nil
}

// lockUndrivenCandidates narrows a candidate set whose parent rows tx already
// holds FOR UPDATE to the applies whose complete operation set could be locked
// and still reads as undriven under those locks. The order of the candidates
// is preserved. purpose names the caller's transaction in errors.
func (s *applyStore) lockUndrivenCandidates(ctx context.Context, tx *rebindTx, purpose string, candidates []*storage.Apply) ([]*storage.Apply, error) {
	candidateIDs := make([]int64, 0, len(candidates))
	for _, apply := range candidates {
		candidateIDs = append(candidateIDs, apply.ID)
	}
	undriven, err := s.lockUndrivenApplies(ctx, tx, purpose, candidateIDs)
	if err != nil {
		return nil, err
	}
	eligible := make([]*storage.Apply, 0, len(candidates))
	for _, apply := range candidates {
		if undriven[apply.ID] {
			eligible = append(eligible, apply)
		}
	}
	return eligible, nil
}

// lockUndrivenApplies requires every parent row to be locked by tx. It reports,
// per apply, whether that apply's complete operation set could be locked and
// still reads as undriven afterwards. The decision stays per apply: one
// candidate holding a live operation lease defers itself and nothing else.
//
// SKIP LOCKED avoids waiting for a claim that holds an operation and needs the
// parent to consume retry budget: waiting here would invert that lock order.
// A row a claim holds is therefore absent from the lock scan rather than waited
// on, which is why the locked rows are counted against a separate total instead
// of being trusted as the whole set — an aggregate over the same statement
// would only ever see the rows the lock succeeded on.
//
// The lock scan imposes no ordering. Its rows are only counted per apply, and
// SKIP LOCKED means no lock here ever waits, so acquisition order cannot form a
// cycle. Ordering it would only add a sort of the whole candidate set, taken
// while the blocking parent locks are held.
//
// Three statements over the whole candidate set rather than three per candidate:
// the expiry transaction holds blocking parent locks for as long as this runs,
// and AttachOperationWithTasks waits on those, so the cost of the recheck is
// paid by anything attaching an operation to one of these applies. Errors carry
// the candidate count rather than an apply id because the pass is one
// transaction — a failure rolls the whole batch back, so no single apply is the
// one that failed. purpose names the caller's transaction in those errors.
func (s *applyStore) lockUndrivenApplies(ctx context.Context, tx *rebindTx, purpose string, applyIDs []int64) (map[int64]bool, error) {
	undriven := make(map[int64]bool, len(applyIDs))
	if len(applyIDs) == 0 {
		return undriven, nil
	}
	args := make([]any, 0, len(applyIDs))
	for _, id := range applyIDs {
		args = append(args, id)
	}
	in := placeholders(len(applyIDs))

	locked := make(map[int64]int, len(applyIDs))
	rows, err := tx.QueryContext(ctx, fmt.Sprintf(`
		SELECT apply_id FROM apply_operations
		WHERE apply_id IN (%s)
		FOR UPDATE SKIP LOCKED
	`, in), args...)
	if err != nil {
		return nil, fmt.Errorf("lock operations for %s of %d applies: %w", purpose, len(applyIDs), err)
	}
	for rows.Next() {
		var applyID int64
		if err := rows.Scan(&applyID); err != nil {
			utils.CloseAndLog(rows)
			return nil, fmt.Errorf("scan locked operation for %s of %d applies: %w", purpose, len(applyIDs), err)
		}
		locked[applyID]++
	}
	err = rows.Err()
	utils.CloseAndLog(rows)
	if err != nil {
		return nil, fmt.Errorf("read locked operations for %s of %d applies: %w", purpose, len(applyIDs), err)
	}

	total := make(map[int64]int, len(applyIDs))
	totalRows, err := tx.QueryContext(ctx, fmt.Sprintf(`
		SELECT apply_id, COUNT(*) FROM apply_operations
		WHERE apply_id IN (%s)
		GROUP BY apply_id
	`, in), args...)
	if err != nil {
		return nil, fmt.Errorf("count operations for %s of %d applies: %w", purpose, len(applyIDs), err)
	}
	for totalRows.Next() {
		var applyID int64
		var count int
		if err := totalRows.Scan(&applyID, &count); err != nil {
			utils.CloseAndLog(totalRows)
			return nil, fmt.Errorf("scan operation count for %s of %d applies: %w", purpose, len(applyIDs), err)
		}
		total[applyID] = count
	}
	err = totalRows.Err()
	utils.CloseAndLog(totalRows)
	if err != nil {
		return nil, fmt.Errorf("read operation counts for %s of %d applies: %w", purpose, len(applyIDs), err)
	}

	// The bound inside the gate repeats the candidate list, so its placeholders
	// are bound a second time.
	gateArgs := make([]any, 0, len(args)*2)
	gateArgs = append(gateArgs, args...)
	gateArgs = append(gateArgs, args...)

	unleased := make(map[int64]bool, len(applyIDs))
	gateRows, err := tx.QueryContext(ctx, fmt.Sprintf(`
		SELECT id FROM applies
		WHERE id IN (%s) AND %s
	`, in, undrivenApplyGateBoundedTo(s.dialect, in)), gateArgs...)
	if err != nil {
		return nil, fmt.Errorf("recheck operation leases for %s of %d applies: %w", purpose, len(applyIDs), err)
	}
	for gateRows.Next() {
		var applyID int64
		if err := gateRows.Scan(&applyID); err != nil {
			utils.CloseAndLog(gateRows)
			return nil, fmt.Errorf("scan lease recheck for %s of %d applies: %w", purpose, len(applyIDs), err)
		}
		unleased[applyID] = true
	}
	err = gateRows.Err()
	utils.CloseAndLog(gateRows)
	if err != nil {
		return nil, fmt.Errorf("read lease recheck for %s of %d applies: %w", purpose, len(applyIDs), err)
	}

	// An apply with no operations has nothing to lock and nothing holding a
	// lease over it, so both counts are zero and the gate admits it.
	for _, id := range applyIDs {
		undriven[id] = locked[id] == total[id] && unleased[id]
	}
	return undriven, nil
}

func retryableExpirationReason(budgetSpent bool) storage.RetryableExpirationReason {
	if budgetSpent {
		return storage.RetryableExpirationAttemptBudget
	}
	return storage.RetryableExpirationRecoveryWindow
}

// retryBudgetSpentSQL, correlated to an applies row, holds when the apply's
// retry budget is spent. The budget is each operation's own, so it is spent
// when a failed_retryable operation has used all of its retries, which no
// redispatch can then run again, whatever the apply's attempt reads: the
// operation's attempt advances when it is claimed, before the parent claim
// that raises the apply's, so a parent claim that then fails leaves the apply
// behind. With no failed_retryable operation, the apply's own attempt decides.
// A sibling that spent its retries and then succeeded raises the apply's
// attempt, which records the highest of any operation, but spends nothing for
// a failed_retryable operation that has retries left. Bind it with
// retryBudgetSpentArgs.
const retryBudgetSpentSQL = `(
	EXISTS (
		SELECT 1 FROM apply_operations o
		WHERE o.apply_id = applies.id AND o.state = ? AND o.attempt >= ?
	)
	OR (
		applies.attempt >= ?
		AND NOT EXISTS (
			SELECT 1 FROM apply_operations o
			WHERE o.apply_id = applies.id AND o.state = ? AND o.attempt < ?
		)
	)
)`

// retryBudgetSpentArgs returns the arguments retryBudgetSpentSQL binds, in
// placeholder order.
func retryBudgetSpentArgs() []any {
	return []any{
		state.ApplyOperation.FailedRetryable, maxRecoveryAttempts,
		maxRecoveryAttempts,
		state.ApplyOperation.FailedRetryable, maxRecoveryAttempts,
	}
}

// retryBudgetSpentApplies reports which of applies have spent their retry
// budget (retryBudgetSpentSQL), so an expiry can say whether the budget or
// the recovery window ended the apply.
func retryBudgetSpentApplies(ctx context.Context, tx *rebindTx, applies []*storage.Apply) (map[int64]bool, error) {
	args := retryBudgetSpentArgs()
	for _, apply := range applies {
		args = append(args, apply.ID)
	}
	rows, err := tx.QueryContext(ctx, fmt.Sprintf(`
		SELECT id FROM applies
		WHERE `+retryBudgetSpentSQL+` AND id IN (%s)
	`, placeholders(len(applies))), args...)
	if err != nil {
		return nil, fmt.Errorf("read which expiring applies spent their retry budget: %w", err)
	}
	defer utils.CloseAndLog(rows)
	spent := make(map[int64]bool, len(applies))
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("scan expiring apply that spent its retry budget: %w", err)
		}
		spent[id] = true
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read which expiring applies spent their retry budget: %w", err)
	}
	return spent, nil
}

// GetByDatabase returns applies for a specific database and optionally filtered by dbType and environment.
// If dbType or environment are empty strings, they are not used as filters.
func (s *applyStore) GetByDatabase(ctx context.Context, database, dbType, environment string) ([]*storage.Apply, error) {
	database = storage.CanonicalKey(database)
	dbType = storage.CanonicalKey(dbType)
	environment = storage.CanonicalKey(environment)

	query := `
		SELECT ` + applyColumns + `
		FROM applies
		WHERE database_name = ?`
	args := []any{database}

	if dbType != "" {
		query += " AND database_type = ?"
		args = append(args, dbType)
	}
	if environment != "" {
		query += " AND environment = ?"
		args = append(args, environment)
	}
	query += " ORDER BY created_at DESC"

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("query applies for database %s: %w", database, err)
	}
	defer utils.CloseAndLog(rows)

	return scanApplies(rows)
}

// GetLatestByDatabase returns the most recently created apply for a database,
// or nil when it has none. An empty dbType or environment is not used as a
// filter. Applies created in the same instant are ordered by id, so the answer
// does not depend on how the database breaks the tie.
func (s *applyStore) GetLatestByDatabase(ctx context.Context, database, dbType, environment string) (*storage.Apply, error) {
	query, args := latestByDatabaseQuery(database, dbType, environment)
	apply, err := scanApply(s.db.QueryRowContext(ctx, query, args...))
	if err != nil {
		return nil, fmt.Errorf("query latest apply for database %s: %w", storage.CanonicalKey(database), err)
	}
	return apply, nil
}

// latestByDatabaseQuery builds the GetLatestByDatabase query. When it names an
// environment, idx_database_environment_created_id lets the engine read the
// database's applies in that environment newest first and stop at the first
// that matches, so the cost does not grow with the database's history. Without
// an environment no index serves the order; the logs lookup always names one.
func latestByDatabaseQuery(database, dbType, environment string) (string, []any) {
	query := `
		SELECT ` + applyColumns + `
		FROM applies
		WHERE database_name = ?`
	args := []any{storage.CanonicalKey(database)}

	if dbType = storage.CanonicalKey(dbType); dbType != "" {
		query += " AND database_type = ?"
		args = append(args, dbType)
	}
	if environment = storage.CanonicalKey(environment); environment != "" {
		query += " AND environment = ?"
		args = append(args, environment)
	}
	query += " ORDER BY created_at DESC, id DESC LIMIT 1"
	return query, args
}

// GetNextOnDeployment returns the first apply after apply on its target that
// targets deployment through the apply row or one of its operations.
func (s *applyStore) GetNextOnDeployment(ctx context.Context, apply *storage.Apply, deployment string) (*storage.Apply, error) {
	if apply == nil {
		return nil, fmt.Errorf("apply is required to find the next apply on its deployment")
	}
	database := storage.CanonicalKey(apply.Database)
	dbType := storage.CanonicalKey(apply.DatabaseType)
	environment := storage.CanonicalKey(apply.Environment)
	next, err := scanApply(s.db.QueryRowContext(ctx, `
		SELECT `+applyColumns+`
		FROM applies
		WHERE database_name = ? AND database_type = ? AND environment = ? AND id > ?
			AND (deployment = ? OR EXISTS (
				SELECT 1 FROM apply_operations WHERE apply_operations.apply_id = applies.id AND apply_operations.deployment = ?))
		ORDER BY id LIMIT 1`,
		database, dbType, environment, apply.ID, deployment, deployment))
	if err != nil {
		return nil, fmt.Errorf("query the next apply after %s on deployment %q: %w", apply.ApplyIdentifier, deployment, err)
	}
	return next, nil
}

// FindMissingSummaryComment returns GitHub-backed applies that reached a
// terminal state recently but whose progress comment was never followed by a
// summary comment. Used by summary reconciliation to post missing summaries.
//
// Four forms of "missing" qualify: no summary marker at all (the publisher
// never ran); a superseded marker (a stop's summary consumed by a resume
// rotation, so the summary for the current terminal state was never posted);
// a posted marker whose summarized state is not the apply's state (a stop's
// summary still active when the started apply reached its next terminal
// state, or one a resume rotated past after it did); and a summary claim sentinel (github_comment_id = 0) stale for longer than
// storage.SummaryClaimStaleAfter (the publisher claimed, then crashed before
// posting). A fresh sentinel is an in-flight publish and is left alone.
//
// Recency (storage.MissingSummaryLookback) and the settledFor floor are judged
// per state family: most terminal states stamp completed_at, but a stopped
// apply is resumable and keeps completed_at NULL, so it qualifies by updated_at
// instead.
func (s *applyStore) FindMissingSummaryComment(ctx context.Context, settledFor time.Duration, limit int) ([]*storage.Apply, error) {
	// The settle floor compares the same timestamp recency does: completed_at
	// for most terminal states, updated_at for a resumable stop.
	settled := "TRUE"
	var settledArgs []any
	if settledFor > 0 {
		settledBefore := s.dialect.RelativeTime(TimestampPrecisionDefault, BeforeCurrentTime, ParameterIntervalAmount(), IntervalSecond)
		settled = "((a.state = ? AND a.updated_at <= " + settledBefore + ") OR (a.state != ? AND a.completed_at <= " + settledBefore + "))"
		seconds := int64(settledFor / time.Second)
		settledArgs = []any{state.Apply.Stopped, seconds, state.Apply.Stopped, seconds}
	}
	args := []any{state.Apply.Completed, state.Apply.Failed, state.Apply.Reverted, state.Apply.Cancelled,
		state.Apply.Stopped, int64(storage.SummaryClaimStaleAfter.Seconds())}
	args = append(args, settledArgs...)
	args = append(args, limit)
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+applyColumnsForApplyAlias+`
		FROM applies a
		JOIN apply_comments acp ON acp.apply_id = a.id AND acp.comment_state = 'progress'
		LEFT JOIN apply_comments acs ON acs.apply_id = a.id AND acs.comment_state = 'summary'
		WHERE a.repository != ''
		  AND a.pull_request > 0
		  AND a.installation_id > 0
		  AND (
			(a.state IN (?, ?, ?, ?) AND a.completed_at > `+s.dialect.RelativeTime(TimestampPrecisionDefault, BeforeCurrentTime, LiteralIntervalAmount(missingSummaryLookbackHours), IntervalHour)+`)
			OR (a.state = ? AND a.updated_at > `+s.dialect.RelativeTime(TimestampPrecisionDefault, BeforeCurrentTime, LiteralIntervalAmount(missingSummaryLookbackHours), IntervalHour)+`)
		  )
		  AND (
			acs.id IS NULL
			OR acs.superseded_at IS NOT NULL
			OR (acs.github_comment_id != 0 AND acs.summarized_state IS NOT NULL AND acs.summarized_state != a.state)
			OR (acs.github_comment_id = 0 AND acs.updated_at < `+s.dialect.RelativeTime(TimestampPrecisionDefault, BeforeCurrentTime, ParameterIntervalAmount(), IntervalSecond)+`)
		  )
		  AND `+settled+`
		ORDER BY a.updated_at DESC
		LIMIT ?
	`, args...)
	if err != nil {
		return nil, fmt.Errorf("find terminal applies missing a summary comment: %w", err)
	}
	defer utils.CloseAndLog(rows)

	var applies []*storage.Apply
	for rows.Next() {
		apply, err := scanApplyInto(rows)
		if err != nil {
			return nil, fmt.Errorf("scan terminal apply missing a summary comment: %w", err)
		}
		applies = append(applies, apply)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate terminal applies missing a summary comment: %w", err)
	}
	return applies, nil
}

// missingSummaryLookbackHours is storage.MissingSummaryLookback in the whole
// hours the interval literal takes.
const missingSummaryLookbackHours = uint64(storage.MissingSummaryLookback / time.Hour)

// FindTerminalWithInProgressCheck returns terminal applies whose stored check
// state still names them as the in-progress apply. The newer-apply guard
// mirrors CompleteForApply's, so an apply the refresh could not complete is
// never returned.
func (s *applyStore) FindTerminalWithInProgressCheck(ctx context.Context, limit int) ([]*storage.Apply, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+applyColumnsForApplyAlias+`
		FROM checks c
		JOIN applies a ON a.id = c.apply_id
		WHERE c.status = ?
		  AND a.repository != ''
		  AND a.pull_request > 0
		  AND a.installation_id > 0
		  AND a.state IN (?, ?, ?, ?)
		  AND NOT EXISTS (
		    SELECT 1
		    FROM applies newer
		    WHERE newer.repository = c.repository
		      AND newer.pull_request = c.pull_request
		      AND newer.environment = c.environment
		      AND newer.database_type = c.database_type
		      AND newer.database_name = c.database_name
		      AND newer.id > a.id
		  )
		ORDER BY a.updated_at DESC
		LIMIT ?
	`, checkStatusInProgress, state.Apply.Completed, state.Apply.Failed, state.Apply.Reverted, state.Apply.Cancelled, limit)
	if err != nil {
		return nil, fmt.Errorf("find terminal applies with in-progress stored check state: %w", err)
	}
	defer utils.CloseAndLog(rows)

	var applies []*storage.Apply
	for rows.Next() {
		apply, err := scanApplyInto(rows)
		if err != nil {
			return nil, fmt.Errorf("scan terminal apply with in-progress stored check state: %w", err)
		}
		applies = append(applies, apply)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate terminal applies with in-progress stored check state: %w", err)
	}
	return applies, nil
}

// unpublishedOutcomeLookbackHours is storage.UnpublishedOutcomeLookback in the
// whole hours the interval literal takes.
const unpublishedOutcomeLookbackHours = uint64(storage.UnpublishedOutcomeLookback / time.Hour)

// FindTerminalWithUnpublishedCheck returns the newest apply for each target
// whose completed stored check state still carries an outcome publish token.
// The row is matched to its apply by target rather than by apply_id, because
// the action-required outcomes release the row's ownership. Recency and the
// settle floor are judged on the check row's updated_at, which the write that
// set the token stamped. Pages walk the apply id, which a failed publish does
// not move, so the rows that keep failing cannot take every page.
func (s *applyStore) FindTerminalWithUnpublishedCheck(ctx context.Context, settledFor time.Duration, afterApplyID int64, limit int) ([]*storage.Apply, error) {
	settled := "TRUE"
	var settledArgs []any
	if settledFor > 0 {
		settled = "c.updated_at <= " + s.dialect.RelativeTime(TimestampPrecisionDefault, BeforeCurrentTime, ParameterIntervalAmount(), IntervalSecond)
		settledArgs = []any{int64(settledFor / time.Second)}
	}
	args := []any{checkStatusCompleted}
	args = append(args, settledArgs...)
	args = append(args, state.Apply.Completed, state.Apply.Failed, state.Apply.Reverted, state.Apply.Cancelled, afterApplyID, limit)
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+applyColumnsForApplyAlias+`
		FROM checks c
		JOIN applies a
		  ON a.repository = c.repository
		 AND a.pull_request = c.pull_request
		 AND a.environment = c.environment
		 AND a.database_type = c.database_type
		 AND a.database_name = c.database_name
		WHERE c.outcome_publish_token IS NOT NULL
		  AND c.status = ?
		  AND c.updated_at > `+s.dialect.RelativeTime(TimestampPrecisionDefault, BeforeCurrentTime, LiteralIntervalAmount(unpublishedOutcomeLookbackHours), IntervalHour)+`
		  AND `+settled+`
		  AND a.repository != ''
		  AND a.pull_request > 0
		  AND a.installation_id > 0
		  AND a.state IN (?, ?, ?, ?)
		  AND a.id > ?
		  AND NOT EXISTS (
		    SELECT 1
		    FROM applies newer
		    WHERE newer.repository = c.repository
		      AND newer.pull_request = c.pull_request
		      AND newer.environment = c.environment
		      AND newer.database_type = c.database_type
		      AND newer.database_name = c.database_name
		      AND newer.id > a.id
		  )
		ORDER BY a.id
		LIMIT ?
	`, args...)
	if err != nil {
		return nil, fmt.Errorf("find terminal applies after apply row %d whose stored check outcome is unpublished: %w", afterApplyID, err)
	}
	defer utils.CloseAndLog(rows)

	var applies []*storage.Apply
	for rows.Next() {
		apply, err := scanApplyInto(rows)
		if err != nil {
			return nil, fmt.Errorf("scan terminal apply whose stored check outcome is unpublished: %w", err)
		}
		applies = append(applies, apply)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate terminal applies whose stored check outcome is unpublished: %w", err)
	}
	return applies, nil
}

// GetByPR returns all applies for a PR.
func (s *applyStore) GetByPR(ctx context.Context, repo string, pr int) ([]*storage.Apply, error) {
	repo = storage.CanonicalKey(repo)

	rows, err := s.db.QueryContext(ctx, `
		SELECT `+applyColumns+`
		FROM applies
		WHERE repository = ? AND pull_request = ?
		ORDER BY created_at DESC
	`, repo, pr)
	if err != nil {
		return nil, fmt.Errorf("query applies for %s#%d: %w", repo, pr, err)
	}
	defer utils.CloseAndLog(rows)

	return scanApplies(rows)
}

// ExistsForDatabaseHead reports whether any apply for the PR and database was
// created from a plan for headSHA. The LEFT JOIN keeps applies whose plan row
// was deleted: without the plan there is no proof of which head the apply came
// from, so it must count as matching any head rather than silently dropping
// out of the result.
func (s *applyStore) ExistsForDatabaseHead(ctx context.Context, repo string, pr int, database, databaseType, headSHA string) (bool, error) {
	repo = storage.CanonicalKey(repo)
	database = storage.CanonicalKey(database)
	databaseType = storage.CanonicalKey(databaseType)

	var exists bool
	err := s.db.QueryRowContext(ctx, `
		SELECT EXISTS (
			SELECT 1
			FROM applies a
			LEFT JOIN plans p ON p.id = a.plan_id
			WHERE a.repository = ? AND a.pull_request = ?
				AND a.database_name = ? AND a.database_type = ?
				AND (p.id IS NULL OR p.head_sha = ?)
		)
	`, repo, pr, database, databaseType, headSHA).Scan(&exists)
	if err != nil {
		return false, fmt.Errorf("check applies for %s#%d database %s (%s) head %s: %w", repo, pr, database, databaseType, headSHA, err)
	}
	return exists, nil
}

// scanApply scans a single apply row, returning nil if not found.
func scanApply(row *sql.Row) (*storage.Apply, error) {
	apply, err := scanApplyInto(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return apply, err
}

// scanApplies scans multiple apply rows.
func scanApplies(rows *sql.Rows) ([]*storage.Apply, error) {
	var applies []*storage.Apply
	for rows.Next() {
		apply, err := scanApplyInto(rows)
		if err != nil {
			return nil, err
		}
		applies = append(applies, apply)
	}
	return applies, rows.Err()
}

// scanApplyInto scans apply data from any scanner (Row or Rows).
func scanApplyInto(s scanner) (*storage.Apply, error) {
	var apply storage.Apply
	var leaseAcquiredAt, startedAt, completedAt, revertSkippedAt sql.NullTime
	var idempotencyKey sql.NullString
	var planCommentID sql.NullInt64
	var options, expectedOperationKeys []byte

	err := s.Scan(
		&apply.ID, &apply.ApplyIdentifier, &apply.LockID, &apply.PlanID,
		&apply.Database, &apply.DatabaseType,
		&apply.Repository, &apply.PullRequest, &apply.Environment, &apply.Deployment,
		&apply.Caller, &apply.InstallationID, &apply.ExternalID, &idempotencyKey, &expectedOperationKeys, &apply.Engine,
		&apply.State, &apply.ErrorMessage, &options, &apply.Attempt,
		&apply.LeaseOwner, &apply.LeaseToken, &leaseAcquiredAt,
		&apply.CreatedAt, &startedAt, &completedAt, &apply.UpdatedAt, &revertSkippedAt, &apply.SupersededBy, &planCommentID,
	)
	if err != nil {
		return nil, err
	}

	apply.IdempotencyKey = idempotencyKey.String
	apply.PlanCommentID = planCommentID.Int64
	apply.Options = options
	if len(expectedOperationKeys) > 0 {
		if err := json.Unmarshal(expectedOperationKeys, &apply.ExpectedOperationKeys); err != nil {
			return nil, fmt.Errorf("unmarshal expected_operation_keys for apply %s: %w", apply.ApplyIdentifier, err)
		}
	}

	if leaseAcquiredAt.Valid {
		apply.LeaseAcquiredAt = &leaseAcquiredAt.Time
	}

	if startedAt.Valid {
		apply.StartedAt = &startedAt.Time
	}
	if completedAt.Valid {
		apply.CompletedAt = &completedAt.Time
	}
	if revertSkippedAt.Valid {
		apply.RevertSkippedAt = &revertSkippedAt.Time
	}

	return &apply, nil
}
