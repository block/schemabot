// control.go implements runtime control operations for in-progress schema changes.
//
// While spirit.go handles the core lifecycle (Plan, Apply, Progress), this file
// provides operations that modify a running migration:
//   - Stop/Start: pause and resume copying (with checkpoint preservation)
//   - Cutover: trigger the final atomic table swap
//   - Revert/SkipRevert: roll back or skip rollback of completed changes
package spirit

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/block/schemabot/pkg/ui"

	"github.com/block/mysql"

	"github.com/block/spirit/pkg/dbconn/sqlescape"
	"github.com/block/spirit/pkg/status"
	"github.com/block/spirit/pkg/utils"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/mysqlconn"
)

// Stop pauses a running schema change.
// Spirit uses a checkpoint table to track progress, so the change can be resumed later.
// We force a checkpoint before canceling to preserve progress (Spirit only checkpoints every 50s).
// A change that has already settled, or settles while the checkpoint is written,
// keeps its outcome: see settledStopOutcome.
func (e *Engine) Stop(ctx context.Context, req *engine.ControlRequest) (*engine.ControlResult, error) {
	e.mu.Lock()
	rm := e.runningSchemaChange
	if rm == nil {
		if d := e.drainedOutcome; d != nil && d.state == engine.StateCompleted {
			// The change landed and was drained before the stop arrived. The
			// retained outcome is still this engine's answer for that change,
			// so the typed rejection has the caller reconcile to the completed
			// outcome — exactly as it would had the stop raced a tracked
			// completion.
			database := d.database
			e.mu.Unlock()
			return nil, engine.NewAlreadyCompletedError("Stop rejected: the schema change on database %s had already completed.", ui.CodeSpan(database))
		}
		// Spirit tracks the change in-process, so with nothing tracked there is
		// no change this instance could ever stop — retrying cannot make one
		// appear.
		e.mu.Unlock()
		return nil, engine.NewPermanentError("no active schema change to stop")
	}
	state := rm.state
	runners := rm.runners
	database := rm.database
	tables := rm.tables
	checkpointWindow := e.stopCheckpointWindow
	settleTimeout := e.interruptedRunnerSettleTimeout
	exit := rm.run.exit()
	e.mu.Unlock()

	logger := e.schemaChangeLogger(rm)
	if state == engine.StateStopped {
		// Stopped is provisional while the runner it stopped is still
		// returning: an earlier stop set it before waiting the runner out, and
		// the runner can still finish the change on its way out (see
		// settleAfterRunnerExit). A stop that overlaps that wait answers from
		// the runner's outcome, not from the provisional state, so a change
		// that lands is never reported stopped twice over. With no runner
		// alive the wait returns at once; a runner that will not come down
		// bounds this stop at its caller's context or the settle ceiling,
		// whichever ends first, and the caller retries.
		if err := waitForInterruptedRunner(ctx, exit, settleTimeout, logger, "stop", database, tables); err != nil {
			return nil, err
		}
		if err := settleAfterRunnerExit(e, rm, logger, "stop", database, tables); err != nil {
			return nil, err
		}
		result, err := settledStopOutcome(logger, engine.StateStopped, database, tables)
		if err != nil {
			return nil, err
		}
		// A repeated stop, such as a redelivered request or one sent again
		// after a pod restart, records the window again, so the stopped
		// change keeps showing how long it can wait whichever stop the
		// caller recorded last.
		result.Metadata = e.stoppedResumeWindow(ctx, rm, logger)
		return result, nil
	}
	if state.IsTerminal() {
		return settledStopOutcome(logger, state, database, tables)
	}

	// Force a checkpoint BEFORE canceling the context.
	// Spirit only checkpoints every 50s, so without this we could lose progress.
	if len(runners) > 0 && runners[0] != nil {
		logger.Info("forcing checkpoint before stop",
			"database", database,
			"tables", tables,
		)
		if err := runners[0].DumpCheckpoint(ctx); err != nil {
			// Log but don't fail - checkpoint might not be ready yet (early in execution)
			logger.Warn("could not force checkpoint before stop",
				"error", err,
			)
		}
	}
	if checkpointWindow != nil {
		checkpointWindow()
	}

	// Cancel the context to signal Spirit to stop. The change may have settled
	// on its own while the checkpoint was written, so its state is read again
	// under the same lock as the write: an outcome that landed first wins.
	e.mu.Lock()
	if current := rm.state; settledOutcomeOutranksStop(current) {
		// Unlike a stop that takes effect, this exit does not wait for the
		// runner goroutine: the change settled on its own, so there is no
		// cancel to wait out, and the goroutine finishes its teardown
		// independently. A caller must not read this refusal as the engine
		// having quiesced for the change.
		e.mu.Unlock()
		return settledStopOutcome(logger, current, database, tables)
	}
	if rm.cancelFunc != nil {
		rm.cancelFunc()
	}
	rm.state = engine.StateStopped
	exit = rm.run.exit()
	e.mu.Unlock()

	logger.Info("stop requested, waiting for goroutine",
		"database", database,
		"tables", tables,
	)

	if err := waitForInterruptedRunner(ctx, exit, settleTimeout, logger, "stop", database, tables); err != nil {
		return nil, err
	}
	if err := settleAfterRunnerExit(e, rm, logger, "stop", database, tables); err != nil {
		return nil, err
	}

	logger.Info("schema change stopped",
		"database", database,
		"tables", tables,
	)

	return &engine.ControlResult{
		Accepted: true,
		Message:  "Stopped - checkpoint saved for resume",
		Metadata: e.stoppedResumeWindow(ctx, rm, logger),
	}, nil
}

// interruptedRunnerSettleCeiling bounds how long a stop or cancel waits for
// the runner it interrupted to return when its caller sets no tighter bound.
// The durable stop and cancel consumers call with no deadline, so without it a
// runner that will not come down would hold the operator's request forever.
// A cancelled runner normally returns within seconds: what it waits out is
// its in-flight copy and checksum statements and, during a cutover, a table
// lock wait bounded by the cutover lock wait timeout. The ceiling is set to
// hold several of those. A runner still alive by then is reported as not
// settled, and the driver that holds the apply sends the request again.
const interruptedRunnerSettleCeiling = 2 * time.Minute

// waitForInterruptedRunner waits for the runner a stop or cancel has just
// interrupted to return, bounded by ctx and by settleTimeout. A runner that
// will not come down ends the wait with a retryable engine.NotSettledError,
// not a permanent one: the schema change stays tracked as stopped or cancelled
// with its runner still alive, no artifacts are released, and the same
// operation can be sent again once the runner has returned. Until then the
// engine starts no other run on the target: Start refuses to resume the
// change, and Apply drains the tracked change before it installs a new one.
func waitForInterruptedRunner(ctx context.Context, exit runExit, settleTimeout time.Duration, logger *slog.Logger, operation, database string, tables []string) error {
	started := time.Now()
	settle, cancel := context.WithTimeout(ctx, settleTimeout)
	defer cancel()
	err := exit.wait(settle)
	if err == nil {
		return nil
	}
	if exit.returned() {
		// The runner can return between the context ending and this check,
		// so the wait ending says nothing about a runner by itself. With the
		// run returned there is no runner left to wait out, and the stop or
		// cancel goes on as it would have.
		logger.Debug(operation+" wait ended at the caller's context with no runner alive; nothing to wait out",
			"database", database,
			"tables", tables,
			"reason", err,
		)
		return nil
	}
	waited := time.Since(started)
	if ctx.Err() == nil {
		logger.Warn(operation+" wait reached its settle ceiling before the runner returned; the schema change stays tracked and the "+operation+" can be sent again",
			"operation", operation,
			"database", database,
			"tables", tables,
			"settle_timeout", settleTimeout,
			"waited", waited,
		)
		// The ceiling's own deadline error is left off: the caller's context
		// has not ended, so the error must not read as it having done so to
		// anything that tests for context.DeadlineExceeded.
		return &engine.NotSettledError{Err: fmt.Errorf("%s on database %s tables %v: the runner has not returned within the %s settle ceiling; send the %s again once it has", operation, database, tables, settleTimeout, operation)}
	}
	logger.Warn(operation+" wait ended at the caller's context before the runner returned; the schema change stays tracked and the "+operation+" can be sent again",
		"operation", operation,
		"database", database,
		"tables", tables,
		"waited", waited,
		"error", err,
	)
	return &engine.NotSettledError{Err: fmt.Errorf("%s on database %s tables %v: the runner has not returned after %w; send the %s again once it has", operation, database, tables, err, operation)}
}

// settleAfterRunnerExit reads the change's state once its runner has returned
// from a stop or cancel. The runner can finish the change after the context
// was cancelled, as when a Spirit cutover commits just before the cancel
// reaches it, and the run then records the change completed
// (completeSchemaChange). That outcome stands: the stop or cancel is answered
// with the typed already-completed rejection, so the caller reconciles to the
// completed outcome, and a cancel drops no artifacts of a change that landed.
// Any other state is the stop or cancel taking effect, and nil is returned.
func settleAfterRunnerExit(e *Engine, rm *runningSchemaChange, logger *slog.Logger, operation, database string, tables []string) error {
	e.mu.Lock()
	state := rm.state
	e.mu.Unlock()
	if state != engine.StateCompleted {
		return nil
	}
	logger.Info(operation+" rejected: the schema change completed before the "+operation+" took effect",
		"database", database,
		"tables", tables,
	)
	return engine.NewAlreadyCompletedError("%s rejected: the schema change on database %s completed before the %s took effect", operation, database, operation)
}

// settledOutcomeOutranksStop reports whether the schema change settled on an
// outcome a stop must leave in place. Every terminal state but stopped does: a
// stopped change is already the pause the stop asks for.
func settledOutcomeOutranksStop(state engine.State) bool {
	return state.IsTerminal() && state != engine.StateStopped
}

// controlOutcomeStands reports whether the schema change carries the outcome
// of a stop or cancel the operator asked for, which a failure its run records
// afterwards must not replace.
func controlOutcomeStands(state engine.State) bool {
	return state == engine.StateStopped || state == engine.StateCancelled
}

// settledStopOutcome answers a stop that finds the schema change already
// settled, leaving the settled state in place. Only a change still in motion
// can be paused: a stopped change already is, and a completed, failed, or
// cancelled change has an outcome of its own that a stop must never relabel as
// a resumable pause.
func settledStopOutcome(logger *slog.Logger, state engine.State, database string, tables []string) (*engine.ControlResult, error) {
	switch state {
	case engine.StateStopped:
		logger.Info("stop requested for a schema change that is already stopped; nothing to do",
			"database", database,
			"tables", tables,
		)
		return &engine.ControlResult{
			Accepted: true,
			Message:  "Already stopped",
		}, nil
	case engine.StateCompleted:
		// The change landed before the stop arrived. Recording it as stopped
		// would misrepresent the target; the typed rejection has the caller
		// reconcile to the completed outcome instead.
		logger.Info("stop rejected: the schema change completed before the stop arrived",
			"database", database,
			"tables", tables,
		)
		return nil, engine.NewAlreadyCompletedError("Stop rejected: the schema change on database %s had already completed.", ui.CodeSpan(database))
	case engine.StateFailed:
		// Start resumes a stopped change from its checkpoint, so recording a
		// failure as stopped would offer the operator a resume of a change that
		// failed. The failure stands and recovery is a fresh plan and apply;
		// retrying the stop can never change that.
		logger.Warn("stop rejected: the schema change failed before the stop arrived; it stays failed",
			"database", database,
			"tables", tables,
		)
		return nil, engine.NewSettledOutcomeError("Stop rejected: the schema change on database %s had already failed. Plan and apply again to retry.", ui.CodeSpan(database))
	default:
		logger.Warn("stop rejected: the schema change already settled before the stop arrived; its state stays in place",
			"database", database,
			"tables", tables,
			"state", state,
		)
		return nil, engine.NewSettledOutcomeError("Stop rejected: the schema change on database %s was already %s. Plan and apply again to retry.", ui.CodeSpan(database), state)
	}
}

// Cancel terminates a running schema change without preserving a checkpoint for
// resume.
func (e *Engine) Cancel(ctx context.Context, req *engine.ControlRequest) (*engine.ControlResult, error) {
	e.mu.Lock()
	rm := e.runningSchemaChange
	if rm == nil {
		if d := e.drainedOutcome; d != nil && d.state == engine.StateCompleted {
			// The change landed and was drained before the cancel arrived. The
			// retained outcome is still this engine's answer for that change,
			// so the typed rejection has the caller reconcile to the completed
			// outcome — exactly as it would had the cancel raced a tracked
			// completion.
			database := d.database
			e.mu.Unlock()
			return nil, engine.NewAlreadyCompletedError("Cancel rejected: the schema change on database %s had already completed.", ui.CodeSpan(database))
		}
		// Spirit tracks the change in-process, so with nothing tracked there is
		// no change this instance could ever cancel — retrying cannot make one
		// appear.
		e.mu.Unlock()
		return nil, engine.NewPermanentError("no active schema change to cancel")
	}
	if rm.state == engine.StateCompleted {
		// The change landed before the cancel arrived. Marking it cancelled and
		// dropping its artifacts would misrepresent the target; the typed
		// rejection has the caller reconcile to the completed outcome instead.
		database := rm.database
		e.mu.Unlock()
		return nil, engine.NewAlreadyCompletedError("Cancel rejected: the schema change on database %s had already completed.", ui.CodeSpan(database))
	}
	if rm.state == engine.StateFailed {
		// The change failed before the cancel arrived. Recording it as cancelled
		// would replace the failure and its reason with an outcome the operator
		// chose; the failure stands, its artifacts stay exactly as any failure
		// leaves them, and recovery is a fresh plan and apply.
		database := rm.database
		tables := rm.tables
		e.mu.Unlock()
		e.schemaChangeLogger(rm).Warn("cancel rejected: the schema change failed before the cancel arrived; it stays failed",
			"database", database,
			"tables", tables,
		)
		return nil, engine.NewSettledOutcomeError("Cancel rejected: the schema change on database %s had already failed. Plan and apply again to retry.", ui.CodeSpan(database))
	}
	if len(rm.runners) > 0 && rm.runners[0] != nil {
		if runnerState := rm.runners[0].Progress().CurrentState; cutoverHasBegun(runnerState) {
			// The swap may already have moved the table. Interrupting it, or
			// recording the change as cancelled, would leave the target
			// ownership unknown and misstate what landed, so the cancel is
			// refused and the run finishes on its own.
			database := rm.database
			tables := rm.tables
			e.mu.Unlock()
			e.schemaChangeLogger(rm).Warn("cancel rejected: the cutover of the schema change has begun; the run finishes on its own",
				"database", database,
				"tables", tables,
				"spirit_state", runnerState.String(),
			)
			return nil, engine.NewSettledOutcomeError("Cancel rejected: the cutover of the schema change on database %s has begun. It finishes on its own.", ui.CodeSpan(database))
		}
	}
	database := rm.database
	tables := rm.tables
	if rm.cancelFunc != nil {
		rm.cancelFunc()
	}
	rm.state = engine.StateCancelled
	exit := rm.run.exit()
	settleTimeout := e.interruptedRunnerSettleTimeout
	e.mu.Unlock()

	logger := e.schemaChangeLogger(rm)
	logger.Info("cancel requested, waiting for goroutine",
		"database", database,
		"tables", tables,
	)
	if err := waitForInterruptedRunner(ctx, exit, settleTimeout, logger, "cancel", database, tables); err != nil {
		return nil, err
	}
	if err := settleAfterRunnerExit(e, rm, logger, "cancel", database, tables); err != nil {
		return nil, err
	}

	logger.Info("schema change cancelled",
		"database", database,
		"tables", tables,
	)
	if err := e.dropCancelledArtifacts(context.WithoutCancel(ctx), rm); err != nil {
		return nil, err
	}
	e.mu.Lock()
	if e.runningSchemaChange == rm {
		e.runningSchemaChange = nil
	}
	e.mu.Unlock()

	return &engine.ControlResult{
		Accepted: true,
		Message:  "Cancelled",
	}, nil
}

// cancelledArtifactReleaseCeiling bounds the drops a cancel that reached a
// running schema change makes. Each DROP can wait on a metadata lock that
// unrelated traffic holds on the shadow table, and the cancel runs detached
// from its caller's context, so without a deadline that wait would leave the
// cancel unresolved for as long as the lock is held. It matches the budget a
// cancel with no runner alive gets for the same drops.
const cancelledArtifactReleaseCeiling = 10 * time.Minute

// dropCancelledArtifacts releases the artifacts of a schema change cancelled
// while this instance was still running it, using the connection details the
// runner holds. It disposes of them through the same policy as a cancel that
// arrives with no runner alive, so how a copy is disposed of never depends on
// whether the instance that made it happened to survive. The release is bounded
// by the engine's cancelled artifact release timeout; a drop still waiting when
// it ends is killed on the server, and the error says what was dropped first.
func (e *Engine) dropCancelledArtifacts(ctx context.Context, rm *runningSchemaChange) error {
	if rm == nil || rm.host == "" {
		return fmt.Errorf("cancelled schema change cleanup missing connection details")
	}
	ctx, cancel := context.WithTimeout(ctx, e.cancelledArtifactReleaseTimeout)
	defer cancel()
	cfg := mysql.NewConfig()
	cfg.User = rm.username
	cfg.Passwd = rm.password
	cfg.Net = "tcp"
	cfg.Addr = rm.host
	cfg.DBName = rm.database
	cfg.InterpolateParams = true
	db, err := mysqlconn.Open(cfg.FormatDSN())
	if err != nil {
		return fmt.Errorf("open database %s to clean up cancelled schema change artifacts: %w", rm.database, err)
	}
	defer utils.CloseAndLog(db)
	if err := db.PingContext(ctx); err != nil {
		return fmt.Errorf("connect to database %s to clean up cancelled schema change artifacts: %w", rm.database, err)
	}
	result, err := e.releaseArtifacts(ctx, db, rm.database, rm.tables)
	if err != nil {
		// The error alone reads as nothing reclaimed, but the copy may already
		// be dropped, so say what went before failing the cancel.
		e.schemaChangeLogger(rm).Warn("cancelled schema change artifact release failed part-way",
			"database", rm.database,
			"tables", rm.tables,
			"discarded", result.Discarded,
			"retained", result.Retained,
			"timeout", e.cancelledArtifactReleaseTimeout,
			"error", err)
		if ctx.Err() != nil {
			return fmt.Errorf("release the cancelled schema change's artifacts in database %s within %s: %w", rm.database, e.cancelledArtifactReleaseTimeout, err)
		}
		return err
	}
	return nil
}

// Start resumes a stopped schema change.
// Spirit automatically resumes from its checkpoint table, which stores:
// - copier watermark (where the copy was)
// - binlog position (for replication replay)
// - the DDL statement being executed
// When Run() is called, Spirit checks for a checkpoint and resumes if found.
func (e *Engine) Start(ctx context.Context, req *engine.ControlRequest) (*engine.ControlResult, error) {
	// The state and the previous run are checked, and the resumed run is
	// claimed, in one critical section, so of two starts that race only one
	// resumes the change and the other finds it already running.
	e.mu.Lock()
	rm := e.runningSchemaChange
	if rm == nil {
		e.mu.Unlock()
		return nil, fmt.Errorf("no schema change to resume - use Apply to start a new one")
	}
	state := rm.state
	database := rm.database
	tables := rm.tables

	if state == engine.StateRunning {
		e.mu.Unlock()
		return &engine.ControlResult{
			Accepted: true,
			Message:  "Already running",
		}, nil
	}

	if state != engine.StateStopped {
		e.mu.Unlock()
		return nil, fmt.Errorf("cannot resume schema change in state %s", state)
	}

	if rm.run.alive() {
		e.mu.Unlock()
		// Stopped is provisional while the runner the stop interrupted is
		// still returning, as after a stop whose wait ended at its caller's
		// context. A resume now would run beside that runner on the same
		// tables, so the start is refused with a retryable error and succeeds
		// once the runner has returned.
		e.schemaChangeLogger(rm).Warn("start refused: the stopped runner has not returned; the schema change stays stopped and the start can be sent again",
			"database", database,
			"tables", tables,
		)
		return nil, fmt.Errorf("start on database %s tables %v: the stopped runner has not returned; send the start again once it has", database, tables)
	}

	host := rm.host
	username := rm.username
	password := rm.password
	// Verify we have credentials for resume
	if host == "" || username == "" {
		e.mu.Unlock()
		return nil, fmt.Errorf("credentials not available for resume")
	}
	originalDDLs := rm.originalDDLs
	combinedStatement := rm.combinedStatement
	deferCutover := rm.deferCutover
	directExecPolicy := rm.directPolicy

	// The resumed run's cancel is published with its running state, before
	// the run starts, so a halt that finds the run active always reaches it.
	bgCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	rm.state = engine.StateRunning
	rm.cancelFunc = cancel
	rm.owner = engine.WorkOwnerFromContext(ctx)
	rm.run.start(func() {
		defer cancel()
		if !e.stoppedStatementsEnded(bgCtx, host, username, password, database) {
			return
		}
		e.resumeSchemaChange(bgCtx, host, username, password, database, originalDDLs, combinedStatement, deferCutover, directExecPolicy)
	})
	e.mu.Unlock()

	e.schemaChangeLogger(rm).Info("resuming schema change",
		"database", database,
		"tables", tables,
	)

	return &engine.ControlResult{
		Accepted: true,
		Message:  "Resumed from checkpoint",
	}, nil
}

// statelessControlDatabase resolves the schema a stateless control operation
// (cutover or sentinel lookup without an in-memory schema change) addresses.
// The DSN's database wins: it carries the physical schema name, which can
// differ from the request's logical database name when the target maps
// namespaces to per-deployment physical schemas. The request database is only
// a fallback for DSNs without a schema.
func statelessControlDatabase(dsn, requestDatabase string) (string, error) {
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		return "", err
	}
	if cfg.DBName != "" {
		return cfg.DBName, nil
	}
	return requestDatabase, nil
}

// Cutover triggers the final table swap.
// When DeferCutOver was used, this triggers the deferred cutover by dropping
// Spirit's sentinel table (_spirit_sentinel).
func (e *Engine) Cutover(ctx context.Context, req *engine.ControlRequest) (*engine.ControlResult, error) {
	if req == nil {
		return nil, fmt.Errorf("cutover request is required")
	}
	if req.Credentials == nil || req.Credentials.DSN == "" {
		return nil, fmt.Errorf("DSN credentials required for cutover")
	}

	e.mu.Lock()
	rm := e.runningSchemaChange
	database := ""
	if rm != nil {
		if !rm.deferCutover {
			e.mu.Unlock()
			return &engine.ControlResult{
				Accepted: false,
				Message:  "schema change was not started with defer_cutover",
			}, nil
		}
		database = rm.database
	}
	e.mu.Unlock()

	// Stateless cutover — no in-memory schema change, or one without a
	// recorded database (e.g. after a restart) — addresses the schema the
	// DSN connects to.
	if database == "" {
		var err error
		database, err = statelessControlDatabase(req.Credentials.DSN, req.Database)
		if err != nil {
			return nil, fmt.Errorf("parse DSN for cutover database: %w", err)
		}
	}
	if database == "" {
		return nil, fmt.Errorf("database is required for cutover")
	}

	db, err := mysqlconn.Open(req.Credentials.DSN)
	if err != nil {
		return nil, fmt.Errorf("open connection for cutover: %w", err)
	}
	defer utils.CloseAndLog(db)

	if err := db.PingContext(ctx); err != nil {
		return nil, fmt.Errorf("ping database for cutover: %w", err)
	}

	// Drop the sentinel table - Spirit will detect this and proceed with cutover.
	// Cutover is asynchronous — Spirit performs the table swap in its goroutine.
	// The caller should poll Progress() for state transitions.
	_, err = db.ExecContext(ctx, fmt.Sprintf("DROP TABLE IF EXISTS %s.%s", sqlescape.EscapeIdentifier(database), sqlescape.EscapeIdentifier(deferredCutoverSentinelTable)))
	if err != nil {
		return nil, sentinelDropError(err)
	}

	e.schemaChangeLogger(rm).Info("sentinel table dropped, cutover will proceed", "database", database, "stateless", rm == nil)

	return &engine.ControlResult{
		Accepted:    true,
		Message:     "Cutover triggered - schema change will complete shortly",
		ResumeState: req.ResumeState,
	}, nil
}

// sentinelDropError classifies a failed sentinel drop. A connection that broke
// while the statement was in flight leaves it unknown whether the drop ran, and
// so whether Spirit is already cutting over: that is reported as an unknown
// outcome, and sending the cutover again is safe because the drop is
// idempotent. Any other error is a cutover the database refused.
func sentinelDropError(err error) error {
	wrapped := fmt.Errorf("drop sentinel table: %w", err)
	if errors.Is(err, mysql.ErrInvalidConn) || errors.Is(err, context.DeadlineExceeded) || engine.IsTransientTransportError(err) {
		return &engine.OutcomeUnknownError{Err: wrapped}
	}
	return wrapped
}

// DeferredCutoverSignalExists reports whether Spirit's deferred-cutover signal
// is still present in the target database.
func (e *Engine) DeferredCutoverSignalExists(ctx context.Context, req *engine.DeferredCutoverSignalRequest) (bool, error) {
	if req == nil {
		return false, fmt.Errorf("deferred cutover signal request is required")
	}
	if req.Credentials == nil || req.Credentials.DSN == "" {
		return false, fmt.Errorf("DSN credentials required for deferred cutover signal lookup")
	}

	// The sentinel lives in the schema the DSN connects to.
	database, err := statelessControlDatabase(req.Credentials.DSN, req.Database)
	if err != nil {
		return false, fmt.Errorf("parse DSN for deferred cutover signal database: %w", err)
	}
	if database == "" {
		return false, fmt.Errorf("database is required for deferred cutover signal lookup")
	}

	db, err := mysqlconn.Open(req.Credentials.DSN)
	if err != nil {
		return false, fmt.Errorf("open connection for deferred cutover signal lookup: %w", err)
	}
	defer utils.CloseAndLog(db)

	if err := db.PingContext(ctx); err != nil {
		return false, fmt.Errorf("ping database for deferred cutover signal lookup: %w", err)
	}

	var count int
	if err := db.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
		database, deferredCutoverSentinelTable,
	).Scan(&count); err != nil {
		return false, fmt.Errorf("query deferred cutover signal for database %s: %w", database, err)
	}
	return count > 0, nil
}

// Revert rolls back a completed schema change. Spirit has no revert window: the
// change is applied by copying into a shadow table and swapping it in, and once
// that swap lands there is no engine phase left to undo it from. The decline is
// deterministic for every schema change on this engine, so it is typed rather
// than returned as a generic failure, and a caller holding a durable revert
// request resolves it terminally instead of retrying a rejection that can never
// succeed.
func (e *Engine) Revert(ctx context.Context, req *engine.ControlRequest) (*engine.ControlResult, error) {
	return nil, engine.NewUnsupportedOperationError("revert is not supported for MySQL schema changes: the change is copied into a shadow table and swapped in, with no revert window to undo it from; undo it by planning and applying the inverse schema change")
}

// SkipRevert ends the revert window early. Spirit has no revert window to end,
// so the decline is deterministic and typed for the same reason as Revert.
func (e *Engine) SkipRevert(ctx context.Context, req *engine.ControlRequest) (*engine.ControlResult, error) {
	return nil, engine.NewUnsupportedOperationError("skip-revert is not supported for MySQL schema changes: there is no revert window to close, since the change is already permanent once it cuts over")
}

// cutoverHasBegun reports whether a runner in state s has started its cutover
// or moved past it into the reverse window or teardown. From that point Spirit
// itself no longer abandons the run on a fatal error, so a cancel must not
// interrupt it either. ErrCleanup is excluded: it is the teardown of a run
// that failed, which may never have reached its cutover.
func cutoverHasBegun(s status.State) bool {
	switch s {
	case status.CutOver, status.ReverseWindow, status.Close:
		return true
	default:
		return false
	}
}
