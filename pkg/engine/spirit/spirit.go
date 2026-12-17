// Package spirit implements the schema change engine for MySQL databases using Spirit.
//
// Spirit performs online schema changes using a gh-ost-style approach:
// - Creates a shadow table with the new schema
// - Copies data in chunks while capturing changes
// - Atomically swaps tables at cutover
//
// For simple changes that MySQL can execute instantly (instant DDL), Spirit
// detects this and uses instant DDL instead of a full table copy.
//
// The Plan operation uses the differ package to compute schema differences.
// The Apply operation uses Spirit's runner to execute changes.
package spirit

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	spiritlint "github.com/block/spirit/pkg/lint"
	spiritmigration "github.com/block/spirit/pkg/migration"
	"github.com/block/spirit/pkg/statement"
	"github.com/block/spirit/pkg/status"
	"github.com/block/spirit/pkg/table"
	"github.com/block/spirit/pkg/utils"

	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/engine/mysqlsize"
	"github.com/block/schemabot/pkg/lint"
	"github.com/block/schemabot/pkg/pendingdrops"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/targetauth"
)

// DefaultThreads is the default number of concurrent copier threads. On
// Aurora, Spirit's autoscaler sizes the pools from the instance and adjusts
// them from throttler feedback during the copy, overriding this value; on
// other MySQL targets it is the fixed copier thread count.
const DefaultThreads = 2

// DefaultLockWaitTimeout is how long Spirit waits for table locks. Spirit's
// ForceKill (on by default) kills blocking transactions at 90% of this
// timeout. It does not kill an explicit LOCK TABLES holder or a transaction
// heavier than dbconn.TransactionWeightThreshold — those are left to finish
// naturally within the timeout, since killing them is considered unsafe.
const DefaultLockWaitTimeout = 10 * time.Second

// Engine implements the engine.Engine interface for MySQL using Spirit.
type Engine struct {
	// ServerQuarantine lists, restores and expires the copies in the pending
	// drops database of the server behind a target. New must set it: an
	// Engine without one cannot answer any pending drops call.
	*pendingdrops.ServerQuarantine

	logger       *slog.Logger
	spiritLogger *slog.Logger // Logger for Spirit (may filter debug logs)
	linter       *lint.Linter

	// Configuration; immutable after New. Every schema change this engine runs
	// starts from these values.
	threads         int
	lockWaitTimeout time.Duration
	// debugLogs is toggled at runtime and read from the Spirit log filter on
	// every line a running schema change emits, so it is read without taking
	// the engine lock a logging path must never contend on.
	debugLogs           atomic.Bool
	disablePendingDrops bool

	// Resolved Settings applied to every Spirit run; immutable after New.
	checkpointMaxAge time.Duration

	// onLog routes Spirit logs to the ApplyLogStore, with table context. It is
	// swapped as drives hand the engine over and read from the log filter on
	// every line, so it is held in an atomic slot: a caller clearing it while a
	// runner is still logging must not race the read, and a load that hands back
	// a callback must hand back one whole enough to call.
	onLog atomic.Pointer[logCallback]

	// Running schema change state
	mu                  sync.Mutex
	runningSchemaChange *runningSchemaChange
	// unconfirmedStatements are statements stopped runs of this engine issued
	// that could not be confirmed to have ended on the server. A run does not
	// start on a database while one of them may still be running there. The
	// record lives only in memory, so a new Engine starts without it.
	unconfirmedStatements []unconfirmedStatement
	// drainedOutcome retains the terminal result of the last schema change
	// Drain released, so a progress poll that lands after the drain still
	// observes the outcome. Apply releases it when it accepts new work.
	drainedOutcome *drainedOutcome

	// drainRaceWindow is a test seam invoked between the drained goroutine's
	// exit and Drain's release of the tracked state, so tests can interleave
	// engine activity into that window deterministically.
	drainRaceWindow func()

	// stopCheckpointWindow is a test seam invoked between Stop's checkpoint
	// dump and its write of the stopped state, so tests can land an outcome in
	// that window deterministically.
	stopCheckpointWindow func()

	// dropTargetSeenWindow is a test seam invoked between the quarantine
	// seeing a DROP TABLE target on the target database and noting which
	// recorded copies of it are already in pending drops, so tests can change
	// either one in that window deterministically.
	dropTargetSeenWindow func()

	// sizeProbeFault is a test seam invoked with the plan-time size probe's
	// context when the probe starts. A non-nil error fails the probe, so tests
	// can prove a failed or slow probe never fails or stalls a plan.
	sizeProbeFault func(ctx context.Context) error

	// sizeProbeSQL is a test seam that rewrites each statement the size probe
	// sends, given the probe's context, so tests can make the server slow to
	// answer and prove every statement runs under the probe's budget.
	sizeProbeSQL func(ctx context.Context, stmt string) string

	// dropTablesQuietPeriod is how long a drop_tables entry must have gone
	// without a write before a plan proposes dropping it. New sets it to
	// defaultDropTablesQuietPeriod; it is a field so tests can shorten it.
	dropTablesQuietPeriod time.Duration

	// interruptedRunnerSettleTimeout bounds how long a stop or cancel waits
	// for the runner it interrupted to return. New sets it to
	// interruptedRunnerSettleCeiling; it is a field so tests can shorten it.
	interruptedRunnerSettleTimeout time.Duration

	// cancelledArtifactReleaseTimeout bounds how long a cancel that reached a
	// running schema change spends dropping what it left. New sets it to
	// cancelledArtifactReleaseCeiling; it is a field so tests can shorten it.
	cancelledArtifactReleaseTimeout time.Duration
}

// runningSchemaChange tracks the state of an in-progress schema change.
type runningSchemaChange struct {
	// logger is the logger scoped to this schema change, carrying the caller's triage
	// identity (apply id, repo, PR, environment); spiritLogger is the
	// filtered Spirit logger derived from it. Both fall back to the engine's
	// loggers when the caller did not provide one.
	logger       *slog.Logger
	spiritLogger *slog.Logger

	database          string            // MySQL database name parsed from DSN
	tableNamespace    map[string]string // table name → namespace (from ApplyRequest.Changes)
	tables            []string
	ddls              []string // DDL statement for each table
	originalDDLs      []string // Full statement list from Apply, in execution order; never overwritten so resume can run the whole plan
	combinedStatement string   // Original combined statement passed to Spirit (for checkpoint-safe restart)
	runners           []*spiritmigration.Runner
	progressCallback  func() string // returns Summary from Spirit's Progress API
	state             engine.State
	errorMessage      string // Error details when state is StateFailed
	permanentFailure  bool   // The failure reproduces on every retry, so it is reported as not retryable
	targetHeld        bool   // The run was refused the table because another run holds it (engine.ErrTargetHeld)
	started           time.Time
	deferCutover      bool // Whether to defer cutover until manual trigger

	// lastLiveTables is the most recent per-table progress built from a live
	// runner poll. The runners are closed by the time a drained outcome is
	// served, so this snapshot is how the outcome keeps the change's last
	// observed row counters instead of reporting zeroes.
	lastLiveTables []engine.TableProgress

	// directPolicy is the direct execution policy snapshotted at Apply, so a
	// resumed schema change routes with the same policy the apply started
	// with. directStatements tracks each direct-routed statement's lifecycle
	// for progress reporting.
	directPolicy     directPolicy
	directStatements []*directStatementProgress

	// quarantinedDrops records every table this attempt of the schema change
	// set out to move into pending drops, keyed by source table, so a DROP
	// phase replayed through Start skips the tables it already moved and still
	// fails on a table that vanished some other way. A table keeps every
	// destination recorded for it, oldest first, since a RENAME a stop
	// abandoned can still land after a replay recorded a newer one. It lives
	// in this process only; the target's quarantine log keeps the same record
	// durably for a schema change that names its apply (applyIdentifier).
	quarantinedDrops map[dropTarget][]pendingdrops.QuarantinedTable

	// movedCopies lists the copies confirmed to hold a dropped table's data,
	// oldest first: each destination a RENAME of this attempt landed at, and
	// each copy an earlier attempt moved that this one found in place.
	// Unlike quarantinedDrops it holds only copies known to exist, since
	// Progress reports it as the tables SchemaBot holds the data of.
	movedCopies []engine.MovedCopy

	// applyIdentifier names the apply this schema change belongs to
	// (engine.ApplyRequest.ApplyIdentifier), or is empty when it belongs to
	// none. It keys the target's quarantine log, so an attempt in another
	// process recognizes the tables this apply quarantined.
	applyIdentifier string

	// originApplyIdentifier names the apply as the control plane that
	// admitted it names it (engine.ApplyRequest.OriginApplyIdentifier), or is
	// empty when applyIdentifier is itself the origin. canonicalSchemas maps
	// each physical schema to the schema repository's name for it
	// (engine.ApplyRequest.CanonicalSchemas). A quarantined table's drop ID
	// derives from both (engine.DropIdentity), so one ID names the copy on every
	// target.
	originApplyIdentifier string
	canonicalSchemas      map[string]string

	// owner is the drive the run belongs to (engine.WithWorkOwner), set when
	// Apply starts the run and again when Start resumes it, under Engine.mu.
	owner string

	// For resume support
	cancelFunc context.CancelFunc
	host       string
	username   string
	password   string

	// run follows the goroutine executing the schema change, so a halt, drain,
	// stop, or start can tell work that is still running from work that has
	// already ended, and wait for it to return. Guarded by Engine.mu.
	run runTracker
}

// runTracker follows the current run of a schema change: the goroutine Apply
// starts, or the one Start resumes it in. Each run gets its own done channel,
// made and published in the same Engine.mu critical section that decides the
// run may start, and closed by the run goroutine as the last thing it does.
// A waiter takes the channel under Engine.mu and selects on it and its own
// context, so a waiter that gives up leaves nothing behind that a later run
// could collide with. Its zero value tracks no run. Guarded by Engine.mu.
type runTracker struct {
	// done is closed when the current run returns. It is nil until the first
	// run starts.
	done chan struct{}
}

// start claims a new run and launches it. The caller must hold Engine.mu, in
// the same critical section in which it checked that no earlier run is alive.
func (t *runTracker) start(run func()) {
	done := make(chan struct{})
	t.done = done
	go func() {
		defer close(done)
		run()
	}()
}

// alive reports whether the current run has not returned yet. The caller must
// hold Engine.mu.
func (t *runTracker) alive() bool {
	return !t.exit().returned()
}

// exit returns the handle a waiter uses to wait for the current run to return.
// The caller must hold Engine.mu; the handle itself is used without it.
func (t *runTracker) exit() runExit {
	return runExit{done: t.done}
}

// runExit is a waiter's handle on one run's return. A handle on no run reads
// as already returned.
type runExit struct {
	done <-chan struct{}
}

// returned reports whether the run has returned.
func (x runExit) returned() bool {
	if x.done == nil {
		return true
	}
	select {
	case <-x.done:
		return true
	default:
		return false
	}
}

// wait waits for the run to return, or for ctx to end. With no run alive there
// is nothing to wait for, so a run that has returned wins over a context that
// has ended, whichever happened first: the context's error is returned only
// while the run is still alive.
func (x runExit) wait(ctx context.Context) error {
	if x.returned() {
		return nil
	}
	select {
	case <-x.done:
		return nil
	case <-ctx.Done():
		if x.returned() {
			return nil
		}
		return ctx.Err()
	}
}

// waitWithoutBound waits for the run to return, however long it takes.
func (x runExit) waitWithoutBound() {
	if x.done != nil {
		<-x.done
	}
}

// Compile-time check that Engine implements the interface.
var _ engine.Engine = (*Engine)(nil)
var _ engine.Drainer = (*Engine)(nil)
var _ engine.ShutdownHalter = (*Engine)(nil)
var _ engine.OwnedWorkHalter = (*Engine)(nil)
var _ engine.DeferredCutoverSignalChecker = (*Engine)(nil)
var _ engine.CancelledArtifactReleaser = (*Engine)(nil)

// Config holds configuration for the Spirit engine.
type Config struct {
	Logger          *slog.Logger
	Threads         int
	LockWaitTimeout time.Duration
	DebugLogs       bool // Enable Spirit's verbose debug logs (replication events, etc.)

	// DisablePendingDrops executes DROP TABLE statements directly instead of
	// quarantining the table in the pending drops database. Quarantine is the
	// default because it keeps dropped table data recoverable until the
	// retention period expires.
	DisablePendingDrops bool

	// Settings tunes the Spirit runs the engine starts; zero-value fields
	// resolve to the fleet defaults (see settings.go).
	Settings Settings
}

// New creates a new Spirit engine.
func New(cfg Config) *Engine {
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	threads := cfg.Threads
	if threads == 0 {
		threads = DefaultThreads
	}

	lockWaitTimeout := cfg.LockWaitTimeout
	if lockWaitTimeout == 0 {
		lockWaitTimeout = DefaultLockWaitTimeout
	}

	checkpointMaxAge := cfg.Settings.CheckpointMaxAge
	if checkpointMaxAge == 0 {
		checkpointMaxAge = DefaultCheckpointMaxAge
	}

	eng := &Engine{
		ServerQuarantine:    pendingdrops.NewMySQLServerQuarantine(mysqlServer{}, logger),
		logger:              logger,
		linter:              lint.New(),
		threads:             threads,
		lockWaitTimeout:     lockWaitTimeout,
		disablePendingDrops: cfg.DisablePendingDrops,
		checkpointMaxAge:    checkpointMaxAge,

		dropTablesQuietPeriod:           defaultDropTablesQuietPeriod,
		interruptedRunnerSettleTimeout:  interruptedRunnerSettleCeiling,
		cancelledArtifactReleaseTimeout: cancelledArtifactReleaseCeiling,
	}
	eng.debugLogs.Store(cfg.DebugLogs)

	// Create Spirit logger with filter that checks debugLogs at runtime
	// and routes logs to ApplyLogStore via onLog callback
	eng.spiritLogger = slog.New(&spiritLogFilter{
		handler: logger.Handler(),
		debug:   &eng.debugLogs,
		onLog:   &eng.onLog,
	})

	return eng
}

func (e *Engine) Name() string {
	return "spirit"
}

// resolveChangeLoggers resolves the loggers for one schema change from the
// caller's optional request logger. When the caller provides a logger — bound
// with its triage identity (apply id, repo, PR, environment) — every engine
// line and every routed Spirit runner line for the change inherits that
// identity; otherwise the engine's configured loggers are used. The Spirit
// logger is rebuilt on the request logger's handler so it keeps the runtime
// debug-log filter and apply-log routing.
func (e *Engine) resolveChangeLoggers(reqLogger *slog.Logger) (logger, spiritLogger *slog.Logger) {
	if reqLogger == nil {
		return e.logger, e.spiritLogger
	}
	return reqLogger, slog.New(&spiritLogFilter{
		handler: reqLogger.Handler(),
		debug:   &e.debugLogs,
		onLog:   &e.onLog,
	})
}

// changeLogger returns the logger for the tracked schema change: the
// change-scoped logger bound by Apply when the caller provided one, or the
// engine's configured logger otherwise. Execution paths use it so every line
// about the running change carries the caller's triage identity.
func (e *Engine) changeLogger() *slog.Logger {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.runningSchemaChange != nil && e.runningSchemaChange.logger != nil {
		return e.runningSchemaChange.logger
	}
	return e.logger
}

// schemaChangeLogger returns the logger bound to the given schema change,
// falling back to the engine's configured logger when the change is nil or
// carries no caller-bound logger. Control paths that hold a specific change
// use it instead of changeLogger so their lines carry that change's triage
// identity even when the engine has since started tracking a different one.
// The change's logger is set once at creation, so no lock is needed.
func (e *Engine) schemaChangeLogger(rm *runningSchemaChange) *slog.Logger {
	if rm != nil && rm.logger != nil {
		return rm.logger
	}
	return e.logger
}

// changeSpiritLogger returns the filtered Spirit logger for the tracked
// schema change, falling back to the engine-level Spirit logger. Runner log
// lines routed through it inherit the change's triage identity.
func (e *Engine) changeSpiritLogger() *slog.Logger {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.runningSchemaChange != nil && e.runningSchemaChange.spiritLogger != nil {
		return e.runningSchemaChange.spiritLogger
	}
	return e.spiritLogger
}

// SetLogCallback sets a callback that receives Spirit log messages.
// Only INFO level and above are routed (DEBUG logs are filtered).
// The callback receives the log level, table name (if available), and message.
// Set to nil to disable log routing.
func (e *Engine) SetLogCallback(cb logCallback) {
	e.onLog.Store(&cb)
}

// SetDebugLogs enables or disables verbose Spirit debug logs at runtime.
// When disabled, noisy logs like "Received unknown event type" are filtered.
func (e *Engine) SetDebugLogs(enabled bool) {
	e.debugLogs.Store(enabled)
}

// DebugLogs returns whether verbose Spirit debug logs are enabled.
func (e *Engine) DebugLogs() bool {
	return e.debugLogs.Load()
}

// RegistersWorkSynchronously reports that Apply records the accepted schema
// change on this engine before it returns, so there is no window in which Spirit
// has accepted work it cannot yet describe. Spirit executes in a goroutine of
// this process with nothing to provision first, and the tracked state is
// published under the engine mutex before Apply returns; Drain and the cancel
// path are the only writers that clear it, and both mean the work is not coming
// back. A pending progress report for a task a driver believes is in flight is
// therefore conclusive rather than a phase to wait out.
func (e *Engine) RegistersWorkSynchronously() bool {
	return true
}

// Drain waits for any in-flight schema change goroutine to complete and clears
// the running schema change state. This ensures DB connections from a previous
// run are fully released before new operations begin.
//
// A schema change that ran to completion or failed is retained as a drained
// outcome so a progress poll that lands after the drain still observes the
// result instead of concluding no schema change ever ran. Draining an engine
// with nothing running changes nothing: an already-retained outcome stays
// retained.
//
// Drain waits without a bound, for a caller that owns the engine outright. A
// drive waits through DrainContext instead, so it never outlives its claim.
func (e *Engine) Drain() {
	rm, exit, raceWindow := e.trackedForDrain()
	if rm == nil {
		return
	}
	for {
		exit.waitWithoutBound()
		next, resumed := e.releaseDrained(rm, exit, raceWindow)
		if !resumed {
			return
		}
		exit = next
	}
}

// DrainContext is Drain bounded by ctx. When ctx ends before the schema change
// exits, it returns an error and leaves the change tracked, so the engine
// still reports it as holding the target. A run that Start resumes while the
// drain waits is waited for within the same ctx.
func (e *Engine) DrainContext(ctx context.Context) error {
	rm, exit, raceWindow := e.trackedForDrain()
	if rm == nil {
		return nil
	}
	for {
		if err := exit.wait(ctx); err != nil {
			database, tables := e.runTarget(rm)
			return fmt.Errorf("drain schema change on database %s tables %v: still running after %w", database, tables, err)
		}
		next, resumed := e.releaseDrained(rm, exit, raceWindow)
		if !resumed {
			return nil
		}
		exit = next
	}
}

// runTarget reads the database and tables of a run that may still be running.
// The run is still publishing its tables under e.mu, so they are read under it.
func (e *Engine) runTarget(rm *runningSchemaChange) (string, []string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return rm.database, rm.tables
}

// trackedForDrain returns the schema change a drain waits for, if any, and the
// handle on its current run's return.
func (e *Engine) trackedForDrain() (*runningSchemaChange, runExit, func()) {
	e.mu.Lock()
	defer e.mu.Unlock()
	rm := e.runningSchemaChange
	if rm == nil {
		return nil, runExit{}, e.drainRaceWindow
	}
	return rm, rm.run.exit(), e.drainRaceWindow
}

// releaseDrained stops tracking rm once the run the drain waited for, exited,
// has returned, keeping its outcome for a later progress poll. When Start has
// resumed rm in a new run since the drain took exited, rm stays tracked and
// releaseDrained returns the new run's handle with resumed set, so the drain
// waits for that run before it releases anything.
func (e *Engine) releaseDrained(rm *runningSchemaChange, exited runExit, raceWindow func()) (next runExit, resumed bool) {
	if raceWindow != nil {
		raceWindow()
	}

	e.mu.Lock()
	if e.runningSchemaChange != rm {
		// Another flow released or replaced the tracked state while this
		// drain waited — a newer accepted schema change or a concurrent
		// drain — and that flow owns the engine's state now.
		e.mu.Unlock()
		e.schemaChangeLogger(rm).Debug("drained schema change is no longer tracked; leaving the engine's current state in place",
			"database", rm.database, "tables", rm.tables)
		return runExit{}, false
	}
	if current := rm.run.exit(); current != exited {
		// Start resumed the change after the waited-for run returned. The
		// resumed run is still working on the target, so releasing rm now
		// would hide it from an ownership halt (OW-3) and let the caller
		// proceed as if the target had drained.
		database, tables := rm.database, rm.tables
		e.mu.Unlock()
		e.schemaChangeLogger(rm).Debug("drained schema change was resumed while the drain waited; waiting for the resumed run",
			"database", database, "tables", tables)
		return current, true
	}
	if retainsDrainedOutcome(rm.state) {
		e.drainedOutcome = newDrainedOutcome(rm)
	}
	e.runningSchemaChange = nil
	e.mu.Unlock()
	return runExit{}, false
}

// installRunningSchemaChange publishes rm as the engine's tracked schema
// change. Accepting new work releases the previous change's drained outcome in
// the same critical section, so no poll can ever observe the new change's
// tracked state alongside an older change's result — one schema change's
// outcome never bleeds into the next one's progress.
func (e *Engine) installRunningSchemaChange(rm *runningSchemaChange) {
	e.mu.Lock()
	e.runningSchemaChange = rm
	e.drainedOutcome = nil
	e.mu.Unlock()
}

// installAndRun publishes rm like installRunningSchemaChange and starts its
// run in the same critical section, so no halt, drain, or progress poll can
// find the change published without the run that executes it.
func (e *Engine) installAndRun(rm *runningSchemaChange, run func()) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.runningSchemaChange = rm
	e.drainedOutcome = nil
	rm.run.start(run)
}

// drainedOutcome is the retained result of a schema change that reached a
// terminal outcome before Drain released its tracked state. Progress serves it
// so a poll that lands after the drain reports the real result — the drain
// must never make a finished change look like one that never started. It lives
// under Engine.mu next to the tracked state it stands in for.
type drainedOutcome struct {
	state        engine.State
	database     string
	message      string
	errorMessage string // Failure details when state is StateFailed
	permanent    bool   // The failure reproduces on every retry
	targetHeld   bool   // The run was refused the table because another run holds it
	tables       []engine.TableProgress
	movedCopies  []engine.MovedCopy
}

// failureIsRetryable reports whether a progress result in state s offers the
// drive a retry: only a failure does, and only when retrying it could succeed.
// A permanent failure, such as a copy whose checksum keeps finding lost rows,
// would repeat the full table copy on every attempt and fail the same way.
func failureIsRetryable(s engine.State, permanent bool) bool {
	return s == engine.StateFailed && !permanent
}

// retainsDrainedOutcome reports whether a drained schema change's final state
// must stay observable to progress polls after the tracked state is released:
// the change ran to completion or failed. Stopped changes stay resumable
// through their stored checkpoint and cancelled changes resolve through the
// cancel call itself, so neither is retained.
func retainsDrainedOutcome(s engine.State) bool {
	return s == engine.StateCompleted || s == engine.StateFailed
}

// newDrainedOutcome snapshots the terminal result of a drained schema change.
// The runners are closed by the time the snapshot is served, so each table
// keeps the counters from the last live poll — a failure's last-known copy
// position is the operator's only remaining measure of how far it got, and a
// later sync must not overwrite the recorded position with zeroes. A change
// drained before any live poll observed per-table counters falls back to
// identity, DDL, and final state alone. The caller must hold e.mu.
func newDrainedOutcome(rm *runningSchemaChange) *drainedOutcome {
	var tables []engine.TableProgress
	if len(rm.lastLiveTables) > 0 {
		tables = make([]engine.TableProgress, 0, len(rm.lastLiveTables)+len(rm.directStatements))
		for _, tp := range rm.lastLiveTables {
			tp.State = string(rm.state)
			// ETA and throttle describe live pacing; a terminal outcome has
			// neither.
			tp.ETASeconds = 0
			tp.Throttled = false
			tp.ThrottleReason = ""
			if rm.state == engine.StateCompleted {
				tp.Progress = 100
				// The same total the live path reports for a finished copy.
				tp.RowsTotal = completedCopyTotal(tp.RowsCopied, tp.RowsTotal)
			}
			tables = append(tables, tp)
		}
	} else {
		tables = tableIdentityProgress(rm, string(rm.state))
		if rm.state == engine.StateCompleted {
			for i := range tables {
				tables[i].Progress = 100
			}
		}
	}
	tables = append(tables, directStatementTableProgress(rm)...)
	return &drainedOutcome{
		state:        rm.state,
		database:     rm.database,
		message:      fmt.Sprintf("Schema change %s", rm.state),
		errorMessage: rm.errorMessage,
		permanent:    rm.permanentFailure,
		targetHeld:   rm.targetHeld,
		tables:       tables,
		movedCopies:  slices.Clone(rm.movedCopies),
	}
}

// HaltForShutdown brings this instance's in-flight schema change down so the
// process can exit without leaving the target held. Spirit runs the copy in a
// goroutine of this process and holds an advisory lock on the table for as long
// as that goroutine lives, so a process that exits without halting it keeps the
// lock while no longer renewing the apply's lease — every driver that then
// reclaims the apply is refused the lock and burns a recovery attempt.
//
// A drive that hands its apply back for another driver halts its own run the
// same way, through HaltWorkOwnedBy, for the same reason: the work must not
// outlive the claim it was started under.
//
// This is not an operator stop. The tracked state is left alone so nothing
// reads the halt as an operator's decision to park the apply: the schema change
// is checkpointed and the apply stays active for another driver to claim and
// resume.
func (e *Engine) HaltForShutdown(ctx context.Context) error {
	return e.halt(ctx, func(*runningSchemaChange) bool { return true })
}

// HaltWorkOwnedBy halts like HaltForShutdown, but only a run that owner
// started. The run is selected and its owner compared under the same lock that
// publishes a new run, so a run another drive starts in its place is never the
// one this halt reaches.
func (e *Engine) HaltWorkOwnedBy(ctx context.Context, owner string) error {
	return e.halt(ctx, func(rm *runningSchemaChange) bool {
		if rm.owner == owner {
			return true
		}
		e.schemaChangeLogger(rm).Debug("schema change belongs to another drive; leaving it running",
			"database", rm.database, "tables", rm.tables)
		return false
	})
}

// halt brings the tracked run down when selected reports it is one to halt.
// selected is called under e.mu.
func (e *Engine) halt(ctx context.Context, selected func(*runningSchemaChange) bool) error {
	e.mu.Lock()
	rm := e.runningSchemaChange
	if rm == nil {
		e.mu.Unlock()
		return nil
	}
	if !selected(rm) {
		e.mu.Unlock()
		return nil
	}
	exit := rm.run.exit()
	if exit.returned() {
		database, tables, state := rm.database, rm.tables, rm.state
		e.mu.Unlock()
		e.schemaChangeLogger(rm).Debug("schema change has already ended; nothing to halt",
			"database", database, "tables", tables, "state", state)
		return nil
	}
	runners := rm.runners
	database := rm.database
	tables := rm.tables
	cancelRun := rm.cancelFunc
	outcome := rm.state
	e.mu.Unlock()

	logger := e.schemaChangeLogger(rm)

	// A change that has reached its outcome is only tearing down: checkpointing
	// it would write progress for work that is over, and cancelling would cut
	// short a teardown that releases the table on its own. Wait for it instead.
	if outcome.IsTerminal() {
		return waitForSchemaChangeExit(ctx, exit, database, tables)
	}

	// Checkpoint before cancelling. Spirit checkpoints on its own interval, so
	// without this the driver that reclaims the apply resumes from the last
	// periodic checkpoint and recopies everything written since.
	if len(runners) > 0 && runners[0] != nil {
		if err := runners[0].DumpCheckpoint(ctx); err != nil {
			logger.Warn("could not checkpoint before halting for shutdown; the schema change resumes from its last periodic checkpoint",
				"database", database, "tables", tables, "error", err)
		}
	}

	if cancelRun != nil {
		cancelRun()
	}

	if err := waitForSchemaChangeExit(ctx, exit, database, tables); err != nil {
		return err
	}
	logger.Info("schema change halted; the target's lock is released and the apply stays active for another driver",
		"database", database, "tables", tables)
	return nil
}

// waitForSchemaChangeExit waits for the change's run to return, bounded by ctx,
// so a runner that will not come down bounds the caller at ctx rather than
// blocking it forever.
func waitForSchemaChangeExit(ctx context.Context, exit runExit, database string, tables []string) error {
	if err := exit.wait(ctx); err != nil {
		return fmt.Errorf("halt schema change on database %s tables %v: still running after %w; the target may still be locked", database, tables, err)
	}
	return nil
}

// Plan computes the schema changes needed by diffing current schema against desired.
func (e *Engine) Plan(ctx context.Context, req *engine.PlanRequest) (*engine.PlanResult, error) {
	if req.Credentials == nil || req.Credentials.DSN == "" {
		return nil, fmt.Errorf("DSN credentials required for Spirit engine")
	}

	// Extract database name from DSN (DSN is the source of truth for actual database)
	host, _, _, database, err := parseDSN(req.Credentials.DSN)
	if err != nil {
		return nil, fmt.Errorf("parse DSN: %w", err)
	}

	// Every line of this plan names the target and the server it read, so a
	// slow plan in an environment with many targets can be traced to its
	// target and its server's region from the log alone.
	planLogAttrs := []any{"database", database, "target", req.Target, "target_addr", host}
	e.logger.Info("computing plan", append(slices.Clone(planLogAttrs), "schema_files", len(req.SchemaFiles))...)
	timings := planTimings{start: time.Now()}

	// Fetch current schema from database (use database from DSN, not req.Database)
	ignored, err := engine.NewIgnoredTables(req.IgnoreTables)
	if err != nil {
		return nil, fmt.Errorf("plan database %s: %w", database, err)
	}
	drops, err := engine.NewDroppedTables(req.DropTables)
	if err != nil {
		return nil, fmt.Errorf("plan database %s: %w", database, err)
	}
	if err := drops.RefuseIgnored(ignored); err != nil {
		return nil, fmt.Errorf("plan database %s: %w", database, err)
	}

	// The direct execution policy resolves refused statements to a direct or
	// blocked verdict below. A malformed policy fails the plan: silently
	// treating it as disabled would record blocked verdicts the apply-time
	// routing might not agree with.
	verdicts, err := e.NewExecutionVerdicts(req.Credentials)
	if err != nil {
		return nil, err
	}
	// A plan reads the target over one connection pool. The connect below
	// opens it with one dial, and the schema read grows it to at most
	// table.SchemaLoadConcurrency connections for its overlapping table reads.
	// The size probe, the policy bound's row estimates, the collation report's
	// charset defaults, the drop_tables write check, and the existing-copy
	// disclosure below reuse those connections, so no later step dials the
	// target again.
	defer verdicts.Close()
	target := verdicts.target

	connectStart := time.Now()
	if _, err := target.get(ctx); err != nil {
		return nil, fmt.Errorf("fetch current schema: %w", targetauth.Wrap(err))
	}
	timings.connect = time.Since(connectStart)
	loadStart := time.Now()
	current, err := e.fetchCurrentSchema(ctx, target, database, ignored, drops)
	if err != nil {
		return nil, fmt.Errorf("fetch current schema: %w", err)
	}
	timings.load = time.Since(loadStart)
	currentSchema, lowerCaseTableNames := current.tables, current.lowerCaseTableNames
	e.logger.Debug("fetched current schema", "database", database, "tables", len(currentSchema))
	for i, ts := range currentSchema {
		e.logger.Debug("current schema table", "index", i, "stmt", ts.Schema[:min(200, len(ts.Schema))])
	}
	exemptTables := exemptLiveTables(ignored, req, database, current)

	// Build list of desired table schemas from all namespaces. Every namespace
	// is diffed as one set against the database, so a table two schema files
	// declare, in one namespace or across them, is refused; files are read in
	// sorted order so the refusal names the same pair on every run. Each
	// table's namespace is recorded from its declaration, so the plan groups
	// changes by namespace from the parse rather than by searching the files.
	var desiredSchemas []table.TableSchema
	// Declarations compare table names the way the target does, so a pair the
	// target treats as one table is refused here with both files named,
	// rather than by the differ, which sees table names only.
	declared := engine.TableDeclarations{LowerCaseTableNames: lowerCaseTableNames}
	declaredByNamespace := make(map[string][]string, len(req.SchemaFiles))
	namespaceByTable := make(map[string]string)
	liveName := liveTableNameResolver(currentSchema, lowerCaseTableNames)
	for _, namespace := range slices.Sorted(maps.Keys(req.SchemaFiles)) {
		ns := req.SchemaFiles[namespace]
		for _, filename := range slices.Sorted(maps.Keys(ns.Files)) {
			tables, err := parseDesiredTables(namespace, filename, ns.Files[filename])
			if err != nil {
				return nil, err
			}
			for _, desired := range tables {
				if err := declared.Declare(namespace+"/"+filename, desired.table); err != nil {
					return nil, err
				}
				// The diff names a live table the way it exists, so every
				// lookup below keys the declaration by that spelling.
				name := liveName(desired.table)
				desiredSchemas = append(desiredSchemas, table.TableSchema{Name: name, Schema: desired.sql})
				declaredByNamespace[namespace] = append(declaredByNamespace[namespace], name)
				namespaceByTable[name] = namespace
			}
		}
	}

	// A table the config withholds that a schema file also declares is a
	// contradiction the diff below would resolve as a CREATE TABLE for a table
	// that already exists. Refuse in namespace order so the error names the
	// same namespace on every run. Each is a refusal of the schema files as
	// written, which the person who edits them fixes.
	for _, namespace := range slices.Sorted(maps.Keys(declaredByNamespace)) {
		if err := refuseDeclaredTables(namespace, declaredByNamespace[namespace], ignored, drops, current); err != nil {
			return nil, err
		}
	}

	// Use Spirit's PlanChanges to diff + lint in one call.
	// This combines DeclarativeToImperative (diff) with RunLinters (lint),
	// returning per-statement lint results with severity levels.
	// The differ matches table names the way the target compares them, so on a
	// server with lower_case_table_names set, a schema file that writes
	// `Orders` for a live `orders` plans an ALTER of `orders` rather than a
	// CREATE the server refuses and a DROP of the live table.
	diffOpts := statement.NewDiffOptions()
	diffOpts.LowerCaseTableNames = lowerCaseTableNames
	diffStart := time.Now()
	plan, err := lint.PlanChanges(currentSchema, desiredSchemas, diffOpts, e.linter.SpiritConfig())
	if err != nil {
		return nil, err
	}
	timings.diff = time.Since(diffStart)

	if !plan.HasChanges() {
		e.logger.Info("plan computed", slices.Concat(planLogAttrs, []any{"table_changes", 0}, timings.noChangesLogAttrs())...)
		// The exemption travels on a no-changes plan too: this is exactly where
		// a reviewer needs to tell a withheld live table from an unchanged one.
		// A plan with nothing to apply meets no copy, so it is checked by
		// construction.
		return &engine.PlanResult{
			PlanID:                engine.NewPlanID(),
			NoChanges:             true,
			ExistingCopiesChecked: true,
			ExemptTables:          exemptTables,
			UnmatchedDropTables:   current.unmatched,
		}, nil
	}

	// A drop_tables entry is dropped only once the target shows it has gone
	// the quiet period without a write. The check comes after the config's own
	// contradictions are refused above, so an entry that should not be listed
	// at all is reported as that, whatever the target says about its writes.
	if !drops.Empty() {
		db, err := target.get(ctx)
		if err != nil {
			return nil, fmt.Errorf("plan database %s: check when drop_tables entries were last written: %w", database, err)
		}
		if err := e.requireQuietDropTables(ctx, db, database, drops); err != nil {
			return nil, fmt.Errorf("plan database %s: %w", database, err)
		}
	}

	// The engine's refusal checks compare a redeclared column against its
	// current type, so each ALTER is classified alongside the table's current
	// definition. The diff only emits an ALTER for a table present in
	// currentSchema, so every ALTER below has an entry here.
	currentByTable := make(map[string]string, len(currentSchema))
	for _, ts := range currentSchema {
		currentByTable[ts.Name] = ts.Schema
	}
	// The collation report names the unique indexes that cover a re-collated
	// column as the desired definition leaves them.
	desiredByTable := make(map[string]string, len(desiredSchemas))
	for _, ts := range desiredSchemas {
		desiredByTable[ts.Name] = ts.Schema
	}
	collationDefaults := &targetCollationDefaults{target: target}
	defaultCollation := func(charset string) (string, error) {
		return collationDefaults.defaultCollation(ctx, charset)
	}

	// Best-effort per-table size estimates for plan display, read only for the
	// tables this plan touches so a database with many unrelated tables does
	// not pay for them. Sizes are informational — a failed or slow read must
	// not fail or stall the plan, so the probe runs under its own budget, and
	// a miss logs and renders the plan without sizes.
	// A table the plan creates has no size to read yet, so only existing
	// tables are probed: a plan that only creates tables never connects to
	// the target for sizes.
	sizedTables, createdTables := partitionByExistence(e.plannedTableNames(database, plan.Changes), currentByTable)
	if len(createdTables) > 0 {
		e.logger.Debug("tables the plan creates have no size estimate yet",
			"database", database, "tables", createdTables)
	}
	probeCtx, cancelProbe := context.WithTimeout(ctx, engine.TableSizeProbeTimeout)
	probeStart := time.Now()
	sizeEstimates, err := e.fetchTableSizeEstimates(probeCtx, target, database, sizedTables)
	timings.sizeProbe = time.Since(probeStart)
	cancelProbe()
	if err != nil {
		e.logger.Warn("table size estimates unavailable; the plan will omit table sizes",
			"database", database, "tables", sizedTables, "error", err)
		sizeEstimates = nil
	} else {
		e.logMissingSizeEstimates(database, sizedTables, sizeEstimates)
	}

	// Convert PlannedChanges to engine types
	var lintViolations []engine.LintViolation
	changes := make([]engine.TableChange, 0, len(plan.Changes))
	for _, pc := range plan.Changes {
		stmtType, _, err := ddl.ClassifyStatement(pc.Statement)
		if err != nil {
			return nil, err
		}
		change := engine.TableChange{
			Table:     pc.TableName,
			Operation: stmtType,
			DDL:       pc.Statement,
		}

		// Attach the plan-time size estimates statistics reported. A table
		// being created does not exist yet and gets none.
		if est, ok := sizeEstimates[pc.TableName]; ok {
			change.EstimatedRows = copyInt64(est.rows)
			change.EstimatedBytes = copyInt64(est.bytes)
		}

		// Error-severity violations mark the change as unsafe
		change.UnsafeReason, change.IsUnsafe = lint.PlannedChangeUnsafeReason(pc)

		// Execution-mode verdict: surface statements Spirit deterministically
		// refuses so the operator learns at plan time how the apply will
		// behave — routed to direct execution when the policy permits, or
		// guaranteed to fail when it doesn't. The diff emits only CREATE,
		// ALTER, and DROP. An ALTER can be refused here for its shape or its
		// table, and a CREATE TABLE for a privilege the target's user lacks.
		if stmtType == ddl.StatementCreateTable {
			if err := verdicts.recordPrivileges(ctx, &change); err != nil {
				return nil, err
			}
		}
		if verdictApplies(stmtType) {
			currentCreateTable, ok := currentByTable[pc.TableName]
			if !ok {
				return nil, fmt.Errorf("plan produced an ALTER for table %q, which has no current definition in database %q", pc.TableName, database)
			}
			if err := verdicts.record(ctx, &change, currentCreateTable); err != nil {
				return nil, err
			}
			desiredCreateTable, ok := desiredByTable[pc.TableName]
			if !ok {
				return nil, fmt.Errorf("plan produced an ALTER for table %q, which no schema file declares", pc.TableName)
			}
			change.CollationChanges, err = plannedCollationChanges(e.logger, pc.Statement, currentCreateTable, desiredCreateTable, defaultCollation)
			if err != nil {
				return nil, fmt.Errorf("resolve collation changes for table %q: %w", pc.TableName, err)
			}
		}

		changes = append(changes, change)

		// Collect lint violations from all severity levels
		lintViolations = append(lintViolations, lint.PlannedChangeViolations(pc)...)
	}

	// A drop_tables entry the naming conventions skip is in currentSchema only
	// so it can be dropped. A rollback restores the recorded definitions, so
	// recording one would have the rollback recreate an empty leftover that its
	// own resume, planning without the list, then refuses as a declared table
	// it never manages. A listed table with an ordinary name is one the plan
	// would drop anyway, and its definition is recorded as any other's.
	schemaChanges, err := groupChangesByNamespace(changes, withoutTables(currentSchema, current.reclaimed), namespaceByTable, req.SchemaFiles, database)
	if err != nil {
		return nil, err
	}

	// Applying this plan can meet a copy an earlier schema change left on the
	// target and continue it or destroy it. Disclose which, so that is known
	// before anyone confirms rather than after the copy is gone.
	copiesStart := time.Now()
	existingCopies, copiesChecked := e.plannedExistingCopies(ctx, target, database, changes, req.GroupedExecution)
	timings.existingCopies = time.Since(copiesStart)
	e.logger.Info("plan computed", slices.Concat(planLogAttrs, []any{"table_changes", len(changes)}, timings.logAttrs())...)
	return &engine.PlanResult{
		PlanID:                engine.NewPlanID(),
		Changes:               schemaChanges,
		LintViolations:        lintViolations,
		ExistingCopies:        existingCopies,
		ExistingCopiesChecked: copiesChecked,
		ExemptTables:          exemptTables,
		UnmatchedDropTables:   current.unmatched,
	}, nil
}

// exemptLiveTables builds the plan's disclosure of the live tables the diff
// never saw: the ones ignore_tables withheld, then the ones the underscore and
// archive naming conventions excluded, one group per reason. None of these
// tables has a declaring file, so the file-based attribution the table changes
// use cannot place them in a namespace: with one namespace in the request they
// belong to that namespace, and with several the unit being diffed is the
// database itself, which is what the disclosure then names.
func exemptLiveTables(ignored engine.IgnoredTables, req *engine.PlanRequest, database string, live *liveSchema) []*engine.ExemptTables {
	namespace := database
	if len(req.SchemaFiles) == 1 {
		for ns := range req.SchemaFiles {
			namespace = ns
		}
	}
	var groups []*engine.ExemptTables
	if exemption := ignored.Exemption(namespace, live.withheld); exemption != nil {
		groups = append(groups, exemption)
	}
	if len(live.underscore) > 0 {
		groups = append(groups, &engine.ExemptTables{Namespace: namespace, Tables: live.underscore, Reason: engine.ExemptReasonLeadingUnderscore})
	}
	if len(live.archive) > 0 {
		groups = append(groups, &engine.ExemptTables{Namespace: namespace, Tables: live.archive, Reason: engine.ExemptReasonArchiveNaming})
	}
	return groups
}

// refuseDeclaredTables refuses the tables a namespace's schema files declare
// that the config or the naming conventions withhold from the diff. Each is a
// plan refusal: the schema files or the config must change before the same
// request can plan.
func refuseDeclaredTables(namespace string, declared []string, ignored engine.IgnoredTables, drops engine.DroppedTables, live *liveSchema) error {
	if err := ignored.RefuseDeclared(namespace, declared); err != nil {
		return err
	}
	if err := drops.RefuseDeclared(namespace, declared); err != nil {
		return err
	}
	return refuseDeclaredSkippedTables(namespace, declared, live)
}

// refuseDeclaredSkippedTables refuses a schema file that declares a live table
// a naming convention keeps out of the diff. The diff never sees the live
// table, so it would propose CREATE TABLE for a table that already exists, and
// the apply would fail part way. Names compare ignoring case, the way
// IgnoredTables.RefuseDeclared compares them, because whether two spellings
// are one table is the target's answer.
func refuseDeclaredSkippedTables(namespace string, declared []string, live *liveSchema) error {
	skipped := make(map[string]string, len(live.underscore)+len(live.archive))
	for _, name := range live.underscore {
		skipped[schema.CaseFoldKey(name)] = "its name starts with \"_\""
	}
	for _, name := range live.archive {
		skipped[schema.CaseFoldKey(name)] = "its name follows the archive convention <name>_archive_YYYY"
	}
	for _, table := range declared {
		why, ok := skipped[schema.CaseFoldKey(table)]
		if !ok {
			continue
		}
		return &engine.PlanRefusedError{Err: fmt.Errorf("a schema file in namespace %q declares table %q, which the MySQL planner never manages because %s. Rename the table, or remove its schema file",
			namespace, table, why)}
	}
	return nil
}

// Apply starts executing a schema change plan using Spirit.
func (e *Engine) Apply(ctx context.Context, req *engine.ApplyRequest) (*engine.ApplyResult, error) {
	// Check for defer_cutover option
	deferCutover := req.Options["defer_cutover"] == "true"

	logger, spiritLogger := e.resolveChangeLoggers(req.Logger)

	logger.Info("applying plan",
		"database", req.Database,
		"ddl_count", len(req.FlatDDL()),
		"defer_cutover", deferCutover,
		"options", req.Options,
	)

	if req.Credentials == nil || req.Credentials.DSN == "" {
		return nil, fmt.Errorf("DSN credentials required for Spirit engine")
	}

	if len(req.FlatDDL()) == 0 {
		// An accepted no-op is still accepted work: release the previous
		// change's drained outcome so a poll after this accept reads an idle
		// engine rather than another change's result as its own.
		e.mu.Lock()
		e.drainedOutcome = nil
		e.mu.Unlock()
		return &engine.ApplyResult{
			Accepted: true,
			Message:  "No changes to apply",
		}, nil
	}

	// Resolve the direct execution policy up front so a malformed policy
	// rejects the apply before any state is created, and snapshot it on the
	// running change below so resume routes with the same policy.
	directExecPolicy, err := directPolicyFromMetadata(req.Credentials.Metadata)
	if err != nil {
		return nil, fmt.Errorf("resolve direct execution policy: %w", err)
	}

	// Parse DSN to extract connection info (DSN is the source of truth for actual database)
	host, username, password, database, err := parseDSN(req.Credentials.DSN)
	if err != nil {
		return nil, fmt.Errorf("parse DSN: %w", err)
	}

	// Wait for any in-flight schema change to fully exit before starting a new
	// one. This ensures the old Spirit runner's DB connections are released.
	// The wait ends with the caller's context, so a drive whose claim is gone
	// does not sit behind a run it can no longer act on.
	if err := e.DrainContext(ctx); err != nil {
		return nil, fmt.Errorf("wait for the previous schema change to exit: %w", err)
	}

	// Initialize running state and start background execution.
	// Build a table→namespace lookup from the apply request. Each SchemaChange
	// carries a namespace and a list of table changes. Spirit flattens all DDLs
	// into one execution, so we need to map each table back to its namespace
	// for progress key matching.
	tableNamespace := make(map[string]string)
	for _, sc := range req.Changes {
		for _, tc := range sc.TableChanges {
			tableNamespace[tc.Table] = sc.Namespace
		}
	}

	// Start schema change in background with cancellable context.
	// Use WithoutCancel to preserve context values (tracing) without inheriting
	// the request deadline — the schema change must outlive the API call.
	// Stop() and HaltForShutdown cancel via rm.cancelFunc, which is in place
	// before the run is published, so a halt that finds the run active always
	// reaches it.
	bgCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	rm := &runningSchemaChange{
		logger:                logger,
		spiritLogger:          spiritLogger,
		database:              database,
		tableNamespace:        tableNamespace,
		tables:                nil, // Tables will be populated by executeSchemaChange
		originalDDLs:          req.FlatDDL(),
		state:                 engine.StateRunning,
		started:               time.Now(),
		deferCutover:          deferCutover,
		directPolicy:          directExecPolicy,
		host:                  host,
		username:              username,
		password:              password,
		cancelFunc:            cancel,
		owner:                 engine.WorkOwnerFromContext(ctx),
		applyIdentifier:       req.ApplyIdentifier,
		originApplyIdentifier: req.OriginApplyIdentifier,
		canonicalSchemas:      maps.Clone(req.CanonicalSchemas),
	}
	e.installAndRun(rm, func() {
		defer cancel()
		if !e.stoppedStatementsEnded(bgCtx, host, username, password, database) {
			return
		}
		e.executeSchemaChange(bgCtx, host, username, password, database, req.FlatDDL(), deferCutover, directExecPolicy)
	})

	return &engine.ApplyResult{
		Accepted:    true,
		Message:     fmt.Sprintf("Started schema change with %d DDL statements", len(req.FlatDDL())),
		ResumeState: req.ResumeState,
	}, nil
}

// Progress returns the current schema change status.
// Uses Spirit's Progress API which returns a Summary string like "12.5% copyRows ETA 1h 30m"
func (e *Engine) Progress(ctx context.Context, req *engine.ProgressRequest) (*engine.ProgressResult, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.runningSchemaChange == nil {
		// A retained drained outcome is still this engine's answer for the
		// last schema change it ran; only a truly idle engine reports pending.
		if d := e.drainedOutcome; d != nil {
			return &engine.ProgressResult{
				State:        d.state,
				Message:      d.message,
				ErrorMessage: d.errorMessage,
				Retryable:    failureIsRetryable(d.state, d.permanent),
				TargetHeld:   d.state == engine.StateFailed && d.targetHeld,
				Tables:       slices.Clone(d.tables),
				ResumeState:  req.ResumeState,
				MovedCopies:  slices.Clone(d.movedCopies),
			}, nil
		}
		return &engine.ProgressResult{
			State:   engine.StatePending,
			Message: "No active schema change",
		}, nil
	}

	rm := e.runningSchemaChange

	// Get progress from the single runner (handles all tables together)
	message := fmt.Sprintf("Schema change %s", rm.state)
	var spiritState status.State
	var spiritProgress status.Progress
	if len(rm.runners) > 0 && rm.runners[0] != nil {
		spiritProgress = rm.runners[0].Progress()
		if spiritProgress.Summary != "" {
			message = spiritProgress.Summary
		}
		spiritState = spiritProgress.CurrentState
	}

	// Build table progress using Spirit's per-table progress if available
	var tableProgress []engine.TableProgress
	stateStr := spiritState.String()

	// Create a map of DDLs by table name for lookup
	ddlByTable := make(map[string]string)
	for i, tableName := range rm.tables {
		if i < len(rm.ddls) {
			ddlByTable[tableName] = rm.ddls[i]
		}
	}

	// If Spirit provides per-table progress, use it
	if len(spiritProgress.Tables) > 0 {
		tableProgress = buildSpiritTableProgress(spiritProgress, spiritState, ddlByTable, rm.tableNamespace)
		rm.lastLiveTables = slices.Clone(tableProgress)
	} else {
		// Fallback: no per-table progress available
		tableProgress = tableIdentityProgress(rm, stateStr)
		// Only show progress detail on first table
		if len(tableProgress) > 0 {
			tableProgress[0].ProgressDetail = message
		}
	}

	tableProgress = append(tableProgress, directStatementTableProgress(rm)...)

	state := progressState(rm, spiritState)

	// A stop still waiting for its runner says so. Otherwise, if state was
	// overridden and message is still the default fallback, update message to
	// match.
	defaultMessage := fmt.Sprintf("Schema change %s", rm.state)
	switch {
	case state == engine.StateRunning && rm.state == engine.StateStopped:
		// progressState reports a stopped change as running only while its
		// stop awaits the runner. Reading that from state, instead of checking
		// the runner again, keeps the state and the message on one
		// observation of a runner that can return at any moment.
		message = stoppingMessage
	case state != rm.state && message == defaultMessage:
		message = fmt.Sprintf("Schema change %s", state)
	}

	return &engine.ProgressResult{
		State:                 state,
		Message:               message,
		ErrorMessage:          rm.errorMessage,
		Retryable:             failureIsRetryable(state, rm.permanentFailure),
		TargetHeld:            state == engine.StateFailed && rm.targetHeld,
		Tables:                tableProgress,
		ResumeState:           req.ResumeState,
		ResumedFromCheckpoint: spiritProgress.Resume,
		MovedCopies:           slices.Clone(rm.movedCopies),
	}, nil
}

// tableIdentityProgress renders one entry per tracked table carrying identity,
// index-aligned DDL, and the given state — the shape shared by a live poll
// with no per-table progress from Spirit yet and a drained outcome captured
// before any live poll observed counters. Keeping the DDL index alignment in
// one place keeps the two consumers from drifting apart. The caller must hold
// e.mu.
func tableIdentityProgress(rm *runningSchemaChange, stateStr string) []engine.TableProgress {
	entries := make([]engine.TableProgress, 0, len(rm.tables))
	for i, tableName := range rm.tables {
		tp := engine.TableProgress{
			Namespace: rm.tableNamespace[tableName],
			Table:     tableName,
			State:     stateStr,
		}
		if i < len(rm.ddls) {
			tp.DDL = rm.ddls[i]
		}
		entries = append(entries, tp)
	}
	return entries
}

// directStatementTableProgress renders the schema change's direct-routed
// statements as table progress entries. Direct statements run outside the
// Spirit runner, so they report their own explicit lifecycle entries: no row
// counts or ETA, just the per-statement state transitions the executor
// recorded. The caller must hold e.mu.
func directStatementTableProgress(rm *runningSchemaChange) []engine.TableProgress {
	entries := make([]engine.TableProgress, 0, len(rm.directStatements))
	for _, ds := range rm.directStatements {
		tp := engine.TableProgress{
			Namespace:      rm.tableNamespace[ds.table],
			Table:          ds.table,
			DDL:            ds.ddl,
			State:          ds.state,
			ProgressDetail: "direct execution (native MySQL DDL)",
		}
		started := ds.startedAt
		tp.StartedAt = &started
		if ds.completedAt != nil {
			completed := *ds.completedAt
			tp.CompletedAt = &completed
		}
		if ds.state == directStateCompleted {
			tp.Progress = 100
		}
		entries = append(entries, tp)
	}
	return entries
}

// buildSpiritTableProgress maps Spirit's per-table progress into engine
// TableProgress. Spirit reports a single remaining row-copy estimate for the
// whole runner, so the ETA is surfaced on the tables still copying that have an
// established row total; completed tables keep 0, as do tables without a total
// yet and estimates that aren't ready (still measuring the copy rate, or
// essentially done).
//
// Spirit's per-table RowsTotal is a statistics-based estimate, not a count, so
// a finished copy can land above or below it. A finished table reports 100%
// and the total completedCopyTotal settles on, which surfaces read as the
// table's size.
func buildSpiritTableProgress(prog status.Progress, spiritState status.State, ddlByTable, tableNamespace map[string]string) []engine.TableProgress {
	stateStr := spiritState.String()
	var etaSeconds int64
	if prog.ETA.State == status.ETAReady {
		etaSeconds = int64(prog.ETA.Duration.Seconds())
	}
	tableProgress := make([]engine.TableProgress, 0, len(prog.Tables))
	for _, st := range prog.Tables {
		tp := engine.TableProgress{
			Namespace:  tableNamespace[st.TableName],
			Table:      st.TableName,
			DDL:        ddlByTable[st.TableName],
			State:      stateStr,
			RowsCopied: int64(st.RowsCopied),
			RowsTotal:  int64(st.RowsTotal),
		}
		if st.IsComplete {
			tp.RowsTotal = completedCopyTotal(tp.RowsCopied, tp.RowsTotal)
			tp.Progress = 100
			// While the runner works through its post-copy phases the table's
			// interesting state is that phase (applying accumulated changes,
			// verifying, cutting over), not the fact that its copy finished.
			// Keep the runner phase so consumers can surface post-copy work;
			// outside those phases the table is simply done copying while
			// other tables copy.
			if !spiritPostCopyPhase(spiritState) {
				tp.State = "completed"
			}
		} else if st.RowsTotal > 0 {
			// Clamp to 100 — concurrent inserts can push RowsCopied past the estimate.
			tp.Progress = min(int(float64(st.RowsCopied)/float64(st.RowsTotal)*100), 100)
			tp.ETASeconds = etaSeconds
		}
		// Spirit reports a single runner-wide checksum estimate (rows verified so
		// far / total to verify), populated only during the verification phase and zero
		// otherwise. Every table copy is complete by the time the verification phase
		// runs, so the estimate is stamped on all tables unconditionally.
		tp.ChecksumRowsChecked = int64(prog.Checksum.RowsChecked)
		tp.ChecksumRowsTotal = int64(prog.Checksum.RowsTotal)
		// Spirit's throttle status is likewise runner-wide and already scoped to
		// the paced phases (the row copy and the checksum verification; zero-valued
		// everywhere else). Stamp it on the tables participating in that paced
		// work — a table still copying, or every table during the verification — so a
		// completed table is never rendered as paused by another table's copy.
		// The reason is stamped only with the flag, keeping the contract that
		// an unthrottled table carries no reason.
		if tableInPacedPhase(st.IsComplete, spiritState) && prog.Throttle.Throttled {
			tp.Throttled = true
			tp.ThrottleReason = engine.SanitizeThrottleReason(prog.Throttle.Reason)
		}
		tableProgress = append(tableProgress, tp)
	}
	return tableProgress
}

// completedCopyTotal is the row total a finished copy reports. Spirit counts
// the rows its copy inserted, so a copy finishes short of the table's size
// whenever it skipped rows: the binlog applier wrote them first on a busy
// table, or a new UNIQUE key dropped duplicates. Only a count above the
// cardinality estimate proves the estimate low, so the total is raised to
// the count and never lowered to it.
func completedCopyTotal(rowsCopied, estimatedTotal int64) int64 {
	return max(rowsCopied, estimatedTotal)
}

// tableInPacedPhase reports whether a table is doing work the runner's
// throttler paces: its own row copy while incomplete, or the runner-wide
// checksum verification (which runs only after every copy finished).
func tableInPacedPhase(copyComplete bool, spiritState status.State) bool {
	return !copyComplete || spiritState == status.Checksum
}

// stopAwaitsRunner reports whether the change is marked stopped while the
// runner the stop interrupted has not returned, as after a stop whose wait
// ended at its caller's context. The runner can still finish the change on its
// way out, so stopped is not yet settled and Start refuses to resume it. A
// progress poll reports such a change as running, the state an engine reports
// for work still in motion, so no caller reads the stop as settled while the
// runner can still change the target. The caller must hold e.mu.
func stopAwaitsRunner(rm *runningSchemaChange) bool {
	return rm.state == engine.StateStopped && rm.run.alive()
}

// stoppingMessage is the progress message for a change whose stop is still
// waiting for the runner it interrupted.
const stoppingMessage = "Stopping: waiting for the interrupted runner to return"

// spiritPostCopyPhase reports whether the runner is in one of the active
// phases between finishing the row copy and finishing the cutover: applying
// the accumulated changeset, restoring deferred indexes, analyzing, verifying
// via checksum, or the cutover itself. During these phases the runner state is
// the whole schema change's state, so it is surfaced per table instead of
// "completed". Waiting states, the post-cutover reverse window, and teardown
// are excluded — those are reported through the apply-level state.
func spiritPostCopyPhase(s status.State) bool {
	switch s {
	case status.ApplyChangeset, status.RestoreSecondaryIndexes, status.AnalyzeTable,
		status.Checksum, status.PostChecksum, status.CutOver:
		return true
	default:
		return false
	}
}

// progressState resolves the state reported for a progress poll. The tracked
// state is authoritative for terminal outcomes: they are recorded before the
// runner is closed, so a runner observed mid-teardown never changes the
// recorded outcome. The one exception is a stop still waiting for the runner
// it interrupted (stopAwaitsRunner), which reports running until that runner
// returns. Spirit's status only refines a non-terminal state, e.g. surfacing
// the sentinel wait for a deferred cutover. The caller must hold e.mu.
func progressState(rm *runningSchemaChange, spiritState status.State) engine.State {
	if stopAwaitsRunner(rm) {
		return engine.StateRunning
	}
	state := rm.state
	if !state.IsTerminal() && spiritState == status.WaitingOnSentinelTable && rm.deferCutover {
		state = engine.StateWaitingForCutover
	}
	return state
}

// liveSchemaFilterOptions returns the loader options for a live-schema read.
//
// The loader drops an excluded table before reading its definition, so an
// exclusion moved to this side of it costs one SHOW CREATE TABLE per table it
// would have dropped — and turns a table that cannot be read into a failed
// plan, where the loader would never have looked at it. The archive exclusion
// therefore stays with the loader unless the config names a table the archive
// convention also excludes, which is the only case where the two orderings
// disagree about what the plan discloses.
//
// The test is on the entry's shape, not on whether it names a live table, so
// one archive-shaped entry takes the exclusion off the whole read even when it
// matches nothing — and the convention it matches is the one that partition
// rotation produces, where the affected set can be large. A pattern entry
// takes it off as well, since which names a pattern reaches is only known once
// the catalog is read. The loader decides
// before it has a name list to compare against, so shape is all this side can
// test; an exclusion that kept the cheap path for every archive table the
// config does not name would have to come from the loader, which already holds
// the full list from SHOW TABLES before it reads a definition.
//
// The leading-underscore exclusion stays with the loader unconditionally, so a
// table it excludes is disclosed under the naming convention, never as
// withheld by an ignore_tables entry that also names it. The loader reports
// every table either exclusion dropped, which is what the plan discloses.
func liveSchemaFilterOptions(ignored engine.IgnoredTables) []table.FilterOption {
	opts := []table.FilterOption{table.WithoutUnderscoreTables, table.WithStrippedAutoIncrement}
	if !ignored.MayWithhold(table.IsArchiveTable) {
		opts = append(opts, table.WithoutArchiveTables)
	}
	return opts
}

// liveTableNameResolver returns how a desired table's name is spelled for the
// plan's lookups. On a target that compares table names case-insensitively
// (lower_case_table_names nonzero), a desired table that matches a live one in
// another case is the live table, and the diff names it the way it exists, so
// the declaration is keyed by that spelling. A name with no live match, or any
// name on a case-sensitive target, is kept as written.
func liveTableNameResolver(current []table.TableSchema, lowerCaseTableNames int) func(string) string {
	if lowerCaseTableNames == 0 {
		return func(name string) string { return name }
	}
	byFolded := make(map[string]string, len(current))
	for _, ts := range current {
		byFolded[strings.ToLower(ts.Name)] = ts.Name
	}
	return func(name string) string {
		if live, ok := byFolded[strings.ToLower(name)]; ok {
			return live
		}
		return name
	}
}

// planTimings records how long each step of a plan took, so a slow plan can be
// traced to the connection, the schema read, the diff, or the target lookups
// that follow it from the logs alone. connect times the first handshake only:
// the connections the schema read adds for its overlapping table reads are
// dialled inside load.
type planTimings struct {
	start          time.Time
	connect        time.Duration
	load           time.Duration
	diff           time.Duration
	sizeProbe      time.Duration
	existingCopies time.Duration
}

func (t planTimings) logAttrs() []any {
	return []any{
		"connect_ms", t.connect.Milliseconds(),
		"load_ms", t.load.Milliseconds(),
		"diff_ms", t.diff.Milliseconds(),
		"size_probe_ms", t.sizeProbe.Milliseconds(),
		"existing_copies_ms", t.existingCopies.Milliseconds(),
		"total_ms", time.Since(t.start).Milliseconds(),
	}
}

// noChangesLogAttrs leaves out the size probe and the existing-copy check,
// which a plan with no changes never runs, so a skipped step is not logged as
// one that took no time.
func (t planTimings) noChangesLogAttrs() []any {
	return []any{
		"connect_ms", t.connect.Milliseconds(),
		"load_ms", t.load.Milliseconds(),
		"diff_ms", t.diff.Milliseconds(),
		"total_ms", time.Since(t.start).Milliseconds(),
	}
}

// liveSchema is what a plan reads from the target before diffing.
type liveSchema struct {
	// tables is the live schema the diff sees, with internal and archive
	// tables and the withheld tables filtered out.
	tables []table.TableSchema
	// withheld is what ignore_tables actually withheld, sorted, for the plan
	// to disclose: the diff never sees these tables, so without the
	// disclosure a withheld table would be indistinguishable from an
	// unchanged one.
	withheld []string
	// underscore and archive are the live tables the naming conventions kept
	// out of the diff, sorted, for the plan to disclose the same way: a table
	// starting with "_" and a table named <name>_archive_YYYY[_MM[_DD]]. An
	// archive table ignore_tables also names is reported in withheld instead;
	// a "_" table is always reported here, because the loader drops it before
	// the config is matched.
	underscore []string
	archive    []string
	// reclaimed is the drop_tables entries in tables only because the list
	// named them: the naming conventions would otherwise have kept them out.
	reclaimed []string
	// unmatched is the drop_tables entries that name no live table, in the
	// order the config lists them, for the plan to report: they drop nothing.
	unmatched []string
	// lowerCaseTableNames is the target's @@lower_case_table_names, which
	// decides whether the diff compares table names case-insensitively.
	lowerCaseTableNames int
}

// fetchCurrentSchema retrieves table schemas from the database, filtering out
// internal tables (Spirit shadow/checkpoint tables and other _-prefixed tables)
// and archive tables that are maintained outside declarative schema files.
//
// ignored withholds the tables the repository's ignore_tables config names.
// drops names tables the repository's drop_tables config asks to drop: the
// loader keeps one the naming conventions would exclude, so the diff proposes
// DROP TABLE for it like any other undeclared table.
//
// It reads through the plan's target connection, opening it if no step has
// yet, so the lookups that follow the diff reuse the connections it dialled.
func (e *Engine) fetchCurrentSchema(ctx context.Context, target *lazyTargetDB, database string, ignored engine.IgnoredTables, drops engine.DroppedTables) (*liveSchema, error) {
	// The first use of the target is its first dial, so it is where the target
	// can refuse the session and the only error worth classifying. Plan dials
	// before calling this, so only a caller that has not, such as a test that
	// reads a schema on its own, reaches this error.
	db, err := target.get(ctx)
	if err != nil {
		return nil, targetauth.Wrap(err)
	}
	// The loader overlaps its table reads up to SchemaLoadConcurrency. The pool
	// is capped there and keeps its connections open between reads rather than
	// redialling a distant target for each one.
	db.SetMaxOpenConns(table.SchemaLoadConcurrency)
	db.SetMaxIdleConns(table.SchemaLoadConcurrency)

	var lowerCaseTableNames int
	if err := db.QueryRowContext(ctx, "SELECT @@lower_case_table_names").Scan(&lowerCaseTableNames); err != nil {
		return nil, fmt.Errorf("read lower_case_table_names: %w", err)
	}

	// The loader keeps the drop_tables entries its naming filters would hide,
	// so the diff proposes DROP TABLE for them like any other undeclared table.
	tables, excluded, err := table.LoadSchemaKeepingTablesFromDB(ctx, db, drops.Entries(), liveSchemaFilterOptions(ignored)...)
	if err != nil {
		return nil, fmt.Errorf("load schema: %w", err)
	}
	var underscore, archive, reclaimed []string
	for _, ts := range tables {
		// A kept entry the leading-underscore filter would have hidden. The
		// archive pass below records the archive-named ones. This repeats
		// the loader's underscore rule because the loader does not report
		// which filter a kept table would have tripped; once it does, read
		// reclaimed from that report instead.
		if drops.Names(ts.Name) && strings.HasPrefix(ts.Name, "_") {
			reclaimed = append(reclaimed, ts.Name)
		}
	}
	for _, ex := range excluded {
		switch ex.Filter {
		case table.WithoutUnderscoreTables:
			underscore = append(underscore, ex.Name)
		case table.WithoutArchiveTables:
			archive = append(archive, ex.Name)
		default:
			return nil, fmt.Errorf("load schema: the loader excluded table %q under filter option %d, which the plan cannot disclose", ex.Name, ex.Filter)
		}
	}
	var unmatched []string
	if !drops.Empty() {
		// Every listed table that exists is in tables: the loader keeps it
		// whatever its name.
		liveNames := make([]string, 0, len(tables))
		for _, ts := range tables {
			liveNames = append(liveNames, ts.Name)
		}
		if unmatched = drops.Unmatched(liveNames); len(unmatched) > 0 {
			e.logger.Info("drop_tables entries name no table on the target, so the plan drops nothing for them",
				"database", database, "entries", unmatched)
		}
	}

	// The archive-naming exclusion is applied here when the loader was not
	// asked for it, so that the config's own entries are matched against the
	// target's catalog first. An entry naming a table the archive convention
	// also excludes is then disclosed as withheld, the same as on every other
	// engine, instead of counting as an entry that withheld nothing because
	// another exclusion reached it first. When the loader did apply it, the
	// only archive-named tables left here are drop_tables entries the loader
	// kept, and this pass is where they are recorded as reclaimed.
	kept := make([]table.TableSchema, 0, len(tables))
	var withheld []string
	for _, ts := range tables {
		if ignored.Withholds(ts.Name) {
			withheld = append(withheld, ts.Name)
			continue
		}
		if table.IsArchiveTable(ts.Name) {
			if !drops.Names(ts.Name) {
				archive = append(archive, ts.Name)
				continue
			}
			if !slices.Contains(reclaimed, ts.Name) {
				reclaimed = append(reclaimed, ts.Name)
			}
		}
		kept = append(kept, ts)
	}
	if len(reclaimed) > 0 {
		e.logger.Info("drop_tables entries read into the live schema so the plan drops them",
			"database", database, "tables", reclaimed)
	}
	slices.Sort(withheld)
	slices.Sort(underscore)
	slices.Sort(archive)
	if len(withheld) > 0 {
		// The plan discloses this too; the log is where an operator tracing
		// "why does the plan not mention table X" finds the answer without a
		// plan comment in front of them.
		e.logger.Info("live tables withheld from the plan by ignore_tables",
			"database", database, "tables", withheld)
	}
	return &liveSchema{
		tables:              kept,
		withheld:            withheld,
		underscore:          underscore,
		archive:             archive,
		reclaimed:           reclaimed,
		unmatched:           unmatched,
		lowerCaseTableNames: lowerCaseTableNames,
	}, nil
}

// tableSizeEstimate is one table's approximate plan-time size read from
// information_schema statistics: row count and on-disk footprint (data plus
// indexes). Either is nil when statistics did not report it, and the other is
// still kept. Display only; statistics are estimates.
type tableSizeEstimate struct {
	rows  *int64
	bytes *int64
}

// copyInt64 returns a pointer to a copy of *v, or nil for nil, so plan changes
// for the same table never share one estimate.
func copyInt64(v *int64) *int64 {
	if v == nil {
		return nil
	}
	c := *v
	return &c
}

// plannedTableNames returns the distinct tables a plan touches, in first-seen
// order, as parameters for the size probe.
func (e *Engine) plannedTableNames(database string, changes []spiritlint.PlannedChange) []string {
	seen := make(map[string]bool, len(changes))
	names := make([]string, 0, len(changes))
	for _, pc := range changes {
		if pc.TableName == "" {
			e.logger.Warn("planned statement names no table; the plan will omit its size estimate",
				"database", database, "statement", pc.Statement)
			continue
		}
		if seen[pc.TableName] {
			// A plan can carry several statements for one table (a
			// partition-type change needs its own REMOVE PARTITIONING
			// statement); the table is probed once.
			continue
		}
		seen[pc.TableName] = true
		names = append(names, pc.TableName)
	}
	return names
}

// sizeProbeConn returns conn as the size probe uses it: unchanged outside
// tests, and wrapped so the sizeProbeSQL seam rewrites each statement inside
// them.
func (e *Engine) sizeProbeConn(conn *sql.Conn) mysqlsize.Conn {
	if e.sizeProbeSQL == nil {
		return conn
	}
	return rewritingConn{conn: conn, rewrite: e.sizeProbeSQL}
}

// rewritingConn sends each statement through rewrite before it reaches conn.
type rewritingConn struct {
	conn    *sql.Conn
	rewrite func(ctx context.Context, stmt string) string
}

func (c rewritingConn) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return c.conn.ExecContext(ctx, c.rewrite(ctx, query), args...)
}

func (c rewritingConn) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	return c.conn.QueryContext(ctx, c.rewrite(ctx, query), args...)
}

// fetchTableSizeEstimates reads the approximate row count and on-disk
// footprint of the named base tables from information_schema, through the
// plan's own lazily opened connection to the target. The read is scoped to the
// planned tables so the cost does not scale with the size of the schema, and
// it disables statistics caching as the direct execution size gate does, so a
// plan never displays a size older than the one its own gate reads. Estimates
// are display-only plan context: the caller treats a failure as "no sizes"
// rather than failing the plan.
func (e *Engine) fetchTableSizeEstimates(ctx context.Context, target *lazyTargetDB, database string, tables []string) (map[string]tableSizeEstimate, error) {
	if len(tables) == 0 {
		return nil, nil
	}
	if e.sizeProbeFault != nil {
		if err := e.sizeProbeFault(ctx); err != nil {
			return nil, fmt.Errorf("size probe fault: %w", err)
		}
	}

	db, err := target.get(ctx)
	if err != nil {
		return nil, fmt.Errorf("connect for size estimates: %w", err)
	}
	// A dedicated connection, so the session setting below applies to the
	// query that follows it. The setting outlives this function on the pooled
	// connection, which is safe because the pool is the plan's own: it is
	// closed with the plan, and its other readers also want fresh statistics.
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, fmt.Errorf("acquire connection for size estimates: %w", err)
	}
	defer utils.CloseAndLog(conn)
	probe := make([]mysqlsize.Table, len(tables))
	for i, name := range tables {
		probe[i] = mysqlsize.Table{Schema: database, Name: name}
	}
	read, err := mysqlsize.Read(ctx, e.sizeProbeConn(conn), e.logger, probe)
	if err != nil {
		return nil, fmt.Errorf("read size estimates for database %s: %w", database, err)
	}
	estimates := make(map[string]tableSizeEstimate, len(read))
	for t, est := range read {
		estimates[t.Name] = tableSizeEstimate{rows: est.Rows, bytes: est.Bytes}
	}
	return estimates, nil
}

// logMissingSizeEstimates reports the existing tables a successful probe
// returned no estimate for: their statistics were unreadable, which the plan
// renders as an unavailable size.
func (e *Engine) logMissingSizeEstimates(database string, tables []string, estimates map[string]tableSizeEstimate) {
	var missing []string
	for _, name := range tables {
		if _, ok := estimates[name]; !ok {
			missing = append(missing, name)
		}
	}
	if len(missing) > 0 {
		e.logger.Warn("existing tables have no size estimate; the plan will omit their sizes",
			"database", database, "tables", missing)
	}
}

// partitionByExistence splits the planned tables into those present in the
// current schema, whose sizes can be read, and those the plan creates.
func partitionByExistence(tables []string, currentByTable map[string]string) (existing, created []string) {
	for _, name := range tables {
		if _, ok := currentByTable[name]; ok {
			existing = append(existing, name)
		} else {
			created = append(created, name)
		}
	}
	return existing, created
}

// desiredTable is one CREATE TABLE a schema file declares.
type desiredTable struct {
	sql   string
	table string
}

// parseDesiredTables reads the CREATE TABLE statements of one schema file.
// It reads only the file's text, so whatever it rejects is fixed by editing
// the file, and it reports each rejection as a plan refusal: a statement that
// does not parse, one that is not a CREATE TABLE, or one that names a column
// it does not declare.
func parseDesiredTables(namespace, filename, content string) ([]desiredTable, error) {
	stmts, err := ddl.SplitStatements(content)
	if err != nil {
		return nil, &engine.PlanRefusedError{Err: fmt.Errorf("split statements in %s/%s: %w", namespace, filename, err)}
	}
	tables := make([]desiredTable, 0, len(stmts))
	for _, stmt := range stmts {
		ct, err := statement.ParseCreateTable(stmt)
		if err != nil {
			return nil, &engine.PlanRefusedError{Err: fmt.Errorf("parse desired schema in %s/%s: %w", namespace, filename, err)}
		}
		// Validate semantic correctness (e.g., index columns exist)
		if err := ddl.ValidateCreateTable(ct); err != nil {
			return nil, &engine.PlanRefusedError{Err: fmt.Errorf("SQL usage error in %s/%s: %w", namespace, filename, err)}
		}
		tables = append(tables, desiredTable{sql: stmt, table: ct.TableName})
	}
	return tables, nil
}
