package api

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/block/spirit/pkg/sentinel"
	"github.com/block/spirit/pkg/statement"
	"github.com/block/spirit/pkg/table"
	"github.com/block/spirit/pkg/utils"

	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/engine/spirit"
	"github.com/block/schemabot/pkg/metrics"
	"github.com/block/schemabot/pkg/mysqlconn"
	"github.com/block/schemabot/pkg/namedlock"
	"github.com/block/schemabot/pkg/schema"
)

// EnsureSchemaTimeout bounds a convergence nobody asked for: the one a pod runs
// on the way up. It covers acquiring the advisory lock, planning, and applying
// the storage schema change to completion. SchemaBot's storage tables are small,
// but Spirit applies an *online* DDL, and on Aurora that carries fixed overhead
// (binlog subscription, checksum, cutover MDL, and throttler poll loops) that can
// exceed a minute even for a tiny table. Trailing pods also wait up to this long
// on the advisory lock while the leader applies, then see no changes. Too short a
// value cancels the apply mid-copy ("failed to read chunk data: context
// canceled") and leaves storage uninitialized.
//
// It is short on purpose, and the reason is availability rather than DDL cost: a
// pod converging is a pod not yet serving, and one holding the advisory lock is
// every other pod not yet serving either. A boot must therefore give up and
// report rather than wait out work of unbounded length — which is why a
// convergence an operator asked for does not use this value. That one has
// somebody watching it and no deployment waiting on it, so it names its own
// budget through WithConvergenceTimeout, defaulting to
// DefaultStorageApplyTimeout.
//
// The same constant bounds the PostgreSQL bootstrap flow — its plans, its
// advisory-lock wait, and the engine applies it runs — so tuning it for
// MySQL/Spirit reasons also changes how long a PostgreSQL pod waits.
const EnsureSchemaTimeout = 5 * time.Minute

// MinConvergenceTimeout is the shortest budget a convergence may run under. It
// is one whole second because that is the granularity the budget is honored
// at: the wire names a budget in whole seconds, and the coarsest lock wait an
// engine offers rounds up to whole seconds, so a shorter budget would be
// reported as one thing and enforced as another. It is also the shortest
// ceiling every statement budget derived from it stays strictly under; a
// ceiling that cannot be undercut in whole milliseconds cannot be bounded at
// all, and a budget that has stopped bounding is the one failure this
// constant exists to refuse.
const MinConvergenceTimeout = time.Second

// EnsureSchemaOption customizes EnsureSchema behavior.
type EnsureSchemaOption func(*ensureSchemaOptions)

// DeploymentDestructivePolicy is a deployment's standing decision about
// destructive storage schema statements — the one every boot of it converges
// under, which no per-request opt-in moves.
type DeploymentDestructivePolicy int

const (
	// DestructivePolicyUnknown is a caller that cannot read the deployment's
	// decision, which is a convergence addressed by DSN alone: there is a
	// deployment behind that database and no config here that names its
	// policy. It permits nothing, so it never widens what runs, and it is
	// reported as unknown rather than as a refusal, because the two differ
	// exactly where an operator is deciding whether to pre-apply.
	DestructivePolicyUnknown DeploymentDestructivePolicy = iota
	// DestructivePolicyForbids is a deployment whose boots refuse to remove
	// storage state they do not declare. It is the default a config carries.
	DestructivePolicyForbids
	// DestructivePolicyPermits is a deployment that configured
	// allow_destructive_schema_changes, whose boots run the removals.
	DestructivePolicyPermits
)

// String names the policy for a log line, where the underlying integer would
// leave an operator counting enum members.
func (p DeploymentDestructivePolicy) String() string {
	switch p {
	case DestructivePolicyPermits:
		return "permits"
	case DestructivePolicyForbids:
		return "forbids"
	case DestructivePolicyUnknown:
		return "unknown"
	}
	return "unknown"
}

// ConfiguredDestructivePolicy is the standing policy a deployment's config
// states, for a caller that has read one. A caller holding only a DSN has not,
// and passes DestructivePolicyUnknown instead of the false this would give it.
func ConfiguredDestructivePolicy(allowDestructive bool) DeploymentDestructivePolicy {
	if allowDestructive {
		return DestructivePolicyPermits
	}
	return DestructivePolicyForbids
}

type ensureSchemaOptions struct {
	// allowDestructive is the effective policy for this convergence: the
	// deployment's standing one widened by a caller's opt-in. It decides what
	// this run does.
	allowDestructive bool
	// deploymentDestructive is the standing policy alone, which is what every
	// boot of this deployment converges under. It decides nothing here and is
	// reported, not enforced: it is how a report can say what happens to state
	// this convergence leaves behind, once this command is over and the only
	// thing still converging is a pod starting.
	deploymentDestructive DeploymentDestructivePolicy
	dialect               schema.Dialect
	// convergenceTimeout bounds one whole convergence: the lock wait, the
	// diff under it, and the DDL. It defaults to EnsureSchemaTimeout, the
	// budget a boot needs, so a caller that never considered the question
	// converges the way a pod does.
	convergenceTimeout time.Duration
	// schemaSource is the schema this convergence brings the storage database
	// to. Nil is the binary's own embedded files, which is what a boot
	// converges to, so the startup path never sets it and every existing call
	// site keeps its behavior by not setting it either.
	schemaSource *StorageSchemaSource
	// postgresStatementTimeout bounds a single ordinary query on the
	// PostgreSQL bootstrap's connection. Zero disables the budget explicitly;
	// negative means "not set", leaving the platform's ambient value in place.
	// It defaults to DefaultPostgresStatementTimeout rather than to "not set",
	// so a caller that never considered the question still bootstraps under a
	// budget SchemaBot states instead of one the platform imposed.
	postgresStatementTimeout time.Duration
	// progress is called as the convergence runs, for a caller with somebody
	// watching. Nil on a boot, where the log already carries every statement
	// and there is nobody to show anything to.
	progress func(StorageConvergenceProgress)
	// stop ends this convergence when it closes. Nil is a convergence nothing
	// but its budget can end, which is every caller that has not been told to
	// stop by something outside itself.
	stop <-chan struct{}
}

// WithDestructiveSchemaChangePolicy controls whether EnsureSchema may execute
// destructive DDL against the storage database — any statement the plan's own
// linters report an error against, which for the storage schema means one that
// loses data (DROP TABLE, or an ALTER TABLE containing DROP COLUMN) and one
// that removes an index. Both arguments default to false: those statements are
// refused while the rest of the diff still applies. A mixed ALTER carrying an
// additive clause beside a drop runs the addition and withholds the drop, so a
// pod never starts missing a column its own binary needs.
//
// This is the only way to have the bootstrap execute one of those statements,
// so removing a table, column, or index from the embedded schema on purpose
// means permitting it here or running the DDL by hand. That is the intended
// trade: a surplus index left in place costs write throughput, while one
// dropped out from under the fleet's live queries costs availability.
//
// The two arguments are different facts and the call site has to supply both,
// which is the reason this takes two rather than the single flag a convergence
// needs. deployment is the standing policy — wire it through
// ConfiguredDestructivePolicy from StorageConfig.AllowDestructiveSchemaChanges,
// or pass DestructivePolicyUnknown where there is no config to read — and
// request is one caller's explicit opt-in, which widens that policy for this
// run and never narrows it. What this convergence runs under is the standing
// permission or the request. deployment alone is what the next pod to boot
// runs under, which is a question a report has to be able to answer and cannot
// once the two have been merged into one flag. A boot supplies its own config
// and false: nobody is asking it for anything.
//
// They are also different types, so the compiler rejects the transposition.
// Two bools here would swap silently and leave every gate intact — a gate
// reads whether either permits, which does not depend on which is which —
// while the report went on to describe the caller's own flag as the fleet's
// policy, which is the one mistake this pair exists to make impossible.
func WithDestructiveSchemaChangePolicy(deployment DeploymentDestructivePolicy, request bool) EnsureSchemaOption {
	return func(o *ensureSchemaOptions) {
		o.deploymentDestructive = deployment
		o.allowDestructive = deployment == DestructivePolicyPermits || request
	}
}

// WithStorageSchema converges the storage database to a schema other than the
// binary's own embedded files — the schema of a release an operator is about to
// roll, so the storage is ready before the first pod of it starts.
//
// Unset, the convergence runs the embedded files, which is what a boot does and
// what every startup call site wants. Set, the convergence runs the supplied
// files instead, under the same differ, the same destructive-change refusal and
// the same advisory lock: the schema moves, the policy does not (AV-9). Nothing
// here checks that the files are a *complete* schema, because a file set cannot
// say what is missing from it — an incomplete one reports the storage's own
// tables as surplus, and what keeps that from destroying them is the same
// refusal that guards a boot.
//
// The option carries no version and never resolves one. A caller supplying
// files says in words where they came from (see StorageSchemaSource), because
// only the caller knows, and a convergence attributed to a release whose files
// it did not run is the failure this whole surface exists to prevent.
func WithStorageSchema(source *StorageSchemaSource) EnsureSchemaOption {
	return func(o *ensureSchemaOptions) { o.schemaSource = source }
}

// WithDialect selects the database family of the storage database so
// EnsureSchema routes to the matching schema bootstrapper. It defaults to
// schema.DialectMySQL, which preserves the behavior of every existing call
// site. A dialect without a bootstrapper fails closed rather than falling back
// to the MySQL flow.
//
// The dispatch matches the schema.Dialect constants exactly and deliberately
// does not normalize case: schema.DialectForDatabaseType owns the conversion
// from raw config text (including lowercasing), so callers wiring config
// values must go through it. Any other value fails closed at startup.
func WithDialect(dialect schema.Dialect) EnsureSchemaOption {
	return func(o *ensureSchemaOptions) { o.dialect = dialect }
}

// WithPostgresStatementTimeout bounds a single ordinary query the PostgreSQL
// bootstrap issues itself — its catalog reads and existence checks. It
// deliberately does not bound the two kinds of work the bootstrap does that
// are expected to be slow: the schema change engine runs convergence DDL on
// connections and budgets of its own, and the advisory-lock wait runs with no
// statement budget at all. A zero duration disables the budget explicitly
// rather than inheriting the platform's, and a negative one leaves the
// platform's value in place. Unset, the budget is
// DefaultPostgresStatementTimeout. Wire this from
// PostgresConfig.StatementTimeoutOrDefault.
func WithPostgresStatementTimeout(d time.Duration) EnsureSchemaOption {
	return func(o *ensureSchemaOptions) { o.postgresStatementTimeout = d }
}

// WithConvergenceTimeout bounds one whole convergence — the advisory-lock wait,
// the diff taken under it, and the DDL — replacing the boot budget
// EnsureSchemaTimeout. A duration under MinConvergenceTimeout is refused rather
// than rounded: a non-positive one would read as "no limit", and a convergence
// with no ceiling holds the advisory lock forever on a statement that will never
// finish, so every pod that boots behind it fails its own lock wait; a
// sub-second one would be enforced at a granularity coarser than it was named
// at, and report a ceiling it did not run under.
//
// Raise it only for a convergence somebody is watching. The budget is what
// bounds how long this call can keep booting pods out of service, so the
// deliberate path trades that availability for the ability to finish work a boot
// could not — an index build over a storage table with a long history, say.
// Wire it from DefaultStorageApplyTimeout unless an operator named a value.
func WithConvergenceTimeout(d time.Duration) EnsureSchemaOption {
	return func(o *ensureSchemaOptions) { o.convergenceTimeout = d }
}

// WithStopSignal ends a convergence when stop closes, for the caller that can
// be told to stop by something outside itself. On the startup path that is the
// platform terminating the instance, and it is the only thing besides the
// budget that reaches a boot's convergence (AV-13).
//
// This is a stop, not a context. A convergence is the one write every instance
// depends on, so the thing that ends it has to be a decision rather than a
// side effect, and a channel named for the decision cannot be satisfied by
// threading through whatever context happened to be in scope. Pass a request's,
// a webhook's, or an RPC's cancellation here and a network blip abandons a
// table copy partway.
//
// Ending a convergence early is not a way to make it cheaper. A stop leaves
// the statement in flight cancelled and its artifacts reclaimed, and the
// statements that already finished still applied, so what it saves is the wait
// — not the work, which the next instance to boot picks up where the next diff
// finds it.
func WithStopSignal(stop <-chan struct{}) EnsureSchemaOption {
	return func(o *ensureSchemaOptions) { o.stop = stop }
}

// WithConvergenceProgress reports a convergence as it runs, for the caller
// that has somebody watching it.
//
// Without it a convergence is silent between the plan and the answer. That is
// the right shape for a boot — the log carries every statement, and nobody is
// reading a terminal — but it is the wrong shape for an operator who has just
// been told an index build may take an hour and cannot tell a slow copy from
// a stuck one.
//
// fn is called from the convergence's own goroutine, once per observation.
// Observations are frequent and mostly identical, and deciding what is worth
// showing is the caller's job rather than this package's: a terminal prints on
// a change, and something else might sample or aggregate. fn must not block —
// the convergence is what is waiting on it — and must not panic, since it runs
// inside the run it is describing.
func WithConvergenceProgress(fn func(StorageConvergenceProgress)) EnsureSchemaOption {
	return func(o *ensureSchemaOptions) { o.progress = fn }
}

// StorageConvergenceProgress is one observation of a convergence in flight.
//
// The fields are the ones every dialect can fill. What a dialect cannot say it
// leaves empty rather than inventing, and the two percentages are where that
// matters: PostgreSQL converges each table in a transaction and knows which
// one it is on but not how far into it, so it fills Percent — how much of the
// run is behind it — and leaves the table's own Percent at zero. A consumer
// that reads only the table's gets nothing from this dialect, which is the
// honest answer to a question it never measured rather than an absence of
// measurement.
type StorageConvergenceProgress struct {
	// DDLCount is how many statements this convergence is running in total.
	DDLCount int
	// State is the engine's own name for what it is doing, or the convergence's
	// own on a dialect with no engine behind it.
	State string
	// Percent is how far along the whole convergence is, 0 to 100. A dialect
	// that cannot measure it reports 0 throughout.
	Percent int
	// Message is the engine's own status line. Empty when it has none.
	Message string
	// Tables is what is happening per table, where that is known.
	Tables []StorageConvergenceTableProgress
}

// StorageConvergenceTableProgress is one table's share of a convergence.
type StorageConvergenceTableProgress struct {
	Table string
	// State is the engine's own name for the table's phase, passed through
	// rather than translated, so it is the engine's vocabulary an operator
	// sees and matches on. A dialect without per-table phases leaves it empty.
	State string
	// Percent is how far this table's statement has got, 0 to 100.
	Percent int
	// RowsCopied is how many rows have been copied into the table's shadow
	// copy. Zero for a statement that copies nothing, and for an engine that
	// does not count.
	RowsCopied int64
}

// report hands one observation to the caller watching, if anyone is.
func (o ensureSchemaOptions) report(p StorageConvergenceProgress) {
	if o.progress == nil {
		return
	}
	o.progress(p)
}

// EnsureSchema converges SchemaBot's own storage schema at startup, routing to
// the bootstrapper for the storage database's dialect (MySQL unless overridden
// with WithDialect). It is idempotent — no changes are made if the schema is
// already up-to-date.
//
// The dispatch fails closed: a dialect without a bootstrapper returns an error
// instead of running another family's DDL against the storage database. Each
// bootstrapper owns its dialect end to end — embedded schema files, diff/apply
// mechanism, and the advisory locker that serializes startup across pods — so
// adding a dialect means adding a bootstrapper here, not threading
// dialect-conditionals through the MySQL flow.
func EnsureSchema(dsn string, logger *slog.Logger, opts ...EnsureSchemaOption) error {
	// Background, not a caller's context, and the signature is what enforces
	// it: a boot has nobody to hang up on it, and there is no context a pod's
	// startup could pass that should be able to abandon a table copy partway.
	// The convergence budget is the only thing that stops this one.
	return ensureSchema(context.Background(), dsn, logger, opts...)
}

// ensureSchema is EnsureSchema with a caller's context, for the one path that
// has a caller: an operator sitting in front of a convergence they asked for.
// parent is what lets them stop it — Ctrl-C at the terminal reaches the DDL
// through here — and the convergence budget still bounds it either way.
//
// Nothing else should reach this. A convergence is the one write the storage
// bootstrap makes to the database every instance depends on, and a context
// that belongs to a request, a webhook, or an RPC can be cancelled by a
// network blip. Callers on those paths pass context.WithoutCancel so only
// their own deliberate stop can reach it.
func ensureSchema(parent context.Context, dsn string, logger *slog.Logger, opts ...EnsureSchemaOption) error {
	o := newEnsureSchemaOptions(opts...)
	if o.convergenceTimeout < MinConvergenceTimeout {
		return fmt.Errorf("converge storage schema: convergence timeout must be at least %s, got %s", MinConvergenceTimeout, o.convergenceTimeout)
	}
	parent, stopped := stoppableContext(parent, o.stop)
	defer stopped()
	switch o.dialect {
	case schema.DialectMySQL:
		return ensureMySQLSchema(parent, dsn, logger, o, namedlock.MySQL{})
	case schema.DialectPostgres:
		return ensurePostgresSchema(parent, dsn, logger, o, namedlock.Postgres{})
	default:
		return fmt.Errorf("no schema bootstrapper for storage dialect %q (supported: %q, %q)", o.dialect, schema.DialectMySQL, schema.DialectPostgres)
	}
}

// stoppableContext folds a stop signal into the context a convergence runs on,
// so every step already written to honor cancellation honors the stop too and
// nothing on either bootstrapper has to learn about the channel.
//
// A nil stop is the common case and returns parent untouched, which is what
// keeps the convergences that nobody can stop unstoppable: no goroutine, and no
// second way for a context to end.
//
// The returned func must be called before the caller returns. It stops the
// watcher, which would otherwise outlive a convergence that finished on its own
// for as long as the stop stayed open — the whole life of a process, on the
// startup path.
func stoppableContext(parent context.Context, stop <-chan struct{}) (context.Context, func()) {
	if stop == nil {
		return parent, func() {}
	}
	ctx, cancel := context.WithCancel(parent)
	watcherDone := make(chan struct{})
	go func() {
		defer close(watcherDone)
		select {
		case <-stop:
			cancel()
		case <-ctx.Done():
		}
	}()
	return ctx, func() {
		cancel()
		<-watcherDone
	}
}

// ensureMySQLSchema applies all embedded MySQL schema files to the database
// using Spirit — the same differ/Spirit mechanism as LocalClient, for
// consistency. locker serializes the bootstrap across pods; MySQL dispatch
// supplies the GET_LOCK/RELEASE_LOCK implementation.
//
// Concurrency-safe across pods: plans first without a lock (read-only diff),
// and returns immediately if no changes are needed and no stale Spirit tables
// are present. When changes or stale Spirit tables are detected, acquires a
// MySQL advisory lock to serialize cleanup and Spirit execution, then re-plans
// under the lock to confirm changes are still needed (another pod may have
// applied them while we waited for the lock).
//
// The delta then converges one table at a time, each table its own engine run,
// under the one lock and the one budget. That is what keeps an additive column
// change metadata-only instead of a full copy of every table in the release;
// see storageConvergenceRun for what the shape costs and why it is the right
// trade on the path a pod starts on.
//
// Destructive statements in the diff — those the plan's linters report an error
// against, which for the storage schema means losing data (DROP TABLE, or an
// ALTER TABLE containing DROP COLUMN) or removing an index — are refused unless
// WithDestructiveSchemaChangePolicy permits them. A statement carrying an
// addition beside a drop runs the addition, so a pod never starts missing a
// column its own binary needs. The statements and clauses that were not refused
// apply, and startup proceeds — a deliberate exception to fail-closed, because failing
// here would crash-loop every pod running an older binary during a rolling
// deploy or rollback where storage state was legitimately removed. The
// invariant is that an old binary can never destroy newer schema state: the
// surplus table, column, or index stays in place until an operator opts in.
func ensureMySQLSchema(parent context.Context, dsn string, logger *slog.Logger, o ensureSchemaOptions, locker namedlock.Locker) error {
	ctx, cancel := context.WithTimeout(parent, o.convergenceTimeout)
	defer cancel()

	// Diagnostic preamble: log the actual database target and current state
	// before doing any work. This is critical for debugging bootstrap issues
	// in embedded environments (e.g., Tern) where the DSN is constructed
	// dynamically and we need to confirm we're hitting the right database.
	var storageDatabase string
	if diag, err := diagnoseStorageTarget(ctx, dsn); err != nil {
		logger.Warn("storage target diagnostic failed", "error", err)
	} else {
		storageDatabase = diag.database
		logger.Info("EnsureSchema storage target",
			"hostname", diag.hostname,
			"database", diag.database,
			"existing_tables", diag.tableCount,
			"table_names", diag.tableNames,
		)
	}

	// Nil is the embedded files, so a boot reads its own schema through the
	// same call an operator converging a named release reads theirs.
	schemaFiles, err := o.schemaSource.mysqlSchemaFiles()
	if err != nil {
		return err
	}
	logger.Info("loaded storage schema files",
		"schema_source", o.schemaSource.Describe(),
		"namespace_count", len(schemaFiles),
		"file_count", countSchemaFiles(schemaFiles),
		"files", schemaFileNames(schemaFiles),
	)

	// Use a quiet logger for Spirit — its internal operational messages
	// (table locks, checksums, metadata lock release) are noise for
	// EnsureSchema's small bootstrap DDL. SchemaBot logs the actual DDL
	// at info level separately.
	spiritLogger := slog.New(&levelFilterHandler{
		minLevel: slog.LevelWarn,
		handler:  logger.Handler(),
	})
	eng := spirit.New(spirit.Config{Logger: spiritLogger})

	workingTables, err := storageSpiritWorkingTables(schemaFiles)
	if err != nil {
		return err
	}

	// Fast path: plan without a lock. If no changes, return immediately.
	// This is the common case (99% of deploys) and avoids lock overhead.
	planResult, err := eng.Plan(ctx, &engine.PlanRequest{
		Database:    storageSchemaNamespace,
		SchemaFiles: schemaFiles,
		Credentials: &engine.Credentials{DSN: dsn},
	})
	if err != nil {
		return fmt.Errorf("plan schema: %w", err)
	}
	if planResult.NoChanges {
		staleTables, err := staleSpiritTableNames(ctx, dsn, workingTables, logger)
		if err != nil {
			return fmt.Errorf("check stale Spirit tables: %w", err)
		}
		if len(staleTables) > 0 {
			logger.Info("stale Spirit tables found with storage schema up-to-date",
				"tables", staleTables,
			)
		} else {
			logger.Info("storage schema up-to-date")
			return nil
		}
	} else {
		// Log what the fast-path plan found before acquiring the lock.
		for _, tc := range planResult.FlatTableChanges() {
			logger.Info("schema change detected (pre-lock)",
				"table", tc.Table,
				"operation", tc.Operation,
				"ddl", tc.DDL,
			)
		}
	}

	if planResult.NoChanges {
		logger.Info("acquiring EnsureSchema advisory lock to clean stale Spirit tables")
	} else {
		logger.Info("acquiring EnsureSchema advisory lock to apply storage schema changes")
	}

	// Changes or stale Spirit tables detected — acquire advisory lock to
	// serialize cleanup and Spirit execution across pods.
	lockConn, err := acquireMySQLEnsureSchemaLock(ctx, dsn, logger, locker, o.convergenceTimeout)
	if err != nil {
		return fmt.Errorf("acquire schema lock: %w", err)
	}
	defer releaseEnsureSchemaLock(ctx, locker, lockConn, logger, schema.DialectMySQL, storageDatabase)

	if err := ensureSchemaBudgetAfterLock(ctx, logger, schema.DialectMySQL, storageDatabase, o.convergenceTimeout); err != nil {
		return err
	}

	// Clean up stale Spirit internal tables only while holding the advisory
	// lock. During a rolling deploy, another pod may be actively applying
	// SchemaBot storage DDL; cleaning before the lock can delete that pod's
	// shadow tables and make Spirit cancel with "table definition changed".
	if err := cleanStaleSpiritTables(ctx, dsn, workingTables, logger); err != nil {
		return fmt.Errorf("clean stale Spirit tables: %w", err)
	}

	// Re-plan under the lock — another pod may have applied the changes
	// while we were waiting for the lock, or stale Spirit tables may have been
	// removed above.
	eng = spirit.New(spirit.Config{Logger: spiritLogger})
	planResult, err = eng.Plan(ctx, &engine.PlanRequest{
		Database:    storageSchemaNamespace,
		SchemaFiles: schemaFiles,
		Credentials: &engine.Credentials{DSN: dsn},
	})
	if err != nil {
		return fmt.Errorf("plan schema: %w", err)
	}
	if planResult.NoChanges {
		logger.Info("storage schema up-to-date")
		return nil
	}

	changes := planResult.Changes
	if !o.allowDestructive {
		allowed, refused := partitionDestructiveChanges(changes)
		for _, r := range refused {
			message, attrs := r.refusalTelemetry()
			logger.Warn(message, attrs...)
			metrics.RecordStorageSchemaDestructiveRefusal(ctx, r.change.Table, ddl.StatementTypeToOp(r.change.Operation))
		}
		if len(allowed) == 0 {
			logger.Warn("all planned storage schema changes are destructive and refused; storage schema left unchanged",
				"database", storageSchemaNamespace,
				"refused_count", len(refused),
			)
			return nil
		}
		changes = allowed
	}

	tableChanges := flatTableChanges(changes)
	if holdsUnsafeChange(changes) {
		logger.Info("the outstanding delta holds a statement the engine called unsafe; converging it in one engine run rather than one per table",
			"database", storageSchemaNamespace,
			"ddl_count", len(tableChanges),
		)
	}
	runs := storageConvergenceRuns(changes)
	logger.Info("applying storage schema changes",
		"ddl_count", len(tableChanges),
		"run_count", len(runs),
	)
	for _, tc := range tableChanges {
		logger.Info("schema change",
			"table", tc.Table,
			"operation", tc.Operation,
			"ddl", tc.DDL,
		)
	}

	applyStart := time.Now()
	for _, run := range runs {
		if err := applyStorageConvergenceRun(ctx, eng, dsn, run, o, logger); err != nil {
			return err
		}
	}

	logger.Info("storage schema applied successfully",
		"ddl_count", len(tableChanges),
		"run_count", len(runs),
		"duration", time.Since(applyStart),
	)
	return nil
}

// storageConvergencePollInterval is how often a convergence asks the engine
// where its current run has got to once the run has been going a while. It is
// short because the poll is an in-process call and most storage-schema
// statements are metadata-only: a longer interval would mostly add latency
// between one table finishing and the next one starting.
const storageConvergencePollInterval = 100 * time.Millisecond

// storageConvergenceFirstPollDelay is how long a convergence waits before its
// second look at a run it just started. A CREATE TABLE or a metadata-only
// ALTER finishes in a few milliseconds, so the wait starts here and doubles up
// to storageConvergencePollInterval: a quick run is seen finishing almost as
// soon as it does, and a long copy is still polled at the steady interval.
const storageConvergenceFirstPollDelay = 5 * time.Millisecond

// nextStorageConvergencePollDelay doubles the wait between polls of one run,
// up to storageConvergencePollInterval.
func nextStorageConvergencePollDelay(delay time.Duration) time.Duration {
	return min(2*delay, storageConvergencePollInterval)
}

// storageConvergenceRun is one table's share of a convergence: the statements
// the engine runs against that table, and where they sit in the whole pass.
//
// A convergence runs one of these per table rather than handing the engine the
// whole outstanding delta at once, and that is what lets an additive column
// change be metadata-only. The engine attempts native DDL — whichever
// algorithm the server picks for the statement, INSTANT where the clause shape
// and server version allow it — only for a change confined to a single table.
// Given two tables it declines the attempt and copies all of them, cutting over
// under a schema-scoped lock. On the startup path that copy is the whole cost:
// it is synchronous, it runs under a budget a boot can afford (AV-11), and a
// target that throttles it turns a release adding a nullable column into a
// fleet that cannot start.
//
// Nothing here assumes the fast path is taken. Whether a statement can be
// metadata-only is the server's decision, per statement, and the copy is still
// what runs when it says no; the change is that the question gets asked.
//
// What per-table runs give up is the shared cutover a combined run performs.
// A convergence that fails partway now leaves some tables converged and the
// rest as they were. The split is safe for a delta holding no statement the
// engine called unsafe. It rests on that verdict alone, and not on every such
// statement being an addition. Most are. But the verdict also passes statements
// that take something away without destroying anything, such as dropping an
// index already made invisible or a column change the engine's linter
// accepts. The claim is narrower than "a converged table holds strictly more
// than it did". Each statement is one the bootstrap already runs unattended on
// any boot, because it is exactly what the refusal gate lets through (AV-9).
// So a partial convergence leaves storage in a state the bootstrap would have
// been willing to produce one statement at a time. The gate runs over the
// whole delta before the first run starts, so no run carries a statement it
// withheld. The convergence records nothing about itself (AV-12), so the next
// boot re-derives what is left from the live schema rather than from a marker
// this one would have had to write. And an instance whose convergence returned
// an error fails startup rather than serving against storage it did not finish
// converging, so no pod queries a half-converged schema.
//
// That makes the split exactly as safe as the verdict it reads, and no safer.
// A change to what the engine calls unsafe changes what gets split, which is
// the intent: the one verdict decides both what the bootstrap runs unattended
// and what it runs one table at a time.
//
// Stopping partway was already reachable either way: a budget that expires or a
// platform stopping the instance (AV-13) ends a combined run exactly as
// readily. What changes is the cost of it. A combined run that stops discards
// every copy it had going and the next boot starts from nothing, which is how a
// convergence too slow for its budget becomes a boot loop that never converges;
// per-table runs leave the tables that finished converged, so the next boot
// starts from where this one stopped.
//
// None of that reasoning survives a delta holding a statement the engine
// called unsafe. A partial result can then be a storage schema missing an
// object the rest of the fleet may still be reading, and no later boot puts it
// back: the next diff reads the removal as already done. So such a delta,
// reachable only where destroying storage state was explicitly permitted
// (AV-9), converges in one run, as every delta did before tables were split
// apart. The split is an optimization of the path the bootstrap runs
// unattended, and it is confined to it.
type storageConvergenceRun struct {
	// changes is the whole plan for this run. A per-table run carries one
	// table's statements; the single run a delta holding an unsafe statement
	// converges in carries all of them.
	changes []engine.SchemaChange
	// table is the table this run converges, for logs and for the observations
	// reported while it runs. It is empty on the run that converges a whole
	// delta, which is about no single table.
	table string
	// namespace is the schema the table is in, which orders runs that share a
	// table name across namespaces.
	namespace string
	// phase is where this run sits in the convergence's phase order. A table
	// whose statements span phases takes the earliest of them, so a run that
	// creates anything runs in the create phase.
	phase int
	// position is this run's 1-based place among runCount runs, so a log line
	// or an error says how far into the convergence it happened.
	position int
	runCount int
	// doneDDL is how many statements finished before this run started, runDDL
	// how many it carries, and totalDDL how many the convergence has. Together
	// they restate the engine's per-run percentage over the whole pass.
	doneDDL  int
	runDDL   int
	totalDDL int
	// resume names this run to the engine, for an engine that tells its
	// applies apart by name: the PostgreSQL engine keys an apply's progress
	// and its cancel by it. Nil for Spirit, which tracks one run at a time.
	resume *engine.ResumeState
}

// The phases a convergence runs its tables in, which is the order a single
// engine run would have put them in: a table this convergence creates exists
// before a later run drops another one.
const (
	storagePhaseCreate = iota
	storagePhaseAlter
	storagePhaseDrop
)

// storagePhaseOf places one statement in the convergence's phase order.
// Anything that is neither a create nor a drop runs in the middle phase, the
// same way the engine groups its own statements.
func storagePhaseOf(op ddl.StatementType) int {
	switch op {
	case ddl.StatementCreateTable:
		return storagePhaseCreate
	case ddl.StatementDropTable:
		return storagePhaseDrop
	default:
		return storagePhaseAlter
	}
}

// holdsUnsafeChange reports whether a planned convergence holds any statement
// the engine called unsafe. It reads the engine's own per-statement verdict
// rather than the statement text, so it asks the same question the refusal gate
// asks. It does not ask whether anything is removed: a statement can take
// something away and still not be unsafe, and such a statement is split like
// any other.
//
// A delta reaching here with an unsafe statement in it is one a deployment or
// an operator explicitly permitted (AV-9). The default path has already
// withheld every such statement, and what is left of a partitioned one carries
// only its additions.
func holdsUnsafeChange(changes []engine.SchemaChange) bool {
	for _, sc := range changes {
		for _, tc := range sc.TableChanges {
			if tc.IsUnsafe {
				return true
			}
		}
	}
	return false
}

// storageConvergenceRuns splits a planned convergence into the runs that
// execute it: one per table where the engine called no statement unsafe, and a
// single run over the whole delta where it called any of them unsafe.
//
// The order is deliberate on both keys. Phase first, so the statements stay in
// the order a single engine run would have executed them in. Then table name,
// so a convergence that stops partway stops somewhere reproducible: the same
// outstanding delta converges the same prefix of tables every time, rather
// than whichever order the plan happened to come back in, which is what makes
// a partial convergence something an operator can reason about instead of
// something they have to go and read.
func storageConvergenceRuns(changes []engine.SchemaChange) []storageConvergenceRun {
	if holdsUnsafeChange(changes) {
		return wholeDeltaConvergenceRun(changes)
	}
	return perTableConvergenceRuns(changes)
}

// wholeDeltaConvergenceRun converges a planned convergence the way one was
// converged before tables were split apart: everything in a single engine run,
// so the engine orders and cuts over the statements itself.
func wholeDeltaConvergenceRun(changes []engine.SchemaChange) []storageConvergenceRun {
	ddlCount := len(flatTableChanges(changes))
	if ddlCount == 0 {
		return nil
	}
	return []storageConvergenceRun{{
		changes:  changes,
		position: 1,
		runCount: 1,
		runDDL:   ddlCount,
		totalDDL: ddlCount,
	}}
}

// perTableConvergenceRuns splits a planned convergence into one run per table,
// in the order they run.
func perTableConvergenceRuns(changes []engine.SchemaChange) []storageConvergenceRun {
	type tableKey struct{ namespace, table string }
	grouped := map[tableKey]*storageConvergenceRun{}
	var ordered []*storageConvergenceRun
	totalDDL := 0
	for _, sc := range changes {
		for _, tc := range sc.TableChanges {
			key := tableKey{namespace: sc.Namespace, table: tc.Table}
			run, ok := grouped[key]
			if !ok {
				// The namespace and everything else the plan attached to this
				// change carry over; only the table changes are narrowed.
				narrowed := sc
				narrowed.TableChanges = nil
				run = &storageConvergenceRun{
					changes:   []engine.SchemaChange{narrowed},
					table:     tc.Table,
					namespace: sc.Namespace,
					phase:     storagePhaseDrop,
				}
				grouped[key] = run
				ordered = append(ordered, run)
			}
			run.changes[0].TableChanges = append(run.changes[0].TableChanges, tc)
			run.phase = min(run.phase, storagePhaseOf(tc.Operation))
			run.runDDL++
			totalDDL++
		}
	}

	sort.SliceStable(ordered, func(i, j int) bool {
		left, right := ordered[i], ordered[j]
		if left.phase != right.phase {
			return left.phase < right.phase
		}
		if left.namespace != right.namespace {
			return left.namespace < right.namespace
		}
		return left.table < right.table
	})

	runs := make([]storageConvergenceRun, 0, len(ordered))
	doneDDL := 0
	for i, run := range ordered {
		run.position = i + 1
		run.runCount = len(ordered)
		run.doneDDL = doneDDL
		run.totalDDL = totalDDL
		doneDDL += run.runDDL
		runs = append(runs, *run)
	}
	return runs
}

// applyStorageConvergenceRun converges one run and waits for the engine to
// finish with it, so the next run starts against a target the previous one has
// let go of.
func applyStorageConvergenceRun(ctx context.Context, eng engine.Engine, dsn string, run storageConvergenceRun, o ensureSchemaOptions, logger *slog.Logger) error {
	// A budget that expired or a stop that arrived while the previous run was
	// finishing ends the convergence here, before any statement of this one is
	// issued. The engine starts its work on a context of its own, so a run
	// begun now would go on running against the storage database after the
	// convergence had been told to stop (AV-13, AV-14). Nothing needs
	// releasing: the previous run reached a terminal state before this one was
	// reached, and this one has started nothing.
	if ctx.Err() != nil {
		logger.Info("the storage schema convergence was stopped before its next run started",
			"database", storageSchemaNamespace,
			"run", run.position,
			"run_count", run.runCount,
		)
		return convergenceStopReason(ctx, o.convergenceTimeout, run.totalDDL, logger)
	}

	if run.table != "" {
		logger.Info("converging storage table", append(run.logAttrs(), "ddl_count", run.runDDL)...)
	} else {
		logger.Info("converging storage tables in one engine run", append(run.logAttrs(), "ddl_count", run.runDDL)...)
	}

	if _, err := eng.Apply(ctx, &engine.ApplyRequest{
		Database:    storageSchemaNamespace,
		Changes:     run.changes,
		Credentials: &engine.Credentials{DSN: dsn},
		ResumeState: run.resume,
		Logger:      logger,
	}); err != nil {
		return fmt.Errorf("apply storage schema change to %s (run %d of %d): %w",
			run.target(), run.position, run.runCount, err)
	}

	// Wait for this run to complete by polling Progress. The engine runs the
	// statements asynchronously, so the run is only over once it says so.
	delay := storageConvergenceFirstPollDelay
	timer := time.NewTimer(delay)
	defer timer.Stop()

	for {
		progress, err := eng.Progress(ctx, &engine.ProgressRequest{
			Database:    storageSchemaNamespace,
			Credentials: &engine.Credentials{DSN: dsn},
			ResumeState: run.resume,
		})
		if err != nil {
			// A cancelled context surfaces here as an opaque driver error
			// ("...context canceled"); name the timeout instead so the cause
			// is clear from the message line alone.
			if ctx.Err() != nil {
				return stopConvergence(ctx, eng, dsn, run.resume, o.convergenceTimeout, run.totalDDL, logger)
			}
			return fmt.Errorf("check progress of storage schema change to %s (run %d of %d): %w",
				run.target(), run.position, run.runCount, err)
		}

		// Straight out of the poll the wait already runs — an operator watching
		// sees what the engine sees, at the rate it is asked.
		o.report(run.observe(progress))

		if progress.State == engine.StateFailed {
			// Surface the cause in an Error log here — callers typically wrap the
			// returned error as a structured attribute, which is easy to miss in
			// log search. Include the tables, the run's place in the convergence,
			// and the underlying message so a failed bootstrap is triageable from
			// the message line alone, including how much of it had already run.
			logger.Error("storage schema change failed; SchemaBot storage will not initialize",
				append(run.logAttrs(), "ddl_count", run.totalDDL, "error", progress.ErrorMessage, "no_session_affinity", progress.NoSessionAffinity)...)
			if progress.NoSessionAffinity {
				return fmt.Errorf("storage schema change to %s failed (run %d of %d, %d change(s) planned): %s: %w",
					run.target(), run.position, run.runCount, run.totalDDL, progress.ErrorMessage, engine.ErrNoSessionAffinity)
			}
			return fmt.Errorf("storage schema change to %s failed (run %d of %d, %d change(s) planned): %s",
				run.target(), run.position, run.runCount, run.totalDDL, progress.ErrorMessage)
		}

		if progress.State.IsTerminal() {
			return nil
		}

		select {
		case <-ctx.Done():
			// The same stop the failed-progress branch above takes, for the
			// same reason: the schema change is running on a context of its
			// own, so returning from here without cancelling the engine would
			// release the bootstrap lock and leave a copy working against the
			// storage database under a convergence nobody is watching any
			// more (AV-13).
			//
			// This is the branch a stop actually arrives on. The polls either
			// side of it are in-process and return in microseconds, so the
			// loop spends essentially all of its time blocked right here.
			return stopConvergence(ctx, eng, dsn, run.resume, o.convergenceTimeout, run.totalDDL, logger)
		case <-timer.C:
		}
		delay = nextStorageConvergencePollDelay(delay)
		timer.Reset(delay)
	}
}

// tables names every table this run converges, in name order and each once.
// A per-table run has one; the run over a whole delta has all of the delta's.
func (r storageConvergenceRun) tables() []string {
	seen := map[string]bool{}
	var names []string
	for _, sc := range r.changes {
		for _, tc := range sc.TableChanges {
			if !seen[tc.Table] {
				seen[tc.Table] = true
				names = append(names, tc.Table)
			}
		}
	}
	sort.Strings(names)
	return names
}

// target names what this run converges, for an error message: the one table
// of a per-table run, or every table the run over a whole delta carries. A run
// over a whole delta has no single table, and naming none would print an empty
// name where the operator looks for the table that failed.
func (r storageConvergenceRun) target() string {
	if r.table != "" {
		return fmt.Sprintf("table %q", r.table)
	}
	quoted := make([]string, 0, len(r.changes))
	for _, name := range r.tables() {
		quoted = append(quoted, strconv.Quote(name))
	}
	return "tables " + strings.Join(quoted, ", ")
}

// logAttrs is the triage set for a log about this run: the storage database,
// what the run converges, and its place in the convergence. A per-table run
// logs its table; the run over a whole delta logs every table it carries,
// under a key of its own, rather than an empty table.
func (r storageConvergenceRun) logAttrs() []any {
	attrs := []any{"database", storageSchemaNamespace}
	if r.table != "" {
		attrs = append(attrs, "table", r.table)
	} else {
		attrs = append(attrs, "tables", r.tables())
	}
	return append(attrs, "run", r.position, "run_count", r.runCount)
}

// observe narrows one engine poll to what an operator is watching for. The
// engine's result also carries resume state, retry classification, and its own
// metadata map, none of which describes how far along the run is; passing them
// through would make the observation a second name for the engine's response
// and tie every consumer to it.
//
// The percentage is restated over the whole convergence, which is what the
// field promises. The engine measures the run it is executing, so passing that
// through would reach 100% once per table and tell a watching operator the
// convergence had finished while most of it was still ahead.
//
// The state is the convergence's rather than the run's, for the same reason.
// A run that finished is not the pass finishing, and an observation saying
// otherwise is the one a watcher stops reading after.
//
// A run the engine has finished has finished every table in it, and that is
// what those tables are reported as. Mid-run they carry the engine's own
// per-table phase; on the last poll that phase is whatever the engine happened
// to be doing as it wound the run down, which for a statement the server took
// natively is a teardown phase and never a terminal one — the engine marks a
// table done by finishing its copy, and a metadata-only statement never copies
// anything. Left as it arrives, an operator watching a convergence of such
// statements would see every table start and none of them finish. "completed"
// is the engine's own word for a table that is done, so restating it here
// keeps the per-table vocabulary the engine's.
//
// A finished per-table run whose engine named no table is still reported under
// the table it converged. That is a fact this run holds rather than one it
// invents — it has exactly one table — and it is the only thing it can say
// about a table the engine never named. Without it a convergence whose engine
// reports nothing per table would leave a watcher reading the whole pass as one
// anonymous subject. The run that converges a whole delta has no such table to
// fall back on, and says nothing rather than naming one of the several it
// carries.
func (r storageConvergenceRun) observe(result *engine.ProgressResult) StorageConvergenceProgress {
	done := result.State == engine.StateCompleted
	p := StorageConvergenceProgress{
		DDLCount: r.totalDDL,
		State:    string(r.convergenceState(result.State)),
		Message:  result.Message,
	}
	if r.totalDDL > 0 {
		p.Percent = (r.doneDDL*100 + r.runPercent(result)*r.runDDL) / r.totalDDL
	}
	for _, table := range result.Tables {
		tp := StorageConvergenceTableProgress{
			Table:      table.Table,
			State:      table.State,
			Percent:    table.Progress,
			RowsCopied: table.RowsCopied,
		}
		if done {
			tp.State = string(engine.StateCompleted)
			tp.Percent = 100
		}
		p.Tables = append(p.Tables, tp)
	}
	if len(p.Tables) == 0 && done && r.table != "" {
		p.Tables = []StorageConvergenceTableProgress{{
			Table:   r.table,
			State:   string(engine.StateCompleted),
			Percent: 100,
		}}
	}
	return p
}

// runPercent reports how much of this run is behind it. A run the engine has
// finished is all of it: the engine stops measuring once a run is done and its
// last poll reads zero, so taking that literally would leave the convergence
// short of where it is at the moment each table lands — and short of 100% on
// the observation that says it finished.
func (r storageConvergenceRun) runPercent(result *engine.ProgressResult) int {
	if result.State == engine.StateCompleted {
		return 100
	}
	return result.Progress
}

// convergenceState reports what the whole convergence is doing, given what its
// current run is. Only a completed run is restated: the convergence is over
// when its last run completes and still running before that. Every other state
// is the run's own, because a run that failed or was stopped ends the
// convergence with it.
func (r storageConvergenceRun) convergenceState(runState engine.State) engine.State {
	if runState == engine.StateCompleted && r.position < r.runCount {
		return engine.StateRunning
	}
	return runState
}

// stopConvergence ends a convergence whose context is gone: it releases what
// the schema change engine was holding, then reports why the run ended.
//
// The engine is cancelled rather than dropped, so the shadow table of the
// statement that was in flight goes with it. Leaving it behind would not
// corrupt anything — the next boot's stale-table cleanup reclaims it — but it
// would sit on the storage database until then, holding disk and shadowing a
// table name the next convergence wants to use.
//
// It returns only once the engine reports that nothing of the run is still
// executing. An engine can decline a cancel for a statement it cannot
// interrupt safely, and it runs that statement on a context of its own, so
// returning straight after the cancel would let the caller release the
// bootstrap lock while the statement is still changing the storage database
// (AV-11, AV-13).
func stopConvergence(ctx context.Context, eng engine.Engine, dsn string, resume *engine.ResumeState, budget time.Duration, ddlCount int, logger *slog.Logger) error {
	releaseStoppedConvergence(ctx, eng, dsn, resume, storageConvergenceReleaseBudget, logger)
	waitForStoppedRun(ctx, eng, dsn, resume, storageConvergenceStopWaitBudget, logger)
	return convergenceStopReason(ctx, budget, ddlCount, logger)
}

// convergenceProgressReader is what the wait after a stop needs from the
// schema change engine: whether the stopped run is still executing.
type convergenceProgressReader interface {
	Progress(ctx context.Context, req *engine.ProgressRequest) (*engine.ProgressResult, error)
}

// storageConvergenceStopWaitBudget bounds the wait for a stopped run to end.
// A statement the engine declines to cancel runs under the engine's own lock
// and statement timeouts and its retries, so on a target that answers it ends
// well inside this bound. The bound is for a target that has stopped
// answering, where waiting longer would not end the statement either.
const storageConvergenceStopWaitBudget = 5 * time.Minute

// waitForStoppedRun polls the engine until the stopped run is over: a
// terminal state, or the idle answer that says the engine runs nothing for
// it. The polls run on a context the stop cannot cancel, because the wait is
// work caused by that context ending.
//
// A bound that expires is logged as an error, and the stop is still reported:
// the caller is shutting down or giving up, and the lock goes with this
// process either way.
func waitForStoppedRun(ctx context.Context, eng convergenceProgressReader, dsn string, resume *engine.ResumeState, budget time.Duration, logger *slog.Logger) {
	waitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), budget)
	defer cancel()

	delay := storageConvergenceFirstPollDelay
	timer := time.NewTimer(delay)
	defer timer.Stop()
	waiting := false
	for {
		progress, err := eng.Progress(waitCtx, &engine.ProgressRequest{
			Database:    storageSchemaNamespace,
			Credentials: &engine.Credentials{DSN: dsn},
			ResumeState: resume,
		})
		switch {
		case err != nil:
			logger.Warn("could not read whether the stopped storage schema change is still running; reading again",
				"database", storageSchemaNamespace, "error", err)
		case stoppedRunIsOver(progress.State):
			if waiting {
				logger.Info("the stopped storage schema change has ended; releasing the bootstrap lock",
					"database", storageSchemaNamespace, "state", progress.State)
			}
			return
		case !waiting:
			waiting = true
			logger.Info("the engine is finishing a storage schema statement it cannot interrupt; holding the bootstrap lock until it ends",
				"database", storageSchemaNamespace, "state", progress.State, "wait_budget", budget)
		}

		select {
		case <-waitCtx.Done():
			logger.Error("the stopped storage schema change was still running when the wait for it ran out; the bootstrap lock is released with it still running",
				"database", storageSchemaNamespace, "wait_budget", budget)
			return
		case <-timer.C:
		}
		delay = nextStorageConvergencePollDelay(delay)
		timer.Reset(delay)
	}
}

// stoppedRunIsOver reports whether a stopped run has nothing left executing:
// it reached a terminal state, or the engine answers that it runs nothing for
// it, which is what an engine that has dropped the run's record says.
func stoppedRunIsOver(state engine.State) bool {
	return state.IsTerminal() || state == engine.StatePending
}

// convergenceCanceller is the one thing a stop needs from the schema change
// engine. Naming it separately keeps the release path honest about its
// dependency, and lets the bound below be tested against a cancel that does
// not come back without standing up an engine to not come back from.
type convergenceCanceller interface {
	Cancel(ctx context.Context, req *engine.ControlRequest) (*engine.ControlResult, error)
}

// storageConvergenceReleaseBudget bounds the wait for the engine to release
// what a stopped convergence was holding. It is long enough for an in-process
// copy to notice the cancel and for the statements that drop its artifacts,
// and short enough that an operator who pressed Ctrl-C gets an answer rather
// than a terminal that looks like it ignored them.
const storageConvergenceReleaseBudget = 10 * time.Second

// releaseStoppedConvergence has the engine release the stopped schema change's
// artifacts, under a budget of its own.
//
// The cancel is synchronous and waits for the goroutine running the copy to
// return, which is the right thing to wait for: the artifacts cannot be
// dropped from under a copy still writing to them. What the wait lacks is a
// bound. It does not honor the context it is given for that wait, so a target
// that has stopped answering turns the stop an operator asked for into a
// process that does nothing visible, on the one path where somebody is sitting
// at a terminal waiting for it. An engine cancel that returned when its
// context ended would retire this entirely; until then the budget is here,
// where the operator is.
//
// A budget that fires leaves the cancel running rather than abandoning the
// release: it has already signalled the copy, and what remains is the drop.
// The artifacts are uncommitted copies rather than live tables, so the next
// boot's stale-table cleanup reclaims whatever this did not finish.
//
// Nothing here is returned. A failure to release is not the finding an
// operator came for — the convergence stopping is — so it is logged with what
// it leaves behind, and the caller still reports why the run ended.
func releaseStoppedConvergence(ctx context.Context, eng convergenceCanceller, dsn string, resume *engine.ResumeState, budget time.Duration, logger *slog.Logger) {
	// The cancel runs on a context that outlives the one that just ended:
	// releasing the artifacts is work caused by that context ending, so tying
	// it to the same context would cancel the cleanup along with the thing
	// being cleaned up.
	cancelCtx := context.WithoutCancel(ctx)
	released := make(chan error, 1)
	go func() {
		_, err := eng.Cancel(cancelCtx, &engine.ControlRequest{
			Database:    storageSchemaNamespace,
			Credentials: &engine.Credentials{DSN: dsn},
			ResumeState: resume,
		})
		released <- err
	}()

	select {
	case err := <-released:
		switch {
		case err == nil:
			logger.Debug("released the stopped storage schema change's artifacts",
				"database", storageSchemaNamespace)
		case engine.IsAlreadyCompleted(err):
			// The statement finished in the window between the last progress
			// poll and the stop. There is nothing to release, and nothing went
			// wrong: the statement is applied, which the next plan will show.
			logger.Info("the storage schema change completed before the stop reached it; nothing to release",
				"database", storageSchemaNamespace)
		default:
			logger.Warn("could not release the stopped storage schema change's artifacts; the next convergence will reclaim them",
				"database", storageSchemaNamespace, "error", err)
		}
	case <-time.After(budget):
		logger.Warn("the stopped storage schema change is still releasing its artifacts; reporting the stop now, and the next convergence will reclaim anything it leaves",
			"database", storageSchemaNamespace, "release_budget", budget)
	}
}

// convergenceStopReason says which of the two ways a convergence's context
// ended. They leave the same storage state and are opposite findings: a budget
// that fired is a database too slow to converge inside the time it was given,
// and a cancellation is somebody deciding not to wait.
//
// Only a deliberate stop can produce the second: an operator at a terminal, or
// the platform terminating the instance a boot's convergence is running under.
// Nothing else ends either context, so a pod that reports this is reporting
// that it was told to stop, not that something went wrong with the storage.
func convergenceStopReason(ctx context.Context, budget time.Duration, ddlCount int, logger *slog.Logger) error {
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return ensureSchemaTimeoutError(ctx, budget, ddlCount, logger)
	}
	// Not a failure of the storage, and it names no budget: nothing timed out,
	// and an operator sent looking for a timeout that never fired is an
	// operator not reading the state they actually left. What they need is the
	// next command — statements that finished before the stop stay finished,
	// so "how far did it get" is a question only another plan answers.
	logger.Warn("storage schema convergence stopped by its caller",
		"database", storageSchemaNamespace,
		"ddl_count", ddlCount,
	)
	return fmt.Errorf("storage schema convergence stopped with %d change(s) planned (%w). Statements that had already finished are still applied, so plan the storage schema again to see what is left",
		ddlCount, ctx.Err())
}

// ensureSchemaTimeoutError builds and logs the error returned when the
// convergence budget fires before the storage schema change completes. Spirit
// cancels the online DDL mid-apply and storage stays uninitialized, so the
// message names the budget and the most likely cause (a backend throttling the
// online DDL) instead of surfacing a bare "context canceled" from the driver.
//
// budget is the one this convergence actually ran under, not the boot
// constant: a convergence an operator asked for runs under a longer one, and a
// failure reporting a budget it did not have sends them looking for a timeout
// that never fired.
func ensureSchemaTimeoutError(ctx context.Context, budget time.Duration, ddlCount int, logger *slog.Logger) error {
	logger.Error("storage schema change did not complete within the convergence budget; SchemaBot storage will not initialize",
		"database", storageSchemaNamespace,
		"timeout", budget,
		"ddl_count", ddlCount,
	)
	return fmt.Errorf("storage schema change did not complete within %s (%d change(s), %w). The database may be throttling the online DDL",
		budget, ddlCount, ctx.Err())
}

// ensureSchemaBudgetAfterLock stops a convergence that reached the front of the
// advisory-lock queue with nothing left to converge under it. Reaching the
// front is not the same as being able to use it: the wait and the work are
// billed to the same budget, so a long enough queue hands an instance the lock
// at the moment its budget is gone.
//
// Converging anyway is worse than stopping. It starts an online DDL that cannot
// finish, on a context that is already done, so the failure surfaces as
// whatever the driver says about a cancelled statement rather than as the queue
// that actually consumed the budget — and the engine it started does not
// necessarily stop when the outer lock is released, which is how work outlives
// the lock that was serializing it. Stopping here holds neither: the caller's
// deferred release hands the lock to the next instance in the queue
// immediately, and a boot's retry loop opens the next attempt on a fresh
// budget, which is the attempt that can actually succeed.
func ensureSchemaBudgetAfterLock(ctx context.Context, logger *slog.Logger, dialect schema.Dialect, database string, budget time.Duration) error {
	switch {
	case ctx.Err() == nil:
		return nil
	case errors.Is(ctx.Err(), context.Canceled):
		logger.Info("acquired the EnsureSchema advisory lock after the convergence was stopped; the lock is released without converging",
			"lock", ensureSchemaLockName,
			"dialect", dialect,
			"database", database,
		)
		return fmt.Errorf("acquired advisory lock %q after the convergence was stopped: %w", ensureSchemaLockName, ctx.Err())
	default:
		logger.Warn("acquired the EnsureSchema advisory lock with no budget left to converge under it; the wait consumed the whole budget, so the lock is released for the next instance and this attempt converges nothing",
			"lock", ensureSchemaLockName,
			"dialect", dialect,
			"database", database,
			"budget", budget,
		)
		return fmt.Errorf("acquired advisory lock %q with no time left in the %s convergence budget, which the lock wait consumed: %w",
			ensureSchemaLockName, budget, ctx.Err())
	}
}

// refusedStorageChange is storage-schema DDL EnsureSchema refused to execute,
// with the reason the plan classified its statement as unsafe.
type refusedStorageChange struct {
	// change carries the DDL that did not run. That is the whole planned
	// statement, or only its withheld clauses when the clauses that add were
	// split out and executed.
	change  engine.TableChange
	reason  string
	partial bool
	// splitErr records why a gated ALTER could not be reduced to the clauses
	// that only add, which is why the whole statement was refused rather than
	// part of it. It is nil for every other refusal.
	splitErr error
}

// refusalTelemetry returns the operator-facing telemetry for one refusal: the
// warning to log, and its structured attributes. The DDL is what did not run,
// so it narrows to the withheld clauses on a statement that was split.
func (r refusedStorageChange) refusalTelemetry() (message string, attrs []any) {
	message = "refusing destructive storage-schema change. The statement will not run and startup continues — set storage.allow_destructive_schema_changes: true to allow it"
	if r.partial {
		message = "withholding the destructive clauses of a storage-schema change. The statement's additions ran and its removals did not — set storage.allow_destructive_schema_changes: true to run them"
	}
	attrs = []any{
		"database", storageSchemaNamespace,
		"table", r.change.Table,
		"operation", ddl.StatementTypeToOp(r.change.Operation),
		"reason", r.reason,
		"ddl", r.change.DDL,
	}
	if r.splitErr != nil {
		attrs = append(attrs, "split_error", r.splitErr)
	}
	return message, attrs
}

// partitionDestructiveChanges splits planned storage-schema changes into the
// statements safe to execute and the unsafe statements to refuse, on the
// verdict the plan already carries.
//
// That verdict is the engine's, not this package's. Planning runs Spirit's
// linter registry over the diff alongside the live schema it was diffed
// against, and marks a change unsafe when any linter reports an error against
// it. Re-deriving a verdict here from the statement text would answer a
// narrower question than the plan already answered, and would answer it without
// the live schema — so a statement the plan knows is unsafe would execute
// because this package's vocabulary did not recognize it. Whatever the registry
// errors on is what the bootstrap refuses, which is how the operator-facing
// plan surface and the boot that follows it stay in agreement.
//
// The bootstrap's exposure is availability, not data loss alone. An index the
// fleet's live queries plan around is as load-bearing as a column: dropping it
// destroys no rows and completes in milliseconds because it is metadata-only,
// and it can still take the storage database down. The registry's error set
// spans both, so the same gate covers both.
//
// The verdict is per statement and Spirit's diff emits one combined ALTER per
// table, so a gated statement is reduced to the clauses that only add a schema
// object: those execute and the rest is withheld. The bootstrap exists to give
// the starting binary the tables, columns, and indexes it needs to run at all,
// and withholding an addition because it was bundled with a removal leaves a
// pod serving traffic against storage missing a column its own queries name.
// Nothing is gained by the bundling: the addition is the same statement's other
// half, not a consequence of the removal.
//
// The reduction is structural, not a second safety verdict. Which clauses add
// is a closed question about clause shapes (see ddl.SplitAdditiveAlter);
// whether the statement is gated at all stays the registry's answer. A gated
// statement that cannot be reduced — a DROP TABLE has no clauses, and an ALTER
// whose every clause is withheld has nothing left — is refused whole, as is one
// the parser cannot partition, which is the fail-closed direction.
//
// The diff emits an unsafe statement when the live storage database holds a
// table, column, or index the starting binary's embedded schema does not
// declare. During a rolling deploy or rollback that surplus state
// usually belongs to a newer binary, not to a removal the operator intended.
func partitionDestructiveChanges(changes []engine.SchemaChange) (allowed []engine.SchemaChange, refused []refusedStorageChange) {
	for _, sc := range changes {
		kept := sc
		kept.TableChanges = nil
		for _, tc := range sc.TableChanges {
			if !tc.IsUnsafe {
				kept.TableChanges = append(kept.TableChanges, tc)
				continue
			}
			// The caller logs every refusal below with its DDL and reason.
			additive, withheld, err := ddl.SplitAdditiveAlter(tc.DDL)
			switch {
			case errors.Is(err, ddl.ErrNotAlterTable):
				// A statement with no clauses — a DROP TABLE — is all or nothing.
				refused = append(refused, refusedStorageChange{change: tc, reason: tc.UnsafeReason})
				continue
			case err != nil:
				refused = append(refused, refusedStorageChange{change: tc, reason: tc.UnsafeReason, splitErr: err})
				continue
			case additive == "":
				// Every clause was withheld, so the statement is refused whole
				// rather than reported as a split that ran nothing.
				refused = append(refused, refusedStorageChange{change: tc, reason: tc.UnsafeReason})
				continue
			}

			addition := tc
			addition.DDL = additive
			addition.IsUnsafe = false
			addition.UnsafeReason = ""
			kept.TableChanges = append(kept.TableChanges, addition)

			withheldChange := tc
			withheldChange.DDL = withheld
			refused = append(refused, refusedStorageChange{
				change:  withheldChange,
				reason:  tc.UnsafeReason,
				partial: true,
			})
		}
		if len(kept.TableChanges) > 0 {
			allowed = append(allowed, kept)
		}
	}
	return allowed, refused
}

// flatTableChanges returns all table changes across the given schema changes.
func flatTableChanges(changes []engine.SchemaChange) []engine.TableChange {
	var tables []engine.TableChange
	for _, sc := range changes {
		tables = append(tables, sc.TableChanges...)
	}
	return tables
}

// storageSpiritWorkingTables returns the names of the working tables Spirit
// creates while it changes the storage tables the given schema declares: each
// table's copy, the original it renames away at cutover, and its checkpoint,
// plus the checkpoint and the sentinel one Spirit run shares across tables.
// Spirit's own naming functions build the names, so a table name long enough
// to be truncated maps to the name Spirit gives its working tables. A table
// that only looks like one of these, such as `_audit_old` created by an
// operator, is not in the set. The storage tables declare no foreign keys, so
// Spirit creates no foreign key probe tables for them.
//
// It reads each file with the same split and CREATE TABLE parse as the engine's
// plan, so any file the plan accepts, including one declaring several tables,
// yields every table in it. The names keep the declared spelling: on a server
// with lower_case_table_names set, a table declared in mixed case would get
// working tables this set does not name, and startup would leave them in place
// rather than drop them. The embedded storage tables are all lowercase.
func storageSpiritWorkingTables(schemaFiles schema.SchemaFiles) (map[string]bool, error) {
	names := map[string]bool{
		sentinel.TableName:          true,
		spiritSharedCheckpointTable: true,
	}
	for namespace, ns := range schemaFiles {
		for file, content := range ns.Files {
			stmts, err := ddl.SplitStatements(content)
			if err != nil {
				return nil, fmt.Errorf("split statements in storage schema file %s/%s: %w", namespace, file, err)
			}
			for _, stmt := range stmts {
				ct, err := statement.ParseCreateTable(stmt)
				if err != nil {
					return nil, fmt.Errorf("read the CREATE TABLE statements in storage schema file %s/%s: %w", namespace, file, err)
				}
				names[utils.NewTableName(ct.TableName)] = true
				names[utils.OldTableName(ct.TableName)] = true
				names[utils.CheckpointTableName(ct.TableName)] = true
			}
		}
	}
	return names, nil
}

// staleSpiritTableNames lists the working tables in the storage database that
// a Spirit run on it left behind, sorted by name.
func staleSpiritTableNames(ctx context.Context, dsn string, workingTables map[string]bool, logger *slog.Logger) ([]string, error) {
	db, err := mysqlconn.Open(dsn)
	if err != nil {
		return nil, fmt.Errorf("open database: %w", err)
	}
	defer utils.CloseAndLog(db)

	if err := db.PingContext(ctx); err != nil {
		return nil, fmt.Errorf("ping database: %w", err)
	}

	// Load all tables here. table.WithoutUnderscoreTables would hide the
	// Spirit internal tables this path needs to detect.
	tables, err := table.LoadSchemaFromDB(ctx, db)
	if err != nil {
		return nil, fmt.Errorf("load schema: %w", err)
	}

	var names []string
	for _, t := range tables {
		if workingTables[t.Name] {
			names = append(names, t.Name)
		} else if strings.HasPrefix(t.Name, "_") {
			logNotSpiritWorkingTable(logger, t.Name)
		}
	}
	sort.Strings(names)
	return names, nil
}

// logNotSpiritWorkingTable records why startup leaves an underscore-prefixed
// table in the storage database: it is not a working table Spirit gives a
// storage table, so it is not startup's to drop.
func logNotSpiritWorkingTable(logger *slog.Logger, name string) {
	logger.Debug("leaving table in place: not a Spirit working table of a storage table", "table", name)
}

// readEmbeddedSchemaFiles reads the embedded MySQL schema files into a SchemaFiles map.
func readEmbeddedSchemaFiles() (schema.SchemaFiles, error) {
	entries, err := schema.MySQLFS.ReadDir("mysql")
	if err != nil {
		return nil, fmt.Errorf("read schema directory: %w", err)
	}
	if len(entries) == 0 {
		return nil, fmt.Errorf("read schema directory: no embedded schema files found in mysql/")
	}

	files := make(map[string]string)
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		content, err := schema.MySQLFS.ReadFile("mysql/" + entry.Name())
		if err != nil {
			return nil, fmt.Errorf("read schema file %s: %w", entry.Name(), err)
		}
		files[entry.Name()] = string(content)
	}

	return schema.SchemaFiles{
		storageSchemaNamespace: &schema.Namespace{Files: files},
	}, nil
}

func countSchemaFiles(schemaFiles schema.SchemaFiles) int {
	total := 0
	for _, namespace := range schemaFiles {
		if namespace == nil {
			continue
		}
		total += len(namespace.Files)
	}
	return total
}

func schemaFileNames(schemaFiles schema.SchemaFiles) []string {
	names := make([]string, 0)
	for namespaceName, namespace := range schemaFiles {
		if namespace == nil {
			continue
		}
		for fileName := range namespace.Files {
			names = append(names, namespaceName+"/"+fileName)
		}
	}
	sort.Strings(names)
	return names
}

type storageDiagnostic struct {
	hostname   string
	database   string
	tableCount int
	tableNames []string
}

// diagnoseStorageTarget connects to the DSN and queries the actual database
// identity and existing table state. Used for diagnostic logging only.
func diagnoseStorageTarget(ctx context.Context, dsn string) (*storageDiagnostic, error) {
	db, err := mysqlconn.Open(dsn)
	if err != nil {
		return nil, fmt.Errorf("open database: %w", err)
	}
	defer utils.CloseAndLog(db)

	if err := db.PingContext(ctx); err != nil {
		return nil, fmt.Errorf("ping database: %w", err)
	}

	var diag storageDiagnostic
	if err := db.QueryRowContext(ctx, "SELECT @@hostname, DATABASE()").Scan(&diag.hostname, &diag.database); err != nil {
		return nil, fmt.Errorf("query hostname and database: %w", err)
	}

	rows, err := db.QueryContext(ctx, "SHOW TABLES")
	if err != nil {
		return nil, fmt.Errorf("show tables: %w", err)
	}
	defer utils.CloseAndLog(rows)

	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, fmt.Errorf("scan table name: %w", err)
		}
		diag.tableNames = append(diag.tableNames, name)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate tables: %w", err)
	}
	diag.tableCount = len(diag.tableNames)

	return &diag, nil
}

// ensureSchemaLockName is the advisory lock name used to serialize
// EnsureSchema across concurrent pod startups.
const ensureSchemaLockName = "schemabot_ensure_schema"

// acquireMySQLEnsureSchemaLock acquires a session-scoped advisory lock to
// serialize EnsureSchema across pods. It serves the MySQL bootstrap flow only:
// the connection is opened with the Go MySQL driver via mysqlconn, so another
// dialect's bootstrapper needs its own lock helper alongside its
// namedlock.Locker. Returns the connection holding the lock — the lock is
// released when the connection is closed.
func acquireMySQLEnsureSchemaLock(ctx context.Context, dsn string, logger *slog.Logger, locker namedlock.Locker, wait time.Duration) (*sql.Conn, error) {
	db, err := mysqlconn.Open(dsn)
	if err != nil {
		return nil, fmt.Errorf("open database: %w", err)
	}
	defer utils.CloseAndLog(db)

	// Advisory locks are per-connection, so we need a dedicated connection.
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, fmt.Errorf("get connection: %w", err)
	}

	// Wait up to this convergence's whole budget for the lock — a trailing pod
	// must outwait the leader's schema change, after which it re-plans and finds
	// no changes. A pod waits out a boot; it does not wait out an operator's
	// longer convergence, whose budget is its own and larger. That pod gives up
	// at its own ceiling and reports the contention by name, which is the
	// intended trade: converge ahead of a roll, not during one.
	acquired, err := locker.Acquire(ctx, conn, ensureSchemaLockName, wait)
	if err != nil {
		utils.CloseAndLog(conn)
		// The overall EnsureSchema deadline expires before the server-side
		// lock wait (which starts later, with the same duration), so a
		// contended timeout surfaces here as a context error — name the
		// likely cause instead of reporting only the raw cancellation.
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return nil, fmt.Errorf("timed out waiting for advisory lock %q (another pod may be running EnsureSchema): %w", ensureSchemaLockName, err)
		}
		if ctx.Err() != nil {
			// Stopped by the operator watching it, before the lock was ever
			// taken. Nothing ran, and saying so is the whole answer: the run
			// they stopped changed nothing, and the one they were queued
			// behind is still going.
			return nil, fmt.Errorf("stopped while waiting for advisory lock %q (%w). This run changed nothing, and the convergence it was queued behind is still running", ensureSchemaLockName, err)
		}
		return nil, fmt.Errorf("acquire advisory lock: %w", err)
	}
	if !acquired {
		utils.CloseAndLog(conn)
		return nil, fmt.Errorf("timed out waiting for advisory lock %q (another pod may be running EnsureSchema)", ensureSchemaLockName)
	}

	logger.Info("acquired EnsureSchema advisory lock")
	return conn, nil
}

// ensureSchemaLockReleaseTimeout bounds the release issued as the bootstrap
// returns, so a storage database that has become unreachable delays startup by
// a bounded amount rather than by whatever the driver would wait.
const ensureSchemaLockReleaseTimeout = 10 * time.Second

// releaseEnsureSchemaLock releases the bootstrap advisory lock and closes the
// connection holding it. Closing alone already drops the lock — the pool behind
// this connection was closed at acquire time, so closing ends the session — but
// the release runs first for its answer: it is the only reading of whether the
// session SchemaBot converged storage under is still the session that took the
// lock.
//
// A negative answer is not a routine "the lock was not held". It means this pod
// converged storage without the exclusion the lock was supposed to give it, so
// another pod may have been converging the same schema alongside it, and it is
// reported with the identifiers needed to find the pod and database involved.
// It runs on a context detached from the bootstrap deadline, which is usually
// spent by the time a release is due.
func releaseEnsureSchemaLock(ctx context.Context, locker namedlock.Locker, conn *sql.Conn, logger *slog.Logger, dialect schema.Dialect, database string) {
	releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), ensureSchemaLockReleaseTimeout)
	defer cancel()

	released, err := locker.Release(releaseCtx, conn, ensureSchemaLockName)
	switch {
	case err != nil:
		logger.Warn("failed to release the EnsureSchema advisory lock",
			"lock", ensureSchemaLockName, "dialect", dialect, "database", database, "error", err)
	case !released:
		logger.Warn("the EnsureSchema advisory lock was not held at release; storage was converged without cross-instance exclusion and another instance may have been converging it at the same time",
			"lock", ensureSchemaLockName, "dialect", dialect, "database", database)
	}

	utils.CloseAndLog(conn)
}

// cleanStaleSpiritTables drops the Spirit working tables a previous interrupted
// schema change left behind on the SchemaBot storage database. Callers must
// hold the EnsureSchema advisory lock before invoking this helper.
// workingTables names the tables to drop (see storageSpiritWorkingTables);
// Spirit normally drops them itself after cutover. If a pod is killed
// mid-apply, they persist until the next startup. A table is dropped only when
// its name is exactly one Spirit gives a working table of a storage table, so
// a table that only resembles one is left in place.
//
// Dropping them is a choice rather than a consequence. A checkpoint is durable
// state on the target, not a handle held by the process that wrote it, and
// Spirit decides on its own whether to adopt or discard one by comparing the
// statement it is given against the statement the checkpoint stores. What makes
// the choice safe is that these tables hold no committed state: the live tables
// are untouched until cutover, so the whole cost of dropping a copy is the rows
// it had copied.
//
// What makes it the right choice is that this path converges storage against
// the schema embedded in whichever binary is booting. A release that changed
// the schema plans a different statement, so its copy is discarded regardless;
// the only run that could adopt one is the same build restarting with no
// statement yet finished. A convergence that always starts clean is worth more
// than that case, because every boot then inherits nothing.
//
// This must NOT be used on target databases, where a user's schema change may
// be in progress or resumable.
func cleanStaleSpiritTables(ctx context.Context, dsn string, workingTables map[string]bool, logger *slog.Logger) error {
	db, err := mysqlconn.Open(dsn)
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer utils.CloseAndLog(db)

	if err := db.PingContext(ctx); err != nil {
		return fmt.Errorf("ping database: %w", err)
	}

	// Load all tables here. table.WithoutUnderscoreTables would hide the
	// Spirit internal tables this cleanup path needs to drop.
	tables, err := table.LoadSchemaFromDB(ctx, db)
	if err != nil {
		return fmt.Errorf("load schema: %w", err)
	}

	var staleCount int
	tableNames := make([]string, len(tables))
	for i, t := range tables {
		tableNames[i] = t.Name
	}
	logger.Info("cleanStaleSpiritTables loaded schema",
		"total_tables", len(tables),
		"table_names", tableNames,
	)

	for _, t := range tables {
		if !workingTables[t.Name] {
			if strings.HasPrefix(t.Name, "_") {
				logNotSpiritWorkingTable(logger, t.Name)
			}
			continue
		}
		staleCount++
		logger.Info("cleaning up stale Spirit temporary table from previous schema change",
			"table", t.Name,
		)
		if _, err := db.ExecContext(ctx, fmt.Sprintf("DROP TABLE IF EXISTS `%s`", t.Name)); err != nil {
			return fmt.Errorf("drop stale Spirit table %s: %w", t.Name, err)
		}
	}

	if staleCount == 0 {
		logger.Info("no stale Spirit tables found")
	} else {
		logger.Info("cleaned stale Spirit tables", "dropped", staleCount)
	}

	return nil
}

// levelFilterHandler wraps an slog.Handler and drops records below minLevel.
// Used to suppress Spirit's info-level operational logs during EnsureSchema.
type levelFilterHandler struct {
	minLevel slog.Level
	handler  slog.Handler
}

func (h *levelFilterHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return level >= h.minLevel && h.handler.Enabled(ctx, level)
}

func (h *levelFilterHandler) Handle(ctx context.Context, r slog.Record) error {
	return h.handler.Handle(ctx, r)
}

func (h *levelFilterHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &levelFilterHandler{minLevel: h.minLevel, handler: h.handler.WithAttrs(attrs)}
}

func (h *levelFilterHandler) WithGroup(name string) slog.Handler {
	return &levelFilterHandler{minLevel: h.minLevel, handler: h.handler.WithGroup(name)}
}
