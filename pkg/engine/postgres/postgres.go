// Package postgres implements the Engine interface for PostgreSQL databases.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/block/pg-sprite/pkg/dbconn"
	"github.com/block/pg-sprite/pkg/executor"
	pgplan "github.com/block/pg-sprite/pkg/plan"
	"github.com/block/pg-sprite/pkg/planner"
	"github.com/block/pg-sprite/pkg/preflight"
	"github.com/block/pg-sprite/pkg/progress"
	"github.com/block/pg-sprite/pkg/router"
	"github.com/block/pg-sprite/pkg/schemadiff"
	pgstatement "github.com/block/pg-sprite/pkg/statement"
	"github.com/block/pg-sprite/pkg/suggest"
	"github.com/block/pg-sprite/pkg/verdict"
	"github.com/block/spirit/pkg/utils"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/pendingdrops"
	"github.com/block/schemabot/pkg/postgresconn"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/targetauth"
)

// Engine implements engine.Engine for PostgreSQL databases.
type Engine struct {
	// ServerQuarantine lists, restores and expires the copies in the
	// quarantine of the database behind a target.
	*pendingdrops.ServerQuarantine

	mu              sync.Mutex
	wg              sync.WaitGroup
	pullDatabase    string
	pullCredentials *engine.Credentials
	tableOwner      string
	// pendingDrops quarantines a dropped table instead of dropping it; see
	// WithPendingDrops. It is set before the engine serves any apply.
	pendingDrops bool
	// progress holds the latest state of every schema change this engine is
	// tracking, keyed by the apply's identity (its
	// ResumeState.MigrationContext). One engine is shared for the lifetime of a
	// target, so Progress must answer for the apply the caller identifies — and
	// accepting a second apply on the same target must not evict the first
	// one's state while it is still running, or the running apply's driver
	// would be told its work no longer exists.
	progress       map[string]*trackedApply
	tableSizeLimit int64

	// optimisticApplyCeiling is the fixed client-side ceiling on one ordinary
	// apply, seeded from the package constant of the same name. It is not an
	// operator option: production never varies it, and only in-package tests
	// assign it, to observe the ceiling ending an apply without waiting out
	// the production value.
	optimisticApplyCeiling     time.Duration
	concurrentIndexMaxDuration time.Duration
	validateMaxDuration        time.Duration

	// execute is a test seam standing in for executeOptimistic, so the apply
	// drive — accept, claim, execute, terminal publish — can be exercised
	// against an executor the test scripts instead of a target to dial. Nil
	// selects the real executor.
	execute func(ctx context.Context, conn targetConn, change nativeApply, tableSizeLimit int64, tracker *progress.Tracker, logger *slog.Logger) error
}

// trackedApply pairs the progress the engine has published for one apply
// with the pg-sprite tracker its executor feeds. The published result changes
// only at accept and at the terminal outcome; the tracker is what moves in
// between, so Progress reads the step position and statement from it. The
// logger is the apply's own, so a poll that cannot read the tracker logs
// under the identifiers the apply was accepted with.
//
// Every field but done is read and written under Engine.mu. done is closed
// by the drive goroutine once its terminal result is published, so a cancel
// can wait for the outcome the drive settles on instead of guessing it.
type trackedApply struct {
	result  *engine.ProgressResult
	tracker buildTracker
	logger  *slog.Logger
	// cancellableBuild records the shape the apply was admitted as: an
	// index build, concurrent or partition by partition, is the one
	// PostgreSQL change an operator can cancel, so the shape decides the
	// answer before any server is asked.
	cancellableBuild bool
	// haltable records that a shutdown or a drive handing the apply back
	// ends this apply's work rather than waiting for it: an index build or a
	// constraint validation, which can run for hours. It is wider than
	// cancellableBuild, which decides only what an operator can cancel.
	haltable bool
	// validationBound is set for a constraint validation: how long its scan
	// may run before it is cut off.
	validationBound time.Duration
	// singleTransactionStep is set once the drive reaches a step that waits
	// outside the lock queue for conflicting sessions to end and then runs
	// its one statement in one transaction. A cancel while that step waits
	// ends the drive before the statement is sent.
	singleTransactionStep bool
	// partitionedBuild records that the build runs one concurrent build per
	// partition. A cancel signal reaches only the partition build in flight,
	// which can finish before the signal lands, so Cancel also ends the
	// drive's context to keep the next partition from starting.
	partitionedBuild bool
	// percentStep is the executor step the result's precise percent was
	// read from. A percent measures one step's completion, so the
	// never-regress floor holds only while later polls report that step.
	percentStep string
	// cancelApply ends the drive's own context. It is the cancel of last
	// resort: the build backend is signalled through the tracker first, and
	// the context is cancelled only when that signal cannot reach a running
	// statement — the build has not started, has already returned, or its
	// backend cannot be observed or signalled by this role.
	cancelApply context.CancelFunc
	// cancelRequested records that a Cancel may have reached this apply — its
	// signal may have landed on the build backend, or it cancelled the drive's
	// context — so the drive can tell the operator's cancellation from a
	// backend cancellation it did not ask for. Once set it is never reset.
	cancelRequested bool
	// cancelsInFlight counts the Cancel calls that have committed to acting
	// on this apply but have not yet learned whether their signal was sent.
	// A signal can land before the call that sent it hears back, so a drive
	// that sees a cancellation while any is in flight waits for them to
	// settle before it classifies: a backend cancellation SchemaBot did not
	// send is the operator's only if one of those calls may have acted.
	cancelsInFlight int
	// cancelsSettled is closed when cancelsInFlight returns to zero. Cancel
	// replaces it each time the count leaves zero.
	cancelsSettled chan struct{}
	done           chan struct{}
	// owner is the drive the apply was started for (engine.WithWorkOwner).
	owner string
}

type buildTracker interface {
	Progress(context.Context) (progress.Snapshot, error)
	CancelBuild(context.Context) error
}

// DefaultNativeSafeTableSizeLimitBytes preserves the native-safe execution
// ceiling when the server does not configure one.
const DefaultNativeSafeTableSizeLimitBytes = int64(1 << 30)

// DefaultConcurrentIndexMaxDuration bounds one concurrent index build.
const DefaultConcurrentIndexMaxDuration = 24 * time.Hour

// MaxConcurrentIndexMaxDuration is the largest bound the engine accepts for
// one concurrent index build: the largest statement_timeout PostgreSQL
// accepts, in milliseconds. The build runs under that server-side timer set
// to the bound, so a larger value could not be handed to the server; the
// recovery's engine-owned deadline honors the same ceiling. A bound above it
// is not a build anyone waits for; it is the absence of a bound.
const MaxConcurrentIndexMaxDuration = time.Duration(math.MaxInt32) * time.Millisecond

// DefaultValidateMaxDuration bounds one VALIDATE CONSTRAINT scan. The scan
// takes SHARE UPDATE EXCLUSIVE, so reads and writes continue through it, and
// on a large table it is long by design, like a concurrent index build.
const DefaultValidateMaxDuration = 24 * time.Hour

// MinConcurrentIndexMaxDuration is the smallest bound the engine accepts for
// one concurrent index build: statement_timeout is an integer millisecond
// count, so anything shorter rounds to zero on the server, which disables
// the timer instead of tightening it. The executor refuses such a budget as
// unbounded; the engine never hands it one.
const MinConcurrentIndexMaxDuration = time.Millisecond

// MinValidateMaxDuration is the smallest bound the engine accepts for one
// VALIDATE CONSTRAINT scan. The validation's lock wait gets half its bound
// when the bound is shorter than the lock budget, and that half has to be a
// whole millisecond for the server to honor it.
const MinValidateMaxDuration = 2 * time.Millisecond

// New creates a new PostgreSQL engine.
func New() *Engine {
	return NewWithTableSizeLimit(DefaultNativeSafeTableSizeLimitBytes)
}

// NewWithTableSizeLimit creates a PostgreSQL engine with the native-safe
// table size ceiling expressed in bytes. Zero means unset and adopts
// DefaultNativeSafeTableSizeLimitBytes. A negative value is kept as-is
// rather than silently replaced with a ceiling the caller did not choose:
// the plan-time preflight check rejects a non-positive limit before apply,
// and server config validation rejects it at startup.
func NewWithTableSizeLimit(tableSizeLimit int64) *Engine {
	return NewWithOptions(tableSizeLimit, DefaultConcurrentIndexMaxDuration)
}

// NewWithOptions creates a PostgreSQL engine with its process-wide apply
// bounds. A concurrentIndexMaxDuration that is not positive adopts
// DefaultConcurrentIndexMaxDuration: unlike the table size limit, no later
// check refuses a negative bound, and a deadline already in the past would
// end every concurrent build the instant it started. One above
// MaxConcurrentIndexMaxDuration is clamped to it, and a positive one below
// MinConcurrentIndexMaxDuration is raised to it, so the bound the engine
// serves is always one the server's timer can hold. Server config validation
// refuses all three before they reach this constructor; the normalization
// here covers embedders that build the engine directly.
func NewWithOptions(tableSizeLimit int64, concurrentIndexMaxDuration time.Duration) *Engine {
	if tableSizeLimit == 0 {
		tableSizeLimit = DefaultNativeSafeTableSizeLimitBytes
	}
	if concurrentIndexMaxDuration <= 0 {
		concurrentIndexMaxDuration = DefaultConcurrentIndexMaxDuration
	}
	if concurrentIndexMaxDuration < MinConcurrentIndexMaxDuration {
		concurrentIndexMaxDuration = MinConcurrentIndexMaxDuration
	}
	if concurrentIndexMaxDuration > MaxConcurrentIndexMaxDuration {
		concurrentIndexMaxDuration = MaxConcurrentIndexMaxDuration
	}
	return &Engine{
		ServerQuarantine:           pendingdrops.NewPostgresServerQuarantine(postgresServer{}, slog.Default()),
		tableSizeLimit:             tableSizeLimit,
		optimisticApplyCeiling:     optimisticApplyCeiling,
		concurrentIndexMaxDuration: concurrentIndexMaxDuration,
		validateMaxDuration:        DefaultValidateMaxDuration,
	}
}

// WithValidateMaxDuration sets the bound one VALIDATE CONSTRAINT scan runs
// under. It is normalized as NewWithOptions normalizes the concurrent index
// bound: a bound that is not positive adopts DefaultValidateMaxDuration, and
// one outside what the server's statement_timeout can hold is clamped into
// range. Server config validation refuses those values before they reach
// here.
func (e *Engine) WithValidateMaxDuration(d time.Duration) *Engine {
	switch {
	case d <= 0:
		d = DefaultValidateMaxDuration
	case d < MinValidateMaxDuration:
		d = MinValidateMaxDuration
	case d > MaxConcurrentIndexMaxDuration:
		d = MaxConcurrentIndexMaxDuration
	}
	e.validateMaxDuration = d
	return e
}

// NewForTarget creates a PostgreSQL engine with the target information needed
// by capabilities whose request does not carry resolved credentials.
func NewForTarget(tableSizeLimit int64, concurrentIndexMaxDuration time.Duration, database string, credentials *engine.Credentials) *Engine {
	e := NewWithOptions(tableSizeLimit, concurrentIndexMaxDuration)
	e.pullDatabase = database
	e.pullCredentials = credentials
	return e
}

// WithTableOwner configures the PostgreSQL role used for greenfield table
// creation. Empty preserves creation as the connected role.
func (e *Engine) WithTableOwner(owner string) *Engine {
	e.tableOwner = owner
	return e
}

// WithPendingDrops makes a planned DROP TABLE move the table into a
// quarantine schema of its own, recorded in the target's quarantine log,
// instead of dropping it, so it stays recoverable until the control plane
// drops it after the retention period. Off, the table is dropped.
func (e *Engine) WithPendingDrops(enabled bool) *Engine {
	e.pendingDrops = enabled
	return e
}

// PendingDrops reports whether a planned DROP TABLE quarantines the table
// rather than dropping it (WithPendingDrops), for wiring verification.
func (e *Engine) PendingDrops() bool {
	return e.pendingDrops
}

// TableSizeLimit exposes the native-safe ceiling for wiring verification and observability.
func (e *Engine) TableSizeLimit() int64 {
	return e.tableSizeLimit
}

// ConcurrentIndexMaxDuration exposes the bound one concurrent index build
// runs under, for wiring verification and observability.
func (e *Engine) ConcurrentIndexMaxDuration() time.Duration {
	return e.concurrentIndexMaxDuration
}

// ValidateMaxDuration exposes the bound one VALIDATE CONSTRAINT scan runs
// under, for wiring verification and observability.
func (e *Engine) ValidateMaxDuration() time.Duration {
	return e.validateMaxDuration
}

// Name returns the engine identifier.
func (e *Engine) Name() string {
	return "postgres"
}

// Plan computes the changes needed to reach the desired schema.
func (e *Engine) Plan(ctx context.Context, req *engine.PlanRequest) (*engine.PlanResult, error) {
	if req == nil {
		return nil, fmt.Errorf("plan PostgreSQL schema: request is required")
	}
	if req.Credentials == nil || req.Credentials.DSN == "" {
		return nil, fmt.Errorf("plan PostgreSQL database %q: DSN credentials are required", req.Database)
	}
	if err := engine.RefuseDropTables("PostgreSQL", req.DropTables); err != nil {
		return nil, &engine.PlanRefusedError{Err: fmt.Errorf("plan PostgreSQL database %q: %w", req.Database, err)}
	}

	pool, closePool, err := openTargetPool(ctx, req.Credentials)
	if err != nil {
		return nil, fmt.Errorf("plan PostgreSQL database %q: %w", req.Database, err)
	}
	defer closePool()
	result, err := planSchemas(ctx, pool, req, e.tableSizeLimit, e.tableOwner)
	if err != nil {
		return nil, databaseCodeRefusal(req.Database, err)
	}
	if e.pendingDrops {
		sayDropsKeepTheirRows(result)
	}
	return result, nil
}

// sayDropsKeepTheirRows rewrites the reason each planned DROP TABLE gives
// for being unsafe, for an engine whose drops move the table into the
// quarantine rather than dropping it: its rows are kept, not deleted.
func sayDropsKeepTheirRows(result *engine.PlanResult) {
	for i := range result.Changes {
		for j := range result.Changes[i].TableChanges {
			change := &result.Changes[i].TableChanges[j]
			if change.Operation == ddl.StatementDropTable && change.IsUnsafe {
				change.UnsafeReason = tableDropReason(change.Table, true)
			}
		}
	}
}

// openTargetPool opens the pg-sprite pool one engine operation runs on.
// Before it, it verifies the target through the SchemaBot-managed connection
// path, including its transport policy, and adapts the same normalized DSN to
// pg-sprite's pool API. Errors do not name the database or the operation;
// the caller wraps them with both. The returned close releases the pool and
// the validation connection.
func openTargetPool(ctx context.Context, creds *engine.Credentials) (*pgxpool.Pool, func(), error) {
	return openTargetPoolWithLimit(ctx, creds, 0)
}

// openTargetPoolWithLimit is openTargetPool with the pool capped at maxConns
// connections, or at the pool's own default when maxConns is zero. The
// validation connection does not count against the cap: it is closed as soon
// as its ping returns, before the pool dials.
func openTargetPoolWithLimit(ctx context.Context, creds *engine.Credentials, maxConns int32) (*pgxpool.Pool, func(), error) {
	caPath, err := caCertPath(creds)
	if err != nil {
		return nil, nil, fmt.Errorf("resolve PostgreSQL CA certificate: %w", err)
	}
	validationOpts, err := validationRootCAs(caPath)
	if err != nil {
		return nil, nil, fmt.Errorf("load PostgreSQL validation root CAs: %w", err)
	}
	db, err := postgresconn.Open(creds.DSN, validationOpts...)
	if err != nil {
		return nil, nil, fmt.Errorf("open PostgreSQL connection: %w", err)
	}
	// The validation connection only proves the target accepts the session.
	// With no idle slot it closes as soon as the ping returns, so it holds no
	// session while the pool does the work.
	db.SetMaxIdleConns(0)
	// Open only parsed the DSN; this ping is the first dial, so it is where the
	// target can refuse the session and the only error worth classifying.
	if err := db.PingContext(ctx); err != nil {
		utils.CloseAndLog(db)
		return nil, nil, fmt.Errorf("ping PostgreSQL target: %w", targetauth.Wrap(err))
	}
	poolCfg, err := spritePoolConfig(creds.DSN, caPath)
	if err != nil {
		utils.CloseAndLog(db)
		return nil, nil, fmt.Errorf("build pg-sprite pool config: %w", err)
	}
	poolCfg.MaxConns = maxConns
	pool, err := dbconn.NewPool(ctx, poolCfg)
	if err != nil {
		utils.CloseAndLog(db)
		if refusal := sessionEndpointRefusal(err); refusal != nil {
			return nil, nil, refusal
		}
		return nil, nil, fmt.Errorf("open pg-sprite pool: %w", err)
	}
	return pool, func() {
		pool.Close()
		utils.CloseAndLog(db)
	}, nil
}

func planSchemas(ctx context.Context, pool *pgxpool.Pool, req *engine.PlanRequest, tableSizeLimit int64, tableOwner string) (*engine.PlanResult, error) {
	parser, err := ddl.ParserForDialect(schema.DialectPostgres)
	if err != nil {
		return nil, fmt.Errorf("select PostgreSQL statement parser: %w", err)
	}

	namespaces := sortedKeys(req.SchemaFiles)
	ignored, err := engine.NewIgnoredTables(req.IgnoreTables)
	if err != nil {
		return nil, fmt.Errorf("plan PostgreSQL database %q: %w", req.Database, err)
	}
	parsedFiles, err := parseSchemaFiles(req)
	if err != nil {
		return nil, err
	}
	reach := newForeignKeyReachReader(pool, namespaces)
	// policies are the row security policies the plan's files declare, in
	// every namespace, and the tables they declare, so a refusal sends the
	// operator to the file for a declared policy, to the drop of its table
	// for a policy on a table no file declares, and outside SchemaBot for any
	// other policy in the way. A policy on one namespace's table can read
	// another's column through a subquery.
	policies := newDeclaredPolicies()
	for _, namespace := range namespaces {
		for _, filename := range sortedKeys(req.SchemaFiles[namespace].Files) {
			file := parsedFiles[namespace][filename]
			if table := file.Table(); table != "" {
				policies.declareTable(namespace, table)
			}
			if rowSecurity, ok := file.RowSecurity(); ok {
				policies.add(namespace, rowSecurity.Table(), rowSecurity.Policies())
			}
		}
	}
	// referrersByNamespace names, per namespace and table, the declared
	// tables whose schema file has a foreign key referencing it. Such a table
	// stays referenced after the plan, whatever the live keys look like, so
	// the plan never drops it.
	referrersByNamespace := make(map[string]map[string][]string, len(namespaces))
	for _, namespace := range namespaces {
		referrersByNamespace[namespace] = declaredReferrersOf(parsedFiles[namespace])
	}
	for _, namespace := range namespaces {
		if err := refuseTableDeclaredTwice(namespace, parsedFiles[namespace]); err != nil {
			return nil, err
		}
		if err := refuseEnumTypeDeclaredTwice(namespace, parsedFiles[namespace]); err != nil {
			return nil, err
		}
	}
	// liveTables are the live tables the drop planner manages in each
	// namespace. ListManagedTables omits partitions, which follow their
	// parent, and extension-owned tables, which belong to their extension:
	// no file can declare either, and the server refuses to drop an
	// extension's table. A refusal reads them through policies to send the
	// operator to a table's drop, so they are listed for every namespace
	// before any is planned.
	liveTables := map[string][]string{}
	for _, namespace := range namespaces {
		names, err := schemadiff.ListManagedTables(ctx, pool, namespace)
		if err != nil {
			return nil, fmt.Errorf("list declarable tables in namespace %q: %w", namespace, err)
		}
		liveTables[namespace] = names
		for _, name := range names {
			dropBlocked := false
			if undeclaredTableKept(name, ignored) == undeclaredTableDropped && !policies.declaredTables[pgx.Identifier{namespace, name}.Sanitize()] {
				blockers, err := tableDropBlockers(ctx, pool, namespace, name, referrersByNamespace[namespace][name])
				if err != nil {
					return nil, fmt.Errorf("check whether the plan can drop live table %q in namespace %q: %w", name, namespace, err)
				}
				dropBlocked = len(blockers) > 0
			}
			policies.liveTable(namespace, name, ignored, dropBlocked)
		}
	}
	result := &engine.PlanResult{}
	for _, namespace := range namespaces {
		ns := req.SchemaFiles[namespace]
		parsed := parsedFiles[namespace]
		schemaChange := engine.SchemaChange{Namespace: namespace}
		invalidIndexes := &namespaceInvalidIndexes{pool: pool, namespace: namespace}
		files := sortedKeys(ns.Files)
		// A schema the target does not have yet is supplied before anything
		// can be planned in it, and every file in it is blocked for that one
		// reason, whatever else the file declares: a foreign key to another
		// new table, or an enum type the same plan creates, would otherwise
		// fail on the schema in its own words.
		plannable := files
		absent, err := schemaAbsent(ctx, pool, namespace)
		if err != nil {
			return nil, fmt.Errorf("plan PostgreSQL schema in namespace %q: %w", namespace, err)
		}
		if absent {
			slog.Info("PostgreSQL plan blocks every schema file of a namespace whose schema does not exist on the target",
				"database", req.Database, "namespace", namespace, "files", len(files))
			schemaChange.TableChanges = absentSchemaChanges(parsed, ns.Files, files)
			plannable = nil
		}
		desiredTables := make(map[string]bool, len(files))
		// declaredReferrers is this namespace's entry of referrersByNamespace.
		declaredReferrers := referrersByNamespace[namespace]
		// rowSecurityTables are the tables whose file declares row security,
		// so the rollback baseline declares their live row security too, even
		// when the live table has none.
		rowSecurityTables := make(map[string]bool)
		removedRowSecurity := newRemovedRowSecurityGate(req.Database, namespace, pool, req.AppliedSchemaFiles)
		// Enum type changes lead the namespace's changes, whichever file
		// sorts first. The apply runs the changes one at a time in this
		// order, each committed before the next starts, so every type the
		// plan creates and every label it adds exists before any table
		// change in the apply runs. A table is planned against the live
		// types first. A new table that uses only types this plan creates
		// joins those types in a set of new objects that one transaction
		// creates; any other table that uses a type or label this plan
		// creates is refused, naming the type to apply first.
		var enumChanges []engine.TableChange
		// extensions are the schemas the namespace's files' unqualified
		// names also resolve against, the way the target's own sessions
		// resolve them. Each change a table file plans records them, so an
		// apply that rebuilds the table from its file resolves the same way.
		extensions, err := targetExtensionSchemas(ctx, pool, namespace)
		if err != nil {
			return nil, fmt.Errorf("plan PostgreSQL schema in namespace %q: %w", namespace, err)
		}
		// Enum types are planned before any table. newEnumTypes lists the
		// types this plan creates, so a table whose plan fails because it
		// uses one is refused with the step that fixes it.
		var newEnumTypes []pgstatement.DesiredEnumType
		// alteredEnumTypes lists the types this plan adds labels to. Their
		// label additions lead the namespace and each commits on its own
		// before any table change runs, so a table whose plan against the
		// live types fails plans again against the types as those additions
		// leave them, and can name a new label in the same plan.
		var alteredEnumTypes []pgstatement.DesiredEnumType
		// typeRefusals are the tables that use an enum type this plan
		// creates and cannot be created with it in one transaction. Each is
		// fixed by applying the type first, so the plan lists them all.
		var typeRefusals []error
		// setMembers are the new tables that use an enum type this plan
		// creates or share a foreign key with another new table. Each is
		// created in one transaction with the types it uses and the new
		// tables its foreign keys connect it to.
		var setMembers []newObjectSetMember
		// problems are this namespace's enum type and table files a planner
		// refused as written. Each is fixed in its own file, so the plan lists every one
		// of them, and returns before it plans the next namespace.
		var problems fileProblems
		// newTables are the tables the files declare that the target does
		// not hold yet. Every table file plans with them listed, so a
		// foreign key to a table this plan creates plans against its file.
		newTables, err := readNewTableReferences(ctx, pool, namespace, parsed, extensions)
		if err != nil {
			return nil, err
		}
		// cycleRefusals are the foreign key cycles among the new tables,
		// each listed once whichever of its tables found it.
		var cycleRefusals []error
		cyclesSeen := map[string]bool{}
		// referencedCreates are new tables that only tables the target
		// already holds reference. They are created before every other
		// table change, so the change that adds a key to one finds it.
		var referencedCreates []engine.TableChange
		// declaredTableFiles names the file that declares each table, so an
		// enum type created under a table's name is refused naming both files.
		declaredTableFiles := map[string]string{}
		for _, filename := range files {
			if _, ok := parsed[filename].EnumType(); !ok {
				declaredTableFiles[parsed[filename].Table()] = filename
			}
		}
		for _, filename := range plannable {
			enumType, ok := parsed[filename].EnumType()
			if !ok {
				continue
			}
			changes, warnings, err := planEnumType(ctx, pool, req.Database, namespace, enumType, parser, tableOwner)
			if err != nil {
				// A type file the planner refuses as written is listed with the
				// table files it refuses, so one plan names every file to fix.
				if refusal := plannerRefusal(namespace, filename, "enum type "+quotedTable(enumType.Name()), err); !problems.add(enumType.Name(), refusal) {
					return nil, refusal
				}
				slog.Info("PostgreSQL plan lists an enum type file it cannot plan as written and plans the other files",
					"database", req.Database, "namespace", namespace, "file", filename, "enum_type", enumType.Name(), "error", err)
				continue
			}
			result.LintViolations = append(result.LintViolations, warnings...)
			if createsEnumType(changes) {
				if err := refuseNewEnumTypeName(ctx, pool, req.Database, namespace, filename, enumType.Name(), declaredTableFiles, unqualifiedNameSchemas(namespace, extensions)); err != nil {
					return nil, err
				}
				newEnumTypes = append(newEnumTypes, enumType)
			} else if len(changes) > 0 {
				alteredEnumTypes = append(alteredEnumTypes, enumType)
			}
			enumChanges = append(enumChanges, changes...)
		}
		for _, filename := range plannable {
			file := parsed[filename]
			// An enum type is not a table, and the pass above planned it: it
			// stays out of desiredTables, so it never counts against the
			// undeclared-table drops, the ignore list, or the rollback
			// baseline.
			if _, ok := file.EnumType(); ok {
				continue
			}
			var report pgplan.Report
			var table string
			var definition pgstatement.DesiredSchema
			// usedTypes are the enum types this plan creates that a new
			// table uses, which makes it a member of a set of new objects.
			var usedTypes []string
			if rowSecurity, ok := file.RowSecurity(); ok {
				rowSecurityTables[rowSecurity.Table()] = true
				rowSecurity, err = rowSecurity.WithExtensionSchemas(extensions...)
				if err != nil {
					return nil, fmt.Errorf("plan PostgreSQL schema in %q/%q: resolve table %q against extension schemas %v: %w", namespace, filename, file.Table(), extensions, err)
				}
				if refusal := newTables.rowSecurityReferrerRefusal(rowSecurity.TableDefinition()); refusal != nil {
					slog.Info("PostgreSQL plan refuses a file with row security whose foreign key references a table this change creates; planning the other files to list every refusal",
						"database", req.Database, "namespace", namespace, "file", filename, "table", rowSecurity.Table(), "error", refusal)
					typeRefusals = append(typeRefusals, refusal)
					desiredTables[file.Table()] = true
					continue
				}
				// The file's foreign keys reach other schemas under the same
				// rule as a file without row security.
				fkReach, err := reach.read(ctx)
				if err != nil {
					return nil, fmt.Errorf("plan PostgreSQL schema in %q/%q: %w", namespace, filename, err)
				}
				if err := fkReach.refuseUnreachable(namespace, rowSecurity.TableDefinition()); err != nil {
					unreachable := fmt.Errorf("plan PostgreSQL table %q: %w%s", rowSecurity.Table(), err, referencedTableRemedy(err))
					if refusal := plannerRefusal(namespace, filename, "table "+quotedTable(file.Table()), unreachable); !problems.add(file.Table(), refusal) {
						return nil, refusal
					}
					desiredTables[file.Table()] = true
					continue
				}
				rowSecurity = rowSecurity.WithForeignKeySchemas(fkReach.schemas()...)
				// A file whose row security matches the live table plans its
				// table definition like any other file, below. A row security
				// delta, or a table that does not exist yet, is one reviewed
				// operation of its own.
				tableReport, matched, err := planRowSecurityTableDefinition(ctx, pool, namespace, rowSecurity)
				if err != nil {
					if refusal := refuseNewEnumTypeUse(ctx, pool, req.Database, namespace, filename, rowSecurity.TableDefinition(), reach, newEnumTypes, alteredEnumTypes); refusal != nil {
						typeRefusals = append(typeRefusals, refusal)
						continue
					}
					if refusal := refuseRowSecurityLabelUse(ctx, pool, req.Database, namespace, filename, rowSecurity.TableDefinition(), reach, newEnumTypes, alteredEnumTypes); refusal != nil {
						if !problems.add(file.Table(), refusal) {
							return nil, refusal
						}
						desiredTables[file.Table()] = true
						continue
					}
					if refusal := plannerRefusal(namespace, filename, "table "+quotedTable(file.Table()), err); !problems.add(file.Table(), refusal) {
						return nil, refusal
					}
					desiredTables[file.Table()] = true
					continue
				}
				if !matched {
					rlsChanges, rlsAdvisories, err := planRowSecurityOperation(ctx, pool, namespace, rowSecurity, tableOwner)
					if errors.As(err, new(*rowSecurityShapeError)) {
						slog.Info("PostgreSQL plan blocks a table whose row security shape the path cannot manage; planning the other files",
							"database", req.Database, "namespace", namespace, "file", filename, "table", rowSecurity.Table(), "error", err)
						if refusal := plannerRefusal(namespace, filename, "table "+quotedTable(file.Table()), err); !problems.add(file.Table(), refusal) {
							return nil, refusal
						}
						desiredTables[file.Table()] = true
						continue
					}
					if err != nil {
						if refusal := refuseNewEnumTypeUse(ctx, pool, req.Database, namespace, filename, rowSecurity.TableDefinition(), reach, newEnumTypes, alteredEnumTypes); refusal != nil {
							typeRefusals = append(typeRefusals, refusal)
							continue
						}
						if refusal := refuseRowSecurityLabelUse(ctx, pool, req.Database, namespace, filename, rowSecurity.TableDefinition(), reach, newEnumTypes, alteredEnumTypes); refusal != nil {
							if !problems.add(file.Table(), refusal) {
								return nil, refusal
							}
							desiredTables[file.Table()] = true
							continue
						}
						if refusal := plannerRefusal(namespace, filename, "table "+quotedTable(file.Table()), err); !problems.add(file.Table(), refusal) {
							return nil, refusal
						}
						desiredTables[file.Table()] = true
						continue
					}
					if err := recordExtensionSchemas(rlsChanges, extensions); err != nil {
						return nil, fmt.Errorf("plan PostgreSQL schema in %q/%q: %w", namespace, filename, err)
					}
					if err := recordForeignKeySchemas(rlsChanges, rowSecurity.ForeignKeySchemas()); err != nil {
						return nil, fmt.Errorf("plan PostgreSQL schema in %q/%q: %w", namespace, filename, err)
					}
					ownerWarnings, err := rowSecurityCreateOwnerWarnings(ctx, pool, req.Database, namespace, rowSecurity.Table(), rlsChanges, tableOwner)
					if err != nil {
						return nil, fmt.Errorf("check the owner of new table %q in namespace %q: %w", rowSecurity.Table(), namespace, err)
					}
					result.LintViolations = append(result.LintViolations, ownerWarnings...)
					invalidWarnings, err := invalidIndexUndeclaredWarnings(ctx, req.Database, invalidIndexes, rlsAdvisories, rowSecurity.Table())
					if err != nil {
						return nil, fmt.Errorf("plan PostgreSQL table %q in namespace %q: %w", rowSecurity.Table(), namespace, err)
					}
					result.LintViolations = append(result.LintViolations, invalidWarnings...)
					desiredTables[file.Table()] = true
					schemaChange.TableChanges = append(schemaChange.TableChanges, rlsChanges...)
					continue
				}
				report, table, definition = tableReport, rowSecurity.Table(), rowSecurity.TableDefinition()
			} else {
				desired, ok := file.Schema()
				if !ok {
					return nil, fmt.Errorf("plan PostgreSQL schema in %q/%q: the parse admitted no planner input", namespace, filename)
				}
				if err := removedRowSecurity.check(ctx, desired.Table()); err != nil {
					if refusal := plannerRefusal(namespace, filename, "table "+quotedTable(file.Table()), err); !problems.add(file.Table(), refusal) {
						return nil, refusal
					}
					desiredTables[file.Table()] = true
					continue
				}
				desired, err = desired.WithExtensionSchemas(extensions...)
				if err != nil {
					return nil, fmt.Errorf("plan PostgreSQL schema in %q/%q: resolve table %q against extension schemas %v: %w", namespace, filename, file.Table(), extensions, err)
				}
				definition = desired
				report, table, err = planWithAddedLabels(ctx, pool, req.Database, namespace, filename, desired, reach, alteredEnumTypes, newTables.tables)
				if refusal, ok := errors.AsType[*addedLabelUseError](err); ok {
					if !problems.add(file.Table(), refusal) {
						return nil, refusal
					}
					desiredTables[file.Table()] = true
					continue
				}
				if cycle, ok := errors.AsType[*pgstatement.ForeignKeyCycleError](err); ok {
					refusal := newTableCycle(cycle)
					slog.Info("PostgreSQL plan refuses new tables whose foreign keys form a cycle; planning the other files to list every refusal",
						"database", req.Database, "namespace", namespace, "file", filename, "table", desired.Table(), "cycle", cycle.Tables)
					if !cyclesSeen[refusal.key()] {
						cyclesSeen[refusal.key()] = true
						cycleRefusals = append(cycleRefusals, refusal)
					}
					if !slices.Contains(refusal.tables, desired.Table()) {
						slog.Info("PostgreSQL plan blocks a table whose foreign key reaches a cycle among the new tables; planning the other files to list every refusal",
							"database", req.Database, "namespace", namespace, "file", filename, "table", desired.Table(), "cycle", cycle.Tables)
						cycleRefusals = append(cycleRefusals, &newTableCycleReferrerError{table: desired.Table(), cycle: refusal})
					}
					continue
				}
				if refusal := newTables.rowSecurityReferenceRefusal(desired, err); refusal != nil {
					slog.Info("PostgreSQL plan refuses a new table whose foreign key references a new table with row security; planning the other files to list every refusal",
						"database", req.Database, "namespace", namespace, "file", filename, "table", desired.Table(), "error", err)
					typeRefusals = append(typeRefusals, refusal)
					continue
				}
				if refusal := newTables.rowSecurityReachRefusal(desired, err); refusal != nil {
					slog.Info("PostgreSQL plan blocks a new table whose foreign key reaches a new table with row security through another new table; planning the other files to list every refusal",
						"database", req.Database, "namespace", namespace, "file", filename, "table", desired.Table(), "error", err)
					typeRefusals = append(typeRefusals, refusal)
					continue
				}
				if err != nil {
					planned, usedErr := planWithNewEnumTypes(ctx, pool, req.Database, namespace, filename, desired, reach, newEnumTypes, alteredEnumTypes, newTables.tables)
					if usedErr != nil {
						return nil, usedErr
					}
					if planned == nil {
						if refusal := newTables.referencedFileRefusal(namespace, parser, desired, err); refusal != nil {
							slog.Info("PostgreSQL plan blocks a table whose plan failed on a statement of a new table it references; planning the other files to list every refusal",
								"database", req.Database, "namespace", namespace, "file", filename, "table", desired.Table(), "error", err)
							typeRefusals = append(typeRefusals, refusal)
							continue
						}
						if refusal := plannerRefusal(namespace, filename, "table "+quotedTable(file.Table()), err); !problems.add(file.Table(), refusal) {
							return nil, refusal
						}
						desiredTables[file.Table()] = true
						continue
					}
					report, table, usedTypes = planned.report, planned.table, planned.types
				}
			}
			desiredTables[table] = true
			changes, tiers, unrecognized, err := tableChanges(report, parser, policies)
			if err != nil {
				return nil, fmt.Errorf("render PostgreSQL plan for table %q in namespace %q: %w", table, namespace, err)
			}
			for _, vocabulary := range unrecognized {
				// The plan renders a blocked placeholder for the statement,
				// so the operator is safe but uninformed; the log is where
				// triage learns the planner's vocabulary grew, for whose
				// schema file, and which value to map next.
				slog.Warn("PostgreSQL planner returned vocabulary SchemaBot does not recognize; the plan blocks the statement with a placeholder verdict",
					"database", req.Database,
					"namespace", namespace,
					"table", table,
					"vocabulary", vocabulary.kind,
					"value", vocabulary.value)
			}
			result.LintViolations = append(result.LintViolations, plannerWarnings(report, table)...)
			invalidWarnings, err := invalidIndexUndeclaredWarnings(ctx, req.Database, invalidIndexes, report.Advisories, table)
			if err != nil {
				return nil, fmt.Errorf("plan PostgreSQL table %q in namespace %q: %w", table, namespace, err)
			}
			result.LintViolations = append(result.LintViolations, invalidWarnings...)
			changes, createRole, err := blockMissingPrivileges(ctx, pool, req.Database, report, changes, tiers, tableOwner)
			if err != nil {
				return nil, fmt.Errorf("verify privileges for table %q in namespace %q: %w", table, namespace, err)
			}
			changes, err = blockOversizedTable(ctx, pool, req.Database, report, changes, tableSizeLimit)
			if err != nil {
				return nil, fmt.Errorf("verify size for table %q in namespace %q: %w", table, namespace, err)
			}
			ownerWarnings, err := tableOwnerWarnings(ctx, pool, req.Database, report, changes, tableOwner, createRole)
			if err != nil {
				return nil, fmt.Errorf("check the owner of new table %q in namespace %q: %w", table, namespace, err)
			}
			result.LintViolations = append(result.LintViolations, ownerWarnings...)
			partitionWarnings, err := partitionedTableWarnings(ctx, pool, req.Database, namespace, definition, changes)
			if err != nil {
				return nil, fmt.Errorf("check the partitions of table %q in namespace %q: %w", table, namespace, err)
			}
			result.LintViolations = append(result.LintViolations, partitionWarnings...)
			if err := recordExtensionSchemas(changes, extensions); err != nil {
				return nil, fmt.Errorf("plan PostgreSQL table %q in namespace %q: %w", table, namespace, err)
			}
			if len(usedTypes) > 0 && !isGreenfieldTable(report) {
				member, err := newObjectSetAlterMemberFor(table, changes, usedTypes)
				if err != nil {
					slog.Info("PostgreSQL plan refuses an existing table that uses an enum type the same plan creates, because its change does more than add columns; planning the other files to list every such table",
						"database", req.Database, "namespace", namespace, "file", filename, "table", table, "enum_types", usedTypes, "reason", err)
					typeRefusals = append(typeRefusals, &newEnumTypeUseError{table: table, types: usedTypes})
					continue
				}
				setMembers = append(setMembers, member)
				continue
			}
			if len(usedTypes) > 0 {
				member, err := newObjectSetMemberFor(table, changes, usedTypes, newTables.references[table])
				if err != nil {
					slog.Info("PostgreSQL plan refuses a table that uses an enum type the same plan creates, because the table does not plan as one create; planning the other files to list every such table",
						"database", req.Database, "namespace", namespace, "file", filename, "table", table, "enum_types", usedTypes, "reason", err)
					typeRefusals = append(typeRefusals, &newEnumTypeUseError{table: table, types: usedTypes})
					continue
				}
				setMembers = append(setMembers, member)
				continue
			}
			if newTables.linked(table) && isGreenfieldTable(report) {
				member, err := newObjectSetMemberFor(table, changes, nil, newTables.references[table])
				if err != nil {
					slog.Info("PostgreSQL plan refuses a new table that shares a foreign key with another new table, because the table does not plan as one create; planning the other files to list every such table",
						"database", req.Database, "namespace", namespace, "file", filename, "table", table, "references", newTables.references[table], "reason", err)
					typeRefusals = append(typeRefusals, &newObjectSetRefusal{tables: []string{table}, err: err})
					continue
				}
				setMembers = append(setMembers, member)
				continue
			}
			if newTables.referencedByExisting[table] && isGreenfieldTable(report) {
				referencedCreates = append(referencedCreates, changes...)
				continue
			}
			schemaChange.TableChanges = append(schemaChange.TableChanges, changes...)
		}
		// A table whose foreign key references a new table the plan refuses
		// is blocked too, since the change would not create what its key
		// references. Referrers are taken out before the sets are joined, so
		// none joins a set with nothing to reference.
		referrers := newRefusedReferrers(declaredReferrers, newTables.createdTables())
		referrers.block(namespace, problems.tables)
		blocked, err := referrers.blockRefused(namespace, slices.Concat(cycleRefusals, typeRefusals))
		if err != nil {
			return nil, err
		}
		setMembers = withoutMembers(setMembers, blocked)
		referencedCreates = withoutTables(referencedCreates, blocked)
		schemaChange.TableChanges = withoutTables(schemaChange.TableChanges, blocked)
		// A member refused for the types it uses never joins a set, so it is
		// refused before the relation name check reads the sets: the check
		// then sees the sets newObjectSets builds, and a set that splits
		// without the member is checked as the parts that run apart.
		setMembers, admissionRefusals := admitNewObjectSetMembers(namespace, enumChanges, setMembers)
		blocked, err = referrers.blockRefused(namespace, admissionRefusals)
		if err != nil {
			return nil, err
		}
		setMembers = withoutMembers(setMembers, blocked)
		referencedCreates = withoutTables(referencedCreates, blocked)
		schemaChange.TableChanges = withoutTables(schemaChange.TableChanges, blocked)
		// Each table's plan proves its own names free, but the tables'
		// changes run one after another in one schema, so a relation name
		// two of them create is refused here, before any of them runs, and
		// so is every table keyed to a new table it refuses.
		// Blocking a table can split the set of new objects it joined, so two
		// tables that shared one set run apart and a name both create
		// collides. The check runs again on what is left until it refuses
		// nothing new; each round blocks at least one table, so it ends.
		// A namespace whose schema the target lacks plans nothing, and its
		// files are already blocked for that one reason; a name two of them
		// claim must not replace it.
		var claimRefusals []error
		for !absent {
			refusals, claimed, err := refuseRelationNamesClaimedTwice(namespace, parser, plannedTables(schemaChange.TableChanges, referencedCreates, setMembers))
			if err != nil {
				return nil, err
			}
			if len(refusals) == 0 {
				break
			}
			claimRefusals = append(claimRefusals, refusals...)
			blocked, err = referrers.blockRefused(namespace, refusals)
			if err != nil {
				return nil, err
			}
			maps.Copy(blocked, claimed)
			setMembers = withoutMembers(setMembers, blocked)
			referencedCreates = withoutTables(referencedCreates, blocked)
			schemaChange.TableChanges = withoutTables(schemaChange.TableChanges, blocked)
		}
		enumChanges, sets, setRefusals, err := newObjectSets(namespace, parser, enumChanges, setMembers)
		if err != nil {
			return nil, err
		}
		// A new table that references a table of a refused set is
		// connected to it, so it was refused with the set; only a table the
		// target already holds can be left referencing one.
		blocked, err = referrers.blockRefused(namespace, setRefusals)
		if err != nil {
			return nil, err
		}
		referencedCreates = withoutTables(referencedCreates, blocked)
		schemaChange.TableChanges = withoutTables(schemaChange.TableChanges, blocked)
		// A table refused for how it joins the rest of the change is
		// blocked under Cannot apply with its file, like a file refused as
		// written.
		for _, err := range slices.Concat(cycleRefusals, typeRefusals, admissionRefusals, setRefusals, claimRefusals, referrers.refusals) {
			refusal, ok := errors.AsType[splitRefusal](err)
			if !ok {
				return nil, fmt.Errorf("plan PostgreSQL schema in namespace %q: a refusal names no table: %w", namespace, err)
			}
			if err := problems.addTableRefusal(namespace, declaredTableFiles, refusal); err != nil {
				return nil, err
			}
		}
		// Every table a file declares counts as declared, whatever its plan
		// came to, so no table a refusal holds back is ever proposed as a
		// drop.
		for table := range declaredTableFiles {
			desiredTables[table] = true
		}
		if len(problems.problems) > 0 {
			slog.Info("PostgreSQL plan blocks the tables whose schema files it cannot plan as written and plans the other files",
				"database", req.Database, "namespace", namespace, "files", len(problems.problems))
		}
		schemaChange.TableChanges = slices.Concat(enumChanges, sets, referencedCreates, schemaChange.TableChanges, problems.blockedChanges())
		// A table the config withholds that a schema file also declares is a
		// contradiction: the declaring file would keep managing the table while
		// the config says to leave it alone.
		if err := ignored.RefuseDeclared(namespace, sortedKeys(desiredTables)); err != nil {
			return nil, err
		}
		droppedConstraints, err := plannedConstraintDrops(schemaChange.TableChanges)
		if err != nil {
			return nil, fmt.Errorf("read the constraint drops planned in namespace %q: %w", namespace, err)
		}
		drops, exempt, withheld, err := undeclaredTableDrops(ctx, pool, req.Database, namespace, liveTables[namespace], desiredTables, declaredReferrers, droppedConstraints, ignored, parser)
		if err != nil {
			return nil, fmt.Errorf("compare live tables against schema files in namespace %q: %w", namespace, err)
		}
		schemaChange.TableChanges = append(schemaChange.TableChanges, drops...)
		if len(exempt) > 0 {
			slices.Sort(exempt)
			result.ExemptTables = append(result.ExemptTables, &engine.ExemptTables{
				Namespace: namespace,
				Tables:    exempt,
				Reason:    engine.ExemptReasonArchiveNaming,
			})
		}
		if exemption := ignored.Exemption(namespace, withheld); exemption != nil {
			result.ExemptTables = append(result.ExemptTables, exemption)
		}
		if len(schemaChange.TableChanges) > 0 {
			// Only a namespace with changes needs a rollback baseline, so
			// the render is paid once per changed namespace rather than for
			// every namespace the schema files declare.
			schemaChange.OriginalFiles, schemaChange.RollbackBlockers, err = captureOriginalFiles(ctx, pool, req.Database, namespace, desiredTables, rowSecurityTables, ignored, reach)
			schemaChange.OriginalFilesCaptured = len(schemaChange.RollbackBlockers) == 0
			if err != nil {
				return nil, err
			}
			result.Changes = append(result.Changes, schemaChange)
		}
	}
	unmanaged, ignoredManaged, err := unmanagedNamespaceExemptions(ctx, poolNamespaceCatalog{pool: pool}, req, ignored)
	if err != nil {
		return nil, err
	}
	result.ExemptTables = append(result.ExemptTables, unmanaged...)
	result.IgnoredManagedNamespaces = ignoredManaged
	sizeDroppedTables(ctx, pool, req.Database, result.Changes)
	unlabelBlockedChanges(result.Changes)
	result.NoChanges = len(result.Changes) == 0
	result.PlanID = engine.NewPlanID()
	return result, nil
}

// refuseTableDeclaredTwice fails the plan when two schema files in one
// namespace declare the same table. Each file is diffed against the live table
// on its own, so a table declared twice would get two contradictory diffs,
// each dropping what only the other file declares; there is no single desired
// definition to review. The error names the table and both files so the
// operator knows which one to remove. It runs before any file is planned, on
// the same admitted files the plan uses, and applies the same rule every
// planner does (engine.TableDeclarations), so a duplicate declaration reads the
// same whichever engine refuses it. An enum types file declares no table and
// is checked by refuseEnumTypeDeclaredTwice instead.
func refuseTableDeclaredTwice(namespace string, files map[string]pgstatement.DesiredFile) error {
	var declared engine.TableDeclarations
	for _, filename := range sortedKeys(files) {
		if _, ok := files[filename].EnumType(); ok {
			continue
		}
		if err := declared.Declare(filename, files[filename].Table()); err != nil {
			return &engine.PlanRefusedError{Err: fmt.Errorf("plan PostgreSQL namespace %q: %w", namespace, err)}
		}
	}
	return nil
}

// captureOriginalFiles renders the live namespace as the plan's rollback
// baseline, keyed by schema file name. The baseline is every managed table
// in the namespace except ignored tables and undeclared archives. Declared
// archives keep their originals. Exclusions are applied before introspection,
// so only tables the forward plan manages decide capture completeness. It is
// complete or it is nothing, and the two ways it can fall short end
// differently. A table the engine read but pg-sprite's renderer refuses —
// each shape it refuses is named by one of its ErrUnrenderable errors,
// inheritance among them — or that a foreign key on an unmanaged table or
// in another namespace references, is returned as a blocker in place of the
// files, and RV-7 then refuses rollback for this plan rather than
// reconstructing the originals. The plan itself still proceeds, because
// rollback capability is not a precondition for reviewing or applying the
// change, and the blockers let the plan say why it cannot be rolled back
// before anyone applies it. A table the engine could not read — the listing named it and
// introspection cannot find or resolve it, a catalog query fails, the
// context is cancelled — is an error that ends the plan, whether it is one
// table's read or the namespace's: a catalog that could not be read
// consistently is not one to plan against, and a plan interrupted
// mid-capture is never recorded as rollback-incapable.
//
// The render introspects every managed table in the namespace, changed or
// not, so its cost grows with the namespace rather than with the change; the
// introspections run concurrently within the pool's ceiling, so the wall
// time grows more slowly than the table count does.
func captureOriginalFiles(ctx context.Context, pool *pgxpool.Pool, database, namespace string, declared, rowSecurityDeclared map[string]bool, ignored engine.IgnoredTables, reachReader *foreignKeyReachReader) (files map[string]string, blockers []engine.RollbackBlocker, err error) {
	reach, err := reachReader.read(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("capture original PostgreSQL schema in namespace %q: %w", namespace, err)
	}
	originalTables, renderErrors, err := renderPostgresTables(ctx, pool, database, namespace, rollbackBaseline(declared, rowSecurityDeclared, ignored, reach.schemas()))
	if err != nil {
		return nil, nil, fmt.Errorf("capture original PostgreSQL schema in namespace %q: %w", namespace, err)
	}
	if len(renderErrors) > 0 {
		refused, err := skippedTables(renderErrors)
		if err != nil {
			return nil, nil, fmt.Errorf("capture original PostgreSQL schema in namespace %q: %w", namespace, err)
		}
		blockers = make([]engine.RollbackBlocker, 0, len(refused))
		for _, table := range refused {
			blockers = append(blockers, engine.RollbackBlocker{Table: table.GetTable(), Reason: table.GetReason()})
		}
		// One representative cause is enough to start triage; the count says
		// how far the namespace is from a complete baseline without the log
		// line growing with the number of unrenderable tables.
		slog.Warn("PostgreSQL plan could not capture the whole namespace as rollback originals; the plan proceeds rollback-incapable",
			"database", database,
			"namespace", namespace,
			"unrenderable_tables", len(renderErrors),
			"first_error", renderErrors[0])
		return nil, blockers, nil
	}
	files = make(map[string]string, len(originalTables))
	for table, content := range originalTables {
		files[table+".sql"] = content
	}
	return files, nil, nil
}

// tierUnderived marks a step whose privilege tier could not be derived: its
// statement is a shape the engine does not execute, so the step is blocked
// and there is no access to probe on its behalf. It sits below preflight's
// lowest rung so it can never match a checked tier.
const tierUnderived preflight.Tier = -1

// tableChanges renders the report's statements as planned table changes and
// derives each step's privilege tier alongside them. The returned slices are
// parallel: tiers[i] is the access changes[i] needs from the engine role,
// including when an earlier verdict already blocked that step, so a later
// gate can name the grant a blocked step will also need; a blocked step whose
// shape has no tier carries tierUnderived. unrecognized carries one entry per
// statement whose verdict is a placeholder for planner vocabulary this build
// does not map, for the caller to log with the plan's identifiers.
// tableChanges maps a table's planned statements to the changes the operator
// reviews.
func tableChanges(report pgplan.Report, parser ddl.StatementParser, policies *declaredPolicies) ([]engine.TableChange, []preflight.Tier, []unrecognizedPlannerVocabulary, error) {
	// Each statement's verdict is derived once and reused for both the
	// greenfield decision and the rendering, so a placeholder verdict is
	// reported once per statement.
	verdicts := make([]stepVerdict, len(report.Statements))
	var unrecognized []unrecognizedPlannerVocabulary
	for i, statement := range report.Statements {
		verdicts[i] = executionVerdict(report.FormatVersion, report.ServerVersion, statement, report.Schema, report.Table, policies)
		if verdicts[i].unrecognized != nil {
			unrecognized = append(unrecognized, *verdicts[i].unrecognized)
		}
	}
	if isGreenfieldCreateSet(report, verdicts) {
		change, tier, err := greenfieldCreateSet(report, parser)
		if err != nil {
			return nil, nil, nil, err
		}
		return []engine.TableChange{change}, []preflight.Tier{tier}, unrecognized, nil
	}

	addsColumn := slices.ContainsFunc(report.Statements, func(st pgplan.Statement) bool {
		return st.Kind == schemadiff.ChangeAddColumn
	})
	changes := make([]engine.TableChange, 0, len(report.Statements))
	tiers := make([]preflight.Tier, 0, len(report.Statements))
	catalogOnly := catalogOnlySteps(report)
	rebuilds := invalidIndexRebuilds(report)
	for i, statement := range report.Statements {
		mode, reason, encoded := verdicts[i].mode, verdicts[i].reason, verdicts[i].encoded
		rendered := renderedSteps(statement)
		for _, sql := range rendered {
			operation, table, err := parser.Classify(sql)
			if err != nil {
				return nil, nil, nil, fmt.Errorf("classify planned statement for table %q: %w", report.Table, err)
			}
			if table == "" {
				table = report.Table
			}
			stepMode, stepReason, stepEncoded := mode, reason, encoded
			// The apply path derives a privilege tier for every statement it
			// executes, and that derivation refuses shapes outside the
			// native-safe set. Run the same authority here, for blocked steps
			// too: an executable step whose shape it refuses becomes a blocked
			// verdict that matches what the engine will do, instead of an
			// executable plan that deterministically fails at apply, and a
			// step the planner already blocked keeps the tier the privilege
			// gate needs to name the grant the operator will also need.
			stepTier := tierUnderived
			tier, tierErr := preflight.RequiredTier([]string{sql})
			switch {
			case tierErr == nil:
				stepTier = tier
			case stepMode == "":
				stepMode = engine.ExecutionModeBlocked
				stepReason = fmt.Sprintf("statement for table %s is a shape SchemaBot's PostgreSQL support does not execute yet. Rewriting the change cannot make it eligible", quoteName(table))
				stepEncoded = false
			}
			metadata, unrecordedDrop, err := stepDropMetadata(statement, sql)
			if err != nil {
				return nil, nil, nil, fmt.Errorf("record the reviewed drop for table %q: %w", report.Table, err)
			}
			validationMetadata, unrecordedValidation, err := stepValidationMetadata(statement, sql)
			if err != nil {
				return nil, nil, nil, fmt.Errorf("record the reviewed validation for table %q: %w", report.Table, err)
			}
			adoptionMetadata, unrecordedAdoption, err := stepAdoptionMetadata(statement, sql)
			if err != nil {
				return nil, nil, nil, fmt.Errorf("record the reviewed index adoption for table %q: %w", report.Table, err)
			}
			notes, err := invalidIndexRebuildNotes(rebuilds, report.Schema, sql, parser)
			if err != nil {
				return nil, nil, nil, fmt.Errorf("note the invalid index rebuilt for table %q: %w", report.Table, err)
			}
			if statement.Execution == planner.ExecutionPartitionedIndexBuild {
				buildNotes, err := partitionedIndexBuildNotes(report.Schema, sql, parser)
				if err != nil {
					return nil, nil, nil, fmt.Errorf("note the partitioned index build for table %q: %w", report.Table, err)
				}
				notes = append(notes, buildNotes...)
			}
			if stepMode == "" {
				workNotes, err := stepWorkNotes(sql)
				if err != nil {
					return nil, nil, nil, fmt.Errorf("note what a step of table %q does to its rows: %w", report.Table, err)
				}
				notes = append(workNotes, notes...)
				identityNotes, err := identityAlwaysNotes(sql)
				if err != nil {
					return nil, nil, nil, fmt.Errorf("note a switch to GENERATED ALWAYS for table %q: %w", report.Table, err)
				}
				notes = append(identityNotes, notes...)
			}
			replacementMetadata, err := stepReplacementMetadata(statement, sql)
			if err != nil {
				return nil, nil, nil, fmt.Errorf("record the replacement index for table %q: %w", report.Table, err)
			}
			renameMetadata, err := stepRenameMetadata(statement, sql)
			if err != nil {
				return nil, nil, nil, fmt.Errorf("record the renamed index for table %q: %w", report.Table, err)
			}
			metadata = mergeStepMetadata(metadata, validationMetadata, adoptionMetadata, replacementMetadata, renameMetadata)
			if unrecordedDrop && stepMode == "" {
				stepMode = engine.ExecutionModeBlocked
				stepReason = fmt.Sprintf("statement for table %s drops an object the planner did not record, so the apply cannot check that it is still the object this plan reviewed. Make the change outside SchemaBot", quoteName(table))
				stepEncoded = false
			}
			if unrecordedAdoption && stepMode == "" {
				stepMode = engine.ExecutionModeBlocked
				stepReason = fmt.Sprintf("statement for table %s makes a constraint take over an index the planner did not record, so the apply cannot check that it is still the index this plan reviewed. Make the change outside SchemaBot", quoteName(table))
				stepEncoded = false
			}
			if unrecordedValidation && stepMode == "" {
				stepMode = engine.ExecutionModeBlocked
				stepReason = fmt.Sprintf("statement for table %s validates a constraint the planner did not record, so the apply cannot check that it is still the constraint this plan reviewed. Make the change outside SchemaBot", quoteName(table))
				stepEncoded = false
			}
			// Verdict reasons quote the table name, a planner-sourced
			// identifier, so the reserved cause separator is neutralized
			// before the reason becomes one cause of the verdict.
			unsafeReason := destructiveReason(statement, table, addsColumn)
			risks := statementRiskReasons(statement, table)
			if len(risks) > 0 {
				findings := risks
				if unsafeReason != "" {
					findings = append([]string{unsafeReason}, risks...)
				}
				unsafeReason = strings.Join(findings, "; ")
			}
			changes = append(changes, engine.TableChange{
				Table:         table,
				Operation:     operation,
				DDL:           sql,
				IsUnsafe:      statement.Destructive || len(risks) > 0,
				UnsafeReason:  unsafeReason,
				ExecutionMode: stepMode,
				ModeReason:    stepModeReason(stepReason, stepEncoded),
				// Only a step that runs is labelled: a blocked one runs
				// nowhere, so its cost is not the reviewer's question.
				CatalogOnly: stepMode == "" && catalogOnly[sql],
				Notes:       notes,
				Metadata:    metadata,
			})
			tiers = append(tiers, stepTier)
		}
	}
	return changes, tiers, unrecognized, nil
}

// stepVerdict is the execution mode and operator-facing reason derived for
// one planned statement; an empty mode means the statement is executable.
// unrecognized is set when the verdict is a placeholder for planner
// vocabulary this build does not map, so the caller can log what moved.
type stepVerdict struct {
	mode   string
	reason string
	// encoded marks a reason built with engine.JoinBlockedCauses and
	// engine.BlockedCauseWithSteps, which sanitize every part they are
	// given, so its separators are the causes and steps it was built with.
	encoded      bool
	unrecognized *unrecognizedPlannerVocabulary
}

// stepModeReason is a step's reason as its TableChange carries it. A reason
// composed as prose quotes planner-sourced identifiers, so its reserved
// separators are neutralized and it stays the one cause it was written as;
// an encoded one already had each part sanitized and keeps its causes and
// steps.
func stepModeReason(reason string, encoded bool) string {
	if encoded {
		return reason
	}
	return engine.SanitizeBlockedCause(reason)
}

// unrecognizedPlannerVocabulary names a planner value outside the set this
// build renders in its own words: kind says which vocabulary grew (the plan
// contract, a disposition, a create shape cause, or a guidance code) and value
// is the entry the planner returned. The operator sees a blocked placeholder
// either way; this record exists so the server log names the value and the
// schema file behind it.
type unrecognizedPlannerVocabulary struct {
	kind  string
	value string
}

// isGreenfieldCreateSet reports whether the report describes a table that
// does not exist yet and whose every statement is executable, so the table
// and its indexes can ship as one apply unit. A report carrying any verdict
// or destructive step keeps its per-statement rendering so each verdict
// stays visible to the reviewer.
func isGreenfieldCreateSet(report pgplan.Report, verdicts []stepVerdict) bool {
	if !isGreenfieldTable(report) {
		return false
	}
	if len(report.Statements) == 0 {
		return false
	}
	for i, statement := range report.Statements {
		if verdicts[i].mode != "" || statement.Destructive {
			return false
		}
	}
	return true
}

// isGreenfieldTable reports whether the planner proved the table absent.
func isGreenfieldTable(report pgplan.Report) bool {
	return report.TableExists != nil && !*report.TableExists
}

// greenfieldCreateSet renders a greenfield report as a single CREATE TABLE
// change whose DDL carries the table and its indexes in execution order, and
// derives the privilege tier the whole set needs. Every statement is
// re-classified against the planner's own table so a report that is not a
// create set fails closed here rather than at apply time.
func greenfieldCreateSet(report pgplan.Report, parser ddl.StatementParser) (engine.TableChange, preflight.Tier, error) {
	statements := make([]string, len(report.Statements))
	for i, statement := range report.Statements {
		// pg-sprite may render ExecSQL with CONCURRENTLY, which ExecuteCreate
		// refuses for a table born in the run; canonical SQL is deliberate
		// regardless of renderer behavior.
		statements[i] = statement.SQL
	}
	createSet, err := ddl.CreateSetStatements(parser, strings.Join(statements, ";\n"))
	if err != nil {
		return engine.TableChange{}, 0, fmt.Errorf("validate greenfield create set for table %q: %w", report.Table, err)
	}
	_, table, err := parser.Classify(createSet[0])
	if err != nil {
		return engine.TableChange{}, 0, fmt.Errorf("classify greenfield CREATE TABLE for table %q: %w", report.Table, err)
	}
	if table != report.Table {
		return engine.TableChange{}, 0, fmt.Errorf("greenfield create set targets table %q, expected planner table %q", table, report.Table)
	}
	tier, err := preflight.RequiredTier(createSet)
	if err != nil {
		return engine.TableChange{}, 0, fmt.Errorf("derive privilege tier for greenfield table %q: %w", report.Table, err)
	}
	if err := ensureGreenfieldCreateTier(report.Table, tier); err != nil {
		return engine.TableChange{}, 0, err
	}
	return engine.TableChange{
		Table:     report.Table,
		Operation: ddl.StatementCreateTable,
		DDL:       strings.Join(createSet, ";\n"),
	}, tier, nil
}

func ensureGreenfieldCreateTier(table string, tier preflight.Tier) error {
	if tier != preflight.TierCreateTable {
		return fmt.Errorf("greenfield table %q requires tier %s, expected %s", table, tier, preflight.TierCreateTable)
	}
	return nil
}

// blockMissingPrivileges verifies the connected role holds the access each
// step needs, at that step's own tier, so a missing grant surfaces
// on the plan the operator reviews — with the exact provisioning statement —
// instead of failing only after apply is requested. Tiers are checked
// per-step rather than aggregated so a refusal's remediation names only the
// access the blocked step actually needs: an index build's missing schema
// CREATE must not mislabel an in-place ALTER the role can already run. The
// apply path re-runs the same per-statement check before executing, so a
// grant revoked between plan and apply still fails closed there. A privilege
// refusal blocks the steps at its tier; a table-scoped refusal blocks every
// executable step; any other failure fails the plan — an executable plan
// must never be produced while the check's answer is unknown. When every step
// is already blocked, a refusal the operator answers by provisioning — a
// grant, a role, a schema — is appended as an independent cause; any other
// answer leaves the safe verdicts intact and is logged. Reasons come
// from classifyRefusal, so the same failure carries the same detail at plan
// and apply time; here it is prefixed with the statement it blocks. The
// returned slice is the input with verdicts marked.
//
// When the create tier was checked and passed, the role it read is returned
// too, so the table owner warning compares owners without reading the
// catalog again; it is nil otherwise.
func blockMissingPrivileges(ctx context.Context, pool *pgxpool.Pool, database string, report pgplan.Report, changes []engine.TableChange, tiers []preflight.Tier, tableOwner string) ([]engine.TableChange, *preflight.CreationRole, error) {
	var createRole *preflight.CreationRole
	checkTier := func(ctx context.Context, pool *pgxpool.Pool, report pgplan.Report, tier preflight.Tier, tableOwner string) error {
		if tier == preflight.TierCreateTable {
			// The off-ladder create tier is checked against the schema, not
			// the table: CheckPrivileges' ladder walks facts about an
			// existing table, and a greenfield target has none.
			role, err := preflight.CheckCreatePrivilegesAs(ctx, pool, report.Schema, tableOwner)
			if err == nil {
				createRole = &role
			}
			return err
		}
		_, err := preflight.CheckPrivileges(ctx, pool, report.Schema, report.Table, preflight.Requirement{Tier: tier})
		return err
	}
	changes, err := blockMissingPrivilegesWithCheck(ctx, pool, database, report, changes, tiers, tableOwner, checkTier)
	if err != nil {
		return nil, nil, err
	}
	return changes, createRole, nil
}

// privilegeTierCheck answers whether the connected role holds one tier's
// access for the report's target; the error is the preflight's own so
// classifyRefusal can render it.
type privilegeTierCheck func(ctx context.Context, pool *pgxpool.Pool, report pgplan.Report, tier preflight.Tier, tableOwner string) error

// blockMissingPrivilegesWithCheck is blockMissingPrivileges with the per-tier
// check injected, so the verdict rewriting can be exercised without a target.
func blockMissingPrivilegesWithCheck(ctx context.Context, pool *pgxpool.Pool, database string, report pgplan.Report, changes []engine.TableChange, tiers []preflight.Tier, tableOwner string, checkTier privilegeTierCheck) ([]engine.TableChange, error) {
	if len(changes) != len(tiers) {
		return nil, fmt.Errorf("verify privileges for table %q: %d planned changes carry %d privilege tiers", report.Table, len(changes), len(tiers))
	}
	fullyBlocked := !hasExecutableChanges(changes)
	// Checked before any verdict rewriting below: blocking dependent steps
	// must never launder a report that carries executable work but names no
	// target into a plan that skips the privilege check entirely.
	if report.Table == "" {
		if fullyBlocked {
			return changes, nil
		}
		return nil, fmt.Errorf("plan report carries executable steps but names no target table")
	}
	if isGreenfieldTable(report) {
		// A privilege probe against a table that provably does not exist can
		// only answer "table not found" — a dead end for the operator. Only
		// the CREATE TABLE step's off-ladder tier states facts an absent
		// target can satisfy; every other executable step depends on the
		// table's creation, so that dependency is its accurate reason.
		blockAbsentTableDependents(changes, tiers, report.Table)
		// Blocking the dependents can leave no executable step: a plan whose
		// CREATE TABLE the planner refused and whose index build was the
		// only executable work is now blocked throughout, and its create
		// step is probed below like any other fully blocked plan's, so the
		// schema grant is named beside the shape refusal here too.
		fullyBlocked = !hasExecutableChanges(changes)
	}
	// Executable steps are always checked. On a plan every gate has already
	// refused, the blocked steps' tiers are checked too, so a grant the
	// operator will also need is named in the same verdict rather than after
	// the planner refusal is fixed.
	greenfield := isGreenfieldTable(report)
	required := make(map[preflight.Tier]bool)
	for i, change := range changes {
		switch {
		case change.ExecutionMode == "":
			if tiers[i] == tierUnderived {
				return nil, fmt.Errorf("verify privileges for table %q: executable statement %q carries no privilege tier", report.Table, change.DDL)
			}
			required[tiers[i]] = true
		case fullyBlocked && change.ExecutionMode == engine.ExecutionModeBlocked && blockedTierIsProbeable(tiers[i], greenfield):
			required[tiers[i]] = true
		}
	}
	if len(required) == 0 {
		return changes, nil
	}
	for _, tier := range slices.Sorted(maps.Keys(required)) {
		err := checkTier(ctx, pool, report, tier, tableOwner)
		if err == nil {
			continue
		}
		r := classifyRefusal(err, report.Table)
		if fullyBlocked {
			// The plan is already safe as it stands, so the probe's answer
			// can only add to the verdicts, never replace them. A refusal
			// that names something to provision — a grant, a role, a
			// schema — is work the operator will have to do anyway, so it
			// is appended beside the earlier cause. Every other answer goes
			// to the log: a refusal about the table itself names nothing to
			// provision on a plan nothing will run, and an operational
			// failure is not a fact about the target at all.
			switch {
			case r != nil && r.provisionable:
				logFailedPrivilegeCheck(database, report, tier, err)
				appendBlockedCauseAtTier(changes, tiers, tier, r.detail)
			case r != nil:
				slog.Warn("PostgreSQL privilege check refused the table; existing blocked plan verdicts remain unchanged",
					"database", database,
					"namespace", report.Schema,
					"table", report.Table,
					"refusal", r.reason,
					"detail", r.detail)
			default:
				slog.Warn("PostgreSQL privilege check failed; existing blocked plan verdicts remain unchanged",
					"database", database,
					"namespace", report.Schema,
					"table", report.Table,
					"error", err)
			}
			continue
		}
		if r == nil {
			return nil, fmt.Errorf("check privileges for table %q: %w", report.Table, err)
		}
		var privilegeErr *preflight.PrivilegeError
		if errors.As(err, &privilegeErr) {
			// Missing access is a property of this tier alone: steps at the
			// other tiers keep their own verdicts, from their own checks.
			logFailedPrivilegeCheck(database, report, tier, err)
			blockChangesAtTier(changes, tiers, tier, r.detail)
			continue
		}
		// Any other refusal is a property of the table itself — vanished,
		// not an ordinary table, or to be created for an owner the target
		// has no role for — so it holds for every executable step.
		blockExecutableChanges(changes, r.detail)
		return changes, nil
	}
	return changes, nil
}

// blockedTierIsProbeable reports whether a blocked step's tier can be checked
// against the target on a plan every gate has already refused. A step whose
// shape has no tier has no access to probe. On a table the planner proved
// absent, only the CREATE TABLE tier states facts the target can answer:
// probing an absent table for any other tier can only say "table not found",
// which names nothing the operator can provision.
func blockedTierIsProbeable(tier preflight.Tier, greenfield bool) bool {
	if tier == tierUnderived {
		return false
	}
	return !greenfield || tier == preflight.TierCreateTable
}

// blockOversizedTable applies the native-safe table size ceiling to executable
// steps whose native cost scales with the existing table. The preflight
// measures the table and proves it exists and is an ordinary or partitioned
// table; which steps a size refusal blocks is decided in blockRewriteSteps,
// where concurrent index builds keep their verdict because their bound is a
// duration envelope, not the table size. A typed refusal is rendered as a
// blocked verdict; an operational failure fails planning rather than producing
// an executable plan while the table size is unknown. When an earlier gate has
// already blocked every step, an operational failure or a refusal unrelated to
// size leaves those safe verdicts intact and is logged for operator triage.
func blockOversizedTable(ctx context.Context, pool *pgxpool.Pool, database string, report pgplan.Report, changes []engine.TableChange, tableSizeLimit int64) ([]engine.TableChange, error) {
	return blockOversizedTableWithCheck(ctx, pool, database, report, changes, tableSizeLimit, preflight.CheckTable)
}

func blockOversizedTableWithCheck(ctx context.Context, pool *pgxpool.Pool, database string, report pgplan.Report, changes []engine.TableChange, tableSizeLimit int64, checkTable func(context.Context, *pgxpool.Pool, string, string, int64) (preflight.PreflightedTable, error)) ([]engine.TableChange, error) {
	// A table the plan leaves untouched has no step for a size verdict to
	// land on, so it is not charged a catalog round trip.
	if len(changes) == 0 {
		return changes, nil
	}
	// When an earlier gate has already blocked every step the plan is safe as
	// it stands; the size check then runs only so the operator sees both
	// causes at once, and nothing it finds may turn that safe plan into a
	// planning failure.
	fullyBlocked := !hasExecutableChanges(changes)
	if report.Table == "" {
		if fullyBlocked {
			return changes, nil
		}
		return nil, fmt.Errorf("plan report carries executable steps but names no target table")
	}
	if isGreenfieldTable(report) {
		return changes, nil
	}
	proof, err := checkTable(ctx, pool, report.Schema, report.Table, tableSizeLimit)
	if err == nil {
		// The size the ceiling measured is also the plan's display estimate.
		attachTableSize(changes, report.Table, sizeFromPreflight(database, report.Schema, proof))
		return changes, nil
	}
	r := classifyRefusal(err, report.Table)
	if r == nil {
		if fullyBlocked {
			slog.Warn("PostgreSQL table size check failed; existing blocked plan verdicts remain unchanged",
				"database", database,
				"namespace", report.Schema,
				"table", report.Table,
				"error", err)
			return changes, nil
		}
		return nil, fmt.Errorf("check size for table %q: %w", report.Table, err)
	}
	// The table name is a database-sourced identifier. Quoting escapes control
	// characters but not whitespace runs, so the composed reason is collapsed
	// to one line as a whole; the Markdown surfaces that render it escape
	// their own delimiters at the rendering boundary, so the name reaches the
	// operator as the relation it is. The blocked-cause separator is the one
	// delimiter decoded before rendering, so it is neutralized here.
	reason := engine.SanitizeBlockedCause(singleLine(fmt.Sprintf("statement for table %s: %s", quoteName(report.Table), r.detail)))
	var sizeErr *preflight.SizeError
	if errors.As(err, &sizeErr) {
		if err := blockRewriteSteps(changes, reason, partitionedIndexBuildSteps(report), catalogOnlySteps(report), fullCopySteps(report)); err != nil {
			if fullyBlocked {
				slog.Warn("PostgreSQL table size check could not classify a blocked step; existing blocked plan verdicts remain unchanged",
					"database", database,
					"namespace", report.Schema,
					"table", report.Table,
					"error", err)
				return changes, nil
			}
			return nil, err
		}
		// The refused table is blocked, and its plan still shows the size
		// the ceiling measured.
		attachTableSize(changes, report.Table, sizeFromSizeRefusal(database, report.Schema, report.Table, sizeErr))
		return changes, nil
	}
	if fullyBlocked {
		// A refusal about the table itself, not its size, has no executable
		// step left to land on; the verdicts already carry a cause the
		// operator can act on, so the answer goes to the log instead of
		// being lost.
		slog.Warn("PostgreSQL table size check refused the table; existing blocked plan verdicts remain unchanged",
			"database", database,
			"namespace", report.Schema,
			"table", report.Table,
			"refusal", r.reason,
			"detail", r.detail)
		return changes, nil
	}
	blockExecutableChanges(changes, reason)
	return changes, nil
}

// blockRewriteSteps marks every step whose native cost scales with the existing
// table blocked with the reason. Two index builds keep their verdict, because
// each is bounded by the concurrent index duration envelope rather than the
// table size ceiling: a concurrent index build, and a step the planner routed
// to the partitioned index build, named by partitionedBuilds, which builds one
// partition at a time under that envelope per partition. A concurrent index
// drop keeps its verdict because it reads no rows and rewrites nothing: it
// waits out the table's open transactions and removes the index's files. A
// step pg-sprite proved changes only the catalog, named by catalogOnly, keeps
// its verdict too: it reads and writes no rows, so its cost does not grow
// with the table. A reviewed VALIDATE CONSTRAINT, one carrying the planner's
// record of the constraint it validates, keeps its verdict as well: its scan
// grows with the table but holds SHARE UPDATE EXCLUSIVE, so reads and writes
// continue through it, and it is bounded by the validation duration instead
// of the size ceiling. An earlier blocked verdict retains its reason and gains
// the independent size cause so the operator can resolve both without another
// planning round trip. A step that needs a full copy of the table, named by
// fullCopy, does not: SchemaBot does not run it at any size, so raising the
// limit would not unblock it.
// parser.Classify in tableChanges parsed every rendered statement, including
// blocked steps, with the same single-statement requirements used here. A
// statement that now fails to classify is therefore an invariant violation.
// Every step is classified before any verdict is written, so a caller that
// keeps the plan on that error keeps it exactly as it was rather than with
// the size cause on some steps and not others.
func blockRewriteSteps(changes []engine.TableChange, reason string, partitionedBuilds, catalogOnly, fullCopy map[string]bool) error {
	durationBounded := make([]bool, len(changes))
	indexDrop := make([]bool, len(changes))
	for i := range changes {
		if changes[i].ExecutionMode != "" && changes[i].ExecutionMode != engine.ExecutionModeBlocked {
			continue
		}
		concurrentIndex, err := concurrentIndexStatement(changes[i].DDL)
		if err != nil {
			return fmt.Errorf("classify planned statement for table %q: %w", changes[i].Table, err)
		}
		reviewedValidation, err := reviewedValidationStep(changes[i])
		if err != nil {
			return fmt.Errorf("classify planned statement for table %q: %w", changes[i].Table, err)
		}
		durationBounded[i] = concurrentIndex || partitionedBuilds[changes[i].DDL] || reviewedValidation
		if indexDrop[i], err = singleIndexDropStatement(changes[i].DDL); err != nil {
			return fmt.Errorf("classify planned statement for table %q: %w", changes[i].Table, err)
		}
	}
	for i := range changes {
		if changes[i].ExecutionMode != "" && changes[i].ExecutionMode != engine.ExecutionModeBlocked {
			continue
		}
		if durationBounded[i] {
			continue
		}
		if indexDrop[i] {
			continue
		}
		if catalogOnly[changes[i].DDL] {
			continue
		}
		if fullCopyKeepsItsVerdict(changes[i], fullCopy) {
			continue
		}
		if changes[i].ExecutionMode == engine.ExecutionModeBlocked {
			causes := engine.BlockedCauses(changes[i].ModeReason)
			if !slices.Contains(causes, reason) {
				changes[i].ModeReason = engine.JoinBlockedCauses(append(causes, reason))
			}
			continue
		}
		changes[i].ExecutionMode = engine.ExecutionModeBlocked
		changes[i].ModeReason = reason
	}
	return nil
}

// renderedSteps returns the statements a planned step shows: what the planner
// executes, else the drop and re-add it shows in place of a SET EXPRESSION the
// server cannot run, else the statement itself. A step that shows a drop and
// re-add is blocked whatever its disposition (executionVerdict).
func renderedSteps(statement pgplan.Statement) []string {
	switch {
	case len(statement.ExecSQL) > 0:
		return statement.ExecSQL
	case statement.DropAndAdd != "":
		return []string{statement.DropAndAdd}
	default:
		return []string{statement.SQL}
	}
}

// fullCopyKeepsItsVerdict reports whether a step is one the planner routed to
// a full copy and already carries a blocked verdict, which is the only case
// the size cause skips. A full-copy step that reaches the size check without
// one takes the size verdict like any other step, so the exemption never
// leaves a step on an oversized table runnable.
func fullCopyKeepsItsVerdict(change engine.TableChange, fullCopy map[string]bool) bool {
	return fullCopy[change.DDL] && change.ExecutionMode == engine.ExecutionModeBlocked
}

// fullCopySteps returns the planned steps of every statement the planner
// routed to its copy-and-swap backend, keyed by the DDL tableChanges renders
// for them. SchemaBot blocks each of them as needing a full copy of the table.
func fullCopySteps(report pgplan.Report) map[string]bool {
	steps := make(map[string]bool)
	for _, statement := range report.Statements {
		if statement.Backend != router.BackendCopyAndSwap {
			continue
		}
		rendered := renderedSteps(statement)
		for _, sql := range rendered {
			steps[sql] = true
		}
	}
	return steps
}

// partitionedIndexBuildSteps returns the planned steps the planner routed to
// the partitioned index build, keyed by the DDL tableChanges renders for them.
func partitionedIndexBuildSteps(report pgplan.Report) map[string]bool {
	steps := make(map[string]bool)
	for _, statement := range report.Statements {
		if statement.Execution != planner.ExecutionPartitionedIndexBuild {
			continue
		}
		for _, sql := range statement.ExecSQL {
			steps[sql] = true
		}
	}
	return steps
}

// catalogOnlySteps returns the planned steps of every statement pg-sprite
// proved changes only the catalog, keyed by the DDL tableChanges renders for
// them. A statement is proven only when every operation in it is
// (planner.ProvenCatalogOnly); one unproven operation leaves all of its steps
// under the size ceiling. A statement pg-sprite runs as a safer sequence adds
// the steps its decisions list as catalog-only, such as the NOT VALID step of
// an added constraint, while the step that validates every row stays under
// the ceiling.
//
// The whole-statement proof is about the statement as written. A statement
// pg-sprite substitutes with a sequence runs other steps, such as a SET NOT
// NULL that adds its own helper and validates it against every row, so only
// the steps its decisions list are catalog-only, even when the statement as
// written would be.
func catalogOnlySteps(report pgplan.Report) map[string]bool {
	steps := make(map[string]bool)
	for _, statement := range report.Statements {
		if planner.ProvenCatalogOnly(statement.Decisions) && !runsAsSequence(statement) {
			for _, sql := range statement.ExecSQL {
				steps[sql] = true
			}
			continue
		}
		for _, decision := range statement.Decisions {
			for _, sql := range decision.CatalogOnlySteps {
				steps[sql] = true
			}
		}
	}
	return steps
}

// runsAsSequence reports whether pg-sprite runs statement as a safer sequence
// instead of as written: one of its decisions carries steps other than the
// statement itself.
func runsAsSequence(statement pgplan.Statement) bool {
	for _, decision := range statement.Decisions {
		if len(decision.SaferSQL) > 0 && !slices.Equal(decision.SaferSQL, []string{statement.SQL}) {
			return true
		}
	}
	return false
}

// concurrentIndexStatement reports whether sql is a single CREATE INDEX
// CONCURRENTLY statement — the one shape SchemaBot's PostgreSQL support runs
// under the concurrent index duration envelope instead of the table size
// ceiling. Every other concurrent form the parser recognizes, including a
// concurrent partition detach, stays inside the ceiling. The plan and apply
// paths share this classification so the two can never disagree about which
// bound a statement is admitted under.
func concurrentIndexStatement(sql string) (bool, error) {
	statement, err := pgstatement.ParseOne(sql)
	if err != nil {
		return false, fmt.Errorf("parse PostgreSQL statement: %w", err)
	}
	return statement.Kind() == pgstatement.KindCreateIndex && statement.Concurrent(), nil
}

// singleIndexDropStatement reports whether sql is a DROP INDEX of one index,
// the shape the apply runs through pg-sprite's index drops: concurrently, or,
// for a changed partitioned index, the plain drop once its replacement is
// built. Neither scans rows, so the table size ceiling bounds neither, and
// a plain drop the plan refused keeps its own verdict.
func singleIndexDropStatement(sql string) (bool, error) {
	statement, err := pgstatement.ParseOne(sql)
	if err != nil {
		return false, fmt.Errorf("parse PostgreSQL statement: %w", err)
	}
	return statement.Kind() == pgstatement.KindDropIndex && statement.IndexTarget() == pgstatement.IndexTargetSingleRelation, nil
}

// undeclaredTableKeep says whether the plan drops a live table that no schema
// file declares, or why it leaves the table in place.
type undeclaredTableKeep int

const (
	// undeclaredTableDropped is a table the plan drops.
	undeclaredTableDropped undeclaredTableKeep = iota
	// undeclaredTableWithheld is a table an ignore_tables entry withholds.
	undeclaredTableWithheld
	// undeclaredTableArchived is an archive table, a retired copy kept
	// outside declarative schema files.
	undeclaredTableArchived
)

// undeclaredTableKept says whether the plan drops name, a live table of a
// planned namespace that no schema file declares. The drop planner and a
// refusal that sends an operator to that drop both ask it, so the two never
// disagree about which tables the plan drops. The config's own entry is
// reported ahead of the naming convention: an operator who wrote the table
// down deserves to read their own reason back, not an incidental one the
// table also happens to match.
func undeclaredTableKept(name string, ignored engine.IgnoredTables) undeclaredTableKeep {
	if ignored.Withholds(name) {
		return undeclaredTableWithheld
	}
	if utils.IsArchiveTable(name) {
		return undeclaredTableArchived
	}
	return undeclaredTableDropped
}

// tableDropBlockers reads the reasons the plan cannot drop a live table that no
// schema file declares: the target already refuses the drop, or a foreign key a
// schema file declares references the table after the plan, whether the key is
// live, replaced in the plan, or new, so PostgreSQL would refuse the drop once
// the plan's other changes ran. referrers are the declared tables whose files
// hold that key. A refusal that sends an operator to the table's drop asks it
// too, so the refusal never promises a drop the plan blocks.
func tableDropBlockers(ctx context.Context, pool *pgxpool.Pool, namespace, table string, referrers []string) ([]string, error) {
	reasons, err := tableDropRefusals(ctx, pool, namespace, table)
	if err != nil {
		return nil, err
	}
	if len(referrers) > 0 {
		reasons = append(reasons, declaredReferenceDropReason(referrers))
	}
	return reasons, nil
}

// declaredReferrersOf names, per table, the declared tables whose schema file
// in files has a foreign key referencing it.
func declaredReferrersOf(files map[string]pgstatement.DesiredFile) map[string][]string {
	referrers := map[string][]string{}
	for _, filename := range sortedKeys(files) {
		file := files[filename]
		if rowSecurity, ok := file.RowSecurity(); ok {
			for _, referenced := range rowSecurity.TableDefinition().ReferencedTables() {
				referrers[referenced] = append(referrers[referenced], rowSecurity.Table())
			}
		} else if desired, ok := file.Schema(); ok {
			for _, referenced := range desired.ReferencedTables() {
				referrers[referenced] = append(referrers[referenced], desired.Table())
			}
		}
	}
	return referrers
}

// undeclaredTableDrops surfaces every live table in the namespace that no
// schema file declares, whether its file was deleted or it was never declared
// at all. Desired state is declarative: an undeclared table converges only by
// being dropped, so the plan shows that drop rather than stay silent while the
// table lingers on the target. Each drop is destructive, so the apply runs it
// only with the operator's unsafe acknowledgment, as it does a MySQL table
// drop. The plan records the table's definition with the drop, and the apply
// drops the table only while it still has that definition.
//
// Drops come in the order the apply must run them: a table that another
// dropped table's foreign key references comes after that table. A drop the
// plan cannot make safely is blocked with the reason, after the executable
// ones; planTableDrops says which those are.
//
// Archive tables (<name>_archive_YYYY[_MM[_DD]]) are the one naming
// convention exempt from the drop, as they are in the MySQL engine's view of
// its live schema: an archive is a retired copy kept outside declarative
// schema files. The naming convention is the per-table exemption;
// ignore_namespaces is the per-namespace one. Each exempt table is logged
// and returned on the plan so the PR comment discloses what the plan skipped.
func undeclaredTableDrops(ctx context.Context, pool *pgxpool.Pool, database, namespace string, names []string, declared map[string]bool, declaredReferrers map[string][]string, droppedConstraints map[string]map[string]bool, ignored engine.IgnoredTables, parser ddl.StatementParser) ([]engine.TableChange, []string, []string, error) {
	models := map[string]schemadiff.Model{}
	refused := map[string][]string{}
	var exempt []string
	var withheld []string
	for _, name := range names {
		if declared[name] {
			continue
		}
		switch undeclaredTableKept(name, ignored) {
		case undeclaredTableWithheld:
			slog.Info("live table withheld from the plan by ignore_tables",
				"database", database,
				"namespace", namespace,
				"table", name)
			withheld = append(withheld, name)
			continue
		case undeclaredTableArchived:
			slog.Info("PostgreSQL archive table has no schema file and is left in place rather than dropped",
				"database", database,
				"namespace", namespace,
				"table", name)
			exempt = append(exempt, name)
			continue
		}
		m, err := schemadiff.Introspect(ctx, pool, namespace, name)
		if errors.Is(err, schemadiff.ErrTableNotFound) {
			slog.Info("undeclared PostgreSQL table left the catalog while the plan was reading it; there is nothing to drop",
				"database", database,
				"namespace", namespace,
				"table", name)
			continue
		}
		if err != nil {
			return nil, nil, nil, fmt.Errorf("read undeclared table %q: %w", name, err)
		}
		m.IncomingForeignKeys = withoutPlannedDrops(namespace, m.IncomingForeignKeys, droppedConstraints)
		models[name] = m
		if refused[name], err = tableDropBlockers(ctx, pool, namespace, name, declaredReferrers[name]); err != nil {
			return nil, nil, nil, err
		}
	}
	plan := planTableDrops(namespace, models, refused)
	drops := make([]engine.TableChange, 0, len(models))
	for _, name := range plan.order {
		change, err := undeclaredTableDrop(namespace, name, parser)
		if err != nil {
			return nil, nil, nil, err
		}
		change.Metadata = map[string]string{reviewedTableDropMetadataKey: plan.definitions[name]}
		drops = append(drops, change)
	}
	for _, name := range sortedKeys(plan.blocked) {
		slog.Info("undeclared PostgreSQL table drop is blocked",
			"database", database,
			"namespace", namespace,
			"table", name,
			"reasons", plan.blocked[name])
		change, err := undeclaredTableDrop(namespace, name, parser)
		if err != nil {
			return nil, nil, nil, err
		}
		change.ExecutionMode = engine.ExecutionModeBlocked
		causes := make([]string, len(plan.blocked[name]))
		for i, cause := range plan.blocked[name] {
			causes[i] = sanitizeReasonText(cause)
		}
		change.ModeReason = engine.JoinBlockedCauses(causes)
		drops = append(drops, change)
	}
	return drops, exempt, withheld, nil
}

// undeclaredTableDrop is the unsafe DROP TABLE the plan shows for an
// undeclared table.
func undeclaredTableDrop(namespace, table string, parser ddl.StatementParser) (engine.TableChange, error) {
	sql := parser.Canonicalize("DROP TABLE " + pgx.Identifier{namespace, table}.Sanitize())
	operation, _, err := parser.Classify(sql)
	if err != nil {
		return engine.TableChange{}, fmt.Errorf("classify drop for undeclared table %q: %w", table, err)
	}
	return engine.TableChange{
		Table:        table,
		Operation:    operation,
		DDL:          sql,
		IsUnsafe:     true,
		UnsafeReason: tableDropReason(table, false),
	}, nil
}

// tableDropReason says why dropping table is unsafe. A quarantined drop
// keeps the rows for its retention, and a plain one deletes them.
func tableDropReason(table string, quarantined bool) string {
	if quarantined {
		return sanitizeReasonText(fmt.Sprintf("statement drops table %s: the application loses the table at once, and its rows are kept in quarantine, where they can be restored until its retention ends", quoteName(table)))
	}
	return sanitizeReasonText(fmt.Sprintf("statement drops table %s: every row in it is deleted, and reverting the schema file creates the table again empty", quoteName(table)))
}

func hasExecutableChanges(changes []engine.TableChange) bool {
	return slices.ContainsFunc(changes, func(change engine.TableChange) bool {
		return change.ExecutionMode == ""
	})
}

// blockAbsentTableDependents marks every still-executable step blocked,
// except the CREATE TABLE tier's own step: a privilege probe against a table
// that provably does not exist can only answer "table not found" — a dead end
// for the operator — so each dependent step's accurate reason is its
// dependency on the table's creation. The reason stays neutral about the
// create step's own fate, which the privilege loop has not yet decided.
// Steps already carrying a verdict keep it.
func blockAbsentTableDependents(changes []engine.TableChange, tiers []preflight.Tier, table string) {
	for i := range changes {
		if changes[i].ExecutionMode == "" && tiers[i] != preflight.TierCreateTable {
			changes[i].ExecutionMode = engine.ExecutionModeBlocked
			changes[i].ModeReason = sanitizeReasonText(fmt.Sprintf(
				"table %s does not exist on the target. This statement depends on the statement that creates it, so see that statement's verdict", quoteName(table)))
		}
	}
}

// unlabelBlockedChanges clears CatalogOnly on every change a gate blocked.
// The privilege, size and missing-table gates run after tableChanges set the
// field, so a step proven catalog-only can still end up blocked. A blocked
// change runs nowhere, so the plan never reports it catalog-only.
func unlabelBlockedChanges(schemaChanges []engine.SchemaChange) {
	for i := range schemaChanges {
		changes := schemaChanges[i].TableChanges
		for j := range changes {
			if changes[j].ExecutionMode == engine.ExecutionModeBlocked {
				changes[j].CatalogOnly = false
			}
		}
	}
}

// blockExecutableChanges marks every still-executable change blocked with the
// given reason, leaving changes that already carry a verdict untouched.
func blockExecutableChanges(changes []engine.TableChange, reason string) {
	for i := range changes {
		if changes[i].ExecutionMode == "" {
			changes[i].ExecutionMode = engine.ExecutionModeBlocked
			changes[i].ModeReason = reason
		}
	}
}

// logFailedPrivilegeCheck records what a refusal that names something to
// provision found missing. The refusal shows the grant to run, not the
// catalog check behind it, so when an operator runs the grant and the next
// plan refuses again, this line names the check that still failed.
func logFailedPrivilegeCheck(database string, report pgplan.Report, tier preflight.Tier, err error) {
	attrs := []any{"database", database, "namespace", report.Schema, "table", report.Table, "tier", tier}
	if privilegeErr, ok := errors.AsType[*preflight.PrivilegeError](err); ok {
		slog.Info("PostgreSQL plan blocked: the engine role lacks access the plan needs", append(attrs, "check", privilegeErr.Check)...)
		return
	}
	slog.Info("PostgreSQL plan blocked: the target lacks something the plan needs", append(attrs, "error", err)...)
}

// blockChangesAtTier marks every still-executable change whose step requires
// the given tier blocked with the reason, leaving every other change — steps
// at other tiers and steps already carrying a verdict — untouched.
func blockChangesAtTier(changes []engine.TableChange, tiers []preflight.Tier, tier preflight.Tier, reason string) {
	for i := range changes {
		if changes[i].ExecutionMode == "" && tiers[i] == tier {
			changes[i].ExecutionMode = engine.ExecutionModeBlocked
			changes[i].ModeReason = reason
		}
	}
}

// appendBlockedCauseAtTier adds an independent cause to every blocked step
// whose statement requires the given tier, leaving steps at other tiers and
// steps that already carry this cause untouched. The step's existing verdict
// stays first: it is the refusal the operator saw before this gate ran.
func appendBlockedCauseAtTier(changes []engine.TableChange, tiers []preflight.Tier, tier preflight.Tier, reason string) {
	for i := range changes {
		if changes[i].ExecutionMode == engine.ExecutionModeBlocked && tiers[i] == tier && !strings.Contains(changes[i].ModeReason, reason) {
			causes := append(engine.BlockedCauses(changes[i].ModeReason), engine.SanitizeBlockedCause(reason))
			changes[i].ModeReason = engine.JoinBlockedCauses(causes)
		}
	}
}

// sanitizeReasonText makes text that embeds database-sourced identifiers safe
// for the single-line Markdown surfaces that render a blocked reason: control
// and format characters (including bidi overrides usable for visual spoofing)
// are stripped, whitespace runs — including newlines — collapse to one space,
// and the table cell separator is neutralized so a crafted identifier cannot
// break comment layout. The blocked-cause separator is neutralized for the
// same reason: an identifier carrying it would otherwise decode as causes the
// engine never issued.
func sanitizeReasonText(s string) string {
	return engine.SanitizeBlockedCause(strings.ReplaceAll(singleLine(s), "|", "/"))
}

// maxStatementMetadataLen bounds the statement text carried in progress
// metadata. The value is stored and rendered alongside other clamped
// operator-facing summaries, and a statement is unbounded input — a create
// set's index definition can run to any length — so it is cut on a rune
// boundary with an ellipsis rather than trusted to fit.
const maxStatementMetadataLen = 255

// sanitizeStatementText prepares the SQL the executor is running for
// progress metadata. Unlike a reason, which is prose SchemaBot composes, a
// statement is quoted back to the operator as the SQL it is: control and
// format characters are stripped and whitespace collapses to one line, but
// the text is otherwise left as written, so `||` stays concatenation and
// `1 | 2` stays a bitwise or. A surface that embeds the value in Markdown
// backslash-escapes the delimiters it cares about at render time, the way
// the comment templates already do for engine-influenced inline text; the
// metadata carries the statement, not one surface's escaping of it.
func sanitizeStatementText(s string) string {
	s = singleLine(s)
	runes := []rune(s)
	if len(runes) > maxStatementMetadataLen {
		return string(runes[:maxStatementMetadataLen-1]) + "…"
	}
	return s
}

// singleLine strips control and format characters and collapses every
// whitespace run — newlines included — to one space, so the result cannot
// span lines or carry a bidi override.
func singleLine(s string) string {
	s = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) || unicode.Is(unicode.Cf, r) {
			return ' '
		}
		return r
	}, s)
	return strings.Join(strings.Fields(s), " ")
}

// executionVerdict maps one planned statement to the verdict the operator
// reviews. A planner value outside the vocabulary this mapping knows — a plan
// contract, a disposition, a create shape cause, a refusal reason, or a
// guidance code the planner added after the mapping was written — still renders a blocked placeholder,
// and is reported on the verdict so the caller can log it with the
// identifiers this function does not have.
func executionVerdict(formatVersion int, serverVersion string, statement pgplan.Statement, schema, table string, policies *declaredPolicies) stepVerdict {
	if formatVersion != pgplan.FormatVersion {
		return stepVerdict{
			mode:         engine.ExecutionModeBlocked,
			reason:       fmt.Sprintf("statement for table %s has an unrecognized plan contract"+refusalFixUpgrade, quoteName(table)),
			unrecognized: &unrecognizedPlannerVocabulary{kind: "plan_contract", value: strconv.Itoa(formatVersion)},
		}
	}
	if replacedPartitionedIndexDrop(statement) {
		return stepVerdict{}
	}
	if verdict, ok := executionContractVerdict(statement.Execution, table); !ok {
		return verdict
	}
	if statement.Execution == planner.ExecutionPartitionedIndexBuild {
		if verdict, ok := partitionedIndexShapeVerdict(statement.ExecSQL, table); !ok {
			return verdict
		}
	}
	if statement.DropAndAdd != "" {
		// The drop and re-add is shown for the operator to run by hand. It
		// drops the column and its data, so it is never applied here, even
		// if the planner routes the step to run.
		return stepVerdict{mode: engine.ExecutionModeBlocked, reason: generatedExpressionRefusalReason(table, serverVersion, true)}
	}
	if statement.Disposition == router.DispositionExecute && statement.Route == planner.RouteNative &&
		statement.Backend == router.BackendNative && len(statement.ExecSQL) > 0 {
		return stepVerdict{}
	}

	// Planner explanations are deliberately not copied to operator-facing
	// text, and neither is the planner's own vocabulary: each known
	// disposition maps to a sentence in SchemaBot's words, since the operator
	// reading it has never heard of the planning library.
	blocked := func(reason string) stepVerdict {
		return stepVerdict{mode: engine.ExecutionModeBlocked, reason: reason}
	}
	switch statement.Disposition {
	case router.DispositionUnavailable:
		if statement.Backend == router.BackendCopyAndSwap {
			return blocked(copyAndSwapRefusalReason(schema, table, statement))
		}
		return blocked(fmt.Sprintf("statement for table %s requires an execution path SchemaBot's PostgreSQL support does not provide yet"+refusalFixNoPath, quoteName(table)))
	case router.DispositionRewriteRequired:
		if reason, ok := rewriteRequiredReason(statement.Guidance, table); ok {
			return blocked(reason)
		}
		rewrite := blocked(fmt.Sprintf("statement for table %s must be rewritten into a form the engine can execute natively, then re-planned", quoteName(table)))
		// An absent guidance code leaves the generic sentence as the right
		// one; only a code the mapping has no sentence for is vocabulary
		// that moved.
		if statement.Guidance != "" {
			rewrite.unrecognized = &unrecognizedPlannerVocabulary{kind: "guidance", value: string(statement.Guidance)}
		}
		return rewrite
	case router.DispositionRefuse:
		if reason, ok := createShapeRefusalReason(statement.Cause, table, statement.Publications); ok {
			return blocked(reason)
		}
		if statement.Cause == "" && refusedForeignKeyDrop(statement) {
			reason, unknown := foreignKeyDropRefusalReason(statement, table)
			refusal := blocked(reason)
			refusal.unrecognized = unknown
			return refusal
		}
		if statement.Kind == schemadiff.ChangeSetGeneratedExpression {
			return blocked(generatedExpressionRefusalReason(table, serverVersion, false))
		}
		reason, unknown, ok := operationRefusalReason(statement.Decisions, table, policies)
		if ok {
			refusal := blocked(reason)
			refusal.encoded = true
			return refusal
		}
		refused := blocked(fmt.Sprintf("statement for table %s is refused: it cannot be executed safely as written. The SchemaBot server log says why", quoteName(table)))
		// An absent cause is a refusal from outside the create path and an
		// absent refused decision leaves nothing to name, so the generic
		// sentence is the right one; only a cause, a refusal reason, or a
		// dependent fix the mapping has no sentence for is vocabulary that
		// moved.
		switch {
		case statement.Cause != "":
			refused.unrecognized = &unrecognizedPlannerVocabulary{kind: "create_shape_cause", value: string(statement.Cause)}
		case unknown != nil:
			refused.unrecognized = unknown
		}
		return refused
	case router.DispositionExecute:
		// The planning library carries this change through its shadow-table
		// engine, but SchemaBot does not drive that engine yet, so the
		// statement is blocked in SchemaBot's words rather than reported as
		// vocabulary that moved.
		if statement.Backend == router.BackendCopyAndSwap {
			return blocked(copyAndSwapRefusalReason(schema, table, statement))
		}
		// Execute on anything but the native route with native steps is a
		// route or backend this build does not run, or a plan with nothing
		// to run; the disposition itself is known, so the shape is what the
		// triager needs to see.
		verdict := blocked(fmt.Sprintf("statement for table %s has an unrecognized planner verdict"+refusalFixUpgrade, quoteName(table)))
		verdict.unrecognized = &unrecognizedPlannerVocabulary{
			kind:  "execute_shape",
			value: fmt.Sprintf("route=%s backend=%s steps=%d", statement.Route, statement.Backend, len(statement.ExecSQL)),
		}
		return verdict
	default:
		verdict := blocked(fmt.Sprintf("statement for table %s has an unrecognized planner verdict"+refusalFixUpgrade, quoteName(table)))
		verdict.unrecognized = &unrecognizedPlannerVocabulary{kind: "disposition", value: string(statement.Disposition)}
		return verdict
	}
}

// executionContractVerdict checks the execution contract the planner attached
// to a statement's steps, which says how they must run. SchemaBot runs a
// statement's steps one at a time, each in its own transaction, and it runs a
// partitioned index build's one step through pg-sprite's partition-by-partition
// build, so either contract, or no steps at all, leaves the verdict to the
// disposition and reports ok. A blocking index drop runs only when the operator
// accepts a lock on the whole partition tree, which SchemaBot has no way to
// accept, so it is blocked with its remedy. A contract this build does not know
// is a blocked verdict reported as vocabulary that moved, so the caller logs
// it: running its steps one at a time may not be what the contract asks for.
func executionContractVerdict(execution planner.Execution, table string) (stepVerdict, bool) {
	switch execution {
	case "", planner.ExecutionAutocommit, planner.ExecutionPartitionedIndexBuild:
		return stepVerdict{}, true
	case planner.ExecutionBlockingIndexDrop:
		return stepVerdict{
			mode:   engine.ExecutionModeBlocked,
			reason: blockingIndexDropReason(table),
		}, false
	case planner.ExecutionPartitionedKeyBuild:
		return stepVerdict{
			mode:   engine.ExecutionModeBlocked,
			reason: partitionedKeyBuildReason(table),
		}, false
	case planner.ExecutionPartitionedForeignKeyBuild:
		return stepVerdict{
			mode:   engine.ExecutionModeBlocked,
			reason: partitionedForeignKeyBuildReason(table),
		}, false
	case planner.ExecutionOnlineAttach:
		return stepVerdict{
			mode:   engine.ExecutionModeBlocked,
			reason: onlineAttachReason(table),
		}, false
	case planner.ExecutionOnlineCreatePartition:
		return stepVerdict{
			mode:   engine.ExecutionModeBlocked,
			reason: onlineCreatePartitionReason(table),
		}, false
	case planner.ExecutionUnfinishedPartitionedIndexDrop:
		return stepVerdict{
			mode:   engine.ExecutionModeBlocked,
			reason: unfinishedPartitionedIndexDropReason(table),
		}, false
	case planner.ExecutionPartitionedRetype:
		return stepVerdict{
			mode:   engine.ExecutionModeBlocked,
			reason: partitionedRetypeReason(table),
		}, false
	default:
		return stepVerdict{
			mode:         engine.ExecutionModeBlocked,
			reason:       fmt.Sprintf("statement for table %s has an unrecognized planner verdict"+refusalFixUpgrade, quoteName(table)),
			unrecognized: &unrecognizedPlannerVocabulary{kind: "execution", value: string(execution)},
		}, false
	}
}

// replacedPartitionedIndexDrop reports the drop of a partitioned table's
// index that a changed definition replaces. The plan builds the replacement
// first, so the old index keeps enforcing the table until the new one does,
// and the drop is the one plain DROP INDEX PostgreSQL has for that index: it
// changes only the catalog, under a lock on the table and every partition
// that the apply bounds like any brief lock. The apply runs it only while the
// replacement is still valid with the definition the plan built. A drop the
// file asks for on its own stays refused, since nothing replaces what it
// removes.
func replacedPartitionedIndexDrop(statement pgplan.Statement) bool {
	return statement.Execution == planner.ExecutionBlockingIndexDrop && statement.Replacement != nil &&
		statement.Drops != nil && statement.Drops.Kind == schemadiff.DroppedIndex && len(statement.ExecSQL) == 1
}

// blockingIndexDropReason is the sentence for dropping an index of a
// partitioned table. PostgreSQL cannot drop that index concurrently, so the
// drop blocks reads and writes on the table and every partition until it
// finishes.
func blockingIndexDropReason(table string) string {
	return fmt.Sprintf("statement for table %s drops an index of a partitioned table, which PostgreSQL cannot do without blocking reads and writes on the table and every partition until it finishes. Drop the index outside SchemaBot when that lock is acceptable, then plan again", quoteName(table))
}

// partitionedKeyBuildReason is the sentence for adding a primary key or
// unique constraint to a partitioned table. Only the engine's partition by
// partition build adds it online, and SchemaBot does not run that build, so
// the step is blocked rather than run as written, which would build every
// partition's index while reads and writes on the whole tree wait.
func partitionedKeyBuildReason(table string) string {
	return fmt.Sprintf("statement for table %s adds a primary key or unique constraint to a partitioned table, which SchemaBot cannot yet add without blocking reads and writes on the table and every partition while each partition's index builds. Add the key outside SchemaBot, then plan again", quoteName(table))
}

// partitionedRetypeReason is the sentence for changing a column's type on a
// partitioned table when a partitioned index reads the column. Only the
// engine's online retype, which builds a copy of each partition's index
// concurrently and then swaps the copies in under a brief lock, runs it while
// writes go on, and SchemaBot does not run that flow. Run as written, the
// ALTER would rebuild every partition's index while reads and writes on the
// whole tree wait.
func partitionedRetypeReason(table string) string {
	return fmt.Sprintf("statement for table %s changes the type of a column that a partitioned index reads, which SchemaBot cannot yet do without blocking reads and writes on the table and every partition while PostgreSQL rebuilds each partition's index. Change the column's type outside SchemaBot, then plan again", quoteName(table))
}

// onlineAttachReason is the sentence for attaching a partition. Only the
// engine's online attach, which proves the partition's bounds and builds its
// indexes before the catalog-only ATTACH, runs it while writes go on, and
// SchemaBot does not run that flow. Run as written, the ATTACH would scan the
// new table and build its indexes while reads and writes on it wait.
func onlineAttachReason(table string) string {
	return fmt.Sprintf("statement for table %s attaches a partition, which SchemaBot cannot yet do without blocking reads and writes on the new partition while PostgreSQL scans it and builds its indexes. Attach the partition outside SchemaBot, then plan again", quoteName(table))
}

// onlineCreatePartitionReason is the sentence for creating a partition of a
// live partitioned table. Run as written, the CREATE TABLE ... PARTITION OF
// blocks reads and writes on the parent; only pg-sprite's online create,
// which SchemaBot does not run, creates the table on its own and attaches it.
func onlineCreatePartitionReason(table string) string {
	return fmt.Sprintf("statement for table %s creates a partition of a live table, which SchemaBot cannot yet do without blocking reads and writes on the parent table. Create the partition outside SchemaBot, then plan again", quoteName(table))
}

// unfinishedPartitionedIndexDropReason is the sentence for dropping the
// invalid index a partitioned index build left behind when it did not finish.
// Only the engine's drop proves no build is still running on the table or any
// partition before it drops the index, and SchemaBot does not run that drop.
// Run as written, the DROP INDEX skips that proof and blocks reads and writes
// on the table and every partition until it finishes.
func unfinishedPartitionedIndexDropReason(table string) string {
	return fmt.Sprintf("statement for table %s drops the invalid index an unfinished index build left on a partitioned table, which SchemaBot cannot yet do without blocking reads and writes on the table and every partition. Drop the index outside SchemaBot, then plan again", quoteName(table))
}

// partitionedForeignKeyBuildReason is the sentence for adding a foreign key
// to a partitioned table on a server that cannot add it NOT VALID. Only the
// engine's partition by partition build adds it online, and SchemaBot does
// not run that build, so the step is blocked rather than run as written,
// which would validate every partition while writes to the whole tree wait.
func partitionedForeignKeyBuildReason(table string) string {
	return fmt.Sprintf("statement for table %s adds a foreign key to a partitioned table, which SchemaBot cannot yet add on this PostgreSQL version without blocking writes to the table and every partition while each partition is checked. Add the foreign key outside SchemaBot, then plan again", quoteName(table))
}

// partitionedIndexShapeVerdict runs the partitioned index build's own shape
// admission over the planned step, so a statement the build would refuse
// before touching the target, such as one naming a TABLESPACE, is blocked on
// the plan instead of failing at apply. The build takes exactly one statement;
// any other step count means the plan contract moved under this build.
func partitionedIndexShapeVerdict(execSQL []string, table string) (stepVerdict, bool) {
	if len(execSQL) != 1 {
		return stepVerdict{
			mode:         engine.ExecutionModeBlocked,
			reason:       fmt.Sprintf("statement for table %s has an unrecognized planner verdict"+refusalFixUpgrade, quoteName(table)),
			unrecognized: &unrecognizedPlannerVocabulary{kind: "partitioned_index_build_steps", value: strconv.Itoa(len(execSQL))},
		}, false
	}
	err := executor.AdmitPartitionedIndexShape(execSQL[0])
	if err == nil {
		return stepVerdict{}, true
	}
	if r := classifyRefusal(err, table); r != nil {
		return stepVerdict{mode: engine.ExecutionModeBlocked, reason: fmt.Sprintf("statement for table %s: %s", quoteName(table), r.detail)}, false
	}
	return stepVerdict{
		mode:   engine.ExecutionModeBlocked,
		reason: fmt.Sprintf("statement for table %s builds an index on a partitioned table in a shape SchemaBot's PostgreSQL support does not run"+refusalFixNoPath, quoteName(table)),
	}, false
}

// createShapeRefusalReason renders the create path's typed refusal cause in
// SchemaBot's words, naming the clause the author wrote and what to do about
// it. The mapping covers the planner's whole closed set of causes, so the
// completeness test over that set fails the day the planner grows a new one.
// Two entries are reachable only through a front door other than this
// engine's: pgstatement.ParseDesired refuses CONCURRENTLY and every statement
// kind other than CREATE TABLE and CREATE INDEX before a plan exists, so
// through planSchemas those shapes fail parsing rather than reaching a verdict.
func createShapeRefusalReason(cause executor.CreateShapeCause, table string, publications []string) (string, bool) {
	var reason string
	switch cause {
	case executor.CreateShapePartitionOf:
		reason = "declares PARTITION OF against a live parent, which SchemaBot's PostgreSQL create path does not support. Create the partition outside SchemaBot or re-model the table"
	case executor.CreateShapeInherits:
		reason = "declares INHERITS against a live parent, which SchemaBot's PostgreSQL create path does not support. Create the inheritance relationship outside SchemaBot or model a standalone table"
	case executor.CreateShapeLike:
		reason = "declares LIKE against a live source table, which SchemaBot's PostgreSQL create path does not support. Declare the new table's columns and constraints explicitly"
	case executor.CreateShapeOfType:
		reason = "declares OF against a live composite type, which SchemaBot's PostgreSQL create path does not support. Declare the new table's columns explicitly"
	case executor.CreateShapeIfNotExists:
		reason = "declares IF NOT EXISTS, which cannot verify that an existing relation has the requested shape. Remove the clause and make sure the relation name is available"
	case executor.CreateShapeConcurrently:
		reason = "declares CONCURRENTLY for an index on a new table, which SchemaBot's PostgreSQL create path does not support. Remove CONCURRENTLY so the index can be built before the table receives traffic"
	case executor.CreateShapeDuplicateName:
		reason = "declares the same relation name more than once. Give every table, index, constraint, and sequence a unique name"
	case executor.CreateShapeMultipleOperations:
		reason = "contains multiple create operations in one statement. Split them into separate CREATE TABLE or CREATE INDEX statements"
	case executor.CreateShapeUnsupportedKind:
		reason = "uses a statement kind SchemaBot's PostgreSQL create path does not support. Use CREATE TABLE or CREATE INDEX, or create the object outside SchemaBot"
	case executor.CreateShapePublishedWithoutKey:
		reason = fmt.Sprintf("declares no primary key, and %s its updates or deletes, so each published UPDATE or DELETE on it would fail. Add a primary key to its CREATE TABLE", publishersOf(publications))
	default:
		return "", false
	}
	return fmt.Sprintf("statement for table %s %s", quoteName(table), reason), true
}

// publishersOf names the publications that would publish a new table, as
// the subject of a sentence about it. A plan from an engine that does not
// name them still gets a true sentence.
func publishersOf(publications []string) string {
	if len(publications) == 0 {
		return "a publication on the target would publish"
	}
	quoted := make([]string, len(publications))
	for i, name := range publications {
		quoted[i] = quoteName(name)
	}
	return planner.DependentsPhrase("publication", "publications", quoted) + " would publish"
}

// rebuildWithoutIntegerKeyReason is the sentence for a change that needs a
// table rebuild on a table without an integer primary key.
const rebuildWithoutIntegerKeyReason = "has to rebuild the table, which needs an integer primary key the table does not have. SchemaBot's PostgreSQL support does not run table rebuilds yet, so make the change outside SchemaBot"

// rewriteRequiredReason renders the planner's typed guidance for a statement
// that must not run as written, in SchemaBot's words, naming what the
// operator does instead. The mapping covers the planner's whole closed set of
// guidance codes, so the completeness test over that set fails the day the
// planner grows a new one.
//
// The wording is SchemaBot's own rather than suggest.ManualPath, because it
// says where each step happens (the schema file, outside SchemaBot, a
// re-plan). It keeps every qualifier ManualPath carries: a remedy that drops
// one has the operator build a different constraint, or take the lock the
// remedy exists to avoid. For the same reason, a NOT VALID constraint is
// committed before it is validated: validating it in the same transaction
// keeps the table locked for the whole scan.
func rewriteRequiredReason(guidance suggest.Guidance, table string) (string, bool) {
	var reason string
	switch guidance {
	case suggest.GuidanceSplitStatement:
		reason = "combines several changes that each need their own safer form. Make one of the changes in the schema file and apply it, then make the next"
	case suggest.GuidanceAddColumnThenConstraint:
		reason = "adds a column together with a constraint, which builds or checks the constraint while the table is locked. Add the column without the constraint and apply it. Then add the constraint with a name as its own change"
	case suggest.GuidancePrevalidatedCheck:
		reason = "attaches a partition, which scans it while the parent table is locked. Outside SchemaBot, add a `CHECK` constraint to the partition that matches its bound as `NOT VALID` and commit it. Then validate it in its own transaction and plan again. Drop that `CHECK` once the partition is attached"
	case suggest.GuidanceNotNullScaffold:
		reason = "sets `NOT NULL`, which scans the table while it is locked. Outside SchemaBot, add a `CHECK (column IS NOT NULL)` constraint as `NOT VALID` and commit it. Then validate it in its own transaction and plan again"
	case suggest.GuidanceNameConstraintThenValidate:
		reason = "adds a constraint, which checks every row while the table is locked. Outside SchemaBot, add the constraint with a name as `NOT VALID` and commit it. Then validate it in its own transaction and plan again"
	case suggest.GuidanceUniqueIndexThenConstraint:
		reason = "adds a primary key or unique constraint, which builds its index while the table is locked. Outside SchemaBot, build a unique index on the same columns with CREATE UNIQUE INDEX CONCURRENTLY, keeping the statement's INCLUDE, NULLS NOT DISTINCT, WITH (...) and TABLESPACE. Attach it with ADD CONSTRAINT ... USING INDEX, keeping any DEFERRABLE and INITIALLY DEFERRED, then plan again"
	case suggest.GuidanceExpandContractColumn:
		reason = "renames a column, which breaks running application code that still uses the old name. Add the new column, have the application write to both and backfill it, and switch reads to the new column. Then drop the old column as its own change"
	case suggest.GuidanceCoordinatedTableRename:
		reason = "renames a table, which breaks running application code that still uses the old name. Run the rename outside SchemaBot together with the application deploy that uses the new name, or keep the old name readable through a view until every instance has moved. Then plan again"
	case suggest.GuidanceCoordinatedConstraintRename:
		reason = "renames an index that backs a constraint, which also renames the constraint and breaks application code that still names the old one. Run the rename outside SchemaBot together with the application deploy that stops using the old constraint name, then plan again"
	case suggest.GuidanceAlterColumnTypeInPlace:
		// The planner does not attach this code to a statement it refuses to
		// run as written; pg-sprite's own run path carries it on its
		// destructive-change refusal. The case keeps the mapping complete
		// for the day the planner attaches it here.
		reason = "drops a column and adds it back, which discards every value the column holds. Change the column's type in place with ALTER COLUMN ... TYPE ... USING ..., which converts its values"
	case suggest.GuidanceAddIntegerPrimaryKey:
		// The planner does not attach this code to a statement; pg-sprite's
		// own run path carries it on its refusal of a table rebuild on a
		// table with no primary key. The case keeps the mapping complete for
		// the day the planner attaches it here. Adding the key would not make
		// the change run here, since SchemaBot does not run table rebuilds
		// on PostgreSQL yet, so the sentence names both gaps and sends the
		// change outside SchemaBot rather than to a re-plan that would refuse
		// it again.
		reason = rebuildWithoutIntegerKeyReason
	default:
		return "", false
	}
	return fmt.Sprintf("statement for table %s %s", quoteName(table), reason), true
}

// quoteAll wraps each name in double quotes so a list of identifiers reads
// unambiguously inside a reason sentence.
func quoteAll(names []string) []string {
	quoted := make([]string, len(names))
	for i, name := range names {
		quoted[i] = quoteName(name)
	}
	return quoted
}

// refusedForeignKeyDrop reports a foreign-key drop the planner refuses. Every
// other foreign-key drop runs as a destructive, checked DROP CONSTRAINT.
func refusedForeignKeyDrop(statement pgplan.Statement) bool {
	return statement.Kind == schemadiff.ChangeDropForeignKey && statement.Reason == verdict.ReasonDeclarativeForeignKey
}

// foreignKeyDropRefusalReason renders the planner's refusal of a foreign-key
// drop, which the plan shows for review and the engine does not run. The
// planner names the cause, and each cause has its own way forward. A key a
// schema file cannot declare is planned as a drop whatever the file says, so
// it can only be removed outside SchemaBot. A key changed under the same name
// would be dropped before its new definition is added, leaving writes checked
// against no key in between, so the remedy declares the change under a new
// name, which adds and validates the new key before the old one is dropped.
// A plan that also retypes a column, or drops one beside an added column that
// may rewrite the table, runs its drops first, so a new name does not help
// there; the column change goes in its own pull request first. A cause this
// build does not know is returned for the caller to log, with a
// sentence that is true for every cause.
func foreignKeyDropRefusalReason(statement pgplan.Statement, table string) (string, *unrecognizedPlannerVocabulary) {
	key := droppedForeignKey(statement)
	switch statement.RefusalCause {
	case verdict.CauseUndeclarableForeignKey:
		return fmt.Sprintf("statement for table %s drops %s, which a schema file cannot declare because it references another namespace or references its own table through a standalone unique index, so SchemaBot does not drop it. The plan stays blocked until the key is removed outside SchemaBot through a separately reviewed process", quoteName(table), key), nil
	case verdict.CauseChangedForeignKey:
		return fmt.Sprintf("statement for table %s drops %s before the plan adds its changed definition under the same name, so writes in between would be checked against no foreign key. SchemaBot does not apply it. Declare the changed key under a new name and plan again. The new key is then added and validated before the old one is dropped", quoteName(table), key), nil
	case verdict.CauseColumnFirstForeignKey:
		return fmt.Sprintf("statement for table %s drops %s in a plan that also drops or changes the type of a column on the table, and such a plan runs its drops first, so writes would be checked against no foreign key until the plan's new one is in place. SchemaBot does not apply it. Make the column change in its own pull request, then the foreign key change", quoteName(table), key), nil
	default:
		return fmt.Sprintf("statement for table %s drops %s, which SchemaBot does not apply. If the file changes the key, declare the changed key under a new name and plan again. Otherwise the plan stays blocked until the key is removed outside SchemaBot through a separately reviewed process", quoteName(table), key),
			&unrecognizedPlannerVocabulary{kind: "refusal_cause", value: string(statement.RefusalCause)}
	}
}

// droppedForeignKey names the key a refused drop removes, or "a foreign key"
// when the planner left no record of it.
func droppedForeignKey(statement pgplan.Statement) string {
	if statement.Drops != nil && statement.Drops.Name != "" {
		return fmt.Sprintf("foreign key %s", quoteName(statement.Drops.Name))
	}
	return "a foreign key"
}

// refusalFixUpgrade ends a refusal whose planner output this build does not
// recognize: the planner is newer than the server, so the fix is an upgrade.
const refusalFixUpgrade = ". Upgrade SchemaBot, then plan again"

// refusalFixNoPath ends a refusal for a change SchemaBot's PostgreSQL support
// has no execution path for, where no rewrite of the statement is known to help.
const refusalFixNoPath = ". No rewrite of the statement lets SchemaBot make this change yet, so remove it from the schema files and plan again"

// copyAndSwapRefusalReason refuses a statement only a full copy of the table
// can run. Whether the planning library has that route open or not, SchemaBot
// does not drive it, so both read the same and name the two ways forward. A
// stored generated column has no batched alternative, since only PostgreSQL
// writes its values, so it gets its own sentence. A type change to a type
// that bounds its values fails on any live value the type cannot hold, by
// whatever path it runs, so those values come first, with a query that lists
// them when the query fits the PR comment intact and a pointer to the column

// otherwise.
func copyAndSwapRefusalReason(schema, table string, statement pgplan.Statement) string {
	if slices.ContainsFunc(statement.Decisions, func(d planner.Decision) bool { return d.Reason == planner.ReasonGeneratedStored }) {
		return fmt.Sprintf("statement for table %s adds a stored generated column, which computes every row while a lock blocks reads and writes, and SchemaBot's PostgreSQL support does not run that yet. "+
			"Add the column outside SchemaBot through a separately reviewed process, then plan again", quoteName(table))
	}
	if fit, ok := statementTypeFit(schema, table, statement); ok {
		return detailWithFinder(
			fmt.Sprintf("statement for table %s changes column %s to %s, which fails on any existing value %s cannot hold", quoteName(table), quoteName(fit.Column), fit.Type, fit.Type),
			fit.Finder,
			fmt.Sprintf(". Find them by checking %s for values outside the limits of %s", quoteName(fit.Column), fit.Type),
			". Change those values so they fit, then reach the same schema without rewriting the table, such as a new column filled in batches. You can also make this change outside SchemaBot, since SchemaBot's PostgreSQL support does not run a full copy of the table yet",
			presentation.MaxBlockedCauseLen)
	}
	return fmt.Sprintf("statement for table %s: the change needs a full copy of the table, which SchemaBot's PostgreSQL support does not run yet. "+
		"Reach the same schema without rewriting the table, such as a new column filled in batches, or make this change outside SchemaBot", quoteName(table))
}

// statementTypeFit reads the bound a type change puts on the column's live
// values, from the type the plan recorded for the column before the change.
// A statement whose type change holds every live value, or that changes no
// type, has none.
func statementTypeFit(schema, table string, st pgplan.Statement) (pgstatement.RowCheck, bool) {
	for _, d := range st.Decisions {
		if d.LiveType == "" {
			continue
		}
		fit, ok, err := pgstatement.StepTypeFit(pgstatement.RowTable{Schema: schema, Table: table}, st.SQL, d.LiveType, violatingRowsLimit)
		if err != nil {
			slog.Warn("type change is not one statement; its refusal names no values that do not fit",
				"schema", schema, "table", table, "error", err)
			return pgstatement.RowCheck{}, false
		}
		if !ok {
			slog.Debug("type change bounds no live value; its refusal names the full copy only",
				"schema", schema, "table", table, "live_type", d.LiveType)
		}
		return fit, ok
	}
	return pgstatement.RowCheck{}, false
}

// generatedExpressionRefusalReason renders the planner's refusal of a changed
// stored generated column expression. Replacing the expression recomputes
// every row under a lock that blocks reads and writes, and there is no online
// path for it, so the plan shows the change and nothing runs it. The drift is
// often a live expression the file never caught up with, so the remedy offers
// declaring the live expression first, which plans no change. A blocked step
// blocks the whole plan, and a new expression may use a column the same plan
// adds, so changing it has the rest of the plan applied first. SET EXPRESSION
// exists from PostgreSQL 17; on an older server the planner shows the drop
// and re-add of the column instead (dropAndAdd), which takes the column's
// indexes and constraints with it, so the remedy says the next plan adds back
// the ones the file declares.
func generatedExpressionRefusalReason(table, serverVersion string, dropAndAdd bool) string {
	change := "run this statement (PostgreSQL 17 or later) outside SchemaBot through a separately reviewed process and put the new expression back in the file"
	major, ok := serverMajorVersion(serverVersion)
	if dropAndAdd {
		server := "This server"
		if ok {
			server = fmt.Sprintf("PostgreSQL %d", major)
		} else {
			slog.Warn("server version unreadable; generated column refusal names no version", "table", table, "server_version", serverVersion)
		}
		change = fmt.Sprintf("run this statement outside SchemaBot through a separately reviewed process and put the new expression back in the file. %s has no SET EXPRESSION, so the statement drops the column and adds it back at the end of the table. That drops the column's indexes and constraints too, and it fails while a view, policy, trigger, rule or another table's foreign key depends on the column. The next plan adds back the indexes and constraints the file declares", server)
	} else if !ok {
		slog.Warn("server version unreadable; generated column refusal names the PostgreSQL 17 remedy", "table", table, "server_version", serverVersion)
	}
	return fmt.Sprintf("statement for table %s changes a stored generated column's expression, which rewrites every row under a lock that blocks reads and writes, so SchemaBot does not apply it. To keep the live expression, declare it in the schema file and plan again. To change it, declare the live expression so the rest of the plan applies first, then %s", quoteName(table), change)
}

// serverMajorVersion reads the major version from a server_version string
// such as "16.14 (Debian 16.14-1.pgdg13+1)". It reports false for a string
// it cannot read, so a caller falls back to wording true on every version.
func serverMajorVersion(serverVersion string) (int, bool) {
	fields := strings.Fields(serverVersion)
	if len(fields) == 0 {
		return 0, false
	}
	major, _, _ := strings.Cut(fields[0], ".")
	n, err := strconv.Atoi(major)
	if err != nil || n <= 0 {
		return 0, false
	}
	return n, true
}

// destructiveReason is the reviewer-facing reason a destructive step needs
// --allow-unsafe. It names what the step removes and what that costs, so a
// reviewer can tell a dropped column's lost values from a swapped index. The
// drop that completes a replacement names the index that replaces it: the old
// object goes only while the new definition is built and valid, so what the
// reviewer accepts is that the old definition stops applying, not that the
// table loses it. addsColumn reports that the table's plan also adds a
// column, which beside a dropped column is how a rename in the schema file
// plans.
//
// The comment renders each "; "-separated part of a reason as its own
// finding, so a reason is written as one finding and the identifiers in it
// cannot split it.
func destructiveReason(statement pgplan.Statement, table string, addsColumn bool) string {
	if !statement.Destructive {
		return ""
	}
	dropped := statement.Drops
	if dropped == nil {
		return fmt.Sprintf("statement removes live structure from table %s", findingName(table))
	}
	name := dropped.Name
	if statement.ReplacedBy != "" {
		noun := "index"
		if dropped.Kind == schemadiff.DroppedConstraint {
			noun = "constraint"
		}
		return fmt.Sprintf("statement replaces %s %s on table %s with the definition built as %s: the old %s is dropped only while that index is valid, and from then on its old definition no longer applies",
			noun, findingName(name), findingName(table), findingName(statement.ReplacedBy), noun)
	}
	if replacesConstraintInPlace(statement) {
		return inPlaceReplacementReason(statement, name, table)
	}
	switch dropped.Kind {
	case schemadiff.DroppedColumn:
		reason := fmt.Sprintf("statement drops column %s from table %s: its values are deleted, and reverting the schema file does not bring them back", findingName(name), findingName(table))
		reason += droppedDependents(dropped.Dependents)
		if addsColumn {
			reason += ". This plan also adds a column to the table, and SchemaBot does not rename columns. To rename one, add the new column, copy the values into it, and drop the old column in a later change"
		}
		return reason
	case schemadiff.DroppedNotNull:
		return fmt.Sprintf("statement lets column %s of table %s hold `NULL`. Once rows hold `NULL`, making it `NOT NULL` again means fixing those rows first", findingName(name), findingName(table))
	case schemadiff.DroppedConstraint:
		if strings.HasPrefix(dropped.Definition, "UNIQUE ") {
			if reason, ok := keptByReason(statement, "unique constraint", name, table, true); ok {
				return reason
			}
		}
		return droppedConstraintReason(name, table, dropped.Definition)
	case schemadiff.DroppedIndex:
		unique := strings.HasPrefix(dropped.Definition, "CREATE UNIQUE INDEX ")
		noun := "index"
		if unique {
			noun = "unique index"
		}
		if reason, ok := keptByReason(statement, noun, name, table, unique); ok {
			return reason
		}
		if unique {
			return fmt.Sprintf("statement drops unique index %s from table %s: rows written after the drop can repeat the values it keeps unique, and building it again fails once any do", findingName(name), findingName(table))
		}
		return fmt.Sprintf("statement drops index %s from table %s: queries that use it lose it, and putting it back means building it again", findingName(name), findingName(table))
	default:
		return fmt.Sprintf("statement removes live structure from table %s", findingName(table))
	}
}

// keptByReason is the reason for a dropped index or unique constraint whose
// work another index or key of the table takes over, in place before the
// drop runs, as the planner records (UniquenessKeptBy, LookupsKeptBy). It
// names what keeps the dropped object's guarantee and says what, if
// anything, still stops applying. ok is false when nothing takes over.
func keptByReason(statement pgplan.Statement, noun, name, table string, unique bool) (string, bool) {
	uniqueness, lookups := statement.UniquenessKeptBy, statement.LookupsKeptBy
	if unique && uniqueness == "" {
		// Lookups alone do not keep what a unique object guarantees.
		return "", false
	}
	if uniqueness == "" && lookups == "" {
		return "", false
	}
	var kept, lost []string
	if uniqueness != "" {
		kept = append(kept, fmt.Sprintf("%s rejects every duplicate it rejects", findingName(uniqueness)))
	}
	if lookups != "" {
		kept = append(kept, fmt.Sprintf("%s answers every lookup it answers", findingName(lookups)))
	} else {
		lost = append(lost, "queries that use it lose it")
	}
	reason := fmt.Sprintf("statement drops %s %s from table %s once the table has what replaces it: %s",
		noun, findingName(name), findingName(table), strings.Join(kept, ", and "))
	if len(lost) > 0 {
		reason += ", but " + strings.Join(lost, ", and ")
	}
	return reason, true
}

// replacesConstraintInPlace reports a statement that drops a constraint and
// adds its new definition under the same name in one ALTER TABLE, which is
// how pg-sprite replaces a changed constraint in place: the statement's kind
// is the add, and what it drops is the old definition. A foreign key and any
// other constraint are classified apart only for routing; both are the same
// in-place replacement here.
func replacesConstraintInPlace(statement pgplan.Statement) bool {
	if statement.Drops == nil || statement.Drops.Kind != schemadiff.DroppedConstraint {
		return false
	}
	return statement.Kind == schemadiff.ChangeAddConstraint || statement.Kind == schemadiff.ChangeAddForeignKey
}

// inPlaceReplacementReason is the reason for a constraint replaced in place.
// The table holds the constraint at every moment, so what the reviewer
// accepts is that the old definition stops applying. A primary key or unique
// constraint takes over an index built beforehand under a temporary name; a
// CHECK or foreign key is added NOT VALID, and the step after it checks the
// existing rows against the new definition.
func inPlaceReplacementReason(statement pgplan.Statement, name, table string) string {
	if statement.Adopts != nil {
		return fmt.Sprintf("statement replaces constraint %s on table %s with the index built as %s, dropping the old definition in the same step that attaches the new one: the table keeps the constraint throughout, and from then on its old definition no longer applies",
			findingName(name), findingName(table), findingName(statement.Adopts.Index))
	}
	return fmt.Sprintf("statement replaces constraint %s on table %s, dropping the old definition in the same step that adds the new one: every write is checked against one of them, the next step checks existing rows against the new one, and from then on the old definition no longer applies",
		findingName(name), findingName(table))
}

// droppedConstraintReason is the reason for a constraint the plan drops
// without replacing. It says which rule stops being checked by quoting the
// definition PostgreSQL decompiles for it, whose leading keyword tells a
// primary key, a unique constraint, a foreign key, and a CHECK apart.
func droppedConstraintReason(name, table, definition string) string {
	if definition == "" {
		return fmt.Sprintf("statement drops constraint %s from table %s: rows written after the drop are not checked against it", findingName(name), findingName(table))
	}
	def := oneFinding(sanitizeStatementText(definition))
	switch {
	case strings.HasPrefix(definition, "PRIMARY KEY "):
		return fmt.Sprintf("statement drops primary key %s from table %s: rows written after the drop are not checked against %s, so they can repeat its values, and while the table is in a publication that replicates updates and deletes, those fail until the table has another replica identity", findingName(name), findingName(table), def)
	case strings.HasPrefix(definition, "UNIQUE "):
		return fmt.Sprintf("statement drops unique constraint %s from table %s: rows written after the drop are not checked against %s, so they can repeat its values, and adding it back fails once any do", findingName(name), findingName(table), def)
	case strings.HasPrefix(definition, "FOREIGN KEY "):
		return fmt.Sprintf("statement drops foreign key %s from table %s: rows written after the drop are not checked against %s, so they can point at rows that do not exist. To keep the key, declare it in the table's schema file, or run pull to write the file with it", findingName(name), findingName(table), def)
	case strings.HasPrefix(definition, "CHECK "):
		return fmt.Sprintf("statement drops check constraint %s from table %s: rows written after the drop are not checked against %s", findingName(name), findingName(table), def)
	default:
		return fmt.Sprintf("statement drops constraint %s from table %s: rows written after the drop are not checked against %s", findingName(name), findingName(table), def)
	}
}

// maxNamedDependents is how many of a dropped column's dependent objects
// its reason names one by one before it counts the rest, so a column many
// objects depend on still renders as one readable finding.
const maxNamedDependents = 3

// droppedDependents is one sentence per object that goes with a dropped
// column, up to maxNamedDependents, each quoting the entry pg-sprite renders
// for it ([schemadiff.Dependent.String]) whole, and then a count of the rest.
// The entry is not split into a name and a definition: an object's name can
// hold the separator between them, so a split could name the wrong object.
func droppedDependents(dependents []string) string {
	var b strings.Builder
	for _, d := range dependents[:min(len(dependents), maxNamedDependents)] {
		b.WriteString(". It also drops ")
		b.WriteString(oneFinding(sanitizeStatementText(d)))
	}
	switch rest := len(dependents) - maxNamedDependents; {
	case rest == 1:
		b.WriteString(", and 1 more object")
	case rest > 1:
		fmt.Fprintf(&b, ", and %d more objects", rest)
	}
	return b.String()
}

// oneFinding is s on one line with the finding separator neutralized, so an
// identifier quoted in an unsafe reason cannot split it into two findings.
func oneFinding(s string) string {
	return strings.ReplaceAll(singleLine(s), "; ", ", ")
}

// findingName is quoteName for an identifier inside an unsafe reason: the
// name keeps every character quoteName renders, escapes included, and only
// the finding separator is neutralized so the name cannot split the reason.
func findingName(name string) string {
	return strings.ReplaceAll(quoteName(name), "; ", ", ")
}

func sortedKeys[V any](values map[string]V) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

// RegistersWorkSynchronously reports that Apply records the accepted schema
// change on this engine before it returns, so there is no window in which the
// engine has accepted work it cannot yet describe. The statement executes in a
// goroutine of this process with nothing to provision first, and the tracked
// progress is claimed under the engine mutex before Apply returns. Because
// progress is tracked per apply, a second apply on the same target cannot
// displace a running one's entry: an apply under another key leaves it alone,
// and an apply under the same key waits for the running one to exit before it
// claims anything. So the only ways an entry disappears are Drain and the
// retirement of an already-terminal entry — neither of which can erase work
// still in flight. A pending progress report for a task a driver
// believes is in flight is therefore conclusive rather than a phase to wait out.
func (e *Engine) RegistersWorkSynchronously() bool {
	return true
}

// Drain blocks until every background apply goroutine has finished, then stops
// tracking the schema changes it waited out so the next Progress reports the
// idle sentinel.
// Resume and recovery paths call this before re-planning so a statement still
// in flight from a lost lease cannot race the next drive's view of the schema,
// and so the next poll reads a clean engine instead of the previous change's
// terminal snapshot.
//
// Drain waits without a bound, for a caller that owns the engine outright. A
// drive waits through DrainContext instead, so it never outlives its claim.
func (e *Engine) Drain() {
	drained := e.trackedAtDrainStart()
	e.wg.Wait()
	e.clearDrainedProgress(drained)
}

// DrainContext is Drain bounded by ctx. When ctx ends before every apply
// goroutine has finished, it returns an error and leaves the schema changes
// tracked, so the engine still reports them as holding the target.
//
// The snapshot scopes only what a finished drain clears. The wait itself is on
// every apply goroutine, including one accepted after the drain began, so a
// drive draining behind a newly started apply waits for that apply too, up to
// ctx. Giving up does not release the wait: its goroutine stays parked until
// the applies it was waiting on exit, then closes a channel no one reads.
func (e *Engine) DrainContext(ctx context.Context) error {
	drained := e.trackedAtDrainStart()
	done := make(chan struct{})
	go func() {
		e.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		e.clearDrainedProgress(drained)
		return nil
	case <-ctx.Done():
		return fmt.Errorf("drain PostgreSQL schema changes: still running after %w", ctx.Err())
	}
}

// trackedAtDrainStart snapshots the schema changes a drain is waiting out.
// Only these are the drain's to clear: an apply accepted while the drain waits
// belongs to the drive that started it, and its poller must still find it.
func (e *Engine) trackedAtDrainStart() map[string]*trackedApply {
	e.mu.Lock()
	defer e.mu.Unlock()
	drained := make(map[string]*trackedApply, len(e.progress))
	maps.Copy(drained, e.progress)
	return drained
}

// clearDrainedProgress stops tracking the schema changes the drain started
// with whose apply goroutine has exited. An entry replaced since the snapshot
// is a newer apply and stays, as does one whose goroutine is still running.
func (e *Engine) clearDrainedProgress(drained map[string]*trackedApply) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for key, tracked := range drained {
		if e.progress[key] == tracked && applyGoroutineExited(tracked) {
			delete(e.progress, key)
		}
	}
}

// applyGoroutineExited reports whether the goroutine executing a tracked apply
// has returned. An entry with no goroutine has nothing left to run.
func applyGoroutineExited(tracked *trackedApply) bool {
	if tracked.done == nil {
		return true
	}
	select {
	case <-tracked.done:
		return true
	default:
		return false
	}
}

// HaltForShutdown brings this instance's in-flight concurrent index builds
// and constraint validations down so the process can exit without leaving
// them running on the target under a lease nobody renews. Neither has a
// checkpoint: halting one cancels the statement. The invalid index a build
// leaves is what the next driver to claim the apply meets as abandoned debris
// and recovers before its own build; a cancelled validation rolls back and
// leaves the constraint NOT VALID, still checking new writes, for the next
// driver to validate. Plain DDL is left to finish — its statements are
// bounded by their own lock and statement timeouts, and interrupting a create
// set mid-sequence would leave a committed prefix no later drive can complete.
//
// This is not an operator cancel: no cancel is recorded on the tracked
// applies, so the outcome the drive publishes for halted work is a retryable
// failure, and the apply stays active for another driver to claim. The wait is bounded by ctx so a build that will
// not come down reports that the target may still be held instead of holding
// shutdown open.
func (e *Engine) HaltForShutdown(ctx context.Context) error {
	e.mu.Lock()
	halted := e.haltLongRunningWorkLocked(func(*trackedApply) bool { return true })
	e.mu.Unlock()
	if halted > 0 {
		slog.Info("PostgreSQL engine halting index builds and constraint validations for shutdown", "applies", halted)
	}

	// Wait off the calling goroutine so work that will not come down bounds
	// shutdown at ctx rather than blocking it forever. The wait goroutine ends
	// with the drives it is waiting on.
	settled := make(chan struct{})
	go func() {
		e.wg.Wait()
		close(settled)
	}()
	select {
	case <-settled:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("halt PostgreSQL engine for shutdown: schema change work is still running on the target: %w", ctx.Err())
	}
}

// HaltWorkOwnedBy halts like HaltForShutdown, but only the applies started
// for owner, and waits only for those. Another drive's applies on the same
// engine are left running and are not waited on.
func (e *Engine) HaltWorkOwnedBy(ctx context.Context, owner string) error {
	e.mu.Lock()
	owned := func(tracked *trackedApply) bool { return tracked.owner == owner }
	halted := e.haltLongRunningWorkLocked(owned)
	var pending []chan struct{}
	for _, tracked := range e.progress {
		if owned(tracked) {
			pending = append(pending, tracked.done)
		}
	}
	e.mu.Unlock()
	if halted > 0 {
		slog.Info("PostgreSQL engine halting the index builds and constraint validations a drive started as it returns", "applies", halted)
	}

	for _, done := range pending {
		select {
		case <-done:
		case <-ctx.Done():
			return fmt.Errorf("halt PostgreSQL engine work a drive started: schema change work is still running on the target: %w", ctx.Err())
		}
	}
	return nil
}

// haltLongRunningWorkLocked ends the running index builds and constraint
// validations that selected picks and returns how many it ended. The caller
// holds e.mu.
func (e *Engine) haltLongRunningWorkLocked(selected func(*trackedApply) bool) int {
	halted := 0
	for _, tracked := range e.progress {
		if selected(tracked) && tracked.haltable && !tracked.result.State.IsTerminal() && tracked.cancelApply != nil {
			tracked.cancelApply()
			halted++
		}
	}
	return halted
}

// stopUnsupportedReason is why PostgreSQL declines a stop that reaches the
// engine. The control plane refuses a stop before recording it, with the
// command to use instead, so this is the record for a stop that got past it.
const stopUnsupportedReason = "PostgreSQL can't pause a schema change: an index build has no point to resume from, and other statements commit or fail on their own"

// Stop declines: a concurrent index build has no resumable midpoint, so stop
// would be a permanent cancel under a misleading name. Other PostgreSQL DDL
// also has no engine phase to pause. The typed decline lets the control path
// resolve a durable stop request terminally instead of retrying it.
func (e *Engine) Stop(ctx context.Context, req *engine.ControlRequest) (*engine.ControlResult, error) {
	return nil, engine.NewUnsupportedOperationError(stopUnsupportedReason)
}

// Start declines: PostgreSQL schema changes cannot be stopped, so there is
// never a stopped engine phase to resume.
func (e *Engine) Start(ctx context.Context, req *engine.ControlRequest) (*engine.ControlResult, error) {
	return nil, engine.NewUnsupportedOperationError("start is not supported for PostgreSQL schema changes: there is no stopped engine phase to resume")
}

// Cutover declines: PostgreSQL schema changes apply DDL directly and have no
// table-swap phase to trigger.
func (e *Engine) Cutover(ctx context.Context, req *engine.ControlRequest) (*engine.ControlResult, error) {
	return nil, engine.NewUnsupportedOperationError("cutover is not supported for PostgreSQL schema changes: DDL is applied directly with no table swap")
}

// Revert declines: PostgreSQL schema changes commit directly and have no
// revert window.
func (e *Engine) Revert(ctx context.Context, req *engine.ControlRequest) (*engine.ControlResult, error) {
	return nil, engine.NewUnsupportedOperationError("revert is not supported for PostgreSQL schema changes: changes commit directly with no revert window")
}

// SkipRevert declines: PostgreSQL schema changes have no revert window to end
// early — every committed change is already permanent.
func (e *Engine) SkipRevert(ctx context.Context, req *engine.ControlRequest) (*engine.ControlResult, error) {
	return nil, engine.NewUnsupportedOperationError("skip-revert is not supported for PostgreSQL schema changes: changes commit directly with no revert window")
}

// Compile-time check that Engine implements engine.Engine.
var _ engine.Engine = (*Engine)(nil)

// Compile-time check that Engine implements engine.Drainer.
var _ engine.Drainer = (*Engine)(nil)

// Compile-time check that Engine implements engine.ShutdownHalter and
// engine.OwnedWorkHalter.
var _ engine.ShutdownHalter = (*Engine)(nil)
var _ engine.OwnedWorkHalter = (*Engine)(nil)
