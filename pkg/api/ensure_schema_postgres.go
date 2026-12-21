package api

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"time"

	"github.com/block/spirit/pkg/utils"

	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/engine"
	postgresengine "github.com/block/schemabot/pkg/engine/postgres"
	"github.com/block/schemabot/pkg/namedlock"
	"github.com/block/schemabot/pkg/postgresconn"
	"github.com/block/schemabot/pkg/schema"
)

// ensurePostgresSchema converges SchemaBot's PostgreSQL storage schema through
// the PostgreSQL schema change engine, the way the MySQL bootstrap converges
// its storage through Spirit. The engine plans the difference between the
// storage schema files and the live schema, and the bootstrap runs the part of
// that plan that adds what the files declare: missing tables, missing columns,
// and declared indexes that are missing or that an unfinished build left
// invalid. The engine builds an index on an existing table with CREATE INDEX
// CONCURRENTLY, so the build never blocks the writes of the pods still serving,
// and no index has to be created by hand before a rollout.
//
// Everything else in the plan is left alone and logged (AV-9). A table or index
// the files no longer declare stays for the binaries that still read it, and a
// declared object whose live definition differs is not rebuilt. Two things
// fail the convergence before any statement runs, because the shape the files
// declare cannot be reached without an operator: a statement the engine
// refuses to run, such as a NOT NULL column with no default on a table that
// holds rows, and a declared unique index whose live copy is not unique.
//
// Concurrency-safe across pods: it plans without a lock, takes the advisory
// lock only when there is work, then plans again under the lock. Each
// statement runs as an engine apply of its own, so a stop or an expired budget
// cancels the one in flight and leaves every one that finished applied
// (AV-13, AV-14). The engine keeps its applies in memory, so the convergence
// records nothing in the storage it converges (AV-12).
func ensurePostgresSchema(parent context.Context, dsn string, logger *slog.Logger, o ensureSchemaOptions, locker namedlock.Locker) error {
	ctx, cancel := context.WithTimeout(parent, o.convergenceTimeout)
	defer cancel()

	// Nil is the embedded files, so a boot reads its own schema through the
	// same call an operator converging a named release reads theirs.
	tables, files, err := o.schemaSource.postgresSchemaFiles()
	if err != nil {
		return err
	}

	db, err := postgresconn.Open(dsn, postgresconn.WithStatementTimeout(o.postgresStatementTimeout))
	if err != nil {
		return fmt.Errorf("open storage database: %w", err)
	}
	defer utils.CloseAndLog(db)
	// The engine opens its own sessions on the same database while the
	// bootstrap holds the lock, and a session-mode pooler gives every client
	// connection a server connection of its own. Keeping no idle connections
	// here leaves the lock's session as the only one this pool holds while
	// the engine works, so the bootstrap fits the server connections a
	// pooler allots to one database rather than spending them on idle reads.
	db.SetMaxIdleConns(0)
	if err := db.PingContext(ctx); err != nil {
		return fmt.Errorf("ping storage database: %w", err)
	}

	// Log the database target before doing any work, so a bootstrap against
	// the wrong database is visible from the startup logs alone.
	target, err := readPostgresStorageTarget(ctx, db)
	if err != nil {
		return err
	}
	logger.Info("EnsureSchema storage target",
		"dialect", schema.DialectPostgres,
		"database", target.database,
		"schema", target.schema,
		"schema_source", o.schemaSource.Describe(),
		"declared_tables", len(tables),
	)

	// Every cross-instance guarantee on the PostgreSQL path — this bootstrap's
	// lock, the apply target lock, and reaper election — is one session-scoped
	// advisory lock, so prove that a connection keeps its session before
	// relying on any of them. The check runs ahead of the fast path because a
	// converged pod that skips the lock still drives applies afterwards.
	if err := verifyStorageSessionAffinity(ctx, db, locker, target.database); err != nil {
		return err
	}

	// A storage schema whose live shape already satisfies every file has
	// nothing the bootstrap would run: each statement it runs adds a table, a
	// column, or an index that this check finds missing or unusable. Skipping
	// the engine's plan here keeps a converged boot to the privileges it
	// always needed, since planning builds the files in a scratch schema and
	// that needs CREATE on the storage database. The check sees no
	// constraints, which TestPostgresStorageFilesDeclareOnlyPrimaryKeys holds
	// the storage files to.
	shapeErr := verifyPostgresSchemaShape(ctx, db, tables, files)
	if shapeErr == nil {
		logger.Info("storage schema up-to-date", "database", target.database)
		return nil
	}
	logger.Info("storage schema differs from its files; planning the convergence",
		"database", target.database, "difference", shapeErr)

	eng := postgresengine.New()

	// Plan without a lock. When another pod converged the schema first, this
	// finds nothing to do and never waits for the advisory lock.
	plan, err := planPostgresStorageConvergence(ctx, eng, db, dsn, target, tables, files)
	if err != nil {
		return err
	}
	// Log the whole plan before deciding anything about it: on a refusal these
	// lines are the only place the operator sees every statement behind it.
	plan.log(logger, target)
	if err := plan.refusal(target); err != nil {
		logger.Error("storage schema needs a change SchemaBot will not make on its own; SchemaBot storage will not initialize",
			"dialect", schema.DialectPostgres, "database", target.database, "schema", target.schema, "error", err)
		return err
	}
	if len(plan.steps) == 0 {
		if err := verifyAndLogPostgresSchemaShape(ctx, db, tables, files, logger, target); err != nil {
			return fmt.Errorf("validate existing storage tables: %w", err)
		}
		logger.Info("storage schema up-to-date", "database", target.database)
		return nil
	}
	logger.Info("storage schema drift detected (pre-lock); acquiring EnsureSchema advisory lock to converge it",
		"database", target.database,
		"change_count", len(plan.steps),
	)

	lockConn, err := acquirePostgresEnsureSchemaLock(ctx, dsn, logger, locker, o.convergenceTimeout)
	if err != nil {
		return fmt.Errorf("acquire schema lock: %w", err)
	}
	defer releaseEnsureSchemaLock(ctx, locker, lockConn, logger, schema.DialectPostgres, target.database)

	if err := ensureSchemaBudgetAfterLock(ctx, logger, schema.DialectPostgres, target.database, o.convergenceTimeout); err != nil {
		return err
	}

	// Plan again under the lock — another pod may have converged the schema
	// while this pod waited, or converged part of it and stopped.
	plan, err = planPostgresStorageConvergence(ctx, eng, db, dsn, target, tables, files)
	if err != nil {
		return err
	}
	if err := plan.refusal(target); err != nil {
		plan.log(logger, target)
		logger.Error("storage schema needs a change SchemaBot will not make on its own; SchemaBot storage will not initialize",
			"dialect", schema.DialectPostgres, "database", target.database, "schema", target.schema, "error", err)
		return err
	}
	if len(plan.steps) == 0 {
		if err := verifyAndLogPostgresSchemaShape(ctx, db, tables, files, logger, target); err != nil {
			return fmt.Errorf("validate storage tables after lock: %w", err)
		}
		logger.Info("storage schema up-to-date", "database", target.database)
		return nil
	}

	applyStart := time.Now()
	if err := applyStorageConvergenceRuns(ctx, eng, dsn, target.database, plan.runs(), o, logger); err != nil {
		return err
	}
	logger.Info("storage schema applied successfully",
		"database", target.database,
		"change_count", len(plan.steps),
		"duration", time.Since(applyStart),
	)
	if err := verifyAndLogPostgresSchemaShape(ctx, db, tables, files, logger, target); err != nil {
		return fmt.Errorf("validate converged storage tables: %w", err)
	}
	return nil
}

// postgresStorageTarget is the database and schema the storage connection
// lands in. The schema is the namespace the engine plans the storage files
// against, so every relation resolves where the storage queries will read it.
type postgresStorageTarget struct {
	database string
	schema   string
}

// readPostgresStorageTarget reads where the storage connection lands.
// current_schema() is NULL when the role's search_path names no schema that
// exists, and then there is nowhere to create the storage tables: the
// convergence fails here, naming the fix, rather than planning against a
// schema the storage queries would never read.
func readPostgresStorageTarget(ctx context.Context, db *sql.DB) (postgresStorageTarget, error) {
	var target postgresStorageTarget
	if err := db.QueryRowContext(ctx, "SELECT current_database(), COALESCE(current_schema(), '')").Scan(&target.database, &target.schema); err != nil {
		return target, fmt.Errorf("read the storage database and schema: %w", err)
	}
	if target.schema == "" {
		return target, fmt.Errorf("storage database %q has no current schema: the storage role's search_path names no schema that exists, so there is nowhere to create SchemaBot's tables. Create the schema, or set the role's search_path to one that exists", target.database)
	}
	return target, nil
}

// The report's names for the statements a PostgreSQL convergence runs. A
// report names a statement's kind in one vocabulary whichever dialect the
// storage runs on; see storageSchemaOpCreateTable.
const (
	postgresOpCreateTable = "create_table"
	postgresOpAddColumn   = "add_column"
	postgresOpCreateIndex = "create_index"
)

// postgresStorageConvergence is the engine's plan for the storage schema,
// sorted by what the bootstrap does with each statement.
type postgresStorageConvergence struct {
	// steps are the statements the convergence runs, in the engine's order.
	// Each carries exactly one table change, because the engine applies one
	// statement per apply.
	steps []engine.SchemaChange
	// outstanding is steps as a report lists them, in the same order.
	outstanding []StorageSchemaStatement
	// manual are the changes the files need that only an operator can make.
	// Any of them fails the convergence before a statement runs.
	manual []StorageSchemaStatement
	// withheld are the statements the bootstrap leaves alone by design, each
	// with the reason. They are logged, never run.
	withheld []StorageSchemaStatement
	// warnings are the engine's non-blocking findings, logged for triage.
	warnings []engine.LintViolation
}

// planPostgresStorageConvergence plans the storage schema files against the
// live schema through the engine, and sorts the plan.
//
// Live tables no storage file declares are withheld from the planner, so a
// storage schema that shares its namespace with other tables, or with a later
// release's tables, plans only the tables SchemaBot owns.
func planPostgresStorageConvergence(ctx context.Context, eng *postgresengine.Engine, db *sql.DB, dsn string, target postgresStorageTarget, tables []string, files map[string]string) (*postgresStorageConvergence, error) {
	parser, err := ddl.ParserForDialect(schema.DialectPostgres)
	if err != nil {
		return nil, fmt.Errorf("select PostgreSQL statement parser: %w", err)
	}
	declared := make(map[string]postgresTableExpectations, len(tables))
	namespaceFiles := make(map[string]string, len(tables))
	for _, table := range tables {
		expected, err := postgresExpectationsFor(parser, table, files[table])
		if err != nil {
			return nil, err
		}
		declared[table] = expected
		namespaceFiles[table+".sql"] = files[table]
	}
	undeclared, err := undeclaredPostgresTables(ctx, db, tables)
	if err != nil {
		return nil, err
	}

	result, err := planStorageSchema(ctx, eng, target.database, &engine.PlanRequest{
		Database:     target.database,
		DatabaseType: string(schema.DialectPostgres),
		SchemaFiles:  schema.SchemaFiles{target.schema: &schema.Namespace{Files: namespaceFiles}},
		IgnoreTables: withholdableFromPlanner(undeclared, tables),
		Credentials:  &engine.Credentials{DSN: dsn},
	})
	if err != nil {
		return nil, err
	}
	if errs := result.Errors(); len(errs) > 0 {
		messages := make([]string, 0, len(errs))
		for _, e := range errs {
			messages = append(messages, fmt.Sprintf("table %q: %s", e.Table, e.Message))
		}
		return nil, fmt.Errorf("plan storage schema on database %q: the engine refused the plan: %s", target.database, strings.Join(messages, "; "))
	}

	plan := &postgresStorageConvergence{warnings: result.Warnings()}
	for _, sc := range result.Changes {
		for _, tc := range sc.TableChanges {
			if err := plan.sortChange(ctx, db, parser, declared, sc, tc); err != nil {
				return nil, err
			}
		}
	}
	nonUnique, err := nonUniquePostgresIndexes(ctx, db, tables, declared)
	if err != nil {
		return nil, err
	}
	plan.manual = append(plan.manual, nonUnique...)
	return plan, nil
}

// sortChange files one change from the engine's plan: a file the engine could
// not plan through sortRefusedFile, and a planned statement through sort.
func (p *postgresStorageConvergence) sortChange(ctx context.Context, db *sql.DB, parser ddl.StatementParser, declared map[string]postgresTableExpectations, sc engine.SchemaChange, tc engine.TableChange) error {
	if tc.RefusesFile() {
		return p.sortRefusedFile(ctx, db, declared, tc)
	}
	return p.sort(parser, declared, sc, tc)
}

// sortRefusedFile files a storage table whose file the engine could not plan
// as written. The engine refuses a table whose existing shape differs from
// its file in a way it does not change online, such as storage parameters an
// operator tuned by hand or a column's collation. When the table already has
// every column and index its file declares, the refusal is about that drift
// and nothing the boot would add is held back, so the table is left alone and
// logged like any other drift (AV-9). Otherwise the refusal holds back an
// addition the files need, and only an operator can resolve it.
func (p *postgresStorageConvergence) sortRefusedFile(ctx context.Context, db *sql.DB, declared map[string]postgresTableExpectations, tc engine.TableChange) error {
	expected, ok := declared[tc.Table]
	if !ok {
		p.manual = append(p.manual, StorageSchemaStatement{Table: tc.Table, Reason: tc.ModeReason})
		return nil
	}
	problem, err := postgresTableShapeProblem(ctx, db, tc.Table, expected)
	if err != nil {
		return fmt.Errorf("check whether storage table %q already has what its file declares: %w", tc.Table, err)
	}
	if problem != "" {
		p.manual = append(p.manual, StorageSchemaStatement{Table: tc.Table, Reason: fmt.Sprintf(
			"%s, and the engine cannot plan the table's file as written (%s). "+
				"Undo the change by hand that the engine names, or add what is missing by hand, then restart",
			problem, strings.TrimSuffix(strings.TrimSpace(tc.ModeReason), "."))})
		return nil
	}
	p.withheld = append(p.withheld, StorageSchemaStatement{
		Table: tc.Table,
		Reason: "the engine cannot plan this table's file as written, and the table already has every column and index the file declares: " +
			tc.ModeReason,
	})
	return nil
}

// sort files one planned statement under what the bootstrap does with it.
func (p *postgresStorageConvergence) sort(parser ddl.StatementParser, declared map[string]postgresTableExpectations, sc engine.SchemaChange, tc engine.TableChange) error {
	disposition, err := postgresStorageDisposition(parser, declared, tc)
	if err != nil {
		return err
	}
	statement := StorageSchemaStatement{Table: tc.Table, Operation: disposition.operation, DDL: tc.DDL}
	switch {
	case disposition.manualReason != "":
		statement.Reason = disposition.manualReason
		p.manual = append(p.manual, statement)
	case disposition.withheldReason != "":
		statement.Reason = disposition.withheldReason
		p.withheld = append(p.withheld, statement)
	case tc.IsUnsafe:
		// No additive statement is unsafe, so one marked unsafe is something
		// this sorting did not anticipate. Left alone, it cannot remove
		// anything, and the shape check after the convergence still fails if
		// the files needed it.
		statement.Reason = "the engine marks it unsafe: " + tc.UnsafeReason
		p.withheld = append(p.withheld, statement)
	case tc.ExecutionMode == engine.ExecutionModeBlocked:
		statement.Reason = tc.ModeReason
		p.manual = append(p.manual, statement)
	default:
		step := sc
		step.TableChanges = []engine.TableChange{tc}
		p.steps = append(p.steps, step)
		p.outstanding = append(p.outstanding, statement)
	}
	return nil
}

// postgresStatementDisposition is what the bootstrap does with one planned
// statement: run it, leave it alone, or refuse the whole convergence until an
// operator makes the change.
type postgresStatementDisposition struct {
	// operation is the report's name for the statement.
	operation string
	// withheldReason, when set, is why the bootstrap leaves the statement
	// alone by design.
	withheldReason string
	// manualReason, when set, is why only an operator can make the change.
	// Any such statement fails the convergence before a statement runs.
	manualReason string
}

// postgresStorageDisposition decides what the bootstrap does with a planned
// statement. It runs a statement only when the statement adds a table, a
// column, or an index the files declare. A statement that adds a constraint
// to an existing table is the operator's to run: validating it scans the
// table, and it can fail on rows that already break it. Any other statement
// changes or removes an existing object, which the bootstrap leaves alone.
func postgresStorageDisposition(parser ddl.StatementParser, declared map[string]postgresTableExpectations, tc engine.TableChange) (postgresStatementDisposition, error) {
	switch tc.Operation {
	case ddl.StatementCreateTable:
		return postgresStatementDisposition{operation: postgresOpCreateTable}, nil
	case ddl.StatementCreateIndex:
		name, table, _, err := parser.CreateIndex(tc.DDL)
		if err != nil {
			return postgresStatementDisposition{}, fmt.Errorf("read the index a planned storage statement builds on table %q: %w", tc.Table, err)
		}
		disposition := postgresStatementDisposition{operation: postgresOpCreateIndex}
		if !declaresIndex(declared[table], name) {
			disposition.withheldReason = fmt.Sprintf("builds index %q, which no storage schema file declares: the engine plans it to replace a live index whose definition differs, and the bootstrap never replaces an index", name)
		}
		return disposition, nil
	case ddl.StatementAlterTable:
		changes, err := parser.ObjectChanges(tc.DDL)
		if err != nil {
			return postgresStatementDisposition{}, fmt.Errorf("read what a planned storage statement changes on table %q: %w", tc.Table, err)
		}
		switch {
		case onlyAddsColumns(changes):
			return postgresStatementDisposition{operation: postgresOpAddColumn}, nil
		case addsConstraints(changes):
			return postgresStatementDisposition{
				operation:    tc.Operation.String(),
				manualReason: fmt.Sprintf("adds a constraint to storage table %q, which startup never does on its own. Run `%s` on the storage database, then restart", tc.Table, tc.DDL),
			}, nil
		default:
			return postgresStatementDisposition{
				operation:      tc.Operation.String(),
				withheldReason: "changes or removes an object that already exists, and the bootstrap only adds what the storage schema files declare",
			}, nil
		}
	default:
		return postgresStatementDisposition{
			operation:      tc.Operation.String(),
			withheldReason: "removes an object the storage schema files no longer declare, which the bootstrap leaves for the binaries that still read it",
		}, nil
	}
}

// declaresIndex reports whether a table's storage file declares an index
// under this name.
func declaresIndex(expected postgresTableExpectations, name string) bool {
	for _, index := range expected.indexes {
		if index.name == name {
			return true
		}
	}
	return false
}

// onlyAddsColumns reports whether a statement adds columns and does nothing
// else: no constraint or index of its own, and nothing dropped, changed, or
// validated.
func onlyAddsColumns(changes ddl.ObjectChanges) bool {
	if len(changes.Added) == 0 || len(changes.Dropped) > 0 || len(changes.Modified) > 0 ||
		len(changes.Validated) > 0 || len(changes.Unnamed) > 0 {
		return false
	}
	for _, object := range changes.Added {
		if object.Kind != ddl.ObjectColumn {
			return false
		}
	}
	return true
}

// addsConstraints reports whether a statement adds or validates a constraint
// and drops or changes nothing: the additive work onlyAddsColumns leaves out,
// such as the ADD CONSTRAINT and VALIDATE CONSTRAINT steps of a new foreign
// key column.
func addsConstraints(changes ddl.ObjectChanges) bool {
	if len(changes.Dropped) > 0 {
		return false
	}
	// Validating a constraint also records the table as changed. Any other
	// change to the table, or to an object on it, is not additive.
	tableChanges := 0
	for _, object := range changes.Modified {
		if object.Kind != ddl.ObjectTable {
			return false
		}
		tableChanges++
	}
	if tableChanges > len(changes.Validated) {
		return false
	}
	if len(changes.Validated) > 0 || len(changes.Unnamed) > 0 {
		return true
	}
	for _, object := range changes.Added {
		if object.Kind == ddl.ObjectConstraint {
			return true
		}
	}
	return false
}

// nonUniquePostgresIndexes lists the declared unique indexes whose live copy
// is valid but not unique. The engine plans each as a replacement, which the
// bootstrap never runs: making an index unique fails while rows repeat its
// key, and deciding which of those rows to keep is the operator's call.
func nonUniquePostgresIndexes(ctx context.Context, db *sql.DB, tables []string, declared map[string]postgresTableExpectations) ([]StorageSchemaStatement, error) {
	var manual []StorageSchemaStatement
	for _, table := range tables {
		expected := declared[table]
		if !hasUniqueIndex(expected) {
			continue
		}
		live, err := postgresTableIndexes(ctx, db, table)
		if err != nil {
			return nil, err
		}
		for _, index := range expected.indexes {
			existing, present := live[index.name]
			if !index.unique || !present || !existing.valid || existing.unique {
				continue
			}
			manual = append(manual, StorageSchemaStatement{
				Table:     table,
				Operation: postgresOpCreateIndex,
				DDL:       index.ddl,
				Reason: fmt.Sprintf("storage table %q has index %q, which is not unique where the storage schema requires a unique index. Remove any rows that repeat its key, then drop the index so startup rebuilds it as unique",
					table, index.name),
			})
		}
	}
	return manual, nil
}

func hasUniqueIndex(expected postgresTableExpectations) bool {
	for _, index := range expected.indexes {
		if index.unique {
			return true
		}
	}
	return false
}

// refusal returns an error naming every change only an operator can make, or
// nil when there is none. It names them all at once, so an operator sees
// every problem in one restart rather than one per crashloop.
func (p *postgresStorageConvergence) refusal(target postgresStorageTarget) error {
	if len(p.manual) == 0 {
		return nil
	}
	problems := make([]string, 0, len(p.manual))
	for _, statement := range p.manual {
		problems = append(problems, statement.Reason)
	}
	return fmt.Errorf("storage schema on database %q cannot converge without an operator: %s", target.database, strings.Join(problems, "; "))
}

// log writes the plan to the log: every statement the convergence will run,
// every one it needs an operator for, and every one it leaves alone, with why.
func (p *postgresStorageConvergence) log(logger *slog.Logger, target postgresStorageTarget) {
	for _, step := range p.steps {
		tc := step.TableChanges[0]
		logger.Info("storage schema change planned",
			"database", target.database, "table", tc.Table, "operation", tc.Operation, "ddl", tc.DDL)
	}
	for _, statement := range p.manual {
		logger.Warn("storage schema change needs an operator",
			"database", target.database, "table", statement.Table, "ddl", statement.DDL, "reason", statement.Reason)
	}
	for _, statement := range p.withheld {
		logger.Info("storage schema statement left alone; the bootstrap only adds",
			"database", target.database, "table", statement.Table, "ddl", statement.DDL, "reason", statement.Reason)
	}
	for _, warning := range p.warnings {
		logger.Debug("storage schema plan warning",
			"database", target.database, "table", warning.Table, "linter", warning.Linter, "message", warning.Message)
	}
}

// runs turns the plan's statements into convergence runs, one statement each.
// Each run has an identity of its own, which is how the engine tells its
// applies apart for progress and for a cancel.
func (p *postgresStorageConvergence) runs() []storageConvergenceRun {
	runs := make([]storageConvergenceRun, 0, len(p.steps))
	for i, step := range p.steps {
		table := step.TableChanges[0].Table
		runs = append(runs, storageConvergenceRun{
			changes:   []engine.SchemaChange{step},
			table:     table,
			namespace: step.Namespace,
			position:  i + 1,
			runCount:  len(p.steps),
			doneDDL:   i,
			runDDL:    1,
			totalDDL:  len(p.steps),
			resume:    &engine.ResumeState{MigrationContext: fmt.Sprintf("storage-schema-%d-%s", i+1, table)},
		})
	}
	return runs
}

// withholdableFromPlanner lists the undeclared tables the planner can be told
// to leave alone by name. The planner reads its ignore list as a repository's
// ignore_tables config: an entry in slashes is a pattern, and an entry whose
// case-folded name matches a declared table is refused as a contradiction. A
// live table spelled like either, such as public."Settings" beside the storage
// table settings, is a distinct table all the same. It stays off the list, so
// the planner proposes dropping it, and the bootstrap leaves that drop alone
// as it leaves every drop (AV-9).
func withholdableFromPlanner(undeclared, declared []string) []string {
	folded := make(map[string]bool, len(declared))
	for _, table := range declared {
		folded[schema.CaseFoldKey(table)] = true
	}
	withheld := make([]string, 0, len(undeclared))
	for _, table := range undeclared {
		if schema.IsIgnoreTablePattern(table) || folded[schema.CaseFoldKey(table)] {
			continue
		}
		withheld = append(withheld, table)
	}
	return withheld
}

// undeclaredPostgresTables lists the live tables in the storage schema that no
// storage file declares, sorted.
func undeclaredPostgresTables(ctx context.Context, db *sql.DB, declared []string) ([]string, error) {
	rows, err := db.QueryContext(ctx, `
		SELECT table_class.relname
		FROM pg_class AS table_class
		JOIN pg_namespace AS table_namespace ON table_namespace.oid = table_class.relnamespace
		WHERE table_namespace.nspname = current_schema()
		  AND table_class.relkind IN ('r', 'p')`)
	if err != nil {
		return nil, fmt.Errorf("list storage tables: %w", err)
	}
	defer utils.CloseAndLog(rows)

	isDeclared := make(map[string]bool, len(declared))
	for _, table := range declared {
		isDeclared[table] = true
	}
	var undeclared []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, fmt.Errorf("scan storage table name: %w", err)
		}
		if !isDeclared[name] {
			undeclared = append(undeclared, name)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate storage tables: %w", err)
	}
	sort.Strings(undeclared)
	return undeclared, nil
}

// postgresIndexExpectation is one standalone CREATE INDEX statement's
// expectation: an index under this name must exist, and must be unique when
// unique is set. Indexes are matched by name only — column composition is
// not compared, so a same-named index over different columns reads as
// converged.
type postgresIndexExpectation struct {
	name   string
	unique bool
	ddl    string
}

// postgresTableExpectations is the shape one embedded schema file declares
// for its table: the CREATE TABLE statement followed by named standalone
// CREATE INDEX statements.
type postgresTableExpectations struct {
	createTable string
	columns     []string
	indexes     []postgresIndexExpectation
}

// refuseQualifiedRelation refuses a CREATE statement that names a schema on its
// target relation. The convergence resolves every relation through the
// connection's own current schema, so it has no way to act on a qualifier: it
// would run the qualified DDL and then keep checking the unqualified name,
// leaving the table the file is named for missing on every boot.
//
// Refusing is the only safe disposition. Resolving the qualifier would mean
// deciding which of the two relations the file meant, and both readings write
// to a database — one creating a table nobody asked for, the other silently
// converging a different one.
func refuseQualifiedRelation(parser ddl.StatementParser, statement, table, subject string) error {
	qualifier, carried, err := ddl.CreateTargetQualifier(parser, statement)
	if err != nil {
		return fmt.Errorf("read the target relation of the schema file for table %q: %w", table, err)
	}
	if !carried || qualifier == "" {
		return nil
	}
	return fmt.Errorf(
		"schema file for table %q declares %s in schema %q. A storage schema file names its relations unqualified, because the convergence resolves them through the connection's own current schema",
		table, subject, qualifier)
}

// postgresExpectationsFor parses one table's embedded schema file into the
// expectations the drift scan and the shape verification both consume. A
// trailing statement that is not a named standalone CREATE INDEX on the
// file's own table fails closed: the additive convergence could neither
// create nor verify it, so a schema file carrying one would silently stop
// being the source of truth for the live schema.
func postgresExpectationsFor(parser ddl.StatementParser, table, file string) (postgresTableExpectations, error) {
	statements, err := parser.Split(file)
	if err != nil {
		return postgresTableExpectations{}, fmt.Errorf("split schema file for table %q: %w", table, err)
	}
	if len(statements) == 0 {
		return postgresTableExpectations{}, fmt.Errorf("schema file for table %q has no statements", table)
	}
	// The convergence takes a file's table identity from its name, so a file
	// that creates a different relation than it is named for would have every
	// later check — columns, indexes, existence — run against one table while
	// the CREATE TABLE it would run created another. The index check below
	// holds standalone indexes to the same rule; this holds the table itself.
	statementType, created, err := parser.Classify(statements[0])
	if err != nil {
		return postgresTableExpectations{}, fmt.Errorf("classify the first statement of the schema file for table %q: %w", table, err)
	}
	if statementType != ddl.StatementCreateTable {
		return postgresTableExpectations{}, fmt.Errorf("schema file for table %q must begin with CREATE TABLE. It begins with %s", table, statementType)
	}
	if created != table {
		return postgresTableExpectations{}, fmt.Errorf("schema file for table %q declares table %q", table, created)
	}
	// Classify returns the bare relation name by contract, so the comparison
	// above passes for a CREATE TABLE that qualifies its target. The
	// convergence has no such qualifier anywhere: it checks existence, columns
	// and indexes against the connection's current schema, so a qualified
	// CREATE TABLE would create one relation while every later check read
	// another — and the table the file is named for would stay missing.
	if err := refuseQualifiedRelation(parser, statements[0], table, "table "+table); err != nil {
		return postgresTableExpectations{}, err
	}
	columns, err := parser.CreateTableColumns(statements[0])
	if err != nil {
		return postgresTableExpectations{}, fmt.Errorf("extract expected columns for table %q: %w", table, err)
	}
	expectations := postgresTableExpectations{createTable: statements[0], columns: columns}
	for _, statement := range statements[1:] {
		indexName, indexTable, unique, err := parser.CreateIndex(statement)
		if err != nil {
			return postgresTableExpectations{}, fmt.Errorf("extract expected indexes for table %q: %w", table, err)
		}
		if indexName == "" {
			return postgresTableExpectations{}, fmt.Errorf(
				"schema file for table %q contains a statement the additive convergence cannot track: %q. Only named standalone CREATE INDEX statements may follow CREATE TABLE",
				table, statement)
		}
		if indexTable != table {
			return postgresTableExpectations{}, fmt.Errorf("schema file for table %q declares index %q on table %q", table, indexName, indexTable)
		}
		if err := refuseQualifiedRelation(parser, statement, table, fmt.Sprintf("index %s", indexName)); err != nil {
			return postgresTableExpectations{}, err
		}
		expectations.indexes = append(expectations.indexes, postgresIndexExpectation{name: indexName, unique: unique, ddl: statement})
	}
	return expectations, nil
}

// postgresLiveIndexManualReason reports why the live index under an expected
// index's name cannot satisfy that expectation, or "" when it does. A live
// index satisfies a non-unique expectation under either uniqueness, since a
// unique index answers the same reads. Only a valid index counts: the planner
// never uses an invalid index and it may not cover every existing row, so its
// presence says nothing about the reads or the uniqueness the storage schema
// relies on.
//
// pg_index alone cannot tell a failed CREATE INDEX CONCURRENTLY from one that
// is still building — both are indisvalid=false — so the live state carries
// whether a build is in progress and the reason names which situation this
// is: an in-flight build needs no operator action beyond waiting, while a
// failed one is rebuilt by the next convergence once its cause is gone.
func postgresLiveIndexManualReason(expected postgresIndexExpectation, live postgresLiveIndex) string {
	if !live.valid {
		if live.building {
			return "invalid because a CREATE INDEX CONCURRENTLY is still building it. Startup succeeds once that build finishes"
		}
		return "invalid, and no build is visible building it (a build owned by another role is visible only with pg_read_all_stats). Restart SchemaBot so startup rebuilds it, after removing any rows that repeat its key if it is unique"
	}
	if expected.unique && !live.unique {
		return "not unique where the storage schema requires a unique index"
	}
	return ""
}

func verifyAndLogPostgresSchemaShape(ctx context.Context, db *sql.DB, tables []string, files map[string]string, logger *slog.Logger, target postgresStorageTarget) error {
	if err := verifyPostgresSchemaShape(ctx, db, tables, files); err != nil {
		logger.Error("PostgreSQL storage schema shape check failed",
			"dialect", schema.DialectPostgres,
			"database", target.database,
			"schema", target.schema,
			"operation", "verify_storage_shape",
			"error", err,
		)
		return fmt.Errorf("verify PostgreSQL storage schema shape: %w", err)
	}
	return nil
}

// verifyPostgresSchemaShape checks the additive convergence result. Columns
// remain presence-only; type, length, and nullability drift are not detected.
// Indexes are matched by name, validity, and uniqueness only, not column
// composition.
func verifyPostgresSchemaShape(ctx context.Context, db *sql.DB, tables []string, files map[string]string) error {
	parser, err := ddl.ParserForDialect(schema.DialectPostgres)
	if err != nil {
		return fmt.Errorf("select PostgreSQL statement parser: %w", err)
	}
	for _, table := range tables {
		expected, err := postgresExpectationsFor(parser, table, files[table])
		if err != nil {
			return err
		}
		problem, err := postgresTableShapeProblem(ctx, db, table, expected)
		if err != nil {
			return err
		}
		if problem != "" {
			return errors.New(problem)
		}
	}
	return nil
}

// postgresTableShapeProblem describes what the live table lacks of what its
// file declares, or returns "" when it has every declared column and every
// declared index in a usable state. A table that does not exist lacks every
// column. The error is reserved for a failed read.
func postgresTableShapeProblem(ctx context.Context, db *sql.DB, table string, expected postgresTableExpectations) (string, error) {
	existing, err := postgresTableColumns(ctx, db, table)
	if err != nil {
		return "", err
	}
	var missing []string
	for _, column := range expected.columns {
		if !existing[column] {
			missing = append(missing, column)
		}
	}
	if len(missing) > 0 {
		return fmt.Sprintf("storage table %q is missing expected columns: %s", table, strings.Join(missing, ", ")), nil
	}

	existingIndexes, err := postgresTableIndexes(ctx, db, table)
	if err != nil {
		return "", err
	}
	// Each unsatisfied expectation carries its own cause: an absent index
	// and a present-but-unusable one need different operator action, and
	// this error is the only thing the crashloop shows.
	var unsatisfied []string
	for _, index := range expected.indexes {
		live, present := existingIndexes[index.name]
		if !present {
			unsatisfied = append(unsatisfied, index.name+" (missing)")
			continue
		}
		if reason := postgresLiveIndexManualReason(index, live); reason != "" {
			unsatisfied = append(unsatisfied, fmt.Sprintf("%s (%s)", index.name, reason))
		}
	}
	if len(unsatisfied) > 0 {
		return fmt.Sprintf("storage table %q has expected indexes that are missing, invalid, or mismatched: %s", table, strings.Join(unsatisfied, "; ")), nil
	}
	return "", nil
}

func postgresTableColumns(ctx context.Context, db *sql.DB, table string) (map[string]bool, error) {
	rows, err := db.QueryContext(ctx,
		"SELECT column_name FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = $1", table)
	if err != nil {
		return nil, fmt.Errorf("list columns for table %q: %w", table, err)
	}
	defer utils.CloseAndLog(rows)

	existing := make(map[string]bool)
	for rows.Next() {
		var column string
		if err := rows.Scan(&column); err != nil {
			return nil, fmt.Errorf("scan column for table %q: %w", table, err)
		}
		existing[column] = true
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate columns for table %q: %w", table, err)
	}
	return existing, nil
}

// postgresLiveIndex is what the server reports about one live index: whether
// it enforces uniqueness, whether PostgreSQL considers it usable, and whether
// a CREATE INDEX CONCURRENTLY is building it right now. An invalid index
// still occupies its name in pg_index and is still maintained on writes, but
// the planner never consults it and it may not cover every existing row; only
// the in-progress build distinguishes one that will become valid on its own
// from one a failed build abandoned.
type postgresLiveIndex struct {
	unique   bool
	valid    bool
	building bool
}

// postgresTableIndexes returns the table's live indexes keyed by name, with
// each index's in-progress build read from pg_stat_progress_create_index.
// That view hides other roles' sessions from a caller without
// pg_read_all_stats, so a build owned by another role reads as absent; the
// manual reason for that case says so. postgresLiveIndexManualReason decides
// whether a live index satisfies an expectation; this only reports what the
// server shows this session.
func postgresTableIndexes(ctx context.Context, db *sql.DB, table string) (map[string]postgresLiveIndex, error) {
	rows, err := db.QueryContext(ctx, `
		SELECT index_class.relname, index_info.indisunique, index_info.indisvalid,
		       EXISTS (
		           SELECT 1 FROM pg_stat_progress_create_index AS build
		           WHERE build.index_relid = index_info.indexrelid
		       )
		FROM pg_index AS index_info
		JOIN pg_class AS table_class ON table_class.oid = index_info.indrelid
		JOIN pg_namespace AS table_namespace ON table_namespace.oid = table_class.relnamespace
		JOIN pg_class AS index_class ON index_class.oid = index_info.indexrelid
		WHERE table_namespace.nspname = current_schema()
		  AND table_class.relname = $1`, table)
	if err != nil {
		return nil, fmt.Errorf("list indexes for table %q: %w", table, err)
	}
	defer utils.CloseAndLog(rows)

	existing := make(map[string]postgresLiveIndex)
	for rows.Next() {
		var indexName string
		var live postgresLiveIndex
		if err := rows.Scan(&indexName, &live.unique, &live.valid, &live.building); err != nil {
			return nil, fmt.Errorf("scan index for table %q: %w", table, err)
		}
		existing[indexName] = live
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate indexes for table %q: %w", table, err)
	}
	return existing, nil
}

// readEmbeddedPostgresSchemaFiles reads the embedded PostgreSQL schema files,
// returning the sorted table names and a table→file-content map. Each file is
// named after the single storage table it creates — an invariant the
// MySQL↔PostgreSQL schema parity tests pin.
func readEmbeddedPostgresSchemaFiles() ([]string, map[string]string, error) {
	entries, err := schema.PostgresFS.ReadDir("postgres")
	if err != nil {
		return nil, nil, fmt.Errorf("read schema directory: %w", err)
	}
	if len(entries) == 0 {
		return nil, nil, fmt.Errorf("read schema directory: no embedded schema files found in postgres/")
	}

	files := make(map[string]string, len(entries))
	tables := make([]string, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		content, err := schema.PostgresFS.ReadFile("postgres/" + entry.Name())
		if err != nil {
			return nil, nil, fmt.Errorf("read schema file %s: %w", entry.Name(), err)
		}
		table := strings.TrimSuffix(entry.Name(), ".sql")
		files[table] = string(content)
		tables = append(tables, table)
	}
	sort.Strings(tables)
	return tables, files, nil
}

// pooledStorageRefusal is the startup refusal an operator reads when the
// storage connection turns out not to keep one PostgreSQL session. It names
// what SchemaBot loses, why nothing else would have reported it, and the two
// endpoints that fix it, because a pod that refuses to boot has no other
// surface to say it on.
const pooledStorageRefusal = "refusing to bootstrap storage database %q: the storage connection does not keep one PostgreSQL session per connection (%w). " +
	"That is the signature of a transaction-mode connection pooler (PgBouncer pool_mode=transaction, a hosted platform's pooled endpoint, " +
	"or a proxy that has stopped pinning sessions). SchemaBot serializes this bootstrap across pods, and one apply per deployment at runtime, " +
	"with session-scoped advisory locks that such a pooler grants without excluding anyone, so two pods would converge this schema and later " +
	"drive the same apply at once. Point the storage DSN at the database's direct session endpoint (on hosted platforms this is usually the " +
	"standard PostgreSQL port rather than the pooled one), or run the pooler in session pool mode"

// pooledStorageError is the storage refusal for a pooler that the engine,
// rather than the bootstrap's own probe, found while planning or applying.
// The bootstrap's probe is one-sided: it proves a pooler when it sees one,
// but a transaction-mode pooler under light load can keep a client on one
// backend long enough to pass it. The engine checks the same property on its
// own connections, so the operator reads the same refusal, wrapping
// namedlock.ErrNoSessionAffinity, whichever check fires first.
// planStorageSchema asks the engine for the storage schema's plan. A pooler
// the engine finds while planning is the storage refusal, so startup stops
// retrying a DSN that can never hold the bootstrap's lock.
func planStorageSchema(ctx context.Context, eng engine.Engine, database string, req *engine.PlanRequest) (*engine.PlanResult, error) {
	result, err := eng.Plan(ctx, req)
	if postgresengine.IsPooledTargetRefusal(err) {
		return nil, pooledStorageError(database, err)
	}
	if err != nil {
		return nil, fmt.Errorf("plan storage schema on database %q: %w", database, err)
	}
	return result, nil
}

// applyStorageConvergenceRuns applies the storage schema's runs in order. A
// pooler the engine finds while it applies one is the storage refusal, as it
// is when found while planning.
func applyStorageConvergenceRuns(ctx context.Context, eng engine.Engine, dsn, database string, runs []storageConvergenceRun, o ensureSchemaOptions, logger *slog.Logger) error {
	for _, run := range runs {
		if err := applyStorageConvergenceRun(ctx, eng, dsn, run, o, logger); err != nil {
			if postgresengine.IsPooledTargetRefusal(err) {
				return pooledStorageError(database, err)
			}
			return err
		}
	}
	return nil
}

func pooledStorageError(database string, cause error) error {
	return fmt.Errorf(pooledStorageRefusal, database, fmt.Errorf("%w: %w", namedlock.ErrNoSessionAffinity, cause))
}

// sessionAffinityVerifier is implemented by a locker that can prove, on a
// given pool, that the session its locks live on is the session its caller
// keeps reaching. A locker without the method cannot make that claim, so the
// bootstrap refuses it rather than assume it.
type sessionAffinityVerifier interface {
	VerifySessionAffinity(ctx context.Context, db *sql.DB) error
}

// verifyStorageSessionAffinity refuses to bootstrap PostgreSQL storage over a
// connection whose session does not survive a transaction. SchemaBot has no
// second mechanism behind the advisory lock: converging storage without it
// means two pods executing DDL against the same database, and the runtime
// locks that keep one apply per deployment fail the same way, so an operator
// who lands on a pooled connection string gets a startup refusal naming the
// fix rather than silence.
func verifyStorageSessionAffinity(ctx context.Context, db *sql.DB, locker namedlock.Locker, database string) error {
	verifier, ok := locker.(sessionAffinityVerifier)
	if !ok {
		return fmt.Errorf("storage locker %T cannot verify that its advisory locks hold one PostgreSQL session. Refusing to bootstrap storage database %q without cross-instance exclusion", locker, database)
	}
	if err := verifier.VerifySessionAffinity(ctx, db); err != nil {
		if errors.Is(err, namedlock.ErrNoSessionAffinity) {
			return fmt.Errorf(pooledStorageRefusal, database, err)
		}
		return fmt.Errorf("verify storage session affinity for database %q: %w", database, err)
	}
	return nil
}

// acquirePostgresEnsureSchemaLock acquires a session-scoped advisory lock to
// serialize EnsureSchema across pods, mirroring acquireMySQLEnsureSchemaLock
// for the PostgreSQL bootstrap flow. It opens a dedicated *sql.DB whose pool
// is closed before returning, so closing the returned connection terminates
// the underlying session and releases the advisory lock — returning the
// connection to a shared pool would leave the session (and the lock) alive.
// Callers hand the connection to releaseEnsureSchemaLock, which releases the
// lock explicitly before that close so the release has an answer to report.
//
// The connection also runs with statement_timeout explicitly disabled.
// Acquiring the lock means blocking inside SELECT pg_advisory_lock() until the
// leader finishes its bootstrap — up to the convergence's whole budget, which
// is the wait this call is handed. A statement budget shorter than that wait,
// whether SchemaBot's own or one the platform imposed at the role or database
// level, would cancel a trailing pod's legitimate queue and fail its startup
// while the leader was still converging normally. Disabling the budget is not
// an unbounded wait: the wait is bounded
// server-side by the lock_timeout namedlock scopes to the acquisition, and
// client-side by ctx.
func acquirePostgresEnsureSchemaLock(ctx context.Context, dsn string, logger *slog.Logger, locker namedlock.Locker, wait time.Duration) (*sql.Conn, error) {
	db, err := postgresconn.Open(dsn, postgresconn.WithStatementTimeout(0))
	if err != nil {
		return nil, fmt.Errorf("open database: %w", err)
	}
	defer utils.CloseAndLog(db)

	// Advisory locks are per-session, so we need a dedicated connection.
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, fmt.Errorf("get connection: %w", err)
	}

	// Wait up to this convergence's whole budget for the lock — a trailing pod
	// must outwait the leader's table creation, after which it re-checks and
	// finds every table present. A pod waits out a boot; it does not wait out an
	// operator's longer convergence, whose budget is its own and larger.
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

// missingPostgresTables returns the storage tables from want that do not
// exist in the connection's current schema, in want's order.
func missingPostgresTables(ctx context.Context, db *sql.DB, want []string) ([]string, error) {
	rows, err := db.QueryContext(ctx,
		"SELECT table_name FROM information_schema.tables WHERE table_schema = current_schema() AND table_type = 'BASE TABLE'")
	if err != nil {
		return nil, fmt.Errorf("list storage tables: %w", err)
	}
	defer utils.CloseAndLog(rows)

	existing := make(map[string]bool)
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, fmt.Errorf("scan table name: %w", err)
		}
		existing[name] = true
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate storage tables: %w", err)
	}

	var missing []string
	for _, table := range want {
		if !existing[table] {
			missing = append(missing, table)
		}
	}
	return missing, nil
}
