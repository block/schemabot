package postgres

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"

	"github.com/block/pg-sprite/pkg/executor"
	"github.com/block/pg-sprite/pkg/preflight"
	"github.com/block/pg-sprite/pkg/progress"
	pgstatement "github.com/block/pg-sprite/pkg/statement"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/schema"
)

// newObjectSetForApply admits a planned set of new objects: the enum types
// and new tables a plan creates in one transaction, and the columns of those
// types it adds to existing tables. ok is false when the DDL
// does not start with CREATE TYPE, so the caller admits it by its other
// shapes. DDL that starts with CREATE TYPE and is not an admitted set is an
// error naming why, since no other planned shape starts that way.
func newObjectSetForApply(req *engine.ApplyRequest, tc engine.TableChange) (change nativeApply, ok bool, err error) {
	parser, err := ddl.ParserForDialect(schema.DialectPostgres)
	if err != nil {
		return nativeApply{}, false, fmt.Errorf("select PostgreSQL statement parser: %w", err)
	}
	set, isSet, err := ddl.ReadNewObjectSet(parser, tc.DDL)
	if err != nil {
		return nativeApply{}, false, fmt.Errorf("apply PostgreSQL table %q: read the planned set of new objects: %w", tc.Table, err)
	}
	if !isSet {
		slog.Debug("PostgreSQL apply admission reads the planned DDL as another shape than a set of new objects",
			"database", req.Database, "table", tc.Table)
		return nativeApply{}, false, nil
	}
	namespace := req.Changes[0].Namespace
	if err := plannedSchemaMatchesTarget(set.Statements, namespace); err != nil {
		return nativeApply{}, false, fmt.Errorf("apply PostgreSQL table %q: %w", tc.Table, err)
	}
	for _, table := range newObjectSetTables(set) {
		tier, err := preflight.RequiredTier(table)
		if err != nil {
			return nativeApply{}, false, fmt.Errorf("apply PostgreSQL table %q: SchemaBot's PostgreSQL support does not execute this statement shape yet", tc.Table)
		}
		if err := ensureGreenfieldCreateTier(tc.Table, tier); err != nil {
			return nativeApply{}, false, fmt.Errorf("apply PostgreSQL table %q: %w", tc.Table, err)
		}
	}
	for i, statement := range set.Statements {
		if set.StatementType(i) != ddl.StatementAlterTable {
			continue
		}
		if _, err := preflight.RequiredTier([]string{statement}); err != nil {
			return nativeApply{}, false, fmt.Errorf("apply PostgreSQL table %q: SchemaBot's PostgreSQL support does not execute this statement shape yet", tc.Table)
		}
	}
	slog.Info("PostgreSQL apply admits a set of new objects created in one transaction",
		"database", req.Database, "namespace", namespace, "table", tc.Table, "enum_types", set.Types, "tables", set.Tables, "altered_tables", set.Alters)
	return nativeApply{
		database:     req.Database,
		namespace:    namespace,
		table:        tc.Table,
		sql:          tc.DDL,
		steps:        len(set.Statements),
		newObjectSet: true,
	}, true, nil
}

// newObjectSetTables splits a set's table statements into one slice per
// table: its CREATE TABLE, then its indexes.
func newObjectSetTables(set ddl.NewObjectSet) [][]string {
	var tables [][]string
	for i, statement := range set.Statements {
		switch set.StatementType(i) {
		case ddl.StatementCreateTable:
			tables = append(tables, []string{statement})
		case ddl.StatementCreateIndex:
			tables[len(tables)-1] = append(tables[len(tables)-1], statement)
		}
	}
	return tables
}

// executeNewObjectSet creates a set of new objects in one transaction. The
// role's right to create in the schema, as the configured table owner when
// there is one, every name's absence, and each existing table the set
// alters are proven in the session that executes, because what held at plan
// time proves nothing now. pg-sprite then creates the types and tables, adds
// the columns to the existing tables, reads each new object back before it
// commits, and rolls back the whole set if any statement fails, so a failure
// leaves the schema as the plan found it.
func executeNewObjectSet(ctx context.Context, pool *pgxpool.Pool, change nativeApply, tracker *progress.Tracker, tableOwner string) error {
	parser, err := ddl.ParserForDialect(schema.DialectPostgres)
	if err != nil {
		return fmt.Errorf("select PostgreSQL statement parser: %w", err)
	}
	parsed, err := ddl.ParseNewObjectSet(parser, change.sql)
	if err != nil {
		return fmt.Errorf("parse the planned set of new objects named after table %q: %w", change.table, err)
	}
	// The plan resolved the files' unqualified names against the target's
	// extension schemas, so the create resolves them against the same ones.
	if err := confirmExtensionSchemasUnchanged(ctx, pool, change.namespace, change.table, change.extensionSchemas); err != nil {
		return fmt.Errorf("create the new objects with table %q: %w", change.table, err)
	}
	role, err := preflight.CheckCreatePrivilegesAs(ctx, pool, change.namespace, tableOwner)
	if err != nil {
		return fmt.Errorf("check creation access in PostgreSQL schema %q: %w", change.namespace, err)
	}
	set := executor.CreateSet{Role: role}
	for i, statement := range parsed.Statements {
		if parsed.StatementType(i) != ddl.StatementCreateType {
			continue
		}
		st, err := pgstatement.ParseOne(statement)
		if err != nil {
			return fmt.Errorf("parse planned create of enum type %q: %w", parsed.Types[len(set.Types)], err)
		}
		absent, err := preflight.CheckTypeAbsent(ctx, pool, role.Schema(), st.EnumType().Name)
		if err != nil {
			return &enumTypeError{create: true, typeName: st.EnumType().Name,
				err: fmt.Errorf("verify enum type %q.%q is absent: %w", change.namespace, st.EnumType().Name, err)}
		}
		set.Types = append(set.Types, executor.CreateSetType{Absent: absent, Statement: st})
	}
	for i, statements := range newObjectSetTables(parsed) {
		table := parsed.Tables[i]
		desired, err := plannedDesiredTable(table, statements, change.extensionSchemas)
		if err != nil {
			return err
		}
		absent, err := preflight.CheckTableAbsent(ctx, pool, change.namespace, table)
		if err != nil {
			return fmt.Errorf("verify PostgreSQL table %q is absent: %w", table, err)
		}
		set.Tables = append(set.Tables, executor.CreateSetTable{Absent: absent, Desired: desired})
	}
	for i, statement := range parsed.Statements {
		if parsed.StatementType(i) != ddl.StatementAlterTable {
			continue
		}
		table := parsed.Alters[len(set.Alters)]
		st, err := pgstatement.ParseOne(statement)
		if err != nil {
			return fmt.Errorf("parse planned change of PostgreSQL table %q: %w", table, err)
		}
		// The table is proven without a size limit: pg-sprite proves, before
		// the set runs, that every column it adds is a catalog-only change,
		// which costs the same on a table of any size, and refuses the set
		// otherwise. The plan exempts the same proven additions from its size
		// gate, so a plan that passed is not refused here for the table's size.
		live, err := preflight.CheckTable(ctx, pool, change.namespace, table, preflight.NoSizeLimit)
		if err != nil {
			return fmt.Errorf("verify PostgreSQL table %q before adding its columns: %w", table, err)
		}
		set.Alters = append(set.Alters, executor.CreateSetAlter{Table: live, Statement: st})
	}
	reviewed, err := reviewedNewObjectSetStatements(change.namespace, set, parsed.Tables)
	if err != nil {
		return fmt.Errorf("create the new objects with table %q: %w", change.table, err)
	}
	// The set waits outside the lock queue on the live tables its foreign
	// keys reference, then runs one transaction, so a cancel during that
	// wait ends the apply with nothing created. The gate against the stored
	// plan is the table-order comparison in reviewedNewObjectSetStatements:
	// pg-sprite orders a set from its desired files alone, so the reviewed
	// statements follow from the reviewed tables. Passing them binds the
	// run to that sequence; it is not a second comparison with the plan.
	change.markSingleTransactionStep()
	if _, err := executor.ExecuteReviewedCreateSetWithProgress(ctx, pool, set, reviewed, executor.Budget{
		LockTimeout: optimisticLockTimeout, StatementTimeout: optimisticStatementLimit,
	}, executor.DefaultRetryPolicy(), tracker); err != nil {
		return fmt.Errorf("create enum types %v and tables %v and add columns to tables %v in PostgreSQL schema %q in one transaction: %w", parsed.Types, parsed.Tables, parsed.Alters, change.namespace, err)
	}
	return nil
}

// reviewedNewObjectSetStatements returns the statements set runs, in the
// order the plan showed them. The plan lists the tables in the order
// pg-sprite runs them, and the changes to existing tables after them in the
// order it gave them, so a set whose tables pg-sprite would now run in
// another order is refused before any DDL rather than run in an order no one
// reviewed.
func reviewedNewObjectSetStatements(namespace string, set executor.CreateSet, reviewedTables []string) ([]string, error) {
	types := make([]pgstatement.Statement, 0, len(set.Types))
	for _, typ := range set.Types {
		types = append(types, typ.Statement)
	}
	tables := make([]pgstatement.DesiredSchema, 0, len(set.Tables))
	for _, table := range set.Tables {
		tables = append(tables, table.Desired)
	}
	alters := make([]pgstatement.Statement, 0, len(set.Alters))
	for _, alter := range set.Alters {
		alters = append(alters, alter.Statement)
	}
	planned, err := executor.PlanCreateSetWithAlters(namespace, types, tables, alters)
	if err != nil {
		return nil, fmt.Errorf("order the set of new objects in schema %q: %w", namespace, err)
	}
	if !slices.Equal(planned.Tables, reviewedTables) {
		return nil, fmt.Errorf("%w: the set creates its tables in the order %v, not the reviewed %v",
			executor.ErrCreateSetPlanChanged, planned.Tables, reviewedTables)
	}
	return planned.Statements, nil
}

// plannedDesiredTable reads one planned table's statements back into the
// desired-schema form the executor takes. The planned statements arrive
// schema-qualified; the desired-schema contract wants the unqualified form
// and the executor pins the schema from the absence proof instead.
func plannedDesiredTable(table string, statements []string, extensionSchemas []string) (pgstatement.DesiredSchema, error) {
	unqualified := make([]string, len(statements))
	for i, statement := range statements {
		var err error
		unqualified[i], err = pgstatement.Qualify(statement, "")
		if err != nil {
			return pgstatement.DesiredSchema{}, fmt.Errorf("render planned create statement %d for table %q in unqualified form: %w", i+1, table, err)
		}
	}
	desired, err := pgstatement.ParseDesired(strings.Join(unqualified, ";\n"))
	if err != nil {
		return pgstatement.DesiredSchema{}, fmt.Errorf("parse planned CREATE TABLE for table %q: %w", table, err)
	}
	desired, err = desired.WithExtensionSchemas(extensionSchemas...)
	if err != nil {
		return pgstatement.DesiredSchema{}, fmt.Errorf("create table %q: resolve against extension schemas %v: %w", table, extensionSchemas, err)
	}
	return desired, nil
}
