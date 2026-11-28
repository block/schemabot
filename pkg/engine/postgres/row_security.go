package postgres

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/block/pg-sprite/pkg/diffplan"
	"github.com/block/pg-sprite/pkg/executor"
	"github.com/block/pg-sprite/pkg/plan"
	"github.com/block/pg-sprite/pkg/schemadiff"
	"github.com/block/pg-sprite/pkg/statement"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/block/schemabot/pkg/engine"
)

// Table-only definitions use the ordinary planner. Managed RLS definitions
// are handled separately as atomic operations before reaching this function.
// INV: RV-4 — refuse unsupported changes before apply admission.
func planPostgresDefinition(ctx context.Context, pool *pgxpool.Pool, namespace string, desired statement.DesiredSchema) (plan.Report, string, error) {
	// Table-only declarations manage structure, not row security. This keeps
	// existing files and pre-RLS rollback baselines compatible; the ordinary
	// planner leaves live policies and settings unchanged.
	report, err := diffplan.Plan(ctx, pool, diffplan.Request{Schema: namespace, Desired: desired})
	if err != nil {
		return plan.Report{}, desired.Table(), fmt.Errorf("plan PostgreSQL table %q: %w%s", desired.Table(), err, referencedTableRemedy(err))
	}
	return report, desired.Table(), nil
}

// planRowSecurityTableDefinition plans a file that declares row security
// when the live table's row security already matches it: the report changes
// only the table definition, so its statements run as in-place DDL that
// leaves the policies and settings as they are. matched is false when the
// row security differs or the table does not exist yet; either one is
// planned as a single row security operation instead. A table change the
// planner refuses keeps its own error.
func planRowSecurityTableDefinition(ctx context.Context, pool *pgxpool.Pool, namespace string, desired statement.DesiredWithRowSecurity) (report plan.Report, matched bool, err error) {
	report, err = diffplan.PlanWithRowSecurity(ctx, pool, namespace, desired)
	var review *diffplan.RowSecurityReviewRequired
	switch {
	case err == nil:
		return report, true, nil
	case errors.As(err, &review):
		slog.Debug("PostgreSQL row security differs from the schema file; planning it as one row security operation",
			"namespace", namespace, "table", desired.Table())
		return plan.Report{}, false, nil
	case errors.Is(err, schemadiff.ErrTableNotFound):
		slog.Debug("PostgreSQL table declared with row security does not exist; planning its creation as one row security operation",
			"namespace", namespace, "table", desired.Table())
		return plan.Report{}, false, nil
	default:
		return plan.Report{}, false, fmt.Errorf("plan PostgreSQL table %q: %w%s", desired.Table(), err, referencedTableRemedy(err))
	}
}

// plannerRefusal reports a planner's decline of the declared schema as a plan
// refusal. A planner reads the target as well as the files, so its errors mix
// declines with failures of the connection or the role, and only the declines
// are refusals. pg-sprite names each decline with a sentinel: a shape the
// planner refuses while it builds the table (a partition or inheritance
// declaration, a constraint repeated within one file, an expression whose text
// never settles), a change no ALTER can converge, a foreign key to a table the
// target lacks, a statement of the file the server rejects while the planner
// builds the table on its scratch schema (a duplicate name, a type with no
// operator class for its index, a column that does not exist), policies that
// read each other back, and the parser's own
// refusals when a planner reaches them. Each is fixed by editing the schema
// files. Any other failure, such as a lost connection or a missing privilege,
// is returned as it came. A file the parser does not admit never reaches a
// planner: parseSchemaFiles refuses it first.
//
// pg-sprite keeps the closed set of these refusals in its migrate package,
// which also carries its schema change runner, so the sentinels are named here
// until a lighter pg-sprite package exports a predicate over that set.
func plannerRefusal(err error) error {
	if code, ok := desiredStatementRaisedByCode(err); ok {
		return &engine.PlanRefusedError{Err: engine.OperatorErrorf(err,
			"code on the database, such as an event trigger, raised SQLSTATE %s while SchemaBot planned a statement of the schema file in a schema named %s<suffix>; its message is in the server log. Have the code allow DDL in a schema whose name starts with %s, then plan again",
			code, scratchSchemaPrefix, scratchSchemaPrefix)}
	}
	switch {
	case errors.Is(err, statement.ErrMultipleCreateTables),
		errors.Is(err, statement.ErrDisallowedStatement),
		errors.Is(err, statement.ErrDesiredPartitions),
		errors.Is(err, statement.ErrEnumTypeAlone),
		errors.Is(err, statement.ErrEnumLabel),
		errors.Is(err, schemadiff.ErrDesiredPartitionOf),
		errors.Is(err, schemadiff.ErrDesiredInherits),
		errors.Is(err, schemadiff.ErrDesiredConstraintMerged),
		errors.Is(err, schemadiff.ErrExpressionUnsettled),
		errors.Is(err, schemadiff.ErrUnsupportedChange),
		errors.Is(err, schemadiff.ErrReferencedTableNotFound),
		errors.Is(err, schemadiff.ErrDesiredStatementRejected),
		errors.Is(err, executor.ErrPolicyRecursion),
		errors.As(err, new(*removedRowSecurityError)):
		return &engine.PlanRefusedError{Err: err}
	}
	return err
}

// desiredStatementRaisedByCode returns the SQLSTATE of a rejected statement
// of the schema file that code on the database raised rather than the
// server itself, and whether err is one. The server reports where such an
// error was raised, as the function and line that raised it, and leaves
// that context empty for an error it raises running the statement. The
// raised message is written by the target's owners and can carry anything,
// so the refusal renders SchemaBot's own text and the message stays in the
// cause, which only the server log records. A raise with P0001 or P0004 is
// refused before the planner's error reaches here (databaseCodeRefusal);
// this covers any other SQLSTATE code chose to raise.
func desiredStatementRaisedByCode(err error) (string, bool) {
	if !errors.Is(err, schemadiff.ErrDesiredStatementRejected) {
		return "", false
	}
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return "", false
	}
	if pgErr.Where == "" {
		return "", false
	}
	return pgErr.Code, true
}

// referencedTableRemedy names the fix for a foreign key the planner cannot
// bind. The planner copies each referenced table's shape from the live
// database, so the referenced table must already exist on the target: a
// schema file that creates it in the same plan does not help. The planning
// role must also hold SELECT and REFERENCES on it. It returns an empty
// string for every other failure.
func referencedTableRemedy(err error) string {
	switch {
	case errors.Is(err, schemadiff.ErrReferencedTableNotFound):
		return "; a foreign key can reference only a table that already exists on the target, so apply the referenced table first, then add the foreign key to the file in a later change"
	case errors.Is(err, schemadiff.ErrReferencedTableNotReadable):
		return "; grant the planning role SELECT on the referenced table, then re-plan"
	case errors.Is(err, schemadiff.ErrReferencedTableNotReferenceable):
		return "; grant the planning role REFERENCES on the referenced table, then re-plan"
	}
	return ""
}
