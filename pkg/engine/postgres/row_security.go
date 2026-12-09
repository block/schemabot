package postgres

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/block/pg-sprite/pkg/diffplan"
	"github.com/block/pg-sprite/pkg/executor"
	"github.com/block/pg-sprite/pkg/plan"
	"github.com/block/pg-sprite/pkg/preflight"
	"github.com/block/pg-sprite/pkg/schemadiff"
	"github.com/block/pg-sprite/pkg/statement"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/ui"
)

// Table-only definitions use the ordinary planner. Managed RLS definitions
// are handled separately as atomic operations before reaching this function.
// newEnumTypes are the enum types the same plan creates, which the planner
// creates on its scratch schema first so a column of one binds to it.
// alteredEnumTypes are the enum types the same plan adds labels to, which
// the planner creates on its scratch schema with the labels added, so a
// default, index predicate, or CHECK that names a new label binds to it.
// The plan's label additions lead the namespace and each commits before the
// table changes run, as PostgreSQL requires before a new label can be used.
// A caller passes them only after the plan against the live types failed
// (see planWithAddedLabels).
// INV: RV-4 — refuse unsupported changes before apply admission.
func planPostgresDefinition(ctx context.Context, pool *pgxpool.Pool, namespace string, desired statement.DesiredSchema, reachReader *foreignKeyReachReader, newEnumTypes, alteredEnumTypes []statement.DesiredEnumType, newTables []statement.DesiredSchema) (plan.Report, string, error) {
	reach, err := reachReader.read(ctx)
	if err != nil {
		return plan.Report{}, desired.Table(), fmt.Errorf("plan PostgreSQL table %q: %w", desired.Table(), err)
	}
	if err := reach.refuseUnreachable(namespace, desired); err != nil {
		return plan.Report{}, desired.Table(), fmt.Errorf("plan PostgreSQL table %q: %w%s", desired.Table(), err, referencedTableRemedy(err))
	}
	// Table-only declarations manage structure, not row security. This keeps
	// existing files and pre-RLS rollback baselines compatible; the ordinary
	// planner leaves live policies and settings unchanged.
	report, err := diffplan.Plan(ctx, pool, diffplan.Request{Schema: namespace, Desired: desired, ForeignKeySchemas: reach.schemas(), NewEnumTypes: newEnumTypes, AlteredEnumTypes: alteredEnumTypes, NewTables: newTables})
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
// target lacks or a schema the plan may not reach (see foreignKeyReach), a
// statement of the file the server rejects while the planner
// builds the table on its scratch schema (a duplicate name, a type with no
// operator class for its index, a column that does not exist), policies that
// read each other back, and the parser's own
// refusals when a planner reaches them. Each is fixed by editing the schema
// files. A grant the planner proves missing, such as CREATE on the database
// for the scratch schema, is refused too, naming the GRANT to run, and so is
// any other privilege the planning role lacks on the target: see
// planningPrivilegeRefusal. Any other failure, such as a lost connection, is
// returned as it came. A file the parser does not admit never reaches a
// planner: parseSchemaFiles refuses it first.
//
// pg-sprite keeps the closed set of these refusals in its migrate package,
// which also carries its schema change runner, so the sentinels are named here
// until a lighter pg-sprite package exports a predicate over that set.
//
// object names the refused file's object with its kind, such as `table "users"`
// or `enum type "status"`, for a refusal that has to say which it is.
func plannerRefusal(namespace, filename, object string, err error) error {
	if privilegeErr, ok := errors.AsType[*preflight.PrivilegeError](err); ok {
		slog.Info("PostgreSQL plan refused: the connected role lacks a grant planning needs",
			"namespace", namespace, "file", filename,
			"tier", privilegeErr.Tier, "check", privilegeErr.Check, "error", err)
		// The GRANT is the fix, and no retry can succeed without it. The
		// planner's own text names a pg-sprite document, so the refusal is
		// worded here.
		message := fmt.Sprintf("the database role SchemaBot connects as lacks a grant planning needs. Run `%s`, then plan again", privilegeErr.Grant)
		if privilegeErr.Hint != "" {
			message += ". " + ui.CapitalizeFirst(privilegeErr.Hint)
		}
		return &engine.PlanRefusedError{Err: &engine.OperatorMessage{Message: message, Err: err}}
	}
	wrapped := fmt.Errorf("plan PostgreSQL schema in %q/%q: %w", namespace, filename, err)
	if rejected, ok := errors.AsType[*schemadiff.DesiredStatementError](err); ok && rejected.Err != nil {
		// The server's answer names the fault in the file, so it is listed as
		// a problem of that file, as a refusal of the parse is, and the
		// planner's wraps stay in the cause for the server log.
		slog.Info("PostgreSQL plan refused: the server rejected a statement of a schema file",
			"namespace", namespace, "file", filename, "statement", rejected.Statement, "error", wrapped)
		problems := []engine.PlanProblem{rejectedStatementProblem(namespace+"/"+filename, rejected)}
		return &engine.PlanRefusedError{Err: &engine.PlanProblemsError{Problems: problems, Causes: []error{wrapped}}, Problems: problems}
	}
	if unsupported, ok := errors.AsType[*schemadiff.UnsupportedChangeError](err); ok {
		// A change the diff does not derive is fixed in the file or on the
		// target, as the refusal says, so it is listed as a problem of that
		// file, and the planner's wraps stay in the cause for the server log.
		slog.Info("PostgreSQL plan refused: the planner does not derive a change a schema file asks for",
			"namespace", namespace, "file", filename, "cause", unsupported.Cause, "error", wrapped)
		problems := []engine.PlanProblem{unsupportedChangeProblem(namespace+"/"+filename, unsupported)}
		return &engine.PlanRefusedError{Err: &engine.PlanProblemsError{Problems: problems, Causes: []error{wrapped}}, Problems: problems}
	}
	if errors.Is(err, preflight.ErrSchemaNotFound) {
		// The planner checks the schema before it plans a new table, and
		// before it orders the new tables a file's foreign keys reach. A
		// schema the target lacks is supplied before anything is planned in
		// it, and it does not change how a file in another schema plans, so
		// it is listed as a problem of the file and the other files plan.
		slog.Info("PostgreSQL plan refused: the schema a schema file's table would go in does not exist on the target",
			"namespace", namespace, "file", filename, "error", wrapped)
		problems := []engine.PlanProblem{{File: namespace + "/" + filename, Message: missingSchemaMessage(namespace, object)}}
		return &engine.PlanRefusedError{Err: &engine.PlanProblemsError{Problems: problems, Causes: []error{wrapped}}, Problems: problems}
	}
	if message, ok := rowSecurityFileMessage(err); ok {
		// A file's row security that cannot be planned as written is fixed
		// in that file, and it does not change how another file plans, so it
		// is listed as a problem of that file and the other files plan.
		slog.Info("PostgreSQL plan refused: a schema file's row security cannot be planned as written",
			"namespace", namespace, "file", filename, "error", wrapped)
		problems := []engine.PlanProblem{{File: namespace + "/" + filename, Message: message}}
		return &engine.PlanRefusedError{Err: &engine.PlanProblemsError{Problems: problems, Causes: []error{wrapped}}, Problems: problems}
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
		errors.Is(err, schemadiff.ErrForeignKeySchemaNotAllowed),
		errors.Is(err, statement.ErrForeignKeyIntoSystemSchema),
		errors.Is(err, errForeignKeyIntoManagedNamespace),
		errors.Is(err, errForeignKeyIntoReservedSchema),
		errors.Is(err, errForeignKeyIntoMissingSchema),
		errors.Is(err, schemadiff.ErrDesiredStatementRejected),
		errors.Is(err, schemadiff.ErrNonExtensionObject),
		errors.Is(err, executor.ErrPolicyRecursion):
		return &engine.PlanRefusedError{Err: wrapped}
	}
	if refusal := planningPrivilegeRefusal(namespace, filename, wrapped); refusal != nil {
		return &engine.PlanRefusedError{Err: refusal}
	}
	return wrapped
}

// missingSchemaMessage is the text of a refusal of a file whose object, named
// with its kind as the blocked reasons name it, would go in a schema the target
// does not have.
func missingSchemaMessage(namespace, object string) string {
	return fmt.Sprintf("the schema %s that would hold %s does not exist on the target. Create the schema first", quoteName(namespace), object)
}

// rowSecurityFileMessage is the text of a refusal of a file's row security
// as written: a table shape the row security path cannot manage, a file that
// changes the row security and the table together, or a file that stops
// declaring row security SchemaBot applied. Each names the table and what to
// change in its own words. It follows the file's name mid-sentence, so it
// keeps its lower case and only gains a period.
func rowSecurityFileMessage(err error) (string, bool) {
	var message string
	if shape, ok := errors.AsType[*rowSecurityShapeError](err); ok {
		message = shape.Error()
	} else if mixed, ok := errors.AsType[*mixedRowSecurityChangeError](err); ok {
		message = mixed.Error()
	} else if removed, ok := errors.AsType[*removedRowSecurityError](err); ok {
		message = removed.Error()
	} else {
		return "", false
	}
	if !strings.HasSuffix(message, ".") {
		message += "."
	}
	return message, true
}

// planningPrivilegeError is a schema file the planning role cannot plan for
// want of a privilege on the target. Planning again fails the same way until
// the grant is made, so it is a refusal about the target rather than the
// files, and its text ends in the grant to make.
type planningPrivilegeError struct {
	text string
	err  error
}

func (e *planningPrivilegeError) Error() string { return e.text }
func (e *planningPrivilegeError) Unwrap() error { return e.err }

// planningPrivilegeRefusal returns the refusal for a plan that failed on a
// privilege the planning role lacks, or nil for any other failure. A privilege
// pg-sprite checked itself never reaches it: plannerRefusal words that one from
// the PrivilegeError's GRANT. A foreign key's referenced table names the
// privilege it needs. Otherwise the server's insufficient_privilege message
// names the object, and
// the refusal says to grant the privilege it names or to remove what needs it:
// the scratch build also runs the file's own statement, so a clause the role
// may not use, such as a tablespace it cannot create in, raises the same code.
//
// The text leads with the remedy and ends with the file, so a renderer that
// clamps it loses the context before the GRANT. It carries the server's
// message alone, never the wrapped chain: a connection error's text names the
// login, host, and address it dialed, which the operator-facing refusal must
// not show. The full chain goes to the server log.
func planningPrivilegeRefusal(namespace, filename string, wrapped error) *planningPrivilegeError {
	var text string
	if ref, ok := referencedTablePrivilege(wrapped); ok {
		text = fmt.Sprintf("grant SchemaBot's role %s on the table a foreign key references, then re-plan: %s (", ref.privilege, ref.message)
		if ref.sqlstate != "" {
			text += "SQLSTATE " + ref.sqlstate + "; "
		}
		text += fmt.Sprintf("file %q/%q)", namespace, filename)
	} else if denied, ok := errors.AsType[*pgconn.PgError](wrapped); ok && denied.Code == sqlstateInsufficientPrivilege {
		text = fmt.Sprintf("grant SchemaBot's role the privilege this error names, or remove what needs it from the file, then re-plan: %s (SQLSTATE %s; file %q/%q)", denied.Message, denied.Code, namespace, filename)
	} else {
		return nil
	}
	slog.Warn("PostgreSQL plan refused: the planning role lacks a privilege on the target",
		"namespace", namespace,
		"file", filename,
		"error", wrapped)
	return &planningPrivilegeError{text: text, err: wrapped}
}

// referencedTableGrant is a privilege the planning role lacks on a table a
// foreign key references, with the message that names the table.
type referencedTableGrant struct {
	// privilege is SELECT or REFERENCES.
	privilege string
	// message is the server's when the server refused the read, and
	// pg-sprite's own error otherwise, without the context the engine
	// wrapped around it.
	message string
	// sqlstate is the server's code, empty when pg-sprite checked the
	// privilege itself.
	sqlstate string
}

// referencedTablePrivilege returns the grant a foreign key's referenced table
// needs, and false for any other failure.
func referencedTablePrivilege(err error) (referencedTableGrant, bool) {
	switch {
	case errors.Is(err, schemadiff.ErrReferencedTableNotReadable):
		if denied, ok := errors.AsType[*pgconn.PgError](err); ok {
			return referencedTableGrant{privilege: "SELECT", message: denied.Message, sqlstate: denied.Code}, true
		}
		return referencedTableGrant{privilege: "SELECT", message: sentinelCause(err, schemadiff.ErrReferencedTableNotReadable).Error()}, true
	case errors.Is(err, schemadiff.ErrReferencedTableNotReferenceable):
		return referencedTableGrant{privilege: "REFERENCES", message: sentinelCause(err, schemadiff.ErrReferencedTableNotReferenceable).Error()}, true
	}
	return referencedTableGrant{}, false
}

// sentinelCause returns the error in err's chain that wraps sentinel most
// directly: the error the planner returned, carrying its detail, with none of
// the context the engine wrapped around it. The walk follows single wraps
// and stops above the sentinel, which wraps nothing.
func sentinelCause(err, sentinel error) error {
	cause := err
	for next := errors.Unwrap(cause); next != nil && errors.Unwrap(next) != nil && errors.Is(next, sentinel); next = errors.Unwrap(cause) {
		cause = next
	}
	return cause
}

// referencedTableRemedy names the fix for a foreign key that references a
// table the target does not have and no other file of the namespace creates.
// The planner copies each referenced table's shape from the live database or,
// for a table the same plan creates, from that table's file. It returns an empty string for every other failure; a referenced table the
// planning role cannot read or reference is a planning privilege refusal,
// which leads with the grant (see planningPrivilegeRefusal).
func referencedTableRemedy(err error) string {
	if errors.Is(err, schemadiff.ErrReferencedTableNotFound) {
		return ". A foreign key can reference a table on the target or a new table another file in this namespace declares, so add a schema file for the referenced table"
	}
	return ""
}
