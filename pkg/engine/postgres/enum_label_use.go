package postgres

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/block/pg-sprite/pkg/plan"
	"github.com/block/pg-sprite/pkg/statement"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/block/schemabot/pkg/engine"
)

// planWithAddedLabels plans a table against the live enum types and, only
// when that plan fails, against the enum types this plan adds labels to, as
// those additions leave them. The planner stands a type with added labels in
// for the live one, and that stand-in is a different type: a foreign key to a
// live table's column of the type, or a function, operator, or cast declared
// on the live type, does not bind to it. Planning against the live type first
// keeps every table that does not name a new label exactly as a plan without
// label additions plans it. When both plans fail because the table names an
// added label the second plan cannot use, the table is refused with the step
// that fixes it (see refuseAddedLabelUse). Otherwise the live plan's error is
// the one returned, since it is the one the table gets in any other plan.
func planWithAddedLabels(ctx context.Context, pool *pgxpool.Pool, database, namespace, filename string, desired statement.DesiredSchema, reach *foreignKeyReachReader, alteredEnumTypes []statement.DesiredEnumType, newTables []statement.DesiredSchema) (plan.Report, string, error) {
	report, table, err := planPostgresDefinition(ctx, pool, namespace, desired, reach, nil, nil, newTables)
	if err == nil || len(alteredEnumTypes) == 0 {
		return report, table, err
	}
	withLabels, table, labelErr := planPostgresDefinition(ctx, pool, namespace, desired, reach, nil, alteredEnumTypes, newTables)
	if labelErr != nil {
		if refusal := refuseAddedLabelUse(namespace, filename, desired, alteredEnumTypes, err, labelErr); refusal != nil {
			slog.Info("PostgreSQL plan blocks a table that uses a label the same plan adds but does not plan against the type as the plan leaves it; planning the other files",
				"database", database, "namespace", namespace, "file", filename, "table", desired.Table(), "error", err, "with_added_labels_error", labelErr)
			return report, table, refusal
		}
		slog.Debug("PostgreSQL table fails its plan against the live enum types and against the labels this plan adds; keeping the live plan's error",
			"database", database, "namespace", namespace, "file", filename, "table", desired.Table(), "error", err, "with_added_labels_error", labelErr)
		return report, table, err
	}
	slog.Info("PostgreSQL plan changes a table that names a label the same plan adds; the labels are added first",
		"database", database, "namespace", namespace, "file", filename, "table", table)
	return withLabels, table, nil
}

// rowSecurityLabelUseMessage is the file problem for a table with row-level
// security whose change names a label this plan adds to one or more enum
// types. Such a table is planned against each type as it is now, so the
// label lands first and the table change follows in a later change.
func rowSecurityLabelUseMessage(table string, types []string) string {
	names := make([]string, len(types))
	for i, name := range types {
		names[i] = "`" + name + "`"
	}
	if len(names) == 1 {
		return fmt.Sprintf("`%s` uses a label this change adds to the enum %s. A table with row-level security is planned against the enum as it is now, so apply %s first, then this table.",
			table, names[0], names[0])
	}
	list := strings.Join(names[:len(names)-1], ", ") + " and " + names[len(names)-1]
	return fmt.Sprintf("`%s` uses labels this change adds to the enums %s. A table with row-level security is planned against each enum as it is now, so apply them first, then this table.",
		table, list)
}

// enumTypesWithUsedLabels returns the enum types this plan adds labels to
// whose new labels a table's definition needs, so a table file whose plan
// failed can be refused with the step that fixes it. It runs only after the
// table's own plan failed: a type is needed when the definition plans with
// every type the plan adds labels to but fails without that one. It returns
// none when the definition plans without them, or fails even with them,
// since the table's own error then names the cause.
func enumTypesWithUsedLabels(ctx context.Context, pool *pgxpool.Pool, namespace string, definition statement.DesiredSchema, reach *foreignKeyReachReader, newEnumTypes, alteredEnumTypes []statement.DesiredEnumType) []string {
	if len(alteredEnumTypes) == 0 {
		return nil
	}
	if _, _, err := planPostgresDefinition(ctx, pool, namespace, definition, reach, newEnumTypes, alteredEnumTypes, nil); err != nil {
		slog.Debug("PostgreSQL table fails its plan even with the labels this plan adds; its own error names the cause",
			"namespace", namespace, "table", definition.Table(), "error", err)
		return nil
	}
	return enumTypesNeeded(alteredEnumTypes, func(altered []statement.DesiredEnumType) error {
		_, _, err := planPostgresDefinition(ctx, pool, namespace, definition, reach, newEnumTypes, altered, nil)
		return err
	}, func(name string, err error) {
		slog.Debug("PostgreSQL table needs a label this plan adds to an enum type",
			"namespace", namespace, "table", definition.Table(), "enum_type", name, "error", err)
	})
}

// refuseRowSecurityLabelUse returns the refusal for a file with row-level
// security whose plan failed because its table names a label this plan adds
// to an enum type, or nil when the failure has another cause. The refusal is
// a problem of that file, so the plan still adds the labels and plans the
// other files.
func refuseRowSecurityLabelUse(ctx context.Context, pool *pgxpool.Pool, database, namespace, filename string, definition statement.DesiredSchema, reach *foreignKeyReachReader, newEnumTypes, alteredEnumTypes []statement.DesiredEnumType) error {
	used := enumTypesWithUsedLabels(ctx, pool, namespace, definition, reach, newEnumTypes, alteredEnumTypes)
	if len(used) == 0 {
		return nil
	}
	slog.Info("PostgreSQL plan blocks a table with row-level security that uses a label the same plan adds; planning the other files",
		"database", database, "namespace", namespace, "file", filename, "table", definition.Table(), "enum_types", used)
	problems := []engine.PlanProblem{{File: namespace + "/" + filename, Message: rowSecurityLabelUseMessage(definition.Table(), used)}}
	cause := fmt.Errorf("plan PostgreSQL table %q with row-level security: it uses labels this plan adds to %v", definition.Table(), used)
	return &engine.PlanRefusedError{Err: &engine.PlanProblemsError{Problems: problems, Causes: []error{cause}}, Problems: problems}
}

// sqlstateInvalidTextRepresentation is the SQLSTATE PostgreSQL raises for a
// label its enum type does not carry.
const sqlstateInvalidTextRepresentation = "22P02"

// sqlstateDatatypeMismatch is the SQLSTATE PostgreSQL raises for a foreign
// key whose column types cannot be compared.
const sqlstateDatatypeMismatch = "42804"

// refuseAddedLabelUse returns the file problem for a table whose plan
// against the live enum types failed on a label the type lacks, and whose
// plan against the labels this plan adds failed for another reason, or nil
// when the failures have another cause. The table names a label the plan
// adds, so the file is correct as written; the second plan fails because the
// planner stands a different type in for the live one, which, for one, a
// foreign key to a live column of the type cannot reference. A label the
// file misspells fails both plans the same way and keeps its own error.
//
// The cause is read from the two plans' SQLSTATEs. pg-sprite knows when a
// listed type cannot bind a key or a function; a typed error from
// diffplan.Plan saying so would retire this inference.
func refuseAddedLabelUse(namespace, filename string, desired statement.DesiredSchema, alteredEnumTypes []statement.DesiredEnumType, liveErr, labelErr error) error {
	if sqlstate(liveErr) != sqlstateInvalidTextRepresentation || sqlstate(labelErr) == sqlstateInvalidTextRepresentation {
		return nil
	}
	types := alteredTypesUsed(namespace, desired, alteredEnumTypes)
	if len(types) == 0 {
		return nil
	}
	message := addedLabelUseMessage(desired.Table(), types, sqlstate(labelErr) == sqlstateDatatypeMismatch)
	problems := []engine.PlanProblem{{File: namespace + "/" + filename, Message: message}}
	cause := fmt.Errorf("plan PostgreSQL table %q against the labels this plan adds to %v: %w", desired.Table(), types, labelErr)
	return &addedLabelUseError{refused: &engine.PlanRefusedError{Err: &engine.PlanProblemsError{Problems: problems, Causes: []error{cause}}, Problems: problems}}
}

// addedLabelUseError is refuseAddedLabelUse's refusal: a file problem, so
// the plan lists the table under Cannot apply with its file and plans the
// other files. It is a type of its own so the caller collects it as worded
// here, rather than rewording the server error it carries as its cause.
type addedLabelUseError struct {
	refused *engine.PlanRefusedError
}

func (e *addedLabelUseError) Error() string { return e.refused.Error() }

func (e *addedLabelUseError) Unwrap() error { return e.refused }

// addedLabelUseMessage is the file problem for a table that uses a label
// this plan adds to the enum types and cannot be planned with them in one
// change. foreignKey says the table's foreign key is why.
func addedLabelUseMessage(table string, types []string, foreignKey bool) string {
	names := backtickList(types)
	subject := "the enum " + names
	first := names
	if len(types) > 1 {
		subject = "the enums " + names
		first = "them"
	}
	if foreignKey {
		return fmt.Sprintf("`%s` uses a label this change adds to %s, and its foreign key references a column of that type. SchemaBot can't plan both in one change. Apply %s first, then this table.",
			table, subject, first)
	}
	return fmt.Sprintf("`%s` uses a label this change adds to %s, and SchemaBot can't plan the table against that type as this change leaves it. Apply %s first, then this table.",
		table, subject, first)
}

// alteredTypesUsed returns the enum types this plan adds labels to that the
// table's columns are declared with, in the order the plan lists them.
func alteredTypesUsed(namespace string, desired statement.DesiredSchema, alteredEnumTypes []statement.DesiredEnumType) []string {
	declared := map[string]bool{}
	for _, column := range desired.ColumnTypes() {
		if column.Schema == "" || column.Schema == namespace {
			declared[column.Name] = true
		}
	}
	var used []string
	for _, enumType := range alteredEnumTypes {
		if declared[enumType.Name()] {
			used = append(used, enumType.Name())
		}
	}
	return used
}

// sqlstate is the SQLSTATE of the server error err carries, or "" when it
// carries none.
func sqlstate(err error) string {
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok {
		return pgErr.Code
	}
	return ""
}
