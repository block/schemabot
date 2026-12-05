package postgres

import (
	"context"
	"fmt"
	"log/slog"
	"strings"

	"github.com/block/pg-sprite/pkg/plan"
	"github.com/block/pg-sprite/pkg/statement"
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
// label additions plans it. When both plans fail, the live plan's error is
// the one returned, since it is the one the table gets in any other plan.
func planWithAddedLabels(ctx context.Context, pool *pgxpool.Pool, database, namespace, filename string, desired statement.DesiredSchema, reach *foreignKeyReachReader, alteredEnumTypes []statement.DesiredEnumType, newTables []statement.DesiredSchema) (plan.Report, string, error) {
	report, table, err := planPostgresDefinition(ctx, pool, namespace, desired, reach, nil, nil, newTables)
	if err == nil || len(alteredEnumTypes) == 0 {
		return report, table, err
	}
	withLabels, table, labelErr := planPostgresDefinition(ctx, pool, namespace, desired, reach, nil, alteredEnumTypes, newTables)
	if labelErr != nil {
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
	var used []string
	for i, candidate := range alteredEnumTypes {
		others := make([]statement.DesiredEnumType, 0, len(alteredEnumTypes)-1)
		others = append(others, alteredEnumTypes[:i]...)
		others = append(others, alteredEnumTypes[i+1:]...)
		if _, _, err := planPostgresDefinition(ctx, pool, namespace, definition, reach, newEnumTypes, others, nil); err != nil {
			slog.Debug("PostgreSQL table needs a label this plan adds to an enum type",
				"namespace", namespace, "table", definition.Table(), "enum_type", candidate.Name(), "error", err)
			used = append(used, candidate.Name())
		}
	}
	return used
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
