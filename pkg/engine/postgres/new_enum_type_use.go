package postgres

import (
	"context"
	"fmt"
	"log/slog"
	"strings"

	pgplan "github.com/block/pg-sprite/pkg/plan"
	"github.com/block/pg-sprite/pkg/statement"
	"github.com/jackc/pgx/v5/pgxpool"
)

// newEnumTypeUseError refuses a table that uses an enum type the same plan
// creates when the two cannot be created in one transaction: the table
// already exists, declares row security, or does not plan as one create. The
// apply commits those changes on their own, so a table change that failed
// after the type's create would leave the type behind. The type is applied
// first and the table follows in a later change.
type newEnumTypeUseError struct {
	table string
	types []string
}

func (e *newEnumTypeUseError) Error() string {
	names := make([]string, len(e.types))
	for i, name := range e.types {
		names[i] = "`" + name + "`"
	}
	if len(names) == 1 {
		return fmt.Sprintf("`%s` uses the enum %s, which this change also creates. Apply %s first, then this table.", e.table, names[0], names[0])
	}
	list := strings.Join(names[:len(names)-1], ", ") + " and " + names[len(names)-1]
	return fmt.Sprintf("`%s` uses the enums %s, which this change also creates. Apply them first, then this table.", e.table, list)
}

// newEnumTypesUsed returns the enum types this plan creates that a table's
// definition needs, so a table file whose plan failed can be refused with the
// step that fixes it. It runs only after the table's own plan failed: a type
// is needed when the definition plans with every new type but fails without
// that one. It returns none when the definition plans without the new types,
// or fails even with them, since the table's own error then names the cause.
func newEnumTypesUsed(ctx context.Context, pool *pgxpool.Pool, namespace string, definition statement.DesiredSchema, reach *foreignKeyReachReader, newEnumTypes []statement.DesiredEnumType, newTables []statement.DesiredSchema) []string {
	if len(newEnumTypes) == 0 {
		return nil
	}
	if _, _, err := planPostgresDefinition(ctx, pool, namespace, definition, reach, newEnumTypes, newTables); err != nil {
		slog.Debug("PostgreSQL table fails its plan even with the enum types this plan creates; its own error names the cause",
			"namespace", namespace, "table", definition.Table(), "error", err)
		return nil
	}
	var used []string
	for i, candidate := range newEnumTypes {
		others := make([]statement.DesiredEnumType, 0, len(newEnumTypes)-1)
		others = append(others, newEnumTypes[:i]...)
		others = append(others, newEnumTypes[i+1:]...)
		if _, _, err := planPostgresDefinition(ctx, pool, namespace, definition, reach, others, newTables); err != nil {
			slog.Debug("PostgreSQL table needs an enum type this plan creates",
				"namespace", namespace, "table", definition.Table(), "enum_type", candidate.Name(), "error", err)
			used = append(used, candidate.Name())
		}
	}
	return used
}

// refuseNewEnumTypeUse returns the refusal for a table file whose plan failed
// because its table uses an enum type the same plan creates, or nil when the
// failure has another cause.
func refuseNewEnumTypeUse(ctx context.Context, pool *pgxpool.Pool, database, namespace, filename string, definition statement.DesiredSchema, reach *foreignKeyReachReader, newEnumTypes []statement.DesiredEnumType) error {
	used := newEnumTypesUsed(ctx, pool, namespace, definition, reach, newEnumTypes, nil)
	if len(used) == 0 {
		return nil
	}
	slog.Info("PostgreSQL plan refuses a table that uses an enum type the same plan creates; planning the other files to list every such table",
		"database", database, "namespace", namespace, "file", filename, "table", definition.Table(), "enum_types", used)
	return &newEnumTypeUseError{table: definition.Table(), types: used}
}

// plannedWithNewEnumTypes is a new table planned with the enum types this
// plan creates, which it uses.
type plannedWithNewEnumTypes struct {
	report pgplan.Report
	table  string
	types  []string
}

// planWithNewEnumTypes plans a table file whose plan failed, with the enum
// types this plan creates. A new table that uses some of them is planned with
// them, so the plan creates the table and those types in one transaction. A
// table that already exists is refused instead, naming the types to apply
// first. It returns neither when the table uses none of the new types, so
// the caller refuses the file with its own planner error.
func planWithNewEnumTypes(ctx context.Context, pool *pgxpool.Pool, database, namespace, filename string, definition statement.DesiredSchema, reach *foreignKeyReachReader, newEnumTypes []statement.DesiredEnumType, newTables []statement.DesiredSchema) (*plannedWithNewEnumTypes, error, error) {
	used := newEnumTypesUsed(ctx, pool, namespace, definition, reach, newEnumTypes, newTables)
	if len(used) == 0 {
		return nil, nil, nil
	}
	report, table, err := planPostgresDefinition(ctx, pool, namespace, definition, reach, newEnumTypes, newTables)
	if err != nil {
		return nil, nil, fmt.Errorf("plan PostgreSQL table %q in namespace %q with the enum types this plan creates: %w", definition.Table(), namespace, err)
	}
	if !isGreenfieldTable(report) {
		slog.Info("PostgreSQL plan refuses an existing table that uses an enum type the same plan creates; planning the other files to list every such table",
			"database", database, "namespace", namespace, "file", filename, "table", table, "enum_types", used)
		return nil, &newEnumTypeUseError{table: table, types: used}, nil
	}
	slog.Info("PostgreSQL plan creates a new table with the enum types it uses in one transaction",
		"database", database, "namespace", namespace, "file", filename, "table", table, "enum_types", used)
	return &plannedWithNewEnumTypes{report: report, table: table, types: used}, nil, nil
}
