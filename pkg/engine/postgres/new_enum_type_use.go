package postgres

import (
	"context"
	"fmt"
	"log/slog"
	"strings"

	"github.com/block/pg-sprite/pkg/statement"
	"github.com/jackc/pgx/v5/pgxpool"
)

// newEnumTypeUseError refuses a table that uses an enum type the same plan
// creates. The apply commits each change on its own, so a table change that
// failed after the type's create would leave the type behind. Until the new
// objects in a change can be created together, the type is applied first and
// the table follows in a later change.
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
func newEnumTypesUsed(ctx context.Context, pool *pgxpool.Pool, namespace string, definition statement.DesiredSchema, reach *foreignKeyReachReader, newEnumTypes []statement.DesiredEnumType) []string {
	if len(newEnumTypes) == 0 {
		return nil
	}
	if _, _, err := planPostgresDefinition(ctx, pool, namespace, definition, reach, newEnumTypes); err != nil {
		slog.Debug("PostgreSQL table fails its plan even with the enum types this plan creates; its own error names the cause",
			"namespace", namespace, "table", definition.Table(), "error", err)
		return nil
	}
	var used []string
	for i, candidate := range newEnumTypes {
		others := make([]statement.DesiredEnumType, 0, len(newEnumTypes)-1)
		others = append(others, newEnumTypes[:i]...)
		others = append(others, newEnumTypes[i+1:]...)
		if _, _, err := planPostgresDefinition(ctx, pool, namespace, definition, reach, others); err != nil {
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
	used := newEnumTypesUsed(ctx, pool, namespace, definition, reach, newEnumTypes)
	if len(used) == 0 {
		return nil
	}
	slog.Info("PostgreSQL plan refuses a table that uses an enum type the same plan creates; planning the other files to list every such table",
		"database", database, "namespace", namespace, "file", filename, "table", definition.Table(), "enum_types", used)
	return &newEnumTypeUseError{table: definition.Table(), types: used}
}
