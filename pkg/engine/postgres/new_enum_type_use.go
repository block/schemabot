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
// creates when the two cannot run in one transaction: a new table that
// declares row security or does not plan as one create, or an existing table
// whose change does more than add plain columns of the new types. The apply
// commits those changes on their own, so a table change that failed after the
// type's create would leave the type behind. The type is applied first and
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

func (e *newEnumTypeUseError) refusedTables() []string { return []string{e.table} }

// newEnumTypesUsed returns the enum types this plan creates that a table's
// definition needs, so a table file whose plan failed can be refused with the
// step that fixes it, and the types this plan adds labels to that the table
// is planned with. It runs only after the table's own plan failed: a type is
// needed when the definition plans with every new type but fails without that
// one. The table is planned against the live enum types first, and against
// the types with the labels this plan adds only when that fails, since the
// planner stands a different type in for each altered one: a foreign key or a
// function bound to the live type would not bind to it. It returns none when
// the definition plans without the new types, or fails even with them, since
// the table's own error then names the cause.
func newEnumTypesUsed(ctx context.Context, pool *pgxpool.Pool, namespace string, definition statement.DesiredSchema, reach *foreignKeyReachReader, newEnumTypes, alteredEnumTypes []statement.DesiredEnumType, newTables []statement.DesiredSchema) ([]string, []statement.DesiredEnumType) {
	if len(newEnumTypes) == 0 {
		return nil, nil
	}
	planWith := func(created, altered []statement.DesiredEnumType) error {
		_, _, err := planPostgresDefinition(ctx, pool, namespace, definition, reach, created, altered, newTables)
		return err
	}
	altered, err := liveFirstAlteredEnumTypes(alteredEnumTypes, func(altered []statement.DesiredEnumType) error {
		return planWith(newEnumTypes, altered)
	})
	if err != nil {
		slog.Debug("PostgreSQL table fails its plan even with the enum types this plan creates; its own error names the cause",
			"namespace", namespace, "table", definition.Table(), "error", err)
		return nil, nil
	}
	used := enumTypesNeeded(newEnumTypes, func(created []statement.DesiredEnumType) error {
		return planWith(created, altered)
	}, func(name string, err error) {
		slog.Debug("PostgreSQL table needs an enum type this plan creates",
			"namespace", namespace, "table", definition.Table(), "enum_type", name, "error", err)
	})
	return used, altered
}

// liveFirstAlteredEnumTypes returns the types this plan adds labels to that
// a table must be planned with: none when plan succeeds against the live
// enum types, or every one when it succeeds only with the labels added. It
// returns the live plan's error when both fail, since that is the error the
// table gets in a plan that adds no label.
func liveFirstAlteredEnumTypes(alteredEnumTypes []statement.DesiredEnumType, plan func([]statement.DesiredEnumType) error) ([]statement.DesiredEnumType, error) {
	liveErr := plan(nil)
	if liveErr == nil || len(alteredEnumTypes) == 0 {
		return nil, liveErr
	}
	if err := plan(alteredEnumTypes); err != nil {
		return nil, liveErr
	}
	return alteredEnumTypes, nil
}

// enumTypesNeeded returns the candidates a table cannot plan without, in
// their order: plan, given every candidate but one, fails. The caller has
// already seen plan succeed with every candidate. needed is called with each
// candidate found and the error its absence caused.
func enumTypesNeeded(candidates []statement.DesiredEnumType, plan func([]statement.DesiredEnumType) error, needed func(name string, err error)) []string {
	var used []string
	for i, candidate := range candidates {
		others := make([]statement.DesiredEnumType, 0, len(candidates)-1)
		others = append(others, candidates[:i]...)
		others = append(others, candidates[i+1:]...)
		if err := plan(others); err != nil {
			needed(candidate.Name(), err)
			used = append(used, candidate.Name())
		}
	}
	return used
}

// refuseNewEnumTypeUse returns the refusal for a table file whose plan failed
// because its table uses an enum type the same plan creates, or nil when the
// failure has another cause.
func refuseNewEnumTypeUse(ctx context.Context, pool *pgxpool.Pool, database, namespace, filename string, definition statement.DesiredSchema, reach *foreignKeyReachReader, newEnumTypes, alteredEnumTypes []statement.DesiredEnumType) error {
	used, _ := newEnumTypesUsed(ctx, pool, namespace, definition, reach, newEnumTypes, alteredEnumTypes, nil)
	if len(used) == 0 {
		return nil
	}
	slog.Info("PostgreSQL plan refuses a table that uses an enum type the same plan creates; planning the other files to list every such table",
		"database", database, "namespace", namespace, "file", filename, "table", definition.Table(), "enum_types", used)
	return &newEnumTypeUseError{table: definition.Table(), types: used}
}

// plannedWithNewEnumTypes is a table planned with the enum types this plan
// creates, which it uses.
type plannedWithNewEnumTypes struct {
	report pgplan.Report
	table  string
	types  []string
}

// planWithNewEnumTypes plans a table file whose plan failed, with the enum
// types this plan creates. A table that uses some of them is planned with
// them, so the plan can run the table's change and those types' creates in
// one transaction: a new table's create, or an existing table's added
// columns. It returns no plan when the table uses none of the new types, so
// the caller refuses the file with its own planner error.
func planWithNewEnumTypes(ctx context.Context, pool *pgxpool.Pool, database, namespace, filename string, definition statement.DesiredSchema, reach *foreignKeyReachReader, newEnumTypes, alteredEnumTypes []statement.DesiredEnumType, newTables []statement.DesiredSchema) (*plannedWithNewEnumTypes, error) {
	used, altered := newEnumTypesUsed(ctx, pool, namespace, definition, reach, newEnumTypes, alteredEnumTypes, newTables)
	if len(used) == 0 {
		return nil, nil
	}
	report, table, err := planPostgresDefinition(ctx, pool, namespace, definition, reach, newEnumTypes, altered, newTables)
	if err != nil {
		return nil, fmt.Errorf("plan PostgreSQL table %q in namespace %q with the enum types this plan creates: %w", definition.Table(), namespace, err)
	}
	slog.Info("PostgreSQL plan changes a table with the enum types it uses in one transaction",
		"database", database, "namespace", namespace, "file", filename, "table", table, "enum_types", used, "existing_table", !isGreenfieldTable(report))
	return &plannedWithNewEnumTypes{report: report, table: table, types: used}, nil
}
