package postgres

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/block/schemabot/pkg/engine"
)

// refuseNewEnumTypeName refuses an enum type the plan would create under a
// name that cannot be its own. A table's row type takes the table's name, so
// a table another file declares in the namespace cannot share the name: the
// type's create commits first, and the table's create then fails, leaving the
// type behind. A type of that name in a schema the namespace's files also
// resolve unqualified names against would be shadowed: the create runs before
// the namespace's table changes, so a table file that names the type
// unqualified would bind to the new type instead of the one it was reviewed
// against. pg-sprite already refuses a name a live table or other type holds
// in the namespace itself.
func refuseNewEnumTypeName(ctx context.Context, pool *pgxpool.Pool, database, namespace, filename, typeName string, declaredTables map[string]string, resolvedSchemas []string) error {
	if tableFile, ok := declaredTables[typeName]; ok {
		slog.Info("PostgreSQL plan refuses an enum type that shares its name with a table the same change declares",
			"database", database, "namespace", namespace, "file", filename, "enum_type", typeName, "table_file", tableFile)
		return &engine.PlanRefusedError{Err: &engine.OperatorMessage{Message: fmt.Sprintf(
			"`%s` is declared as an enum type in `%s` and as a table in `%s`. A table's row type takes its name, so the two cannot share it. Rename one of them.",
			typeName, filename, tableFile)}}
	}
	shadowed, err := typeSchemaOnPath(ctx, pool, typeName, resolvedSchemas)
	if err != nil {
		return fmt.Errorf("check whether enum type %q in namespace %q shadows a type of the same name: %w", typeName, namespace, err)
	}
	if shadowed == "" {
		return nil
	}
	slog.Info("PostgreSQL plan refuses an enum type that would shadow a type of the same name the namespace's files resolve against",
		"database", database, "namespace", namespace, "file", filename, "enum_type", typeName, "shadowed_schema", shadowed)
	return &engine.PlanRefusedError{Err: &engine.OperatorMessage{Message: fmt.Sprintf(
		"`%s` already names a type in schema `%s`, which this namespace's files also resolve names against. Creating `%s.%s` would change which type `%s` means in a table file. Rename the new type.",
		typeName, shadowed, namespace, typeName, typeName)}}
}

// typeSchemaOnPath returns the first of schemas, in order, that holds a type
// named typeName, or "" when none does.
func typeSchemaOnPath(ctx context.Context, pool *pgxpool.Pool, typeName string, schemas []string) (string, error) {
	if len(schemas) == 0 {
		return "", nil
	}
	var schema string
	err := pool.QueryRow(ctx, `
SELECT n.nspname
FROM pg_catalog.pg_type t
JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace
WHERE t.typname = $1 AND n.nspname = ANY($2)
ORDER BY pg_catalog.array_position($2, n.nspname)
LIMIT 1`, typeName, schemas).Scan(&schema)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return schema, nil
}

// unqualifiedNameSchemas returns the schemas other than namespace that a
// namespace's files resolve unqualified names against, in search order:
// public, then the target's extension schemas.
func unqualifiedNameSchemas(namespace string, extensions []string) []string {
	var schemas []string
	if namespace != "public" {
		schemas = append(schemas, "public")
	}
	return append(schemas, extensions...)
}
