package postgres

import (
	"context"
	"fmt"

	"github.com/block/pg-sprite/pkg/statement"
	"github.com/jackc/pgx/v5/pgxpool"
)

// extensionSchemasQuery lists, in search order, the schemas on the session's
// own search_path that hold an installed extension, leaving out the
// namespace being planned, public, and the system schemas. current_schemas
// resolves "$user" and drops a schema that does not exist, so it is the path
// the target's own sessions search. Only a schema holding an extension is
// listed, so a file's unqualified name can reach an extension's type,
// function or operator class, but never a table or function in another
// application schema.
const extensionSchemasQuery = `
SELECT n.nspname
FROM pg_catalog.unnest(pg_catalog.current_schemas(false)) WITH ORDINALITY AS path(name, position)
JOIN pg_catalog.pg_namespace n ON n.nspname = path.name
WHERE n.nspname <> $1
  AND n.nspname <> 'public'
  AND n.nspname <> 'information_schema'
  AND n.nspname NOT LIKE 'pg\_%'
  AND EXISTS (SELECT FROM pg_catalog.pg_extension e WHERE e.extnamespace = n.oid)
ORDER BY path.position`

// targetExtensionSchemas returns the schemas a desired file's unqualified
// names also resolve against on this target: the extension schemas its own
// search_path reaches, after namespace and public. A database laid out with
// its extensions in their own schema, on a search_path such as
// "$user", public, extensions, accepts `extra hstore` from psql, so the plan
// and the apply resolve the name the same way. pg-sprite searches these
// schemas after namespace and public, so they never shadow a name the file
// already resolves.
func targetExtensionSchemas(ctx context.Context, pool *pgxpool.Pool, namespace string) ([]string, error) {
	rows, err := pool.Query(ctx, extensionSchemasQuery, namespace)
	if err != nil {
		return nil, fmt.Errorf("read the extension schemas on the target's search_path: %w", err)
	}
	defer rows.Close()
	var schemas []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, fmt.Errorf("read an extension schema on the target's search_path: %w", err)
		}
		schemas = append(schemas, name)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read the extension schemas on the target's search_path: %w", err)
	}
	return schemas, nil
}

// withTargetExtensionSchemas returns desired resolving its unqualified names
// against the target's extension schemas as well, the way the target does.
// Plan and apply both build the desired table through it, so a name resolves
// to the same object in the plan and in the apply.
func withTargetExtensionSchemas(ctx context.Context, pool *pgxpool.Pool, namespace string, desired statement.DesiredSchema) (statement.DesiredSchema, error) {
	schemas, err := targetExtensionSchemas(ctx, pool, namespace)
	if err != nil || len(schemas) == 0 {
		return desired, err
	}
	widened, err := desired.WithExtensionSchemas(schemas...)
	if err != nil {
		return desired, fmt.Errorf("resolve table %q against extension schemas %v: %w", desired.Table(), schemas, err)
	}
	return widened, nil
}

// withTargetExtensionSchemasRLS is withTargetExtensionSchemas for a file that
// declares row security.
func withTargetExtensionSchemasRLS(ctx context.Context, pool *pgxpool.Pool, namespace string, desired statement.DesiredWithRowSecurity) (statement.DesiredWithRowSecurity, error) {
	schemas, err := targetExtensionSchemas(ctx, pool, namespace)
	if err != nil || len(schemas) == 0 {
		return desired, err
	}
	widened, err := desired.WithExtensionSchemas(schemas...)
	if err != nil {
		return desired, fmt.Errorf("resolve table %q against extension schemas %v: %w", desired.Table(), schemas, err)
	}
	return widened, nil
}
