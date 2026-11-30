package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/block/schemabot/pkg/engine"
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

// extensionSchemasMetadataKey records, on each change a table file plans,
// the extension schemas the plan resolved the file's unqualified names
// against, in search order. An apply that rebuilds the table from its file,
// a new table or a row security change, resolves the names the same way.
const extensionSchemasMetadataKey = "postgres_extension_schemas"

// recordExtensionSchemas records schemas on every change. A plan that
// resolved against no extension schema records nothing.
func recordExtensionSchemas(changes []engine.TableChange, schemas []string) error {
	if len(schemas) == 0 {
		return nil
	}
	encoded, err := json.Marshal(schemas)
	if err != nil {
		return fmt.Errorf("encode the extension schemas %v: %w", schemas, err)
	}
	for i := range changes {
		if changes[i].Metadata == nil {
			changes[i].Metadata = map[string]string{}
		}
		changes[i].Metadata[extensionSchemasMetadataKey] = string(encoded)
	}
	return nil
}

// plannedExtensionSchemas returns the extension schemas the plan recorded
// for tc, or none when it recorded none.
func plannedExtensionSchemas(tc engine.TableChange) ([]string, error) {
	encoded, ok := tc.Metadata[extensionSchemasMetadataKey]
	if !ok {
		return nil, nil
	}
	var schemas []string
	if err := json.Unmarshal([]byte(encoded), &schemas); err != nil {
		return nil, fmt.Errorf("read the extension schemas the plan recorded for table %q: %w", tc.Table, err)
	}
	return schemas, nil
}

// confirmExtensionSchemasUnchanged refuses an apply when the target's
// extension schemas differ from the ones the plan resolved the file against.
// The reviewed SQL is the same either way, but a schema added, removed or
// reordered can change which object an unqualified name binds to, so the
// apply stops and the operator re-plans.
func confirmExtensionSchemasUnchanged(ctx context.Context, pool *pgxpool.Pool, namespace, table string, planned []string) error {
	live, err := targetExtensionSchemas(ctx, pool, namespace)
	if err != nil {
		return err
	}
	if !slices.Equal(live, planned) {
		return &extensionSchemasChangedError{table: table, planned: planned, live: live}
	}
	return nil
}

// extensionSchemasChangedError is an apply refused because the target's
// extension schemas differ from the plan's. A retry meets the same path, so
// the apply ends at once and the operator re-plans.
type extensionSchemasChangedError struct {
	table         string
	planned, live []string
}

func (e *extensionSchemasChangedError) Error() string {
	return fmt.Sprintf("the plan resolved table %q's unqualified names against the extension schemas %s, but the target's search_path now reaches %s; re-plan so the review covers how the names resolve",
		e.table, schemaList(e.planned), schemaList(e.live))
}

// schemaList renders schemas for an operator message.
func schemaList(schemas []string) string {
	if len(schemas) == 0 {
		return "(none)"
	}
	return strings.Join(schemas, ", ")
}
