package pendingdrops

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"

	"github.com/block/spirit/pkg/utils"
)

// ListPostgres returns every copy in a PostgreSQL database's quarantine,
// newest first, paired with the source and apply the quarantine log records
// for it, as List does on MySQL. Each copy is the one table in a quarantine
// schema of its own: Schema names the schema, and Table the table, which
// keeps its source name. A database with no quarantine schema has no copies.
//
// The quarantine belongs to the database, so the list holds every source
// schema's copies. A log record whose schema is gone, because its move never
// landed or the copy was dropped, is not listed: there is nothing to restore.
//
// Each copy also names what would keep a drop of it from going ahead: the
// other objects in its quarantine schema, and the objects that depend on it.
func ListPostgres(ctx context.Context, db *sql.DB) (copies []Copy, err error) {
	listed, err := listPostgresTables(ctx, db)
	if err != nil {
		return nil, err
	}
	if len(listed) == 0 {
		return []Copy{}, nil
	}
	// The blockers are read with only pg_catalog on the search path, so
	// pg_describe_object names each one with its schema: an operator told to
	// remove a view can tell which schema's view it is.
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, fmt.Errorf("begin reading what keeps each copy: %w", err)
	}
	defer func() {
		if rollbackErr := tx.Rollback(); rollbackErr != nil && !errors.Is(rollbackErr, sql.ErrTxDone) && err == nil {
			err = fmt.Errorf("end the read of what keeps each copy: %w", rollbackErr)
		}
	}()
	if _, err := tx.ExecContext(ctx, "SET LOCAL search_path = pg_catalog"); err != nil {
		return nil, fmt.Errorf("qualify the names of what keeps each copy: %w", err)
	}
	copies = make([]Copy, 0, len(listed))
	for _, table := range listed {
		if err := table.readBlockers(ctx, tx); err != nil {
			return nil, err
		}
		copies = append(copies, table.Copy)
	}
	return copies, nil
}

// listPostgres lists the copies through s, so a restore reads them in the
// transaction that moves them back.
func listPostgres(ctx context.Context, s postgresSession) ([]Copy, error) {
	listed, err := listPostgresTables(ctx, s)
	if err != nil {
		return nil, err
	}
	copies := make([]Copy, 0, len(listed))
	for _, table := range listed {
		copies = append(copies, table.Copy)
	}
	return copies, nil
}

// postgresListedTable is a copy with the catalog identifiers its blockers are
// read by: the table, its row type, and its quarantine schema.
type postgresListedTable struct {
	Copy
	oid, rowType, namespace uint32
}

// listPostgresTables lists the copies in every quarantine schema, newest
// first, with their records. A schema the log records holds one copy, the
// table that keeps the record's source name. While that copy is there, any
// other table in the schema was not put there by a move, so it is not a
// copy: it is one of the objects that share the copy's schema, which keep the
// copy from being dropped. Once the copy is gone, as after a restore that
// left the schema because it held other objects, nothing names those tables
// as blockers, so they are listed as unrecorded copies, as every table in a
// schema the log has no record of is, since nothing says which one the move
// put there.
func listPostgresTables(ctx context.Context, s postgresSession) ([]postgresListedTable, error) {
	sources, err := postgresRecordedSources(ctx, s)
	if err != nil {
		return nil, err
	}
	tables, err := listPostgresCopies(ctx, s)
	if err != nil {
		return nil, err
	}
	copyPresent := map[string]bool{}
	for _, table := range tables {
		if source, recorded := sources[table.Schema]; recorded && source.table == table.Table {
			copyPresent[table.Schema] = true
		}
	}
	listed := make([]postgresListedTable, 0, len(tables))
	for _, table := range tables {
		source, recorded := sources[table.Schema]
		if recorded && source.table != table.Table {
			if copyPresent[table.Schema] {
				continue
			}
			recorded = false
		}
		if recorded {
			table.SourceSchema = source.schema
			table.SourceTable = source.table
			table.ApplyIdentifier = source.applyIdentifier
			table.DropID = source.dropID
			table.Recorded = source.recorded
		}
		listed = append(listed, table)
	}
	slices.SortFunc(listed, func(a, b postgresListedTable) int { return newestFirst(a.Copy, b.Copy) })
	return listed, nil
}

// listPostgresCopies lists the tables in every quarantine schema, with the
// server's estimate of each one's rows and size. It reads the catalog, which
// every role can read, so a copy the role cannot access is still listed.
func listPostgresCopies(ctx context.Context, s postgresSession) ([]postgresListedTable, error) {
	rows, err := s.QueryContext(ctx, `
SELECT n.nspname, c.relname,
       GREATEST(c.reltuples, 0)::bigint,
       pg_catalog.pg_total_relation_size(c.oid),
       c.oid, c.reltype, n.oid
FROM pg_catalog.pg_class AS c
JOIN pg_catalog.pg_namespace AS n ON n.oid OPERATOR(pg_catalog.=) c.relnamespace
WHERE pg_catalog.starts_with(n.nspname, $1)
  AND c.relkind OPERATOR(pg_catalog.=) ANY (ARRAY['r', 'p']::"char"[])
  AND NOT c.relispartition`, QuarantineSchemaPrefix)
	if err != nil {
		return nil, fmt.Errorf("list the tables in quarantine schemas: %w", err)
	}
	defer utils.CloseAndLog(rows)
	var tables []postgresListedTable
	for rows.Next() {
		var t postgresListedTable
		if err := rows.Scan(&t.Schema, &t.Table, &t.Rows, &t.Bytes, &t.oid, &t.rowType, &t.namespace); err != nil {
			return nil, fmt.Errorf("scan a table in a quarantine schema: %w", err)
		}
		if quarantinedAt, ok := ParseQuarantineSchemaTimestamp(t.Schema); ok {
			t.QuarantinedAt = quarantinedAt
		}
		tables = append(tables, t)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate the tables in quarantine schemas: %w", err)
	}
	return tables, nil
}

// readBlockers reads what keeps a drop of the copy from going ahead, the two
// things a drop refuses on: the objects that depend on the copy, and the
// other objects in its quarantine schema. An object that is both is named
// once, as a dependent.
func (t *postgresListedTable) readBlockers(ctx context.Context, s postgresSession) error {
	dependents, err := postgresObjectNames(ctx, s, postgresDependentsQuery, t.oid, t.rowType)
	if err != nil {
		return fmt.Errorf("read the objects that depend on %s: %w", t.name(), err)
	}
	others, err := postgresObjectNames(ctx, s, postgresNamespaceObjectsQuery, t.namespace, t.oid, t.rowType)
	if err != nil {
		return fmt.Errorf("read the other objects in quarantine schema %s: %w", t.Schema, err)
	}
	t.Dependents = dependents
	t.NamespaceObjects = slices.DeleteFunc(others, func(name string) bool { return slices.Contains(dependents, name) })
	t.BlockersRead = true
	return nil
}

// postgresDependentsQuery describes every object that makes a DROP TABLE of
// the copy ($1, row type $2) without CASCADE refuse: the objects with a normal
// dependency on the copy, on a sequence it owns, or on its row type or that
// type's array type. That covers views that read it, functions and other
// tables' rules and policies that name it, other tables' columns typed by its
// row type, other tables' defaults that draw from its sequence, and other
// tables' foreign keys to it. A view is named as the view, not the rule that
// defines it. What belongs to the copy, such as its own constraints, rules,
// and policies, goes with the drop and is left out.
//
// pg-sprite's preflight.ReadTableDropDependents reads the same set for its
// own drops, but it takes a pgx pool rather than this session and leaves
// foreign keys out, which a drop of a copy refuses on too. This query keeps
// to its coverage so the two agree on every other object.
const postgresDependentsQuery = `
WITH target AS (
  SELECT c.oid, c.reltype, t.typarray
  FROM pg_catalog.pg_class AS c
  JOIN pg_catalog.pg_type AS t ON t.oid OPERATOR(pg_catalog.=) c.reltype
  WHERE c.oid OPERATOR(pg_catalog.=) $1 AND c.reltype OPERATOR(pg_catalog.=) $2
), owned AS (
  SELECT target.oid FROM target
  UNION
  SELECT d.objid
  FROM pg_catalog.pg_depend AS d
  JOIN pg_catalog.pg_class AS s ON s.oid OPERATOR(pg_catalog.=) d.objid
  CROSS JOIN target
  WHERE d.classid OPERATOR(pg_catalog.=) 'pg_catalog.pg_class'::pg_catalog.regclass
    AND d.refclassid OPERATOR(pg_catalog.=) 'pg_catalog.pg_class'::pg_catalog.regclass
    AND d.refobjid OPERATOR(pg_catalog.=) target.oid
    AND d.deptype OPERATOR(pg_catalog.=) ANY (ARRAY['a', 'i']::"char"[])
    AND s.relkind OPERATOR(pg_catalog.=) 'S'
), dependents AS (
  SELECT DISTINCT d.classid, d.objid
  FROM pg_catalog.pg_depend AS d
  CROSS JOIN target
  WHERE d.deptype OPERATOR(pg_catalog.=) 'n'
    AND ((d.refclassid OPERATOR(pg_catalog.=) 'pg_catalog.pg_class'::pg_catalog.regclass
          AND d.refobjid OPERATOR(pg_catalog.=) ANY (ARRAY(SELECT oid FROM owned)))
      OR (d.refclassid OPERATOR(pg_catalog.=) 'pg_catalog.pg_type'::pg_catalog.regclass
          AND d.refobjid OPERATOR(pg_catalog.=) ANY (ARRAY[target.reltype, target.typarray])))
)
SELECT DISTINCT CASE
         WHEN r.oid IS NOT NULL THEN pg_catalog.pg_describe_object('pg_catalog.pg_class'::pg_catalog.regclass, r.ev_class, 0)
         ELSE pg_catalog.pg_describe_object(dep.classid, dep.objid, 0)
       END AS name
FROM dependents AS dep
CROSS JOIN target
LEFT JOIN pg_catalog.pg_rewrite AS r
  ON dep.classid OPERATOR(pg_catalog.=) 'pg_catalog.pg_rewrite'::pg_catalog.regclass AND r.oid OPERATOR(pg_catalog.=) dep.objid
LEFT JOIN pg_catalog.pg_constraint AS co
  ON dep.classid OPERATOR(pg_catalog.=) 'pg_catalog.pg_constraint'::pg_catalog.regclass AND co.oid OPERATOR(pg_catalog.=) dep.objid
WHERE (r.oid IS NULL OR r.ev_class OPERATOR(pg_catalog.<>) target.oid)
  AND (co.oid IS NULL OR co.conrelid OPERATOR(pg_catalog.<>) target.oid)
  AND NOT EXISTS (
    SELECT FROM pg_catalog.pg_depend AS own
    WHERE own.classid OPERATOR(pg_catalog.=) dep.classid
      AND own.objid OPERATOR(pg_catalog.=) dep.objid
      AND own.refclassid OPERATOR(pg_catalog.=) 'pg_catalog.pg_class'::pg_catalog.regclass
      AND own.refobjid OPERATOR(pg_catalog.=) target.oid
      AND own.deptype OPERATOR(pg_catalog.=) ANY (ARRAY['a', 'i']::"char"[]))
ORDER BY name`

// postgresNamespaceObjectsQuery describes every object in the copy's
// quarantine schema ($1) besides the copy ($2) and what belongs to it, such
// as an identity sequence or its row type's array: what a DROP SCHEMA without
// CASCADE refuses on once the copy is gone.
const postgresNamespaceObjectsQuery = `
SELECT pg_catalog.pg_describe_object(d.classid, d.objid, 0) AS name
FROM pg_catalog.pg_depend AS d
WHERE d.refclassid OPERATOR(pg_catalog.=) 'pg_catalog.pg_namespace'::pg_catalog.regclass
  AND d.refobjid OPERATOR(pg_catalog.=) $1
  AND d.deptype OPERATOR(pg_catalog.=) 'n'
  AND NOT (d.classid OPERATOR(pg_catalog.=) 'pg_catalog.pg_class'::pg_catalog.regclass AND d.objid OPERATOR(pg_catalog.=) $2)
  AND NOT EXISTS (
    SELECT 1 FROM pg_catalog.pg_depend AS owned
    WHERE owned.classid OPERATOR(pg_catalog.=) d.classid
      AND owned.objid OPERATOR(pg_catalog.=) d.objid
      AND owned.deptype OPERATOR(pg_catalog.=) ANY (ARRAY['a', 'i']::"char"[])
      AND ((owned.refclassid OPERATOR(pg_catalog.=) 'pg_catalog.pg_class'::pg_catalog.regclass AND owned.refobjid OPERATOR(pg_catalog.=) $2)
        OR (owned.refclassid OPERATOR(pg_catalog.=) 'pg_catalog.pg_type'::pg_catalog.regclass AND owned.refobjid OPERATOR(pg_catalog.=) $3)))
ORDER BY name`

// postgresObjectNames runs a query that describes catalog objects, one name
// a row, and returns the names. pg_describe_object gives NULL for an object
// dropped after the query found it, which no longer keeps the copy, so those
// rows are left out rather than failing the read.
func postgresObjectNames(ctx context.Context, s postgresSession, query string, args ...any) ([]string, error) {
	rows, err := s.QueryContext(ctx, "SELECT name FROM ("+query+") AS described WHERE name IS NOT NULL ORDER BY name", args...)
	if err != nil {
		return nil, fmt.Errorf("query the catalog: %w", err)
	}
	defer utils.CloseAndLog(rows)
	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, fmt.Errorf("scan an object name: %w", err)
		}
		names = append(names, name)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate the object names: %w", err)
	}
	return names, nil
}

// postgresRecordedSources reads the quarantine log, keyed by quarantine
// schema. A database with no log has no records; a log that exists but cannot
// be read is an error, so a copy is never shown as unrecorded because its
// record was unreadable. A log from before drop identifiers or the recorded
// mark reads those as empty and not recorded.
func postgresRecordedSources(ctx context.Context, s postgresSession) (map[string]recordedSource, error) {
	hasLog, err := postgresHasLog(ctx, s)
	if err != nil {
		return nil, err
	}
	if !hasLog {
		return nil, nil
	}
	dropIDSelect, err := postgresLogColumnOr(ctx, s, dropIdentifierColumn, "NULL::text")
	if err != nil {
		return nil, err
	}
	recordedSelect, err := postgresLogColumnOr(ctx, s, recordedColumn, "false")
	if err != nil {
		return nil, err
	}
	rows, err := s.QueryContext(ctx,
		"SELECT quarantine_schema, source_schema, source_table, apply_identifier, "+dropIDSelect+", "+recordedSelect+" FROM "+postgresLogTable)
	if err != nil {
		return nil, fmt.Errorf("read %s.%s: %w", Database, LogTable, err)
	}
	defer utils.CloseAndLog(rows)
	return scanRecordedSources(rows, identity)
}

// identity leaves a PostgreSQL name as it is: the server compares names
// exactly.
func identity(name string) string { return name }

// postgresLogColumnOr selects column when the log has it, and otherwise
// fallback, the value a log created before the column reads as.
func postgresLogColumnOr(ctx context.Context, s postgresSession, column, fallback string) (string, error) {
	has, err := postgresLogHasColumn(ctx, s, column)
	if err != nil {
		return "", err
	}
	if !has {
		return fallback, nil
	}
	return column, nil
}
