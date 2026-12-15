package pendingdrops

import (
	"context"
	"database/sql"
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
func ListPostgres(ctx context.Context, db *sql.DB) ([]Copy, error) {
	sources, err := postgresRecordedSources(ctx, db)
	if err != nil {
		return nil, err
	}
	copies, err := listPostgresCopies(ctx, db)
	if err != nil {
		return nil, err
	}
	for i := range copies {
		// A record is of the table that keeps its source's name. Any other
		// table in the schema was not put there by the move, and is listed
		// with no source, drop or recorded mark.
		if source, ok := sources[copies[i].Schema]; ok && source.table == copies[i].Table {
			copies[i].SourceSchema = source.schema
			copies[i].SourceTable = source.table
			copies[i].ApplyIdentifier = source.applyIdentifier
			copies[i].DropID = source.dropID
			copies[i].Recorded = source.recorded
		}
	}
	slices.SortFunc(copies, newestFirst)
	return copies, nil
}

// listPostgresCopies lists the tables in every quarantine schema, with the
// server's estimate of each one's rows and size. It reads the catalog, which
// every role can read, so a copy the role cannot access is still listed.
func listPostgresCopies(ctx context.Context, db *sql.DB) ([]Copy, error) {
	rows, err := db.QueryContext(ctx, `
SELECT n.nspname, c.relname,
       GREATEST(c.reltuples, 0)::bigint,
       pg_catalog.pg_total_relation_size(c.oid)
FROM pg_catalog.pg_class AS c
JOIN pg_catalog.pg_namespace AS n ON n.oid OPERATOR(pg_catalog.=) c.relnamespace
WHERE pg_catalog.starts_with(n.nspname, $1)
  AND c.relkind OPERATOR(pg_catalog.=) ANY (ARRAY['r', 'p']::"char"[])
  AND NOT c.relispartition`, QuarantineSchemaPrefix)
	if err != nil {
		return nil, fmt.Errorf("list the tables in quarantine schemas: %w", err)
	}
	defer utils.CloseAndLog(rows)
	var copies []Copy
	for rows.Next() {
		var c Copy
		if err := rows.Scan(&c.Schema, &c.Table, &c.Rows, &c.Bytes); err != nil {
			return nil, fmt.Errorf("scan a table in a quarantine schema: %w", err)
		}
		if quarantinedAt, ok := ParseQuarantineSchemaTimestamp(c.Schema); ok {
			c.QuarantinedAt = quarantinedAt
		}
		copies = append(copies, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate the tables in quarantine schemas: %w", err)
	}
	return copies, nil
}

// postgresRecordedSources reads the quarantine log, keyed by quarantine
// schema. A database with no log has no records; a log that exists but cannot
// be read is an error, so a copy is never shown as unrecorded because its
// record was unreadable. A log from before drop identifiers or the recorded
// mark reads those as empty and not recorded.
func postgresRecordedSources(ctx context.Context, db *sql.DB) (map[string]recordedSource, error) {
	hasLog, err := postgresHasLog(ctx, db)
	if err != nil {
		return nil, err
	}
	if !hasLog {
		return nil, nil
	}
	dropIDSelect, err := postgresLogColumnOr(ctx, db, dropIdentifierColumn, "NULL::text")
	if err != nil {
		return nil, err
	}
	recordedSelect, err := postgresLogColumnOr(ctx, db, recordedColumn, "false")
	if err != nil {
		return nil, err
	}
	rows, err := db.QueryContext(ctx,
		"SELECT quarantine_schema, source_schema, source_table, apply_identifier, "+dropIDSelect+", "+recordedSelect+" FROM "+postgresLogTable)
	if err != nil {
		return nil, fmt.Errorf("read %s.%s: %w", Database, LogTable, err)
	}
	defer utils.CloseAndLog(rows)
	sources := make(map[string]recordedSource)
	for rows.Next() {
		var name string
		var source recordedSource
		var dropID sql.NullString
		if err := rows.Scan(&name, &source.schema, &source.table, &source.applyIdentifier, &dropID, &source.recorded); err != nil {
			return nil, fmt.Errorf("scan %s.%s record: %w", Database, LogTable, err)
		}
		source.dropID = dropID.String
		sources[name] = source
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate %s.%s: %w", Database, LogTable, err)
	}
	return sources, nil
}

// postgresLogColumnOr selects column when the log has it, and otherwise
// fallback, the value a log created before the column reads as.
func postgresLogColumnOr(ctx context.Context, db *sql.DB, column, fallback string) (string, error) {
	has, err := postgresLogHasColumn(ctx, db, column)
	if err != nil {
		return "", err
	}
	if !has {
		return fallback, nil
	}
	return column, nil
}
