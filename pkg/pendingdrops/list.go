package pendingdrops

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/block/spirit/pkg/utils"
)

// Copy is one table held in the pending drops database of a target server.
type Copy struct {
	// Table is the copy's name in the pending drops database. A PostgreSQL
	// copy keeps its source table's name in a quarantine schema of its own,
	// which Schema names.
	Table  string
	Schema string
	// DropID is the copy's drop identifier from the quarantine log. It is
	// empty for a copy the log has no record of, and for a record written
	// before drop identifiers existed.
	DropID string
	// QuarantinedAt is when the copy was made, read from its name's timestamp
	// prefix. It is zero for a name without one, which SchemaBot never drops.
	QuarantinedAt time.Time
	// SourceSchema and SourceTable name the table the copy was made from, and
	// ApplyIdentifier the apply that made it, as the quarantine log records
	// them. All three are empty for a copy the log has no record of.
	SourceSchema    string
	SourceTable     string
	ApplyIdentifier string
	// Rows is the server's estimate of the copy's row count, and Bytes the
	// space its data and indexes take on disk.
	Rows  int64
	Bytes int64
	// Recorded is true when a control plane marked the copy's log record
	// recorded: it expires the copy itself, and an older release's cleaner
	// skips it.
	Recorded bool
	// NamespaceObjects and Dependents are what keeps a drop of the copy from
	// going ahead, each described as the server describes it, such as
	// "view public.orders_summary". NamespaceObjects are the other objects in
	// the copy's quarantine schema, and Dependents the objects that depend on
	// the copy. Only a PostgreSQL list fills them: a MySQL copy has no schema
	// of its own, and dropping it never fails on a dependent.
	NamespaceObjects []string
	Dependents       []string
	// BlockersRead is true when the list read NamespaceObjects and
	// Dependents, so empty lists mean nothing keeps the copy.
	BlockersRead bool
}

// name names the copy the way logs and refusals name it: its quarantine
// schema and table for a PostgreSQL copy, and its table in the pending drops
// database otherwise.
func (c Copy) name() string {
	if c.Schema != "" {
		return c.Schema + "." + c.Table
	}
	return Database + "." + c.Table
}

// ExpiresAt is when the copy's retention ends. It is zero for a copy whose
// name carries no timestamp, which SchemaBot never drops, and for an unknown
// retention.
func (c Copy) ExpiresAt(retention time.Duration) time.Time {
	if c.QuarantinedAt.IsZero() || retention <= 0 {
		return time.Time{}
	}
	return c.QuarantinedAt.Add(retention)
}

// List returns every copy in the target server's pending drops database,
// newest first, paired with the source and apply the quarantine log records
// for it. A server with no pending drops database has no copies. The
// quarantine log itself is not a copy and is left out.
//
// The pending drops database belongs to the server, not to one schema, so the
// list holds every schema's copies. A log record whose copy is gone, because
// its RENAME never landed or the copy was dropped, is not listed: there is
// nothing to restore.
func List(ctx context.Context, db *sql.DB) ([]Copy, error) {
	return listMySQL(ctx, db)
}

// logReader is the part of a pool, a connection or a session holding the
// cleanup lock that the quarantine's readers use.
type logReader interface {
	rowQuerier
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// listMySQL lists the copies through s, so a restore reads them on the
// session that holds the cleanup lock.
func listMySQL(ctx context.Context, s logReader) ([]Copy, error) {
	// The log is read even when no copy is listed: information_schema hides
	// the tables an account cannot access, so an empty inventory alone could
	// be a permission gap, and reading the log surfaces it as an error.
	sources, err := recordedSources(ctx, s)
	if err != nil {
		return nil, err
	}
	copies, err := listCopies(ctx, s)
	if err != nil {
		return nil, err
	}
	if len(copies) == 0 {
		return nil, nil
	}
	// The log compares copy names without regard to case, because MySQL may
	// fold table names; information_schema reports the name as stored.
	withRecordedSources(copies, func(copied Copy) (recordedSource, bool) {
		source, ok := sources[strings.ToLower(copied.Table)]
		return source, ok
	})
	return copies, nil
}

// withRecordedSources fills in each copy's source, apply, drop and recorded
// mark from the log record recordOf finds for it, and orders the copies
// newest first. A copy with no record keeps none of them.
func withRecordedSources(copies []Copy, recordOf func(Copy) (recordedSource, bool)) {
	for i := range copies {
		if source, ok := recordOf(copies[i]); ok {
			copies[i].SourceSchema = source.schema
			copies[i].SourceTable = source.table
			copies[i].ApplyIdentifier = source.applyIdentifier
			copies[i].DropID = source.dropID
			copies[i].Recorded = source.recorded
		}
	}
	slices.SortFunc(copies, newestFirst)
}

// newestFirst orders copies by when they were made, newest first, and puts the
// copies whose age is unknown last, ordered by schema and name.
func newestFirst(a, b Copy) int {
	switch {
	case a.QuarantinedAt.IsZero() != b.QuarantinedAt.IsZero():
		if a.QuarantinedAt.IsZero() {
			return 1
		}
		return -1
	case !a.QuarantinedAt.Equal(b.QuarantinedAt):
		return b.QuarantinedAt.Compare(a.QuarantinedAt)
	case a.Schema != b.Schema:
		return strings.Compare(a.Schema, b.Schema)
	default:
		return strings.Compare(a.Table, b.Table)
	}
}

func listCopies(ctx context.Context, s logReader) ([]Copy, error) {
	rows, err := s.QueryContext(ctx,
		"SELECT table_name, COALESCE(table_rows, 0), COALESCE(data_length, 0) + COALESCE(index_length, 0) "+
			"FROM information_schema.tables WHERE table_schema = ? AND table_name <> ?",
		Database, LogTable)
	if err != nil {
		return nil, fmt.Errorf("list tables in %s: %w", Database, err)
	}
	defer utils.CloseAndLog(rows)
	var copies []Copy
	for rows.Next() {
		var c Copy
		if err := rows.Scan(&c.Table, &c.Rows, &c.Bytes); err != nil {
			return nil, fmt.Errorf("scan table in %s: %w", Database, err)
		}
		if quarantinedAt, ok := ParseTimestamp(c.Table); ok {
			c.QuarantinedAt = quarantinedAt
		}
		copies = append(copies, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate tables in %s: %w", Database, err)
	}
	return copies, nil
}

type recordedSource struct {
	schema, table, applyIdentifier, dropID string
	recorded                               bool
}

// recordedSources reads the quarantine log, keyed by lower-cased copy name. A
// server with no log has no records; a log that exists but cannot be read is
// an error, so a copy is never shown as unrecorded because its record was
// unreadable.
func recordedSources(ctx context.Context, s logReader) (map[string]recordedSource, error) {
	hasDropID, err := logHasColumn(ctx, s, dropIdentifierColumn)
	if err != nil {
		return nil, err
	}
	hasRecorded, err := logHasColumn(ctx, s, recordedColumn)
	if err != nil {
		return nil, err
	}
	// A log from before the recorded mark has no recorded copy.
	recordedSelect := "0"
	if hasRecorded {
		recordedSelect = recordedColumn
	}
	rows, err := s.QueryContext(ctx,
		"SELECT quarantine_table, source_schema, source_table, apply_identifier, "+dropIdentifierSelect(hasDropID)+", "+recordedSelect+
			" FROM `"+Database+"`.`"+LogTable+"`")
	if isMissingTable(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read %s.%s: %w", Database, LogTable, err)
	}
	defer utils.CloseAndLog(rows)
	return scanRecordedSources(rows, strings.ToLower)
}

// scanRecordedSources reads the log records rows selects: each copy's name,
// source schema and table, apply, drop identifier and recorded mark, keyed by
// key of the copy's name.
func scanRecordedSources(rows *sql.Rows, key func(string) string) (map[string]recordedSource, error) {
	sources := make(map[string]recordedSource)
	for rows.Next() {
		var name string
		var source recordedSource
		var dropID sql.NullString
		if err := rows.Scan(&name, &source.schema, &source.table, &source.applyIdentifier, &dropID, &source.recorded); err != nil {
			return nil, fmt.Errorf("scan %s.%s record: %w", Database, LogTable, err)
		}
		source.dropID = dropID.String
		sources[key(name)] = source
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate %s.%s: %w", Database, LogTable, err)
	}
	return sources, nil
}
