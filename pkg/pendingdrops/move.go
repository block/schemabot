package pendingdrops

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/block/spirit/pkg/dbconn/sqlescape"
)

// TableMove is one source table to quarantine.
type TableMove struct {
	SchemaName string
	TableName  string
}

// QuarantinedTable records the quarantine destination for a source table.
type QuarantinedTable struct {
	SchemaName       string
	TableName        string
	QuarantineSchema string
	QuarantineTable  string
	// DropID is the copy's drop identifier, set once the quarantine log
	// records the move. It is empty for a move the log does not record, and
	// for a record written before drop identifiers existed.
	DropID string
}

// MoveTable quarantines a table by renaming it into the _pending_drops
// database with a timestamp prefix instead of dropping it. It creates the
// _pending_drops database when missing. Returns the quarantine table name.
//
// RENAME TABLE is atomic and metadata-only, so the move is fast regardless of
// table size and the data is preserved until the cleaner's retention period
// expires.
func MoveTable(ctx context.Context, db *sql.DB, logger *slog.Logger, schemaName, tableName string, now time.Time) (string, error) {
	moved, err := MoveTables(ctx, db, logger, []TableMove{{SchemaName: schemaName, TableName: tableName}}, now)
	if err != nil {
		return "", err
	}
	if len(moved) != 1 {
		return "", fmt.Errorf("expected 1 quarantined table, got %d", len(moved))
	}
	return moved[0].QuarantineTable, nil
}

// MoveTables quarantines source tables with a single atomic RENAME TABLE
// statement. Either all source tables move to the pending drops database or
// none of them do.
func MoveTables(ctx context.Context, db *sql.DB, logger *slog.Logger, tables []TableMove, now time.Time) ([]QuarantinedTable, error) {
	moved, err := Destinations(tables, now)
	if err != nil {
		return nil, err
	}
	if _, err := Quarantine(ctx, db, logger, "", moved, now); err != nil {
		return nil, err
	}
	return moved, nil
}

// moveTablesTo renames each source table to the quarantine destination chosen
// for it by Destinations, in a single atomic RENAME TABLE statement, on s, the
// session that holds the cleanup lock. A caller that must know the
// destinations before the rename is issued, because the rename may complete on
// the server after the client has given up on it (the process can exit
// mid-rename, or a cancel can fail to confirm that the rename ended), computes
// them with Destinations and records them before calling this.
func moveTablesTo(ctx context.Context, s *lockedSession, moved []QuarantinedTable) error {
	if len(moved) == 0 {
		return nil
	}

	if err := s.exec(ctx, "CREATE DATABASE IF NOT EXISTS %n", Database); err != nil {
		return fmt.Errorf("create %s database: %w", Database, err)
	}

	renameSQL, err := renameStatement(moved)
	if err != nil {
		return err
	}
	// Both statements can wait for a metadata lock. A cancel ends each on the
	// server before returning, so neither takes effect after the caller gave
	// up. The rename's wait is bounded too: it holds the server's cleanup
	// lock while it waits, so a transaction that never ends on a source table
	// would otherwise keep every settle, restore, drop, cleaner and other move
	// on the server waiting with it.
	err = s.withLockWait(ctx, moveRenameLockWait, func() error {
		return s.exec(ctx, "%r", sqlescape.RawSQL(renameSQL))
	})
	if err != nil {
		return fmt.Errorf("rename tables to pending drops after waiting up to %s for their metadata locks (query = %s): %w",
			moveRenameLockWait, renameSQL, err)
	}
	return nil
}

// moveRenameLockWait bounds how long a move's rename waits for the metadata
// locks of its source tables. It is longer than a settle, restore or drop
// waits for the cleanup lock (restoreLockWait), so a rename that is only
// briefly queued still lands while a settle that arrives meanwhile is
// refused. It is short enough that a stuck rename frees the lock, leaving its
// tables where they were, well before another move gives up waiting for it
// (moveLockWait).
var moveRenameLockWait = 30 * time.Second

// Destinations returns the quarantine destination for each source table,
// stamped with now. It touches no database, so the same tables and now always
// produce the same destinations.
//
// Every table in one call shares the same timestamp prefix, so two sources
// with the same table name in different schemas would otherwise be given the
// same destination and fail the single RENAME. A destination already taken
// earlier in the call is disambiguated with a hash of its source schema and
// table name instead. Names are compared case-insensitively because MySQL may
// store and compare table names that way, depending on lower_case_table_names.
//
// It returns an error, rather than looping, if no candidate is free within
// the attempts a move of this size can need. That can only happen if candidate
// generation repeats itself, which the caller should hear about instead of
// hanging on.
func Destinations(tables []TableMove, now time.Time) ([]QuarantinedTable, error) {
	prefix := timestampPrefix(now)
	return destinations(tables, now, func(table TableMove, attempt int) string {
		return disambiguatedTableName(prefix, table.SchemaName, table.TableName, attempt)
	})
}

// destinationAttemptSlack is added to the number of tables in a move to bound
// the candidates tried for one destination. Distinct candidates collide at
// most once per name already taken, so a move of n tables needs fewer than n
// attempts for any one of them; the slack keeps the bound away from that edge
// without letting a repeating generator spin for long.
const destinationAttemptSlack = 32

// destinations is Destinations with the disambiguating candidate generator
// supplied, so a test can drive the loop with candidates the real generator
// never repeats.
func destinations(tables []TableMove, now time.Time, candidate func(table TableMove, attempt int) string) ([]QuarantinedTable, error) {
	moved := make([]QuarantinedTable, 0, len(tables))
	taken := make(map[string]struct{}, len(tables))
	maxAttempts := len(tables) + destinationAttemptSlack
	for _, table := range tables {
		name := TableName(table.SchemaName, table.TableName, now)
		for attempt := 0; ; attempt++ {
			if _, ok := taken[strings.ToLower(name)]; !ok {
				break
			}
			if attempt >= maxAttempts {
				return nil, fmt.Errorf("no unique quarantine name for %s.%s after %d candidates; last candidate %q",
					table.SchemaName, table.TableName, attempt, name)
			}
			name = candidate(table, attempt)
		}
		taken[strings.ToLower(name)] = struct{}{}
		moved = append(moved, QuarantinedTable{
			SchemaName:       table.SchemaName,
			TableName:        table.TableName,
			QuarantineSchema: Database,
			QuarantineTable:  name,
		})
	}
	return moved, nil
}

func renameStatement(moved []QuarantinedTable) (string, error) {
	if len(moved) == 0 {
		return "", fmt.Errorf("at least one table is required")
	}
	parts := make([]string, 0, len(moved))
	for _, table := range moved {
		parts = append(parts, fmt.Sprintf("%s.%s TO %s.%s",
			quoteIdentifier(table.SchemaName), quoteIdentifier(table.TableName),
			quoteIdentifier(table.QuarantineSchema), quoteIdentifier(table.QuarantineTable)))
	}
	return "RENAME TABLE " + strings.Join(parts, ", "), nil
}

func quoteIdentifier(name string) string {
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}
