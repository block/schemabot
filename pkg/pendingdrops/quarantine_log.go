package pendingdrops

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/block/spirit/pkg/dbconn/sqlescape"
	"github.com/block/spirit/pkg/utils"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/mysqlerr"
)

// LogTable is the table in the pending drops database that records which apply
// quarantined each table. Its name carries no timestamp prefix, so the cleaner
// never mistakes it for a quarantined table.
const LogTable = "schemabot_quarantine_log"

// createLogTableSQL creates the quarantine log. Source names and the apply
// identifier compare exactly, the way the quarantine records its source. The
// destination compares the way Destinations tells copies apart: without regard
// to case, since MySQL may fold table names, but distinguishing every other
// character, so two sources whose names differ only by an accent keep two
// records as they keep two copies.
const createLogTableSQL = "CREATE TABLE IF NOT EXISTS `" + Database + "`.`" + LogTable + "` (" +
	"`quarantine_table` varchar(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_as_ci NOT NULL, " +
	"`source_schema` varchar(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL, " +
	"`source_table` varchar(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL, " +
	"`apply_identifier` varchar(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL, " +
	"`quarantined_at` datetime(3) NOT NULL, " +
	"`" + dropIdentifierColumn + "` " + dropIdentifierColumnType + ", " +
	"`" + statusColumn + "` " + statusColumnType + ", " +
	"`" + recordedColumn + "` " + recordedColumnType + ", " +
	"PRIMARY KEY (`quarantine_table`), " +
	"KEY `" + dropIdentifierIndex + "` (`" + dropIdentifierColumn + "`), " +
	"KEY `idx_apply_source` (`apply_identifier`, `source_schema`, `source_table`)" +
	") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci"

// The drop identifier names what one apply's DROP TABLE did to one table, the
// same on every target the apply ran on (engine.PendingDropID). It names the
// drop, not the record, so it is indexed rather than unique: every attempt of
// the apply records its own destination under it, and two targets that share
// a server under physical schemas of their own each record theirs. The
// status is quarantined until a restore marks it restoring before it renames
// the copy back and restored after (see Restore), so a record whose copy is
// gone says whether a restore moved it. A log created before either existed
// gains each one it lacks on its next write (see ensureLogTable), which also
// gives each record already in it the identifier its own columns derive.
const (
	dropIdentifierColumn     = "drop_identifier"
	dropIdentifierIndex      = "idx_drop_identifier"
	dropIdentifierColumnType = "varchar(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin DEFAULT NULL"
	statusColumn             = "status"
	statusColumnType         = "varchar(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT '" + statusQuarantined + "'"
)

// The recorded mark says a control plane holds a pending drop row for the
// copy and expires it itself. It is the server-wide handover from the
// cleaners to the drop drivers: every cleaner that reads the mark, on every
// deployment that reaches the server, skips a recorded copy and keeps its
// record, so a copy one deployment records is never dropped by another
// deployment's cleaner under a shorter retention. A cleaner from a release
// before the mark ignores it, so no control plane may mark a copy until every
// deployment that cleans the server reads the mark. A record written before
// the mark existed reads as not recorded, which is right: no control plane
// holds a row for it.
const (
	recordedColumn     = "recorded"
	recordedColumnType = "tinyint(1) NOT NULL DEFAULT '0'"
)

// The statuses a record moves through.
const (
	// statusQuarantined is a copy no restore has marked.
	statusQuarantined = "quarantined"
	// statusRestoring is set before the rename. A record that still
	// says it once its copy is gone and the source table is back is a rename
	// that landed and was not marked after.
	statusRestoring = "restoring"
	// statusRestored is set after the rename.
	statusRestored = "restored"
)

// addDropIdentifierSQL adds the drop identifier to a log created before it
// existed, with its index in the same statement, so a log never has the
// identifier without the index.
const addDropIdentifierSQL = "ALTER TABLE `" + Database + "`.`" + LogTable + "` " +
	"ADD COLUMN `" + dropIdentifierColumn + "` " + dropIdentifierColumnType + ", " +
	"ADD KEY `" + dropIdentifierIndex + "` (`" + dropIdentifierColumn + "`)"

// addStatusSQL adds the status to a log created before it existed. A log can
// have the drop identifier without the status, when a release that wrote drop
// identifiers but no statuses created or upgraded it, so the status is added
// on its own.
const addStatusSQL = "ALTER TABLE `" + Database + "`.`" + LogTable + "` " +
	"ADD COLUMN `" + statusColumn + "` " + statusColumnType

// addRecordedSQL adds the recorded mark to a log created before it existed.
const addRecordedSQL = "ALTER TABLE `" + Database + "`.`" + LogTable + "` " +
	"ADD COLUMN `" + recordedColumn + "` " + recordedColumnType

// erBadFieldError is ER_BAD_FIELD_ERROR, what the server returns when a log
// created before the recorded mark is asked for it.
const erBadFieldError = 1054

// erDupFieldName is ER_DUP_FIELDNAME, what the server returns when another
// writer upgraded the log first.
const erDupFieldName = 1060

// rowQuerier is the part of *sql.DB and *sql.Conn the log readers need.
type rowQuerier interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// RecordQuarantines records in the target's quarantine log that the apply named
// applyIdentifier is moving each table in moved into pending drops, and returns
// moved with each table's drop identifier as recorded. Each table in moved
// carries the identifier its caller derived (engine.PendingDropID), the same
// on every target of the apply. It creates the pending drops database and the
// log when they are missing. It writes under the server's cleanup lock and
// refuses a move a settle has fenced with ErrMoveFenced, as Quarantine does;
// Quarantine records and renames under one hold of the lock.
//
// It renames nothing, and its hold of the lock ends when it returns, so it
// must never be paired with a rename: a settle could run between the record
// and the rename and read the move as never run. A move goes through
// Quarantine, which records and renames under one hold. This records an
// attempt whose rename SchemaBot does not issue itself, such as an earlier
// attempt's rename a test replays. A record whose rename never landed names a
// copy that does not exist, which every reader checks for, and the cleaner
// removes it once the copy's retention has passed.
//
// Recording the same destinations again is accepted when each existing record
// names the same apply and source, so a caller that retries after an ambiguous
// failure converges on one record per copy, and keeps the drop identifier the
// first attempt recorded. A destination already recorded for another apply or
// another source is refused: two moves must not claim one copy.
func RecordQuarantines(ctx context.Context, db *sql.DB, logger *slog.Logger, applyIdentifier string, moved []QuarantinedTable, now time.Time) ([]QuarantinedTable, error) {
	if err := validateIntents(applyIdentifier, moved); err != nil {
		return nil, err
	}
	if len(moved) == 0 {
		return nil, nil
	}
	session, release, err := takeServerLock(ctx, db, logger, moveLockWait, "record quarantines")
	if err != nil {
		return nil, err
	}
	defer release()
	return recordIntents(ctx, session, logger, applyIdentifier, moved, now)
}

// validateIntents rejects intents that name no apply or no drop.
func validateIntents(applyIdentifier string, moved []QuarantinedTable) error {
	if applyIdentifier == "" {
		return errors.New("record quarantines: apply identifier is required")
	}
	for _, table := range moved {
		if table.DropID == "" {
			return fmt.Errorf("record quarantine of %s.%s as %s: drop identifier is required", table.SchemaName, table.TableName, table.QuarantineTable)
		}
	}
	return nil
}

// recordIntents writes each move's intent on s, which holds the cleanup lock,
// after checking that no settle fenced it.
func recordIntents(ctx context.Context, s logSession, logger *slog.Logger, applyIdentifier string, moved []QuarantinedTable, now time.Time) ([]QuarantinedTable, error) {
	if err := ensureLogTable(ctx, s, logger); err != nil {
		return nil, err
	}
	if err := checkFences(ctx, s, moved); err != nil {
		return nil, err
	}
	insert := "INSERT INTO %n.%n (quarantine_table, source_schema, source_table, apply_identifier, quarantined_at, " +
		dropIdentifierColumn + ") VALUES (%?, %?, %?, %?, %?, %?)"
	recorded := make([]QuarantinedTable, 0, len(moved))
	for _, table := range moved {
		existing, err := recordMatchingMove(ctx, s, table, applyIdentifier)
		if err != nil {
			return nil, err
		}
		if existing != nil {
			table.DropID = *existing
			recorded = append(recorded, table)
			continue
		}
		if err := s.exec(ctx, insert,
			Database, LogTable, table.QuarantineTable, table.SchemaName, table.TableName, applyIdentifier, now.UTC(), table.DropID); err != nil {
			return nil, fmt.Errorf("record quarantine of %s.%s as %s for apply %s: %w",
				table.SchemaName, table.TableName, table.QuarantineTable, applyIdentifier, err)
		}
		recorded = append(recorded, table)
	}
	return recorded, nil
}

// ensureLogTable creates the pending drops database and the quarantine log
// when they are missing, adds drop identifiers and statuses to a log
// created before they existed, and gives every record that has no identifier the one its columns
// derive. Each statement runs through ExecKillOnCancel, so a stopped schema
// change leaves none of them queued on the server to take effect after it
// exits.
func ensureLogTable(ctx context.Context, s logSession, logger *slog.Logger) error {
	if err := s.exec(ctx, "CREATE DATABASE IF NOT EXISTS %n", Database); err != nil {
		return fmt.Errorf("create %s database: %w", Database, err)
	}
	if err := s.exec(ctx, "%r", sqlescape.RawSQL(createLogTableSQL)); err != nil {
		return fmt.Errorf("create %s.%s: %w", Database, LogTable, err)
	}
	return upgradeLog(ctx, s, logger)
}

// upgradeLog adds the drop identifier, the status and the recorded mark to a
// quarantine log that lacks any of them, and gives every record that has no identifier the one
// its columns derive. The log must exist.
func upgradeLog(ctx context.Context, s logSession, logger *slog.Logger) error {
	if err := addMissingLogColumn(ctx, s, logger, dropIdentifierColumn, addDropIdentifierSQL); err != nil {
		return err
	}
	if err := addMissingLogColumn(ctx, s, logger, statusColumn, addStatusSQL); err != nil {
		return err
	}
	if err := addMissingLogColumn(ctx, s, logger, recordedColumn, addRecordedSQL); err != nil {
		return err
	}
	return identifyUnidentifiedRecords(ctx, s, logger)
}

// addMissingLogColumn runs alter when the quarantine log has no column named
// column. Another writer that adds it first makes the alter fail with a
// duplicate column, which leaves the log as this writer wanted it.
func addMissingLogColumn(ctx context.Context, s logSession, logger *slog.Logger, column, alter string) error {
	has, err := logHasColumn(ctx, s, column)
	if err != nil {
		return err
	}
	if has {
		return nil
	}
	logger.Info("pending drops: adding a column to a quarantine log created before it existed",
		"quarantine_log", Database+"."+LogTable, "column", column)
	err = s.exec(ctx, "%r", sqlescape.RawSQL(alter))
	if mysqlerr.Is(err, erDupFieldName) {
		logger.Info("pending drops: another writer added the column to the quarantine log first",
			"quarantine_log", Database+"."+LogTable, "column", column)
		return nil
	}
	if err != nil {
		return fmt.Errorf("add %s to %s.%s: %w", column, Database, LogTable, err)
	}
	return nil
}

// identifyUnidentifiedRecords gives each record written before drop
// identifiers existed the identifier its own columns derive, the same one
// every apply records (engine.PendingDropID), so a copy is restorable by the
// ID of the drop that moved it on every target that recorded it. The update
// only fills an identifier that is still empty, and two writers that race on
// one record derive the same identifier, so the record ends with one ID.
func identifyUnidentifiedRecords(ctx context.Context, s logSession, logger *slog.Logger) error {
	rows, err := s.QueryContext(ctx,
		"SELECT quarantine_table, apply_identifier, source_schema, source_table FROM `"+Database+"`.`"+LogTable+"` WHERE "+dropIdentifierColumn+" IS NULL")
	if err != nil {
		return fmt.Errorf("read the %s.%s records without a drop identifier: %w", Database, LogTable, err)
	}
	var unidentified []unidentifiedRecord
	for rows.Next() {
		var record unidentifiedRecord
		if err := rows.Scan(&record.quarantineTable, &record.applyIdentifier, &record.sourceSchema, &record.sourceTable); err != nil {
			utils.CloseAndLog(rows)
			return fmt.Errorf("scan a %s.%s record without a drop identifier: %w", Database, LogTable, err)
		}
		unidentified = append(unidentified, record)
	}
	if err := rows.Err(); err != nil {
		utils.CloseAndLog(rows)
		return fmt.Errorf("read the %s.%s records without a drop identifier: %w", Database, LogTable, err)
	}
	utils.CloseAndLog(rows)
	for _, record := range unidentified {
		name := record.quarantineTable
		dropID := record.dropID()
		if err := s.exec(ctx,
			"UPDATE %n.%n SET "+dropIdentifierColumn+" = %? WHERE quarantine_table = %? AND "+dropIdentifierColumn+" IS NULL",
			Database, LogTable, dropID, name); err != nil {
			return fmt.Errorf("give the %s.%s record of %s a drop identifier: %w", Database, LogTable, name, err)
		}
		var stored sql.NullString
		err := s.QueryRowContext(ctx,
			"SELECT "+dropIdentifierColumn+" FROM `"+Database+"`.`"+LogTable+"` WHERE quarantine_table = ?", name).Scan(&stored)
		if errors.Is(err, sql.ErrNoRows) {
			// A pass pruned the record after this one read it, so its copy is
			// gone and there is no record left to identify.
			logger.Info("pending drops: a quarantine log record written before drop identifiers was pruned before it got one",
				"quarantine_log", Database+"."+LogTable, "quarantine_table", name)
			continue
		}
		if err != nil {
			return fmt.Errorf("read back the drop identifier of the %s.%s record of %s: %w", Database, LogTable, name, err)
		}
		if !stored.Valid || stored.String == "" {
			return fmt.Errorf("the %s.%s record of %s has no drop identifier after one was given", Database, LogTable, name)
		}
		if stored.String != dropID {
			// Only a writer that minted identifiers for old records leaves
			// one this pass did not derive. The stored ID is the one
			// operators restore by, so it stays.
			logger.Warn("pending drops: a quarantine log record written before drop identifiers keeps an identifier its columns do not derive",
				"quarantine_log", Database+"."+LogTable, "quarantine_table", name, "drop_id", stored.String, "derived_drop_id", dropID)
			continue
		}
		logger.Info("pending drops: gave a quarantine log record written before drop identifiers the one its columns derive",
			"quarantine_log", Database+"."+LogTable, "quarantine_table", name, "drop_id", dropID)
	}
	return nil
}

// unidentifiedRecord is a quarantine log record written before drop
// identifiers existed.
type unidentifiedRecord struct {
	quarantineTable string
	applyIdentifier string
	sourceSchema    string
	sourceTable     string
}

// dropID derives the record's identifier the way the apply that wrote it
// would have. A record with no apply identifier names no drop to share an ID
// with, so its quarantine table, which is unique on the server, stands in
// for the apply and keeps its ID apart from every other record's.
func (r unidentifiedRecord) dropID() string {
	if r.applyIdentifier == "" {
		return engine.PendingDropID(r.quarantineTable, r.sourceSchema, r.sourceTable)
	}
	return engine.PendingDropID(r.applyIdentifier, r.sourceSchema, r.sourceTable)
}

// logHasColumn reports whether the quarantine log has the named column. A log
// created before the drop identifier or the status existed lacks it until its
// next write adds it, so a reader that selects one checks first.
func logHasColumn(ctx context.Context, q rowQuerier, column string) (bool, error) {
	var found int
	err := q.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM information_schema.columns WHERE table_schema = ? AND table_name = ? AND column_name = ?",
		Database, LogTable, column).Scan(&found)
	if err != nil {
		return false, fmt.Errorf("look up the %s column of %s.%s: %w", column, Database, LogTable, err)
	}
	return found > 0, nil
}

// dropIdentifierSelect is the select-list expression for a record's drop
// identifier: the column when the log has it, and NULL for a log created
// before it existed.
func dropIdentifierSelect(hasDropID bool) string {
	if hasDropID {
		return dropIdentifierColumn
	}
	return "NULL"
}

// recordMatchingMove returns the drop identifier of the log's record of
// table's destination when it names the same apply and source, nil when the
// log has no record of the destination, and an error when it is recorded for
// a different apply or source. A record written before drop identifiers
// existed returns an empty identifier.
func recordMatchingMove(ctx context.Context, q rowQuerier, table QuarantinedTable, applyIdentifier string) (*string, error) {
	var recordedSchema, recordedTable, recordedApply string
	var recordedDropID sql.NullString
	err := q.QueryRowContext(ctx,
		"SELECT source_schema, source_table, apply_identifier, "+dropIdentifierColumn+" FROM `"+Database+"`.`"+LogTable+"` WHERE quarantine_table = ?",
		table.QuarantineTable).Scan(&recordedSchema, &recordedTable, &recordedApply, &recordedDropID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read quarantine log record of %s: %w", table.QuarantineTable, err)
	}
	if recordedSchema != table.SchemaName || recordedTable != table.TableName || recordedApply != applyIdentifier {
		return nil, fmt.Errorf("record quarantine of %s.%s as %s for apply %s: %s is already recorded as the quarantine of %s.%s by apply %s",
			table.SchemaName, table.TableName, table.QuarantineTable, applyIdentifier,
			table.QuarantineTable, recordedSchema, recordedTable, recordedApply)
	}
	return &recordedDropID.String, nil
}

// RecordedQuarantines returns every quarantine the apply named applyIdentifier
// recorded for schemaName.tableName, oldest first, or none when the target has
// no quarantine log. A record says only that the apply set out to move the
// table: the caller checks that the copy it names exists.
//
// The log is read directly, and only the server saying the log or its database
// does not exist counts as having no log. Asking information_schema first would
// read a log the account has lost its privileges on as absent, since MySQL
// lists only the tables an account holds a privilege on; a log that exists but
// cannot be read is an error, so the caller does not take a missing record for
// a table that was never quarantined.
func RecordedQuarantines(ctx context.Context, db *sql.DB, applyIdentifier, schemaName, tableName string) ([]QuarantinedTable, error) {
	rows, err := db.QueryContext(ctx,
		"SELECT quarantine_table FROM `"+Database+"`.`"+LogTable+"` "+
			"WHERE apply_identifier = ? AND source_schema = ? AND source_table = ? ORDER BY quarantined_at, quarantine_table",
		applyIdentifier, schemaName, tableName)
	if isMissingTable(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read recorded quarantines of %s.%s for apply %s: %w", schemaName, tableName, applyIdentifier, err)
	}
	defer utils.CloseAndLog(rows)
	var recorded []QuarantinedTable
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, fmt.Errorf("scan recorded quarantine of %s.%s: %w", schemaName, tableName, err)
		}
		recorded = append(recorded, QuarantinedTable{
			SchemaName: schemaName, TableName: tableName, QuarantineSchema: Database, QuarantineTable: name,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate recorded quarantines of %s.%s: %w", schemaName, tableName, err)
	}
	return recorded, nil
}

// The server errors that say a table does not exist: ER_BAD_DB_ERROR when its
// database is missing and ER_NO_SUCH_TABLE when the database exists without
// it. A denied read is neither; it is reported, not read as an absent table.
const erBadDB = 1049

// isMissingTable reports whether err is the server saying a table, or the
// database that holds it, does not exist.
func isMissingTable(err error) bool {
	return mysqlerr.Is(err, erBadDB, mysqlerr.NoSuchTable)
}

// expiredLogRecords returns the log records the cleaner may delete, given the
// pending drops tables still present after the pass (see prunableLogRecords),
// and whether the log has the status column. A recorded copy's record is
// never among them: the drop driver that expires the copy prunes its record
// too. Nor is a fence, which has no copy to age out: it is what keeps a move
// its apply settled before from ever landing, so it stays.
func expiredLogRecords(ctx context.Context, conn *sql.Conn, tables []string, recorded map[string]struct{}, cutoff time.Time) ([]string, bool, error) {
	hasStatus := true
	rows, err := conn.QueryContext(ctx, "SELECT quarantine_table FROM `"+Database+"`.`"+LogTable+"` WHERE "+statusColumn+" <> ?", statusFenced)
	if mysqlerr.Is(err, erBadFieldError) {
		// A log created before the status column existed holds no fence.
		hasStatus = false
		rows, err = conn.QueryContext(ctx, "SELECT quarantine_table FROM `"+Database+"`.`"+LogTable+"`")
	}
	if err != nil {
		return nil, false, fmt.Errorf("read %s.%s: %w", Database, LogTable, err)
	}
	defer utils.CloseAndLog(rows)
	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, false, fmt.Errorf("scan %s.%s record: %w", Database, LogTable, err)
		}
		names = append(names, name)
	}
	if err := rows.Err(); err != nil {
		return nil, false, fmt.Errorf("iterate %s.%s: %w", Database, LogTable, err)
	}
	return prunableLogRecords(unrecordedCopies(names, recorded), tables, cutoff, ParseTimestamp), hasStatus, nil
}

// recordedCopies returns the copies the quarantine log marks recorded, keyed
// by their lower-cased names, since a server with lower_case_table_names set
// lists a copy under a folded name, and whether the log has the mark at all.
// A target with no log, and a log created before the mark existed, record
// none. The log is read directly, so a log that exists but cannot be read is
// an error rather than a log with nothing recorded.
func recordedCopies(ctx context.Context, conn *sql.Conn, logger *slog.Logger) (map[string]struct{}, bool, error) {
	rows, err := conn.QueryContext(ctx, "SELECT quarantine_table FROM `"+Database+"`.`"+LogTable+"` WHERE `"+recordedColumn+"` = 1")
	if isMissingTable(err) {
		logger.Debug("pending drops: the target has no quarantine log, so it records no copy for a control plane",
			"quarantine_log", Database+"."+LogTable)
		return map[string]struct{}{}, false, nil
	}
	if mysqlerr.Is(err, erBadFieldError) {
		recorded, err := logBeforeTheRecordedMark(ctx, conn, logger, err)
		return recorded, false, err
	}
	if err != nil {
		return nil, false, fmt.Errorf("read the recorded copies in %s.%s: %w", Database, LogTable, err)
	}
	defer utils.CloseAndLog(rows)
	recorded := map[string]struct{}{}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, false, fmt.Errorf("scan a recorded copy in %s.%s: %w", Database, LogTable, err)
		}
		recorded[strings.ToLower(name)] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		return nil, false, fmt.Errorf("iterate the recorded copies in %s.%s: %w", Database, LogTable, err)
	}
	return recorded, true, nil
}

// logBeforeTheRecordedMark handles a read of the recorded mark that named an
// unknown column. A log written before the mark existed lacks only the mark,
// and records no copy. The same error also names a log missing its
// quarantine_table column, which is damaged, so the name column is read on its
// own first: a log that fails that read is an error, never one with nothing
// recorded.
func logBeforeTheRecordedMark(ctx context.Context, conn *sql.Conn, logger *slog.Logger, markErr error) (map[string]struct{}, error) {
	rows, err := conn.QueryContext(ctx, "SELECT quarantine_table FROM `"+Database+"`.`"+LogTable+"` LIMIT 0")
	if err != nil {
		return nil, fmt.Errorf("read the recorded copies in %s.%s: the log has no %s column and its quarantine_table column cannot be read: %w (reading the mark: %w)",
			Database, LogTable, recordedColumn, err, markErr)
	}
	utils.CloseAndLog(rows)
	logger.Debug("pending drops: the quarantine log predates the recorded mark, so it records no copy for a control plane",
		"quarantine_log", Database+"."+LogTable)
	return map[string]struct{}{}, nil
}

// isRecorded reports whether the copy named name is in recorded, the set
// recordedCopies returns.
func isRecorded(recorded map[string]struct{}, name string) bool {
	_, ok := recorded[strings.ToLower(name)]
	return ok
}

// unrecordedCopies returns the names in names that recorded does not hold.
func unrecordedCopies(names []string, recorded map[string]struct{}) []string {
	var unrecorded []string
	for _, name := range names {
		if !isRecorded(recorded, name) {
			unrecorded = append(unrecorded, name)
		}
	}
	return unrecorded
}

// prunableLogRecords returns the recorded copies whose log records may be
// deleted: copies past retention that are no longer among remaining, either
// because a pass dropped them or because their RENAME never landed. A record
// of a copy that still exists stays until the copy is dropped.
//
// Retention is measured from the timestamp in the copy's name, which the
// RENAME and its record share, so a record is pruned only once a RENAME still
// waiting to land would produce a copy that is itself past retention and
// dropped by the next pass. Such a copy is not recoverable through the record
// either way, so nothing a record could still explain is pruned ahead of it.
//
// Names are matched case-insensitively, as Destinations chooses them: a server
// with lower_case_table_names set lists a copy under a folded name while its
// record keeps the casing the quarantine chose, and an exact match would read
// that live copy as gone and delete the only record of which apply moved it.
// PostgreSQL compares names exactly, so folding there can only keep a record
// longer, never prune one early.
//
// quarantinedAt reads the time from a recorded name: ParseTimestamp for a
// MySQL copy, ParseQuarantineSchemaTimestamp for a PostgreSQL schema.
func prunableLogRecords(recorded, remaining []string, cutoff time.Time, quarantinedAt func(string) (time.Time, bool)) []string {
	existing := make(map[string]struct{}, len(remaining))
	for _, name := range remaining {
		existing[strings.ToLower(name)] = struct{}{}
	}
	var prunable []string
	for _, name := range recorded {
		if _, ok := existing[strings.ToLower(name)]; ok {
			continue
		}
		at, ok := quarantinedAt(name)
		if !ok || !at.Before(cutoff) {
			continue
		}
		prunable = append(prunable, name)
	}
	return prunable
}
