// pendingdrops.go quarantines dropped tables instead of executing DROP TABLE.
// The table is renamed into the pending drops database with a timestamp prefix
// so its data stays recoverable until the retention period expires.
package spirit

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/block/spirit/pkg/utils"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/metrics"
	"github.com/block/schemabot/pkg/mysqlconn"
	"github.com/block/schemabot/pkg/mysqlerr"
	"github.com/block/schemabot/pkg/pendingdrops"
)

// quarantineDroppedTables executes a DROP TABLE statement as a quarantine:
// every table named in the statement is renamed into the pending drops
// database instead of being dropped. IF EXISTS semantics are preserved —
// missing tables are skipped when the statement allows it — and a table this
// schema change already quarantined is skipped when the DROP phase replays.
func (e *Engine) quarantineDroppedTables(ctx context.Context, host, username, password, database, stmt string) error {
	dropStmt, err := parseDropTableStatement(stmt)
	if err != nil {
		return err
	}
	// DROP VIEW and DROP TEMPORARY TABLE also parse as DropTableStmt. Neither
	// holds recoverable table data, and neither can be renamed into the pending
	// drops database with table semantics, so execute them as written.
	if isNonTableDrop(dropStmt) {
		e.logger.Info("executing non-table drop directly without pending drops quarantine",
			"database", database,
			"statement", stmt,
			"is_view", dropStmt.IsView,
			"temporary_keyword", dropStmt.TemporaryKeyword,
		)
		if err := e.executeSingleStatement(ctx, host, username, password, database, stmt); err != nil {
			return fmt.Errorf("execute non-table drop directly: %w", err)
		}
		return nil
	}

	db, err := mysqlconn.Open(targetDSN(host, username, password, database))
	if err != nil {
		return fmt.Errorf("open database %s: %w", database, err)
	}
	defer utils.CloseAndLog(db)
	if err := db.PingContext(ctx); err != nil {
		return fmt.Errorf("ping database %s: %w", database, err)
	}

	targets := dropTableTargets(dropStmt, database)
	tables := make([]pendingdrops.TableMove, 0, len(targets))
	// The copies in pending drops are noted after each table is seen on the
	// target, never before. A copy that was already there when the table was
	// seen holds an older table of the same name, and reading the copies
	// second is what guarantees every such copy is noted. When the RENAME
	// below is overtaken, only a copy that was not noted can be where the
	// table went. A copy that arrives between the two reads is noted too, so
	// a drop that an earlier attempt's RENAME finished in that window fails;
	// the next replay finds the table gone and its copy recorded, and skips
	// it.
	var copiesBeforeRename []pendingdrops.QuarantinedTable
	for _, target := range targets {
		exists, err := tableExistsInSchema(ctx, db, target.schema, target.table)
		if err != nil {
			return fmt.Errorf("check table `%s`.`%s` exists: %w", target.schema, target.table, err)
		}
		if !exists {
			if err := e.resolveMissingDropTarget(ctx, db, target, dropStmt.IfExists); err != nil {
				return err
			}
			continue
		}
		if e.dropTargetSeenWindow != nil {
			e.dropTargetSeenWindow()
		}
		existingCopies, err := e.existingRecordedCopies(ctx, db, target)
		if err != nil {
			return fmt.Errorf("note which recorded copies of `%s`.`%s` are already in pending drops: %w", target.schema, target.table, err)
		}
		copiesBeforeRename = append(copiesBeforeRename, existingCopies...)
		tables = append(tables, pendingdrops.TableMove{SchemaName: target.schema, TableName: target.table})
	}

	// The destinations are recorded before the RENAME is issued, not after it
	// returns. A stop ends a RENAME that is waiting on a metadata lock on the
	// server, but a process that exits mid-RENAME, or a stop that cannot
	// confirm the RENAME ended, leaves it for the server to complete once the
	// lock is released, so the table ends up in pending drops with nothing to
	// say this attempt put it there.
	// Recording first keeps the replay honest either way: if the RENAME never
	// landed the source table still exists and is quarantined again under a
	// new destination; if it landed the recorded copy exists and the replay
	// skips the table. A new destination is added to the record rather than
	// replacing it, so a retry never loses the destination of a RENAME that
	// may yet land. A move holds the cleanup lock until its RENAME ends, so
	// the replay's record waits for an abandoned RENAME on the same server to
	// finish, and the earlier destination stays recorded in case it landed.
	moved, err := pendingdrops.Destinations(tables, time.Now())
	if err != nil {
		return fmt.Errorf("quarantine DROP TABLE targets: %w", err)
	}
	for _, table := range moved {
		e.recordQuarantinedDrop(table)
	}
	// The durable record follows the same rule as the one in memory: it is
	// written before the RENAME, under the same hold of the server's cleanup
	// lock. A drop that cannot record which apply moved the table does not
	// run, so no copy lands in pending drops that a later attempt cannot
	// recognize as its own, and a drop a settle has fenced renames nothing.
	applyIdentifier := ""
	if running := e.runningDropIdentity(); running != nil {
		applyIdentifier = running.applyIdentifier
		for i := range moved {
			moved[i].DropID = running.dropID(moved[i].SchemaName, moved[i].TableName)
		}
	} else {
		e.changeLogger().Debug("schema change names no apply; the quarantine is recorded in this process only and a replay in another process will not recognize the copies",
			"database", database,
			"tables", quarantinedSourceTables(moved),
		)
	}
	recorded, err := pendingdrops.Quarantine(ctx, db, e.changeLogger(), applyIdentifier, moved, time.Now())
	if recorded != nil {
		// The same destinations, each with the drop identifier its record
		// carries.
		moved = recorded
	}
	if err != nil {
		// ER_NO_SUCH_TABLE is what the RENAME returns when a source table is
		// gone by the time the server runs it.
		if !mysqlerr.Is(err, mysqlerr.NoSuchTable) {
			return fmt.Errorf("quarantine DROP TABLE targets: %w", err)
		}
		return e.resolveOvertakenQuarantine(ctx, db, moved, copiesBeforeRename, err)
	}
	for _, table := range moved {
		e.logger.Info("DROP TABLE intercepted: table quarantined in pending drops and recoverable until the retention period expires",
			"database", table.SchemaName,
			"table", table.TableName,
			"quarantine_database", table.QuarantineSchema,
			"quarantine_table", table.QuarantineTable,
			"drop_id", table.DropID,
		)
		// Route the quarantine location to the apply log so operators can find
		// the table for recovery without querying information_schema. The line
		// names the source schema as well as the table: a shortened quarantine
		// name cannot be mapped back to its source on its own, and the log is
		// keyed by table name, so this is the one place that ties `schema`.`table`
		// to the copy that holds its rows.
		e.emitTableLog(table.TableName, quarantinedLogLine(table))
		metrics.RecordPendingDropMoved(ctx, table.SchemaName)
		e.recordMovedCopy(table)
	}
	return nil
}

// quarantinedLogLine is the apply log line that tells an operator where a
// dropped table went. It names the drop identifier when the quarantine log
// recorded one, since that is what a restore takes.
func quarantinedLogLine(table pendingdrops.QuarantinedTable) string {
	if table.DropID == "" {
		return fmt.Sprintf("table `%s`.`%s` quarantined as `%s`.`%s`; recoverable until the pending drops retention period expires",
			table.SchemaName, table.TableName, table.QuarantineSchema, table.QuarantineTable)
	}
	return fmt.Sprintf("table `%s`.`%s` quarantined as `%s`.`%s` (%s); recoverable until the pending drops retention period expires",
		table.SchemaName, table.TableName, table.QuarantineSchema, table.QuarantineTable, table.DropID)
}

// resolveOvertakenQuarantine decides what a quarantine RENAME that found a
// source table missing means. The tables were all present when this attempt
// checked them, so another statement moved one away while the RENAME waited.
// The expected one is a RENAME an earlier attempt of this schema change
// abandoned while it waited on a metadata lock, which the server completed
// first at the destination that attempt recorded. RENAME TABLE moves every
// table or none, so this attempt moved nothing; the statement is done only if
// every table is now at a destination this schema change recorded for it.
// Anything less returns renameErr: a table still on the target was not
// quarantined, and a table found nowhere is not held by SchemaBot.
//
// A recorded copy in copiesBeforeRename does not count. Every copy that was
// in pending drops while the table was still on the target is in that set,
// and such a copy holds an older table of the same name, so the rows of the
// table that just went missing are not in it. The set can also name a copy
// that arrived just after the table was seen; refusing that one costs a
// retry, where accepting an older copy would report rows as recoverable that
// are not there.
func (e *Engine) resolveOvertakenQuarantine(ctx context.Context, db *sql.DB, moved, copiesBeforeRename []pendingdrops.QuarantinedTable, renameErr error) error {
	copies := make([]pendingdrops.QuarantinedTable, 0, len(moved))
	for _, table := range moved {
		target := dropTarget{schema: table.SchemaName, table: table.TableName}
		stillOnTarget, err := tableExistsInSchema(ctx, db, target.schema, target.table)
		if err != nil {
			return fmt.Errorf("quarantine DROP TABLE targets: %w; checking whether an earlier attempt already moved them failed: %w", renameErr, err)
		}
		if stillOnTarget {
			e.changeLogger().Warn("quarantine RENAME found a DROP TABLE target missing, and this target is still in place and was not quarantined; failing the statement",
				"database", target.schema, "table", target.table)
			return fmt.Errorf("quarantine DROP TABLE targets: %w", renameErr)
		}
		recorded, err := e.recordedQuarantines(ctx, db, target)
		if err != nil {
			return fmt.Errorf("quarantine DROP TABLE targets: %w; checking whether an earlier attempt already moved them failed: %w", renameErr, err)
		}
		candidates := slices.DeleteFunc(slices.Clone(recorded), func(prior pendingdrops.QuarantinedTable) bool {
			return containsCopy(copiesBeforeRename, prior)
		})
		prior, found, err := findRecordedCopy(ctx, db, candidates)
		if err != nil {
			return fmt.Errorf("quarantine DROP TABLE targets: %w; checking whether an earlier attempt already moved them failed: %w", renameErr, err)
		}
		if !found {
			e.changeLogger().Warn("quarantine RENAME found a DROP TABLE target missing and no copy this schema change recorded that appeared after the table was checked holds it; failing the statement",
				"database", target.schema, "table", target.table,
				"recorded_copies", len(recorded),
				"copies_already_present_before_rename", len(recorded)-len(candidates))
			return fmt.Errorf("quarantine DROP TABLE targets: %w", renameErr)
		}
		copies = append(copies, prior)
	}
	for _, prior := range copies {
		e.logger.Info("DROP TABLE target was quarantined by an earlier attempt's RENAME while this attempt's RENAME waited; treating it as quarantined",
			"database", prior.SchemaName,
			"table", prior.TableName,
			"quarantine_database", prior.QuarantineSchema,
			"quarantine_table", prior.QuarantineTable,
		)
		e.emitTableLog(prior.TableName,
			fmt.Sprintf("table `%s`.`%s` already quarantined as `%s`.`%s` earlier in this schema change; recoverable until the pending drops retention period expires",
				prior.SchemaName, prior.TableName, prior.QuarantineSchema, prior.QuarantineTable))
		e.recordMovedCopy(prior)
	}
	return nil
}

// resolveMissingDropTarget decides what to do with a DROP TABLE target that is
// no longer in the target database. The DROP phase replays from its first
// statement when a stopped schema change resumes through the engine's own
// Start, so a table this attempt already quarantined is found missing on the
// replay. That is the state the plan asked for, with the data in pending
// drops, so it is skipped. IF EXISTS tolerates any other missing table, as
// MySQL does. A missing table this attempt never quarantined fails the
// statement: SchemaBot holds no copy of it, and reporting the drop done would
// tell an operator the data is recoverable when it is not.
//
// The record is the running schema change's own, in this process, together
// with the target's quarantine log for the apply it belongs to. The log is what
// a resume in another process, or after a restart, finds: its in-memory record
// starts empty, and the log still names the copies earlier attempts of the
// same apply moved the table to.
func (e *Engine) resolveMissingDropTarget(ctx context.Context, db *sql.DB, target dropTarget, ifExists bool) error {
	logger := e.changeLogger()
	recorded, err := e.recordedQuarantines(ctx, db, target)
	if err != nil {
		return err
	}
	if len(recorded) > 0 {
		prior, found, err := findRecordedCopy(ctx, db, recorded)
		if err != nil {
			return err
		}
		if !found {
			// The record is written before the RENAME, so a missing copy means
			// either that retention has removed a copy that did land or that
			// the RENAME never landed and the table went missing some other
			// way. Neither leaves SchemaBot holding the data, so the statement
			// fails rather than report a drop that is final as recoverable.
			return engine.OperatorErrorf(nil,
				"DROP TABLE target `%s` does not exist and %s: "+
					"either the pending drops retention period has removed it or the quarantine never completed. "+
					"The drop is final and its data is not recoverable through SchemaBot; plan the schema change again against the live schema before resuming it, so a table that is already gone is not dropped again",
				target.table, describeMissingCopies(recorded))
		}
		logger.Info("DROP TABLE target was already quarantined by this attempt, skipping quarantine",
			"database", target.schema,
			"table", target.table,
			"quarantine_database", prior.QuarantineSchema,
			"quarantine_table", prior.QuarantineTable,
		)
		e.emitTableLog(target.table,
			fmt.Sprintf("table already quarantined as `%s`.`%s` earlier in this schema change; nothing left to quarantine",
				prior.QuarantineSchema, prior.QuarantineTable))
		e.recordMovedCopy(prior)
		return nil
	}
	if ifExists {
		logger.Info("DROP TABLE IF EXISTS target does not exist, skipping quarantine",
			"database", target.schema,
			"table", target.table,
		)
		return nil
	}
	return engine.OperatorErrorf(nil,
		"DROP TABLE target `%s` does not exist and was not quarantined by this attempt of the schema change",
		target.table)
}

// recordQuarantinedDrop remembers that the running schema change is moving a
// table into pending drops, so a replay of the DROP phase recognizes the
// table as its own work rather than as a table that vanished. The record is
// keyed by the exact source schema and table names the DROP statement
// carries, the same exact matching the differ applies to table names. A
// replay re-parses the same statement text, so the key matches; a statement
// edited between attempts to spell the name in a different case, which MySQL
// treats as the same table under lower_case_table_names=1, misses the record
// and takes the failing path.
func (e *Engine) recordQuarantinedDrop(table pendingdrops.QuarantinedTable) {
	e.mu.Lock()
	defer e.mu.Unlock()
	rm := e.runningSchemaChange
	if rm == nil {
		// Only a concurrent Drain clears the tracked change while a
		// quarantine is in flight. Losing the record is not a reason to fail
		// the quarantine itself; the consequence is confined to a later replay.
		e.logger.Warn("no running schema change to record quarantined table on; a replayed DROP phase will fail on this table",
			"database", table.SchemaName,
			"table", table.TableName,
			"quarantine_table", table.QuarantineTable,
		)
		return
	}
	if rm.quarantinedDrops == nil {
		rm.quarantinedDrops = make(map[dropTarget][]pendingdrops.QuarantinedTable)
	}
	key := dropTarget{schema: table.SchemaName, table: table.TableName}
	rm.quarantinedDrops[key] = append(rm.quarantinedDrops[key], table)
}

// recordMovedCopy adds a copy known to hold a dropped table's data to the
// copies the running schema change reports, once per quarantine table. A copy
// read back from the quarantine log carries no drop ID, so it gets the one the
// running schema change derives, which is the ID its record was written with.
func (e *Engine) recordMovedCopy(table pendingdrops.QuarantinedTable) {
	dropID := table.DropID
	if dropID == "" {
		if running := e.runningDropIdentity(); running != nil {
			dropID = running.dropID(table.SchemaName, table.TableName)
		}
	}
	moved := engine.MovedCopy{
		SourceNamespace:     table.SchemaName,
		SourceTable:         table.TableName,
		QuarantineNamespace: table.QuarantineSchema,
		QuarantineTable:     table.QuarantineTable,
		DropID:              dropID,
	}
	if quarantinedAt, ok := pendingdrops.ParseTimestamp(table.QuarantineTable); ok {
		moved.QuarantinedAt = quarantinedAt
	} else {
		e.logger.Warn("moved copy name carries no quarantine time; its pending drop is recorded without one",
			"database", table.SchemaName,
			"table", table.TableName,
			"quarantine_table", table.QuarantineTable,
		)
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	rm := e.runningSchemaChange
	if rm == nil {
		// Only a concurrent Drain clears the tracked change while a
		// quarantine is in flight. The copy is in place and in the
		// quarantine log; only this attempt's report of it is lost.
		e.logger.Warn("no running schema change to report the moved copy on; the copy stays in pending drops but this attempt's progress does not list it",
			"database", moved.SourceNamespace,
			"table", moved.SourceTable,
			"quarantine_table", moved.QuarantineTable,
		)
		return
	}
	for _, existing := range rm.movedCopies {
		if existing.QuarantineNamespace == moved.QuarantineNamespace && existing.QuarantineTable == moved.QuarantineTable {
			e.logger.Debug("moved copy already reported by this schema change",
				"database", moved.SourceNamespace,
				"table", moved.SourceTable,
				"quarantine_table", moved.QuarantineTable,
			)
			return
		}
	}
	rm.movedCopies = append(rm.movedCopies, moved)
}

// recordedQuarantines returns every destination recorded for target by the
// running schema change: the target's quarantine log for its apply first, then
// the in-memory record, without repeating a destination both hold. A log that
// cannot be read fails the statement rather than reading as no record.
func (e *Engine) recordedQuarantines(ctx context.Context, db *sql.DB, target dropTarget) ([]pendingdrops.QuarantinedTable, error) {
	var recorded []pendingdrops.QuarantinedTable
	if applyIdentifier := e.runningApplyIdentifier(); applyIdentifier != "" {
		durable, err := pendingdrops.RecordedQuarantines(ctx, db, applyIdentifier, target.schema, target.table)
		if err != nil {
			return nil, fmt.Errorf("read which copies apply %s recorded for DROP TABLE target `%s`.`%s`: %w", applyIdentifier, target.schema, target.table, err)
		}
		recorded = durable
	} else {
		e.changeLogger().Debug("schema change names no apply; only this process's record says whether the DROP TABLE target was already quarantined",
			"database", target.schema,
			"table", target.table,
		)
	}
	for _, table := range e.quarantinedDrops(target) {
		if !slices.ContainsFunc(recorded, func(r pendingdrops.QuarantinedTable) bool { return r.QuarantineTable == table.QuarantineTable }) {
			recorded = append(recorded, table)
		}
	}
	return recorded, nil
}

// runningApplyIdentifier returns the apply the running schema change belongs
// to, or "" when there is none or it names no apply.
func (e *Engine) runningApplyIdentifier() string {
	if running := e.runningDropIdentity(); running != nil {
		return running.applyIdentifier
	}
	return ""
}

// dropIdentity is what a schema change derives its quarantined tables' drop
// IDs from: the apply as the control plane that admitted it names it, and the
// schema repository's name for each physical schema, both the same on every
// target of the apply.
type dropIdentity struct {
	applyIdentifier       string
	originApplyIdentifier string
	canonicalSchemas      map[string]string
}

// dropID returns the drop ID of the schema's table. The origin is
// applyIdentifier itself when the control plane named none, as when one
// server admits and drives the apply.
func (d *dropIdentity) dropID(schemaName, tableName string) string {
	origin := d.originApplyIdentifier
	if origin == "" {
		origin = d.applyIdentifier
	}
	if canonical, ok := d.canonicalSchemas[schemaName]; ok {
		schemaName = canonical
	}
	return engine.PendingDropID(origin, schemaName, tableName)
}

// runningDropIdentity returns the drop identity of the running schema change,
// or nil when there is none or it names no apply.
func (e *Engine) runningDropIdentity() *dropIdentity {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.runningSchemaChange == nil || e.runningSchemaChange.applyIdentifier == "" {
		return nil
	}
	return &dropIdentity{
		applyIdentifier:       e.runningSchemaChange.applyIdentifier,
		originApplyIdentifier: e.runningSchemaChange.originApplyIdentifier,
		canonicalSchemas:      e.runningSchemaChange.canonicalSchemas,
	}
}

// quarantinedDrops returns every destination the running schema change
// recorded for target, oldest first.
func (e *Engine) quarantinedDrops(target dropTarget) []pendingdrops.QuarantinedTable {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.runningSchemaChange == nil {
		return nil
	}
	return slices.Clone(e.runningSchemaChange.quarantinedDrops[target])
}

// findRecordedCopy returns the recorded destination that holds the table's
// data. At most one RENAME of a table can land, since the first to land takes
// the source table away from the rest, so the first copy found is the one.
func findRecordedCopy(ctx context.Context, db *sql.DB, recorded []pendingdrops.QuarantinedTable) (pendingdrops.QuarantinedTable, bool, error) {
	for _, prior := range recorded {
		exists, err := tableExistsInSchema(ctx, db, prior.QuarantineSchema, prior.QuarantineTable)
		if err != nil {
			return pendingdrops.QuarantinedTable{}, false, fmt.Errorf("check recorded pending drops table `%s` exists: %w", prior.QuarantineTable, err)
		}
		if exists {
			return prior, true, nil
		}
	}
	return pendingdrops.QuarantinedTable{}, false, nil
}

// existingRecordedCopies returns the copies recorded for target that are in
// pending drops now. The existence of each copy is checked only when the
// schema change recorded any, so a target with no record costs one read of
// the quarantine log.
func (e *Engine) existingRecordedCopies(ctx context.Context, db *sql.DB, target dropTarget) ([]pendingdrops.QuarantinedTable, error) {
	recorded, err := e.recordedQuarantines(ctx, db, target)
	if err != nil {
		return nil, err
	}
	var existing []pendingdrops.QuarantinedTable
	for _, prior := range recorded {
		exists, err := tableExistsInSchema(ctx, db, prior.QuarantineSchema, prior.QuarantineTable)
		if err != nil {
			return nil, fmt.Errorf("check recorded pending drops table `%s` exists: %w", prior.QuarantineTable, err)
		}
		if exists {
			existing = append(existing, prior)
		}
	}
	return existing, nil
}

// containsCopy reports whether copies names the same pending drops table as
// table.
func containsCopy(copies []pendingdrops.QuarantinedTable, table pendingdrops.QuarantinedTable) bool {
	return slices.ContainsFunc(copies, func(c pendingdrops.QuarantinedTable) bool {
		return c.QuarantineSchema == table.QuarantineSchema && c.QuarantineTable == table.QuarantineTable
	})
}

// quarantinedSourceTables names the source tables of moved as `schema`.`table`
// for a log line.
func quarantinedSourceTables(moved []pendingdrops.QuarantinedTable) []string {
	names := make([]string, 0, len(moved))
	for _, table := range moved {
		names = append(names, fmt.Sprintf("`%s`.`%s`", table.SchemaName, table.TableName))
	}
	return names
}

// describeMissingCopies names the recorded destinations a missing DROP target
// was expected at, for the operator message that reports none of them exist.
func describeMissingCopies(recorded []pendingdrops.QuarantinedTable) string {
	names := make([]string, 0, len(recorded))
	for _, prior := range recorded {
		names = append(names, fmt.Sprintf("`%s`.`%s`", prior.QuarantineSchema, prior.QuarantineTable))
	}
	if len(names) == 1 {
		return "the pending drops copy this attempt recorded for it, " + names[0] + ", is not present"
	}
	return "none of the pending drops copies this attempt recorded for it (" + strings.Join(names, ", ") + ") is present"
}

// tableExistsInSchema checks if a table exists in the given schema.
func tableExistsInSchema(ctx context.Context, db *sql.DB, schemaName, tableName string) (bool, error) {
	var count int
	err := db.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = ? AND table_name = ?",
		schemaName, tableName).Scan(&count)
	if err != nil {
		return false, fmt.Errorf("query information_schema.tables for `%s`.`%s`: %w", schemaName, tableName, err)
	}
	return count > 0, nil
}
