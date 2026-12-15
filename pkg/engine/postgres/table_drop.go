package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/block/pg-sprite/pkg/executor"
	"github.com/block/pg-sprite/pkg/preflight"
	"github.com/block/pg-sprite/pkg/progress"
	"github.com/block/pg-sprite/pkg/schemadiff"
	"github.com/block/spirit/pkg/utils"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/metrics"
	"github.com/block/schemabot/pkg/pendingdrops"
	"github.com/block/schemabot/pkg/schema"
)

// reviewedTableDropMetadataKey is the engine.TableChange.Metadata key under
// which the plan records the definition of a table it drops, rendered by
// schemadiff.DroppedTableDefinition. The apply hands it to pg-sprite, which
// reads the table again under its lock and drops nothing when the table no
// longer has that definition.
const reviewedTableDropMetadataKey = "postgres_reviewed_table_drop"

// tableDropPlan is the outcome of planning the drops of a namespace's
// undeclared tables: the tables to drop, in the order the apply must drop
// them, each with its reviewed definition, and the tables the plan cannot
// drop, each with its independent causes, the first of which says why the
// plan drops the table at all.
type tableDropPlan struct {
	order       []string
	definitions map[string]string
	blocked     map[string][]string
}

// planTableDrops decides which undeclared tables the plan drops and in which
// order, from each table's model read at plan time and the reasons the
// target already gives to refuse a table's drop, such as a view that reads
// it or a role that cannot drop it.
//
// A table the target refuses to drop is blocked. So is a table that belongs
// to a partition or inheritance hierarchy: its drop would reach tables, or
// remove rows of a table, the plan does not show. A table that a foreign key
// of a table that stays references is blocked, since PostgreSQL refuses the
// drop without CASCADE, and SchemaBot never cascades. Every other table is
// dropped, and a table whose referencing tables are dropped too is dropped
// after them, so by the time the apply reaches it no foreign key references
// it. Its definition leaves out those references for the same reason: it is
// the table the apply will find. Tables on a cycle of foreign keys have no
// such order and are blocked, and so, in turn, are the tables they
// reference. A table that a foreign key in another namespace references is
// blocked, since drops in different namespaces have no guaranteed order.
func planTableDrops(namespace string, models map[string]schemadiff.Model, refused map[string][]string) tableDropPlan {
	blocked := map[string][]string{}
	hierarchy := map[string]bool{}
	for name, m := range models {
		blocked[name] = slices.Clone(refused[name])
		if inTableHierarchy(m) {
			// The hierarchy is the reason that decides the drop, so it leads,
			// whatever else the target would refuse.
			blocked[name] = append([]string{hierarchyDropReason(name, m)}, blocked[name]...)
			hierarchy[name] = true
		}
		if len(blocked[name]) == 0 {
			delete(blocked, name)
		}
	}
	plan := tableDropPlan{definitions: map[string]string{}, blocked: map[string][]string{}}
	for {
		blockKeptReferences(namespace, models, blocked)
		order, cycle := dropOrder(namespace, models, blocked)
		if len(cycle) == 0 {
			plan.order = order
			break
		}
		for _, name := range cycle {
			blocked[name] = []string{cycleDropReason}
		}
	}
	for name, reasons := range blocked {
		causes := slices.Clone(reasons)
		if !hierarchy[name] {
			causes[0] = undeclaredTablePreamble(namespace, name) + nextSentence(causes[0])
		}
		plan.blocked[name] = causes
	}
	for _, name := range plan.order {
		// Every table that references a table in the order is dropped
		// before it, so the apply finds no incoming foreign key.
		m := models[name]
		m.ReferencedBy = nil
		m.IncomingForeignKeys = nil
		plan.definitions[name] = schemadiff.DroppedTableDefinition(m)
	}
	return plan
}

// plannedConstraintDrops names, per table, the constraints the namespace's
// planned changes drop. The table drops run after every other change in the
// namespace, so a foreign key dropped there no longer references the tables
// they drop. A blocked step drops nothing, so only a step that runs counts.
func plannedConstraintDrops(changes []engine.TableChange) (map[string]map[string]bool, error) {
	dropped := map[string]map[string]bool{}
	for _, tc := range changes {
		if tc.ExecutionMode == engine.ExecutionModeBlocked {
			continue
		}
		record, err := reviewedDropFromMetadata(tc.Metadata)
		if err != nil {
			return nil, fmt.Errorf("read the planned drop on table %q: %w", tc.Table, err)
		}
		if record == nil || record.Kind != schemadiff.DroppedConstraint {
			continue
		}
		if dropped[tc.Table] == nil {
			dropped[tc.Table] = map[string]bool{}
		}
		dropped[tc.Table][record.Name] = true
	}
	return dropped, nil
}

// withoutPlannedDrops leaves out the incoming foreign keys of tables in the
// namespace that the plan drops before its table drops run.
func withoutPlannedDrops(namespace string, incoming []schemadiff.IncomingForeignKey, dropped map[string]map[string]bool) []schemadiff.IncomingForeignKey {
	return slices.DeleteFunc(slices.Clone(incoming), func(fk schemadiff.IncomingForeignKey) bool {
		return fk.Schema == namespace && dropped[fk.Table][fk.Constraint]
	})
}

// inTableHierarchy reports whether the table is partitioned, a partition, an
// inheritance parent, or an inheritance child.
func inTableHierarchy(m schemadiff.Model) bool {
	return m.PartitionKey != "" || m.IsPartition || len(m.InheritsParents) > 0 || len(m.InheritanceChildren) > 0
}

// blockKeptReferences blocks every table still to be dropped that a foreign
// key of a kept table, or of a table in another namespace, references, until
// no such table remains: blocking a table keeps it, which can in turn keep a
// table it references.
func blockKeptReferences(namespace string, models map[string]schemadiff.Model, blocked map[string][]string) {
	for changed := true; changed; {
		changed = false
		for _, name := range sortedKeys(models) {
			if _, ok := blocked[name]; ok {
				continue
			}
			var kept, otherNamespaces []schemadiff.IncomingForeignKey
			for _, fk := range models[name].IncomingForeignKeys {
				if fk.Schema != namespace {
					otherNamespaces = append(otherNamespaces, fk)
					continue
				}
				if _, dropped := droppedReferrer(namespace, fk, models, blocked); !dropped {
					kept = append(kept, fk)
				}
			}
			var reasons []string
			if len(kept) > 0 {
				reasons = append(reasons, keptReferenceDropReason(namespace, kept))
			}
			if len(otherNamespaces) > 0 {
				reasons = append(reasons, otherNamespaceReferenceDropReason(namespace, otherNamespaces))
			}
			if len(reasons) > 0 {
				blocked[name] = reasons
				changed = true
			}
		}
	}
}

// droppedReferrer resolves an incoming foreign key to the table the plan
// drops that holds it: a table in the plan's namespace, not blocked, with a
// foreign key constraint of that name. A foreign key it cannot resolve that
// way belongs to a table that stays or to a table in another schema, even
// one with the same name.
func droppedReferrer(namespace string, fk schemadiff.IncomingForeignKey, models map[string]schemadiff.Model, blocked map[string][]string) (string, bool) {
	if fk.Schema != namespace {
		return "", false
	}
	if _, ok := blocked[fk.Table]; ok {
		return "", false
	}
	m, ok := models[fk.Table]
	if !ok {
		return "", false
	}
	for _, con := range m.Constraints {
		if strings.HasPrefix(con.Def, "FOREIGN KEY") && con.Name == fk.Constraint {
			return fk.Table, true
		}
	}
	return "", false
}

// foreignKeyName names an incoming foreign key as "table.constraint", with
// the schema in front when the table is in another schema.
func foreignKeyName(namespace string, fk schemadiff.IncomingForeignKey) string {
	if fk.Schema == namespace {
		return fk.Table + "." + fk.Constraint
	}
	return fk.Schema + "." + fk.Table + "." + fk.Constraint
}

// dropOrder orders the tables to drop so each comes after every dropped table
// that references it, choosing by name among tables that are ready so the
// order is stable. When no table is ready, it returns the tables that sit on
// a cycle of foreign keys; the tables those reference wait on the cycle
// without being on it. The caller has blocked every table a kept table
// references, so each incoming foreign key of a table here resolves to a
// dropped table.
func dropOrder(namespace string, models map[string]schemadiff.Model, blocked map[string][]string) (order, cycle []string) {
	waiting := map[string]int{}
	referencedBy := map[string][]string{}
	for _, name := range sortedKeys(models) {
		if _, ok := blocked[name]; ok {
			continue
		}
		waiting[name] += 0
		for _, fk := range models[name].IncomingForeignKeys {
			referrer, _ := droppedReferrer(namespace, fk, models, blocked)
			waiting[name]++
			referencedBy[referrer] = append(referencedBy[referrer], name)
		}
	}
	for len(waiting) > 0 {
		var ready []string
		for name, n := range waiting {
			if n == 0 {
				ready = append(ready, name)
			}
		}
		if len(ready) == 0 {
			return order, onACycle(waiting, referencedBy)
		}
		slices.Sort(ready)
		next := ready[0]
		order = append(order, next)
		delete(waiting, next)
		for _, referenced := range referencedBy[next] {
			waiting[referenced]--
		}
	}
	return order, nil
}

// onACycle returns the waiting tables that reach themselves through the
// foreign keys between waiting tables. When no waiting table is ready, at
// least one cycle exists: each waiting table is referenced by another
// waiting table.
func onACycle(waiting map[string]int, references map[string][]string) []string {
	var members []string
	for _, start := range sortedKeys(waiting) {
		seen := map[string]bool{}
		next := slices.Clone(references[start])
		for len(next) > 0 {
			table := next[len(next)-1]
			next = next[:len(next)-1]
			if _, ok := waiting[table]; !ok || seen[table] {
				continue
			}
			if table == start {
				members = append(members, start)
				break
			}
			seen[table] = true
			next = append(next, references[table]...)
		}
	}
	return members
}

func undeclaredTablePreamble(namespace, table string) string {
	return fmt.Sprintf("table %s exists on the target but no schema file in namespace %s declares it", quoteName(table), quoteName(namespace))
}

// hierarchyDropReason refuses the drop of a table in a partition or
// inheritance hierarchy, whose drop reaches tables or rows the plan does not
// show. It names what the drop would reach and nothing about why the plan
// drops the table, since it reads the same whether a schema file was removed
// or a rollback removes the table it created.
func hierarchyDropReason(table string, m schemadiff.Model) string {
	var reach string
	switch {
	case m.PartitionKey != "":
		reach = "it is partitioned, and dropping it drops its partitions too"
	case m.IsPartition:
		reach = "it is a partition, and dropping it removes rows from its partitioned table"
	case len(m.InheritanceChildren) > 0:
		reach = "other tables inherit from it, and dropping it reaches them"
	default:
		reach = "it inherits from another table, and dropping it removes rows that table returns"
	}
	return fmt.Sprintf("SchemaBot does not drop table %s: %s. Drop it through a separately reviewed process.", quoteName(table), reach)
}

// keptReferenceDropReason refuses a drop that foreign keys of tables staying
// in the plan's namespace reference. The words follow how many keys and how
// many distinct tables hold them, so two keys of one table read as one table.
func keptReferenceDropReason(namespace string, fks []schemadiff.IncomingForeignKey) string {
	keys, tables := len(fks), distinctReferrers(fks, func(fk schemadiff.IncomingForeignKey) string { return fk.Table })
	return fmt.Sprintf("%s %s of %s that %s %s it, so PostgreSQL refuses to drop it",
		plural(keys, "foreign key", "foreign keys"), strings.Join(quoteAll(foreignKeyNames(namespace, fks)), ", "),
		plural(tables, "a table", "tables"), plural(tables, "stays", "stay"), plural(keys, "references", "reference")) +
		" — remove " + plural(keys, "that constraint or its ", "those constraints or their ") +
		plural(tables, "table's schema file", "tables' schema files") + " too and plan again, or declare the table in a schema file"
}

func declaredReferenceDropReason(tables []string) string {
	sorted := slices.Clone(tables)
	slices.Sort(sorted)
	sorted = slices.Compact(sorted)
	n := len(sorted)
	return fmt.Sprintf("the %s of %s %s %s a foreign key that references it, so PostgreSQL refuses to drop it",
		plural(n, "schema file", "schema files"), plural(n, "table", "tables"), strings.Join(quoteAll(sorted), ", "), plural(n, "declares", "declare")) +
		" — remove " + plural(n, "the foreign key from that file", "the foreign keys from those files") +
		" and plan again, or declare the table in a schema file"
}

// otherNamespaceReferenceDropReason refuses a drop that foreign keys in
// other namespaces reference. The words follow how many keys, how many
// distinct tables hold them, and how many distinct namespaces those are in.
func otherNamespaceReferenceDropReason(namespace string, fks []schemadiff.IncomingForeignKey) string {
	keys := len(fks)
	tables := distinctReferrers(fks, func(fk schemadiff.IncomingForeignKey) string { return fk.Schema + "." + fk.Table })
	namespaces := distinctReferrers(fks, func(fk schemadiff.IncomingForeignKey) string { return fk.Schema })
	return fmt.Sprintf("%s %s in %s %s it, and drops in different namespaces have no guaranteed order",
		plural(keys, "foreign key", "foreign keys"), strings.Join(quoteAll(foreignKeyNames(namespace, fks)), ", "),
		plural(namespaces, "another namespace", "other namespaces"), plural(keys, "references", "reference")) +
		" — drop " + plural(keys, "that constraint or its ", "those constraints or their ") +
		plural(tables, "table", "tables") + " first, then plan again, or declare the table in a schema file"
}

func foreignKeyNames(namespace string, fks []schemadiff.IncomingForeignKey) []string {
	names := make([]string, 0, len(fks))
	for _, fk := range fks {
		names = append(names, foreignKeyName(namespace, fk))
	}
	return names
}

// distinctReferrers counts the distinct values key gives the foreign keys.
func distinctReferrers(fks []schemadiff.IncomingForeignKey, key func(schemadiff.IncomingForeignKey) string) int {
	seen := make(map[string]struct{}, len(fks))
	for _, fk := range fks {
		seen[key(fk)] = struct{}{}
	}
	return len(seen)
}

const cycleDropReason = "its foreign keys form a cycle with other tables the plan drops, so no drop order satisfies PostgreSQL" +
	" — remove one foreign key in the cycle and plan again, or declare the table in a schema file"

func dependentsDropReason(dependents []string) string {
	verb := "depend"
	if len(dependents) == 1 {
		verb = "depends"
	}
	return fmt.Sprintf("%s %s on it, so PostgreSQL refuses to drop it", strings.Join(quoteAll(dependents), ", "), verb) +
		" — drop or change those objects and plan again, or declare the table in a schema file"
}

func privilegeDropReason(err *preflight.PrivilegeError) string {
	return "the engine role cannot drop it, because only the table's owner can drop a table — " + privilegeRemedy(err)
}

// tableDropRefusals reads the reasons the target already gives to refuse
// the drop of a table: objects that depend on it, and a role that cannot
// drop it. The server's own refusal at execution stays the backstop for a
// reason that appears after the plan.
func tableDropRefusals(ctx context.Context, pool *pgxpool.Pool, namespace, table string) ([]string, error) {
	var reasons []string
	dependents, err := preflight.ReadTableDropDependents(ctx, pool, namespace, table)
	if err != nil {
		return nil, fmt.Errorf("read the objects that depend on table %q: %w", table, err)
	}
	if len(dependents) > 0 {
		reasons = append(reasons, dependentsDropReason(dependents))
	}
	_, err = preflight.CheckPrivileges(ctx, pool, namespace, table, preflight.Requirement{Tier: tableDropTier})
	if privilegeErr, ok := errors.AsType[*preflight.PrivilegeError](err); ok {
		slog.Info("PostgreSQL table drop refused: the engine role cannot drop the table",
			"namespace", namespace,
			"table", table,
			"check", privilegeErr.Check)
		reasons = append(reasons, privilegeDropReason(privilegeErr))
	} else if err != nil {
		return nil, fmt.Errorf("check the privileges to drop table %q: %w", table, err)
	}
	return reasons, nil
}

// tableDropTier is the access a DROP TABLE needs: PostgreSQL lets only the
// table's owner drop it, and the engine role acts as the owner through
// inheritable membership in the owning role.
const tableDropTier = preflight.TierAlterInPlace

// tableDropForApply admits a planned DROP TABLE. The statement must be
// exactly the drop the plan writes for the change's table in the apply's
// namespace, and the change must carry the definition the plan reviewed, so
// the apply drops only that table and only while it still has that
// definition. ok is false when the planned DDL is anything else.
func tableDropForApply(database, namespace string, tc engine.TableChange, statements []string) (change nativeApply, ok bool, err error) {
	if len(statements) != 1 {
		return nativeApply{}, false, nil
	}
	parser, err := ddl.ParserForDialect(schema.DialectPostgres)
	if err != nil {
		return nativeApply{}, false, fmt.Errorf("select PostgreSQL statement parser: %w", err)
	}
	operation, _, err := parser.Classify(statements[0])
	if err != nil {
		return nativeApply{}, false, fmt.Errorf("classify the planned statement for PostgreSQL table %q: %w", tc.Table, err)
	}
	if operation != ddl.StatementDropTable {
		return nativeApply{}, false, nil
	}
	want := parser.Canonicalize("DROP TABLE " + pgx.Identifier{namespace, tc.Table}.Sanitize())
	if parser.Canonicalize(statements[0]) != want {
		slog.Warn("PostgreSQL apply admission refused a DROP TABLE that is not the plan's drop of its table",
			"database", database, "namespace", namespace, "table", tc.Table)
		return nativeApply{}, false, fmt.Errorf("apply PostgreSQL table %q: the planned DROP TABLE does not drop exactly this table in schema %q. Re-plan and apply again", tc.Table, namespace)
	}
	definition := tc.Metadata[reviewedTableDropMetadataKey]
	if definition == "" {
		slog.Warn("PostgreSQL apply admission refused a table drop the plan did not record",
			"database", database, "namespace", namespace, "table", tc.Table)
		return nativeApply{}, false, fmt.Errorf("apply PostgreSQL table %q: the plan does not record the table this statement drops, so the apply cannot check it is still the table that was reviewed. Re-plan and apply again", tc.Table)
	}
	return nativeApply{database: database, namespace: namespace, table: tc.Table, sql: tc.DDL, steps: 1, droppedTable: definition}, true, nil
}

// executeTableDrop drops one reviewed table through pg-sprite, under the same
// lock and statement limits as every other optimistic statement, or, with
// pending drops on, quarantines it instead (quarantineTable). A table that
// is already gone has reached the state the plan asked for, so it is skipped
// with a warning, as the MySQL engine skips one: a resumed apply meets the
// tables its earlier attempt dropped, and anything else that removed the
// table is worth an operator's attention but not a failed apply.
//
// While a reader or writer holds the table, the drop waits outside the lock
// queue and progress names the holder. A cancel during that wait ends the
// step before the drop requests the table's lock, so the table stays.
func executeTableDrop(ctx context.Context, pool *pgxpool.Pool, change nativeApply, tracker *progress.Tracker, logger *slog.Logger) error {
	if tracker == nil {
		return fmt.Errorf("drop PostgreSQL table %q: progress tracker is required", change.table)
	}
	// A table that is gone fails the check as not found; the drop below
	// then reads its absence under its own transaction and skips it.
	if _, err := preflight.CheckPrivileges(ctx, pool, change.namespace, change.table, preflight.Requirement{Tier: tableDropTier}); err != nil && !errors.Is(err, preflight.ErrTableNotFound) {
		refused := fmt.Errorf("check privileges to drop PostgreSQL table %q.%q: %w", change.namespace, change.table, err)
		// pg-sprite starts and finishes the tracker once the drop runs, so a
		// refusal before it records the one step it would have run.
		tracker.Start(1, progress.OperationOptimistic)
		tracker.Finish(refused)
		return refused
	}
	change.markSingleTransactionStep()
	var err error
	if change.quarantineDrop {
		err = quarantineTable(ctx, pool, change, tracker, logger, time.Now())
	} else {
		err = executor.ExecuteDropTableWithProgress(ctx, pool, change.namespace, change.table, change.droppedTable, tableDropBudget, executor.DefaultRetryPolicy(), tracker)
	}
	if errors.Is(err, executor.ErrTableNotFound) {
		logger.Warn("DROP TABLE target is already absent; nothing to drop",
			"database", change.database, "namespace", change.namespace, "table", change.table)
		metrics.RecordDropTableAlreadyAbsent(ctx, change.database)
		if change.quarantineDrop {
			return reportEarlierMove(ctx, pool, change, logger)
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("drop PostgreSQL table %q.%q: %w", change.namespace, change.table, err)
	}
	return nil
}

// tableDropBudget is the lock and statement limit of a table drop or
// quarantine, the same as every other optimistic statement's.
var tableDropBudget = executor.Budget{LockTimeout: optimisticLockTimeout, StatementTimeout: optimisticStatementLimit}

// quarantineNameAttempts bounds the quarantine schema names one table drop
// tries. A name is taken only by a table of the same name quarantined in the
// same millisecond, or by a record an earlier attempt left for a move that
// never landed, so a free name is found within a few attempts.
const quarantineNameAttempts = 8

// openLockDB opens connections to pool's target for the cleanup lock, prepared
// the way pool prepares its own: the same hook before each connect, which may
// supply credentials, and the same hook after it, which bounds lock and
// statement waits and sets the search_path. A pooler that ignores startup
// parameters would otherwise leave the lock's session, which upgrades the
// quarantine log, with no bound on how long a statement waits.
func openLockDB(pool *pgxpool.Pool) *sql.DB {
	cfg := pool.Config()
	var opts []stdlib.OptionOpenDB
	if cfg.BeforeConnect != nil {
		opts = append(opts, stdlib.OptionBeforeConnect(cfg.BeforeConnect))
	}
	if cfg.AfterConnect != nil {
		opts = append(opts, stdlib.OptionAfterConnect(cfg.AfterConnect))
	}
	return stdlib.OpenDB(*cfg.ConnConfig.Copy(), opts...)
}

// quarantineTable moves the reviewed table into a quarantine schema of its
// own instead of dropping it, through pg-sprite, which makes every check the
// drop makes and refuses in exactly the cases the drop would be refused.
//
// The move runs under the database's cleanup lock, with its intent recorded
// in the target's quarantine log first (pendingdrops.QuarantinePostgres), so
// a move whose outcome the apply never learns is still tied to the apply that
// made it, and a settle never reads a move in flight. A name the log already
// gives another table, or a schema that already exists, moves nothing, and
// the next name is tried.
func quarantineTable(ctx context.Context, pool *pgxpool.Pool, change nativeApply, tracker *progress.Tracker, logger *slog.Logger, now time.Time) error {
	// The lock is a session advisory lock, held while pg-sprite moves the
	// table on the apply's pool. It gets connections of its own to the same
	// target, so it never holds a slot the move waits for, and closing one
	// really ends its session, which frees a lock a failed release left held.
	lockDB := openLockDB(pool)
	defer utils.CloseAndLog(lockDB)
	for attempt := range quarantineNameAttempts {
		quarantine := pendingdrops.QuarantinedTable{
			SchemaName:       change.namespace,
			TableName:        change.table,
			QuarantineSchema: pendingdrops.QuarantineSchemaName(change.namespace, change.table, now, attempt),
			QuarantineTable:  change.table,
		}
		if change.applyIdentifier == "" {
			logger.Debug("schema change names no apply; the quarantine is not recorded in the quarantine log",
				"database", change.database, "namespace", change.namespace, "table", change.table,
				"quarantine_schema", quarantine.QuarantineSchema)
		} else {
			quarantine.DropID = change.dropID()
		}
		moveRan := false
		err := pendingdrops.QuarantinePostgres(ctx, lockDB, logger, change.applyIdentifier, quarantine, now, func(ctx context.Context) error {
			moveRan = true
			return executor.ExecuteQuarantineTableWithProgress(ctx, pool, change.namespace, change.table, change.droppedTable,
				quarantine.QuarantineSchema, tableDropBudget, executor.DefaultRetryPolicy(), tracker)
		})
		if errors.Is(err, pendingdrops.ErrQuarantineNameTaken) {
			logger.Info("quarantine schema name is already recorded for another table; trying the next name",
				"database", change.database, "namespace", change.namespace, "table", change.table,
				"quarantine_schema", quarantine.QuarantineSchema, "error", err)
			continue
		}
		if errors.Is(err, executor.ErrQuarantineSchemaExists) {
			logger.Info("quarantine schema already exists; trying the next name",
				"database", change.database, "namespace", change.namespace, "table", change.table,
				"quarantine_schema", quarantine.QuarantineSchema)
			continue
		}
		if err != nil && !moveRan {
			// pg-sprite starts and finishes the tracker once the move runs,
			// so a refusal before it records the step it would have run.
			tracker.Start(1, progress.OperationOptimistic)
			tracker.Finish(err)
			return err
		}
		if err != nil {
			return err
		}
		logger.Info("DROP TABLE intercepted: table quarantined in pending drops and recoverable until the retention period expires",
			"database", change.database, "namespace", change.namespace, "table", change.table,
			"quarantine_schema", quarantine.QuarantineSchema, "drop_id", quarantine.DropID)
		metrics.RecordPendingDropMoved(ctx, change.database)
		change.movedCopy(movedCopyOf(change, quarantine.QuarantineSchema, quarantine.DropID))
		return nil
	}
	return fmt.Errorf("quarantine PostgreSQL table %q.%q: no free quarantine schema name after %d attempts", change.namespace, change.table, quarantineNameAttempts)
}

// dropID returns the drop ID of the table this change drops: the ID the
// admitting control plane recorded its pending drop under, the same on every
// target of the apply.
func (change nativeApply) dropID() string {
	return engine.DropIdentity{
		ApplyIdentifier:       change.applyIdentifier,
		OriginApplyIdentifier: change.originApplyIdentifier,
		CanonicalSchemas:      change.canonicalSchemas,
	}.DropID(change.namespace, change.table)
}

// movedCopyOf is the copy a quarantine of change's table made in
// quarantineSchema, as the drive reports it to the control plane.
func movedCopyOf(change nativeApply, quarantineSchema, dropID string) engine.MovedCopy {
	moved := engine.MovedCopy{
		SourceNamespace:     change.namespace,
		SourceTable:         change.table,
		QuarantineNamespace: quarantineSchema,
		QuarantineTable:     change.table,
		DropID:              dropID,
	}
	if quarantinedAt, ok := pendingdrops.ParseQuarantineSchemaTimestamp(quarantineSchema); ok {
		moved.QuarantinedAt = quarantinedAt
	}
	return moved
}

// reportEarlierMove reports the copy an earlier attempt of this apply moved
// from a table the drop now finds absent. The earlier attempt may have moved
// the table and stopped before any poll reported the copy, and the table is
// gone, so no later poll would name the copy that holds its data. The read
// waits out a move still in flight and writes no copy, fence, or recorded
// mark on the target. A drop
// with no apply to tie a move to has no earlier move to find.
func reportEarlierMove(ctx context.Context, pool *pgxpool.Pool, change nativeApply, logger *slog.Logger) error {
	if change.applyIdentifier == "" {
		logger.Debug("absent table's drop names no apply; there is no earlier move of it to report",
			"database", change.database, "namespace", change.namespace, "table", change.table)
		return nil
	}
	lockDB := openLockDB(pool)
	defer utils.CloseAndLog(lockDB)
	dropID := change.dropID()
	settled, err := pendingdrops.SettlePostgres(ctx, lockDB, logger, pendingdrops.SettleRequest{
		Database:     change.database,
		SourceSchema: change.namespace,
		SourceTable:  change.table,
		DropID:       dropID,
		Mode:         pendingdrops.SettleResume,
	})
	if err != nil {
		return fmt.Errorf("read whether an earlier attempt moved PostgreSQL table %q.%q into pending drops: %w", change.namespace, change.table, err)
	}
	if settled.Outcome != pendingdrops.SettleMoved {
		logger.Info("absent table was not moved into pending drops by this apply; there is no copy to report",
			"database", change.database, "namespace", change.namespace, "table", change.table,
			"drop_id", dropID, "outcome", settled.Outcome.String())
		return nil
	}
	logger.Info("absent table was moved into pending drops by an earlier attempt of this apply; reporting its copy",
		"database", change.database, "namespace", change.namespace, "table", change.table,
		"quarantine_schema", settled.Copy.Schema, "drop_id", dropID)
	change.movedCopy(movedCopyOf(change, settled.Copy.Schema, dropID))
	return nil
}
