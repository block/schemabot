package postgres

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"

	"github.com/block/pg-sprite/pkg/schemadiff"
	pgstatement "github.com/block/pg-sprite/pkg/statement"
	"github.com/block/schemabot/pkg/ddl"
	"github.com/jackc/pgx/v5/pgxpool"
)

// newTableReferences are the tables a namespace's files declare that the
// target does not hold yet, and the foreign keys that connect them. Each
// table file is planned with every new table listed, so a foreign key to a
// table the same plan creates plans against that table's file instead of
// failing for a table the target lacks.
type newTableReferences struct {
	// tables are the new tables' definitions, resolved against the
	// target's extension schemas the way their own files are planned.
	tables []pgstatement.DesiredSchema
	// references names, per new table, the other new tables its foreign
	// keys reference.
	references map[string][]string
	// referencedByNew are the new tables another new table references.
	referencedByNew map[string]bool
	// referencedByExisting are the new tables a table the target already
	// holds references from its file.
	referencedByExisting map[string]bool
	// rowSecurity are the new tables whose file declares row security.
	// Each is created as one row security operation of its own, so no
	// other table plans against it.
	rowSecurity map[string]bool
}

// readNewTableReferences lists the namespace's new tables and the foreign
// keys among them. A file that declares row security is planned as one row
// security operation of its own, so its table is never listed: a foreign key
// to it from another new table keeps the planner's refusal.
func readNewTableReferences(ctx context.Context, pool *pgxpool.Pool, namespace string, files map[string]pgstatement.DesiredFile, extensions []string) (newTableReferences, error) {
	live, err := schemadiff.ListManagedTables(ctx, pool, namespace)
	if err != nil {
		return newTableReferences{}, fmt.Errorf("list the tables namespace %q holds to find the plan's new tables: %w", namespace, err)
	}
	refs := newTableReferences{
		references:           map[string][]string{},
		referencedByNew:      map[string]bool{},
		referencedByExisting: map[string]bool{},
		rowSecurity:          map[string]bool{},
	}
	newNames := map[string]bool{}
	for _, filename := range sortedKeys(files) {
		if rowSecurity, ok := files[filename].RowSecurity(); ok && !slices.Contains(live, rowSecurity.Table()) {
			refs.rowSecurity[rowSecurity.Table()] = true
		}
		desired, ok := files[filename].Schema()
		if !ok || slices.Contains(live, desired.Table()) {
			continue
		}
		resolved, err := desired.WithExtensionSchemas(extensions...)
		if err != nil {
			return newTableReferences{}, fmt.Errorf("resolve new table %q in namespace %q against extension schemas %v: %w", desired.Table(), namespace, extensions, err)
		}
		refs.tables = append(refs.tables, resolved)
		newNames[resolved.Table()] = true
	}
	for _, filename := range sortedKeys(files) {
		file := files[filename]
		definition, ok := file.Schema()
		if !ok {
			rowSecurity, isRowSecurity := file.RowSecurity()
			if !isRowSecurity {
				continue
			}
			definition = rowSecurity.TableDefinition()
		}
		for _, referenced := range definition.ReferencedTables() {
			if !newNames[referenced] || referenced == definition.Table() {
				continue
			}
			if !newNames[definition.Table()] {
				refs.referencedByExisting[referenced] = true
				continue
			}
			if !slices.Contains(refs.references[definition.Table()], referenced) {
				refs.references[definition.Table()] = append(refs.references[definition.Table()], referenced)
			}
			refs.referencedByNew[referenced] = true
		}
	}
	return refs, nil
}

// createdTables are the tables the namespace's files create, those with row
// security included.
func (r newTableReferences) createdTables() map[string]bool {
	created := map[string]bool{}
	for _, table := range r.tables {
		created[table.Table()] = true
	}
	for table := range r.rowSecurity {
		created[table] = true
	}
	return created
}

// linked reports whether a new table shares a foreign key with another new
// table, in either direction. Such tables are created in one transaction, so
// a failure part-way leaves none of them behind.
func (r newTableReferences) linked(table string) bool {
	return len(r.references[table]) > 0 || r.referencedByNew[table]
}

// rowSecurityReferenceRefusal returns the refusal for a table whose plan
// failed on a foreign key to a table the target lacks, when that table is a
// new table whose file declares row security. Such a table is created in a
// change of its own, so no other table plans against it. It returns nil for
// any other failure, so the planner's own error names it.
func (r newTableReferences) rowSecurityReferenceRefusal(definition pgstatement.DesiredSchema, err error) error {
	if !errors.Is(err, schemadiff.ErrReferencedTableNotFound) {
		return nil
	}
	var referenced []string
	for _, name := range definition.ReferencedTables() {
		if r.rowSecurity[name] && !slices.Contains(referenced, name) {
			referenced = append(referenced, name)
		}
	}
	if len(referenced) == 0 {
		return nil
	}
	return &rowSecurityReferenceError{table: definition.Table(), referenced: referenced}
}

// rowSecurityReachRefusal returns the refusal for a table whose plan failed
// on a foreign key to a table the target lacks, when its keys reach a new
// table with row security only through other new tables. Those tables are
// refused for the key that reaches it, so this one would have nothing to
// reference either. It returns nil for any other failure, so the planner's
// own error names it.
func (r newTableReferences) rowSecurityReachRefusal(definition pgstatement.DesiredSchema, err error) error {
	if !errors.Is(err, schemadiff.ErrReferencedTableNotFound) {
		return nil
	}
	through := r.referencesReaching(definition, func(table string) bool { return r.rowSecurity[table] })
	if len(through) == 0 {
		return nil
	}
	return &refusedReferenceError{table: definition.Table(), referenced: through}
}

// referencedFileRefusal returns the refusal for a table whose plan failed on
// a statement of another new table's file, which the planner builds on its
// scratch schema before this table. That table's own file is refused for the
// statement, so this one is blocked as its referrer rather than told to
// correct a statement its file does not hold. It returns nil for any other
// failure, so the planner's own error names it.
func (r newTableReferences) referencedFileRefusal(namespace string, parser ddl.StatementParser, definition pgstatement.DesiredSchema, err error) error {
	rejected, ok := errors.AsType[*schemadiff.DesiredStatementError](err)
	if !ok {
		return nil
	}
	_, owner, classifyErr := parser.Classify(rejected.Statement)
	if classifyErr != nil {
		slog.Warn("PostgreSQL plan could not read which table a rejected statement belongs to; the refusal names the file being planned",
			"namespace", namespace, "table", definition.Table(), "statement", rejected.Statement, "error", classifyErr)
		return nil
	}
	if owner == "" || owner == definition.Table() {
		return nil
	}
	through := r.referencesReaching(definition, func(table string) bool { return table == owner })
	if len(through) == 0 {
		return nil
	}
	return &refusedReferenceError{table: definition.Table(), referenced: through}
}

// referencesReaching returns the new tables a table's foreign keys reference
// that are reached, or that reach a reached table through other new tables'
// keys, sorted by name.
func (r newTableReferences) referencesReaching(definition pgstatement.DesiredSchema, reached func(string) bool) []string {
	definitions := map[string]pgstatement.DesiredSchema{}
	for _, table := range r.tables {
		definitions[table.Table()] = table
	}
	var through []string
	for _, name := range definition.ReferencedTables() {
		if _, ok := definitions[name]; !ok || name == definition.Table() || slices.Contains(through, name) {
			continue
		}
		if reached(name) || reaches(name, definitions, reached, map[string]bool{definition.Table(): true}) {
			through = append(through, name)
		}
	}
	slices.Sort(through)
	return through
}

// reaches reports whether a new table's foreign keys reach a reached table,
// directly or through other new tables.
func reaches(table string, definitions map[string]pgstatement.DesiredSchema, reached func(string) bool, seen map[string]bool) bool {
	if seen[table] {
		return false
	}
	seen[table] = true
	for _, referenced := range definitions[table].ReferencedTables() {
		if reached(referenced) {
			return true
		}
		if _, ok := definitions[referenced]; ok && reaches(referenced, definitions, reached, seen) {
			return true
		}
	}
	return false
}

// rowSecurityReferenceError refuses a foreign key to new tables with row
// security, which are created in changes of their own.
type rowSecurityReferenceError struct {
	table      string
	referenced []string
}

func (e *rowSecurityReferenceError) Error() string {
	list := backtickList(e.referenced)
	return fmt.Sprintf("`%s` references %s, which this change creates with row security in a change of its own. Apply %s first, then `%s`.", e.table, list, list, e.table)
}

func (e *rowSecurityReferenceError) Unwrap() error { return schemadiff.ErrReferencedTableNotFound }

func (e *rowSecurityReferenceError) refusedTables() []string { return []string{e.table} }

// newTableCycleError refuses new tables whose foreign keys form a cycle.
// pg-sprite creates each table after the tables it references, so a cycle
// has no order to create its tables in.
type newTableCycleError struct {
	tables []string
}

func (e *newTableCycleError) Error() string {
	return fmt.Sprintf("These new tables form a foreign key cycle: %s. SchemaBot creates each new table after the tables it references, so it can't create a cycle in one change. Leave one of the keys out, apply, then add that key in a later change.", e.steps())
}

// steps reads the cycle as each table referencing the next.
func (e *newTableCycleError) steps() string {
	steps := make([]string, len(e.tables))
	for i, table := range e.tables {
		steps[i] = "`" + table + "` references `" + e.tables[(i+1)%len(e.tables)] + "`"
	}
	if last := len(steps) - 1; last > 0 {
		steps[last] = "and " + steps[last]
	}
	sep := ", "
	if len(steps) == 2 {
		sep = " "
	}
	return strings.Join(steps, sep)
}

func (e *newTableCycleError) refusedTables() []string { return e.tables }

// newTableCycleReferrerError refuses a table whose foreign key reaches a
// cycle among the new tables without being part of it. Its change can't be
// planned until the cycle is fixed, so it is blocked with the cycle rather
// than left out of the plan, where it would read as a table to drop.
type newTableCycleReferrerError struct {
	table string
	cycle *newTableCycleError
}

func (e *newTableCycleReferrerError) Error() string {
	return fmt.Sprintf("`%s` references new tables that form a foreign key cycle: %s. SchemaBot can't plan `%s` until the cycle is gone. Leave one of the cycle's keys out, apply, then add that key in a later change.", e.table, e.cycle.steps(), e.table)
}

func (e *newTableCycleReferrerError) refusedTables() []string { return []string{e.table} }

// newTableCycle refuses a cycle, read from its first table by name, so the
// refusal reads the same whichever table's file found it.
func newTableCycle(cycle *pgstatement.ForeignKeyCycleError) *newTableCycleError {
	start := 0
	for i, table := range cycle.Tables {
		if table < cycle.Tables[start] {
			start = i
		}
	}
	return &newTableCycleError{tables: slices.Concat(cycle.Tables[start:], cycle.Tables[:start])}
}

// key identifies the cycle by its tables, whichever table it was found from.
// Each name is quoted, so names that contain the separator can't make two
// different cycles share a key.
func (e *newTableCycleError) key() string {
	sorted := slices.Clone(e.tables)
	slices.Sort(sorted)
	quoted := make([]string, len(sorted))
	for i, table := range sorted {
		quoted[i] = strconv.Quote(table)
	}
	return strings.Join(quoted, ",")
}

// rowSecurityReferrerRefusal returns the refusal for a file that declares row
// security and a foreign key to a table this change creates. The file is
// planned as one row security operation against the tables the target
// already holds, so the table it references has to exist first. It returns
// nil when the file references no new table.
func (r newTableReferences) rowSecurityReferrerRefusal(definition pgstatement.DesiredSchema) error {
	var referenced []string
	for _, name := range definition.ReferencedTables() {
		if r.creates(name) {
			referenced = append(referenced, name)
		}
	}
	if len(referenced) == 0 {
		return nil
	}
	return &rowSecurityReferrerError{table: definition.Table(), referenced: referenced}
}

// creates reports whether this change creates table, with or without row
// security.
func (r newTableReferences) creates(table string) bool {
	if r.rowSecurity[table] {
		return true
	}
	return slices.ContainsFunc(r.tables, func(t pgstatement.DesiredSchema) bool { return t.Table() == table })
}

// rowSecurityReferrerError refuses a foreign key from a file with row
// security to tables this change creates.
type rowSecurityReferrerError struct {
	table      string
	referenced []string
}

func (e *rowSecurityReferrerError) Error() string {
	list := backtickList(e.referenced)
	return fmt.Sprintf("`%s` declares row security and references %s, which this change creates. Apply %s first, then `%s`.", e.table, list, list, e.table)
}

func (e *rowSecurityReferrerError) Unwrap() error { return schemadiff.ErrReferencedTableNotFound }

func (e *rowSecurityReferrerError) refusedTables() []string { return []string{e.table} }

// backtickList joins names as `a`, `b` and `c`.
func backtickList(names []string) string {
	quoted := make([]string, len(names))
	for i, name := range names {
		quoted[i] = "`" + name + "`"
	}
	if len(quoted) == 1 {
		return quoted[0]
	}
	return strings.Join(quoted[:len(quoted)-1], ", ") + " and " + quoted[len(quoted)-1]
}
