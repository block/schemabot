package postgres

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/block/pg-sprite/pkg/schemadiff"
	pgstatement "github.com/block/pg-sprite/pkg/statement"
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

// rowSecurityReferenceError refuses a foreign key to new tables with row
// security, which are created in changes of their own.
type rowSecurityReferenceError struct {
	table      string
	referenced []string
}

func (e *rowSecurityReferenceError) Error() string {
	names := make([]string, len(e.referenced))
	for i, name := range e.referenced {
		names[i] = "`" + name + "`"
	}
	list := names[0]
	if len(names) > 1 {
		list = strings.Join(names[:len(names)-1], ", ") + " and " + names[len(names)-1]
	}
	return fmt.Sprintf("`%s` references %s, which this change creates with row security in a change of its own. Apply %s first, then `%s`.", e.table, list, list, e.table)
}

func (e *rowSecurityReferenceError) Unwrap() error { return schemadiff.ErrReferencedTableNotFound }

// newTableCycleError refuses new tables whose foreign keys form a cycle.
// pg-sprite creates each table after the tables it references, so a cycle
// has no order to create its tables in.
type newTableCycleError struct {
	tables []string
}

func (e *newTableCycleError) Error() string {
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
	return fmt.Sprintf("These new tables form a foreign key cycle: %s. SchemaBot creates each new table after the tables it references, so it can't create a cycle in one change. Leave one of the keys out, apply, then add that key in a later change.", strings.Join(steps, sep))
}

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
