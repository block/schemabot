package postgres

import (
	"fmt"
	"log/slog"
	"maps"
	"slices"

	pgstatement "github.com/block/pg-sprite/pkg/statement"

	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/engine"
)

// relationNameClaimError refuses the tables whose planned changes each
// create a relation of the same name in one namespace. Each table's own plan
// is sound, so the planner cannot see the collision: the tables' changes run
// one after another, and the second fails with a duplicate relation after
// the first applied. Every claimant is refused, since only its author can
// say which name to change.
type relationNameClaimError struct {
	name   string
	tables []string
}

func (e *relationNameClaimError) Error() string {
	return fmt.Sprintf("%s each give a relation the name `%s`, and a schema can hold only one relation with a given name, so the second would fail after the first applied. Rename it in all but one of their files, then plan again.",
		backtickList(e.tables), e.name)
}

func (e *relationNameClaimError) refusedTables() []string { return e.tables }

// plannedTableChanges is one table's planned changes, as the namespace's
// files planned them, before any are joined into a set of new objects.
type plannedTableChanges struct {
	table   string
	changes []engine.TableChange
	// set is the set of new objects the table joins, named after the set's
	// first planned table, or "" when the table joins none. A name two
	// tables of one set create is pg-sprite's to refuse with the set.
	set string
}

// claimUnit is one separately run unit of a namespace's plan: a table
// planned on its own, or a set of new objects, named after its first table.
// The two are distinct fields, so a table can never share a set's key.
type claimUnit struct {
	table string
	set   string
}

// refuseRelationNamesClaimedTwice refuses every table whose planned changes
// create a relation name another table's planned changes also create. It
// returns the refusals and the refused tables; the caller blocks the tables
// keyed to them (refusedReferrers).
func refuseRelationNamesClaimedTwice(namespace string, parser ddl.StatementParser, planned []plannedTableChanges) ([]error, map[string]bool, error) {
	claimants := map[string][]string{}
	// units are the separately run units each name's claimants plan in: a
	// table on its own, or the set of new objects it joins. A name claimed
	// only within one set is left to pg-sprite's set check.
	units := map[string]map[claimUnit]bool{}
	for _, table := range planned {
		names, err := createdRelationNames(parser, table.changes)
		if err != nil {
			return nil, nil, fmt.Errorf("read the relation names table %q creates in namespace %q: %w", table.table, namespace, err)
		}
		unit := claimUnit{table: table.table}
		if table.set != "" {
			unit = claimUnit{set: table.set}
		}
		for _, name := range names {
			if !slices.Contains(claimants[name], table.table) {
				claimants[name] = append(claimants[name], table.table)
			}
			if units[name] == nil {
				units[name] = map[claimUnit]bool{}
			}
			units[name][unit] = true
		}
	}
	var refusals []error
	refused := map[string]bool{}
	for _, name := range slices.Sorted(maps.Keys(claimants)) {
		tables := claimants[name]
		if len(units[name]) < 2 {
			continue
		}
		slices.Sort(tables)
		slog.Info("PostgreSQL plan blocks the tables whose changes create the same relation name; planning the other files",
			"namespace", namespace, "relation", name, "tables", tables)
		refusals = append(refusals, &relationNameClaimError{name: name, tables: tables})
		for _, table := range tables {
			refused[table] = true
		}
	}
	return refusals, refused, nil
}

// createdRelationNames lists the relation names the statements of changes
// create in their namespace.
func createdRelationNames(parser ddl.StatementParser, changes []engine.TableChange) ([]string, error) {
	var names []string
	for _, change := range changes {
		statements, err := parser.Split(change.DDL)
		if err != nil {
			return nil, fmt.Errorf("split the planned statements of %q: %w", change.Table, err)
		}
		for _, sql := range statements {
			created, err := pgstatement.CreatedRelationNames(sql)
			if err != nil {
				return nil, fmt.Errorf("read the relation names %q creates: %w", sql, err)
			}
			names = append(names, created...)
		}
	}
	return names, nil
}

// plannedTables groups the namespace's planned changes by table, in the
// order the tables were planned: the changes left as they planned, the
// creates of new tables an existing table references, and the members to
// be joined into sets of new objects, each with the set it joins.
func plannedTables(changes, referencedCreates []engine.TableChange, members []newObjectSetMember) []plannedTableChanges {
	var planned []plannedTableChanges
	index := map[string]int{}
	add := func(table string, changes ...engine.TableChange) {
		i, ok := index[table]
		if !ok {
			i = len(planned)
			index[table] = i
			planned = append(planned, plannedTableChanges{table: table})
		}
		planned[i].changes = append(planned[i].changes, changes...)
	}
	for _, change := range slices.Concat(changes, referencedCreates) {
		add(change.Table, change)
	}
	var sets []*newObjectSet
	for i, member := range members {
		member.order = i
		sets = joinNewObjectSet(sets, member)
	}
	setOf := map[string]string{}
	for _, set := range sets {
		first := slices.MinFunc(set.members, func(a, b newObjectSetMember) int { return a.order - b.order })
		for _, member := range set.members {
			setOf[member.table] = first.table
		}
	}
	for _, member := range members {
		if member.change.DDL != "" {
			add(member.table, member.change)
		}
		add(member.table, member.alters...)
		planned[index[member.table]].set = setOf[member.table]
	}
	return planned
}
