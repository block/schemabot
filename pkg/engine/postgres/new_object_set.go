package postgres

import (
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"

	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/engine"
)

// newObjectSetMember is a new table that uses an enum type the same plan
// creates. It is created in one transaction with the types it uses, so a
// failure part-way leaves neither behind.
type newObjectSetMember struct {
	table  string
	change engine.TableChange
	types  []string
	// order is the member's position among the tables the plan joined to
	// sets, so a set lists its tables in the order they were planned.
	order int
}

// newObjectSetMemberFor admits a table's planned changes as a member of a set
// of new objects. The table must plan as one create the engine runs as is:
// a blocked or unsafe create keeps its own rendering, and the table is
// refused with the step that fixes it instead.
func newObjectSetMemberFor(table string, changes []engine.TableChange, types []string) (newObjectSetMember, error) {
	if len(changes) != 1 {
		return newObjectSetMember{}, fmt.Errorf("table %q plans %d changes; only a new table that plans as one create joins the types it uses", table, len(changes))
	}
	change := changes[0]
	switch {
	case change.Operation != ddl.StatementCreateTable:
		return newObjectSetMember{}, fmt.Errorf("table %q plans %s, not a create", table, change.Operation)
	case change.ExecutionMode != "":
		return newObjectSetMember{}, fmt.Errorf("table %q plans a create with execution mode %q", table, change.ExecutionMode)
	case change.IsUnsafe:
		return newObjectSetMember{}, fmt.Errorf("table %q plans an unsafe create", table)
	}
	return newObjectSetMember{table: table, change: change, types: types}, nil
}

// newObjectSet is one set of new objects: the enum types and the tables that
// use them, connected through the types they share.
type newObjectSet struct {
	types   map[string]bool
	members []newObjectSetMember
	// first is the position of the set's earliest planned table.
	first int
}

// newObjectSets folds each member, and the enum type creates it uses, into
// one change per set of new objects. Tables that share a type are one set.
// It returns the enum type changes no member uses, unchanged and in order,
// and the sets in the order their first table was planned. A member whose
// type does not plan as a create the engine runs is refused, naming the type
// to apply first.
func newObjectSets(namespace string, parser ddl.StatementParser, enumChanges []engine.TableChange, members []newObjectSetMember) ([]engine.TableChange, []engine.TableChange, []error, error) {
	if len(members) == 0 {
		return enumChanges, nil, nil, nil
	}
	creates := map[string]engine.TableChange{}
	for _, change := range enumChanges {
		if change.Operation == ddl.StatementCreateType {
			creates[change.Table] = change
		}
	}
	var refusals []error
	var sets []*newObjectSet
	for i, member := range members {
		member.order = i
		if blocked := blockedTypeCreates(member.types, creates); len(blocked) > 0 {
			slog.Info("PostgreSQL plan refuses a new table whose enum type does not plan as a create the engine runs",
				"namespace", namespace, "table", member.table, "enum_types", blocked)
			refusals = append(refusals, &newEnumTypeUseError{table: member.table, types: blocked})
			continue
		}
		joined := &newObjectSet{types: map[string]bool{}, first: i}
		kept := sets[:0]
		for _, set := range sets {
			if sharesType(set.types, member.types) {
				joined.first = min(joined.first, set.first)
				maps.Copy(joined.types, set.types)
				joined.members = append(joined.members, set.members...)
				continue
			}
			kept = append(kept, set)
		}
		for _, name := range member.types {
			joined.types[name] = true
		}
		joined.members = append(joined.members, member)
		sets = kept
		sets = append(sets, joined)
	}
	slices.SortStableFunc(sets, func(a, b *newObjectSet) int { return a.first - b.first })
	for _, set := range sets {
		slices.SortStableFunc(set.members, func(a, b newObjectSetMember) int {
			return a.order - b.order
		})
	}

	var remaining []engine.TableChange
	used := map[string]bool{}
	for _, set := range sets {
		maps.Copy(used, set.types)
	}
	for _, change := range enumChanges {
		if change.Operation == ddl.StatementCreateType && used[change.Table] {
			continue
		}
		remaining = append(remaining, change)
	}
	combined := make([]engine.TableChange, 0, len(sets))
	for _, set := range sets {
		change, err := newObjectSetChange(namespace, parser, enumChanges, set)
		if err != nil {
			return nil, nil, nil, err
		}
		combined = append(combined, change)
	}
	return remaining, combined, refusals, nil
}

// newObjectSetChange renders one set as a single change: its enum types in
// the order the plan created them, then each table with its indexes in the
// order the tables were planned. The change is named after its first table.
func newObjectSetChange(namespace string, parser ddl.StatementParser, enumChanges []engine.TableChange, set *newObjectSet) (engine.TableChange, error) {
	var statements, notes []string
	for _, change := range enumChanges {
		if change.Operation == ddl.StatementCreateType && set.types[change.Table] {
			statements = append(statements, strings.TrimSuffix(strings.TrimSpace(change.DDL), ";"))
			notes = append(notes, change.Notes...)
		}
	}
	tables := make([]string, 0, len(set.members))
	for _, member := range set.members {
		statements = append(statements, strings.TrimSuffix(strings.TrimSpace(member.change.DDL), ";"))
		notes = append(notes, member.change.Notes...)
		tables = append(tables, member.table)
	}
	script := strings.Join(statements, ";\n")
	// The rendered set is parsed back the way every reader of the plan
	// parses it, so a set the apply would refuse fails the plan instead.
	if _, err := ddl.ParseNewObjectSet(parser, script); err != nil {
		return engine.TableChange{}, fmt.Errorf("render the new tables %v in namespace %q with the enum types they use as one change: %w", tables, namespace, err)
	}
	first := set.members[0].change
	return engine.TableChange{
		Table:     first.Table,
		Operation: ddl.StatementCreateTable,
		DDL:       script,
		Notes:     notes,
		Metadata:  maps.Clone(first.Metadata),
	}, nil
}

// blockedTypeCreates returns the types a member uses whose create the plan
// does not run as is: blocked, or not planned as a create at all.
func blockedTypeCreates(types []string, creates map[string]engine.TableChange) []string {
	var blocked []string
	for _, name := range types {
		change, ok := creates[name]
		if !ok || change.ExecutionMode != "" {
			blocked = append(blocked, name)
		}
	}
	return blocked
}

// sharesType reports whether a set already holds one of the types.
func sharesType(set map[string]bool, types []string) bool {
	for _, name := range types {
		if set[name] {
			return true
		}
	}
	return false
}
