package postgres

import (
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"

	"github.com/block/pg-sprite/pkg/executor"
	pgstatement "github.com/block/pg-sprite/pkg/statement"

	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/engine"
)

// newObjectSetMember is a new table that uses an enum type the same plan
// creates, or shares a foreign key with another new table. It is created in
// one transaction with the types it uses and the new tables its foreign keys
// connect it to, so a failure part-way leaves none of them behind.
type newObjectSetMember struct {
	table  string
	change engine.TableChange
	types  []string
	// references are the other new tables the member's foreign keys
	// reference.
	references []string
	// order is the member's position among the tables the plan joined to
	// sets, so a set lists its tables in the order they were planned.
	order int
}

// newObjectSetMemberFor admits a table's planned changes as a member of a set
// of new objects. The table must plan as one create the engine runs as is:
// a blocked or unsafe create keeps its own rendering, and the table is
// refused with the step that fixes it instead.
func newObjectSetMemberFor(table string, changes []engine.TableChange, types, references []string) (newObjectSetMember, error) {
	if len(changes) != 1 {
		return newObjectSetMember{}, fmt.Errorf("table %q plans %d changes; only a new table that plans as one create joins a set of new objects", table, len(changes))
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
	return newObjectSetMember{table: table, change: change, types: types, references: references}, nil
}

// newObjectSet is one set of new objects: the enum types and the new tables,
// connected through the types they share and the foreign keys among them.
type newObjectSet struct {
	types   map[string]bool
	members []newObjectSetMember
	// first is the position of the set's earliest planned table.
	first int
}

// newObjectSets folds each member, and the enum type creates it uses, into
// one change per set of new objects. Tables that share a type, or that a
// foreign key connects, are one set.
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
			if connected(set, member) {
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
		if len(set.types) == 0 && len(set.members) == 1 {
			// The tables this one shares a foreign key with were refused,
			// so it is a create of its own; the plan is refused with them.
			slog.Debug("PostgreSQL plan keeps a new table as its own create: the new tables it shares a foreign key with were refused",
				"namespace", namespace, "table", set.members[0].table)
			combined = append(combined, set.members[0].change)
			continue
		}
		change, refusal, err := newObjectSetChange(namespace, parser, enumChanges, set)
		if err != nil {
			return nil, nil, nil, err
		}
		if refusal != nil {
			slog.Info("PostgreSQL plan refuses a set of new objects pg-sprite would not create",
				"namespace", namespace, "tables", refusal.tables, "reason", refusal.err)
			refusals = append(refusals, refusal)
			continue
		}
		combined = append(combined, change)
	}
	return remaining, combined, refusals, nil
}

// newObjectSetChange renders one set as a single change: its enum types in
// the order the plan created them, then each table with its indexes in the
// order pg-sprite runs the tables. The change is named after its first table.
// A set pg-sprite would refuse comes back as a refusal instead.
func newObjectSetChange(namespace string, parser ddl.StatementParser, enumChanges []engine.TableChange, set *newObjectSet) (engine.TableChange, *newObjectSetRefusal, error) {
	var typeStatements, notes []string
	for _, change := range enumChanges {
		if change.Operation == ddl.StatementCreateType && set.types[change.Table] {
			typeStatements = append(typeStatements, strings.TrimSuffix(strings.TrimSpace(change.DDL), ";"))
			notes = append(notes, change.Notes...)
		}
	}
	order, refusal, err := newObjectSetRunOrder(namespace, parser, typeStatements, set.members)
	if err != nil || refusal != nil {
		return engine.TableChange{}, refusal, err
	}
	slices.SortStableFunc(set.members, func(a, b newObjectSetMember) int {
		return slices.Index(order, a.table) - slices.Index(order, b.table)
	})
	statements := slices.Clone(typeStatements)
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
		return engine.TableChange{}, nil, fmt.Errorf("render the new tables %v in namespace %q with the enum types they use as one change: %w", tables, namespace, err)
	}
	first := set.members[0].change
	return engine.TableChange{
		Table:     first.Table,
		Operation: ddl.StatementCreateTable,
		DDL:       script,
		Notes:     notes,
		Metadata:  maps.Clone(first.Metadata),
	}, nil, nil
}

// newObjectSetRunOrder returns a set's tables in the order pg-sprite runs
// them: each after the set's tables it references, and the tables that
// reference a live table after the rest. The plan lists them in that order
// because the apply runs only the reviewed sequence. A set pg-sprite refuses
// from its statements alone, such as two tables that claim one index name,
// comes back as a refusal, so the plan does not show a change whose apply
// would fail.
func newObjectSetRunOrder(namespace string, parser ddl.StatementParser, typeStatements []string, members []newObjectSetMember) ([]string, *newObjectSetRefusal, error) {
	types := make([]pgstatement.Statement, 0, len(typeStatements))
	for _, sql := range typeStatements {
		st, err := pgstatement.ParseOne(sql)
		if err != nil {
			return nil, nil, fmt.Errorf("parse planned enum type create in namespace %q: %w", namespace, err)
		}
		types = append(types, st)
	}
	tables := make([]pgstatement.DesiredSchema, 0, len(members))
	names := make([]string, 0, len(members))
	for _, member := range members {
		statements, err := parser.Split(member.change.DDL)
		if err != nil {
			return nil, nil, fmt.Errorf("split the planned create of table %q in namespace %q: %w", member.table, namespace, err)
		}
		desired, err := plannedDesiredTable(member.table, statements, nil)
		if err != nil {
			return nil, nil, err
		}
		tables = append(tables, desired)
		names = append(names, member.table)
	}
	planned, err := executor.PlanCreateSet(namespace, types, tables)
	if err != nil {
		return nil, &newObjectSetRefusal{tables: names, withTypes: len(types) > 0, err: err}, nil
	}
	return planned.Tables, nil, nil
}

// newObjectSetRefusal refuses new tables that share an enum type the same
// plan creates, or a foreign key, when pg-sprite would not create them
// together.
type newObjectSetRefusal struct {
	tables []string
	// withTypes is true when the set creates enum types with its tables.
	withTypes bool
	err       error
}

func (e *newObjectSetRefusal) Error() string {
	names := make([]string, len(e.tables))
	for i, name := range e.tables {
		names[i] = "`" + name + "`"
	}
	list := strings.Join(names, ", ")
	if len(names) > 1 {
		list = strings.Join(names[:len(names)-1], ", ") + " and " + names[len(names)-1]
	}
	if errors.Is(e.err, executor.ErrDuplicateCreateName) {
		return fmt.Sprintf("%s can't be created in one change: %v. Rename the object in one of the files.", list, e.err)
	}
	if e.withTypes {
		return fmt.Sprintf("%s can't be created in one change with the enum types they use: %v. Apply the types first, then these tables.", list, e.err)
	}
	if len(names) == 1 {
		return fmt.Sprintf("%s can't be created in one change with the new tables it shares foreign keys with: %v. Apply the tables it references first, then this table.", list, e.err)
	}
	return fmt.Sprintf("%s can't be created in one change with the new tables they share foreign keys with: %v. Apply the tables they reference first, then these tables.", list, e.err)
}

func (e *newObjectSetRefusal) Unwrap() error { return e.err }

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

// connected reports whether a member joins a set: it shares one of the set's
// types, or a foreign key connects it to one of the set's tables in either
// direction.
func connected(set *newObjectSet, member newObjectSetMember) bool {
	if sharesType(set.types, member.types) {
		return true
	}
	for _, other := range set.members {
		if slices.Contains(member.references, other.table) || slices.Contains(other.references, member.table) {
			return true
		}
	}
	return false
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
