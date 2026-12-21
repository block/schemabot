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
// creates or shares a foreign key with another new table, or an existing
// table that adds columns of a type the same plan creates. It runs in one
// transaction with the types it uses and the new tables its foreign keys
// connect it to, so a failure part-way leaves none of them behind.
type newObjectSetMember struct {
	table string
	// change is a new table's create. An existing table has none.
	change engine.TableChange
	// alters are an existing table's changes, each adding columns. A new
	// table has none.
	alters []engine.TableChange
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
		return newObjectSetMember{}, fmt.Errorf("table %q plans %d changes. Only a new table that plans as one create joins a set of new objects", table, len(changes))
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

// newObjectSetAlterMemberFor admits an existing table's planned changes as a
// member of a set of new objects. Every change must be an ALTER TABLE the
// engine runs as is; pg-sprite decides, once the set is assembled, whether
// each adds only columns it can run with the types' creates.
func newObjectSetAlterMemberFor(table string, changes []engine.TableChange, types []string) (newObjectSetMember, error) {
	if len(changes) == 0 {
		return newObjectSetMember{}, fmt.Errorf("existing table %q plans no change", table)
	}
	for _, change := range changes {
		switch {
		case change.Operation != ddl.StatementAlterTable:
			return newObjectSetMember{}, fmt.Errorf("existing table %q plans %s, not an ALTER TABLE", table, change.Operation)
		case change.ExecutionMode != "":
			return newObjectSetMember{}, fmt.Errorf("existing table %q plans an ALTER TABLE with execution mode %q", table, change.ExecutionMode)
		case change.IsUnsafe:
			return newObjectSetMember{}, fmt.Errorf("existing table %q plans an unsafe ALTER TABLE", table)
		}
	}
	return newObjectSetMember{table: table, alters: changes, types: types}, nil
}

// altersLiveTable reports whether the member changes an existing table rather
// than creating one.
func (m newObjectSetMember) altersLiveTable() bool {
	return len(m.alters) > 0
}

// newObjectSet is one set of new objects: the enum types and the new tables,
// connected through the types they share and the foreign keys among them.
type newObjectSet struct {
	types   map[string]bool
	members []newObjectSetMember
	// first is the position of the set's earliest planned table.
	first int
}

// admitNewObjectSetMembers returns the members that can join a set of new
// objects, and refuses the rest, naming the type to apply first: a member
// whose type does not plan as a create the engine runs, and an existing
// table whose change pg-sprite would not run with the types' creates. The
// caller admits members before anything reads the sets they form, so every
// check sees the sets newObjectSets builds.
func admitNewObjectSetMembers(namespace string, enumChanges []engine.TableChange, members []newObjectSetMember) ([]newObjectSetMember, []error) {
	creates := enumTypeCreates(enumChanges)
	var admitted []newObjectSetMember
	var refusals []error
	for _, member := range members {
		if blocked := blockedTypeCreates(member.types, creates); len(blocked) > 0 {
			slog.Info("PostgreSQL plan refuses a new table whose enum type does not plan as a create the engine runs",
				"namespace", namespace, "table", member.table, "enum_types", blocked)
			refusals = append(refusals, &newEnumTypeUseError{table: member.table, types: blocked})
			continue
		}
		if member.altersLiveTable() {
			if err := admitNewObjectSetAlters(namespace, member, creates); err != nil {
				slog.Info("PostgreSQL plan refuses an existing table whose change pg-sprite would not run with the creates of the enum types it uses",
					"namespace", namespace, "table", member.table, "enum_types", member.types, "reason", err)
				refusals = append(refusals, &newEnumTypeUseError{table: member.table, types: member.types})
				continue
			}
		}
		admitted = append(admitted, member)
	}
	return admitted, refusals
}

// enumTypeCreates maps each enum type the plan creates to its change.
func enumTypeCreates(enumChanges []engine.TableChange) map[string]engine.TableChange {
	creates := map[string]engine.TableChange{}
	for _, change := range enumChanges {
		if change.Operation == ddl.StatementCreateType {
			creates[change.Table] = change
		}
	}
	return creates
}

// newObjectSets folds each member, and the enum type creates it uses, into
// one change per set of new objects. Tables that share a type, or that a
// foreign key connects, are one set. The members are the ones
// admitNewObjectSetMembers admitted.
// It returns the enum type changes no member uses, unchanged and in order,
// and the sets in the order their first table was planned. A set pg-sprite
// would not create is refused with every table it holds.
func newObjectSets(namespace string, parser ddl.StatementParser, enumChanges []engine.TableChange, members []newObjectSetMember) ([]engine.TableChange, []engine.TableChange, []error, error) {
	if len(members) == 0 {
		return enumChanges, nil, nil, nil
	}
	var refusals []error
	var sets []*newObjectSet
	for i, member := range members {
		member.order = i
		sets = joinNewObjectSet(sets, member)
	}
	slices.SortStableFunc(sets, func(a, b *newObjectSet) int { return a.first - b.first })
	for _, set := range sets {
		slices.SortStableFunc(set.members, func(a, b newObjectSetMember) int {
			return a.order - b.order
		})
	}

	combined := make([]engine.TableChange, 0, len(sets))
	// used are the enum types a set's change creates, so each is created
	// once. A refused set's types stay creates of their own: its tables are
	// blocked, and the types are what the refusal says to apply first.
	used := map[string]bool{}
	for _, set := range sets {
		if len(set.types) == 0 && len(set.members) == 1 {
			// The new tables whose foreign keys reference this one were
			// refused, so it is a create of its own, and they are blocked.
			// A table it references was never refused here: its referrers
			// are blocked before the sets are joined.
			slog.Debug("PostgreSQL plan keeps a new table as its own create: the new tables that reference it were refused",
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
		maps.Copy(used, set.types)
		combined = append(combined, change)
	}
	var remaining []engine.TableChange
	for _, change := range enumChanges {
		if change.Operation == ddl.StatementCreateType && used[change.Table] {
			continue
		}
		remaining = append(remaining, change)
	}
	return remaining, combined, refusals, nil
}

// newObjectSetChange renders one set as a single change: its enum types in
// the order the plan created them, then each new table with its indexes in
// the order pg-sprite runs the tables, then each existing table's added
// columns in the order the tables were planned. The change is named after its
// first new table, or its first existing table when it creates none. A set
// pg-sprite would refuse comes back as a refusal instead.
func newObjectSetChange(namespace string, parser ddl.StatementParser, enumChanges []engine.TableChange, set *newObjectSet) (engine.TableChange, *newObjectSetRefusal, error) {
	var typeStatements, notes []string
	for _, change := range enumChanges {
		if change.Operation == ddl.StatementCreateType && set.types[change.Table] {
			typeStatements = append(typeStatements, strings.TrimSuffix(strings.TrimSpace(change.DDL), ";"))
			notes = append(notes, change.Notes...)
		}
	}
	var creates, alters []newObjectSetMember
	for _, member := range set.members {
		if member.altersLiveTable() {
			alters = append(alters, member)
			continue
		}
		creates = append(creates, member)
	}
	var alterStatements []string
	for _, member := range alters {
		for _, change := range member.alters {
			alterStatements = append(alterStatements, strings.TrimSuffix(strings.TrimSpace(change.DDL), ";"))
		}
	}
	order, refusal, err := newObjectSetRunOrder(namespace, parser, typeStatements, creates, alterStatements)
	if err != nil {
		return engine.TableChange{}, nil, err
	}
	if refusal != nil {
		// An existing table's change runs only inside the set, so it is
		// held back with the set and blocked beside the new tables.
		for _, member := range alters {
			refusal.alters = append(refusal.alters, member.table)
		}
		return engine.TableChange{}, refusal, nil
	}
	slices.SortStableFunc(creates, func(a, b newObjectSetMember) int {
		return slices.Index(order, a.table) - slices.Index(order, b.table)
	})
	statements := slices.Clone(typeStatements)
	tables := make([]string, 0, len(set.members))
	for _, member := range creates {
		statements = append(statements, strings.TrimSuffix(strings.TrimSpace(member.change.DDL), ";"))
		notes = append(notes, member.change.Notes...)
		tables = append(tables, member.table)
	}
	statements = append(statements, alterStatements...)
	for _, member := range alters {
		for _, change := range member.alters {
			notes = append(notes, change.Notes...)
		}
		tables = append(tables, member.table)
	}
	script := strings.Join(statements, ";\n")
	// The rendered set is parsed back the way every reader of the plan
	// parses it, so a set the apply would refuse fails the plan instead.
	if _, err := ddl.ParseNewObjectSet(parser, script); err != nil {
		return engine.TableChange{}, nil, fmt.Errorf("render the tables %v in namespace %q with the enum types they use as one change: %w", tables, namespace, err)
	}
	first, operation := newObjectSetNamesake(creates, alters)
	return engine.TableChange{
		Table:     first.Table,
		Operation: operation,
		DDL:       script,
		Notes:     notes,
		Metadata:  maps.Clone(first.Metadata),
	}, nil, nil
}

// newObjectSetNamesake returns the planned change a set is named after and
// the operation it reports: its first new table's create, or, for a set that
// creates no table, its first existing table's first alter.
func newObjectSetNamesake(creates, alters []newObjectSetMember) (engine.TableChange, ddl.StatementType) {
	if len(creates) > 0 {
		return creates[0].change, ddl.StatementCreateTable
	}
	return alters[0].alters[0], ddl.StatementAlterTable
}

// admitNewObjectSetAlters asks pg-sprite whether an existing table's changes
// can run with the creates of the enum types it uses, so a change it would
// refuse at apply, such as a NOT NULL column with no default, is refused at
// plan time instead, naming the types to apply first.
func admitNewObjectSetAlters(namespace string, member newObjectSetMember, creates map[string]engine.TableChange) error {
	types := make([]pgstatement.Statement, 0, len(member.types))
	for _, name := range member.types {
		st, err := pgstatement.ParseOne(strings.TrimSuffix(strings.TrimSpace(creates[name].DDL), ";"))
		if err != nil {
			return fmt.Errorf("parse planned create of enum type %q in namespace %q: %w", name, namespace, err)
		}
		types = append(types, st)
	}
	alters, err := parseNewObjectSetAlters(namespace, member)
	if err != nil {
		return err
	}
	if _, err := executor.PlanCreateSetWithAlters(namespace, types, nil, alters); err != nil {
		return fmt.Errorf("add the columns of table %q with the enum types %v: %w", member.table, member.types, err)
	}
	return nil
}

// parseNewObjectSetAlters parses an existing table's planned changes.
func parseNewObjectSetAlters(namespace string, member newObjectSetMember) ([]pgstatement.Statement, error) {
	alters := make([]pgstatement.Statement, 0, len(member.alters))
	for _, change := range member.alters {
		st, err := pgstatement.ParseOne(strings.TrimSuffix(strings.TrimSpace(change.DDL), ";"))
		if err != nil {
			return nil, fmt.Errorf("parse planned change of table %q in namespace %q: %w", member.table, namespace, err)
		}
		alters = append(alters, st)
	}
	return alters, nil
}

// newObjectSetRunOrder returns a set's new tables in the order pg-sprite runs
// them: each after the set's tables it references, and the tables that
// reference a live table after the rest. The plan lists them in that order
// because the apply runs only the reviewed sequence. The changes to existing
// tables run after every new table, in the order given. A set pg-sprite
// refuses from its statements alone, such as two tables that claim one index
// name, comes back as a refusal, so the plan does not show a change whose
// apply would fail.
func newObjectSetRunOrder(namespace string, parser ddl.StatementParser, typeStatements []string, members []newObjectSetMember, alterStatements []string) ([]string, *newObjectSetRefusal, error) {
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
	alters := make([]pgstatement.Statement, 0, len(alterStatements))
	for _, sql := range alterStatements {
		st, err := pgstatement.ParseOne(sql)
		if err != nil {
			return nil, nil, fmt.Errorf("parse planned change of an existing table in namespace %q: %w", namespace, err)
		}
		alters = append(alters, st)
	}
	planned, err := executor.PlanCreateSetWithAlters(namespace, types, tables, alters)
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
	// alters are the existing tables whose changes run only in the set,
	// so they are blocked with it.
	alters []string
	// withTypes is true when the set creates enum types with its tables.
	withTypes bool
	err       error
}

func (e *newObjectSetRefusal) Error() string {
	message := e.createMessage()
	switch len(e.alters) {
	case 0:
		return message
	case 1:
		return fmt.Sprintf("%s %s adds columns of an enum type the same change creates, so it waits with those tables.", message, backtickList(e.alters))
	default:
		return fmt.Sprintf("%s %s add columns of an enum type the same change creates, so they wait with those tables.", message, backtickList(e.alters))
	}
}

// createMessage names the new tables pg-sprite would not create together,
// and the step that fixes them.
func (e *newObjectSetRefusal) createMessage() string {
	list := backtickList(e.tables)
	if errors.Is(e.err, executor.ErrDuplicateCreateName) {
		return fmt.Sprintf("%s can't be created in one change (%v). Rename the object in one of the files.", list, e.err)
	}
	if e.withTypes {
		return fmt.Sprintf("%s can't be created in one change with the enum types they use (%v). Apply the types first, then these tables.", list, e.err)
	}
	if len(e.tables) == 1 {
		return fmt.Sprintf("%s can't be created in one change with the new tables it shares foreign keys with (%v). Apply the tables it references first, then this table.", list, e.err)
	}
	return fmt.Sprintf("%s can't be created in one change with the new tables they share foreign keys with (%v). Apply the tables they reference first, then these tables.", list, e.err)
}

func (e *newObjectSetRefusal) Unwrap() error { return e.err }

func (e *newObjectSetRefusal) refusedTables() []string { return slices.Concat(e.tables, e.alters) }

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

// joinNewObjectSet adds member to the sets: every set it shares a type or a
// foreign key with merges into one set with it, and a member connected to
// none starts a set of its own. member.order is the member's position among
// the planned tables.
func joinNewObjectSet(sets []*newObjectSet, member newObjectSetMember) []*newObjectSet {
	joined := &newObjectSet{types: map[string]bool{}, first: member.order}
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
	return append(kept, joined)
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
