package ddl

import "fmt"

// NewObjectSet is a parsed set of new objects one transaction creates in one
// schema: enum types first, then tables, each table followed only by its own
// indexes, then the changes that add columns of those types to live tables.
// Statements preserves the order the set runs in.
type NewObjectSet struct {
	Statements []string
	// Types and Tables name the set's enum types and tables, bare and in
	// statement order.
	Types  []string
	Tables []string
	// Alters names the live tables the set's ALTER TABLE statements change,
	// bare and in statement order.
	Alters []string
	// Schema is the qualifier every statement writes on its object, or empty
	// when none is qualified.
	Schema         string
	statementTypes []StatementType
}

// StatementType reports the type of Statements[i] as ParseNewObjectSet
// admitted it.
func (s NewObjectSet) StatementType(i int) StatementType {
	return s.statementTypes[i]
}

// TableStatements returns the CREATE TABLE of table and the CREATE INDEX
// statements that follow it, in order, or nil when the set does not create
// table.
func (s NewObjectSet) TableStatements(table string) []string {
	var statements []string
	tableIndex := -1
	for i, stmt := range s.Statements {
		switch s.statementTypes[i] {
		case StatementCreateTable:
			tableIndex++
			if len(statements) > 0 {
				return statements
			}
			if tableIndex < len(s.Tables) && s.Tables[tableIndex] == table {
				statements = append(statements, stmt)
			}
		case StatementCreateIndex:
			if len(statements) > 0 {
				statements = append(statements, stmt)
			}
		}
	}
	return statements
}

// AlterStatements returns the ALTER TABLE statements that add columns to the
// existing table, in order, or nil when the set does not alter table.
func (s NewObjectSet) AlterStatements(table string) []string {
	var statements []string
	alterIndex := -1
	for i, stmt := range s.Statements {
		if s.statementTypes[i] != StatementAlterTable {
			continue
		}
		alterIndex++
		if alterIndex < len(s.Alters) && s.Alters[alterIndex] == table {
			statements = append(statements, stmt)
		}
	}
	return statements
}

// ReadNewObjectSet reads script as a set of new objects when its first
// statement is CREATE TYPE or it creates more than one table, the two shapes
// only a set takes. For any other script it returns isSet false and no
// error, so a caller never mistakes a single create for a set. A script of
// either shape that is not an admitted set is an error. A statement that
// does not classify leaves the script to the other shapes, which refuse it.
func ReadNewObjectSet(p StatementParser, script string) (set NewObjectSet, isSet bool, err error) {
	statements, err := p.Split(script)
	if err != nil {
		return NewObjectSet{}, false, fmt.Errorf("split DDL script: %w", err)
	}
	if len(statements) < 2 {
		return NewObjectSet{}, false, nil
	}
	first, _, err := p.Classify(statements[0])
	if err != nil {
		return NewObjectSet{}, false, fmt.Errorf("classify the first statement of a DDL script: %w", err)
	}
	if first != StatementCreateType && !createsSeveralTables(p, statements) {
		return NewObjectSet{}, false, nil
	}
	set, err = ParseNewObjectSet(p, script)
	if err != nil {
		return NewObjectSet{}, false, err
	}
	return set, true, nil
}

// createsSeveralTables reports whether more than one of statements is a
// CREATE TABLE.
func createsSeveralTables(p StatementParser, statements []string) bool {
	tables := 0
	for _, stmt := range statements {
		if stmtType, _, err := p.Classify(stmt); err == nil && stmtType == StatementCreateTable {
			tables++
		}
	}
	return tables > 1
}

// ParseNewObjectSet splits and classifies a DDL script as a set of new
// objects: zero or more CREATE TYPE ... AS ENUM statements, then CREATE TABLE
// statements, each followed only by CREATE INDEX statements on that table,
// then ALTER TABLE statements on live tables. A set exists to create new
// objects that need each other in one transaction: tables with the enum types
// they use, tables whose foreign keys reference each other, and the columns
// live tables add of those types. So it holds at least one type and one table
// or alter, or at least two tables, and an alter only with a type. A table
// with only its indexes is a create set (ParseCreateSet), and a type alone is
// one statement. Which changes an alter may make is pg-sprite's to decide when
// it plans and runs the set.
//
// Every statement must qualify its object with the same schema, written the
// same way, because the set is created in one schema and its names are never
// resolved against a search_path. It needs a parser that carries those
// qualifiers, which today is the PostgreSQL parser.
func ParseNewObjectSet(p StatementParser, script string) (NewObjectSet, error) {
	if _, ok := p.(createSetRelationParser); !ok {
		return NewObjectSet{}, fmt.Errorf("a set of new objects needs a parser that reads schema qualifiers")
	}
	statements, err := p.Split(script)
	if err != nil {
		return NewObjectSet{}, fmt.Errorf("split DDL script: %w", err)
	}
	if len(statements) < 2 {
		return NewObjectSet{}, fmt.Errorf("a set of new objects has at least two statements, got %d", len(statements))
	}
	set := NewObjectSet{Statements: statements, statementTypes: make([]StatementType, len(statements))}
	names := map[string]bool{}
	var table relationIdentity
	for i, stmt := range statements {
		stmtType, _, err := p.Classify(stmt)
		if err != nil {
			return NewObjectSet{}, fmt.Errorf("classify statement %d of %d in a set of new objects: %w", i+1, len(statements), err)
		}
		if !newObjectSetStatement(stmtType) {
			return NewObjectSet{}, fmt.Errorf("statement %d is %s; a set of new objects holds only CREATE TYPE, CREATE TABLE, CREATE INDEX and ALTER TABLE statements", i+1, stmtType)
		}
		if len(set.Alters) > 0 && stmtType != StatementAlterTable {
			return NewObjectSet{}, fmt.Errorf("statement %d is %s after an ALTER TABLE; a set of new objects alters live tables last", i+1, stmtType)
		}
		target, err := createSetRelation(p, stmt, "")
		if err != nil {
			return NewObjectSet{}, fmt.Errorf("identify statement %d target: %w", i+1, err)
		}
		if i == 0 {
			set.Schema = target.Schema
		} else if target.Schema != set.Schema {
			return NewObjectSet{}, fmt.Errorf("statement %d names schema %q while statement 1 names %q; every object of a set is created in one schema, qualified the same way", i+1, target.Schema, set.Schema)
		}
		switch stmtType {
		case StatementCreateType:
			if len(set.Tables) > 0 {
				return NewObjectSet{}, fmt.Errorf("statement %d creates type %s after a table; a set of new objects creates its types first", i+1, target)
			}
			if names[target.Name] {
				return NewObjectSet{}, fmt.Errorf("statement %d creates %s, a name the set already creates", i+1, target)
			}
			names[target.Name] = true
			set.Types = append(set.Types, target.Name)
		case StatementCreateTable:
			if names[target.Name] {
				return NewObjectSet{}, fmt.Errorf("statement %d creates %s, a name the set already creates", i+1, target)
			}
			names[target.Name] = true
			table = target
			set.Tables = append(set.Tables, target.Name)
		case StatementCreateIndex:
			if len(set.Tables) == 0 {
				return NewObjectSet{}, fmt.Errorf("statement %d creates an index on %s before any table; each index follows its own table", i+1, target)
			}
			if target != table {
				return NewObjectSet{}, fmt.Errorf("statement %d creates an index on %s, not on %s, the table before it; each index follows its own table", i+1, target, table)
			}
		case StatementAlterTable:
			if names[target.Name] {
				return NewObjectSet{}, fmt.Errorf("statement %d alters %s, which the set creates; a set alters only live tables", i+1, target)
			}
			set.Alters = append(set.Alters, target.Name)
		}
		set.statementTypes[i] = stmtType
	}
	if len(set.Alters) > 0 && len(set.Types) == 0 {
		return NewObjectSet{}, fmt.Errorf("a set of new objects alters a live table only to add a column of an enum type it creates, and this creates no type")
	}
	if len(set.Tables) == 0 && len(set.Alters) == 0 {
		return NewObjectSet{}, fmt.Errorf("a set of new objects creates at least one table or alters a live table")
	}
	if len(set.Types) == 0 && len(set.Tables) < 2 {
		return NewObjectSet{}, fmt.Errorf("a set of new objects creates an enum type or a second table, and this creates one table and no type; one table and its indexes is a create set")
	}
	return set, nil
}

// newObjectSetStatement reports whether a statement kind can be part of a set
// of new objects.
func newObjectSetStatement(t StatementType) bool {
	switch t {
	case StatementCreateType, StatementCreateTable, StatementCreateIndex, StatementAlterTable:
		return true
	default:
		return false
	}
}
