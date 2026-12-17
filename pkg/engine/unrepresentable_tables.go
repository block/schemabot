package engine

import (
	"fmt"
	"slices"
	"strings"
)

// UnrepresentableTable is one table a pull refused because a schema file
// cannot describe its shape, with what it carries that a schema file cannot.
type UnrepresentableTable struct {
	Namespace string
	Table     string
	Reason    string
}

// UnrepresentableTablesError is a pull refused because tables it was asked for
// have shapes a schema file cannot describe. Every retry meets the same
// tables, so it is answered as a refusal. It keeps the tables rather than only
// the text naming them, so a caller that maps namespaces, such as through
// schema overrides, can name each table in its own namespace names, since the
// engine sees only the physical ones.
type UnrepresentableTablesError struct {
	Tables []UnrepresentableTable
	Err    error
}

func (e *UnrepresentableTablesError) Error() string { return e.Err.Error() }

func (e *UnrepresentableTablesError) Unwrap() error { return e.Err }

// unrepresentableTablesListed is how many refused tables the refusal names
// before it counts the rest.
const unrepresentableTablesListed = 10

// Refusal returns the refusal a caller is answered with: each table named as
// namespace.table with its reason, where nameOf turns the engine's namespace
// into the one the caller asked for, and the request field that returns every
// other table.
func (e *UnrepresentableTablesError) Refusal(nameOf func(namespace string) string) *PlanRefusedError {
	tables := make([]string, 0, len(e.Tables))
	for _, table := range e.Tables {
		tables = append(tables, fmt.Sprintf("%s.%s (%s)", nameOf(table.Namespace), table.Table, table.Reason))
	}
	slices.Sort(tables)
	listed := tables
	more := ""
	if len(tables) > unrepresentableTablesListed {
		listed = tables[:unrepresentableTablesListed]
		more = fmt.Sprintf(", and %d more", len(tables)-unrepresentableTablesListed)
	}
	subject := "1 table"
	if len(tables) != 1 {
		subject = fmt.Sprintf("%d tables", len(tables))
	}
	return &PlanRefusedError{Err: OperatorErrorf(e,
		"%s cannot be described by a schema file, so the pull returns nothing rather than part of the database: %s%s. "+
			"Pull again with skip_unrepresentable_tables to get every other table, with these listed in skipped_tables",
		subject, strings.Join(listed, "; "), more)}
}
