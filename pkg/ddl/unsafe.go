package ddl

import (
	"fmt"

	spiritlint "github.com/block/spirit/pkg/lint"
	"github.com/block/spirit/pkg/parser/ast"
	"github.com/block/spirit/pkg/statement"
)

// UnsafeStatement reports whether a DDL statement is unsafe in Spirit's
// vocabulary: an operation that destroys existing data, such as DROP TABLE
// or an ALTER TABLE clause like DROP COLUMN or DROP PARTITION. Spirit's
// UnsafeLinter is the single authority on the unsafe set, so every surface
// that gates on "unsafe" agrees with the --allow-unsafe plan gate. The
// reason is the linter's violation message, suitable for operator-facing
// logs. Statement types Spirit does not run (for example TRUNCATE TABLE)
// fail the parse and surface as errors — callers treat an error as unsafe,
// which is the fail-closed direction.
//
// The verdict is unconditional: unlike plan-time linting, it cannot be
// relaxed by lint configuration. Callers that gate safety behavior on it must
// stay gated even for changes an operator explicitly allowed, because allowing
// an unsafe change to run is not the same as allowing it to run without its
// safety net. Where a plan is already in hand, read the unsafe verdict it
// carries instead: it is the whole linter registry's answer against the live
// schema, not this one linter's answer against the statement text.
//
// The input must be parseable by the MySQL-family parser; multi-statement
// content must be split with SplitStatements first.
func UnsafeStatement(stmt string) (bool, string, error) {
	parsed, err := statement.New(stmt)
	if err != nil {
		return false, "", fmt.Errorf("parse statement: %w", err)
	}
	violations := (&spiritlint.UnsafeLinter{}).Lint(nil, parsed)
	if len(violations) == 0 {
		return false, "", nil
	}
	return true, violations[0].Message, nil
}

// UnsafeStatementBesidesColumnDrops is UnsafeStatement with dropped columns
// left out: it reports whether the statement destroys data in any way other
// than ALTER TABLE ... DROP COLUMN, and names that operation. A statement whose
// only unsafe clauses drop columns is reported safe. Every other operation is
// judged by Spirit's UnsafeLinter exactly as UnsafeStatement judges it, so the
// two functions can only disagree about column drops.
//
// It exists for callers that treat a column drop differently from the rest of
// the unsafe set. It must never stand in for UnsafeStatement at the
// --allow-unsafe plan gate: a column drop destroys its data and always needs
// that consent.
func UnsafeStatementBesidesColumnDrops(stmt string) (bool, string, error) {
	parsed, err := statement.New(stmt)
	if err != nil {
		return false, "", fmt.Errorf("parse statement: %w", err)
	}
	judged := make([]*statement.AbstractStatement, 0, len(parsed))
	for _, change := range parsed {
		judged = append(judged, withoutColumnDrops(change))
	}
	violations := (&spiritlint.UnsafeLinter{}).Lint(nil, judged)
	if len(violations) == 0 {
		return false, "", nil
	}
	return true, violations[0].Message, nil
}

// withoutColumnDrops returns change with its DROP COLUMN clauses removed when
// it is an ALTER TABLE, and change unchanged otherwise. The parsed statement
// is copied, not modified.
func withoutColumnDrops(change *statement.AbstractStatement) *statement.AbstractStatement {
	alter, ok := (*change.StmtNode).(*ast.AlterTableStmt)
	if !ok {
		return change
	}
	kept := make([]*ast.AlterTableSpec, 0, len(alter.Specs))
	for _, spec := range alter.Specs {
		if spec.Tp != ast.AlterTableDropColumn {
			kept = append(kept, spec)
		}
	}
	trimmed := *alter
	trimmed.Specs = kept
	var node ast.StmtNode = &trimmed
	copied := *change
	copied.StmtNode = &node
	return &copied
}

// TablesDroppingColumns returns the tables that a statement drops columns
// from, in the order the statement names them. A statement with no
// ALTER TABLE ... DROP COLUMN clause returns none.
//
// The input must be parseable by the MySQL-family parser; multi-statement
// content must be split with SplitStatements first.
func TablesDroppingColumns(stmt string) ([]string, error) {
	parsed, err := statement.New(stmt)
	if err != nil {
		return nil, fmt.Errorf("parse statement: %w", err)
	}
	var tables []string
	for _, change := range parsed {
		if dropsColumns(change) {
			tables = append(tables, change.Table)
		}
	}
	return tables, nil
}

func dropsColumns(change *statement.AbstractStatement) bool {
	alter, ok := (*change.StmtNode).(*ast.AlterTableStmt)
	if !ok {
		return false
	}
	for _, spec := range alter.Specs {
		if spec.Tp == ast.AlterTableDropColumn {
			return true
		}
	}
	return false
}
