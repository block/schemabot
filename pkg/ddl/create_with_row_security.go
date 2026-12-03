package ddl

import (
	"fmt"
	"strings"

	pgstatement "github.com/block/pg-sprite/pkg/statement"
)

// CreatedTableWithRowSecurity returns the table a planned PostgreSQL script
// creates together with its row security: a CREATE TABLE, its indexes, and
// then the statements that enable row security and declare its policies,
// which run as one change. ok is false, with no error, for any other script,
// so a caller counts it the way it counts everything else.
func CreatedTableWithRowSecurity(p StatementParser, script string) (table string, ok bool, err error) {
	statements, err := p.Split(script)
	if err != nil {
		return "", false, fmt.Errorf("split DDL script: %w", err)
	}
	if len(statements) < 2 {
		return "", false, nil
	}
	stmtType, table, err := p.Classify(statements[0])
	if err != nil || stmtType != StatementCreateTable || table == "" {
		return "", false, nil
	}
	rest := 1
	for rest < len(statements) {
		indexType, _, err := p.Classify(statements[rest])
		if err != nil || indexType != StatementCreateIndex {
			break
		}
		rest++
	}
	if rest == len(statements) {
		return "", false, nil
	}
	change, err := pgstatement.ParseRowSecurityChange(strings.Join(statements[rest:], ";\n"))
	if err != nil || change.Table() != table {
		return "", false, nil
	}
	return table, true, nil
}
