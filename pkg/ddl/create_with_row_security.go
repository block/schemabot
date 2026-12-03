package ddl

import (
	"fmt"
	"strings"

	pgstatement "github.com/block/pg-sprite/pkg/statement"
)

// CreatedTableWithRowSecurity returns the table a planned PostgreSQL script
// creates together with its row security: a CREATE TABLE, its indexes, and
// then the statements that enable row security and declare its policies,
// which run as one change. Every statement must target the same relation,
// schema included, as written. ok is false, with no error, for any other
// script, so a caller counts it the way it counts everything else.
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
	created, err := createSetRelation(p, statements[0], table)
	if err != nil {
		return "", false, nil
	}
	rest := 1
	for rest < len(statements) {
		indexType, indexTable, err := p.Classify(statements[rest])
		if err != nil || indexType != StatementCreateIndex {
			break
		}
		indexed, err := createSetRelation(p, statements[rest], indexTable)
		if err != nil || indexed != created {
			return "", false, nil
		}
		rest++
	}
	if rest == len(statements) {
		return "", false, nil
	}
	change, err := pgstatement.ParseRowSecurityChange(strings.Join(statements[rest:], ";\n"))
	if err != nil || (relationIdentity{Schema: change.Schema(), Name: change.Table()}) != created {
		return "", false, nil
	}
	return table, true, nil
}
