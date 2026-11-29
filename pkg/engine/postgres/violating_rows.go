package postgres

import (
	"errors"
	"fmt"
	"strings"

	"github.com/block/pg-sprite/pkg/schemadiff"
	"github.com/jackc/pgx/v5/pgconn"
	pganalyze "github.com/pganalyze/pg_query_go/v6"
	pgquery "github.com/wasilibs/go-pgquery"
)

// failedStep is the statement whose failure on the table's rows is being
// explained: the table it ran on, its SQL, and, for a VALIDATE CONSTRAINT,
// the plan's record of the constraint it validates.
type failedStep struct {
	schema    string
	table     string
	sql       string
	validates *schemadiff.ConstraintValidation
}

// rowFault is how existing rows broke the constraint or index a step adds or
// validates. Each one has its own fix, so the failure names it rather than
// leaving the owner to work out which rule the rows break.
type rowFault int

const (
	rowFaultDuplicateKey rowFault = iota + 1
	rowFaultMissingParent
	rowFaultMixedNullKey
	rowFaultFailedCheck
	rowFaultNullColumn
)

const (
	sqlstateNotNullViolation = "23502"

	// matchFullMixedNullsDetail is the server's fixed DETAIL for a row a
	// MATCH FULL foreign key refuses because some of its key columns are
	// NULL and others are not. It quotes no row values, unlike the DETAIL of
	// a missing parent, which quotes the key.
	matchFullMixedNullsDetail = "MATCH FULL does not allow mixing of null and nonnull key values."

	// violatingRowsLimit bounds the rows a finder query lists: enough to see
	// the pattern, few enough to read.
	violatingRowsLimit = 20

	// maxViolatingRowsQueryLen bounds the finder query a failure carries. A
	// longer one, from a long expression, is left out rather than cut, since
	// a cut query does not run.
	maxViolatingRowsQueryLen = 400
)

// violatingRows names how the table's rows broke the step and, when the
// step's definition gives one, a query that lists those rows. The query is
// built from identifiers and expressions in the reviewed statement, never
// from the server's message, which quotes row values.
type violatingRows struct {
	fault rowFault
	// constraint is the name of the constraint the rows break, empty for a
	// NOT NULL column or an unnamed definition.
	constraint string
	// column is the column a NOT NULL fault names.
	column string
	// parent is the quoted table a foreign key references.
	parent string
	query  string
}

// findViolatingRows reports how the table's rows broke the step, from the
// SQLSTATE and the step's own definition. It reports false for an error
// that is not a row fault of the constraint or index this step adds or
// validates, such as a CHECK the table already had that an ALTER COLUMN
// TYPE re-checks.
func findViolatingRows(err error, step failedStep) (violatingRows, bool) {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return violatingRows{}, false
	}
	def := stepDefinition(step)
	table := quoteName(step.table)
	if step.schema != "" {
		table = quoteName(step.schema, step.table)
	}
	switch pgErr.Code {
	case sqlstateUniqueViolation:
		rows := violatingRows{fault: rowFaultDuplicateKey, constraint: pgErr.ConstraintName}
		if def.unique != nil {
			rows.query = duplicateRowsQuery(table, *def.unique)
		}
		return rows, true
	case sqlstateForeignKeyViolation:
		if def.foreignKey == nil || def.foreignKey.GetConname() != pgErr.ConstraintName {
			return violatingRows{fault: rowFaultMissingParent, constraint: pgErr.ConstraintName}, true
		}
		return foreignKeyRows(table, def.foreignKey, pgErr.Detail == matchFullMixedNullsDetail), true
	case sqlstateCheckViolation:
		if def.setNotNull != "" {
			return nullColumnRows(table, def.setNotNull), true
		}
		if def.check == nil || def.check.GetConname() != pgErr.ConstraintName {
			return violatingRows{}, false
		}
		if column, ok := notNullCheckColumn(def.check.GetRawExpr()); ok {
			return nullColumnRows(table, column), true
		}
		rows := violatingRows{fault: rowFaultFailedCheck, constraint: pgErr.ConstraintName}
		if expr, ok := deparseExpr(def.check.GetRawExpr()); ok {
			rows.query = boundedQuery(fmt.Sprintf("SELECT * FROM %s WHERE NOT (%s) LIMIT %d", table, expr, violatingRowsLimit))
		}
		return rows, true
	case sqlstateNotNullViolation:
		if def.setNotNull == "" {
			return violatingRows{}, false
		}
		return nullColumnRows(table, def.setNotNull), true
	}
	return violatingRows{}, false
}

// stepDefinitionParts is what a step adds or validates, read from its SQL by
// the PostgreSQL parser: at most one of these is set.
type stepDefinitionParts struct {
	unique     *uniqueKey
	foreignKey *pganalyze.Constraint
	check      *pganalyze.Constraint
	setNotNull string
}

// uniqueKey is a unique key's elements and the rows it covers.
type uniqueKey struct {
	elements         []string
	predicate        string
	nullsNotDistinct bool
}

// stepDefinition parses the step's SQL. A VALIDATE CONSTRAINT carries no
// definition of its own, so the plan's record of the constraint stands in
// for it, parsed as the ADD CONSTRAINT that would declare it. A step whose
// SQL does not parse, or does not add or validate a key, a check, or a NOT
// NULL, has no parts: a duplicate or a missing parent is still named, without
// a query that lists the rows.
func stepDefinition(step failedStep) stepDefinitionParts {
	stmt, ok := parseSingle(step.sql)
	if !ok {
		return stepDefinitionParts{}
	}
	if idx := stmt.GetIndexStmt(); idx != nil {
		if !idx.GetUnique() {
			return stepDefinitionParts{}
		}
		key, ok := indexUniqueKey(idx)
		if !ok {
			return stepDefinitionParts{}
		}
		return stepDefinitionParts{unique: &key}
	}
	alter := stmt.GetAlterTableStmt()
	if alter == nil || len(alter.GetCmds()) != 1 {
		return stepDefinitionParts{}
	}
	cmd := alter.GetCmds()[0].GetAlterTableCmd()
	switch cmd.GetSubtype() {
	case pganalyze.AlterTableType_AT_SetNotNull:
		return stepDefinitionParts{setNotNull: cmd.GetName()}
	case pganalyze.AlterTableType_AT_AddConstraint:
		return constraintParts(cmd.GetDef().GetConstraint())
	case pganalyze.AlterTableType_AT_ValidateConstraint:
		if step.validates == nil || step.validates.Constraint != cmd.GetName() {
			return stepDefinitionParts{}
		}
		declared, ok := parseSingle(fmt.Sprintf("ALTER TABLE %s ADD CONSTRAINT %s %s",
			quoteName(step.table), quoteName(step.validates.Constraint), step.validates.Def))
		if !ok {
			return stepDefinitionParts{}
		}
		cmds := declared.GetAlterTableStmt().GetCmds()
		if len(cmds) != 1 {
			return stepDefinitionParts{}
		}
		return constraintParts(cmds[0].GetAlterTableCmd().GetDef().GetConstraint())
	}
	return stepDefinitionParts{}
}

// constraintParts sorts an added constraint into the part it fills.
func constraintParts(con *pganalyze.Constraint) stepDefinitionParts {
	switch con.GetContype() {
	case pganalyze.ConstrType_CONSTR_FOREIGN:
		return stepDefinitionParts{foreignKey: con}
	case pganalyze.ConstrType_CONSTR_CHECK:
		return stepDefinitionParts{check: con}
	case pganalyze.ConstrType_CONSTR_UNIQUE, pganalyze.ConstrType_CONSTR_PRIMARY:
		if con.GetIndexname() != "" || len(con.GetKeys()) == 0 {
			return stepDefinitionParts{}
		}
		key := uniqueKey{nullsNotDistinct: con.GetNullsNotDistinct()}
		for _, k := range con.GetKeys() {
			key.elements = append(key.elements, quoteName(k.GetString_().GetSval()))
		}
		return stepDefinitionParts{unique: &key}
	}
	return stepDefinitionParts{}
}

// indexUniqueKey reads a unique index's key elements, plain columns or
// expressions, and its predicate.
func indexUniqueKey(idx *pganalyze.IndexStmt) (uniqueKey, bool) {
	key := uniqueKey{nullsNotDistinct: idx.GetNullsNotDistinct()}
	for _, param := range idx.GetIndexParams() {
		elem := param.GetIndexElem()
		if name := elem.GetName(); name != "" {
			key.elements = append(key.elements, quoteName(name))
			continue
		}
		expr, ok := deparseExpr(elem.GetExpr())
		if !ok {
			return uniqueKey{}, false
		}
		key.elements = append(key.elements, "("+expr+")")
	}
	if where := idx.GetWhereClause(); where != nil {
		predicate, ok := deparseExpr(where)
		if !ok {
			return uniqueKey{}, false
		}
		key.predicate = predicate
	}
	return key, len(key.elements) > 0
}

// duplicateRowsQuery lists the key values more than one row holds. Unless
// the key treats NULLs as equal, a row with a NULL in its key duplicates
// nothing, so those rows are left out.
func duplicateRowsQuery(table string, key uniqueKey) string {
	elements := strings.Join(key.elements, ", ")
	var filters []string
	if !key.nullsNotDistinct {
		for _, e := range key.elements {
			filters = append(filters, e+" IS NOT NULL")
		}
	}
	if key.predicate != "" {
		filters = append(filters, "("+key.predicate+")")
	}
	where := ""
	if len(filters) > 0 {
		where = " WHERE " + strings.Join(filters, " AND ")
	}
	return boundedQuery(fmt.Sprintf("SELECT %s, count(*) FROM %s%s GROUP BY %s HAVING count(*) > 1 LIMIT %d",
		elements, table, where, elements, violatingRowsLimit))
}

// foreignKeyRows names the rows a foreign key's validation refused. Under
// MATCH FULL a row whose key is partly NULL is refused for that alone; any
// other refused row references a parent row that does not exist.
func foreignKeyRows(table string, fk *pganalyze.Constraint, mixedNulls bool) violatingRows {
	var columns []string
	for _, attr := range fk.GetFkAttrs() {
		columns = append(columns, quoteName(attr.GetString_().GetSval()))
	}
	if mixedNulls {
		rows := violatingRows{fault: rowFaultMixedNullKey, constraint: fk.GetConname()}
		if len(columns) > 1 {
			rows.query = boundedQuery(fmt.Sprintf("SELECT %s FROM %s WHERE num_nulls(%s) BETWEEN 1 AND %d LIMIT %d",
				strings.Join(columns, ", "), table, strings.Join(columns, ", "), len(columns)-1, violatingRowsLimit))
		}
		return rows
	}
	parentTable := fk.GetPktable()
	parent := quoteName(parentTable.GetRelname())
	if schema := parentTable.GetSchemaname(); schema != "" {
		parent = quoteName(schema, parentTable.GetRelname())
	}
	rows := violatingRows{fault: rowFaultMissingParent, constraint: fk.GetConname(), parent: parent}
	refs := fk.GetPkAttrs()
	if len(refs) != len(columns) || len(columns) == 0 {
		return rows
	}
	present := make([]string, 0, len(columns))
	matches := make([]string, 0, len(columns))
	for i, column := range columns {
		present = append(present, "c."+column+" IS NOT NULL")
		matches = append(matches, fmt.Sprintf("p.%s = c.%s", quoteName(refs[i].GetString_().GetSval()), column))
	}
	rows.query = boundedQuery(fmt.Sprintf("SELECT %s FROM %s c WHERE %s AND NOT EXISTS (SELECT FROM %s p WHERE %s) LIMIT %d",
		"c."+strings.Join(columns, ", c."), table, strings.Join(present, " AND "), parent, strings.Join(matches, " AND "), violatingRowsLimit))
	return rows
}

// nullColumnRows names the rows that hold NULL in a column becoming NOT NULL.
func nullColumnRows(table, column string) violatingRows {
	return violatingRows{
		fault:  rowFaultNullColumn,
		column: column,
		query:  boundedQuery(fmt.Sprintf("SELECT * FROM %s WHERE %s IS NULL LIMIT %d", table, quoteName(column), violatingRowsLimit)),
	}
}

// notNullCheckColumn reports the column of a CHECK (col IS NOT NULL), the
// helper a SET NOT NULL validates before it sets the column.
func notNullCheckColumn(expr *pganalyze.Node) (string, bool) {
	test := expr.GetNullTest()
	if test == nil || test.GetNulltesttype() != pganalyze.NullTestType_IS_NOT_NULL {
		return "", false
	}
	fields := test.GetArg().GetColumnRef().GetFields()
	if len(fields) != 1 || fields[0].GetString_() == nil {
		return "", false
	}
	return fields[0].GetString_().GetSval(), true
}

// parseSingle parses sql as one statement.
func parseSingle(sql string) (*pganalyze.Node, bool) {
	tree, err := pgquery.Parse(sql)
	if err != nil || len(tree.GetStmts()) != 1 {
		return nil, false
	}
	return tree.GetStmts()[0].GetStmt(), true
}

// deparseExpr renders an expression node back to SQL through the parser's
// own deparser. The expression goes into a parsed SELECT WHERE, which carries
// the parse tree version the deparser checks.
func deparseExpr(expr *pganalyze.Node) (string, bool) {
	if expr == nil {
		return "", false
	}
	tree, err := pgquery.Parse("SELECT WHERE true")
	if err != nil || len(tree.GetStmts()) != 1 {
		return "", false
	}
	tree.GetStmts()[0].GetStmt().GetSelectStmt().WhereClause = expr
	sql, err := pgquery.Deparse(tree)
	if err != nil {
		return "", false
	}
	rendered, ok := strings.CutPrefix(sql, "SELECT WHERE ")
	return rendered, ok
}

// boundedQuery keeps a finder query that fits the failure and can be shown as
// inline code, and drops any other.
func boundedQuery(query string) string {
	query = singleLine(query)
	if len([]rune(query)) > maxViolatingRowsQueryLen || strings.Contains(query, "`") {
		return ""
	}
	return query
}

// findThem is the clause that hands the owner the finder query, or nothing
// when the step's definition gave none.
func (r violatingRows) findThem() string {
	if r.query == "" {
		return ""
	}
	return "; list them with `" + r.query + "`"
}
