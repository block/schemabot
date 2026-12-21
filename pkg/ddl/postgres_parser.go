package ddl

import (
	"fmt"
	"regexp"
	"strings"

	pgstatement "github.com/block/pg-sprite/pkg/statement"
	pgproto "github.com/pganalyze/pg_query_go/v6"
	pgquery "github.com/wasilibs/go-pgquery"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// postgresStatementParser implements StatementParser over libpg_query — the
// PostgreSQL server's own parser, compiled to WebAssembly — so classification
// uses the real Postgres grammar rather than an approximation. Only the
// parse-tree protobuf types come from the pg_query_go module; parsing itself
// runs in-process through the Wasm build, which needs no cgo and contains a
// parser crash to the sandboxed module instead of the whole process.
type postgresStatementParser struct{}

// Split implements StatementParser. It parses the full content with the
// Postgres grammar and slices each statement's text out of the input using
// the parse tree's source offsets — verbatim source rather than a deparse —
// with surrounding whitespace trimmed from the input and from each statement.
func (postgresStatementParser) Split(content string) ([]string, error) {
	content = strings.TrimSpace(content)
	if content == "" {
		return nil, nil
	}
	result, err := pgquery.Parse(content)
	if err != nil {
		return nil, fmt.Errorf("failed to parse SQL statements %q: %w", StatementPreview(content), err)
	}
	var stmts []string
	for _, raw := range result.GetStmts() {
		span, err := statementSpan(content, raw)
		if err != nil {
			return nil, fmt.Errorf("failed to split SQL statements %q: %w", StatementPreview(content), err)
		}
		stmt := strings.TrimSpace(span)
		if stmt != "" {
			stmts = append(stmts, stmt)
		}
	}
	return stmts, nil
}

// statementSpan returns the source text of one parsed statement using the
// parser's byte offsets into the original content. A zero length means the
// statement extends to the end of the input. Out-of-range offsets are an
// internal inconsistency between the parser and its input; they surface as an
// error rather than silently dropping a statement.
func statementSpan(content string, raw *pgproto.RawStmt) (string, error) {
	start := int(raw.GetStmtLocation())
	if start < 0 || start > len(content) {
		return "", fmt.Errorf("statement offset %d outside content of %d bytes", start, len(content))
	}
	end := len(content)
	if length := int(raw.GetStmtLen()); length > 0 {
		end = start + length
	}
	if end < start || end > len(content) {
		return "", fmt.Errorf("statement end offset %d outside content of %d bytes", end, len(content))
	}
	return content[start:end], nil
}

// Classify implements StatementParser. It mirrors the TiDB implementation's
// contract: exactly one statement per call, the bare (unqualified) name of the
// first referenced relation, and StatementUnknown without an error for
// statements that parse but fall outside the classified vocabulary.
func (postgresStatementParser) Classify(stmt string) (StatementType, string, error) {
	result, err := pgquery.Parse(stmt)
	if err != nil {
		return StatementUnknown, "", fmt.Errorf("classify statement %q: %w", StatementPreview(stmt), err)
	}
	stmts := result.GetStmts()
	if len(stmts) == 0 {
		return StatementUnknown, "", fmt.Errorf("no classification result for statement %q", StatementPreview(stmt))
	}
	if len(stmts) > 1 {
		return StatementUnknown, "", fmt.Errorf(
			"expected a single statement but %q parsed as %d statements. Split with the parser's Split before classifying",
			StatementPreview(stmt), len(stmts),
		)
	}
	stmtType, table := classifyPostgresNode(stmts[0].GetStmt())
	return stmtType, table, nil
}

func (postgresStatementParser) DropTargets(stmt string) (DropTargets, error) {
	result, err := pgquery.Parse(stmt)
	if err != nil {
		return DropTargets{}, fmt.Errorf("parse drop targets from statement %q: %w", StatementPreview(stmt), err)
	}
	stmts := result.GetStmts()
	if len(stmts) != 1 {
		return DropTargets{}, fmt.Errorf("expected one statement for drop targets, got %d", len(stmts))
	}

	var targets DropTargets
	switch node := stmts[0].GetStmt().GetNode().(type) {
	case *pgproto.Node_DropStmt:
		switch node.DropStmt.GetRemoveType() {
		case pgproto.ObjectType_OBJECT_TABLE:
			targets.Tables = len(node.DropStmt.GetObjects())
		case pgproto.ObjectType_OBJECT_INDEX:
			targets.Indexes = len(node.DropStmt.GetObjects())
		}
	case *pgproto.Node_AlterTableStmt:
		for _, cmd := range node.AlterTableStmt.GetCmds() {
			if cmd.GetAlterTableCmd().GetSubtype() == pgproto.AlterTableType_AT_DropColumn {
				targets.Columns++
			}
		}
	}
	return targets, nil
}

// createSetRelation returns the identity of the relation targeted by a CREATE
// TABLE or CREATE INDEX statement as the parsed (schema, name) pair. Keeping
// this narrower than Classify preserves its established bare-table-name
// contract for other consumers while making create-set comparison
// schema-aware. The schema is reported exactly as written: an unqualified name
// is not resolved against a search_path, because the parser has no session to
// resolve it against.
func (postgresStatementParser) createSetRelation(stmt string) (relationIdentity, error) {
	result, err := pgquery.Parse(stmt)
	if err != nil {
		return relationIdentity{}, fmt.Errorf("parse create-set statement %q: %w", StatementPreview(stmt), err)
	}
	stmts := result.GetStmts()
	if len(stmts) != 1 {
		return relationIdentity{}, fmt.Errorf("expected one create-set statement, got %d", len(stmts))
	}
	var relation *pgproto.RangeVar
	switch node := stmts[0].GetStmt().GetNode().(type) {
	case *pgproto.Node_CreateStmt:
		relation = node.CreateStmt.GetRelation()
	case *pgproto.Node_IndexStmt:
		relation = node.IndexStmt.GetRelation()
	case *pgproto.Node_AlterTableStmt:
		relation = node.AlterTableStmt.GetRelation()
	case *pgproto.Node_CreateEnumStmt:
		return enumTypeIdentity(node.CreateEnumStmt.GetTypeName())
	default:
		return relationIdentity{}, fmt.Errorf("expected CREATE TABLE, CREATE INDEX, CREATE TYPE or ALTER TABLE statement")
	}
	return relationIdentity{Schema: relation.GetSchemaname(), Name: relation.GetRelname()}, nil
}

// enumTypeIdentity reads the (schema, name) pair a CREATE TYPE ... AS ENUM
// names, as written. A name with a database component is refused, since a
// create set only ever names its own database's objects.
func enumTypeIdentity(items []*pgproto.Node) (relationIdentity, error) {
	switch len(items) {
	case 1:
		return relationIdentity{Name: items[0].GetString_().GetSval()}, nil
	case 2:
		return relationIdentity{Schema: items[0].GetString_().GetSval(), Name: items[1].GetString_().GetSval()}, nil
	default:
		return relationIdentity{}, fmt.Errorf("enum type name has %d components, but a name or schema.name is expected", len(items))
	}
}

// CreateTableColumns implements StatementParser using the parsed CREATE TABLE
// node, so quoted identifiers and PostgreSQL expressions follow the server
// grammar while table constraints are excluded by node type.
func (postgresStatementParser) CreateTableColumns(stmt string) ([]string, error) {
	result, err := pgquery.Parse(stmt)
	if err != nil {
		return nil, fmt.Errorf("parse CREATE TABLE %q: %w", StatementPreview(stmt), err)
	}
	stmts := result.GetStmts()
	if len(stmts) != 1 {
		return nil, fmt.Errorf("expected one CREATE TABLE statement, got %d", len(stmts))
	}
	createNode, ok := stmts[0].GetStmt().GetNode().(*pgproto.Node_CreateStmt)
	if !ok {
		return nil, fmt.Errorf("expected CREATE TABLE statement")
	}
	columns := make([]string, 0, len(createNode.CreateStmt.GetTableElts()))
	for _, element := range createNode.CreateStmt.GetTableElts() {
		column, ok := element.GetNode().(*pgproto.Node_ColumnDef)
		if ok {
			columns = append(columns, column.ColumnDef.GetColname())
		}
	}
	if len(columns) == 0 {
		return nil, fmt.Errorf("CREATE TABLE has no columns")
	}
	return columns, nil
}

// postgresCreateTableColumn parses exactly one PostgreSQL CREATE TABLE
// statement and returns its parse result, the CREATE TABLE node, and the
// declaration node of the named column.
func postgresCreateTableColumn(createTableDDL, columnName string) (*pgproto.ParseResult, *pgproto.Node_CreateStmt, *pgproto.Node, error) {
	result, err := pgquery.Parse(createTableDDL)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("parse CREATE TABLE %q: %w", StatementPreview(createTableDDL), err)
	}
	stmts := result.GetStmts()
	if len(stmts) != 1 {
		return nil, nil, nil, fmt.Errorf("expected one CREATE TABLE statement, got %d", len(stmts))
	}
	createNode, ok := stmts[0].GetStmt().GetNode().(*pgproto.Node_CreateStmt)
	if !ok {
		return nil, nil, nil, fmt.Errorf("expected CREATE TABLE statement")
	}
	for _, element := range createNode.CreateStmt.GetTableElts() {
		column, ok := element.GetNode().(*pgproto.Node_ColumnDef)
		if ok && column.ColumnDef.GetColname() == columnName {
			return result, createNode, element, nil
		}
	}
	return nil, nil, nil, fmt.Errorf("column %q not found in CREATE TABLE statement", columnName)
}

// SynthesizeAddColumn implements StatementParser. It grafts the column's
// ColumnDef parse node — type and column-level constraints intact — from the
// CREATE TABLE tree into a fresh ALTER TABLE ... ADD COLUMN tree and deparses
// it, so the output is libpg_query's normalized rendering rather than a
// textual slice of the input. Table-level constraints are separate TableElts
// nodes, not part of the ColumnDef, and are not carried.
func (postgresStatementParser) SynthesizeAddColumn(createTableDDL, columnName string) (string, error) {
	result, createNode, columnNode, err := postgresCreateTableColumn(createTableDDL, columnName)
	if err != nil {
		return "", err
	}

	result.Stmts = []*pgproto.RawStmt{{
		Stmt: &pgproto.Node{Node: &pgproto.Node_AlterTableStmt{AlterTableStmt: &pgproto.AlterTableStmt{
			Relation: createNode.CreateStmt.GetRelation(),
			Cmds: []*pgproto.Node{{Node: &pgproto.Node_AlterTableCmd{AlterTableCmd: &pgproto.AlterTableCmd{
				Subtype: pgproto.AlterTableType_AT_AddColumn,
				Def:     columnNode,
			}}}},
			Objtype: pgproto.ObjectType_OBJECT_TABLE,
		}}},
	}}
	ddl, err := pgquery.Deparse(result)
	if err != nil {
		return "", fmt.Errorf("deparse ADD COLUMN for %q: %w", columnName, err)
	}
	return ddl, nil
}

// PostgresAddColumnManualReason reports why adding the named column from a
// CREATE TABLE declaration to a populated table needs manual remediation,
// or "" when the synthesized ADD COLUMN is metadata-only and safe to run
// automatically. The bar is cost, not acceptance: a shape is safe only when
// the ALTER TABLE touches no existing row and builds nothing proportional to
// the table, because it runs under ACCESS EXCLUSIVE and a lock timeout bounds
// only the wait to acquire that lock, never the work done while holding it.
// The decision reads the column's parsed type name and constraint list:
//
//   - Generated, identity, and serial columns rewrite the whole table while
//     PostgreSQL computes values for existing rows. A serial type carries no
//     constraint in the parse tree — PostgreSQL expands it into NOT NULL and
//     a sequence-backed DEFAULT only during analysis — so it is recognized
//     by its type name.
//   - NOT NULL without a DEFAULT needs a backfill — the server would reject
//     the ADD COLUMN outright on a populated table.
//   - A DEFAULT whose expression is not provably non-volatile (a constant,
//     a SQL value function such as CURRENT_TIMESTAMP, a pg_catalog-qualified
//     call such as pg_catalog.now(), or a cast of one of these) fails
//     closed: the parse tree cannot see function volatility, and a volatile
//     default rewrites the whole table. An unqualified now() is refused
//     because a search_path that names pg_catalog after another schema
//     could resolve it to a volatile user function there.
//   - UNIQUE builds a unique index over every existing row inside the same
//     ALTER TABLE, even though the new column is NULL in all of them.
//   - REFERENCES is metadata-only while the column has no DEFAULT — the
//     server skips validation because every existing row reads NULL. With a
//     DEFAULT, the server validates every existing row against the referenced
//     table.
//   - Constraint shapes not explicitly known to be safe fail closed.
func PostgresAddColumnManualReason(createTableDDL, columnName string) (string, error) {
	_, _, columnNode, err := postgresCreateTableColumn(createTableDDL, columnName)
	if err != nil {
		return "", err
	}
	column := columnNode.GetColumnDef()
	if postgresSerialType(column.GetTypeName()) {
		return "definition is serial, which fills every existing row from a sequence and rewrites the whole table under an exclusive lock. Add it manually", nil
	}

	var notNull, hasDefault, constantDefault, foreignKey bool
	for _, node := range column.GetConstraints() {
		constraint := node.GetConstraint()
		switch constraint.GetContype() {
		case pgproto.ConstrType_CONSTR_NOTNULL:
			notNull = true
		case pgproto.ConstrType_CONSTR_DEFAULT:
			hasDefault = true
			constantDefault = postgresNonVolatileDefault(constraint.GetRawExpr(), column.GetTypeName())
		case pgproto.ConstrType_CONSTR_GENERATED, pgproto.ConstrType_CONSTR_IDENTITY:
			return "definition is generated or identity, which rewrites the whole table under an exclusive lock. Add it manually", nil
		case pgproto.ConstrType_CONSTR_UNIQUE:
			return "definition is UNIQUE, which builds a unique index over the whole table under an exclusive lock. Add it manually or ship the index as a standalone CREATE INDEX, which builds the same index under a SHARE lock that keeps reads flowing and within the startup timeout", nil
		case pgproto.ConstrType_CONSTR_FOREIGN:
			foreignKey = true
		case pgproto.ConstrType_CONSTR_NULL:
			// Explicit NULL is the default nullability; nothing to do.
		default:
			return fmt.Sprintf("definition has constraint %s, which is not safe for automatic convergence. Add it manually", constraint.GetContype().String()), nil
		}
	}
	if hasDefault && !constantDefault {
		return "definition has a DEFAULT expression whose volatility cannot be proven from the statement alone, and a volatile default rewrites the whole table under an exclusive lock. Add it manually or ship the column with a constant DEFAULT or a schema-qualified one such as pg_catalog.now()", nil
	}
	if foreignKey && hasDefault {
		return "definition is a FOREIGN KEY with a DEFAULT, which validates every existing row against the referenced table under an exclusive lock. Add it manually or ship the column nullable with no DEFAULT (the reference alone is metadata-only)", nil
	}
	if notNull && !hasDefault {
		return "definition is NOT NULL without a DEFAULT. Add it manually or ship the column with a DEFAULT", nil
	}
	return "", nil
}

// postgresSerialType reports whether a column's type name is one of the
// serial pseudo-types, which PostgreSQL expands into a sequence-backed
// DEFAULT nextval(...) during analysis rather than in the parse tree. It
// matches the server's own rule: a single unqualified name, not a %TYPE
// reference, spelled exactly as the grammar yields it (unquoted identifiers
// arrive lowercased, so BIGSERIAL matches while a qualified name does not).
func postgresSerialType(typeName *pgproto.TypeName) bool {
	names := typeName.GetNames()
	if len(names) != 1 || typeName.GetPctType() {
		return false
	}
	switch names[0].GetString_().GetSval() {
	case "smallserial", "serial2", "serial", "serial4", "bigserial", "serial8":
		return true
	default:
		return false
	}
}

// postgresStableTimeFunctions are the built-in functions PostgreSQL marks
// STABLE that return the transaction or statement start time. A DEFAULT that
// calls one is evaluated once by ADD COLUMN and stored in the catalog, with
// no table rewrite. clock_timestamp() is VOLATILE and is deliberately absent.
var postgresStableTimeFunctions = map[string]bool{
	"now":                   true,
	"transaction_timestamp": true,
	"statement_timestamp":   true,
}

// postgresNonVolatileDefault reports whether a column's DEFAULT is provably
// non-volatile from its parse tree, so ADD COLUMN evaluates it once instead
// of rewriting the table. A constant, or a cast of one, keeps its existing
// verdict. A time value (a SQL value function such as CURRENT_TIMESTAMP, or a
// pg_catalog-qualified call to one of postgresStableTimeFunctions) also
// passes, but only while every conversion it goes through is one PostgreSQL
// defines as non-volatile: each cast it is wrapped in, and the implicit
// conversion into the column's type, must target a type in
// postgresTimeConversionTargets. A conversion to any other type, such as a
// user type whose cast function may be VOLATILE, cannot be proven safe
// without catalog access, so it reports false.
//
// It reads only names, never the catalog, so it cannot see a domain's
// constraints: a constrained domain rewrites the table on ADD COLUMN even
// for a constant DEFAULT, and the constant verdict here does not cover that.
// A time value on a domain column is refused, since a domain is not one of
// postgresTimeConversionTargets.
func postgresNonVolatileDefault(expr *pgproto.Node, columnType *pgproto.TypeName) bool {
	nonVolatile, constant := postgresNonVolatileExpression(expr)
	if !nonVolatile {
		return false
	}
	return constant || postgresTimeConversionTarget(columnType)
}

// postgresNonVolatileExpression reports whether expr is provably
// non-volatile, and whether it is a constant, possibly cast. A time value
// passes only through casts to postgresTimeConversionTargets. Every other
// function call reports false — the parse tree carries no volatility
// information, so an arbitrary function cannot be proven safe.
func postgresNonVolatileExpression(expr *pgproto.Node) (nonVolatile, constant bool) {
	switch x := expr.GetNode().(type) {
	case *pgproto.Node_AConst:
		return true, true
	case *pgproto.Node_TypeCast:
		nonVolatile, constant = postgresNonVolatileExpression(x.TypeCast.GetArg())
		if !nonVolatile || constant {
			return nonVolatile, constant
		}
		return postgresTimeConversionTarget(x.TypeCast.GetTypeName()), false
	case *pgproto.Node_SqlvalueFunction:
		return true, false
	case *pgproto.Node_FuncCall:
		return postgresStableTimeCall(x.FuncCall), false
	default:
		return false, false
	}
}

// postgresTimeConversionTargets are the built-in types a timestamp converts
// to through a conversion PostgreSQL marks STABLE or IMMUTABLE, never
// VOLATILE. The names are the catalog names the parser reports: `timestamp`,
// `time`, `varchar`, and `char` come back as pg_catalog.timestamp,
// pg_catalog.time, pg_catalog.varchar, and pg_catalog.bpchar.
var postgresTimeConversionTargets = map[string]bool{
	"timestamp":   true,
	"timestamptz": true,
	"date":        true,
	"time":        true,
	"timetz":      true,
	"text":        true,
	"varchar":     true,
	"bpchar":      true,
}

// postgresTimeConversionTarget reports whether typeName is one of
// postgresTimeConversionTargets, unqualified or qualified with pg_catalog,
// and not an array. Any other schema qualifier is refused. The unqualified
// spelling is accepted, unlike an unqualified now(), because it is how schema
// files declare a timestamptz or date column, and refusing it would refuse
// them all; a user type can take its place only when search_path lists
// pg_catalog after that type's schema.
func postgresTimeConversionTarget(typeName *pgproto.TypeName) bool {
	if typeName == nil || len(typeName.GetArrayBounds()) > 0 || typeName.GetSetof() || typeName.GetPctType() {
		return false
	}
	parts := typeName.GetNames()
	switch len(parts) {
	case 1:
		return postgresTimeConversionTargets[parts[0].GetString_().GetSval()]
	case 2:
		return parts[0].GetString_().GetSval() == "pg_catalog" &&
			postgresTimeConversionTargets[parts[1].GetString_().GetSval()]
	default:
		return false
	}
}

// postgresStableTimeCall reports whether call is a plain, argument-free call
// to one of postgresStableTimeFunctions, qualified with pg_catalog. A window (OVER), FILTER, DISTINCT, VARIADIC, `*`, ORDER BY, or
// WITHIN GROUP decoration is refused: none applies to these functions, and
// accepting a shape the server would treat differently is how a wrong verdict
// slips in. An unqualified now() is refused: it is looked up through
// search_path when the statement runs, and the parse tree cannot see the
// session's search_path. PostgreSQL searches pg_catalog first unless
// search_path names it after another schema, which could then resolve now()
// to a volatile user function of the same name.
func postgresStableTimeCall(call *pgproto.FuncCall) bool {
	if !postgresPlainCallWithoutArguments(call) {
		return false
	}
	parts := call.GetFuncname()
	if len(parts) != 2 || parts[0].GetString_().GetSval() != "pg_catalog" {
		return false
	}
	return postgresStableTimeFunctions[parts[1].GetString_().GetSval()]
}

// postgresPlainCallWithoutArguments reports whether call is written as
// name() with nothing inside the parentheses and nothing after them.
func postgresPlainCallWithoutArguments(call *pgproto.FuncCall) bool {
	hasArguments := len(call.GetArgs()) > 0 || call.GetAggStar() ||
		call.GetAggDistinct() || call.GetFuncVariadic() || len(call.GetAggOrder()) > 0
	hasTrailingClause := call.GetOver() != nil || call.GetAggFilter() != nil || call.GetAggWithinGroup()
	return !hasArguments && !hasTrailingClause
}

// CreateIndex implements StatementParser using the parsed IndexStmt. Any
// standalone CREATE INDEX statement reports its index and table names, with
// unique carrying the UNIQUE declaration; other parsed statement types return
// an empty index name.
func (postgresStatementParser) CreateIndex(stmt string) (string, string, bool, error) {
	result, err := pgquery.Parse(stmt)
	if err != nil {
		return "", "", false, fmt.Errorf("parse CREATE INDEX %q: %w", StatementPreview(stmt), err)
	}
	stmts := result.GetStmts()
	if len(stmts) != 1 {
		return "", "", false, fmt.Errorf("expected one statement, got %d", len(stmts))
	}
	indexNode, ok := stmts[0].GetStmt().GetNode().(*pgproto.Node_IndexStmt)
	if !ok {
		return "", "", false, nil
	}
	return indexNode.IndexStmt.GetIdxname(), indexNode.IndexStmt.GetRelation().GetRelname(), indexNode.IndexStmt.GetUnique(), nil
}

// CostScalesWithTableSize implements StatementParser. A standalone CREATE
// INDEX always scans the table. An ALTER TABLE scales when any command is not
// provably metadata-only: PRIMARY KEY, UNIQUE, and EXCLUDE adds build an
// index; FOREIGN KEY and CHECK adds validate every row unless declared NOT
// VALID; SET NOT NULL scans the table; a column type change can rewrite it;
// and a column add is metadata-only only while its DEFAULT (if any) is a
// constant (see addColumnScalesWithTableSize). Plain drops, renames, and
// default changes report false.
func (postgresStatementParser) CostScalesWithTableSize(stmt string) (bool, error) {
	result, err := pgquery.Parse(stmt)
	if err != nil {
		return false, fmt.Errorf("parse statement %q: %w", StatementPreview(stmt), err)
	}
	stmts := result.GetStmts()
	if len(stmts) != 1 {
		return false, fmt.Errorf(
			"expected a single statement but %q parsed as %d statements. Split with the parser's Split first",
			StatementPreview(stmt), len(stmts),
		)
	}
	switch node := stmts[0].GetStmt().GetNode().(type) {
	case *pgproto.Node_IndexStmt:
		return true, nil
	case *pgproto.Node_AlterTableStmt:
		for _, cmd := range node.AlterTableStmt.GetCmds() {
			if alterCmdScalesWithTableSize(cmd.GetAlterTableCmd()) {
				return true, nil
			}
		}
		return false, nil
	default:
		return false, nil
	}
}

// alterCmdScalesWithTableSize reports whether one ALTER TABLE command forces
// work proportional to the table's row count. The metadata-only cases are an
// allowlist: a command shape this function doesn't recognize is assumed to
// scale, so a new or exotic command over-reports size context rather than
// hiding it on an expensive change.
func alterCmdScalesWithTableSize(cmd *pgproto.AlterTableCmd) bool {
	switch cmd.GetSubtype() { //nolint:exhaustive
	case pgproto.AlterTableType_AT_DropColumn, pgproto.AlterTableType_AT_ColumnDefault,
		pgproto.AlterTableType_AT_DropNotNull, pgproto.AlterTableType_AT_DropConstraint:
		return false
	case pgproto.AlterTableType_AT_AddColumn:
		return addColumnScalesWithTableSize(cmd.GetDef().GetColumnDef())
	case pgproto.AlterTableType_AT_AddConstraint:
		constraint := cmd.GetDef().GetConstraint()
		switch constraint.GetContype() { //nolint:exhaustive
		case pgproto.ConstrType_CONSTR_PRIMARY, pgproto.ConstrType_CONSTR_UNIQUE,
			pgproto.ConstrType_CONSTR_EXCLUSION:
			// Index-backed constraints build their index regardless of NOT VALID.
			return true
		case pgproto.ConstrType_CONSTR_FOREIGN, pgproto.ConstrType_CONSTR_CHECK:
			// FOREIGN KEY and CHECK scan every row to validate unless the
			// constraint is declared NOT VALID.
			return !constraint.GetSkipValidation()
		default:
			return true
		}
	default:
		// AT_AlterColumnType can rewrite the table, AT_SetNotNull scans it,
		// and anything unrecognized is assumed expensive.
		return true
	}
}

// addColumnScalesWithTableSize reports whether adding this column forces a
// table rewrite or scan: an inline PRIMARY KEY or UNIQUE builds an index, a
// generated, identity, or serial column is computed for every existing row, a
// DEFAULT that is not a constant counts as scaling, an inline CHECK
// is validated against every existing row even though the new column is NULL
// in all of them, and a REFERENCES column with a DEFAULT validates every
// existing row against the referenced table. A plain column with no DEFAULT,
// or with a constant one (possibly cast), including a nullable REFERENCES
// column without one, is metadata-only.
//
// The DEFAULT rule follows the schema change engine, which holds any
// expression default, CURRENT_TIMESTAMP and now() included, to the table size
// ceiling. The plan shows the table's size whenever the engine can refuse on
// it, even though PostgreSQL itself evaluates a STABLE default only once.
func addColumnScalesWithTableSize(col *pgproto.ColumnDef) bool {
	if postgresSerialType(col.GetTypeName()) {
		return true
	}
	var foreignKey, hasDefault bool
	for _, c := range col.GetConstraints() {
		constraint := c.GetConstraint()
		switch constraint.GetContype() {
		case pgproto.ConstrType_CONSTR_PRIMARY, pgproto.ConstrType_CONSTR_UNIQUE,
			pgproto.ConstrType_CONSTR_GENERATED, pgproto.ConstrType_CONSTR_IDENTITY,
			pgproto.ConstrType_CONSTR_CHECK:
			return true
		case pgproto.ConstrType_CONSTR_DEFAULT:
			hasDefault = true
			if _, constant := postgresNonVolatileExpression(constraint.GetRawExpr()); !constant {
				return true
			}
		case pgproto.ConstrType_CONSTR_FOREIGN:
			foreignKey = true
		default:
			// NOT NULL, NULL, and the remaining shapes do not scan the table
			// on their own when the column is new.
		}
	}
	return foreignKey && hasDefault
}

// classifyPostgresNode maps one parsed statement node onto the pkg/ddl-owned
// statement vocabulary and extracts the bare name of the first relation the
// statement targets. Postgres expresses a table rename as
// ALTER TABLE ... RENAME TO (a RenameStmt), so the rename forms classify by
// what they rename: the whole table is a rename, a column, constraint, or
// index is an ordinary table alteration.
func classifyPostgresNode(node *pgproto.Node) (StatementType, string) {
	switch x := node.GetNode().(type) {
	case *pgproto.Node_CreateStmt:
		return StatementCreateTable, x.CreateStmt.GetRelation().GetRelname()
	case *pgproto.Node_AlterTableStmt:
		if x.AlterTableStmt.GetObjtype() == pgproto.ObjectType_OBJECT_TABLE {
			return StatementAlterTable, x.AlterTableStmt.GetRelation().GetRelname()
		}
		return StatementUnknown, ""
	case *pgproto.Node_DropStmt:
		switch x.DropStmt.GetRemoveType() {
		case pgproto.ObjectType_OBJECT_TABLE:
			return StatementDropTable, firstDropObjectName(x.DropStmt)
		case pgproto.ObjectType_OBJECT_INDEX:
			// DROP INDEX names only the index; unlike MySQL there is no
			// ON <table> clause, so no table name is available.
			return StatementDropIndex, ""
		default:
			return StatementUnknown, ""
		}
	case *pgproto.Node_RenameStmt:
		switch x.RenameStmt.GetRenameType() {
		case pgproto.ObjectType_OBJECT_TABLE:
			return StatementRenameTable, x.RenameStmt.GetRelation().GetRelname()
		case pgproto.ObjectType_OBJECT_COLUMN, pgproto.ObjectType_OBJECT_TABCONSTRAINT:
			return StatementAlterTable, x.RenameStmt.GetRelation().GetRelname()
		case pgproto.ObjectType_OBJECT_INDEX:
			// Renaming an index alters its table's index set. Like DROP
			// INDEX, ALTER INDEX ... RENAME TO names only the index, so no
			// table name is available.
			return StatementAlterTable, ""
		default:
			return StatementUnknown, ""
		}
	case *pgproto.Node_TruncateStmt:
		relations := x.TruncateStmt.GetRelations()
		if len(relations) == 0 {
			return StatementTruncateTable, ""
		}
		return StatementTruncateTable, relations[0].GetRangeVar().GetRelname()
	case *pgproto.Node_IndexStmt:
		return StatementCreateIndex, x.IndexStmt.GetRelation().GetRelname()
	case *pgproto.Node_ViewStmt:
		return StatementCreateView, x.ViewStmt.GetView().GetRelname()
	case *pgproto.Node_AlterEnumStmt:
		// ALTER TYPE ... ADD VALUE and RENAME VALUE name the type as a
		// qualified-name component list; the last component is its own name.
		return StatementAlterType, lastNameComponent(x.AlterEnumStmt.GetTypeName())
	case *pgproto.Node_CreateEnumStmt:
		return StatementCreateType, lastNameComponent(x.CreateEnumStmt.GetTypeName())
	case *pgproto.Node_InsertStmt:
		return StatementInsert, x.InsertStmt.GetRelation().GetRelname()
	case *pgproto.Node_UpdateStmt:
		return StatementUpdate, x.UpdateStmt.GetRelation().GetRelname()
	case *pgproto.Node_DeleteStmt:
		return StatementDelete, x.DeleteStmt.GetRelation().GetRelname()
	default:
		return StatementUnknown, ""
	}
}

// firstDropObjectName returns the bare name of the first object a DROP
// statement targets. Drop targets are qualified-name component lists rather
// than relation references, so the last component is the object's own name.
func firstDropObjectName(drop *pgproto.DropStmt) string {
	for _, object := range drop.GetObjects() {
		items := object.GetList().GetItems()
		if len(items) == 0 {
			continue
		}
		return items[len(items)-1].GetString_().GetSval()
	}
	return ""
}

// lastNameComponent returns the bare object name from a qualified-name
// component list such as a type name.
func lastNameComponent(items []*pgproto.Node) string {
	if len(items) == 0 {
		return ""
	}
	return items[len(items)-1].GetString_().GetSval()
}

// Canonicalize implements StatementParser. It round-trips the statement
// through the Postgres parser's deparser, which normalizes formatting the way
// the server itself would render the statement. It returns the input
// unchanged when parsing or deparsing fails or when the input contains more
// than one statement, so canonicalization never truncates its input.
func (postgresStatementParser) Canonicalize(ddl string) string {
	return canonicalizePostgres(ddl, func(*pgproto.Node) {})
}

// CanonicalizeUnqualified implements StatementParser. Before the deparse it
// reads the schema the statement's own relation is qualified with and clears
// that schema from every relation reference in the parse tree that carries it
// — the relation itself, an index's table, a foreign key's target, an
// inherited parent — and reduces the qualified names of DROP TABLE and DROP
// INDEX in that schema to the bare object name, so a statement rendered
// against one physical schema canonicalizes exactly like the same statement
// rendered against another. A reference into a different schema is not a
// rendering of the statement's own schema and keeps its qualifier, so two
// statements that point at genuinely different schemas stay distinct. A
// statement whose own relation is unqualified, or whose shape names no
// relation, is left as Canonicalize renders it. A type name in the
// statement's own schema — the type a CREATE TYPE or ALTER TYPE names, a
// column's type, a cast's target — is a rendering of that schema by the same
// mapping and is cleared the same way; a type in another schema, such as a
// built-in in pg_catalog, keeps its qualifier. Sequence names inside string
// literals are not names to the parser and keep whatever qualification they
// carry.
func (postgresStatementParser) CanonicalizeUnqualified(ddl string) string {
	return canonicalizePostgres(ddl, func(stmt *pgproto.Node) {
		own := ownSchema(stmt)
		if own == "" {
			return
		}
		unqualifyRelations(stmt.ProtoReflect(), own)
		unqualifyTypeNames(stmt.ProtoReflect(), own)
		unqualifyDropObjects(stmt.GetDropStmt(), own)
		unqualifyEnumType(stmt.GetAlterEnumStmt().GetTypeName(), func(names []*pgproto.Node) { stmt.GetAlterEnumStmt().TypeName = names }, own)
		unqualifyEnumType(stmt.GetCreateEnumStmt().GetTypeName(), func(names []*pgproto.Node) { stmt.GetCreateEnumStmt().TypeName = names }, own)
	})
}

// canonicalizePostgres parses exactly one statement, writes a cast negative
// constant back as the number it means (foldNegativeLiteralCasts), lets
// rewrite edit its parse tree, and deparses the result. It returns the input unchanged when
// parsing or deparsing fails or when the input holds more than one statement,
// so canonicalization never truncates its input.
func canonicalizePostgres(ddl string, rewrite func(stmt *pgproto.Node)) string {
	result, err := pgquery.Parse(ddl)
	if err != nil || len(result.GetStmts()) != 1 {
		return ddl
	}
	stmt := result.GetStmts()[0].GetStmt()
	foldNegativeLiteralCasts(stmt.ProtoReflect())
	rewrite(stmt)
	canonical, err := pgquery.Deparse(result)
	if err != nil {
		return ddl
	}
	return restoreDropColumnKeyword(stmt, canonical)
}

// ownSchema returns the schema qualifier on the relation a statement changes,
// read from the statement's own field rather than from a tree walk, whose
// visiting order the reflection API does not define. It is empty when that
// relation is unqualified or when the statement's shape is not one drift
// admits, and callers then leave the statement as written.
func ownSchema(stmt *pgproto.Node) string {
	switch n := stmt.GetNode().(type) {
	case *pgproto.Node_CreateStmt:
		return n.CreateStmt.GetRelation().GetSchemaname()
	case *pgproto.Node_AlterTableStmt:
		return n.AlterTableStmt.GetRelation().GetSchemaname()
	case *pgproto.Node_IndexStmt:
		return n.IndexStmt.GetRelation().GetSchemaname()
	case *pgproto.Node_RenameStmt:
		return n.RenameStmt.GetRelation().GetSchemaname()
	case *pgproto.Node_ViewStmt:
		return n.ViewStmt.GetView().GetSchemaname()
	case *pgproto.Node_TruncateStmt:
		if rels := n.TruncateStmt.GetRelations(); len(rels) > 0 {
			return rels[0].GetRangeVar().GetSchemaname()
		}
	case *pgproto.Node_DropStmt:
		if objects := n.DropStmt.GetObjects(); len(objects) > 0 {
			return qualifiedNameSchema(objects[0].GetList().GetItems())
		}
	case *pgproto.Node_AlterEnumStmt:
		return qualifiedNameSchema(n.AlterEnumStmt.GetTypeName())
	case *pgproto.Node_CreateEnumStmt:
		return qualifiedNameSchema(n.CreateEnumStmt.GetTypeName())
	}
	return ""
}

// qualifiedNameSchema returns the schema component of a qualified-name
// component list (`[catalog,] schema, name`), or "" when the name is bare.
func qualifiedNameSchema(items []*pgproto.Node) string {
	if len(items) < 2 {
		return ""
	}
	return items[len(items)-2].GetString_().GetSval()
}

// rangeVarDescriptor identifies relation-reference nodes in a parse tree by
// message type, so a walk finds them wherever the grammar nests one.
var rangeVarDescriptor = (&pgproto.RangeVar{}).ProtoReflect().Descriptor()

// unqualifyRelations clears the qualification on every relation reference
// reachable from m whose schema is own, walking nested messages and repeated
// fields. The catalog goes with the schema, so a three-part name reduces to
// the bare relation rather than to a different two-part one. References into
// other schemas are left as written.
func unqualifyRelations(m protoreflect.Message, own string) {
	if m.Descriptor().FullName() == rangeVarDescriptor.FullName() {
		fields := rangeVarDescriptor.Fields()
		schemaname := fields.ByName("schemaname")
		if m.Get(schemaname).String() == own {
			m.Clear(schemaname)
			m.Clear(fields.ByName("catalogname"))
		}
		return
	}
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		switch {
		case fd.IsList():
			if fd.Kind() == protoreflect.MessageKind {
				list := v.List()
				for i := 0; i < list.Len(); i++ {
					unqualifyRelations(list.Get(i).Message(), own)
				}
			}
		case fd.IsMap():
			// A map's values are not relation references; without this arm
			// a map field would be read as a message and panic mid-compare.
		case fd.Kind() == protoreflect.MessageKind:
			unqualifyRelations(v.Message(), own)
		}
		return true
	})
}

// unqualifyDropObjects reduces each dropped table or index in schema own to
// its bare name. Drop targets are qualified-name component lists rather than
// relation references, so the relation walk does not reach them. Drops of
// other object kinds are outside the DDL vocabulary drift admits and are left
// as written, as are objects in other schemas.
func unqualifyDropObjects(drop *pgproto.DropStmt, own string) {
	if drop == nil {
		return
	}
	switch drop.GetRemoveType() {
	case pgproto.ObjectType_OBJECT_TABLE, pgproto.ObjectType_OBJECT_INDEX:
	default:
		return
	}
	for _, object := range drop.GetObjects() {
		list := object.GetList()
		if items := list.GetItems(); qualifiedNameSchema(items) == own {
			list.Items = items[len(items)-1:]
		}
	}
}

// unqualifyEnumType reduces the type a CREATE TYPE or ALTER TYPE names to its
// bare name when it lives in schema own, storing the result through set. The
// type name is a qualified-name component list rather than a relation
// reference or a TypeName node, so neither walk reaches it.
func unqualifyEnumType(names []*pgproto.Node, set func([]*pgproto.Node), own string) {
	if qualifiedNameSchema(names) == own {
		set(names[len(names)-1:])
	}
}

// typeNameDescriptor identifies type-name nodes in a parse tree by message
// type, so a walk finds a column's type and a cast's target wherever the
// grammar nests one.
var typeNameDescriptor = (&pgproto.TypeName{}).ProtoReflect().Descriptor()

// unqualifyTypeNames reduces every type name reachable from m whose schema is
// own to its bare name, walking nested messages and repeated fields. Type
// names in other schemas are left as written.
func unqualifyTypeNames(m protoreflect.Message, own string) {
	if m.Descriptor().FullName() == typeNameDescriptor.FullName() {
		typeName, ok := m.Interface().(*pgproto.TypeName)
		if ok && qualifiedNameSchema(typeName.GetNames()) == own {
			typeName.Names = typeName.GetNames()[len(typeName.GetNames())-1:]
		}
	}
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		switch {
		case fd.IsList():
			if fd.Kind() == protoreflect.MessageKind {
				list := v.List()
				for i := 0; i < list.Len(); i++ {
					unqualifyTypeNames(list.Get(i).Message(), own)
				}
			}
		case fd.IsMap():
			// A map's values are not type names; without this arm a map
			// field would be read as a message and panic mid-compare.
		case fd.Kind() == protoreflect.MessageKind:
			unqualifyTypeNames(v.Message(), own)
		}
		return true
	})
}

// restoreDropColumnKeyword reinstates the optional COLUMN keyword the
// deparser elides from ALTER TABLE ... DROP COLUMN subcommands. The elided
// form is valid PostgreSQL, but the canonical statement is a review surface a
// human approves before a destructive apply, and "DROP legacy" next to an
// explicit "DROP CONSTRAINT" no longer says that a column is what is going;
// the explicit spelling is also the one pg_dump emits. The parse tree names
// exactly which columns are dropped, so only those clauses are rewritten and
// every other DROP subcommand (CONSTRAINT, DEFAULT, NOT NULL, IDENTITY,
// EXPRESSION) passes through untouched.
func restoreDropColumnKeyword(stmt *pgproto.Node, canonical string) string {
	for _, cmd := range stmt.GetAlterTableStmt().GetCmds() {
		alterCmd := cmd.GetAlterTableCmd()
		if alterCmd.GetSubtype() != pgproto.AlterTableType_AT_DropColumn {
			continue
		}
		// The deparser renders the column bare when it can and quoted when it
		// must; match either rendering, bounded so one column's clause can
		// never rewrite a longer name it prefixes.
		bare := regexp.QuoteMeta(alterCmd.GetName())
		quoted := regexp.QuoteMeta(`"` + strings.ReplaceAll(alterCmd.GetName(), `"`, `""`) + `"`)
		pattern := regexp.MustCompile(`\bDROP ((?:IF EXISTS )?(?:` + quoted + `|` + bare + `))($|[ ,])`)
		canonical = pattern.ReplaceAllString(canonical, "DROP COLUMN $1$2")
	}
	return canonical
}

// DeclaresRowSecurity reports whether sql sets a table's row security or
// declares, alters, drops, or comments on a policy in any of its statements.
func (postgresStatementParser) DeclaresRowSecurity(sql string) (bool, error) {
	if _, err := pgstatement.ParseRowSecurityChange(sql); err == nil {
		return true, nil
	}
	return pgstatement.HasRowSecurityDeclaration(sql)
}

// CanonicalRowSecurity delegates PostgreSQL operation grammar to pg-sprite.
// Ordinary statement classification stays separate from atomic RLS operations.
// Keep the physical target in the key; SQL alone cannot prove namespace mapping.
func (postgresStatementParser) CanonicalRowSecurity(sql string) (string, error) {
	change, err := pgstatement.ParseRowSecurityChange(sql)
	if err != nil {
		return "", err
	}
	return change.CanonicalSQL(), nil
}
