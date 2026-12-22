package ddl

import (
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"unicode"

	pgstatement "github.com/block/pg-sprite/pkg/statement"

	"github.com/block/schemabot/pkg/schema"
)

// FormatDDL formats a DDL statement for better readability.
// It first canonicalizes using Spirit's parser, then formats:
//   - ALTER statements: each clause on its own line
//   - CREATE TABLE statements: each column/index on its own line
//   - ENUM and SET value lists, and LIST partition value lists (FOR VALUES
//     IN on PostgreSQL), too long for a line of their own: wrapped onto
//     indented lines
//   - partition definition lists: each definition on its own indented line
//   - Data types, functions, and charset/collate values are lowercased
//     while SQL keywords remain uppercase (PlanetScale style).
func FormatDDL(ddl string) string {
	return FormatDDLForDialect(schema.DialectMySQL, ddl)
}

// FormatSchemaFileForDialect formats one declarative table file for source
// control. Unlike FormatDDLForDialect, which is a best-effort display helper,
// this function is strict: the file must match the dialect's supported
// declarative shape, and a single-line file must render across multiple lines
// with every statement canonicalizing to the same SQL as its input. PostgreSQL
// files may include the supported row-security declaration after their table
// and indexes. Existing multiline SQL is kept verbatim apart from its final
// newline. Single-line SQL with comments is refused when reformatting cannot
// preserve them, including MySQL executable comments. MySQL canonical forms
// containing comments are also refused: they can flag discarded option values.
// The returned file ends with one newline.
func FormatSchemaFileForDialect(dialect schema.Dialect, content string) (string, error) {
	parser, err := ParserForDialect(dialect)
	if err != nil {
		return "", err
	}
	statements, err := schemaFileStatements(dialect, parser, content)
	if err != nil {
		return "", fmt.Errorf("parse declarative schema file: %w", err)
	}
	trimmed := strings.TrimSpace(content)
	if strings.Contains(trimmed, "\n") {
		return strings.TrimRight(content, "\r\n") + "\n", nil
	}
	if dialect == schema.DialectPostgres {
		if err := pgstatement.CheckNoComments(content); err != nil {
			return "", fmt.Errorf("format PostgreSQL declarative schema file: %w", err)
		}
	}
	if dialect == schema.DialectMySQL && containsMySQLComment(content, true) {
		return "", fmt.Errorf("cannot preserve MySQL comments while formatting. Format the schema file across multiple lines manually")
	}

	formatted := make([]string, 0, len(statements))
	for i, stmt := range statements {
		// Canonical equality cannot prove preservation when Restore emits a
		// comment in place of an option's original value. Do not write that
		// canonical form, even if reparsing it would compare equal.
		if dialect == schema.DialectMySQL && containsMySQLComment(parser.Canonicalize(stmt), false) {
			return "", fmt.Errorf("cannot prove statement %d preserved its SQL: canonical SQL contains comments. Format the schema file across multiple lines manually", i+1)
		}
		mode := layoutSchemaFileStatement
		if i == 0 {
			mode = layoutSchemaFileTable
		}
		rendered, equivalent := formatDDLForDialect(dialect, parser, stmt, mode)
		if !equivalent {
			return "", fmt.Errorf("formatter could not prove statement %d preserved its SQL", i+1)
		}
		formatted = append(formatted, rendered)
	}

	// Admission guarantees a CREATE TABLE first. Separators between later
	// statements must not stand in for line breaks inside the table itself.
	if !strings.Contains(formatted[0], "\n") {
		return "", fmt.Errorf("formatter produced a single-line CREATE TABLE")
	}
	result := strings.Join(formatted, "\n\n") + "\n"
	after, err := schemaFileStatements(dialect, parser, result)
	if err != nil {
		return "", fmt.Errorf("validate formatted declarative schema file: %w", err)
	}
	if len(after) != len(statements) {
		return "", fmt.Errorf("formatter changed statement count from %d to %d", len(statements), len(after))
	}
	for i := range statements {
		if parser.Canonicalize(statements[i]) != parser.Canonicalize(after[i]) {
			return "", fmt.Errorf("formatter could not prove statement %d preserved its SQL", i+1)
		}
	}
	return result, nil
}

// containsMySQLComment checks for comment openers outside quoted content. It
// is only a content-loss guard; the dialect parser still validates the SQL.
// Source literals allow backslash escapes, while Restore uses doubled quotes
// and literal backslashes. Backtick identifiers only use doubled backticks.
func containsMySQLComment(sql string, backslashEscapes bool) bool {
	var quote byte
	for i := 0; i < len(sql); i++ {
		c := sql[i]
		if quote != 0 {
			if backslashEscapes && quote != '`' && c == '\\' {
				i++
				continue
			}
			if c == quote {
				if i+1 < len(sql) && sql[i+1] == quote {
					i++
				} else {
					quote = 0
				}
			}
			continue
		}
		if isQuote(c) {
			quote = c
			continue
		}
		if c == '#' || strings.HasPrefix(sql[i:], "/*") {
			return true
		}
		// Unlike PostgreSQL, MySQL requires whitespace/control after --.
		if strings.HasPrefix(sql[i:], "--") && (i+2 == len(sql) || sql[i+2] <= ' ' || unicode.IsSpace(rune(sql[i+2]))) {
			return true
		}
	}
	return false
}

// schemaFileStatements validates a declarative file under the grammar that
// consumes it and returns its statements in execution order. PostgreSQL row
// security is a broader desired-file shape than the greenfield create sets
// used by apply, so it must use pg-sprite's dedicated admission boundary.
func schemaFileStatements(dialect schema.Dialect, parser StatementParser, content string) ([]string, error) {
	if dialect == schema.DialectPostgres {
		return postgresSchemaFileStatements(content)
	}
	createSet, err := ParseCreateSet(parser, content)
	if err != nil {
		return nil, err
	}
	if createSet.Type != StatementCreateTable {
		return nil, fmt.Errorf("declarative schema file must start with CREATE TABLE, got %s", createSet.Type)
	}
	return createSet.Statements, nil
}

func postgresSchemaFileStatements(content string) ([]string, error) {
	file, err := pgstatement.ParseDesiredFile(content)
	if err != nil {
		return nil, err
	}

	// Both desired-schema parsers require a table and return it first, even
	// when an index precedes the table in the source file.
	statements := file.Statements()
	result := make([]string, len(statements))
	for i, stmt := range statements {
		result[i] = stmt.SQL()
	}
	return result, nil
}

// PostgresDesiredFileTable returns the unqualified table a PostgreSQL desired
// schema file declares, as the engine admits the file: the table together
// with its indexes, row security and comments. A file that declares an enum
// type declares no table and returns "". A file the engine would refuse is an
// error.
func PostgresDesiredFileTable(content string) (string, error) {
	file, err := pgstatement.ParseDesiredFile(content)
	if err != nil {
		return "", fmt.Errorf("parse desired schema file: %w", err)
	}
	return file.Table(), nil
}

// layoutMode says which surface a statement is laid out for.
type layoutMode int

const (
	// layoutDisplay lays a statement out for a PR comment or the CLI. Every
	// statement of a kind takes the same shape, whatever its length: an ALTER
	// TABLE puts each clause beneath its table name, a CREATE TABLE puts each
	// column on a line of its own, and a CREATE INDEX puts its table beneath
	// the index name.
	layoutDisplay layoutMode = iota
	// layoutSchemaFileTable lays out the CREATE TABLE of a checked-in schema
	// file, across multiple lines even when it has one column.
	layoutSchemaFileTable
	// layoutSchemaFileStatement lays out a schema file's later statements, such
	// as its indexes, in the compact form the file has always used.
	layoutSchemaFileStatement
)

// layoutDDL lays out a statement's canonical text for mode. The layout is
// plain string splitting on the canonical text, so it applies to any
// dialect's canonical form. Statements of other kinds stay unchanged.
func layoutDDL(dialect schema.Dialect, ddl string, mode layoutMode) string {
	upperDDL := strings.ToUpper(ddl)

	switch {
	case strings.HasPrefix(upperDDL, "CREATE TABLE"):
		return formatCreateTableWithOptions(dialect, ddl, mode)
	case strings.HasPrefix(upperDDL, "ALTER TABLE"):
		return formatAlterTable(ddl, mode == layoutDisplay)
	case mode == layoutDisplay && createIndexPattern.MatchString(ddl):
		return formatCreateIndex(ddl)
	default:
		return ddl
	}
}

// formatAlterTable puts the table header of an ALTER TABLE on its first line
// and each clause on an indented line of its own. A trailing partitioning
// clause, which follows the other clauses with no comma between them, gets a
// line of its own after them. Unless everyClause is set, a statement with one
// clause, or with only a partitioning clause, stays on one line.
func formatAlterTable(ddl string, everyClause bool) string {
	body, partitioning := splitAlterPartitioning(ddl)
	clauses := splitAlterClauses(body)
	if !everyClause && partitioning == "" && len(clauses) <= 1 {
		return ddl
	}
	// Extract table header (ALTER TABLE `name`) from first clause
	tableEnd := findTableNameEnd(clauses[0])
	if tableEnd >= len(clauses[0]) {
		return formatPartitioningOnlyAlter(ddl, body, partitioning, everyClause)
	}
	tableHeader := strings.TrimSpace(clauses[0][:tableEnd-1]) // -1 to remove trailing space
	firstClause := strings.TrimSpace(clauses[0][tableEnd:])

	// Format with header on first line, each clause on its own indented line
	var sb strings.Builder
	sb.WriteString(tableHeader)
	sb.WriteString("\n    ")
	sb.WriteString(firstClause)
	for i := 1; i < len(clauses); i++ {
		sb.WriteString(",\n    ")
		sb.WriteString(clauses[i])
	}
	if partitioning != "" {
		sb.WriteString("\n    ")
		sb.WriteString(partitioning)
	}
	return sb.String()
}

// formatPartitioningOnlyAlter lays out an ALTER TABLE whose only clause is a
// partitioning clause, such as REMOVE PARTITIONING, with the clause on an
// indented line beneath the table header like any other clause.
func formatPartitioningOnlyAlter(ddl, header, partitioning string, everyClause bool) string {
	if partitioning == "" || !everyClause {
		return ddl
	}
	return strings.TrimSpace(header) + "\n    " + partitioning
}

// splitAlterPartitioning separates an ALTER TABLE's trailing partitioning
// clause, PARTITION BY or REMOVE PARTITIONING, from the clauses before it.
// MySQL's grammar puts that clause after every other one, separated by a
// space rather than a comma. Parentheses and quoted regions are opaque, so a
// window function's PARTITION BY or a COMMENT mentioning one is never taken
// for the clause; an unterminated quote leaves the statement whole.
func splitAlterPartitioning(ddl string) (body, partitioning string) {
	depth := 0
	for i := findTableNameEnd(ddl); i < len(ddl); i++ {
		c := ddl[i]
		if isQuote(c) {
			end, ok := quotedEnd(ddl, i)
			if !ok {
				return ddl, ""
			}
			i = end - 1
			continue
		}
		switch c {
		case '(':
			depth++
		case ')':
			depth--
		}
		if depth != 0 || ddl[i-1] != ' ' || !startsPartitioningClause(ddl[i:]) {
			continue
		}
		body = strings.TrimRight(ddl[:i], " ")
		if strings.HasSuffix(body, ",") {
			return ddl, ""
		}
		return body, ddl[i:]
	}
	return ddl, ""
}

// startsPartitioningClause reports whether s opens a PARTITION BY or REMOVE
// PARTITIONING clause.
func startsPartitioningClause(s string) bool {
	return startsWithKeyword(s, "PARTITION BY") || startsWithKeyword(s, "REMOVE PARTITIONING")
}

// startsWithKeyword reports whether s opens with keyword, case-insensitively,
// followed by the end of the statement or a character that cannot continue
// the keyword.
func startsWithKeyword(s, keyword string) bool {
	if len(s) < len(keyword) || !strings.EqualFold(s[:len(keyword)], keyword) {
		return false
	}
	return len(s) == len(keyword) || !isIdentifierByte(s[len(keyword)])
}

// FormatDDLForDialect formats a DDL statement for display under the dialect's
// own grammar. The MySQL family gets FormatDDL's full treatment; any other
// dialect renders its own parser's canonical form with the same line-break
// layout — so a statement is never canonicalized, or judged unparseable,
// under another family's grammar — but skips the MySQL-specific lowercasing
// pass. Like FormatDDL, this is a best-effort display formatter: a statement
// the dialect's parser rejects — or any statement of a dialect with no
// registered parser (logged, since it means a database type reached the
// display layer without a parser) — renders unformatted, with only
// surrounding whitespace trimmed and a trailing semicolon enforced. Value
// lists too long for a line of their own wrap onto indented lines, and a
// MySQL partition definition list puts each definition on a line of its own;
// each wrapping is kept only when the dialect's parser reads the wrapped
// statement as the same SQL. Display transformations preserve quoted names and values,
// and unknown dialects emit
// only a debug diagnostic so interactive prompts remain readable.
func FormatDDLForDialect(dialect schema.Dialect, stmt string) string {
	raw := strings.TrimRight(strings.TrimSpace(stmt), ";") + ";"
	parser, err := ParserForDialect(dialect)
	if err != nil {
		slog.Debug("DDL display formatting has no parser for this dialect; preserving original SQL", "dialect", dialect, "error", err)
		return raw
	}
	formatted, equivalent := formatDDLForDialect(dialect, parser, raw, layoutDisplay)
	if !equivalent {
		slog.Debug("DDL display normalization changed the statement; preserving original SQL", "dialect", dialect)
		return raw
	}
	if dialect == schema.DialectMySQL {
		formatted = keepEquivalentWrap(dialect, parser, formatted, wrapPartitionDefinitions(formatted), "partition-definition")
	}
	return keepEquivalentWrap(dialect, parser, formatted, wrapLongValueLists(formatted, valueListPatternFor(dialect)), "value-list")
}

// keepEquivalentWrap returns wrapped when the dialect's parser reads it as the
// same statement as formatted, and formatted otherwise. kind names the
// wrapping in the diagnostic logged when it is discarded.
//
// The comparison fails closed on a statement the parser cannot read only
// because StatementParser.Canonicalize returns its input unchanged on a parse
// failure: wrapped and formatted then canonicalize to two different strings,
// and the wrap is discarded. A Canonicalize that returned a fixed value on
// failure would make the two sides equal and keep an unverified wrap.
func keepEquivalentWrap(dialect schema.Dialect, parser StatementParser, formatted, wrapped, kind string) string {
	if wrapped == formatted {
		return formatted
	}
	if parser.Canonicalize(wrapped) != parser.Canonicalize(formatted) {
		slog.Debug("DDL display wrapping changed the statement; preserving unwrapped SQL", "dialect", dialect, "wrapping", kind)
		return formatted
	}
	return wrapped
}

// wrapPartitionDefinitions puts each definition of a MySQL partition
// definition list on an indented line of its own, with the closing
// parenthesis back at the line's own indentation:
//
//	PARTITION BY RANGE COLUMNS (`created_on`) (
//	    PARTITION `p2024` VALUES LESS THAN ('2025-01-01'),
//	    PARTITION `future` VALUES LESS THAN (MAXVALUE)
//	)
//
// That covers the list after PARTITION BY and the new partitions of ADD
// PARTITION and REORGANIZE PARTITION ... INTO. A list of one definition stays
// inline unless its line is too long to read. A partition's own subpartition
// list stays on its definition's line.
//
// The scan works on the canonical text rather than the parser's partition
// definitions because canonical ALTER TABLE text comes from Spirit's
// normalized clause string, which does not expose them. It only inserts
// whitespace at commas between definitions, and FormatDDLForDialect keeps
// the result only when the parser reads it as the same statement.
//
// Each line is scanned on its own, so a list is wrapped only when it opens
// and closes on one line, as it does in canonical text. A list an earlier
// step had already broken across lines is left as it is: its opening line
// has no matching parenthesis. A quoted literal that spans lines can still be
// misread, which the equivalence check catches.
func wrapPartitionDefinitions(ddl string) string {
	lines := strings.Split(ddl, "\n")
	for i, line := range lines {
		lines[i] = wrapLinePartitionDefinitions(line)
	}
	return strings.Join(lines, "\n")
}

// wrapLinePartitionDefinitions wraps the partition definition lists on one
// line of a statement. MySQL reserves PARTITION, so outside a quoted region
// a parenthesis followed by it can only open a definition list.
func wrapLinePartitionDefinitions(line string) string {
	indent := line[:len(line)-len(strings.TrimLeft(line, " "))]
	innerIndent := indent + "    "

	var sb strings.Builder
	start := 0
	for i := 0; i < len(line); i++ {
		if isQuote(line[i]) {
			end, ok := quotedEnd(line, i)
			if !ok {
				return line
			}
			i = end - 1
			continue
		}
		if line[i] != '(' || !startsWithKeyword(line[i+1:], "PARTITION") {
			continue
		}
		closeParen := findMatchingParen(line, i)
		if closeParen == -1 {
			return line
		}
		definitions := splitByComma(line[i+1 : closeParen])
		if len(definitions) == 1 && len(line) <= valueListWrapWidth {
			i = closeParen
			continue
		}
		sb.WriteString(line[start : i+1])
		sb.WriteString("\n")
		for j, definition := range definitions {
			sb.WriteString(innerIndent)
			sb.WriteString(strings.TrimSpace(definition))
			if j < len(definitions)-1 {
				sb.WriteString(",")
			}
			sb.WriteString("\n")
		}
		sb.WriteString(indent)
		start = closeParen
		i = closeParen
	}
	sb.WriteString(line[start:])
	return sb.String()
}

// valueListWrapWidth is the line width a displayed statement's value lists
// are wrapped to. Beyond keeping the DDL readable without scrolling, short
// lines keep GitHub's syntax highlighting on: it renders a very long line as
// plain text.
const valueListWrapWidth = 100

// mysqlValueListPattern matches the opening of a MySQL ENUM or SET column
// type's value list, or of a LIST partition's VALUES IN list. A MySQL
// statement only opens a parenthesis directly after SET in that type;
// CHARACTER SET and SET DEFAULT never take one. A LIST COLUMNS partition's
// values are tuples, which pack whole.
var mysqlValueListPattern = regexp.MustCompile(`(?i)^(enum|set|values\s+in)\s*\(`)

// postgresValueListPattern matches the opening of an ENUM value list, or of a
// list partition's FOR VALUES IN bound. Outside the MySQL family SET is not a
// type, and SET ( opens a parameter list such as a table's storage
// parameters, so it never wraps.
var postgresValueListPattern = regexp.MustCompile(`(?i)^(enum|values\s+in)\s*\(`)

// valueListPatternFor returns the matcher for the dialect's value lists.
func valueListPatternFor(dialect schema.Dialect) *regexp.Regexp {
	if dialect == schema.DialectMySQL {
		return mysqlValueListPattern
	}
	return postgresValueListPattern
}

// wrapLongValueLists breaks each value list matched by listPattern that
// cannot fit on a line of its own across indented lines packed to
// valueListWrapWidth, with the closing parenthesis back at the line's own
// indentation:
//
//	MODIFY COLUMN `status` enum(
//	    'PENDING', 'ACTIVE', ...
//	) NOT NULL
//
// Lists short enough to fit stay inline. Quoted regions on a line are never
// searched or split, but each line is scanned on its own, so a literal that
// spans lines, or a quoting form the scanner does not know such as a
// PostgreSQL dollar-quoted body, can be misread as SQL. FormatDDLForDialect
// keeps the result only when the parser reads it as the same statement.
func wrapLongValueLists(ddl string, listPattern *regexp.Regexp) string {
	lines := strings.Split(ddl, "\n")
	for i, line := range lines {
		lines[i] = wrapLineValueLists(line, listPattern)
	}
	return strings.Join(lines, "\n")
}

// wrapLineValueLists wraps the long value lists on one line of a statement.
func wrapLineValueLists(line string, listPattern *regexp.Regexp) string {
	if len(line) <= valueListWrapWidth {
		return line
	}
	indent := line[:len(line)-len(strings.TrimLeft(line, " "))]
	innerIndent := indent + "    "

	var sb strings.Builder
	start := 0
	for i := 0; i < len(line); i++ {
		if isQuote(line[i]) {
			end, ok := quotedEnd(line, i)
			if !ok {
				return line
			}
			i = end - 1
			continue
		}
		if i > 0 && isIdentifierByte(line[i-1]) {
			continue
		}
		loc := listPattern.FindStringIndex(line[i:])
		if loc == nil {
			continue
		}
		openParen := i + loc[1] - 1
		closeParen := findMatchingParen(line, openParen)
		if closeParen == -1 {
			return line
		}
		body := line[openParen+1 : closeParen]
		if len(innerIndent)+len(body) <= valueListWrapWidth {
			i = closeParen
			continue
		}
		sb.WriteString(line[start : openParen+1])
		sb.WriteString("\n")
		for _, packed := range packValues(splitByComma(body), valueListWrapWidth-len(innerIndent)) {
			sb.WriteString(innerIndent)
			sb.WriteString(packed)
			sb.WriteString("\n")
		}
		sb.WriteString(indent)
		start = closeParen
		i = closeParen
	}
	sb.WriteString(line[start:])
	return sb.String()
}

// packValues joins values with ", " into lines no wider than width, ending
// every line but the last with the comma that separates it from the next. A
// value wider than width gets a line of its own.
func packValues(values []string, width int) []string {
	var lines []string
	current := ""
	for _, value := range values {
		value = strings.TrimSpace(value)
		switch {
		case current == "":
			current = value
		case len(current)+len(", ")+len(value)+len(",") > width:
			lines = append(lines, current+",")
			current = value
		default:
			current += ", " + value
		}
	}
	return append(lines, current)
}

// isIdentifierByte reports whether c can continue an unquoted identifier, so
// a type keyword is only matched where it starts a word.
func isIdentifierByte(c byte) bool {
	return c == '_' || c == '$' || unicode.IsLetter(rune(c)) || unicode.IsDigit(rune(c))
}

// formatDDLForDialect lays one statement out for mode and reports whether the
// parser can prove that the result is equivalent to the input.
func formatDDLForDialect(dialect schema.Dialect, parser StatementParser, stmt string, mode layoutMode) (string, bool) {
	raw := strings.TrimRight(strings.TrimSpace(stmt), ";") + ";"
	canonical := parser.Canonicalize(raw)
	formatted := layoutDDL(dialect, canonical, mode)
	if dialect == schema.DialectMySQL {
		formatted = spaceColumnLists(lowercaseTypes(formatted))
	}
	formatted = strings.TrimRight(formatted, "; ") + ";"
	return formatted, canonical == parser.Canonicalize(formatted)
}

// dataTypePattern matches SQL data types that should be lowercased.
// Ordered longest-first to avoid partial matches (e.g., MEDIUMINT before INT).
// Uses negative lookbehind to avoid matching SET in "CHARACTER SET".
var dataTypePattern = regexp.MustCompile(`\b(` +
	`BIGINT|MEDIUMINT|SMALLINT|TINYINT|INT|INTEGER|` +
	`VARBINARY|VARCHAR|BINARY|CHAR|` +
	`TINYTEXT|MEDIUMTEXT|LONGTEXT|TEXT|` +
	`TINYBLOB|MEDIUMBLOB|LONGBLOB|BLOB|` +
	`TIMESTAMP|DATETIME|DATE|TIME|YEAR|` +
	`DECIMAL|NUMERIC|FLOAT|DOUBLE|` +
	`BOOLEAN|BOOL|BIT|JSON|ENUM|` +
	`UNSIGNED|SIGNED` +
	`)\b`)

// funcPattern matches SQL function names that should be lowercased.
var funcPattern = regexp.MustCompile(`\b(CURRENT_TIMESTAMP|CURRENT_DATE|CURRENT_TIME|NOW|UUID)\b`)

// charsetCollatePattern matches charset/collate values after their keywords.
// Matches: CHARACTER SET = UTF8MB4, CHARSET utf8mb4, COLLATE UTF8MB4_0900_AI_CI
var charsetCollatePattern = regexp.MustCompile(
	`((?:CHARACTER SET|CHARSET|COLLATE)\s*=?\s*)([A-Z][A-Z0-9_]+)`)

// charsetIntroducerPattern matches a _CHARSET introducer left at the end of
// the text before a string literal, as in _UTF8MB4'pending'. The introducer
// is stripped since the column charset makes it redundant.
var charsetIntroducerPattern = regexp.MustCompile(`_(UTF8MB4|UTF8|LATIN1|ASCII|BINARY)$`)

// lowercaseTypes post-processes canonicalized DDL to lowercase data types,
// function names, and charset/collate values while keeping SQL keywords
// uppercase. Only text outside quoted regions is rewritten: a type word inside
// a COMMENT or DEFAULT literal, or a quoted identifier that happens to be a
// type name, is content and stays as written. An unterminated quote leaves
// the rest of the statement untouched.
func lowercaseTypes(ddl string) string {
	var sb strings.Builder
	start := 0
	for i := 0; i < len(ddl); i++ {
		if !isQuote(ddl[i]) {
			continue
		}
		end, ok := quotedEnd(ddl, i)
		if !ok {
			sb.WriteString(lowercaseUnquotedTypes(ddl[start:i]))
			sb.WriteString(ddl[i:])
			return sb.String()
		}
		unquoted := ddl[start:i]
		if ddl[i] == '\'' {
			unquoted = charsetIntroducerPattern.ReplaceAllString(unquoted, "")
		}
		sb.WriteString(lowercaseUnquotedTypes(unquoted))
		sb.WriteString(ddl[i:end])
		start = end
		i = end - 1
	}
	sb.WriteString(lowercaseUnquotedTypes(ddl[start:]))
	return sb.String()
}

// lowercaseUnquotedTypes applies the lowercasing passes to a run of DDL that
// contains no quoted region.
func lowercaseUnquotedTypes(ddl string) string {
	// Lowercase charset/collate values first (before data types, to avoid
	// matching SET in "CHARACTER SET" as the SET data type)
	ddl = charsetCollatePattern.ReplaceAllStringFunc(ddl, func(match string) string {
		loc := charsetCollatePattern.FindStringSubmatchIndex(match)
		if loc == nil {
			return match
		}
		prefix := match[loc[2]:loc[3]]
		value := match[loc[4]:loc[5]]
		return prefix + strings.ToLower(value)
	})

	// Lowercase data types
	ddl = dataTypePattern.ReplaceAllStringFunc(ddl, strings.ToLower)

	// Lowercase function names
	ddl = funcPattern.ReplaceAllStringFunc(ddl, strings.ToLower)

	return ddl
}

func formatCreateTableWithOptions(dialect schema.Dialect, ddl string, mode layoutMode) string {
	multiline := mode == layoutSchemaFileTable
	// Find the opening parenthesis
	openParen := findOpeningParen(ddl)
	if openParen == -1 {
		return ddl
	}

	// Find the matching closing parenthesis (for the column definitions)
	closeParen := findMatchingParen(ddl, openParen)
	if closeParen == -1 {
		return ddl
	}

	// A PostgreSQL partition with no column list opens its first parenthesis
	// in its partition bound, which is not a column list. Display leaves the
	// bound to value-list wrapping; source files keep their established
	// one-value-per-line form.
	if !multiline && opensPartitionBound(ddl[:openParen]) {
		return ddl
	}

	header := ddl[:openParen+1]                                    // "CREATE TABLE `name` ("
	body := ddl[openParen+1 : closeParen]                          // column definitions
	footer := createTableFooter(dialect, mode, ddl[closeParen+1:]) // " ENGINE=..."

	// Split the body by commas (respecting parentheses for things like VARCHAR(255))
	parts := splitByComma(body)

	if len(parts) <= 1 && mode == layoutSchemaFileStatement {
		// Single column — no line-break formatting for columns,
		// but still format table options if present
		if footer != "" {
			return header + strings.TrimSpace(body) + ")" + footer
		}
		return ddl
	}

	// Format with each part on its own line (4 spaces, PlanetScale style)
	var sb strings.Builder
	sb.WriteString(header)
	sb.WriteString("\n")
	for i, part := range parts {
		if strings.TrimSpace(part) == "" {
			continue
		}
		sb.WriteString("    ")
		sb.WriteString(strings.TrimSpace(part))
		if i < len(parts)-1 {
			sb.WriteString(",")
		}
		sb.WriteString("\n")
	}
	sb.WriteString(")")
	sb.WriteString(footer)
	return sb.String()
}

// createTableFooter renders what follows a CREATE TABLE's column list. A MySQL
// table writes its options the way SHOW CREATE TABLE writes them. Another
// dialect keeps its parser's canonical options, so formatting never restyles
// them: a schema file keeps the canonical text as it is, and display only
// moves a PARTITION BY clause onto a line of its own.
func createTableFooter(dialect schema.Dialect, mode layoutMode, canonical string) string {
	options, partition := splitPartitionClause(strings.TrimSpace(canonical))
	switch {
	case dialect == schema.DialectMySQL:
		return formatFooter(writtenTableOptions(options), partition)
	case mode == layoutSchemaFileTable:
		return canonical
	default:
		return formatFooter(options, partition)
	}
}

// opensPartitionBound reports whether the CREATE TABLE text before its first
// parenthesis ends in a PostgreSQL partition bound, FOR VALUES IN, FROM or
// WITH, as in PARTITION OF orders FOR VALUES IN (, so that parenthesis is the
// bound's and not the start of a column list. Quoted regions are skipped, so
// a table named "audit for values log" is not taken for a bound; an
// unterminated quote reports false.
func opensPartitionBound(beforeParen string) bool {
	var unquoted strings.Builder
	for i := 0; i < len(beforeParen); i++ {
		if isQuote(beforeParen[i]) {
			end, ok := quotedEnd(beforeParen, i)
			if !ok {
				return false
			}
			unquoted.WriteString(" quoted ")
			i = end - 1
			continue
		}
		unquoted.WriteByte(beforeParen[i])
	}
	words := strings.Fields(strings.ToUpper(unquoted.String()))
	if len(words) < 3 || words[len(words)-3] != "FOR" || words[len(words)-2] != "VALUES" {
		return false
	}
	switch words[len(words)-1] {
	case "IN", "FROM", "WITH":
		return true
	default:
		return false
	}
}

// splitPartitionClause separates the trailing PARTITION BY clause, if any,
// from a CREATE TABLE options footer. Quoted regions are skipped so a COMMENT
// mentioning PARTITION BY is not mistaken for the clause; an unterminated
// quote leaves the footer whole.
func splitPartitionClause(options string) (opts, partition string) {
	const clause = "PARTITION BY"
	for i := 0; i+len(clause) <= len(options); i++ {
		if isQuote(options[i]) {
			end, ok := quotedEnd(options, i)
			if !ok {
				return options, ""
			}
			i = end - 1
			continue
		}
		if strings.EqualFold(options[i:i+len(clause)], clause) {
			return strings.TrimSpace(options[:i]), strings.TrimSpace(options[i:])
		}
	}
	return options, ""
}

// formatFooter renders what follows the column list's closing parenthesis:
// the table options on the same line, then the PARTITION BY clause on a line
// of its own.
func formatFooter(options, partition string) string {
	var sb strings.Builder
	if options != "" {
		sb.WriteString(" ")
		sb.WriteString(options)
	}
	if partition != "" {
		if options != "" {
			sb.WriteString("\n  ")
		} else {
			sb.WriteString(" ")
		}
		sb.WriteString(partition)
	}
	return sb.String()
}

// writtenTableOptions rewrites a canonical CREATE TABLE's table options the
// way MySQL's SHOW CREATE TABLE and hand-written schema files spell them:
// name=value, with CHARSET for CHARACTER SET and no DEFAULT before COLLATE.
//
//	ENGINE = InnoDB DEFAULT CHARACTER SET = UTF8MB4 DEFAULT COLLATE = UTF8MB4_0900_AI_CI
//	ENGINE=InnoDB DEFAULT CHARSET=UTF8MB4 COLLATE=UTF8MB4_0900_AI_CI
//
// Every option keeps its value, including ones this function does not know
// by name. Quoted values are never changed, and the MySQL lowercasing pass
// lowercases the charset and collation values afterwards.
func writtenTableOptions(options string) string {
	var sb strings.Builder
	start := 0
	for i := 0; i < len(options); i++ {
		if !isQuote(options[i]) {
			continue
		}
		end, _ := quotedEnd(options, i)
		sb.WriteString(tableOptionWords.Replace(options[start:i]))
		sb.WriteString(options[i:end])
		start = end
		i = end - 1
	}
	sb.WriteString(tableOptionWords.Replace(options[start:]))
	return sb.String()
}

// tableOptionWords maps the canonical spelling of table option words outside
// quoted values to the written one.
var tableOptionWords = strings.NewReplacer(
	"DEFAULT CHARACTER SET = ", "DEFAULT CHARSET=",
	"CHARACTER SET = ", "CHARSET=",
	"DEFAULT COLLATE = ", "COLLATE=",
	" = ", "=",
)

// spaceColumnLists puts a space before the column list of a key, index or
// foreign key reference, where the canonical form runs the name into it, as
// MySQL's SHOW CREATE TABLE and hand-written schema files do:
//
//	PRIMARY KEY(`id`), INDEX `idx_email`(`email`), REFERENCES `users`(`id`)
//	PRIMARY KEY (`id`), INDEX `idx_email` (`email`), REFERENCES `users` (`id`)
//
// Only a list that directly follows one of these keywords, or a name that
// follows one, is spaced. A column type's, a function's or an index part's
// prefix length parenthesis follows something else and is left as it is, so
// `name`(10) inside a key stays whole. Quoted regions are never changed.
func spaceColumnLists(ddl string) string {
	return columnListPattern.ReplaceAllStringFunc(ddl, func(m string) string {
		if !strings.HasSuffix(m, "(") {
			return m // a quoted region
		}
		return m[:len(m)-1] + " ("
	})
}

// columnListPattern matches a quoted region, which spaceColumnLists leaves as
// it is, or a key, index or reference keyword, the name after it if any, and
// the column list's opening parenthesis.
var columnListPattern = regexp.MustCompile(
	`'(?:[^'\\]|\\.|'')*'|"(?:[^"\\]|\\.|"")*"|` + quotedName +
		`|(?i:\b(?:KEY|INDEX|UNIQUE|FULLTEXT|SPATIAL|REFERENCES))(?:\s+` + quotedName + `(?:\.` + quotedName + `)?)?\(`)

// quotedName matches a backtick-quoted identifier, with a doubled backtick
// inside it.
const quotedName = "`(?:[^`]|``)*`"

// isQuote reports whether c opens a quoted literal or identifier. The CREATE
// and ALTER layout scanners and the case pass step over quoted regions via
// quotedEnd. findTableNameEnd only finds the ALTER header's first backtick-space
// pair, which is unambiguous in canonical output.
func isQuote(c byte) bool {
	return c == '\'' || c == '"' || c == '`'
}

// quotedEnd returns the index just past the quoted region that opens at
// s[openPos]. The scanners only ever see a parser's canonical output, and
// both canonical grammars write an embedded quote as two consecutive quote
// characters — never as a backslash escape — so the doubled quote is the one
// escape honoured here. A backslash is ordinary content: neither canonical
// form ever puts a backslash directly before a closing quote. MySQL's writes
// a literal ending in a backslash as 'a\\' and PostgreSQL's as the escape
// string E'a\\', so both backslashes are content and the next quote closes
// the literal. A backslash aware scanner would gain nothing on canonical
// output and would misread PostgreSQL's non-canonical source form 'a\' as
// unterminated. ok is false when the quote is never closed, in which case the
// caller cannot lay the statement out safely and should leave it as is.
func quotedEnd(s string, openPos int) (end int, ok bool) {
	q := s[openPos]
	for i := openPos + 1; i < len(s); i++ {
		if s[i] != q {
			continue
		}
		if i+1 < len(s) && s[i+1] == q {
			i++
			continue
		}
		return i + 1, true
	}
	return len(s), false
}

// findOpeningParen returns the index of the first parenthesis outside any
// quoted region, or -1 when there is none.
func findOpeningParen(s string) int {
	for i := 0; i < len(s); i++ {
		if isQuote(s[i]) {
			end, ok := quotedEnd(s, i)
			if !ok {
				return -1
			}
			i = end - 1
			continue
		}
		if s[i] == '(' {
			return i
		}
	}
	return -1
}

// findMatchingParen finds the index of the closing parenthesis that matches
// the opening parenthesis at the given position, ignoring parentheses inside
// quoted regions.
func findMatchingParen(s string, openPos int) int {
	depth := 0
	for i := openPos; i < len(s); i++ {
		if isQuote(s[i]) {
			end, ok := quotedEnd(s, i)
			if !ok {
				return -1
			}
			i = end - 1
			continue
		}
		switch s[i] {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				return i
			}
		}
	}
	return -1
}

// splitByComma splits a string by top-level commas, treating parentheses and
// quoted regions as opaque. Callers pass a parenthesized body that
// findMatchingParen has already scanned, so every quote in it is closed; the
// unterminated case still keeps the remainder whole rather than splitting
// inside it.
func splitByComma(s string) []string {
	var parts []string
	var current strings.Builder
	depth := 0

	for i := 0; i < len(s); i++ {
		c := s[i]
		if isQuote(c) {
			end, _ := quotedEnd(s, i)
			current.WriteString(s[i:end])
			i = end - 1
			continue
		}
		switch c {
		case '(':
			depth++
			current.WriteByte(c)
		case ')':
			depth--
			current.WriteByte(c)
		case ',':
			if depth == 0 {
				parts = append(parts, current.String())
				current.Reset()
			} else {
				current.WriteByte(c)
			}
		default:
			current.WriteByte(c)
		}
	}
	if current.Len() > 0 {
		parts = append(parts, current.String())
	}
	return parts
}

// splitAlterClauses splits an ALTER TABLE statement into individual clauses.
func splitAlterClauses(ddl string) []string {
	// Find the end of "ALTER TABLE `tablename`" or "ALTER TABLE tablename"
	tableEnd := findTableNameEnd(ddl)
	if tableEnd >= len(ddl) {
		return []string{ddl}
	}

	tablePart := ddl[:tableEnd]
	clausesPart := ddl[tableEnd:]

	// Split on ", ADD ", ", DROP ", ", MODIFY ", ", CHANGE ". Parentheses and
	// quoted regions are opaque so a compound key or a literal is never split;
	// an unterminated quote leaves the statement whole.
	var clauses []string
	var current strings.Builder
	parenDepth := 0

	for i := 0; i < len(clausesPart); i++ {
		c := clausesPart[i]
		if isQuote(c) {
			end, ok := quotedEnd(clausesPart, i)
			if !ok {
				return []string{ddl}
			}
			current.WriteString(clausesPart[i:end])
			i = end - 1
			continue
		}
		switch c {
		case '(':
			parenDepth++
		case ')':
			parenDepth--
		}

		if parenDepth == 0 && c == ',' && i+1 < len(clausesPart) {
			// Check if this is followed by a clause keyword
			rest := strings.TrimLeft(clausesPart[i+1:], " ")
			if isClauseKeyword(rest) {
				clauses = append(clauses, current.String())
				current.Reset()
				i++ // Skip the comma
				// Skip leading spaces
				for i+1 < len(clausesPart) && clausesPart[i+1] == ' ' {
					i++
				}
				continue
			}
		}
		current.WriteByte(c)
	}
	if current.Len() > 0 {
		clauses = append(clauses, current.String())
	}

	if len(clauses) == 0 {
		return []string{ddl}
	}

	// Prepend the table part to the first clause
	clauses[0] = tablePart + clauses[0]
	return clauses
}

// findTableNameEnd finds the end position of "ALTER TABLE tablename " in the DDL.
func findTableNameEnd(ddl string) int {
	const prefix = "ALTER TABLE "
	if !startsWithKeyword(ddl, "ALTER") || len(ddl) <= len(prefix) || !strings.EqualFold(ddl[:len(prefix)], prefix) {
		return len(ddl)
	}
	i := len(prefix)
	// PostgreSQL's ALTER TABLE [ IF EXISTS ] [ ONLY ] name: the modifiers
	// belong to the header, not to the first clause.
	for _, modifier := range []string{"IF EXISTS ", "ONLY "} {
		if len(ddl)-i > len(modifier) && strings.EqualFold(ddl[i:i+len(modifier)], modifier) {
			i += len(modifier)
		}
	}
	// The name runs to the first space outside a quoted region, so a quoted
	// or schema-qualified name with a space or a dot inside it stays whole.
	for i < len(ddl) {
		c := ddl[i]
		if isQuote(c) {
			end, ok := quotedEnd(ddl, i)
			if !ok {
				return len(ddl)
			}
			i = end
			continue
		}
		if c == ' ' {
			return i + 1
		}
		i++
	}
	return len(ddl)
}

// alterTableOptionPattern matches a table option starting an ALTER TABLE
// clause, such as DEFAULT COLLATE = utf8mb4_bin or ENGINE = InnoDB.
var alterTableOptionPattern = regexp.MustCompile(`^(?i)(DEFAULT\s|CHARACTER\s+SET\s|CHARSET\s|COLLATE\s|[A-Z_]+\s*=)`)

// isClauseKeyword checks if the string starts an ALTER TABLE clause: a clause
// keyword, or a table option, which gets a line of its own so a new default
// charset or collation does not trail the last column change.
func isClauseKeyword(s string) bool {
	upper := strings.ToUpper(s)
	return alterTableOptionPattern.MatchString(s) ||
		strings.HasPrefix(upper, "ADD ") ||
		strings.HasPrefix(upper, "DROP ") ||
		strings.HasPrefix(upper, "MODIFY ") ||
		strings.HasPrefix(upper, "CHANGE ") ||
		strings.HasPrefix(upper, "RENAME ") ||
		strings.HasPrefix(upper, "ALTER ") ||
		strings.HasPrefix(upper, "CONVERT ") ||
		strings.HasPrefix(upper, "ENABLE ") ||
		strings.HasPrefix(upper, "DISABLE ") ||
		strings.HasPrefix(upper, "ORDER ")
}

// Canonicalize converts a DDL statement to canonical format.
// It delegates to the package's default StatementParser (the TiDB/Spirit
// implementation): ALTER TABLE statements are normalized with proper quoting
// and formatting, while CREATE TABLE and DROP TABLE use TiDB's Restore.
// Returns the original statement if parsing fails.
func Canonicalize(ddl string) string {
	return defaultParser.Canonicalize(ddl)
}

// createIndexPattern matches the start of a CREATE INDEX statement in either
// dialect's canonical form.
var createIndexPattern = regexp.MustCompile(`^(?i)CREATE\s+(UNIQUE\s+|FULLTEXT\s+|SPATIAL\s+)?INDEX\s`)

// createIndexClauses are the clauses of a PostgreSQL CREATE INDEX that follow
// its column list, each of which gets a line of its own. WHERE is always last,
// so nothing inside its predicate is taken for a clause.
var createIndexClauses = []string{" INCLUDE ", " NULLS ", " WITH ", " TABLESPACE ", " WHERE "}

// formatCreateIndex puts the index name of a CREATE INDEX on its first line,
// the table and columns it indexes on an indented line beneath it, and each
// clause after the column list on an indented line of its own:
//
//	CREATE INDEX CONCURRENTLY idx_orders_open
//	    ON public.orders USING btree (user_id, created_at)
//	    WHERE deleted_at IS NULL;
//
// Parentheses and quoted regions are opaque, so an index named "on call" or
// an expression column is never split; an unterminated quote leaves the
// statement whole.
func formatCreateIndex(ddl string) string {
	var lines []string
	start, depth := 0, 0
	sawOn, keyClosed := false, false
	for i := 0; i < len(ddl); i++ {
		c := ddl[i]
		if isQuote(c) {
			end, ok := quotedEnd(ddl, i)
			if !ok {
				return ddl
			}
			i = end - 1
			continue
		}
		switch c {
		case '(':
			depth++
			continue
		case ')':
			depth--
			// The clauses after the key column list only begin once it
			// closes, so a table named like one of them stays on the ON line.
			keyClosed = keyClosed || (sawOn && depth == 0)
			continue
		}
		if depth != 0 || c != ' ' {
			continue
		}
		rest := ddl[i:]
		var breaks bool
		if !sawOn {
			breaks = hasKeywordPrefix(rest, " ON ")
			sawOn = breaks
		} else if keyClosed {
			for _, clause := range createIndexClauses {
				if hasKeywordPrefix(rest, clause) {
					breaks = true
					break
				}
			}
		}
		if !breaks {
			continue
		}
		lines = append(lines, strings.TrimSpace(ddl[start:i]))
		start = i + 1
		if hasKeywordPrefix(rest, " WHERE ") {
			break
		}
	}
	if !sawOn {
		return ddl
	}
	lines = append(lines, strings.TrimSpace(ddl[start:]))
	return strings.Join(lines, "\n    ")
}

// hasKeywordPrefix reports whether s starts with keyword, ignoring case.
func hasKeywordPrefix(s, keyword string) bool {
	return len(s) >= len(keyword) && strings.EqualFold(s[:len(keyword)], keyword)
}
