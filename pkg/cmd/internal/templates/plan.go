// Package templates provides CLI output formatting for SchemaBot commands.
package templates

import (
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"strings"

	"golang.org/x/text/cases"
	"golang.org/x/text/language"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/cmd/cliname"
	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/glyph"
	"github.com/block/schemabot/pkg/lintguidance"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/ui"
)

const minBoxWidth = 45

// PlanHeaderData contains data for rendering the plan header.
type PlanHeaderData struct {
	Engine      string
	Database    string
	SchemaName  string
	Environment string
	IsMySQL     bool
	IsApply     bool
	// EngineLabel names the database family in the title for a surface whose
	// family IsMySQL cannot express — SchemaBot's own storage is MySQL or
	// PostgreSQL. Empty keeps the MySQL/Vitess wording every other plan uses.
	EngineLabel string
	// SchemaLabel names the row carrying SchemaName. Empty says "Schema name",
	// which is the directory a plan was built from; a surface whose desired
	// schema is something else says what it is instead.
	SchemaLabel string
}

// WritePlanHeader writes the common plan header to stdout.
func WritePlanHeader(data PlanHeaderData) {
	dbType := "Vitess"
	if data.IsMySQL {
		dbType = "MySQL"
	}
	if data.EngineLabel != "" {
		dbType = data.EngineLabel
	}

	postgres := strings.EqualFold(data.Engine, "postgres") || strings.EqualFold(data.Engine, "PostgreSQL")
	if postgres {
		dbType = "PostgreSQL"
	}

	action := "Plan"
	if data.IsApply {
		action = "Apply"
	}
	title := fmt.Sprintf("%s Schema Change %s", dbType, action)

	// Compute box width from longest line
	lines := []string{
		title,
		fmt.Sprintf("Database: %s", data.Database),
	}
	if data.Environment != "" {
		lines = append(lines, fmt.Sprintf("Environment: %s", data.Environment))
	}
	// Show schema name (directory) for MySQL, where it names the database the
	// files describe. Vitess uses keyspace headers instead. PostgreSQL leaves
	// it out: there "schema" means a namespace, which the plan's namespace
	// headers already name, so a row naming the directory would read as one.
	showSchemaName := data.SchemaName != "" && (data.EngineLabel != "" || (data.IsMySQL && !postgres))
	schemaLabel := "Schema name"
	if data.SchemaLabel != "" {
		schemaLabel = data.SchemaLabel
	}
	if showSchemaName {
		lines = append(lines, fmt.Sprintf("%s: %s", schemaLabel, data.SchemaName))
	}
	boxWidth := minBoxWidth
	for _, line := range lines {
		if w := len(line) + 4; w > boxWidth { // +4 for "│  " prefix and "│" suffix
			boxWidth = w
		}
	}

	// Box drawing
	fmt.Printf("╭%s╮\n", strings.Repeat("─", boxWidth))
	fmt.Printf("│  %-*s│\n", boxWidth-2, title)
	fmt.Printf("│%s│\n", strings.Repeat(" ", boxWidth))
	fmt.Printf("│  %-*s│\n", boxWidth-2, fmt.Sprintf("Database: %s", data.Database))
	if data.Environment != "" {
		fmt.Printf("│  %-*s│\n", boxWidth-2, fmt.Sprintf("Environment: %s", data.Environment))
	}
	if showSchemaName {
		fmt.Printf("│  %-*s│\n", boxWidth-2, fmt.Sprintf("%s: %s", schemaLabel, data.SchemaName))
	}
	fmt.Printf("╰%s╯\n", strings.Repeat("─", boxWidth))
	fmt.Println()
}

// DDLChange represents a single DDL change with its type.
type DDLChange struct {
	ChangeType string // "CREATE", "ALTER", "DROP"
	// Namespace is the schema (MySQL/PostgreSQL) or keyspace (Vitess) the
	// table lives in. It keeps equal table names in two namespaces apart in
	// the summary counts; callers that render one namespace may leave it empty.
	Namespace string
	TableName string
	DDL       string
	// CatalogOnly marks a change the engine proved touches only the catalog,
	// labelled above its DDL so a reader can tell it costs the same at any
	// table size.
	CatalogOnly bool
	// Notes are facts the engine reported about running the change that its
	// DDL does not show, each printed above the DDL as a comment.
	Notes []string
	// Refused marks a change an engine refuses. The summary counts it as
	// refused rather than as work, so it never reads as a table to alter.
	Refused bool
	// Dialect is the SQL dialect of the database the change runs on, when the
	// caller knows it. The summary checks a MySQL-family change for a set of
	// new objects without parsing it, since only PostgreSQL plans hold one.
	// Empty means the caller does not know, and the summary parses the change.
	Dialect schema.Dialect
}

// NamespaceChange groups DDL and VSchema changes for a single namespace (keyspace/schema).
type NamespaceChange struct {
	Namespace      string
	Changes        []DDLChange
	VSchemaChanged bool
	VSchemaDiff    string
	// Finalize marks a namespace the engine asked to finalize after its DDL.
	// It gets its own line only when it is the namespace's only work.
	Finalize bool
}

// WriteNamespaceChanges writes per-namespace DDL and VSchema sections.
// For MySQL with a single namespace matching the database, the namespace header is omitted.
// For Vitess, each keyspace gets a header, and a keyspace whose VSchema
// changes shows that change whatever engine reported the plan.
func WriteNamespaceChanges(namespaces []NamespaceChange, isMySQL bool, database string, dialect schema.Dialect) {
	names := make([]string, len(namespaces))
	for i, ns := range namespaces {
		names[i] = ns.Namespace
	}
	singleNamespace := OmitsNamespaceHeader(names, isMySQL, database)

	// Sort a copy so callers aren't affected by reordering. This keeps output
	// stable whatever order the server listed the namespaces in.
	sorted := make([]NamespaceChange, 0, len(namespaces))
	for _, ns := range namespaces {
		if len(ns.Changes) == 0 && !ns.VSchemaChanged && !ns.Finalize {
			continue
		}
		sorted = append(sorted, ns)
	}
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].Namespace < sorted[j].Namespace
	})

	// Namespaces whose changes are identical print them once, under a header
	// that names every one of them, the way the PR comment does.
	folds := presentation.FoldNamespaces(sorted,
		func(ns NamespaceChange) string { return ns.Namespace },
		namespaceWorkKey)
	noun := presentation.KeyspaceNoun
	if isMySQL {
		noun = presentation.SchemaNoun
	}
	for _, fold := range folds {
		ns := fold.Item
		if !singleNamespace {
			fmt.Print(formatNamespacesHeader(noun, fold.Namespaces, len(sorted)))
		}
		if ns.VSchemaChanged {
			fmt.Println(indentTable + "~ VSchema:")
			if ns.VSchemaDiff != "" {
				fmt.Print(FormatVSchemaDiff(ns.VSchemaDiff, indentContent))
				fmt.Println()
			}
		}
		if ns.Finalize && !ns.VSchemaChanged && len(ns.Changes) == 0 {
			fmt.Println(indentTable + "~ Finalized by the engine once every shard's DDL has landed")
		}
		if len(ns.Changes) > 0 {
			WriteSQLChanges(ns.Changes, dialect)
		}
	}
}

// formatNamespacesHeader heads the changes a fold of namespaces shares: the
// namespace's own header for one, and for several how many of the plan's
// namespaces they are, with their names listed beneath.
func formatNamespacesHeader(noun presentation.Noun, namespaces []string, total int) string {
	if len(namespaces) == 1 {
		return FormatKeyspaceHeader(namespaces[0])
	}
	count := noun.Count(len(namespaces))
	if len(namespaces) < total {
		count = presentation.CoveragePhrase(noun, len(namespaces), total)
	}
	header := strings.TrimSuffix(FormatKeyspaceHeader(count), "\n")
	return header + fmt.Sprintf("  %s%s%s\n\n", ANSIDim(), ui.TerminalSafeLine(strings.Join(namespaces, ", ")), ANSIReset())
}

// namespaceWorkKey is everything WriteNamespaceChanges prints for a
// namespace's changes except the namespace's name, so two namespaces with the
// same key print the same lines.
func namespaceWorkKey(ns NamespaceChange) string {
	var b strings.Builder
	for _, c := range ns.Changes {
		fmt.Fprintf(&b, "%q %q %q %t %t %q\n", c.ChangeType, c.TableName, c.DDL, c.CatalogOnly, c.Refused, c.Notes)
	}
	fmt.Fprintf(&b, "vschema %t %q finalize %t\n", ns.VSchemaChanged, ns.VSchemaDiff, ns.Finalize)
	return b.String()
}

// OmitsNamespaceHeader reports whether WriteNamespaceChanges writes the
// changes of these namespaces without a header above each: a MySQL plan of
// the one namespace named for its database. Every other plan opens on a
// namespace header, which brings its own blank line above it.
func OmitsNamespaceHeader(namespaces []string, isMySQL bool, database string) bool {
	return len(namespaces) == 1 && isMySQL && namespaces[0] == database
}

// colorizeDiffLine applies ANSI colors to a diff line: green for additions,
// red for removals, cyan for hunk headers, dim for file headers.
func colorizeDiffLine(line string) string {
	if strings.HasPrefix(line, "+") && !strings.HasPrefix(line, "+++") {
		return ANSIGreen() + line + ANSIReset()
	}
	if strings.HasPrefix(line, "-") && !strings.HasPrefix(line, "---") {
		return ANSIRed() + line + ANSIReset()
	}
	if strings.HasPrefix(line, "@@") {
		return ANSICyan() + line + ANSIReset()
	}
	if strings.HasPrefix(line, "---") || strings.HasPrefix(line, "+++") {
		return ANSIDim() + line + ANSIReset()
	}
	return line
}

// WriteSQLChanges writes the SQL changes section matching the progress view format:
// table name on its own line with change symbol, DDL indented below. The
// consecutive statements that change one table print under one name, in the
// order the apply runs them, with the change's callouts once beneath them
// (presentation.SectionCallouts), as the PR comment shows them in one block.
//
// The table name and the DDL come from the schema files, which are written by
// whoever opened the PR rather than the operator reading the plan, so their
// control runes are removed; formatProgressDDLForDialect cleans the DDL after
// formatting and before coloring. A change's notes can quote those names, so
// theirs are removed too; a note keeps its line breaks, which list its steps.
func WriteSQLChanges(changes []DDLChange, dialect schema.Dialect) {
	combined := changes
	if dialect == schema.DialectMySQL {
		combined = combineAlterStatements(changes)
	}
	grouped := groupTableChanges(combined)
	sectionSteps := make([][]presentation.ChangeStep, len(grouped))
	for i, change := range grouped {
		steps := make([]presentation.ChangeStep, len(change))
		for j, statement := range change {
			steps[j] = presentation.ChangeStep{CatalogOnly: statement.CatalogOnly, Notes: terminalSafeEach(statement.Notes, ui.TerminalSafe)}
		}
		sectionSteps[i] = steps
	}
	callouts := presentation.SectionCallouts(sectionSteps)
	for i, change := range grouped {
		// Table name line: "     ~ tablename:"
		fmt.Printf(indentTable+"%s%s\n", progressSymbol(change[0].ChangeType), ui.TerminalSafeLine(change[0].TableName))
		for _, statement := range change {
			// DDL uses the target dialect; only MySQL statements are combined.
			fmt.Print(formatProgressDDLForDialect(dialect, statement.DDL))
		}
		// Callouts follow the statements as text, outside their SQL (UX-10).
		for _, line := range callouts[i] {
			fmt.Println(indentContent + calloutIndent(line) + line)
		}
		fmt.Println()
	}
}

// terminalSafeEach is values with clean applied to each, for a list of names
// or sentences from the server that the terminal prints, so each value reaches
// it without the control runes ui.TerminalSafe describes. The input is not
// modified.
func terminalSafeEach(values []string, clean func(string) string) []string {
	if values == nil {
		return nil
	}
	cleaned := make([]string, len(values))
	for i, v := range values {
		cleaned[i] = clean(v)
	}
	return cleaned
}

// groupTableChanges splits changes into runs of consecutive statements on one
// table in one namespace, each run one change to that table.
func groupTableChanges(changes []DDLChange) [][]DDLChange {
	var groups [][]DDLChange
	for _, change := range changes {
		if n := len(groups); n > 0 {
			last := groups[n-1][0]
			if last.Namespace == change.Namespace && last.TableName == change.TableName {
				groups[n-1] = append(groups[n-1], change)
				continue
			}
		}
		groups = append(groups, []DDLChange{change})
	}
	return groups
}

// calloutIndent returns the extra indent that sets a callout's detail line
// beneath the text of the ℹ️ line it details, rather than beneath the glyph.
func calloutIndent(line string) string {
	if strings.HasPrefix(line, presentation.CalloutDetailPrefix) {
		return "   "
	}
	return ""
}

// combineAlterStatements combines multiple ALTER statements for the same table
// into a single ALTER statement. CREATE and DROP statements are kept separate.
func combineAlterStatements(changes []DDLChange) []DDLChange {
	// Group ALTERs by table name, preserve order for non-ALTERs
	type tableAlters struct {
		tableName string
		clauses   []string // ALTER clauses without "ALTER TABLE `name`" prefix
	}

	var result []DDLChange
	altersByTable := make(map[string]*tableAlters)
	var tableOrder []string // Track order of first occurrence

	for _, change := range changes {
		changeType := strings.ToUpper(change.ChangeType)
		if changeType != "ALTER" && changeType != "CHANGE_TYPE_ALTER" {
			// Non-ALTER statements go through as-is
			result = append(result, change)
			continue
		}

		// Extract the ALTER clause (everything after "ALTER TABLE `tablename` ")
		clause := extractAlterClause(change.DDL)
		if clause == "" {
			// Couldn't parse, keep original
			result = append(result, change)
			continue
		}

		if _, exists := altersByTable[change.TableName]; !exists {
			altersByTable[change.TableName] = &tableAlters{
				tableName: change.TableName,
				clauses:   []string{},
			}
			tableOrder = append(tableOrder, change.TableName)
		}
		altersByTable[change.TableName].clauses = append(altersByTable[change.TableName].clauses, clause)
	}

	// Build combined ALTER statements in order
	for _, tableName := range tableOrder {
		alters := altersByTable[tableName]
		if len(alters.clauses) == 1 {
			// Single ALTER, reconstruct
			result = append(result, DDLChange{
				ChangeType: "ALTER",
				TableName:  tableName,
				DDL:        fmt.Sprintf("ALTER TABLE `%s` %s", tableName, alters.clauses[0]),
			})
		} else {
			// Multiple ALTERs, combine with commas
			combined := fmt.Sprintf("ALTER TABLE `%s` %s", tableName, strings.Join(alters.clauses, ", "))
			result = append(result, DDLChange{
				ChangeType: "ALTER",
				TableName:  tableName,
				DDL:        combined,
			})
		}
	}

	return result
}

// extractAlterClause extracts the clause portion from an ALTER TABLE statement.
// "ALTER TABLE `orders` ADD INDEX `idx`(`col`)" -> "ADD INDEX `idx`(`col`)"
func extractAlterClause(ddl string) string {
	upper := strings.ToUpper(ddl)
	idx := strings.Index(upper, "ALTER TABLE ")
	if idx == -1 {
		return ""
	}

	// Skip "ALTER TABLE "
	rest := ddl[idx+12:]

	// Find end of table name (backtick-quoted or unquoted)
	if len(rest) > 0 && rest[0] == '`' {
		// Backtick-quoted
		closeBacktick := strings.Index(rest[1:], "`")
		if closeBacktick == -1 {
			return ""
		}
		// Skip past closing backtick and space
		clauseStart := closeBacktick + 2 + 1 // +1 for opening backtick, +1 for closing, +1 for space
		if clauseStart < len(rest) {
			return strings.TrimSpace(rest[clauseStart:])
		}
	} else {
		// Unquoted - find first space
		spaceIdx := strings.Index(rest, " ")
		if spaceIdx != -1 && spaceIdx+1 < len(rest) {
			return strings.TrimSpace(rest[spaceIdx+1:])
		}
	}

	return ""
}

// WritePlanSummary writes the Terraform-style summary line.
func WritePlanSummary(changes []DDLChange) {
	WritePlanSummaryRefusing(changes, 0)
}

// WritePlanSummaryRefusing writes the summary line of a plan that also
// refuses withoutStatement changes carrying no statement, such as a schema
// file the engine could not plan as written. The refused clause counts them
// with the refused statements, so it agrees with Cannot apply.
func WritePlanSummaryRefusing(changes []DDLChange, withoutStatement int) {
	parts := ddlSummaryParts(changes, withoutStatement)
	if len(parts) > 0 {
		fmt.Printf("📋 Plan: %s\n", strings.Join(parts, ", "))
	}
	fmt.Println() // Blank line after summary for separation
}

// VSchemaChange represents a VSchema diff for a keyspace.
type VSchemaChange struct {
	Keyspace string
	Diff     string
}

// WritePlanSummaryWithVSchema writes a single plan summary line including VSchema changes.
func WritePlanSummaryWithVSchema(ddlChanges []DDLChange, vschemaChanges []VSchemaChange) {
	WritePlanSummaryWithKeyspaceUpdates(ddlChanges, vschemaChanges, 0, 0)
}

// WritePlanSummaryWithKeyspaceUpdates writes a single plan summary line
// including VSchema changes and the keyspaces whose only work is a finalize.
// withoutStatement counts refused changes that carry no statement, as
// WritePlanSummaryRefusing does.
func WritePlanSummaryWithKeyspaceUpdates(ddlChanges []DDLChange, vschemaChanges []VSchemaChange, finalizes, withoutStatement int) {
	if parts := planSummaryParts(ddlChanges, vschemaChanges, finalizes, withoutStatement); len(parts) > 0 {
		fmt.Printf("📋 Plan: %s\n", strings.Join(parts, ", "))
		fmt.Println()
	}
}

// planSummaryParts builds the clauses of the plan summary: the table and
// index clauses, then VSchema changes and keyspaces whose only work is a
// finalize.
func planSummaryParts(ddlChanges []DDLChange, vschemaChanges []VSchemaChange, finalizes, withoutStatement int) []string {
	parts := ddlSummaryParts(ddlChanges, withoutStatement)
	if len(vschemaChanges) > 0 {
		word := "VSchema change"
		if len(vschemaChanges) > 1 {
			word = "VSchema changes"
		}
		parts = append(parts, fmt.Sprintf("%d %s", len(vschemaChanges), word))
	}
	if finalizes > 0 {
		word := "keyspace"
		if finalizes > 1 {
			word = "keyspaces"
		}
		parts = append(parts, fmt.Sprintf("%d %s to finalize", finalizes, word))
	}
	return parts
}

// ddlSummaryParts builds the table and index clauses of the plan summary.
// Index builds and drops on existing tables are named in their own clauses.
// Statements outside every bucket (types, extensions, comments) still run, so
// a mixed plan names them alongside the counted clauses, and a plan made only
// of them reports its raw statement total so it never reads as "no changes".
// withoutStatement counts refused changes that carry no statement, which the
// refused clause names with the refused statements.
func ddlSummaryParts(changes []DDLChange, withoutStatement int) []string {
	counts := ui.PlanCounts{RefusedWithoutStatement: withoutStatement}
	for _, c := range changes {
		if c.Refused {
			counts.AddRefused()
			continue
		}
		// ChangeType arrives either bare ("ALTER") or with the proto enum
		// prefix ("CHANGE_TYPE_ALTER"); both name the same operation.
		op := strings.ToLower(strings.TrimPrefix(strings.ToUpper(c.ChangeType), "CHANGE_TYPE_"))
		if newObjectSetOperation(op) {
			if set, ok := newObjectSetIn(c); ok {
				counts.AddNewObjects(c.Namespace, set.Types, set.Tables, set.Alters)
				continue
			}
		}
		counts.AddTable(c.Namespace, op, c.TableName)
	}
	return ui.PlanSummaryParts(counts, len(changes), false)
}

// newObjectSetOperation reports whether a change of op can be a PostgreSQL set
// of new objects: one stored under its first new table reports a create, and
// one that creates no table, stored under its first altered table, an alter.
func newObjectSetOperation(op string) bool {
	return op == ddl.StatementTypeToOp(ddl.StatementCreateTable) || op == ddl.StatementTypeToOp(ddl.StatementAlterTable)
}

// newObjectSetIn reports whether a change is a PostgreSQL set of new objects:
// new enum types and tables created together in one transaction, with any
// columns of those types added to existing tables. Only the PostgreSQL planner
// emits one, and no MySQL or Vitess change parses as one, so every other
// change is counted as the single table it names.
func newObjectSetIn(c DDLChange) (ddl.NewObjectSet, bool) {
	if c.Dialect == schema.DialectMySQL {
		slog.Debug("plan summary counts a MySQL-family change as one table: only PostgreSQL plans hold a set of new objects",
			"namespace", c.Namespace, "table", c.TableName)
		return ddl.NewObjectSet{}, false
	}
	parser, err := ddl.ParserForDialect(schema.DialectPostgres)
	if err != nil {
		slog.Warn("plan summary cannot read a set of new objects; it is counted as one table to create",
			"namespace", c.Namespace, "table", c.TableName, "error", err)
		return ddl.NewObjectSet{}, false
	}
	set, err := ddl.ParseNewObjectSet(parser, c.DDL)
	if err != nil {
		slog.Debug("plan summary counts a create as one table: it is not a set of new objects",
			"namespace", c.Namespace, "table", c.TableName, "reason", err)
		return ddl.NewObjectSet{}, false
	}
	return set, true
}

// WriteOptions writes the options section if any flags are set.
func WriteOptions(deferCutover bool, skipRevert bool) {
	var options []string
	if deferCutover {
		options = append(options, "⏸️ Defer Cutover")
	}
	if skipRevert {
		options = append(options, "⏩ Skip Revert")
	}
	if len(options) > 0 {
		fmt.Printf("Options: %s\n", strings.Join(options, " | "))
	}
}

// WriteLintViolations writes advisory lint findings, mirroring the unsafe
// changes list shape: a count in the header and "table: message" items.
func WriteLintViolations(warnings []apitypes.LintViolationResponse, namespaces presentation.NamespaceScope) {
	WriteRolloutLintViolations(warnings, presentation.TargetNoun, 0, namespaces)
}

// WriteRolloutLintViolations writes a rollout's advisory lint findings the
// way WriteLintViolations does, naming the members that raised a finding only
// some of the rollout's members did. total is how many members the rollout
// has, so a long list of them reads as coverage.
//
// A finding names tables and quotes the schema files, which are written by
// whoever opened the PR rather than the operator reading the plan, so its
// control runes are removed. Its label and its message stay on the line that
// lists the finding.
//
// A finding raised in several namespaces is listed once. When namespaces has
// a Total, its line names the namespaces it holds in, out of that many, the
// way the PR comment's does (see lintNamespaceScope in the plan command).
func WriteRolloutLintViolations(warnings []apitypes.LintViolationResponse, noun presentation.Noun, total int, namespaces presentation.NamespaceScope) {
	if len(warnings) == 0 {
		return
	}
	findings := foldLintTies(foldLintNamespaces(warnings, namespaces))
	fmt.Printf("%s Lint Warnings (%d):\n", glyph.Tip, len(findings))
	for _, f := range findings {
		w := f.LintViolationResponse
		message := ui.TerminalSafeInline(w.Message)
		if label := lintLabel(f, noun, total); label != "" {
			fmt.Printf("  • %s: %s\n", ui.TerminalSafeLine(label), message)
		} else {
			fmt.Printf("  • %s\n", message)
		}
		if len(f.tieValues) > 0 {
			fmt.Printf("    %s\n", presentation.LintTieSentence(f.tieValues, ui.TerminalSafeLine))
		}
		// The linter's own advice, indented under the finding it belongs to.
		// Every line is indented, so advice that wraps stays under its finding.
		if w.Suggestion != "" {
			for line := range strings.SplitSeq(strings.TrimRight(ui.TerminalSafe(w.Suggestion), "\n"), "\n") {
				fmt.Printf("    %s\n", line)
			}
		}
		// A line that counts the namespaces rather than naming them lists them
		// here, as the PR comment does beneath its line, so the plan the comment
		// sends readers to names every namespace that raised the finding.
		if presentation.NamesSomeOfMany(f.heldIn, f.namespaces.Total) {
			fmt.Printf("    %s: %s\n", presentation.NamespaceListTitle(f.namespaces.Noun), ui.TerminalSafeLine(strings.Join(f.heldIn, ", ")))
		}
	}
	fmt.Println()
}

// lintFinding is a lint finding as the CLI lists it: the finding, and, when
// it stands for a whole cross-table tie, the values the column takes with
// the tables that take each.
type lintFinding struct {
	apitypes.LintViolationResponse
	tieValues []presentation.LintTieValue
	// namespaces is how the line names the namespaces this finding holds in;
	// a zero Total names none.
	namespaces presentation.NamespaceScope
	// heldIn is the namespaces that raised the finding.
	heldIn []string
}

// foldLintNamespaces folds the copies of a finding that each namespace raised
// into one finding that names them, the way the PR comment does. A rollout's
// findings arrive folded, with the namespaces the server gathered.
func foldLintNamespaces(warnings []apitypes.LintViolationResponse, namespaces presentation.NamespaceScope) []lintFinding {
	folds := presentation.FoldNamespaces(warnings,
		func(w apitypes.LintViolationResponse) string { return w.Namespace },
		func(w apitypes.LintViolationResponse) string {
			return fmt.Sprintf("%q %q %q %q %q", w.Table, w.Column, w.Message, w.Targets, w.Namespaces)
		})
	findings := make([]lintFinding, len(folds))
	for i, fold := range folds {
		heldIn := fold.Item.Namespaces
		if len(heldIn) == 0 {
			heldIn = fold.Namespaces
		}
		findings[i] = lintFinding{LintViolationResponse: fold.Item, namespaces: namespaces, heldIn: heldIn}
	}
	return findings
}

// foldLintTies folds each cross-table tie into its first finding, the way the
// PR comment does, so both list a column split evenly between collations or
// types as one finding that names every table.
func foldLintTies(findings []lintFinding) []lintFinding {
	return presentation.FoldLintTies(findings,
		func(f lintFinding) presentation.LintTieFacts {
			return presentation.LintTieFacts{
				Linter:    f.Linter,
				Table:     f.Table,
				Column:    f.Column,
				Context:   f.Context,
				Namespace: strings.Join(f.heldIn, ","),
				Scope:     strings.Join(f.Targets, ","),
			}
		},
		func(f lintFinding, values []presentation.LintTieValue) lintFinding {
			f.tieValues = values
			return f
		})
}

// lintLabel is the label a lint finding's line leads with: its table, if
// given, and the rollout members that raised it when not every member did.
func lintLabel(f lintFinding, noun presentation.Noun, total int) string {
	w := f.LintViolationResponse
	label := w.Table
	if f.namespaces.Total > 0 && len(f.heldIn) > 0 {
		phrase := presentation.NamespacesPhrase(f.namespaces.Noun, f.heldIn, f.namespaces.Total, func(s string) string { return s })
		label = strings.TrimPrefix(label+" in "+phrase, " ")
	}
	if len(w.Targets) == 0 {
		return label
	}
	targets := lintMembers(w.Targets, noun, total)
	if label == "" {
		return "on " + targets
	}
	return label + " on " + targets
}

// lintMembers names the members that raised a finding: by name when few did,
// else by how many of the rollout's members did.
func lintMembers(members []string, noun presentation.Noun, total int) string {
	switch {
	case len(members) > memberNamesInlineLimit:
		return presentation.CoveragePhrase(noun, len(members), total)
	case len(members) == 1:
		return noun.Singular + " " + members[0]
	default:
		return noun.Plural + " " + strings.Join(members, ", ")
	}
}

// WriteEnvironmentHeader writes an environment section header. The name can
// be one the server lists, so it is printed without its control runes.
func WriteEnvironmentHeader(env string) {
	fmt.Printf("%s%s%s\n", ANSIBold(), cases.Title(language.English).String(ui.TerminalSafeLine(env)), ANSIReset())
}

// WriteNoChanges writes the no changes message.
func WriteNoChanges() {
	fmt.Println("✓ No schema changes detected.")
	fmt.Println()
}

// WriteErrors writes error messages. A plan error can quote the schema files,
// so its control runes are removed; its line breaks are kept.
func WriteErrors(errors []string) {
	fmt.Println("Errors:")
	for _, e := range errors {
		fmt.Printf("  • %s\n", ui.TerminalSafe(e))
	}
	fmt.Println()
}

// WriteIgnoredNamespaces disclosure: the plan was built from a deliberately
// partial desired state, so a reader can distinguish "this namespace has no
// changes" from "this namespace was withheld by config". Ignored names every
// namespace config withheld, including a retired one whose directory is gone
// but whose live tables the entry keeps out of the plan. Unmatched entries are
// configured exclusions that excluded nothing (typo, case mismatch, or stale
// entry) — the namespaces they name are fully reconciled.
func WriteIgnoredNamespaces(ignored, unmatched []string) {
	if len(ignored) > 0 {
		fmt.Printf(glyph.Info+"  Namespaces excluded by ignore_namespaces: %s\n", ui.TerminalSafeLine(strings.Join(ignored, ", ")))
	}
	for _, entry := range unmatched {
		fmt.Printf(glyph.Attention+"  ignore_namespaces entry %q matched no namespace and excluded nothing\n", entry)
	}
	if len(ignored) > 0 || len(unmatched) > 0 {
		fmt.Println()
	}
}

// WriteExemptTables disclosure: a line for the live tables no schema file
// declares that the plan leaves in place rather than dropping, so a reader can
// tell an exempted table from a declared one. Namespaces that exempt the same
// tables for the same reason share one line, as on the PR comment. No-op when
// nothing was exempted, which is the ordinary case. environment is the plan's,
// for the wording that depends on it; empty when the caller has none. The
// namespaces, the table names and an unrecognized reason are the server's, so
// each is held to the line without its control runes.
func WriteExemptTables(groups []*apitypes.ExemptTablesResponse, environment string) {
	var present []*apitypes.ExemptTablesResponse
	for _, group := range groups {
		if group != nil && len(group.Tables) > 0 {
			present = append(present, group)
		}
	}
	runs := presentation.GroupExemptNamespaces(present, func(g *apitypes.ExemptTablesResponse) (string, []string) {
		return g.Reason, g.Tables
	})
	plain := func(name string) string { return name }
	wrote := false
	for _, run := range runs {
		group := run[0]
		namespaces := make([]string, len(run))
		for i, g := range run {
			namespaces[i] = ui.TerminalSafeLine(g.Namespace)
		}
		shown, more := presentation.ExemptTableNames(terminalSafeEach(group.Tables, ui.TerminalSafeLine))
		names := strings.Join(shown, ", ")
		if more > 0 {
			names += fmt.Sprintf(", and %d more", more)
		}
		cause := presentation.ExemptTablesCause(group.Reason)
		fmt.Printf(glyph.Info+"  Tables in %s %s: %s\n", presentation.ExemptNamespacesLabel(namespaces, plain), exemptCauseText(cause), names)
		if cause.UnmanagedNamespace {
			fmt.Println("   " + presentation.UnmanagedNamespaceAction(group.Namespace, environment, strconv.Quote))
		}
		if presentation.ExemptNamespacesUnnamed(namespaces) {
			fmt.Println("   Namespaces: " + strings.Join(namespaces, ", "))
		}
		wrote = true
	}
	if wrote {
		fmt.Println()
	}
}

// exemptCauseText renders why tables were exempted as terminal text.
func exemptCauseText(cause presentation.ExemptCause) string {
	text := cause.Text
	if cause.Setting != "" {
		text += " " + cause.Setting
	}
	if cause.Unrecognized != "" {
		text += " (" + ui.TerminalSafeInline(cause.Unrecognized) + ")"
	}
	return text
}

// WriteUnmatchedDropTables writes one line per drop_tables entry that names
// no live table on the target, so the plan says the entry drops nothing
// instead of reading as if the table were seen and kept. No-op when every
// entry matched, which is the ordinary case. A long list names the first
// entries and counts the rest, as the PR comment does. rollout is set for a
// plan across several targets, whose entries are the ones no target matched,
// so the lines say no target has the table.
func WriteUnmatchedDropTables(entries []string, rollout bool) {
	shown, more := presentation.UnmatchedDropTableEntries(entries)
	for _, entry := range shown {
		fmt.Println(glyph.Attention + "  " + presentation.UnmatchedDropTablesEntry("drop_tables", fmt.Sprintf("%q", entry), rollout))
	}
	if more > 0 {
		fmt.Println(glyph.Attention + "  " + presentation.UnmatchedDropTablesMore("drop_tables", more, rollout))
	}
	if len(entries) > 0 {
		fmt.Println()
	}
}

// WriteRollbackBlockers writes, per namespace, that an apply of the plan
// cannot be rolled back and which tables are why, as the PR comment does.
// No-op when every changed namespace's current schema was saved, which is the
// ordinary case. applies is false when the plan has a change the engine
// refuses (presentation.RollbackNotCaptured). The namespace, the tables and
// their reasons are the server's, so each stays on its line without its
// control runes.
func WriteRollbackBlockers(changes []*apitypes.SchemaChangeResponse, applies bool) {
	for _, change := range changes {
		if change == nil || len(change.RollbackBlockers) == 0 {
			continue
		}
		fmt.Println(glyph.Attention + "  " + presentation.RollbackNotCaptured(ui.TerminalSafeLine(change.Namespace), applies))
		shown, more := presentation.RollbackBlockersShown(len(change.RollbackBlockers))
		for _, table := range change.RollbackBlockers[:shown] {
			fmt.Printf("     - %s: %s\n", ui.TerminalSafeLine(table.Table), ui.TerminalSafeInline(table.Reason))
		}
		if more > 0 {
			fmt.Printf("     - %s\n", presentation.RollbackBlockersMore(more))
		}
		fmt.Println()
	}
}

// UnsafeChange is a type alias for the shared unsafe change type.
type UnsafeChange = apitypes.UnsafeChange

// WriteUnsafeChangesWarning writes a warning about unsafe changes (for plan output).
// At plan time nothing has been refused yet — the changes await consent, so the
// heading carries Attention, matching the PR plan comment and list-plans.
func WriteUnsafeChangesWarning(changes []UnsafeChange) {
	if len(changes) == 0 {
		return
	}
	fmt.Println(glyph.Attention + " Unsafe Changes Detected:")
	writeUnsafeChangesList(changes)
	fmt.Println()
}

// WriteChangeNotice writes a list of changes under a heading and the severity
// glyph the heading earns — Attention while a change is only disclosed,
// Refused once something has been refused, Escalation when destructive consent
// is in effect (see pkg/glyph). It is the unsafe-change list under another
// name, because a reader wants the same things of a change that will not run as
// of one that might: which table, what it would do, and what stands in the way.
//
// One change is one numbered line, and its reason is printed as it was written.
// The unsafe-change list splits a reason into findings because a lint reason is
// a concatenation of them; a reason written for one change is one sentence, and
// splitting it renders half of it as a finding of its own — "NOT NULL without a
// DEFAULT" and "add it manually" as two separate things to fix, the second of
// them the remedy for the first. A change carrying no reason is named by what it
// would do, which keeps an entry a line rather than a block of DDL. The table
// and the reason are the server's, so both stay on that line without their
// control runes.
func WriteChangeNotice(severity, heading string, changes []UnsafeChange) {
	if len(changes) == 0 {
		return
	}
	fmt.Println(severity + " " + heading)
	writeNoticeChanges(changes)
	fmt.Println()
}

// WriteDirectChangeNotice lists the changes the direct execution policy runs
// as native MySQL DDL, then points at the page that says how such a statement
// locks its table, the way the PR comment's linked heading does.
func WriteDirectChangeNotice(changes []UnsafeChange) {
	if len(changes) == 0 {
		return
	}
	fmt.Println(glyph.Attention + " Direct execution: runs as native MySQL DDL, not through Spirit:")
	writeNoticeChanges(changes)
	fmt.Println("  " + DocsLine(ui.DirectExecutionDocURL))
	fmt.Println()
}

// writeNoticeChanges numbers a notice's changes, each with its reason.
func writeNoticeChanges(changes []UnsafeChange) {
	for i, c := range changes {
		reason := c.Reason
		if reason == "" {
			reason = c.ChangeType
		}
		fmt.Printf("  %d. %s: %s\n", i+1, ui.TerminalSafeLine(c.Table), ui.TerminalSafeInline(reason))
	}
}

// BlockedChange is a planned change its engine refuses to run. Causes is the
// engine's reason split into its independent causes, each a remedy of its
// own. Shards names the shards it is refused on, empty for a change planned
// once for its namespace, and TotalShards is how many shards the plan covers.
type BlockedChange struct {
	Table string
	// Causes is each independent reason the engine refuses the change for,
	// with the steps of its fix when the engine gave them as steps.
	Causes []engine.BlockedCause
	// Steps is how many of the table's statements the reason refuses. Zero
	// reads as one.
	Steps       int
	Shards      []string
	TotalShards int
	// Statements and Unrefused name which of the table's statements are
	// refused (apitypes.BlockedChange.Statements).
	Statements []string
	Unrefused  int
}

// BlockedChangeNotices is the plan's blocked changes, each with its engine's
// reason split into causes, from the same derivation the PR comment lists.
// The table and the shards are the server's, so each is held to the line
// that names it without its control runes.
func BlockedChangeNotices(result *apitypes.PlanResponse) []BlockedChange {
	var notices []BlockedChange
	for _, bc := range result.BlockedChanges() {
		notices = append(notices, BlockedChange{
			Table:       ui.TerminalSafeLine(bc.Table),
			Causes:      presentation.InlineBlockedCauses(bc.Reason),
			Steps:       bc.Steps,
			Shards:      terminalSafeEach(bc.Shards, ui.TerminalSafeLine),
			TotalShards: bc.TotalShards,
			Statements:  bc.Statements,
			Unrefused:   bc.Unrefused,
		})
	}
	return notices
}

// WriteBlockedChanges lists the changes the engine refuses to run, under the
// heading the PR comment uses. Each cause after a change's first is its own
// line, since each needs its own fix. An apply refuses these whatever its
// flags, so the section names the refusal rather than asking for consent.
// heading names what the refused command cannot do. remedy, when set, closes
// the list with a next step the reasons do not already give; a plan's reasons
// each end in their fix, so a plan passes none.
func WriteBlockedChanges(changes []BlockedChange, heading, remedy string) {
	if len(changes) == 0 {
		return
	}
	fmt.Printf("%s %s: %s the engine refuses to execute\n", glyph.Refused, heading, BlockedChangeCount(changes))
	for _, line := range BlockedChangeLines(changes) {
		fmt.Printf("  %s\n", line)
	}
	fmt.Println()
	if remedy != "" {
		fmt.Println(remedy)
		fmt.Println()
	}
}

// BlockedChangeCount counts the statements changes refuse, as "1 change" or
// "3 changes". A change whose step count is unknown counts as one.
func BlockedChangeCount(changes []BlockedChange) string {
	n := 0
	for _, c := range changes {
		n += max(c.Steps, 1)
	}
	if n == 1 {
		return "1 change"
	}
	return fmt.Sprintf("%d changes", n)
}

// BlockedChangeLines lists changes one bullet per table, "- <table>: <cause>",
// with each further cause on its own indented line, since each needs its
// own fix. A cause's steps are numbered beneath the line that names it. A
// statement is the schema file's, so its control and bidi runes are removed
// before it is clamped to a line.
func BlockedChangeLines(changes []BlockedChange) []string {
	var lines []string
	for _, c := range changes {
		table := blockedChangeLabel(c)
		if len(c.Statements) == 1 {
			table = fmt.Sprintf("%s (%s)", table, ui.ClampStatement(ui.TerminalSafeInline(c.Statements[0])))
		}
		if len(c.Causes) == 0 {
			lines = append(lines, "- "+table)
		} else {
			lines = append(lines, fmt.Sprintf("- %s: %s", table, c.Causes[0].Headline))
			lines = append(lines, blockedStepLines("    ", c.Causes[0].Steps)...)
			for _, cause := range c.Causes[1:] {
				lines = append(lines, "  - "+cause.Headline)
				lines = append(lines, blockedStepLines("      ", cause.Steps)...)
			}
		}
		// Statements a reason refuses together are listed under it, one per
		// line, so the reader can tell which of the table's are refused.
		if len(c.Statements) > 1 {
			for _, statement := range c.Statements {
				lines = append(lines, "  - "+ui.ClampStatement(ui.TerminalSafeInline(statement)))
			}
		}
		if c.Unrefused > 0 {
			lines = append(lines, "  - "+presentation.BlockedChangeOthersUnrefused(c.Table, c.Unrefused))
		}
	}
	return lines
}

// blockedStepLines numbers a cause's steps under the line that names it.
func blockedStepLines(indent string, steps []string) []string {
	lines := make([]string, 0, len(steps))
	for i, step := range steps {
		lines = append(lines, fmt.Sprintf("%s%d. %s", indent, i+1, step))
	}
	return lines
}

// blockedChangeLabel names a blocked change's table, with how many of its
// statements are refused when there are several, and the shards it is
// refused on, as the PR comment does.
func blockedChangeLabel(c BlockedChange) string {
	var details []string
	if c.Steps > 1 {
		details = append(details, fmt.Sprintf("%d steps", c.Steps))
	}
	if len(c.Shards) > 0 {
		details = append(details, blockedShardList(c.Shards, c.TotalShards))
	}
	if len(details) == 0 {
		return c.Table
	}
	return fmt.Sprintf("%s (%s)", c.Table, strings.Join(details, "; "))
}

// blockedShardList names the shards a blocked change is refused on: by name
// when they are few, and as coverage ("all 32 shards") when they are many.
func blockedShardList(shards []string, total int) string {
	if len(shards) > presentation.MemberNamesInlineLimit {
		return presentation.CoveragePhrase(presentation.ShardNoun, len(shards), total)
	}
	if len(shards) == 1 {
		return presentation.ShardNoun.Singular + " " + shards[0]
	}
	return presentation.ShardNoun.Plural + " " + strings.Join(shards, ", ")
}

// WriteUnsafeChangesBlocked writes the unsafe changes list and instruction to re-run with --allow-unsafe.
// The apply was refused, so Refused attaches to the refusal itself — the heading
// names the blocked apply, not the unsafeness of the changes.
//
// rerun is the words of the command that permits them, without the binary name,
// one shell-escaped word per element so Command can see which flags it already
// passes. The caller builds it because it is the one that knows which flags
// addressed the target: a suggested command that dropped them would name a
// different database than the refusal is about, and it is meant to be copied
// and run.
func WriteUnsafeChangesBlocked(changes []UnsafeChange, rerun []string) {
	if len(changes) > 0 {
		fmt.Printf(glyph.Refused+" Apply blocked: %d unsafe change(s) detected\n", countUnsafeFindings(changes))
		writeUnsafeChangesList(changes)
		fmt.Println()
	}
	fmt.Println(glyph.Escalation + " To proceed with these destructive changes, re-run with --allow-unsafe:")
	fmt.Println()
	fmt.Printf("  %s\n", cliname.Command(rerun...))
	fmt.Println()
}

// UnsafeChangesBlockedSummary is WriteUnsafeChangesBlocked on one line, for a
// refusal with nowhere to print the list, such as JSON output: the same count
// and findings, and the command that permits them, starting with the binary
// name so it runs as pasted. rerun is built as for WriteUnsafeChangesBlocked.
func UnsafeChangesBlockedSummary(changes []UnsafeChange, rerun []string) string {
	findings := unsafeFindingLines(changes)
	return fmt.Sprintf("apply blocked by %d unsafe change(s) (%s). To proceed with these destructive changes, rerun with `%s`.",
		len(findings), strings.Join(findings, "; "), cliname.Command(rerun...))
}

// WriteUnsafeWarningAllowed writes a warning when destructive changes are
// permitted and will run.
//
// consent names what permitted them, in the heading, because that is the fact
// an operator checks the heading for. It is not always a flag on the line: a
// deployment can carry standing permission of its own, and a heading naming a
// flag nobody passed would send them looking for it in their shell history.
func WriteUnsafeWarningAllowed(changes []UnsafeChange, consent string) {
	if len(changes) == 0 {
		return
	}
	fmt.Println()
	fmt.Printf("%s Unsafe Changes (%s)\n", glyph.Escalation, consent)
	fmt.Println()
	fmt.Println("The following unsafe changes will be applied:")
	writeUnsafeChangesList(changes)
	fmt.Println()
}

// UnsafeConsentAllowFlag is what permitted a schema change apply's destructive
// changes: the flag, which is the only way to permit them there.
const UnsafeConsentAllowFlag = "--allow-unsafe enabled"

// writeUnsafeChangesList writes the unsafe changes one numbered line per
// finding, the same list shape as the PR plan comment, so a heading's count
// always equals the number of lines below it and a finding can be referenced
// by its number.
func writeUnsafeChangesList(changes []UnsafeChange) {
	for i, finding := range unsafeFindingLines(changes) {
		fmt.Printf("  %d. %s\n", i+1, finding)
	}
}

// unsafeFindingLines is each unsafe finding as "table: finding", in the order
// the list numbers them. The table and the finding are the server's, so both
// stay on the finding's line without their control runes.
func unsafeFindingLines(changes []UnsafeChange) []string {
	var lines []string
	for _, fold := range foldUnsafeNamespaces(changes) {
		c := fold.Item
		table := ui.TerminalSafeLine(c.Table)
		if c.PlanNamespaces > 1 && len(fold.Namespaces) > 0 {
			table += " in " + presentation.NamespacesPhrase(presentation.NamespaceNounFor(c.PlanDatabaseType), fold.Namespaces, c.PlanNamespaces, ui.TerminalSafeLine)
		}
		reasons := unsafeChangeFindings(c)
		if len(reasons) == 0 {
			lines = append(lines, table+": "+ui.TerminalSafeLine(c.ChangeType))
			continue
		}
		for _, r := range reasons {
			lines = append(lines, table+": "+ui.TerminalSafeInline(r))
		}
	}
	return lines
}

// foldUnsafeNamespaces merges the unsafe changes that differ only in their
// namespace, so a change a database runs in each of its schemas is listed
// once, the way the PR comment lists it.
func foldUnsafeNamespaces(changes []UnsafeChange) []presentation.NamespaceFold[UnsafeChange] {
	return presentation.FoldNamespaces(changes,
		func(c UnsafeChange) string { return c.Namespace },
		func(c UnsafeChange) string {
			return fmt.Sprintf("%q %q %q %q %q %d %q", c.Table, c.Reason, c.Reasons, c.DDL, c.ChangeType, c.PlanNamespaces, c.PlanDatabaseType)
		})
}

// countUnsafeFindings sums the individual findings across changes so the
// apply-blocked heading counts exactly what the list below shows; a change
// with no parseable reason still counts once. The PR comment's
// countUnsafeFindings in pkg/webhook/templates mirrors this; the two must
// agree so the CLI and PR comment report the same count for the same plan.
func countUnsafeFindings(changes []UnsafeChange) int {
	n := 0
	for _, fold := range foldUnsafeNamespaces(changes) {
		c := fold.Item
		if reasons := unsafeChangeFindings(c); len(reasons) > 0 {
			n += len(reasons)
		} else {
			n++
		}
	}
	return n
}

// unsafeChangeFindings is a change's findings, as the list and its count both
// see them — one function so a heading that counts N always sits above N lines.
//
// A producer that separated its own findings has already said what they are.
// The engine-reported reason is split instead because it is a concatenation of
// findings (see ui.LintReasons), and splitting one that was written as a
// sentence would cut it in half at its semicolon and render each half as a
// finding of its own.
func unsafeChangeFindings(c UnsafeChange) []string {
	if len(c.Reasons) > 0 {
		return c.Reasons
	}
	return ui.LintReasons(c.Reason)
}

// WriteRelatedGuidance links only findings displayed by the calling surface.
func WriteRelatedGuidance(rules []string, isMySQL bool) {
	guides := lintguidance.Guides(lintguidance.Scope{Rules: rules, IsMySQL: isMySQL})
	if len(guides) == 0 {
		return
	}
	fmt.Println(glyph.Docs + " Related guidance:")
	for _, guide := range guides {
		fmt.Printf("  • %s: %s\n", guide.Label, guide.URL)
	}
	fmt.Println()
}
