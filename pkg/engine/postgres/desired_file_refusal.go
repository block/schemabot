package postgres

import (
	"errors"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/block/pg-sprite/pkg/schemadiff"
	"github.com/block/pg-sprite/pkg/statement"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/schema"
)

// desiredFileHolds is what a PostgreSQL schema file may declare, the fact
// every refusal of a statement the file may not hold rests on.
const desiredFileHolds = "A schema file holds one table with its indexes and row security, or one enum type alone."

// parseSchemaFiles admits every schema file of every namespace through
// pg-sprite's typed parse before anything is planned. A file the parse
// refuses is fixed by editing it, so every refused statement in every file is
// collected and refused together, each located at its file and line with what
// to change, and the files' author fixes them all in one edit instead of one
// plan at a time.
func parseSchemaFiles(req *engine.PlanRequest) (map[string]map[string]statement.DesiredFile, error) {
	parsed := make(map[string]map[string]statement.DesiredFile, len(req.SchemaFiles))
	refused := &engine.PlanProblemsError{}
	for _, namespace := range sortedKeys(req.SchemaFiles) {
		ns := req.SchemaFiles[namespace]
		if ns == nil {
			return nil, fmt.Errorf("plan PostgreSQL namespace %q: schema files are required", namespace)
		}
		files, problems, causes := parseDesiredFiles(namespace, ns.Files)
		refused.Problems = append(refused.Problems, problems...)
		refused.Causes = append(refused.Causes, causes...)
		parsed[namespace] = files
	}
	if len(refused.Problems) > 0 {
		return nil, &engine.PlanRefusedError{Err: refused, Problems: refused.Problems}
	}
	return parsed, nil
}

// parseDesiredFiles admits every schema file in a namespace once, through
// pg-sprite's typed parse, which picks the planner each file belongs to: the
// row-security planner for a file that declares row security, the ordinary
// planner otherwise. Every later step reads the admitted value, so the
// duplicate-table check and the plan agree on each file's table and planner by
// construction. It returns the problems of every file the parse refuses, and
// the parse's errors behind them.
func parseDesiredFiles(namespace string, files map[string]string) (map[string]statement.DesiredFile, []engine.PlanProblem, []error) {
	parsed := make(map[string]statement.DesiredFile, len(files))
	var problems []engine.PlanProblem
	var causes []error
	for _, filename := range sortedKeys(files) {
		desired, err := statement.ParseDesiredFile(files[filename])
		if err != nil {
			// The parse reads only the file's text, so whatever it refuses is
			// fixed by editing the file: a statement the file may not hold, a
			// schema-qualified name, or a syntax error, which pg-sprite
			// locates at its line and column.
			problems = append(problems, desiredFileProblems(namespace+"/"+filename, files[filename], err)...)
			causes = append(causes, err)
			continue
		}
		parsed[filename] = desired
	}
	return parsed, problems, causes
}

// desiredFileProblems lists what is wrong with a schema file the parse
// refused. pg-sprite reports every refused statement with its line, and a
// syntax error at its line and column; a refusal of the file as a whole, such
// as a file with no table, is one problem with no line, listed ahead of any
// refused statements.
func desiredFileProblems(file, content string, err error) []engine.PlanProblem {
	if refused, ok := errors.AsType[*statement.RefusedStatementsError](err); ok && len(refused.Refusals) > 0 {
		sources, splitErr := statement.Split(content)
		if splitErr != nil {
			// The statement text is only an excerpt beside the problem, so a
			// file pg-sprite cannot split still lists every problem by line.
			sources = nil
		}
		problems := make([]engine.PlanProblem, 0, len(refused.Refusals)+1)
		// A file that also declares no table says so first, ahead of its
		// refused statements, so a bounded listing never leaves it out and
		// its author fixes both in one edit.
		if errors.Is(err, statement.ErrNoCreateTable) {
			problems = append(problems, engine.PlanProblem{File: file, Message: refusedFileMessage(statement.ErrNoCreateTable)})
		}
		for _, refusal := range refused.Refusals {
			problems = append(problems, engine.PlanProblem{
				File:      file,
				Line:      refusal.Line,
				Message:   refusedStatementMessage(refusal.Err),
				Statement: refusedStatementText(sources, refusal),
			})
		}
		return problems
	}
	if syntaxErr, ok := errors.AsType[*statement.SyntaxError](err); ok {
		return []engine.PlanProblem{{
			File:      file,
			Line:      syntaxErr.Line,
			Message:   fmt.Sprintf("The parser stopped at column %d: %s. Correct it in this file.", syntaxErr.Column, syntaxErr.Message),
			Statement: syntaxErr.SourceLine,
		}}
	}
	return []engine.PlanProblem{{File: file, Message: refusedFileMessage(err)}}
}

// refusedStatementText is the refused statement as the file declares it, for
// the excerpt beside its problem: the file's own text when the file splits,
// else the text pg-sprite names in the refusal, else nothing.
func refusedStatementText(sources []statement.SourceStatement, refusal statement.Refusal) string {
	if i := refusal.Statement - 1; i >= 0 && i < len(sources) && sources[i].Line == refusal.Line {
		return sources[i].SQL
	}
	if disallowed, ok := errors.AsType[*statement.DisallowedStatementError](refusal.Err); ok {
		return disallowed.SQL
	}
	if second, ok := errors.AsType[*statement.SecondTableError](refusal.Err); ok {
		return second.SQL
	}
	return ""
}

// refusedStatementMessage says why one statement of a schema file cannot be
// planned and what to change, in the file author's terms.
func refusedStatementMessage(err error) string {
	if disallowed, ok := errors.AsType[*statement.DisallowedStatementError](err); ok {
		if disallowed.Object == statement.DeclaredOther {
			return undeclaredStatementMessage(disallowed.Kind)
		}
		return disallowedStatementMessage(disallowed.Object)
	}
	if second, ok := errors.AsType[*statement.SecondTableError](err); ok {
		if second.Partition {
			return "SchemaBot doesn't plan partitions. Declare only the partitioned table, and manage its partitions outside SchemaBot."
		}
		return "A schema file declares one table. Move this table to a file of its own."
	}
	switch {
	case errors.Is(err, statement.ErrQualifiedName):
		return "A schema file names objects without their schema, which comes from the file's directory. Remove the schema name."
	case errors.Is(err, statement.ErrConcurrentIndex):
		return "SchemaBot chooses how to build each index. Remove CONCURRENTLY from the statement."
	case errors.Is(err, statement.ErrWrongIndexTarget):
		return "An index goes in the file of the table it indexes. Move this CREATE INDEX to that file."
	case errors.Is(err, statement.ErrEnumTypeAlone):
		return "An enum type's file holds its CREATE TYPE and nothing else. Move this statement to the file it belongs in."
	default:
		// pg-sprite's sentinels name the rule the statement breaks, such as
		// a policy that reads the table it is defined on.
		return sentence(err.Error()) + " Change the statement, then plan again."
	}
}

// disallowedStatementMessage says where a statement a schema file may not
// hold belongs instead, by the object it declares. Objects SchemaBot does not
// manage are removed and managed outside it; objects SchemaBot does manage
// are moved to the file that holds them.
func disallowedStatementMessage(object statement.DeclaredObject) string {
	switch object {
	case statement.DeclaredEnumType:
		return "An enum type goes in a schema file of its own. Move this CREATE TYPE to a new file."
	case statement.DeclaredEnumLabel:
		return "An enum type's labels are declared in its CREATE TYPE. Add the label there, and remove this statement."
	case statement.DeclaredTable:
		return desiredFileHolds + " Move this table to a file of its own."
	case statement.DeclaredIndex, statement.DeclaredPolicy, statement.DeclaredRowSecurity:
		return fmt.Sprintf("%s Move this %s to the file of the table it belongs to.", desiredFileHolds, object)
	case statement.DeclaredGrant:
		return "SchemaBot doesn't manage privileges. Remove this statement from the file, and grant privileges outside SchemaBot."
	case statement.DeclaredExtension:
		return "SchemaBot doesn't install extensions. Install this extension on the database outside SchemaBot, in public or a schema on the database's search_path, and remove the statement from the file. Tables can then use its types."
	case statement.DeclaredSchema:
		return "SchemaBot doesn't create schemas. Create this schema on the database outside SchemaBot, and remove the statement from the file."
	case statement.DeclaredComment, statement.DeclaredTrigger, statement.DeclaredFunction,
		statement.DeclaredView, statement.DeclaredMaterializedView, statement.DeclaredDomain,
		statement.DeclaredStatistics, statement.DeclaredSequence, statement.DeclaredType,
		statement.DeclaredRule:
		return fmt.Sprintf("SchemaBot doesn't manage this %s. Remove the statement from the file, and manage the %s outside SchemaBot.", object, object)
	default:
		return undeclaredStatementMessage(statement.KindOther)
	}
}

// undeclaredStatementMessage says what to do with a statement that declares
// no object a schema file holds, such as a step that changes a table rather
// than the table as it should end up, by the statement's kind.
func undeclaredStatementMessage(kind statement.Kind) string {
	switch kind {
	case statement.KindAlterTable:
		return "A schema file declares each table as it should end up, not the steps that change it. Declare this column or constraint in the table's CREATE TABLE, in that table's file, and remove the ALTER TABLE."
	case statement.KindDropIndex:
		return "A schema file declares the indexes a table should have. To drop an index, remove its CREATE INDEX from the file, and remove this statement."
	case statement.KindDataChange:
		return "A schema file declares structure, not data. Remove this statement, and load the data outside SchemaBot."
	default:
		return "A schema file declares objects as they should end up, not the steps that change them. Remove this statement. To drop a table, delete its file."
	}
}

// refusedFileMessage says why a schema file as a whole cannot be planned and
// what to change.
func refusedFileMessage(err error) string {
	switch {
	case errors.Is(err, statement.ErrEmptyDesired):
		return "The file holds no statements. Declare a table or an enum type in it, or delete the file. To keep the namespace with no tables, make the file hold only the line `" + strings.TrimSpace(schema.EmptyNamespaceDeclaration) + "`"
	case errors.Is(err, statement.ErrNoCreateTable):
		return "The file declares no table. Add the table's CREATE TABLE, or move these statements to the file of the table they belong to."
	default:
		return sentence(err.Error()) + " Correct the file, then plan again."
	}
}

// sentence capitalizes text and ends it with a period.
func sentence(text string) string {
	text = strings.TrimSpace(text)
	if text == "" {
		return text
	}
	r, size := utf8.DecodeRuneInString(text)
	text = string(unicode.ToUpper(r)) + text[size:]
	if !strings.HasSuffix(text, ".") {
		text += "."
	}
	return text
}

// unsupportedChangeProblem lists a change the diff does not derive as a
// problem of the file that asks for it. pg-sprite's refusal names the
// difference and what to run or declare instead. It follows the file's name
// mid-sentence, so it keeps pg-sprite's lower case and only gains a period.
// A serial key the file widens gets SchemaBot's own wording, since the path
// runs through a change SchemaBot refuses too (serialWideningMessage).
func unsupportedChangeProblem(file string, unsupported *schemadiff.UnsupportedChangeError) engine.PlanProblem {
	message := strings.TrimSpace(unsupported.Error())
	if widening, ok := serialWideningMessage(unsupported.SerialSequence); ok {
		message = widening
	}
	if !strings.HasSuffix(message, ".") {
		message += "."
	}
	return engine.PlanProblem{File: file, Message: message}
}

// fileProblems collects the table and enum type files of one namespace that a
// planner refused as written, so a plan lists every such file of the namespace
// rather than stopping at the first. Each is fixed in its own file or on the
// target, and none changes how another file plans.
//
// The namespace plans its other files as usual, and each problem is a
// blocked change on the table or type its file declares, so the plan shows
// the other tables' statements and lists the problem under Cannot apply with
// the other refusals (RV-4). A table SchemaBot refuses for how it joins the
// rest of the change, such as one that uses an enum type the same plan
// creates, is collected the same way (see splitRefusal). A failure that is
// not a file problem, such as a lost connection, is returned at once in place
// of what was collected.
type fileProblems struct {
	problems []engine.PlanProblem
	tables   []string
}

// add reports whether refusal, from plannerRefusal, refuses the file that
// declares object, a table or an enum type, as written, and collects it when it does. Any other refusal or failure is the
// caller's to return. A rejection that code in the database raised is not a
// problem of the file: its message is the target owners' text, which a
// blocked change would carry onto the pull request, so it fails the plan and
// databaseCodeRefusal answers it with SchemaBot's own text.
func (f *fileProblems) add(object string, refusal error) bool {
	if _, raised := raisedWhilePlanning(refusal); raised {
		return false
	}
	refused := &engine.PlanRefusedError{}
	ok := errors.As(refusal, &refused)
	if !ok || len(refused.Problems) == 0 {
		return false
	}
	f.problems = append(f.problems, refused.Problems...)
	for range refused.Problems {
		f.tables = append(f.tables, object)
	}
	return true
}

// splitRefusal is a refusal SchemaBot words itself for tables the
// namespace's files declare, such as a table that uses an enum type the same
// plan creates or new tables whose foreign keys form a cycle. Each is fixed by
// splitting the change, as its text says, and none changes how another file
// plans.
type splitRefusal interface {
	error
	// refusedTables are the tables the refusal names, each declared by one
	// of the namespace's files.
	refusedTables() []string
}

// addTableRefusal collects refusal as a problem of the file that declares
// each table it names, so each table is blocked under Cannot apply with its
// file, and the other files plan (RV-4). files names the file that declares
// each table.
func (f *fileProblems) addTableRefusal(namespace string, files map[string]string, refusal splitRefusal) error {
	for _, table := range refusal.refusedTables() {
		filename, ok := files[table]
		if !ok {
			return fmt.Errorf("list refused table %q in namespace %q: no schema file declares it", table, namespace)
		}
		f.problems = append(f.problems, engine.PlanProblem{File: namespace + "/" + filename, Message: refusal.Error()})
		f.tables = append(f.tables, table)
	}
	return nil
}

// blockedChanges is each collected problem as a blocked change on the table
// its file declares. The change carries no statement, since the planner
// produced none for the file; its reason locates the problem in the file and
// says what to change.
func (f *fileProblems) blockedChanges() []engine.TableChange {
	changes := make([]engine.TableChange, 0, len(f.problems))
	for i, problem := range f.problems {
		changes = append(changes, engine.TableChange{
			Table:         f.tables[i],
			ExecutionMode: engine.ExecutionModeBlocked,
			ModeReason:    engine.JoinBlockedCauses([]string{engine.SanitizeBlockedCause(fileProblemReason(problem))}),
		})
	}
	return changes
}

// fileProblemReason is a problem as one line: where it is, as its author
// would look for it, then what to change. A problem located by line names the
// line; one located only by its statement names the statement's first line, so
// a message about "this statement" says which one. The location is plain text,
// since a surface writes the reason as prose.
func fileProblemReason(problem engine.PlanProblem) string {
	location := problem.File
	switch excerpt := presentation.StatementExcerpt(problem.Statement); {
	case problem.Line > 0:
		location += fmt.Sprintf(", line %d", problem.Line)
	case excerpt != "":
		location += ", at " + excerpt
	}
	return location + ": " + singleLine(problem.Message)
}

// rejectedStatementProblem is a statement of the file that the server
// rejected while the planner built the declared table on its scratch schema:
// a function, column, type, or role that does not exist, two names that
// collide once the server truncates them, and the like. The server's message,
// SQLSTATE, and hint name the fault, so the problem says them as the server
// does and asks for the edit. The statement is the one that ran, which is the
// file's statement as the planner wrote it out.
func rejectedStatementProblem(file string, rejected *schemadiff.DesiredStatementError) engine.PlanProblem {
	message := fmt.Sprintf("PostgreSQL rejects this statement: %s (SQLSTATE %s).", rejected.Err.Message, rejected.Err.Code)
	if rejected.Err.Hint != "" {
		message += " " + sentence(rejected.Err.Hint)
	}
	return engine.PlanProblem{
		File:      file,
		Message:   message + " Correct it in this file, then plan again.",
		Statement: rejected.Statement,
	}
}

// serialWideningMessage words the refusal of a file that widens a serial key,
// such as serial to bigserial, from the sequence and types pg-sprite names.
// The column's own type change rewrites the table, which SchemaBot's
// PostgreSQL support does not run, and it never retypes the column's
// sequence, so both changes are made outside SchemaBot together. pg-sprite's
// own wording runs the sequence change first and leaves the column's change
// to the next plan, which would then refuse it. Any other sequence type
// difference keeps pg-sprite's wording.
func serialWideningMessage(serial *schemadiff.SerialSequenceType) (string, bool) {
	if serial == nil || !serial.ColumnRetyped {
		return "", false
	}
	desired := serialPseudoType(serial.Desired)
	if desired == "" || sequenceTypeWidth(serial.Live) == 0 || sequenceTypeWidth(serial.Desired) <= sequenceTypeWidth(serial.Live) {
		return "", false
	}
	// The detail names the live sequence's type, not the live column's, which
	// can differ from it, so the wording states only the sequence's type.
	return fmt.Sprintf("%s: column %s owns a sequence of type %s, and the file declares it %s. Changing the column's type rewrites the table, which SchemaBot's PostgreSQL support does not run yet, and it never retypes the column's sequence. Make both changes outside SchemaBot through a separately reviewed process: change the column to %s, and run ALTER SEQUENCE %s AS %s. Then plan again",
		schemadiff.ErrUnsupportedChange, quoteName(serial.Column), serial.Live, desired, serial.Desired, serial.Sequence, serial.Desired), true
}

// serialPseudoType is the serial shorthand for a sequence of typ, or "" for a
// type no serial shorthand names.
func serialPseudoType(typ string) string {
	switch typ {
	case "smallint":
		return "smallserial"
	case "integer":
		return "serial"
	case "bigint":
		return "bigserial"
	}
	return ""
}

// sequenceTypeWidth ranks the types a sequence can have by their range.
func sequenceTypeWidth(typ string) int {
	switch typ {
	case "smallint":
		return 2
	case "integer":
		return 4
	case "bigint":
		return 8
	}
	return 0
}
