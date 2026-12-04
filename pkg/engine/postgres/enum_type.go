package postgres

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/block/pg-sprite/pkg/diffplan"
	pgplan "github.com/block/pg-sprite/pkg/plan"
	"github.com/block/pg-sprite/pkg/preflight"
	"github.com/block/pg-sprite/pkg/schemadiff"
	pgstatement "github.com/block/pg-sprite/pkg/statement"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/ui"
)

// planEnumType plans one enum types file against the type of the same name
// in the namespace. A type the schema lacks is one CREATE TYPE ... AS ENUM
// change listing the file's labels, executable when the connected role may
// create in the schema, as the configured table owner when there is one. A
// type that already carries every label the file lists plans no change. A
// live label the file no longer lists stays on the type, since PostgreSQL
// cannot drop one, and the plan warns for it. A file the live type cannot
// converge onto (a name that holds another kind of type, a replaced or
// reordered label) returns the planner's refusal, since PostgreSQL cannot
// drop or move an enum label and no plan could reach the file. The caller
// blocks the type with that file problem and plans the other files. Every label the type lacks is one ALTER TYPE
// ... ADD VALUE change, executable when the connected role may alter the
// type. A step the role cannot run is blocked with the grant it needs.
//
// INV: RV-4 — an enum change SchemaBot cannot apply is blocked at plan time.
func planEnumType(ctx context.Context, pool *pgxpool.Pool, database, namespace string, desired pgstatement.DesiredEnumType, parser ddl.StatementParser, tableOwner string) ([]engine.TableChange, []engine.LintViolation, error) {
	report, err := diffplan.PlanEnumType(ctx, pool, namespace, desired)
	if err != nil {
		return nil, nil, fmt.Errorf("plan PostgreSQL enum type %q: %w", desired.Name(), err)
	}
	changes, err := enumTypeChanges(database, namespace, report, parser)
	if err != nil {
		return nil, nil, err
	}
	warnings := enumLabelKeptWarnings(database, namespace, report)
	create := createsEnumType(changes)
	check := func(ctx context.Context) error {
		if create {
			_, err := preflight.CheckCreatePrivilegesAs(ctx, pool, report.Schema, tableOwner)
			return err
		}
		_, err := preflight.CheckEnumTarget(ctx, pool, pgstatement.TypeName{Schema: report.Schema, Name: report.Type})
		return err
	}
	changes, err = blockEnumTypeWithoutAccess(ctx, database, report, changes, create, check)
	if err != nil {
		return nil, nil, err
	}
	return changes, warnings, nil
}

// linterEnumLabelKept names the warning for a live enum label the file no
// longer lists.
const linterEnumLabelKept = presentation.LinterEnumLabelKept

// enumLabelKeptWarnings warns for each label the live type carries that the
// file no longer lists. PostgreSQL cannot drop an enum label, so the plan
// leaves it on the type, and rows can still hold it. That is not unsafe, so
// it is a warning, not a block, and the plan still adds the labels the file
// lists. Without the warning a file that only drops a label would plan no
// change at all. The type is named with its schema, so the same type name in
// two schemas gets two warnings rather than one.
func enumLabelKeptWarnings(database, namespace string, report pgplan.Report) []engine.LintViolation {
	var warnings []engine.LintViolation
	for _, advisory := range report.Advisories {
		if advisory.Kind != schemadiff.AdvisoryEnumLabelKept {
			continue
		}
		slog.Info("PostgreSQL plan keeps an enum label the file no longer lists",
			"database", database, "namespace", namespace, "enum_type", report.Type, "label", advisory.Label)
		warnings = append(warnings, engine.LintViolation{
			Table:    report.Type,
			Linter:   linterEnumLabelKept,
			Severity: "warning",
			Message: fmt.Sprintf("PostgreSQL cannot drop an enum label, so label %s stays on enum type %s, and rows can still hold it. Remove it from any code that still writes it",
				enumLabelLiteral(advisory.Label), quoteName(report.Schema, report.Type)),
		})
	}
	return warnings
}

// createsEnumType reports whether an enum type's planned changes create the
// type. A create is the only change planned for a type the schema lacks.
func createsEnumType(changes []engine.TableChange) bool {
	return len(changes) == 1 && changes[0].Operation == ddl.StatementCreateType
}

// enumTypeChanges maps an enum type's planned statements to the changes the
// operator reviews, named by the type in namespace, in the order they must
// run: the type's create when the schema lacks it, otherwise one change per
// added label. Each step takes the verdict the planner's route gives it, the
// same mapping a table's steps take, so a step the planner does not route to
// a path SchemaBot runs is blocked rather than applied. A planned statement
// that is not a create of, or a label addition to, this type in this
// namespace is an error rather than a rendered change, so a planner that
// grows a new enum statement kind fails the plan instead of reaching apply
// under a name SchemaBot never reviewed.
func enumTypeChanges(database, namespace string, report pgplan.Report, parser ddl.StatementParser) ([]engine.TableChange, error) {
	changes := make([]engine.TableChange, 0, len(report.Statements))
	for _, statement := range report.Statements {
		var want ddl.StatementType
		switch statement.Kind {
		case schemadiff.ChangeAddEnumValue:
			want = ddl.StatementAlterType
		case schemadiff.ChangeCreateEnumType:
			if len(report.Statements) != 1 {
				return nil, fmt.Errorf("plan for enum type %q creates the type among %d statements; a create is the only statement planned for a type", report.Type, len(report.Statements))
			}
			want = ddl.StatementCreateType
		default:
			return nil, fmt.Errorf("plan for enum type %q holds a statement of kind %s, which SchemaBot does not render for a type", report.Type, statement.Kind)
		}
		operation, typeName, err := parser.Classify(statement.SQL)
		if err != nil {
			return nil, fmt.Errorf("classify planned statement for enum type %q: %w", report.Type, err)
		}
		if operation != want || typeName != report.Type {
			return nil, fmt.Errorf("planned statement for enum type %q classified as %s on %q", report.Type, operation, typeName)
		}
		parsed, err := pgstatement.ParseOne(statement.SQL)
		if err != nil {
			return nil, fmt.Errorf("parse planned statement for enum type %q: %w", report.Type, err)
		}
		if target := parsed.EnumType(); target != (pgstatement.TypeName{Schema: namespace, Name: report.Type}) {
			return nil, fmt.Errorf("planned statement for enum type %q in schema %q names %q in schema %q", report.Type, namespace, target.Name, target.Schema)
		}
		blocked, err := enumStepBlockedReason(report.Type, want, parsed)
		if err != nil {
			return nil, err
		}
		mode, reason := "", ""
		verdict := executionVerdict(report.FormatVersion, "", statement, report.Schema, report.Type, nil)
		if verdict.mode != "" {
			// The table mapping words its reasons for a table, so the
			// blocked step gets a sentence of its own that names the type,
			// and the label for a label addition. What the planner returned
			// goes to the log.
			mode = engine.ExecutionModeBlocked
			reason = blocked
			slog.Warn("PostgreSQL planner did not route an enum type step to a path SchemaBot runs; the plan blocks the step",
				"database", database,
				"namespace", namespace,
				"enum_type", report.Type,
				"operation", want.String(),
				"label", parsed.AddedEnumValue(),
				"disposition", statement.Disposition,
				"route", statement.Route,
				"backend", statement.Backend)
		}
		changes = append(changes, engine.TableChange{
			Table:         report.Type,
			Operation:     want,
			DDL:           statement.SQL,
			ExecutionMode: mode,
			ModeReason:    engine.SanitizeBlockedCause(reason),
			Notes:         []string{enumStepRollbackNote(report.Type, want, parsed)},
		})
	}
	return changes, nil
}

// enumStepRollbackNote is the note beneath an enum type step saying that a
// rollback of the apply keeps it. PostgreSQL cannot drop an enum label, and a
// rollback restores only the namespace's tables, so neither a created type
// nor an added label is undone. The plan says so before anyone applies.
// The type and the label come from the schema files, so each renders in a
// code span sized past any backtick run in it, the label as the string
// constant SQL would quote it: the PR comment then shows both as written,
// and a label that reads as a mention or a link stays literal.
func enumStepRollbackNote(typeName string, operation ddl.StatementType, parsed pgstatement.Statement) string {
	if operation == ddl.StatementCreateType {
		return presentation.RollbackKeepsTypeNote(codeName(typeName))
	}
	return presentation.RollbackKeepsLabelNote(ui.CodeSpan(enumLabelLiteral(parsed.AddedEnumValue())), codeName(typeName))
}

// AddedEnumLabelLiteral returns the label an ALTER TYPE ... ADD VALUE
// statement adds, as the string constant SQL writes it, so a surface can name
// the label a rollback keeps without showing the statement. It fails for a
// statement the parser rejects or one that adds no label.
func AddedEnumLabelLiteral(statement string) (string, error) {
	parsed, err := pgstatement.ParseOne(statement)
	if err != nil {
		return "", fmt.Errorf("parse enum label addition %q: %w", statement, err)
	}
	label := parsed.AddedEnumValue()
	if label == "" {
		return "", fmt.Errorf("statement %q adds no enum label", statement)
	}
	return enumLabelLiteral(label), nil
}

// enumStepBlockedReason is the reason an enum type step is blocked with when
// the planner does not route it to a path SchemaBot runs. It fails for a
// label addition that names no label or a create that declares none, which
// no enum types file plans.
func enumStepBlockedReason(typeName string, operation ddl.StatementType, parsed pgstatement.Statement) (string, error) {
	if operation == ddl.StatementCreateType {
		if len(parsed.CreatedEnumLabels()) == 0 {
			return "", fmt.Errorf("planned statement for enum type %q creates it with no labels", typeName)
		}
		return fmt.Sprintf("creating enum type %s needs an execution path SchemaBot's PostgreSQL support does not provide yet", quoteName(typeName)), nil
	}
	label := parsed.AddedEnumValue()
	if label == "" {
		return "", fmt.Errorf("planned statement for enum type %q adds no label", typeName)
	}
	return enumLabelBlockedReason(typeName, label), nil
}

// enumLabelBlockedReason is the blocked reason for a label addition the
// planner did not route to a path SchemaBot runs. It names the label, so a
// type gaining several labels lists one distinct line per statement.
func enumLabelBlockedReason(typeName, label string) string {
	return fmt.Sprintf("adding label %s to enum type %s needs an execution path SchemaBot's PostgreSQL support does not provide yet", enumLabelLiteral(label), quoteName(typeName))
}

// blockEnumTypeWithoutAccess proves, at plan time, that the connected role
// may alter the type, or create it when create is set, so a missing grant is
// named on the plan instead of failing the apply after earlier steps ran.
// The apply proves it again in the session that executes. A refusal that
// names something to provision blocks every executable step with the grant;
// a type that is no longer an enum fails the plan, since the planner just
// read it; and a check that cannot answer fails the plan rather than leave
// the steps executable while access is unknown.
func blockEnumTypeWithoutAccess(ctx context.Context, database string, report pgplan.Report, changes []engine.TableChange, create bool, check func(context.Context) error) ([]engine.TableChange, error) {
	if !hasExecutableChanges(changes) {
		return changes, nil
	}
	err := check(ctx)
	if err == nil {
		return changes, nil
	}
	r := classifyRefusal(&enumTypeError{create: create, err: err}, report.Type)
	if r == nil || !r.provisionable {
		return nil, fmt.Errorf("check access to PostgreSQL enum type %q.%q: %w", report.Schema, report.Type, err)
	}
	slog.Info("PostgreSQL plan blocks enum type steps the engine role cannot run",
		"database", database,
		"namespace", report.Schema,
		"enum_type", report.Type,
		"refusal", r.reason)
	blockExecutableChanges(changes, r.detail)
	return changes, nil
}

// refuseEnumTypeDeclaredTwice fails the plan when two schema files in one
// namespace declare the same enum type. Each file is planned against the
// live type on its own, so two declarations would get two plans with no
// single desired label list to review. The error names the type and both
// files so the operator knows which one to remove.
func refuseEnumTypeDeclaredTwice(namespace string, files map[string]pgstatement.DesiredFile) error {
	declaredBy := make(map[string]string)
	for _, filename := range sortedKeys(files) {
		enumType, ok := files[filename].EnumType()
		if !ok {
			continue
		}
		if first, declared := declaredBy[enumType.Name()]; declared {
			return &engine.PlanRefusedError{Err: fmt.Errorf("plan PostgreSQL namespace %q: enum type %q is declared by both schema files %q and %q. Declare each type in exactly one schema file", namespace, enumType.Name(), first, filename)}
		}
		declaredBy[enumType.Name()] = filename
	}
	return nil
}

// enumLabelLiteral renders an enum label the way PostgreSQL writes it in
// SQL: a label is a string constant, not a name, so it is wrapped in single
// quotes with an embedded single quote doubled. A label holding a character
// that does not print, or a byte that is not valid UTF-8, renders as an
// escape string constant (E'...'), so the reason stays on one visible line
// and still reads as SQL that spells the same label.
func enumLabelLiteral(label string) string {
	if !hasUnprintable(label) {
		return "'" + strings.ReplaceAll(label, "'", "''") + "'"
	}
	var b strings.Builder
	b.WriteString("E'")
	for len(label) > 0 {
		r, size := utf8.DecodeRuneInString(label)
		switch {
		case r == utf8.RuneError && size == 1:
			fmt.Fprintf(&b, `\x%02x`, label[0])
		case r == '\\':
			b.WriteString(`\\`)
		case r == '\'':
			b.WriteString(`''`)
		case strconv.IsPrint(r):
			b.WriteString(label[:size])
		default:
			b.WriteString(escapeStringRune(r))
		}
		label = label[size:]
	}
	b.WriteByte('\'')
	return b.String()
}

// escapeStringRune is the backslash escape PostgreSQL reads back as r inside
// an escape string constant.
func escapeStringRune(r rune) string {
	switch r {
	case '\b':
		return `\b`
	case '\f':
		return `\f`
	case '\n':
		return `\n`
	case '\r':
		return `\r`
	case '\t':
		return `\t`
	}
	switch {
	case r < 0x80:
		return fmt.Sprintf(`\x%02x`, r)
	case r <= 0xFFFF:
		return fmt.Sprintf(`\u%04x`, r)
	default:
		return fmt.Sprintf(`\U%08x`, r)
	}
}
