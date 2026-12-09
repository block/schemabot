package postgres

import (
	"errors"
	"log/slog"
	"strings"

	"github.com/block/pg-sprite/pkg/executor"
	"github.com/block/pg-sprite/pkg/schemadiff"
	"github.com/block/pg-sprite/pkg/statement"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/block/schemabot/pkg/presentation"
)

// failedStep is the statement whose failure on the table's rows is being
// explained: the table it ran on, its SQL, and, for a VALIDATE CONSTRAINT,
// the plan's record of the constraint it validates.
type failedStep struct {
	schema string
	table  string
	// partitioned is whether the table is a partitioned parent, whose keys
	// cover every partition, rather than a plain table, whose keys cover only
	// its own rows.
	partitioned bool
	sql         string
	validates   *schemadiff.ConstraintValidation
}

// relation names the step's table for a failure reason, by its schema so that
// same-named tables in two schemas read differently. A step with no schema
// names the table alone.
func (s failedStep) relation() string {
	if s.schema == "" {
		return quoteName(s.table)
	}
	return quoteName(s.schema, s.table)
}

// rowFault is how existing rows broke the constraint or index a step adds or
// validates. Each one has its own fix, so the failure names it rather than
// leaving the owner to work out which rule the rows break.
type rowFault int

const (
	rowFaultDuplicateKey rowFault = iota + 1
	rowFaultMissingParent
	// rowFaultMatchFullKey is a MATCH FULL foreign key, which refuses a row
	// whose parent is missing and a row whose key is only partly NULL.
	rowFaultMatchFullKey
	rowFaultFailedCheck
	rowFaultNullColumn
)

const (
	sqlstateNotNullViolation = "23502"

	// violatingRowsLimit bounds the rows a finder query lists: enough to see
	// the pattern, few enough to read.
	violatingRowsLimit = 20
)

// violatingRows names how the table's rows broke the step and, when the
// step's definition gives one, a query that lists those rows. The rule and
// the query come from pg-sprite's reading of the reviewed statement, never
// from the server's message, which quotes row values.
type violatingRows struct {
	fault rowFault
	// constraint is the name of the constraint the rows break, empty for a
	// NOT NULL column.
	constraint string
	// column is the column a NOT NULL fault names.
	column string
	// parent is the quoted table a foreign key references.
	parent string
	query  string
}

// namesViolatingRows reports whether the failure is existing rows breaking
// the constraint or index the step adds or validates. pg-sprite reports such
// a failure as a data fault, which the refusal taxonomy words generically;
// the apply's failure path names the rows' fault and a query that lists
// them instead, so the owner can find the rows to fix. An index build that
// rows broke keeps its refusal, which names the index, what became of its
// leftover, and the query that lists the duplicates.
func namesViolatingRows(err error, step failedStep) bool {
	if _, ok := errors.AsType[*executor.InvalidIndexError](err); ok {
		return false
	}
	_, ok := findViolatingRows(err, step)
	return ok
}

// findViolatingRows reports how the table's rows broke the step, from the
// SQLSTATE and the rule the step checks. It reports false for an error that
// is not a row fault of the constraint or index this step adds or validates,
// such as a CHECK the table already had that an ALTER COLUMN TYPE re-checks.
func findViolatingRows(err error, step failedStep) (violatingRows, bool) {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return violatingRows{}, false
	}
	switch pgErr.Code {
	case sqlstateUniqueViolation, sqlstateForeignKeyViolation, sqlstateCheckViolation, sqlstateNotNullViolation:
	default:
		return violatingRows{}, false
	}
	check, checks := stepRowCheck(step)
	switch pgErr.Code {
	case sqlstateUniqueViolation:
		rows := violatingRows{fault: rowFaultDuplicateKey, constraint: pgErr.ConstraintName}
		if checks && check.Rule == statement.RowRuleUnique {
			rows.query = check.Finder
		}
		return rows, true
	case sqlstateForeignKeyViolation:
		rows := violatingRows{fault: rowFaultMissingParent, constraint: pgErr.ConstraintName}
		if !checks || check.Rule != statement.RowRuleForeignKey || check.Constraint != pgErr.ConstraintName {
			return rows, true
		}
		if check.MatchFull {
			rows.fault = rowFaultMatchFullKey
		}
		rows.parent, rows.query = check.Parent, check.Finder
		return rows, true
	case sqlstateCheckViolation:
		if !checks || (check.Constraint != "" && check.Constraint != pgErr.ConstraintName) {
			return violatingRows{}, false
		}
		switch check.Rule {
		case statement.RowRuleNotNull:
			return violatingRows{fault: rowFaultNullColumn, column: check.Column, query: check.Finder}, true
		case statement.RowRuleCheck:
			return violatingRows{fault: rowFaultFailedCheck, constraint: pgErr.ConstraintName, query: check.Finder}, true
		}
		return violatingRows{}, false
	case sqlstateNotNullViolation:
		if !checks || check.Rule != statement.RowRuleNotNull {
			return violatingRows{}, false
		}
		return violatingRows{fault: rowFaultNullColumn, column: check.Column, query: check.Finder}, true
	}
	return violatingRows{}, false
}

// stepRowCheck reads the rule the step checks existing rows against. A
// VALIDATE CONSTRAINT carries no definition of its own, so the plan's record
// of the constraint stands in for it, along with the schema the record says a
// foreign key's parent lives in, since the recorded definition names a parent
// unqualified whenever the plan's search_path resolves it. A record of
// another constraint gives no rule, since its parent and finder belong to a
// different constraint. A step that is not one statement checks no rule: a
// duplicate or a missing parent is still named, without a query that lists
// the rows.
func stepRowCheck(step failedStep) (statement.RowCheck, bool) {
	table := statement.RowTable{Schema: step.schema, Table: step.table, Partitioned: step.partitioned}
	validatedDef := ""
	if step.validates != nil {
		validatedDef = step.validates.Def
		table.ParentSchema = step.validates.ParentSchema
	}
	check, ok, err := statement.StepRowCheck(table, step.sql, validatedDef, violatingRowsLimit)
	if err != nil {
		slog.Warn("failed step is not one statement; its row fault is named without a finder query",
			"schema", step.schema, "table", step.table, "error", err)
		return statement.RowCheck{}, false
	}
	if ok && step.validates != nil && check.Constraint != step.validates.Constraint {
		slog.Warn("plan's constraint record names another constraint; the row fault is named without its rule",
			"schema", step.schema, "table", step.table, "constraint", check.Constraint, "validates", step.validates.Constraint)
		return statement.RowCheck{}, false
	}
	return check, ok
}

// detailWithFinder joins a row fault's cause, the clause handing the owner
// the finder query, and the fix into the failure's detail. Every surface
// sanitizes and clamps the detail, so the clause stays only when the query
// comes through as the query it is, with the fix after it: one that the
// sanitizer would change (a run of spaces inside a literal, a | the surfaces
// neutralize, a backtick that ends the inline code) or that pushes the
// detail past budget, the length the detail's surfaces clamp it to, is left
// out rather than shown wrong or cut. An apply failure's surfaces clamp it to
// presentation.MaxErrorLen and a plan refusal's to
// presentation.MaxBlockedCauseLen. The server log carries the failure whole
// either way. When the query is left out, fallback takes its place, so the
// owner still learns how to find the rows; an empty fallback leaves the cause
// and fix to name them.
func detailWithFinder(cause, finder, fallback, fix string, budget int) string {
	return detailWithFinderClause(cause, "; list them with `"+finder+"`", finder, fallback, fix, budget)
}

// sentencesWithFinder is detailWithFinder for a detail written as sentences,
// such as a plan refusal reason: the finder clause is a sentence of its own,
// and fallback and fix each start one.
func sentencesWithFinder(cause, finder, fallback, fix string, budget int) string {
	return detailWithFinderClause(cause, ". List them with `"+finder+"`", finder, fallback, fix, budget)
}

func detailWithFinderClause(cause, clause, finder, fallback, fix string, budget int) string {
	plain := sanitizeReasonText(cause + fallback + fix)
	if finder == "" || strings.Contains(finder, "`") {
		return plain
	}
	full := sanitizeReasonText(cause + clause + fix)
	if len([]rune(full)) > budget || !strings.Contains(presentation.RedactError(full, budget), clause) {
		slog.Debug("finder query left out of the row fault detail: it does not reach the surfaces intact", "finder", finder)
		return plain
	}
	return full
}
