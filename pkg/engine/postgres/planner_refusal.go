package postgres

import (
	"fmt"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/block/pg-sprite/pkg/planner"
	"github.com/block/pg-sprite/pkg/preflight"

	"github.com/block/schemabot/pkg/engine"
)

// plannerRefusalClauses holds, for each planner reason that refuses an
// operation outright, the clause that says why in SchemaBot's words and what
// the operator does instead. The reasons that name the objects in the way —
// the dependent views, policies, triggers, rules, and generated columns, and the
// partition key — render through dependentObjectCauses, which lists
// those objects, so they are not here.
var plannerRefusalClauses = map[planner.Reason]string{
	planner.ReasonReplicaIdentity: "it drops the index, key, or column the table's replica identity uses, which makes every UPDATE and DELETE on the table fail while a publication publishes them. " +
		"Point the table's replica identity at another index outside SchemaBot with ALTER TABLE ... REPLICA IDENTITY",
	planner.ReasonCascadingDrop: "it drops with CASCADE, which also drops the views, policies, and foreign keys that depend on what it drops, none of which the plan shows. " +
		"Drop each dependent object as its own change, and remove CASCADE",
	planner.ReasonUnsupportedOperation: "it uses an operation SchemaBot's PostgreSQL support has no safe way to run. " +
		"Make the change outside SchemaBot through a separately reviewed process",
	planner.ReasonTablespaceNotFound: "it sets a partitioned table's tablespace to one the server does not have, which PostgreSQL refuses. " +
		"Create the tablespace, or name one that exists",
	planner.ReasonTablespaceCreateDenied: "it sets a partitioned table's tablespace to one the connected role holds no CREATE privilege on, which PostgreSQL refuses. " +
		"Grant CREATE on the tablespace to the role, or name the database's default tablespace, which needs no grant",
}

// plannerRefusalClauseFuncs holds the clause for each refusing planner
// reason whose decision carries what the clause names. A column-limit
// decision names the tables at the limit, the altered table or its
// partitions and inheritance children, and how many column numbers are left,
// so the clause points the operator at the tables to rebuild. A
// not-null-without-default decision names the column it adds, and the
// domain when the column's type is what makes it NOT NULL.
var plannerRefusalClauseFuncs = map[planner.Reason]func(planner.Decision) refusalCause{
	planner.ReasonNotNullWithoutDefault: notNullWithoutDefaultCause,
	planner.ReasonColumnLimit: func(d planner.Decision) refusalCause {
		return refusalCause{blocks: "it adds a column to " + planner.ColumnLimitSubject(d.ColumnLimit) +
			", and a dropped column keeps its number until its table is rebuilt. " + startSentence(columnLimitFix(d.ColumnLimit))}
	},
}

// notNullWithoutDefaultCause says which column the statement adds NOT NULL
// with nothing to fill it, and lists the two ways to add it instead, one per
// line. A column whose domain makes it NOT NULL cannot be added nullable, so
// its one way is the domain's base type, in pg-sprite's words.
func notNullWithoutDefaultCause(d planner.Decision) refusalCause {
	column := "a NOT NULL column"
	if d.Column != "" {
		column = "NOT NULL column " + quoteName(d.Column)
	}
	cause := "it adds " + column + " with no default, but the table has rows that would hold NULL"
	if d.NotNullFromType != "" {
		return refusalCause{blocks: cause + ". " + startSentence(planner.NotNullFromTypeHelp(d.NotNullFromType))}
	}
	return refusalCause{blocks: cause + ". Give the column a default, or add it nullable, fill every row, and set NOT NULL in a later change"}
}

// columnLimitNoneFree is the state pg-sprite's column-limit help ends with
// when the table has no column number left. The subject already says every
// number is used, and the refusal sentence ends with the step after the fix,
// so the fix drops it rather than put that step after a state. An exported
// rebuild phrase in pg-sprite, apart from the help's closing state, retires
// this trim.
const columnLimitNoneFree = "; until then no column number is free"

// columnLimitFix is pg-sprite's column-limit help without its closing state.
func columnLimitFix(numbers *preflight.ColumnNumbers) string {
	help := planner.ColumnLimitHelp(numbers)
	if fix, trimmed := strings.CutSuffix(help, columnLimitNoneFree); trimmed {
		return fix
	}
	return help
}

// dependentRefusalReasons are the planner reasons whose refusal names the
// objects in the way, which dependentObjectCauses renders.
var dependentRefusalReasons = []planner.Reason{
	planner.ReasonDependentView,
	planner.ReasonDependentPolicy,
	planner.ReasonDependentTrigger,
	planner.ReasonDependentRule,
	planner.ReasonDependentGeneratedColumn,
	planner.ReasonDependentPublication,
	planner.ReasonPartitionKey,
}

// operationRefusalReason renders the refusal of a statement's operations as
// one cause per blocker: first the objects in the way of a column change,
// each with the steps of its fix, then each other refused operation's reason,
// so the operator reads every fix the statement needs at once rather than one
// per plan, and each fix on its own lines rather than chained into one
// sentence. The first cause names the statement's table, and the last ends in
// planning again unless its own steps say what comes after. A refused
// operation whose reason has no clause here is returned as unknown, even
// beside reasons that render, since a refusal naming only the known fixes
// would tell the operator that following them is enough; the caller renders
// the generic refusal and reports the reason as planner vocabulary that
// moved. A manual path for the objects in the way that this build has no
// sentence for is returned as unknown the same way. It reports false when
// no operation names a cause this function renders.
//
// Dependent object names come from the catalog, so every part of the
// reason is collapsed to one line and its reserved separators neutralized,
// as for every other reason built from a database identifier.
func operationRefusalReason(decisions []planner.Decision, table string, policies *declaredPolicies) (reason string, unknown *unrecognizedPlannerVocabulary, ok bool) {
	clauses, unknownReason := plannerRefusalCauseList(decisions)
	if unknownReason != "" {
		return "", &unrecognizedPlannerVocabulary{kind: "refusal_reason", value: string(unknownReason)}, false
	}
	causes, unknown := dependentObjectCauses(decisions, policies)
	if unknown != nil {
		return "", unknown, false
	}
	causes = append(causes, clauses...)
	if len(causes) == 0 {
		return "", nil, false
	}
	causes[0].blocks = fmt.Sprintf("statement for table %s is refused: %s", quoteName(table), causes[0].blocks)
	if last := &causes[len(causes)-1]; len(last.steps) == 0 {
		last.blocks += ", then plan again"
	}
	encoded := make([]string, 0, len(causes))
	for _, cause := range causes {
		steps := make([]string, 0, len(cause.steps))
		for _, step := range cause.steps {
			steps = append(steps, singleLine(step))
		}
		encoded = append(encoded, engine.BlockedCauseWithSteps(singleLine(cause.blocks), steps))
	}
	return engine.JoinBlockedCauses(encoded), nil, true
}

// plannerRefusalCauseList returns the cause for each distinct reason the
// planner refused an operation for, leaving out the reasons that name the
// objects in the way, or the first refused reason that has no clause.
func plannerRefusalCauseList(decisions []planner.Decision) (causes []refusalCause, unknown planner.Reason) {
	for _, d := range decisions {
		if d.Route != planner.RouteRefuse || slices.Contains(dependentRefusalReasons, d.Reason) {
			continue
		}
		clause, known := plannerRefusalClauses[d.Reason]
		cause := refusalCause{blocks: clause}
		if render, detailed := plannerRefusalClauseFuncs[d.Reason]; detailed {
			cause, known = render(d), true
		}
		if !known {
			return nil, d.Reason
		}
		if !slices.ContainsFunc(causes, cause.equal) {
			causes = append(causes, cause)
		}
	}
	return causes, ""
}

// startSentence capitalizes the first letter of clause, so a clause written
// to follow a semicolon, such as pg-sprite's help text, can open a sentence
// of its own.
func startSentence(clause string) string {
	r, size := utf8.DecodeRuneInString(clause)
	if size == 0 {
		return clause
	}
	return string(unicode.ToUpper(r)) + clause[size:]
}
