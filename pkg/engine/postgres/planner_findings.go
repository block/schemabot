package postgres

import (
	"fmt"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	pgplan "github.com/block/pg-sprite/pkg/plan"
	"github.com/block/pg-sprite/pkg/planner"

	"github.com/block/schemabot/pkg/engine"
)

// Linter names for the warnings the PostgreSQL planner raises about objects
// outside the table a change runs on. The change can run, but whether it is
// safe depends on something the plan cannot see, so the reviewer is told
// what to check rather than asked to acknowledge an unsafe change.
const (
	linterUncheckedTrigger       = "unchecked_trigger"
	linterSubscriptionMayStall   = "subscription_may_stall"
	linterReplicatingPublication = "replicating_publication"
)

// statementRiskReasons returns the reasons a planned statement breaks
// something outside its table, each one finding of the statement's unsafe
// reason:
//
//   - a trigger whose function reads the column the statement changes, which
//     PostgreSQL records no dependency for, so the change runs and the
//     trigger then fails on every row it fires on;
//   - a logical replication subscription that writes the table and cannot
//     apply what its publisher still sends once the statement has run, with
//     the planner's next step for the operation: which side changes first
//     depends on what the operation does, so one finding per distinct step.
//
// Both make an apply that succeeds leave writes failing, so the statement
// needs the same acknowledgment as one that deletes data.
func statementRiskReasons(statement pgplan.Statement, table string) []string {
	var triggers []string
	var subscriptions []adviceGroup
	for _, decision := range statement.Decisions {
		triggers = appendUnique(triggers, decision.TriggerReads...)
		subscriptions = groupByAdvice(subscriptions, planner.SubscriptionHelp(decision.Kind), decision.StopsSubscriptions, nil)
	}
	var reasons []string
	if n := len(triggers); n > 0 {
		reasons = append(reasons, fmt.Sprintf("statement changes a column of table %s that %s %s as NEW or OLD: PostgreSQL records no dependency for that read, so the change runs and the trigger then fails on every row it fires on. Change the trigger function first",
			findingName(table), plural(n, "trigger ", "triggers ")+findingList(triggers), plural(n, "reads", "read")))
	}
	for _, group := range subscriptions {
		n := len(group.names)
		reasons = append(reasons, fmt.Sprintf("statement leaves table %s unable to take a change that %s still %s from the publisher: replication stops at that change and retries it in a loop, and the publisher keeps WAL until it catches up. %s",
			findingName(table), plural(n, "subscription ", "subscriptions ")+findingList(group.names), plural(n, "receives", "receive"), findingAdvice(group.advice)))
	}
	return reasons
}

// plannerWarnings returns the warnings for the statements of report, one of
// each kind for the table, or one per distinct next step where the step
// depends on the operation:
//
//   - triggers on the table whose function the planner cannot check for a
//     read of the changed column;
//   - subscriptions that write the table, when a statement adds a rule a row
//     the publisher sends later can break;
//   - publications that send a new column or table on to logical
//     replication, which stops a subscriber that does not have it yet; an
//     added column goes on each subscriber first, while a created table
//     also needs each subscription refreshed afterwards.
func plannerWarnings(report pgplan.Report, table string) []engine.LintViolation {
	var unchecked, stalls []string
	var publications []adviceGroup
	for _, statement := range report.Statements {
		for _, decision := range statement.Decisions {
			unchecked = appendUnique(unchecked, decision.UncheckedTriggers...)
			stalls = appendUnique(stalls, decision.MayStallSubscriptions...)
			publications = groupByAdvice(publications, planner.PublishingHelp(decision.Kind), decision.ReplicatingPublications, decision.ReplicationSlots)
		}
	}
	var warnings []engine.LintViolation
	warn := func(linter, message string) {
		warnings = append(warnings, engine.LintViolation{Table: table, Linter: linter, Message: message, Severity: "warning"})
	}
	if n := len(unchecked); n > 0 {
		warn(linterUncheckedTrigger, fmt.Sprintf("SchemaBot cannot check whether %s on table %s %s the changed column. Read the trigger function before applying",
			plural(n, "trigger ", "triggers ")+findingList(unchecked), findingName(table), plural(n, "reads", "read")))
	}
	if n := len(stalls); n > 0 {
		warn(linterSubscriptionMayStall, fmt.Sprintf("%s %s table %s, and the new rule can reject a row the publisher sends later, which stops replication at that row. %s",
			plural(n, "Subscription ", "Subscriptions ")+findingList(stalls), plural(n, "writes", "write"), findingName(table), findingAdvice(planner.MayStallSubscriptionHelp)))
	}
	for _, group := range publications {
		n := len(group.names)
		message := fmt.Sprintf("%s %s this change to logical replication", plural(n, "Publication ", "Publications ")+findingList(group.names), plural(n, "sends", "send"))
		if k := len(group.slots); k > 0 {
			message += fmt.Sprintf(", read by %s", plural(k, "slot ", "slots ")+findingList(group.slots))
		}
		message += ". A subscriber that does not have the new column or table stops at the first change that carries it. " + findingAdvice(group.advice)
		warn(linterReplicatingPublication, message)
	}
	return warnings
}

// adviceGroup is the objects that one piece of the planner's operator advice
// applies to, in the order the planner reported them.
type adviceGroup struct {
	advice string
	names  []string
	slots  []string
}

// groupByAdvice adds names, and the replication slots that read them, to the
// group for advice, starting that group when it is the first with this
// advice. A decision that names nothing adds nothing.
func groupByAdvice(groups []adviceGroup, advice string, names, slots []string) []adviceGroup {
	if len(names) == 0 {
		return groups
	}
	for i := range groups {
		if groups[i].advice == advice {
			groups[i].names = appendUnique(groups[i].names, names...)
			groups[i].slots = appendUnique(groups[i].slots, slots...)
			return groups
		}
	}
	return append(groups, adviceGroup{advice: advice, names: appendUnique(nil, names...), slots: appendUnique(nil, slots...)})
}

// findingAdvice renders the planner's lower-case advice clause as the
// closing sentence of a finding: capitalized, with no closing period like
// the rest of the finding, and with the finding separator neutralized,
// since some advice joins two clauses with it.
func findingAdvice(advice string) string {
	r, size := utf8.DecodeRuneInString(advice)
	return strings.ReplaceAll(string(unicode.ToUpper(r))+advice[size:], "; ", ", ")
}

// findingList joins planner-rendered object names for one finding. The
// planner quotes each identifier, but a quoted identifier can still hold the
// finding separator, which would split the reason in two.
func findingList(names []string) string {
	return strings.ReplaceAll(strings.Join(names, ", "), "; ", ", ")
}

// appendUnique appends each value of add that list does not hold yet,
// keeping the order the planner reported them in.
func appendUnique(list []string, add ...string) []string {
	for _, value := range add {
		if !slices.Contains(list, value) {
			list = append(list, value)
		}
	}
	return list
}
