package postgres

import (
	"fmt"
	"slices"
	"strings"

	pgplan "github.com/block/pg-sprite/pkg/plan"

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
//     apply what its publisher still sends once the statement has run.
//
// Both make an apply that succeeds leave writes failing, so the statement
// needs the same acknowledgment as one that deletes data.
func statementRiskReasons(statement pgplan.Statement, table string) []string {
	var triggers, subscriptions []string
	for _, decision := range statement.Decisions {
		triggers = appendUnique(triggers, decision.TriggerReads...)
		subscriptions = appendUnique(subscriptions, decision.StopsSubscriptions...)
	}
	var reasons []string
	if n := len(triggers); n > 0 {
		reasons = append(reasons, fmt.Sprintf("statement changes a column of table %s that %s %s as NEW or OLD: PostgreSQL records no dependency for that read, so the change runs and the trigger then fails on every row it fires on. Change the trigger function first",
			findingName(table), plural(n, "trigger ", "triggers ")+findingList(triggers), plural(n, "reads", "read")))
	}
	if n := len(subscriptions); n > 0 {
		reasons = append(reasons, fmt.Sprintf("statement leaves table %s unable to take a change that %s still %s from the publisher: replication stops at that change and retries it in a loop, and the publisher keeps WAL until it catches up. Make the same change on the publisher first",
			findingName(table), plural(n, "subscription ", "subscriptions ")+findingList(subscriptions), plural(n, "receives", "receive")))
	}
	return reasons
}

// plannerWarnings returns the warnings for the statements of report, at most
// one of each kind for the table:
//
//   - triggers on the table whose function the planner cannot check for a
//     read of the changed column;
//   - subscriptions that write the table, when a statement adds a rule a row
//     the publisher sends later can break;
//   - publications that send a new column or table on to logical
//     replication, which stops a subscriber that does not have it yet.
func plannerWarnings(report pgplan.Report, table string) []engine.LintViolation {
	var unchecked, stalls, publications, slots []string
	for _, statement := range report.Statements {
		for _, decision := range statement.Decisions {
			unchecked = appendUnique(unchecked, decision.UncheckedTriggers...)
			stalls = appendUnique(stalls, decision.MayStallSubscriptions...)
			publications = appendUnique(publications, decision.ReplicatingPublications...)
			slots = appendUnique(slots, decision.ReplicationSlots...)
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
		warn(linterSubscriptionMayStall, fmt.Sprintf("%s %s table %s, and the new rule can reject a row the publisher sends later, which stops replication at that row. Check that the publisher's rows meet the rule before applying",
			plural(n, "Subscription ", "Subscriptions ")+findingList(stalls), plural(n, "writes", "write"), findingName(table)))
	}
	if n := len(publications); n > 0 {
		message := fmt.Sprintf("%s %s this change to logical replication", plural(n, "Publication ", "Publications ")+findingList(publications), plural(n, "sends", "send"))
		if k := len(slots); k > 0 {
			message += fmt.Sprintf(", read by %s", plural(k, "slot ", "slots ")+findingList(slots))
		}
		message += ". A subscriber that does not have the new column or table stops at the first change that carries it. Add it on every subscriber before applying"
		warn(linterReplicatingPublication, message)
	}
	return warnings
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
