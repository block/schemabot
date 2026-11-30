package postgres

import (
	"fmt"
	"slices"
	"strings"

	"github.com/block/pg-sprite/pkg/planner"
	pgstatement "github.com/block/pg-sprite/pkg/statement"
)

// dependentObjectCauses names the objects that keep PostgreSQL from
// running a refused column change: the views, row security policies,
// triggers, rewrite rules, and generated columns that read a column the
// statement retypes
// or drops, the publications whose column list or row filter names it, and
// the partitioned tables whose key includes it. PostgreSQL
// refuses the change while any of them stands, even a type change that
// rewrites nothing, so the operator's next step is to change those objects,
// and naming them saves a search of the catalog. Each cause is a clause of
// the sentence operationRefusalReason composes.
//
// The way forward never passes through a state the application cannot
// work in. A policy dropped in one change and recreated in a later one
// leaves a table with row security on and no policy between the two, so it
// reads no rows and refuses inserts; a generated column dropped to let the
// change run cannot be added back without a full copy of the table when it
// is stored. When the safe path is one SchemaBot cannot run, the clause
// says so first.
//
// A manual path the planner names that this build has no sentence for is
// returned as unrecognized planner vocabulary, so the caller renders the
// generic refusal and reports the value with the plan's identifiers.
func dependentObjectCauses(decisions []planner.Decision) ([]string, *unrecognizedPlannerVocabulary) {
	var causes []string
	for _, d := range decisions {
		blockers, unknown := blockingObjectCauses(d)
		if unknown != nil {
			return nil, unknown
		}
		causes = append(causes, blockers...)
		if len(d.DependentPublications) > 0 {
			causes = append(causes, publicationsCause(d.Kind, d.DependentPublications))
		}
		if len(d.PartitionKeyTables) > 0 {
			causes = append(causes, fmt.Sprintf("it changes or drops a column in the partition key of %s, which PostgreSQL never allows; create a new partitioned table with the new key and move the rows into it",
				strings.Join(d.PartitionKeyTables, ", ")))
		}
	}
	return causes, nil
}

// viewsCause gives the path past the views that read a column the
// statement retypes or drops. SchemaBot does not manage views, so a view
// dropped before an apply and recreated after it leaves every reader of
// the view failing in between, and a materialized view empty until it is
// refreshed. The path drops and recreates the views in one transaction,
// which no reader sees half done: around a type change, or, for a drop,
// without the column, so SchemaBot then plans and reviews the drop itself.
// A type change that rewrites the table moves the views to a new column
// instead, since recreating them around it would block the table for the
// whole rewrite. Views that read those views are dropped with them, in the
// order PostgreSQL accepts.
//
// Every surface clamps a cause, so the warnings and the list of what to
// restore come before the lists whose length grows with the views, and the
// sentence carries no explanation a reader can do without.
func viewsCause(d planner.Decision) (string, *unrecognizedPlannerVocabulary) {
	switch d.Kind {
	case pgstatement.OpAlterColumnType:
		if retypeMovesDependentsToNewColumn(d) {
			return expandContractWithViewsCause(d), nil
		}
		lock, unknown := retypeLock(d)
		if unknown != nil {
			return "", unknown
		}
		return fmt.Sprintf("it changes the type of a column that %s; outside SchemaBot, in one transaction%s, drop %s, change the column, and recreate %s, restoring %s%s",
			viewReaders(d), lock, viewsNoun(d), viewsNoun(d), viewsRestore(d), viewsDropOrder(d)), nil
	case pgstatement.OpDropColumn:
		n := viewsDropped(d)
		return fmt.Sprintf("it drops a column that %s; outside SchemaBot, in one transaction, drop %s, then recreate %s so %s the column, restoring %s%s%s",
			viewReaders(d), viewsNoun(d), plural(n, "it", "them"), plural(n, "it no longer reads", "they no longer read"),
			viewsRestore(d), materializedViewsWait(d), viewsDropOrder(d)), nil
	}
	return fmt.Sprintf("it changes or drops a column that %s; drop or redefine %s outside SchemaBot", viewReaders(d), viewsNoun(d)), nil
}

// blockingObjectCauses gives the causes for the views, policies, triggers,
// and generated columns that read the column. A type change that views and
// any of the others block gets one recipe that moves them all out of the
// way at once, since PostgreSQL refuses the change while any of them
// stands and a recipe per kind would each fail while the others stand.
func blockingObjectCauses(d planner.Decision) ([]string, *unrecognizedPlannerVocabulary) {
	if retypeBlockedByViewsAndOthers(d) {
		cause, unknown := retypeBlockedByViewsAndOthersCause(d)
		if unknown != nil {
			return nil, unknown
		}
		return []string{cause}, nil
	}
	var causes []string
	if len(d.DependentViews) > 0 {
		cause, unknown := viewsCause(d)
		if unknown != nil {
			return nil, unknown
		}
		causes = append(causes, cause)
	}
	cause, unknown := recreatableAndGeneratedCause(d)
	if unknown != nil {
		return nil, unknown
	}
	if cause != "" {
		causes = append(causes, cause)
	}
	return causes, nil
}

// retypeBlockedByViewsAndOthers reports a type change that views and also
// policies, triggers, or generated columns block.
func retypeBlockedByViewsAndOthers(d planner.Decision) bool {
	others := len(d.DependentPolicies)+len(d.DependentTriggers)+len(d.DependentRules)+len(d.DependentGeneratedColumns) > 0
	return d.Kind == pgstatement.OpAlterColumnType && len(d.DependentViews) > 0 && others
}

// retypeBlockedByViewsAndOthersCause gives the one path past a type change
// that views and policies, triggers, or generated columns all block: drop
// every one of them, change the column, and recreate them in one
// transaction, which never leaves the table without a policy or a reader
// without a view. The views go first and come back last, since a view can
// read a generated column the path drops. A change that rewrites the table
// and that no generated column blocks moves the dependents to a new column
// instead.
func retypeBlockedByViewsAndOthersCause(d planner.Decision) (string, *unrecognizedPlannerVocabulary) {
	if retypeMovesDependentsToNewColumn(d) {
		return expandContractWithViewsCause(d), nil
	}
	lock, unknown := retypeLock(d)
	if unknown != nil {
		return "", unknown
	}
	readers := append(viewReaderParts(d), recreatableDependentParts(d)...)
	others := recreatableDependentNounParts(d)
	if g := len(d.DependentGeneratedColumns); g > 0 {
		readers = append(readers, plural(g, "generated column ", "generated columns ")+strings.Join(d.DependentGeneratedColumns, ", "))
		others = append(others, plural(g, "the generated column", "the generated columns"))
	}
	return fmt.Sprintf("it changes the type of a column that %s read; outside SchemaBot, in one transaction%s, drop %s first, then %s, change the column, and recreate them, %s last, restoring %s%s",
		listing(readers), lock, viewsNoun(d), listing(others), viewsNoun(d), viewsRestore(d), viewsDropOrder(d)), nil
}

// retypeMovesDependentsToNewColumn reports a type change that rewrites the
// table, where the planner moves the dependents to a new column rather
// than recreating them around a change that blocks the table for the whole
// rewrite. A generated column cannot move that way, so a change one also
// blocks keeps the one-transaction path.
func retypeMovesDependentsToNewColumn(d planner.Decision) bool {
	return d.DependentFix == planner.DependentFixExpandContract && len(d.DependentGeneratedColumns) == 0
}

// expandContractWithViewsCause gives the online path past a type change
// that rewrites the table and that views, and any policies or triggers,
// block: a new column of the new type takes the dependents over, each step
// its own change. The views move to it in one transaction, so no reader
// finds them missing.
func expandContractWithViewsCause(d planner.Decision) string {
	readers := append(viewReaderParts(d), recreatableDependentParts(d)...)
	n := len(d.DependentViews) + len(d.DependentPolicies) + len(d.DependentTriggers) + len(d.DependentRules)
	var outside []string
	if k := len(d.DependentTriggers); k > 0 {
		outside = append(outside, plural(k, "the trigger", "the triggers"))
	}
	if k := len(d.DependentRules); k > 0 {
		outside = append(outside, plural(k, "the rule", "the rules"))
	}
	change := listing(append(outside, viewsNounParts(d)...)) + " outside SchemaBot"
	if k := len(d.DependentPolicies); k > 0 {
		change = plural(k, "the policy in the schema file that declares it", "the policies in the schema files that declare them") + ", and " + change
	}
	return fmt.Sprintf("it changes the type of a column that %s %s and rewrites the table, which SchemaBot cannot run yet; add a column of the new type, have the application write to both while you backfill it, change %s to read the new column, move the application's reads to it, and drop the old column once unused, each as its own change; change %s in one transaction, dropping and recreating %s and restoring %s%s%s",
		listing(readers), plural(n, "reads", "read"), change, viewsNoun(d), plural(viewsDropped(d), "it", "them"),
		viewsRestore(d), materializedViewsWait(d), viewsDropOrder(d))
}

// retypeLock names what the one-transaction path costs the table's readers
// and writers. The type change locks the table until the transaction
// commits, so they wait through anything slow before then: the rewrite
// when the change rewrites the table or a generated column added back is
// stored, and a recreated materialized view's query. A change with none of
// those holds its lock only as long as the catalog changes take.
func retypeLock(d planner.Decision) (string, *unrecognizedPlannerVocabulary) {
	var slow []string
	switch d.DependentFix {
	case planner.DependentFixExpandContract:
		slow = append(slow, "the table's rewrite")
	case planner.DependentFixRecreateAroundChange:
		if len(d.DependentGeneratedColumns) > 0 {
			slow = append(slow, "a rewrite when a generated column added back is stored")
		}
	default:
		return "", &unrecognizedPlannerVocabulary{kind: "dependent_fix", value: string(d.DependentFix)}
	}
	if k := len(d.DependentMaterializedViews); k > 0 {
		slow = append(slow, plural(k, "the materialized view's query", "the materialized views' queries"))
	}
	if len(slow) == 0 {
		return "", nil
	}
	return " that blocks the table's reads and writes until it commits, through " + listing(slow), nil
}

// materializedViewsWait names the wait a recreated materialized view puts
// its readers through on a path that leaves the table unlocked: its query
// runs again before the transaction commits.
func materializedViewsWait(d planner.Decision) string {
	k := len(d.DependentMaterializedViews)
	if k == 0 {
		return ""
	}
	return fmt.Sprintf("; readers of %s wait while %s query runs again before commit",
		plural(k, "the materialized view", "the materialized views"), plural(k, "its", "their"))
}

// listing joins names as prose: "a", "a and b", or "a, b, and c".
func listing(parts []string) string {
	switch len(parts) {
	case 0:
		return ""
	case 1:
		return parts[0]
	case 2:
		return parts[0] + " and " + parts[1]
	}
	return strings.Join(parts[:len(parts)-1], ", ") + ", and " + parts[len(parts)-1]
}

// viewReaders names the views and materialized views that read the column
// with the verb that agrees with them.
func viewReaders(d planner.Decision) string {
	return listing(viewReaderParts(d)) + " " + plural(len(d.DependentViews), "reads", "read")
}

// viewReaderParts names the views and materialized views that read the
// column, each under its own kind. When other views read those, the drop
// order names every view, so the readers are counted rather than named
// twice.
func viewReaderParts(d planner.Decision) []string {
	var views, materialized []string
	for _, name := range d.DependentViews {
		if slices.Contains(d.DependentMaterializedViews, name) {
			materialized = append(materialized, name)
		} else {
			views = append(views, name)
		}
	}
	var parts []string
	if len(d.DependentViewDropOrder) > 0 {
		if n := len(views); n > 0 {
			parts = append(parts, count(n, "view", "views"))
		}
		if n := len(materialized); n > 0 {
			parts = append(parts, count(n, "materialized view", "materialized views"))
		}
		return parts
	}
	if n := len(views); n > 0 {
		parts = append(parts, plural(n, "view ", "views ")+strings.Join(views, ", "))
	}
	if n := len(materialized); n > 0 {
		parts = append(parts, plural(n, "materialized view ", "materialized views ")+strings.Join(materialized, ", "))
	}
	return parts
}

// viewsNoun is the pronoun-free name of the views for the steps that act
// on them.
func viewsNoun(d planner.Decision) string {
	return listing(viewsNounParts(d))
}

// viewsNounParts names the views the path drops by kind. A drop order
// mixes views and materialized views, so the views it names go without a
// kind.
func viewsNounParts(d planner.Decision) []string {
	if len(d.DependentViewDropOrder) > 0 {
		return []string{"the views"}
	}
	n, k := len(d.DependentViews), len(d.DependentMaterializedViews)
	switch k {
	case 0:
		return []string{plural(n, "the view", "the views")}
	case n:
		return []string{plural(n, "the materialized view", "the materialized views")}
	}
	return []string{plural(n-k, "the view", "the views"), plural(k, "the materialized view", "the materialized views")}
}

// viewsDropped counts the views the path drops: every view in the drop
// order when other views read the ones that read the column.
func viewsDropped(d planner.Decision) int {
	if n := len(d.DependentViewDropOrder); n > 0 {
		return n
	}
	return len(d.DependentViews)
}

// viewsRestore names what a dropped view takes with it, which the path
// restores when it recreates the view: its grants, comment, owner, options
// such as security_barrier and security_invoker, rules, INSTEAD OF
// triggers, and column defaults, and a materialized view's grants,
// comment, owner, options, and indexes. A view
// recreated without its options can stop applying row security to its
// callers, and an updatable view without its INSTEAD OF triggers refuses
// writes, so the list is complete rather than a sample. pg-sprite states
// the same list only in the prose of Decision.ViewsHelp; a typed export of
// it there retires this copy.
func viewsRestore(d planner.Decision) string {
	n, k := viewsDropped(d), len(d.DependentMaterializedViews)
	materialized := plural(k, "the materialized view's grants, comment, owner, options, and indexes",
		"the materialized views' grants, comments, owners, options, and indexes")
	if k == n {
		return materialized
	}
	// A materialized view has no rules, INSTEAD OF triggers, or column
	// defaults, so those are named for the plain views alone.
	restore := plural(n-k, "the view's grants, comment, owner", "the views' grants, comments, owners") +
		", options such as security_barrier and security_invoker, rules, INSTEAD OF triggers, and column defaults"
	if k > 0 {
		restore += ", and " + materialized
	}
	return restore
}

// viewsDropOrder gives the order to drop the views in when other views read
// the ones that read the column. It comes last in a cause because its
// length grows with the views.
func viewsDropOrder(d planner.Decision) string {
	if len(d.DependentViewDropOrder) == 0 {
		return ""
	}
	return "; drop the views in this order: " + strings.Join(d.DependentViewDropOrder, ", then ") + ", and recreate them in reverse"
}

// recreatableAndGeneratedCause gives the one path past the policies,
// triggers, and generated columns that read the column. PostgreSQL refuses
// the change while any of them stands, so a type change they all block gets
// one recipe that moves every one of them out of the way at once, rather
// than a recipe per kind that each fails while the others stand.
func recreatableAndGeneratedCause(d planner.Decision) (string, *unrecognizedPlannerVocabulary) {
	recreatable := len(d.DependentPolicies)+len(d.DependentTriggers)+len(d.DependentRules) > 0
	generated := len(d.DependentGeneratedColumns) > 0
	switch {
	case recreatable && generated && d.Kind == pgstatement.OpAlterColumnType:
		return retypeBlockedByRecreatableAndGeneratedCause(d)
	case recreatable && generated:
		cause, unknown := recreatableDependentsCause(d)
		if unknown != nil {
			return "", unknown
		}
		return cause + "; and " + generatedColumnsCause(d.Kind, d.DependentGeneratedColumns), nil
	case recreatable:
		return recreatableDependentsCause(d)
	case generated:
		return generatedColumnsCause(d.Kind, d.DependentGeneratedColumns), nil
	}
	return "", nil
}

// recreatableDependents names the row security policies, triggers, and
// rewrite rules that read the column, the dependents that can be dropped and
// recreated around the change and that the planner gives one manual path
// for, and counts them.
func recreatableDependents(d planner.Decision) (named string, n int) {
	return listing(recreatableDependentParts(d)), len(d.DependentPolicies) + len(d.DependentTriggers) + len(d.DependentRules)
}

// recreatableDependentParts names the row security policies, the triggers,
// and the rewrite rules that read the column, each kind as one part of a
// list.
func recreatableDependentParts(d planner.Decision) []string {
	var parts []string
	if k := len(d.DependentPolicies); k > 0 {
		parts = append(parts, plural(k, "row security policy ", "row security policies ")+strings.Join(d.DependentPolicies, ", "))
	}
	if k := len(d.DependentTriggers); k > 0 {
		parts = append(parts, plural(k, "trigger ", "triggers ")+strings.Join(d.DependentTriggers, ", "))
	}
	if k := len(d.DependentRules); k > 0 {
		parts = append(parts, plural(k, "rule ", "rules ")+strings.Join(d.DependentRules, ", "))
	}
	return parts
}

// recreatableDependentsNoun names the kinds of recreatable dependents that
// read the column, such as "the policy" or "the policies and the trigger",
// for the steps that act on them, where a bare pronoun could be read as
// the column.
func recreatableDependentsNoun(d planner.Decision) string {
	return listing(recreatableDependentNounParts(d))
}

// recreatableDependentNounParts names the kinds of recreatable dependents
// that read the column, each kind as one part of a list.
func recreatableDependentNounParts(d planner.Decision) []string {
	var parts []string
	if k := len(d.DependentPolicies); k > 0 {
		parts = append(parts, "the "+plural(k, "policy", "policies"))
	}
	if k := len(d.DependentTriggers); k > 0 {
		parts = append(parts, "the "+plural(k, "trigger", "triggers"))
	}
	if k := len(d.DependentRules); k > 0 {
		parts = append(parts, "the "+plural(k, "rule", "rules"))
	}
	return parts
}

// recreatableDependentsWhere names the recreatable dependents with where
// each is changed. SchemaBot manages a policy through the schema file that
// declares its table, which for a policy that reads the column through a
// subquery is another table's file, and never manages a trigger or a rewrite
// rule, so those are changed outside SchemaBot.
func recreatableDependentsWhere(d planner.Decision) string {
	var parts []string
	if k := len(d.DependentPolicies); k > 0 {
		parts = append(parts, plural(k, "the policy in the schema file that declares it", "the policies in the schema files that declare them"))
	}
	if k := len(d.DependentTriggers); k > 0 {
		parts = append(parts, plural(k, "the trigger outside SchemaBot", "the triggers outside SchemaBot"))
	}
	if k := len(d.DependentRules); k > 0 {
		parts = append(parts, plural(k, "the rule outside SchemaBot", "the rules outside SchemaBot"))
	}
	return listing(parts)
}

// recreatableDependentsCause gives the path past the policies and triggers
// that read the column, from what the change does with them out of the way.
// Dropping them in one change and recreating them in another would leave a
// window without them, so a dependent is changed first, recreated in the
// same transaction as the change, or moved to a new column that writes
// keep in step with the old one, so the dependents never read a stale
// value.
func recreatableDependentsCause(d planner.Decision) (string, *unrecognizedPlannerVocabulary) {
	named, n := recreatableDependents(d)
	reads, them, noun, where := plural(n, "reads", "read"), plural(n, "it", "them"), recreatableDependentsNoun(d), recreatableDependentsWhere(d)
	switch d.DependentFix {
	case planner.DependentFixRewriteDependents:
		return fmt.Sprintf("it drops a column that %s %s; first change %s so %s no longer %s the column",
			named, reads, where, plural(n, "it", "they"), reads), nil
	case planner.DependentFixRecreateAroundChange:
		return fmt.Sprintf("it changes the type of a column that %s %s, which SchemaBot cannot run yet; the change does not rewrite the table, so outside SchemaBot, through a separately reviewed process, drop %s, change the column, and recreate %s in one transaction, which never leaves the table without %s%s",
			named, reads, noun, them, them, firingModeNote(d)), nil
	case planner.DependentFixExpandContract:
		return fmt.Sprintf("it changes the type of a column that %s %s and rewrites the table, which SchemaBot cannot run yet; add a column of the new type, have the application write to both while you backfill it, change %s to read the new column and move the application's reads to it, and drop the old column once unused, each as its own change",
			named, reads, where), nil
	}
	return "", &unrecognizedPlannerVocabulary{kind: "dependent_fix", value: string(d.DependentFix)}
}

// retypeBlockedByRecreatableAndGeneratedCause gives the path past a type
// change that policies or triggers and generated columns all block. A
// generated column cannot move to a new column the way a policy or trigger
// can, so the one path that keeps every dependent drops them all, changes
// the column, and recreates them in one transaction, which never leaves the
// table without a policy. That transaction holds a lock that blocks reads
// and writes until it commits, through the rewrite when the change rewrites
// the table or a generated column added back is stored.
func retypeBlockedByRecreatableAndGeneratedCause(d planner.Decision) (string, *unrecognizedPlannerVocabulary) {
	g := len(d.DependentGeneratedColumns)
	named := listing(append(recreatableDependentParts(d), plural(g, "generated column ", "generated columns ")+strings.Join(d.DependentGeneratedColumns, ", ")))
	noun := listing(append(recreatableDependentNounParts(d), plural(g, "the generated column", "the generated columns")))
	var lock string
	switch d.DependentFix {
	case planner.DependentFixExpandContract:
		lock = "which blocks reads and writes while the table is rewritten"
	case planner.DependentFixRecreateAroundChange:
		lock = "which blocks reads and writes until it commits, through a rewrite of the table when a generated column added back is stored"
	default:
		return "", &unrecognizedPlannerVocabulary{kind: "dependent_fix", value: string(d.DependentFix)}
	}
	return fmt.Sprintf("it changes the type of a column that %s read, which SchemaBot cannot run yet: PostgreSQL refuses the change while any of them stands; to keep them, outside SchemaBot, through a separately reviewed process, drop %s, change the column, and recreate them in one transaction, %s%s",
		named, noun, lock, firingModeNote(d)), nil
}

// firingModeNote tells an operator recreating triggers or rules to restore
// how each one fires. A trigger or rule can be disabled, or set to fire only
// on a replica or always, and CREATE TRIGGER and CREATE RULE make the new one
// fire in the default mode, so a recipe that recreates them without this step
// turns a disabled one back on. Policies have no firing mode.
func firingModeNote(d planner.Decision) string {
	var kinds []string
	if len(d.DependentTriggers) > 0 {
		kinds = append(kinds, "trigger")
	}
	if len(d.DependentRules) > 0 {
		kinds = append(kinds, "rule")
	}
	if len(kinds) == 0 {
		return ""
	}
	return fmt.Sprintf("; in the same transaction, use ALTER TABLE to set each recreated %s back to the firing mode it had (disabled, replica or always), since a recreated one fires in the default mode",
		strings.Join(kinds, " and "))
}

// generatedColumnsCause gives the path past the generated columns that read
// the column. PostgreSQL refuses the change while they stand. Adding a
// stored generated column to an existing table rewrites it, which SchemaBot
// does not run, while adding a virtual one changes only the catalog, so the
// recipe keeps them in one transaction and names the rewrite only for a
// stored one. A dropped column takes the generated columns that read it
// only when the file drops them too, which is the operator's call.
func generatedColumnsCause(kind pgstatement.OpKind, columns []string) string {
	n := len(columns)
	named := plural(n, "generated column ", "generated columns ") + strings.Join(columns, ", ")
	reads, it, they := plural(n, "reads", "read"), plural(n, "it", "them"), plural(n, "it", "they")
	switch kind {
	case pgstatement.OpDropColumn:
		return fmt.Sprintf("it drops a column that %s %s; if %s should go too, remove %s from the file and apply that first, or to keep %s, make the change outside SchemaBot through a separately reviewed process",
			named, reads, they, it, it)
	case pgstatement.OpAlterColumnType:
		return fmt.Sprintf("it changes the type of a column that %s %s, which SchemaBot cannot run yet: PostgreSQL refuses the change while %s %s; to keep %s, outside SchemaBot, through a separately reviewed process, drop %s, change the column, and add %s back in one transaction, which blocks reads and writes until it commits, through a rewrite of the table when a generated column added back is stored",
			named, reads, they, plural(n, "stands", "stand"), it, it, it)
	}
	return fmt.Sprintf("it changes or drops a column that %s %s, which SchemaBot cannot run yet; make the change outside SchemaBot through a separately reviewed process",
		named, reads)
}

// publicationsCause is the clause for a column change that publications
// name in a column list or row filter, which PostgreSQL refuses while they
// do. Taking the column out of a publication changes what its subscribers
// receive, so for a change that keeps the column the clause says to put it
// back and what subscribers miss until then.
func publicationsCause(kind pgstatement.OpKind, publications []string) string {
	n := len(publications)
	verb := "changes or drops a column"
	switch kind {
	case pgstatement.OpDropColumn:
		verb = "drops a column"
	case pgstatement.OpAlterColumnType:
		verb = "changes the type of a column"
	}
	cause := fmt.Sprintf("it %s that %s %s in a column list or row filter, which PostgreSQL refuses; "+
		"take the column out of %s column list and row filter outside SchemaBot with ALTER PUBLICATION ... SET TABLE",
		verb, planner.DependentsPhrase("publication", "publications", publications), plural(n, "names", "name"),
		plural(n, "the publication's", "each publication's"))
	if kind == pgstatement.OpDropColumn {
		return cause
	}
	return cause + ", and put it back once this change has run; until it is back, subscribers do not receive the column, or receive rows the row filter would have held back"
}

// count is "a view" for one and "3 views" for more.
func count(n int, one, many string) string {
	if n == 1 {
		return "a " + one
	}
	return fmt.Sprintf("%d %s", n, many)
}

// plural picks the singular or plural form for n.
func plural(n int, one, many string) string {
	if n == 1 {
		return one
	}
	return many
}
