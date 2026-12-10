package templates

import (
	"cmp"
	"fmt"
	"slices"
	"strings"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/ui"
)

// CollationChangeData is one existing column a plan moves onto another
// collation, as the engine reported it (see engine.CollationChange).
type CollationChangeData struct {
	Table  string
	Column string
	// To is empty when the change leaves the collation to a server default
	// the plan cannot read.
	From, To             string
	Case, TrailingSpaces engine.ComparisonChange
	CanMergeValues       bool
	UniqueIndexes        []string
}

// collationColumnsShown caps the column names one collation line lists, and
// the unique index lines under it, so a CONVERT TO CHARACTER SET on a wide
// table stays a few readable lines.
const collationColumnsShown = 8

// collationGroupsInlineLimit is how many collation moves the section lists
// before it collapses, and collationGroupsShown caps how many a collapsed
// section lists, with the rest counted in a closing line. Collapsed lines
// still count toward GitHub's comment size limit, so a plan that converts
// every table in a schema does not spend the room its DDL needs.
const (
	collationGroupsInlineLimit = 5
	collationGroupsShown       = 32
)

// collationGroup is the columns of one table that make the same collation
// move, rendered as one line.
type collationGroup struct {
	table          string
	from, to       string
	caseChange     engine.ComparisonChange
	trailingSpaces engine.ComparisonChange
	canMergeValues bool
	columns        []string
	// unique lists, for each of the columns a unique index covers, the
	// indexes that cover it.
	unique []uniqueColumn
}

type uniqueColumn struct {
	column  string
	indexes []string
}

// makesSameMove reports whether column change c, on table, moves between the
// same collations with the same effect on comparisons as the group.
func (g collationGroup) makesSameMove(table string, c CollationChangeData) bool {
	return g.table == table && g.from == c.From && g.to == c.To &&
		g.caseChange == c.Case && g.trailingSpaces == c.TrailingSpaces &&
		g.canMergeValues == c.CanMergeValues
}

// writeCollationChangesSection renders what the plan does to the collation of
// existing columns, directly under the table sizes. A collation decides which
// values sort together and compare equal, so a change to it can change query
// results and make a unique index reject values it accepted before, and none
// of that shows in the DDL. Each line names the move and says how letter case
// and trailing spaces compare afterwards, and whether values that differ in
// other ways can start comparing equal; a property the plan cannot read is
// called out rather than left unsaid.
//
// Like the size section, it renders nothing on a locked comment that applies
// without confirmation, and in a rollout it describes the primary target.
func writeCollationChangesSection(sb *strings.Builder, data PlanCommentData) {
	if data.applyingWithoutConfirmation() {
		return
	}
	groups := collationGroups(data.Changes)
	if len(groups) == 0 {
		return
	}
	if len(groups) <= collationGroupsInlineLimit {
		sb.WriteString("🔤 **Collation changes**")
		if scope := primaryTargetSizeScope(data.DeploymentDrift, ui.CodeSpan); scope != "" {
			fmt.Fprintf(sb, " (%s)", scope)
		}
		sb.WriteString(": these columns sort and compare under a new collation after the apply.\n")
		for _, g := range groups {
			writeCollationGroup(sb, g)
		}
		sb.WriteString("\n")
		return
	}
	writeCollapsedCollationChanges(sb, groups, primaryTargetSizeScope(data.DeploymentDrift, summaryCode))
}

// writeCollapsedCollationChanges renders a section with more moves than
// collationGroupsInlineLimit as one collapsed block whose summary counts the
// columns and tables. Moves a unique index covers are listed first, since
// those are the ones that can fail the apply; past collationGroupsShown the
// rest are counted rather than listed.
func writeCollapsedCollationChanges(sb *strings.Builder, groups []collationGroup, scope string) {
	columns, tables := collationTotals(groups)
	sb.WriteString("<details>\n<summary>🔤 <b>Collation changes</b>")
	if scope != "" {
		fmt.Fprintf(sb, " (%s)", scope)
	}
	fmt.Fprintf(sb, ": %d %s on %d %s sort and compare under a new collation after the apply</summary>\n\n",
		columns, pluralize("column", columns), tables, pluralize("table", tables))
	ordered := slices.Clone(groups)
	slices.SortStableFunc(ordered, func(a, b collationGroup) int {
		return cmp.Compare(a.listingRank(), b.listingRank())
	})
	listed := ordered[:min(len(ordered), collationGroupsShown)]
	for _, g := range listed {
		writeCollationGroup(sb, g)
	}
	if rest := ordered[len(listed):]; len(rest) > 0 {
		columns, tables := collationTotals(rest)
		fmt.Fprintf(sb, "- …and %d more %s on %d %s\n", columns, pluralize("column", columns), tables, pluralize("table", tables))
	}
	sb.WriteString("\n</details>\n\n")
}

// listingRank orders a collapsed section: moves a unique index covers first.
func (g collationGroup) listingRank() int {
	if len(g.unique) > 0 {
		return 0
	}
	return 1
}

// collationTotals counts the columns the groups move and the distinct tables
// they are on.
func collationTotals(groups []collationGroup) (columns, tables int) {
	seen := make(map[string]struct{})
	for _, g := range groups {
		columns += len(g.columns)
		seen[g.table] = struct{}{}
	}
	return columns, len(seen)
}

func writeCollationGroup(sb *strings.Builder, g collationGroup) {
	to := "the server's default collation"
	if g.to != "" {
		to = ui.CodeSpan(g.to)
	}
	fmt.Fprintf(sb, "- %s on %s: %s → %s\n", collationColumnList(g.columns), ui.CodeSpan(g.table), ui.CodeSpan(g.from), to)
	if g.to == "" {
		sb.WriteString("  - The statement leaves the collation to the server's default, which the plan could not read, so it cannot say how values will compare.\n")
	} else {
		writeComparisonLine(sb, g.caseChange, caseComparison)
		writeComparisonLine(sb, g.trailingSpaces, trailingSpaceComparison)
		writeMergeLine(sb, g)
	}
	shown := g.unique[:min(len(g.unique), collationColumnsShown)]
	for _, u := range shown {
		noun, collisionTarget := "unique index", "that index"
		if len(u.indexes) > 1 {
			noun, collisionTarget = "unique indexes", "one of them"
		}
		fmt.Fprintf(sb, "  - %s is in %s %s: the apply fails if two existing rows collide in %s under the new collation.\n",
			ui.CodeSpan(u.column), noun, strings.Join(inlineCodeList(u.indexes), ", "), collisionTarget)
	}
	if hidden := len(g.unique) - len(shown); hidden > 0 {
		fmt.Fprintf(sb, "  - …and %d more %s in unique indexes, where the apply fails if two existing rows collide under the new collation.\n",
			hidden, pluralize("column", hidden))
	}
}

// writeMergeLine says whether values that compare unequal now can start
// comparing equal for a reason the case and trailing space lines do not name.
// Collations also weigh accents and other characters differently, so only a
// move the engine knows cannot merge values says so; one that keeps both
// properties says that too, so a quiet line never reads as no change at all.
func writeMergeLine(sb *strings.Builder, g collationGroup) {
	keepsCaseAndSpaces := g.caseChange == engine.ComparisonUnchanged && g.trailingSpaces == engine.ComparisonUnchanged
	switch {
	case g.canMergeValues:
		sb.WriteString("  - Values that differ only by accents or other characters can start comparing equal.\n")
	case keepsCaseAndSpaces:
		sb.WriteString("  - Letter case and trailing spaces compare as before, and no values that compare unequal now start comparing equal.\n")
	}
}

// comparisonWording is how the section words one comparison property that a
// collation change moves.
type comparisonWording struct {
	becomesSensitive, becomesInsensitive, unknown string
}

var (
	caseComparison = comparisonWording{
		becomesSensitive:   "Comparisons become case-sensitive: `'abc'` and `'ABC'` stop comparing equal.",
		becomesInsensitive: "Comparisons become case-insensitive: `'abc'` and `'ABC'` start comparing equal.",
		unknown:            "The plan cannot read whether letter case is significant under the new collation.",
	}
	trailingSpaceComparison = comparisonWording{
		becomesSensitive:   "Trailing spaces become significant (NO PAD): `'abc'` and `'abc '` stop comparing equal.",
		becomesInsensitive: "Trailing spaces stop being significant (PAD SPACE): `'abc'` and `'abc '` start comparing equal.",
		unknown:            "The plan cannot read whether trailing spaces are significant under the new collation.",
	}
)

// writeComparisonLine renders one comparison property that moves, and nothing
// for one that does not.
func writeComparisonLine(sb *strings.Builder, change engine.ComparisonChange, wording comparisonWording) {
	var line string
	switch change {
	case engine.ComparisonUnchanged:
		return
	case engine.ComparisonBecomesSensitive:
		line = wording.becomesSensitive
	case engine.ComparisonBecomesInsensitive:
		line = wording.becomesInsensitive
	default:
		line = wording.unknown
	}
	fmt.Fprintf(sb, "  - %s\n", line)
}

func collationColumnList(columns []string) string {
	shown := columns[:min(len(columns), collationColumnsShown)]
	list := strings.Join(inlineCodeList(shown), ", ")
	if hidden := len(columns) - len(shown); hidden > 0 {
		list += fmt.Sprintf(" and %d more", hidden)
	}
	return list
}

// collationGroups merges the columns of each table that make the same move,
// in plan order. A table is qualified with its keyspace when more than one
// keyspace has collation changes.
func collationGroups(changes []KeyspaceChangeData) []collationGroup {
	keyspaces := 0
	for _, ks := range changes {
		if len(ks.CollationChanges) > 0 {
			keyspaces++
		}
	}
	var groups []collationGroup
	for _, ks := range changes {
		for _, c := range ks.CollationChanges {
			table := c.Table
			if keyspaces > 1 {
				table = ks.Keyspace + "." + c.Table
			}
			i := slices.IndexFunc(groups, func(g collationGroup) bool { return g.makesSameMove(table, c) })
			if i < 0 {
				groups = append(groups, collationGroup{
					table: table, from: c.From, to: c.To,
					caseChange: c.Case, trailingSpaces: c.TrailingSpaces, canMergeValues: c.CanMergeValues,
				})
				i = len(groups) - 1
			}
			groups[i].columns = append(groups[i].columns, c.Column)
			if len(c.UniqueIndexes) > 0 {
				groups[i].unique = append(groups[i].unique, uniqueColumn{column: c.Column, indexes: c.UniqueIndexes})
			}
		}
	}
	return groups
}
