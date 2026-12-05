package presentation

import (
	"fmt"
	"strings"
)

// BeingAppliedClause is the clause that ends a plan summary when running
// applies are already making some of the plan's table changes, beginning with
// a space so it follows the summary's counts. It speaks only about the plan's
// table changes, the DDL statements the plan lists, so it never claims
// coverage of the VSchema changes and finalizes the same summary also counts.
// The counts before it stay the plan's own (UX-6) and the clause says how many
// of the table changes are in flight. appliedBy names the apply or applies
// making them, already written for the surface. Empty when no table change is
// being applied.
func BeingAppliedClause(covered, total int, appliedBy []string) string {
	if covered == 0 || total == 0 {
		return ""
	}
	noun := "table changes"
	if total == 1 {
		noun = "table change"
	}
	return fmt.Sprintf(" (%d of %d %s being applied by %s)", covered, total, noun, strings.Join(appliedBy, ", "))
}
