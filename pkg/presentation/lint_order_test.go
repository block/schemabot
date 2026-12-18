package presentation

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
)

// Findings merged from many targets arrive in whatever order the targets
// finished planning. Every arrival order lists them the same way: by table,
// then column, linter and message.
func TestCompareLintFindings_EveryArrivalOrderListsTheSame(t *testing.T) {
	want := []LintFindingKey{
		{Table: "entries", Column: "memo", Linter: "allow_charset", Message: "Character set `latin1` is not allowed"},
		{Table: "entries", Column: "memo", Linter: "allow_charset", Message: "Character set `utf8mb3` is not allowed"},
		{Table: "entries", Column: "memo", Linter: "has_float", Message: "Column `memo` uses FLOAT"},
		{Table: "entries", Column: "posted_at", Linter: "allow_charset", Message: "Character set `utf8mb3` is not allowed"},
		{Table: "invoices", Column: "", Linter: "primary_key", Message: "Table `invoices` has no primary key"},
	}
	for _, arrival := range [][]int{{4, 3, 2, 1, 0}, {2, 0, 4, 1, 3}, {1, 0, 3, 2, 4}} {
		got := make([]LintFindingKey, len(arrival))
		for i, at := range arrival {
			got[i] = want[at]
		}
		slices.SortStableFunc(got, CompareLintFindings)
		assert.Equal(t, want, got, "arrival order %v", arrival)
	}
}
