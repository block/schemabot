package commands

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/webhook"
)

// The CLI plan of a database split across many schemas lists each lint
// finding once and names the schemas that raised it, the way the PR comment
// does for the same plan.
func TestWritePlanBody_PlanShapesListEachFindingOnce(t *testing.T) {
	findings := map[string][]string{
		"ledger": {
			"  • audit_events in all 8 schemas: Character set `utf8mb3` given for column `user_agent` is not allowed\n",
			"  • write_audit_events in all 8 schemas: Character set `utf8mb3` given for column `user_agent` is not allowed\n",
		},
		"storefront": {"  • carts: Character set `utf8mb3` given for column `gift_note` is not allowed\n"},
		"quotes": {"  • estimates in schemas quotes_5, quotes_6, quotes_7, quotes_8, quotes_9, quotes_10, quotes_11, quotes_12 " +
			"on targets us/quotes-002, us/quotes-003: Index `estimates_series` on columns (`quote_id`) should be made invisible"},
		"rewards": {"  • reward_tiers: Character set `utf8mb3` given for column `user_agent` is not allowed\n"},
	}
	shapes := webhook.PlanShapes()
	require.Len(t, shapes, len(findings))
	for _, shape := range shapes {
		t.Run(shape.Database, func(t *testing.T) {
			want, ok := findings[shape.Database]
			require.True(t, ok, "no expected finding for shape %s", shape.Database)
			out := stripAnsi(captureStdout(func() { writePlanBody(shape.Plan, "", false) }))
			header := fmt.Sprintf("Lint Warnings (%d):\n", len(want))
			start := strings.Index(out, header)
			require.GreaterOrEqual(t, start, 0, "no %q in:\n%s", header, out)
			section := out[start+len(header):]
			last := 0
			for _, line := range want {
				at := strings.Index(section, line)
				require.GreaterOrEqual(t, at, last, "%q missing or out of order in:\n%s", line, section)
				last = at + len(line)
			}
			assert.Equal(t, len(want), strings.Count(out, "  • "), "%s", out)
		})
	}
}
