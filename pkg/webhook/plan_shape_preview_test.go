package webhook

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
)

// A database split across many schemas renders the same PR comment through
// the replay as the webhook renders from its targets' own plans, whatever
// shape the split takes. Each lint finding is listed once and names the
// schemas that raised it: every schema of every target when all of them did,
// and only those of the targets that raised it otherwise.
func TestPlanShapes_ReplayMatchesWebhookAndListsEachFindingOnce(t *testing.T) {
	findings := map[string]struct{ line, message string }{
		"ledger": {
			line:    "1. `audit_events` in all 8 schemas: Character set `utf8mb3` given for column `user_agent` is not allowed\n",
			message: "given for column `user_agent`",
		},
		"storefront": {
			line:    "1. `carts`: Character set `utf8mb3` given for column `gift_note` is not allowed\n",
			message: "given for column `gift_note`",
		},
		"quotes": {
			line: "1. `estimates` in schemas `quotes_5`, `quotes_6`, `quotes_7`, `quotes_8`, `quotes_9`, `quotes_10`, `quotes_11`, `quotes_12` " +
				"on targets `us/quotes-002`, `us/quotes-003`: Index `estimates_series` should be made invisible",
			message: "should be made invisible",
		},
		"rewards": {
			line:    "1. `reward_tiers`: Character set `utf8mb3` given for column `user_agent` is not allowed\n",
			message: "given for column `user_agent`",
		},
	}
	shapes := PlanShapes()
	require.Len(t, shapes, len(findings))
	for _, shape := range shapes {
		t.Run(shape.Database, func(t *testing.T) {
			want, ok := findings[shape.Database]
			require.True(t, ok, "no expected finding for shape %s", shape.Database)
			webhook, _, replay := replayRoundTrip(t, shape.diffs, api.PlanIndependent)
			assert.Equal(t, webhook, replay)
			assert.Contains(t, webhook, want.line)
			assert.Equal(t, 1, strings.Count(webhook, want.message), "the finding is listed once:\n%s", webhook)
		})
	}
}
