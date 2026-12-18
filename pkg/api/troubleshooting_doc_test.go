package api

import (
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/storage"
)

// TestTroubleshootingDocMatchesCode fails when a value or log line that
// docs/troubleshooting.md quotes changes in code, so an operator deciding
// whether an apply is stuck never reads a stale number or searches for a log
// line that no longer exists. Update the guide, not this test, when it fails.
func TestTroubleshootingDocMatchesCode(t *testing.T) {
	raw, err := os.ReadFile("../../docs/troubleshooting.md")
	require.NoError(t, err)
	doc := strings.Join(strings.Fields(string(raw)), " ") // undo the guide's line wrapping

	t.Run("quoted durations", func(t *testing.T) {
		for _, want := range []string{
			"after about " + minutes(t, storage.ApplyLeaseStaleAfter) + " (`storage.ApplyLeaseStaleAfter`)",
			"once it has waited " + minutes(t, OperatorStuckPendingApplyThreshold) + " (`api.OperatorStuckPendingApplyThreshold`)",
			"written no task progress to storage for " + minutes(t, storage.ApplyDriveStallAfter) + " (`storage.ApplyDriveStallAfter`)",
		} {
			assert.Truef(t, strings.Contains(doc, want), "docs/troubleshooting.md must contain %q", want)
		}
	})

	t.Run("quoted log lines exist", func(t *testing.T) {
		operator, err := os.ReadFile("operator.go")
		require.NoError(t, err)
		// quoted is what the guide tells operators to search for; logged is
		// the whole message in operator.go, so a different message that only
		// starts the same way does not count.
		for _, line := range []struct{ quoted, logged string }{
			{"operator: claimed apply", "operator: claimed apply"},
			{"operator: failed to resume apply", "operator: failed to resume apply"},
			{
				"operator: drive has mirrored no task progress for the full stall window",
				"operator: drive has mirrored no task progress for the full stall window while its heartbeat stayed fresh; the run will be cancelled so the operation can be re-claimed",
			},
		} {
			assert.Truef(t, strings.Contains(doc, "`"+line.quoted+"`"), "docs/troubleshooting.md no longer quotes %q", line.quoted)
			assert.Truef(t, strings.Contains(string(operator), `"`+line.logged+`"`), "operator.go no longer logs %q", line.logged)
		}
	})
}

// minutes writes d the way the guide does, such as "1 minute" or
// "15 minutes". The guide quotes whole minutes, so a duration that is not one
// fails here and the guide's wording has to change with it.
func minutes(t *testing.T, d time.Duration) string {
	t.Helper()
	require.Zerof(t, d%time.Minute, "%s is not a whole number of minutes; reword docs/troubleshooting.md and this test", d)
	if d == time.Minute {
		return "1 minute"
	}
	return fmt.Sprintf("%d minutes", d/time.Minute)
}
