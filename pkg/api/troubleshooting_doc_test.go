package api

import (
	"fmt"
	"os"
	"strings"
	"testing"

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
			fmt.Sprintf("after about %d minute (`storage.ApplyLeaseStaleAfter`)", int(storage.ApplyLeaseStaleAfter.Minutes())),
			fmt.Sprintf("once it has waited %d minutes (`api.OperatorStuckPendingApplyThreshold`)", int(OperatorStuckPendingApplyThreshold.Minutes())),
			fmt.Sprintf("written no task progress to storage for %d minutes (`storage.ApplyDriveStallAfter`)", int(storage.ApplyDriveStallAfter.Minutes())),
		} {
			assert.Truef(t, strings.Contains(doc, want), "docs/troubleshooting.md must contain %q", want)
		}
	})

	t.Run("quoted log lines exist", func(t *testing.T) {
		operator, err := os.ReadFile("operator.go")
		require.NoError(t, err)
		for _, line := range []string{
			"operator: claimed apply",
			"operator: failed to resume apply",
			"operator: drive has mirrored no task progress for the full stall window",
		} {
			assert.Truef(t, strings.Contains(doc, "`"+line), "docs/troubleshooting.md no longer quotes %q", line)
			assert.Truef(t, strings.Contains(string(operator), `"`+line), "operator.go no longer logs %q", line)
		}
	})
}
