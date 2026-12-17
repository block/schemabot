package templates

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/state"
)

// A dropped table whose rows were kept gets one line under its statement, in
// the collapsed apply details, naming when the copy expires and the command
// that restores it. What the line cannot name, the expiry or the drop ID, it
// sends the reader to the pending drops list for, and a table with no kept
// copy gets no line.
func TestSummaryNotesTheCopyOfADroppedTable(t *testing.T) {
	expires := time.Date(2026, 12, 22, 9, 0, 0, 0, time.UTC)
	assert.Equal(t, "_Kept in quarantine until 2026-12-22 09:00 UTC. Restore it with `schemabot pending-drops restore drop-3e9b0c7d21a4f586 -e staging`._\n",
		quarantineNote(&QuarantinedCopy{DropID: "drop-3e9b0c7d21a4f586", ExpiresAt: expires, Environment: "staging"}))
	assert.Equal(t, "_Kept in quarantine. Restore it with `schemabot pending-drops restore drop-3e9b0c7d21a4f586 -e staging`, and find its expiry with `schemabot pending-drops -e staging`._\n",
		quarantineNote(&QuarantinedCopy{DropID: "drop-3e9b0c7d21a4f586", Environment: "staging"}))
	assert.Equal(t, "_Kept in quarantine until 2026-12-22 09:00 UTC. Find its drop ID with `schemabot pending-drops -e staging`._\n",
		quarantineNote(&QuarantinedCopy{ExpiresAt: expires, Environment: "staging"}))
	assert.Equal(t, "_Kept in quarantine. Find its drop ID and expiry with `schemabot pending-drops`._\n",
		quarantineNote(&QuarantinedCopy{}))
	assert.Empty(t, quarantineNote(nil))

	tables := []TableProgressData{
		{Namespace: "testapp", TableName: "orders", DDL: "ALTER TABLE `orders` ADD COLUMN `note` TEXT", Status: state.Task.Completed},
		{Namespace: "testapp", TableName: "legacy_sessions", DDL: "DROP TABLE `legacy_sessions`", ChangeType: "drop", Status: state.Task.Completed,
			Quarantine: &QuarantinedCopy{DropID: "drop-3e9b0c7d21a4f586", ExpiresAt: expires, Environment: "staging"}},
	}
	out := RenderApplySummaryComment(sampleSummaryData(state.Apply.Completed, tables))
	details := out[indexOrFail(t, out, "<details>"):indexOrFail(t, out, "</details>")]
	assert.Contains(t, details, "DROP TABLE `legacy_sessions`;\n```\n_Kept in quarantine until 2026-12-22 09:00 UTC. Restore it with `schemabot pending-drops restore drop-3e9b0c7d21a4f586 -e staging`._\n")
	assert.Equal(t, 1, strings.Count(out, "Kept in quarantine"), "only the dropped table gets the line")
}

func indexOrFail(t *testing.T, s, sub string) int {
	t.Helper()
	i := strings.Index(s, sub)
	require.GreaterOrEqual(t, i, 0, "%q not found", sub)
	return i
}
