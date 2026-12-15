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
// the collapsed apply details, naming when the copy expires and the drop ID
// to restore it by. A copy whose expiry or drop ID is unknown leaves that part
// out, and a table with no kept copy gets no line.
func TestSummaryNotesTheCopyOfADroppedTable(t *testing.T) {
	expires := time.Date(2026, 12, 22, 9, 0, 0, 0, time.UTC)
	assert.Equal(t, "_Kept in quarantine until 2026-12-22 09:00 UTC (`drop-3e9b0c7d21a4f586`)._\n",
		quarantineNote(&QuarantinedCopy{DropID: "drop-3e9b0c7d21a4f586", ExpiresAt: expires}))
	assert.Equal(t, "_Kept in quarantine (`drop-3e9b0c7d21a4f586`)._\n",
		quarantineNote(&QuarantinedCopy{DropID: "drop-3e9b0c7d21a4f586"}))
	assert.Equal(t, "_Kept in quarantine until 2026-12-22 09:00 UTC._\n",
		quarantineNote(&QuarantinedCopy{ExpiresAt: expires}))
	assert.Empty(t, quarantineNote(nil))

	tables := []TableProgressData{
		{Namespace: "testapp", TableName: "orders", DDL: "ALTER TABLE `orders` ADD COLUMN `note` TEXT", Status: state.Task.Completed},
		{Namespace: "testapp", TableName: "legacy_sessions", DDL: "DROP TABLE `legacy_sessions`", ChangeType: "drop", Status: state.Task.Completed,
			Quarantine: &QuarantinedCopy{DropID: "drop-3e9b0c7d21a4f586", ExpiresAt: expires}},
	}
	out := RenderApplySummaryComment(sampleSummaryData(state.Apply.Completed, tables))
	details := out[indexOrFail(t, out, "<details>"):indexOrFail(t, out, "</details>")]
	assert.Contains(t, details, "DROP TABLE `legacy_sessions`;\n```\n_Kept in quarantine until 2026-12-22 09:00 UTC (`drop-3e9b0c7d21a4f586`)._\n")
	assert.Equal(t, 1, strings.Count(out, "Kept in quarantine"), "only the dropped table gets the line")
}

func indexOrFail(t *testing.T, s, sub string) int {
	t.Helper()
	i := strings.Index(s, sub)
	require.GreaterOrEqual(t, i, 0, "%q not found", sub)
	return i
}
