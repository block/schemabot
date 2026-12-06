package webhook

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/storage"
)

func TestActorFromCaller(t *testing.T) {
	assert.Equal(t, "morgo", actorFromCaller("github:morgo@block/example#11890"), "extract the username from the structured caller")
	assert.Equal(t, "", actorFromCaller("morgo"), "an unrecognised caller yields no actor")
	assert.Equal(t, "", actorFromCaller(""), "empty caller yields no actor")
	assert.Equal(t, "", actorFromCaller("github:"), "missing @ yields no actor")
	assert.Equal(t, "alice_acme", actorFromCaller("github:alice_acme@block/example#1"), "an Enterprise Managed User login keeps its shortcode")
	assert.Equal(t, "dependabot[bot]", actorFromCaller("github:dependabot[bot]@block/example#1"), "an app account keeps its [bot] suffix")
	assert.Equal(t, "", actorFromCaller("github:alice\n\n## Forged status\ntext@block/example#1"), "a username carrying markup yields no actor")
	assert.Equal(t, "", actorFromCaller("github:alice*bold*@block/example#1"), "a username carrying emphasis yields no actor")
	assert.Equal(t, "", actorFromCaller("github:"+strings.Repeat("a", 40)+"@block/example#1"), "a username longer than GitHub allows yields no actor")
}

// formatGitHubCaller and actorFromCaller are inverses: the actor round-trips.
func TestGitHubCallerRoundTrip(t *testing.T) {
	assert.Equal(t, "morgo", actorFromCaller(formatGitHubCaller("morgo", "block/example", 11890)))
	assert.True(t, callerIsPRCommand(formatGitHubCaller("alice_acme", "block/example", 7), "block/example", 7), "an Enterprise Managed User's command is recognised as one on the PR")
}

// The Change column names who drove the apply as plain text, without the
// machine, and a caller cannot break the table or open a code span there.
func TestMergeGateNoteNamesThePersonAsPlainText(t *testing.T) {
	note := func(requestedBy string) string {
		return mergeGateNote(&storage.MergeGateRequest{
			DatabaseName: "orders", Environment: "staging", ApplyIdentifier: "apply-1", RequestedBy: requestedBy,
		})
	}

	assert.Equal(t, "re-planned: schema for orders in staging changed (apply apply-1 by armand from the CLI)",
		note("cli:armand@workstation-7.example.local"))
	assert.Equal(t, "re-planned: schema for orders in staging changed (apply apply-1 by octocat)",
		note("github:octocat@acme/shop#42"))
	assert.Equal(t, "re-planned: schema for orders in staging changed (apply apply-1)", note(""))
	assert.Equal(t, "re-planned: schema for orders in staging changed (apply apply-1 by a'b c / d from the CLI)",
		note("cli:a`b\nc | d@host"))

	// A long name is clamped as the PR comments clamp it, so the cell still
	// says the CLI and stays inside the column.
	long := note("cli:" + strings.Repeat("x", 500) + "@host")
	assert.LessOrEqual(t, len([]rune(long)), maxDriftSummaryLen)
	assert.True(t, strings.HasSuffix(long, "… from the CLI)"), long)
}
