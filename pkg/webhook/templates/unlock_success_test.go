package templates

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// The unlock confirmation names the change the holding PR applied, as this
// PR's when the unlock was issued on the holder and by number when it was
// issued elsewhere, and calls the database free only when no change is left
// for other PRs to undo.
func TestRenderUnlockSuccessNamesTheHoldersAppliedChange(t *testing.T) {
	assert.Contains(t, RenderUnlockSuccess("testapp", "", "octocat", nil), "\nThe database is now available for schema changes.\n")

	thisPR := RenderUnlockSuccess("testapp", "", "octocat", &UnlockedAppliedChange{ApplyID: "apply-a1b2", HolderPR: 171, ThisPR: true})
	assert.Contains(t, thisPR, "\n⚠️ This PR applied `apply-a1b2` to this database. Until it merges, other PRs plan to undo that change, so merge it before another PR applies here.\n")
	assert.NotContains(t, thisPR, "now available")

	other := RenderUnlockSuccess("testapp", "", "octocat", &UnlockedAppliedChange{ApplyID: "apply-a1b2", HolderPR: 171})
	assert.Contains(t, other, "\n⚠️ #171 applied `apply-a1b2` to this database. Until #171 merges, other PRs plan to undo that change, so merge #171 before another PR applies here.\n")
}
