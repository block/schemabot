package templates

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// The unlock confirmation names the changes the holding PR still has on the
// database, one per environment, as this PR's when the unlock was issued on
// the holder and by number when it was issued elsewhere, and calls the
// database free only when no change is left for other PRs to undo. When the
// holder's merge state could not be read, it does not claim the holder has
// not merged.
func TestRenderUnlockSuccessNamesTheHoldersAppliedChange(t *testing.T) {
	assert.Contains(t, RenderUnlockSuccess("testapp", "", "octocat", nil), "\nThe database is now available for schema changes.\n")

	staging := []StandingApply{{ApplyID: "apply-a1b2", Environment: "staging"}}
	thisPR := RenderUnlockSuccess("testapp", "", "octocat", &UnlockedAppliedChange{Applies: staging, HolderPR: 171, ThisPR: true})
	assert.Contains(t, thisPR, "\n⚠️ This PR applied `apply-a1b2` in staging to this database. Until it merges, other PRs plan to undo that change, so merge it before another PR applies here.\n")
	assert.NotContains(t, thisPR, "now available")

	other := RenderUnlockSuccess("testapp", "", "octocat", &UnlockedAppliedChange{Applies: staging, HolderPR: 171})
	assert.Contains(t, other, "\n⚠️ #171 applied `apply-a1b2` in staging to this database. Until #171 merges, other PRs plan to undo that change, so merge #171 before another PR applies here.\n")

	both := RenderUnlockSuccess("testapp", "", "octocat", &UnlockedAppliedChange{
		Applies:  []StandingApply{{ApplyID: "apply-c3d4", Environment: "production"}, {ApplyID: "apply-a1b2", Environment: "staging"}},
		HolderPR: 171, ThisPR: true,
	})
	assert.Contains(t, both, "\n⚠️ This PR applied `apply-c3d4` in production and `apply-a1b2` in staging to this database. Until it merges, other PRs plan to undo those changes, so merge it before another PR applies here.\n")

	unknown := RenderUnlockSuccess("testapp", "", "octocat", &UnlockedAppliedChange{Applies: staging, HolderPR: 171, ThisPR: true, MergeUnknown: true})
	assert.Contains(t, unknown, "\n⚠️ This PR applied `apply-a1b2` in staging to this database. If it has not merged, other PRs plan to undo that change until it does, so merge it before another PR applies here.\n")

	kept := RenderUnlockSuccess("testapp", "", "octocat", &UnlockedAppliedChange{
		Applies: []StandingApply{{ApplyID: "apply-a1b2", Environment: "staging", RollbackKept: true}}, HolderPR: 171, ThisPR: true,
	})
	assert.Contains(t, kept, "\n⚠️ This PR applied `apply-a1b2` in staging (its rollback kept the PostgreSQL types it changed) to this database. Until it merges, other PRs plan to undo that change, so merge it before another PR applies here.\n")

	unchecked := RenderUnlockSuccess("testapp", "", "octocat", &UnlockedAppliedChange{
		Applies: []StandingApply{{ApplyID: "apply-a1b2", Environment: "staging", RollbackUnchecked: true}}, HolderPR: 171, ThisPR: true,
	})
	assert.Contains(t, unchecked, "\n⚠️ This PR applied `apply-a1b2` in staging (SchemaBot could not read what its rollback kept) to this database.")
}
