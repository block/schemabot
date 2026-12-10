package webhook

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/engine"
)

// The drift preview of the other deployments draws each plan's notes from the
// members' own plans. While an apply holds the database, the preview omits the
// invalid-index rebuild note the primary plan was cleared of, so a comment never
// hides it on the primary and shows it on another deployment, and members that
// differ only by that note are one plan again. Other notes stay.
func TestDeploymentPlanGroups_OmitInvalidIndexRebuildNoteWhileAnApplyRuns(t *testing.T) {
	const keep = "Takes a lock on the table."
	rebuild := engine.InvalidIndexRebuildNoteHeading("`public`.`idx_users_email`") + "\nOnce no build is running on it, the apply drops the invalid copy and builds it again."
	email := "ALTER TABLE users ADD COLUMN email VARCHAR(255)"
	rollup := func() api.PlanRollup {
		withNote := plannedMember("primary", "testapp_2", email)
		withNote.ChangeSet.Changes[0].TableChanges[0].Notes = []string{rebuild, keep}
		withOtherNote := plannedMember("primary", "testapp_3", email)
		withOtherNote.ChangeSet.Changes[0].TableChanges[0].Notes = []string{keep}
		return api.PlanRollup{
			Clean:    true,
			Planning: api.PlanIndependent,
			Entries:  []api.DeploymentRollupEntry{plannedMember("primary", "testapp_1", email), withNote, withOtherNote},
		}
	}

	shown := deploymentPlanGroups(rollup())
	require.Len(t, shown, 3)
	assert.Equal(t, []string{rebuild, keep}, shown[1].Changes[0].Notes[email])

	original := rollup()
	cleared := original.WithoutInvalidIndexRebuildNotes()
	groups := deploymentPlanGroups(cleared)
	require.Len(t, groups, 2)
	assert.Equal(t, [][]string{{"primary/testapp_1"}, {"primary/testapp_2", "primary/testapp_3"}}, groupMembers(groups))
	assert.Empty(t, groups[0].Changes[0].Notes)
	assert.Equal(t, []string{keep}, groups[1].Changes[0].Notes[email])
	assert.Equal(t, []string{rebuild, keep}, original.Entries[1].ChangeSet.Changes[0].TableChanges[0].Notes, "the member plan the rollup was built from keeps its note")
}
