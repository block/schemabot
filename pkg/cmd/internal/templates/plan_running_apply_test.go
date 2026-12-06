package templates

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/apitypes"
)

// The notice below a plan names the apply, the pull request it came from, its
// state, that an apply of the plan is refused until it ends, and the command
// that watches it in the plan's own environment. A repository that is not an
// owner/name is left out, and a plan that names no running apply has no notice.
func TestRunningApplyNoticeText(t *testing.T) {
	const refused = " on this database. Applying this plan is refused until it finishes. Watch it: schemabot progress apply-1f64c5fbf68b4792 -e development"
	running := func(state, repo string, pr int) *apitypes.RunningApplyResponse {
		return &apitypes.RunningApplyResponse{ApplyID: "apply-1f64c5fbf68b4792", State: state, Repository: repo, PullRequest: pr}
	}

	assert.Equal(t, "⏳ apply-1f64c5fbf68b4792 from block/x#482 is still running"+refused,
		RunningApplyNoticeText(running("running", "block/x", 482), "development"))
	assert.Equal(t, "⏳ apply-1f64c5fbf68b4792 is still waiting for cutover"+refused,
		RunningApplyNoticeText(running("STATE_WAITING_FOR_CUTOVER", "", 0), "development"))
	assert.Equal(t, "⏳ apply-1f64c5fbf68b4792 is still in progress"+refused,
		RunningApplyNoticeText(running("", "block/x\x1b[2J", 9), "development"))
	assert.Empty(t, RunningApplyNoticeText(nil, "development"))
	assert.Empty(t, RunningApplyNoticeText(&apitypes.RunningApplyResponse{State: "running"}, "development"))
}
