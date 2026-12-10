package presentation

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// The state of the running apply reads as the registry's lower-case label, a
// blank state reads as in progress, and a state the registry does not know
// reads as itself.
func TestRunningApplyStateText(t *testing.T) {
	assert.Equal(t, "running", RunningApplyStateText("running"))
	assert.Equal(t, "waiting for cutover", RunningApplyStateText("STATE_WAITING_FOR_CUTOVER"))
	assert.Equal(t, "in progress", RunningApplyStateText(""))
	assert.Equal(t, "in progress", RunningApplyStateText("  \t"))
	assert.Equal(t, "no such state", RunningApplyStateText("No Such State"))
}

// The origin names the pull request an apply came from, "this PR" for the one
// the surface is on, and nothing for an apply with none or a repository that is
// not an owner/name.
func TestRunningApplyOrigin(t *testing.T) {
	plain := func(repo string, pr int) string { return repo + "#" + string(rune('0'+pr%10)) }

	assert.Equal(t, " from block/x#2", RunningApplyOrigin("block/x", 482, false, plain))
	assert.Equal(t, " from this PR", RunningApplyOrigin("block/x", 482, true, plain))
	assert.Empty(t, RunningApplyOrigin("", 0, false, plain))
	assert.Empty(t, RunningApplyOrigin("block/x](http://evil)", 9, false, plain))
}

// The clause names the environment only when a surface passes one.
func TestRunningApplyClause(t *testing.T) {
	assert.Equal(t, "apply-1 from block/x#2, which is still running on this database",
		RunningApplyClause("apply-1", " from block/x#2", "running", ""))
	assert.Equal(t, "apply-1, which is still in progress on this database in staging",
		RunningApplyClause("apply-1", "", "in progress", "staging"))
}
