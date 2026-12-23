package templates

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// A fork deleted after its PR was opened has no name to show, so the
// comments say so instead of naming an empty fork.
func TestForkPRCommentsNameADeletedFork(t *testing.T) {
	data := ForkPRData{Author: "stranger"}
	want := "This PR comes from a fork that has since been deleted, and @stranger is not an owner, member, or collaborator of this repository."
	assert.Contains(t, RenderAutoPlanNotRunForFork(data), want)
	assert.Contains(t, RenderApplyBlockedForkPR("staging", "octocat", data), want)
	assert.NotContains(t, RenderAutoPlanNotRunForFork(data), "``")
}
