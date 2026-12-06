package templates

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// The waiting note names the command, and its environment when the command
// named one, so a PR with commands for several environments shows which one
// is waiting.
func TestRenderCommandWaitingForQuotaReset(t *testing.T) {
	assert.Equal(t,
		"ℹ️ `apply` for `production` is waiting: SchemaBot is holding back its remaining GitHub API quota for check runs. It will retry after the quota resets at 15:05 UTC, so there is nothing to do.",
		RenderCommandWaitingForQuotaReset("apply", "production", "15:05 UTC"))
	assert.Equal(t,
		"ℹ️ `plan` is waiting: SchemaBot is holding back its remaining GitHub API quota for check runs. It will retry after the quota resets at 15:05 UTC, so there is nothing to do.",
		RenderCommandWaitingForQuotaReset("plan", "", "15:05 UTC"))
}
