package api

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/state"
)

// A driver's claim names the work it will drive, so the claims of a
// multi-deployment apply can be told apart in its log, and reads the same
// whether the drive is the apply's first or one that follows a failure. The
// operations of a sharded target share one deployment, so their claims also
// name the operation key that tells the shards apart.
func TestApplyClaimMessage(t *testing.T) {
	assert.Equal(t, "Driver 3 claimed the apply (apply state running)",
		applyClaimMessage(3, "running", 0, "us-west", ""))
	assert.Equal(t, "Driver 3 claimed deployment us-west (apply state running)",
		applyClaimMessage(3, "running", 42, "us-west", ""))
	assert.Equal(t, "Driver 3 claimed operation commerce/-80/users on deployment commerce-deployment (apply state running)",
		applyClaimMessage(3, "running", 42, "commerce-deployment", "commerce/-80/users"))
	assert.Equal(t, "Driver 4 claimed operation commerce/80-/users on deployment commerce-deployment (apply state running)",
		applyClaimMessage(4, "running", 43, "commerce-deployment", "commerce/80-/users"))
}

// A projected transition into a failure, or into a pause for a retry, names
// its cause in the apply's log. Any other transition keeps the bare line, even
// while the apply still carries an earlier message.
func TestDerivedStateLogMessageNamesTheCause(t *testing.T) {
	const cause = "deployment data-plane paused for retry: Error 1226 (42000): User 'ddl' has exceeded the 'max_user_connections' resource"
	assert.Equal(t, "Apply state derived from its 128 operation row(s): failed_retryable. Cause: "+cause,
		derivedStateLogMessage(128, state.Apply.FailedRetryable, cause))
	assert.Equal(t, "Apply state derived from its 2 operation row(s): failed. Cause: deployment eu failed: duplicate entry",
		derivedStateLogMessage(2, state.Apply.Failed, "deployment eu failed: duplicate entry"))
	assert.Equal(t, "Apply state derived from its 128 operation row(s): running",
		derivedStateLogMessage(128, state.Apply.Running, cause))
	assert.Equal(t, "Apply state derived from its 128 operation row(s): failed_retryable",
		derivedStateLogMessage(128, state.Apply.FailedRetryable, ""))
}
