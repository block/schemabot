package webhook

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/api"
)

// The reply to a start refused over an expired checkpoint says SchemaBot is
// cancelling the change and names the apply comment for the environment, with
// the tenant when the deployment serves several.
func TestCheckpointExpiredMessage(t *testing.T) {
	expiredAt := time.Date(2026, 3, 22, 14, 19, 0, 0, time.UTC)

	assert.Equal(t,
		"It can no longer resume. Its checkpoint expired at Sun, Mar 22, 14:19 UTC, so SchemaBot is cancelling it. Once it reads cancelled, comment `schemabot apply -e staging` to begin the row copy over.",
		checkpointExpiredMessage(&api.CheckpointExpiredError{ExpiredAt: expiredAt}, "staging", ""))
	assert.Equal(t,
		"It can no longer resume. Its checkpoint expired, so SchemaBot is cancelling it. Once it reads cancelled, comment `schemabot apply -e production --tenant payments` to begin the row copy over.",
		checkpointExpiredMessage(&api.CheckpointExpiredError{}, "production", "payments"))
}
