package spirit

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/pendingdrops"
)

// The quarantine log's reasons are the engine's, so a reason the log records
// reaches every operator surface unchanged.
func TestPendingDropReasonsAreTheEngines(t *testing.T) {
	assert.Equal(t, engine.PendingDropReasonDrop, pendingdrops.ReasonDrop)
	assert.Equal(t, engine.PendingDropReasonCancel, pendingdrops.ReasonCancel)
}

// Each refusal a restore or drop returns reaches the caller as the engine
// refusal that says the same thing, with its cause kept for the logs. Any
// other error is returned as it is.
func TestQuarantineRefusalWrapsEachCauseInItsEngineRefusal(t *testing.T) {
	for _, r := range quarantineRefusals {
		cause := fmt.Errorf("drop 20261203140509_shop_refunds: %w", r.cause)
		err := quarantineRefusal(cause)
		assert.ErrorIs(t, err, r.refusal, r.cause.Error())
		assert.ErrorIs(t, err, r.cause, r.cause.Error())
	}
	other := errors.New("connection reset")
	assert.Same(t, other, quarantineRefusal(other))
}
