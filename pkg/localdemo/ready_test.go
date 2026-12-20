package localdemo

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

// A sample that never answers is reported with how long setup waited, the
// last specific probe failure, and where to read why, as sentences with the
// cause before the next step.
func TestNotReadyNamesTheWaitTheCauseAndTheNextStep(t *testing.T) {
	refused := errors.New("dial tcp 127.0.0.1:3307: connect: connection refused")
	last := laterCause(laterCause(nil, refused), context.DeadlineExceeded)
	assert.Same(t, refused, last)

	err := notReady(t.Context(), "schemabot-sample", sampleStartupTimeout, last)
	assert.Equal(t, "the sample schemabot-sample did not answer within 90 seconds. "+
		"Its last check failed (dial tcp 127.0.0.1:3307: connect: connection refused). "+
		"Read why with docker logs schemabot-sample, then run schemabot init --sample again", err.Error())
	assert.ErrorIs(t, err, refused)

	assert.Contains(t, notReady(t.Context(), "schemabot-vitess", 5*time.Minute, refused).Error(), "within 5 minutes.")
}

// When the caller stops setup, the error says so rather than blaming the sample.
func TestNotReadyReportsAStoppedSetup(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := notReady(ctx, "schemabot-sample", sampleStartupTimeout, errors.New("connection refused"))
	assert.Equal(t, "setup stopped while waiting for the sample schemabot-sample (context canceled)", err.Error())
	assert.ErrorIs(t, err, context.Canceled)
}
