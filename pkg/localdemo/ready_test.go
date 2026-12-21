package localdemo

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

// A sample that never answers is reported with how long setup waited, the
// last specific probe failure, and where to read why, as sentences with the
// cause before the next step.
func TestNotReadyNamesTheWaitTheCauseAndTheNextStep(t *testing.T) {
	refused := errors.New("dial tcp 127.0.0.1:3307: connect: connection refused")

	err := notReady(t.Context(), "schemabot-sample", sampleStartupTimeout, refused)
	assert.Equal(t, "the sample schemabot-sample did not answer within 90 seconds. "+
		"Its last check failed (dial tcp 127.0.0.1:3307: connect: connection refused). "+
		"Read why with docker logs schemabot-sample, then run the same schemabot init --sample command again", err.Error())
	assert.ErrorIs(t, err, refused)

	assert.Contains(t, notReady(t.Context(), "schemabot-vitess", 5*time.Minute, refused).Error(), "within 5 minutes.")
}

// A probe that fails while the wait is still running is the newest cause. Once
// the wait has ended, the probe it cut short (a docker exec killed mid-command
// or a query that hit the deadline) keeps the earlier, specific failure.
func TestLaterCauseKeepsTheLastFailureTheDeadlineDidNotCause(t *testing.T) {
	refused := errors.New("dial tcp 127.0.0.1:3307: connect: connection refused")
	starting := errors.New("the database system is starting up")
	killed := errors.New("signal: killed")

	assert.Same(t, refused, laterCause(t.Context(), nil, refused))
	assert.Same(t, starting, laterCause(t.Context(), refused, starting))

	ended, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()
	assert.Same(t, refused, laterCause(ended, refused, killed))
	assert.Same(t, refused, laterCause(ended, refused, context.DeadlineExceeded))
	assert.Same(t, killed, laterCause(ended, nil, killed))
}

// When the caller stops setup, the error says so rather than blaming the sample.
func TestNotReadyReportsAStoppedSetup(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := notReady(ctx, "schemabot-sample", sampleStartupTimeout, errors.New("connection refused"))
	assert.Equal(t, "setup stopped while waiting for the sample schemabot-sample (context canceled)", err.Error())
	assert.ErrorIs(t, err, context.Canceled)
}

// A Vitess sample whose health endpoint keeps failing is reported with the
// endpoint's own failure, not with the deadline that cut the last probe short.
func TestWaitForLocalscaleReportsTheLastHealthFailure(t *testing.T) {
	unhealthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer unhealthy.Close()

	err := waitForLocalscale(t.Context(), "schemabot-vitess", unhealthy.URL, 2*time.Second)
	assert.EqualError(t, err, "the sample schemabot-vitess did not answer within 2 seconds. "+
		"Its last check failed (health endpoint returned HTTP 503). "+
		"Read why with docker logs schemabot-vitess, then run the same schemabot init --sample command again")
}
