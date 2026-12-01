package serve

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	idleTestTimeout  = 30 * time.Minute
	idleTestInterval = time.Millisecond
	idleTestDeadline = 5 * time.Second
	idleTestQuiet    = 100 * time.Millisecond
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func newIdleTest(t *testing.T) (*fakeClock, *idleGate) {
	t.Helper()
	clock := &fakeClock{now: time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)}
	return clock, newIdleGate(clock.Now)
}

func discardLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func isClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func noUnsettledApplies(context.Context) (int, error) { return 0, nil }

// A runtime that served no request for the idle timeout and holds no
// unsettled apply stops, and a request that reaches it afterwards is refused
// with the way to start it again rather than served by a stopping runtime.
func TestWatchIdleStopsAnUnusedRuntime(t *testing.T) {
	clock, gate := newIdleTest(t)
	idle := watchIdle(t.Context(), gate, noUnsettledApplies, idleTestTimeout, idleTestInterval, discardLogger())

	assert.Never(t, func() bool { return isClosed(idle) }, idleTestQuiet, idleTestInterval, "a runtime used within the idle timeout stays up")
	clock.Advance(idleTestTimeout)
	require.Eventually(t, func() bool { return isClosed(idle) }, idleTestDeadline, idleTestInterval)

	served := false
	rec := httptest.NewRecorder()
	gate.wrap(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { served = true })).
		ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/status", nil))
	assert.False(t, served, "a stopping runtime serves no new request")
	assert.Equal(t, http.StatusServiceUnavailable, rec.Code)
	assert.Contains(t, rec.Body.String(), "the local runtime stopped after being idle; run the command again to start it")
}

// An apply that is running, waiting, or stopped keeps the runtime up however
// long it goes unused, and the runtime stops once the apply settles.
func TestWatchIdleKeepsARuntimeWithAnUnsettledApply(t *testing.T) {
	clock, gate := newIdleTest(t)
	var unsettledCount atomic.Int64
	unsettledCount.Store(1)
	var checks atomic.Int64
	unsettled := func(context.Context) (int, error) {
		checks.Add(1)
		return int(unsettledCount.Load()), nil
	}
	clock.Advance(idleTestTimeout)
	idle := watchIdle(t.Context(), gate, unsettled, idleTestTimeout, idleTestInterval, discardLogger())

	require.Eventually(t, func() bool { return checks.Load() >= 3 }, idleTestDeadline, idleTestInterval)
	assert.False(t, isClosed(idle), "an unsettled apply keeps the runtime up")

	unsettledCount.Store(0)
	require.Eventually(t, func() bool { return isClosed(idle) }, idleTestDeadline, idleTestInterval)
}

// A runtime that cannot read its applies stays up, since it cannot tell
// whether stopping would leave one without its driver.
func TestWatchIdleKeepsARuntimeThatCannotReadItsApplies(t *testing.T) {
	clock, gate := newIdleTest(t)
	var checks atomic.Int64
	unsettled := func(context.Context) (int, error) {
		checks.Add(1)
		return 0, errors.New("storage unavailable")
	}
	clock.Advance(idleTestTimeout)
	idle := watchIdle(t.Context(), gate, unsettled, idleTestTimeout, idleTestInterval, discardLogger())

	require.Eventually(t, func() bool { return checks.Load() >= 3 }, idleTestDeadline, idleTestInterval)
	assert.False(t, isClosed(idle), "a failed read keeps the runtime up")
}

// A request still in flight keeps the runtime up past the idle timeout, such
// as a long plan, and the idle timeout counts from when it finishes.
func TestWatchIdleCountsFromTheLastRequestToFinish(t *testing.T) {
	clock, gate := newIdleTest(t)
	require.True(t, gate.begin())
	clock.Advance(idleTestTimeout)
	idle := watchIdle(t.Context(), gate, noUnsettledApplies, idleTestTimeout, idleTestInterval, discardLogger())

	assert.Never(t, func() bool { return isClosed(idle) }, idleTestQuiet, idleTestInterval, "a request in flight keeps the runtime up")
	gate.end()
	assert.Never(t, func() bool { return isClosed(idle) }, idleTestQuiet, idleTestInterval, "the idle timeout counts from the request's end")
	clock.Advance(idleTestTimeout)
	require.Eventually(t, func() bool { return isClosed(idle) }, idleTestDeadline, idleTestInterval)
}

// A request that arrives while the runtime reads its applies keeps it up,
// since that request may have started an apply the read did not see.
func TestWatchIdleKeepsARuntimeThatTookARequestDuringTheCheck(t *testing.T) {
	clock, gate := newIdleTest(t)
	var checks atomic.Int64
	unsettled := func(context.Context) (int, error) {
		if checks.Add(1) == 1 && assert.True(t, gate.begin(), "the gate is open while the runtime checks") {
			gate.end()
		}
		return 0, nil
	}
	clock.Advance(idleTestTimeout)
	idle := watchIdle(t.Context(), gate, unsettled, idleTestTimeout, idleTestInterval, discardLogger())

	assert.Never(t, func() bool { return isClosed(idle) }, idleTestQuiet, idleTestInterval, "the request during the check restarts the idle timeout")
	assert.Equal(t, int64(1), checks.Load(), "the runtime reads its applies only once the idle timeout passes again")
	clock.Advance(idleTestTimeout)
	require.Eventually(t, func() bool { return isClosed(idle) }, idleTestDeadline, idleTestInterval)
}
