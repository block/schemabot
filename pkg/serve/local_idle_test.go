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

func noLiveWork(context.Context) (liveWork, error) { return liveWork{}, nil }

// A runtime that served no request for the idle timeout and has no live
// work stops, and a request that reaches it afterwards is refused
// with the way to start it again rather than served by a stopping runtime.
func TestWatchIdleStopsAnUnusedRuntime(t *testing.T) {
	clock, gate := newIdleTest(t)
	idle := watchIdle(t.Context(), gate, noLiveWork, idleTestTimeout, idleTestInterval, discardLogger())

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

// Each kind of live work keeps the runtime up however long it goes unused:
// an apply that is running, waiting, or stopped; an operation still copying
// under an apply that already failed; and a drive this process has in flight.
// Work that outlasts the idle timeout, such as an apply that runs for hours
// after the command that started it, gets the full timeout again once it
// ends, so the runtime stops only after it has gone that long with no work.
func TestWatchIdleKeepsARuntimeWithLiveWork(t *testing.T) {
	for name, work := range map[string]liveWork{
		"unsettled apply":       {unsettledApplies: 1},
		"operation in progress": {operations: 1},
		"drive in flight":       {drives: 1},
	} {
		t.Run(name, func(t *testing.T) {
			clock, gate := newIdleTest(t)
			var working atomic.Bool
			working.Store(true)
			var checks atomic.Int64
			// workSeenAt is the clock reading of the latest check that found
			// work, so the test can wait for one made after it moves the clock.
			var workSeenAt atomic.Int64
			live := func(context.Context) (liveWork, error) {
				checks.Add(1)
				if working.Load() {
					workSeenAt.Store(clock.Now().UnixNano())
					return work, nil
				}
				return liveWork{}, nil
			}
			sawWorkSince := func(at time.Time) func() bool {
				return func() bool { return workSeenAt.Load() >= at.UnixNano() }
			}
			clock.Advance(idleTestTimeout)
			idle := watchIdle(t.Context(), gate, live, idleTestTimeout, idleTestInterval, discardLogger())

			require.Eventually(t, func() bool { return checks.Load() >= 3 }, idleTestDeadline, idleTestInterval)
			assert.False(t, isClosed(idle), "live work keeps the runtime up")

			clock.Advance(2 * idleTestTimeout)
			require.Eventually(t, sawWorkSince(clock.Now()), idleTestDeadline, idleTestInterval)
			assert.False(t, isClosed(idle), "work that outlasts the idle timeout keeps the runtime up")

			working.Store(false)
			assert.Never(t, func() bool { return isClosed(idle) }, idleTestQuiet, idleTestInterval,
				"the idle timeout counts from when the work ended")
			clock.Advance(idleTestTimeout)
			require.Eventually(t, func() bool { return isClosed(idle) }, idleTestDeadline, idleTestInterval)
		})
	}
}

// A runtime that cannot read its work stays up, since it cannot tell whether
// stopping would leave an apply without its driver.
func TestWatchIdleKeepsARuntimeThatCannotReadItsWork(t *testing.T) {
	clock, gate := newIdleTest(t)
	var checks atomic.Int64
	live := func(context.Context) (liveWork, error) {
		checks.Add(1)
		return liveWork{}, errors.New("storage unavailable")
	}
	clock.Advance(idleTestTimeout)
	idle := watchIdle(t.Context(), gate, live, idleTestTimeout, idleTestInterval, discardLogger())

	require.Eventually(t, func() bool { return checks.Load() >= 3 }, idleTestDeadline, idleTestInterval)
	assert.False(t, isClosed(idle), "a failed read keeps the runtime up")
}

// A request still in flight keeps the runtime up past the idle timeout, such
// as a long plan, and the idle timeout counts from when it finishes.
func TestWatchIdleCountsFromTheLastRequestToFinish(t *testing.T) {
	clock, gate := newIdleTest(t)
	require.True(t, gate.begin())
	clock.Advance(idleTestTimeout)
	idle := watchIdle(t.Context(), gate, noLiveWork, idleTestTimeout, idleTestInterval, discardLogger())

	assert.Never(t, func() bool { return isClosed(idle) }, idleTestQuiet, idleTestInterval, "a request in flight keeps the runtime up")
	gate.end()
	assert.Never(t, func() bool { return isClosed(idle) }, idleTestQuiet, idleTestInterval, "the idle timeout counts from the request's end")
	clock.Advance(idleTestTimeout)
	require.Eventually(t, func() bool { return isClosed(idle) }, idleTestDeadline, idleTestInterval)
}

// A request that arrives while the runtime reads its work keeps it up,
// since that request may have started an apply the read did not see.
func TestWatchIdleKeepsARuntimeThatTookARequestDuringTheCheck(t *testing.T) {
	clock, gate := newIdleTest(t)
	var checks atomic.Int64
	live := func(context.Context) (liveWork, error) {
		if checks.Add(1) == 1 && assert.True(t, gate.begin(), "the gate is open while the runtime checks") {
			gate.end()
		}
		return liveWork{}, nil
	}
	clock.Advance(idleTestTimeout)
	idle := watchIdle(t.Context(), gate, live, idleTestTimeout, idleTestInterval, discardLogger())

	assert.Never(t, func() bool { return isClosed(idle) }, idleTestQuiet, idleTestInterval, "the request during the check restarts the idle timeout")
	assert.Equal(t, int64(1), checks.Load(), "the runtime reads its work only once the idle timeout passes again")
	clock.Advance(idleTestTimeout)
	require.Eventually(t, func() bool { return isClosed(idle) }, idleTestDeadline, idleTestInterval)
}
