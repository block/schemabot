package serve

import (
	"context"
	"log/slog"
	"net/http"
	"sync"
	"time"
)

// localIdleCheckInterval is how often an idle-stopping local runtime checks
// whether it is still in use.
const localIdleCheckInterval = time.Minute

// localIdleStoppedMessage answers a request that reaches a local runtime after
// it began stopping for being idle. The CLI starts a new runtime on the next
// command, so running the command again is all it takes.
const localIdleStoppedMessage = "the local runtime stopped after being idle; run the command again to start it"

// idleGate tracks the requests a local runtime serves, so the runtime can
// stop once nothing uses it. Once closed it refuses every new request, so no
// request can start an apply after the runtime decided to stop.
type idleGate struct {
	now func() time.Time

	mu       sync.Mutex
	inFlight int
	last     time.Time
	closed   bool
}

func newIdleGate(now func() time.Time) *idleGate {
	return &idleGate{now: now, last: now()}
}

func (g *idleGate) wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if !g.begin() {
			http.Error(w, localIdleStoppedMessage, http.StatusServiceUnavailable)
			return
		}
		defer g.end()
		next.ServeHTTP(w, req)
	})
}

func (g *idleGate) begin() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return false
	}
	g.inFlight++
	g.last = g.now()
	return true
}

func (g *idleGate) end() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.inFlight--
	g.last = g.now()
}

// quietSince reports when the runtime last finished a request, and false
// while a request is in flight.
func (g *idleGate) quietSince() (time.Time, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.last, g.inFlight == 0
}

// closeIfQuietSince closes the gate when no request has started since since,
// the moment quietSince reported. A request that started in between keeps
// the runtime up.
func (g *idleGate) closeIfQuietSince(since time.Time) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.inFlight > 0 || !g.last.Equal(since) {
		return false
	}
	g.closed = true
	return true
}

// watchIdle closes gate and signals the returned channel once the runtime has
// served no request for timeout and holds no unsettled apply. An apply that
// is running, waiting, or stopped keeps the runtime up, and so does a failure
// to read the applies, so an idle stop never leaves an apply without the
// runtime that drives it. unsettled reports how many applies are unsettled.
func watchIdle(ctx context.Context, gate *idleGate, unsettled func(context.Context) (int, error), timeout, interval time.Duration, logger *slog.Logger) <-chan struct{} {
	idle := make(chan struct{})
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
			since, quiet := gate.quietSince()
			if !quiet {
				logger.Debug("local runtime is serving a request; it stays up")
				continue
			}
			if gate.now().Sub(since) < timeout {
				logger.Debug("local runtime served a request recently; it stays up", "last_request", since)
				continue
			}
			count, err := unsettled(ctx)
			if err != nil {
				logger.Warn("local runtime could not read its applies, so it stays up rather than stop for being idle", "error", err)
				continue
			}
			if count > 0 {
				logger.Debug("local runtime holds an unsettled apply; it stays up", "unsettled_applies", count)
				continue
			}
			if !gate.closeIfQuietSince(since) {
				logger.Debug("local runtime took a request while checking its applies; it stays up")
				continue
			}
			logger.Info("local runtime stopping: it served no request for the idle timeout and holds no unsettled apply; the next command starts it again", "idle_timeout", timeout, "last_request", since)
			close(idle)
			return
		}
	}()
	return idle
}
