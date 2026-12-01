package serve

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/block/schemabot/pkg/api"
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

// liveWork is what keeps an idle local runtime up: drives this process is
// running, applies that are not settled, and operations still in progress
// under any apply, including one whose parent already failed.
type liveWork struct {
	drives           int64
	unsettledApplies int
	operations       int
}

func (w liveWork) any() bool {
	return w.drives > 0 || w.unsettledApplies > 0 || w.operations > 0
}

// readLiveWork reads the work that keeps svc's runtime up.
func readLiveWork(ctx context.Context, svc *api.Service) (liveWork, error) {
	work := liveWork{drives: svc.DrivesInFlight()}
	applies, err := svc.Storage().Applies().GetUnsettled(ctx)
	if err != nil {
		return liveWork{}, fmt.Errorf("read unsettled applies: %w", err)
	}
	work.unsettledApplies = len(applies)
	operations, err := svc.Storage().ApplyOperations().CountInProgress(ctx)
	if err != nil {
		return liveWork{}, fmt.Errorf("count in-progress operations: %w", err)
	}
	work.operations = operations
	return work, nil
}

// watchIdle closes gate and signals the returned channel once the runtime has
// gone timeout with no request and no live work. A drive in flight, an apply
// that is running, waiting, or stopped, and an operation still in progress
// each keep the runtime up, and so does a failure to read them, so an idle
// stop never leaves work without the runtime that drives it. The timeout
// counts from whichever came last, the last request or the last check that
// found live work, so a long apply gets the full timeout once it ends.
//
// Once the runtime has served no request for timeout it reads its work on
// every check, so it knows within one interval when the work ended.
func watchIdle(ctx context.Context, gate *idleGate, live func(context.Context) (liveWork, error), timeout, interval time.Duration, logger *slog.Logger) <-chan struct{} {
	idle := make(chan struct{})
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		// lastWork is when a check last found live work, the zero time until
		// one does.
		var lastWork time.Time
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
			work, err := live(ctx)
			if err != nil {
				logger.Warn("local runtime could not read its work, so it stays up rather than stop for being idle", "error", err)
				continue
			}
			if work.any() {
				lastWork = gate.now()
				logger.Debug("local runtime has live work; it stays up",
					"drives_in_flight", work.drives, "unsettled_applies", work.unsettledApplies, "operations_in_progress", work.operations)
				continue
			}
			if gate.now().Sub(lastWork) < timeout {
				logger.Debug("local runtime's live work ended recently; it stays up", "last_live_work", lastWork)
				continue
			}
			if !gate.closeIfQuietSince(since) {
				logger.Debug("local runtime took a request while checking its work; it stays up")
				continue
			}
			logger.Info("local runtime stopping: it went the idle timeout with no request and no live work; the next command starts it again", "idle_timeout", timeout, "last_request", since, "last_live_work", lastWork)
			close(idle)
			return
		}
	}()
	return idle
}
