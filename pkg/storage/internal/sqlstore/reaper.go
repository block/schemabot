package sqlstore

import (
	"context"
	"fmt"

	"github.com/block/schemabot/pkg/namedlock"
	"github.com/block/spirit/pkg/utils"
)

// strandedSweep identifies one of the reaper's sweeps to reapUnderElection: the
// advisory lock that elects it, the error to report when another instance holds
// that lock, and the phrase naming what it settles in errors and warnings.
type strandedSweep struct {
	lockName string
	busy     error
	subject  string
}

// reapUnderElection runs one sweep on a connection holding its advisory lock,
// so a single instance in the fleet pays for the scan per pass. The election is
// an efficiency gate, not a safety one — every reaper write is guarded and
// idempotent, so concurrent sweeps would be correct, just wasteful.
//
// Each sweep owns its own lock, so sweeps never serialize on each other.
func reapUnderElection[T any](
	ctx context.Context,
	db *rebindDB,
	locker namedlock.Locker,
	sweep strandedSweep,
	reap func(context.Context) ([]T, error),
) ([]T, error) {
	if locker == nil {
		return nil, fmt.Errorf("reap %s requires an advisory locker, because reapers cannot elect a single instance without one", sweep.subject)
	}

	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, fmt.Errorf("get %s reaper connection: %w", sweep.subject, err)
	}

	// Do not wait for the lock: whoever holds it is doing this pass's work, and
	// this instance's next tick is soon enough.
	acquired, err := locker.Acquire(ctx, conn.lockerConn(), sweep.lockName, 0)
	if err != nil {
		utils.CloseAndLog(conn)
		return nil, fmt.Errorf("acquire %s reaper lock: %w", sweep.subject, err)
	}
	if !acquired {
		utils.CloseAndLog(conn)
		return nil, sweep.busy
	}
	// A held lock parks every instance's reaper until its session is retired,
	// so a release that fails, hangs, or finds the lock not held discards the
	// session instead of pooling it.
	defer releaseLockConn(ctx, locker, conn, sweep.lockName, "reaper lock", "lock", sweep.lockName, "sweep", sweep.subject)

	return reap(ctx)
}
