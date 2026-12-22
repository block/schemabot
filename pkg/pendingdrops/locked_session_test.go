package pendingdrops

import (
	"context"
	"database/sql"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
)

// A query's stop can run after its context ends but before the kill that
// context armed has started. The session still ends, once, before stop
// returns; a query whose context is still live keeps its session.
func TestStopEndsTheSessionWhenTheArmedKillHasNotStarted(t *testing.T) {
	originalKill, originalAfter := killLockedSession, afterCancel
	t.Cleanup(func() { killLockedSession, afterCancel = originalKill, originalAfter })
	var kills []int
	killLockedSession = func(_ context.Context, _ *sql.DB, connID int) error {
		kills = append(kills, connID)
		return nil
	}
	afterCancel = func(context.Context, func()) func() bool { return func() bool { return true } }
	session := &lockedSession{connID: 7, logger: slog.Default()}

	session.killOnCancel(t.Context())()
	assert.Empty(t, kills)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	session.killOnCancel(ctx)()
	assert.Equal(t, []int{7}, kills)
}
