package pendingdrops

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
)

// A query's stop can run after its context ends but before the kill that
// context armed has started. The session still ends, once, before stop
// returns, and a kill that fails is logged naming the session; a query whose
// context is still live keeps its session. The test swaps package variables,
// so it must not run in parallel.
func TestStopEndsTheSessionWhenTheArmedKillHasNotStarted(t *testing.T) {
	originalKill, originalAfter := killLockedSession, afterCancel
	t.Cleanup(func() { killLockedSession, afterCancel = originalKill, originalAfter })
	var kills []int
	var killErr error
	killLockedSession = func(_ context.Context, _ *sql.DB, connID int) error {
		kills = append(kills, connID)
		return killErr
	}
	afterCancel = func(context.Context, func()) func() bool { return func() bool { return true } }
	var logs bytes.Buffer
	session := &lockedSession{connID: 7, logger: slog.New(slog.NewTextHandler(&logs, nil))}

	session.killOnCancel(t.Context())()
	assert.Empty(t, kills)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	session.killOnCancel(ctx)()
	assert.Equal(t, []int{7}, kills)
	assert.NotContains(t, logs.String(), "level=ERROR")

	killErr = errors.New("kill failed")
	session.killOnCancel(ctx)()
	assert.Contains(t, logs.String(), "level=ERROR msg=\"pending drops: a cancelled query may still hold the cleanup lock, because its session could not be confirmed stopped\" pid=7")
}
