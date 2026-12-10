//go:build integration

package sqlstore

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A close cleanup pass takes its write cutoff on a MySQL clock that is between
// two whole seconds, so WriteCutoff waits for the next second. The caller's
// context ends before the wait does: WriteCutoff returns the context's error
// and no cutoff, rather than a time a write might still be stamped before.
//
// The deadline is shorter than one poll interval, so the context always ends
// before the wait can re-read the clock. A clock read that lands exactly on a
// whole second needs no wait and returns at once, so the call is retried.
func TestWriteCutoffReturnsContextErrorWhileWaitingForTheClock(t *testing.T) {
	store := NewMySQL(testDB)
	for range 5 {
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
		cutoff, err := store.WriteCutoff(ctx)
		cancel()
		if err == nil {
			t.Logf("database clock was on a whole second at %s; WriteCutoff did not wait, retrying", cutoff)
			continue
		}
		require.ErrorIs(t, err, context.DeadlineExceeded)
		if !strings.Contains(err.Error(), "wait for the database clock to pass") {
			t.Logf("the deadline ended during the first clock read, before any wait; retrying: %v", err)
			continue
		}
		assert.True(t, cutoff.IsZero(), "a WriteCutoff that fails returns no cutoff, got %s", cutoff)
		return
	}
	require.Fail(t, "WriteCutoff never had to wait for the database clock")
}
