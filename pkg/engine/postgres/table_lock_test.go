package postgres

import (
	"errors"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A drive that loses its table lock reports the loss only when the loss cut
// the work short. Work that returned success had committed every statement,
// so the change stands and the drive reports success; work that failed is
// reported as ended by the loss, with both causes kept.
func TestLockLossOutcomeSeparatesALossDuringTheWorkFromOneAfterItCommits(t *testing.T) {
	change := nativeApply{namespace: "public", table: "widgets"}
	lost := errors.New("table lock session ended")
	cancelled := errors.New("canceling statement due to user request")

	t.Run("lock held", func(t *testing.T) {
		assert.NoError(t, lockLossOutcome(nil, nil, change, slog.Default()))
		assert.Same(t, cancelled, lockLossOutcome(cancelled, nil, change, slog.Default()))
	})
	t.Run("lost after the work committed", func(t *testing.T) {
		assert.NoError(t, lockLossOutcome(nil, lost, change, slog.Default()),
			"committed work stands: failing it would send the retry to replay committed DDL")
	})
	t.Run("lost while the work ran", func(t *testing.T) {
		err := lockLossOutcome(cancelled, lost, change, slog.Default())
		require.Error(t, err)
		assert.ErrorIs(t, err, lost)
		assert.ErrorIs(t, err, cancelled)
		assert.Contains(t, err.Error(), `the apply's lock on table "public"."widgets" was lost`)
	})
}
