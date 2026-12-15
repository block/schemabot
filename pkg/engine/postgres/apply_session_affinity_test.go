package postgres

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/block/pg-sprite/pkg/dbconn"
	"github.com/block/pg-sprite/pkg/progress"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
)

// An apply whose executor finds a transaction-mode pooler partway through
// fails with a result marked NoSessionAffinity, so a caller that reads only
// the progress result can tell a pooler from the schema change failing. A
// failure for any other reason carries no such mark.
func TestApplyMarksAPoolerTheExecutorFindsAsNoSessionAffinity(t *testing.T) {
	cases := []struct {
		name   string
		cause  error
		pooled bool
	}{
		{"a lock that does not survive", fmt.Errorf("lock table: %w", dbconn.ErrNoSessionAffinity), true},
		{"a session setting that does not survive", fmt.Errorf("set lock_timeout: %w", dbconn.ErrSessionSettingsDiscarded), true},
		{"any other failure", errors.New("connection reset by peer"), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			scripted := newScriptedExecutor(func(tracker *progress.Tracker) error {
				tracker.Finish(tc.cause)
				return tc.cause
			})
			eng := New()
			const key = "task-pooled"
			applyAlterUsers(t, eng, scripted, key, slog.New(slog.NewTextHandler(io.Discard, nil)))
			scripted.tracker(t)
			scripted.release()

			require.Eventually(t, func() bool {
				return pollProgress(t, eng, key).State.IsTerminal()
			}, backgroundApplyDeadline, 10*time.Millisecond, "the drive must publish a terminal result once the executor returns")
			terminal := pollProgress(t, eng, key)
			assert.Equal(t, engine.StateFailed, terminal.State)
			assert.Equal(t, tc.pooled, terminal.NoSessionAffinity)
		})
	}
}

// The engine's progress classification reads as a pooled target to the same
// predicate as pg-sprite's own errors.
func TestIsPooledTargetRefusalRecognizesTheProgressClassification(t *testing.T) {
	assert.True(t, IsPooledTargetRefusal(fmt.Errorf("storage schema change failed: %w", engine.ErrNoSessionAffinity)))
	assert.False(t, IsPooledTargetRefusal(fmt.Errorf("plan: %w", dbconn.ErrStartupParameterRefused)))
}
