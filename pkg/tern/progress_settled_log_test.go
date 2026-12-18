package tern

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
)

// A progress read that loses the apply's settled control requests because the
// control plane hung up was never delivered, so it logs at debug. Any other
// failure, a timed-out read included, hides a rejected command from the
// accepting plane for a poll and logs at error.
func TestLogProgressWithoutSettledRequests(t *testing.T) {
	hungUp, cancel := context.WithCancel(t.Context())
	cancel()
	expired, cancelExpired := context.WithTimeout(t.Context(), 0)
	defer cancelExpired()
	<-expired.Done()

	cases := []struct {
		name      string
		ctx       context.Context
		wantLevel string
	}{
		{"the control plane hung up", hungUp, "level=DEBUG"},
		{"the read ran out of time", expired, "level=ERROR"},
		{"storage failed on a live request", t.Context(), "level=ERROR"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			c := &LocalClient{logger: slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))}
			c.logProgressWithoutSettledRequests(tc.ctx, "progress: serving an apply without its settled control requests",
				[]any{"apply_id", "apply-1b5d"}, fmt.Errorf("list settled control requests: %w", context.Canceled))
			assert.Contains(t, logs.String(), tc.wantLevel)
			assert.Contains(t, logs.String(), "apply_id=apply-1b5d")
		})
	}
}
