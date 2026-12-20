package localdemo

import (
	"context"
	"fmt"
	"time"
)

// sampleStartupTimeout bounds the wait for a MySQL or PostgreSQL sample to
// accept connections.
const sampleStartupTimeout = 90 * time.Second

// laterCause keeps the most recent probe failure that says something about the
// sample. A probe that ran when the wait ended was cut short, whether it
// reports the deadline or a command the deadline killed, so it never replaces
// an earlier, more specific failure.
func laterCause(wait context.Context, last, next error) error {
	if last != nil && wait.Err() != nil {
		return last
	}
	return next
}

// notReady explains a sample that never answered its readiness check: how long
// setup waited, why the last check failed, and where to read why. When the
// caller's own context ended first, setup was stopped rather than timed out,
// and the error says that instead.
func notReady(ctx context.Context, name string, wait time.Duration, lastErr error) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("setup stopped while waiting for the sample %s (%w)", name, err)
	}
	return fmt.Errorf("the sample %s did not answer within %s. Its last check failed (%w). Read why with docker logs %s, then run the same schemabot init --sample command again",
		name, describeWait(wait), lastErr, name)
}

// describeWait renders a wait in whole minutes when it is one, and in seconds
// otherwise, so a message reads "5 minutes" rather than "5m0s".
func describeWait(wait time.Duration) string {
	if wait >= time.Minute && wait%time.Minute == 0 {
		return fmt.Sprintf("%d minutes", int(wait/time.Minute))
	}
	return fmt.Sprintf("%d seconds", int(wait/time.Second))
}
