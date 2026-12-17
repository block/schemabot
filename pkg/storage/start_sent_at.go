package storage

import (
	"context"
	"errors"
	"time"
)

// ErrStartSentBeforeLatestStop refuses to record a start that the apply's
// latest stop was sent after (CO-4). The write that records the start checks
// it under the apply row lock, the lock a stop of a stopped apply records its
// sent time under, so a stop that commits between the start's earlier checks
// and its write still refuses it.
var ErrStartSentBeforeLatestStop = errors.New("the apply's latest stop was sent after this start")

type startSentAtKey struct{}

// WithStartSentAt returns ctx carrying when the operator sent the start that
// the next start write records, so that write can refuse it with
// ErrStartSentBeforeLatestStop. A zero sentAt is a start sent now, which no
// stop refuses, and ctx is returned as it is.
func WithStartSentAt(ctx context.Context, sentAt time.Time) context.Context {
	if sentAt.IsZero() {
		return ctx
	}
	return context.WithValue(ctx, startSentAtKey{}, sentAt)
}

// StartSentAtFrom returns the start sent time ctx carries, if any.
func StartSentAtFrom(ctx context.Context) (time.Time, bool) {
	sentAt, ok := ctx.Value(startSentAtKey{}).(time.Time)
	return sentAt, ok
}

// StartSentNoLaterThanStop reports whether a start sent at startSentAt was sent
// no later than a stop sent at stopSentAt. A tie goes to the stop, as stop
// wins (CO-4).
func StartSentNoLaterThanStop(startSentAt, stopSentAt time.Time) bool {
	return !startSentAt.After(stopSentAt)
}

// RefusesStartSentAt reports whether this stop request keeps a start sent at
// startSentAt from resuming the apply: the stop did not fail, it records when
// it was sent (StopSentAt), and the start was sent no later than that. A nil
// request refuses nothing.
func (r *ApplyControlRequest) RefusesStartSentAt(startSentAt time.Time) (bool, error) {
	if r == nil || r.Status == ControlRequestFailed {
		return false, nil
	}
	stopSentAt, found, err := r.StopSentAt()
	if err != nil {
		return false, err
	}
	if !found {
		return false, nil
	}
	return StartSentNoLaterThanStop(startSentAt, stopSentAt), nil
}
