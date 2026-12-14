package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// writeCutoffPollInterval is how often WriteCutoff re-reads the database
// clock while it waits for the clock to reach the next value a write stamps.
const writeCutoffPollInterval = 50 * time.Millisecond

// WriteCutoff returns a time on the database's clock that splits row writes
// by their updated_at: a row whose updated_at is before the returned time was
// last written before WriteCutoff returned, and a write that starts after it
// returns stamps updated_at at or after it.
//
// Writes stamp updated_at with the current time at its default precision,
// which can be coarser than the clock, as whole seconds are. A write stamped
// with the current value may have run just before this call or may run just
// after it, so the cutoff cannot be that value. When the clock is between two
// stamp values, WriteCutoff waits until the stamp value moves on and returns
// the new value; every row stamped before it was written before the wait
// ended.
func (s *Storage) WriteCutoff(ctx context.Context) (time.Time, error) {
	stamp, precise, err := s.readStampClock(ctx)
	if err != nil {
		return time.Time{}, err
	}
	if stamp.Equal(precise) {
		return stamp, nil
	}
	timer := time.NewTimer(writeCutoffPollInterval)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return time.Time{}, fmt.Errorf("wait for the database clock to pass %s: %w", stamp, ctx.Err())
		case <-timer.C:
		}
		next, _, err := s.readStampClock(ctx)
		if err != nil {
			return time.Time{}, err
		}
		if next.After(stamp) {
			return next, nil
		}
		timer.Reset(writeCutoffPollInterval)
	}
}

// readStampClock reads the database's current time twice in one statement:
// as a write stamps it into updated_at, and at microsecond precision.
func (s *Storage) readStampClock(ctx context.Context) (stamp, precise time.Time, err error) {
	var stampValue, preciseValue sql.NullTime
	if err := s.db.QueryRowContext(ctx, `SELECT `+
		s.dialect.CurrentTimestamp(TimestampPrecisionDefault)+`, `+
		s.dialect.CurrentTimestamp(TimestampPrecisionMicrosecond)).Scan(&stampValue, &preciseValue); err != nil {
		return time.Time{}, time.Time{}, fmt.Errorf("read database clock for a write cutoff: %w", err)
	}
	if !stampValue.Valid || !preciseValue.Valid {
		return time.Time{}, time.Time{}, errors.New("read database clock for a write cutoff: got NULL")
	}
	return stampValue.Time, preciseValue.Time, nil
}
