//go:build integration

package api

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/namedlock"
	"github.com/block/schemabot/pkg/schema"
)

// expiringContext is a parent context that stays live until the test expires
// it, and then reports context.DeadlineExceeded, which is what a convergence
// budget that ran out looks like. The bootstrapper derives its budgeted context
// from the parent it is given, so expiring the parent expires the budget at a
// moment the test picks instead of one the clock picks.
type expiringContext struct {
	context.Context
	done chan struct{}
	once sync.Once
}

// newExpiringContext also expires the context when parent ends, so a test that
// ends early still stops the convergence it started.
func newExpiringContext(parent context.Context) *expiringContext {
	c := &expiringContext{Context: parent, done: make(chan struct{})}
	context.AfterFunc(parent, c.expire)
	return c
}

func (c *expiringContext) Done() <-chan struct{} { return c.done }

func (c *expiringContext) Err() error {
	select {
	case <-c.done:
		return context.DeadlineExceeded
	default:
		return nil
	}
}

func (c *expiringContext) expire() { c.once.Do(func() { close(c.done) }) }

// queueAtTheDeadlineLocker grants the lock only once the convergence's budget
// has been spent, which is what a queue long enough to consume the whole budget
// looks like from the front of it. It spends the budget itself when the lock
// wait begins, so the work before the wait, however slow the machine, never
// races the budget. It records the wait it was asked for, and fails if the
// spent budget does not reach the lock wait within ensureSchemaFinishDeadline.
// It embeds the real Postgres locker so the release the caller defers runs the
// genuine statement.
type queueAtTheDeadlineLocker struct {
	namedlock.Postgres
	spendBudget func()
	waited      *time.Duration
}

func (l queueAtTheDeadlineLocker) Acquire(ctx context.Context, _ *sql.Conn, _ string, wait time.Duration) (bool, error) {
	*l.waited = wait
	l.spendBudget()
	select {
	case <-ctx.Done():
		return true, nil
	case <-time.After(ensureSchemaFinishDeadline):
		return false, errors.New("the spent convergence budget never reached the lock wait")
	}
}

// A convergence that waits out its whole budget in the advisory-lock queue and
// is then granted the lock converges nothing and says why. Proceeding would run
// storage DDL on a context that is already done — an engine started with no
// budget to finish in, and a failure that names a cancelled statement rather
// than the queue that caused it.
func TestEnsureSchemaPostgresRefusesALockGrantedWithNoBudgetLeft(t *testing.T) {
	dsn, _ := startPostgresStorage(t)
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))

	o := newEnsureSchemaOptions(WithDialect(schema.DialectPostgres))
	parent := newExpiringContext(t.Context())

	var waited time.Duration
	err := ensurePostgresSchema(parent, dsn, logger, o, queueAtTheDeadlineLocker{spendBudget: parent.expire, waited: &waited})

	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Equal(t, o.convergenceTimeout, waited, "the lock wait is given the convergence's budget")
	assert.Contains(t, err.Error(), "which the lock wait consumed")
	assert.Contains(t, err.Error(), o.convergenceTimeout.String())
	assert.Contains(t, logs.String(), "the wait consumed the whole budget")
}
