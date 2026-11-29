//go:build integration

package api

import (
	"bytes"
	"context"
	"database/sql"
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

func newExpiringContext(parent context.Context) *expiringContext {
	return &expiringContext{Context: parent, done: make(chan struct{})}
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
// races the budget. It embeds the real Postgres locker so the release the
// caller defers runs the genuine statement.
type queueAtTheDeadlineLocker struct {
	namedlock.Postgres
	spendBudget func()
}

func (l queueAtTheDeadlineLocker) Acquire(ctx context.Context, _ *sql.Conn, _ string, _ time.Duration) (bool, error) {
	l.spendBudget()
	<-ctx.Done()
	return true, nil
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

	err := ensurePostgresSchema(parent, dsn, logger, o, queueAtTheDeadlineLocker{spendBudget: parent.expire})

	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Contains(t, err.Error(), "which the lock wait consumed")
	assert.Contains(t, err.Error(), o.convergenceTimeout.String())
	assert.Contains(t, logs.String(), "the wait consumed the whole budget")
}
