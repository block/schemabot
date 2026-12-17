//go:build integration

package namedlock

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The lock_timeout that bounds a PostgreSQL acquire wait is scoped to the
// acquire attempt and must not leak past it: after a timed-out attempt the
// connection reverts to its default lock_timeout, so later statements on the
// same connection wait normally instead of inheriting the short bound.
func TestPostgresLockTimeoutDoesNotLeakPastAcquire(t *testing.T) {
	locker := Postgres{}
	name := "namedlock_test_pg_timeout_leak"

	holder := openLockConn(t, "pgx", postgresDSN)
	acquired, err := locker.Acquire(t.Context(), holder, name, 5*time.Second)
	require.NoError(t, err)
	require.True(t, acquired, "first session should take the lock")

	contender := openLockConn(t, "pgx", postgresDSN)
	acquired, err = locker.Acquire(t.Context(), contender, name, 200*time.Millisecond)
	require.NoError(t, err, "an elapsed wait is not an error")
	require.False(t, acquired, "second session should time out while the lock is held")

	var lockTimeout string
	require.NoError(t, contender.QueryRowContext(t.Context(), "SHOW lock_timeout").Scan(&lockTimeout))
	assert.Equal(t, "0", lockTimeout, "lock_timeout should revert to its default after the acquire attempt")
}

// A session whose own statement_timeout is shorter than the wait still waits
// the whole wait for the lock: the acquire outlasts the session's bound for
// its own statement, then restores it.
func TestPostgresAcquireWaitsPastTheSessionStatementTimeout(t *testing.T) {
	locker := Postgres{}
	name := "namedlock_test_pg_statement_timeout"

	holder := openLockConn(t, "pgx", postgresDSN)
	acquired, err := locker.Acquire(t.Context(), holder, name, 5*time.Second)
	require.NoError(t, err)
	require.True(t, acquired, "first session should take the lock")

	contender := openLockConn(t, "pgx", postgresDSN)
	_, err = contender.ExecContext(t.Context(), "SET statement_timeout = 200")
	require.NoError(t, err)
	released := make(chan error, 1)
	go func() {
		// The holder keeps the lock well past the contender's 200ms
		// statement_timeout before it lets go.
		time.Sleep(time.Second)
		_, err := locker.Release(t.Context(), holder, name)
		released <- err
	}()
	acquired, err = locker.Acquire(t.Context(), contender, name, 10*time.Second)
	require.NoError(t, err, "the wait outlasts the session's statement_timeout")
	assert.True(t, acquired, "the second session takes the lock once the first releases it")
	require.NoError(t, <-released)

	held, err := locker.HeldBySession(t.Context(), contender, name)
	require.NoError(t, err)
	assert.True(t, held)
	var statementTimeout string
	require.NoError(t, contender.QueryRowContext(t.Context(), "SHOW statement_timeout").Scan(&statementTimeout))
	assert.Equal(t, "200ms", statementTimeout, "the session's statement_timeout returns after the acquire")
}
