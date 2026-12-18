package spirit

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"testing"

	"github.com/block/mysql"
	"github.com/block/spirit/pkg/check"
	"github.com/block/spirit/pkg/checksum"
	"github.com/block/spirit/pkg/dbconn"
	"github.com/block/spirit/pkg/status"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
)

func TestClassifyRunnerError(t *testing.T) {
	t.Run("reproducible checksum differences are permanent", func(t *testing.T) {
		runnerErr := fmt.Errorf("runner stopped: checksum failed after several attempts: %w", checksum.ErrDifferencesExhausted)
		wrappedErr := fmt.Errorf("execute runner: %w", runnerErr)

		classifiedErr := classifyRunnerError(wrappedErr)

		assert.False(t, engine.IsRetryable(classifiedErr))
		assert.Equal(t, wrappedErr.Error(), classifiedErr.Error())
		assert.ErrorIs(t, classifiedErr, checksum.ErrDifferencesExhausted)
		var permanentErr *engine.PermanentError
		assert.ErrorAs(t, classifiedErr, &permanentErr)
	})

	// The continuous checksum during the deferred cutover wait reports a
	// divergence without repairing it, since a cutover may be imminent. The
	// resumed run's initial checksum repairs the range, so the failure stays
	// retryable.
	t.Run("continuous checksum divergence remains retryable", func(t *testing.T) {
		runnerErr := fmt.Errorf("continuous checksum: %w",
			fmt.Errorf("%w: chunk `id` >= 1 AND `id` < 1001", checksum.ErrPermanentDivergence))

		classifiedErr := classifyRunnerError(runnerErr)

		assert.True(t, engine.IsRetryable(classifiedErr))
		assert.ErrorIs(t, classifiedErr, checksum.ErrPermanentDivergence)
	})

	// Running out of lockless passes proves nothing about the data, only that
	// ranges kept changing under the checksum, so a later attempt may verify
	// them and the failure stays retryable.
	t.Run("lockless unresolved verification remains retryable", func(t *testing.T) {
		runnerErr := fmt.Errorf("checksum failed: %w",
			fmt.Errorf("%w after 10 passes", checksum.ErrVerificationUnresolved))

		classifiedErr := classifyRunnerError(runnerErr)

		require.Same(t, runnerErr, classifiedErr)
		assert.True(t, engine.IsRetryable(classifiedErr))
	})

	// When every lockless pass had to repair a range and the next pass found
	// differences again, the repairs cannot close the divergence (a lossy
	// ALTER). Spirit wraps ErrDifferencesExhausted alongside
	// ErrVerificationUnresolved, and that verdict wins: the failure is
	// permanent.
	t.Run("lockless every pass repaired is permanent", func(t *testing.T) {
		runnerErr := fmt.Errorf("checksum failed: %w",
			fmt.Errorf("%w: %w: 10 passes, each repaired at least one range",
				checksum.ErrVerificationUnresolved, checksum.ErrDifferencesExhausted))

		classifiedErr := classifyRunnerError(runnerErr)

		assert.False(t, engine.IsRetryable(classifiedErr))
		assert.ErrorIs(t, classifiedErr, checksum.ErrVerificationUnresolved)
		var permanentErr *engine.PermanentError
		assert.ErrorAs(t, classifiedErr, &permanentErr)
	})

	t.Run("checksum attempt errors remain retryable", func(t *testing.T) {
		runnerErr := fmt.Errorf("checksum failed after several attempts: %w", checksum.ErrAttemptsExhausted)

		classifiedErr := classifyRunnerError(runnerErr)

		require.Same(t, runnerErr, classifiedErr)
		assert.True(t, engine.IsRetryable(classifiedErr))
	})

	// Another run of a schema change holding the table's advisory lock is not
	// this run failing: the refusal is classified so the drive waits for the
	// holder instead of recording a failed attempt.
	t.Run("lock held by another run is a held target", func(t *testing.T) {
		runnerErr := fmt.Errorf("could not acquire advisory lock for orders.line_items: %w", dbconn.ErrLockHeld)

		classifiedErr := classifyRunnerError(runnerErr)

		assert.ErrorIs(t, classifiedErr, engine.ErrTargetHeld)
		assert.ErrorIs(t, classifiedErr, dbconn.ErrLockHeld)
		assert.True(t, engine.IsRetryable(classifiedErr))
	})

	t.Run("other runner errors remain retryable", func(t *testing.T) {
		runnerErr := errors.New("connection reset")

		classifiedErr := classifyRunnerError(runnerErr)

		require.Same(t, runnerErr, classifiedErr)
		assert.True(t, engine.IsRetryable(classifiedErr))
	})
}

// copyWarningError builds the error a Spirit copy fails with when the target
// raises a warning on a chunk it inserted, wrapped the way the runner returns
// it.
func copyWarningError(code uint16, message string) error {
	return fmt.Errorf("failed to execute chunklet insert: %w",
		&dbconn.UnsafeWarningError{Warning: &mysql.MySQLError{Number: code, Message: message}})
}

// A runner error is read against the evidence Spirit retained for the run.
// Once the cutover commits, the target holds the change, so an error from the
// cleanup after it is not the change's outcome. Before the cutover the target
// holds none of it, and when Spirit cannot tell whether the cutover committed
// nothing is proven landed.
func TestClassifyRunnerErrorCutover(t *testing.T) {
	tests := []struct {
		name   string
		result status.WorkflowResult
		want   runnerErrorCutover
	}{
		{
			name:   "an error before the cutover committed",
			result: status.WorkflowResult{},
			want:   runnerErrorBeforeCutover,
		},
		{
			name:   "cleanup failing after the cutover committed keeps the change landed",
			result: status.WorkflowResult{DurableMutation: true},
			want:   runnerErrorAfterCutover,
		},
		{
			name:   "an unverified cutover is not proven landed",
			result: status.WorkflowResult{TerminalOwnership: status.WorkflowTerminalOwnershipAmbiguous},
			want:   runnerErrorCutoverUnverified,
		},
		{
			name: "ambiguous ownership outranks a durable mutation",
			result: status.WorkflowResult{
				DurableMutation:   true,
				TerminalOwnership: status.WorkflowTerminalOwnershipAmbiguous,
			},
			want: runnerErrorCutoverUnverified,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, classifyRunnerErrorCutover(tt.result))
		})
	}
}

// A runner error settles the ALTER as finished only on Spirit's proof that the
// cutover committed, whether or not a stop, cancel, or shutdown cancelled the
// run. Without that proof a cancelled run stays as the stop or cancel left it
// and an uncancelled one is recorded failed; an unverified cutover is never
// settled as finished, even when Spirit also recorded a durable mutation.
func TestSettleRunnerError(t *testing.T) {
	committed := status.WorkflowResult{DurableMutation: true}
	unverified := status.WorkflowResult{
		DurableMutation:   true,
		TerminalOwnership: status.WorkflowTerminalOwnershipAmbiguous,
	}
	tests := []struct {
		name      string
		cancelled bool
		result    status.WorkflowResult
		// wantFinished means the ALTER settles as finished (a nil return).
		wantFinished bool
		wantStopped  bool
		wantState    engine.State
	}{
		{
			name:         "cancelled after the cutover committed settles as finished",
			cancelled:    true,
			result:       committed,
			wantFinished: true,
			wantState:    engine.StateStopped,
		},
		{
			name:        "cancelled with an unverified cutover stays stopped",
			cancelled:   true,
			result:      unverified,
			wantStopped: true,
			wantState:   engine.StateStopped,
		},
		{
			name:        "cancelled before the cutover stays stopped",
			cancelled:   true,
			result:      status.WorkflowResult{},
			wantStopped: true,
			wantState:   engine.StateStopped,
		},
		{
			name:         "uncancelled after the cutover committed settles as finished",
			result:       committed,
			wantFinished: true,
			wantState:    engine.StateRunning,
		},
		{
			name:      "uncancelled with an unverified cutover fails",
			result:    unverified,
			wantState: engine.StateFailed,
		},
		{
			name:      "uncancelled before the cutover fails",
			result:    status.WorkflowResult{},
			wantState: engine.StateFailed,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			eng := New(Config{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
			// A stop or cancel sets the state to stopped before it cancels the
			// run's context.
			initial := engine.StateRunning
			if tt.cancelled {
				initial = engine.StateStopped
			}
			eng.runningSchemaChange = &runningSchemaChange{database: "app", state: initial}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tt.cancelled {
				cancel()
			}
			runErr := errors.New("drop checkpoint table: lock wait timeout exceeded")

			err := eng.settleRunnerError(ctx, runErr, tt.result, "app", []string{"orders"})

			switch {
			case tt.wantFinished:
				require.NoError(t, err, "a committed cutover settles the ALTER as finished")
			case tt.wantStopped:
				require.ErrorIs(t, err, errSchemaChangeStopped)
			default:
				require.ErrorIs(t, err, runErr, "the failure carries the runner's error")
				assert.NotErrorIs(t, err, errSchemaChangeStopped)
			}
			assert.Equal(t, tt.wantState, eng.runningSchemaChange.state)
		})
	}
}

// A stop that lands while Spirit drops a leftover table after the change has
// applied, and cannot confirm that the DROP ended on the server, still settles
// the change as finished. The engine records the DROP's session, so the next
// start on the database waits for it to leave the server.
func TestSettleRunnerErrorRecordsACleanupDropThatMayStillRun(t *testing.T) {
	eng := New(Config{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	eng.runningSchemaChange = &runningSchemaChange{database: "app", state: engine.StateStopped, host: "db-1:3306", username: "schemabot"}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	runErr := fmt.Errorf("run Spirit: %w", &dbconn.CancelledStatementError{ConnID: 4242, Err: context.Canceled})

	err := eng.settleRunnerError(ctx, runErr, status.WorkflowResult{DurableMutation: true}, "app", []string{"orders"})

	require.NoError(t, err, "the applied change settles as finished")
	assert.True(t, eng.CancelledStatementMayStillRun())
	assert.Equal(t, []unconfirmedStatement{{host: "db-1:3306", username: "schemabot", database: "app", connID: 4242}}, eng.unconfirmedStatements,
		"the record names the target and the DROP's session")
}

// A row the copy cannot write into the new table definition fails every
// attempt the same way, because every attempt copies the same rows into the
// same definition. Those failures are permanent; what a retry can clear — a
// lock that was held, a connection that dropped — stays retryable.
func TestClassifyRunnerErrorRowData(t *testing.T) {
	permanent := []struct {
		name string
		err  error
	}{
		{"NULL into a NOT NULL column", copyWarningError(1048, "Column 'c' cannot be null")},
		{"value out of range for the new type", copyWarningError(1264, "Out of range value for column 'amount' at row 1")},
		{"value truncated by the new type", copyWarningError(1265, "Data truncated for column 'status' at row 1")},
		{"NOT NULL column added without a default", copyWarningError(1364, "Field 'region' doesn't have a default value")},
		{"value the new type cannot represent", copyWarningError(1366, "Incorrect integer value: 'abc' for column 'n' at row 1")},
		{"value longer than the new column", copyWarningError(1406, "Data too long for column 'name' at row 1")},
		{"row data error raised as an error rather than a warning", fmt.Errorf("failed to execute upsert: %w",
			&mysql.MySQLError{Number: 1048, Message: "Column 'c' cannot be null"})},
	}
	for _, tc := range permanent {
		t.Run(tc.name+" is permanent", func(t *testing.T) {
			classifiedErr := classifyRunnerError(tc.err)

			assert.False(t, engine.IsRetryable(classifiedErr))
			var permanentErr *engine.PermanentError
			assert.ErrorAs(t, classifiedErr, &permanentErr)
			assert.Equal(t, tc.err.Error(), classifiedErr.Error())
		})
	}

	retryable := []struct {
		name string
		err  error
	}{
		{"lock wait timeout", fmt.Errorf("failed to execute chunklet insert: %w",
			&mysql.MySQLError{Number: 1205, Message: "Lock wait timeout exceeded; try restarting transaction"})},
		{"deadlock", fmt.Errorf("failed to execute upsert: %w",
			&mysql.MySQLError{Number: 1213, Message: "Deadlock found when trying to get lock; try restarting transaction"})},
		{"lost connection", fmt.Errorf("failed to execute chunklet insert: %w", mysql.ErrInvalidConn)},
		{"bad connection", fmt.Errorf("failed to execute chunklet insert: %w", driver.ErrBadConn)},
		{"server gone away", fmt.Errorf("failed to execute chunklet insert: %w",
			&mysql.MySQLError{Number: 2013, Message: "Lost connection to MySQL server during query"})},
	}
	for _, tc := range retryable {
		t.Run(tc.name+" stays retryable", func(t *testing.T) {
			classifiedErr := classifyRunnerError(tc.err)

			require.Same(t, tc.err, classifiedErr)
			assert.True(t, engine.IsRetryable(classifiedErr))
		})
	}
}

// A statement the target refuses whatever the moment, for a missing grant or
// an unsupported feature, is refused the same way on every attempt, so a
// refusal that carries its MySQL code fails on the first attempt instead of
// spending the retry budget, whether Spirit ran the statement or SchemaBot ran
// it directly. A lock wait on the same statement stays retryable.
func TestClassifyRunnerErrorStatement(t *testing.T) {
	permanent := []struct {
		name string
		err  error
	}{
		{"privilege the change needs", fmt.Errorf("failed to execute ddl: %w",
			&mysql.MySQLError{Number: 1142, Message: "ALTER command denied to user 'app'@'10.0.0.1' for table 'orders'"})},
		{"feature the server does not support", fmt.Errorf("failed to execute ddl: %w",
			&mysql.MySQLError{Number: 1235, Message: "This version of MySQL doesn't yet support 'ALTER TABLE ... with this combination of options'"})},
	}
	for _, tc := range permanent {
		t.Run(tc.name+" is permanent", func(t *testing.T) {
			classifiedErr := classifyRunnerError(tc.err)

			assert.False(t, engine.IsRetryable(classifiedErr))
			var permanentErr *engine.PermanentError
			assert.ErrorAs(t, classifiedErr, &permanentErr)
			assert.Equal(t, tc.err.Error(), classifiedErr.Error())
		})
	}

	for _, tc := range permanent {
		t.Run(tc.name+" is permanent on a direct ALTER", func(t *testing.T) {
			classifiedErr := classifyDirectError(tc.err)

			assert.False(t, engine.IsRetryable(classifiedErr))
			assert.Equal(t, tc.err.Error(), classifiedErr.Error())
		})
	}
	t.Run("a row an in-place ALTER cannot store is permanent on a direct ALTER", func(t *testing.T) {
		assert.False(t, engine.IsRetryable(classifyDirectError(fmt.Errorf("force exec: %w",
			&mysql.MySQLError{Number: 1265, Message: "Data truncated for column 'status' at row 1"}))))
	})

	lockWait := fmt.Errorf("failed to execute ddl: %w",
		&mysql.MySQLError{Number: 1205, Message: "Lock wait timeout exceeded; try restarting transaction"})
	for name, classify := range map[string]func(error) error{"runner": classifyRunnerError, "direct ALTER": classifyDirectError} {
		t.Run("lock wait stays retryable on the "+name+" path", func(t *testing.T) {
			classifiedErr := classify(lockWait)
			require.Same(t, lockWait, classifiedErr)
			assert.True(t, engine.IsRetryable(classifiedErr))
		})
	}
}

// A runner failure's retry classification reaches the drive through progress.
// A copy whose checksum keeps finding rows it would lose fails the same way on
// every attempt, so progress reports it failed and not retryable, and the drive
// settles it instead of spending its recovery attempts re-copying the table. A
// failure that could succeed on a later attempt stays retryable. The same holds
// for a row the copy cannot store under the new definition. Both answers
// hold before and after the engine drains the finished change.
func TestFailedProgressCarriesRunnerRetryClassification(t *testing.T) {
	cases := []struct {
		name      string
		err       error
		retryable bool
		reason    string // the operator-facing reason, when the case pins one
	}{
		{
			name: "ALTER whose checksum keeps finding differences is not retryable",
			err: fmt.Errorf("schema change failed: %w", classifyRunnerError(
				fmt.Errorf("checksum failed after several attempts: %w", checksum.ErrDifferencesExhausted))),
			retryable: false,
		},
		{
			name: "CREATE TABLE whose checksum keeps finding differences is not retryable",
			err: fmt.Errorf("CREATE TABLE failed: %w", fmt.Errorf("run Spirit: %w", classifyRunnerError(
				fmt.Errorf("checksum failed after several attempts: %w", checksum.ErrDifferencesExhausted)))),
			retryable: false,
		},
		{
			name: "ALTER whose checksum attempts errored stays retryable",
			err: fmt.Errorf("schema change failed: %w", classifyRunnerError(
				fmt.Errorf("checksum failed after several attempts: %w", checksum.ErrAttemptsExhausted))),
			retryable: true,
		},
		{
			name: "ALTER that cannot store a NULL row under NOT NULL is not retryable",
			err: fmt.Errorf("schema change failed: %w", classifyRunnerError(
				copyWarningError(1048, "Column 'c' cannot be null"))),
			retryable: false,
			reason:    "A row held NULL in a column that cannot be null",
		},
		{
			name: "ALTER that would truncate a stored value is not retryable",
			err: fmt.Errorf("schema change failed: %w", classifyRunnerError(
				copyWarningError(1265, "Data truncated for column 'nickname' at row 1"))),
			retryable: false,
			reason:    "An existing value would be truncated by the column's target type or length",
		},
		{
			name: "ALTER that timed out on a lock wait stays retryable",
			err: fmt.Errorf("schema change failed: %w", classifyRunnerError(fmt.Errorf("failed to execute chunklet insert: %w",
				&mysql.MySQLError{Number: 1205, Message: "Lock wait timeout exceeded; try restarting transaction"}))),
			retryable: true,
		},
		{
			name:      "ALTER that lost its connection stays retryable",
			err:       fmt.Errorf("schema change failed: %w", classifyRunnerError(errors.New("connection reset"))),
			retryable: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			eng := New(Config{})
			registerRunningSchemaChange(eng)

			eng.setSchemaChangeFailed(tc.err)

			live := pollProgress(t, eng)
			assert.Equal(t, engine.StateFailed, live.State)
			assert.NotEmpty(t, live.ErrorMessage)
			assert.Equal(t, tc.retryable, live.Retryable, "live progress")
			if tc.reason != "" {
				assert.Contains(t, live.ErrorMessage, tc.reason)
			}

			eng.Drain()

			drained := pollProgress(t, eng)
			assert.Equal(t, engine.StateFailed, drained.State)
			assert.Equal(t, live.ErrorMessage, drained.ErrorMessage)
			assert.Equal(t, tc.retryable, drained.Retryable, "drained progress")
		})
	}
}

// A run refused the table's lock reaches the drive through progress as a held
// target, before and after the engine drains it, so the drive waits for the
// holder rather than recording the refusal as a failed attempt. Any other
// failure is not a held target.
func TestFailedProgressReportsAHeldTarget(t *testing.T) {
	cases := []struct {
		name string
		err  error
		held bool
	}{
		{
			name: "lock held by another run",
			err: fmt.Errorf("schema change failed: %w", classifyRunnerError(
				fmt.Errorf("could not acquire advisory lock for testdb.line_items: %w", dbconn.ErrLockHeld))),
			held: true,
		},
		{
			name: "lost connection",
			err:  fmt.Errorf("schema change failed: %w", classifyRunnerError(errors.New("connection reset"))),
			held: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			eng := New(Config{})
			registerRunningSchemaChange(eng)

			eng.setSchemaChangeFailed(tc.err)

			live := pollProgress(t, eng)
			assert.Equal(t, engine.StateFailed, live.State)
			assert.Equal(t, tc.held, live.TargetHeld, "live progress")

			eng.Drain()

			drained := pollProgress(t, eng)
			assert.Equal(t, engine.StateFailed, drained.State)
			assert.Equal(t, tc.held, drained.TargetHeld, "drained progress")
		})
	}
}

// A stopped run reports a statement as possibly still running only when Spirit
// could not confirm that the statement ended on the server. The record names
// the statement's session, and a later stop that Spirit did confirm leaves it
// in place.
func TestNoteStoppedStatementRecordsAnUnconfirmedEnd(t *testing.T) {
	eng := New(Config{Logger: slog.Default()})

	eng.noteStoppedStatement(slog.Default(), "orders_db", fmt.Errorf("run Spirit: %w", context.Canceled))
	assert.False(t, eng.CancelledStatementMayStillRun(), "a stop Spirit confirmed leaves nothing running")

	eng.noteStoppedStatement(slog.Default(), "orders_db",
		fmt.Errorf("run Spirit: %w", &dbconn.CancelledStatementError{ConnID: 7, Err: context.Canceled}))
	assert.True(t, eng.CancelledStatementMayStillRun(), "an unconfirmed end may leave the statement running")

	eng.noteStoppedStatement(slog.Default(), "orders_db", context.Canceled)
	assert.True(t, eng.CancelledStatementMayStillRun(), "a later confirmed stop does not clear an earlier unconfirmed one")
	assert.Equal(t, []unconfirmedStatement{{database: "orders_db", connID: 7}}, eng.unconfirmedStatements,
		"the record names the database and the session to check")
}

// A statement recorded without its target matches every target, and one with a
// target matches only that target's database.
func TestUnconfirmedStatementMatches(t *testing.T) {
	unknownHost := unconfirmedStatement{database: "orders_db", connID: 7}
	assert.True(t, unknownHost.matches("db-1:3306", "orders_db"))
	assert.True(t, unknownHost.matches("db-2:3306", "orders_db"))
	assert.False(t, unknownHost.matches("db-1:3306", "payments_db"))

	known := unconfirmedStatement{host: "db-1:3306", database: "orders_db", connID: 7}
	assert.True(t, known.matches("db-1:3306", "orders_db"))
	assert.False(t, known.matches("db-2:3306", "orders_db"))
}

// A missing privilege fails the apply permanently with the engine's reason,
// while a failure to read the privileges stays retryable and is not reported
// as a refusal.
func TestPrivilegeFailure(t *testing.T) {
	t.Run("refusal is permanent", func(t *testing.T) {
		refusal := fmt.Errorf("%w", &check.MissingReferencesError{Table: "child", Parents: []check.TableName{{Schema: "app", Table: "parent"}}})
		err := privilegeFailure(refusal, nil)
		require.Error(t, err)
		var permanent *engine.PermanentError
		require.ErrorAs(t, err, &permanent)
		var message *engine.OperatorMessage
		require.ErrorAs(t, err, &message)
		assert.Equal(t, "`child`: to create its foreign key, the MySQL user SchemaBot connects as needs the `REFERENCES` privilege on `app`.`parent`. Ask whoever runs SchemaBot to grant it, then plan again.", message.Message)
		assert.ErrorIs(t, err, refusal, "the log keeps the engine's refusal")
	})

	t.Run("read failure is not permanent", func(t *testing.T) {
		readErr := errors.New("read the privileges the statement needs: connection refused")
		err := privilegeFailure(nil, readErr)
		require.ErrorIs(t, err, readErr)
		var permanent *engine.PermanentError
		assert.False(t, errors.As(err, &permanent))
		assert.NotErrorIs(t, err, check.ErrRefused)
	})

	t.Run("held privileges pass", func(t *testing.T) {
		assert.NoError(t, privilegeFailure(nil, nil))
	})
}

// A missing REFERENCES grant reads as what to grant and who grants it, then
// ends in planning again. Any other refusal keeps the engine's text.
func TestRefusalReason(t *testing.T) {
	cases := []struct {
		name    string
		refusal error
		want    string
	}{
		{
			name:    "one parent",
			refusal: &check.MissingReferencesError{Table: "orders", Parents: []check.TableName{{Schema: "testapp", Table: "customers"}}},
			want:    "to create its foreign key, the MySQL user SchemaBot connects as needs the `REFERENCES` privilege on `testapp`.`customers`. Ask whoever runs SchemaBot to grant it, then plan again.",
		},
		{
			name: "three parents",
			refusal: &check.MissingReferencesError{Table: "orders", Parents: []check.TableName{
				{Schema: "testapp", Table: "customers"}, {Schema: "testapp", Table: "stores"}, {Schema: "billing", Table: "accounts"},
			}},
			want: "to create its foreign keys, the MySQL user SchemaBot connects as needs the `REFERENCES` privilege on `testapp`.`customers`, `testapp`.`stores` and `billing`.`accounts`. Ask whoever runs SchemaBot to grant it, then plan again.",
		},
		{
			name:    "other refusal",
			refusal: fmt.Errorf("insufficient privileges to run a schema change: %w", check.ErrRefused),
			want:    "insufficient privileges to run a schema change: refused by a check",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, refusalReason(tc.refusal))
		})
	}
}
