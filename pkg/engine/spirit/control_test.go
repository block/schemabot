package spirit

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/block/mysql"
	"github.com/block/spirit/pkg/status"
	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
)

func TestCancelMarksRunningSchemaChangeCancelled(t *testing.T) {
	eng := New(Config{})
	cancelCalled := false
	eng.runningSchemaChange = &runningSchemaChange{
		database: "testdb",
		tables:   []string{"users"},
		state:    engine.StateRunning,
		cancelFunc: func() {
			cancelCalled = true
		},
	}

	_, err := eng.Cancel(t.Context(), &engine.ControlRequest{})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "cleanup missing connection details")
	assert.True(t, cancelCalled)
	assert.Equal(t, engine.StateCancelled, eng.runningSchemaChange.state)
}

// registerRunningSchemaChange installs a simulated running schema change on the
// engine the same way Apply initializes one. The caller drives the change's
// lifecycle through startTestRun.
func registerRunningSchemaChange(eng *Engine) *runningSchemaChange {
	rm := &runningSchemaChange{
		database:       "testdb",
		tableNamespace: map[string]string{},
		state:          engine.StateRunning,
		host:           "127.0.0.1:1",
		username:       "root",
	}
	eng.installRunningSchemaChange(rm)
	return rm
}

// assertSettledOutcomeRefusal checks that err is the typed refusal for a
// control operation that found the schema change already settled: the durable
// request resolves on it, it never reads as a gap in what the engine supports or
// as a completion, and its reason tells the operator how to recover.
func assertSettledOutcomeRefusal(t *testing.T, err error, wantReason string) {
	t.Helper()
	require.Error(t, err)
	assert.True(t, engine.IsSettledOutcome(err), "the durable request must resolve terminally on the settled outcome")
	assert.False(t, engine.IsUnsupportedOperation(err), "a settled outcome is not a control operation the engine lacks")
	assert.False(t, engine.IsAlreadyCompleted(err), "a change that did not complete must never reconcile as completed")
	assert.Contains(t, err.Error(), wantReason)
	assert.Contains(t, err.Error(), "Plan and apply again to retry.")
}

// A stop that reaches a schema change which has already failed leaves the
// failure in place. A failed change cannot be paused or resumed, so recording it
// as stopped would tell the operator to resume a change that is dead; the stop
// is refused permanently instead, the change is not cancelled again, and it
// keeps its failed state and the reason it failed.
func TestStopLeavesFailedSchemaChangeFailed(t *testing.T) {
	eng := New(Config{})
	rm := registerRunningSchemaChange(eng)
	cancelCalled := false
	rm.cancelFunc = func() { cancelCalled = true }
	eng.setSchemaChangeFailed(engine.OperatorErrorf(nil, "copy of users hit a duplicate key"))

	result, err := eng.Stop(t.Context(), &engine.ControlRequest{})
	assert.Nil(t, result)
	assertSettledOutcomeRefusal(t, err, "Stop rejected: the schema change on database `testdb` had already failed.")
	assert.False(t, cancelCalled)
	assert.Equal(t, engine.StateFailed, rm.state)
	assert.Equal(t, "copy of users hit a duplicate key", rm.errorMessage)
}

func TestStopLeavesCancelledSchemaChangeCancelled(t *testing.T) {
	eng := New(Config{})
	rm := registerRunningSchemaChange(eng)
	rm.state = engine.StateCancelled

	result, err := eng.Stop(t.Context(), &engine.ControlRequest{})
	assert.Nil(t, result)
	assertSettledOutcomeRefusal(t, err, "Stop rejected: the schema change on database `testdb` was already cancelled.")
	assert.Equal(t, engine.StateCancelled, rm.state)
}

// A cancel that reaches a schema change which has already failed leaves the
// failure in place, the same way a stop does: recording it as cancelled would
// replace the failure and its reason with an outcome the operator chose. The
// change is not cancelled again and its artifacts are not touched.
func TestCancelLeavesFailedSchemaChangeFailed(t *testing.T) {
	eng := New(Config{})
	rm := registerRunningSchemaChange(eng)
	cancelCalled := false
	rm.cancelFunc = func() { cancelCalled = true }
	eng.setSchemaChangeFailed(engine.OperatorErrorf(nil, "copy of users hit a duplicate key"))

	result, err := eng.Cancel(t.Context(), &engine.ControlRequest{})
	assert.Nil(t, result)
	assertSettledOutcomeRefusal(t, err, "Cancel rejected: the schema change on database `testdb` had already failed.")
	assert.False(t, cancelCalled)
	assert.Equal(t, engine.StateFailed, rm.state)
	assert.Equal(t, "copy of users hit a duplicate key", rm.errorMessage)
	assert.Same(t, rm, eng.runningSchemaChange, "a refused cancel must leave the failed change tracked so progress keeps reporting it")
}

// A stop checkpoints the copy before it cancels, and the schema change can
// settle on its own while that checkpoint is being written. Whatever it settles
// on wins over the stop: a failure that lands during the checkpoint stays a
// failure rather than being relabelled as a resumable stop, and a completion
// that lands there stays completed, with the stop answered by the typed
// already-completed rejection its caller reconciles from.
func TestStopKeepsOutcomeThatLandsDuringCheckpoint(t *testing.T) {
	tests := []struct {
		name      string
		settle    func(eng *Engine)
		wantState engine.State
		checkErr  func(t *testing.T, err error)
	}{
		{
			name: "failure",
			settle: func(eng *Engine) {
				eng.setSchemaChangeFailed(engine.OperatorErrorf(nil, "copy of users hit a duplicate key"))
			},
			wantState: engine.StateFailed,
			checkErr: func(t *testing.T, err error) {
				assertSettledOutcomeRefusal(t, err, "Stop rejected: the schema change on database `testdb` had already failed.")
			},
		},
		{
			name:      "completion",
			settle:    func(eng *Engine) { eng.setSchemaChangeCompleted() },
			wantState: engine.StateCompleted,
			checkErr: func(t *testing.T, err error) {
				assert.True(t, engine.IsAlreadyCompleted(err))
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			eng := New(Config{})
			rm := registerRunningSchemaChange(eng)
			cancelCalled := false
			rm.cancelFunc = func() { cancelCalled = true }
			eng.stopCheckpointWindow = func() { tc.settle(eng) }

			result, err := eng.Stop(t.Context(), &engine.ControlRequest{})
			require.Error(t, err)
			assert.Nil(t, result)
			tc.checkErr(t, err)
			assert.False(t, cancelCalled, "a change that already settled has nothing left to cancel")
			assert.Equal(t, tc.wantState, rm.state)
		})
	}
}

// An operator stops or cancels a schema change whose Spirit cutover commits
// just before the cancel reaches the runner. The runner then returns having
// finished the change, and the run records it completed. Once the runner has
// returned, the stop or cancel reads that outcome and answers that the change
// completed, so the caller reconciles to the completed outcome rather than
// recording a stop or cancel of a change the target already holds. A runner
// that returns without finishing leaves the stop or cancel in effect.
func TestControlKeepsACompletionThatLandsAfterTheCancel(t *testing.T) {
	controls := map[string]struct {
		run       func(eng *Engine, ctx context.Context) (*engine.ControlResult, error)
		wantState engine.State
	}{
		"stop": {run: func(eng *Engine, ctx context.Context) (*engine.ControlResult, error) {
			return eng.Stop(ctx, &engine.ControlRequest{})
		}, wantState: engine.StateStopped},
		"cancel": {run: func(eng *Engine, ctx context.Context) (*engine.ControlResult, error) {
			return eng.Cancel(ctx, &engine.ControlRequest{})
		}, wantState: engine.StateCancelled},
	}
	for name, control := range controls {
		t.Run(name+"/the change completes after the cancel", func(t *testing.T) {
			eng := New(Config{})
			rm := registerRunningSchemaChange(eng)
			runCtx, cancelRun := context.WithCancel(t.Context())
			rm.cancelFunc = cancelRun
			startTestRun(eng, rm, func() {
				<-runCtx.Done()
				eng.completeSchemaChange(runCtx, eng.changeLogger(), rm.database)
			})

			result, err := control.run(eng, t.Context())

			require.Error(t, err)
			assert.Nil(t, result)
			assert.True(t, engine.IsAlreadyCompleted(err), "the caller reconciles to the completed outcome, got %v", err)
			assert.Contains(t, err.Error(), "completed before the "+name+" took effect")
			assert.Equal(t, engine.StateCompleted, rm.state)
		})

		t.Run(name+"/the runner returns without finishing", func(t *testing.T) {
			eng := New(Config{})
			rm := registerRunningSchemaChange(eng)
			runCtx, cancelRun := context.WithCancel(t.Context())
			rm.cancelFunc = cancelRun
			startTestRun(eng, rm, func() { <-runCtx.Done() })

			_, err := control.run(eng, t.Context())

			if name == "cancel" {
				// The cancel goes on to release artifacts against a target this
				// fixture does not run, so only the state it settled matters here.
				assert.False(t, engine.IsAlreadyCompleted(err))
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, control.wantState, rm.state)
		})
	}
}

// A stop that arrives while an earlier stop is still waiting for the runner
// finds the change marked stopped, but that mark is provisional until the
// runner returns: the runner can still finish the change on its way out. The
// second stop waits the runner out and answers from its outcome, so a change
// that lands is rejected as completed by both stops rather than reported
// stopped by the second.
func TestSecondStopDuringFirstStopWaitDoesNotReportAlreadyStopped(t *testing.T) {
	eng := New(Config{})
	rm := registerRunningSchemaChange(eng)
	runCtx, cancelRun := context.WithCancel(t.Context())
	rm.cancelFunc = cancelRun
	release := make(chan struct{})
	startTestRun(eng, rm, func() {
		<-runCtx.Done()
		<-release
		eng.completeSchemaChange(runCtx, eng.changeLogger(), rm.database)
	})

	first := make(chan error, 1)
	go func() {
		_, err := eng.Stop(t.Context(), &engine.ControlRequest{})
		first <- err
	}()
	require.Eventually(t, func() bool {
		eng.mu.Lock()
		defer eng.mu.Unlock()
		return rm.state == engine.StateStopped
	}, 5*time.Second, 5*time.Millisecond, "the first stop marks the change stopped before waiting for the runner")

	second := make(chan error, 1)
	go func() {
		_, err := eng.Stop(t.Context(), &engine.ControlRequest{})
		second <- err
	}()
	// The second stop must not answer from the provisional mark: it is still
	// waiting when the runner has not returned.
	select {
	case err := <-second:
		t.Fatalf("the second stop answered %v before the runner returned", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(release)

	assert.True(t, engine.IsAlreadyCompleted(<-first), "the first stop reconciles to the completed outcome")
	assert.True(t, engine.IsAlreadyCompleted(<-second), "the second stop reconciles to the completed outcome too")
	assert.Equal(t, engine.StateCompleted, rm.state)
}

// A runner that will not return after an operator's stop or cancel must not
// hold the control call past its caller's context. The call fails with a
// retryable error, never a permanent or settled one, so the durable request
// stays pending. The schema change stays tracked with the state the operator
// asked for and its runner alive, and a cancel releases no artifacts. Once the
// runner returns, the same operation succeeds.
func TestControlWaitForAStuckRunnerEndsAtTheCallersContext(t *testing.T) {
	controls := map[string]struct {
		run       func(eng *Engine, ctx context.Context) (*engine.ControlResult, error)
		wantState engine.State
	}{
		"stop": {run: func(eng *Engine, ctx context.Context) (*engine.ControlResult, error) {
			return eng.Stop(ctx, &engine.ControlRequest{})
		}, wantState: engine.StateStopped},
		"cancel": {run: func(eng *Engine, ctx context.Context) (*engine.ControlResult, error) {
			return eng.Cancel(ctx, &engine.ControlRequest{})
		}, wantState: engine.StateCancelled},
	}
	for name, control := range controls {
		t.Run(name, func(t *testing.T) {
			eng := New(Config{})
			rm := registerRunningSchemaChange(eng)
			rm.cancelFunc = func() {}
			stuck := make(chan struct{})
			var releaseRunner sync.Once
			release := func() { releaseRunner.Do(func() { close(stuck) }) }
			t.Cleanup(release)
			startTestRun(eng, rm, func() { <-stuck })

			expiring := func() error {
				ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
				defer cancel()
				returned := make(chan error, 1)
				go func() {
					_, err := control.run(eng, ctx)
					returned <- err
				}()
				select {
				case err := <-returned:
					return err
				case <-time.After(controlDuringConnectDeadline):
					require.FailNow(t, "the "+name+" did not end at its caller's context while the runner was stuck")
					return nil
				}
			}

			for attempt := 1; attempt <= 2; attempt++ {
				err := expiring()
				require.Error(t, err, "attempt %d", attempt)
				assert.ErrorIs(t, err, context.DeadlineExceeded)
				assert.Contains(t, err.Error(), "the runner has not returned")
				assert.Contains(t, err.Error(), "testdb")
				assert.True(t, engine.IsRetryable(err), "an expired wait must leave the request pending, not failed")
				assert.True(t, engine.IsNotSettled(err), "an expired wait reports the control as not settled yet")
				assert.False(t, engine.IsAlreadyCompleted(err))
				assert.False(t, engine.IsSettledOutcome(err))
				assert.False(t, engine.IsUnsupportedOperation(err))
				assert.Equal(t, control.wantState, rm.state)
				assert.Same(t, rm, eng.runningSchemaChange, "the change stays tracked while its runner is alive")
				assert.True(t, testRunAlive(eng, rm), "the runner is still alive")
			}

			release()
			waitForTestRun(t, eng, rm)

			result, err := control.run(eng, t.Context())
			if name == "stop" {
				require.NoError(t, err)
				assert.True(t, result.Accepted)
				assert.Equal(t, "Already stopped", result.Message)
			} else {
				// The cancel gets past the wait and goes on to release the
				// artifacts, which fails at the connection because this fixture
				// runs no target. The change stays tracked for the next cancel.
				require.Error(t, err)
				assert.Nil(t, result)
				assert.Contains(t, err.Error(), "connect to database testdb to clean up cancelled schema change artifacts")
				assert.NotContains(t, err.Error(), "the runner has not returned")
				assert.Same(t, rm, eng.runningSchemaChange, "a cancel that could not release the artifacts stays tracked")
			}
			assert.Equal(t, control.wantState, rm.state)
		})
	}
}

// settleCeilingControls are the two control operations that wait for the
// runner they interrupt, each with the state it leaves the change in.
var settleCeilingControls = map[string]struct {
	run       func(eng *Engine, ctx context.Context) (*engine.ControlResult, error)
	wantState engine.State
}{
	"stop": {run: func(eng *Engine, ctx context.Context) (*engine.ControlResult, error) {
		return eng.Stop(ctx, &engine.ControlRequest{})
	}, wantState: engine.StateStopped},
	"cancel": {run: func(eng *Engine, ctx context.Context) (*engine.ControlResult, error) {
		return eng.Cancel(ctx, &engine.ControlRequest{})
	}, wantState: engine.StateCancelled},
}

// runControlWithin runs a control operation and fails the test if it has not
// returned within controlDuringConnectDeadline.
func runControlWithin(t *testing.T, name string, run func() (*engine.ControlResult, error)) (*engine.ControlResult, error) {
	t.Helper()
	type answer struct {
		result *engine.ControlResult
		err    error
	}
	returned := make(chan answer, 1)
	go func() {
		result, err := run()
		returned <- answer{result: result, err: err}
	}()
	select {
	case a := <-returned:
		return a.result, a.err
	case <-time.After(controlDuringConnectDeadline):
		require.FailNow(t, "the "+name+" did not return")
		return nil, nil
	}
}

// The durable stop and cancel consumers call the engine with no deadline. A
// runner that will not come down must still not hold their call forever: the
// wait ends at the engine's settle ceiling with a not-settled error the
// consumer retries, never a permanent or settled one. The change stays tracked
// with the state the operator asked for and its runner alive, and the expiry is
// logged at Warn with the change's identifiers and how long the wait ran.
func TestControlWaitForAStuckRunnerEndsAtTheSettleCeiling(t *testing.T) {
	for name, control := range settleCeilingControls {
		t.Run(name, func(t *testing.T) {
			var logs bytes.Buffer
			eng := New(Config{})
			eng.interruptedRunnerSettleTimeout = 50 * time.Millisecond
			rm := registerRunningSchemaChange(eng)
			rm.tables = []string{"users"}
			rm.logger = slog.New(slog.NewJSONHandler(&logs, nil)).With("apply_id", "apply-settle-ceiling")
			rm.cancelFunc = func() {}
			stuck := make(chan struct{})
			t.Cleanup(func() { close(stuck) })
			startTestRun(eng, rm, func() { <-stuck })

			// t.Context() has no deadline, as the durable consumers' context.
			_, deadlineSet := t.Context().Deadline()
			require.False(t, deadlineSet)
			result, err := runControlWithin(t, name, func() (*engine.ControlResult, error) {
				return control.run(eng, t.Context())
			})

			require.Error(t, err)
			assert.Nil(t, result)
			assert.True(t, engine.IsNotSettled(err), "the expired ceiling reports the control as not settled yet")
			assert.True(t, engine.IsRetryable(err), "a not-settled control must leave the durable request pending")
			assert.False(t, engine.IsAlreadyCompleted(err))
			assert.False(t, engine.IsSettledOutcome(err))
			assert.False(t, engine.IsUnsupportedOperation(err))
			assert.NotErrorIs(t, err, context.DeadlineExceeded, "the caller's context has not ended, so the error must not read as if it had")
			assert.Contains(t, err.Error(), "the runner has not returned within the 50ms settle ceiling")
			assert.Contains(t, err.Error(), "database testdb")
			assert.Equal(t, control.wantState, rm.state)
			assert.Same(t, rm, eng.runningSchemaChange, "the change stays tracked while its runner is alive")
			assert.True(t, testRunAlive(eng, rm), "the runner is still alive")

			var warned map[string]any
			for line := range bytes.SplitSeq(bytes.TrimSpace(logs.Bytes()), []byte("\n")) {
				var entry map[string]any
				require.NoError(t, json.Unmarshal(line, &entry))
				if entry["level"] == "WARN" {
					warned = entry
				}
			}
			require.NotNil(t, warned, "the expiry is logged at Warn")
			assert.Equal(t, name+" wait reached its settle ceiling before the runner returned; the schema change stays tracked and the "+name+" can be sent again", warned["msg"])
			assert.Equal(t, "apply-settle-ceiling", warned["apply_id"])
			assert.Equal(t, name, warned["operation"])
			assert.Equal(t, "testdb", warned["database"])
			assert.Equal(t, float64(50*time.Millisecond), warned["settle_timeout"])
			waited, ok := warned["waited"].(float64)
			require.True(t, ok, "the warning carries how long the wait ran")
			assert.GreaterOrEqual(t, time.Duration(waited), 50*time.Millisecond)
		})
	}
}

// A runner that takes a moment to tear down but comes down before the settle
// ceiling settles the stop or cancel as usual: the stop answers stopped, and
// the cancel goes on to release the artifacts rather than reporting the
// control as not settled.
func TestControlWaitForARunnerThatReturnsBeforeTheSettleCeiling(t *testing.T) {
	// teardown is how long the fake runner takes to return once interrupted,
	// standing in for the in-flight statements a real runner waits out.
	const teardown = 50 * time.Millisecond
	for name, control := range settleCeilingControls {
		t.Run(name, func(t *testing.T) {
			eng := New(Config{})
			eng.interruptedRunnerSettleTimeout = controlDuringConnectDeadline
			rm := registerRunningSchemaChange(eng)
			interrupted := make(chan struct{})
			var interruptOnce sync.Once
			rm.cancelFunc = func() { interruptOnce.Do(func() { close(interrupted) }) }
			startTestRun(eng, rm, func() {
				<-interrupted
				<-time.After(teardown)
			})

			result, err := runControlWithin(t, name, func() (*engine.ControlResult, error) {
				return control.run(eng, t.Context())
			})

			assert.False(t, testRunAlive(eng, rm), "the runner returned once the control interrupted it")
			assert.Equal(t, control.wantState, rm.state)
			if name == "stop" {
				require.NoError(t, err)
				require.NotNil(t, result)
				assert.True(t, result.Accepted)
				assert.Equal(t, "Stopped - checkpoint saved for resume", result.Message)
				return
			}
			// The cancel gets past the wait and goes on to release the
			// artifacts, which fails at the connection because this fixture
			// runs no target.
			require.Error(t, err)
			assert.False(t, engine.IsNotSettled(err), "a runner that returned settles the cancel's wait")
			assert.Contains(t, err.Error(), "connect to database testdb to clean up cancelled schema change artifacts")
		})
	}
}

// assertStartRefusedWhileRunnerAlive sends a start for a stopped change whose
// runner has not returned and checks that it is refused with an error the
// caller retries, leaving the change stopped and no second run started.
func assertStartRefusedWhileRunnerAlive(t *testing.T, eng *Engine, rm *runningSchemaChange) {
	t.Helper()
	before := currentRunExit(eng, rm)
	result, err := eng.Start(t.Context(), &engine.ControlRequest{})
	require.Error(t, err, "a second run must not start while the first has not returned")
	assert.Nil(t, result)
	assert.Contains(t, err.Error(), "the stopped runner has not returned")
	assert.Contains(t, err.Error(), "testdb")
	assert.True(t, engine.IsRetryable(err), "the start succeeds once the runner has returned, so it must stay retryable")
	eng.mu.Lock()
	state := rm.state
	eng.mu.Unlock()
	assert.Equal(t, engine.StateStopped, state, "a refused start leaves the change stopped")
	assert.Equal(t, before, currentRunExit(eng, rm), "no second run was started")
	assert.True(t, testRunAlive(eng, rm), "the stopped runner is still alive")
}

// A stop whose wait expired leaves the change stopped with its runner still
// alive. A start must not resume it yet: the resumed run would work the same
// tables beside the runner that has not returned. The start is refused with an
// error the caller retries.
func TestStartIsRefusedAfterAStopWhoseWaitExpired(t *testing.T) {
	eng := New(Config{})
	rm := registerRunningSchemaChange(eng)
	rm.cancelFunc = func() {}
	stuck := make(chan struct{})
	t.Cleanup(func() { close(stuck) })
	startTestRun(eng, rm, func() { <-stuck })

	stopCtx, cancelStop := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancelStop()
	_, err := eng.Stop(stopCtx, &engine.ControlRequest{})
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Equal(t, engine.StateStopped, rm.state)
	require.True(t, testRunAlive(eng, rm), "the stopped runner is still alive")

	assertStartRefusedWhileRunnerAlive(t, eng, rm)
}

// A start that arrives while a stop is still waiting for the runner finds the
// change marked stopped with its runner alive, and is refused the same way.
// Once the runner has returned and the stop has answered, the start is
// accepted and resumes the change.
func TestStartIsAcceptedOnceTheStoppedRunnerHasReturned(t *testing.T) {
	eng := New(Config{})
	rm := registerRunningSchemaChange(eng)
	rm.cancelFunc = func() {}
	stuck := make(chan struct{})
	var releaseRunner sync.Once
	release := func() { releaseRunner.Do(func() { close(stuck) }) }
	t.Cleanup(release)
	startTestRun(eng, rm, func() { <-stuck })

	waitCtx, cancelWait := context.WithTimeout(t.Context(), controlDuringConnectDeadline)
	defer cancelWait()
	stopped := make(chan error, 1)
	go func() {
		_, err := eng.Stop(waitCtx, &engine.ControlRequest{})
		stopped <- err
	}()
	require.Eventually(t, func() bool {
		eng.mu.Lock()
		defer eng.mu.Unlock()
		return rm.state == engine.StateStopped
	}, controlDuringConnectDeadline, 5*time.Millisecond, "the stop marks the change stopped before waiting for the runner")

	assertStartRefusedWhileRunnerAlive(t, eng, rm)

	release()
	require.NoError(t, <-stopped, "the stop answers once the runner has returned")

	result, err := eng.Start(t.Context(), &engine.ControlRequest{})
	require.NoError(t, err, "a start is accepted once the stopped runner has returned")
	require.NotNil(t, result)
	assert.True(t, result.Accepted)
	assert.Equal(t, "Resumed from checkpoint", result.Message)
	// The resumed run fails at the connection because this fixture runs no
	// target; wait it out so it does not outlive the test.
	waitForTestRun(t, eng, rm)
}

// A stop or cancel whose caller has already given up, on a change with no
// runner alive, has no runner to wait out. It must not report a runner that
// has not returned: the stop answers that the change is already stopped, and
// the cancel goes on to release the artifacts.
func TestControlWithAnEndedCallerAndNoRunnerDoesNotReportAStuckRunner(t *testing.T) {
	ended, cancel := context.WithCancel(t.Context())
	cancel()

	t.Run("stop of a stopped change", func(t *testing.T) {
		eng := New(Config{})
		rm := registerRunningSchemaChange(eng)
		rm.state = engine.StateStopped

		result, err := eng.Stop(ended, &engine.ControlRequest{})
		require.NoError(t, err)
		assert.True(t, result.Accepted)
		assert.Equal(t, "Already stopped", result.Message)
		assert.Equal(t, engine.StateStopped, rm.state)
	})

	t.Run("cancel", func(t *testing.T) {
		eng := New(Config{})
		rm := registerRunningSchemaChange(eng)
		rm.cancelFunc = func() {}

		// The cancel gets past the wait and fails releasing the artifacts,
		// because this fixture runs no target.
		result, err := eng.Cancel(ended, &engine.ControlRequest{})
		require.Error(t, err)
		assert.Nil(t, result)
		assert.Contains(t, err.Error(), "connect to database testdb to clean up cancelled schema change artifacts")
		assert.NotContains(t, err.Error(), "the runner has not returned")
		assert.Equal(t, engine.StateCancelled, rm.state)
	})
}

// A stop that finds the change stopped with no runner alive answers at once:
// there is nothing to wait out, and the change really is paused.
func TestStopOfAStoppedChangeWithNoRunnerAnswersAlreadyStopped(t *testing.T) {
	eng := New(Config{})
	rm := registerRunningSchemaChange(eng)
	rm.state = engine.StateStopped

	result, err := eng.Stop(t.Context(), &engine.ControlRequest{})
	require.NoError(t, err)
	assert.True(t, result.Accepted)
	assert.Equal(t, "Already stopped", result.Message)
	assert.Equal(t, engine.StateStopped, rm.state)
}

// silentTarget returns the address of a TCP listener that accepts connections
// and never sends the MySQL handshake, so any connection attempt against it
// blocks until its context is cancelled. The returned channel closes once the
// first connection has been accepted.
func silentTarget(t *testing.T) (string, <-chan struct{}) {
	t.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	accepted := make(chan struct{})
	var mu sync.Mutex
	var conns []net.Conn
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			if len(conns) == 0 {
				close(accepted)
			}
			conns = append(conns, conn)
			mu.Unlock()
		}
	}()
	t.Cleanup(func() {
		utils.CloseAndLog(ln)
		mu.Lock()
		defer mu.Unlock()
		for _, conn := range conns {
			utils.CloseAndLog(conn)
		}
	})
	return ln.Addr().String(), accepted
}

// deadTarget returns the address of a TCP port nothing listens on, so any
// connection attempt against it is refused at once.
func deadTarget(t *testing.T) string {
	t.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := ln.Addr().String()
	require.NoError(t, ln.Close())
	return addr
}

// controlDuringConnectDeadline bounds each wait in the tests that interrupt a
// connection attempt with a control: for the phase to reach the target, and
// for the stop or cancel to return once it has interrupted the connection.
const controlDuringConnectDeadline = 30 * time.Second

// connectPhases runs each phase of a schema change that connects to the target
// before it executes anything: the ALTER routing that reads the current table
// definitions, and the connect that opens the pool a direct-routed ALTER runs
// on. Each returns whether the caller may proceed to later phases.
func connectPhases() map[string]func(eng *Engine, ctx context.Context, host string) bool {
	return map[string]func(eng *Engine, ctx context.Context, host string) bool{
		"ALTER routing": func(eng *Engine, ctx context.Context, host string) bool {
			return eng.executeAlterPhase(ctx, host, "root", "", "testdb", []string{connectPhaseAlter}, false, directPolicy{})
		},
		"direct execution connect": func(eng *Engine, ctx context.Context, host string) bool {
			target := &lazyTargetDB{dsn: targetDSN(host, "root", "", "testdb")}
			defer target.close()
			stmts := []directRouted{{stmt: connectPhaseAlter, table: "users", reason: "refused by the schema change engine"}}
			return eng.executeDirectStatements(ctx, target, "testdb", stmts, directPolicy{Enabled: true})
		},
	}
}

const connectPhaseAlter = "ALTER TABLE `users` ADD COLUMN `email` varchar(255) NULL"

// An operator stops or cancels a schema change while the engine is still
// connecting to the target, either to read the current table definitions it
// routes each ALTER by or to open the pool a direct-routed ALTER runs on. The
// connection attempt returns because the stop or cancel cancelled its context,
// not because the target failed, so the change keeps the stopped or cancelled
// state the operator asked for: progress never reports it as a retryable
// failure.
func TestControlDuringTargetConnectionKeepsTheControlOutcome(t *testing.T) {
	controls := map[string]struct {
		run       func(eng *Engine, ctx context.Context) (*engine.ControlResult, error)
		wantState engine.State
	}{
		"stop": {run: func(eng *Engine, ctx context.Context) (*engine.ControlResult, error) {
			return eng.Stop(ctx, &engine.ControlRequest{})
		}, wantState: engine.StateStopped},
		"cancel": {run: func(eng *Engine, ctx context.Context) (*engine.ControlResult, error) {
			return eng.Cancel(ctx, &engine.ControlRequest{})
		}, wantState: engine.StateCancelled},
	}
	for phaseName, runPhase := range connectPhases() {
		for controlName, control := range controls {
			t.Run(controlName+" during "+phaseName, func(t *testing.T) {
				host, accepted := silentTarget(t)
				eng := New(Config{})
				rm := registerRunningSchemaChange(eng)
				runCtx, cancelRun := context.WithCancel(t.Context())
				rm.cancelFunc = cancelRun
				finished := make(chan bool, 1)
				startTestRun(eng, rm, func() {
					finished <- runPhase(eng, runCtx, host)
				})
				select {
				case <-accepted:
				case <-time.After(controlDuringConnectDeadline):
					t.Fatal("the phase never connected to the target")
				}

				type controlOutcome struct {
					result *engine.ControlResult
					err    error
				}
				controlled := make(chan controlOutcome, 1)
				go func() {
					result, err := control.run(eng, t.Context())
					controlled <- controlOutcome{result: result, err: err}
				}()
				var result *engine.ControlResult
				var err error
				select {
				case outcome := <-controlled:
					result, err = outcome.result, outcome.err
				case <-time.After(controlDuringConnectDeadline):
					require.FailNow(t, "the "+controlName+" did not return after interrupting the "+phaseName)
				}

				if controlName == "cancel" {
					// The cancel settles the state and then goes on to release
					// artifacts against the registered host, which nothing
					// listens on, so it fails at that cleanup and nowhere earlier.
					assert.ErrorContains(t, err, "clean up cancelled schema change artifacts")
				} else {
					require.NoError(t, err)
					assert.True(t, result.Accepted)
				}
				assert.False(t, <-finished, "a phase interrupted by a "+controlName+" must not let later phases run")
				progress := pollProgress(t, eng)
				assert.Equal(t, control.wantState, progress.State)
				assert.Empty(t, progress.ErrorMessage)
				assert.False(t, progress.Retryable)
			})
		}
	}
}

// The target refuses the connection while the schema change is running
// undisturbed. That is the target failing, not a control taking effect, so the
// change fails with a reason and does not sit in running with nothing behind it.
func TestRefusedTargetConnectionFailsTheChange(t *testing.T) {
	for phaseName, runPhase := range connectPhases() {
		t.Run(phaseName, func(t *testing.T) {
			eng := New(Config{})
			registerRunningSchemaChange(eng)
			assert.False(t, runPhase(eng, t.Context(), deadTarget(t)))
			progress := pollProgress(t, eng)
			assert.Equal(t, engine.StateFailed, progress.State)
			assert.NotEmpty(t, progress.ErrorMessage)
		})
	}
}

// A stop or cancel has taken effect, and the run then records a failure on
// its way out: the control's outcome stands, so an accepted stop never turns
// into a failure the drive would retry.
func TestFailureAfterControlKeepsTheControlOutcome(t *testing.T) {
	controls := map[string]struct {
		run       func(t *testing.T, eng *Engine)
		wantState engine.State
	}{
		"stop": {run: func(t *testing.T, eng *Engine) {
			result, err := eng.Stop(t.Context(), &engine.ControlRequest{})
			require.NoError(t, err)
			assert.True(t, result.Accepted)
		}, wantState: engine.StateStopped},
		"cancel": {run: func(t *testing.T, eng *Engine) {
			// The cancel settles the state and then fails releasing artifacts
			// against the registered host, which nothing listens on.
			_, err := eng.Cancel(t.Context(), &engine.ControlRequest{})
			assert.ErrorContains(t, err, "clean up cancelled schema change artifacts")
		}, wantState: engine.StateCancelled},
	}
	for name, control := range controls {
		t.Run(name, func(t *testing.T) {
			eng := New(Config{})
			registerRunningSchemaChange(eng)
			control.run(t, eng)

			eng.setSchemaChangeFailed(errors.New("connection reset by peer"))

			progress := pollProgress(t, eng)
			assert.Equal(t, control.wantState, progress.State)
			assert.Empty(t, progress.ErrorMessage)
			assert.False(t, progress.Retryable)
		})
	}
}

// Stateless control operations (cutover, deferred cutover sentinel lookup)
// must address the schema the DSN connects to: under per-deployment schema
// overrides the DSN carries the physical schema name while the request carries
// the logical (canonical) database name. The request database is only a
// fallback for DSNs without a schema.
func TestStatelessControlDatabase(t *testing.T) {
	t.Run("DSN database wins over request database", func(t *testing.T) {
		got, err := statelessControlDatabase("root@tcp(localhost:3306)/bikeshare_eu_qa", "bikeshare")
		require.NoError(t, err)
		assert.Equal(t, "bikeshare_eu_qa", got)
	})

	t.Run("request database is the fallback for a namespace-free DSN", func(t *testing.T) {
		got, err := statelessControlDatabase("root@tcp(localhost:3306)/", "bikeshare")
		require.NoError(t, err)
		assert.Equal(t, "bikeshare", got)
	})

	t.Run("empty when neither names a schema", func(t *testing.T) {
		got, err := statelessControlDatabase("root@tcp(localhost:3306)/", "")
		require.NoError(t, err)
		assert.Empty(t, got)
	})

	t.Run("invalid DSN is an error", func(t *testing.T) {
		_, err := statelessControlDatabase("not a dsn", "bikeshare")
		require.Error(t, err)
	})
}

// A sentinel drop whose connection broke while the statement was in flight may
// have run, so it is reported as an unknown outcome; a drop the database refused
// is a plain failure. Either way the driver's error stays reachable.
func TestSentinelDropErrorReportsAnUnknownOutcomeOnlyForABrokenConnection(t *testing.T) {
	tests := []struct {
		name    string
		err     error
		unknown bool
	}{
		{name: "invalid connection", err: mysql.ErrInvalidConn, unknown: true},
		{name: "connection reset", err: errors.New("read tcp 10.0.0.1:3306: connection reset by peer"), unknown: true},
		{name: "deadline exceeded", err: context.DeadlineExceeded, unknown: true},
		{name: "access denied", err: &mysql.MySQLError{Number: 1142, Message: "DROP command denied to user"}, unknown: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := sentinelDropError(tc.err)
			assert.Equal(t, tc.unknown, engine.IsOutcomeUnknown(err))
			assert.ErrorIs(t, err, tc.err, "the driver error stays reachable for triage")
			assert.Contains(t, err.Error(), "drop sentinel table")
		})
	}
}

// The revert-window controls decline with a typed unsupported-operation error.
// Spirit copies into a shadow table and swaps it in, so once a change cuts over
// there is no engine phase left to revert from and no window to close. The typed
// decline is what lets a durable control request resolve terminally instead of
// retrying a rejection that can never succeed while the schema change keeps
// executing.
func TestRevertWindowControlsDeclineAsUnsupported(t *testing.T) {
	eng := New(Config{})

	tests := []struct {
		name   string
		call   func(t *testing.T) error
		reason string
	}{
		{"revert", func(t *testing.T) error {
			result, err := eng.Revert(t.Context(), &engine.ControlRequest{})
			assert.Nil(t, result)
			return err
		}, "no revert window to undo it from"},
		{"skip-revert", func(t *testing.T) error {
			result, err := eng.SkipRevert(t.Context(), &engine.ControlRequest{})
			assert.Nil(t, result)
			return err
		}, "no revert window to close"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.call(t)
			require.Error(t, err)
			assert.True(t, engine.IsUnsupportedOperation(err),
				"the decline must be typed so durable control consumers resolve it terminally")
			assert.Contains(t, err.Error(), tc.reason,
				"the decline reason reaches operator-facing surfaces and must say why")
		})
	}
}

// A cancel refuses a runner whose cutover has begun, or that has moved past it
// into the reverse window or teardown, and interrupts one in any earlier phase.
// ErrCleanup is the teardown of a failed run, which may never have reached its
// cutover, so it does not count.
func TestCutoverHasBegun(t *testing.T) {
	begun := map[status.State]bool{
		status.CutOver:       true,
		status.ReverseWindow: true,
		status.Close:         true,
	}
	for s := status.Initial; s <= status.ErrCleanup; s++ {
		assert.Equal(t, begun[s], cutoverHasBegun(s), "state %s", s)
	}
}
