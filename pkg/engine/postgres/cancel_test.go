package postgres

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/block/pg-sprite/pkg/executor"
	"github.com/block/pg-sprite/pkg/progress"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/engine"
)

type fakeBuildTracker struct {
	snapshot  progress.Snapshot
	cancelErr error
	cancelled atomic.Bool
	// cancelBuild, when set, replaces the default CancelBuild so a test can
	// script what one signal attempt does and when it returns.
	cancelBuild func(ctx context.Context) error
}

func (f *fakeBuildTracker) Progress(context.Context) (progress.Snapshot, error) {
	return f.snapshot, nil
}

func (f *fakeBuildTracker) CancelBuild(ctx context.Context) error {
	if f.cancelBuild != nil {
		return f.cancelBuild(ctx)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	f.cancelled.Store(true)
	return f.cancelErr
}

// fakeDrive stands in for the background apply goroutine behind one tracked
// apply: it records whether the engine cancelled the drive's context and lets
// the test publish the terminal result the drive would have settled on.
type fakeDrive struct {
	eng       *Engine
	key       string
	ctx       context.Context
	done      chan struct{}
	cancelled chan struct{}
}

const cancelTestKey = "apply-1"

// runningDrive tracks one running apply of the given shape whose executor is
// the fake tracker, and returns the drive the test settles.
func runningDrive(t *testing.T, tracker buildTracker, concurrentIndex bool) (*Engine, *fakeDrive) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	drive := &fakeDrive{key: cancelTestKey, ctx: ctx, done: make(chan struct{}), cancelled: make(chan struct{})}
	eng := &Engine{progress: map[string]*trackedApply{
		cancelTestKey: {
			result: &engine.ProgressResult{State: engine.StateRunning}, tracker: tracker,
			logger: slog.New(slog.DiscardHandler), cancellableBuild: concurrentIndex,
			cancelApply: func() {
				cancel()
				select {
				case <-drive.cancelled:
				default:
					close(drive.cancelled)
				}
			},
			done: drive.done,
		},
	}}
	drive.eng = eng
	return eng, drive
}

// settle publishes the drive's terminal result and closes its done channel.
func (d *fakeDrive) settle(state engine.State, detail string) {
	d.eng.mu.Lock()
	d.eng.progress[d.key].result = &engine.ProgressResult{State: state, ErrorMessage: detail}
	d.eng.mu.Unlock()
	close(d.done)
}

// settleWhenCancelled settles the drive as the executor would once the engine
// cancels the drive's context.
func (d *fakeDrive) settleWhenCancelled(state engine.State) {
	go func() {
		<-d.ctx.Done()
		d.settle(state, "")
	}()
}

// settleOnSignal settles the drive as the executor would once the tracker
// signalled the build backend.
func (d *fakeDrive) settleOnSignal(t *testing.T, tracker *fakeBuildTracker, state engine.State) {
	go func() {
		assert.Eventually(t, tracker.cancelled.Load, backgroundApplyDeadline, time.Millisecond)
		d.settle(state, "")
	}()
}

func (d *fakeDrive) wasCancelled() bool {
	select {
	case <-d.cancelled:
		return true
	default:
		return false
	}
}

func cancelRequest() *engine.ControlRequest {
	return &engine.ControlRequest{ResumeState: &engine.ResumeState{MigrationContext: cancelTestKey}}
}

// requestedCancel reports what the drive would read when classifying a
// cancellation it sees.
func requestedCancel(t *testing.T, eng *Engine) bool {
	t.Helper()
	return eng.cancelRequested(cancelTestKey)
}

// settleCancelledBuild settles the drive as the real drive does when its build
// comes back cancelled: as the operator's cancel only when the engine reads a
// cancel as requested, and otherwise as a failure the next drive retries.
func (d *fakeDrive) settleCancelledBuild() {
	if d.eng.cancelRequested(d.key) {
		d.settle(engine.StateCancelled, "")
		return
	}
	d.settle(engine.StateFailed, "concurrent index build cancelled from outside SchemaBot")
}

func (d *fakeDrive) publishedState() engine.State {
	d.eng.mu.Lock()
	defer d.eng.mu.Unlock()
	return d.eng.progress[d.key].result.State
}

// A cancel that reaches the running build signals its backend, leaves the
// drive's own context alone, and reports once the drive publishes the
// cancelled outcome.
func TestCancelSignalsTheBuildAndReportsTheDriveOutcome(t *testing.T) {
	tracker := &fakeBuildTracker{}
	eng, drive := runningDrive(t, tracker, true)
	drive.settleOnSignal(t, tracker, engine.StateCancelled)

	result, err := eng.Cancel(t.Context(), cancelRequest())
	require.NoError(t, err)
	assert.True(t, result.Accepted)
	assert.True(t, tracker.cancelled.Load())
	assert.False(t, drive.wasCancelled(), "a signalled build needs no context cancellation")
	assert.True(t, requestedCancel(t, eng))
}

// When the tracker cannot put a signal on a running statement — no build
// tracked yet, a build that already returned, a backend this role cannot
// observe, or a reserved session that failed — the engine cancels the drive's
// own context instead of declining, and still answers from the drive's outcome.
func TestCancelFallsBackToTheApplyContextWhenTheBuildCannotBeSignalled(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{name: "no active build", err: progress.ErrNoActiveBuild},
		{name: "build not running", err: progress.ErrBuildNotRunning},
		{name: "build unobservable", err: progress.ErrBuildUnobservable},
		{name: "reserved session failed", err: errors.New("connection lost")},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tracker := &fakeBuildTracker{cancelErr: tc.err}
			eng, drive := runningDrive(t, tracker, true)
			drive.settleWhenCancelled(engine.StateCancelled)

			result, err := eng.Cancel(t.Context(), cancelRequest())
			require.NoError(t, err)
			assert.True(t, result.Accepted)
			assert.True(t, drive.wasCancelled())
			assert.True(t, requestedCancel(t, eng), "the flag stays set: a signal that failed late may still have landed")
		})
	}
}

// A partitioned build's signal reaches only the partition build in flight,
// which may finish before the signal lands and leave the next partition to
// start. The cancel also ends the drive's context, so the build stops at the
// partition it is on and settles cancelled. A build that had finished every
// partition by then is reported as completed.
func TestCancelOfAPartitionedBuildEndsTheDrive(t *testing.T) {
	partitionedDrive := func(t *testing.T, tracker buildTracker) (*Engine, *fakeDrive) {
		eng, drive := runningDrive(t, tracker, true)
		eng.progress[cancelTestKey].partitionedBuild = true
		return eng, drive
	}

	t.Run("the next partition does not start", func(t *testing.T) {
		tracker := &fakeBuildTracker{}
		eng, drive := partitionedDrive(t, tracker)
		drive.settleWhenCancelled(engine.StateCancelled)

		result, err := eng.Cancel(t.Context(), cancelRequest())
		require.NoError(t, err)
		assert.True(t, result.Accepted)
		assert.True(t, tracker.cancelled.Load(), "the partition in flight is signalled first")
		assert.True(t, drive.wasCancelled(), "the drive is ended so no later partition starts")
		assert.True(t, requestedCancel(t, eng))
	})

	t.Run("a build that finished every partition stays completed", func(t *testing.T) {
		tracker := &fakeBuildTracker{}
		eng, drive := partitionedDrive(t, tracker)
		drive.settleWhenCancelled(engine.StateCompleted)

		_, err := eng.Cancel(t.Context(), cancelRequest())
		require.Error(t, err)
		assert.True(t, engine.IsAlreadyCompleted(err), "the build had already finished: %v", err)
		assert.True(t, drive.wasCancelled())
	})
}

// A cancel whose signal arrives after the build has finished is answered by
// what landed: a completed change is reported as completed, never recorded
// cancelled on the strength of a signal that reached nothing.
func TestCancelReportsACompletionThatBeatTheSignal(t *testing.T) {
	tracker := &fakeBuildTracker{cancelErr: progress.ErrNoActiveBuild}
	eng, drive := runningDrive(t, tracker, true)
	drive.settleWhenCancelled(engine.StateCompleted)

	result, err := eng.Cancel(t.Context(), cancelRequest())

	assert.Nil(t, result)
	require.Error(t, err)
	assert.True(t, engine.IsAlreadyCompleted(err))
	assert.False(t, engine.IsUnsupportedOperation(err))
}

// A cancel over a change that has already failed has nothing left to stop: it
// is accepted, and the failure the change settled on travels with the answer.
func TestCancelIsRefusedOverAFailedChange(t *testing.T) {
	tracker := &fakeBuildTracker{}
	eng, drive := runningDrive(t, tracker, true)
	drive.settleOnSignal(t, tracker, engine.StateFailed)

	result, err := eng.Cancel(t.Context(), cancelRequest())
	require.Error(t, err)
	assert.Nil(t, result)
	assert.True(t, engine.IsSettledOutcome(err), "a failed change is a settled outcome: %v", err)
	assert.Contains(t, err.Error(), "failed before the cancel took effect")
}

// A cancel that arrives after the drive published answers from that result
// without signalling anything.
func TestCancelAnswersFromATerminalResult(t *testing.T) {
	tests := []struct {
		name          string
		state         engine.State
		wantAccepted  bool
		wantCompleted bool
		wantSettled   bool
	}{
		{name: "cancelled", state: engine.StateCancelled, wantAccepted: true},
		{name: "failed", state: engine.StateFailed, wantSettled: true},
		{name: "completed", state: engine.StateCompleted, wantCompleted: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tracker := &fakeBuildTracker{}
			eng, drive := runningDrive(t, tracker, true)
			drive.settle(tc.state, "")

			result, err := eng.Cancel(t.Context(), cancelRequest())

			assert.False(t, tracker.cancelled.Load())
			assert.False(t, drive.wasCancelled())
			if tc.wantCompleted {
				require.Error(t, err)
				assert.True(t, engine.IsAlreadyCompleted(err))
				return
			}
			if tc.wantSettled {
				require.Error(t, err)
				assert.True(t, engine.IsSettledOutcome(err))
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.wantAccepted, result.Accepted)
		})
	}
}

// Plain DDL is never cancellable on PostgreSQL: its statements commit or fail
// on their own, so the decline is typed for the durable request to resolve
// terminally, and nothing is signalled or recorded on the apply.
func TestCancelRefusesPlainDDL(t *testing.T) {
	tracker := &fakeBuildTracker{}
	eng, drive := runningDrive(t, tracker, false)

	result, err := eng.Cancel(t.Context(), cancelRequest())

	assert.Nil(t, result)
	require.Error(t, err)
	assert.True(t, engine.IsUnsupportedOperation(err))
	assert.False(t, tracker.cancelled.Load())
	assert.False(t, drive.wasCancelled())
	assert.False(t, requestedCancel(t, eng))
}

// A cancel for an apply this engine does not track is permanent: the engine
// tracks its applies in this process, so retrying cannot make one appear.
func TestCancelWithNoTrackedApplyIsPermanent(t *testing.T) {
	eng := New()

	result, err := eng.Cancel(t.Context(), cancelRequest())

	assert.Nil(t, result)
	require.Error(t, err)
	assert.False(t, engine.IsRetryable(err))
	assert.False(t, engine.IsUnsupportedOperation(err))
}

// A caller that has already given up sends nothing: the apply is untouched
// and the cancel flag does not outlive the attempt.
func TestCancelSendsNothingWhenTheCallerHasGivenUp(t *testing.T) {
	tracker := &fakeBuildTracker{}
	eng, drive := runningDrive(t, tracker, true)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	result, err := eng.Cancel(ctx, cancelRequest())

	assert.Nil(t, result)
	require.ErrorIs(t, err, context.Canceled)
	assert.False(t, tracker.cancelled.Load())
	assert.False(t, drive.wasCancelled())
	assert.False(t, requestedCancel(t, eng))
}

// A signalled build that does not settle within the caller's deadline is
// reported as still running, not as cancelled; the flag stays set so the
// drive's eventual exit still reads as this cancel.
func TestCancelReportsABuildThatHasNotSettled(t *testing.T) {
	tracker := &fakeBuildTracker{}
	eng, drive := runningDrive(t, tracker, true)
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()

	result, err := eng.Cancel(ctx, cancelRequest())

	assert.Nil(t, result)
	require.Error(t, err)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Contains(t, err.Error(), "has not settled")
	assert.True(t, tracker.cancelled.Load())
	assert.False(t, drive.wasCancelled())
	assert.True(t, requestedCancel(t, eng))
}

// An operator cancels a concurrent index build and the signal reaches the
// build backend, but the caller's deadline expires before the reply comes
// back. The caller hears an error, yet the build returns cancelled by that
// signal, and the drive records the operator's cancel rather than a failure
// for the next drive to retry.
func TestCancelStaysRequestedWhenTheCallerGivesUpAfterSignalling(t *testing.T) {
	ctx, giveUp := context.WithCancel(t.Context())
	defer giveUp()
	tracker := &fakeBuildTracker{}
	tracker.cancelBuild = func(context.Context) error {
		tracker.cancelled.Store(true)
		giveUp()
		return fmt.Errorf("cancel concurrent index build backend 4242: read reply: %w", context.DeadlineExceeded)
	}
	eng, drive := runningDrive(t, tracker, true)

	result, err := eng.Cancel(ctx, cancelRequest())

	assert.Nil(t, result)
	require.ErrorIs(t, err, context.Canceled)
	assert.False(t, drive.wasCancelled(), "a caller that gave up does not fall back to the drive's context")
	assert.True(t, requestedCancel(t, eng), "a signal that may have landed keeps the cancel requested")
	drive.settleCancelledBuild()
	assert.Equal(t, engine.StateCancelled, drive.publishedState())
}

// A caller that gives up after the tracker positively reports that nothing was
// signalled — whichever typed outcome says so — leaves no cancel recorded, so
// a backend cancellation from outside SchemaBot is still a failure the next
// drive retries.
func TestCancelIsNotRequestedWhenTheCallerGivesUpWithNothingSignalled(t *testing.T) {
	tests := []struct {
		name    string
		notSent error
	}{
		{name: "no active build", notSent: progress.ErrNoActiveBuild},
		{name: "build not running", notSent: progress.ErrBuildNotRunning},
		{name: "build unobservable", notSent: progress.ErrBuildUnobservable},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx, giveUp := context.WithCancel(t.Context())
			defer giveUp()
			tracker := &fakeBuildTracker{}
			tracker.cancelBuild = func(context.Context) error {
				giveUp()
				return fmt.Errorf("cancel concurrent index build backend 4242: %w", tc.notSent)
			}
			eng, drive := runningDrive(t, tracker, true)

			result, err := eng.Cancel(ctx, cancelRequest())

			assert.Nil(t, result)
			require.ErrorIs(t, err, tc.notSent)
			assert.False(t, drive.wasCancelled())
			assert.False(t, requestedCancel(t, eng))
			drive.settleCancelledBuild()
			assert.Equal(t, engine.StateFailed, drive.publishedState())
		})
	}
}

// An operator's cancel waits behind a progress poll for the build's session,
// and the caller gives up before the tracker sends the signal. The tracker
// says so with its not-dispatched outcome, so no cancel is recorded, and a
// later cancellation from outside SchemaBot is a failure the next drive
// retries rather than the operator's cancel. The caller still hears that it
// gave up. A bare context error from the same call says nothing about whether
// the signal went out, so it keeps the cancel recorded.
func TestCancelIsNotRequestedWhenTheCallerGivesUpBeforeTheTrackerSignals(t *testing.T) {
	tests := []struct {
		name string
		// returned is what CancelBuild returns once the caller has given up.
		returned      func(ctx context.Context) error
		wantRequested bool
		wantState     engine.State
	}{
		{
			name: "tracker reports the signal was not dispatched",
			returned: func(ctx context.Context) error {
				return fmt.Errorf("cancel concurrent index build backend %d: %w: %w", 4242, progress.ErrCancelNotDispatched, ctx.Err())
			},
			wantRequested: false,
			wantState:     engine.StateFailed,
		},
		{
			name:          "tracker returns a bare context error",
			returned:      func(ctx context.Context) error { return ctx.Err() },
			wantRequested: true,
			wantState:     engine.StateCancelled,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx, giveUp := context.WithCancel(t.Context())
			defer giveUp()
			tracker := &fakeBuildTracker{}
			tracker.cancelBuild = func(ctx context.Context) error {
				giveUp()
				return tc.returned(ctx)
			}
			eng, drive := runningDrive(t, tracker, true)

			result, err := eng.Cancel(ctx, cancelRequest())

			assert.Nil(t, result)
			require.ErrorIs(t, err, context.Canceled)
			assert.False(t, tracker.cancelled.Load())
			assert.False(t, drive.wasCancelled(), "a caller that gave up does not fall back to the drive's context")
			assert.Equal(t, tc.wantRequested, requestedCancel(t, eng))
			drive.settleCancelledBuild()
			assert.Equal(t, tc.wantState, drive.publishedState())
		})
	}
}

// An operator's cancel is waiting behind a progress poll for the build's
// session when a cancel from outside SchemaBot, such as a DBA's, ends the
// build. The drive waits for the operator's attempt to settle before it
// classifies the cancellation. When the attempt sends nothing because its
// caller gave up, the apply fails and the next drive retries it. When the
// attempt's signal reached the build, the apply is the operator's cancel.
func TestOutsideCancelWhileOperatorCancelWaits(t *testing.T) {
	tests := []struct {
		name string
		// returned is what the operator's CancelBuild returns once released.
		// giveUp ends the operator's caller context.
		returned      func(ctx context.Context, giveUp context.CancelFunc) error
		wantCancelErr error
		wantState     engine.State
	}{
		{
			name: "operator cancel is not dispatched",
			returned: func(ctx context.Context, giveUp context.CancelFunc) error {
				giveUp()
				return fmt.Errorf("cancel concurrent index build backend %d: %w: %w", 4242, progress.ErrCancelNotDispatched, ctx.Err())
			},
			wantCancelErr: progress.ErrCancelNotDispatched,
			wantState:     engine.StateFailed,
		},
		{
			name: "operator cancel finds the build already gone and its caller gives up",
			returned: func(_ context.Context, giveUp context.CancelFunc) error {
				giveUp()
				return progress.ErrNoActiveBuild
			},
			wantCancelErr: progress.ErrNoActiveBuild,
			wantState:     engine.StateFailed,
		},
		{
			name: "operator cancel signals the build",
			returned: func(context.Context, context.CancelFunc) error {
				return nil
			},
			wantState: engine.StateCancelled,
		},
	}
	for _, tc := range tests {
		// synctest.Wait returns only once every goroutine in the bubble is
		// blocked, so the drive is parked waiting for the operator's attempt
		// before that attempt is released.
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, giveUp := context.WithCancel(t.Context())
				defer giveUp()
				entered, release := make(chan struct{}), make(chan struct{})
				tracker := &fakeBuildTracker{}
				tracker.cancelBuild = func(ctx context.Context) error {
					close(entered)
					<-release
					return tc.returned(ctx, giveUp)
				}
				eng, drive := runningDrive(t, tracker, true)

				type outcome struct {
					result *engine.ControlResult
					err    error
				}
				operator := make(chan outcome, 1)
				go func() {
					result, err := eng.Cancel(ctx, cancelRequest())
					operator <- outcome{result: result, err: err}
				}()
				<-entered

				// The outside cancel ends the build while the operator's attempt
				// is still waiting, so the drive classifies with it in flight.
				go drive.settleCancelledBuild()
				synctest.Wait()
				select {
				case <-drive.done:
					require.FailNow(t, "the drive classified the cancel before the operator's attempt settled", "published %s", drive.publishedState())
				default:
				}
				close(release)

				got := <-operator
				<-drive.done
				assert.Equal(t, tc.wantState, drive.publishedState())
				assert.False(t, drive.wasCancelled(), "the drive's context is left alone")
				if tc.wantCancelErr != nil {
					assert.Nil(t, got.result)
					require.ErrorIs(t, got.err, tc.wantCancelErr)
					assert.ErrorIs(t, got.err, context.Canceled)
					assert.False(t, requestedCancel(t, eng))
					return
				}
				require.NoError(t, got.err)
				assert.True(t, got.result.Accepted)
				assert.Equal(t, "Index build cancelled", got.result.Message)
				assert.True(t, requestedCancel(t, eng))
			})
		})
	}
}

// An operator's cancel never hears back from the tracker. A drive that sees a
// cancelled build stops waiting for it once the bound passes, rather than
// hanging, and reads the cancel as the operator's, because that call may yet
// have signalled the build.
func TestCancelClassificationStopsWaitingForAnUnsettledCancel(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	tracker := &fakeBuildTracker{}
	tracker.cancelBuild = func(context.Context) error {
		close(entered)
		<-release
		return nil
	}
	eng, drive := runningDrive(t, tracker, true)
	drive.settleOnSignal(t, tracker, engine.StateCancelled)
	cancelReturned := make(chan struct{})
	go func() {
		defer close(cancelReturned)
		_, err := eng.Cancel(t.Context(), cancelRequest())
		assert.NoError(t, err)
	}()
	select {
	case <-entered:
	case <-time.After(backgroundApplyDeadline):
		require.FailNow(t, "the operator's cancel never reached the tracker")
	}

	started := time.Now()
	assert.True(t, eng.cancelRequestedWithin(cancelTestKey, 10*time.Millisecond))
	assert.Less(t, time.Since(started), backgroundApplyDeadline)

	tracker.cancelled.Store(true)
	close(release)
	select {
	case <-cancelReturned:
	case <-time.After(backgroundApplyDeadline):
		require.FailNow(t, "the operator's cancel never returned")
	}
}

// A concurrent index build fails for a reason other than a cancellation, such
// as a statement timeout, while an operator's cancel is still in flight. The
// invalid-index cleanup does not wait for that cancel to settle, because only
// a cancelled build can be the operator's.
func TestNonCancellationBuildFailureDoesNotWaitForInFlightCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		defer close(release)
		entered := make(chan struct{})
		tracker := &fakeBuildTracker{}
		tracker.cancelBuild = func(context.Context) error {
			close(entered)
			<-release
			return nil
		}
		eng, _ := runningDrive(t, tracker, true)
		go func() { _, _ = eng.Cancel(t.Context(), cancelRequest()) }()
		<-entered

		change := nativeApply{table: "orders", cancelRequested: func() bool { return eng.cancelRequested(cancelTestKey) }}
		buildErr := &executor.InvalidIndexError{Schema: "public", Index: "idx", Table: "orders", Build: errors.New("statement timeout")}

		started := time.Now()
		require.NoError(t, cleanupCancelledConcurrentIndex(t.Context(), nil, change, buildErr, slog.New(slog.DiscardHandler)))
		assert.Zero(t, time.Since(started), "a failure that is not a cancellation does not wait for in-flight cancels")
	})
}

// Two cancels for the same build overlap. The first signals the build
// backend; a retry whose caller gives up finds nothing it could signal. The
// build comes back cancelled by the first signal — whether or not the first
// call has heard back yet — and both the drive and the first caller report the
// operator's cancel: the retry that sent nothing does not withdraw it.
func TestCancelThatSendsNothingDoesNotWithdrawAnOverlappingCancel(t *testing.T) {
	tests := []struct {
		name string
		// buildReturnsInFlight has the build come back cancelled while the
		// first call is still waiting for its signal's reply.
		buildReturnsInFlight bool
	}{
		{name: "first signal still awaiting its reply", buildReturnsInFlight: true},
		{name: "first signal acknowledged and waiting to settle", buildReturnsInFlight: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			firstEntered, retryReturned := make(chan struct{}), make(chan struct{})
			retryCtx, giveUp := context.WithCancel(t.Context())
			defer giveUp()
			tracker := &fakeBuildTracker{}
			eng, drive := runningDrive(t, tracker, true)
			var calls atomic.Int32
			tracker.cancelBuild = func(context.Context) error {
				if calls.Add(1) > 1 {
					giveUp()
					return fmt.Errorf("cancel concurrent index build backend 4242: %w", progress.ErrBuildNotRunning)
				}
				close(firstEntered)
				if tc.buildReturnsInFlight {
					// The drive classifies on its own goroutine, waiting for
					// this call to hear back.
					<-retryReturned
					go drive.settleCancelledBuild()
				}
				return nil
			}

			type outcome struct {
				result *engine.ControlResult
				err    error
			}
			first := make(chan outcome, 1)
			go func() {
				result, err := eng.Cancel(t.Context(), cancelRequest())
				first <- outcome{result: result, err: err}
			}()
			select {
			case <-firstEntered:
			case <-time.After(backgroundApplyDeadline):
				require.FailNow(t, "the first cancel never reached the tracker")
			}

			_, err := eng.Cancel(retryCtx, cancelRequest())
			require.ErrorIs(t, err, progress.ErrBuildNotRunning)
			close(retryReturned)
			if !tc.buildReturnsInFlight {
				drive.settleCancelledBuild()
			}

			var got outcome
			select {
			case got = <-first:
			case <-time.After(backgroundApplyDeadline):
				require.FailNow(t, "the first cancel never settled")
			}
			require.NoError(t, got.err)
			assert.True(t, got.result.Accepted)
			assert.Equal(t, "Index build cancelled", got.result.Message)
			assert.Equal(t, engine.StateCancelled, drive.publishedState())
			assert.True(t, requestedCancel(t, eng))
		})
	}
}

// A cancel that names no apply fails, even while a build runs: the engine
// cannot tell which build the caller means, and a "nothing to cancel" answer
// would let the caller record the build cancelled while it keeps running.
func TestCancelThatNamesNoApplyFailsWhileABuildRuns(t *testing.T) {
	eng := New()
	claimTracked(t, eng, "task-a", progressResult(engine.StateRunning, "running", time.Now(), nativeApply{namespace: "public", table: "t_a", sql: "CREATE INDEX CONCURRENTLY t_a_idx ON public.t_a (a)"}, ""), newTestTracker(t), slog.Default(), buildShape{}, nil, "")

	for name, req := range map[string]*engine.ControlRequest{
		"no resume state":   {},
		"no apply identity": {ResumeState: &engine.ResumeState{}},
	} {
		t.Run(name, func(t *testing.T) {
			result, err := eng.Cancel(t.Context(), req)
			assert.Nil(t, result)
			require.ErrorContains(t, err, "PostgreSQL cancel request names no apply")
			var permanent *engine.PermanentError
			assert.False(t, errors.As(err, &permanent), "a request that names no apply says nothing about whether work runs")
		})
	}
}

// A cancel that reaches a single-transaction step while it waits for a
// conflicting session to release its lock ends the step before its statement
// runs: the drive settles cancelled and the table is untouched.
func TestCancelEndsAStepWaitingForItsLock(t *testing.T) {
	scripted := newScriptedExecutor(func(*progress.Tracker) error { return nil })
	eng := New()
	const key = "task-a"
	applyChange(t, eng, scripted, key, "ALTER TABLE public.users ADD CONSTRAINT users_org_fk FOREIGN KEY (org_id) REFERENCES public.orgs (id) NOT VALID", slog.New(slog.DiscardHandler))
	tracker := scripted.tracker(t)
	eng.markSingleTransactionStep(key)
	tracker.SetLockHolderWait(&progress.LockHolderWait{PID: 4242, Table: "public.users", Waited: 3 * time.Second, Limit: 30 * time.Second})

	result, err := eng.Cancel(t.Context(), &engine.ControlRequest{ResumeState: &engine.ResumeState{MigrationContext: key}})
	require.NoError(t, err)
	assert.True(t, result.Accepted)
	assert.Equal(t, "Schema change cancelled before its statement committed", result.Message)

	terminal := pollProgress(t, eng, key)
	assert.Equal(t, engine.StateCancelled, terminal.State)
	assert.Equal(t, stepCancelledDetail, terminal.ErrorMessage)
}

// A cancel that lands while a step's transaction commits ends the commit with
// the drive's cancelled context, and the commit may have landed on the server.
// The step is never reported as cancelled: the apply fails closed and names the
// unknown outcome, so the operator inspects the target before running it again.
func TestCancelDuringCommitFailsClosedOnTheUnknownOutcome(t *testing.T) {
	for name, wrap := range map[string]func(error) error{
		"commit outcome unknown":   func(err error) error { return &executor.CommitOutcomeUnknownError{Err: err} },
		"blocking outcome unknown": func(err error) error { return &executor.BlockingOutcomeUnknownError{Err: err} },
	} {
		t.Run(name, func(t *testing.T) {
			scripted := newScriptedExecutor(func(*progress.Tracker) error { return nil })
			scripted.ended = wrap
			eng := New()
			const key = "task-a"
			applyChange(t, eng, scripted, key, "ALTER TABLE public.users ADD CONSTRAINT users_org_fk FOREIGN KEY (org_id) REFERENCES public.orgs (id) NOT VALID", slog.New(slog.DiscardHandler))
			tracker := scripted.tracker(t)
			eng.markSingleTransactionStep(key)
			tracker.SetLockHolderWait(&progress.LockHolderWait{PID: 4242, Table: "public.users", Waited: 3 * time.Second, Limit: 30 * time.Second})

			_, err := eng.Cancel(t.Context(), &engine.ControlRequest{ResumeState: &engine.ResumeState{MigrationContext: key}})
			require.Error(t, err)
			assert.True(t, engine.IsSettledOutcome(err), "the unknown outcome is refused as settled, so the failure stands: %v", err)
			assert.Contains(t, err.Error(), "committed is unknown")

			terminal := pollProgress(t, eng, key)
			assert.Equal(t, engine.StateFailed, terminal.State)
			assert.NotEqual(t, stepCancelledDetail, terminal.ErrorMessage)
			assert.Contains(t, terminal.ErrorMessage, "committed is unknown")
			assert.Contains(t, terminal.ErrorMessage, "inspect the target catalog before re-running")
		})
	}
}

// A single-transaction step that holds its lock and is running its statement
// commits or fails on its own. The cancel is declined for that step only, so
// the caller can still stop the steps queued behind it, and the step keeps
// running.
func TestCancelDeclinesARunningStatementForThatStepOnly(t *testing.T) {
	for _, tc := range []struct {
		name   string
		single bool
	}{
		{name: "single-transaction step past its lock wait", single: true},
		{name: "step with more than one transaction", single: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scripted := newScriptedExecutor(func(*progress.Tracker) error { return nil })
			eng := New()
			const key = "task-a"
			applyAlterUsers(t, eng, scripted, key, slog.New(slog.DiscardHandler))
			scripted.tracker(t)
			if tc.single {
				eng.markSingleTransactionStep(key)
			}

			_, err := eng.Cancel(t.Context(), &engine.ControlRequest{ResumeState: &engine.ResumeState{MigrationContext: key}})
			require.Error(t, err)
			assert.True(t, engine.DeclinesRunningStepOnly(err))
			assert.Equal(t, "a running PostgreSQL statement other than an index build cannot be cancelled: it commits or fails on its own", err.Error())
			assert.Equal(t, engine.StateRunning, pollProgress(t, eng, key).State, "a declined cancel leaves the step running")
		})
	}
}

// Progress tells a caller ahead of time whether a cancel of the running step
// would be declined, from the same decision Cancel makes: an index build and
// a single-transaction step still waiting for its lock can be cancelled, so
// they publish no reason; a step running its statement publishes the reason
// Cancel would give.
func TestPublishCancelDeclineMatchesTheCancelDecision(t *testing.T) {
	const holder = "48213"
	cases := []struct {
		name    string
		build   bool
		single  bool
		waiting bool
		bound   time.Duration
		want    string
	}{
		{name: "index build", build: true},
		{name: "single-transaction step waiting for its lock", single: true, waiting: true},
		{name: "running statement", single: true,
			want: "a running PostgreSQL statement other than an index build cannot be cancelled: it commits or fails on its own"},
		{name: "running constraint validation", bound: 24 * time.Hour,
			want: "a running constraint validation cannot be cancelled: it ends on its own within 1d (validate_max_duration), and leaves the constraint NOT VALID if the scan does not finish"},
		{name: "multi-transaction step waiting for its lock", waiting: true,
			want: "a running PostgreSQL statement other than an index build cannot be cancelled: it commits or fails on its own"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			result := engine.ProgressResult{Metadata: map[string]string{apitypes.CancelDeclineMetadataKey: "stale"}}
			if tc.waiting {
				result.Metadata[apitypes.LockHolderPIDMetadataKey] = holder
			}
			publishCancelDecline(&result, tc.build, tc.single, tc.bound)
			reason, ok := result.Metadata[apitypes.CancelDeclineMetadataKey]
			if tc.want == "" {
				assert.False(t, ok, "a cancel could act, so no reason is published")
				return
			}
			assert.Equal(t, tc.want, reason)
			decline := runningStepCancelDecline(tc.single, tc.waiting, tc.bound)
			require.Error(t, decline)
			assert.Equal(t, decline.Error(), reason, "the published reason is the one Cancel gives")
		})
	}
}
