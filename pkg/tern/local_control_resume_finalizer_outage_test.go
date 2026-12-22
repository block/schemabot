package tern

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// outageTestOperatorPollInterval stands in for api.OperatorPollInterval, the
// longest a paused finalizer waits for the claim that re-drives it. The api
// package imports this one, so the test cannot read the constant itself.
const outageTestOperatorPollInterval = 10 * time.Second

// outageTestFailedPollRun is how long one drive's run of failed progress polls
// lasts at the default poll interval with no jitter: the waits after the first
// failure up to the one that spends the budget, 1, 2, 4 and 8 intervals and
// then the 16-interval cap.
const outageTestFailedPollRun = (1 + 2 + 4 + 8 + 16*(maxConsecutiveProgressPollErrors-5)) * defaultTaskPollInterval

// finalizerOutageOperationStore adds to the in-memory operation store the
// writes a group_finalizer drive makes, and records any write that would move
// a failed row, which nothing may revive (ST-2).
type finalizerOutageOperationStore struct {
	*mockApplyOperationStore
	revivals []string
}

func (s *finalizerOutageOperationStore) noteRevival(id int64, to string) {
	if op := s.ops[id]; op != nil && state.IsState(op.State, state.ApplyOperation.Failed) {
		s.revivals = append(s.revivals, to)
	}
}

func (s *finalizerOutageOperationStore) MarkStarted(_ context.Context, id int64) error {
	op, ok := s.ops[id]
	if !ok {
		return storage.ErrApplyOperationNotFound
	}
	s.noteRevival(id, state.ApplyOperation.Running)
	if op.StartedAt == nil {
		now := time.Now()
		op.StartedAt = &now
	}
	op.State = state.ApplyOperation.Running
	return nil
}

func (s *finalizerOutageOperationStore) MarkFailedRetryable(ctx context.Context, id int64, errMsg string) error {
	s.noteRevival(id, state.ApplyOperation.FailedRetryable)
	return s.mockApplyOperationStore.MarkFailedRetryable(ctx, id, errMsg)
}

func (s *finalizerOutageOperationStore) GetEngineResumeState(_ context.Context, id int64) (*storage.EngineResumeState, error) {
	op, ok := s.ops[id]
	if !ok {
		return nil, storage.ErrApplyOperationNotFound
	}
	if op.EngineResumeContext == "" && op.EngineResumeMetadata == "" {
		return nil, storage.ErrEngineResumeStateNotFound
	}
	return &storage.EngineResumeState{ApplyOperationID: id, MigrationContext: op.EngineResumeContext, Metadata: op.EngineResumeMetadata}, nil
}

func (s *finalizerOutageOperationStore) ClearEngineResumeState(_ context.Context, id int64) error {
	op, ok := s.ops[id]
	if !ok {
		return storage.ErrApplyOperationNotFound
	}
	op.EngineResumeContext, op.EngineResumeMetadata = "", ""
	return nil
}

// finalizerOutageStorage serves the finalizer's operation store in place of the
// plain in-memory one.
type finalizerOutageStorage struct {
	*mockStorage
	ops *finalizerOutageOperationStore
}

func (s *finalizerOutageStorage) ApplyOperations() storage.ApplyOperationStore { return s.ops }

// finalizerOutageEngine accepts the finalizer's VSchema deploy and answers
// its progress polls with progress, recording the row's state and attempt at
// every poll.
type finalizerOutageEngine struct {
	engine.Engine
	progress func() (*engine.ProgressResult, error)
	polls    []finalizerOutagePoll
}

// finalizerOutagePoll is the finalizer row as one progress poll found it.
type finalizerOutagePoll struct {
	at      time.Duration
	state   string
	attempt int
}

func (e *finalizerOutageEngine) Name() string { return "finalizer-outage" }

func (e *finalizerOutageEngine) Apply(context.Context, *engine.ApplyRequest) (*engine.ApplyResult, error) {
	return &engine.ApplyResult{Accepted: true, ResumeState: &engine.ResumeState{MigrationContext: "deploy-ns-0"}}, nil
}

func (e *finalizerOutageEngine) Progress(context.Context, *engine.ProgressRequest) (*engine.ProgressResult, error) {
	return e.progress()
}

// finalizerOutageFixture is one group_finalizer whose deploy the engine
// accepts, driven by a client with the default poll interval and no jitter.
type finalizerOutageFixture struct {
	client *LocalClient
	eng    *finalizerOutageEngine
	ops    *finalizerOutageOperationStore
	apply  *storage.Apply
	op     *storage.ApplyOperation
	start  time.Time
}

func newFinalizerOutageFixture(progress func(elapsed time.Duration) (*engine.ProgressResult, error)) *finalizerOutageFixture {
	op := &storage.ApplyOperation{
		ID: 3, ApplyID: 1, Deployment: "orders", Target: "orders",
		OperationKey: "ns_0/group_finalizer", OperationKind: storage.ApplyOperationKindGroupFinalizer,
		State: state.ApplyOperation.Pending,
	}
	ops := &finalizerOutageOperationStore{mockApplyOperationStore: &mockApplyOperationStore{ops: map[int64]*storage.ApplyOperation{
		1: {ID: 1, ApplyID: 1, Deployment: "orders", Target: "orders", OperationKey: "ns_0", OperationKind: storage.ApplyOperationKindWork, State: state.ApplyOperation.Completed},
		3: op,
	}}}
	plan := &storage.Plan{ID: 1, PlanIdentifier: "plan-finalizer-outage", Database: "orders", Namespaces: map[string]*storage.NamespacePlanData{
		"ns_0": {Artifacts: map[string]string{storage.VSchemaArtifactName: `{"sharded": true}`}},
	}}
	f := &finalizerOutageFixture{
		ops:   ops,
		op:    op,
		apply: &storage.Apply{ID: 1, ApplyIdentifier: "apply-finalizer-outage", PlanID: 1, Database: "orders", DatabaseType: storage.DatabaseTypeVitess, State: state.Apply.Running},
		start: time.Now(),
	}
	f.eng = &finalizerOutageEngine{}
	f.eng.progress = func() (*engine.ProgressResult, error) {
		f.eng.polls = append(f.eng.polls, finalizerOutagePoll{at: time.Since(f.start), state: op.State, attempt: op.Attempt})
		return progress(time.Since(f.start))
	}
	f.client = &LocalClient{
		config:             LocalConfig{Database: "orders", Type: storage.DatabaseTypeVitess},
		logger:             discardLogger(),
		storage:            &finalizerOutageStorage{mockStorage: &mockStorage{plans: &mockPlanStore{plan: plan}}, ops: ops},
		planetscaleEngine:  f.eng,
		progressPollJitter: noProgressPollJitter,
	}
	return f
}

// driveUntilSettled drives the finalizer the way the operator does. A drive
// that leaves the row failed_retryable is re-driven at the next operator poll
// while the row has recovery attempts left, and that redispatch spends one
// (FindNextApplyOperation); a row whose budget is spent is failed for good
// (ExpireRetryable). It returns when the row is completed or failed.
func (f *finalizerOutageFixture) driveUntilSettled(t *testing.T) {
	t.Helper()
	for {
		require.NoError(t, f.client.driveGroupFinalizer(t.Context(), f.apply, f.op), "a stored pause is the drive's outcome, not a drive failure")
		switch {
		case state.IsState(f.op.State, state.ApplyOperation.Completed):
			return
		case !state.IsState(f.op.State, state.ApplyOperation.FailedRetryable):
			require.Failf(t, "unexpected finalizer state", "the drive left the row %s", f.op.State)
		case f.op.Attempt >= storage.MaxRecoveryAttempts:
			f.op.State = state.ApplyOperation.Failed
			return
		}
		time.Sleep(outageTestOperatorPollInterval)
		f.op.Attempt++
		f.op.State = state.ApplyOperation.Running
	}
}

// firstRedriveAt returns how long after the finalizer started its first
// re-drive began, read from the first poll that found an attempt spent.
func (f *finalizerOutageFixture) firstRedriveAt(t *testing.T) time.Duration {
	t.Helper()
	for _, poll := range f.eng.polls {
		if poll.attempt > 0 {
			return poll.at
		}
	}
	require.Fail(t, "the finalizer was never re-driven")
	return 0
}

func connectionRefused(time.Duration) (*engine.ProgressResult, error) {
	return nil, engine.NewOutageError(errors.New("get deploy request: dial tcp 10.0.0.1:443: connect: connection refused"))
}

// The progress endpoint of a VSchema deploy the engine accepted goes down and
// stays down. For the first hour after the finalizer started, its drive keeps
// polling at the capped backoff: the row reads running and spends no recovery
// attempt. Once the allowance runs out, the run of failed polls pauses the row
// and every re-drive spends an attempt as before, so the finalizer still
// fails for good a bounded time later and is never revived (ST-2, ST-9).
func TestGroupFinalizer_ProgressOutageSpendsNoAttemptUntilTheAllowanceRunsOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFinalizerOutageFixture(connectionRefused)

		f.driveUntilSettled(t)

		redriveAt := f.firstRedriveAt(t)
		for _, poll := range f.eng.polls {
			if poll.at < finalizerProgressOutageAllowance {
				assert.Equal(t, state.ApplyOperation.Running, poll.state, "the finalizer is not paused while the allowance lasts (poll at %s)", poll.at)
				assert.Zero(t, poll.attempt, "the outage spends no attempt while the allowance lasts (poll at %s)", poll.at)
			}
		}
		firstPause := redriveAt - outageTestOperatorPollInterval
		assert.GreaterOrEqual(t, firstPause, finalizerProgressOutageAllowance, "the first drive pauses only once the allowance has run out")
		assert.Less(t, firstPause, finalizerProgressOutageAllowance+progressPollBackoffCapMultiple*defaultTaskPollInterval,
			"the first drive pauses on the first failed poll after the allowance runs out")

		assert.Equal(t, state.ApplyOperation.Failed, f.op.State)
		assert.Equal(t, storage.MaxRecoveryAttempts, f.op.Attempt)
		assert.Equal(t, firstPause+storage.MaxRecoveryAttempts*(outageTestOperatorPollInterval+outageTestFailedPollRun), time.Since(f.start),
			"after the allowance every re-drive spends an attempt on one run of failed polls")
		assert.Contains(t, f.op.ErrorMessage, "the progress outage allowance ended at", "the pause says the allowance was spent")
		assert.Empty(t, f.ops.revivals, "no write moves a failed finalizer (ST-2)")
	})
}

// A progress endpoint that fails with an error the engine does not report as
// a provider outage gets no allowance: each drive pauses after one run of
// failed polls and each re-drive spends an attempt, so the whole budget is
// spent in about ten minutes and the finalizer fails for good, even though
// the allowance, measured from its start, has not run out.
func TestGroupFinalizer_NonTransportProgressErrorsSpendTheBudgetAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFinalizerOutageFixture(func(time.Duration) (*engine.ProgressResult, error) {
			return nil, errors.New("get deploy request: decode response: unexpected end of JSON input")
		})

		f.driveUntilSettled(t)

		assert.Equal(t, outageTestOperatorPollInterval+outageTestFailedPollRun, f.firstRedriveAt(t),
			"the first drive pauses after one run of failed polls")
		assert.Equal(t, state.ApplyOperation.Failed, f.op.State)
		assert.Equal(t, storage.MaxRecoveryAttempts, f.op.Attempt)
		budget := outageTestFailedPollRun + storage.MaxRecoveryAttempts*(outageTestOperatorPollInterval+outageTestFailedPollRun)
		assert.Equal(t, budget, time.Since(f.start))
		assert.Less(t, budget, finalizerProgressOutageAllowance)
		assert.Contains(t, f.op.ErrorMessage, "not all of them a provider outage", "the pause says why no allowance applied")
		assert.Empty(t, f.ops.revivals, "no write moves a failed finalizer (ST-2)")
	})
}

// A run of outage errors broken by one error of another kind loses the
// allowance for the rest of that run: the drive pauses when the run reaches
// the poll budget and the re-drive spends an attempt.
func TestGroupFinalizer_OneNonTransportErrorEndsTheAllowanceForItsRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		polls := 0
		f := newFinalizerOutageFixture(func(elapsed time.Duration) (*engine.ProgressResult, error) {
			polls++
			if polls == 3 {
				return nil, errors.New("get deploy request: decode response: unexpected end of JSON input")
			}
			if elapsed >= outageTestFailedPollRun+outageTestOperatorPollInterval {
				return &engine.ProgressResult{State: engine.StateCompleted}, nil
			}
			return connectionRefused(elapsed)
		})

		f.driveUntilSettled(t)

		assert.Equal(t, state.ApplyOperation.Completed, f.op.State)
		assert.Equal(t, 1, f.op.Attempt, "the run with an error that is not an outage spends an attempt")
		assert.Equal(t, outageTestOperatorPollInterval+outageTestFailedPollRun, f.firstRedriveAt(t))
	})
}

// A 30-minute progress outage gets the allowance in either form an engine can
// report it: by type whatever its text says, such as an edge's 502 page in
// front of the provider's API, or, from an engine that does not report
// outages by type such as one a host registers, as a transport failure in the
// error's text. Either way the drive keeps polling past the poll budget and
// follows the deploy to completion without a pause or a spent attempt.
func TestGroupFinalizer_ProgressOutageGetsTheAllowanceTypedOrNot(t *testing.T) {
	tests := []struct {
		name   string
		outage error
	}{
		{name: "reported by type", outage: engine.NewOutageError(errors.New("get deploy request: 502 Bad Gateway"))},
		{name: "untyped transport failure", outage: errors.New("get deploy request: dial tcp 10.0.0.1:443: connect: connection refused")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const outage = 30 * time.Minute
				f := newFinalizerOutageFixture(func(elapsed time.Duration) (*engine.ProgressResult, error) {
					if elapsed < outage {
						return nil, tt.outage
					}
					return &engine.ProgressResult{State: engine.StateCompleted}, nil
				})

				f.driveUntilSettled(t)

				assert.Equal(t, state.ApplyOperation.Completed, f.op.State)
				assert.Zero(t, f.op.Attempt, "the outage spends no attempt")
				assert.Greater(t, len(f.eng.polls), 3*maxConsecutiveProgressPollErrors, "the drive kept polling past the poll budget")
			})
		})
	}
}

// A progress outage that ends inside the allowance costs the finalizer
// nothing: the drive that saw it follows the deploy to completion without a
// pause or a spent attempt.
func TestGroupFinalizer_ProgressOutageInsideTheAllowanceCompletesWithoutSpendingAnAttempt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const outage = 45 * time.Minute
		f := newFinalizerOutageFixture(func(elapsed time.Duration) (*engine.ProgressResult, error) {
			if elapsed < outage {
				return connectionRefused(elapsed)
			}
			return &engine.ProgressResult{State: engine.StateCompleted}, nil
		})

		f.driveUntilSettled(t)

		assert.Equal(t, state.ApplyOperation.Completed, f.op.State)
		assert.Zero(t, f.op.Attempt)
		assert.Less(t, time.Since(f.start), outage+progressPollBackoffCapMultiple*defaultTaskPollInterval)
		for _, poll := range f.eng.polls {
			assert.Equal(t, state.ApplyOperation.Running, poll.state)
		}
	})
}

// A poll that answers ends the run, and with it the mark an error that is not
// an outage left on that run. A later outage inside the allowance therefore gets
// the allowance again: the drive follows the deploy to completion without a
// pause or a spent attempt.
func TestGroupFinalizer_AnsweredPollRestoresTheAllowanceForTheNextRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const outagePolls = 2 * maxConsecutiveProgressPollErrors
		polls := 0
		f := newFinalizerOutageFixture(func(elapsed time.Duration) (*engine.ProgressResult, error) {
			polls++
			switch {
			case polls == 1:
				return nil, errors.New("get deploy request: decode response: unexpected end of JSON input")
			case polls == 2:
				return &engine.ProgressResult{State: engine.StateRunning}, nil
			case polls <= 2+outagePolls:
				return connectionRefused(elapsed)
			default:
				return &engine.ProgressResult{State: engine.StateCompleted}, nil
			}
		})

		f.driveUntilSettled(t)

		assert.Equal(t, state.ApplyOperation.Completed, f.op.State)
		assert.Zero(t, f.op.Attempt, "the outage after the answered poll spends no attempt")
		assert.Len(t, f.eng.polls, 3+outagePolls, "one drive followed the deploy through both runs")
	})
}

// A drive whose context is cancelled while it rides out an outage, as the
// operation heartbeat does when this driver loses the lease, records nothing:
// the row stays running with no attempt spent and no error, so the driver
// that holds the lease now takes it over.
func TestGroupFinalizer_DriveCancelledInsideTheAllowanceRecordsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const cancelAfter = 20 * time.Minute
		f := newFinalizerOutageFixture(connectionRefused)
		f.op.State = state.ApplyOperation.Running
		ctx, cancel := context.WithTimeout(t.Context(), cancelAfter)
		defer cancel()

		err := f.client.driveGroupFinalizer(ctx, f.apply, f.op)

		require.ErrorIs(t, err, context.DeadlineExceeded, "a cancelled drive returns its context's error")
		require.Greater(t, len(f.eng.polls), maxConsecutiveProgressPollErrors, "the drive was inside the allowance when it was cancelled")
		assert.Equal(t, state.ApplyOperation.Running, f.op.State)
		assert.Zero(t, f.op.Attempt)
		assert.Empty(t, f.op.ErrorMessage)
		assert.Empty(t, f.ops.revivals)
	})
}

// Past the poll budget the drive warns on every tenth failed poll rather than
// each one, and says once when the endpoint answers again, so an hour-long
// outage leaves a readable log with its first and last failures.
func TestGroupFinalizer_ProgressOutageLogsEveryTenthFailureAndTheRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const outage = 30 * time.Minute
		f := newFinalizerOutageFixture(func(elapsed time.Duration) (*engine.ProgressResult, error) {
			if elapsed < outage {
				return connectionRefused(elapsed)
			}
			return &engine.ProgressResult{State: engine.StateCompleted}, nil
		})
		var records []capturedLog
		f.client.logger = slog.New(captureHandler{records: &records})

		f.driveUntilSettled(t)

		failed := len(f.eng.polls) - 1
		require.Greater(t, failed, 3*maxConsecutiveProgressPollErrors, "the outage outlasts several poll budgets")
		var warned []int64
		var recoveries []capturedLog
		for _, rec := range records {
			switch rec.msg {
			case "group_finalizer: transient progress error":
				warned = append(warned, rec.attrs["consecutive_errors"].(int64))
			case "group_finalizer: progress endpoint answered again. The drive follows the deploy without having spent a recovery attempt":
				recoveries = append(recoveries, rec)
			}
		}
		var want []int64
		for n := 1; n <= failed; n++ {
			if n <= maxConsecutiveProgressPollErrors || n%maxConsecutiveProgressPollErrors == 0 {
				want = append(want, int64(n))
			}
		}
		assert.Equal(t, want, warned)
		require.Len(t, recoveries, 1)
		assert.Equal(t, slog.LevelInfo, recoveries[0].level)
		assert.Equal(t, int64(failed), recoveries[0].attrs["failed_polls"])
		assert.Equal(t, f.op.ID, recoveries[0].attrs["apply_operation_id"])
	})
}
