package tern

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// timeoutStopWait is one manual wait the drive gives up on after
// waitingForManualActionTimeout.
type timeoutStopWait struct {
	name       string
	options    storage.ApplyOptions
	engine     engine.State
	taskState  string
	waitingFor string
}

var timeoutStopWaits = []timeoutStopWait{
	{
		name:       "deferred deploy",
		options:    storage.ApplyOptions{DeferDeploy: true},
		engine:     engine.StateWaitingForDeploy,
		taskState:  state.Task.WaitingForDeploy,
		waitingFor: "deploy",
	},
	{
		name:       "deferred cutover",
		options:    storage.ApplyOptions{DeferCutover: true},
		engine:     engine.StateWaitingForCutover,
		taskState:  state.Task.WaitingForCutover,
		waitingFor: "cutover",
	},
}

// newTimeoutStopFixture returns a tick fixture whose apply has waited at the
// given manual wait for longer than waitingForManualActionTimeout.
func newTimeoutStopFixture(wait timeoutStopWait) *revertWindowTickFixture {
	f := newRevertWindowTickFixture(wait.options)
	f.tasks[0].State = wait.taskState
	f.eng.progressResult = waitingProgress(wait)
	f.ps.lastTaskState = taskStateFromProgressResult(f.eng.progressResult)
	f.ps.stateEnteredAt = time.Now().Add(-waitingForManualActionTimeout - time.Hour)
	return f
}

func waitingProgress(wait timeoutStopWait) *engine.ProgressResult {
	return &engine.ProgressResult{
		State:  wait.engine,
		Tables: []engine.TableProgress{{Namespace: "testdb", Table: "users", State: wait.taskState, Progress: 100}},
	}
}

// An apply deferred its deploy or cutover and nobody acted for longer than the
// timeout, so the drive stops it. The stop is sent at every progress tick until
// the engine stops, because the apply stays in the waiting state until then.
// The timeline hears that the wait timed out once, however many ticks the stop
// takes, and hears an engine answer that is not an acceptance once.
func TestTimedOutManualWaitSendsStopEveryTickButRecordsOnce(t *testing.T) {
	for _, wait := range timeoutStopWaits {
		for _, answer := range []struct {
			name         string
			configure    func(*fakeControlEngine)
			wantRefusal  string
			wantRefusals int
		}{
			{
				name: "engine refuses",
				configure: func(e *fakeControlEngine) {
					e.stopResult = &engine.ControlResult{Accepted: false, Message: "the deploy request is locked"}
				},
				wantRefusal:  "the deploy request is locked",
				wantRefusals: 1,
			},
			{
				name:         "engine returns no result",
				configure:    func(e *fakeControlEngine) { e.stopNoResult = true },
				wantRefusal:  "the engine returned no result for the stop",
				wantRefusals: 1,
			},
			{
				name:      "engine returns an error",
				configure: func(e *fakeControlEngine) { e.stopErr = errors.New("connection reset by peer") },
			},
		} {
			t.Run(wait.name+"/"+answer.name, func(t *testing.T) {
				f := newTimeoutStopFixture(wait)
				answer.configure(f.eng)

				for range 3 {
					require.False(t, f.tick(t), "the drive keeps polling until the engine stops")
				}

				assert.Equal(t, 3, f.eng.stopCount, "the stop is sent at every tick")
				assert.Equal(t, 1, countLogMessagesContaining(f.logs.logs, "Waiting for "+wait.waitingFor+" timed out after"),
					"the timeout is recorded once")
				assert.Equal(t, answer.wantRefusals, countLogMessagesContaining(f.logs.logs, "did not stop the apply"),
					"a refusal is recorded once")
				if answer.wantRefusal != "" {
					assert.True(t, hasLogMessageContaining(f.logs.logs, answer.wantRefusal), "the timeline carries the engine's reason")
				}
				assert.Zero(t, countLogMessagesContaining(f.logs.logs, "has failed for"),
					"an error inside the escalation window is not on the timeline")
			})
		}
	}
}

// A stop that keeps failing with an error stays off the timeline until it has
// failed for timeoutStopEscalationAfter, then lands there once while the drive
// keeps sending the stop.
func TestTimedOutManualWaitEscalatesAFailingStopOnce(t *testing.T) {
	for _, wait := range timeoutStopWaits {
		t.Run(wait.name, func(t *testing.T) {
			f := newTimeoutStopFixture(wait)
			f.eng.stopErr = errors.New("connection reset by peer")
			f.ps.timeoutStop.failingSince = time.Now().Add(-timeoutStopEscalationAfter - time.Minute)

			f.tick(t)
			f.tick(t)

			assert.Equal(t, 2, f.eng.stopCount, "escalation does not stop the retries")
			assert.Equal(t, 1, countLogMessagesContaining(f.logs.logs, "Stopping the apply after its wait for "+wait.waitingFor+" timed out has failed for"),
				"the escalation is recorded once")
			assert.Equal(t, 1, countLogMessagesContaining(f.logs.logs, "timed out after"), "the timeout is recorded once")
		})
	}
}

// When the apply leaves the waiting state, what the drive recorded is
// forgotten, so a later timeout of a new wait is recorded again.
func TestTimedOutManualWaitRecordsAgainAfterTheApplyLeavesTheWait(t *testing.T) {
	for _, wait := range timeoutStopWaits {
		t.Run(wait.name, func(t *testing.T) {
			f := newTimeoutStopFixture(wait)
			f.eng.stopResult = &engine.ControlResult{Accepted: false, Message: "the deploy request is locked"}
			f.tick(t)
			f.tick(t)
			require.Equal(t, 1, countLogMessagesContaining(f.logs.logs, "timed out after"))

			f.eng.progressResult = &engine.ProgressResult{
				State:  engine.StateRunning,
				Tables: []engine.TableProgress{{Namespace: "testdb", Table: "users", State: state.Task.Running, Progress: 10}},
			}
			f.tick(t)
			assert.Equal(t, 2, f.eng.stopCount, "an apply that is running again is not stopped")
			assert.Equal(t, timeoutStopState{}, f.ps.timeoutStop, "leaving the wait forgets what was recorded")

			f.eng.progressResult = waitingProgress(wait)
			f.tick(t)
			f.ps.stateEnteredAt = time.Now().Add(-waitingForManualActionTimeout - time.Hour)
			f.tick(t)
			f.tick(t)

			assert.Equal(t, 4, f.eng.stopCount)
			assert.Equal(t, 2, countLogMessagesContaining(f.logs.logs, "timed out after"), "the second wait's timeout is recorded")
			assert.Equal(t, 2, countLogMessagesContaining(f.logs.logs, "did not stop the apply"), "the second wait's refusal is recorded")
		})
	}
}

// failFirstAppendStore fails the first write of a timeline event whose
// message contains failing, and stores every other write.
type failFirstAppendStore struct {
	*mockApplyLogStore
	failing string
	failed  bool
}

func (s *failFirstAppendStore) Append(ctx context.Context, log *storage.ApplyLog) error {
	if !s.failed && strings.Contains(log.Message, s.failing) {
		s.failed = true
		return errors.New("append failed")
	}
	return s.mockApplyLogStore.Append(ctx, log)
}

// A timeline event the drive records once is written again at the next tick
// when its first write fails, so a storage error does not lose it for the
// rest of the drive claim.
func TestTimedOutManualWaitRecordsAnEventAgainWhenItsWriteFailed(t *testing.T) {
	for _, event := range []struct {
		name      string
		message   string
		configure func(*revertWindowTickFixture)
	}{
		{
			name:    "the timeout",
			message: "timed out after",
			configure: func(f *revertWindowTickFixture) {
				f.eng.stopResult = &engine.ControlResult{Accepted: false, Message: "the deploy request is locked"}
			},
		},
		{
			name:    "the refusal",
			message: "did not stop the apply",
			configure: func(f *revertWindowTickFixture) {
				f.eng.stopResult = &engine.ControlResult{Accepted: false, Message: "the deploy request is locked"}
			},
		},
		{
			name:    "the escalation",
			message: "has failed for",
			configure: func(f *revertWindowTickFixture) {
				f.eng.stopErr = errors.New("connection reset by peer")
				f.ps.timeoutStop.failingSince = time.Now().Add(-timeoutStopEscalationAfter - time.Minute)
			},
		},
	} {
		t.Run(event.name, func(t *testing.T) {
			f := newTimeoutStopFixture(timeoutStopWaits[1])
			event.configure(f)
			f.client.storage.(*exactProgressStorage).logs = &failFirstAppendStore{mockApplyLogStore: f.logs, failing: event.message}

			for range 3 {
				f.tick(t)
			}

			assert.Equal(t, 1, countLogMessagesContaining(f.logs.logs, event.message),
				"the event whose first write failed lands at the next tick, and only once")
		})
	}
}

// An accepted stop ends the stop's failure streak, so an error after it starts
// a new escalation window instead of escalating at once from the earlier one.
func TestTimedOutManualWaitAcceptedStopEndsTheFailureStreak(t *testing.T) {
	f := newTimeoutStopFixture(timeoutStopWaits[1])
	f.ps.timeoutStop.failingSince = time.Now().Add(-time.Hour)

	f.tick(t) // the engine accepts the stop
	f.eng.stopErr = errors.New("connection reset by peer")
	f.tick(t)

	assert.Zero(t, countLogMessagesContaining(f.logs.logs, "has failed for"),
		"the error after the accepted stop is inside a new escalation window")
}

// An engine can accept the stop and still report the wait for a few ticks
// while it carries the stop out. The server log says it accepted the stop at
// Info once, not on every tick.
func TestTimedOutManualWaitLogsAnAcceptedStopOnce(t *testing.T) {
	f := newTimeoutStopFixture(timeoutStopWaits[1])
	var logs bytes.Buffer
	f.client.logger = slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelInfo}))

	for range 3 {
		f.tick(t)
	}

	assert.Equal(t, 3, f.eng.stopCount, "the stop is sent at every tick until the engine stops")
	assert.Equal(t, 1, strings.Count(logs.String(), "the engine accepted the stop for the timed-out wait"))
}

const day = 24 * time.Hour

// recordedStateChange is a state change an earlier drive claim recorded on the
// apply's timeline, ago before now.
func recordedStateChange(oldState, newState string, ago time.Duration) *storage.ApplyLog {
	return &storage.ApplyLog{
		ApplyID:   12,
		EventType: storage.LogEventStateTransition,
		Message:   "State changed to " + newState,
		OldState:  oldState,
		NewState:  newState,
		CreatedAt: time.Now().Add(-ago),
	}
}

// newTimeoutStopClaim returns a tick fixture for a new drive claim, after a
// restart or a lease handover, of an apply at the given manual wait: the poll
// state has seen no state yet and counts no wait, and the apply's timeline
// holds the state changes earlier claims recorded. The apply was created long
// before any of them.
func newTimeoutStopClaim(wait timeoutStopWait, timeline ...*storage.ApplyLog) *revertWindowTickFixture {
	f := newTimeoutStopFixture(wait)
	f.apply.CreatedAt = time.Now().Add(-30 * day)
	f.logs.logs = timeline
	f.ps = &atomicPollState{lastProgressLog: time.Now()}
	return f
}

// An apply deferred its deploy or cutover 15 days ago, and the server
// restarted 5 days ago. The new drive claim's first tick finds on the timeline
// when the wait began, so it stops the apply and records the timeout at once
// instead of counting another 14 days. SchemaBot recovering the apply and the
// engine running again before it reported the wait again did not end it.
func TestTimedOutManualWaitStopsOnTheFirstTickOfALaterClaim(t *testing.T) {
	for _, wait := range timeoutStopWaits {
		t.Run(wait.name, func(t *testing.T) {
			f := newTimeoutStopClaim(wait,
				recordedStateChange(state.Apply.Pending, state.Apply.Running, 16*day),
				recordedStateChange(state.Task.Running, wait.taskState, 15*day),
				recordedStateChange(wait.taskState, state.Task.Recovering, 5*day),
				recordedStateChange("", state.Task.Running, 5*day),
				recordedStateChange(state.Task.Running, wait.taskState, 5*day),
			)

			require.False(t, f.tick(t))

			assert.Equal(t, 1, f.eng.stopCount, "the first tick stops the timed-out wait")
			assert.Equal(t, 1, countLogMessagesContaining(f.logs.logs, "Waiting for "+wait.waitingFor+" timed out after"),
				"the first tick records the timeout")
		})
	}
}

// An apply deferred its deploy or cutover a day ago. A new drive claim keeps
// counting from then, so it sends no stop and records no timeout.
func TestTimedOutManualWaitLaterClaimKeepsAYoungWait(t *testing.T) {
	for _, wait := range timeoutStopWaits {
		t.Run(wait.name, func(t *testing.T) {
			entered := recordedStateChange(state.Task.Running, wait.taskState, day)
			f := newTimeoutStopClaim(wait, recordedStateChange(state.Apply.Pending, state.Apply.Running, 2*day), entered)

			f.tick(t)

			assert.Zero(t, f.eng.stopCount)
			assert.Zero(t, countLogMessagesContaining(f.logs.logs, "timed out after"))
			assert.Equal(t, entered.CreatedAt, f.ps.stateEnteredAt, "the claim counts the wait from when it began")
		})
	}
}

// An operator stopped an apply that had waited 20 days and started it again,
// and it has waited again for 2 days since. The stop ended the first wait, so
// a new drive claim counts the second wait from its own start.
func TestTimedOutManualWaitLaterClaimCountsOnlyTheCurrentWait(t *testing.T) {
	for _, wait := range timeoutStopWaits {
		t.Run(wait.name, func(t *testing.T) {
			entered := recordedStateChange(state.Task.Running, wait.taskState, 2*day)
			f := newTimeoutStopClaim(wait,
				recordedStateChange(state.Task.Running, wait.taskState, 20*day),
				recordedStateChange(wait.taskState, state.Task.Stopped, 3*day),
				recordedStateChange(state.Task.Stopped, state.Task.Running, 3*day),
				entered,
			)

			f.tick(t)

			assert.Zero(t, f.eng.stopCount)
			assert.Equal(t, entered.CreatedAt, f.ps.stateEnteredAt)
		})
	}
}

// failingListLogStore cannot read the apply's timeline.
type failingListLogStore struct {
	*mockApplyLogStore
}

func (s *failingListLogStore) List(context.Context, storage.ApplyLogFilter) ([]*storage.ApplyLog, error) {
	return nil, errors.New("connection refused")
}

// When the timeline records no start for the wait, or cannot be read, a new
// drive claim counts the wait from its first tick, so it sends no stop.
func TestTimedOutManualWaitLaterClaimWithoutARecordedStartCountsFromItsFirstTick(t *testing.T) {
	for _, wait := range timeoutStopWaits {
		for _, timeline := range []struct {
			name      string
			configure func(*revertWindowTickFixture)
		}{
			{name: "no recorded start", configure: func(*revertWindowTickFixture) {}},
			{name: "unreadable timeline", configure: func(f *revertWindowTickFixture) {
				f.client.storage.(*exactProgressStorage).logs = &failingListLogStore{mockApplyLogStore: f.logs}
			}},
		} {
			t.Run(wait.name+"/"+timeline.name, func(t *testing.T) {
				f := newTimeoutStopClaim(wait)
				timeline.configure(f)
				before := time.Now()

				f.tick(t)

				assert.Zero(t, f.eng.stopCount)
				assert.False(t, f.ps.stateEnteredAt.Before(before), "the wait counts from the claim's first tick")
			})
		}
	}
}

// The wait began at the oldest entry entering it that no other state change
// follows, apart from SchemaBot resuming the apply. Entries that name no new
// state, and entries of other kinds, say nothing about the wait.
func TestManualWaitStartOnTimeline(t *testing.T) {
	wait := state.Task.WaitingForCutover
	began := recordedStateChange(state.Task.Running, wait, 15*day)
	timeout := recordedStateChange("", "", day)
	progress := recordedStateChange("", state.Task.Stopped, day)
	progress.EventType = storage.LogEventInfo

	for _, tc := range []struct {
		name     string
		timeline []*storage.ApplyLog
		want     time.Time
	}{
		{name: "empty timeline"},
		{
			name:     "a wait that began under an earlier claim",
			timeline: []*storage.ApplyLog{began, timeout, progress, recordedStateChange("", wait, 3*day)},
			want:     began.CreatedAt,
		},
		{
			name: "the other manual wait is a different wait",
			timeline: []*storage.ApplyLog{
				recordedStateChange(state.Task.Running, state.Task.WaitingForDeploy, 20*day),
				began,
			},
			want: began.CreatedAt,
		},
		{
			name:     "the apply has left the wait",
			timeline: []*storage.ApplyLog{began, recordedStateChange(wait, state.Task.CuttingOver, day)},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, manualWaitStartOnTimeline(tc.timeline, wait))
		})
	}
}
