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
