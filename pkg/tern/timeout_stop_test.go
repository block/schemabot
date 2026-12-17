package tern

import (
	"errors"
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
