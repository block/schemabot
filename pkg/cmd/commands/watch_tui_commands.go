package commands

import (
	"fmt"
	"sort"
	"time"

	tea "charm.land/bubbletea/v2"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/cmd/client"
	"github.com/block/schemabot/pkg/cmd/internal/templates"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/ui"
)

// Commands (async operations)

// pollInterval is the base polling interval between progress fetches.
const pollInterval = 2 * time.Second

// maxPollInterval is the ceiling for exponential backoff on consecutive errors.
const maxPollInterval = 30 * time.Second

var (
	callStartAPI   = client.CallStartAPI
	callCutoverAPI = client.CallCutoverAPI
)

// fetchErrorBackoff is the wait before the next progress poll after this many
// consecutive failed fetches: the base interval doubled per failure, capped at
// maxPollInterval. Every watch surface backs off on the same schedule.
func fetchErrorBackoff(consecutiveErrors int) time.Duration {
	return min(pollInterval<<min(consecutiveErrors, 4), maxPollInterval)
}

func (m WatchModel) tick() tea.Cmd {
	return tea.Tick(m.nextPollDelay(), func(t time.Time) tea.Msg {
		return tickMsg(t)
	})
}

// nextPollDelay is the wait before the next progress poll: the base interval
// while polls succeed, and after a failure the fetch-error backoff stretched to
// any delay the failed response asked for, the same rule the log and JSON
// watches follow.
func (m WatchModel) nextPollDelay() time.Duration {
	if m.consecutiveErrors == 0 {
		return pollInterval
	}
	return max(fetchErrorBackoff(m.consecutiveErrors), m.requestedRetryDelay)
}

func (m WatchModel) fetchProgress() tea.Cmd {
	return func() tea.Msg {
		result, err := client.GetProgress(m.endpoint, m.applyID)
		if err != nil {
			return progressMsg{
				errorMsg:   applyNotFoundOr(m.applyID, err).Error(),
				failed:     true,
				retryable:  isRetryableFetchError(err),
				retryAfter: requestedRetryDelay(err),
			}
		}

		return parseProgressResult(result)
	}
}

func (m WatchModel) triggerDeploy() tea.Cmd {
	return func() tea.Msg {
		result, err := callStartAPI(m.endpoint, m.environment, m.applyID)
		if err != nil {
			return deployResultMsg{success: false, err: err}
		}

		if !result.Accepted {
			errMsg := result.ErrorMessage
			if errMsg == "" {
				errMsg = "deploy not accepted"
			}
			return deployResultMsg{success: false, err: fmt.Errorf("%s", errMsg)}
		}

		return deployResultMsg{success: true}
	}
}

func (m WatchModel) triggerCutover(request int) tea.Cmd {
	return func() tea.Msg {
		result, err := callCutoverAPI(m.endpoint, m.environment, m.applyID)
		if err != nil {
			return cutoverResultMsg{success: false, err: err, request: request}
		}

		if !result.Accepted {
			errMsg := result.ErrorMessage
			if errMsg == "" {
				errMsg = "cutover not accepted"
			}
			return cutoverResultMsg{success: false, err: fmt.Errorf("%s", errMsg), request: request}
		}

		return cutoverResultMsg{success: true, request: request}
	}
}

// triggerStop sends the command the watcher offers: cancel where the engine
// can only cancel, and stop everywhere else.
func (m WatchModel) triggerStop() tea.Cmd {
	if m.stopCommand() == presentation.StopCommandCancel {
		return m.triggerCancel()
	}
	return func() tea.Msg {
		result, err := client.CallStopAPI(m.endpoint, m.environment, m.applyID)
		if err != nil {
			return stopResultMsg{success: false, err: err}
		}

		if !result.Accepted {
			errMsg := result.ErrorMessage
			if errMsg == "" {
				errMsg = "stop not accepted"
			}
			return stopResultMsg{success: false, err: fmt.Errorf("%s", errMsg)}
		}

		// Pass through informational message (e.g. "Schema change already completed")
		return stopResultMsg{success: true, message: result.ErrorMessage}
	}
}

// triggerCancel cancels the apply for the c key.
func (m WatchModel) triggerCancel() tea.Cmd {
	return func() tea.Msg {
		result, err := client.CallCancelAPI(m.endpoint, m.environment, m.applyID)
		if err != nil {
			return stopResultMsg{success: false, err: err}
		}
		if !result.Accepted {
			errMsg := result.ErrorMessage
			if errMsg == "" {
				errMsg = "cancel not accepted"
			}
			return stopResultMsg{success: false, err: fmt.Errorf("%s", errMsg)}
		}
		return stopResultMsg{success: true, message: result.ErrorMessage}
	}
}

func (m WatchModel) triggerSkipRevert() tea.Cmd {
	return func() tea.Msg {
		result, err := client.CallSkipRevertAPI(m.endpoint, m.environment, m.applyID)
		if err != nil {
			return stopResultMsg{success: false, err: err}
		}

		if !result.Accepted {
			errMsg := result.ErrorMessage
			if errMsg == "" {
				errMsg = "skip-revert not accepted"
			}
			return stopResultMsg{success: false, err: fmt.Errorf("%s", errMsg)}
		}

		return stopResultMsg{success: true, message: "Revert window closed"}
	}
}

// Helper functions

func parseProgressResult(result *apitypes.ProgressResponse) progressMsg {
	data := templates.ParseProgressResponse(result)

	return progressMsg{
		state:        data.State,
		tables:       data.Tables,
		operations:   data.Operations,
		released:     data.Released,
		sharded:      data.Sharded,
		atOnce:       data.MaxOperationsAtOnce,
		deferCutover: data.Options["defer_cutover"] == "true",
		rollback:     data.IsRollback(),
		stoppedBy:    data.StoppedByFreeze,
		left:         data.LeftConstraints,
		errorMsg:     data.ErrorMessage,
		// Raw: the model sends the apply ID and environment back to the
		// server, and cleans them where it prints them.
		applyID:     result.ApplyID,
		database:    data.Database,
		environment: result.Environment,
		engine:      data.Engine,
		metadata:    data.Metadata,
		buildWork:   data.BuildWork,
		stepsTotal:  data.StepsTotal,
		progress:    result,
	}
}

func sortTablesByProgress(tables []templates.TableProgress) {
	sort.SliceStable(tables, func(i, j int) bool {
		return ui.TableStatePriority(state.NormalizeTaskStatus(tables[i].Status)) <
			ui.TableStatePriority(state.NormalizeTaskStatus(tables[j].Status))
	})
}

// sortStoppedByProgress sorts stopped tables so the one with progress shows first.
func sortStoppedByProgress(tables []templates.TableProgress) {
	sort.SliceStable(tables, func(i, j int) bool {
		// Tables with progress (were actively running) come first
		if tables[i].PercentComplete != tables[j].PercentComplete {
			return tables[i].PercentComplete > tables[j].PercentComplete
		}
		return false
	})
}

func isTableStopped(s string) bool {
	return state.IsState(s, state.Apply.Stopped)
}

// watchHasEnded reports whether the apply has reached a state the watch
// exits on: any terminal apply state, or no active schema change to follow.
// It reads the terminal set from pkg/state, so a terminal state added there
// ends the watch without a change here.
func (m WatchModel) watchHasEnded() bool {
	return state.IsTerminalApplyState(m.state) || state.IsState(m.state, state.NoActiveChange)
}

// isEffectivelyStopped returns true if the apply is effectively stopped.
// This is true if:
// - The overall state is stopped
// - OR any table has stopped status (in atomic mode, if one stops, all stop)
// Note: stopTriggered alone does NOT count — we wait for the backend to confirm
// the stop so the progress data reflects the true final state of each table.
func (m WatchModel) isEffectivelyStopped() bool {
	if state.IsState(m.state, state.Apply.Stopped) {
		return true
	}
	// Check if any table is stopped (backend may not have updated apply state yet)
	for _, t := range m.tables {
		if isTableStopped(t.Status) {
			return true
		}
	}
	return false
}
