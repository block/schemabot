package commands

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"charm.land/bubbles/v2/spinner"
	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/cmd/internal/templates"
	"github.com/block/schemabot/pkg/cmd/internal/termui"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/ui"
)

// WatchModel is the Bubbletea model for watching apply progress.
type WatchModel struct {
	// Config
	endpoint            string
	database            string
	environment         string
	applyID             string // When set, fetches progress by apply ID instead of database/environment
	allowControlActions bool
	deployTriggered     bool
	cutoverTriggered    bool
	skipRevertTriggered bool
	skipRevertAt        time.Time // When skip-revert was triggered (for timeout)
	stopTriggered       bool
	// cancelConfirming is whether the operator pressed c and the watcher is
	// asking them to press y. A cancel cannot be resumed, so it takes two
	// different keys, and a held c that the terminal repeats never sends it.
	cancelConfirming bool
	// changeGateAnswer is what the freeze gate said to the last start or
	// cutover this watcher sent, or why the apply refused that cutover, as
	// lines the footer shows. It outlives errorMsg, which the next poll
	// clears, and stays until the operator presses Enter again or the apply
	// leaves the state it was refused in.
	changeGateAnswer []string
	// cutover follows the cutover this watcher asked for, nil until Enter
	// asks for one. It reads the polls the way the cutover command's watch
	// does, so the two agree on when that cutover ran or was refused.
	cutover *cutoverWatch
	// lastProgress is the latest progress answer, which a cutover request
	// starts its watch from.
	lastProgress *apitypes.ProgressResponse
	// cutoverRequests counts the cutovers Enter has asked for, so an answer
	// that arrives after a later request is told apart from that request's.
	cutoverRequests int

	// State from API
	state      string
	tables     []templates.TableProgress
	operations []templates.ProgressOperation
	released   bool // apply-level release latch: a released pause runs degraded, not paused
	// sharded is whether the apply is one change fanned out across its
	// keyspaces' shards, so it renders without operation sections.
	sharded bool
	// maxOperationsAtOnce is how many of the apply's operations the server
	// runs at once, stated beside a running rollout's counts.
	maxOperationsAtOnce int
	// deferCutover is whether the apply waits for an operator at each cutover.
	deferCutover bool
	// rollback is whether the apply is a rollback of an earlier one, so a
	// failure names the rollback and how to finish the undo.
	rollback bool
	// stoppedByFreeze names the freeze that stopped the apply, nil when an
	// operator stopped it or it is not stopped.
	stoppedByFreeze *apitypes.FreezeStopRef
	// leftConstraints are the constraints a cancelled or failed schema change
	// added and could not remove, empty when it left none.
	leftConstraints []apitypes.LeftConstraint
	// errorMsg is the error the view shows. It is display text only: a failed
	// poll the watch is still retrying or a refused control request leaves it
	// set while the watch carries on, so it does not decide the exit status.
	errorMsg string
	// applyError is the apply's own error from the latest poll that
	// succeeded, which says why a retrying apply failed its last attempt.
	// Unlike errorMsg, a failed poll or a refused control request never sets
	// it.
	applyError string
	// followFailed is whether the watch ended because it could not follow the
	// apply: the server answered with a permanent error, or polls kept failing
	// until the watch gave up.
	followFailed bool

	// Engine metadata
	engine           string // "Spirit", "PlanetScale", etc.
	deployRequestURL string
	metadata         map[string]string // Full metadata from progress response
	// buildWork and stepsTotal say what the engine is running, which decides
	// whether the s (or c) key can end it (presentation.StopCommand).
	buildWork  apitypes.BuildWork
	stepsTotal int

	// UI state
	// windowHeight is the terminal's height in rows, zero until the first
	// window size message arrives.
	windowHeight int
	// windowWidth is the terminal's width in columns, zero until the first
	// window size message arrives.
	windowWidth        int
	pastPending        bool
	detached           bool
	quitting           bool
	spinner            spinner.Model
	activityLabelFrame int
	startedAt          time.Time
	initialized        bool
	consecutiveErrors  int // Consecutive fetch failures (drives backoff)
	// requestedRetryDelay is the delay the last failed fetch asked for, which
	// stretches the backoff before the next poll.
	requestedRetryDelay time.Duration
}

var activityLabelFrames = []string{"⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"}

// Messages
type tickMsg time.Time

type progressMsg struct {
	state        string
	tables       []templates.TableProgress
	operations   []templates.ProgressOperation
	released     bool                       // apply-level release latch: a released pause runs degraded, not paused
	sharded      bool                       // one change fanned out across its keyspaces' shards
	atOnce       int                        // how many of the apply's operations the server runs at once
	deferCutover bool                       // the apply waits for an operator at each cutover
	rollback     bool                       // the apply is a rollback of an earlier one
	stoppedBy    *apitypes.FreezeStopRef    // the freeze that stopped the apply, nil when none did
	left         []apitypes.LeftConstraint  // constraints a cancelled or failed schema change could not remove
	errorMsg     string                     // Human-readable error message
	failed       bool                       // true when the API call didn't return usable progress data
	retryable    bool                       // when failed, whether the TUI should keep polling
	retryAfter   time.Duration              // when failed, the delay the response asked for before the next poll
	applyID      string                     // Populated from progress responses
	database     string                     // Populated from apply-id progress responses
	environment  string                     // Populated from apply-id progress responses
	engine       string                     // Engine name (e.g., "Spirit", "PlanetScale")
	metadata     map[string]string          // Engine metadata (e.g., deploy_request_url)
	buildWork    apitypes.BuildWork         // the engine's index build in flight, if any
	stepsTotal   int                        // statements the engine runs for the apply
	progress     *apitypes.ProgressResponse // the answer this message was read from, nil for a failed fetch
}

type cutoverResultMsg struct {
	success bool
	err     error
	// request is the cutoverRequests count of the Enter press this answers.
	request int
}

type deployResultMsg struct {
	success bool
	err     error
}

type stopResultMsg struct {
	success bool
	err     error
	message string // Informational message from backend (e.g. "Schema change already completed")
}

// NewWatchModel creates a new WatchModel.
func NewWatchModel(endpoint, database, environment string, allowControlActions bool) WatchModel {
	s := spinner.New()
	s.Spinner = spinner.Dot
	s.Style = lipgloss.NewStyle().Foreground(lipgloss.Color("205"))

	return WatchModel{
		endpoint:            endpoint,
		database:            database,
		environment:         environment,
		allowControlActions: allowControlActions,
		spinner:             s,
		startedAt:           time.Now(),
	}
}

// Init implements tea.Model.
func (m WatchModel) Init() tea.Cmd {
	return tea.Batch(
		m.fetchProgress(),
		m.tick(),
		m.spinner.Tick,
	)
}

// Update implements tea.Model.
func (m WatchModel) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.WindowSizeMsg:
		m.windowHeight = msg.Height
		m.windowWidth = msg.Width
		return m, nil

	case tea.KeyPressMsg:
		if m.cancelConfirming {
			if model, cmd, handled := m.answerCancelConfirmation(msg); handled {
				return model, cmd
			}
		}
		if isEnterKey(msg) {
			return m.handleEnterKey()
		}

		switch msg.String() {
		case "esc", "ctrl+c":
			m.cancelConfirming = false
			// Don't allow detach during cutover
			if m.cuttingOver() {
				return m, nil
			}
			m.detached = true
			return m, tea.Quit
		case "q":
			m.quitting = true
			return m, tea.Quit
		case "s", "c":
			// Stop or cancel the schema change, whichever its engine accepts
			if m.stopKeyAvailable() && !m.stopTriggered && m.keyRequestsStopCommand(msg.String()) {
				if m.stopCommand() == presentation.StopCommandCancel {
					m.cancelConfirming = true
					return m, nil
				}
				m.stopTriggered = true
				return m, m.triggerStop()
			}
		}

	case tickMsg:
		return m, tea.Batch(m.fetchProgress(), m.tick())

	case progressMsg:
		if msg.failed && msg.retryable {
			// Transient error (connection refused, timeout, engine_unavailable).
			// Preserve last known state and tables, keep polling with backoff
			// until the same bound the non-interactive watches give up at.
			m.consecutiveErrors++
			m.errorMsg = msg.errorMsg
			m.requestedRetryDelay = msg.retryAfter
			if m.consecutiveErrors >= maxConsecutiveProgressFailures {
				m.errorMsg = progressGiveUpMessage(m.applyID, m.environment, m.consecutiveErrors) + ": " + msg.errorMsg
				m.initialized = true
				m.followFailed = true
				return m, tea.Quit
			}
			return m, nil
		}
		if msg.failed && !msg.retryable {
			// Permanent error (not_found, invalid_request, deployment_not_found).
			m.errorMsg = msg.errorMsg
			m.initialized = true
			m.followFailed = true
			return m, tea.Quit
		}

		m.consecutiveErrors = 0
		m.errorMsg = ""
		m.requestedRetryDelay = 0
		if !state.IsState(msg.state, m.state) {
			// The refusal answered a key pressed in the old state; in a new
			// one Enter asks for something else, so its guidance is stale.
			m.changeGateAnswer = nil
		}
		m.state = msg.state
		if msg.progress != nil {
			m.lastProgress = msg.progress
		}
		if !state.IsState(m.state, state.Apply.WaitingForCutover) {
			// The apply has moved past the state the request was made in, so
			// the polled state now tells whether a cutover is underway. A later
			// return to waiting is a new cutover for Enter to ask for.
			m.cutoverTriggered = false
		}
		if m.cutover != nil && msg.progress != nil {
			m = m.followRequestedCutover(msg.progress)
		}
		if !state.IsState(m.state, state.Apply.Pending) {
			m.pastPending = true
		}

		m.tables = msg.tables
		m.operations = msg.operations
		m.released = msg.released
		m.sharded = msg.sharded
		m.maxOperationsAtOnce = msg.atOnce
		m.deferCutover = msg.deferCutover
		m.rollback = msg.rollback
		m.stoppedByFreeze = msg.stoppedBy
		m.leftConstraints = msg.left
		m.errorMsg = msg.errorMsg
		// The server records one attempt's error with and without the
		// failed table's name in front, so the shown reason changes only
		// when the error does, never between the two forms.
		if presentation.TableTaskError(msg.errorMsg, tableNames(msg.engine, msg.tables)...) != presentation.TableTaskError(m.applyError, tableNames(msg.engine, msg.tables)...) {
			m.applyError = msg.errorMsg
		}
		m.buildWork = msg.buildWork
		m.stepsTotal = msg.stepsTotal
		if m.cancelConfirming && (!m.stopKeyAvailable() || m.stopCommand() != presentation.StopCommandCancel) {
			// The apply moved past the point a cancel acts on, so the
			// question no longer applies and a late y must not send one.
			m.cancelConfirming = false
		}

		// Timeout skip-revert if state hasn't transitioned after 10s.
		if m.skipRevertTriggered && !m.skipRevertAt.IsZero() &&
			state.IsState(m.state, state.Apply.RevertWindow) &&
			time.Since(m.skipRevertAt) > 10*time.Second {
			m.skipRevertTriggered = false
			m.errorMsg = "skip-revert timed out — press Enter to retry"
		}
		m.initialized = true
		// Populate applyID/database/environment from response
		if m.applyID == "" && msg.applyID != "" {
			m.applyID = msg.applyID
		}
		if m.database == "" && msg.database != "" {
			m.database = msg.database
		}
		if m.environment == "" && msg.environment != "" {
			m.environment = msg.environment
		}
		if m.engine == "" && msg.engine != "" {
			m.engine = msg.engine
		}
		if msg.metadata != nil {
			m.metadata = msg.metadata
			if m.deployRequestURL == "" {
				if url := msg.metadata["deploy_request_url"]; url != "" {
					m.deployRequestURL = url
				}
			}
		}

		// Propagate instant DDL from metadata to tables so the label
		// renders correctly even if the per-table flag hasn't arrived yet.
		if m.metadata != nil && m.metadata["is_instant"] == "true" {
			for i := range m.tables {
				m.tables[i].IsInstant = true
			}
		}

		if m.watchHasEnded() {
			return m, tea.Quit
		}

	case cutoverResultMsg:
		return m.handleCutoverResult(msg), nil

	case deployResultMsg:
		if lines, ok := m.changeGateLines("start", msg.err); ok {
			m.changeGateAnswer = lines
		} else if msg.err != nil {
			m.errorMsg = controlErrorText(msg.err)
		}
		if msg.err != nil {
			m.deployTriggered = false // Allow retry
		}
		// Continue polling - next tick will fetch updated state

	case stopResultMsg:
		if msg.err != nil {
			m.errorMsg = controlErrorText(msg.err)
			m.stopTriggered = false       // Allow retry
			m.skipRevertTriggered = false // Allow retry
		} else if msg.message != "" {
			// Backend returned an informational message (e.g. apply completed before stop)
			// Clear stop state so the TUI transitions cleanly to the completion view
			m.stopTriggered = false
		}
		// Continue polling - next tick will fetch updated state

	case spinner.TickMsg:
		var cmd tea.Cmd
		m.activityLabelFrame = (m.activityLabelFrame + 1) % len(activityLabelFrames)
		m.spinner, cmd = m.spinner.Update(msg)
		return m, cmd
	}

	return m, nil
}

// handleCutoverResult records the answer to a cutover request. Polling
// continues either way, and the next tick fetches the updated state.
func (m WatchModel) handleCutoverResult(msg cutoverResultMsg) WatchModel {
	if msg.request != m.cutoverRequests {
		// The answer to an earlier Enter arrived after a later one asked
		// for the next cutover, so it says nothing about that request.
		return m
	}
	if lines, ok := m.changeGateLines("cutover", msg.err); ok {
		m.changeGateAnswer = lines
	} else if msg.err != nil {
		m.errorMsg = controlErrorText(msg.err)
		if state.IsState(m.state, state.Apply.WaitingForCutover) {
			// The waiting views do not show errorMsg, and the next poll
			// clears it, so the footer keeps the error until Enter or a
			// state change.
			m.changeGateAnswer = []string{cutoverRequestFailed("✗ The cutover request failed", m.errorMsg) + ". Press Enter to try again."}
		}
	}
	if msg.err != nil {
		// After any error the polled state says whether the cutover began,
		// and Enter can ask for it again, which the server answers as
		// already in progress when it did.
		m.cutoverTriggered = false
	}
	return m
}

// controlErrorText is the error a refused start, cutover, stop, cancel or
// skip-revert shows in the watch. The text is the server's, and the view prints
// it inside one styled line, so its control runes are removed and its line
// breaks collapsed: they would otherwise reach the terminal and redraw or
// break the frame.
func controlErrorText(err error) string {
	return ui.TerminalSafeInline(err.Error())
}

// followRequestedCutover reads one poll after this watcher asked for a cutover,
// whatever state the apply is in, so a poll that lands while the apply is
// stored as cutting over still records the request. The watcher takes keys
// again once the requested cutover has run, even when it ran between two polls,
// or once the apply refused it, whose reason the footer then shows. Either
// outcome ends the following.
func (m WatchModel) followRequestedCutover(progress *apitypes.ProgressResponse) WatchModel {
	m.cutover.observe(progress)
	// A failed request is a refusal only once the apply is back to waiting
	// for cutover. The next turn can also be a deployment's review gate, so
	// it is checked in every state.
	if state.IsState(progress.State, state.Apply.WaitingForCutover) {
		if req := m.cutover.refusal(progress); req != nil {
			m.changeGateAnswer = []string{cutoverRequestFailed("✗ The cutover request failed", ui.TerminalSafeInline(req.ErrorMessage)) + ". Press Enter to try again."}
			m.cutoverTriggered = false
			m.cutover = nil
			return m
		}
	}
	if m.cutover.nextTurnWaiting(progress) {
		m.cutoverTriggered = false
		m.cutover = nil
	}
	return m
}

// cuttingOver reports whether a cutover is underway, or was requested from this
// watcher and has neither been seen to run nor been refused. During cutover
// the watcher ignores every key but q.
func (m WatchModel) cuttingOver() bool {
	return state.IsState(m.state, state.Apply.CuttingOver) || m.cutoverTriggered
}

// stopKeyAvailable reports whether the apply is in a state the s or c key
// ends, so a footer advertises the key exactly where pressing it acts. An
// engine that can end none of the work in flight offers no key.
func (m WatchModel) stopKeyAvailable() bool {
	if m.cuttingOver() || m.stopCommand() == presentation.StopCommandNone {
		return false
	}
	return state.IsRunningApplyState(m.state) || state.IsState(m.state, state.Apply.WaitingForDeploy, state.Apply.WaitingForCutover)
}

func isEnterKey(msg tea.KeyPressMsg) bool {
	return msg.String() == "enter" || msg.String() == "ctrl+j"
}

func (m WatchModel) handleEnterKey() (tea.Model, tea.Cmd) {
	// Trigger deploy if waiting for deploy and not already triggered
	if state.IsState(m.state, state.Apply.WaitingForDeploy) && m.allowControlActions && !m.deployTriggered {
		m.deployTriggered = true
		m.changeGateAnswer = nil
		return m, m.triggerDeploy()
	}
	// Trigger cutover if waiting and not already triggered
	if state.IsState(m.state, state.Apply.WaitingForCutover) && m.allowControlActions && !m.cutoverTriggered {
		m.cutoverTriggered = true
		m.changeGateAnswer = nil
		m.cutover = newCutoverWatch(m.lastProgress)
		m.cutoverRequests++
		return m, m.triggerCutover(m.cutoverRequests)
	}
	// Trigger skip-revert if in revert window
	if state.IsState(m.state, state.Apply.RevertWindow) && !m.skipRevertTriggered {
		m.skipRevertTriggered = true
		m.skipRevertAt = time.Now()
		return m, m.triggerSkipRevert()
	}
	return m, nil
}

// WatchApplyProgressTUI uses Bubbletea to display progress.
func WatchApplyProgressTUI(endpoint, database, environment string, allowControlActions bool) error {
	model := NewWatchModel(endpoint, database, environment, allowControlActions)
	return runWatchModel(model)
}

// watchControlledApply is the interactive watch of an apply: the one apply
// and rollback open in the interactive format, and the one start and release
// follow by default. It needs a terminal, so it is a variable that tests can
// stand in for.
var watchControlledApply = watchApplyProgressByApplyIDWithEnvironment

// watchApplyProgressByApplyIDWithEnvironment watches progress and keeps the
// known environment available for control operations before the first progress payload.
func watchApplyProgressByApplyIDWithEnvironment(endpoint, applyID, environment string, allowControlActions bool) error {
	model := NewWatchModel(endpoint, "", environment, allowControlActions)
	model.applyID = applyID
	return runWatchModel(model)
}

// drainStdin discards any pending bytes on stdin so that leftover input
// from a prior prompt (e.g., confirmation "yes" + key repeat) doesn't
// leak into the Bubbletea event loop.
// runWatchModel runs a WatchModel and returns the result.
func runWatchModel(model WatchModel) (err error) {
	// Print apply context even on panic so operators never lose the apply ID.
	defer func() {
		if r := recover(); r != nil {
			printExitContext(model.applyID, "", model.environment)
			err = fmt.Errorf("unexpected error: %v", r)
		}
	}()

	// Don't use alt-screen - render inline for seamless experience
	p := tea.NewProgram(model, tea.WithColorProfile(termui.Profile(os.Stdout, ui.Colors)))
	finalModel, err := p.Run()
	return watchExit(model, finalModel, err)
}

// watchExit is the result of a watch whose program has returned. An interrupt
// signal reaches the program as a signal rather than a keystroke when stdin is
// not a terminal, and ends it with tea.ErrInterrupted; that is the operator
// leaving, the same as a Ctrl-C keystroke, so it exits as a detach rather than
// as an error. Any other run error is reported as it is. Otherwise the final
// model decides, as exitError says.
func watchExit(started WatchModel, finalModel tea.Model, runErr error) error {
	m, ok := finalModel.(WatchModel)
	if !ok {
		m = started
	}
	if errors.Is(runErr, tea.ErrInterrupted) {
		printExitContext(m.applyID, m.deployRequestURL, m.environment)
		return detachedFromWatch()
	}
	if runErr != nil {
		printExitContext(started.applyID, "", started.environment)
		return runErr
	}

	// Completed applies render their apply ID in the success line. Other exits
	// need explicit context so operators can resume monitoring or investigate.
	if state.IsTerminalApplyState(m.state) && !state.IsState(m.state, state.Apply.Completed) {
		fmt.Print(formatEndedExitContext(m.applyID, m.deployRequestURL, m.environment))
	} else if !state.IsState(m.state, state.Apply.Completed) {
		printExitContext(m.applyID, m.deployRequestURL, m.environment)
	}

	return m.exitError()
}

// exitError is the watch's exit status for its final model, the same rule the
// non-interactive watch follows. A watch that could not follow the apply fails.
// A watch that followed the apply to its end exits as applyEndExit says: only a
// completed apply succeeds, and the view already shows the outcome, including
// the start command for a stopped apply. Anything else is the operator leaving
// while the apply carries on (Esc, Ctrl-C, q, or SIGTERM), including leaving
// before the first poll has answered: that is not an outcome, so it exits
// ExitInterrupted, the status a Ctrl-C ends a log watch with, rather than 0,
// which a script reads as the schema change being done, or 1, which it reads
// as the apply having failed.
func (m WatchModel) exitError() error {
	switch {
	case m.followFailed:
		return ErrSilent
	case m.initialized && m.watchHasEnded():
		return applyEndExit(m.state)
	default:
		return detachedFromWatch()
	}
}

// printExitContext prints apply context on any TUI exit so operators
// can resume monitoring or find the apply in PlanetScale.
func printExitContext(applyID, deployRequestURL, environment string) {
	msg := formatExitContext(applyID, deployRequestURL, environment)
	if msg != "" {
		fmt.Print(msg)
	}
}

// formatExitContext builds the exit context message with apply ID, deploy
// request URL, and resume command. Returns empty string if no apply ID. Both
// values can come from a server response, so their control runes are removed.
func formatExitContext(applyID, deployRequestURL, environment string) string {
	return exitContext(applyID, deployRequestURL, environment, "Resume:")
}

// formatEndedExitContext is the exit context of an apply that has ended. It
// cannot be resumed, so the progress command is offered as its status rather
// than as a way back in.
func formatEndedExitContext(applyID, deployRequestURL, environment string) string {
	return exitContext(applyID, deployRequestURL, environment, "Status:")
}

func exitContext(applyID, deployRequestURL, environment, commandLabel string) string {
	if applyID == "" {
		return ""
	}
	deployRequestURL = ui.TerminalSafeLine(deployRequestURL)
	var b strings.Builder
	b.WriteString("\n")
	fmt.Fprintf(&b, "  Apply ID:  %s\n", ui.TerminalSafeLine(applyID))
	if deployRequestURL != "" {
		fmt.Fprintf(&b, "  Deploy Request:  %s\n", deployRequestURL)
	}
	fmt.Fprintf(&b, "  %-10s %s\n", commandLabel, templates.ProgressCommand(applyID, environment))
	b.WriteString("\n")
	return b.String()
}

// answerCancelConfirmation handles a key pressed while the watcher asks
// whether to cancel, and reports whether it consumed the key. y sends the
// cancel. c leaves the question up, so a held c that the terminal repeats
// neither cancels nor withdraws the question. Ctrl+C is not consumed: it
// withdraws the question and detaches as it always does. Any other key keeps
// the apply running and does nothing else, so a stray Enter cannot start a
// cutover the operator never asked for.
func (m WatchModel) answerCancelConfirmation(msg tea.KeyPressMsg) (WatchModel, tea.Cmd, bool) {
	switch msg.String() {
	case "y":
		m.cancelConfirming = false
		m.stopTriggered = true
		return m, m.triggerStop(), true
	case "c":
		return m, nil, true
	case "ctrl+c":
		return m, nil, false
	default:
		m.cancelConfirming = false
		return m, nil, true
	}
}
