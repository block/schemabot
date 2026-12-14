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
	// cutoverRequestedFor names the rollout member whose cutover was next when
	// Enter asked for one, empty when the apply named none.
	cutoverRequestedFor string
	skipRevertTriggered bool
	skipRevertAt        time.Time // When skip-revert was triggered (for timeout)
	stopTriggered       bool
	// cancelConfirming is whether the operator pressed c and the watcher is
	// asking them to press y. A cancel cannot be resumed, so it takes two
	// different keys, and a held c that the terminal repeats never sends it.
	cancelConfirming bool
	// changeGateAnswer is what the freeze gate said to the last start or
	// cutover this watcher sent, as lines the footer shows. It outlives
	// errorMsg, which the next poll clears, and stays until the operator
	// presses Enter again or the apply leaves the state it was refused in.
	changeGateAnswer []string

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
	released     bool                      // apply-level release latch: a released pause runs degraded, not paused
	sharded      bool                      // one change fanned out across its keyspaces' shards
	atOnce       int                       // how many of the apply's operations the server runs at once
	deferCutover bool                      // the apply waits for an operator at each cutover
	rollback     bool                      // the apply is a rollback of an earlier one
	stoppedBy    *apitypes.FreezeStopRef   // the freeze that stopped the apply, nil when none did
	left         []apitypes.LeftConstraint // constraints a cancelled or failed schema change could not remove
	errorMsg     string                    // Human-readable error message
	failed       bool                      // true when the API call didn't return usable progress data
	retryable    bool                      // when failed, whether the TUI should keep polling
	retryAfter   time.Duration             // when failed, the delay the response asked for before the next poll
	applyID      string                    // Populated from progress responses
	database     string                    // Populated from apply-id progress responses
	environment  string                    // Populated from apply-id progress responses
	engine       string                    // Engine name (e.g., "Spirit", "PlanetScale")
	metadata     map[string]string         // Engine metadata (e.g., deploy_request_url)
	buildWork    apitypes.BuildWork        // the engine's index build in flight, if any
	stepsTotal   int                       // statements the engine runs for the apply
}

type cutoverResultMsg struct {
	success bool
	err     error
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
		if m.cutoverTriggered && m.requestedCutoverTookEffect() {
			// From here the polled state says whether a cutover is underway,
			// and a later wait for one is the next cutover for Enter to ask for.
			m.cutoverTriggered = false
		}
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
		m = m.withCutoverResult(msg)
		// Continue polling - next tick will fetch updated state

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

// controlErrorText is the error a refused start, cutover, stop, cancel or
// skip-revert shows in the watch. The text is the server's, and the view prints
// it inside one styled line, so its control runes are removed and its line
// breaks collapsed: they would otherwise reach the terminal and redraw or
// break the frame.
func controlErrorText(err error) string {
	return ui.TerminalSafeInline(err.Error())
}

// withCutoverResult records the server's answer to the cutover Enter asked for.
// After any refusal the polled state says whether a cutover is underway, so
// Enter can ask again, and the server refuses a second cutover while one is in
// flight.
func (m WatchModel) withCutoverResult(msg cutoverResultMsg) WatchModel {
	if msg.err == nil {
		return m
	}
	m.cutoverTriggered = false
	if lines, ok := m.changeGateLines("cutover", msg.err); ok {
		m.changeGateAnswer = lines
		return m
	}
	m.errorMsg = controlErrorText(msg.err)
	return m
}

// cuttingOver reports whether a cutover is underway, or was requested from this
// watcher and no poll has shown it take effect yet. During cutover the watcher
// ignores every key but q.
func (m WatchModel) cuttingOver() bool {
	return state.IsState(m.state, state.Apply.CuttingOver) || m.cutoverTriggered
}

// requestedCutoverTookEffect reports whether the latest poll shows that the
// cutover this watcher asked for has started or finished. Polls taken before
// the drive picks the request up still read waiting_for_cutover with the same
// member next, so they leave the request standing. The apply leaving
// waiting_for_cutover (cutting over, in its revert window, ended) shows the
// cutover started. A different member next shows a cutover that finished
// between two polls.
func (m WatchModel) requestedCutoverTookEffect() bool {
	if !state.IsState(m.state, state.Apply.WaitingForCutover) {
		return true
	}
	return m.nextCutoverMember() != m.cutoverRequestedFor
}

// nextCutoverMember names the rollout member whose cutover runs next, empty
// when none is ready for its cutover.
func (m WatchModel) nextCutoverMember() string {
	model := presentation.Derive(presentation.ResumeClaimed(m.state, templates.ProgressOperationsForPresentation(m.operations, m.tables, m.released)))
	if model.NextAction.Kind != presentation.NextActionCutover {
		return ""
	}
	return model.NextAction.Name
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
		m.cutoverRequestedFor = m.nextCutoverMember()
		m.changeGateAnswer = nil
		return m, m.triggerCutover()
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
