package commands

import (
	"fmt"
	"strings"
	"time"

	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/cmd/cliname"
	"github.com/block/schemabot/pkg/cmd/internal/templates"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/ui"
)

// View implements tea.Model.
// View is the screen as Bubble Tea draws it.
func (m WatchModel) View() tea.View {
	return tea.NewView(m.render())
}

func (m WatchModel) render() string {
	if m.detached {
		return m.detachedView()
	}
	if m.quitting {
		return ""
	}

	// Show spinner until we have data. If there's a fetch error,
	// display it below the spinner so the user knows why it's still loading.
	if !m.initialized {
		s := m.spinner.View() + "Loading...\n"
		if m.errorMsg != "" {
			s += m.fetchErrorLine()
		}
		return s
	}

	// Permanent fetch error (not_found, invalid_request, etc.). Show and exit.
	if m.errorMsg != "" && m.state == "" {
		errStyle := lipgloss.NewStyle().Foreground(lipgloss.Color("9"))
		return errStyle.Render("Error: "+m.errorMsg) + "\n"
	}

	// Handle no active schema change
	if state.IsState(m.state, state.NoActiveChange) {
		return "No active schema change for this database.\n"
	}
	if templates.RendersOperationSections(m.operations, m.sharded) {
		return m.fitToWindow(m.multiDeploymentProgressSections())
	}

	return m.fitToWindow(m.progressSections())
}

// progressSections renders the progress display as its body (the status line
// and tables) and its footer (the outcome or the keys the operator can press),
// so a view too tall for the window can give up body lines and keep the footer.
func (m WatchModel) progressSections() (string, string) {
	var b strings.Builder

	// Sort tables by status priority (failed and halted first, then running, then pending, then completed)
	tables := make([]templates.TableProgress, len(m.tables))
	copy(tables, m.tables)
	sortTablesByProgress(tables)

	var shardFailureCallout string
	if m.sharded {
		shardFailureCallout = templates.ShardFailureCallout(m.state, m.operations, m.tables, m.released)
	}

	// Check if effectively stopped (any table is stopped means the whole apply is stopped)
	effectivelyStopped := m.isEffectivelyStopped()
	if effectivelyStopped {
		sortStoppedByProgress(tables)
	}

	var partlyRetrying string
	if m.sharded {
		partlyRetrying = templates.PartlyRetryingState(m.state, m.operations, m.tables, m.released)
	}

	// Status line with spinner for active states
	// Note: spinner.Dot already includes trailing space
	switch {
	case m.stopAwaitingConfirmation():
		b.WriteString(m.spinner.View() + m.stopPendingLabel() + "\n")
	case effectivelyStopped:
		// Don't show status line - stopped message comes after tables
	case partlyRetrying != "":
		// A retrying sharded apply whose other shards still work reads as
		// running, as `progress --no-watch` and the PR comment read it.
		b.WriteString(m.spinner.View() + partlyRetrying + "\n")
	case state.IsState(m.state, state.Apply.Running) && !m.cutoverTriggered && !m.deployTriggered:
		b.WriteString(m.spinner.View() + "Running...")
		b.WriteString("\n")
	case state.IsState(m.state, state.Apply.CatchingUp) && !m.cutoverTriggered && !m.deployTriggered:
		b.WriteString(m.spinner.View() + "Catching up on accumulated changes...\n")
	case state.IsState(m.state, state.Apply.Checksumming) && !m.cutoverTriggered && !m.deployTriggered:
		b.WriteString(m.spinner.View() + "Checksumming to verify data...\n")
	case state.IsState(m.state, state.Apply.PostChecksum) && !m.cutoverTriggered && !m.deployTriggered:
		b.WriteString(m.spinner.View() + "Data verified, applying final changes...\n")
	case state.IsState(m.state, state.Apply.WaitingForCutover):
		if m.cutoverTriggered {
			b.WriteString(m.spinner.View() + "Cutover triggered, waiting for completion...\n")
		}
	case state.IsState(m.state, state.Apply.Recovering):
		b.WriteString(m.spinner.View() + "Recovering state...\n")
	case state.IsState(m.state, state.Apply.CuttingOver):
		b.WriteString(m.spinner.View() + "Cutting over...\n")
	case state.IsState(m.state, state.Apply.Completed):
		// No status line for completed - just show completion message after tables
	case state.IsState(m.state, state.Apply.Stopped):
		// No status line - show stopped message after tables
	case state.IsState(m.state, state.Apply.PreparingBranch):
		label := "Preparing branch..."
		if m.metadata != nil && m.metadata["existing_branch"] != "" {
			label = "Refreshing branch schema..."
		}
		if m.metadata != nil && m.metadata["status_detail"] != "" {
			label = m.metadata["status_detail"]
		}
		b.WriteString(m.spinner.View() + label + m.elapsed() + "\n")
	case state.IsState(m.state, state.Apply.ApplyingBranchChanges):
		label := "Applying changes to branch..."
		if m.metadata != nil && m.metadata["status_detail"] != "" {
			label = m.metadata["status_detail"]
		}
		b.WriteString(m.spinner.View() + label + m.elapsed() + "\n")
	case state.IsState(m.state, state.Apply.ValidatingBranch):
		b.WriteString(m.spinner.View() + "Validating branch schema..." + m.elapsed() + "\n")
	case state.IsState(m.state, state.Apply.CreatingDeployRequest):
		msg := "Creating deploy request..."
		if m.deployRequestURL != "" {
			msg = fmt.Sprintf("Deploy request created  %s", m.deployRequestURL)
		}
		b.WriteString(m.spinner.View() + msg + m.elapsed() + "\n")
	case state.IsState(m.state, state.Apply.ValidatingDeployRequest):
		msg := "Validating deploy request..."
		if m.deployRequestURL != "" {
			msg = fmt.Sprintf("Validating deploy request  %s", m.deployRequestURL)
		}
		b.WriteString(m.spinner.View() + msg + m.elapsed() + "\n")
	case state.IsState(m.state, state.Apply.Pending) && !m.pastPending:
		b.WriteString(m.spinner.View() + "Queued, starts automatically" + m.elapsed() + "\n")
	}

	if m.sharded {
		if counts := templates.ShardCounts(m.state, m.operations, m.tables, m.released, m.maxOperationsAtOnce); counts != "" {
			fmt.Fprintf(&b, "  Shards:  %s\n", counts)
		}
		if note := templates.ShardedStoppedAtCutoverNote(m.state, m.operations, m.tables, m.released); note != "" {
			fmt.Fprintf(&b, "  ⏹️ %s\n", note)
		}
		// The grouped failure callout, as `progress --no-watch` and the PR
		// comment show it. It stands in for the apply's error, which names
		// only the first failed shard.
		b.WriteString(shardFailureCallout)
	}

	// Keep the PlanetScale deploy request link visible throughout the apply,
	// not only during deploy-request setup, so operators can open the console
	// to inspect a copy in flight. Setup phases already show it inline above;
	// terminal states surface it via the exit context.
	if !state.IsSetupPhase(m.state) && !state.IsTerminalApplyState(m.state) && m.metadata != nil {
		if url := m.metadata["deploy_request_url"]; url != "" {
			fmt.Fprintf(&b, "  Deploy Request:  %s\n", url)
		}
	}

	// Show table progress once past branch setup phases.
	if !state.IsSetupPhase(m.state) {
		m.renderTables(&b, tables)
		b.WriteString(templates.FormatThrottleReference(tables))
	}

	var f strings.Builder
	// Footer based on state
	isCuttingOver := state.IsState(m.state, state.Apply.CuttingOver) || m.cutoverTriggered

	switch {
	case state.IsState(m.state, state.Apply.Completed):
		f.WriteString("\n\n")
		f.WriteString(templates.FormatApplyCompleteWithSummary(countTableProgressChanges(m.tables).summary(), m.applyID))
		f.WriteString("\n")
	case state.IsState(m.state, state.Apply.Failed):
		f.WriteString("\n\n")
		if m.errorMsg != "" && shardFailureCallout == "" {
			errStyle := lipgloss.NewStyle().Foreground(lipgloss.Color("9"))
			f.WriteString(errStyle.Render("Error: "+m.errorMsg) + "\n\n")
		}
		f.WriteString(templates.FormatApplyFailed(m.rollback, m.tables))
		f.WriteString("\n")
		m.writeLeftConstraints(&f, false)
	case state.IsState(m.state, state.Apply.Cancelled):
		f.WriteString("\n\n")
		f.WriteString("🚫 Schema change cancelled.\n")
		f.WriteString(cancelledNextStep(m.engine) + "\n")
		m.writeLeftConstraints(&f, false)
	case state.IsState(m.state, state.Apply.Reverted):
		f.WriteString("\n\n")
		f.WriteString("↩️ Schema change reverted.\n")
		f.WriteString("The schema change was undone after cutover. Start a new apply to make it again.\n")
	case state.IsState(m.state, state.Apply.Reverting):
		f.WriteString("\n\n")
		f.WriteString(m.spinner.View() + "Reverting — undoing the schema change...\n")
	case state.IsState(m.state, state.Apply.RevertWindow, state.Apply.SkippingRevert):
		f.WriteString("\n\n")
		if state.IsState(m.state, state.Apply.SkippingRevert) || m.skipRevertTriggered || (m.metadata != nil && m.metadata["revert_skipped"] == "true") {
			elapsed := ""
			if !m.skipRevertAt.IsZero() {
				elapsed = " (" + ui.FormatHumanDuration(time.Since(m.skipRevertAt)) + ")"
			}
			f.WriteString(m.spinner.View() + "Finalizing — closing revert window..." + elapsed + "\n")
		} else {
			f.WriteString("Schema change deployed. Revert window is open.\n\n")
			f.WriteString("Press Enter to skip revert or ESC to detach\n")
		}
	case effectivelyStopped:
		f.WriteString("\n\n")
		if m.errorMsg != "" && shardFailureCallout == "" {
			errStyle := lipgloss.NewStyle().Foreground(lipgloss.Color("9"))
			f.WriteString(errStyle.Render("Error: "+m.errorMsg) + "\n\n")
		}
		f.WriteString(templates.FormatApplyStopped())
		f.WriteString("\n")
		if text := templates.StoppedByFreezeText(m.stoppedByFreeze, m.applyID, m.environment); text != "" {
			f.WriteString(m.wrapToWindow("⏹️ "+text) + "\n")
		}
		resumeWindow := templates.StoppedResumeWindow(m.state, m.applyID, m.metadata)
		window := templates.FormatResumeWindow(resumeWindow)
		if window != "" {
			f.WriteString(m.wrapToWindow(window) + "\n")
		}
		switch {
		case m.applyID == "":
			fmt.Fprintf(&f, "Use '%s' to find the apply ID.\n", cliname.Command("status", "-d", m.database, "-e", ui.TerminalSafeLine(m.environment)))
		case templates.StoppedCanStart(resumeWindow):
			f.WriteString(templates.FormatStoppedStartCommand(window != "", templates.ControlCommand("start", m.applyID, m.environment)))
		}
	case isCuttingOver:
		// During cutover, show minimal footer - no detach/stop allowed
		f.WriteString("\n\n")
		dimStyle := lipgloss.NewStyle().Faint(true)
		f.WriteString(dimStyle.Render(cutoverInProgressFooter))
		f.WriteString("\n")
	case m.deployTriggered:
		f.WriteString("\n\n")
		f.WriteString(m.spinner.View() + "Deploying...\n")
	case state.IsState(m.state, state.Apply.WaitingForDeploy):
		f.WriteString("\n\n")
		if m.deployRequestURL != "" {
			f.WriteString("Deploy request created: " + m.deployRequestURL + "\n")
		} else {
			f.WriteString("Deploy request created.\n")
		}
		if m.metadata != nil && m.metadata["is_instant"] == "true" {
			f.WriteString("⚡ This change will be applied using instant mode.\n")
		}
		f.WriteString("\n")
		if m.allowControlActions {
			f.WriteString("Press Enter to deploy or proceed via the PlanetScale console (ESC to detach)\n")
		} else {
			if m.applyID != "" {
				fmt.Fprintf(&f, "To proceed: %s\n", templates.ControlCommand("start", m.applyID, m.environment))
			} else {
				fmt.Fprintf(&f, "To find the apply ID: %s\n", cliname.Command("status", "-d", m.database, "-e", ui.TerminalSafeLine(m.environment)))
			}
			f.WriteString("Watching for deploy... (ESC to detach)\n")
		}
	case state.IsState(m.state, state.Apply.WaitingForCutover):
		f.WriteString("\n\n")
		f.WriteString("Row copy complete. All data has been copied and new writes\n")
		f.WriteString("continue to be replicated to keep the shadow table in sync.\n\n")
		if m.allowControlActions {
			f.WriteString("Press Enter to proceed with cutover (or ESC to detach)\n")
		} else {
			if m.applyID != "" {
				fmt.Fprintf(&f, "To proceed: %s\n", templates.ControlCommand("cutover", m.applyID, m.environment))
			} else {
				fmt.Fprintf(&f, "To find the apply ID: %s\n", cliname.Command("status", "-d", m.database, "-e", ui.TerminalSafeLine(m.environment)))
			}
			f.WriteString("Watching for cutover... (ESC to detach)\n")
		}
	case state.IsState(m.state, state.Apply.Recovering):
		f.WriteString("\n\n")
		if pct, ok := recoveringCopyPercent(m.tables); ok {
			fmt.Fprintf(&f, "SchemaBot is recovering after restart.\nRow copy is in progress (%s). Once recovery completes, progress returns to the normal row-copy view. (ESC to detach)\n", pct)
		} else {
			f.WriteString("SchemaBot is recovering after restart.\n")
			f.WriteString("Cutover will be available once recovery completes. (ESC to detach)\n")
		}
	case state.IsState(m.state, state.Apply.FailedRetryable):
		// The attempt that just failed says why, and SchemaBot retries it on
		// its own, so the reason reads as a warning rather than a failure.
		// No stop or cancel acts until the retry starts, so the footer offers
		// only detach.
		f.WriteString("\n\n")
		if line := m.retryingLine(); line != "" && shardFailureCallout == "" {
			f.WriteString(line + "\n\n")
		}
		dimStyle := lipgloss.NewStyle().Faint(true)
		f.WriteString(dimStyle.Render("ESC to detach"))
		f.WriteString("\n")
	case state.IsRunningApplyState(m.state):
		f.WriteString("\n\n")
		// A table waiting to retry while others run carries the same reason
		// on the apply.
		if line := m.retryingLine(); line != "" && shardFailureCallout == "" && tableRetrying(m.tables) {
			f.WriteString(line + "\n\n")
		}
		f.WriteString(m.formatFooter())
		f.WriteString("\n")
		if m.sharded && templates.ShardFailedWhileRunning(m.state, m.operations, m.tables, m.released) {
			f.WriteString(m.wrapToWindow(presentation.RetryOnceSettledNote) + "\n")
		}
	case state.IsSetupPhase(m.state):
		f.WriteString("\n\n")
		dimStyle := lipgloss.NewStyle().Faint(true)
		f.WriteString(dimStyle.Render("ESC to detach"))
		f.WriteString("\n")
	}

	f.WriteString(m.cancelConfirmationFooter())
	f.WriteString(m.changeGateFooter())

	// Fetch error during active progress (mid-flight). State and tables are
	// preserved from the last successful poll; the error tells the user
	// the server is currently unreachable.
	if m.errorMsg != "" && m.consecutiveErrors > 0 {
		f.WriteString("\n")
		f.WriteString(m.fetchErrorLine())
	}

	return b.String(), f.String()
}

// cancelledNextStep is the line under a cancelled apply. Only a PlanetScale
// apply has a deploy request to name.
func cancelledNextStep(engine string) string {
	if strings.EqualFold(engine, storage.EnginePlanetScale) {
		return "The deploy request has been cancelled. Start a new apply to make the change."
	}
	return "Start a new apply to make the change."
}

// retryingLine is why the apply is retrying, from the attempt that failed,
// as the progress command prints it, or "" when the server gave no reason or
// the last poll failed, since the fetch error then explains the screen. It
// reads the apply's own error, never a poll or control request error, as
// presentation.RetryReason shows it, the way the log-line watcher and the
// progress command do.
func (m WatchModel) retryingLine() string {
	if m.consecutiveErrors > 0 || m.followFailed {
		return ""
	}
	reason := presentation.RetryReason(m.applyError, tableNames(m.engine, m.tables), retryingTables(m.tables))
	if reason == "" {
		return ""
	}
	warn := lipgloss.NewStyle().Foreground(lipgloss.Color("11"))
	return warn.Render(m.wrapToWindow("Retrying: " + reason))
}

// tableNames lists the names a failure reason can call the tables.
func tableNames(engine string, tables []templates.TableProgress) []string {
	var names []string
	postgres := presentation.IsPostgresEngine(engine)
	for _, table := range tables {
		names = append(names, presentation.TableReasonNames(postgres, table.Namespace, table.TableName)...)
	}
	return names
}

// retryingTables counts the tables waiting for SchemaBot to retry them.
func retryingTables(tables []templates.TableProgress) int {
	retrying := 0
	for _, table := range tables {
		if state.IsState(table.Status, state.Task.FailedRetryable) {
			retrying++
		}
	}
	return retrying
}

// tableRetrying reports whether a table waits for SchemaBot to retry it.
func tableRetrying(tables []templates.TableProgress) bool {
	for _, table := range tables {
		if state.IsState(table.Status, state.Task.FailedRetryable) {
			return true
		}
	}
	return false
}

// fetchErrorLine formats the fetch error with consecutive failure count.
func (m WatchModel) fetchErrorLine() string {
	errStyle := lipgloss.NewStyle().Foreground(lipgloss.Color("9"))
	label := "Error"
	if m.consecutiveErrors > 1 {
		label = fmt.Sprintf("Error (attempt %d)", m.consecutiveErrors)
	}
	return errStyle.Render(label+": "+m.errorMsg) + "\n"
}

// recoveringCopyPercent returns the least-progressed recovering table's copy
// percent as display text, so the recovery footer never overstates how far
// the slowest table has come.
func recoveringCopyPercent(tables []templates.TableProgress) (string, bool) {
	fraction := 0.0
	text := ""
	found := false
	for _, table := range tables {
		if state.NormalizeTaskStatus(table.Status) != state.Task.Recovering || table.RowsTotal <= 0 || table.PercentComplete >= 100 {
			continue
		}
		if frac := ui.RowCopyFraction(table.PercentComplete, table.RowsCopied, table.RowsTotal); !found || frac < fraction {
			fraction = frac
			text = ui.FormatRowCopyPercent(table.PercentComplete, table.RowsCopied, table.RowsTotal)
		}
		found = true
	}
	return text, found
}

// renderTables renders tables with the shared FormatNamespacedTables /
// FormatTableProgress rendering from the CLI templates.
func (m WatchModel) renderTables(b *strings.Builder, tables []templates.TableProgress) {
	hasNamespaces := false
	for _, t := range tables {
		if t.Namespace != "" {
			hasNamespaces = true
			break
		}
	}

	activityBar := ui.ProgressBarActivity()
	activityLabelStyle := lipgloss.NewStyle().Foreground(lipgloss.Color("14"))
	activityLabel := activityLabelStyle.Render("Finalizing copy " + activityLabelFrames[m.activityLabelFrame%len(activityLabelFrames)])
	if hasNamespaces {
		b.WriteString(templates.FormatNamespacedTablesWithActivity(tables, activityBar, activityLabel))
	} else {
		b.WriteString("\n")
		for _, t := range tables {
			b.WriteString(templates.FormatTableProgressWithActivity(t, activityBar, activityLabel))
		}
	}
}

// cutoverInProgressFooter replaces the keys a watcher offers while a cutover is
// underway, since it ignores them until the cutover lands.
const cutoverInProgressFooter = "Cutover in progress - please wait..."

// formatFooter returns the standard footer.
func (m WatchModel) formatFooter() string {
	dimStyle := lipgloss.NewStyle().Faint(true)
	switch m.stopCommand() {
	case presentation.StopCommandCancel:
		return dimStyle.Render("ESC detach • c cancel")
	case presentation.StopCommandStop:
		return dimStyle.Render("ESC detach • " + templates.StopKeyHint)
	default:
		return dimStyle.Render("ESC detach")
	}
}

// cancelConfirmationFooter asks the operator to press y before the watcher
// sends a cancel, which cannot be resumed, and is empty when no question is
// pending. Every view renders it on its own, whatever footer its state shows,
// since y cancels whether or not the question was seen. It is wrapped to the window because the inline renderer cuts long
// lines, which would hide how to answer.
func (m WatchModel) cancelConfirmationFooter() string {
	if !m.cancelConfirming {
		return ""
	}
	warn := lipgloss.NewStyle().Foreground(lipgloss.Color("11"))
	return "\n" + warn.Render(m.wrapToWindow(cancelConfirmationPrompt)) + "\n"
}

// cancelConfirmationPrompt is the question c asks.
const cancelConfirmationPrompt = "Cancel this apply? It cannot be resumed, and the work done so far is lost. Press y to cancel it, or any other key to keep it running."

// stopCommand names the command the watcher offers for the work in flight:
// stop on the s key, cancel on the c key, or none where the engine can end
// none of it. The apply's build work speaks for one operation, so an apply
// with several reads as having none, the way the rollout footers read it.
func (m WatchModel) stopCommand() string {
	work := m.buildWork
	if len(m.operations) > 1 {
		work = apitypes.BuildWork{}
	}
	return presentation.StopCommand(m.engine, work, m.stepsTotal)
}

// keyRequestsStopCommand reports whether key is the one bound to the command
// the watcher offers: s for stop and c for cancel. A stop is never turned into
// a cancel (CO-8), so s does nothing where the engine can only cancel.
func (m WatchModel) keyRequestsStopCommand(key string) bool {
	switch m.stopCommand() {
	case presentation.StopCommandStop:
		return key == "s"
	case presentation.StopCommandCancel:
		return key == "c"
	default:
		return false
	}
}

// stopAwaitingConfirmation reports whether the operator pressed s and the
// server has not yet reported the apply stopped or cancelled.
func (m WatchModel) stopAwaitingConfirmation() bool {
	return m.stopTriggered && !state.IsState(m.state, state.Apply.Stopped, state.Apply.Cancelled)
}

// stopPendingLabel names what the s or c key requested: a cancel ends the
// apply for good, a stop parks it at its checkpoint.
func (m WatchModel) stopPendingLabel() string {
	if m.stopCommand() == presentation.StopCommandCancel {
		return "Cancelling..."
	}
	return "Stopping..."
}

// elapsed returns a formatted elapsed time string for the status line.
// Shows nothing for the first few seconds to avoid visual noise.
func (m WatchModel) elapsed() string {
	if m.startedAt.IsZero() {
		return ""
	}
	d := time.Since(m.startedAt).Round(time.Second)
	if d < 3*time.Second {
		return ""
	}
	return " (" + ui.FormatHumanDuration(d) + ")"
}

// detachedView returns the message shown when user detaches.
func (m WatchModel) detachedView() string {
	var b strings.Builder
	b.WriteString("\n")
	b.WriteString("Detached from progress view.\n")
	if state.IsState(m.state, state.Apply.WaitingForDeploy) {
		b.WriteString("The deploy request is waiting for you to trigger it.\n")
	} else {
		b.WriteString("The schema change continues running in the background.\n")
	}
	b.WriteString("\n")
	if m.applyID != "" {
		fmt.Fprintf(&b, "To reattach: %s\n", templates.ProgressCommand(m.applyID, m.environment))
		if state.IsState(m.state, state.Apply.WaitingForDeploy) {
			fmt.Fprintf(&b, "To deploy:   %s\n", templates.ControlCommand("start", m.applyID, m.environment))
		}
		switch command := m.stopCommand(); command {
		case presentation.StopCommandStop:
			fmt.Fprintf(&b, "To stop:     %s\n", templates.ControlCommand(command, m.applyID, m.environment))
		case presentation.StopCommandCancel:
			fmt.Fprintf(&b, "To cancel:   %s\n", templates.ControlCommand(command, m.applyID, m.environment))
		}
	} else {
		fmt.Fprintf(&b, "Find apply:  %s\n", cliname.Command("status", "-d", m.database, "-e", ui.TerminalSafeLine(m.environment)))
	}
	return b.String()
}

// writeLeftConstraints writes each constraint a cancelled or failed schema
// change added and could not remove, wrapped to the window. nameDeployment
// names each constraint's deployment, for an apply that ran on more than one.
func (m WatchModel) writeLeftConstraints(b *strings.Builder, nameDeployment bool) {
	for _, notice := range templates.LeftConstraintsText(m.leftConstraints, nameDeployment) {
		b.WriteString("\n")
		for line := range strings.SplitSeq(notice, "\n") {
			b.WriteString(m.wrapToWindow(line) + "\n")
		}
	}
}
