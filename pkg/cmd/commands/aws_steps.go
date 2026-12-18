package commands

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
	"time"

	"charm.land/bubbles/v2/progress"
	"charm.land/bubbles/v2/spinner"
	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"

	"github.com/block/schemabot/pkg/awsdeploy"
	"github.com/block/schemabot/pkg/cmd/internal/termui"
	"github.com/block/schemabot/pkg/ui"
)

// awsStep is one step of a long AWS command, shown in a list while it runs.
type awsStep struct {
	Title string
	// Hint is shown under the step while it runs, such as how long it
	// usually takes.
	Hint string
	Run  func(ctx context.Context, r awsStepReport) error
}

// awsStepReport is how a running step tells the list what it is doing.
type awsStepReport interface {
	// Note sets the word shown after the step when it finishes, such as
	// "created" or "already there".
	Note(string)
	// Resources reports a Terraform apply's progress.
	Resources(done, total int, working []awsResourceWork)
}

// awsResourceWork is a resource Terraform is changing right now.
type awsResourceWork struct {
	Label   string
	Action  string
	Started time.Time
}

type awsStepStatus int

const (
	awsStepPending awsStepStatus = iota
	awsStepRunning
	awsStepDone
	awsStepFailed
)

type awsStepState struct {
	status   awsStepStatus
	started  time.Time
	finished time.Time
	note     string
}

type (
	awsStepStartMsg struct{ index int }
	awsStepEndMsg   struct {
		index int
		err   error
	}
	awsStepNoteMsg      struct{ note string }
	awsStepResourcesMsg struct {
		done, total int
		working     []awsResourceWork
	}
	awsStepsFinishedMsg struct{ err error }
)

// awsStepList is the Bubble Tea model that draws the steps.
type awsStepList struct {
	styles   awsStyles
	steps    []awsStep
	states   []awsStepState
	current  int
	spinner  spinner.Model
	bar      progress.Model
	done     int
	total    int
	working  []awsResourceWork
	logPath  string
	cancel   context.CancelFunc
	stopping bool
	finished bool
	now      func() time.Time
	// started is closed once the screen runs, so no step starts behind a
	// display that failed to open.
	started chan struct{}
}

func newAWSStepList(s awsStyles, steps []awsStep, logPath string, cancel context.CancelFunc) *awsStepList {
	spin := spinner.New(spinner.WithSpinner(spinner.MiniDot), spinner.WithStyle(s.blue))
	// The program reduces the bar's colors to the terminal's profile, and
	// drops them when the terminal takes none.
	bar := progress.New(progress.WithWidth(32), progress.WithoutPercentage(), progress.WithColors(lipgloss.Color("#79C0FF"), lipgloss.Color("#3FB950")))
	return &awsStepList{
		styles:  s,
		steps:   steps,
		states:  make([]awsStepState, len(steps)),
		current: -1,
		spinner: spin,
		bar:     bar,
		logPath: logPath,
		cancel:  cancel,
		now:     time.Now,
	}
}

func (m *awsStepList) Init() tea.Cmd { return tea.Batch(m.spinner.Tick, m.ready) }

// ready tells the steps the screen has started. It is nil in tests that
// drive the model by hand.
func (m *awsStepList) ready() tea.Msg {
	if m.started != nil {
		close(m.started)
	}
	return nil
}

func (m *awsStepList) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
	case awsStepStartMsg:
		m.current = msg.index
		m.states[msg.index] = awsStepState{status: awsStepRunning, started: m.now()}
		m.done, m.total, m.working = 0, 0, nil
	case awsStepEndMsg:
		state := &m.states[msg.index]
		state.finished = m.now()
		state.status = awsStepDone
		if msg.err != nil {
			state.status = awsStepFailed
		}
	case awsStepNoteMsg:
		if m.current >= 0 {
			m.states[m.current].note = msg.note
		}
	case awsStepResourcesMsg:
		m.done, m.total, m.working = msg.done, msg.total, msg.working
	case awsStepsFinishedMsg:
		m.finished = true
		return m, tea.Quit
	case tea.KeyPressMsg:
		if msg.String() == "ctrl+c" && !m.stopping {
			m.stopping = true
			m.cancel()
		}
	}
	var cmd tea.Cmd
	m.spinner, cmd = m.spinner.Update(msg)
	return m, cmd
}

// awsStepTitleWidth lines the elapsed times up in one column, after the
// longest title.
const awsStepTitleWidth = 34

func (m *awsStepList) View() tea.View { return tea.NewView(m.render()) }

// render draws the steps, with the resource bar under the running one.
func (m *awsStepList) render() string {
	s := m.styles
	var b strings.Builder
	b.WriteString("\n")
	for i, step := range m.steps {
		state := m.states[i]
		var marker, title, right string
		switch state.status {
		case awsStepPending:
			marker, title = s.faint.Render("○"), s.faint.Render(step.Title)
		case awsStepRunning:
			marker, title = m.spinner.View(), s.bold.Render(step.Title)
			right = s.faint.Render(formatStepDuration(m.now().Sub(state.started)))
		case awsStepDone:
			marker, title = s.green.Render("✓"), step.Title
			right = s.faint.Render(formatStepDuration(state.finished.Sub(state.started)))
		case awsStepFailed:
			marker, title = s.red.Render("✗"), s.red.Render(step.Title)
			right = s.faint.Render(formatStepDuration(state.finished.Sub(state.started)))
		}
		line := "  " + marker + " " + padRight(title, awsStepTitleWidth) + " " + padLeft(right, 6)
		if state.note != "" {
			line += "  " + s.faint.Render(state.note)
		}
		b.WriteString(strings.TrimRight(line, " ") + "\n")
		if state.status == awsStepRunning {
			b.WriteString(m.runningDetail(step))
		}
	}
	b.WriteString("\n")
	if m.stopping && !m.finished {
		b.WriteString("  " + s.amber.Render("Stopping.") + " " + s.faint.Render("Terraform finishes the calls it started, then stops.") + "\n")
	} else if !m.finished {
		b.WriteString("  " + s.faint.Render("log  "+m.logPath) + "\n")
		b.WriteString("  " + s.faint.Render("ctrl+c stops safely") + "\n")
	}
	return b.String()
}

// runningDetail is drawn under the running step: Terraform's progress, the
// resource it has worked on longest, and the step's hint.
func (m *awsStepList) runningDetail(step awsStep) string {
	s := m.styles
	var b strings.Builder
	if m.total > 0 {
		fraction := float64(m.done) / float64(m.total)
		b.WriteString("    " + m.bar.ViewAs(fraction) + "  " + s.faint.Render(fmt.Sprintf("%d of %d", m.done, m.total)) + "\n")
	}
	if len(m.working) > 0 {
		longest := m.working[0]
		line := fmt.Sprintf("%s %s · %s", actionVerb(longest.Action), longest.Label, formatStepDuration(m.now().Sub(longest.Started)))
		if more := len(m.working) - 1; more > 0 {
			line += fmt.Sprintf("  +%d more", more)
		}
		b.WriteString("    " + s.faint.Render(line) + "\n")
	}
	if step.Hint != "" {
		b.WriteString("    " + s.faint.Render(step.Hint) + "\n")
	}
	return b.String()
}

func actionVerb(action string) string {
	switch action {
	case "create":
		return "creating"
	case "update":
		return "updating"
	case "delete":
		return "deleting"
	case "replace":
		return "replacing"
	}
	return action
}

// formatStepDuration writes 3s, 42s or 2m05s.
func formatStepDuration(d time.Duration) string {
	if d < time.Minute {
		return fmt.Sprintf("%ds", int(d.Round(time.Second).Seconds()))
	}
	d = d.Round(time.Second)
	return fmt.Sprintf("%dm%02ds", int(d.Minutes()), int(d.Seconds())%60)
}

// awsStepSender is a step report that sends to the step list.
type awsStepSender struct{ send func(tea.Msg) }

func (r awsStepSender) Note(note string) { r.send(awsStepNoteMsg{note: note}) }
func (r awsStepSender) Resources(done, total int, working []awsResourceWork) {
	r.send(awsStepResourcesMsg{done: done, total: total, working: working})
}

// runAWSSteps runs the steps in order and stops at the first that fails.
// On a terminal it draws them as an animated list; anywhere else it prints a
// line as each starts and finishes.
func runAWSSteps(ctx context.Context, out *os.File, logPath string, steps []awsStep) error {
	if !ui.IsTerminal(out) || !ui.IsTerminal(os.Stdin) {
		return runAWSStepsPlain(ctx, out, steps)
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	model := newAWSStepList(newAWSStyles(out), steps, logPath, cancel)
	model.started = make(chan struct{})
	program := tea.NewProgram(model, tea.WithInput(os.Stdin), tea.WithOutput(out), tea.WithoutSignalHandler(), tea.WithColorProfile(termui.Profile(out, ui.SupportsColors(out))))
	return runAWSStepProgram(runCtx, cancel, steps, model.started, program)
}

// awsStepProgram is the part of a Bubble Tea program the step runner uses,
// so a test can stand in for the terminal.
type awsStepProgram interface {
	Run() (tea.Model, error)
	Send(tea.Msg)
}

// runAWSStepProgram runs the steps behind the screen. The first step starts
// only once the screen has started, so a terminal that fails to open runs no
// step at all.
func runAWSStepProgram(ctx context.Context, cancel context.CancelFunc, steps []awsStep, started <-chan struct{}, program awsStepProgram) error {
	result := make(chan error, 1)
	go func() {
		select {
		case <-started:
		case <-ctx.Done():
			result <- ctx.Err()
			return
		}
		if err := ctx.Err(); err != nil {
			result <- err
			return
		}
		err := runAWSStepSequence(ctx, steps, program.Send)
		result <- err
		program.Send(awsStepsFinishedMsg{err: err})
	}()
	if _, err := program.Run(); err != nil {
		cancel()
		if stepsErr := <-result; !errors.Is(stepsErr, context.Canceled) {
			return errors.Join(fmt.Errorf("draw the steps: %w", err), stepsErr)
		}
		return fmt.Errorf("draw the steps: %w", err)
	}
	return <-result
}

func runAWSStepSequence(ctx context.Context, steps []awsStep, send func(tea.Msg)) error {
	report := awsStepSender{send: send}
	for i, step := range steps {
		send(awsStepStartMsg{index: i})
		err := step.Run(ctx, report)
		send(awsStepEndMsg{index: i, err: err})
		if err != nil {
			return err
		}
	}
	return nil
}

// awsPlainReport keeps a step's note for the line printed when it finishes.
type awsPlainReport struct{ note *string }

func (r awsPlainReport) Note(note string)                      { *r.note = note }
func (r awsPlainReport) Resources(int, int, []awsResourceWork) {}

func runAWSStepsPlain(ctx context.Context, out io.Writer, steps []awsStep) error {
	for _, step := range steps {
		_, _ = fmt.Fprintf(out, "→ %s\n", step.Title)
		started := time.Now()
		var note string
		err := step.Run(ctx, awsPlainReport{note: &note})
		elapsed := formatStepDuration(time.Since(started))
		if err != nil {
			_, _ = fmt.Fprintf(out, "✗ %s (%s)\n", step.Title, elapsed)
			return err
		}
		if note != "" {
			note = ", " + note
		}
		_, _ = fmt.Fprintf(out, "✓ %s (%s%s)\n", step.Title, elapsed, note)
	}
	return nil
}

// awsApplyTracker turns Terraform's apply events into the progress the
// step list shows.
type awsApplyTracker struct {
	engine  string
	report  awsStepReport
	now     func() time.Time
	total   int
	done    int
	working map[string]awsResourceWork
}

func newAWSApplyTracker(engine string, report awsStepReport) *awsApplyTracker {
	return &awsApplyTracker{engine: engine, report: report, now: time.Now, working: map[string]awsResourceWork{}}
}

func (t *awsApplyTracker) on(event awsdeploy.ApplyEvent) {
	switch event.Type {
	case "change_summary":
		if event.Planned > 0 {
			t.total = event.Planned
		}
	case "apply_start":
		if !event.Changes() {
			return
		}
		t.working[event.Address] = awsResourceWork{Label: resourceLabel(event.ResourceType, t.engine), Action: event.Action, Started: t.now()}
	case "apply_complete", "apply_errored":
		if !event.Changes() {
			return
		}
		delete(t.working, event.Address)
		t.done++
	default:
		return
	}
	working := make([]awsResourceWork, 0, len(t.working))
	for _, w := range t.working {
		working = append(working, w)
	}
	// The resource that has run longest comes first: it is the one a person
	// is waiting on.
	sort.Slice(working, func(i, j int) bool { return working[i].Started.Before(working[j].Started) })
	t.report.Resources(t.done, max(t.total, t.done), working)
}

// resourceLabel names a Terraform resource type for a person.
func resourceLabel(resourceType, engine string) string {
	switch {
	case resourceType == "aws_db_instance":
		return "the " + engineTitle(engine) + " database"
	case resourceType == "aws_ecs_express_gateway_service":
		return "the SchemaBot server"
	case resourceType == "aws_ecs_cluster":
		return "the ECS cluster"
	case strings.HasPrefix(resourceType, "aws_secretsmanager_"):
		return "a secret"
	case strings.HasPrefix(resourceType, "aws_iam_"):
		return "an IAM role"
	case resourceType == "aws_cloudwatch_log_group":
		return "the log group"
	case strings.HasPrefix(resourceType, "aws_security_group"), strings.HasPrefix(resourceType, "aws_vpc_security_group"):
		return "network rules"
	case strings.HasPrefix(resourceType, "aws_db_"):
		return "database settings"
	case strings.HasPrefix(resourceType, "random_"):
		return "a password"
	}
	return resourceType
}
