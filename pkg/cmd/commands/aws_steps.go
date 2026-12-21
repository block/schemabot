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

	tea "charm.land/bubbletea/v2"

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
	// Tracks is true for a step that runs a Terraform apply and reports
	// its resources as they change.
	Tracks bool
	Run    func(ctx context.Context, r awsStepReport) error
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
	awsStepTickMsg      struct{}
)

// awsStepList is the Bubble Tea model that draws the steps: the same list,
// spinner and shimmer as init's setup screen.
type awsStepList struct {
	styles   termui.Styles
	steps    []awsStep
	states   []awsStepState
	current  int
	frame    int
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

func newAWSStepList(s termui.Styles, steps []awsStep, logPath string, cancel context.CancelFunc) *awsStepList {
	return &awsStepList{
		styles:  s,
		steps:   steps,
		states:  make([]awsStepState, len(steps)),
		current: -1,
		logPath: logPath,
		cancel:  cancel,
		now:     time.Now,
	}
}

// awsStepPlainTick redraws the times without color, where nothing else
// moves.
const awsStepPlainTick = time.Second

func (m *awsStepList) tick() tea.Cmd {
	interval := termui.TickInterval
	if !m.styles.Color {
		interval = awsStepPlainTick
	}
	return tea.Tick(interval, func(time.Time) tea.Msg { return awsStepTickMsg{} })
}

func (m *awsStepList) Init() tea.Cmd { return tea.Batch(m.tick(), m.ready) }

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
	case awsStepTickMsg:
		if m.finished {
			return m, nil
		}
		if m.styles.Color {
			m.frame++
		}
		return m, m.tick()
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
	return m, nil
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
			marker, title = s.Muted.Render(termui.GlyphPending), s.Muted.Render(step.Title)
		case awsStepRunning:
			marker, title = s.Running(m.frame), s.Shimmer(step.Title, m.frame)
			if elapsed := m.now().Sub(state.started); elapsed >= time.Second {
				right = s.Muted.Render(termui.Elapsed(elapsed))
			}
		case awsStepDone:
			marker, title = s.Success.Render(termui.GlyphDone), step.Title
			right = s.Muted.Render(termui.Elapsed(state.finished.Sub(state.started)))
		case awsStepFailed:
			marker, title = s.Danger.Render(termui.GlyphFailed), s.Danger.Render(step.Title)
			if m.stopping {
				marker, title = s.Warning.Render(termui.GlyphStopped), step.Title
			}
			right = s.Muted.Render(termui.Elapsed(state.finished.Sub(state.started)))
		}
		line := "  " + marker + " " + padRight(title, awsStepTitleWidth) + " " + padLeft(right, 7)
		if state.note != "" {
			line += "  " + s.Muted.Render(state.note)
		}
		b.WriteString(strings.TrimRight(line, " ") + "\n")
		if state.status == awsStepRunning {
			b.WriteString(m.runningDetail(step, state.started))
		}
	}
	switch {
	case m.finished:
	case m.stopping:
		b.WriteString("\n  " + s.Warning.Render("Stopping.") + " " + s.Muted.Render("Terraform finishes the calls it started, then stops.") + "\n")
	default:
		b.WriteString("\n  " + s.Muted.Render("log "+m.logPath) + "\n")
		b.WriteString("  " + s.Hints("ctrl+c stop safely") + "\n")
	}
	return b.String()
}

// sameTick is how long something that started during a step has run,
// counted in the step's own seconds, so its time and the step's tick
// together rather than a fraction of a second apart.
func sameTick(now, stepStarted, started time.Time) time.Duration {
	return now.Sub(stepStarted) - started.Sub(stepStarted).Truncate(time.Second)
}

// runningDetail is drawn under the running step: Terraform's progress as a
// bar, the resource it has worked on longest, and the step's hint. Before
// Terraform starts on any resource, it says Terraform is working out the
// changes, so the wait has a reason.
func (m *awsStepList) runningDetail(step awsStep, started time.Time) string {
	s := m.styles
	var lines []string
	if m.total > 0 {
		fraction := float64(m.done) / float64(m.total)
		lines = append(lines, s.Bar(fraction, awsStepBarWidth)+" "+s.Muted.Render(fmt.Sprintf("%d of %d resources", m.done, m.total)))
	}
	if len(m.working) > 0 {
		longest := m.working[0]
		line := fmt.Sprintf("%s %s · %s", actionVerb(longest.Action), longest.Label, termui.Elapsed(sameTick(m.now(), started, longest.Started)))
		if more := len(m.working) - 1; more > 0 {
			line += fmt.Sprintf(" · %d more", more)
		}
		lines = append(lines, s.Muted.Render(line))
	}
	if step.Tracks && m.total == 0 && len(m.working) == 0 {
		lines = append(lines, s.Muted.Render("Terraform is working out what to change"))
	}
	if step.Hint != "" {
		lines = append(lines, s.Muted.Render(step.Hint))
	}
	var b strings.Builder
	for i, line := range lines {
		branch := "│ "
		if i == len(lines)-1 {
			branch = "└ "
		}
		b.WriteString("    " + s.Muted.Render(branch) + line + "\n")
	}
	return b.String()
}

// awsStepBarWidth is how many columns the bar under the apply takes.
const awsStepBarWidth = 24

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

// errAWSStepsStopped is the operator stopping the steps with ctrl+c. It is
// not a failure: what the steps made so far stays, and running them again
// picks up from there.
var errAWSStepsStopped = errors.New("stopped with ctrl+c")

// runAWSSteps runs the steps in order and stops at the first that fails.
// On a terminal it draws them as an animated list; anywhere else it prints a
// line as each starts and finishes.
func runAWSSteps(ctx context.Context, out *os.File, logPath string, steps []awsStep) error {
	if !ui.IsTerminal(out) || !ui.IsTerminal(os.Stdin) {
		return runAWSStepsPlain(ctx, out, steps)
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	model := newAWSStepList(termui.ForOutput(out), steps, logPath, cancel)
	model.started = make(chan struct{})
	program := tea.NewProgram(model, tea.WithInput(os.Stdin), tea.WithOutput(out), tea.WithoutSignalHandler(), tea.WithColorProfile(model.styles.Profile))
	return model.result(runAWSStepProgram(runCtx, cancel, steps, model.started, program))
}

// stoppedBySignal marks err as errAWSStepsStopped when the command's
// context was cancelled, which is how ctrl+c or SIGTERM reaches the steps
// when no screen reads the keys. A deadline is a failure, not a stop.
func stoppedBySignal(ctx context.Context, err error) error {
	if errors.Is(ctx.Err(), context.Canceled) {
		return fmt.Errorf("%w: %w", errAWSStepsStopped, err)
	}
	return err
}

// result is how the steps ended: err as it is, or, when the operator
// pressed ctrl+c, err marked as errAWSStepsStopped.
func (m *awsStepList) result(err error) error {
	if err != nil && m.stopping {
		return fmt.Errorf("%w: %w", errAWSStepsStopped, err)
	}
	return err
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
			return stoppedBySignal(ctx, err)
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
