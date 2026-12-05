package commands

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/cmd/internal/templates"
	"github.com/block/schemabot/pkg/cmd/internal/termui"
	"github.com/block/schemabot/pkg/glyph"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/ui"
)

type initStageMsg string

// initDetailMsg replaces the line shown under the current step, such as how
// far a download has come. A new step clears it. Fraction is how much of the
// step's work is done, from 0 to 1, or below 0 when that is not known; a
// known fraction draws a bar beside the text.
type initDetailMsg struct {
	text     string
	fraction float64
}

type initTickMsg struct{}

type initFinishedMsg struct {
	result *initResult
	err    error
	// stopped is whether the operator stopped the setup, by the cancel key
	// or by a signal, rather than it failing.
	stopped bool
}

// initStep is one step of a setup as the display shows it.
type initStep struct {
	title   string
	started time.Time
	ended   time.Time
}

type initProgress struct {
	heading  string
	styles   termui.Styles
	steps    []initStep
	detail   initDetailMsg
	shown    float64 // the bar's drawn fraction, easing toward detail.fraction
	frame    int
	now      func() time.Time
	run      tea.Cmd
	cancel   context.CancelFunc
	stopping bool
	finished *initFinishedMsg
	width    int
}

func newInitProgress(heading string, styles termui.Styles, cancel context.CancelFunc) *initProgress {
	return &initProgress{heading: heading, styles: styles, cancel: cancel, now: time.Now, width: 72, detail: initDetailMsg{fraction: -1}}
}

// initPlainTick is how often a display without color redraws: often enough
// for the running step's time, and nothing on it moves in between.
const initPlainTick = time.Second

func (m *initProgress) tick() tea.Cmd {
	interval := termui.TickInterval
	if !m.styles.Color {
		interval = initPlainTick
	}
	return tea.Tick(interval, func(time.Time) tea.Msg { return initTickMsg{} })
}

func (m *initProgress) Init() tea.Cmd { return tea.Batch(m.tick(), m.run) }
func (m *initProgress) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.WindowSizeMsg:
		m.width = max(20, min(72, msg.Width-4))
	case initStageMsg:
		now := m.now()
		if n := len(m.steps); n > 0 {
			m.steps[n-1].ended = now
		}
		m.steps = append(m.steps, initStep{title: string(msg), started: now})
		m.detail = initDetailMsg{fraction: -1}
		m.shown = 0
	case initDetailMsg:
		if msg.fraction < m.detail.fraction {
			// A new download restarts the bar rather than draining it.
			m.shown = 0
		}
		m.detail = msg
		if !m.styles.Color {
			// Without color nothing moves, so the bar shows each report as
			// it arrives.
			m.shown = max(0, msg.fraction)
		}
	case initFinishedMsg:
		if n := len(m.steps); n > 0 {
			m.steps[n-1].ended = m.now()
		}
		m.finished = &msg
		return m, tea.Quit
	case initTickMsg:
		if m.styles.Color {
			m.frame++
			if m.detail.fraction >= 0 {
				// Ease toward the reported fraction, so the bar glides
				// between reports instead of jumping.
				m.shown += (m.detail.fraction - m.shown) * 0.25
			}
		}
		return m, m.tick()
	case tea.KeyPressMsg:
		if msg.String() == "ctrl+c" || msg.String() == "esc" {
			m.stopping = true
			m.cancel()
		}
	}
	return m, nil
}

// initBarWidth is how many columns the download bar under a step takes.
const initBarWidth = 20

// View is the screen as Bubble Tea draws it.
func (m *initProgress) View() tea.View {
	return tea.NewView(m.render())
}

func (m *initProgress) render() string {
	if m.finished != nil {
		return m.settledView()
	}
	s := m.styles
	var b strings.Builder
	b.WriteString(s.Brand(m.heading) + "\n\n")
	for i, step := range m.steps {
		if i < len(m.steps)-1 {
			b.WriteString(m.stepLine(s.Success.Render(termui.GlyphDone), step.title, step.ended.Sub(step.started), false) + "\n")
			continue
		}
		running := m.now().Sub(step.started)
		marker := termui.GlyphRunning
		if s.Color {
			marker = termui.Spinner(m.frame)
		}
		b.WriteString(m.stepLine(s.Accent.Render(marker), step.title, running, true) + "\n")
		if m.detail.text != "" {
			line := "  " + s.Muted.Render("└ ")
			if m.detail.fraction >= 0 {
				line += m.bar(m.shown) + " "
			}
			b.WriteString(line + s.Muted.Render(m.detail.text) + "\n")
		}
	}
	if m.stopping {
		b.WriteString("\n" + s.Warning.Render("Stopping. Setup finishes cleaning up first.") + "\n")
	} else {
		b.WriteString("\n" + s.Muted.Render("Your application’s schema stays as it is.") + "\n" + s.Keys("esc", "cancel") + "\n")
	}
	return "\n" + lipgloss.NewStyle().Width(m.width+2).PaddingLeft(2).Render(b.String())
}

// settledView is what stays on the screen after the setup ends: every step
// with its time, the last one marked by how the setup ended.
func (m *initProgress) settledView() string {
	if len(m.steps) == 0 {
		return ""
	}
	s := m.styles
	var b strings.Builder
	b.WriteString(s.Brand(m.heading) + "\n\n")
	for i, step := range m.steps {
		glyph := s.Success.Render(termui.GlyphDone)
		if i == len(m.steps)-1 && m.finished.err != nil {
			glyph = s.Danger.Render(termui.GlyphFailed)
			if m.stopping || m.finished.stopped {
				glyph = s.Warning.Render(termui.GlyphStopped)
			}
		}
		b.WriteString(m.stepLine(glyph, step.title, step.ended.Sub(step.started), false) + "\n")
	}
	return "\n" + lipgloss.NewStyle().Width(m.width+2).PaddingLeft(2).Render(b.String()) + "\n"
}

// stepLine is one step: its glyph, its title cut to fit, and its time against
// the right edge. The running step's title shimmers, and its time shows once
// it has run for a second.
func (m *initProgress) stepLine(glyph, title string, elapsed time.Duration, running bool) string {
	s := m.styles
	title = initStepTitle(title)
	timing := termui.Elapsed(elapsed)
	if elapsed < 50*time.Millisecond || (running && elapsed < time.Second) {
		// A step that took no measurable time has nothing to say beside it.
		timing = ""
	}
	room := max(8, m.width-2-len("0m 00s")-2)
	if runes := []rune(title); len(runes) > room {
		title = string(runes[:room-1]) + "…"
	}
	pad := strings.Repeat(" ", room-len([]rune(title))+2+len("0m 00s")-len(timing))
	if running {
		title = s.Shimmer(title, m.frame)
	}
	return glyph + " " + title + pad + s.Muted.Render(timing)
}

// initStepTitle is a step's message as a title: the trailing ellipsis that
// says it is under way goes, since the spinner says that.
func initStepTitle(message string) string {
	return strings.TrimRight(strings.TrimSuffix(message, "…"), ".")
}

// bar draws how much of a step is done as a run of filled cells over a muted
// track. Without color it is the same cells, so the bar still reads.
func (m *initProgress) bar(fraction float64) string {
	filled := int(math.Round(max(0, min(1, fraction)) * initBarWidth))
	return m.styles.Accent.Render(strings.Repeat("━", filled)) + m.styles.Muted.Render(strings.Repeat("─", initBarWidth-filled))
}

func (cmd *InitCmd) initializeWithUI(ctx context.Context, g *Globals) (*initResult, error) {
	if !cmd.interactive {
		return cmd.initialize(ctx, g)
	}
	return runInitProgress(ctx, "connect and verify", func(runCtx context.Context, report func(string), _ func(string, float64)) (*initResult, error) {
		cmd.progress = report
		defer func() { cmd.progress = nil }()
		return cmd.initialize(runCtx, g)
	}, tea.WithInput(os.Stdin), tea.WithOutput(os.Stdout))
}

// initProgressSetup is a setup run under the progress display: step starts a
// new step and detail replaces the line under the current one, with how much
// of the step is done (below 0 when that is not known).
type initProgressSetup func(ctx context.Context, step func(string), detail func(text string, fraction float64)) (*initResult, error)

type initProgressProgram interface {
	Run() (tea.Model, error)
	Send(tea.Msg)
	Kill()
}

// runInitProgress shows a setup while it runs. The setup reports each step as
// it starts, and may report a detail line under the current step.
func runInitProgress(ctx context.Context, heading string, initialize initProgressSetup, options ...tea.ProgramOption) (*initResult, error) {
	options = append(options, tea.WithoutSignalHandler())
	return runInitProgressProgram(ctx, initialize, func(model tea.Model) initProgressProgram {
		progress := model.(*initProgress)
		progress.heading = heading
		return tea.NewProgram(model, append(options, tea.WithColorProfile(progress.styles.Profile))...)
	})
}

// errInitDisplayClosed is why the setup's context was cancelled when the setup
// display ended while the setup was still running: the display stops a setup
// it can no longer show. It is recorded as the cancellation's cause so the
// setup can tell this from the operator stopping it (initStoppedByOperator).
var errInitDisplayClosed = errors.New("setup display closed")

func runInitProgressProgram(ctx context.Context, initialize initProgressSetup, newProgram func(tea.Model) initProgressProgram) (*initResult, error) {
	runCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(errInitDisplayClosed)
	// The display's cancel key is the operator stopping the setup, so it
	// cancels with no cause of its own.
	m := newInitProgress("", termui.New(os.Stdout, ui.Colors), func() { cancel(nil) })
	p := newProgram(m)
	started := make(chan struct{})
	finished := make(chan struct{})
	var outcome initFinishedMsg
	initialized := false
	// Own cleanup outside Bubble Tea, but begin work only after its Init
	// command runs. A terminal startup failure must not register a runtime.
	go func() {
		defer close(finished)
		select {
		case <-runCtx.Done():
			outcome.err = runCtx.Err()
			return
		case <-started:
		}
		if err := runCtx.Err(); err != nil {
			outcome.err = err
			return
		}
		initialized = true
		outcome.result, outcome.err = initialize(runCtx,
			func(stage string) { p.Send(initStageMsg(stage)) },
			func(text string, fraction float64) { p.Send(initDetailMsg{text: text, fraction: fraction}) })
		outcome.stopped = initStoppedByOperator(runCtx, outcome.err)
	}()
	m.run = func() tea.Msg { close(started); <-finished; return outcome }
	_, runErr := p.Run()
	cancel(errInitDisplayClosed)
	p.Kill()
	<-finished
	if runErr != nil {
		if !initialized && ctx.Err() == nil {
			return nil, fmt.Errorf("run setup display: %w", runErr)
		}
		return outcome.result, errors.Join(fmt.Errorf("run setup display: %w", runErr), outcome.err)
	}
	if m.finished == nil {
		return nil, fmt.Errorf("setup interrupted")
	}
	return m.finished.result, m.finished.err
}

// initCompletion prints the next command with only the flags it needs: the
// profile is named when the CLI would not resolve to it on its own.
func initCompletion(styles termui.Styles, result *initResult, environment, nextPlanProfile, invocation string) string {
	next := fmt.Sprintf("%s plan -s %s -e %s", invocation, initShellArg(result.SchemaDir), initShellArg(environment))
	if result.Profile != nextPlanProfile {
		next += " --profile " + initShellArg(result.Profile)
	}
	if initManagesNoTable(result) {
		return initNoneManaged(styles, result, next)
	}
	noun := "tables"
	if result.Tables == 1 {
		noun = "table"
	}
	heading := styles.Success.Render("✓ Your schema is ready")
	if skipped := len(result.SkippedTables); skipped > 0 {
		// A partial import leads with the tables it left out, so success is
		// never the first thing an operator reads about a table SchemaBot
		// will not manage.
		found := int(result.Tables) + skipped
		heading = styles.Warning.Render(
			fmt.Sprintf("Schema ready for %d of %d %s", result.Tables, found, ui.PluralizeLabel("table", "tables", found)))
	}
	return fmt.Sprintf("\n  %s\n\n  %d %s · Baseline plan: no changes.\n\n%s\n%s%s%s  Make your first edit, then review the plan:\n\n    %s\n\n", heading, result.Tables, noun, initSchemaTree(result.SchemaDir), initSkippedSummary(result.SkippedTables), initLeftOutSummary(result.LeftOutIndexes)+initUnmanagedSummary(result.UnmanagedObjects), initProfileNotice(result), next)
}

// initManagesNoTable reports whether the import left out every table it
// found, so SchemaBot manages none of them.
func initManagesNoTable(result *initResult) bool {
	return result.Tables == 0 && len(result.SkippedTables) > 0
}

// initNoneManaged is the completion for an import that left out every table
// it found. Nothing is ready to manage, so it says so instead of reporting
// success, and names the step that does work: a new table in its own schema
// file. The schema tree shows the namespace directories setup wrote, which
// is where that file goes.
func initNoneManaged(styles termui.Styles, result *initResult, next string) string {
	heading := styles.Warning.Render("No tables imported")
	found := len(result.SkippedTables)
	return fmt.Sprintf("\n  %s\n\n  0 of %d %s · SchemaBot manages none of them yet.\n\n%s\n%s%s%s  SchemaBot leaves %s alone. To manage a new table, add its schema file to its namespace directory above, then review the plan:\n\n    %s\n\n",
		heading, found, ui.PluralizeLabel("table", "tables", found), initSchemaTree(result.SchemaDir), initSkippedSummary(result.SkippedTables), initLeftOutSummary(result.LeftOutIndexes)+initUnmanagedSummary(result.UnmanagedObjects), initProfileNotice(result),
		ui.PluralizeLabel("it", "them", found), next)
}

// initProfileNotice says that setup replaced the profile a reused
// schemabot.yaml named, so plan and apply in that directory no longer reach
// the server they reached before without the operator being told.
func initProfileNotice(result *initResult) string {
	if result.PreviousProfile == "" {
		return ""
	}
	return fmt.Sprintf("  %s  schemabot.yaml named profile %s. It now names %s, the profile setup saved. Pass --profile %s to reach the old one.\n\n",
		glyph.Attention, initShellArg(result.PreviousProfile), initShellArg(result.Profile), initShellArg(result.PreviousProfile))
}

// initLeftOutSummary lists the indexes the schema files leave out because
// the table does not deliver them, each with the statements that clear it.
func initLeftOutSummary(leftOut []initLeftOutIndex) string {
	if len(leftOut) == 0 {
		return ""
	}
	var b strings.Builder
	fmt.Fprintf(&b, "  %s  Left out: %d invalid %s, not in the schema files:\n",
		glyph.Attention, len(leftOut), ui.PluralizeLabel("index", "indexes", len(leftOut)))
	for _, ix := range leftOut {
		fmt.Fprintf(&b, "    %s.%s.%s: %s\n", ix.Namespace, ix.Table, ix.Index, ix.Reason)
	}
	b.WriteString("\n")
	return b.String()
}

// initUnmanagedSummary names the live objects the schema files do not
// declare, grouped by namespace and kind. SchemaBot neither changes nor drops
// them, but a database built from the files lacks them, so the operator
// learns at setup that a new environment needs them created another way.
func initUnmanagedSummary(objects []initUnmanagedObject) string {
	if len(objects) == 0 {
		return ""
	}
	var b strings.Builder
	fmt.Fprintf(&b, "  %s  Not in the schema files: %d %s SchemaBot doesn't manage. It leaves %s as %s, but a database built from these files won't have %s:\n",
		glyph.Attention, len(objects), ui.PluralizeLabel("object", "objects", len(objects)),
		ui.PluralizeLabel("it", "them", len(objects)), ui.PluralizeLabel("it is", "they are", len(objects)), ui.PluralizeLabel("it", "them", len(objects)))
	var namespaces []string
	byNamespace := make(map[string][]apitypes.UnmanagedObject)
	for _, object := range objects {
		if _, seen := byNamespace[object.Namespace]; !seen {
			namespaces = append(namespaces, object.Namespace)
		}
		byNamespace[object.Namespace] = append(byNamespace[object.Namespace], apitypes.UnmanagedObject{Kind: object.Kind, Name: object.Name})
	}
	for _, namespace := range namespaces {
		for _, line := range templates.UnmanagedObjectLines(byNamespace[namespace]) {
			fmt.Fprintf(&b, "    %s: %s\n", presentation.StripControlText(namespace), line)
		}
	}
	b.WriteString("\n")
	return b.String()
}

// initSkippedSummary names the tables the import left out, one per line, so
// the operator learns at setup that SchemaBot will not manage them.
func initSkippedSummary(skipped []initSkippedTable) string {
	if len(skipped) == 0 {
		return ""
	}
	var b strings.Builder
	fmt.Fprintf(&b, "  %s  Not managed: %d %s no schema file, so schemabot.yaml lists %s in ignore_tables:\n",
		glyph.Attention, len(skipped), ui.PluralizeLabel("table has", "tables have", len(skipped)), ui.PluralizeLabel("it", "them", len(skipped)))
	for _, table := range skipped {
		fmt.Fprintf(&b, "    %s.%s: %s\n", presentation.StripControlText(table.Namespace), presentation.StripControlText(table.Table), table.Reason)
	}
	b.WriteString("\n")
	return b.String()
}

// Preview a bounded number of SQL files, without following directory symlinks.
func initSchemaTree(root string) string {
	type node struct {
		name     string
		children []*node
	}
	tree := &node{}
	count := 0
	more := false
	_ = filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if !entry.Type().IsRegular() || filepath.Ext(path) != ".sql" {
			return nil
		}
		if count == 8 {
			more = true
			return fs.SkipAll
		}
		relative, err := filepath.Rel(root, path)
		if err != nil {
			return nil
		}
		parent := tree
		for part := range strings.SplitSeq(relative, string(filepath.Separator)) {
			var child *node
			for _, candidate := range parent.children {
				if candidate.name == part {
					child = candidate
					break
				}
			}
			if child == nil {
				child = &node{name: part}
				parent.children = append(parent.children, child)
			}
			parent = child
		}
		count++
		return nil
	})
	absolute, err := filepath.Abs(root)
	if err != nil {
		absolute = root
	}
	var b strings.Builder
	b.WriteString("  " + initTerminalText(absolute) + string(filepath.Separator) + "\n")
	var render func(*node, string)
	render = func(parent *node, prefix string) {
		for i, child := range parent.children {
			branch, continuation := "├── ", "│   "
			if i == len(parent.children)-1 {
				branch, continuation = "└── ", "    "
			}
			suffix := ""
			if len(child.children) > 0 {
				suffix = "/"
			}
			b.WriteString("  " + prefix + branch + initTerminalText(child.name) + suffix + "\n")
			render(child, prefix+continuation)
		}
	}
	render(tree, "")
	if more {
		b.WriteString("  … more schema files in this folder\n")
	}
	return b.String()
}

func initCommandName(name, executable string) string {
	if name == "schemabot" && strings.ContainsAny(executable, `/\`) {
		if installed, err := exec.LookPath(name); err == nil {
			currentInfo, currentErr := os.Stat(executable)
			installedInfo, installedErr := os.Stat(installed)
			if currentErr == nil && installedErr == nil && os.SameFile(currentInfo, installedInfo) {
				return name
			}
		}
		return initShellArg(executable)
	}
	return name
}

func initShellArg(value string) string {
	if value != "" && strings.IndexFunc(value, func(r rune) bool {
		return (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') && (r < '0' || r > '9') && !strings.ContainsRune("_./:-", r)
	}) == -1 {
		return value
	}
	return "'" + strings.ReplaceAll(value, "'", "'\"'\"'") + "'"
}
