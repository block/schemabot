package commands

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"time"

	tea "charm.land/bubbletea/v2"
	"github.com/block/schemabot/pkg/cmd/internal/termui"
	"github.com/block/schemabot/pkg/localdemo"
	"github.com/block/schemabot/pkg/ui"
)

// A sample is provisioned only after an explicit choice. The ordinary init
// workflow then imports and verifies it exactly like a user-owned database.
func (cmd *InitCmd) prepareSample(ctx context.Context, g *Globals) error {
	if !cmd.Sample && !cmd.NonInteractive && !cmd.JSON && ui.IsTerminal(os.Stdin) && ui.IsTerminal(os.Stdout) && cmd.DSN == "" && cmd.Database == "" && cmd.Type == "" {
		if _, err := os.Stat(cmd.SchemaDir); !os.IsNotExist(err) {
			return nil
		}
		selected, err := chooseInitStart(ctx)
		if err != nil {
			return err
		}
		if !selected.sample {
			return nil
		}
		cmd.Sample = true
		cmd.Type = selected.engine()
	}
	if !cmd.Sample {
		return nil
	}
	if cmd.setsOwnSetup() {
		return fmt.Errorf("--sample creates its own database and connections; do not combine it with database, connection, storage, or namespace flags")
	}
	if g.Endpoint != "" || g.Token != "" || os.Getenv("SCHEMABOT_ENDPOINT") != "" || os.Getenv("SCHEMABOT_TOKEN") != "" {
		return fmt.Errorf("sample setup uses a local runtime; remove endpoint and authentication overrides")
	}
	if cmd.Type == "" {
		cmd.Type = "mysql"
	}
	if cmd.Type != "mysql" && cmd.Type != "postgres" && cmd.Type != "vitess" {
		return fmt.Errorf("choose --type mysql, --type postgres, or --type vitess for a sample database")
	}
	if cmd.Environment != "" && cmd.Environment != "development" {
		return fmt.Errorf("sample databases use the development environment")
	}
	project, err := os.Getwd()
	if err != nil {
		return err
	}
	if _, err = validateInitSchemaReuse(cmd.SchemaDir, "shop", cmd.Type); err != nil {
		return err
	}
	// A Vitess sample brings up an embedded cluster rather than one database
	// server, so it is given longer to come up.
	setupTimeout := 5 * time.Minute
	if cmd.Type == "vitess" {
		setupTimeout = 10 * time.Minute
	}
	setupCtx, cancel := context.WithTimeout(ctx, setupTimeout)
	defer cancel()
	var sample localdemo.Database
	provision := func(runCtx context.Context, progress localdemo.Progress) error {
		var provisionErr error
		sample, provisionErr = localdemo.Ensure(runCtx, project, cmd.Type, g.Version, progress)
		return provisionErr
	}
	if !cmd.NonInteractive && !cmd.JSON && ui.IsTerminal(os.Stdin) && ui.IsTerminal(os.Stdout) {
		_, err = runInitProgress(setupCtx, "sample database", func(runCtx context.Context, step func(string), detail func(string, float64)) (*initResult, error) {
			return nil, provision(runCtx, localdemo.Progress{
				Step: step,
				Pull: func(p localdemo.PullProgress) { detail(formatSamplePull(p), samplePullFraction(p)) },
			})
		}, tea.WithInput(os.Stdin), tea.WithOutput(os.Stdout))
	} else {
		var progress localdemo.Progress
		if !cmd.JSON {
			milestones := &samplePullMilestones{out: os.Stdout}
			progress = localdemo.Progress{
				Step: func(stage string) {
					// Each download prints its own milestones from the start.
					milestones.reset()
					fmt.Println("  " + stage)
				},
				Pull: milestones.observe,
			}
		}
		err = provision(setupCtx, progress)
	}
	if err != nil {
		return err
	}
	// Each project gets its own execution authority, independent of the default runtime.
	cmd.Runtime = sample.Name
	if g.Profile == "" {
		g.Profile = sample.Name
	}
	cmd.Database = "shop"
	cmd.Environment = "development"
	cmd.Namespaces = []string{sample.Namespace}
	// A Vitess target is named by its PlanetScale-compatible endpoint; its DSN
	// is the keyspace's vtgate endpoint, saved separately below.
	target := sample.DSN
	if cmd.Type == "vitess" {
		target = sample.APIURL
	}
	cmd.DSN, err = saveInitConnection(cmd.Runtime, cmd.Database, cmd.Environment, "application", target)
	if err != nil {
		return err
	}
	cmd.StorageDSN, err = saveInitConnection(cmd.Runtime, cmd.Database, cmd.Environment, "storage", sample.StorageDSN)
	if err != nil {
		return err
	}
	if cmd.Type == "vitess" {
		cmd.organization = sample.Organization
		cmd.tokenRef, err = saveInitConnection(cmd.Runtime, cmd.Database, cmd.Environment, "token", sample.Token)
		if err != nil {
			return err
		}
		cmd.vtgateDSN, err = saveInitConnection(cmd.Runtime, cmd.Database, cmd.Environment, "vtgate", sample.DSN)
		if err != nil {
			return err
		}
	}
	if !cmd.JSON {
		styles := termui.ForOutput(os.Stdout)
		heading := styles.Success.Bold(true).Render("✓ Sample database connected")
		detail := "Docker container: " + sample.Name
		if cmd.Type == "vitess" {
			detail = fmt.Sprintf("Docker container: %s\n  Keyspace %s is split across %d shards", sample.Name, sample.Namespace, localdemo.SampleShards)
		}
		if _, err := fmt.Fprintf(styles.Writer(os.Stdout), "\n  %s\n  %s\n\n", heading, detail); err != nil {
			return fmt.Errorf("print sample database summary: %w", err)
		}
	}
	return nil
}

// chooseInitStart asks whether to connect a database or try a sample, and
// returns the confirmed choice. A choice the operator left without confirming,
// by their signal or by the screen's cancel key, is a stopped init: nothing
// has been acted on yet.
func chooseInitStart(ctx context.Context, options ...tea.ProgramOption) (*initStartChoice, error) {
	m := &initStartChoice{styles: termui.ForOutput(os.Stdout)}
	_, err := tea.NewProgram(m, append(options, tea.WithContext(ctx), tea.WithColorProfile(m.styles.Profile))...).Run()
	// The program reports how it ended in its own terms, so the context's own
	// error is the one that says whether the operator's signal ended it.
	if endedByInterrupt(ctx, ctx.Err()) {
		return nil, initInterrupted(ctx, initCancelledNothingChanged)
	}
	if err != nil {
		return nil, err
	}
	if !m.confirmed {
		return nil, initCancelled(initCancelledNothingChanged)
	}
	return m, nil
}

type initStartChoice struct {
	styles         termui.Styles
	choice         int
	sample         bool
	choosingEngine bool
	confirmed      bool
	// width and height are the terminal's, once Bubble Tea has reported
	// them. Zero means not yet known.
	width, height int
}

// sampleEngines are the engines the second screen offers, in the order it
// lists them. engine() reads the confirmed choice back out by the same index.
var sampleEngines = []struct{ name, label, hint string }{
	{"mysql", "MySQL", "Schema changes powered by Spirit."},
	{"postgres", "PostgreSQL", "Schema changes powered by pg-sprite."},
	{"vitess", "Vitess", "A sharded cluster, powered by PlanetScale deploy requests."},
}

func (m *initStartChoice) engine() string {
	if m.choice < 0 || m.choice >= len(sampleEngines) {
		return sampleEngines[0].name
	}
	return sampleEngines[m.choice].name
}
func (m *initStartChoice) Init() tea.Cmd { return nil }

// choices is how many options the current screen offers, so the keys wrap
// around the list in front of the operator rather than a fixed count.
func (m *initStartChoice) choices() int {
	if m.choosingEngine {
		return len(sampleEngines)
	}
	return 2
}
func (m *initStartChoice) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	if size, ok := msg.(tea.WindowSizeMsg); ok {
		m.width, m.height = size.Width, size.Height
	}
	if key, ok := msg.(tea.KeyPressMsg); ok {
		switch key.String() {
		case "up", "k":
			m.choice = (m.choice + m.choices() - 1) % m.choices()
		case "down", "j":
			m.choice = (m.choice + 1) % m.choices()
		case "shift+tab":
			if m.choosingEngine {
				m.choosingEngine = false
				m.choice = 1
			}
		case "enter":
			if !m.choosingEngine && m.choice == 1 {
				m.sample = true
				m.choosingEngine = true
				m.choice = 0
				return m, nil
			}
			m.sample = m.choosingEngine
			m.confirmed = true
			return m, tea.Quit
		case "esc", "ctrl+c":
			return m, tea.Quit
		}
	}
	return m, nil
}

// View is the screen as Bubble Tea draws it.
func (m *initStartChoice) View() tea.View {
	return tea.NewView(m.render())
}

// render opens with the logo when the screen fits the terminal, and with the
// one-line heading when the terminal is too short or too narrow for it.
// Bubble Tea keeps the bottom rows of a screen taller than the terminal, so
// an oversized logo would lose its own top rows rather than a choice.
func (m *initStartChoice) render() string {
	if m.confirmed {
		return ""
	}
	s := m.styles
	// The screen indents the heading two cells, and the terminal wraps
	// anything wider than itself.
	heading := s.Logo
	if m.width > 0 {
		heading = logoHeading(s, m.width-2)
	}
	view := m.view(s, heading)
	if m.height > 0 && len(strings.Split(view, "\n")) > m.height {
		return m.view(s, s.Brand)
	}
	return view
}

func (m *initStartChoice) view(s termui.Styles, heading func(task string) string) string {
	blue, muted := s.Accent.Bold(true), s.Muted
	var b strings.Builder
	title := "What would you like to try?"
	choices := []struct{ label, hint string }{{"Connect my database", "Bring an existing database into your project."}, {"Try a sample database", "A local Docker database with a few tables to explore."}}
	if m.choosingEngine {
		title = "Choose your sample database"
		choices = nil
		for _, e := range sampleEngines {
			choices = append(choices, struct{ label, hint string }{e.label, e.hint})
		}
	}
	b.WriteString("\n" + termui.Indent(heading("get started"), "  ") + "\n\n  " + s.Bold.Render(title) + "\n\n")
	for i, choice := range choices {
		label := "  " + choice.label
		if i == m.choice {
			label = blue.Render("› " + choice.label)
		}
		b.WriteString("  " + label + "\n    " + muted.Render(choice.hint) + "\n\n")
	}
	controls := []string{"↑/↓ choose", "enter continue"}
	if m.choosingEngine {
		controls = append(controls, "shift+tab back")
	}
	b.WriteString("  " + s.Hints(append(controls, "esc cancel")...) + "\n")
	return b.String()
}

// formatSamplePull renders how far a sample image download has come, for the
// line under the step downloading it.
func formatSamplePull(p localdemo.PullProgress) string {
	switch {
	case p.Unpacking():
		return fmt.Sprintf("Unpacking · %d of %d layers", p.Unpacked, p.Layers)
	case p.Total > 0:
		return fmt.Sprintf("%s of %s · %d%%", ui.FormatBytesBinary(p.Downloaded), ui.FormatBytesBinary(p.Total), p.Downloaded*100/p.Total)
	default:
		return fmt.Sprintf("%s downloaded · %d of %d layers", ui.FormatBytesBinary(p.Downloaded), p.Fetched, p.Layers)
	}
}

// samplePullFraction is how much of the current phase of a sample image
// download is done: the bytes once Docker has given the image's size, the
// layers fetched before that, and the layers unpacked once all are fetched.
// It is -1 before Docker has said how many layers there are.
func samplePullFraction(p localdemo.PullProgress) float64 {
	switch {
	case p.Layers <= 0:
		return -1
	case p.Unpacking():
		return float64(p.Unpacked) / float64(p.Layers)
	case p.Total > 0:
		return float64(p.Downloaded) / float64(p.Total)
	default:
		return float64(p.Fetched) / float64(p.Layers)
	}
}

// samplePullUnsizedStep is how many bytes apart download progress is printed
// before Docker has given the image's full size.
const samplePullUnsizedStep = 256 << 20

// samplePullMilestones prints a download's progress to output that cannot be
// redrawn in place: every samplePullUnsizedStep bytes until Docker has given
// the image's full size, then at once and every tenth of the download, then
// once when unpacking starts. The first report prints at once, so the
// download shows before any of it has arrived.
type samplePullMilestones struct {
	out       io.Writer
	printed   bool
	sized     bool
	milestone int64
	unpacking bool
}

// reset starts a new download's milestones. A Vitess setup can download two
// images, and the second must print its own progress and unpacking.
func (m *samplePullMilestones) reset() {
	*m = samplePullMilestones{out: m.out}
}

func (m *samplePullMilestones) observe(p localdemo.PullProgress) {
	if p.Unpacking() {
		if m.unpacking {
			return
		}
		m.unpacking = true
		m.print(fmt.Sprintf("Unpacking %d layers", p.Layers))
		return
	}
	milestone := p.Downloaded / samplePullUnsizedStep
	if p.Total > 0 {
		if !m.sized {
			// The size just became known: print it now, and count tenths
			// from here rather than byte steps.
			m.sized, m.printed = true, false
		}
		milestone = p.Downloaded * 10 / p.Total
	}
	if m.printed && milestone <= m.milestone {
		return
	}
	m.printed, m.milestone = true, milestone
	m.print(formatSamplePull(p))
}

func (m *samplePullMilestones) print(line string) {
	// Progress is a courtesy beside the setup, so output that cannot be
	// written does not stop the download.
	if _, err := fmt.Fprintln(m.out, "    "+line); err != nil {
		slog.Debug("print sample download progress", "error", err)
	}
}
