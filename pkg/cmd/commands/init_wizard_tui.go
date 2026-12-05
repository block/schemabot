package commands

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"charm.land/bubbles/v2/spinner"
	"charm.land/bubbles/v2/textinput"
	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"
	"github.com/block/schemabot/pkg/cmd/client"
	"github.com/block/schemabot/pkg/cmd/internal/termui"
)

var initName = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]*$`)
var initVariable = regexp.MustCompile(`^env:[A-Za-z_][A-Za-z0-9_]*$`)

type initField struct{ label, hint, value string }

// The wizard edits a private draft. Only explicit confirmation copies it back;
// initialize remains the sole registration and verification path (AZ-7, AZ-8, AZ-9).
type initWizard struct {
	connectionEditor                         initConnectionEditor
	draftConnections                         map[string]string
	integrated, choosingStorage              bool
	connectionSummary                        string
	existingProject                          string
	originalNamespaces                       []string
	checkingConnection, connectionChecked    bool
	applicationConnected                     bool
	check                                    func(context.Context, string, string) error
	fields                                   []initField
	step, width                              int
	height, scroll                           int
	spinner                                  spinner.Model
	input                                    textinput.Model
	styles                                   termui.Styles
	err                                      string
	confirmed, cancelled                     bool
	ctx                                      context.Context
	cancelDiscovery                          context.CancelFunc
	discover                                 func(context.Context, string, string) ([]string, error)
	skip                                     []bool
	explicitNamespaces, editing, discovering bool
	generation, cursor                       int
	names                                    []string
	selected                                 map[string]bool
	notice                                   string
}

func newInitWizard(cmd *InitCmd, profile string, output io.Writer) *initWizard {
	value := func(s, fallback string) string {
		if s == "" {
			return fallback
		}
		return s
	}
	styles := termui.ForOutput(output)
	m := &initWizard{width: 72, height: 24, styles: styles, fields: []initField{
		{"Database engine", "Which database are you working with?", value(cmd.Type, "mysql")},
		{"Database name", "Give your database a name, like shop or analytics.", cmd.Database},
		{"Environment", "Where are you working? Start with development if you’re trying things out.", value(cmd.Environment, "development")},
		{"Connect your database", "Use a connection variable you’ve already set. Confirm it below, or edit the variable name.", value(cmd.DSN, "env:DATABASE_URL")},
		{"Connect SchemaBot’s state database", "Plans and progress live in a separate database. It can share your application’s server.", value(cmd.StorageDSN, "env:SCHEMABOT_STORAGE_DSN")},
		{"Namespaces", "Which namespaces would you like to bring in? You can list several, separated by commas.", strings.Join(cmd.Namespaces, ", ")},
		{"Schema directory", "Choose a home for your schema files. This is where you’ll make changes.", value(cmd.SchemaDir, "schema")},
		{"Connection profile", "Give this connection a profile name so you can use it again.", profile},
	}}
	if cfg, err := LoadCLIConfig(m.fields[6].value); err == nil {
		if cmd.Type == "" {
			m.fields[0].value = cfg.Type
		}
		if cmd.Database == "" {
			m.fields[1].value = cfg.Database
		}
		m.existingProject = fmt.Sprintf("Found %s\n%s · %s", initTerminalText(filepath.Join(m.fields[6].value, "schemabot.yaml")), initTerminalText(cfg.Database), initTerminalText(cfg.Type))
	}
	m.integrated = cmd.Integrated || cmd.StorageDSN == ""
	m.originalNamespaces = slices.Clone(cmd.Namespaces)
	m.spinner = spinner.New()
	m.spinner.Spinner = spinner.Dot
	m.spinner.Style = styles.Accent
	m.input = textinput.New()
	m.input.Prompt = "› "
	m.input.CharLimit = 1024
	configureInitWizard(m, cmd)
	m.loadField()
	return m
}
func (m *initWizard) Init() tea.Cmd {
	return textinput.Blink
}
func (m *initWizard) loadField() {
	m.scroll = 0
	m.connectionChecked = false
	if m.step >= len(m.fields) {
		_, err := validateInitSchemaReuse(m.fields[6].value, m.fields[1].value, m.fields[0].value)
		if err != nil {
			m.step = 6
			m.loadField()
			m.err = err.Error()
			return
		}
		m.input.Blur()
		return
	}
	m.choosingStorage = m.step == 4
	m.input.EchoMode = textinput.EchoNormal
	m.input.Placeholder = ""
	m.input.SetValue(m.fields[m.step].value)
	if m.step == 3 || m.step == 4 {
		m.connectionSummary = initConnectionSummary(m.fields[0].value, m.input.Value())
		m.loadConnectionEditor()
	}
	if m.step == 5 && !m.explicitNamespaces {
		m.input.SetValue("")
		m.input.Placeholder = "Search namespaces"
	}
	m.input.CursorEnd()
	m.input.Focus()
	m.keepSelectionInView()
}
func (m *initWizard) validate() string {
	v := strings.TrimSpace(m.input.Value())
	if m.step == 0 {
		return ""
	}
	if v == "" {
		return "Fill this in and we can keep going."
	}
	switch m.step {
	case 1:
		if !initName.MatchString(v) {
			return "Use lowercase letters, numbers, hyphens, or underscores."
		}
	case 3, 4:
		if _, err := m.resolveConnection(v); err != nil {
			return err.Error()
		}

	case 5:
		if _, err := onboardPullNamespaces(initNamespaceInput(v, m.originalNamespaces)); err != nil {
			return err.Error()
		}
	case 6:
		if info, err := os.Stat(v); err == nil && !info.IsDir() {
			return "There’s a file at that path. Choose a folder for your schema files."
		} else if err != nil && !os.IsNotExist(err) {
			return "We couldn’t read that path: " + err.Error()
		}
		if _, err := validateInitSchemaReuse(v, m.fields[1].value, m.fields[0].value); err != nil {
			return err.Error()
		}

	}
	return ""
}
func (m *initWizard) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
	case initConnectionMsg:
		if msg.generation != m.generation || !m.checkingConnection {
			return m, nil
		}
		m.checkingConnection = false
		if m.cancelDiscovery != nil {
			m.cancelDiscovery()
		}
		if msg.err != nil {
			m.err = msg.err.Error()
		} else {
			m.connectionChecked = true
			if m.step == 3 {
				m.applicationConnected = true
			}
			generation, step := m.generation, m.step
			return m, tea.Tick(700*time.Millisecond, func(time.Time) tea.Msg {
				return initConnectionAdvanceMsg{generation: generation, step: step}
			})
		}
		return m, nil
	case initConnectionAdvanceMsg:
		if m.cancelled || msg.generation != m.generation || msg.step != m.step || !m.connectionChecked {
			return m, nil
		}
		m.fields[m.step].value = strings.TrimSpace(m.input.Value())
		return m, tea.Batch(m.advance(), textinput.Blink)
	case initNamespacesMsg:
		return m, m.acceptNamespaces(msg)
	case tea.WindowSizeMsg:
		m.height = max(8, msg.Height)
		m.width = max(20, min(72, msg.Width-4))
		m.input.SetWidth(max(10, m.width-4))
		m.keepSelectionInView()
	case tea.PasteMsg:
		if m.step == 5 && !m.explicitNamespaces {
			return m.namespacePaste(msg)
		}
		if m.connectionMenuShown() {
			// The menu takes no text, as connectionKey does for typed keys:
			// its hidden input still holds the saved connection, and a paste
			// there would be saved with it on shift+tab.
			return m, nil
		}
	case tea.KeyPressMsg:
		if (m.step == 3 || m.step == 4 && !m.choosingStorage) && (!m.checkingConnection || msg.String() == "shift+tab" || msg.String() == "esc" || msg.String() == "ctrl+c") {
			if handled, cmd := m.connectionKey(msg); handled {
				return m, cmd
			}
		}
		if m.step == 4 && m.choosingStorage {
			switch msg.String() {
			case "up", "down", "left", "right":
				m.integrated = !m.integrated
				return m, nil
			case "enter":
				if m.integrated {
					return m, m.advance()
				}
				m.choosingStorage = false
				m.loadConnectionEditor()
				return m, textinput.Blink
			}
		}
		if m.checkingConnection && msg.String() != "esc" && msg.String() != "ctrl+c" && msg.String() != "shift+tab" {
			return m, nil
		}
		if m.step == 5 && !m.explicitNamespaces && msg.String() != "shift+tab" && msg.String() != "esc" && msg.String() != "ctrl+c" {
			return m.namespaceKey(msg)
		}
		switch msg.String() {
		case "pgup", "pgdown":
			if msg.String() == "pgup" {
				m.scroll = max(0, m.scroll-max(1, m.height-4))
			} else {
				m.scroll += max(1, m.height-4)
			}
			return m, nil
		case "ctrl+c", "esc":
			m.cancelled = true
			if m.cancelDiscovery != nil {
				m.cancelDiscovery()
			}
			return m, tea.Quit
		case "shift+tab":
			m.editing = true
			if m.cancelDiscovery != nil {
				m.cancelDiscovery()
			}
			m.generation++
			m.discovering = false
			m.checkingConnection = false
			if m.step > 0 {
				if m.step < len(m.fields) && m.step != 0 && (m.step != 5 || m.explicitNamespaces) {
					m.fields[m.step].value = m.input.Value()
				}
				m.step--
				m.err = ""
				m.loadField()
			}
			return m, textinput.Blink
		case "up", "down", "left", "right":
			if m.step == len(m.fields) {
				if msg.String() == "up" {
					m.scroll = max(0, m.scroll-1)
				}
				if msg.String() == "down" {
					m.scroll = min(m.scroll+1, max(0, len(strings.Split(m.contentView(), "\n"))-(m.height-4)))
				}
				return m, nil
			}
			if m.step == 0 {
				if m.fields[0].value == "mysql" {
					m.fields[0].value = "postgres"
				} else {
					m.fields[0].value = "mysql"
				}
				m.keepSelectionInView()
				return m, nil
			}
		case "enter":
			if m.step == len(m.fields) {
				if _, err := validateInitSchemaReuse(m.fields[6].value, m.fields[1].value, m.fields[0].value); err != nil {
					m.step = 6
					m.loadField()
					m.err = err.Error()
					return m, nil
				}
				m.confirmed = true
				return m, tea.Quit
			}
			if m.err = m.validate(); m.err != "" {
				return m, nil
			}
			if (m.step == 3 || m.step == 4) && !m.connectionChecked {
				return m, tea.Batch(m.checkConnection(), m.spin())
			}
			if m.step != 0 {
				m.fields[m.step].value = strings.TrimSpace(m.input.Value())
			}
			return m, tea.Batch(m.advance(), textinput.Blink)
		}
	}
	if m.discovering || m.checkingConnection {
		var c tea.Cmd
		m.spinner, c = m.spinner.Update(msg)
		return m, c
	}
	connectionReadOnly := (m.step == 3 || m.step == 4) && m.connectionEditor.mode == "ready"
	if m.step > 0 && m.step < len(m.fields) && !connectionReadOnly {
		var c tea.Cmd
		before := m.input.Value()
		m.input, c = m.input.Update(msg)
		if m.input.Value() != before {
			m.connectionChecked = false
			if (m.step == 3 || m.step == 4) && m.connectionEditor.mode == "reference" {
				m.connectionSummary = initConnectionSummary(m.fields[0].value, m.input.Value())
			}
			m.err = ""
		}
		return m, c
	}
	return m, nil
}

// contentView is the wizard's screen. It opens with the logo when the whole
// screen fits under it, and with the one-line heading when the terminal is
// too short or too narrow, so the logo never pushes a choice out of view.
func (m *initWizard) contentView() string {
	content, _ := m.screen()
	return content
}

// screen renders the wizard's screen, and the rows of the choice the
// operator has selected, so scrolling can keep that choice in view.
func (m *initWizard) screen() (string, lineSpan) {
	content, selected := m.contentViewWith(logoHeading(m.styles, m.width))
	if m.height > 0 && len(strings.Split(content, "\n")) > m.height-2 {
		return m.contentViewWith(m.styles.Brand)
	}
	return content, selected
}

// lineSpan is a run of rows on a screen, first to last. A span whose last
// row is before its first holds no rows.
type lineSpan struct{ first, last int }

// keepSelectionInView scrolls a screen taller than the terminal just far
// enough that the selected choice is in view, so an arrow key never moves
// the selection onto a row the operator cannot see.
func (m *initWizard) keepSelectionInView() {
	content, selected := m.screen()
	available := m.height - 4
	if selected.last < selected.first || len(strings.Split(content, "\n")) <= m.height-2 || available < 1 {
		return
	}
	m.scroll = min(m.scroll, selected.first)
	m.scroll = max(m.scroll, selected.last-available+1)
}

// logoHeading draws the logo heading where it fits in width cells, and the
// one-line heading where it does not, so the name beside the drawing never
// wraps onto a line of its own between the drawing's rows.
func logoHeading(s termui.Styles, width int) func(task string) string {
	return func(task string) string {
		if logo := s.Logo(task); lipgloss.Width(logo) <= width {
			return logo
		}
		return s.Brand(task)
	}
}

func (m *initWizard) contentViewWith(heading func(task string) string) (string, lineSpan) {
	none := lineSpan{first: 0, last: -1}
	// The command says what a cancelled setup left behind once the wizard has
	// closed, so the wizard clears instead of saying it twice.
	if m.cancelled {
		return "", none
	}
	s := m.styles
	blue, bold, muted := s.Accent.Bold(true), s.Bold, s.Muted
	wrap := lipgloss.NewStyle().Width(m.width)
	var b strings.Builder
	stage := "connect"
	if m.step == 5 {
		stage = "choose schemas"
	}
	if m.step > 5 {
		stage = "review setup"
	}
	b.WriteString(heading(stage) + "\n\n")
	selected := none
	if m.confirmed {
		return "", none
	}
	if m.step < len(m.fields) {
		f := m.fields[m.step]
		if m.step == 4 && m.choosingStorage {
			return lipgloss.NewStyle().Width(m.width + 2).PaddingLeft(2).Render(b.String() + m.storageChoiceView()), none
		}
		if m.step == 0 {
			b.WriteString(bold.Render("Let’s connect your database.") + "\n\n")
			b.WriteString(wrap.Render("Connect your database, bring its schema into your project, and get ready for your first change.") + "\n\n")
		} else if m.step != 3 && m.step != 4 {
			b.WriteString(muted.Render("Let’s get your schema ready.") + "\n\n")
		}
		if m.step <= 1 && m.existingProject != "" {
			b.WriteString(wrap.Render(muted.Render(m.existingProject)) + "\n\n")
		}
		if m.step == 3 || m.step == 4 {
			b.WriteString(bold.Render(f.label) + "\n\n" + wrap.Render(m.connectionEditorView()))
			return lipgloss.NewStyle().Width(m.width + 2).PaddingLeft(2).Render(b.String()), none
		}
		b.WriteString(bold.Render(f.label) + "\n" + wrap.Render(muted.Render(f.hint)) + "\n\n")
		switch {
		case m.step == 0:
			for _, engine := range []struct{ key, label, detail string }{{"mysql", "MySQL", "Schema changes with Spirit"}, {"postgres", "PostgreSQL", "Schema changes with pg-sprite"}} {
				line := "  " + engine.label
				if f.value == engine.key {
					line = blue.Render("› " + engine.label)
					first := strings.Count(b.String(), "\n")
					selected = lineSpan{first: first, last: first + 1}
				}
				b.WriteString(line + "\n  " + muted.Render(engine.detail) + "\n\n")
			}
		case m.step == 5 && !m.explicitNamespaces:
			b.WriteString(m.namespaceView())
		default:
			b.WriteString(m.input.View() + "\n\n")
			if m.step == 3 || m.step == 4 {
				b.WriteString(wrap.Render(m.connectionSummary) + "\n\n")
				b.WriteString(muted.Render("Credentials stay in your environment.") + "\n\n")
				if m.checkingConnection {
					b.WriteString(m.waiting() + " Checking connection…\n\n")
				}
				if m.connectionChecked {
					b.WriteString(s.Success.Render("✓ Connected") + "\n\n")
				}
			}
		}
		if m.err != "" {
			b.WriteString(wrap.Render(s.Danger.Render(m.err)) + "\n\n")
			if m.step == 3 || m.step == 4 {
				b.WriteString(wrap.Render("Private network? Connect your VPN or tunnel, then retry here.") + "\n\n")
			}
		}
		help := s.Hints("enter continue", "shift+tab back", "esc cancel")
		if (m.step == 3 || m.step == 4) && !m.connectionChecked {
			help = s.Keys("enter", "check connection", "shift+tab", "back", "esc", "cancel")
		}
		if m.step == 0 {
			help = s.Hints("↑/↓ choose", "enter continue", "esc cancel")
		}
		if m.step == 5 && !m.explicitNamespaces {
			help = s.Hints("shift+tab back", "esc cancel")
		}
		b.WriteString(help)
	} else {
		b.WriteString(bold.Render("Review your setup") + "\n\n")
		row := func(label, value string) {
			b.WriteString(wrap.Render(muted.Render(fmt.Sprintf("%-14s", label))+initTerminalText(value)) + "\n")
		}
		row("Database", m.fields[1].value+" ("+m.fields[0].value+")")
		row("Environment", m.fields[2].value)
		row("Namespaces", m.fields[5].value)
		row("Profile", m.fields[7].value)
		if m.integrated {
			row("Storage", "schemabot (new database, same server)")
		} else {
			row("Storage", initConnectionLabel(m.fields[4].value))
		}
		if strings.HasPrefix(m.fields[3].value, "draft:") || !m.integrated && strings.HasPrefix(m.fields[4].value, "draft:") {
			b.WriteString("\nCredentials will be saved outside your project in private, unencrypted\nfiles under ~/.schemabot/credentials.\n")
		}
		b.WriteString("\n" + wrap.Render("We’ll set up SchemaBot and verify your schema files.") + "\n\n")
		b.WriteString(s.Keys("enter", "finish setup", "shift+tab", "back", "esc", "cancel"))
	}
	return lipgloss.NewStyle().Width(m.width + 2).PaddingLeft(2).Render(b.String()), selected
}

// spin starts the spinner while the wizard waits on a check. Without color
// nothing on the screen moves, so it starts nothing.
func (m *initWizard) spin() tea.Cmd {
	if !m.styles.Color {
		return nil
	}
	return m.spinner.Tick
}

// waiting is the marker beside a check the wizard waits on: the spinner, or
// a fixed marker without color.
func (m *initWizard) waiting() string {
	if !m.styles.Color {
		return m.styles.Accent.Render(termui.GlyphRunning)
	}
	return m.spinner.View()
}

// View is the screen as Bubble Tea draws it.
func (m *initWizard) View() tea.View {
	return tea.NewView(m.render())
}

func (m *initWizard) render() string {
	content := m.contentView()
	wrap := lipgloss.NewStyle().Width(m.width)
	lines := strings.Split(content, "\n")
	if len(lines) > m.height-2 {
		available := m.height - 4
		offset := min(m.scroll, len(lines)-available)
		content = strings.Join(lines[offset:offset+available], "\n") + "\n" + wrap.Render("  "+m.styles.Hints("pgup/pgdown scroll", "shift+tab back", "esc cancel"))
	}
	return "\n" + content + "\n"
}

func (cmd *InitCmd) promptInputs(ctx context.Context, input io.Reader, output io.Writer, g *Globals) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	cfg, err := client.LoadConfig()
	if err != nil {
		return err
	}
	m := newInitWizard(cmd, initProfileName(cfg, g.Profile, cmd.Runtime), output)
	m.ctx = ctx
	_, err = tea.NewProgram(m, tea.WithInput(input), tea.WithOutput(output), tea.WithContext(ctx), tea.WithColorProfile(m.styles.Profile)).Run()
	// The program reports how it ended in its own terms, so the context's own
	// error is the one that says whether the operator's signal ended it.
	if endedByInterrupt(ctx, ctx.Err()) {
		return initInterrupted(ctx, initCancelledNothingChanged)
	}
	if ctx.Err() != nil {
		return fmt.Errorf("setup cancelled: %w", ctx.Err())
	}
	if err != nil {
		return err
	}
	// A terminal hands Ctrl-C to the wizard as a key, not as a signal, so the
	// operator's stop arrives here as the wizard's own cancel, the same as Esc.
	if m.cancelled {
		return initCancelled(initCancelledNothingChanged)
	}
	if !m.confirmed {
		return ErrSilent
	}
	return m.copyToCommand(cmd, g)
}

func (m *initWizard) copyToCommand(cmd *InitCmd, g *Globals) error {
	if !m.confirmed {
		return ErrSilent
	}
	reuse, err := validateInitSchemaReuse(m.fields[6].value, m.fields[1].value, m.fields[0].value)
	if err != nil {
		return err
	}
	for _, i := range []int{3, 4} {
		if i == 4 && m.integrated {
			continue
		}
		if dsn, ok := m.draftConnections[m.fields[i].value]; ok {
			purpose := "application"
			if i == 4 {
				purpose = "storage"
			}
			ref, err := saveInitConnection(cmd.Runtime, m.fields[1].value, m.fields[2].value, purpose, dsn)
			if err != nil {
				return err
			}
			m.fields[i].value = ref
		}
	}
	cmd.Type = m.fields[0].value
	cmd.Database = m.fields[1].value
	cmd.Environment = m.fields[2].value
	cmd.DSN = m.fields[3].value
	cmd.Integrated = m.integrated
	cmd.StorageDSN = m.fields[4].value
	if cmd.Integrated {
		cmd.StorageDSN = ""
	}
	cmd.Namespaces = m.namespaceChoices(cmd.Namespaces)
	cmd.SchemaDir = m.fields[6].value
	g.Profile = m.fields[7].value
	cmd.ReuseSchema = cmd.ReuseSchema || reuse
	return nil
}
