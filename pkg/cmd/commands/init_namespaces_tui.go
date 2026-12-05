package commands

import (
	"context"
	"fmt"
	"slices"
	"strings"

	tea "charm.land/bubbletea/v2"
	"github.com/block/schemabot/pkg/localsetup"
)

type initNamespacesMsg struct {
	generation int
	names      []string
	err        error
}

func (m *initWizard) discoverNamespaces() tea.Cmd {
	m.notice = ""
	m.discovering = true
	m.err = ""
	m.generation++
	generation := m.generation
	engine, ref := m.fields[0].value, m.fields[3].value
	ctx := m.ctx
	if ctx == nil {
		ctx = context.TODO()
	}
	if m.cancelDiscovery != nil {
		m.cancelDiscovery()
	}
	ctx, cancel := context.WithCancel(ctx)
	m.cancelDiscovery = cancel
	dsn, sourceErr := m.resolveConnection(ref)
	return func() tea.Msg {
		defer cancel()
		if sourceErr != nil {
			return initNamespacesMsg{generation: generation, err: fmt.Errorf("choose a connection source before discovering namespaces")}
		}
		names, err := m.discover(ctx, engine, dsn)
		return initNamespacesMsg{generation, names, err}
	}
}
func (m *initWizard) acceptNamespaces(msg initNamespacesMsg) tea.Cmd {
	if msg.generation != m.generation || m.step != 5 {
		return nil
	}
	m.discovering = false
	if msg.err != nil {
		m.err = msg.err.Error()
		return nil
	}
	m.names = msg.names
	m.selected = map[string]bool{}
	m.cursor = 0
	if len(m.names) == 0 {
		m.err = "We didn’t find any application namespaces. Check the connection and permissions, then try again."
		return nil
	}
	if len(m.names) == 1 {
		if _, err := onboardPullNamespaces(m.names); err != nil {
			m.err = err.Error()
			m.names = nil
			return nil
		}
		m.fields[5].value = m.names[0]
		m.selected[m.names[0]] = true
		m.notice = fmt.Sprintf("Found %s. We’ll use that.", initTerminalText(m.names[0]))
		return m.advance()
	}
	m.fields[5].value = ""
	return nil
}
func (m *initWizard) filteredNamespaces() []string {
	var names []string
	for _, name := range m.names {
		if strings.Contains(strings.ToLower(name), strings.ToLower(m.input.Value())) {
			names = append(names, name)
		}
	}
	return names
}
func (m *initWizard) namespaceKey(msg tea.KeyPressMsg) (tea.Model, tea.Cmd) {
	if m.discovering {
		return m, nil
	}
	if len(m.names) == 0 {
		if msg.String() == "m" {
			m.explicitNamespaces = true
			m.fields[5].value = ""
			m.fields[5].hint = "Enter the namespaces you want to manage, separated by commas."
			m.err = ""
			m.loadField()
			return m, nil
		}
		if msg.String() == "enter" {
			return m, tea.Batch(m.discoverNamespaces(), m.spin())
		}
		return m, nil
	}
	names := m.filteredNamespaces()
	switch msg.String() {
	case "up":
		m.cursor = max(0, m.cursor-1)
	case "down":
		m.cursor = min(max(0, len(names)-1), m.cursor+1)
	case "space":
		if m.cursor < len(names) {
			name := names[m.cursor]
			m.selected[name] = !m.selected[name]
			m.err = ""
		}
	case "enter":
		var chosen []string
		for _, name := range m.names {
			if m.selected[name] {
				chosen = append(chosen, name)
			}
		}
		if len(chosen) == 0 {
			m.err = "Choose at least one namespace and we can keep going."
			return m, nil
		}
		if _, err := onboardPullNamespaces(chosen); err != nil {
			m.err = err.Error()
			return m, nil
		}
		m.fields[5].value = strings.Join(chosen, ", ")
		return m, m.advance()
	default:
		return m.filterNamespaces(msg)
	}
	return m, nil
}

// namespacePaste filters the discovered namespaces by pasted text, as typing
// it would.
func (m *initWizard) namespacePaste(msg tea.PasteMsg) (tea.Model, tea.Cmd) {
	if m.discovering || len(m.names) == 0 {
		return m, nil
	}
	return m.filterNamespaces(msg)
}

// filterNamespaces hands msg to the search field and moves the cursor to the
// first match, since the list it pointed into has changed.
func (m *initWizard) filterNamespaces(msg tea.Msg) (tea.Model, tea.Cmd) {
	var cmd tea.Cmd
	m.input, cmd = m.input.Update(msg)
	m.cursor = 0
	return m, cmd
}
func (m *initWizard) namespaceView() string {
	if m.discovering {
		return m.waiting() + " Connecting and finding your namespaces…\n\nYou can cancel while we connect.\n"
	}
	if len(m.names) == 0 {
		return m.styles.Keys("enter", "try again", "m", "enter namespaces manually", "shift+tab", "back") + "\n"
	}
	var b strings.Builder
	b.WriteString(m.input.View() + "\n\n")
	names := m.filteredNamespaces()
	if len(names) == 0 {
		b.WriteString("No matches. Try a different search.\n")
	}
	visible := max(1, m.height-18)
	start := max(0, m.cursor-visible+1)
	for i := start; i < min(len(names), start+visible); i++ {
		cursor := " "
		if i == m.cursor {
			cursor = "›"
		}
		check := " "
		if m.selected[names[i]] {
			check = m.styles.Success.Render("✓")
		}
		line := fmt.Sprintf("%s [%s] %s", cursor, check, initTerminalText(names[i]))
		if i == m.cursor {
			line = m.spinner.Style.Bold(true).Render(line)
		}
		b.WriteString(line + "\n")
	}
	if len(names) > visible {
		fmt.Fprintf(&b, "\n%d matches · use ↑/↓ to browse\n", len(names))
	}
	b.WriteString("\n" + m.styles.Keys("space", "select", "enter", "continue", "type", "to search") + "\n")
	return b.String()
}
func (m *initWizard) advance() tea.Cmd {
	m.step++
	for m.step < len(m.fields) && !m.editing && m.skip[m.step] {
		m.step++
	}
	m.loadField()
	if m.step == 5 && !m.explicitNamespaces {
		m.input.SetValue("")
		m.input.Placeholder = "Search namespaces"
		m.names = nil
		return tea.Batch(m.discoverNamespaces(), m.spin())
	}
	return nil
}

// Defaults are visible and editable in the final review. Explicit namespace
// flags bypass discovery; their scope is still verified by the shared baseline.
func configureInitWizard(m *initWizard, cmd *InitCmd) {
	m.discover = localsetup.DiscoverNamespaces
	m.skip = make([]bool, len(m.fields))
	for _, i := range []int{2, 6, 7} {
		m.skip[i] = true
	}
	for i, v := range map[int]string{0: cmd.Type, 1: cmd.Database} {
		m.skip[i] = v != ""
	}
	m.explicitNamespaces = len(cmd.Namespaces) > 0
	if !m.explicitNamespaces {
		m.fields[5].hint = "We’ll find the namespaces available through your connection."
	}
	m.skip[5] = m.explicitNamespaces
	// Connection steps always remain visible, even when flags or environment
	// variables supplied them. Users confirm the target before discovery.
	m.selected = map[string]bool{}
	if slices.Contains(m.skip, false) {
		for m.skip[m.step] {
			m.step++
		}
	}
}

func (m *initWizard) namespaceChoices(original []string) []string {
	if m.explicitNamespaces {
		return initNamespaceInput(m.fields[5].value, original)
	}
	var chosen []string
	for _, name := range m.names {
		if m.selected[name] {
			chosen = append(chosen, name)
		}
	}
	return chosen
}
