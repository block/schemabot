package commands

import (
	"strings"
)

func (m *initWizard) storageChoiceView() string {
	s := m.styles
	bold, muted, blue := s.Bold, s.Muted, s.Accent.Bold(true)
	var b strings.Builder
	if m.applicationConnected {
		b.WriteString(s.Success.Render("✓ Database connected") + "\n\n")
	}
	b.WriteString(bold.Render("Where should SchemaBot store its own data?") + "\n\n")
	for _, choice := range []struct {
		label, hint string
		integrated  bool
	}{
		{"Integrated", "A simple setup for a single database project.", true},
		{"Standalone", "A good fit for teams managing multiple databases.", false},
	} {
		label := "  " + choice.label
		if choice.integrated == m.integrated {
			label = blue.Render("› " + choice.label)
		}
		b.WriteString(label + "\n  " + muted.Render(choice.hint) + "\n\n")
	}
	engine := "MySQL"
	if m.fields[0].value == "postgres" {
		engine = "PostgreSQL"
	}
	if m.integrated {
		b.WriteString("Your " + engine + " server\n├── Your application database\n│   └── Your application’s tables\n└── schemabot (new database)\n    └── SchemaBot’s own tables\n\n")
	} else {
		b.WriteString("Your application’s server\n└── Your application database\n    └── Your application’s tables\n\nSeparate server\n└── SchemaBot’s database\n    └── SchemaBot’s own tables\n\n")
		b.WriteString("Next, connect an existing database for SchemaBot’s own data.\n\n")
	}
	b.WriteString(s.Hints("↑/↓ choose", "enter continue", "shift+tab back", "esc cancel"))
	return b.String()
}
