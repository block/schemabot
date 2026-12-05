package commands

import (
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/awsdeploy"
	"github.com/block/schemabot/pkg/cmd/internal/termui"
)

var wizardIdentity = awsIdentity{
	Config:       aws.Config{Region: "us-west-2"},
	Account:      "123456789012",
	Alias:        "acme-dev",
	ARN:          "arn:aws:sts::123456789012:assumed-role/Admin/alex",
	RegionSource: "from AWS profile default",
}

// newTestAWSWizard is a wizard without color whose plan step records the
// database it was asked for.
func newTestAWSWizard(color bool, prepared *string) *awsCreateWizard {
	return &awsCreateWizard{
		styles:        termui.New(io.Discard, color),
		signInCommand: []string{"aws", "sso", "login"},
		profile:       "default",
		prepare: func(identity awsIdentity, engine string) (awsCreatePlan, *awsCheckout, error) {
			*prepared = engine
			return awsCreatePlan{
				Identity: identity,
				Setup:    awsSetup{Settings: awsdeploy.Settings{Name: "schemabot", Region: identity.Config.Region, Engine: engine}},
				Image:    "ghcr.io/block/schemabot:v0.1.92",
				Undo:     "schemabot aws destroy",
			}, nil, nil
		},
	}
}

// run applies a message and every message the commands it returns produce,
// the way the program loop would, except the ticks and the quit.
func (m *awsCreateWizard) run(msg tea.Msg) {
	_, cmd := m.Update(msg)
	for cmd != nil {
		next := cmd()
		switch next.(type) {
		case awsWizardPreparedMsg, awsWizardSignedInMsg:
			_, cmd = m.Update(next)
		default:
			return
		}
	}
}

func awsKey(name string) tea.KeyMsg {
	switch name {
	case "enter":
		return tea.KeyMsg{Type: tea.KeyEnter}
	case "esc":
		return tea.KeyMsg{Type: tea.KeyEsc}
	case "down":
		return tea.KeyMsg{Type: tea.KeyDown}
	case "shift+tab":
		return tea.KeyMsg{Type: tea.KeyShiftTab}
	}
	return tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(name)}
}

// The wizard names the account, the role, the AWS profile and the region
// as soon as the sign-in checks out, then asks for the database with a
// list, then shows the costed plan to say yes to. Nothing is created until
// enter on the plan.
func TestAWSWizardWalksFromSignInToThePlan(t *testing.T) {
	var prepared string
	m := newTestAWSWizard(false, &prepared)
	assert.Contains(t, m.View(), "› Checking your AWS sign-in")

	m.run(awsWizardSignedInMsg{identity: wizardIdentity})
	view := trimLineEnds(m.View())
	assert.Contains(t, view, "SchemaBot  /  create on AWS")
	assert.Contains(t, view, "✓ Account   1234-5678-9012  acme-dev\n")
	assert.Contains(t, view, "assumed-role/Admin/alex · AWS profile default\n")
	assert.Contains(t, view, "✓ Region    us-west-2  from AWS profile default · --region changes it\n")
	assert.Contains(t, view, "Which database should SchemaBot run on?")
	assert.Contains(t, view, "› PostgreSQL\n")
	assert.Contains(t, view, "↑/↓ choose · enter continue · esc cancel")

	m.run(awsKey("down"))
	assert.Contains(t, trimLineEnds(m.View()), "› MySQL\n")
	m.run(awsKey("enter"))
	assert.Equal(t, "mysql", prepared)
	view = trimLineEnds(m.View())
	assert.Contains(t, view, "✓ Database  MySQL\n")
	assert.Contains(t, view, "╭─ Creates")
	assert.Contains(t, view, "MySQL database")
	assert.Contains(t, view, "Create it in 1234-5678-9012 (acme-dev), us-west-2?")
	assert.Contains(t, view, "enter create · shift+tab back · esc cancel")
	assert.Equal(t, awsWizardCancelled, m.outcome, "nothing is decided before enter on the plan")

	m.run(awsKey("enter"))
	assert.Equal(t, awsWizardConfirmed, m.outcome)
	assert.Equal(t, "mysql", m.plan.Setup.Engine)
	view = trimLineEnds(m.View())
	assert.Contains(t, view, "╭─ Creates", "the plan said yes to stays on the screen")
	assert.NotContains(t, view, "esc cancel")
}

// shift+tab on the plan goes back to the database question, and a database
// --type or the existing setup settled is never asked for.
func TestAWSWizardDatabaseChoice(t *testing.T) {
	var prepared string
	m := newTestAWSWizard(false, &prepared)
	m.run(awsWizardSignedInMsg{identity: wizardIdentity})
	m.run(awsKey("enter"))
	assert.Equal(t, "postgres", prepared)
	m.run(awsKey("shift+tab"))
	assert.Equal(t, awsWizardChoosingDatabase, m.stage)
	assert.NotContains(t, m.View(), "✓ Database")

	fixed := newTestAWSWizard(false, &prepared)
	fixed.engine, fixed.engineSource = "mysql", "from --type"
	fixed.run(awsWizardSignedInMsg{identity: wizardIdentity})
	assert.Equal(t, awsWizardConfirming, fixed.stage, "no question when --type says")
	view := trimLineEnds(fixed.View())
	assert.Contains(t, view, "✓ Database  MySQL  from --type\n")
	assert.Contains(t, view, "enter create · esc cancel")
	fixed.run(awsKey("shift+tab"))
	assert.Equal(t, awsWizardConfirming, fixed.stage)
}

// Expired or missing credentials offer the AWS CLI's sign-in instead of
// failing, naming the profile it signs in to.
func TestAWSWizardOffersToSignIn(t *testing.T) {
	var prepared string
	m := newTestAWSWizard(false, &prepared)
	m.run(awsWizardSignedInMsg{err: &awsSignInNeeded{err: errors.New("no credentials")}})
	view := trimLineEnds(m.View())
	assert.Contains(t, view, "! You are not signed in to AWS  no credentials, or the session ended")
	assert.Contains(t, view, "Profile default. Signing in runs aws sso login, then setup continues.")
	assert.Contains(t, view, "enter sign in · esc cancel")
	m.run(awsKey("enter"))
	assert.Equal(t, awsWizardSignIn, m.outcome)
}

// Any other failure ends the wizard with the error, and esc ends it with
// nothing decided.
func TestAWSWizardEnds(t *testing.T) {
	var prepared string
	failed := newTestAWSWizard(false, &prepared)
	failed.run(awsWizardSignedInMsg{err: errors.New("no region")})
	assert.Equal(t, awsWizardFailed, failed.outcome)
	require.EqualError(t, failed.err, "no region")
	assert.Contains(t, failed.View(), "✗ Checking your AWS sign-in")

	cancelled := newTestAWSWizard(false, &prepared)
	cancelled.run(awsWizardSignedInMsg{identity: wizardIdentity})
	cancelled.run(awsKey("esc"))
	assert.Equal(t, awsWizardCancelled, cancelled.outcome)
	assert.Equal(t, awsWizardEnded, cancelled.stage)
}

// Esc ends the wizard for good. A plan that finishes after it, and an
// enter after that, arrive before the program has quit; neither reopens the
// plan, so nothing is created.
func TestAWSWizardStaysCancelledAfterLateMessages(t *testing.T) {
	var prepared string
	m := newTestAWSWizard(false, &prepared)
	m.run(awsWizardSignedInMsg{identity: wizardIdentity})
	_, prepare := m.Update(awsKey("enter"))
	require.NotNil(t, prepare)
	m.run(awsKey("esc"))
	require.Equal(t, awsWizardEnded, m.stage)

	m.run(prepare())
	m.run(awsKey("enter"))
	assert.Equal(t, awsWizardEnded, m.stage)
	assert.Equal(t, awsWizardCancelled, m.outcome)
}

// On a terminal too short for the plan, the logo gives way to the one-line
// heading, and the screen scrolls with the keys kept in view, so the
// account at the top and the question at the bottom can both be read
// before saying yes.
func TestAWSWizardScrollsAPlanTallerThanTheTerminal(t *testing.T) {
	var prepared string
	m := newTestAWSWizard(false, &prepared)
	m.run(tea.WindowSizeMsg{Width: 80, Height: 16})
	m.run(awsWizardSignedInMsg{identity: wizardIdentity})
	m.run(awsKey("enter"))
	require.Equal(t, awsWizardConfirming, m.stage)

	top := trimLineEnds(m.View())
	lines := strings.Split(top, "\n")
	assert.LessOrEqual(t, len(lines), 15, "the screen fits the terminal")
	assert.Contains(t, top, "✓ Account   1234-5678-9012  acme-dev\n")
	assert.Equal(t, "  pgup/pgdown scroll · enter create · shift+tab back · esc cancel", lines[len(lines)-1])

	for range 5 {
		m.run(tea.KeyMsg{Type: tea.KeyPgDown})
	}
	bottom := trimLineEnds(m.View())
	assert.LessOrEqual(t, len(strings.Split(bottom, "\n")), 15)
	assert.NotContains(t, bottom, "1234-5678-9012  acme-dev")
	assert.Contains(t, bottom, "Create it in 1234-5678-9012 (acme-dev), us-west-2?")

	m.run(tea.KeyMsg{Type: tea.KeyPgUp})
	m.run(tea.KeyMsg{Type: tea.KeyPgUp})
	m.run(tea.KeyMsg{Type: tea.KeyPgUp})
	assert.Equal(t, top, trimLineEnds(m.View()), "pgup returns to the top")

	m.run(tea.WindowSizeMsg{Width: 80, Height: 60})
	tall := trimLineEnds(m.View())
	assert.NotContains(t, tall, "pgup/pgdown scroll", "a tall terminal shows the whole plan")
	assert.Contains(t, tall, "enter create · shift+tab back · esc cancel")
}

// Without color the wizard is plain text and still: no escapes, no ticks,
// and a fixed marker on the check that is running.
func TestAWSWizardWithoutColorIsPlainAndStill(t *testing.T) {
	var prepared string
	m := newTestAWSWizard(false, &prepared)
	assert.Nil(t, m.tick())
	m.run(awsWizardSignedInMsg{identity: wizardIdentity})
	m.run(awsKey("enter"))
	assert.NotContains(t, m.View(), "\x1b[")
}

// With color the running check shimmers and spins between ticks.
func TestAWSWizardAnimatesTheCheck(t *testing.T) {
	var prepared string
	m := newTestAWSWizard(true, &prepared)
	first := m.View()
	for range 8 {
		m.Update(awsWizardTickMsg{})
	}
	assert.NotEqual(t, first, m.View())
	assert.True(t, strings.Contains(stripANSI(m.View()), "Checking your AWS sign-in"))
}
