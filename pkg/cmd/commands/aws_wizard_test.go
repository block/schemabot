package commands

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"

	tea "charm.land/bubbletea/v2"
	"github.com/aws/aws-sdk-go-v2/aws"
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
		prepare: func(identity awsIdentity, engine string, _ awsGitHubChoice) (awsCreatePlan, error) {
			*prepared = engine
			return awsCreatePlan{
				Identity: identity,
				Setup:    awsSetup{Settings: awsdeploy.Settings{Name: "schemabot", Region: identity.Config.Region, Engine: engine}},
				Image:    "ghcr.io/block/schemabot:v0.1.92",
				Undo:     "schemabot aws destroy",
			}, nil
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
		case awsWizardPreparedMsg, awsWizardSignedInMsg, awsWizardAppCheckedMsg:
			_, cmd = m.Update(next)
		default:
			return
		}
	}
}

func awsKey(name string) tea.KeyPressMsg {
	switch name {
	case "enter":
		return keyEnter
	case "esc":
		return keyEsc
	case "down":
		return keyDown
	case "shift+tab":
		return keyShiftTab
	}
	return tea.KeyPressMsg{Code: []rune(name)[0], Text: name}
}

// The wizard names the account, the role, the AWS profile and the region
// as soon as the sign-in checks out, then asks for the database with a
// list, then shows the costed plan to say yes to. Nothing is created until
// enter on the plan.
func TestAWSWizardWalksFromSignInToThePlan(t *testing.T) {
	var prepared string
	m := newTestAWSWizard(false, &prepared)
	assert.Contains(t, stripANSI(m.render()), "› Checking your AWS sign-in")

	m.run(awsWizardSignedInMsg{identity: wizardIdentity})
	view := trimLineEnds(stripANSI(m.render()))
	assert.Contains(t, view, "SchemaBot  /  create on AWS")
	assert.Contains(t, view, "✓ Account   1234-5678-9012  acme-dev\n")
	assert.Contains(t, view, "assumed-role/Admin/alex · AWS profile default\n")
	assert.Contains(t, view, "✓ Region    us-west-2  from AWS profile default · --region changes it\n")
	assert.Contains(t, view, "Which database should SchemaBot run on?")
	assert.Contains(t, view, "› PostgreSQL\n")
	assert.Contains(t, view, "↑/↓ choose · enter continue · esc cancel")

	m.run(awsKey("down"))
	assert.Contains(t, trimLineEnds(stripANSI(m.render())), "› MySQL\n")
	m.run(awsKey("enter"))
	assert.Equal(t, "mysql", prepared)
	view = trimLineEnds(stripANSI(m.render()))
	assert.Contains(t, view, "✓ Database  MySQL\n")
	assert.Contains(t, view, "╭─ Creates")
	assert.Contains(t, view, "MySQL database")
	assert.Contains(t, view, "Create schemabot in AWS account 1234-5678-9012 (acme-dev), us-west-2?")
	assert.Contains(t, view, "enter create · shift+tab back · esc cancel")
	assert.Equal(t, awsWizardCancelled, m.outcome, "nothing is decided before enter on the plan")

	m.run(awsKey("enter"))
	assert.Equal(t, awsWizardConfirmed, m.outcome)
	assert.Equal(t, "mysql", m.plan.Setup.Engine)
	view = trimLineEnds(stripANSI(m.render()))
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
	assert.NotContains(t, stripANSI(m.render()), "✓ Database")

	fixed := newTestAWSWizard(false, &prepared)
	fixed.engine, fixed.engineSource = "mysql", "from --type"
	fixed.run(awsWizardSignedInMsg{identity: wizardIdentity})
	assert.Equal(t, awsWizardConfirming, fixed.stage, "no question when --type says")
	view := trimLineEnds(stripANSI(fixed.render()))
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
	m.run(awsWizardSignedInMsg{err: &awsSignInNeeded{err: errors.New("no credentials")}, signInCommand: []string{"aws", "sso", "login"}})
	view := trimLineEnds(stripANSI(m.render()))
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
	assert.Contains(t, stripANSI(failed.render()), "✗ Checking your AWS sign-in")

	cancelled := newTestAWSWizard(false, &prepared)
	cancelled.run(awsWizardSignedInMsg{identity: wizardIdentity})
	cancelled.run(awsKey("esc"))
	assert.Equal(t, awsWizardCancelled, cancelled.outcome)
	assert.Equal(t, awsWizardEnded, cancelled.stage)
}

// The operator says yes to the plan. The wizard's last screen keeps the
// plan's bottom border on its own row: the program erases the final row when
// it quits, so that row is an empty one and the steps print below the
// whole plan.
func TestAWSWizardKeepsTheWholePlanWhenItQuits(t *testing.T) {
	var prepared string
	m := newTestAWSWizard(false, &prepared)
	m.run(awsWizardSignedInMsg{identity: wizardIdentity})
	m.run(awsKey("enter"))
	m.run(awsKey("enter"))
	require.Equal(t, awsWizardConfirmed, m.outcome)

	view := stripANSI(m.render())
	require.True(t, strings.HasSuffix(view, "\n"), "the final screen ends with an empty row")
	rows := strings.Split(strings.TrimSuffix(view, "\n"), "\n")
	assert.Contains(t, rows[len(rows)-1], "╰", "the plan's bottom border is above the erased row")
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

// On a terminal too short for the plan, the screen scrolls with the keys
// kept in view, so the account at the top and the question at the bottom
// can both be read before saying yes.
func TestAWSWizardScrollsAPlanTallerThanTheTerminal(t *testing.T) {
	var prepared string
	m := newTestAWSWizard(false, &prepared)
	m.run(tea.WindowSizeMsg{Width: 80, Height: 16})
	m.run(awsWizardSignedInMsg{identity: wizardIdentity})
	m.run(awsKey("enter"))
	require.Equal(t, awsWizardConfirming, m.stage)

	top := trimLineEnds(stripANSI(m.render()))
	lines := strings.Split(top, "\n")
	assert.LessOrEqual(t, len(lines), 15, "the screen fits the terminal")
	assert.Contains(t, top, "✓ Account   1234-5678-9012  acme-dev\n")
	assert.Equal(t, "  pgup/pgdown scroll · enter create · shift+tab back · esc cancel", lines[len(lines)-1])

	for range 5 {
		m.run(tea.KeyPressMsg{Code: tea.KeyPgDown})
	}
	bottom := trimLineEnds(stripANSI(m.render()))
	assert.LessOrEqual(t, len(strings.Split(bottom, "\n")), 15)
	assert.NotContains(t, bottom, "1234-5678-9012  acme-dev")
	assert.Contains(t, bottom, "Create schemabot in AWS account 1234-5678-9012 (acme-dev), us-west-2?")

	m.run(tea.KeyPressMsg{Code: tea.KeyPgUp})
	m.run(tea.KeyPressMsg{Code: tea.KeyPgUp})
	m.run(tea.KeyPressMsg{Code: tea.KeyPgUp})
	assert.Equal(t, top, trimLineEnds(stripANSI(m.render())), "pgup returns to the top")

	m.run(tea.WindowSizeMsg{Width: 80, Height: 60})
	tall := trimLineEnds(stripANSI(m.render()))
	assert.NotContains(t, tall, "pgup/pgdown scroll", "a tall terminal shows the whole plan")
	assert.Contains(t, tall, "enter create · shift+tab back · esc cancel")
}

// Without color the wizard is plain text and still: what reaches the
// terminal carries no escapes, nothing ticks, and the check that is running
// has a fixed marker.
func TestAWSWizardWithoutColorIsPlainAndStill(t *testing.T) {
	var prepared string
	m := newTestAWSWizard(false, &prepared)
	assert.Nil(t, m.tick())
	m.run(awsWizardSignedInMsg{identity: wizardIdentity})
	m.run(awsKey("enter"))
	var out bytes.Buffer
	_, err := io.WriteString(m.styles.Writer(&out), m.render())
	require.NoError(t, err)
	assert.NotContains(t, out.String(), "\x1b[")
}

// With color the running check shimmers and spins between ticks.
func TestAWSWizardAnimatesTheCheck(t *testing.T) {
	var prepared string
	m := newTestAWSWizard(true, &prepared)
	first := m.render()
	for range 8 {
		m.Update(awsWizardTickMsg{})
	}
	assert.NotEqual(t, first, m.render())
	assert.True(t, strings.Contains(stripANSI(m.render()), "Checking your AWS sign-in"))
}

// With several AWS profiles and none named, the wizard asks which one to
// use before it checks the sign-in, starting on the default profile, and
// shows the account and role each one's config names.
func TestAWSWizardAsksForTheProfile(t *testing.T) {
	var prepared, used string
	m := newTestAWSWizard(false, &prepared)
	m.whoAmI = func() (awsIdentity, error) { return wizardIdentity, nil }
	m.useProfile = func(profile string) error { used = profile; return nil }
	m.stage = awsWizardFindingProfiles
	assert.Contains(t, stripANSI(m.render()), "Finding your AWS profiles", "the screen is up before the profiles are read")

	m.run(awsWizardProfilesMsg{profiles: []awsProfileChoice{
		{Name: "default", Detail: "1111-2222-3333 · ReadOnly"},
		{Name: "sandbox", Detail: "1234-5678-9012 · Admin"},
		{Name: "keys", Detail: "access keys"},
	}})
	view := trimLineEnds(stripANSI(m.render()))
	assert.Contains(t, view, "Which AWS profile should SchemaBot use?\n")
	assert.Contains(t, view, "--aws-profile or AWS_PROFILE skips this.")
	assert.Contains(t, view, "  › default  1111-2222-3333 · ReadOnly\n")
	assert.Contains(t, view, "    sandbox  1234-5678-9012 · Admin\n")
	assert.Contains(t, view, "    keys     access keys\n")
	assert.NotContains(t, view, "type to filter 3", "a short list needs no filter line")
	assert.Contains(t, view, "↑/↓ choose · type to filter · enter continue · esc cancel")

	m.run(awsKey("down"))
	m.run(awsKey("enter"))
	assert.Equal(t, "sandbox", used)
	assert.Equal(t, "sandbox", m.profile)
	assert.Equal(t, awsWizardChoosingDatabase, m.stage)
	assert.Contains(t, stripANSI(m.render()), "AWS profile sandbox")
}

// The only profile there is is used without asking.
func TestAWSWizardUsesTheOnlyProfile(t *testing.T) {
	var prepared, used string
	m := newTestAWSWizard(false, &prepared)
	m.whoAmI = func() (awsIdentity, error) { return wizardIdentity, nil }
	m.useProfile = func(profile string) error { used = profile; return nil }
	m.stage = awsWizardFindingProfiles
	m.run(awsWizardProfilesMsg{profiles: []awsProfileChoice{{Name: "sandbox"}}})
	assert.Equal(t, "sandbox", used)
	assert.Equal(t, awsWizardChoosingDatabase, m.stage)
}

// A long profile list shows a window of it with a count of the rest, and
// typing narrows it to the names that contain what was typed.
func TestAWSWizardFiltersALongProfileList(t *testing.T) {
	var prepared, used string
	m := newTestAWSWizard(false, &prepared)
	m.whoAmI = func() (awsIdentity, error) { return wizardIdentity, nil }
	m.useProfile = func(profile string) error { used = profile; return nil }
	m.stage = awsWizardFindingProfiles
	profiles := []awsProfileChoice{{Name: "default", Detail: "1111-2222-3333 · ReadOnly"}}
	for i := range 2000 {
		profiles = append(profiles, awsProfileChoice{Name: fmt.Sprintf("team-%04d--admin", i), Detail: "access keys"})
	}
	profiles = append(profiles, awsProfileChoice{Name: "sandbox-dev--admin", Detail: "access keys"})
	m.run(awsWizardProfilesMsg{profiles: profiles})

	view := trimLineEnds(stripANSI(m.render()))
	assert.Contains(t, view, "/ type to filter 2,002 profiles\n")
	assert.Contains(t, view, "  › default           1111-2222-3333 · ReadOnly\n")
	assert.Contains(t, view, "    team-0006--admin  access keys\n")
	assert.NotContains(t, view, "team-0007--admin")
	assert.Contains(t, view, "    1,994 more\n")

	for _, key := range "sandbox" {
		m.run(tea.KeyPressMsg{Code: key, Text: string(key)})
	}
	view = trimLineEnds(stripANSI(m.render()))
	assert.Contains(t, view, "/ sandbox  1 of 2,002\n")
	assert.Contains(t, view, "  › sandbox-dev--admin  access keys\n")
	assert.NotContains(t, view, "default")

	m.run(tea.KeyPressMsg{Code: 'x', Text: "x"})
	assert.Contains(t, stripANSI(m.render()), "No profile name contains sandboxx.")
	m.run(awsKey("enter"))
	assert.Equal(t, awsWizardChoosingProfile, m.stage, "enter does nothing while no profile matches")

	m.run(tea.KeyPressMsg{Code: tea.KeyBackspace})
	m.run(awsKey("enter"))
	assert.Equal(t, "sandbox-dev--admin", used)
	assert.Equal(t, awsWizardChoosingDatabase, m.stage)
}

// A tall terminal shows as many profiles as fit, with the heading, the
// question and the keys still on the screen, instead of a short list in a
// window with room to spare.
func TestAWSWizardFillsTheWindowWithProfiles(t *testing.T) {
	var prepared string
	m := newTestAWSWizard(false, &prepared)
	m.stage = awsWizardFindingProfiles
	profiles := []awsProfileChoice{{Name: "default"}}
	for i := range 2001 {
		profiles = append(profiles, awsProfileChoice{Name: fmt.Sprintf("team-%04d--admin", i)})
	}
	m.run(awsWizardProfilesMsg{profiles: profiles})
	m.run(tea.WindowSizeMsg{Width: 100, Height: 30})

	view := trimLineEnds(stripANSI(m.render()))
	assert.Contains(t, view, "    team-0017--admin\n")
	assert.NotContains(t, view, "team-0018--admin")
	assert.Contains(t, view, "    1,983 more\n")
	assert.Contains(t, view, "Which AWS profile should SchemaBot use?")
	assert.Contains(t, view, "↑/↓ choose · type to filter · enter continue · esc cancel")
	assert.NotContains(t, view, "pgup/pgdown", "the screen fits without scrolling")
	assert.LessOrEqual(t, len(strings.Split(view, "\n")), 30)
}

// Cancelling is the operator saying no, not a failure: the wizard's last
// screen says nothing was created, whether the account was known yet or not.
func TestAWSWizardCancelSaysNothingWasCreated(t *testing.T) {
	var prepared string
	choosing := newTestAWSWizard(false, &prepared)
	choosing.stage = awsWizardFindingProfiles
	choosing.run(awsWizardProfilesMsg{profiles: []awsProfileChoice{{Name: "default"}, {Name: "sandbox"}}})
	choosing.run(awsKey("esc"))
	assert.Equal(t, awsWizardCancelled, choosing.outcome)
	assert.Contains(t, trimLineEnds(stripANSI(choosing.render())), "create on AWS\n\n  Cancelled. Nothing was created.\n")

	confirming := newTestAWSWizard(false, &prepared)
	confirming.run(awsWizardSignedInMsg{identity: wizardIdentity})
	confirming.run(awsKey("enter"))
	confirming.run(awsKey("n"))
	assert.Equal(t, awsWizardCancelled, confirming.outcome)
	view := stripANSI(confirming.render())
	assert.Contains(t, trimLineEnds(view), "Database  PostgreSQL\n\n  Cancelled. Nothing was created.\n")
	assert.NotContains(t, view, "Error")
}

// Credentials that need a sign-in the AWS CLI cannot run end the wizard
// with both problems and both ways out, instead of offering a command that
// is not there.
func TestAWSWizardSaysWhenTheAWSCLICannotSignIn(t *testing.T) {
	var prepared string
	m := newTestAWSWizard(false, &prepared)
	m.run(awsWizardSignedInMsg{
		err:    &awsSignInNeeded{err: errors.New("no credentials")},
		cliErr: &awsCLIUnusable{problem: "is not installed", fix: "Install it with `brew install awscli`"},
	})
	assert.Equal(t, awsWizardFailed, m.outcome)
	require.EqualError(t, m.err, "you are not signed in to AWS (no credentials, or the session ended), and the AWS CLI that signs you in is not installed. Install it with `brew install awscli`, then run this again. Or set AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY")
	assert.Contains(t, stripANSI(m.render()), "✗ Checking your AWS sign-in")
}
