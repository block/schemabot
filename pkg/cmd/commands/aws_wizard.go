package commands

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	tea "charm.land/bubbletea/v2"

	"github.com/block/schemabot/pkg/cmd/internal/termui"
)

// awsCreateWizard is the screen `aws create` opens with when someone is at
// the terminal: it asks which AWS profile to use when nothing names one,
// checks the AWS sign-in, asks which database to run on,
// and shows the costed plan to say yes to. Nothing in AWS changes until the
// operator presses enter on the plan.
type awsCreateWizard struct {
	styles termui.Styles
	stage  awsWizardStage
	frame  int

	// height is the terminal's, so a screen taller than it scrolls rather
	// than losing its top rows; scroll is how far down it is.
	height, scroll int

	// whoAmI checks the AWS sign-in, and prepare works out the plan once the
	// account and database are known. Both run off the screen's loop.
	whoAmI  func() (awsIdentity, error)
	prepare func(awsIdentity, string) (awsCreatePlan, *awsCheckout, error)
	// findSignIn finds the AWS CLI command that signs in again, and fails
	// when the AWS CLI cannot; signInCommand is the one it found.
	findSignIn    func() ([]string, error)
	signInCommand []string
	profile       string

	// profiles are the AWS profiles to choose from when nothing named one,
	// and useProfile makes the chosen one the profile the rest of create
	// reads.
	profiles      []awsProfileChoice
	profileChoice int
	useProfile    func(string) error

	// engine is the database, fixed by --type or by the setup that already
	// exists when engineSource says so; otherwise the operator picks it.
	engine       string
	engineSource string
	choice       int

	identity awsIdentity
	signIn   *awsSignInNeeded
	plan     awsCreatePlan
	checkout *awsCheckout

	outcome awsWizardOutcome
	err     error
}

type awsWizardStage int

const (
	awsWizardCheckingSignIn awsWizardStage = iota
	awsWizardChoosingProfile
	awsWizardSignInNeeded
	awsWizardChoosingDatabase
	awsWizardPreparing
	awsWizardConfirming
	awsWizardEnded
)

// awsWizardOutcome is how the wizard ended.
type awsWizardOutcome int

const (
	awsWizardCancelled awsWizardOutcome = iota
	awsWizardConfirmed
	// awsWizardSignIn means the operator asked to sign in to AWS, which
	// runs the AWS CLI on the terminal after the screen closes.
	awsWizardSignIn
	awsWizardFailed
)

type (
	awsWizardTickMsg     struct{}
	awsWizardSignedInMsg struct {
		identity awsIdentity
		err      error
		// signInCommand signs in again when err needs it, and cliErr says
		// why the AWS CLI cannot.
		signInCommand []string
		cliErr        error
	}
	awsWizardPreparedMsg struct {
		plan     awsCreatePlan
		checkout *awsCheckout
		err      error
	}
)

// awsEngines are the databases the wizard offers, in the order it lists
// them; the first is the default.
var awsEngines = []struct{ name, label, hint string }{
	{"postgres", "PostgreSQL", "RDS PostgreSQL. Schema changes powered by pg-sprite."},
	{"mysql", "MySQL", "RDS MySQL. Schema changes powered by Spirit."},
}

func (m *awsCreateWizard) Init() tea.Cmd {
	if m.stage == awsWizardChoosingProfile {
		return m.tick()
	}
	return tea.Batch(m.tick(), m.checkSignIn())
}

// tick redraws the spinner and shimmer. Without color nothing moves, so
// there is nothing to redraw.
func (m *awsCreateWizard) tick() tea.Cmd {
	if !m.styles.Color {
		return nil
	}
	return tea.Tick(termui.TickInterval, func(time.Time) tea.Msg { return awsWizardTickMsg{} })
}

// checkSignIn asks AWS who the credentials are and, when they need a
// sign-in, finds the AWS CLI command that runs it.
func (m *awsCreateWizard) checkSignIn() tea.Cmd {
	m.stage = awsWizardCheckingSignIn
	whoAmI, findSignIn := m.whoAmI, m.findSignIn
	return func() tea.Msg {
		identity, err := whoAmI()
		var signIn *awsSignInNeeded
		if !errors.As(err, &signIn) || findSignIn == nil {
			return awsWizardSignedInMsg{identity: identity, err: err}
		}
		command, cliErr := findSignIn()
		return awsWizardSignedInMsg{err: err, signInCommand: command, cliErr: cliErr}
	}
}

func (m *awsCreateWizard) preparePlan() tea.Cmd {
	m.stage = awsWizardPreparing
	identity, engine := m.identity, m.engine
	return func() tea.Msg {
		plan, checkout, err := m.prepare(identity, engine)
		return awsWizardPreparedMsg{plan: plan, checkout: checkout, err: err}
	}
}

func (m *awsCreateWizard) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	// Quitting is asynchronous, so a plan or a key can still arrive after
	// the wizard ended. None of them may reopen it: a late plan followed by
	// enter would otherwise turn a cancel into a create.
	if m.stage == awsWizardEnded {
		return m, nil
	}
	switch msg := msg.(type) {
	case tea.WindowSizeMsg:
		m.height = msg.Height
		m.scroll = min(m.scroll, m.maxScroll())
		return m, nil
	case awsWizardTickMsg:
		m.frame++
		return m, m.tick()
	case awsWizardSignedInMsg:
		return m, m.signedIn(msg)
	case awsWizardPreparedMsg:
		if msg.err != nil {
			return m, m.end(awsWizardFailed, msg.err)
		}
		m.plan, m.checkout = msg.plan, msg.checkout
		m.stage = awsWizardConfirming
		return m, nil
	case tea.KeyPressMsg:
		return m, m.key(msg.String())
	}
	return m, nil
}

// signedIn moves on from the sign-in check: to the database question, or
// straight to the plan when the database is already settled. Credentials
// that are missing or expired offer a sign-in instead of failing.
func (m *awsCreateWizard) signedIn(msg awsWizardSignedInMsg) tea.Cmd {
	var signIn *awsSignInNeeded
	switch {
	case errors.As(msg.err, &signIn) && msg.cliErr != nil:
		return m.end(awsWizardFailed, signIn.blockedBy(msg.cliErr))
	case errors.As(msg.err, &signIn) && msg.signInCommand != nil:
		m.signIn, m.signInCommand = signIn, msg.signInCommand
		m.stage = awsWizardSignInNeeded
		return nil
	case msg.err != nil:
		return m.end(awsWizardFailed, msg.err)
	}
	m.identity = msg.identity
	if m.engine != "" {
		return m.preparePlan()
	}
	m.stage = awsWizardChoosingDatabase
	return nil
}

func (m *awsCreateWizard) key(key string) tea.Cmd {
	switch key {
	case "ctrl+c", "esc":
		return m.end(awsWizardCancelled, nil)
	case "pgup":
		m.scroll = max(0, m.scroll-m.page())
		return nil
	case "pgdown":
		m.scroll = min(m.scroll+m.page(), m.maxScroll())
		return nil
	}
	switch m.stage {
	case awsWizardChoosingProfile:
		switch key {
		case "up", "k":
			m.profileChoice = (m.profileChoice + len(m.profiles) - 1) % len(m.profiles)
		case "down", "j":
			m.profileChoice = (m.profileChoice + 1) % len(m.profiles)
		case "enter":
			profile := m.profiles[m.profileChoice].Name
			if err := m.useProfile(profile); err != nil {
				return m.end(awsWizardFailed, err)
			}
			m.profile = profile
			return m.checkSignIn()
		}
	case awsWizardSignInNeeded:
		if key == "enter" {
			return m.end(awsWizardSignIn, nil)
		}
	case awsWizardChoosingDatabase:
		switch key {
		case "up", "k":
			m.choice = (m.choice + len(awsEngines) - 1) % len(awsEngines)
		case "down", "j":
			m.choice = (m.choice + 1) % len(awsEngines)
		case "enter":
			m.engine = awsEngines[m.choice].name
			return m.preparePlan()
		}
	case awsWizardConfirming:
		switch key {
		case "enter", "y":
			return m.end(awsWizardConfirmed, nil)
		case "n":
			return m.end(awsWizardCancelled, nil)
		case "shift+tab":
			if m.engineSource == "" {
				m.engine = ""
				m.stage = awsWizardChoosingDatabase
			}
		}
	}
	return nil
}

func (m *awsCreateWizard) end(outcome awsWizardOutcome, err error) tea.Cmd {
	m.outcome, m.err = outcome, err
	m.stage = awsWizardEnded
	return tea.Quit
}

// View fits the screen to the terminal. The logo gives way to the one-line
// heading when the screen would not fit with it, and a screen that still
// does not fit shows a window onto it that pgup and pgdown move, with the
// keys kept in view below it, so every row of the plan can be read before
// saying yes. Once the wizard ends, the whole screen stays behind.
func (m *awsCreateWizard) View() tea.View { return tea.NewView(m.render()) }

// render draws the screen, scrolled to fit the terminal when it is taller.
func (m *awsCreateWizard) render() string {
	lines := m.lines()
	if m.stage == awsWizardEnded {
		// The program erases the last row of its final screen when it
		// quits, so the screen ends with an empty row and keeps every line
		// it shows, such as the plan's bottom border, above what create
		// prints next.
		return strings.Join(lines, "\n") + "\n"
	}
	available := m.available()
	if available <= 0 || len(lines) <= available+1 {
		return strings.Join(lines, "\n")
	}
	offset := min(m.scroll, len(lines)-available)
	hints := "  " + m.styles.Hints(append([]string{"pgup/pgdown scroll"}, m.stageHints()...)...)
	return strings.Join(lines[offset:offset+available], "\n") + "\n" + hints
}

// available is how many rows of the screen fit above the scroll hints, or
// 0 before the terminal has said how tall it is.
func (m *awsCreateWizard) available() int {
	if m.height == 0 {
		return 0
	}
	return max(1, m.height-2)
}

func (m *awsCreateWizard) page() int { return max(1, m.available()) }

func (m *awsCreateWizard) maxScroll() int {
	return max(0, len(m.lines())-m.available())
}

// lines is the screen, one string to each row of the terminal.
func (m *awsCreateWizard) lines() []string {
	return strings.Split(strings.TrimSuffix(m.content(), "\n"), "\n")
}

func (m *awsCreateWizard) content() string {
	s := m.styles
	var b strings.Builder
	b.WriteString("\n  " + s.AnimatedBrand("create on AWS", m.frame) + "\n\n")
	if m.stage == awsWizardChoosingProfile {
		b.WriteString(m.profileView())
		return b.String()
	}
	if m.identity.Account == "" {
		b.WriteString(m.signInView())
		return b.String()
	}
	b.WriteString(m.identityView())
	if m.engine != "" {
		source := ""
		if m.engineSource != "" {
			source = "  " + s.Muted.Render(m.engineSource)
		}
		b.WriteString(m.row(s.Success.Render(termui.GlyphDone), "Database", s.Violet.Bold(true).Render(engineTitle(m.engine))+source))
	}
	switch m.stage {
	case awsWizardChoosingDatabase:
		b.WriteString(m.databaseView())
	case awsWizardPreparing:
		b.WriteString(m.running("Working out the plan"))
	case awsWizardConfirming:
		b.WriteString(m.confirmView())
	case awsWizardEnded:
		b.WriteString(m.endedView())
	}
	return b.String()
}

// signInView is the screen before the account is known: the check running,
// the offer to sign in, or why the check failed.
func (m *awsCreateWizard) signInView() string {
	s := m.styles
	switch {
	case m.stage == awsWizardSignInNeeded:
		var b strings.Builder
		b.WriteString("  " + s.Warning.Render("!") + " " + s.Bold.Render("You are not signed in to AWS") + "  " + s.Muted.Render(m.signIn.reason()) + "\n")
		b.WriteString("    " + s.Muted.Render("Profile "+m.profile+". Signing in runs ") + s.Accent.Render(strings.Join(m.signInCommand, " ")) + s.Muted.Render(", then setup continues.") + "\n\n")
		b.WriteString("  " + s.Hints(m.stageHints()...) + "\n")
		return b.String()
	case m.stage == awsWizardEnded && m.outcome == awsWizardFailed:
		return "  " + s.Danger.Render(termui.GlyphFailed) + " Checking your AWS sign-in\n"
	case m.stage == awsWizardEnded:
		return ""
	}
	return m.running("Checking your AWS sign-in")
}

// identityView names the account, who the credentials sign in as, the
// profile they come from, and the region, so the operator knows where
// SchemaBot is about to go before anything else.
func (m *awsCreateWizard) identityView() string {
	s := m.styles
	done := s.Success.Render(termui.GlyphDone)
	account := s.Accent.Bold(true).Render(formatAWSAccount(m.identity.Account))
	if m.identity.Alias != "" {
		account += "  " + s.Violet.Render(m.identity.Alias)
	}
	var b strings.Builder
	b.WriteString(m.row(done, "Account", account))
	b.WriteString(m.row(" ", "", s.Muted.Render(shortARN(m.identity.ARN)+" · AWS profile ")+s.Pink.Render(m.profile)))
	region := s.Sky.Bold(true).Render(m.identity.Config.Region)
	b.WriteString(m.row(done, "Region", region+"  "+s.Muted.Render(m.identity.RegionSource+" · --region changes it")))
	return b.String()
}

func (m *awsCreateWizard) row(glyph, label, value string) string {
	return fmt.Sprintf("  %s %s %s\n", glyph, m.styles.Muted.Render(padRight(label, 9)), value)
}

// profileView asks which AWS profile create signs in with, showing the
// account and role each one's config names.
func (m *awsCreateWizard) profileView() string {
	s := m.styles
	var b strings.Builder
	b.WriteString("  " + s.Bold.Render("Which AWS profile should SchemaBot use?") + "\n")
	b.WriteString("  " + s.Muted.Render("Everything it creates goes in that profile's account. --aws-profile or AWS_PROFILE skips this.") + "\n\n")
	width := 0
	for _, profile := range m.profiles {
		width = max(width, len(profile.Name))
	}
	for i, profile := range m.profiles {
		name := "  " + padRight(profile.Name, width)
		if i == m.profileChoice {
			name = s.Accent.Bold(true).Render("› " + padRight(profile.Name, width))
		}
		line := "  " + name
		if profile.Detail != "" {
			line += "  " + s.Muted.Render(profile.Detail)
		}
		b.WriteString(line + "\n")
	}
	b.WriteString("\n  " + s.Hints(m.stageHints()...) + "\n")
	return b.String()
}

func (m *awsCreateWizard) databaseView() string {
	s := m.styles
	var b strings.Builder
	b.WriteString("\n  " + s.Bold.Render("Which database should SchemaBot run on?") + "\n")
	b.WriteString("  " + s.Muted.Render("It keeps SchemaBot's state, and the shop sample you try schema changes on.") + "\n\n")
	for i, engine := range awsEngines {
		label := "  " + engine.label
		if i == m.choice {
			label = s.Accent.Bold(true).Render("› " + engine.label)
		}
		b.WriteString("  " + label + "\n    " + s.Muted.Render(engine.hint) + "\n\n")
	}
	b.WriteString("  " + s.Hints(m.stageHints()...) + "\n")
	return b.String()
}

func (m *awsCreateWizard) confirmView() string {
	s := m.styles
	var b strings.Builder
	b.WriteString("\n" + renderAWSPlanBox(awsStylesFrom(s), m.plan))
	b.WriteString(awsConsentQuestion(awsStylesFrom(s), m.plan) + "\n\n")
	b.WriteString("  " + s.Hints(m.stageHints()...) + "\n")
	return b.String()
}

// stageHints are the keys the current stage takes.
func (m *awsCreateWizard) stageHints() []string {
	switch m.stage {
	case awsWizardChoosingProfile:
		return []string{"↑/↓ choose", "enter continue", "esc cancel"}
	case awsWizardSignInNeeded:
		return []string{"enter sign in", "esc cancel"}
	case awsWizardChoosingDatabase:
		return []string{"↑/↓ choose", "enter continue", "esc cancel"}
	case awsWizardConfirming:
		hints := []string{"enter create"}
		if m.plan.Updating {
			hints[0] = "enter update"
		}
		if m.engineSource == "" {
			hints = append(hints, "shift+tab back")
		}
		return append(hints, "esc cancel")
	}
	return []string{"esc cancel"}
}

// endedView is what stays on the screen once the wizard closes: the plan
// the operator said yes to, or why it stopped.
func (m *awsCreateWizard) endedView() string {
	s := m.styles
	switch m.outcome {
	case awsWizardConfirmed:
		return "\n" + renderAWSPlanBox(awsStylesFrom(s), m.plan)
	case awsWizardFailed:
		return "  " + s.Danger.Render(termui.GlyphFailed) + " Working out the plan\n"
	}
	return ""
}

// running is a step in progress: the spinner, then the label with the
// shimmer passing over it. Without color the marker stands still.
func (m *awsCreateWizard) running(label string) string {
	s := m.styles
	return "  " + s.Running(m.frame) + " " + s.Shimmer(label, m.frame) + "\n"
}

// awsWizardInput is what the wizard needs from create.
type awsWizardInput struct {
	whoAmI       func() (awsIdentity, error)
	prepare      func(awsIdentity, string) (awsCreatePlan, *awsCheckout, error)
	engine       string
	engineSource string
	// profiles are the AWS profiles to ask about, empty when the profile
	// is already settled.
	profiles []awsProfileChoice
}

// runAWSCreateWizard shows the wizard until the operator says yes to the
// plan. It offers to sign in to AWS when the credentials need it, runs the
// AWS CLI's sign-in on the terminal, and opens the wizard again with the
// profile already chosen.
func runAWSCreateWizard(ctx context.Context, input awsWizardInput) (awsCreatePlan, *awsCheckout, error) {
	for {
		model := &awsCreateWizard{
			styles:       termui.ForOutput(os.Stdout),
			whoAmI:       input.whoAmI,
			prepare:      input.prepare,
			findSignIn:   func() ([]string, error) { return awsSignInCommand(ctx) },
			profile:      awsProfile(),
			profiles:     input.profiles,
			useProfile:   useAWSProfile,
			engine:       input.engine,
			engineSource: input.engineSource,
		}
		if len(input.profiles) > 0 {
			model.stage = awsWizardChoosingProfile
			model.profileChoice = awsDefaultProfileChoice(input.profiles)
		}
		program := tea.NewProgram(model, tea.WithContext(ctx), tea.WithInput(os.Stdin), tea.WithOutput(os.Stdout), tea.WithColorProfile(model.styles.Profile))
		if _, err := program.Run(); err != nil {
			return awsCreatePlan{}, nil, fmt.Errorf("draw the create wizard: %w", err)
		}
		switch model.outcome {
		case awsWizardConfirmed:
			return model.plan, model.checkout, nil
		case awsWizardFailed:
			return awsCreatePlan{}, nil, model.err
		case awsWizardSignIn:
			if err := runAWSSignIn(ctx, model.signInCommand); err != nil {
				return awsCreatePlan{}, nil, err
			}
			// The profile chosen before the sign-in is in AWS_PROFILE now.
			input.profiles = nil
		default:
			return awsCreatePlan{}, nil, errors.New("nothing was created")
		}
	}
}

// awsDefaultProfileChoice is where the profile list starts: on the default
// profile, which the AWS SDK would use, or the first.
func awsDefaultProfileChoice(profiles []awsProfileChoice) int {
	for i, profile := range profiles {
		if profile.Name == "default" {
			return i
		}
	}
	return 0
}
