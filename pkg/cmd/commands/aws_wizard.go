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
	"github.com/block/schemabot/pkg/githubmanifest"
	"github.com/block/schemabot/pkg/ui"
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
	prepare func(awsIdentity, string, awsGitHubChoice) (awsCreatePlan, error)
	// findSignIn finds the AWS CLI command that signs in again, and fails
	// when the AWS CLI cannot; signInCommand is the one it found.
	findSignIn    func() ([]string, error)
	signInCommand []string
	profile       string

	// listProfiles finds the AWS profiles to choose from when nothing named
	// one; profiles are the ones it found, filter narrows them to the names
	// containing what the operator typed, and profileChoice is the selected
	// row among those. useProfile makes the chosen one the profile the rest
	// of create reads.
	listProfiles  func() ([]awsProfileChoice, error)
	profiles      []awsProfileChoice
	filter        string
	profileChoice int
	useProfile    func(string) error

	// engine is the database, fixed by --type or by the setup that already
	// exists when engineSource says so; otherwise the operator picks it.
	engine       string
	engineSource string
	choice       int

	// savedApp is a GitHub App saved on this computer that the wizard
	// offers to run SchemaBot as, nil when there is none to offer;
	// checkApp asks GitHub whether it, and its test repository, can.
	// github is what the operator chose, once githubAsked.
	savedApp    *githubmanifest.Saved
	checkApp    func(githubmanifest.Saved, string) (awsAppCheck, error)
	appCheck    awsAppCheck
	github      awsGitHubChoice
	githubAsked bool

	identity awsIdentity
	signIn   *awsSignInNeeded
	plan     awsCreatePlan
	// failing names the step a failure ends the wizard in.
	failing string

	outcome awsWizardOutcome
	err     error
}

type awsWizardStage int

const (
	awsWizardCheckingSignIn awsWizardStage = iota
	awsWizardFindingProfiles
	awsWizardChoosingProfile
	awsWizardSignInNeeded
	awsWizardChoosingDatabase
	awsWizardChoosingGitHubApp
	awsWizardCheckingGitHubApp
	awsWizardGitHubAppMissing
	awsWizardChoosingTestRepo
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
	awsWizardProfilesMsg struct {
		profiles []awsProfileChoice
		err      error
	}
	awsWizardPreparedMsg struct {
		plan awsCreatePlan
		err  error
	}
	awsWizardAppCheckedMsg struct {
		check awsAppCheck
		err   error
	}
)

// awsEngines are the databases the wizard offers, in the order it lists
// them; the first is the default.
var awsEngines = []struct{ name, label, hint string }{
	{"postgres", "PostgreSQL", "RDS PostgreSQL. Schema changes powered by pg-sprite."},
	{"mysql", "MySQL", "RDS MySQL. Schema changes powered by Spirit."},
}

func (m *awsCreateWizard) Init() tea.Cmd {
	switch m.stage {
	case awsWizardFindingProfiles:
		return tea.Batch(m.tick(), m.findProfiles())
	case awsWizardChoosingProfile:
		return m.tick()
	}
	return tea.Batch(m.tick(), m.checkSignIn())
}

// awsProfileRows is how many profiles the list shows at once before the
// terminal has said how tall it is; the rest scroll into view, and typing
// narrows them.
const awsProfileRows = 8

// awsProfileScreenRows are the rows of the profile screen around the list:
// the heading and the blank rows about it, the question and its note, the
// filter line, the count of the rest, and the keys.
const awsProfileScreenRows = 11

// errAWSCreateCancelled is the operator saying no: create stops with nothing
// created, which is not an error.
var errAWSCreateCancelled = errors.New("create cancelled")

// profileRows is how many profiles fit on the screen at once: the rows the
// terminal has left around the list, or awsProfileRows before it has said.
func (m *awsCreateWizard) profileRows() int {
	if m.height == 0 {
		return awsProfileRows
	}
	return max(3, m.height-awsProfileScreenRows)
}

// findProfiles reads the AWS profiles off the screen's loop, so the screen
// is up before the files are read.
func (m *awsCreateWizard) findProfiles() tea.Cmd {
	listProfiles := m.listProfiles
	return func() tea.Msg {
		profiles, err := listProfiles()
		return awsWizardProfilesMsg{profiles: profiles, err: err}
	}
}

// profilesFound asks which profile to use when there is a choice. The only
// profile there is is used without asking, and with none the AWS SDK's
// default sign-in stays.
func (m *awsCreateWizard) profilesFound(msg awsWizardProfilesMsg) tea.Cmd {
	switch {
	case msg.err != nil:
		return m.end(awsWizardFailed, msg.err)
	case len(msg.profiles) == 0:
		return m.checkSignIn()
	case len(msg.profiles) == 1:
		return m.chooseProfile(msg.profiles[0].Name)
	}
	m.profiles = msg.profiles
	m.profileChoice = awsDefaultProfileChoice(m.profiles)
	m.stage = awsWizardChoosingProfile
	return nil
}

// chooseProfile signs in with profile from here on.
func (m *awsCreateWizard) chooseProfile(profile string) tea.Cmd {
	if err := m.useProfile(profile); err != nil {
		return m.end(awsWizardFailed, err)
	}
	m.profile = profile
	return m.checkSignIn()
}

// shownProfiles are the profiles whose names contain the filter, in the
// order they were found.
func (m *awsCreateWizard) shownProfiles() []awsProfileChoice {
	if m.filter == "" {
		return m.profiles
	}
	filter := strings.ToLower(m.filter)
	var shown []awsProfileChoice
	for _, profile := range m.profiles {
		if strings.Contains(strings.ToLower(profile.Name), filter) {
			shown = append(shown, profile)
		}
	}
	return shown
}

// typeFilter narrows the profile list as the operator types a name, and
// reports whether the key was part of one.
func (m *awsCreateWizard) typeFilter(key tea.KeyPressMsg) bool {
	switch {
	case key.String() == "backspace":
		if m.filter == "" {
			return true
		}
		runes := []rune(m.filter)
		m.filter = string(runes[:len(runes)-1])
	case key.Text != "" && key.Text != " " && key.Mod&^tea.ModShift == 0:
		m.filter += key.Text
	default:
		return false
	}
	m.profileChoice = 0
	if m.filter == "" {
		m.profileChoice = awsDefaultProfileChoice(m.profiles)
	}
	return true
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
	m.stage, m.failing = awsWizardPreparing, "Working out the plan"
	identity, engine, github := m.identity, m.engine, m.github
	return func() tea.Msg {
		plan, err := m.prepare(identity, engine, github)
		return awsWizardPreparedMsg{plan: plan, err: err}
	}
}

// afterDatabase asks whether to run SchemaBot as the saved GitHub App,
// when there is one to offer, before working out the plan.
func (m *awsCreateWizard) afterDatabase() tea.Cmd {
	if m.savedApp != nil && !m.githubAsked {
		m.stage = awsWizardChoosingGitHubApp
		return nil
	}
	return m.preparePlan()
}

// checkSavedApp asks GitHub, off the screen's loop, whether the saved App
// and its test repository can run SchemaBot.
func (m *awsCreateWizard) checkSavedApp() tea.Cmd {
	m.stage, m.failing = awsWizardCheckingGitHubApp, "Checking "+m.savedApp.App.Slug+" on GitHub"
	check, saved, engine := m.checkApp, *m.savedApp, m.engine
	return func() tea.Msg {
		result, err := check(saved, engine)
		return awsWizardAppCheckedMsg{check: result, err: err}
	}
}

// appChecked moves on from GitHub's answer: to what the App is missing, to
// the test repository question, or, with no test repository to offer, to
// the plan with a new one.
func (m *awsCreateWizard) appChecked(msg awsWizardAppCheckedMsg) tea.Cmd {
	if msg.err != nil {
		return m.end(awsWizardFailed, msg.err)
	}
	m.appCheck = msg.check
	switch {
	case len(msg.check.Missing) > 0:
		m.stage = awsWizardGitHubAppMissing
		return nil
	case msg.check.Repo == "":
		return m.chooseGitHub(awsGitHubChoice{App: m.savedApp, NewRepo: true})
	}
	m.stage = awsWizardChoosingTestRepo
	return nil
}

// chooseGitHub settles the App and test repository, then works out the
// plan with them.
func (m *awsCreateWizard) chooseGitHub(choice awsGitHubChoice) tea.Cmd {
	m.github, m.githubAsked = choice, true
	return m.preparePlan()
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
	case awsWizardProfilesMsg:
		return m, m.profilesFound(msg)
	case awsWizardSignedInMsg:
		return m, m.signedIn(msg)
	case awsWizardAppCheckedMsg:
		return m, m.appChecked(msg)
	case awsWizardPreparedMsg:
		if msg.err != nil {
			return m, m.end(awsWizardFailed, msg.err)
		}
		m.plan = msg.plan
		m.stage = awsWizardConfirming
		return m, nil
	case tea.KeyPressMsg:
		if m.stage == awsWizardChoosingProfile && m.typeFilter(msg) {
			return m, nil
		}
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
		return m.afterDatabase()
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
		// Letters narrow the list, so only the arrows move through it.
		shown := m.shownProfiles()
		if len(shown) == 0 {
			return nil
		}
		switch key {
		case "up":
			m.profileChoice = (m.profileChoice + len(shown) - 1) % len(shown)
		case "down":
			m.profileChoice = (m.profileChoice + 1) % len(shown)
		case "enter":
			return m.chooseProfile(shown[m.profileChoice].Name)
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
			return m.afterDatabase()
		}
	case awsWizardChoosingGitHubApp:
		switch key {
		case "enter", "y":
			return m.checkSavedApp()
		case "n":
			return m.chooseGitHub(awsGitHubChoice{})
		}
	case awsWizardGitHubAppMissing:
		switch key {
		case "enter":
			return m.checkSavedApp()
		case "n":
			return m.chooseGitHub(awsGitHubChoice{})
		}
	case awsWizardChoosingTestRepo:
		switch key {
		case "enter", "y":
			if len(m.appCheck.RepoMissing) > 0 {
				return m.checkSavedApp()
			}
			return m.chooseGitHub(awsGitHubChoice{App: m.savedApp, Repo: m.appCheck.Repo})
		case "n":
			return m.chooseGitHub(awsGitHubChoice{App: m.savedApp, NewRepo: true})
		}
	case awsWizardConfirming:
		switch key {
		case "enter", "y":
			return m.end(awsWizardConfirmed, nil)
		case "n":
			return m.end(awsWizardCancelled, nil)
		case "shift+tab":
			if m.engineSource == "" {
				// The test repository follows the database, so the App
				// question comes again after it.
				m.engine, m.githubAsked, m.github = "", false, awsGitHubChoice{}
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
	switch m.stage {
	case awsWizardFindingProfiles:
		b.WriteString(m.running("Finding your AWS profiles"))
		return b.String()
	case awsWizardChoosingProfile:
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
	if m.githubAsked && m.github.App != nil {
		b.WriteString(m.row(s.Success.Render(termui.GlyphDone), "GitHub", s.Accent.Bold(true).Render(m.github.App.App.Slug)+"  "+s.Muted.Render(m.github.repoNote())))
	}
	switch m.stage {
	case awsWizardChoosingDatabase:
		b.WriteString(m.databaseView())
	case awsWizardChoosingGitHubApp:
		b.WriteString(m.gitHubAppView())
	case awsWizardCheckingGitHubApp:
		b.WriteString(m.running("Checking " + m.savedApp.App.Slug + " on GitHub"))
	case awsWizardGitHubAppMissing:
		b.WriteString(m.gitHubAppMissingView())
	case awsWizardChoosingTestRepo:
		b.WriteString(m.testRepoView())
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
	case m.stage == awsWizardEnded && m.outcome == awsWizardCancelled:
		return m.cancelledView()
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
// account and role each one's config names. A long list shows a window of
// it around the selected row, and typing narrows it to matching names.
func (m *awsCreateWizard) profileView() string {
	s := m.styles
	var b strings.Builder
	b.WriteString("  " + s.Bold.Render("Which AWS profile should SchemaBot use?") + "\n")
	b.WriteString("  " + s.Muted.Render("Everything it creates goes in that profile's account. --aws-profile or AWS_PROFILE skips this.") + "\n\n")
	shown := m.shownProfiles()
	rows := m.profileRows()
	switch {
	case m.filter != "":
		b.WriteString("  " + s.Accent.Render("/ ") + m.filter + s.Muted.Render(fmt.Sprintf("  %s of %s", ui.FormatNumber(int64(len(shown))), ui.FormatNumber(int64(len(m.profiles))))) + "\n")
	case len(m.profiles) > rows:
		b.WriteString("  " + s.Muted.Render("/ type to filter "+ui.FormatNumber(int64(len(m.profiles)))+" profiles") + "\n")
	}
	if len(shown) == 0 {
		b.WriteString("    " + s.Muted.Render("No profile name contains "+m.filter+".") + "\n")
	}
	first := max(0, m.profileChoice-rows+1)
	last := min(len(shown), first+rows)
	width := 0
	for _, profile := range shown[first:last] {
		width = max(width, len(profile.Name))
	}
	for i := first; i < last; i++ {
		profile := shown[i]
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
	if more := len(shown) - last; more > 0 {
		b.WriteString("    " + s.Muted.Render(ui.FormatNumber(int64(more))+" more") + "\n")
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

// gitHubAppView asks whether SchemaBot runs as the App saved on this
// computer, rather than a new one.
func (m *awsCreateWizard) gitHubAppView() string {
	s := m.styles
	var b strings.Builder
	b.WriteString("\n  " + s.Bold.Render("Use your GitHub App ") + s.Accent.Bold(true).Render(m.savedApp.App.Slug) + s.Bold.Render("?") + "\n")
	b.WriteString("  " + s.Muted.Render("SchemaBot comments as it, and its webhooks move to this SchemaBot.") + "\n\n")
	b.WriteString("  " + s.Hints(m.stageHints()...) + "\n")
	return b.String()
}

// gitHubAppMissingView says what keeps the saved App from running
// SchemaBot, and where on GitHub to fix it.
func (m *awsCreateWizard) gitHubAppMissingView() string {
	s := m.styles
	var b strings.Builder
	b.WriteString("\n  " + s.Warning.Render("!") + " " + s.Bold.Render(m.savedApp.App.Slug+" cannot run SchemaBot yet") + "\n")
	b.WriteString(m.missingLines(m.appCheck.Missing, m.appCheck.FixURL))
	b.WriteString("\n  " + s.Hints(m.stageHints()...) + "\n")
	return b.String()
}

// testRepoView asks whether the demo pull request goes in the App's test
// repository, rather than a new one, and says what keeps the App from
// running there when something does.
func (m *awsCreateWizard) testRepoView() string {
	s := m.styles
	var b strings.Builder
	b.WriteString("\n  " + s.Bold.Render("Open the demo pull request in ") + s.Accent.Bold(true).Render(m.appCheck.Repo) + s.Bold.Render("?") + "\n")
	b.WriteString("  " + s.Muted.Render("It still holds the shop sample.") + "\n")
	if len(m.appCheck.RepoMissing) > 0 {
		b.WriteString("\n  " + s.Warning.Render("!") + " " + s.Bold.Render(m.savedApp.App.Slug+" cannot run SchemaBot there yet") + "\n")
		b.WriteString(m.missingLines(m.appCheck.RepoMissing, m.appCheck.RepoFixURL))
	}
	b.WriteString("\n  " + s.Hints(m.stageHints()...) + "\n")
	return b.String()
}

// missingLines lists what GitHub says is missing, then where to fix it.
func (m *awsCreateWizard) missingLines(missing []string, fixURL string) string {
	s := m.styles
	var b strings.Builder
	for _, item := range missing {
		b.WriteString("      " + item + "\n")
	}
	if fixURL != "" {
		b.WriteString("    " + s.Muted.Render("Fix it at ") + s.Accent.Render(fixURL) + s.Muted.Render(", then check again.") + "\n")
	}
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
		return []string{"↑/↓ choose", "type to filter", "enter continue", "esc cancel"}
	case awsWizardSignInNeeded:
		return []string{"enter sign in", "esc cancel"}
	case awsWizardChoosingDatabase:
		return []string{"↑/↓ choose", "enter continue", "esc cancel"}
	case awsWizardChoosingGitHubApp:
		return []string{"enter use it", "n create a new App", "esc cancel"}
	case awsWizardGitHubAppMissing:
		return []string{"enter check again", "n create a new App", "esc cancel"}
	case awsWizardChoosingTestRepo:
		if len(m.appCheck.RepoMissing) > 0 {
			return []string{"enter check again", "n create a new test repository", "esc cancel"}
		}
		return []string{"enter use it", "n create a new test repository", "esc cancel"}
	case awsWizardConfirming:
		hints := []string{"enter " + string(m.plan.action())}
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
		return "  " + s.Danger.Render(termui.GlyphFailed) + " " + m.failing + "\n"
	case awsWizardCancelled:
		return "\n" + m.cancelledView()
	}
	return ""
}

// cancelledView is the wizard's last screen when the operator says no.
func (m *awsCreateWizard) cancelledView() string {
	return "  " + m.styles.Muted.Render("Cancelled. Nothing was created.") + "\n"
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
	prepare      func(awsIdentity, string, awsGitHubChoice) (awsCreatePlan, error)
	engine       string
	engineSource string
	// savedApp is the saved GitHub App to offer, and checkApp asks GitHub
	// about it; nil when create has no App to offer.
	savedApp *githubmanifest.Saved
	checkApp func(githubmanifest.Saved, string) (awsAppCheck, error)
	// chooseProfile says to find the AWS profiles and ask which one to use;
	// it is false when the profile is already settled.
	chooseProfile bool
}

// runAWSCreateWizard shows the wizard until the operator says yes to the
// plan. It offers to sign in to AWS when the credentials need it, runs the
// AWS CLI's sign-in on the terminal, and opens the wizard again with the
// profile already chosen.
func runAWSCreateWizard(ctx context.Context, input awsWizardInput) (awsCreatePlan, error) {
	for {
		model := &awsCreateWizard{
			styles:       termui.ForOutput(os.Stdout),
			whoAmI:       input.whoAmI,
			prepare:      input.prepare,
			findSignIn:   func() ([]string, error) { return awsSignInCommand(ctx) },
			profile:      awsProfile(),
			listProfiles: listAWSProfiles,
			useProfile:   useAWSProfile,
			engine:       input.engine,
			engineSource: input.engineSource,
			savedApp:     input.savedApp,
			checkApp:     input.checkApp,
		}
		if input.chooseProfile {
			model.stage = awsWizardFindingProfiles
		}
		program := tea.NewProgram(model, tea.WithContext(ctx), tea.WithInput(os.Stdin), tea.WithOutput(os.Stdout), tea.WithColorProfile(model.styles.Profile))
		if _, err := program.Run(); err != nil {
			return awsCreatePlan{}, fmt.Errorf("draw the create wizard: %w", err)
		}
		switch model.outcome {
		case awsWizardConfirmed:
			return model.plan, nil
		case awsWizardFailed:
			return awsCreatePlan{}, model.err
		case awsWizardSignIn:
			if err := runAWSSignIn(ctx, model.signInCommand); err != nil {
				return awsCreatePlan{}, err
			}
			// The profile chosen before the sign-in is in AWS_PROFILE now.
			input.chooseProfile = false
		default:
			return awsCreatePlan{}, errAWSCreateCancelled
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
