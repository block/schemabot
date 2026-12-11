package commands

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/user"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/block/schemabot/pkg/githubmanifest"
)

// createAppTimeout bounds how long create-app waits in the browser. Creating
// the App on GitHub and then installing it share this one budget, so a user
// who takes most of it to create the App has the rest to install it.
const createAppTimeout = 15 * time.Minute

// GitHubCmd groups the commands that manage the GitHub App SchemaBot runs as.
type GitHubCmd struct {
	CreateApp GitHubCreateAppCmd `cmd:"" name:"create-app" help:"Create SchemaBot's GitHub App and save its credentials" group:"commands"`
}

// GitHubCreateAppCmd creates the GitHub App through GitHub's manifest flow:
// two clicks in the browser, Create and Install, and no keys to copy by hand.
type GitHubCreateAppCmd struct {
	Name       string `help:"App name, unique on GitHub (default: schemabot-<org or user>)"`
	Org        string `help:"Create the App under this GitHub organization instead of your personal account"`
	WebhookURL string `name:"webhook-url" help:"Public https URL GitHub sends events to; without it, set one later in the App's settings"`
	NoBrowser  bool   `name:"no-browser" help:"Print the setup URL instead of opening a browser"`
	SchemaDir  string `name:"schema-dir" short:"s" default:"schema" help:"Schema files a test repository starts with, if you ask the setup page for one"`

	// schemaFiles, when set, are the files a test repository starts with,
	// keyed by their path under schema/, instead of SchemaDir's.
	schemaFiles map[string]string

	// Test seams: zero in production, where they default to the real
	// implementations.
	run            func(context.Context, githubmanifest.Config) (githubmanifest.Saved, error)
	credentialsDir string
	username       string
	out            io.Writer
	gh             ghCLI
	lookPath       func(string) (string, error)
}

// Run creates the App, saves its credentials under
// ~/.schemabot/credentials, and prints the server config that uses them.
func (cmd *GitHubCreateAppCmd) Run(ctx context.Context) error {
	saved, err := cmd.create(ctx)
	if err != nil {
		return err
	}
	dir, err := cmd.resolveCredentialsDir()
	if err != nil {
		return err
	}
	return writeCreatedApp(cmd.output(), saved, cmd.WebhookURL, configIntro(dir, saved))
}

func (cmd *GitHubCreateAppCmd) output() io.Writer {
	if cmd.out == nil {
		return os.Stdout
	}
	return cmd.out
}

// create runs the manifest flow and returns the App it saved.
func (cmd *GitHubCreateAppCmd) create(ctx context.Context) (githubmanifest.Saved, error) {
	out := cmd.output()
	name, err := cmd.appName()
	if err != nil {
		return githubmanifest.Saved{}, err
	}
	dir, err := cmd.resolveCredentialsDir()
	if err != nil {
		return githubmanifest.Saved{}, err
	}
	open := func(url string) error {
		if err := printSetupURL(out, url); err != nil {
			return err
		}
		if cmd.NoBrowser {
			return nil
		}
		return startBrowser(url)
	}
	run := cmd.run
	if run == nil {
		run = githubmanifest.Run
	}
	gh, lookPath := cmd.gh, cmd.lookPath
	if gh == nil {
		gh = runGH
	}
	if lookPath == nil {
		lookPath = exec.LookPath
	}

	opts := githubmanifest.Options{Name: name, Org: cmd.Org, WebhookURL: cmd.WebhookURL}
	if err := opts.Validate(); err != nil {
		return githubmanifest.Saved{}, err
	}
	if _, err := fmt.Fprintf(out, "Creating GitHub App %s.\nFinish in the browser: create the App, then install it on the repositories it should watch.\n\n", name); err != nil {
		return githubmanifest.Saved{}, fmt.Errorf("print the setup steps: %w", err)
	}

	var offer *githubmanifest.TestRepoOffer
	if cmd.schemaFiles != nil {
		offer = testRepoOfferFor(ctx, cmd.schemaFiles, gh, lookPath, out)
	} else {
		offer = testRepoOffer(ctx, cmd.SchemaDir, gh, lookPath, out)
	}
	ctx, cancel := context.WithTimeout(ctx, createAppTimeout)
	defer cancel()
	saved, err := run(ctx, githubmanifest.Config{
		Options:        opts,
		CredentialsDir: dir,
		Open:           open,
		TestRepo:       offer,
		Exchanging: func() error {
			_, err := fmt.Fprintln(out, "GitHub created the App. Saving its credentials; don't interrupt.")
			return err
		},
		Installing: func() error {
			_, err := fmt.Fprint(out, "Saved. Waiting for you to install the App on GitHub; Ctrl-C skips this step.\n\n")
			return err
		},
	})
	if err != nil {
		return githubmanifest.Saved{}, fmt.Errorf("create GitHub App %s: %w", name, err)
	}
	return saved, nil
}

// configIntro introduces the github: config block. schemabot serve uses a
// saved App on its own only when it is the one App saved under root, so the
// block is optional then and required otherwise.
func configIntro(root string, saved githubmanifest.Saved) string {
	const required = "Add this to your SchemaBot server config:"
	found, err := githubmanifest.FindSaved(root)
	if err != nil {
		return fmt.Sprintf("Could not check %s for other saved Apps (%v). schemabot serve will not start until that directory reads cleanly, or until this is in its config.\n%s", root, err, required)
	}
	switch {
	case len(found) == 1 && found[0].Dir == saved.Dir:
		return "schemabot serve uses this App when its config sets no app-id, private-key or webhook-secret. To name it in the config instead:"
	case len(found) > 1:
		return fmt.Sprintf("Other GitHub Apps are saved in %s, so schemabot serve needs this in its config to use this one:", root)
	default:
		return required
	}
}

// printSetupURL prints the local setup page's URL, so the user can open it by
// hand when no browser opens.
func printSetupURL(w io.Writer, url string) error {
	if _, err := fmt.Fprintf(w, "Open this URL in your browser to create the App:\n\n  %s\n\n", url); err != nil {
		return fmt.Errorf("print the setup URL: %w", err)
	}
	return nil
}

// appName is the --name flag, or a name derived from the organization or the
// local user.
func (cmd *GitHubCreateAppCmd) appName() (string, error) {
	if cmd.Name != "" {
		return cmd.Name, nil
	}
	if cmd.Org != "" {
		return githubmanifest.DefaultName(cmd.Org), nil
	}
	if cmd.username != "" {
		return githubmanifest.DefaultName(cmd.username), nil
	}
	u, err := user.Current()
	if err != nil {
		return "", fmt.Errorf("look up the local user to name the App (pass --name instead): %w", err)
	}
	return githubmanifest.DefaultName(u.Username), nil
}

func (cmd *GitHubCreateAppCmd) resolveCredentialsDir() (string, error) {
	if cmd.credentialsDir != "" {
		return cmd.credentialsDir, nil
	}
	return githubmanifest.DefaultCredentialsDir()
}

// writeCreatedApp tells the user what was created, where its credentials
// are, and the config that points at them. It never prints a secret.
func writeCreatedApp(w io.Writer, saved githubmanifest.Saved, webhookURL, intro string) error {
	app := saved.App
	settings := app.SettingsURL(githubmanifest.DefaultGitHubURL)
	webhook := "Webhook URL: " + webhookURL + "\n"
	if webhookURL == "" {
		webhook = "Webhook URL: not set. GitHub can't send SchemaBot events until you set one in the App's settings:\n  " + settings + "\n"
	}
	config, err := githubConfigBlock(saved)
	if err != nil {
		return err
	}
	logo := ""
	if saved.Logo != "" {
		logo = "Logo: GitHub takes an App's logo only in its settings. Upload " + saved.Logo + " under Display information:\n  " + settings + "\n"
	}
	_, err = fmt.Fprintf(w, `Created GitHub App %s (ID %d).
Saved its credentials to %s

%s%s
%s%s
%s

%s
Lost a credential? Generate a new private key or webhook secret in the App's settings; the App itself stays.
`, app.Slug, app.ID, saved.Dir, installSummary(saved), testRepoSummary(saved), webhook, logo, intro, config)
	if err != nil {
		return fmt.Errorf("print the created App: %w", err)
	}
	return nil
}

// installSummary says where the App was installed, or how to install it when
// the run ended before the user did.
func installSummary(saved githubmanifest.Saved) string {
	inst := saved.Installation
	if inst == nil {
		return "Install it on the repositories SchemaBot should watch:\n  " + saved.App.InstallURL() + "\n"
	}
	if inst.Requested {
		return "Install requested: an owner of the organization has to approve it on GitHub.\n"
	}
	if inst.AllRepos {
		return "Installed on " + installedOn(*inst) + ", on every repository.\n"
	}
	repos, rest := inst.ShownRepos()
	more := ""
	if rest > 0 {
		more = fmt.Sprintf(" and %d more", rest)
	}
	return "Installed on " + installedOn(*inst) + ": " + strings.Join(repos, ", ") + more + ".\n"
}

// installedOn names where the App is installed: the organization, or "your
// account <login>" for the personal account of the user who installed it.
func installedOn(inst githubmanifest.Installation) string {
	if inst.AccountIsOrg {
		return inst.Account
	}
	return "your account " + inst.Account
}

// testRepoSummary names the test repository the run created, or says why it
// could not. Empty when the user did not ask for one.
func testRepoSummary(saved githubmanifest.Saved) string {
	switch {
	case saved.TestRepoErr != nil:
		return "\n" + testRepoFailure(saved.TestRepoErr)
	case saved.TestRepo != nil:
		return "\nTest repository: " + saved.TestRepo.URL + " (private). Open a pull request there that edits a file under schema/ to try a schema change.\n"
	default:
		return ""
	}
}

// testRepoFailure says why there is no usable test repository, naming one
// that GitHub created but setup could not finish.
func testRepoFailure(err error) string {
	var incomplete *githubmanifest.IncompleteTestRepoError
	if errors.As(err, &incomplete) {
		return fmt.Sprintf("Test repository %s was created, but setting it up failed: %v\nAdd your schema files under schema/ there yourself, or delete it on GitHub.\n", incomplete.Repo.URL, incomplete.Err)
	}
	return "No test repository: " + err.Error() + "\n"
}

// githubConfigBlock renders the server config's github: block for the saved
// App, indented for the terminal. The YAML encoder double-quotes and escapes
// each value, so any path the home directory produces reads back unchanged.
func githubConfigBlock(saved githubmanifest.Saved) (string, error) {
	quoted := func(value string) *yaml.Node {
		return &yaml.Node{Kind: yaml.ScalarNode, Style: yaml.DoubleQuotedStyle, Value: value}
	}
	key := func(name string) *yaml.Node {
		return &yaml.Node{Kind: yaml.ScalarNode, Value: name}
	}
	block := &yaml.Node{Kind: yaml.MappingNode, Content: []*yaml.Node{
		key("app-id"), quoted(strconv.FormatInt(saved.App.ID, 10)),
		key("private-key"), quoted("file:" + saved.PrivateKey),
		key("webhook-secret"), quoted("file:" + saved.WebhookSecret),
	}}
	doc := &yaml.Node{Kind: yaml.MappingNode, Content: []*yaml.Node{key("github"), block}}

	var buf bytes.Buffer
	enc := yaml.NewEncoder(&buf)
	enc.SetIndent(2)
	if err := enc.Encode(doc); err != nil {
		return "", fmt.Errorf("encode the github config block: %w", err)
	}
	if err := enc.Close(); err != nil {
		return "", fmt.Errorf("encode the github config block: %w", err)
	}
	var b strings.Builder
	for line := range strings.Lines(buf.String()) {
		b.WriteString("  " + line)
	}
	return b.String(), nil
}
