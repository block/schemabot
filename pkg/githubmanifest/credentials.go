package githubmanifest

import (
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"runtime"

	"github.com/google/go-github/v93/github"
)

// Credential file names inside an App's directory.
const (
	PrivateKeyFile    = "private-key.pem"
	WebhookSecretFile = "webhook-secret"
	ClientSecretFile  = "client-secret"
	AppFile           = "app.json"
	// LogoFile is SchemaBot's logo, saved beside the credentials for the
	// user to upload: GitHub sets an App's logo only in its settings page,
	// not through the manifest or the API.
	LogoFile = "logo.png"
)

//go:embed logo.png
var logoPNG []byte

var slugPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]*$`)

// errAppIncomplete means GitHub's answer lacked something SchemaBot needs to
// run as the App, so nothing was saved.
var errAppIncomplete = errors.New("GitHub's answer is incomplete")

// App is what GitHub returned when it created the App, minus the secrets,
// which live in their own files.
type App struct {
	ID         int64  `json:"id"`
	Slug       string `json:"slug"`
	Name       string `json:"name"`
	HTMLURL    string `json:"html_url"`
	ClientID   string `json:"client_id"`
	Owner      string `json:"owner"`
	OwnerIsOrg bool   `json:"owner_is_org"`
}

// InstallURL is where the user installs the App on repositories.
func (a App) InstallURL() string {
	return a.HTMLURL + "/installations/new"
}

// GitHubURL is the GitHub the App lives on, such as https://github.com,
// read from the App's own page.
func (a App) GitHubURL() (string, error) {
	page, err := url.Parse(a.HTMLURL)
	if err != nil {
		return "", fmt.Errorf("read the GitHub of app %s from %q: %w", a.Slug, a.HTMLURL, err)
	}
	if page.Scheme == "" || page.Host == "" {
		return "", fmt.Errorf("read the GitHub of app %s: %q is not a web address", a.Slug, a.HTMLURL)
	}
	return page.Scheme + "://" + page.Host, nil
}

// SettingsURL is the App's settings page on GitHub, where the user sets the
// webhook URL or generates a new private key or webhook secret.
func (a App) SettingsURL(githubURL string) string {
	if a.OwnerIsOrg {
		return githubURL + "/organizations/" + a.Owner + "/settings/apps/" + a.Slug
	}
	return githubURL + "/settings/apps/" + a.Slug
}

// Saved says where an App's credentials were written.
type Saved struct {
	App           App
	Dir           string
	PrivateKey    string
	WebhookSecret string
	// Logo is the logo saved for the user to upload in the App's settings;
	// empty for an App saved before create-app saved one.
	Logo string
	// Installation is where the user installed the App, or nil when the run
	// ended before they did.
	Installation *Installation
	// TestRepo is the test repository created for the App, or nil when the
	// user did not ask for one or creating it failed.
	TestRepo *TestRepo
	// TestRepoErr is why the test repository the user asked for was not
	// created. The App was created and saved all the same.
	TestRepoErr error
}

// appFromConfig checks that GitHub returned everything SchemaBot needs to run
// as the App, and separates the public fields from the secrets.
func appFromConfig(cfg *github.AppConfig) (App, error) {
	app := App{
		ID:       cfg.GetID(),
		Slug:     cfg.GetSlug(),
		Name:     cfg.GetName(),
		HTMLURL:  cfg.GetHTMLURL(),
		ClientID: cfg.GetClientID(),
	}
	if owner := cfg.GetOwner(); owner != nil {
		app.Owner = owner.GetLogin()
		app.OwnerIsOrg = owner.GetType() == "Organization"
	}
	switch {
	case app.ID == 0:
		return App{}, fmt.Errorf("%w: no app ID", errAppIncomplete)
	case !slugPattern.MatchString(app.Slug):
		return App{}, fmt.Errorf("%w: an unexpected app slug %q", errAppIncomplete, app.Slug)
	case app.HTMLURL == "":
		return App{}, fmt.Errorf("%w: no URL for app %s", errAppIncomplete, app.Slug)
	case cfg.GetPEM() == "":
		return App{}, fmt.Errorf("%w: no private key for app %s", errAppIncomplete, app.Slug)
	case cfg.GetWebhookSecret() == "":
		return App{}, fmt.Errorf("%w: no webhook secret for app %s", errAppIncomplete, app.Slug)
	}
	return app, nil
}

// Save writes the App's credentials to root/github-app-<slug>/: the private
// key, webhook secret and client secret each in a private file, and the App's
// public details in app.json. It never replaces an existing directory: when an
// earlier App with the same slug left its credentials behind, the new ones go
// to the first free github-app-<slug>-N instead. The slug is known only after
// GitHub has created the App, so refusing would strand the new App's keys.
//
// The files are written to a staging directory and moved into place in one
// rename, so a failure part-way leaves no half-written App behind.
func Save(root string, cfg *github.AppConfig) (Saved, error) {
	app, err := appFromConfig(cfg)
	if err != nil {
		return Saved{}, err
	}
	if err := ensurePrivateDir(root); err != nil {
		return Saved{}, err
	}
	dir, err := freeAppDir(root, app.Slug)
	if err != nil {
		return Saved{}, err
	}

	staging, err := os.MkdirTemp(root, ".github-app-*")
	if err != nil {
		return Saved{}, fmt.Errorf("create staging directory in %s: %w", root, err)
	}
	defer func() {
		if err := os.RemoveAll(staging); err != nil {
			slog.Warn("remove staging credential directory", "path", staging, "error", err)
		}
	}()

	public, err := json.MarshalIndent(app, "", "  ")
	if err != nil {
		return Saved{}, fmt.Errorf("encode app details: %w", err)
	}
	files := []struct {
		name string
		data []byte
	}{
		{PrivateKeyFile, []byte(cfg.GetPEM())},
		{WebhookSecretFile, []byte(cfg.GetWebhookSecret() + "\n")},
		{ClientSecretFile, []byte(cfg.GetClientSecret() + "\n")},
		{AppFile, append(public, '\n')},
		{LogoFile, logoPNG},
	}
	for _, f := range files {
		if f.name == ClientSecretFile && cfg.GetClientSecret() == "" {
			continue
		}
		if err := writePrivateFile(filepath.Join(staging, f.name), f.data); err != nil {
			return Saved{}, err
		}
	}
	if err := os.Rename(staging, dir); err != nil {
		return Saved{}, fmt.Errorf("move credentials into %s: %w", dir, err)
	}
	return Saved{
		App:           app,
		Dir:           dir,
		PrivateKey:    filepath.Join(dir, PrivateKeyFile),
		WebhookSecret: filepath.Join(dir, WebhookSecretFile),
		Logo:          filepath.Join(dir, LogoFile),
	}, nil
}

// maxAppDirs bounds how many directories freeAppDir tries for one slug.
const maxAppDirs = 100

// freeAppDir returns github-app-<slug> under root, or the first free
// github-app-<slug>-N when that one is taken.
func freeAppDir(root, slug string) (string, error) {
	base := filepath.Join(root, "github-app-"+slug)
	for n := 1; n <= maxAppDirs; n++ {
		dir := base
		if n > 1 {
			dir = fmt.Sprintf("%s-%d", base, n)
		}
		_, err := os.Lstat(dir)
		if errors.Is(err, os.ErrNotExist) {
			return dir, nil
		}
		if err != nil {
			return "", fmt.Errorf("check %s: %w", dir, err)
		}
	}
	return "", fmt.Errorf("credentials for app %s already fill %s through %s-%d. Move the old ones aside", slug, base, base, maxAppDirs)
}

// ensurePrivateDir creates dir, and its parent, readable by the owner only,
// and refuses a directory that is a symlink or that others can read.
func ensurePrivateDir(dir string) error {
	if err := os.MkdirAll(filepath.Dir(dir), 0o700); err != nil {
		return fmt.Errorf("create %s: %w", filepath.Dir(dir), err)
	}
	if err := os.Mkdir(dir, 0o700); err != nil && !errors.Is(err, os.ErrExist) {
		return fmt.Errorf("create %s: %w", dir, err)
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return fmt.Errorf("check %s: %w", dir, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("credential directory %s must be a directory, not a symlink", dir)
	}
	// Windows reports synthetic permission bits, so there the directory's
	// ACLs protect it and the mode is not checked.
	if runtime.GOOS != "windows" && info.Mode().Perm()&0o077 != 0 {
		return fmt.Errorf("credential directory %s must be private (0700)", dir)
	}
	return nil
}

func writePrivateFile(path string, data []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return fmt.Errorf("create %s: %w", path, err)
	}
	_, writeErr := f.Write(data)
	if writeErr == nil {
		writeErr = f.Sync()
	}
	closeErr := f.Close()
	if writeErr != nil {
		return fmt.Errorf("write %s: %w", path, writeErr)
	}
	if closeErr != nil {
		return fmt.Errorf("close %s: %w", path, closeErr)
	}
	return nil
}
