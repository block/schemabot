package commands

import (
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/go-github/v86/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/githubmanifest"
)

func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// saveApp saves an App the way create-app does and returns the credentials
// root and the saved App.
func saveApp(t *testing.T, root string, id int64, slug string) githubmanifest.Saved {
	t.Helper()
	saved, err := githubmanifest.Save(root, &github.AppConfig{
		ID:            new(id),
		Slug:          new(slug),
		Name:          new(slug),
		HTMLURL:       new("https://github.com/apps/" + slug),
		WebhookSecret: new("webhook-secret-" + slug),
		PEM:           new("-----BEGIN RSA PRIVATE KEY-----\n" + slug + "\n-----END RSA PRIVATE KEY-----\n"),
		Owner:         &github.User{Login: new("acme-corp"), Type: new("Organization")},
	})
	require.NoError(t, err)
	return saved
}

func dirFunc(root string) func() (string, error) {
	return func() (string, error) { return root, nil }
}

// A first-time user created the App with create-app and starts the server
// with a config that names no App: the server runs as that App,
// reading the key and webhook secret from the saved files, and keeps the
// config's other GitHub settings.
func TestServeUsesTheSavedGitHubApp(t *testing.T) {
	t.Setenv("GITHUB_APP_ID", "")
	root := filepath.Join(t.TempDir(), "credentials")
	saved := saveApp(t, root, 123456, "schemabot-acme-corp")
	cfg := &api.ServerConfig{GitHub: api.GitHubConfig{CheckName: "SchemaBot"}}

	require.NoError(t, useSavedGitHubApp(cfg, dirFunc(root), quietLogger()))

	assert.Equal(t, api.GitHubConfig{
		AppID:         "123456",
		PrivateKey:    "file:" + saved.PrivateKey,
		WebhookSecret: "file:" + saved.WebhookSecret,
		CheckName:     "SchemaBot",
	}, cfg.GitHub)
	creds, err := cfg.GitHub.ResolveCredentials()
	require.NoError(t, err)
	assert.Equal(t, int64(123456), creds.AppID)
	assert.Contains(t, creds.PrivateKey, "schemabot-acme-corp")
	secret, err := cfg.GitHub.ResolveWebhookSecret()
	require.NoError(t, err)
	assert.Equal(t, "webhook-secret-schemabot-acme-corp", secret)
}

// A config that names an App, however it names it, is used as written even
// when create-app saved a different App on the machine.
func TestServeKeepsTheConfiguredGitHubApp(t *testing.T) {
	for name, tc := range map[string]struct {
		cfg   api.ServerConfig
		envID string
	}{
		"github section": {cfg: api.ServerConfig{GitHub: api.GitHubConfig{AppID: "42", PrivateKey: "env:KEY", WebhookSecret: "env:SECRET"}}},
		"apps section":   {cfg: api.ServerConfig{Apps: map[string]api.GitHubConfig{"main": {AppID: "42", PrivateKey: "env:KEY", WebhookSecret: "env:SECRET"}}}},
		"GITHUB_APP_ID":  {envID: "42"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("GITHUB_APP_ID", tc.envID)
			root := filepath.Join(t.TempDir(), "credentials")
			saveApp(t, root, 123456, "schemabot-acme-corp")
			cfg := tc.cfg

			require.NoError(t, useSavedGitHubApp(&cfg, dirFunc(root), quietLogger()))

			assert.Equal(t, tc.cfg, cfg)
		})
	}
}

// With no App saved, or no home directory to look in, the server starts as
// it always has, with GitHub off.
func TestServeWithoutASavedGitHubApp(t *testing.T) {
	t.Setenv("GITHUB_APP_ID", "")
	for name, dir := range map[string]func() (string, error){
		"nothing saved":     dirFunc(filepath.Join(t.TempDir(), "credentials")),
		"no home directory": func() (string, error) { return "", errors.New("$HOME is not defined") },
	} {
		t.Run(name, func(t *testing.T) {
			cfg := &api.ServerConfig{}

			require.NoError(t, useSavedGitHubApp(cfg, dir, quietLogger()))

			assert.Equal(t, api.GitHubConfig{}, cfg.GitHub)
		})
	}
}

// Two saved Apps and a config that names neither: the server refuses to
// start rather than guess which App it is.
func TestServeRefusesToChooseBetweenSavedGitHubApps(t *testing.T) {
	t.Setenv("GITHUB_APP_ID", "")
	root := filepath.Join(t.TempDir(), "credentials")
	saveApp(t, root, 1, "schemabot-acme-corp")
	saveApp(t, root, 2, "schemabot-ada")
	cfg := &api.ServerConfig{}

	err := useSavedGitHubApp(cfg, dirFunc(root), quietLogger())

	require.EqualError(t, err, "2 GitHub Apps are saved in "+root+" (schemabot-acme-corp, schemabot-ada) and the server config names none; set app-id, private-key and webhook-secret in its github: section to name the one to use, or app-id: \"0\" to run without GitHub")
	assert.Equal(t, api.GitHubConfig{}, cfg.GitHub)
}

// create-app tells the user whether they need the config block: not when the
// new App is the only one saved, since serve then finds it; yes when other
// Apps are saved beside it, since serve then refuses to choose.
// A saved App with a missing file stops the server instead of starting it
// with GitHub quietly off.
func TestServeReportsAHalfDeletedSavedGitHubApp(t *testing.T) {
	root := filepath.Join(t.TempDir(), "credentials")
	saved := saveApp(t, root, 101, "schemabot-acme")
	require.NoError(t, os.Remove(saved.PrivateKey))

	cfg := &api.ServerConfig{}
	err := useSavedGitHubApp(cfg, dirFunc(root), quietLogger())
	require.ErrorContains(t, err, "look for a GitHub App saved by schemabot github create-app")
	assert.Contains(t, err.Error(), saved.Dir)
	assert.Empty(t, cfg.GitHub.AppID)
}

// app-id "0" names no App, so a server on a machine with saved Apps runs
// without GitHub instead of picking one up.
func TestServeRunsWithoutGitHubWhenTheConfigSaysSo(t *testing.T) {
	root := filepath.Join(t.TempDir(), "credentials")
	saveApp(t, root, 101, "schemabot-acme")
	saveApp(t, root, 102, "schemabot-acme-2")

	cfg := &api.ServerConfig{GitHub: api.GitHubConfig{AppID: "0"}}
	require.NoError(t, useSavedGitHubApp(cfg, dirFunc(root), quietLogger()))
	assert.Equal(t, "0", cfg.GitHub.AppID)
	assert.Empty(t, cfg.GitHub.PrivateKey)
	_, err := cfg.GitHub.ResolveCredentials()
	assert.ErrorIs(t, err, api.ErrGitHubAppNotConfigured)
}

// schemabot serve looks for a saved App under the home directory before it
// starts, so a half-deleted one stops it with the reason.
func TestServeCommandLooksForASavedGitHubApp(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	saved := saveApp(t, filepath.Join(home, ".schemabot", "credentials"), 101, "schemabot-acme")
	require.NoError(t, os.Remove(saved.WebhookSecret))
	config := filepath.Join(t.TempDir(), "config.yaml")
	require.NoError(t, os.WriteFile(config, []byte(`storage:
  dsn: "root@tcp(127.0.0.1:1)/schemabot"
databases:
  testapp:
    type: mysql
    environments:
      staging:
        dsn: "root@tcp(127.0.0.1:1)/testapp"
`), 0o600))
	t.Setenv("SCHEMABOT_CONFIG_FILE", config)

	err := (&ServeCmd{}).Run(t.Context(), &Globals{})
	require.ErrorContains(t, err, "look for a GitHub App saved by schemabot github create-app")
	assert.Contains(t, err.Error(), saved.Dir)
}

func TestConfigIntro(t *testing.T) {
	root := filepath.Join(t.TempDir(), "credentials")
	first := saveApp(t, root, 1, "schemabot-acme-corp")
	assert.Equal(t, "schemabot serve uses this App when its config sets no app-id, private-key or webhook-secret. To name it in the config instead:", configIntro(root, first))

	second := saveApp(t, root, 2, "schemabot-ada")
	assert.Equal(t, "Other GitHub Apps are saved in "+root+", so schemabot serve needs this in its config to use this one:", configIntro(root, second))

	assert.Equal(t, "Add this to your SchemaBot server config:", configIntro(filepath.Join(t.TempDir(), "missing"), first))
}
