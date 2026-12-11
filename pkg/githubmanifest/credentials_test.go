package githubmanifest

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/go-github/v86/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func testAppConfig() *github.AppConfig {
	return &github.AppConfig{
		ID:            new(int64(123456)),
		Slug:          new("schemabot-acme"),
		Name:          new("schemabot-acme"),
		HTMLURL:       new("https://github.com/apps/schemabot-acme"),
		ClientID:      new("Iv1.abc"),
		ClientSecret:  new("client-secret-value"),
		WebhookSecret: new("webhook-secret-value"),
		PEM:           new("-----BEGIN RSA PRIVATE KEY-----\nkey\n-----END RSA PRIVATE KEY-----\n"),
		Owner:         &github.User{Login: new("acme-corp"), Type: new("Organization")},
	}
}

// Each secret lands in its own private file, and app.json carries only what
// is safe to read: the config points at the files, never at the values.
func TestSaveWritesPrivateFiles(t *testing.T) {
	root := filepath.Join(t.TempDir(), "credentials")

	saved, err := Save(root, testAppConfig())
	require.NoError(t, err)

	dir := filepath.Join(root, "github-app-schemabot-acme")
	assert.Equal(t, dir, saved.Dir)
	assert.Equal(t, filepath.Join(dir, "private-key.pem"), saved.PrivateKey)
	assert.Equal(t, filepath.Join(dir, "webhook-secret"), saved.WebhookSecret)
	assertMode(t, root, 0o700)
	assertMode(t, dir, 0o700)

	for name, want := range map[string]string{
		"private-key.pem": "-----BEGIN RSA PRIVATE KEY-----\nkey\n-----END RSA PRIVATE KEY-----\n",
		"webhook-secret":  "webhook-secret-value\n",
		"client-secret":   "client-secret-value\n",
	} {
		path := filepath.Join(dir, name)
		assertMode(t, path, 0o600)
		got, err := os.ReadFile(path)
		require.NoError(t, err)
		assert.Equal(t, want, string(got), name)
	}

	assertMode(t, filepath.Join(dir, "app.json"), 0o600)
	data, err := os.ReadFile(filepath.Join(dir, "app.json"))
	require.NoError(t, err)
	assert.NotContains(t, string(data), "secret-value")
	assert.NotContains(t, string(data), "PRIVATE KEY")
	var app App
	require.NoError(t, json.Unmarshal(data, &app))
	assert.Equal(t, App{
		ID: 123456, Slug: "schemabot-acme", Name: "schemabot-acme",
		HTMLURL: "https://github.com/apps/schemabot-acme", ClientID: "Iv1.abc",
		Owner: "acme-corp", OwnerIsOrg: true,
	}, app)
	assert.Equal(t, app, saved.App)

	// The logo is saved for the user to upload in the App's settings.
	assert.Equal(t, filepath.Join(dir, "logo.png"), saved.Logo)
	logo, err := os.ReadFile(saved.Logo)
	require.NoError(t, err)
	assert.True(t, bytes.HasPrefix(logo, []byte("\x89PNG\r\n\x1a\n")), "the logo is a PNG")
	read, err := ReadSaved(dir)
	require.NoError(t, err)
	assert.Equal(t, saved.Logo, read.Logo, "reading the App back finds its logo")

	entries, err := os.ReadDir(root)
	require.NoError(t, err)
	require.Len(t, entries, 1, "no staging directory is left behind")
}

// A second App with the same slug never overwrites the first one's keys: its
// credentials go to the next free directory instead.
func TestSaveKeepsExistingAppCredentials(t *testing.T) {
	root := filepath.Join(t.TempDir(), "credentials")
	first, err := Save(root, testAppConfig())
	require.NoError(t, err)

	replacement := testAppConfig()
	replacement.PEM = new("another key")
	second, err := Save(root, replacement)
	require.NoError(t, err)
	assert.Equal(t, filepath.Join(root, "github-app-schemabot-acme-2"), second.Dir)
	assert.Equal(t, filepath.Join(root, "github-app-schemabot-acme-2", "private-key.pem"), second.PrivateKey)

	got, err := os.ReadFile(first.PrivateKey)
	require.NoError(t, err)
	assert.Contains(t, string(got), "key\n")
	assert.NotContains(t, string(got), "another key")

	got, err = os.ReadFile(second.PrivateKey)
	require.NoError(t, err)
	assert.Equal(t, "another key", string(got))
}

func TestSaveRefusesIncompleteAnswer(t *testing.T) {
	for name, mutate := range map[string]func(*github.AppConfig){
		"no private key":    func(c *github.AppConfig) { c.PEM = nil },
		"no webhook secret": func(c *github.AppConfig) { c.WebhookSecret = nil },
		"no id":             func(c *github.AppConfig) { c.ID = nil },
		"path in slug":      func(c *github.AppConfig) { c.Slug = new("../escape") },
	} {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			cfg := testAppConfig()
			mutate(cfg)

			_, err := Save(root, cfg)
			require.ErrorIs(t, err, errAppIncomplete)
			entries, err := os.ReadDir(root)
			require.NoError(t, err)
			assert.Empty(t, entries, "nothing is written for an incomplete answer")
		})
	}
}

func TestSaveRefusesSharedCredentialDirectory(t *testing.T) {
	root := filepath.Join(t.TempDir(), "credentials")
	require.NoError(t, os.Mkdir(root, 0o755))
	require.NoError(t, os.Chmod(root, 0o755))

	_, err := Save(root, testAppConfig())
	require.ErrorContains(t, err, "must be private (0700)")
}

func TestAppURLs(t *testing.T) {
	org := App{Slug: "schemabot-acme", HTMLURL: "https://github.com/apps/schemabot-acme", Owner: "acme-corp", OwnerIsOrg: true}
	assert.Equal(t, "https://github.com/apps/schemabot-acme/installations/new", org.InstallURL())
	assert.Equal(t, "https://github.com/organizations/acme-corp/settings/apps/schemabot-acme", org.SettingsURL(DefaultGitHubURL))

	personal := App{Slug: "schemabot-ada", Owner: "ada"}
	assert.Equal(t, "https://github.com/settings/apps/schemabot-ada", personal.SettingsURL(DefaultGitHubURL))
}

func assertMode(t *testing.T, path string, want os.FileMode) {
	t.Helper()
	info, err := os.Stat(path)
	require.NoError(t, err)
	assert.Equal(t, want, info.Mode().Perm(), path)
}
