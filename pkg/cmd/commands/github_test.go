package commands

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v3"

	"github.com/block/schemabot/pkg/githubmanifest"
)

func createdApp() githubmanifest.Saved {
	dir := "/home/ada/.schemabot/credentials/github-app-schemabot-acme-corp"
	return githubmanifest.Saved{
		App: githubmanifest.App{
			ID: 123456, Slug: "schemabot-acme-corp", Name: "schemabot-acme-corp",
			HTMLURL: "https://github.com/apps/schemabot-acme-corp", Owner: "acme-corp", OwnerIsOrg: true,
		},
		Dir:           dir,
		PrivateKey:    dir + "/private-key.pem",
		WebhookSecret: dir + "/webhook-secret",
	}
}

// A user creates the App for their organization without a webhook URL yet:
// the App is named after the organization, its credentials go to the private
// credentials directory, and the output says where the webhook URL is set and
// gives a config that points at the files rather than holding the secrets.
func TestGitHubCreateAppForOrganization(t *testing.T) {
	var out bytes.Buffer
	var got githubmanifest.Config
	cmd := &GitHubCreateAppCmd{
		Org:            "acme-corp",
		NoBrowser:      true,
		credentialsDir: "/home/ada/.schemabot/credentials",
		out:            &out,
		run: func(_ context.Context, cfg githubmanifest.Config) (githubmanifest.Saved, error) {
			got = cfg
			require.NoError(t, cfg.Open("http://127.0.0.1:4321/"))
			return createdApp(), nil
		},
	}

	require.NoError(t, cmd.Run(t.Context()))

	assert.Equal(t, githubmanifest.Options{Name: "schemabot-acme-corp", Org: "acme-corp"}, got.Options)
	assert.Equal(t, "/home/ada/.schemabot/credentials", got.CredentialsDir)
	assert.Equal(t, `Creating GitHub App schemabot-acme-corp. Finish in the browser: create the App on GitHub, then install it on the repositories SchemaBot should watch.

Open this URL in your browser to create the App:

  http://127.0.0.1:4321/

Created GitHub App schemabot-acme-corp (ID 123456).
Saved its credentials to /home/ada/.schemabot/credentials/github-app-schemabot-acme-corp

Install it on the repositories SchemaBot should watch:
  https://github.com/apps/schemabot-acme-corp/installations/new

Webhook URL: not set. GitHub can't send SchemaBot events until you set one in the App's settings:
  https://github.com/organizations/acme-corp/settings/apps/schemabot-acme-corp

Add this to your SchemaBot server config:

  github:
    app-id: "123456"
    private-key: "file:/home/ada/.schemabot/credentials/github-app-schemabot-acme-corp/private-key.pem"
    webhook-secret: "file:/home/ada/.schemabot/credentials/github-app-schemabot-acme-corp/webhook-secret"

Lost a credential? Generate a new private key or webhook secret in the App's settings. The App itself stays.
`, out.String())
}

// A user creates the App and installs it on three repositories: the command
// says when not to interrupt, says when Ctrl-C only skips the install, and
// ends with where the App is installed instead of an install link.
func TestGitHubCreateAppReportsEachStep(t *testing.T) {
	var out bytes.Buffer
	cmd := &GitHubCreateAppCmd{
		Org:            "acme-corp",
		NoBrowser:      true,
		credentialsDir: "/home/ada/.schemabot/credentials",
		out:            &out,
		run: func(_ context.Context, cfg githubmanifest.Config) (githubmanifest.Saved, error) {
			require.NoError(t, cfg.Open("http://127.0.0.1:4321/"))
			require.NoError(t, cfg.Exchanging())
			require.NoError(t, cfg.Installing())
			saved := createdApp()
			saved.Installation = &githubmanifest.Installation{
				ID: 42, Account: "acme-corp", AccountIsOrg: true,
				Repos: []string{"acme-corp/orders", "acme-corp/payments", "acme-corp/inventory"},
			}
			return saved, nil
		},
	}

	require.NoError(t, cmd.Run(t.Context()))

	assert.True(t, strings.HasPrefix(out.String(), `Creating GitHub App schemabot-acme-corp. Finish in the browser: create the App on GitHub, then install it on the repositories SchemaBot should watch.

Open this URL in your browser to create the App:

  http://127.0.0.1:4321/

GitHub created the App. Saving its credentials. Don't interrupt.
Saved. Waiting for you to install the App on GitHub. Ctrl-C skips this step.

Created GitHub App schemabot-acme-corp (ID 123456).
Saved its credentials to /home/ada/.schemabot/credentials/github-app-schemabot-acme-corp

Installed on acme-corp: acme-corp/orders, acme-corp/payments, acme-corp/inventory.

Webhook URL: not set.`), out.String())
}

// The summary says where the App was installed, or how to install it when
// the run ended first.
func TestInstallSummary(t *testing.T) {
	saved := createdApp()
	assert.Equal(t, "Install it on the repositories SchemaBot should watch:\n  https://github.com/apps/schemabot-acme-corp/installations/new\n", installSummary(saved))

	saved.Installation = &githubmanifest.Installation{Requested: true}
	assert.Equal(t, "Install requested: an owner of the organization has to approve it on GitHub.\n", installSummary(saved))

	saved.Installation = &githubmanifest.Installation{Account: "acme-corp", AccountIsOrg: true, AllRepos: true}
	assert.Equal(t, "Installed on acme-corp, on every repository.\n", installSummary(saved))

	saved.Installation = &githubmanifest.Installation{Account: "acme-corp", AccountIsOrg: true, Repos: []string{"acme-corp/api", "acme-corp/web"}}
	assert.Equal(t, "Installed on acme-corp: acme-corp/api, acme-corp/web.\n", installSummary(saved))

	saved.Installation = &githubmanifest.Installation{Account: "acme-corp", AccountIsOrg: true, Repos: []string{"a/1", "a/2", "a/3", "a/4", "a/5", "a/6", "a/7"}}
	assert.Equal(t, "Installed on acme-corp: a/1, a/2, a/3, a/4, a/5 and 2 more.\n", installSummary(saved))

	saved.Installation = &githubmanifest.Installation{Account: "acme-corp", AccountIsOrg: true, Repos: []string{"a/1", "a/2", "a/3", "a/4", "a/5", "a/6", "a/7"}, RepoCount: 150}
	assert.Equal(t, "Installed on acme-corp: a/1, a/2, a/3, a/4, a/5 and 145 more.\n", installSummary(saved))

	saved.Installation = &githubmanifest.Installation{Account: "ada", Repos: []string{"ada/schemabot-test"}}
	assert.Equal(t, "Installed on your account ada: ada/schemabot-test.\n", installSummary(saved))

	saved.Installation = &githubmanifest.Installation{Account: "ada", AllRepos: true}
	assert.Equal(t, "Installed on your account ada, on every repository.\n", installSummary(saved))
}

func TestGitHubCreateAppNamesAndWebhook(t *testing.T) {
	var out bytes.Buffer
	var got githubmanifest.Options
	cmd := &GitHubCreateAppCmd{
		WebhookURL:     "https://schemabot.acme.example/webhook",
		username:       "ada",
		credentialsDir: t.TempDir(),
		out:            &out,
		run: func(_ context.Context, cfg githubmanifest.Config) (githubmanifest.Saved, error) {
			got = cfg.Options
			return createdApp(), nil
		},
	}

	require.NoError(t, cmd.Run(t.Context()))
	assert.Equal(t, "schemabot-ada", got.Name, "a personal App is named after the local user")
	assert.Contains(t, out.String(), "Webhook URL: https://schemabot.acme.example/webhook\n")
	assert.NotContains(t, out.String(), "not set")
}

// Invalid options fail before any browser opens.
func TestGitHubCreateAppRejectsInvalidOptions(t *testing.T) {
	cmd := &GitHubCreateAppCmd{
		Name:           "schemabot",
		WebhookURL:     "http://insecure.example/webhook",
		credentialsDir: t.TempDir(),
		out:            &bytes.Buffer{},
		run: func(context.Context, githubmanifest.Config) (githubmanifest.Saved, error) {
			t.Fatal("the flow must not start")
			return githubmanifest.Saved{}, nil
		},
	}
	require.ErrorContains(t, cmd.Run(t.Context()), "absolute https URL")
}

func TestGitHubCreateAppReportsFlowFailure(t *testing.T) {
	cmd := &GitHubCreateAppCmd{
		Name:           "schemabot-acme",
		credentialsDir: t.TempDir(),
		out:            &bytes.Buffer{},
		run: func(context.Context, githubmanifest.Config) (githubmanifest.Saved, error) {
			return githubmanifest.Saved{}, errors.New("GitHub refused the code")
		},
	}
	require.EqualError(t, cmd.Run(t.Context()), "create GitHub App schemabot-acme: GitHub refused the code")
}

// Paths that YAML would read differently, such as a Windows home directory
// with backslashes, come back unchanged from the printed block.
func TestGitHubConfigBlockEscapesPaths(t *testing.T) {
	saved := githubmanifest.Saved{
		App:           githubmanifest.App{ID: 7},
		PrivateKey:    `C:\Users\ada "x"\private-key.pem`,
		WebhookSecret: `C:\Users\ada "x"\webhook-secret`,
	}
	block, err := githubConfigBlock(saved)
	require.NoError(t, err)

	var got struct {
		GitHub map[string]string `yaml:"github"`
	}
	require.NoError(t, yaml.Unmarshal([]byte(block), &got))
	assert.Equal(t, map[string]string{
		"app-id":         "7",
		"private-key":    "file:" + saved.PrivateKey,
		"webhook-secret": "file:" + saved.WebhookSecret,
	}, got.GitHub)
}
