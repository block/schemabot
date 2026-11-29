package githubmanifest

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The manifest asks for the permissions and events a production deployment
// needs, so the App created on a laptop is the App a hosted deployment keeps.
func TestBuildRequestsProductionPermissionsAndEvents(t *testing.T) {
	data, err := Build(Options{Name: "schemabot-acme", WebhookURL: "https://schemabot.acme.example/webhook"},
		"http://127.0.0.1:4321/callback", "http://127.0.0.1:4321/installed")
	require.NoError(t, err)

	var got manifest
	require.NoError(t, json.Unmarshal(data, &got))
	assert.Equal(t, "schemabot-acme", got.Name)
	assert.Equal(t, "http://127.0.0.1:4321/callback", got.RedirectURL)
	assert.Equal(t, "http://127.0.0.1:4321/installed", got.SetupURL)
	assert.Equal(t, hookAttributes{URL: "https://schemabot.acme.example/webhook", Active: true}, got.HookAttributes)
	assert.False(t, got.Public, "the App is private to the account that creates it")
	assert.Equal(t, map[string]string{
		"checks": "write", "statuses": "read", "contents": "read", "issues": "write",
		"merge_queues": "read", "metadata": "read", "pull_requests": "write", "members": "read",
	}, got.DefaultPermissions)
	assert.Equal(t, []string{"check_run", "check_suite", "issue_comment", "merge_group", "pull_request", "push"},
		got.DefaultEvents)
}

// Without a webhook URL the manifest points at an address that never
// resolves, so GitHub records failed deliveries until the user sets one.
func TestBuildWithoutWebhookURLUsesUnresolvableAddress(t *testing.T) {
	data, err := Build(Options{Name: "schemabot-acme"}, "http://127.0.0.1:4321/callback", "http://127.0.0.1:4321/installed")
	require.NoError(t, err)

	var got manifest
	require.NoError(t, json.Unmarshal(data, &got))
	assert.Equal(t, "https://webhook-url-not-set.invalid/webhook", got.HookAttributes.URL)
}

func TestOptionsValidate(t *testing.T) {
	for name, tc := range map[string]struct {
		opts    Options
		wantErr string
	}{
		"personal account":   {opts: Options{Name: "schemabot-ada"}},
		"organization":       {opts: Options{Name: "schemabot-acme", Org: "acme-corp"}},
		"missing name":       {opts: Options{Name: " "}, wantErr: "app name is required"},
		"name too long":      {opts: Options{Name: "schemabot-a-very-long-organization-name"}, wantErr: "34-character limit"},
		"organization path":  {opts: Options{Name: "schemabot", Org: "acme/../x"}, wantErr: "not a valid GitHub organization name"},
		"plain http webhook": {opts: Options{Name: "schemabot", WebhookURL: "http://acme.example/webhook"}, wantErr: "absolute https URL"},
		"relative webhook":   {opts: Options{Name: "schemabot", WebhookURL: "/webhook"}, wantErr: "absolute https URL"},
	} {
		t.Run(name, func(t *testing.T) {
			err := tc.opts.Validate()
			if tc.wantErr == "" {
				assert.NoError(t, err)
				return
			}
			assert.ErrorContains(t, err, tc.wantErr)
		})
	}
}

func TestDefaultName(t *testing.T) {
	assert.Equal(t, "schemabot-acme-corp", DefaultName("Acme Corp"))
	assert.Equal(t, "schemabot-ada", DefaultName("ada"))
	assert.Equal(t, "schemabot", DefaultName("!!!"))
	assert.Equal(t, "schemabot-an-organization-with-a-l", DefaultName("an organization with a long name"))
}

func TestNewAppURL(t *testing.T) {
	personal, err := newAppURL(DefaultGitHubURL, "", "s1")
	require.NoError(t, err)
	assert.Equal(t, "https://github.com/settings/apps/new?state=s1", personal)

	org, err := newAppURL(DefaultGitHubURL, "acme-corp", "s2")
	require.NoError(t, err)
	assert.Equal(t, "https://github.com/organizations/acme-corp/settings/apps/new?state=s2", org)
}
