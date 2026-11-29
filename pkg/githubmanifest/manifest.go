// Package githubmanifest creates the GitHub App SchemaBot runs as, through
// GitHub's App manifest flow: SchemaBot posts a manifest describing the App,
// the user clicks Create on GitHub, and GitHub redirects back with a one-time
// code that SchemaBot exchanges for the App's credentials.
//
// The App it creates is the App the user keeps. It carries every permission
// and event a production deployment needs, so moving SchemaBot from a laptop
// to a hosted deployment reuses it rather than replacing it.
package githubmanifest

import (
	"encoding/json"
	"fmt"
	"net/url"
	"regexp"
	"strings"
)

// DefaultGitHubURL is github.com's web origin, where the manifest is posted.
const DefaultGitHubURL = "https://github.com"

// unsetWebhookURL stands in for the webhook URL when the user has none yet.
// GitHub requires a URL in the manifest; the reserved .invalid TLD never
// resolves, so deliveries fail visibly in the App's delivery log until the
// user sets a real URL in the App's settings.
const unsetWebhookURL = "https://webhook-url-not-set.invalid/webhook"

// maxAppNameLength is GitHub's limit on an App's name.
const maxAppNameLength = 34

// Permissions are the repository and organization permissions the App
// requests: the set docs/github-app-setup.md lists for a production
// deployment, minus Administration, which only the optional
// skip_unrequired_branches setting needs.
var Permissions = map[string]string{
	"checks":        "write",
	"statuses":      "read",
	"contents":      "read",
	"issues":        "write",
	"merge_queues":  "read",
	"metadata":      "read",
	"pull_requests": "write",
	"members":       "read",
}

// Events are the webhook events the App subscribes to, matching
// docs/github-app-setup.md.
var Events = []string{
	"check_run",
	"check_suite",
	"issue_comment",
	"merge_group",
	"pull_request",
	"push",
}

var (
	orgPattern     = regexp.MustCompile(`^[A-Za-z0-9](?:[A-Za-z0-9-]{0,38})$`)
	nameCharacters = regexp.MustCompile(`[^a-z0-9-]+`)
)

// Options describe the App to create.
type Options struct {
	// Name is the App's name, unique across GitHub. GitHub shows it on the
	// form, where the user can still change it before clicking Create.
	Name string
	// Org creates the App under this organization. Empty creates it under the
	// signed-in user's account.
	Org string
	// WebhookURL is where GitHub delivers events. Empty leaves it unset until
	// the user sets it in the App's settings.
	WebhookURL string
}

// Validate reports the first option GitHub would reject or that would send
// events somewhere unintended.
func (o Options) Validate() error {
	if strings.TrimSpace(o.Name) == "" {
		return fmt.Errorf("app name is required")
	}
	if len(o.Name) > maxAppNameLength {
		return fmt.Errorf("app name %q is longer than GitHub's %d-character limit", o.Name, maxAppNameLength)
	}
	if o.Org != "" && !orgPattern.MatchString(o.Org) {
		return fmt.Errorf("organization %q is not a valid GitHub organization name", o.Org)
	}
	if o.WebhookURL != "" {
		u, err := url.Parse(o.WebhookURL)
		if err != nil {
			return fmt.Errorf("parse webhook URL: %w", err)
		}
		if u.Scheme != "https" || u.Host == "" {
			return fmt.Errorf("webhook URL %q must be an absolute https URL", o.WebhookURL)
		}
	}
	return nil
}

// DefaultName derives an App name from the account it is created under, so a
// user who accepts the default gets a name that says whose SchemaBot it is.
func DefaultName(account string) string {
	slug := strings.Trim(nameCharacters.ReplaceAllString(strings.ToLower(account), "-"), "-")
	name := "schemabot"
	if slug != "" {
		name += "-" + slug
	}
	if len(name) > maxAppNameLength {
		name = strings.TrimRight(name[:maxAppNameLength], "-")
	}
	return name
}

// manifest is the JSON document GitHub's App manifest flow accepts.
type manifest struct {
	Name               string            `json:"name"`
	URL                string            `json:"url"`
	HookAttributes     hookAttributes    `json:"hook_attributes"`
	RedirectURL        string            `json:"redirect_url"`
	SetupURL           string            `json:"setup_url"`
	Public             bool              `json:"public"`
	DefaultPermissions map[string]string `json:"default_permissions"`
	DefaultEvents      []string          `json:"default_events"`
}

type hookAttributes struct {
	URL    string `json:"url"`
	Active bool   `json:"active"`
}

// Build returns the manifest for opts. redirectURL is where GitHub sends the
// user, with the one-time code, after they click Create.
func Build(opts Options, redirectURL, setupURL string) ([]byte, error) {
	if err := opts.Validate(); err != nil {
		return nil, err
	}
	webhookURL := opts.WebhookURL
	if webhookURL == "" {
		webhookURL = unsetWebhookURL
	}
	data, err := json.Marshal(manifest{
		Name:               opts.Name,
		URL:                "https://github.com/block/schemabot",
		HookAttributes:     hookAttributes{URL: webhookURL, Active: true},
		RedirectURL:        redirectURL,
		SetupURL:           setupURL,
		Public:             false,
		DefaultPermissions: Permissions,
		DefaultEvents:      Events,
	})
	if err != nil {
		return nil, fmt.Errorf("encode app manifest: %w", err)
	}
	return data, nil
}

// newAppURL is the GitHub page the manifest form posts to. state comes back
// unchanged on the redirect, which is how the callback knows the redirect
// answers this flow and not another.
func newAppURL(githubURL, org, state string) (string, error) {
	base, err := url.Parse(githubURL)
	if err != nil {
		return "", fmt.Errorf("parse GitHub URL %q: %w", githubURL, err)
	}
	path := "/settings/apps/new"
	if org != "" {
		path = "/organizations/" + org + "/settings/apps/new"
	}
	u := base.JoinPath(path)
	u.RawQuery = url.Values{"state": {state}}.Encode()
	return u.String(), nil
}
