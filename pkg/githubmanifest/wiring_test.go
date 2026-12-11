package githubmanifest

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeAppAPI answers, as GitHub does for an App's own JWT, GET /app with
// app and GET /repos/{owner}/{repo}/installation with the installation
// installs names by repository; any other repository is not installed. A
// zero status answers 200.
type fakeAppAPI struct {
	status   int
	app      map[string]any
	installs map[string]map[string]any
}

func (f fakeAppAPI) serve(t *testing.T) *url.URL {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.Header.Get("Authorization"), "Bearer ") {
			http.Error(w, "not signed as an App", http.StatusUnauthorized)
			return
		}
		if f.status != 0 {
			http.Error(w, `{"message":"A JSON web token could not be decoded"}`, f.status)
			return
		}
		var body any
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/app":
			body = f.app
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/repos/") && strings.HasSuffix(r.URL.Path, "/installation"):
			repo := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/repos/"), "/installation")
			inst, ok := f.installs[repo]
			if !ok {
				http.NotFound(w, r)
				return
			}
			body = inst
		default:
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		assert.NoError(t, json.NewEncoder(w).Encode(body))
	}))
	t.Cleanup(srv.Close)
	base, err := url.Parse(srv.URL + "/")
	require.NoError(t, err)
	return base
}

// requiredPermissions is Permissions as GitHub reports it, so a test can
// take one away.
func requiredPermissions() map[string]any {
	granted := map[string]any{}
	for name, level := range Permissions {
		granted[name] = level
	}
	return granted
}

// An App made by create-app has every event and permission SchemaBot needs.
func TestCheckAppFindsNothingMissing(t *testing.T) {
	api := fakeAppAPI{app: map[string]any{"id": 123456, "slug": "schemabot-acme", "events": Events, "permissions": requiredPermissions()}}

	missing, err := CheckApp(t.Context(), api.serve(t), savedWithRealKey(t))

	require.NoError(t, err)
	assert.Empty(t, missing)
}

// An App someone set up by hand, or edited since, is told apart by what it
// lacks: an event it does not get, a permission it lacks, and one it holds
// at too low a level.
func TestCheckAppNamesWhatIsMissing(t *testing.T) {
	permissions := requiredPermissions()
	delete(permissions, "merge_queues")
	permissions["checks"] = "read"
	api := fakeAppAPI{app: map[string]any{"id": 123456, "slug": "schemabot-acme", "events": []string{"check_run", "check_suite", "issue_comment", "pull_request", "push"}, "permissions": permissions}}

	missing, err := CheckApp(t.Context(), api.serve(t), savedWithRealKey(t))

	require.NoError(t, err)
	assert.Equal(t, []string{"the merge_group event", "Checks: write", "Merge queues: read"}, missing)
}

// A deleted App, or a deleted key, is refused by GitHub, and the error says
// so rather than passing on GitHub's message about JSON web tokens.
func TestCheckAppReportsAnAppGitHubRefuses(t *testing.T) {
	api := fakeAppAPI{status: http.StatusUnauthorized}

	_, err := CheckApp(t.Context(), api.serve(t), savedWithRealKey(t))

	require.Error(t, err)
	assert.True(t, errors.Is(err, ErrAppUnknown), "got %v", err)
}

// A repository the App is installed on, with every permission accepted, has
// nothing missing. On a personal account GitHub grants no organization
// permissions, so their absence is not a problem there.
func TestCheckRepoOnAPersonalAccount(t *testing.T) {
	permissions := requiredPermissions()
	delete(permissions, "members")
	api := fakeAppAPI{installs: map[string]map[string]any{
		"alex/schemabot-test": {"id": 7, "account": map[string]any{"login": "alex", "type": "User"}, "permissions": permissions},
	}}

	access, err := CheckRepo(t.Context(), api.serve(t), savedWithRealKey(t), "alex/schemabot-test")

	require.NoError(t, err)
	assert.Empty(t, access.Missing)
	assert.Equal(t, "https://github.com/settings/installations/7", access.FixURL)
}

// An App on a GitHub other than github.com is sent to its installation's
// settings on that GitHub, the one its own page is on.
func TestCheckRepoLinksTheAppsOwnGitHub(t *testing.T) {
	saved := savedWithRealKey(t)
	saved.App.HTMLURL = "https://github.example.com/apps/schemabot-acme"
	api := fakeAppAPI{installs: map[string]map[string]any{
		"acme-corp/schemabot-test": {"id": 9, "account": map[string]any{"login": "acme-corp", "type": "Organization"}, "permissions": requiredPermissions()},
	}}

	access, err := CheckRepo(t.Context(), api.serve(t), saved, "acme-corp/schemabot-test")

	require.NoError(t, err)
	assert.Empty(t, access.Missing)
	assert.Equal(t, "https://github.example.com/organizations/acme-corp/settings/installations/9", access.FixURL)
}

// A repository the App is not installed on points at the install page.
func TestCheckRepoWhereTheAppIsNotInstalled(t *testing.T) {
	saved := savedWithRealKey(t)
	saved.App.HTMLURL = "https://github.com/apps/schemabot-acme"
	api := fakeAppAPI{}

	access, err := CheckRepo(t.Context(), api.serve(t), saved, "alex/schemabot-test")

	require.NoError(t, err)
	assert.Equal(t, []string{"the App is not installed on alex/schemabot-test"}, access.Missing)
	assert.Equal(t, "https://github.com/apps/schemabot-acme/installations/new", access.FixURL)
}

// An installation that is suspended, or whose owner has not accepted a
// permission the App asks for, cannot run SchemaBot, and the fix is in the
// installation's settings.
func TestCheckRepoNamesASuspendedInstallationAndUnacceptedPermissions(t *testing.T) {
	permissions := requiredPermissions()
	delete(permissions, "merge_queues")
	delete(permissions, "members")
	api := fakeAppAPI{installs: map[string]map[string]any{
		"acme-corp/schemabot-test": {"id": 9, "account": map[string]any{"login": "acme-corp", "type": "Organization"}, "permissions": permissions, "suspended_at": "2026-01-01T00:00:00Z"},
	}}

	access, err := CheckRepo(t.Context(), api.serve(t), savedWithRealKey(t), "acme-corp/schemabot-test")

	require.NoError(t, err)
	assert.Equal(t, []string{
		"the installation on acme-corp is suspended",
		"Members: read, not yet accepted",
		"Merge queues: read, not yet accepted",
	}, access.Missing)
	assert.Equal(t, "https://github.com/organizations/acme-corp/settings/installations/9", access.FixURL)
}
