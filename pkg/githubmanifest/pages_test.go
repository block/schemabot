package githubmanifest

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The start page explains every permission the manifest requests, with the
// access the manifest asks for, and nothing else.
func TestGrantsCoverPermissions(t *testing.T) {
	explained := make(map[string]string, len(permissionDisplay))
	for _, p := range permissionDisplay {
		explained[p.key] = Permissions[p.key]
	}
	assert.Equal(t, Permissions, explained)
	assert.Len(t, permissionDisplay, len(Permissions), "no permission is listed twice")

	got := grants()
	assert.Equal(t, grant{Name: "Pull requests", Access: "Read & write", Why: "Read pull requests, their changed files and reviews"}, got[0])
	assert.Equal(t, grant{Name: "Metadata", Access: "Read", Why: "Required by GitHub for every App"}, got[len(got)-1])
}

// The connected page names the account the App is installed on, calling a
// personal account the user's own so a bare login does not read as a typo.
func TestDonePageNamesTheAccount(t *testing.T) {
	render := func(inst Installation) string {
		var b strings.Builder
		require.NoError(t, pages.ExecuteTemplate(&b, "done", newDoneData("127.0.0.1:4321", DefaultGitHubURL, Saved{App: App{Slug: "schemabot-ada"}}, inst)))
		return b.String()
	}
	personal := render(Installation{Account: "ada", AllRepos: true})
	assert.Contains(t, personal, "<b>schemabot-ada</b> is installed on your account ada.")
	assert.Contains(t, personal, "Including ones you create later.")

	org := render(Installation{Account: "acme-corp", AccountIsOrg: true, AllRepos: true})
	assert.Contains(t, org, "<b>schemabot-ada</b> is installed on acme-corp.")
	assert.Contains(t, org, "Including ones acme-corp creates later.")
}

// The connected page says where to upload the saved logo, since GitHub
// takes an App's logo only in its settings page, and says nothing of a logo
// when none was saved.
func TestDonePageNamesTheLogoToUpload(t *testing.T) {
	render := func(saved Saved) string {
		var b strings.Builder
		require.NoError(t, pages.ExecuteTemplate(&b, "done", newDoneData("127.0.0.1:4321", DefaultGitHubURL, saved, Installation{Account: "ada", AllRepos: true})))
		return b.String()
	}
	with := render(Saved{App: App{Slug: "schemabot-ada", Owner: "ada"}, Logo: "/Users/ada/.schemabot/credentials/github-app-schemabot-ada/logo.png"})
	assert.Contains(t, with, "Give it SchemaBot's logo")
	assert.Contains(t, with, "<code>/Users/ada/.schemabot/credentials/github-app-schemabot-ada/logo.png</code>")
	assert.Contains(t, with, `<a href="https://github.com/settings/apps/schemabot-ada">schemabot-ada's settings</a>`)

	without := render(Saved{App: App{Slug: "schemabot-ada", Owner: "ada"}})
	assert.NotContains(t, without, "Give it SchemaBot")
}

// The connected page counts every chosen repository, including those past
// the page GitHub listed.
func TestDonePageCountsEveryChosenRepo(t *testing.T) {
	repos := []string{"a/1", "a/2", "a/3", "a/4", "a/5", "a/6", "a/7"}
	d := newDoneData("127.0.0.1:4321", DefaultGitHubURL, Saved{App: App{Slug: "schemabot-ada"}}, Installation{Account: "acme-corp", AccountIsOrg: true, Repos: repos, RepoCount: 150})
	assert.Equal(t, 150, d.Total)
	assert.Equal(t, repos[:5], d.Repos)
	assert.Equal(t, 145, d.More)
}
