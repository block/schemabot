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
		require.NoError(t, pages.ExecuteTemplate(&b, "done", newDoneData("127.0.0.1:4321", "schemabot-ada", inst)))
		return b.String()
	}
	personal := render(Installation{Account: "ada", AllRepos: true})
	assert.Contains(t, personal, "<b>schemabot-ada</b> is installed on your account ada.")
	assert.Contains(t, personal, "Including ones you create later.")

	org := render(Installation{Account: "acme-corp", AccountIsOrg: true, AllRepos: true})
	assert.Contains(t, org, "<b>schemabot-ada</b> is installed on acme-corp.")
	assert.Contains(t, org, "Including ones acme-corp creates later.")
}
