package githubmanifest

import (
	"os"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var (
	guidePermissionRow = regexp.MustCompile(`^\| \*\*([^*]+)\*\* \| ([^|]+) \| (.*) \|$`)
	guideEventRow      = regexp.MustCompile(`^\| \*\*([^*]+)\*\* \| [^|]+ \|$`)
)

// permissionKeys maps the setup guide's permission names to the keys a
// manifest uses for them.
var permissionKeys = map[string]string{
	"Administration":  "administration",
	"Checks":          "checks",
	"Commit statuses": "statuses",
	"Contents":        "contents",
	"Issues":          "issues",
	"Members":         "members",
	"Merge queues":    "merge_queues",
	"Metadata":        "metadata",
	"Pull requests":   "pull_requests",
}

// The App the manifest creates matches the App the setup guide tells a user to
// create by hand: every permission the guide does not mark optional, at the
// access it names, and every event it subscribes to. An App created either
// way serves pull requests the same, and the manifest never asks for a
// permission an existing install lacks (AV-17).
func TestManifestMatchesSetupGuide(t *testing.T) {
	data, err := os.ReadFile("../../docs/github-app-setup.md")
	require.NoError(t, err)

	wantPermissions := map[string]string{}
	var wantEvents []string
	section := ""
	for line := range strings.SplitSeq(string(data), "\n") {
		if strings.HasPrefix(line, "#") {
			section = line
			continue
		}
		switch section {
		case "### Permissions":
			m := guidePermissionRow.FindStringSubmatch(line)
			if m == nil || strings.HasPrefix(m[3], "Optional.") {
				continue
			}
			key, known := permissionKeys[m[1]]
			require.True(t, known, "the setup guide lists permission %q; add its manifest key to permissionKeys", m[1])
			access := "read"
			if strings.Contains(m[2], "Write") {
				access = "write"
			}
			wantPermissions[key] = access
		case "### Subscribe to Events":
			if m := guideEventRow.FindStringSubmatch(line); m != nil {
				wantEvents = append(wantEvents, strings.ReplaceAll(strings.ToLower(m[1]), " ", "_"))
			}
		}
	}
	require.NotEmpty(t, wantPermissions, "found no permissions in the setup guide")
	require.NotEmpty(t, wantEvents, "found no events in the setup guide")

	assert.Equal(t, wantPermissions, Permissions)
	assert.ElementsMatch(t, wantEvents, Events)
}
