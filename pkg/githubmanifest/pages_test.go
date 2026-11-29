package githubmanifest

import (
	"testing"

	"github.com/stretchr/testify/assert"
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
