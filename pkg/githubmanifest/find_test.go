package githubmanifest

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Two Apps saved by create-app are both found, in directory order, and
// neither Save's staging directories nor unrelated files are mistaken for one.
func TestFindSavedListsEveryApp(t *testing.T) {
	root := filepath.Join(t.TempDir(), "credentials")
	first, err := Save(root, testAppConfig())
	require.NoError(t, err)
	second, err := Save(root, testAppConfig())
	require.NoError(t, err)
	require.NoError(t, os.Mkdir(filepath.Join(root, ".github-app-123"), 0o700))
	require.NoError(t, os.Mkdir(filepath.Join(root, "other"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(root, "github-app-notes.txt"), []byte("x"), 0o600))

	found, err := FindSaved(root)
	require.NoError(t, err)

	require.Len(t, found, 2)
	assert.Equal(t, first.Dir, found[0].Dir)
	assert.Equal(t, second.Dir, found[1].Dir)
	assert.Equal(t, filepath.Join(root, "github-app-schemabot-acme-2"), found[1].Dir)
	assert.Equal(t, first.App, found[0].App)
	assert.Equal(t, filepath.Join(first.Dir, PrivateKeyFile), found[0].PrivateKey)
	assert.Equal(t, filepath.Join(first.Dir, WebhookSecretFile), found[0].WebhookSecret)
}

// A machine where create-app never ran has no credentials directory at all.
func TestFindSavedWithNoCredentialsDirectory(t *testing.T) {
	found, err := FindSaved(filepath.Join(t.TempDir(), "missing"))
	require.NoError(t, err)
	assert.Empty(t, found)
}

// An App directory missing one of its files is reported, not skipped, so the
// server never quietly runs without an App the user saved.
func TestFindSavedReportsAnIncompleteApp(t *testing.T) {
	for _, file := range []string{AppFile, PrivateKeyFile, WebhookSecretFile} {
		t.Run(file, func(t *testing.T) {
			root := filepath.Join(t.TempDir(), "credentials")
			saved, err := Save(root, testAppConfig())
			require.NoError(t, err)
			require.NoError(t, os.Remove(filepath.Join(saved.Dir, file)))

			_, err = FindSaved(root)
			require.Error(t, err)
			assert.Contains(t, err.Error(), saved.Dir)
		})
	}
}

// An app.json that is not what Save wrote is reported with its directory.
func TestFindSavedReportsAnUnreadableAppFile(t *testing.T) {
	root := filepath.Join(t.TempDir(), "credentials")
	saved, err := Save(root, testAppConfig())
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(saved.Dir, AppFile), []byte(`{"slug":"schemabot-acme"}`), 0o600))

	_, err = FindSaved(root)
	require.ErrorContains(t, err, "has no app ID")
	assert.Contains(t, err.Error(), saved.Dir)
}
