package commands

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// init names its profile in schemabot.yaml without disturbing the rest of a
// reused config, and reports the profile it replaced.
func TestRecordInitProfile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "schemabot.yaml")
	original := "# shop database\ndatabase: shop\ntype: postgres\nignore_tables:\n  - audit_log # written by the app\n"
	require.NoError(t, os.WriteFile(path, []byte(original), 0600))

	previous, err := recordInitProfile(dir, "petstore")
	require.NoError(t, err)
	assert.Empty(t, previous)
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, "# shop database\ndatabase: shop\ntype: postgres\nprofile: petstore\nignore_tables:\n  - audit_log # written by the app\n", string(data))

	previous, err = recordInitProfile(dir, "petstore")
	require.NoError(t, err)
	assert.Empty(t, previous)

	previous, err = recordInitProfile(dir, "local")
	require.NoError(t, err)
	assert.Equal(t, "petstore", previous)
	cfg, err := LoadCLIConfig(dir)
	require.NoError(t, err)
	assert.Equal(t, "local", cfg.Profile)
	assert.Equal(t, []string{"audit_log"}, cfg.IgnoreTables)
}

func TestRecordInitProfileRefusesANonMappingConfig(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "schemabot.yaml"), []byte("- database\n"), 0600))
	_, err := recordInitProfile(dir, "petstore")
	require.ErrorContains(t, err, "is not a mapping")
}

func TestInitCompletionSaysWhichProfileItReplaced(t *testing.T) {
	output := stripAnsi(initCompletion(&initResult{SchemaDir: "schema", Profile: "petstore", PreviousProfile: "staging", Tables: 1}, "development", "petstore", "schemabot"))
	assert.Contains(t, output, "schemabot.yaml named profile staging. It now names petstore, the profile setup saved. Pass --profile staging to reach the old one.")
	assert.Contains(t, output, "schemabot plan -s schema -e development\n")
	assert.NotContains(t, stripAnsi(initCompletion(&initResult{SchemaDir: "schema", Profile: "petstore", Tables: 1}, "development", "petstore", "schemabot")), "named profile")
}
