package commands

import (
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/cmd/client"
	"github.com/block/schemabot/pkg/cmd/internal/termui"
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
	output := stripAnsi(initCompletion(termui.New(io.Discard, false), &initResult{SchemaDir: "schema", Profile: "petstore", PreviousProfile: "staging", Tables: 1}, "development", "petstore", "schemabot"))
	assert.Contains(t, output, "schemabot.yaml named profile staging. It now names petstore, the profile setup saved. Pass --profile staging to reach the old one.")
	assert.Contains(t, output, "schemabot plan -s schema -e development\n")
	assert.NotContains(t, stripAnsi(initCompletion(termui.New(io.Discard, false), &initResult{SchemaDir: "schema", Profile: "petstore", Tables: 1}, "development", "petstore", "schemabot")), "named profile")
}

// Only a sample project's schemabot.yaml names a profile: a sample belongs to
// the machine that runs it. A real project's file is shared with a team, so
// init leaves it without the key and the next plan's profile is the default.
func TestInitNamesAProfileOnlyForASample(t *testing.T) {
	const original = "database: shop\ntype: postgres\n"
	for _, tc := range []struct {
		name        string
		sample      bool
		wantProfile string
	}{
		{name: "a sample names its profile", sample: true, wantProfile: "schemabot-sample-example"},
		{name: "a real project names none", sample: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "schemabot.yaml")
			require.NoError(t, os.WriteFile(path, []byte(original), 0600))
			cmd := &InitCmd{Sample: tc.sample}

			_, err := cmd.recordProfile(dir, "schemabot-sample-example")
			require.NoError(t, err)
			cfg, err := LoadCLIConfig(dir)
			require.NoError(t, err)
			assert.Equal(t, tc.wantProfile, cfg.Profile)
			if !tc.sample {
				data, err := os.ReadFile(path)
				require.NoError(t, err)
				assert.Equal(t, original, string(data), "a real project's schemabot.yaml is left as written")
			}
		})
	}
}

// The plan init prints selects the profile plan will: SCHEMABOT_PROFILE, then
// the profile schemabot.yaml names, then the default profile. A real project
// can reuse a schemabot.yaml that already names a profile, and the plan then
// reaches that profile, not the default.
func TestInitNextPlanProfile(t *testing.T) {
	useCLIProfiles(t, "default_profile: petstore\nprofiles:\n  petstore:\n    endpoint: http://localhost:13370\n")
	plain := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(plain, "schemabot.yaml"), []byte("database: shop\ntype: postgres\n"), 0600))
	named := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(named, "schemabot.yaml"), []byte("database: shop\ntype: postgres\nprofile: staging\n"), 0600))

	selected, err := (&InitCmd{Sample: true}).nextPlanProfile(plain, "schemabot-sample-example")
	require.NoError(t, err)
	assert.Equal(t, "schemabot-sample-example", selected, "a sample's schemabot.yaml names its profile")

	selected, err = (&InitCmd{}).nextPlanProfile(plain, "petstore")
	require.NoError(t, err)
	assert.Equal(t, "petstore", selected, "a real project's plan resolves to the default profile")

	selected, err = (&InitCmd{}).nextPlanProfile(named, "petstore")
	require.NoError(t, err)
	assert.Equal(t, "staging", selected, "a reused schemabot.yaml that names a profile selects it over the default")

	t.Setenv("SCHEMABOT_PROFILE", "elsewhere")
	selected, err = (&InitCmd{Sample: true}).nextPlanProfile(plain, "schemabot-sample-example")
	require.NoError(t, err)
	assert.Equal(t, "elsewhere", selected, "SCHEMABOT_PROFILE still selects another profile")
	selected, err = (&InitCmd{}).nextPlanProfile(named, "petstore")
	require.NoError(t, err)
	assert.Equal(t, "elsewhere", selected, "SCHEMABOT_PROFILE outranks the profile schemabot.yaml names")
}

// Recording the profile replaces schemabot.yaml only once the new contents are
// fully written, and keeps the file's permissions. A write that cannot finish
// leaves the existing file as it was.
func TestRecordInitProfileReplacesTheFileWhole(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "schemabot.yaml")
	const original = "database: shop\ntype: postgres\n"
	require.NoError(t, os.WriteFile(path, []byte(original), 0640))

	_, err := recordInitProfile(dir, "petstore")
	require.NoError(t, err)
	info, err := os.Stat(path)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0640), info.Mode().Perm())
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, entries, 1, "no temporary file is left beside schemabot.yaml")

	require.NoError(t, os.WriteFile(path, []byte(original), 0640))
	require.NoError(t, os.Chmod(dir, 0500))
	t.Cleanup(func() { _ = os.Chmod(dir, 0700) })
	_, err = recordInitProfile(dir, "petstore")
	require.ErrorContains(t, err, "create temporary file")
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, original, string(data), "a write that cannot finish leaves schemabot.yaml as it was")
}

// useCLIProfiles gives the test a home whose CLI configuration is config.
// A reused sample whose schemabot.yaml cannot be rewritten still has its
// profile saved, so the --profile the error tells the operator to pass works.
func TestInitSaveProfileRegistersBeforeAFailedWrite(t *testing.T) {
	useCLIProfiles(t, "profiles: {}\n")
	root := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(root, "schemabot.yaml"), []byte("database: shop\ntype: postgres\n"), 0600))
	require.NoError(t, os.Chmod(root, 0500))
	t.Cleanup(func() { _ = os.Chmod(root, 0700) })

	cmd := &InitCmd{Sample: true, ReuseSchema: true, Runtime: "local"}
	_, err := cmd.saveProfile(root, "schemabot-sample-example")
	require.ErrorContains(t, err, "pass --profile schemabot-sample-example to plan and apply")
	cfg, err := client.LoadConfig()
	require.NoError(t, err)
	assert.Contains(t, cfg.Profiles, "schemabot-sample-example", "the profile the error names is saved")
}

func useCLIProfiles(t *testing.T, config string) {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("SCHEMABOT_PROFILE", "")
	require.NoError(t, os.MkdirAll(filepath.Join(home, ".schemabot"), 0700))
	require.NoError(t, os.WriteFile(filepath.Join(home, ".schemabot", "config.yaml"), []byte(config), 0600))
}
