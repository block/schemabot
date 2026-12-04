package api

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const inlineTestConfig = `
storage:
  dsn: "env:SCHEMABOT_TEST_STORAGE_DSN"
databases:
  shop:
    type: mysql
    environments:
      staging:
        dsn: "secretsmanager:schemabot/shop#dsn"
`

// unsetEnv removes name for the test and restores its earlier value after, so
// a variable exported in the developer's shell cannot change the outcome.
func unsetEnv(t *testing.T, name string) {
	t.Helper()
	// t.Setenv records the current value and restores it when the test ends.
	t.Setenv(name, "")
	require.NoError(t, os.Unsetenv(name))
}

// A platform that can set environment variables but cannot mount a file hands
// the server its whole config in SCHEMABOT_CONFIG, and the server reads it
// exactly as it would read the same YAML from a file.
func TestLoadServerConfigFromEnvironment(t *testing.T) {
	unsetEnv(t, ConfigFileEnvVar)
	t.Setenv(ConfigEnvVar, inlineTestConfig)

	cfg, err := LoadServerConfig()
	require.NoError(t, err)
	require.Contains(t, cfg.Databases, "shop")
	assert.Equal(t, "mysql", cfg.Databases["shop"].Type)
	assert.Equal(t, "secretsmanager:schemabot/shop#dsn", cfg.Databases["shop"].Environments["staging"].DSN)
	assert.Equal(t, "env:SCHEMABOT_TEST_STORAGE_DSN", cfg.Storage.DSN)
}

// The inline config goes through the same strict parse as a file: an unknown
// key is refused, and the error names the variable without echoing its value.
func TestLoadServerConfigFromEnvironmentIsStrict(t *testing.T) {
	unsetEnv(t, ConfigFileEnvVar)
	t.Setenv(ConfigEnvVar, "storage:\n  dsn: \"mysql://user:hunter2-distinctive@host/db\"\nstorge_typo: true\n")

	_, err := LoadServerConfig()
	require.Error(t, err)
	assert.Contains(t, err.Error(), ConfigEnvVar)
	assert.Contains(t, err.Error(), "storge_typo")
	assert.NotContains(t, err.Error(), "hunter2-distinctive")
}

// A literal secret in the wrong place never reaches the error: a value the
// validation quotes, and one the YAML decoder quotes by its first characters,
// are both replaced, while the error still names the setting.
func TestLoadServerConfigFromEnvironmentRedactsValues(t *testing.T) {
	const secret = "s3cr3t-distinctive-value"
	tests := []struct {
		name    string
		config  string
		wantKey string
	}{
		{
			name:    "secret in place of the databases map",
			config:  "storage:\n  dsn: \"env:SCHEMABOT_TEST_STORAGE_DSN\"\ndatabases: " + secret + "\n",
			wantKey: "line 3",
		},
		{
			name:    "secret in a number setting",
			config:  "storage:\n  dsn: \"env:SCHEMABOT_TEST_STORAGE_DSN\"\ndrivers: " + secret + "\n",
			wantKey: "line 3",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			unsetEnv(t, ConfigFileEnvVar)
			t.Setenv(ConfigEnvVar, tc.config)

			_, err := LoadServerConfig()
			require.Error(t, err)
			assert.Contains(t, err.Error(), ConfigEnvVar)
			assert.Contains(t, err.Error(), tc.wantKey)
			assert.Contains(t, err.Error(), redactedValue)
			assert.NotContains(t, err.Error(), secret)
			assert.NotContains(t, err.Error(), secret[:7])
		})
	}
}

// Names such as environments and deployments are not secrets, and an error
// that leaves them out cannot say what is wrong.
func TestLoadServerConfigFromEnvironmentKeepsNames(t *testing.T) {
	const secret = "s3cr3t-distinctive-value"
	unsetEnv(t, ConfigFileEnvVar)
	t.Setenv(ConfigEnvVar, "storage:\n  dsn: \"env:SCHEMABOT_TEST_STORAGE_DSN\"\ndatabases:\n  shop:\n    type: mysql\n    environment_order: [staging, production]\n    environments:\n      staging:\n        dsn: \""+secret+"\"\n")

	_, err := LoadServerConfig()
	require.Error(t, err)
	assert.Contains(t, err.Error(), `database "shop" environment_order lists "production"`)
	assert.NotContains(t, err.Error(), secret)
	assert.NotContains(t, err.Error(), redactedValue)
}

// Exactly one config source is in force: with both variables set, which one
// wins would be a guess, so the server refuses to start.
func TestLoadServerConfigRefusesTwoSources(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	require.NoError(t, os.WriteFile(path, []byte(inlineTestConfig), 0o600))
	t.Setenv(ConfigFileEnvVar, path)
	t.Setenv(ConfigEnvVar, inlineTestConfig)

	_, err := LoadServerConfig()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "both SCHEMABOT_CONFIG and SCHEMABOT_CONFIG_FILE are set")
}

// An empty SCHEMABOT_CONFIG, such as a secret that injected nothing, is an
// error rather than a reason to look elsewhere.
func TestLoadServerConfigRefusesEmptyInlineConfig(t *testing.T) {
	unsetEnv(t, ConfigFileEnvVar)
	t.Setenv(ConfigEnvVar, "  \n")

	_, err := LoadServerConfig()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "SCHEMABOT_CONFIG is set but empty")
}

func TestLoadServerConfigNamesBothSourcesWhenNoneIsSet(t *testing.T) {
	unsetEnv(t, ConfigFileEnvVar)
	unsetEnv(t, ConfigEnvVar)

	_, err := LoadServerConfig()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "SCHEMABOT_CONFIG_FILE")
	assert.Contains(t, err.Error(), "SCHEMABOT_CONFIG to the config YAML")
}
