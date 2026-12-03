package commands

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// unsetConfigEnv unsets both config variables for the test, so a config the
// shell exports cannot change which source the command reads.
func unsetConfigEnv(t *testing.T) {
	t.Helper()
	for _, name := range []string{"SCHEMABOT_CONFIG", "SCHEMABOT_CONFIG_FILE"} {
		// t.Setenv records the current value and restores it when the test ends.
		t.Setenv(name, "")
		require.NoError(t, os.Unsetenv(name))
	}
}

// writeStorageTestConfig writes a minimal valid server config with the given
// storage section and returns its path.
func writeStorageTestConfig(t *testing.T, storageSection string) string {
	t.Helper()
	content := storageSection + `
databases:
  testapp:
    type: mysql
    environments:
      production:
        target: testapp-production
        deployment: default
tern_deployments:
  default:
    production: "tern-prod:9090"
`
	path := filepath.Join(t.TempDir(), "config.yaml")
	require.NoError(t, os.WriteFile(path, []byte(content), 0o644))
	return path
}

func TestResolveStorageDSN_DirectDSNBypassesConfig(t *testing.T) {
	flagDSN := "postgres://schemabot:test@localhost:5432/schemabot"
	dsn, source, err := resolveStorageDSN(flagDSN, "", "the identity sequence resync")
	require.NoError(t, err)
	assert.Equal(t, flagDSN, dsn)
	assert.Equal(t, "--dsn flag", source)
}

func TestResolveStorageDSN_DSNAndConfigAreMutuallyExclusive(t *testing.T) {
	_, _, err := resolveStorageDSN("postgres://localhost/schemabot", "/etc/schemabot/config.yaml", "the identity sequence resync")
	require.ErrorContains(t, err, "mutually exclusive")
}

func TestResolveStorageDSN_NoSourceConfigured(t *testing.T) {
	unsetConfigEnv(t)
	_, _, err := resolveStorageDSN("", "", "the identity sequence resync")
	require.ErrorContains(t, err, "no storage DSN source")
}

func TestResolveStorageDSN_ConfigResolvesPostgresStorageDSN(t *testing.T) {
	path := writeStorageTestConfig(t, `
storage:
  dialect: postgres
  dsn: postgres://schemabot:hunter2-distinctive@storage-host:5432/schemabot
`)
	dsn, source, err := resolveStorageDSN("", path, "the identity sequence resync")
	require.NoError(t, err)
	assert.Equal(t, "postgres://schemabot:hunter2-distinctive@storage-host:5432/schemabot", dsn)
	assert.Contains(t, source, path)
	assert.NotContains(t, source, "hunter2-distinctive", "the loggable source must not leak DSN credentials")
}

func TestResolveStorageDSN_ConfigFromEnvFallback(t *testing.T) {
	path := writeStorageTestConfig(t, `
storage:
  dialect: postgres
  dsn: postgres://schemabot:test@storage-host:5432/schemabot
`)
	unsetConfigEnv(t)
	t.Setenv("SCHEMABOT_CONFIG_FILE", path)
	dsn, source, err := resolveStorageDSN("", "", "the identity sequence resync")
	require.NoError(t, err)
	assert.Equal(t, "postgres://schemabot:test@storage-host:5432/schemabot", dsn)
	assert.Contains(t, source, "$SCHEMABOT_CONFIG_FILE")
}

// The storage maintenance commands read the same config the server does, so a
// host that hands the server its config in SCHEMABOT_CONFIG can run them with
// no file. The source they report never echoes the inline YAML.
func TestResolveStorageDSN_ConfigFromInlineEnv(t *testing.T) {
	unsetConfigEnv(t)
	config, err := os.ReadFile(writeStorageTestConfig(t, `
storage:
  dialect: postgres
  dsn: postgres://schemabot:hunter2-distinctive@storage-host:5432/schemabot
`))
	require.NoError(t, err)
	t.Setenv("SCHEMABOT_CONFIG", string(config))
	dsn, source, err := resolveStorageDSN("", "", "the identity sequence resync")
	require.NoError(t, err)
	assert.Equal(t, "postgres://schemabot:hunter2-distinctive@storage-host:5432/schemabot", dsn)
	assert.Contains(t, source, "$SCHEMABOT_CONFIG")
	assert.NotContains(t, source, "hunter2-distinctive")
}

func TestResolveStorageDSN_RejectsNonPostgresStorageDialect(t *testing.T) {
	path := writeStorageTestConfig(t, `
storage:
  dsn: user:pass@tcp(storage-host:3306)/schemabot
`)
	_, _, err := resolveStorageDSN("", path, "the identity sequence resync")
	require.ErrorContains(t, err, `only applies to "postgres" storage`)
}

// A command that only applies to one storage family refuses on the family,
// before the DSN is fetched. Fetching is not free of consequence — storage
// dsn_from reads a secret, a call to another system with its own audit trail —
// and the refusal that helps names the family rather than whatever went wrong
// resolving a connection this command was never going to open.
func TestResolveStorageDSN_RefusesTheDialectBeforeFetchingTheDSN(t *testing.T) {
	path := writeStorageTestConfig(t, `
storage:
  dialect: mysql
  dsn_from:
    config_ref: file:/nonexistent/storage-connection.yaml
    username: schemabot
    password_ref: file:/nonexistent/storage-password
`)
	_, _, err := resolveStorageDSN("", path, "the identity sequence resync")
	require.ErrorContains(t, err, `the identity sequence resync only applies to "postgres" storage`)
	assert.NotContains(t, err.Error(), "nonexistent",
		"the secret is never read, so nothing about resolving it can be the reported cause")
}

func TestResolveStorageDSN_EmptyConfigDSN(t *testing.T) {
	t.Setenv("STORAGE_DSN", "")
	t.Setenv("MYSQL_DSN", "")
	path := writeStorageTestConfig(t, `
storage:
  dialect: postgres
`)
	_, _, err := resolveStorageDSN("", path, "the identity sequence resync")
	require.ErrorContains(t, err, "storage DSN not configured")
}

func TestResolveStorageDSN_WhitespaceDirectDSN(t *testing.T) {
	_, _, err := resolveStorageDSN("   ", "", "the identity sequence resync")
	require.ErrorContains(t, err, "storage DSN not configured")
}

func TestResolveStorageDSN_RejectsNonPostgresDirectDSN(t *testing.T) {
	_, _, err := resolveStorageDSN("user:pass@tcp(storage-host:3306)/schemabot", "", "the identity key canonicalization")
	require.ErrorContains(t, err, "not a PostgreSQL DSN")
	require.ErrorContains(t, err, `the identity key canonicalization only applies to "postgres" storage`)
	assert.NotContains(t, err.Error(), "pass", "the error must not echo DSN credentials")
}

func TestResolveStorageDSN_RejectsNonPostgresStorageDialectForCanonicalization(t *testing.T) {
	path := writeStorageTestConfig(t, `
storage:
  dsn: user:pass@tcp(storage-host:3306)/schemabot
`)
	_, _, err := resolveStorageDSN("", path, "the identity key canonicalization")
	require.ErrorContains(t, err, `the identity key canonicalization only applies to "postgres" storage`)
}

func TestResolveStorageDSN_ReportsEnvironmentSource(t *testing.T) {
	path := writeStorageTestConfig(t, `
storage:
  dialect: postgres
`)
	t.Setenv("STORAGE_DSN", "postgres://schemabot@storage-host:5432/schemabot")
	t.Setenv("MYSQL_DSN", "postgres://legacy@storage-host:5432/schemabot")
	_, source, err := resolveStorageDSN("", path, "the identity sequence resync")
	require.NoError(t, err)
	assert.Equal(t, "STORAGE_DSN environment variable", source)
}

func TestResyncIdentitySequencesCmd_PingFailure(t *testing.T) {
	cmd := &ResyncIdentitySequencesCmd{DSN: "postgres://user@127.0.0.1:1/db?sslmode=disable"}
	err := cmd.Run(t.Context(), &Globals{Version: "test"})
	require.ErrorContains(t, err, "ping storage database:")
}
