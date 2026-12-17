package api

import (
	"testing"

	"github.com/block/schemabot/pkg/schema"

	"github.com/stretchr/testify/require"
)

func TestStorageIsolationAcrossDatabaseFamilies(t *testing.T) {
	for _, tc := range []struct {
		name, dialect, storageDSN, engine, targetDSN string
		shared                                       bool
	}{
		{"case-folded names", "mysql", "root@tcp(localhost:3306)/STATE", "mysql", "root@tcp(alias:3306)/state", true},
		{"postgres URL", "postgres", "postgres://user@localhost/state", "postgres", "postgres://user@localhost/app", false},
		{"postgres keyword", "postgres", "host=localhost user=user dbname=state", "postgres", "host=alias user=user dbname=state", true},
		{"postgres aliases", "postgres", "postgres://user@localhost/state", "postgres", "postgres://user@alias/state", true},
		{"independent families", "postgres", "postgres://user@localhost/app", "mysql", "root@tcp(localhost:3306)/app", false},
		{"MySQL family", "mysql", "root@tcp(localhost:3306)/state", "vitess", "root@tcp(alias:3306)/state", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := ServerConfig{Storage: StorageConfig{Dialect: tc.dialect, DSN: tc.storageDSN}, Databases: map[string]DatabaseConfig{
				"app": {Type: tc.engine, Environments: map[string]EnvironmentConfig{"development": {DSN: tc.targetDSN}}},
			}}
			err := cfg.ValidateStorageIsolation()
			if tc.shared {
				require.ErrorContains(t, err, "different name")
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestConnectionRequiresDatabaseName(t *testing.T) {
	_, err := connectionDatabaseName(schema.DialectMySQL, "root@tcp(localhost:3306)/")
	require.ErrorContains(t, err, "must name a database")
}

// A connection read from an unset environment variable is refused naming the
// variable and, for a target, the database and environment that read it,
// rather than as a connection that names no database.
func TestStorageIsolationNamesAnUnsetVariable(t *testing.T) {
	t.Setenv("ISOLATION_STATE_DSN", "postgres://user@localhost/state")
	t.Setenv("ISOLATION_APP_DSN", "")
	cfg := ServerConfig{Storage: StorageConfig{Dialect: "postgres", DSN: "env:ISOLATION_STATE_DSN"}, Databases: map[string]DatabaseConfig{
		"prisma_app": {Type: "postgres", Environments: map[string]EnvironmentConfig{"development": {DSN: "env:ISOLATION_APP_DSN"}}},
	}}
	require.EqualError(t, cfg.ValidateStorageIsolation(), `database "prisma_app" environment "development": environment variable ISOLATION_APP_DSN is not set`)

	t.Setenv("ISOLATION_STATE_DSN", "")
	require.EqualError(t, cfg.ValidateStorageIsolation(), "storage: environment variable ISOLATION_STATE_DSN is not set")
}
