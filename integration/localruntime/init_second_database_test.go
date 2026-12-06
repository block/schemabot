//go:build integration

package localruntime

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/block/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	runtimehost "github.com/block/schemabot/pkg/localruntime"
	"github.com/block/schemabot/pkg/mysqlconn"
	"github.com/block/schemabot/pkg/postgresconn"
	"github.com/block/spirit/pkg/utils"
)

// One server holds a database per application. The first `init --integrated`
// creates the schemabot state database on that server. A second application
// database on the same server, set up the same way with its own connection
// variable, joins the same runtime and state database instead of being
// refused, and both databases plan afterwards.
func TestInitSecondDatabaseJoinsIntegratedStorage(t *testing.T) {
	binary := filepath.Join(t.TempDir(), "schemabot")
	buildCtx, cancelBuild := context.WithTimeout(t.Context(), runtimeDeadline)
	defer cancelBuild()
	output, err := exec.CommandContext(buildCtx, "go", "build", "-o", binary, "../../pkg/cmd").CombinedOutput()
	require.NoError(t, err, string(output))
	for _, engine := range []string{"mysql", "postgres"} {
		t.Run(engine, func(t *testing.T) {
			_, firstDSN, db := supervisorDatabase(t, engine)
			execSQL(t, db, "CREATE TABLE widgets (id bigint NOT NULL PRIMARY KEY)")
			execSQL(t, db, "CREATE DATABASE second_app")
			secondDSN := sameServerDSN(t, engine, firstDSN, "second_app")
			second := openEngine(t, engine, secondDSN)
			execSQL(t, second, "CREATE TABLE gadgets (id bigint NOT NULL PRIMARY KEY)")
			namespaces := map[string]string{"app": "app", "second_app": "second_app"}
			if engine == "postgres" {
				namespaces = map[string]string{"app": "public", "second_app": "public"}
			}

			home := t.TempDir()
			manager := runtimehost.Manager{Dir: filepath.Join(home, ".schemabot", "runtimes", "local"), Binary: binary, Version: "dev"}
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), runtimeDeadline)
				defer cancel()
				assert.NoError(t, manager.Stop(ctx))
			})
			run := func(args ...string) ([]byte, error) {
				ctx, cancel := context.WithTimeout(t.Context(), runtimeDeadline)
				defer cancel()
				cmd := exec.CommandContext(ctx, binary, args...)
				cmd.Env = append(os.Environ(), "HOME="+home, "SCHEMABOT_ENDPOINT=", "SCHEMABOT_TOKEN=", "SCHEMABOT_PROFILE=",
					"FIRST_DSN="+firstDSN, "SECOND_DSN="+secondDSN)
				return cmd.CombinedOutput()
			}
			variables := map[string]string{"app": "env:FIRST_DSN", "second_app": "env:SECOND_DSN"}
			roots := map[string]string{"app": filepath.Join(t.TempDir(), "app"), "second_app": filepath.Join(t.TempDir(), "second_app")}
			for _, database := range []string{"app", "second_app"} {
				variable := variables[database]
				output, err := run("init", "--non-interactive", "--json", "--database", database, "--environment", "development", "--type", engine,
					"--dsn", variable, "--integrated", "--schema-dir", roots[database], "--namespace", namespaces[database])
				require.NoError(t, err, string(output))
				var result struct {
					Verified bool `json:"verified"`
					Tables   int  `json:"tables"`
				}
				require.NoError(t, json.Unmarshal(output, &result), string(output))
				assert.True(t, result.Verified)
				assert.Equal(t, 1, result.Tables)
			}

			output, err := run("databases")
			require.NoError(t, err, string(output))
			assert.Contains(t, string(output), "app")
			assert.Contains(t, string(output), "second_app")
			for _, database := range []string{"app", "second_app"} {
				output, err := run("plan", "-e", "development", "-s", roots[database], "--json")
				require.NoError(t, err, string(output))
			}
		})
	}
}

// sameServerDSN is dsn with its database replaced by database, so it reaches
// another database on the same server through the same host and port.
func sameServerDSN(t *testing.T, engine, dsn, database string) string {
	t.Helper()
	if engine == "mysql" {
		cfg, err := mysql.ParseDSN(dsn)
		require.NoError(t, err)
		cfg.DBName = database
		return cfg.FormatDSN()
	}
	u, err := url.Parse(dsn)
	require.NoError(t, err)
	u.Path = "/" + database
	return u.String()
}

func openEngine(t *testing.T, engine, dsn string) *sql.DB {
	t.Helper()
	var db *sql.DB
	var err error
	if engine == "mysql" {
		db, err = mysqlconn.Open(dsn)
	} else {
		db, err = postgresconn.Open(dsn)
	}
	require.NoError(t, err)
	t.Cleanup(func() { utils.CloseAndLog(db) })
	require.NoError(t, db.PingContext(t.Context()))
	return db
}
