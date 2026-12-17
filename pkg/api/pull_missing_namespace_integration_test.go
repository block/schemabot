//go:build integration

package api

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"testing"

	mysqldriver "github.com/block/mysql"
	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
	"github.com/block/schemabot/pkg/testutil"
)

// newLivePullService serves one database whose data plane is an in-process
// local client reading the live target at dsn, so a pull runs the same engine
// and routing code as a deployment whose data plane shares the server.
func newLivePullService(t *testing.T, database, databaseType, dsn string) *Service {
	t.Helper()
	logger := slog.New(slog.DiscardHandler)
	client, err := tern.NewLocalClient(tern.LocalConfig{
		Database:  database,
		Type:      databaseType,
		TargetDSN: dsn,
	}, &mockStorage{}, logger)
	require.NoError(t, err)
	t.Cleanup(func() { utils.CloseAndLog(client) })
	cfg := &ServerConfig{
		Databases: map[string]DatabaseConfig{
			database: {
				Type:         databaseType,
				Environments: map[string]EnvironmentConfig{"development": {Target: database + "-development", Deployment: "primary"}},
			},
		},
		TernDeployments: TernConfig{"primary": {"development": "tern.example.com:80"}},
	}
	return New(&mockStorage{}, cfg, map[string]tern.Client{"primary/development": client}, logger)
}

// An operator pulls a PostgreSQL namespace that is not in the database, such
// as a typo. The answer is 404 not_found naming the namespaces the database
// does have, in name order, so the caller picks one instead of retrying a
// refusal that every retry repeats. A pull of the real namespace still works.
func TestPullSchemaAnswersAMissingPostgresNamespaceAsNotFound(t *testing.T) {
	dsn, db := testutil.StartSharedPostgres(t, "schemabot_test_pg")
	_, err := db.ExecContext(t.Context(), `CREATE SCHEMA billing; CREATE SCHEMA app`)
	require.NoError(t, err)
	svc := newLivePullService(t, "schemabot_test_pg", storage.DatabaseTypePostgres, dsn)

	rec := postJSON(t, svc.handlePullSchema, "/api/pull",
		apitypes.PullSchemaRequest{Database: "schemabot_test_pg", Environment: "development", Namespaces: []string{"nope"}})

	require.Equal(t, http.StatusNotFound, rec.Code, rec.Body.String())
	resp := decodeErrorResponse(t, rec)
	assert.Equal(t, apitypes.ErrCodeNotFound, resp.ErrorCode)
	assert.Equal(t, "Namespace `nope` doesn't exist in `schemabot_test_pg`. Namespaces: `app`, `billing`, `public`.", resp.Error)

	rec = postJSON(t, svc.handlePullSchema, "/api/pull",
		apitypes.PullSchemaRequest{Database: "schemabot_test_pg", Environment: "development", Namespaces: []string{"billing"}})
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
}

// A MySQL target that holds several databases answers a pull of a database it
// does not have the same way: 404 not_found naming the databases it does have,
// in name order and capped. The shared server keeps every earlier test's
// database, so the expected answer is computed from the server's own inventory
// rather than assuming this test's database is among the first ones named.
func TestPullSchemaAnswersAMissingMySQLNamespaceAsNotFound(t *testing.T) {
	newStorageDatabase(t)
	rootCfg, err := mysqldriver.ParseDSN(sharedMySQLDSN(t))
	require.NoError(t, err)
	rootCfg.DBName = ""
	inventory := sharedMySQLPullNamespaces(t, rootCfg.FormatDSN())
	require.NotEmpty(t, inventory)
	svc := newLivePullService(t, "orders", storage.DatabaseTypeMySQL, rootCfg.FormatDSN())

	rec := postJSON(t, svc.handlePullSchema, "/api/pull",
		apitypes.PullSchemaRequest{Database: "orders", Environment: "development", Namespaces: []string{"nope"}})

	require.Equal(t, http.StatusNotFound, rec.Code, rec.Body.String())
	resp := decodeErrorResponse(t, rec)
	assert.Equal(t, apitypes.ErrCodeNotFound, resp.ErrorCode)
	assert.Equal(t, expectedMissingNamespaceMessage("orders", inventory), resp.Error)
	assert.NotContains(t, resp.Error, "information_schema", "reserved databases are not offered")
}

// sharedMySQLPullNamespaces lists the databases on the server at dsn that a
// pull offers as namespaces: every one except the reserved system databases.
func sharedMySQLPullNamespaces(t *testing.T, dsn string) []string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), storageSetupTimeout)
	defer cancel()
	db, err := sql.Open("block-mysql", dsn)
	require.NoError(t, err)
	defer utils.CloseAndLog(db)
	rows, err := db.QueryContext(ctx, "SELECT schema_name FROM information_schema.schemata")
	require.NoError(t, err)
	defer utils.CloseAndLog(rows)
	dialect := schema.DialectForDatabaseType(storage.DatabaseTypeMySQL)
	var names []string
	for rows.Next() {
		var name string
		require.NoError(t, rows.Scan(&name))
		if !schema.IsReservedPullNamespaceForDialect(dialect, name) {
			names = append(names, name)
		}
	}
	require.NoError(t, rows.Err())
	return names
}

// expectedMissingNamespaceMessage is the 404 message for a pull of a missing
// namespace on a target whose namespaces are names: the first
// engine.MissingNamespaceListed in name order, then a count of the rest.
func expectedMissingNamespaceMessage(database string, names []string) string {
	sorted := slices.Sorted(slices.Values(names))
	more := ""
	if len(sorted) > engine.MissingNamespaceListed {
		more = fmt.Sprintf(", and %d more", len(sorted)-engine.MissingNamespaceListed)
		sorted = sorted[:engine.MissingNamespaceListed]
	}
	quoted := make([]string, len(sorted))
	for i, name := range sorted {
		quoted[i] = "`" + name + "`"
	}
	return fmt.Sprintf("Namespace `nope` doesn't exist in `%s`. Namespaces: %s%s.", database, strings.Join(quoted, ", "), more)
}

// A MySQL target whose connection is bound to one database serves only that
// database, so a pull of any other name is answered 404 not_found naming it.
func TestPullSchemaAnswersAMissingMySQLNamespaceOnABoundTargetAsNotFound(t *testing.T) {
	bound := newStorageDatabase(t)
	svc := newLivePullService(t, "orders", storage.DatabaseTypeMySQL, bound.DSN)

	rec := postJSON(t, svc.handlePullSchema, "/api/pull",
		apitypes.PullSchemaRequest{Database: "orders", Environment: "development", Namespaces: []string{"nope"}})

	require.Equal(t, http.StatusNotFound, rec.Code, rec.Body.String())
	resp := decodeErrorResponse(t, rec)
	assert.Equal(t, apitypes.ErrCodeNotFound, resp.ErrorCode)
	assert.Equal(t, fmt.Sprintf("Namespace `nope` doesn't exist in `orders`. Namespaces: `%s`.", bound.Name), resp.Error)
}

// A partitioned table whose primary key is (id bigint, created_at
// timestamptz), partitioned by created_at, has no lint warning: PostgreSQL
// requires the partition key in the primary key, so its type is not a choice.
// A key column outside the partition key is still held to the rule.
func TestPullSchemaLintExemptsAPartitionKeyColumnFromThePrimaryKeyTypeRule(t *testing.T) {
	dsn, db := testutil.StartSharedPostgres(t, "schemabot_test_pg_lint")
	execAll(t, db, `
		CREATE TABLE events (
			id bigint NOT NULL,
			created_at timestamptz NOT NULL,
			PRIMARY KEY (id, created_at)
		) PARTITION BY RANGE (created_at);
		CREATE TABLE events_2026 PARTITION OF events FOR VALUES FROM ('2026-01-01') TO ('2027-01-01');
		CREATE TABLE audits (
			id bigint NOT NULL,
			created_at timestamptz NOT NULL,
			noted_at timestamptz NOT NULL,
			PRIMARY KEY (id, created_at, noted_at)
		) PARTITION BY RANGE (created_at);
		CREATE TABLE audits_2026 PARTITION OF audits FOR VALUES FROM ('2026-01-01') TO ('2027-01-01')`)
	svc := newLivePullService(t, "schemabot_test_pg_lint", storage.DatabaseTypePostgres, dsn)

	rec := postJSON(t, svc.handlePullSchema, "/api/pull",
		apitypes.PullSchemaRequest{Database: "schemabot_test_pg_lint", Environment: "development", Namespaces: []string{"public"}, Lint: true})

	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var resp apitypes.PullSchemaResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
	violations := resp.Namespaces["public"].Lint
	require.Len(t, violations, 1, "only the key column outside the partition key is flagged: %+v", violations)
	assert.Equal(t, "audits", violations[0].Table)
	assert.Equal(t, `Primary key column "noted_at" in table "audits" uses "timestamp with time zone"`, violations[0].Message)
}

func execAll(t *testing.T, db *sql.DB, statements string) {
	t.Helper()
	_, err := db.ExecContext(t.Context(), statements)
	require.NoError(t, err)
}
