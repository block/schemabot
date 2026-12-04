//go:build integration

package postgres

import (
	"context"
	"database/sql"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/testutil"
)

// pullInvalidIndexTarget creates a database from ddl, then runs each of
// failedBuilds, each a concurrent build expected to fail and leave an invalid
// index behind. A concurrent build cannot run inside the multi-statement ddl.
func pullInvalidIndexTarget(t *testing.T, database, ddl string, failedBuilds ...string) (*Engine, *engine.Credentials, *sql.DB) {
	t.Helper()
	dsn, db := testutil.StartSharedPostgres(t, database)
	_, err := db.ExecContext(t.Context(), ddl)
	require.NoError(t, err)
	for _, build := range failedBuilds {
		_, err := db.ExecContext(t.Context(), build)
		require.Error(t, err, "the build over duplicate keys must fail and leave an invalid index: %s", build)
	}
	credentials := &engine.Credentials{DSN: dsn}
	return NewForTarget(0, 0, database, credentials), credentials, db
}

// A unique index whose concurrent build failed over duplicate keys is left out
// of its table's file, since the table does not deliver it. The pull names it
// with its fix, which starts with the duplicate rows because a rebuild fails
// while they exist, and the pulled files plan no changes against the same
// database rather than a rebuild that would fail at apply.
func TestEnginePullSchemaLeavesOutAnUnfinishedBuild(t *testing.T) {
	eng, credentials, _ := pullInvalidIndexTarget(t, "pull_invalid_index_test", `
		CREATE SCHEMA app;
		CREATE TABLE app.events (id bigint PRIMARY KEY, name text NOT NULL);
		INSERT INTO app.events VALUES (1, 'dup'), (2, 'dup')`,
		`CREATE UNIQUE INDEX CONCURRENTLY events_name_key ON app.events (name)`)

	response, err := eng.PullSchema(t.Context(), &ternv1.PullSchemaRequest{Namespace: "app"})
	require.NoError(t, err)
	pulled := response.Namespaces["app"]
	assert.NotContains(t, pulled.GetTables()["events"], "events_name_key", "the file leaves out the index the table does not deliver")
	require.Len(t, pulled.GetLeftOutIndexes(), 1)
	leftOut := pulled.GetLeftOutIndexes()[0]
	assert.Equal(t, "events", leftOut.GetTable())
	assert.Equal(t, "events_name_key", leftOut.GetIndex())
	assert.Equal(t, "invalid, a unique index whose concurrent build did not finish. To keep it, resolve the rows with duplicate keys, then declare it in the table's schema file and the apply builds it again. Otherwise drop it with DROP INDEX CONCURRENTLY app.events_name_key.", leftOut.GetReason())

	result, err := New().Plan(t.Context(), &engine.PlanRequest{
		Database:    "pull_invalid_index_test",
		SchemaFiles: pulledSchemaFiles(response),
		Credentials: credentials,
	})
	require.NoError(t, err)
	assert.Empty(t, result.Changes, "the pulled files must describe the live schema exactly")
}

// A partitioned parent whose unique index is not attached on every partition
// is refused, and the refusal tells the operator what to do on each partition
// missing it. One partition holds an invalid leftover, so it is told to
// resolve the duplicate keys, rebuild that index and attach it if its
// definition matches the parent's, and to create a matching one otherwise. The
// other partition has no index, so it is told to create one and attach it. A
// skipping pull reports the parent as not managed and lists no left-out index
// for its partition, since the refusal already carries the fix.
func TestEnginePullSchemaExplainsAnUnattachedPartitionedIndex(t *testing.T) {
	eng, _, _ := pullInvalidIndexTarget(t, "pull_unattached_index_test", `
		CREATE SCHEMA series;
		CREATE TABLE series.metrics (host text NOT NULL, at date NOT NULL) PARTITION BY RANGE (at);
		CREATE TABLE series.metrics_2026 PARTITION OF series.metrics FOR VALUES FROM ('2026-01-01') TO ('2027-01-01');
		CREATE TABLE series.metrics_2027 PARTITION OF series.metrics FOR VALUES FROM ('2027-01-01') TO ('2028-01-01');
		CREATE TABLE series.metrics_2028 PARTITION OF series.metrics FOR VALUES FROM ('2028-01-01') TO ('2029-01-01');
		INSERT INTO series.metrics VALUES ('a', '2027-03-01'), ('a', '2027-03-01');
		CREATE UNIQUE INDEX metrics_host_at_key ON ONLY series.metrics (host, at);
		CREATE UNIQUE INDEX metrics_2026_host_at_key ON series.metrics_2026 (host, at);
		ALTER INDEX series.metrics_host_at_key ATTACH PARTITION series.metrics_2026_host_at_key`,
		`CREATE UNIQUE INDEX CONCURRENTLY metrics_2027_host_at_key ON series.metrics_2027 (host, at)`)

	const reason = "index metrics_host_at_key is not attached on every partition, so a schema file cannot declare it." +
		" On metrics_2027, if its invalid index series.metrics_2027_host_at_key has the same definition, resolve the rows with duplicate keys first, since a rebuild fails while they exist," +
		" then run REINDEX INDEX CONCURRENTLY series.metrics_2027_host_at_key and ALTER INDEX series.metrics_host_at_key ATTACH PARTITION series.metrics_2027_host_at_key." +
		" Otherwise create a matching index with CREATE INDEX CONCURRENTLY and attach that one." +
		" On metrics_2028, create the index with CREATE INDEX CONCURRENTLY, then run ALTER INDEX series.metrics_host_at_key ATTACH PARTITION with its name."

	response, err := eng.PullSchema(t.Context(), &ternv1.PullSchemaRequest{Namespace: "series", SkipUnrepresentableTables: true})
	require.NoError(t, err)
	pulled := response.Namespaces["series"]
	require.Len(t, pulled.GetSkippedTables(), 1)
	assert.Equal(t, "metrics", pulled.GetSkippedTables()[0].GetTable())
	assert.Equal(t, reason, pulled.GetSkippedTables()[0].GetReason())
	assert.Empty(t, pulled.GetLeftOutIndexes(), "the parent is not managed, so its partition's leftover is in the parent's refusal and not listed on its own")

	_, err = eng.PullSchema(t.Context(), &ternv1.PullSchemaRequest{Namespace: "series"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), reason, "a pull that refuses the whole baseline gives the same fix")
}

// A skipping pull lists an invalid index as left out only where it delivers a
// table to the baseline. A plain table's and a managed partition's are listed,
// each with its own fix. A table the pull skips is reported as not managed,
// and its invalid index is not listed as left out of a schema file the table
// can never have.
func TestEnginePullSchemaListsNoLeftOutIndexForASkippedTable(t *testing.T) {
	eng, _, _ := pullInvalidIndexTarget(t, "pull_skipped_invalid_index_test", `
		CREATE SCHEMA app;
		CREATE TABLE app.events (id bigint PRIMARY KEY, name text NOT NULL);
		INSERT INTO app.events VALUES (1, 'dup'), (2, 'dup');
		CREATE TABLE app.metrics (host text NOT NULL, at date NOT NULL) PARTITION BY RANGE (at);
		CREATE TABLE app.metrics_2027 PARTITION OF app.metrics FOR VALUES FROM ('2027-01-01') TO ('2028-01-01');
		INSERT INTO app.metrics VALUES ('a', '2027-03-01'), ('a', '2027-03-01');
		CREATE TABLE app.base (id bigint PRIMARY KEY, name text NOT NULL);
		CREATE TABLE app.child () INHERITS (app.base);
		INSERT INTO app.child VALUES (1, 'dup'), (2, 'dup')`,
		`CREATE UNIQUE INDEX CONCURRENTLY events_name_key ON app.events (name)`,
		`CREATE UNIQUE INDEX CONCURRENTLY metrics_2027_host_at_key ON app.metrics_2027 (host, at)`,
		`CREATE UNIQUE INDEX CONCURRENTLY child_name_key ON app.child (name)`)

	response, err := eng.PullSchema(t.Context(), &ternv1.PullSchemaRequest{Namespace: "app", SkipUnrepresentableTables: true})
	require.NoError(t, err)
	pulled := response.Namespaces["app"]
	require.Len(t, pulled.GetSkippedTables(), 2, "table inheritance skips the parent and the child")
	assert.Equal(t, "base", pulled.GetSkippedTables()[0].GetTable())
	assert.Equal(t, "child", pulled.GetSkippedTables()[1].GetTable())
	var leftOut []string
	for _, ix := range pulled.GetLeftOutIndexes() {
		leftOut = append(leftOut, ix.GetTable()+"."+ix.GetIndex())
	}
	assert.Equal(t, []string{"events.events_name_key", "metrics_2027.metrics_2027_host_at_key"}, leftOut)
}

// A schema file that declares a unique index whose live copy is invalid,
// left by a concurrent build that failed over duplicate keys, plans the
// index's build once the duplicates are gone. The apply drops the invalid
// copy and builds the index again, so the operator never drops it by hand.
func TestEnginePlanRebuildsADeclaredInvalidIndex(t *testing.T) {
	_, credentials, db := pullInvalidIndexTarget(t, "plan_invalid_index_test", `
		CREATE SCHEMA app;
		CREATE TABLE app.events (id bigint PRIMARY KEY, name text NOT NULL);
		INSERT INTO app.events VALUES (1, 'dup'), (2, 'dup')`,
		`CREATE UNIQUE INDEX CONCURRENTLY events_name_key ON app.events (name)`)
	_, err := db.ExecContext(t.Context(), `DELETE FROM app.events WHERE id = 2`)
	require.NoError(t, err)

	result, err := New().Plan(t.Context(), &engine.PlanRequest{
		Database: "plan_invalid_index_test",
		SchemaFiles: schema.SchemaFiles{"app": &schema.Namespace{Files: map[string]string{
			"events.sql": "CREATE TABLE events (id bigint PRIMARY KEY, name text NOT NULL);\nCREATE UNIQUE INDEX events_name_key ON events (name);\n",
		}}},
		Credentials: credentials,
	})
	require.NoError(t, err)
	var ddls []string
	for _, change := range result.Changes {
		for _, table := range change.TableChanges {
			ddls = append(ddls, table.DDL)
		}
	}
	require.Len(t, ddls, 1, "the plan builds the declared index again and changes nothing else")
	assert.Contains(t, ddls[0], "CREATE UNIQUE INDEX CONCURRENTLY events_name_key")
}

// A pull while a concurrent build is still running on an index tells the
// operator to wait for the build, rather than to drop or declare an index a
// backend is still building. A role that cannot see the build hears that it
// must check for one before the drop, never that the drop is safe.
func TestEnginePullSchemaWaitsForABuildStillRunning(t *testing.T) {
	eng, credentials, db := pullInvalidIndexTarget(t, "pull_running_build_test", `
		CREATE SCHEMA app;
		CREATE TABLE app.events (id bigint PRIMARY KEY, at date NOT NULL);
		INSERT INTO app.events VALUES (1, '2026-01-01');
		CREATE ROLE limited LOGIN PASSWORD 'limited';
		GRANT USAGE ON SCHEMA app TO limited;
		GRANT SELECT ON ALL TABLES IN SCHEMA app TO limited`)

	// A repeatable-read snapshot holds the build in its wait for older
	// snapshots, after its catalog entry exists and before it is valid. The
	// transaction outlives the test's context, which database/sql would
	// otherwise roll it back on, so the cleanup ends it after the build.
	blocker, err := db.BeginTx(context.WithoutCancel(t.Context()), &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	require.NoError(t, err)
	var n int
	require.NoError(t, blocker.QueryRowContext(t.Context(), `SELECT count(*) FROM app.events`).Scan(&n))
	buildCtx, cancelBuild := context.WithCancel(t.Context())
	done := make(chan error, 1)
	t.Cleanup(func() {
		cancelBuild()
		select {
		case err := <-done:
			t.Logf("the cancelled build returned: %v", err)
		case <-time.After(postgresPollDeadline):
			t.Error("the cancelled build did not return")
		}
		require.NoError(t, blocker.Rollback())
	})
	go func() {
		_, err := db.ExecContext(buildCtx, `CREATE INDEX CONCURRENTLY events_at_idx ON app.events (at)`)
		done <- err
	}()

	var reason string
	require.Eventually(t, func() bool {
		response, err := eng.PullSchema(t.Context(), &ternv1.PullSchemaRequest{Namespace: "app"})
		require.NoError(t, err)
		leftOut := response.Namespaces["app"].GetLeftOutIndexes()
		if len(leftOut) != 1 || !strings.Contains(leftOut[0].GetReason(), "still running") {
			return false
		}
		reason = leftOut[0].GetReason()
		return true
	}, postgresPollDeadline, 100*time.Millisecond, "the pull must see the build still running on events_at_idx")
	assert.Regexp(t, `^invalid while a concurrent build is still running on it \(backend \d+\)\. Wait for the build to finish, then pull again\.$`, reason)

	limitedDSN, err := url.Parse(credentials.DSN)
	require.NoError(t, err)
	limitedDSN.User = url.UserPassword("limited", "limited")
	limited := NewForTarget(0, 0, "pull_running_build_test", &engine.Credentials{DSN: limitedDSN.String()})
	response, err := limited.PullSchema(t.Context(), &ternv1.PullSchemaRequest{Namespace: "app"})
	require.NoError(t, err)
	leftOut := response.Namespaces["app"].GetLeftOutIndexes()
	require.Len(t, leftOut, 1)
	assert.Equal(t, "invalid, a concurrent build that did not finish. To keep it, declare it in the table's schema file and the apply builds it again."+
		" Otherwise drop it with DROP INDEX CONCURRENTLY app.events_at_idx once no build is running on it."+
		" SchemaBot's role cannot see every index build here, so check pg_stat_progress_create_index as a role with pg_read_all_stats first.",
		leftOut[0].GetReason())
}
