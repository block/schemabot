//go:build integration

package postgres

import (
	"context"
	"fmt"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/testutil"
)

// A pull sent a connection limit holds no more than that many sessions to the
// target. It runs as a role the server allows only that many connections, so
// a pull that opened one more, for its validation ping or its table
// introspections, would be refused by the server and fail.
func TestEnginePullSchemaHoldsItsConnectionLimit(t *testing.T) {
	const (
		database   = "pull_connection_limit_test"
		role       = "pull_connection_limited"
		password   = "pull-connection-limited-test"
		limit      = 2
		tableCount = 24
	)
	dsn, db := testutil.StartSharedPostgres(t, database)

	var ddl strings.Builder
	ddl.WriteString("CREATE SCHEMA app;")
	for i := range tableCount {
		fmt.Fprintf(&ddl, "CREATE TABLE app.limit_%02d (id bigint PRIMARY KEY, note text);", i)
	}
	_, err := db.ExecContext(t.Context(), ddl.String())
	require.NoError(t, err)

	// Roles are shared by every database on the server, so the role is made
	// fresh here and dropped when the test ends.
	for _, stmt := range []string{
		"DROP ROLE IF EXISTS " + role,
		fmt.Sprintf("CREATE ROLE %s LOGIN PASSWORD '%s' CONNECTION LIMIT %d", role, password, limit),
		fmt.Sprintf("GRANT CONNECT ON DATABASE %s TO %s", database, role),
		"GRANT USAGE ON SCHEMA app TO " + role,
		"GRANT SELECT ON ALL TABLES IN SCHEMA app TO " + role,
	} {
		_, err = db.ExecContext(t.Context(), stmt)
		require.NoError(t, err, stmt)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 30*time.Second)
		defer cancel()
		for _, stmt := range []string{
			"REVOKE ALL ON ALL TABLES IN SCHEMA app FROM " + role,
			"REVOKE ALL ON SCHEMA app FROM " + role,
			fmt.Sprintf("REVOKE ALL ON DATABASE %s FROM %s", database, role),
			"DROP ROLE IF EXISTS " + role,
		} {
			_, cleanupErr := db.ExecContext(ctx, stmt)
			assert.NoError(t, cleanupErr, stmt)
		}
	})

	limited, err := url.Parse(dsn)
	require.NoError(t, err)
	limited.User = url.UserPassword(role, password)
	eng := NewForTarget(0, 0, database, &engine.Credentials{DSN: limited.String()})

	response, err := eng.PullSchema(t.Context(), &ternv1.PullSchemaRequest{Namespace: "app", MaxConnections: limit})
	require.NoError(t, err, "a pull inside its connection limit is never refused a session")
	tables := response.Namespaces["app"].GetTables()
	assert.Len(t, tables, tableCount)
	assert.Contains(t, tables, "limit_00")
	assert.Contains(t, tables, fmt.Sprintf("limit_%02d", tableCount-1))
}
