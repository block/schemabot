package testutil

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/block/spirit/pkg/utils"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
)

// sharedPostgres is one PostgreSQL server that a test binary's tests take
// turns on. Starting a container costs seconds, so a package whose tests each
// started their own spent most of its run waiting for containers.
var sharedPostgres struct {
	// inUse is held by the test using the server, from StartSharedPostgres
	// until that test's cleanup has dropped what it created.
	inUse sync.Mutex
	// holderMu guards holder, which a caller that fails to take inUse reads
	// while the test holding it may be setting it.
	holderMu sync.Mutex
	// holder names the test holding inUse, for the error a second caller gets.
	holder string

	start     sync.Mutex
	container *postgres.PostgresContainer
	adminDSN  string
}

// StartSharedPostgres returns a DSN and an open connection for a fresh
// database named database on a PostgreSQL server shared by every test in the
// binary that calls it. It gives the same isolation as StartPostgres for
// tests that run one at a time: the database is created empty, and cleanup
// drops it and every role the test created, since roles are server-wide and
// tests reuse role names.
//
// The server holds one test at a time. A test that calls this while another
// test holds the server fails at once, so a caller must not use t.Parallel
// or call it from a subtest of a test that already did. Server-wide settings
// such as ALTER SYSTEM are not undone, so a test that needs them uses
// StartPostgres instead. The container is stopped by StopSharedPostgres,
// which a package's TestMain calls after its tests.
func StartSharedPostgres(t *testing.T, database string) (string, *sql.DB) {
	t.Helper()
	if !sharedPostgres.inUse.TryLock() {
		require.FailNowf(t, "shared PostgreSQL server in use",
			"%s holds the shared PostgreSQL server; tests that use it must not run in parallel or nest", sharedPostgresHolder())
	}
	setSharedPostgresHolder(t.Name())
	locked := true
	defer func() {
		// A setup failure ends the test before its cleanup owns the lock.
		if locked {
			sharedPostgres.inUse.Unlock()
		}
	}()

	adminDSN := sharedPostgresServer(t)
	admin, err := sql.Open("pgx", adminDSN)
	require.NoError(t, err)
	t.Cleanup(func() { utils.CloseAndLog(admin) })
	require.NoError(t, admin.PingContext(t.Context()))

	rolesBefore, err := serverRoles(t.Context(), admin)
	require.NoError(t, err)
	quoted := pgx.Identifier{database}.Sanitize()
	_, err = admin.ExecContext(t.Context(), "DROP DATABASE IF EXISTS "+quoted+" WITH (FORCE)")
	require.NoError(t, err, "drop leftover database %s", database)
	_, err = admin.ExecContext(t.Context(), "CREATE DATABASE "+quoted)
	require.NoError(t, err, "create database %s", database)

	// Registered before the test's own cleanups, so it runs after them and
	// releases the server only once everything the test made is gone.
	t.Cleanup(func() {
		defer sharedPostgres.inUse.Unlock()
		if err := resetSharedPostgres(admin, quoted, rolesBefore); err != nil {
			t.Errorf("reset shared PostgreSQL server after %s: %v", t.Name(), err)
		}
	})
	locked = false

	dsn, err := databaseDSN(adminDSN, database)
	require.NoError(t, err)
	db, err := sql.Open("pgx", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { utils.CloseAndLog(db) })
	require.NoError(t, db.PingContext(t.Context()))
	return dsn, db
}

// sharedPostgresHolder names the test holding the shared server.
func sharedPostgresHolder() string {
	sharedPostgres.holderMu.Lock()
	defer sharedPostgres.holderMu.Unlock()
	return sharedPostgres.holder
}

// setSharedPostgresHolder records the test that took the shared server.
func setSharedPostgresHolder(name string) {
	sharedPostgres.holderMu.Lock()
	defer sharedPostgres.holderMu.Unlock()
	sharedPostgres.holder = name
}

// StopSharedPostgres stops the shared server, if a test started it.
func StopSharedPostgres() error {
	sharedPostgres.start.Lock()
	defer sharedPostgres.start.Unlock()
	if sharedPostgres.container == nil {
		return nil
	}
	err := testcontainers.TerminateContainer(sharedPostgres.container)
	sharedPostgres.container = nil
	if err != nil {
		return fmt.Errorf("terminate shared postgres container: %w", err)
	}
	return nil
}

// sharedPostgresServer starts the shared server on first use and returns the
// DSN of its maintenance database.
func sharedPostgresServer(t *testing.T) string {
	t.Helper()
	sharedPostgres.start.Lock()
	defer sharedPostgres.start.Unlock()
	if sharedPostgres.container != nil {
		return sharedPostgres.adminDSN
	}
	// The server outlives this test, so it does not start under its context.
	ctx := context.WithoutCancel(t.Context())
	container, err := postgres.Run(ctx,
		"postgres:16",
		postgres.WithDatabase("postgres"),
		postgres.WithUsername("schemabot"),
		postgres.WithPassword("test"),
		postgres.BasicWaitStrategies(),
	)
	require.NoError(t, err, "failed to start shared postgres")
	dsn, err := ContainerConnectionString(ctx, container, "sslmode=disable")
	if err != nil {
		if termErr := testcontainers.TerminateContainer(container); termErr != nil {
			t.Logf("failed to terminate shared postgres container: %v", termErr)
		}
		require.NoError(t, err, "failed to get connection string")
	}
	sharedPostgres.container = container
	sharedPostgres.adminDSN = dsn
	return dsn
}

// sharedPostgresResetTimeout bounds the cleanup that resets the shared server
// after a test.
const sharedPostgresResetTimeout = 30 * time.Second

// resetSharedPostgres drops the test's database, which ends its sessions and
// takes every object and database privilege in it along, then drops the
// roles the test created.
func resetSharedPostgres(admin *sql.DB, quotedDatabase string, rolesBefore []string) error {
	// The test's context is already cancelled when cleanup runs. The bound
	// keeps an unresponsive server from holding the shared server, and with
	// it the rest of the package, until the test binary's timeout.
	ctx, cancel := context.WithTimeout(context.Background(), sharedPostgresResetTimeout)
	defer cancel()
	if _, err := admin.ExecContext(ctx, "DROP DATABASE IF EXISTS "+quotedDatabase+" WITH (FORCE)"); err != nil {
		return fmt.Errorf("drop database %s: %w", quotedDatabase, err)
	}
	rolesAfter, err := serverRoles(ctx, admin)
	if err != nil {
		return err
	}
	for _, role := range rolesAfter {
		if slices.Contains(rolesBefore, role) {
			continue
		}
		quotedRole := pgx.Identifier{role}.Sanitize()
		// Objects the role owns in the maintenance database go first; the
		// test's own database is already gone.
		if _, err := admin.ExecContext(ctx, "DROP OWNED BY "+quotedRole); err != nil {
			return fmt.Errorf("drop objects owned by role %s: %w", role, err)
		}
		if _, err := admin.ExecContext(ctx, "DROP ROLE "+quotedRole); err != nil {
			return fmt.Errorf("drop role %s: %w", role, err)
		}
	}
	return nil
}

// serverRoles lists the server's roles other than its built-in pg_ roles.
func serverRoles(ctx context.Context, admin *sql.DB) ([]string, error) {
	rows, err := admin.QueryContext(ctx, "SELECT rolname FROM pg_catalog.pg_roles WHERE rolname NOT LIKE 'pg\\_%' ORDER BY rolname")
	if err != nil {
		return nil, fmt.Errorf("list roles: %w", err)
	}
	defer utils.CloseAndLog(rows)
	var roles []string
	for rows.Next() {
		var role string
		if err := rows.Scan(&role); err != nil {
			return nil, fmt.Errorf("scan role: %w", err)
		}
		roles = append(roles, role)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read roles: %w", err)
	}
	return roles, nil
}

// databaseDSN returns dsn pointed at database instead of its own.
func databaseDSN(dsn, database string) (string, error) {
	u, err := url.Parse(dsn)
	if err != nil {
		return "", fmt.Errorf("parse shared postgres DSN: %w", err)
	}
	u.Path = "/" + database
	return u.String(), nil
}
