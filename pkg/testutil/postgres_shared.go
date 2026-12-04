package testutil

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"os"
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
	// holderMu is held while a caller tries to take inUse and, when it does,
	// records itself as holder, so a caller that fails to take inUse always
	// reads the name of the test that holds it.
	holderMu sync.Mutex
	// holder names the test holding inUse, for the error a second caller gets.
	holder string

	start     sync.Mutex
	container *postgres.PostgresContainer
	adminDSN  string
	// baseRoles are the server's roles before any test ran. A test's
	// cleanup drops every role outside them, and so does the next test's
	// setup, so a role a failed cleanup left behind never reaches a third
	// test.
	baseRoles []string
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
	if holder, ok := takeSharedPostgres(t.Name()); !ok {
		require.FailNowf(t, "shared PostgreSQL server in use",
			"%s holds the shared PostgreSQL server; tests that use it must not run in parallel or nest", holder)
	}
	locked := true
	defer func() {
		// A setup failure ends the test before its cleanup owns the lock.
		if locked {
			sharedPostgres.inUse.Unlock()
		}
	}()

	adminDSN, baseRoles := sharedPostgresServer(t)
	admin, err := sql.Open("pgx", adminDSN)
	require.NoError(t, err)
	t.Cleanup(func() { utils.CloseAndLog(admin) })
	require.NoError(t, admin.PingContext(t.Context()))

	// A previous test whose cleanup failed has already failed for it; its
	// roles go now, so this test does not fail on a name it reuses.
	leftover, err := dropRolesOutside(t.Context(), admin, baseRoles)
	require.NoError(t, err, "drop roles a previous test left on the shared PostgreSQL server")
	if len(leftover) > 0 {
		t.Logf("dropped roles a previous test left on the shared PostgreSQL server: %v", leftover)
	}
	quoted := pgx.Identifier{database}.Sanitize()
	_, err = admin.ExecContext(t.Context(), "DROP DATABASE IF EXISTS "+quoted+" WITH (FORCE)")
	require.NoError(t, err, "drop leftover database %s", database)
	_, err = admin.ExecContext(t.Context(), "CREATE DATABASE "+quoted)
	require.NoError(t, err, "create database %s", database)

	// Registered before the test's own cleanups, so it runs after them and
	// releases the server only once everything the test made is gone.
	t.Cleanup(func() {
		defer sharedPostgres.inUse.Unlock()
		if err := resetSharedPostgres(admin, quoted, baseRoles); err != nil {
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

// takeSharedPostgres takes the shared server for the test named name. When
// another test holds it, it reports that test's name instead.
func takeSharedPostgres(name string) (string, bool) {
	sharedPostgres.holderMu.Lock()
	defer sharedPostgres.holderMu.Unlock()
	if !sharedPostgres.inUse.TryLock() {
		return sharedPostgres.holder, false
	}
	sharedPostgres.holder = name
	return name, true
}

// RunWithSharedPostgres runs a package's tests and then stops the shared
// server, for a TestMain to pass to os.Exit. A failure to stop the server
// fails the run even when every test passed.
func RunWithSharedPostgres(m *testing.M) int {
	code := m.Run()
	if err := StopSharedPostgres(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		if code == 0 {
			code = 1
		}
	}
	return code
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
// DSN of its maintenance database and the roles it started with.
func sharedPostgresServer(t *testing.T) (string, []string) {
	t.Helper()
	sharedPostgres.start.Lock()
	defer sharedPostgres.start.Unlock()
	if sharedPostgres.container != nil {
		return sharedPostgres.adminDSN, sharedPostgres.baseRoles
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
	baseRoles, err := startingRoles(ctx, dsn)
	if err != nil {
		if termErr := testcontainers.TerminateContainer(container); termErr != nil {
			t.Logf("failed to terminate shared postgres container: %v", termErr)
		}
		require.NoError(t, err, "failed to read the shared postgres server's roles")
	}
	sharedPostgres.container = container
	sharedPostgres.adminDSN = dsn
	sharedPostgres.baseRoles = baseRoles
	return dsn, baseRoles
}

// startingRoles reads the roles a freshly started server has.
func startingRoles(ctx context.Context, dsn string) ([]string, error) {
	admin, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, fmt.Errorf("open shared postgres: %w", err)
	}
	defer utils.CloseAndLog(admin)
	if err := admin.PingContext(ctx); err != nil {
		return nil, fmt.Errorf("ping shared postgres: %w", err)
	}
	return serverRoles(ctx, admin)
}

// sharedPostgresResetTimeout bounds the cleanup that resets the shared server
// after a test.
const sharedPostgresResetTimeout = 30 * time.Second

// resetSharedPostgres drops the test's database, which ends its sessions and
// takes every object and database privilege in it along, then drops every
// role outside baseRoles.
func resetSharedPostgres(admin *sql.DB, quotedDatabase string, baseRoles []string) error {
	// The test's context is already cancelled when cleanup runs. The bound
	// keeps an unresponsive server from holding the shared server, and with
	// it the rest of the package, until the test binary's timeout.
	ctx, cancel := context.WithTimeout(context.Background(), sharedPostgresResetTimeout)
	defer cancel()
	if _, err := admin.ExecContext(ctx, "DROP DATABASE IF EXISTS "+quotedDatabase+" WITH (FORCE)"); err != nil {
		return fmt.Errorf("drop database %s: %w", quotedDatabase, err)
	}
	_, err := dropRolesOutside(ctx, admin, baseRoles)
	return err
}

// dropRolesOutside drops every role on the server outside baseRoles and
// returns the ones it dropped.
func dropRolesOutside(ctx context.Context, admin *sql.DB, baseRoles []string) ([]string, error) {
	roles, err := serverRoles(ctx, admin)
	if err != nil {
		return nil, err
	}
	var dropped []string
	for _, role := range roles {
		if slices.Contains(baseRoles, role) {
			continue
		}
		quotedRole := pgx.Identifier{role}.Sanitize()
		// Objects the role owns in the maintenance database go first; the
		// test's own database is already gone.
		if _, err := admin.ExecContext(ctx, "DROP OWNED BY "+quotedRole); err != nil {
			return dropped, fmt.Errorf("drop objects owned by role %s: %w", role, err)
		}
		if _, err := admin.ExecContext(ctx, "DROP ROLE "+quotedRole); err != nil {
			return dropped, fmt.Errorf("drop role %s: %w", role, err)
		}
		dropped = append(dropped, role)
	}
	return dropped, nil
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
