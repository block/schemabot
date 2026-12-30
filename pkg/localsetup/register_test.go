package localsetup

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/inventory"
	"github.com/block/schemabot/pkg/localruntime"
	"github.com/block/schemabot/pkg/secrets"
	"go.yaml.in/yaml/v3"
)

func registration(t *testing.T, engine string) Registration {
	t.Helper()
	target, storage := "user:private@tcp(127.0.0.1:3306)/app", "user:private@tcp(127.0.0.1:3306)/state"
	if engine == "postgres" {
		target, storage = "postgres://user:private@127.0.0.1/app", "postgres://user:private@127.0.0.1/state"
	}
	t.Setenv("SETUP_TARGET", target)
	t.Setenv("SETUP_STORAGE", storage)
	return Registration{Database: "app", Environment: "development", Engine: engine,
		Connection: api.EnvironmentConfig{DSN: "env:SETUP_TARGET"},
		Storage:    api.StorageConfig{Dialect: engine, DSN: "env:SETUP_STORAGE"}}
}

func TestRegisterPreservesReferencesAndRegistrations(t *testing.T) {
	for _, engine := range []string{"mysql", "postgres"} {
		t.Run(engine, func(t *testing.T) {
			m := localruntime.Manager{Dir: filepath.Join(t.TempDir(), "shared")}
			r := registration(t, engine)
			changed, err := Register(m, r)
			require.NoError(t, err)
			require.True(t, changed)
			path := filepath.Join(m.Dir, "runtime.yaml")
			first, err := localruntime.ReadPrivate(path)
			require.NoError(t, err)
			require.NotContains(t, string(first), "user:private")
			require.Contains(t, string(first), "env:SETUP_TARGET")
			changed, err = Register(m, r)
			require.NoError(t, err)
			require.False(t, changed)
			again, err := localruntime.ReadPrivate(path)
			require.NoError(t, err)
			require.Equal(t, first, again)
			r.Database = "billing"
			changed, err = Register(m, r)
			require.NoError(t, err)
			require.True(t, changed)
			data, err := localruntime.ReadPrivate(path)
			require.NoError(t, err)
			cfg, err := api.ParseServerConfig(data)
			require.NoError(t, err)
			require.Len(t, cfg.Databases, 2)
			require.Equal(t, engine, cfg.Databases["app"].Type)
			require.Equal(t, "env:SETUP_TARGET", cfg.Databases["billing"].Environments["development"].DSN)
		})
	}
}

func TestRegisterRefusesConflictingChanges(t *testing.T) {
	m := localruntime.Manager{Dir: filepath.Join(t.TempDir(), "shared")}
	r := registration(t, "mysql")
	_, err := Register(m, r)
	require.NoError(t, err)
	before, err := localruntime.ReadPrivate(filepath.Join(m.Dir, "runtime.yaml"))
	require.NoError(t, err)
	conflict := r
	conflict.Connection.DSN = "user@tcp(127.0.0.1:3306)/other"
	_, err = Register(m, conflict)
	require.ErrorContains(t, err, "different registration")
	conflict = r
	conflict.Storage.DSN = "user@tcp(127.0.0.1:3306)/other_state"
	_, err = Register(m, conflict)
	require.ErrorContains(t, err, "cannot replace durable state")
	after, err := localruntime.ReadPrivate(filepath.Join(m.Dir, "runtime.yaml"))
	require.NoError(t, err)
	require.Equal(t, before, after)
}

func TestRegisterRejectsUnsafeStorageBeforeWriting(t *testing.T) {
	m := localruntime.Manager{Dir: filepath.Join(t.TempDir(), "shared")}
	r := registration(t, "mysql")
	r.Storage.DSN = r.Connection.DSN
	_, err := Register(m, r)
	require.Error(t, err)
	_, err = os.Stat(m.Dir)
	require.True(t, os.IsNotExist(err))
}

func TestRegisterPreservesExistingStoragePool(t *testing.T) {
	m := localruntime.Manager{Dir: filepath.Join(t.TempDir(), "shared")}
	r := registration(t, "mysql")
	r.Storage.Pool.MaxOpenConns = 17
	_, err := Register(m, r)
	require.NoError(t, err)
	r.Database = "billing"
	r.Storage.Pool = api.StoragePoolConfig{}
	changed, err := Register(m, r)
	require.NoError(t, err)
	require.True(t, changed)
	data, err := localruntime.ReadPrivate(filepath.Join(m.Dir, "runtime.yaml"))
	require.NoError(t, err)
	cfg, err := api.ParseServerConfig(data)
	require.NoError(t, err)
	require.Equal(t, 17, cfg.Storage.Pool.MaxOpenConns)
	require.Len(t, cfg.Databases, 2)
}

func TestRegisterIntoResolverOnlyConfig(t *testing.T) {
	m := localruntime.Manager{Dir: filepath.Join(t.TempDir(), "shared")}
	r := registration(t, "mysql")
	cfg := api.ServerConfig{Storage: r.Storage, TargetResolver: api.TargetResolverConfig{Targets: map[string]inventory.StaticTarget{"existing": {DatabaseType: "mysql", DSN: "env:SETUP_TARGET"}}}}
	data, err := yaml.Marshal(cfg)
	require.NoError(t, err)
	_, err = m.UpdateConfig(func([]byte) ([]byte, error) { return data, nil })
	require.NoError(t, err)
	changed, err := Register(m, r)
	require.NoError(t, err)
	require.True(t, changed)
	saved, err := localruntime.ReadPrivate(filepath.Join(m.Dir, "runtime.yaml"))
	require.NoError(t, err)
	parsed, err := api.ParseServerConfig(saved)
	require.NoError(t, err)
	require.Contains(t, parsed.Databases, "app")
	require.Contains(t, parsed.TargetResolver.Targets, "existing")
}

// integratedRegistration is an integrated registration for database: its
// state lives in the schemabot database reached through ref, its own
// application connection.
func integratedRegistration(database, engine, ref string) Registration {
	return Registration{Database: database, Environment: "development", Engine: engine,
		Connection: api.EnvironmentConfig{DSN: ref},
		Storage:    api.StorageConfig{Dialect: engine, DSN: ref, Database: "schemabot"}}
}

// A second application database on the server that already holds a runtime's
// integrated storage joins that runtime. Its own connection reference names
// the same schemabot database, so the runtime keeps the storage reference it
// was set up with and gains the new database.
func TestRegisterJoinsIntegratedStorageOnTheSameServer(t *testing.T) {
	for engine, dsns := range map[string][2]string{
		"mysql":    {"user:private@tcp(127.0.0.1:3306)/prisma_app", "user:private@tcp(127.0.0.1:3306)/drizzle_app"},
		"postgres": {"postgres://user:private@127.0.0.1:5432/prisma_app", "postgres://user:private@127.0.0.1:5432/drizzle_app"},
	} {
		t.Run(engine, func(t *testing.T) {
			t.Setenv("PRISMA_DSN", dsns[0])
			t.Setenv("DRIZZLE_DSN", dsns[1])
			m := localruntime.Manager{Dir: filepath.Join(t.TempDir(), "local")}
			_, err := Register(m, integratedRegistration("prisma_app", engine, "env:PRISMA_DSN"))
			require.NoError(t, err)

			changed, err := Register(m, integratedRegistration("drizzle_app", engine, "env:DRIZZLE_DSN"))
			require.NoError(t, err)
			require.True(t, changed)
			data, err := localruntime.ReadPrivate(filepath.Join(m.Dir, "runtime.yaml"))
			require.NoError(t, err)
			cfg, err := api.ParseServerConfig(data)
			require.NoError(t, err)
			require.Equal(t, "env:PRISMA_DSN", cfg.Storage.DSN, "the runtime keeps the storage reference it was set up with")
			require.Equal(t, "schemabot", cfg.Storage.Database)
			require.Equal(t, "env:DRIZZLE_DSN", cfg.Databases["drizzle_app"].Environments["development"].DSN)
			require.Equal(t, "env:PRISMA_DSN", cfg.Databases["prisma_app"].Environments["development"].DSN)
		})
	}
}

// Integrated storage on another server, or the same server under another
// host name, is a different state database as far as registration can tell.
// The runtime keeps one, so the registration is refused with what the runtime
// uses, and the runtime's configuration is left as it was.
func TestRegisterRefusesIntegratedStorageElsewhere(t *testing.T) {
	t.Setenv("PRISMA_DSN", "postgres://user:private@127.0.0.1:5432/prisma_app")
	m := localruntime.Manager{Dir: filepath.Join(t.TempDir(), "local")}
	_, err := Register(m, integratedRegistration("prisma_app", "postgres", "env:PRISMA_DSN"))
	require.NoError(t, err)
	before, err := localruntime.ReadPrivate(filepath.Join(m.Dir, "runtime.yaml"))
	require.NoError(t, err)

	for name, dsn := range map[string]string{
		"another server": "postgres://user:private@127.0.0.1:5433/drizzle_app",
		"a host alias":   "postgres://user:private@localhost:5432/drizzle_app",
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("DRIZZLE_DSN", dsn)
			_, err := Register(m, integratedRegistration("drizzle_app", "postgres", "env:DRIZZLE_DSN"))
			differs, ok := errors.AsType[*StorageDiffersError](err)
			require.True(t, ok, "the registration is refused as other storage: %v", err)
			require.Equal(t, &StorageDiffersError{Integrated: true, RuntimeIntegrated: true, Reference: "env:PRISMA_DSN"}, differs)
			after, err := localruntime.ReadPrivate(filepath.Join(m.Dir, "runtime.yaml"))
			require.NoError(t, err)
			require.Equal(t, before, after)
		})
	}
}

// A registration whose shell has not set the variable another registered
// database reads is refused naming that variable, rather than as a connection
// that names no database.
func TestRegisterNamesAnUnsetVariable(t *testing.T) {
	t.Setenv("PRISMA_DSN", "postgres://user:private@127.0.0.1:5432/prisma_app")
	m := localruntime.Manager{Dir: filepath.Join(t.TempDir(), "local")}
	_, err := Register(m, integratedRegistration("prisma_app", "postgres", "env:PRISMA_DSN"))
	require.NoError(t, err)

	t.Setenv("PRISMA_DSN", "")
	t.Setenv("DRIZZLE_DSN", "postgres://user:private@127.0.0.1:5432/drizzle_app")
	_, err = Register(m, integratedRegistration("drizzle_app", "postgres", "env:DRIZZLE_DSN"))
	require.EqualError(t, err, "storage: environment variable PRISMA_DSN is not set")
}

// The refusal of an existing schemabot database names the runtime whose
// integrated storage it already is, found among the runtimes beside the one
// being set up.
func TestRuntimeKeepingStateAtNamesTheOwningRuntime(t *testing.T) {
	t.Setenv("PRISMA_DSN", "postgres://user:private@127.0.0.1:5432/prisma_app")
	t.Setenv("DRIZZLE_DSN", "postgres://user:private@127.0.0.1:5432/drizzle_app")
	t.Setenv("ELSEWHERE_DSN", "postgres://user:private@127.0.0.1:5433/other_app")
	root := t.TempDir()
	_, err := Register(localruntime.Manager{Dir: filepath.Join(root, "local")}, integratedRegistration("prisma_app", "postgres", "env:PRISMA_DSN"))
	require.NoError(t, err)

	drizzle := localruntime.Manager{Dir: filepath.Join(root, "drizzle")}
	require.Equal(t, "local", runtimeKeepingStateAt(drizzle, integratedRegistration("drizzle_app", "postgres", "env:DRIZZLE_DSN")))
	require.Empty(t, runtimeKeepingStateAt(drizzle, integratedRegistration("other_app", "postgres", "env:ELSEWHERE_DSN")))
}

// A PostgreSQL connection can name several hosts, and the driver connects to
// the first that answers, so which server it reaches depends on which servers
// answer when it connects. A registration whose integrated storage names more
// than one server never joins, whatever order or endpoints it lists: the two
// runtimes could reach different state databases. Fallbacks that differ only
// in TLS settings name one server, so that registration joins.
func TestRegisterNeverJoinsAPostgresConnectionNamingSeveralServers(t *testing.T) {
	t.Setenv("PRISMA_DSN", "host=server_a,server_b port=5432 user=u dbname=prisma_app")
	m := localruntime.Manager{Dir: filepath.Join(t.TempDir(), "local")}
	_, err := Register(m, integratedRegistration("prisma_app", "postgres", "env:PRISMA_DSN"))
	require.NoError(t, err)

	for _, dsn := range []string{
		"host=server_a,server_c port=5432 user=u dbname=drizzle_app",
		"host=server_b,server_a port=5432 user=u dbname=drizzle_app",
		"host=server_a,server_b port=5432 user=u dbname=drizzle_app",
	} {
		t.Setenv("DRIZZLE_DSN", dsn)
		_, err = Register(m, integratedRegistration("drizzle_app", "postgres", "env:DRIZZLE_DSN"))
		_, ok := errors.AsType[*StorageDiffersError](err)
		require.True(t, ok, "%s names more than one server, so it does not join: %v", dsn, err)
	}

	t.Setenv("ORDERS_DSN", "host=server_a port=5432 user=u dbname=orders_app sslmode=prefer")
	single := localruntime.Manager{Dir: filepath.Join(t.TempDir(), "single")}
	_, err = Register(single, integratedRegistration("orders_app", "postgres", "env:ORDERS_DSN"))
	require.NoError(t, err)
	t.Setenv("BILLING_DSN", "host=server_a port=5432 user=u dbname=billing_app sslmode=prefer")
	_, err = Register(single, integratedRegistration("billing_app", "postgres", "env:BILLING_DSN"))
	require.NoError(t, err, "a TLS retry on the same server is one server")
}

// A resolver registered for the env prefix answers env: references before the
// process environment, as it does when the runtime starts, so a join resolves
// through it rather than refusing a variable the process never set.
func TestRegisterResolvesStorageThroughRegisteredResolvers(t *testing.T) {
	connections := map[string]string{
		"RESOLVER_PRISMA_DSN":  "postgres://u@127.0.0.1:5432/prisma_app",
		"RESOLVER_DRIZZLE_DSN": "postgres://u@127.0.0.1:5432/drizzle_app",
	}
	secrets.Register("env", func(name string) (string, error) { return connections[name], nil })
	t.Cleanup(func() { secrets.Unregister("env") })
	m := localruntime.Manager{Dir: filepath.Join(t.TempDir(), "local")}
	_, err := Register(m, integratedRegistration("prisma_app", "postgres", "env:RESOLVER_PRISMA_DSN"))
	require.NoError(t, err)
	_, err = Register(m, integratedRegistration("drizzle_app", "postgres", "env:RESOLVER_DRIZZLE_DSN"))
	require.NoError(t, err)
}
