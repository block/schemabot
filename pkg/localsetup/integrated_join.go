package localsetup

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"

	"github.com/block/mysql"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/localruntime"
)

// integratedStateDatabase is the database integrated setup creates for
// SchemaBot state on the application server.
const integratedStateDatabase = "schemabot"

// StorageDiffersError refuses a registration whose state database is not the
// one the runtime already keeps its state in. A runtime keeps one state
// database, and registration never moves it.
type StorageDiffersError struct {
	// Integrated reports whether the registration asked for integrated
	// storage, whose state database is on the application's own server.
	Integrated bool
	// RuntimeIntegrated reports whether the runtime keeps its state in
	// integrated storage.
	RuntimeIntegrated bool
	// Reference is the env: or file: reference the runtime reads its storage
	// connection from, and is empty when the runtime's configuration holds
	// the connection string itself, which may carry a password.
	Reference string
}

func (e *StorageDiffersError) Error() string {
	return "runtime storage differs, and registration cannot replace durable state storage"
}

func storageDiffersError(existing *api.ServerConfig, requested api.StorageConfig, ref string) *StorageDiffersError {
	differs := &StorageDiffersError{
		Integrated:        isIntegratedStorage(requested, ref),
		RuntimeIntegrated: integratedStorageOf(existing),
	}
	if strings.HasPrefix(existing.Storage.DSN, "env:") || strings.HasPrefix(existing.Storage.DSN, "file:") {
		differs.Reference = existing.Storage.DSN
	}
	return differs
}

// isIntegratedStorage reports whether storage is integrated storage for the
// application connection ref: the schemabot database reached through that
// application's own connection reference.
func isIntegratedStorage(storage api.StorageConfig, ref string) bool {
	return storage.Database == integratedStateDatabase && storage.DSN != "" && storage.DSN == ref &&
		storage.DSNFrom == nil && storage.SchemaDSN == ""
}

// integratedStorageOf reports whether cfg keeps its state in integrated storage
// for one of its registered application connections.
func integratedStorageOf(cfg *api.ServerConfig) bool {
	for _, database := range cfg.Databases {
		for _, environment := range database.Environments {
			if isIntegratedStorage(cfg.Storage, environment.DSN) {
				return true
			}
		}
	}
	return false
}

// joinsIntegratedStorage reports whether an integrated registration reaches the
// state database the runtime already keeps its state in. Integrated storage
// reaches the schemabot database through each application's own connection
// reference, so a second application database on the same server names the
// same state database through a different reference. Only an address that
// matches exactly joins: a host alias or a tunnel may reach the same server
// under another name, and refusing it costs a clear error, where joining the
// wrong server would split an application's history across two state
// databases.
func joinsIntegratedStorage(existing, requested *api.ServerConfig) (bool, error) {
	if !integratedStorageOf(existing) || !integratedStorageOf(requested) {
		return false, nil
	}
	existingDialect, err := existing.Storage.ResolveDialect()
	if err != nil {
		return false, fmt.Errorf("resolve runtime storage dialect: %w", err)
	}
	requestedDialect, err := requested.Storage.ResolveDialect()
	if err != nil {
		return false, fmt.Errorf("resolve requested storage dialect: %w", err)
	}
	if existingDialect != requestedDialect {
		return false, nil
	}
	existingAt, err := stateDatabaseAddress(existing, string(existingDialect))
	if errors.Is(err, errSeveralServers) {
		slog.Info("integrated storage join declined: the runtime's storage connection names more than one server, so which one it reaches depends on availability")
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("runtime storage: %w", err)
	}
	requestedAt, err := stateDatabaseAddress(requested, string(requestedDialect))
	if errors.Is(err, errSeveralServers) {
		slog.Info("integrated storage join declined: the requested storage connection names more than one server, so which one it reaches depends on availability")
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("requested storage: %w", err)
	}
	return existingAt == requestedAt, nil
}

// errSeveralServers is a storage connection that names more than one server.
// The driver tries them in turn and connects to the first that answers, so
// which server, and so which state database, a connection reaches depends on
// which servers answer when it connects. Two such connections cannot be shown
// to share a state database, whatever their endpoints, so they never join.
var errSeveralServers = errors.New("the storage connection names more than one server")

// stateDatabaseAddress is the server address and database cfg's storage
// connects to. A reference that resolves to nothing, such as an env:
// reference whose variable is unset, is refused rather than compared, since
// the drivers read an empty connection string as their default local server.
// The reference is resolved through the registered secret resolvers, the way
// the runtime resolves it.
func stateDatabaseAddress(cfg *api.ServerConfig, dialect string) (string, error) {
	resolved, dsn, err := cfg.ResolveStorageDSN()
	if err != nil {
		return "", fmt.Errorf("resolve storage connection: %w", err)
	}
	if resolved == "" {
		if name, ok := strings.CutPrefix(cfg.Storage.DSN, "env:"); ok {
			return "", fmt.Errorf("environment variable %s is not set", name)
		}
		return "", fmt.Errorf("storage connection resolves to nothing")
	}
	switch dialect {
	case "mysql":
		parsed, err := mysql.ParseDSN(dsn)
		if err != nil {
			return "", fmt.Errorf("invalid MySQL storage connection")
		}
		return fmt.Sprintf("%s(%s)/%s", parsed.Net, parsed.Addr, parsed.DBName), nil
	case "postgres":
		parsed, err := pgx.ParseConfig(dsn)
		if err != nil {
			return "", fmt.Errorf("invalid PostgreSQL storage connection")
		}
		return postgresStateAddress(parsed.Host, parsed.Port, parsed.Database, parsed.Fallbacks)
	default:
		return "", fmt.Errorf("integrated storage is not available for this engine")
	}
}

// runtimeKeepingStateAt names the local runtime, among those beside manager's,
// whose integrated storage is the state database r's integrated storage would
// create. It returns "" when none is, or when r's own storage cannot be
// resolved. A runtime whose configuration cannot be read or resolved is
// passed over: this lookup only words a refusal, and never decides one.
func runtimeKeepingStateAt(manager localruntime.Manager, r Registration) string {
	requested := &api.ServerConfig{Storage: r.Storage, Databases: map[string]api.DatabaseConfig{r.Database: {
		Type: r.Engine, Environments: map[string]api.EnvironmentConfig{r.Environment: r.Connection},
	}}}
	dialect, err := requested.Storage.ResolveDialect()
	if err != nil {
		slog.Debug("cannot resolve the requested storage dialect; not naming a runtime that keeps state there", "database", r.Database, "error", err)
		return ""
	}
	want, err := stateDatabaseAddress(requested, string(dialect))
	if err != nil {
		slog.Debug("cannot resolve the requested storage; not naming a runtime that keeps state there", "database", r.Database, "error", err)
		return ""
	}
	root := filepath.Dir(manager.Dir)
	entries, err := os.ReadDir(root)
	if err != nil {
		slog.Debug("cannot list local runtimes; not naming a runtime that keeps state there", "dir", root, "error", err)
		return ""
	}
	for _, entry := range entries {
		if !entry.IsDir() || filepath.Join(root, entry.Name()) == manager.Dir {
			continue
		}
		if runtimeKeepsStateAt(filepath.Join(root, entry.Name()), string(dialect), want) {
			return entry.Name()
		}
	}
	return ""
}

func runtimeKeepsStateAt(dir, dialect, want string) bool {
	data, err := localruntime.ReadPrivate(filepath.Join(dir, "runtime.yaml"))
	if err != nil {
		slog.Debug("cannot read local runtime configuration; passing over it", "runtime", filepath.Base(dir), "error", err)
		return false
	}
	cfg, err := api.ParseServerConfig(data)
	if err != nil {
		slog.Debug("cannot parse local runtime configuration; passing over it", "runtime", filepath.Base(dir), "error", err)
		return false
	}
	if !integratedStorageOf(cfg) {
		slog.Debug("local runtime does not keep its state in integrated storage", "runtime", filepath.Base(dir))
		return false
	}
	got, err := stateDatabaseAddress(cfg, dialect)
	if err != nil {
		slog.Debug("cannot resolve local runtime storage; passing over it", "runtime", filepath.Base(dir), "error", err)
		return false
	}
	return got == want
}

// postgresStateAddress is the server and database a PostgreSQL connection
// reaches. A connection string can name several hosts, and the driver
// connects to the first that answers, so a connection naming more than one
// server is refused with errSeveralServers. Fallbacks that differ only in TLS
// settings name the same server and do not count as another.
func postgresStateAddress(host string, port uint16, database string, fallbacks []*pgconn.FallbackConfig) (string, error) {
	primary := fmt.Sprintf("%s:%d", host, port)
	for _, fallback := range fallbacks {
		if endpoint := fmt.Sprintf("%s:%d", fallback.Host, fallback.Port); endpoint != primary {
			return "", fmt.Errorf("%w: %s and %s", errSeveralServers, primary, endpoint)
		}
	}
	return primary + "/" + database, nil
}
