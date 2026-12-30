package localsetup

import (
	"fmt"
	"reflect"

	"go.yaml.in/yaml/v3"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/localruntime"
	"github.com/block/schemabot/pkg/serve"
)

// Registration enrolls one database/environment without replacing existing
// registrations or selecting a different authority for durable state.
// Connections retain their secret references; validation resolves them only
// to check the shared configuration and storage-isolation guards.
type Registration struct {
	Database    string
	Environment string
	Engine      string
	Connection  api.EnvironmentConfig
	Storage     api.StorageConfig
}

// Register atomically extends the runtime configuration. A running host
// publishes additions without replacing existing clients or interrupting applies. It does not connect to or create databases, start an executor, or
// apply changes to the target.
func Register(m localruntime.Manager, r Registration) (bool, error) {
	if _, err := registrationConfig(nil, r); err != nil {
		return false, err
	}
	resolved, err := r.Connection.ResolveDSN(r.Engine)
	if err != nil {
		return false, fmt.Errorf("resolve new database connection")
	}
	return m.UpdateConfig(func(data []byte) ([]byte, error) {
		return registrationConfig(data, r)
	}, map[string]map[string]string{r.Database: {r.Environment: resolved}})
}

// registrationConfig performs the same preflight before provisioning and publication.
func registrationConfig(data []byte, r Registration) ([]byte, error) {
	requested := api.ServerConfig{
		Storage: r.Storage,
		Databases: map[string]api.DatabaseConfig{r.Database: {
			Type: r.Engine, Environments: map[string]api.EnvironmentConfig{r.Environment: r.Connection},
		}},
	}
	if err := serve.ValidateLocalConfig(&requested); err != nil {
		return nil, err
	}
	cfg := requested
	if data != nil {
		existing, err := api.ParseServerConfig(data)
		if err != nil {
			return nil, fmt.Errorf("parse runtime configuration: %w", err)
		}
		if err := serve.ValidateLocalConfig(existing); err != nil {
			return nil, err
		}
		// Pool tuning is not a change of durable state authority. Keep the
		// existing pool settings rather than asking setup to reproduce them.
		wantedStorage := requested.Storage
		wantedStorage.Pool = existing.Storage.Pool
		if !reflect.DeepEqual(existing.Storage, wantedStorage) {
			joins, err := joinsIntegratedStorage(existing, &requested)
			if err != nil {
				return nil, err
			}
			if !joins {
				return nil, storageDiffersError(existing, requested.Storage, r.Connection.DSN)
			}
			// The runtime keeps the storage reference it was set up with, so
			// where its durable state lives does not change.
		}
		cfg = *existing
		if cfg.Databases == nil {
			cfg.Databases = make(map[string]api.DatabaseConfig)
		}
		wanted := requested.Databases[r.Database]
		database, exists := cfg.Databases[r.Database]
		if exists {
			if database.Type != wanted.Type {
				return nil, fmt.Errorf("database %s is already registered with a different engine", r.Database)
			}
			if environment, exists := database.Environments[r.Environment]; exists {
				if !reflect.DeepEqual(environment, wanted.Environments[r.Environment]) {
					return nil, fmt.Errorf("database %s environment %s already has a different registration", r.Database, r.Environment)
				}
				return data, nil
			}
			database.Environments[r.Environment] = wanted.Environments[r.Environment]
			cfg.Databases[r.Database] = database
		} else {
			cfg.Databases[r.Database] = wanted
		}
	}
	if err := serve.ValidateLocalConfig(&cfg); err != nil {
		return nil, err
	}
	data, err := yaml.Marshal(cfg)
	if err != nil {
		return nil, fmt.Errorf("encode runtime configuration: %w", err)
	}
	// Read back through the host's strict parser before publishing the config.
	if _, err := api.ParseServerConfig(data); err != nil {
		return nil, fmt.Errorf("validate generated runtime configuration: %w", err)
	}
	return data, nil
}
