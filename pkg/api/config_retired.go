// config_retired.go holds the server config keys that earlier releases accepted
// and this one no longer acts on. The strict config decode rejects an unknown
// key, so each one keeps parsing here: it is ignored with a startup warning that
// names it, or, where ignoring it would quietly replace a choice the operator
// made about how their databases are changed, it fails startup with an error
// that names the key and its remedy. A key is never deleted outright, because an
// install can upgrade straight from a release that still documented it.
package api

import (
	"fmt"
	"log/slog"
	"slices"
)

// retiredServerKeys are the top-level server config keys that are parsed and
// ignored. Nothing reads them but WarnRetiredKeys.
type retiredServerKeys struct {
	// OperatorClaimOperations chose whether drivers claimed work per apply or per
	// operation. Drivers always claim per operation, so the key does nothing.
	OperatorClaimOperations *bool `yaml:"operator_claim_operations,omitempty"`

	// OperatorWorkers and SchedulerWorkers were deprecated aliases of Drivers.
	// Both are ignored: Drivers is the only key that sets the driver count.
	OperatorWorkers  *int `yaml:"operator_workers,omitempty"`
	SchedulerWorkers *int `yaml:"scheduler_workers,omitempty"`
}

// retiredKey is one retired key a config still sets: its dotted path, the value
// it carries, and what the operator should know about it.
type retiredKey struct {
	path  string
	value any
	note  string
}

// retiredKeysSet lists, in a stable order, every retired key the config still
// sets and that is safe to ignore. A key that fails startup instead is rejected
// by validateRetiredKeys.
func (c *ServerConfig) retiredKeysSet() []retiredKey {
	var keys []retiredKey
	if c.OperatorClaimOperations != nil {
		keys = append(keys, retiredKey{
			path:  "operator_claim_operations",
			value: *c.OperatorClaimOperations,
			note:  "Drivers always claim work at the operation level.",
		})
	}
	driversNote := fmt.Sprintf("Set drivers to choose how many drivers run. It defaults to %d.", DefaultDrivers)
	if c.OperatorWorkers != nil {
		keys = append(keys, retiredKey{path: "operator_workers", value: *c.OperatorWorkers, note: driversNote})
	}
	if c.SchedulerWorkers != nil {
		keys = append(keys, retiredKey{path: "scheduler_workers", value: *c.SchedulerWorkers, note: driversNote})
	}

	repos := make([]string, 0, len(c.Repos))
	for repo := range c.Repos {
		repos = append(repos, repo)
	}
	slices.Sort(repos)
	for _, repo := range repos {
		if required := c.Repos[repo].RequireUpToDateWithBase; required != nil {
			keys = append(keys, retiredKey{
				path:  "repos." + repo + ".require_up_to_date_with_base",
				value: *required,
				note:  "SchemaBot now always rejects an apply whose branch lacks schema changes that landed on its base branch.",
			})
		}
	}
	return keys
}

// WarnRetiredKeys logs one startup warning for each retired key the config
// still sets. The key is ignored, and the warning says to delete it.
func (c *ServerConfig) WarnRetiredKeys(logger *slog.Logger) {
	for _, key := range c.retiredKeysSet() {
		logger.Warn(key.path+" is retired and ignored. "+key.note+" Delete the key from the config.",
			"key", key.path, "value", key.value)
	}
}

// validateRetiredKeys fails startup for a retired key whose removal would
// quietly replace a choice the operator made about how their databases are
// changed, naming the key and what to set instead.
func (c *ServerConfig) validateRetiredKeys() error {
	databases := make([]string, 0, len(c.Databases))
	for database := range c.Databases {
		databases = append(databases, database)
	}
	slices.Sort(databases)
	for _, database := range databases {
		environments := make([]string, 0, len(c.Databases[database].Environments))
		for environment := range c.Databases[database].Environments {
			environments = append(environments, environment)
		}
		slices.Sort(environments)
		for _, environment := range environments {
			if len(c.Databases[database].Environments[environment].TLS) > 0 {
				return fmt.Errorf("databases.%s.environments.%s.tls was removed, and ignoring it would connect to PlanetScale without the certificates it names. "+
					"Move ca_bundle, client_cert and client_key to planetscale.mtls, which applies to every Vitess database, then delete the tls block",
					database, environment)
			}
		}
	}
	return nil
}
