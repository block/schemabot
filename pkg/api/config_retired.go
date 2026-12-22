// config_retired.go holds the server config keys that earlier releases accepted
// and this one no longer acts on. The strict config decode rejects an unknown
// key, so each one keeps parsing here: it is ignored with a startup warning that
// names it, or, where ignoring it would quietly replace a choice the operator
// made, it fails startup with an error that names the key and its remedy. A key
// is never deleted outright, because an install can upgrade straight from a
// release that still documented it.
package api

import (
	"errors"
	"fmt"
	"log/slog"
	"maps"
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

// WarnRetiredKeys logs one startup warning for each retired key the config
// still sets that is safe to ignore. The key is ignored, and the warning says to
// delete it.
func (c *ServerConfig) WarnRetiredKeys(logger *slog.Logger) {
	for _, key := range c.retiredKeysSet() {
		logger.Warn(key.path+" is retired and ignored. "+key.note+" Delete the key from the config.",
			"key", key.path, "value", key.value)
	}
}

// retiredKeysSet lists, in a stable order, every retired key the config still
// sets and that is safe to ignore. A key that fails startup instead is rejected
// by ValidateRetiredKeys.
func (c *ServerConfig) retiredKeysSet() []retiredKey {
	keys := c.retiredTopLevelKeysSet()
	for _, repo := range slices.Sorted(maps.Keys(c.Repos)) {
		if required := c.Repos[repo].RequireUpToDateWithBase; required != nil {
			keys = append(keys, retiredKey{
				path:  "repos." + repo + ".require_up_to_date_with_base",
				value: *required,
				note:  "SchemaBot now always rejects an apply whose branch lacks schema changes that landed on its base branch.",
			})
		}
	}
	for _, env := range c.environmentsInOrder() {
		keys = append(keys, env.retiredKeysSet()...)
	}
	return keys
}

// retiredTopLevelKeysSet lists the retired top-level keys the config sets.
func (c *ServerConfig) retiredTopLevelKeysSet() []retiredKey {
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
	return keys
}

// configuredEnvironment is one database environment with its dotted config
// path.
type configuredEnvironment struct {
	path string
	EnvironmentConfig
}

// environmentsInOrder returns every database environment, databases and then
// environments in name order.
func (c *ServerConfig) environmentsInOrder() []configuredEnvironment {
	var envs []configuredEnvironment
	for _, database := range slices.Sorted(maps.Keys(c.Databases)) {
		environments := c.Databases[database].Environments
		for _, environment := range slices.Sorted(maps.Keys(environments)) {
			envs = append(envs, configuredEnvironment{
				path:              "databases." + database + ".environments." + environment,
				EnvironmentConfig: environments[environment],
			})
		}
	}
	return envs
}

// retiredKeysSet lists the retired keys this environment sets that are safe
// to ignore.
func (e configuredEnvironment) retiredKeysSet() []retiredKey {
	var keys []retiredKey
	if e.TLS != nil {
		keys = append(keys, retiredKey{
			path:  e.path + ".tls",
			value: "(not shown)",
			note: "No connection ever used its certificates. Client certificates for PlanetScale come from planetscale.mtls. " +
				"A DSN that names the TLS config it registered now fails to connect.",
		})
	}
	if e.HaltOnFailure != nil && *e.HaltOnFailure {
		keys = append(keys, retiredKey{
			path:  e.path + ".halt_on_failure",
			value: true,
			note:  "A failed deployment halts the rollout by default. Set on_failure to choose otherwise.",
		})
	}
	return keys
}

// choseToContinueAfterFailure reports whether the environment set the retired
// halt_on_failure to false, which kept a rollout going after a failed
// deployment.
func (e configuredEnvironment) choseToContinueAfterFailure() bool {
	return e.HaltOnFailure != nil && !*e.HaltOnFailure
}

// ValidateRetiredKeys fails startup for a retired key whose removal would
// quietly replace a choice the operator made, naming the key and what to set
// instead. Validate calls it, and so does serve.Build, so a config built
// without the YAML loader is held to the same rule.
func (c *ServerConfig) ValidateRetiredKeys() error {
	if c.retiredCleanupKeepsCopies() {
		return errors.New("pending_drops.cleanup_enabled is false, but nothing reads that key now, so expired copies would be dropped. " +
			"To keep them, set pending_drops.dry_run to true, or set pending_drops.enabled to false to turn the quarantine off. Then delete cleanup_enabled")
	}
	for _, key := range []struct{ old, value, renamed string }{
		{"app_id", c.GitHub.RetiredAppID, "app-id"},
		{"private_key", c.GitHub.RetiredPrivateKey, "private-key"},
		{"webhook_secret", c.GitHub.RetiredWebhookSecret, "webhook-secret"},
	} {
		if key.value != "" {
			return fmt.Errorf("github.%s was renamed github.%s, and ignoring it would start the server without that GitHub App credential. Rename the key", key.old, key.renamed)
		}
	}
	for _, repo := range slices.Sorted(maps.Keys(c.Repos)) {
		if c.Repos[repo].DefaultTernDeployment != nil {
			return fmt.Errorf("repos.%s.default_tern_deployment was removed, and ignoring it could route this repository's schema changes to a different deployment. "+
				"Set deployment on each database environment instead, then delete the key", repo)
		}
	}
	for _, env := range c.environmentsInOrder() {
		if env.choseToContinueAfterFailure() {
			return fmt.Errorf("%s.halt_on_failure was removed, and ignoring it would halt the rollout at the first failed deployment instead of continuing. "+
				"Set on_failure: continue, then delete halt_on_failure", env.path)
		}
	}
	return nil
}
